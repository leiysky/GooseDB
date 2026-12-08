// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_io::IcebergTableSource;
use goose_io::MemoryTableSource;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_sql::SinkTableTarget;
use goose_vector::RowVector;

use super::SessionContext;
use super::TableStorageOwnership;
use crate::error::DataFrameError;

impl SessionContext {
    pub fn register_parquet_locations(
        &mut self,
        name: impl Into<String>,
        locations: Vec<String>,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        let name_s = name.into();
        let sink_path = if locations.len() == 1 {
            Some(locations[0].clone())
        } else {
            locations.first().and_then(|first| {
                if goose_io::is_remote_uri(first) {
                    first.rsplit_once('/').map(|(dir, _)| dir.to_owned())
                } else {
                    goose_io::local_path_from_location(first)
                        .ok()
                        .and_then(|p| p.parent().map(|dir| dir.to_string_lossy().into_owned()))
                }
            })
        };
        let src = Arc::new(
            ParquetTableSource::open_locations(name_s.clone(), locations.clone(), credentials)
                .map_err(DataFrameError::from_io)?,
        );
        let directory = match locations.as_slice() {
            [root] => Some(root.as_str()),
            _ => None,
        };
        self.register_parquet_source(
            name_s,
            src,
            sink_path.map(|path| SinkTableTarget {
                path,
                format: SinkFormat::Parquet,
                partition_by: Vec::new(),
                options: Default::default(),
            }),
            directory,
        );
        Ok(())
    }

    /// Registers an opened Parquet source with its explicit directory root, if any.
    pub fn register_parquet_source(
        &mut self,
        name: impl Into<String>,
        source: Arc<ParquetTableSource>,
        target: Option<SinkTableTarget>,
        directory_root: Option<&str>,
    ) {
        let ownership = parquet_storage_ownership(&source, directory_root);
        self.register_source(name.into(), source, target, ownership);
    }

    pub fn register_iceberg_location(
        &mut self,
        name: impl Into<String>,
        location: &str,
        snapshot_id: Option<i64>,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        let name_s = name.into();
        let src = Arc::new(
            IcebergTableSource::open_location(name_s.clone(), location, snapshot_id, credentials)
                .map_err(DataFrameError::from_io)?,
        );
        let is_pinned_meta =
            snapshot_id.is_some() || location.trim_end_matches('/').ends_with(".json");
        let sink = if is_pinned_meta {
            None
        } else {
            let path = if goose_io::is_remote_uri(location) {
                location.to_owned()
            } else {
                goose_io::local_path_from_location(location)
                    .map(|p| p.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| location.to_owned())
            };
            Some(SinkTableTarget {
                path,
                format: SinkFormat::Iceberg,
                partition_by: src.partition_columns(),
                options: src.write_options().map_err(DataFrameError::from_io)?,
            })
        };
        let ownership = if is_pinned_meta {
            TableStorageOwnership::PinnedOrExternal {
                reason: "pinned snapshot or metadata JSON Iceberg tables",
            }
        } else {
            TableStorageOwnership::Directory {
                location: location.to_owned(),
            }
        };
        self.register_table_with_sink_target(name_s.clone(), src, sink);
        self.table_storage.insert(name_s, ownership);
        Ok(())
    }

    /// Reports whether purging a registered table would delete the entire dataset directory.
    pub fn owns_storage_directory(&self, name: &str) -> bool {
        matches!(
            self.table_storage.get(name),
            Some(TableStorageOwnership::Directory { .. })
        )
    }

    /// Refreshes database-owned names unless a session-local table shadows them.
    pub(crate) fn refresh_shared_catalog(&mut self, shared: &Self) {
        if self.inherited_revision == Some(shared.catalog_revision) {
            return;
        }
        for (name, previous) in std::mem::take(&mut self.inherited_tables) {
            if self
                .catalog
                .get(&name)
                .is_some_and(|v| Arc::ptr_eq(v, &previous))
            {
                self.unregister_table(&name);
            }
        }
        for (name, source) in &shared.catalog {
            if !self.catalog.contains_key(name) {
                self.copy_registration(shared, name);
                self.inherited_tables.insert(name.clone(), source.clone());
            }
        }
        self.inherited_revision = Some(shared.catalog_revision);
    }

    fn catalog_changed(&mut self) {
        self.catalog_revision = self.catalog_revision.wrapping_add(1);
        self.inherited_revision = None;
    }

    fn copy_registration(&mut self, other: &Self, name: &str) {
        self.register_source(
            name.into(),
            other.catalog[name].clone(),
            other.sink_targets.get(name).cloned(),
            other.table_storage[name].clone(),
        );
    }

    /// Publish only names changed by this statement. Private credentials, mounts and
    /// memory tables belong to the session that created them.
    pub(crate) fn publish_catalog_changes(&mut self, shared: &mut Self, previous: &Self) {
        for (name, old) in &previous.catalog {
            if !self.catalog.contains_key(name)
                && shared
                    .catalog
                    .get(name)
                    .is_some_and(|v| Arc::ptr_eq(v, old))
            {
                shared.unregister_table(name);
                self.inherited_tables.remove(name);
            }
        }
        for (name, current) in &self.catalog {
            if matches!(
                self.table_storage.get(name),
                None | Some(TableStorageOwnership::Memory)
            ) || previous
                .catalog
                .get(name)
                .is_some_and(|v| Arc::ptr_eq(v, current))
            {
                continue;
            }
            // A previously private source stays private across workspace changes.
            // Only an inherited source or a new name may enter the shared catalog.
            if previous.catalog.get(name).is_some_and(|old| {
                shared
                    .catalog
                    .get(name)
                    .is_none_or(|source| !Arc::ptr_eq(old, source))
            }) {
                continue;
            }
            let Some(target) = self.sink_targets.get(name) else {
                continue;
            };
            let mount = |ctx: &Self| ctx.runtime_mount_for_table(name).map(|(m, _, _)| m.clone());
            if mount(self) != mount(shared) {
                continue;
            }
            let Ok(local) = self.credentials_for_sink(&target.path, Some(name)) else {
                continue;
            };
            let Ok(baseline) = shared.credentials_for_sink(&target.path, Some(name)) else {
                continue;
            };
            if local != baseline {
                continue;
            }
            shared.copy_registration(self, name);
            self.inherited_tables.insert(name.clone(), current.clone());
        }
    }

    pub fn unregister_table(&mut self, name: &str) {
        if self.catalog.remove(name).is_some() {
            self.catalog_changed();
        }
        self.sink_targets.remove(name);
        self.table_storage.remove(name);
    }

    pub fn register_table(&mut self, name: impl Into<String>, source: Arc<dyn TableSource>) {
        self.register_table_with_sink_target(name, source, None);
    }

    /// Registers a `TableSource` together with its optional writable sink descriptor atomically so
    /// `catalog` and `sink_targets` never drift out of sync.
    pub fn register_table_with_sink_target(
        &mut self,
        name: impl Into<String>,
        source: Arc<dyn TableSource>,
        target: Option<SinkTableTarget>,
    ) {
        let ownership = infer_storage_ownership(source.as_ref(), target.as_ref());
        self.register_source(name.into(), source, target, ownership);
    }

    fn register_source(
        &mut self,
        name: String,
        source: Arc<dyn TableSource>,
        target: Option<SinkTableTarget>,
        ownership: TableStorageOwnership,
    ) {
        match target {
            Some(t) => {
                self.sink_targets.insert(name.clone(), t);
            }
            None => {
                self.sink_targets.remove(&name);
            }
        }
        self.table_storage.insert(name.clone(), ownership);
        self.catalog.insert(name, source);
        self.catalog_changed();
    }

    pub fn register_memory(
        &mut self,
        name: impl Into<String>,
        schema: Schema,
        batches: Vec<RowVector>,
    ) {
        let name_s = name.into();
        let src = Arc::new(MemoryTableSource::new(name_s.clone(), schema, batches));
        self.register_source(name_s, src, None, TableStorageOwnership::Memory);
    }

    /// Publishes a new in-memory SQL table snapshot after checking its retained size.
    /// Consumes a standard `#[repr(C)]` Apache Arrow C Stream (`ArrowArrayStream`) and registers
    /// its batches as an in-memory table in this `SessionContext`.
    ///
    /// # Safety
    /// `stream` must be a valid, non-null pointer to an initialized Apache Arrow C Stream
    /// conforming to the Arrow C Stream Interface specification.
    pub unsafe fn register_arrow_c_stream(
        &mut self,
        name: impl Into<String>,
        stream: *mut goose_io::ArrowArrayStream,
    ) -> exn::Result<(), DataFrameError> {
        let name = name.into();
        let check = self.memory_table_budget(&name);
        // SAFETY: The caller transfers a valid initialized ArrowArrayStream.
        let (schema, batches) =
            unsafe { goose_io::arrow_ffi::import_arrow_stream_checked(stream, check) }
                .map_err(DataFrameError::from_io)?;
        self.register_memory(name, schema, batches);
        Ok(())
    }

    pub fn register_parquet(
        &mut self,
        name: impl Into<String>,
        paths: Vec<PathBuf>,
    ) -> exn::Result<(), DataFrameError> {
        let locations = paths
            .iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect();
        self.register_parquet_locations(name, locations, self.default_credentials())
    }

    /// Registers a Parquet file or directory, including Hive-partitioned files.
    pub fn register_parquet_dir(
        &mut self,
        name: impl Into<String>,
        path: impl AsRef<Path>,
    ) -> exn::Result<(), DataFrameError> {
        self.register_parquet_locations(
            name,
            vec![path.as_ref().to_string_lossy().into_owned()],
            self.default_credentials(),
        )
    }

    pub fn register_iceberg(
        &mut self,
        name: impl Into<String>,
        table_dir: impl AsRef<Path>,
        snapshot_id: Option<i64>,
    ) -> exn::Result<(), DataFrameError> {
        self.register_iceberg_location(
            name,
            &table_dir.as_ref().to_string_lossy(),
            snapshot_id,
            self.default_credentials(),
        )
    }

    /// Registers a table from a local `.goose` container file.
    pub fn register_goose(
        &mut self,
        name: impl Into<String>,
        path: impl AsRef<Path>,
        table: Option<&str>,
    ) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        let name_s = name.into();
        let location = path.as_ref().to_string_lossy().into_owned();
        let credentials = self
            .credentials_for_location(&location)
            .map_err(DataFrameError::from_io)?;
        let db = goose_io::GooseDb::inspect_location(&location, credentials)
            .map_err(DataFrameError::from_io)?;
        let source = db
            .open_table(name_s.clone(), table)
            .map_err(DataFrameError::from_io)?;
        let mut options = source.write_options().to_sink_options();
        options.goose_table = table.map(str::to_owned);
        self.register_table_with_sink_target(
            name_s,
            Arc::new(source),
            Some(SinkTableTarget {
                path: location,
                format: SinkFormat::Goose,
                partition_by: Vec::new(),
                options,
            }),
        );
        Ok(())
    }
}

pub(super) fn infer_storage_ownership(
    source: &dyn TableSource,
    sink: Option<&SinkTableTarget>,
) -> TableStorageOwnership {
    if source.as_any().is::<MemoryTableSource>() {
        return TableStorageOwnership::Memory;
    }
    if let Some(pq) = source.as_any().downcast_ref::<ParquetTableSource>() {
        return parquet_storage_ownership(pq, sink.map(|target| target.path.as_str()));
    }
    if let Some(txt) = source.as_any().downcast_ref::<goose_io::TextTableSource>() {
        return TableStorageOwnership::Files {
            paths: txt.keys().to_vec(),
        };
    }
    if source.as_any().is::<IcebergTableSource>() {
        if let Some(t) = sink {
            if !t.path.trim_end_matches('/').ends_with(".json") {
                return TableStorageOwnership::Directory {
                    location: t.path.clone(),
                };
            }
        }
        return TableStorageOwnership::PinnedOrExternal {
            reason: "pinned snapshot or external Iceberg tables",
        };
    }
    TableStorageOwnership::PinnedOrExternal {
        reason: "opaque custom TableSource",
    }
}

fn parquet_storage_ownership(
    source: &ParquetTableSource,
    directory_root: Option<&str>,
) -> TableStorageOwnership {
    if let Some(location) =
        directory_root.filter(|root| goose_io::is_dedicated_dir_location(root, source.keys()))
    {
        TableStorageOwnership::Directory {
            location: location.to_owned(),
        }
    } else {
        TableStorageOwnership::Files {
            paths: source.keys().to_vec(),
        }
    }
}

/// Derives an append target for a table discovered under an attached directory.
pub(super) fn directory_sink_target(
    table: &super::MountedTable,
) -> exn::Result<Option<SinkTableTarget>, goose_io::IoError> {
    let source = table.source.as_any();
    let (format, partition_by, options) =
        if let Some(iceberg) = source.downcast_ref::<IcebergTableSource>() {
            if table.location.trim_end_matches('/').ends_with(".json") {
                return Ok(None);
            }
            (
                SinkFormat::Iceberg,
                iceberg.partition_columns(),
                iceberg.write_options()?,
            )
        } else {
            let Some(parquet) = source.downcast_ref::<ParquetTableSource>() else {
                return Ok(None);
            };
            if !goose_io::is_dedicated_dir_location(&table.location, parquet.keys()) {
                return Ok(None);
            }
            (
                SinkFormat::Parquet,
                parquet.partition_columns(),
                Default::default(),
            )
        };
    Ok(Some(SinkTableTarget {
        path: table.location.clone(),
        format,
        partition_by,
        options,
    }))
}

#[cfg(test)]
mod revision_tests {
    use super::*;
    #[test]
    fn refreshing_an_unchanged_catalog_keeps_local_shadows_and_reveals_removed_shadows() {
        let mut baseline = SessionContext::new();
        baseline.register_memory("t", Schema::empty(), vec![]);
        let mut local = baseline.fork();
        let before = local.catalog_revision;
        local.refresh_shared_catalog(&baseline);
        assert_eq!(local.catalog_revision, before);
        local.register_memory("t", Schema::empty(), vec![]);
        let private = Arc::clone(&local.catalog["t"]);
        baseline.register_memory("t", Schema::empty(), vec![]);
        local.refresh_shared_catalog(&baseline);
        assert!(Arc::ptr_eq(&private, &local.catalog["t"]));
        local.unregister_table("t");
        local.refresh_shared_catalog(&baseline);
        assert!(Arc::ptr_eq(&baseline.catalog["t"], &local.catalog["t"]));
        baseline.unregister_table("t");
        local.refresh_shared_catalog(&baseline);
        assert!(!local.catalog.contains_key("t"));
    }
}
