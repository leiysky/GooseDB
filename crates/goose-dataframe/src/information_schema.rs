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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use goose_io::mounts::MountKind;
use goose_io::sample::SampleDataset;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use super::metadata::format_ir_data_type;
use super::runtime::rows_batch;
use super::SessionContext;
use super::TableStorageOwnership;
use crate::DataFrameError;

/// Returns whether the qualified name belongs to the read-only SQL metadata namespace.
pub fn is_information_schema_table(name: &str) -> bool {
    name.split_once('.')
        .is_some_and(|(schema, _)| schema.eq_ignore_ascii_case("information_schema"))
}

pub(super) enum InformationView {
    Schemata,
    Tables,
    Columns,
}

impl InformationView {
    pub(super) fn named(name: &str) -> Option<Self> {
        // The SQL binder folds unquoted identifiers.
        match name.strip_prefix("information_schema.")? {
            "schemata" => Some(Self::Schemata),
            "tables" => Some(Self::Tables),
            "columns" => Some(Self::Columns),
            _ => None,
        }
    }

    pub(super) fn schema(&self) -> Schema {
        let names: &[&str] = match self {
            Self::Schemata => &["catalog_name", "schema_name"],
            Self::Tables => &["table_catalog", "table_schema", "table_name", "table_type"],
            Self::Columns => &[
                "table_catalog",
                "table_schema",
                "table_name",
                "column_name",
                "ordinal_position",
                "data_type",
                "is_nullable",
            ],
        };
        Schema::new(
            names
                .iter()
                .map(|&name| {
                    Field::new(
                        name,
                        if name == "ordinal_position" {
                            DataType::Int64
                        } else {
                            DataType::Utf8
                        },
                        false,
                    )
                })
                .collect(),
        )
    }

    pub(super) fn snapshot(
        &self,
        ctx: &SessionContext,
        name: &str,
    ) -> exn::Result<MemoryTableSource, DataFrameError> {
        let text = ScalarValue::Utf8;
        let mut rows = Vec::new();
        if matches!(self, Self::Schemata) {
            for (catalog, schema) in ctx.catalog_schemas(None)? {
                rows.push(vec![text(catalog), text(schema)]);
            }
        } else {
            // Each mount is resolved under this caller's location and credential policy.
            for (parts, schema) in ctx.catalog_metadata().tables {
                let Some((table, path)) = parts.split_last() else {
                    continue;
                };
                let (catalog, namespace) = match path.split_first() {
                    Some((catalog, [])) => (catalog.as_str(), "default".to_owned()),
                    Some((catalog, namespaces)) => (catalog.as_str(), namespaces.join(".")),
                    None => ("memory", "default".to_owned()),
                };
                let identifier = || {
                    vec![
                        text(catalog.to_owned()),
                        text(namespace.clone()),
                        text(table.to_owned()),
                    ]
                };
                if matches!(self, Self::Tables) {
                    let mut row = identifier();
                    let temporary = path.is_empty()
                        && ctx
                            .sink_targets
                            .get(table)
                            .is_some_and(|target| target.format == goose_ir::SinkFormat::Memory);
                    row.push(text(
                        if temporary {
                            "LOCAL TEMPORARY"
                        } else {
                            "BASE TABLE"
                        }
                        .into(),
                    ));
                    rows.push(row);
                } else {
                    for (index, field) in schema.fields().iter().enumerate() {
                        let mut row = identifier();
                        row.extend([
                            text(field.name.clone()),
                            ScalarValue::Int64(index as i64 + 1),
                            text(format_ir_data_type(&field.data_type)),
                            text(if field.nullable { "YES" } else { "NO" }.into()),
                        ]);
                        rows.push(row);
                    }
                }
            }
        }
        let schema = self.schema();
        let batch = rows_batch(&schema, rows)?;
        Ok(MemoryTableSource::new(name, schema, vec![batch]))
    }
}

impl SessionContext {
    /// Returns a query-local catalog containing just the referenced metadata views.
    /// Schema-only planning never enumerates a mount.
    pub fn catalog_for_plan_tables(
        &self,
        tables: &[String],
        schema_only: bool,
    ) -> exn::Result<HashMap<String, Arc<dyn TableSource>>, DataFrameError> {
        let mut catalog = self.effective_catalog();
        for name in tables {
            if let Some(view) = InformationView::named(name) {
                let source = if schema_only {
                    MemoryTableSource::new(name, view.schema(), Vec::new())
                } else {
                    view.snapshot(self, name)?
                };
                catalog.insert(name.clone(), Arc::new(source));
            }
        }
        Ok(catalog)
    }

    pub(super) fn catalog_schemas(
        &self,
        database: Option<&str>,
    ) -> exn::Result<BTreeSet<(String, String)>, DataFrameError> {
        let mut schemas = BTreeSet::new();
        let mut found = false;
        let mounts = self.runtime.mounts();
        for mount in mounts
            .catalogs()
            .filter(|m| database.is_none_or(|db| db == m.alias))
        {
            found = true;
            let namespaces = (|| {
                mount.check_caller(self.caller.as_ref())?;
                Ok(match mount.kind {
                    MountKind::IcebergDirectory => {
                        let catalog = goose_io::iceberg::directory_catalog::DirectoryCatalog::open(
                            &mount.source,
                            self.mount_credentials(mount, &mount.source)?,
                        )?;
                        catalog
                            .tables()?
                            .into_iter()
                            .map(|t| t.identifier.namespace.join("."))
                            .collect()
                    }
                    MountKind::IcebergRest => {
                        let client =
                            mount.rest_client_for(self.runtime.secrets(), self.caller.as_ref())?;
                        goose_io::run_io(async move { client.list_namespaces().await })?
                            .into_iter()
                            .map(|parts| parts.join("."))
                            .collect()
                    }
                    MountKind::Sample if mount.sample().is_none() => SampleDataset::ALL
                        .into_iter()
                        .map(|d| d.as_str().to_owned())
                        .collect(),
                    _ => vec!["default".to_owned()],
                })
            })();
            match namespaces {
                Ok(names) => schemas.extend(names.into_iter().map(|ns| (mount.alias.clone(), ns))),
                Err(error) if database.is_some() => return Err(DataFrameError::from_io(error)),
                Err(_) => continue,
            }
        }
        if database.is_none_or(|db| db == "memory")
            && self.table_storage.iter().any(|(name, storage)| {
                matches!(storage, TableStorageOwnership::Memory)
                    || self.runtime_mount_for_table(name).is_none()
            })
        {
            found = true;
            schemas.insert(("memory".into(), "default".into()));
        }
        if let Some(db) = database.filter(|_| !found) {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Unknown catalog '{db}'"
            )));
        }
        Ok(schemas)
    }
}
