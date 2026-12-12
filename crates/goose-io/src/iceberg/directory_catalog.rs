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

//! Named Iceberg tables in one warehouse. DDL changes the names index.
//! Snapshot commits only compare and replace the pointer for the selected table.

mod storage;

use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use storage::CatalogStorage;
use storage::Object;
use storage::canonical;

use super::rest_client::TableIdentifier;
use crate::IoError;
use crate::credentials::StorageCredentials;

/// An index entry survives renames. A new table at an old name gets a fresh ID.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct NamedTable {
    pub identifier: TableIdentifier,
    pub location: String,
    pub table_uuid: String,
}

#[derive(Default, Deserialize, Serialize)]
struct Names {
    generation: u64,
    tables: Vec<NamedTable>,
}

/// A metadata location and revision pinned together at planning time.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TableRevision {
    pub metadata_location: String,
    pub commit_id: String,
    generation: u64,
    parent: Option<String>,
    dropped: bool,
}

/// A directory catalog uses one conditional publication point per Iceberg table.
pub struct DirectoryCatalog {
    store: CatalogStorage,
}

const NAMES: &str = "names.json";

impl DirectoryCatalog {
    pub fn open(warehouse: &str, credentials: StorageCredentials) -> exn::Result<Self, IoError> {
        Ok(Self {
            store: CatalogStorage::open(warehouse, credentials)?,
        })
    }

    /// Computes a portable warehouse child for each identifier component.
    pub fn default_location(warehouse: &str, id: &TableIdentifier) -> String {
        let mut path = warehouse.trim_end_matches('/').to_owned();
        for component in id.namespace.iter().chain([&id.name]) {
            path.push('/');
            for byte in location_key(component).bytes() {
                if byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
                {
                    path.push(char::from(byte));
                } else {
                    use std::fmt::Write;
                    write!(path, "~{byte:02x}").expect("writing to a String");
                }
            }
        }
        path
    }

    /// Validates the physical target before any worker stages files at this location.
    pub fn bind_write(
        &self,
        id: &TableIdentifier,
        location: &str,
        replace: bool,
    ) -> exn::Result<goose_ir::plan::IcebergCatalogWrite, IoError> {
        check_name(id)?;
        let location = canonical(location)?;
        self.check_write_root(&location)?;
        let base = match self.lookup(id)? {
            Some((entry, head)) if replace && entry.location == location => {
                Some((head.commit_id, head.metadata_location))
            }
            Some(_) => exn::bail!(IoError::cas_conflict(
                "Table already exists at its registered location"
            )),
            None => {
                let key = location_key(&location);
                for entry in self.entries()? {
                    if intersects(&key, &location_key(&entry.location))
                        && !self.read_head(&entry)?.dropped
                    {
                        exn::bail!(IoError::cas_conflict(format!(
                            "Location already registered to {}",
                            entry.identifier.name
                        )));
                    }
                }
                self.store.check_empty_table_root(&location)?;
                None
            }
        };
        Ok(goose_ir::plan::IcebergCatalogWrite {
            warehouse: self.store.root().to_owned(),
            namespace: id.namespace.clone(),
            name: id.name.clone(),
            base,
        })
    }

    fn check_write_root(&self, root: &str) -> exn::Result<(), IoError> {
        self.check_warehouse_location(root)?;
        for child in ["metadata", "data"] {
            let candidate = crate::child_uri(root, child);
            if canonical(&candidate)? != candidate {
                exn::bail!(IoError::access_denied(
                    "Catalog table data and metadata directories must stay under the registered root"
                ));
            }
        }
        Ok(())
    }

    pub fn tables(&self) -> exn::Result<Vec<NamedTable>, IoError> {
        let mut visible = Vec::new();
        for entry in self.entries()? {
            if !self.read_head(&entry)?.dropped {
                visible.push(entry);
            }
        }
        Ok(visible)
    }

    fn entries(&self) -> exn::Result<Vec<NamedTable>, IoError> {
        Ok(self
            .store
            .get(NAMES)?
            .as_ref()
            .map(decode::<Names>)
            .transpose()?
            .unwrap_or_default()
            .tables)
    }

    fn names(&self) -> exn::Result<(Option<Object>, Names), IoError> {
        let object = self.store.get_for_update(NAMES)?;
        let names = object.as_ref().map(decode).transpose()?.unwrap_or_default();
        Ok((object, names))
    }

    /// Registers an existing table root or pins an explicitly named metadata revision.
    /// The supplied metadata identifies the physical table, including for imports.
    pub fn register(
        &self,
        identifier: TableIdentifier,
        source: &str,
    ) -> exn::Result<NamedTable, IoError> {
        check_name(&identifier)?;
        let source = canonical(source)?;
        self.check_warehouse_location(&source)?;
        let (metadata_location, metadata) = if source.ends_with(".metadata.json") {
            (source.clone(), self.store.metadata(&source)?)
        } else {
            let (path, metadata) = self.store.discover_metadata(&source)?;
            self.check_warehouse_location(&path)?;
            if canonical(&metadata.location)? != source {
                exn::bail!(IoError::invalid_sql(
                    "Iceberg metadata belongs to another table root"
                ));
            }
            (path, metadata)
        };
        let location = canonical(&metadata.location)?;
        self.check_warehouse_location(&location)?;
        check_metadata_location(&location, &metadata_location)?;
        let table = NamedTable {
            identifier,
            location,
            table_uuid: metadata.table_uuid,
        };
        check_id(&table.table_uuid)?;
        let (before, mut names) = self.names()?;
        let folded = location_key(&table.location);
        let mut retired = Vec::new();
        for existing in &names.tables {
            let same_name = same_name(&existing.identifier, &table.identifier);
            let same_uuid = existing.table_uuid == table.table_uuid;
            if !same_name && !same_uuid && !intersects(&location_key(&existing.location), &folded) {
                continue;
            }
            let head = self.read_head(existing)?;
            if head.dropped && !same_uuid {
                // DROP froze this UUID before it could unlink the name. This
                // names-index CAS can finish that unlink and publish the new UUID.
                retired.push(existing.table_uuid.clone());
                continue;
            }
            if same_name && same_uuid && existing.location == table.location && !head.dropped {
                return Ok(existing.clone());
            }
            exn::bail!(IoError::cas_conflict(format!(
                "Name or location already registered to {}",
                existing.identifier.name
            )));
        }
        names.tables.retain(|t| !retired.contains(&t.table_uuid));
        let initial = TableRevision {
            metadata_location,
            commit_id: crate::new_run_id(),
            generation: 0,
            parent: None,
            dropped: false,
        };
        let pointer = pointer_key(&table)?;
        if let Err(error) = self.store.replace(&pointer, None, encode(&initial)?) {
            // A previous attempt may have initialized this UUID, then lost the
            // independent names-index race. Reuse its initial metadata pin.
            let existing = self
                .store
                .get(&pointer)?
                .as_ref()
                .map(decode::<TableRevision>)
                .transpose()?;
            if !existing.is_some_and(|p| {
                p.generation == 0 && !p.dropped && p.metadata_location == initial.metadata_location
            }) {
                return Err(error);
            }
        }
        names.tables.push(table.clone());
        if let Err(error) = self.publish_names(before.as_ref(), &mut names) {
            // A successful conditional write can lose its response.
            let observed = self.lookup(&table.identifier)?;
            if !observed.is_some_and(|(entry, _)| {
                entry.table_uuid == table.table_uuid && entry.location == table.location
            }) {
                return Err(error);
            }
        }
        Ok(table)
    }

    pub fn lookup(
        &self,
        identifier: &TableIdentifier,
    ) -> exn::Result<Option<(NamedTable, TableRevision)>, IoError> {
        let Some(table) = self
            .entries()?
            .into_iter()
            .find(|t| same_name(&t.identifier, identifier))
        else {
            return Ok(None);
        };
        let head = self.read_head(&table)?;
        self.check_warehouse_location(&table.location)?;
        self.check_warehouse_location(&canonical(&head.metadata_location)?)?;
        check_metadata_location(&table.location, &head.metadata_location)?;
        Ok((!head.dropped).then_some((table, head)))
    }

    pub fn rename(&self, old: &NamedTable, name: TableIdentifier) -> exn::Result<(), IoError> {
        check_name(&name)?;
        let (before, mut names) = self.names()?;
        if names
            .tables
            .iter()
            .any(|t| same_name(&t.identifier, &name) && t.table_uuid != old.table_uuid)
        {
            exn::bail!(IoError::cas_conflict(format!(
                "Table {} already exists",
                name.name
            )));
        }
        let entry = names
            .tables
            .iter_mut()
            .find(|t| t.table_uuid == old.table_uuid)
            .ok_or_else(|| IoError::cas_conflict("Table was renamed or dropped"))?;
        let head = self.read_head(entry)?;
        if head.dropped {
            exn::bail!(IoError::cas_conflict("Table is being dropped"));
        }
        if same_name(&entry.identifier, &name) {
            return Ok(());
        }
        if !same_name(&entry.identifier, &old.identifier) {
            exn::bail!(IoError::cas_conflict("Table was renamed"));
        }
        entry.identifier = name;
        self.publish_names(before.as_ref(), &mut names)
    }

    pub fn commit(
        &self,
        table: &NamedTable,
        base: &TableRevision,
        metadata_location: &str,
        commit_id: &str,
    ) -> exn::Result<TableRevision, IoError> {
        let location = canonical(metadata_location)?;
        self.check_warehouse_location(&location)?;
        check_metadata_location(&table.location, &location)?;
        let metadata = self.store.metadata(&location)?;
        if metadata.table_uuid != table.table_uuid
            || canonical(&metadata.location)? != table.location
        {
            exn::bail!(IoError::invalid_sql(
                "Iceberg metadata belongs to a different table"
            ));
        }
        self.advance(table, base, location, commit_id, false)
    }

    pub fn drop_table(
        &self,
        table: &NamedTable,
        base: &TableRevision,
        commit_id: &str,
    ) -> exn::Result<(), IoError> {
        self.advance(table, base, base.metadata_location.clone(), commit_id, true)?;
        let (before, mut names) = self.names()?;
        let Some(index) = names
            .tables
            .iter()
            .position(|t| t.table_uuid == table.table_uuid)
        else {
            return Ok(());
        };
        names.tables.remove(index);
        self.publish_names(before.as_ref(), &mut names)
    }

    fn advance(
        &self,
        table: &NamedTable,
        base: &TableRevision,
        location: String,
        commit_id: &str,
        dropped: bool,
    ) -> exn::Result<TableRevision, IoError> {
        check_id(commit_id)?;
        let (before, head) = self.head(table)?;
        let next = TableRevision {
            metadata_location: location,
            commit_id: commit_id.to_owned(),
            generation: base
                .generation
                .checked_add(1)
                .ok_or_else(|| IoError::internal("Iceberg pointer generation exhausted"))?,
            parent: Some(base.commit_id.clone()),
            dropped,
        };
        if head != *base {
            if self.published(table, head, &next)? {
                return Ok(next);
            }
            exn::bail!(IoError::cas_conflict(
                "Iceberg table pointer changed before commit"
            ));
        }
        if base.dropped
            || commit_id == base.commit_id
            || self.store.get(&history_key(table, commit_id)?)?.is_some()
        {
            exn::bail!(IoError::cas_conflict(
                "Inactive Iceberg table or reused commit identifier"
            ));
        }
        // Preserve the parent *before* replacing the head. Children racing from
        // the same read pin write the same immutable record.
        let history = history_key(table, &base.commit_id)?;
        if let Err(e) = self.store.replace(&history, None, encode(base)?)
            && self
                .store
                .get(&history)?
                .as_ref()
                .map(decode::<TableRevision>)
                .transpose()?
                .as_ref()
                != Some(base)
        {
            return Err(e);
        }
        match self
            .store
            .replace(&pointer_key(table)?, Some(&before), encode(&next)?)
        {
            Ok(()) => Ok(next),
            Err(e) => {
                if self.published(table, self.read_head(table)?, &next)? {
                    Ok(next)
                } else {
                    Err(e)
                }
            }
        }
    }

    fn published(
        &self,
        table: &NamedTable,
        mut observed: TableRevision,
        proposed: &TableRevision,
    ) -> exn::Result<bool, IoError> {
        while observed.generation > proposed.generation {
            let parent = observed
                .parent
                .as_deref()
                .ok_or_else(|| IoError::data_corruption("Missing Iceberg parent commit"))?;
            let object = self
                .store
                .get(&history_key(table, parent)?)?
                .ok_or_else(|| IoError::data_corruption("Missing Iceberg commit record"))?;
            let record: TableRevision = decode(&object)?;
            if record.commit_id != parent
                || record.generation.checked_add(1) != Some(observed.generation)
            {
                exn::bail!(IoError::data_corruption("Invalid Iceberg commit history"));
            }
            observed = record;
        }
        Ok(&observed == proposed)
    }

    fn read_head(&self, table: &NamedTable) -> exn::Result<TableRevision, IoError> {
        let object = self.store.get(&pointer_key(table)?)?.ok_or_else(|| {
            IoError::data_corruption("Registered Iceberg table has no current pointer")
        })?;
        decode(&object)
    }

    fn head(&self, table: &NamedTable) -> exn::Result<(Object, TableRevision), IoError> {
        let object = self
            .store
            .get_for_update(&pointer_key(table)?)?
            .ok_or_else(|| {
                IoError::data_corruption("Registered Iceberg table has no current pointer")
            })?;
        let head = decode(&object)?;
        Ok((object, head))
    }

    fn publish_names(
        &self,
        before: Option<&Object>,
        names: &mut Names,
    ) -> exn::Result<(), IoError> {
        names.generation = names
            .generation
            .checked_add(1)
            .ok_or_else(|| IoError::internal("Iceberg names generation exhausted"))?;
        self.store.replace(NAMES, before, encode(names)?)
    }

    fn check_warehouse_location(&self, location: &str) -> exn::Result<(), IoError> {
        let root = self.store.root().trim_end_matches('/');
        let relative = location
            .strip_prefix(root)
            .and_then(|s| s.strip_prefix('/'))
            .filter(|s| !s.is_empty());
        if relative.is_none_or(|s| {
            s.split('/')
                .next()
                .is_some_and(|v| v.eq_ignore_ascii_case("_goose_catalog"))
        }) {
            exn::bail!(IoError::invalid_sql(
                "Table location must be inside the Iceberg warehouse and outside its catalog directory"
            ));
        }
        Ok(())
    }
}

pub(super) fn pinned_write_metadata(
    root: &str,
    metadata: &str,
    credentials: &StorageCredentials,
) -> exn::Result<super::metadata::IcebergTableMetadata, IoError> {
    let root = canonical(root)?;
    let path = canonical(metadata)?;
    check_metadata_location(&root, &path)?;
    CatalogStorage::open(&root, credentials.clone())?.metadata(&path)
}

pub(super) struct CatalogCommit {
    catalog: DirectoryCatalog,
    identifier: TableIdentifier,
    root: String,
    previous: Option<(NamedTable, TableRevision)>,
}

impl CatalogCommit {
    pub fn open(
        target: &goose_ir::plan::IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let catalog = DirectoryCatalog::open(&target.warehouse, credentials.clone())?;
        let identifier = TableIdentifier {
            namespace: target.namespace.clone(),
            name: target.name.clone(),
        };
        let root = canonical(location)?;
        catalog.check_write_root(&root)?;
        let previous = catalog.lookup(&identifier)?;
        let matches = match (&previous, &target.base) {
            (None, None) => true,
            (Some((entry, head)), Some((id, metadata))) => {
                entry.location == root
                    && head.commit_id == *id
                    && head.metadata_location == *metadata
            }
            _ => false,
        };
        if !matches {
            exn::bail!(IoError::cas_conflict(
                "Iceberg catalog table changed since binding"
            ));
        }
        Ok(Self {
            catalog,
            identifier,
            root,
            previous,
        })
    }

    pub fn existing(
        &self,
    ) -> exn::Result<Option<(u64, String, super::metadata::IcebergTableMetadata)>, IoError> {
        self.previous
            .as_ref()
            .map(|(_, head)| {
                let meta = self.catalog.store.metadata(&head.metadata_location)?;
                let uri = if crate::is_remote_uri(&head.metadata_location) {
                    head.metadata_location.clone()
                } else {
                    super::metadata::path_to_file_uri(std::path::Path::new(
                        &head.metadata_location,
                    ))?
                };
                let version = head
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| IoError::overflow("Iceberg catalog generation exhausted"))?;
                Ok((version, uri, meta))
            })
            .transpose()
    }

    pub fn publish(&self, commit_id: &str, bytes: Vec<u8>) -> exn::Result<String, IoError> {
        check_id(commit_id)?;
        let key = crate::child_uri(
            &self.root,
            &format!("metadata/catalog-{commit_id}.metadata.json"),
        );
        self.catalog.store.write_immutable_metadata(&key, bytes)?;
        if let Some((entry, head)) = &self.previous {
            self.catalog.commit(entry, head, &key, commit_id)?;
        } else {
            self.catalog.register(self.identifier.clone(), &key)?;
        }
        Ok(key)
    }
}

fn same_name(a: &TableIdentifier, b: &TableIdentifier) -> bool {
    a.namespace == b.namespace && a.name == b.name
}
fn check_name(name: &TableIdentifier) -> exn::Result<(), IoError> {
    if name
        .namespace
        .iter()
        .chain([&name.name])
        .any(|s| s.is_empty() || s.contains('\0') || matches!(s.as_str(), "." | ".."))
    {
        exn::bail!(IoError::invalid_sql("Invalid Iceberg table name"));
    }
    Ok(())
}

fn check_id(id: &str) -> exn::Result<(), IoError> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        exn::bail!(IoError::invalid_sql(
            "Invalid Iceberg table or commit identifier"
        ));
    }
    Ok(())
}

fn pointer_key(table: &NamedTable) -> exn::Result<String, IoError> {
    check_id(&table.table_uuid)?;
    Ok(format!("tables/{}/current.json", table.table_uuid))
}
fn history_key(table: &NamedTable, id: &str) -> exn::Result<String, IoError> {
    check_id(&table.table_uuid)?;
    check_id(id)?;
    Ok(format!("tables/{}/history/{id}.json", table.table_uuid))
}
fn location_key(path: &str) -> String {
    icu_normalizer::ComposingNormalizerBorrowed::new_nfc()
        .normalize(&path.to_lowercase())
        .into_owned()
}

fn intersects(a: &str, b: &str) -> bool {
    a == b
        || a.strip_prefix(b).is_some_and(|s| s.starts_with('/'))
        || b.strip_prefix(a).is_some_and(|s| s.starts_with('/'))
}
fn check_metadata_location(root: &str, location: &str) -> exn::Result<(), IoError> {
    let relative = location
        .strip_prefix(root)
        .and_then(|s| s.strip_prefix("/metadata/"));
    if relative.is_none_or(str::is_empty) || !location.ends_with(".metadata.json") {
        exn::bail!(IoError::invalid_sql(
            "Iceberg metadata file is outside the table metadata directory"
        ));
    }
    Ok(())
}
fn encode<T: Serialize>(value: &T) -> exn::Result<Vec<u8>, IoError> {
    serde_json::to_vec(value)
        .map_err(|e| IoError::internal(format!("Cannot encode Iceberg catalog object: {e}")).into())
}
fn decode<T: DeserializeOwned>(value: &Object) -> exn::Result<T, IoError> {
    serde_json::from_slice(&value.bytes).map_err(|e| {
        IoError::data_corruption(format!("Invalid Iceberg catalog object: {e}")).into()
    })
}

#[cfg(test)]
mod tests;
