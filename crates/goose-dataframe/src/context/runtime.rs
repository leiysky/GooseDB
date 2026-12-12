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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use goose_io::GooseDb;
use goose_io::IcebergTableSource;
use goose_io::IoError;
use goose_io::child_uri;
use goose_io::credentials::StorageCredentials;
use goose_io::iceberg::rest_client::TableIdentifier;
use goose_io::mounts::MountKind;
use goose_io::mounts::MountRegistry;
use goose_io::mounts::MountSpec;
use goose_io::sample::SampleDataset;
use goose_io::sample::SampleMountSpec;
use goose_io::secrets::SecretRegistry;
use goose_io::workspace::WorkspaceParseMode;
use goose_io::workspace::WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_sql::ContextStatement;
use goose_vector::TableSource;

use super::SessionContext;
use super::SqlOutput;
use crate::DataFrameError;

#[derive(Clone, Default)]
pub struct RuntimeContext {
    mounts: MountRegistry,
    secrets: SecretRegistry,
    database: Option<String>,
    namespace: Option<String>,
    settings: BTreeMap<String, String>,
    stage_mode: Option<goose_ir::StageExecutionMode>,
    workspace: WorkspaceSpec,
}

impl std::fmt::Debug for RuntimeContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeContext")
            .field("database", &self.database)
            .field("namespace", &self.namespace)
            .field("mounts", &self.mounts)
            .field("secrets", &self.secrets)
            .field("setting_count", &self.settings.len())
            .finish()
    }
}

impl RuntimeContext {
    pub fn read_limits(&self) -> exn::Result<goose_vector::ReadLimits, goose_io::IoError> {
        self.workspace.read_limits()
    }

    pub fn mounts(&self) -> &MountRegistry {
        &self.mounts
    }

    pub fn secrets(&self) -> &SecretRegistry {
        &self.secrets
    }

    pub fn database(&self) -> Option<&str> {
        self.database.as_deref()
    }

    pub fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }

    pub fn settings(&self) -> &BTreeMap<String, String> {
        &self.settings
    }

    pub fn setting(&self, key: &str) -> Option<&str> {
        self.settings.get(key).map(String::as_str)
    }

    fn name_parts<'a>(
        &'a self,
        name: &'a str,
    ) -> Option<(&'a MountSpec, Option<&'a str>, &'a str)> {
        if name.contains(['/', '\\', ':']) {
            return None;
        }
        self.qualified_name_parts(name.split('.'))
    }

    fn qualified_name_parts<'a>(
        &'a self,
        mut parts: impl Iterator<Item = &'a str>,
    ) -> Option<(&'a MountSpec, Option<&'a str>, &'a str)> {
        let first = parts.next()?;
        match (parts.next(), parts.next(), parts.next()) {
            (None, None, None) => Some((
                self.mounts.resolve(self.database()?)?,
                self.namespace(),
                first,
            )),
            (Some(table), None, None) => {
                if let Some(mount) = self.mounts.resolve(first) {
                    Some((mount, None, table))
                } else {
                    Some((self.mounts.resolve(self.database()?)?, Some(first), table))
                }
            }
            (Some(ns), Some(table), None) => Some((self.mounts.resolve(first)?, Some(ns), table)),
            _ => None,
        }
    }
}

pub(super) fn directory_table_id(namespace: Option<&str>, name: &str) -> TableIdentifier {
    TableIdentifier {
        namespace: namespace
            .unwrap_or("default")
            .split('\x1f')
            .map(str::to_owned)
            .collect(),
        name: name.to_owned(),
    }
}

/// A resolved table with the storage authority of its mount.
pub struct MountedTable {
    pub source: Arc<dyn TableSource>,
    pub location: String,
    pub credentials: StorageCredentials,
}

impl SessionContext {
    /// Snapshots the context shared by new sessions and embedded handles.
    pub fn runtime_context(&self) -> Arc<RuntimeContext> {
        self.runtime.clone()
    }

    pub fn with_runtime_context(mut self, runtime: Arc<RuntimeContext>) -> Self {
        self.workspace_baseline = None;
        self.config.stage_execution_mode = runtime.stage_mode.unwrap_or(self.base_stage_mode);
        self.runtime = runtime;
        self.clear_adhoc_sources();
        self
    }

    pub(crate) fn install_database_mount(&mut self, mount: MountSpec) {
        Arc::make_mut(&mut self.runtime).mounts.insert(mount);
    }

    /// Disallows session SQL from using the host credential or filesystem authority.
    pub fn with_restricted_runtime(mut self, restricted: bool) -> Self {
        self.workspace_baseline = restricted.then(|| self.runtime.clone());
        if restricted {
            Arc::make_mut(&mut self.runtime).workspace = WorkspaceSpec::default();
        }
        self.restricted_runtime = restricted;
        self
    }

    pub fn credentials_for_location(
        &self,
        location: &str,
    ) -> exn::Result<StorageCredentials, IoError> {
        let _context = self.enter_context();
        self.storage_credentials(location, self.restricted_runtime)
    }

    fn storage_credentials(
        &self,
        location: &str,
        restricted: bool,
    ) -> exn::Result<StorageCredentials, IoError> {
        let credentials = self
            .runtime
            .secrets
            .for_object_location(location, restricted)
            .map(|secret| secret.storage_credentials(location))
            .transpose()?
            .unwrap_or_else(|| self.default_credentials());
        Ok(credentials.with_location_policy(self.location_policy().clone()))
    }

    pub fn credentials_for_sink(
        &self,
        location: &str,
        table: Option<&str>,
    ) -> exn::Result<StorageCredentials, IoError> {
        let _context = self.enter_context();
        if let Some((mount, _, _)) = table.and_then(|name| self.runtime.name_parts(name)) {
            if mount.kind == MountKind::IcebergDirectory {
                if !location_within_directory(&mount.source, location) {
                    exn::bail!(IoError::access_denied(
                        "Table location is outside its Iceberg mount"
                    ));
                }
                // The publisher accesses both the table and its pointer at the warehouse root.
                return self.mount_credentials(mount, &mount.source);
            }
            if goose_io::same_storage_location(location, &mount.source)
                || (mount.kind == MountKind::Directory
                    && location_within_directory(&mount.source, location))
            {
                return self.mount_credentials(mount, location);
            }
        }
        self.credentials_for_location(location)
    }

    pub(crate) fn mount_credentials(
        &self,
        mount: &MountSpec,
        location: &str,
    ) -> exn::Result<StorageCredentials, IoError> {
        mount.check_caller(self.caller.as_ref())?;
        if mount.is_delegated() {
            let grant = mount.delegated_storage(self.caller.as_ref(), location)?;
            return Ok(grant.with_location_policy(self.location_policy().clone()));
        }
        let Some(secret_name) = &mount.secret_name else {
            return self.storage_credentials(location, mount.is_confined());
        };
        let secret = self
            .runtime
            .secrets
            .get(secret_name)
            .ok_or_else(|| IoError::auth_required("Mount secret no longer exists"))?;
        Ok(secret
            .storage_credentials(location)?
            .with_location_policy(self.location_policy().clone()))
    }

    pub(crate) fn mounted_table(
        &self,
        name: &str,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, IoError> {
        let Some((mount, namespace, table)) = self.runtime.name_parts(name) else {
            return Ok(None);
        };
        Ok(self
            .resolve_mount_table(mount, namespace, table, name)?
            .map(|table| table.source))
    }

    /// Resolves one table in an attached mount without adding it to the session catalog.
    pub fn inspect_mount_table(
        &self,
        database: &str,
        namespace: Option<&str>,
        table: &str,
        name: &str,
    ) -> exn::Result<Option<MountedTable>, IoError> {
        let _context = self.enter_context();
        let mount = self
            .runtime
            .mounts
            .resolve(database)
            .ok_or_else(|| IoError::table_not_found("Database is not attached"))?;
        self.resolve_mount_table(mount, namespace, table, name)
    }

    fn resolve_mount_table(
        &self,
        mount: &MountSpec,
        namespace: Option<&str>,
        table: &str,
        name: &str,
    ) -> exn::Result<Option<MountedTable>, IoError> {
        mount.check_caller(self.caller.as_ref())?;
        let (source, location, credentials): (Arc<dyn TableSource>, _, _) = match mount.kind {
            MountKind::Sample => {
                let (sample, location) = match (mount.sample(), namespace) {
                    (Some(sample), None | Some("main" | "default")) => {
                        (sample, mount.public_source())
                    }
                    (None, Some(dataset)) => {
                        let Ok(dataset) = SampleDataset::parse(dataset) else {
                            return Ok(None);
                        };
                        let sample = SampleMountSpec::for_dataset(dataset);
                        (sample, sample.uri())
                    }
                    _ => return Ok(None),
                };
                let source = match sample.open(name, table) {
                    Ok(source) => source,
                    Err(error) if error.code == ErrorCode::TableNotFound => return Ok(None),
                    Err(error) => return Err(error),
                };
                (Arc::new(source), location, StorageCredentials::default())
            }
            MountKind::Goose => {
                if namespace.is_some_and(|ns| ns != "main" && ns != "default") {
                    return Ok(None);
                }
                let credentials = self.mount_credentials(mount, &mount.source)?;
                let db = match GooseDb::inspect_location(&mount.source, credentials.clone()) {
                    Ok(database) => database,
                    Err(error) if error.code == ErrorCode::TableNotFound => return Ok(None),
                    Err(error) => return Err(error),
                };
                let source = match db.open_table(name, Some(table)) {
                    Ok(source) => source,
                    Err(error) if error.code == ErrorCode::TableNotFound => return Ok(None),
                    Err(error) => return Err(error),
                };
                (Arc::new(source), mount.source.clone(), credentials)
            }
            MountKind::Directory => {
                let Some(location) = self.find_directory_table(mount, namespace, table)? else {
                    return Ok(None);
                };
                let credentials = self.mount_credentials(mount, &location)?;
                let source = goose_io::open_any_location_with_registry(
                    name,
                    &location,
                    credentials.clone(),
                    &self.format_registry,
                )?;
                (source, location, credentials)
            }
            MountKind::IcebergDirectory => {
                let credentials = self.mount_credentials(mount, &mount.source)?;
                let catalog = goose_io::iceberg::directory_catalog::DirectoryCatalog::open(
                    &mount.source,
                    credentials.clone(),
                )?;
                let identifier = directory_table_id(namespace, table);
                let Some((_, revision)) = catalog.lookup(&identifier)? else {
                    return Ok(None);
                };
                let location = revision.metadata_location;
                let source =
                    IcebergTableSource::open_location(name, &location, None, credentials.clone())?;
                (Arc::new(source), location, credentials)
            }
            MountKind::IcebergRest => {
                let client = mount.rest_client_for(&self.runtime.secrets, self.caller.as_ref())?;
                let ns_owned = namespace.unwrap_or("default").to_owned();
                let table_owned = table.to_owned();
                let found = goose_io::run_io(async move {
                    client.load_registration(&ns_owned, &table_owned).await
                });
                let (location, grants) = match found {
                    Ok(value) => value,
                    Err(err) if err.code == ErrorCode::TableNotFound => return Ok(None),
                    Err(err) => return Err(err),
                };
                self.location_policy().check_read_path(&location)?;
                if mount.is_delegated() {
                    if grants.is_empty() || !goose_io::is_remote_uri(&location) {
                        exn::bail!(IoError::auth_required(
                            "Delegated catalog requires table-scoped storage credentials"
                        ));
                    }
                    grants.lookup_location_now(&location)?;
                }
                let grants = if grants.is_empty() {
                    self.storage_credentials(&location, mount.is_confined())?
                } else {
                    grants.with_location_policy(self.location_policy().clone())
                };
                let source =
                    IcebergTableSource::open_location(name, &location, None, grants.clone())?;
                (Arc::new(source), location, grants)
            }
        };
        Ok(Some(MountedTable {
            source,
            location,
            credentials,
        }))
    }

    fn find_directory_table(
        &self,
        mount: &MountSpec,
        namespace: Option<&str>,
        table: &str,
    ) -> exn::Result<Option<String>, IoError> {
        let root = namespace
            .map(|ns| safe_child(&mount.source, ns))
            .transpose()?;
        let location = safe_child(root.as_deref().unwrap_or(&mount.source), table)?;
        if !goose_io::is_remote_uri(&location) {
            self.location_policy().check_read_path(&location)?;
            if goose_io::local_path_from_location(&location)?.exists() {
                return Ok(Some(location));
            }
        } else {
            match goose_io::open_any_location_with_registry(
                table,
                &location,
                self.mount_credentials(mount, &location)?,
                &self.format_registry,
            ) {
                Ok(_) => return Ok(Some(location)),
                Err(err) if err.code == ErrorCode::TableNotFound => {}
                Err(err) => return Err(err),
            }
        }
        let custom = self.format_registry.extensions();
        for extension in ["parquet", "csv", "tsv", "jsonl", "ndjson", "goose"]
            .into_iter()
            .chain(custom.iter().map(String::as_str))
        {
            let candidate = format!("{location}.{extension}");
            if goose_io::is_remote_uri(&candidate) {
                use goose_io::ObjectStore;
                let store = goose_io::OpenDalObjectStore::from_uri(
                    &candidate,
                    self.mount_credentials(mount, &candidate)?,
                )?;
                let candidate_check = candidate.clone();
                match goose_io::run_io(async move { store.file_len(&candidate_check).await }) {
                    Ok(_) => return Ok(Some(candidate)),
                    Err(err) if err.code == ErrorCode::TableNotFound => {}
                    Err(err) => return Err(err),
                }
            } else {
                self.location_policy().check_read_path(&candidate)?;
                if goose_io::local_path_from_location(&candidate)?.is_file() {
                    return Ok(Some(candidate));
                }
            }
        }
        Ok(None)
    }

    pub(crate) fn catalog_metadata(&self) -> crate::CatalogMetadata {
        let _context = self.enter_context();
        let mut metadata = crate::CatalogMetadata::default();
        let mut registered = self.catalog.clone();
        for mount in self.runtime.mounts.catalogs() {
            metadata.databases.push(mount.alias.clone());
            let Ok(tables) = self.list_mounted_tables(&mount.alias, None) else {
                continue;
            };
            for (table, namespace) in tables {
                let namespace = (matches!(
                    mount.kind,
                    MountKind::IcebergRest | MountKind::IcebergDirectory
                ) || namespace != "main")
                    .then_some(namespace.as_str());
                let mut parts = vec![mount.alias.clone()];
                if let Some(ns) = namespace {
                    parts.extend(ns.split('\x1f').map(str::to_owned));
                }
                parts.push(table.clone());
                let full = parts.join(".");
                let Ok(Some(resolved)) =
                    self.inspect_mount_table(&mount.alias, namespace, &table, &full)
                else {
                    continue;
                };
                // A write through an active mount can also register its underlying
                // table in the session. Retain independent TEMP and explicit-location tables.
                for key in [&full, &table] {
                    if self.sink_targets.get(key).is_some_and(|target| {
                        target.path == resolved.location
                            && target
                                .options
                                .goose_table
                                .as_ref()
                                .is_none_or(|t| t == &table)
                    }) {
                        registered.remove(key);
                    }
                }
                metadata
                    .tables
                    .insert(parts, resolved.source.schema().clone());
            }
        }
        for (name, source) in registered {
            metadata.tables.insert(vec![name], source.schema().clone());
        }
        metadata
    }

    /// Lists table names and namespaces in one mount. REST namespaces use the catalog separator.
    pub fn list_mounted_tables(
        &self,
        database: &str,
        namespace: Option<&str>,
    ) -> exn::Result<Vec<(String, String)>, IoError> {
        let _context = self.enter_context();
        let mount = self
            .runtime
            .mounts
            .resolve(database)
            .ok_or_else(|| IoError::table_not_found("Database is not attached"))?;
        mount.check_caller(self.caller.as_ref())?;
        let mut names = BTreeSet::new();
        match mount.kind {
            MountKind::Sample => {
                if let Some(sample) = mount.sample() {
                    let ns = namespace.unwrap_or("main");
                    if matches!(ns, "main" | "default") {
                        names.extend(
                            sample
                                .dataset
                                .tables()
                                .iter()
                                .map(|table| ((*table).to_owned(), ns.to_owned())),
                        );
                    }
                } else {
                    let selected = namespace.map(SampleDataset::parse).transpose()?;
                    for dataset in SampleDataset::ALL
                        .into_iter()
                        .filter(|ds| selected.is_none_or(|s| *ds == s))
                    {
                        names.extend(
                            dataset
                                .tables()
                                .iter()
                                .map(|table| ((*table).to_owned(), dataset.as_str().to_owned())),
                        );
                    }
                }
            }
            MountKind::Goose => {
                if namespace.is_some_and(|ns| ns != "main" && ns != "default") {
                    return Ok(Vec::new());
                }
                for (name, _) in GooseDb::inspect_location(
                    &mount.source,
                    self.mount_credentials(mount, &mount.source)?,
                )?
                .tables()?
                {
                    names.insert((name, namespace.unwrap_or("main").to_owned()));
                }
            }
            MountKind::Directory => {
                let root = namespace
                    .map(|ns| safe_child(&mount.source, ns))
                    .transpose()?;
                let root = root.as_deref().unwrap_or(&mount.source);
                self.location_policy().check_read_path(root)?;
                let extensions = self.format_registry.extensions();
                let mut add = |name: &str, is_dir: bool| {
                    let stem = if is_dir {
                        Some(name)
                    } else if let Some((stem, extension)) = name.rsplit_once('.') {
                        let extension = extension.to_ascii_lowercase();
                        (matches!(
                            extension.as_str(),
                            "parquet" | "csv" | "tsv" | "jsonl" | "ndjson" | "goose"
                        ) || extensions.contains(&extension))
                        .then_some(stem)
                    } else {
                        None
                    };
                    if let Some(stem) = stem.filter(|stem| !stem.starts_with(['.', '_'])) {
                        names.insert((stem.to_owned(), namespace.unwrap_or("main").to_owned()));
                    }
                };
                if goose_io::is_remote_uri(root) {
                    let store = goose_io::OpenDalObjectStore::from_uri(
                        root,
                        self.mount_credentials(mount, root)?,
                    )?;
                    let root_owned = root.to_owned();
                    for entry in
                        goose_io::run_io(
                            async move { store.list_entries(&root_owned, false).await },
                        )?
                    {
                        if let Some(name) = entry.uri.trim_end_matches('/').rsplit('/').next() {
                            add(name, entry.is_dir);
                        }
                    }
                } else {
                    let path = goose_io::local_path_from_location(root)?;
                    let entries = std::fs::read_dir(&path)
                        .map_err(|err| goose_io::local_access_error(&path, err))?;
                    for entry in entries {
                        let entry =
                            entry.map_err(|err| goose_io::local_access_error(&path, err))?;
                        self.location_policy()
                            .check_read_path(&entry.path().to_string_lossy())?;
                        let file_type = entry
                            .file_type()
                            .map_err(|err| goose_io::local_access_error(&path, err))?;
                        add(&entry.file_name().to_string_lossy(), file_type.is_dir());
                    }
                }
            }
            MountKind::IcebergDirectory => {
                let catalog = goose_io::iceberg::directory_catalog::DirectoryCatalog::open(
                    &mount.source,
                    self.mount_credentials(mount, &mount.source)?,
                )?;
                for entry in catalog.tables()? {
                    let ns = entry.identifier.namespace.join("\x1f");
                    if namespace.is_none_or(|want| want == ns) {
                        names.insert((entry.identifier.name, ns));
                    }
                }
            }
            MountKind::IcebergRest => {
                let client = mount.rest_client_for(&self.runtime.secrets, self.caller.as_ref())?;
                let namespaces = if let Some(namespace) = namespace {
                    vec![namespace.to_owned()]
                } else {
                    let client_ns = client.clone();
                    goose_io::run_io(async move { client_ns.list_namespaces().await })?
                        .into_iter()
                        .map(|parts| parts.join("\x1f"))
                        .collect()
                };
                for ns in namespaces {
                    let client_tbl = client.clone();
                    for ident in goose_io::run_io(async move { client_tbl.list_tables(&ns).await })?
                    {
                        names.insert((ident.name, ident.namespace.join("\x1f")));
                    }
                }
            }
        }
        Ok(names.into_iter().collect())
    }

    pub fn read_context_statement(
        &self,
        statement: &ContextStatement,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        let schema = statement.result_schema();
        let rows = match statement {
            ContextStatement::ShowDatabases => self
                .runtime
                .mounts
                .catalogs()
                .map(|mount| {
                    vec![
                        ScalarValue::Utf8(mount.alias.clone()),
                        ScalarValue::Utf8(mount.kind.as_str().to_owned()),
                        ScalarValue::Utf8(mount.public_source()),
                        ScalarValue::Boolean(mount.read_only),
                        ScalarValue::Boolean(self.runtime.database.as_ref() == Some(&mount.alias)),
                    ]
                })
                .collect(),
            ContextStatement::ShowSchemas { database } => self
                .catalog_schemas(database.as_deref())?
                .into_iter()
                .map(|(catalog, namespace)| {
                    vec![ScalarValue::Utf8(namespace), ScalarValue::Utf8(catalog)]
                })
                .collect(),
            ContextStatement::ShowTablesFrom {
                database,
                namespace,
            } => self
                .list_mounted_tables(database, namespace.as_deref())
                .map_err(DataFrameError::from_io)?
                .into_iter()
                .map(|(name, namespace)| {
                    vec![
                        ScalarValue::Utf8(name),
                        ScalarValue::Utf8(namespace.replace('\x1f', ".")),
                    ]
                })
                .collect(),
            _ => exn::bail!(DataFrameError::invalid_sql(
                "Session statement requires a mutable SQL session"
            )),
        };
        context_rows(schema, rows)
    }

    pub fn execute_context_statement(
        &mut self,
        statement: ContextStatement,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        let _context = self.enter_context();
        if self.read_only && !statement.allowed_read_only() {
            exn::bail!(DataFrameError::invalid_sql("Read-only SQL session"));
        }
        let schema = statement.result_schema();
        match statement {
            ContextStatement::RegisterTable { name, location } => {
                let (mount, namespace, table) = self
                    .runtime
                    .qualified_name_parts(name.iter().map(String::as_str))
                    .ok_or_else(|| {
                        DataFrameError::invalid_sql(
                            "REGISTER TABLE requires a mounted Iceberg catalog",
                        )
                    })?;
                if mount.kind != MountKind::IcebergDirectory {
                    exn::bail!(DataFrameError::invalid_sql(
                        "REGISTER TABLE requires a directory Iceberg catalog"
                    ));
                }
                if mount.read_only {
                    exn::bail!(DataFrameError::invalid_sql(
                        "Cannot register a table on a read-only mount"
                    ));
                }
                let credentials = self
                    .mount_credentials(mount, &mount.source)
                    .map_err(DataFrameError::from_io)?;
                self.validate_write_location(&mount.source)?;
                let catalog = goose_io::iceberg::directory_catalog::DirectoryCatalog::open(
                    &mount.source,
                    credentials,
                )
                .map_err(DataFrameError::from_io)?;
                let id = directory_table_id(namespace, table);
                let entry = catalog
                    .register(id, &location)
                    .map_err(DataFrameError::from_io)?;
                context_rows(
                    schema,
                    vec![vec![
                        ScalarValue::Utf8(entry.identifier.name),
                        ScalarValue::Utf8(entry.table_uuid),
                    ]],
                )
            }
            ContextStatement::Optimize {
                kind,
                target,
                options,
            } => self.optimize_context(kind, target, options, schema),
            statement => self.read_context_statement(&statement),
        }
    }

    #[cfg(test)]
    pub(crate) fn edit_workspace(&mut self, dsl: &str) -> exn::Result<(), DataFrameError> {
        self.apply_workspace_dsl(
            dsl,
            WorkspaceParseMode::Interactive,
            WorkspacePosture::TrustedHost,
        )
    }

    pub fn workspace(&self) -> &WorkspaceSpec {
        &self.runtime.workspace
    }

    pub fn apply_workspace_dsl(
        &mut self,
        dsl: &str,
        mode: WorkspaceParseMode,
        posture: WorkspacePosture,
    ) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        let posture = if self.restricted_runtime {
            WorkspacePosture::RemoteUntrusted
        } else {
            posture
        };
        let spec = self
            .workspace()
            .overlay_embedded(dsl, mode, posture)
            .map_err(DataFrameError::from_io)?;
        self.apply_workspace(&spec, posture)
    }

    pub fn apply_workspace(
        &mut self,
        spec: &WorkspaceSpec,
        posture: WorkspacePosture,
    ) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        let posture = if self.restricted_runtime {
            WorkspacePosture::RemoteUntrusted
        } else {
            posture
        };
        spec.validate(posture).map_err(DataFrameError::from_io)?;
        // A session that runs on this machine for this user may fall back to the
        // environment's AWS credentials, but only when it opted in; an untrusted
        // posture never gets them (see `local_session_credentials`).
        self.default_storage_credentials = goose_io::credentials::local_session_credentials_from(
            self.default_storage_credentials.clone(),
            posture,
        );
        let mut runtime = self
            .workspace_baseline
            .as_deref()
            .cloned()
            .unwrap_or_default();
        for (name, secret) in &spec.secrets {
            runtime.secrets.insert(
                secret
                    .compile(name, posture)
                    .map_err(DataFrameError::from_io)?,
            );
        }
        for (name, decl) in &spec.mounts {
            if decl.compute().is_some() {
                continue;
            }
            let mount = decl
                .compile(name, posture, self.location_policy())
                .map_err(DataFrameError::from_io)?;
            runtime.mounts.insert(mount);
        }
        for (k, v) in &spec.settings {
            runtime.settings.insert(
                k.clone(),
                goose_io::workspace::scalar_text(v).map_err(DataFrameError::from_io)?,
            );
        }
        if let Some(selected) = &spec.database {
            let (db, ns) = selected
                .split_once('.')
                .map_or((selected.as_str(), None), |(db, ns)| (db, Some(ns)));
            if runtime.mounts.resolve(db).is_none()
                && !spec.mounts.get(db).is_some_and(|m| m.compute().is_some())
            {
                exn::bail!(DataFrameError::table_not_found("Database is not mounted"));
            }
            runtime.database = Some(db.to_owned());
            runtime.namespace = ns.map(str::to_owned);
        }
        let previous = self.runtime.clone();
        runtime.stage_mode = spec
            .stage_execution_mode()
            .map_err(DataFrameError::from_io)?
            .or(runtime.stage_mode);
        self.config.stage_execution_mode = runtime.stage_mode.unwrap_or(self.base_stage_mode);
        runtime.workspace = spec.clone();
        self.runtime = Arc::new(runtime);
        for mount in previous.mounts.iter() {
            if self.runtime.mounts.get(&mount.alias) != Some(mount) {
                self.unregister_sinks_at(|p| {
                    goose_io::same_storage_location(&mount.source, p)
                        || (mount.kind == MountKind::Directory
                            && location_within_directory(&mount.source, p))
                });
            }
        }
        self.clear_adhoc_sources();
        Ok(())
    }

    pub(super) fn unregister_sinks_at(&mut self, matches: impl Fn(&str) -> bool) {
        let names: Vec<_> = self
            .sink_targets
            .iter()
            .filter(|(_, target)| matches(&target.path))
            .map(|(name, _)| name.clone())
            .collect();
        for name in names {
            self.unregister_table(&name);
        }
    }

    /// Identifies the attached mount, optional namespace, and physical table name.
    pub fn runtime_mount_for_table<'a>(
        &'a self,
        name: &'a str,
    ) -> Option<(&'a MountSpec, Option<&'a str>, &'a str)> {
        self.runtime.name_parts(name)
    }
}

pub(super) fn location_within_directory(root: &str, location: &str) -> bool {
    match (
        goose_io::is_remote_uri(root),
        goose_io::is_remote_uri(location),
    ) {
        (true, true) => {
            // Compare the keys the object store addresses, so a scheme alias, letter case,
            // repeated slashes or percent-encoding cannot name a location outside the root.
            let canonical = |uri: &str| {
                goose_io::canonicalize_remote_uri(uri).unwrap_or_else(|_| uri.to_owned())
            };
            let (root, location) = (canonical(root), canonical(location));
            location
                .strip_prefix(root.trim_end_matches('/'))
                .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('/'))
        }
        (false, false) => {
            let resolve = |location: &str| {
                goose_io::local_path_from_location(location)
                    .and_then(|path| goose_io::LocalPathPolicy::resolve_path(&path))
            };
            resolve(root)
                .is_ok_and(|root| resolve(location).is_ok_and(|path| path.starts_with(root)))
        }
        _ => false,
    }
}

pub(super) fn safe_child(root: &str, child: &str) -> exn::Result<String, IoError> {
    if child.is_empty()
        || matches!(child, "." | "..")
        || child.contains(['/', '\\', '%', '?', '#', '\0'])
    {
        exn::bail!(IoError::invalid_sql("Invalid mounted path component"));
    }
    if goose_io::is_remote_uri(root) {
        Ok(child_uri(root, child))
    } else {
        let path = goose_io::local_path_from_location(root)?;
        Ok(Path::new(&path).join(child).to_string_lossy().into_owned())
    }
}

pub(crate) fn context_rows(
    schema: Schema,
    rows: Vec<Vec<ScalarValue>>,
) -> exn::Result<SqlOutput, DataFrameError> {
    let batch = rows_batch(&schema, rows)?;
    Ok(SqlOutput::Rows {
        batches: vec![batch],
        schema,
        profile: Default::default(),
    })
}

pub(super) fn rows_batch(
    schema: &Schema,
    rows: Vec<Vec<ScalarValue>>,
) -> exn::Result<goose_vector::RowVector, DataFrameError> {
    let mut columns = vec![Vec::with_capacity(rows.len()); schema.len()];
    for row in rows {
        for (col, value) in columns.iter_mut().zip(row) {
            col.push(value);
        }
    }
    let num_rows = columns.first().map_or(0, Vec::len);
    super::metadata::row_vector_from_columns(schema, &columns, num_rows)
}

#[cfg(test)]
mod tests;
