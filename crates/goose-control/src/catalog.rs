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
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_dataframe::StorageCredentials;
use goose_exec::ExecutionConfig;
use goose_io::IcebergTableSource;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::discover_parquet_files;
use goose_io::iceberg::metadata::IcebergTableMetadata;
use goose_io::iceberg::metadata::is_iceberg_table_dir;
use goose_io::mounts::MountKind;
use goose_io::mounts::MountSpec;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_sql::SchemaProvider;
use goose_vector::RowVector;
use parking_lot::RwLock;
use serde::Deserialize;
use serde::Serialize;

use crate::ControlError;
use crate::ControlPlane;
use crate::catalog_refresh::FileStamp;
#[path = "maintenance.rs"]
mod maintenance;
#[path = "catalog_registration.rs"]
mod registration;

pub const SMALL_FILE_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableKind {
    Parquet,
    Iceberg,
    IcebergRest,
    Csv,
    Tsv,
    Jsonl,
    Memory,
    Goose,
    Custom,
    Sample,
    Temp,
}

impl TableKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            TableKind::Parquet => "parquet",
            TableKind::Iceberg => "iceberg",
            TableKind::IcebergRest => "iceberg_rest",
            TableKind::Csv => "csv",
            TableKind::Tsv => "tsv",
            TableKind::Jsonl => "jsonl",
            TableKind::Memory => "memory",
            TableKind::Goose => "goose",
            TableKind::Custom => "custom",
            TableKind::Sample => "sample",
            TableKind::Temp => "temp",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldDto {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
}

pub use goose_dataframe::format_ir_data_type as format_data_type;

pub fn schema_to_field_dtos(schema: &Schema) -> Vec<FieldDto> {
    schema
        .fields()
        .iter()
        .map(|f| FieldDto {
            name: f.name.clone(),
            data_type: format_data_type(&f.data_type),
            nullable: f.nullable,
        })
        .collect()
}

#[derive(Debug, Clone, Default)]
pub(crate) enum Registration {
    #[default]
    Other,
    Parquet {
        roots: Vec<String>,
        files: Option<Vec<FileStamp>>,
        credentials: goose_io::credentials::StorageCredentials,
    },
    Iceberg {
        pinned: Option<i64>,
        metadata: Option<FileStamp>,
        credentials: goose_io::credentials::StorageCredentials,
    },
    Goose {
        credentials: goose_io::credentials::StorageCredentials,
    },
    Text {
        credentials: goose_io::credentials::StorageCredentials,
    },
    Custom {
        credentials: goose_io::credentials::StorageCredentials,
    },
}

#[derive(Clone, Serialize, Deserialize)]
pub struct TableRecord {
    #[serde(skip)]
    pub(crate) registration: Registration,
    #[serde(skip)]
    pub(crate) sink_options: goose_ir::SinkOptions,
    #[serde(skip)]
    revision: String,
    #[serde(skip)]
    pub delegated_table: Option<String>,
    pub name: String,
    pub kind: TableKind,
    #[serde(serialize_with = "serialize_uri")]
    pub location: String,
    #[serde(default, serialize_with = "serialize_uris")]
    pub paths: Vec<String>,
    #[serde(default)]
    pub partition_by: Vec<String>,
    pub namespace: Option<String>,
    pub snapshot_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format_version: Option<i32>,
    pub estimated_rows: Option<u64>,
    pub estimated_bytes: Option<u64>,
    pub schema_fields: Vec<FieldDto>,
}

pub(crate) fn public_location(location: &str) -> String {
    if goose_io::is_remote_uri(location) {
        goose_io::redact_uri(location)
    } else {
        location.to_owned()
    }
}

fn serialize_uri<S: serde::Serializer>(location: &str, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&public_location(location))
}

fn serialize_uris<S: serde::Serializer>(
    locations: &[String],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    locations
        .iter()
        .map(|location| public_location(location))
        .collect::<Vec<_>>()
        .serialize(serializer)
}

impl std::fmt::Debug for TableRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableRecord")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("location", &public_location(&self.location))
            .field(
                "paths",
                &self
                    .paths
                    .iter()
                    .map(|path| public_location(path))
                    .collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

impl TableRecord {
    pub(crate) fn new(
        name: String,
        kind: TableKind,
        location: String,
        paths: Vec<String>,
        registration: Registration,
        schema: &Schema,
    ) -> Self {
        Self {
            revision: goose_io::new_run_id(),
            registration,
            sink_options: Default::default(),
            delegated_table: None,
            name,
            kind,
            location,
            paths,
            partition_by: Vec::new(),
            namespace: None,
            snapshot_id: None,
            format_version: None,
            estimated_rows: None,
            estimated_bytes: None,
            schema_fields: schema_to_field_dtos(schema),
        }
    }

    pub(crate) fn with_stats(mut self, rows: Option<u64>, bytes: Option<u64>) -> Self {
        self.estimated_rows = rows;
        self.estimated_bytes = bytes;
        self
    }

    pub(crate) fn with_source_stats(mut self, src: &dyn TableSource) -> Self {
        self.estimated_rows = src
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value);
        self.estimated_bytes = src.estimated_size_bytes();
        self
    }

    pub(crate) fn with_partitions(mut self, partition_by: Vec<String>) -> Self {
        self.partition_by = partition_by;
        self
    }

    pub(crate) fn with_snapshot(
        mut self,
        snapshot_id: Option<i64>,
        format_version: Option<i32>,
    ) -> Self {
        self.snapshot_id = snapshot_id;
        self.format_version = format_version;
        self
    }
}

impl TableRecord {
    pub(crate) fn from_mounted_table(
        name: String,
        namespace: String,
        delegated_table: &str,
        mount: &goose_io::mounts::MountSpec,
        resolved: goose_dataframe::context::MountedTable,
    ) -> Self {
        use goose_io::mounts::MountKind;

        let goose_dataframe::context::MountedTable {
            source,
            location,
            credentials,
        } = resolved;
        let mut record = Self::from_source(name, location, &*source, credentials);
        record.namespace = Some(namespace);
        record.delegated_table = Some(delegated_table.to_owned());
        if mount.kind == MountKind::IcebergRest {
            record.kind = TableKind::IcebergRest;
        }
        record
    }

    fn from_source(
        name: String,
        location: String,
        source: &dyn TableSource,
        credentials: StorageCredentials,
    ) -> Self {
        let any = source.as_any();
        let mut snapshot_id = None;
        let mut format_version = None;
        let (kind, partition_by, registration) =
            if let Some(iceberg) = any.downcast_ref::<IcebergTableSource>() {
                snapshot_id = iceberg.current_snapshot_id();
                format_version = Some(iceberg.format_version());
                (
                    TableKind::Iceberg,
                    iceberg.partition_columns(),
                    Registration::Iceberg {
                        pinned: None,
                        metadata: None,

                        credentials,
                    },
                )
            } else if let Some(pq) = any.downcast_ref::<ParquetTableSource>() {
                (
                    TableKind::Parquet,
                    pq.partition_columns(),
                    Registration::Parquet {
                        roots: vec![location.clone()],
                        files: None,
                        credentials,
                    },
                )
            } else if let Some(text) = any.downcast_ref::<goose_io::TextTableSource>() {
                let kind = match text.format() {
                    goose_io::TextFormat::Csv => TableKind::Csv,
                    goose_io::TextFormat::Tsv => TableKind::Tsv,
                    goose_io::TextFormat::Jsonl => TableKind::Jsonl,
                };
                (
                    kind,
                    text.partition_columns(),
                    Registration::Text { credentials },
                )
            } else if any.is::<goose_io::GooseTableSource>() {
                (
                    TableKind::Goose,
                    Vec::new(),
                    Registration::Goose { credentials },
                )
            } else if any.is::<goose_io::SampleTableSource>()
                || any.is::<goose_io::SampleMetadataSource>()
            {
                (TableKind::Sample, Vec::new(), Registration::Other)
            } else if !location.is_empty() && !location.starts_with("memory://") {
                (
                    TableKind::Custom,
                    Vec::new(),
                    Registration::Custom { credentials },
                )
            } else {
                (TableKind::Memory, Vec::new(), Registration::Other)
            };
        Self {
            revision: String::new(),
            registration,
            sink_options: Default::default(),
            name,
            kind,
            paths: if let Some(pq) = any.downcast_ref::<ParquetTableSource>() {
                pq.keys().to_vec()
            } else if let Some(text) = any.downcast_ref::<goose_io::TextTableSource>() {
                text.keys().to_vec()
            } else if kind == TableKind::Sample
                || location.is_empty()
                || location.starts_with("memory://")
            {
                Vec::new()
            } else {
                vec![location.clone()]
            },
            location,
            partition_by,
            namespace: None,
            delegated_table: None,
            snapshot_id,
            format_version,
            estimated_rows: source
                .estimated_row_count()
                .map(goose_ir::stats::Estimate::costing_value),
            estimated_bytes: source.estimated_size_bytes(),
            schema_fields: schema_to_field_dtos(source.schema()),
        }
    }

    pub(crate) fn fingerprint_revision(&self) -> String {
        self.revision.clone()
    }

    pub fn pinned_snapshot_id(&self) -> Option<i64> {
        match &self.registration {
            Registration::Iceberg { pinned, .. } => *pinned,
            _ => None,
        }
    }
    pub(crate) fn storage_credentials(&self) -> goose_io::credentials::StorageCredentials {
        match &self.registration {
            Registration::Parquet { credentials, .. }
            | Registration::Iceberg { credentials, .. }
            | Registration::Text { credentials, .. }
            | Registration::Custom { credentials }
            | Registration::Goose { credentials } => credentials.clone(),
            Registration::Other => Default::default(),
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
pub struct IcebergSnapshotDto {
    pub snapshot_id: i64,
    pub parent_snapshot_id: Option<i64>,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    #[serde(serialize_with = "serialize_uri")]
    pub manifest_list: String,
    pub summary: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_row_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_rows: Option<i64>,
}

impl std::fmt::Debug for IcebergSnapshotDto {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergSnapshotDto")
            .field("snapshot_id", &self.snapshot_id)
            .field("manifest_list", &public_location(&self.manifest_list))
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct FileDiagnosticDto {
    #[serde(serialize_with = "serialize_uri")]
    pub path: String,
    pub size_bytes: u64,
    pub num_rows: u64,
    pub num_row_groups: usize,
    pub is_small_file: bool,
}

impl std::fmt::Debug for FileDiagnosticDto {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileDiagnosticDto")
            .field("path", &public_location(&self.path))
            .field("size_bytes", &self.size_bytes)
            .field("num_rows", &self.num_rows)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct TableMaintenanceReport {
    pub table_name: String,
    pub format: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format_version: Option<i32>,
    #[serde(serialize_with = "serialize_uri")]
    pub location: String,
    pub file_count: usize,
    pub total_bytes: u64,
    pub total_rows: u64,
    pub total_row_groups: usize,
    pub avg_file_size_bytes: u64,
    pub avg_row_group_rows: u64,
    pub small_file_count: usize,
    pub small_file_threshold_bytes: u64,
    pub delete_file_count: usize,
    pub compaction_recommended: bool,
    pub compaction_reason: String,
    pub current_snapshot_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_row_id: Option<i64>,
    pub snapshots: Vec<IcebergSnapshotDto>,
    pub files: Vec<FileDiagnosticDto>,
}

impl std::fmt::Debug for TableMaintenanceReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableMaintenanceReport")
            .field("table_name", &self.table_name)
            .field("location", &public_location(&self.location))
            .field("file_count", &self.file_count)
            .field("files", &self.files)
            .field("snapshots", &self.snapshots)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub(crate) struct RegistrationStamp {
    pub(crate) location: String,
    pub(crate) revision: String,
    pub(crate) registration: Registration,
}

pub(crate) struct CatalogState {
    pub(crate) session: SessionContext,
    pub(crate) registrations: BTreeMap<String, RegistrationStamp>,
    pub(crate) adhoc_epoch: u64,
}

impl CatalogState {
    fn remember_registration(&mut self, record: &TableRecord) {
        self.registrations.insert(
            record.name.clone(),
            RegistrationStamp {
                location: record.location.clone(),
                revision: record.revision.clone(),
                registration: record.registration.clone(),
            },
        );
    }

    pub(crate) fn table_record(&self, name: &str) -> Option<TableRecord> {
        let (name, source) = self.session.catalog().get_key_value(name)?;
        let stamp = self.registrations.get(name);
        let target = self.session.sink_target(name);
        let location = if let Some(stamp) = stamp {
            stamp.location.clone()
        } else if let Some(target) = &target {
            target.path.clone()
        } else if let Some(iceberg) = source.as_any().downcast_ref::<IcebergTableSource>() {
            iceberg.table_location().to_owned()
        } else {
            "memory://".into()
        };
        let credentials = StorageCredentials::from_wire_entries(source.storage_credentials_wire())
            .unwrap_or_default()
            .with_location_policy(self.session.location_policy().clone());
        let mut record =
            TableRecord::from_source(name.clone(), location, source.as_ref(), credentials.clone());
        if let Some(stamp) = stamp {
            record.revision.clone_from(&stamp.revision);
            record.registration.clone_from(&stamp.registration);
            if matches!(stamp.registration, Registration::Custom { .. }) {
                record.kind = TableKind::Custom;
            }
        }
        if let Some(target) = target {
            record.sink_options = target.options;
            if !target.partition_by.is_empty() {
                record.partition_by = target.partition_by;
            }
            if target.format == SinkFormat::Memory {
                record.kind = TableKind::Temp;
            } else if target.format.custom_driver().is_some() {
                record.kind = TableKind::Custom;
                if matches!(record.registration, Registration::Other) {
                    record.registration = Registration::Custom { credentials };
                }
            }
        }
        Some(record)
    }

    pub(crate) fn table_records(&self) -> BTreeMap<String, TableRecord> {
        self.session
            .catalog()
            .keys()
            .filter_map(|name| self.table_record(name).map(|record| (name.clone(), record)))
            .collect()
    }

    pub(crate) fn can_distribute(&self, plan: &LogicalPlan) -> bool {
        self.can_distribute_with_session(plan, &self.session)
    }

    pub(crate) fn can_distribute_with_session(
        &self,
        plan: &LogicalPlan,
        session: &SessionContext,
    ) -> bool {
        fn is_distributable(
            plan: &LogicalPlan,
            effective: &std::collections::HashMap<String, Arc<dyn TableSource>>,
        ) -> bool {
            if let LogicalPlan::Sink { spec, .. } = plan
                && spec.format != SinkFormat::Memory
                && is_relative_local_sink(&spec.target_path)
            {
                return false;
            }
            if let LogicalPlan::TableScan(spec) = plan {
                return effective
                    .get(&spec.table_name)
                    .is_some_and(|src| src.supports_distributed_scan());
            }
            plan.children()
                .into_iter()
                .all(|child| is_distributable(child, effective))
        }

        let effective = session.effective_catalog();
        is_distributable(plan, &effective)
    }
}

pub(super) fn is_relative_local_sink(location: &str) -> bool {
    !goose_io::is_remote_uri(location)
        && goose_io::local_path_from_location(location).is_ok_and(|path| path.is_relative())
}

fn reject_stdin(location: &str) -> exn::Result<(), ControlError> {
    if goose_io::is_stdin_location(location) {
        exn::bail!(ControlError::invalid_sql(
            "Stdin cannot be registered as a table"
        ));
    }
    Ok(())
}

/// Thread-safe live catalog wrapping `SessionContext` plus rich metadata for
/// Parquet, Apache Iceberg v2/v3, Iceberg REST, and in-memory tables.
#[derive(Clone)]
pub struct ControlCatalog {
    state: Arc<RwLock<CatalogState>>,
}

impl ControlCatalog {
    pub fn new(config: ExecutionConfig) -> Self {
        Self::from_session(SessionContext::with_config(config))
    }

    pub(crate) fn from_session(session: SessionContext) -> Self {
        Self {
            state: Arc::new(RwLock::new(CatalogState {
                session,
                registrations: BTreeMap::new(),
                adhoc_epoch: 0,
            })),
        }
    }

    pub(crate) fn fork_with_global_context(&self, global: Arc<goose_ir::GlobalContext>) -> Self {
        let state = self.read_state();
        Self {
            state: Arc::new(RwLock::new(CatalogState {
                session: state.session.fork().with_global_context(global),
                registrations: state.registrations.clone(),
                adhoc_epoch: state.adhoc_epoch,
            })),
        }
    }

    pub(crate) fn fork_for_session(
        &self,
        baseline: Arc<goose_dataframe::RuntimeContext>,
        local_roots: &[PathBuf],
        bootstrap: Option<&SessionContext>,
        server_session: bool,
    ) -> Self {
        let state = self.state.read();
        let mut policy = state.session.location_policy().clone();
        let restricted = if let goose_io::LocalPathPolicy::Confined { roots } = &mut policy.local {
            roots.extend_from_slice(local_roots);
            true
        } else {
            false
        };
        let mut session = state
            .session
            .fork()
            .with_runtime_context(baseline)
            .with_restricted_runtime(server_session || restricted);
        session.set_location_policy(policy);
        let mut overlay = CatalogState {
            session,
            registrations: state.registrations.clone(),
            adhoc_epoch: state.adhoc_epoch,
        };
        if let Some(bootstrap) = bootstrap {
            for name in bootstrap.catalog().keys() {
                if !overlay.session.catalog().contains_key(name) {
                    overlay.session.import_session_table(name, bootstrap);
                }
            }
        }
        Self {
            state: Arc::new(RwLock::new(overlay)),
        }
    }

    pub fn with_location_policy(self, policy: goose_io::LocationPolicy) -> Self {
        self.state.write().session.set_location_policy(policy);
        self
    }

    pub fn location_policy(&self) -> goose_io::LocationPolicy {
        self.read_session().location_policy().clone()
    }

    fn check_read_location(&self, location: &str) -> exn::Result<(), ControlError> {
        reject_stdin(location)?;
        self.read_session()
            .location_policy()
            .check_read_path(location)
            .map_err(ControlError::from_io)
    }

    fn scope_credentials(
        &self,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> goose_io::credentials::StorageCredentials {
        credentials.with_location_policy(self.location_policy())
    }

    pub fn set_stdin_available(&self, available: bool) {
        self.state.write().session.set_stdin_available(available);
    }

    pub fn read_session(&self) -> parking_lot::MappedRwLockReadGuard<'_, SessionContext> {
        parking_lot::RwLockReadGuard::map(self.state.read(), |s| &s.session)
    }

    pub fn clear_adhoc_sources(&self) {
        self.state.read().session.clear_adhoc_sources();
    }

    pub(crate) fn sync_adhoc_epoch(&self, epoch: u64) {
        if self.state.read().adhoc_epoch == epoch {
            return;
        }
        let mut state = self.state.write();
        if state.adhoc_epoch != epoch {
            state.session.clear_adhoc_sources();
            state.adhoc_epoch = epoch;
        }
    }

    pub fn set_default_storage_credentials(
        &self,
        credentials: goose_io::credentials::StorageCredentials,
    ) {
        self.state
            .write()
            .session
            .set_storage_credentials(credentials);
    }

    /// Registers a custom `TableSource` atomically into both the execution session and catalog
    /// metadata records so the two views never diverge.
    pub fn register_custom_table(
        &self,
        name: impl Into<String>,
        source: Arc<dyn TableSource>,
    ) -> TableRecord {
        let _context = self.read_session().global_context().enter();
        let name_s = name.into();
        let record = TableRecord::new(
            name_s.clone(),
            TableKind::Memory,
            "memory://".into(),
            vec![],
            Registration::Other,
            source.schema(),
        )
        .with_source_stats(source.as_ref());
        let mut state = self.state.write();
        state.session.register_table(name_s.clone(), source);
        state.remember_registration(&record);
        record
    }

    pub(crate) fn write_state(&self) -> parking_lot::RwLockWriteGuard<'_, CatalogState> {
        self.state.write()
    }

    pub(crate) fn read_state(&self) -> parking_lot::RwLockReadGuard<'_, CatalogState> {
        self.state.read()
    }

    pub fn execution_config(&self) -> ExecutionConfig {
        self.state.read().session.config().clone()
    }

    pub(crate) fn install_refreshed_sources(&self, staged: &Self, records: &[TableRecord]) {
        let mut dst = self.state.write();
        let src = staged.state.read();
        for r in records {
            let n = &r.name;
            dst.session.import_session_table(n, &src.session);
            dst.remember_registration(r);
        }
    }

    pub fn list_tables(&self) -> Vec<TableRecord> {
        self.state.read().table_records().into_values().collect()
    }

    pub fn get_table(&self, name: &str) -> Option<TableRecord> {
        self.state.read().table_record(name)
    }
}

/// Registered and attached tables visible to a coordinator or SQL session.
#[derive(Serialize)]
pub struct CatalogView {
    pub tables: Vec<TableRecord>,
    pub catalogs: BTreeMap<String, Vec<String>>,
}

pub(crate) struct ResolvedCatalogTable {
    pub record: TableRecord,
    source: Option<Arc<dyn TableSource>>,
    pub read_only: bool,
}

impl ResolvedCatalogTable {
    fn maintenance(self) -> exn::Result<TableMaintenanceReport, ControlError> {
        ControlCatalog::maintenance_report_for(self.record, self.source)
    }
}

impl ControlPlane {
    pub(crate) fn catalog_context(&self) -> Self {
        if self.overlay || self.baseline.read().tables.is_none() {
            self.clone()
        } else {
            self.session_overlay()
        }
    }

    /// Resolves table metadata on demand. Unavailable mounts remain listed with no tables.
    pub fn catalog_view(&self) -> CatalogView {
        self.catalog_view_matching_mounts(|_| true)
    }

    pub(crate) fn catalog_view_matching_mounts(
        &self,
        include: impl Fn(&MountSpec) -> bool,
    ) -> CatalogView {
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        let control = self.catalog_context();
        let state = control.catalog.read_state();
        let mut session = state.session.fork();
        let mut tables = state.table_records();
        drop(state);
        if let Some(tenant) = &self.tenant {
            session.set_tenant(tenant.clone());
            session.set_caller_identity(self.caller.clone());
        }
        let mut catalogs: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let runtime = session.runtime_context();
        let mounts = runtime.mounts();
        for mount in mounts.catalogs().filter(|mount| include(mount)) {
            let members = catalogs.entry(mount.alias.clone()).or_default();
            let entries = match session.list_mounted_tables(&mount.alias, None) {
                Ok(entries) => entries,
                Err(error) => {
                    log::warn!(
                        "Could not list mounted catalog '{}' ({}).",
                        mount.alias,
                        error.code
                    );
                    continue;
                }
            };
            for (table, namespace) in entries {
                if mounts.get(&mount.alias).is_none() {
                    members.push(format!("{}.{namespace}.{table}", mount.alias));
                    continue;
                }
                let namespace =
                    Some(namespace.as_str()).filter(|&ns| is_rest_mount(mount) || ns != "main");
                match mounted_table(&session, mount, namespace, &table) {
                    Ok(Some(entry)) => {
                        members.push(entry.record.name.clone());
                        tables
                            .entry(entry.record.name.clone())
                            .or_insert(entry.record);
                    }
                    Ok(None) => {}
                    Err(error) if error.code == goose_ir::ErrorCode::TableNotFound => {}
                    Err(error) => {
                        log::warn!(
                            "Could not inspect table in catalog '{}' ({}).",
                            mount.alias,
                            error.code
                        );
                    }
                }
            }
            members.sort_unstable();
            members.dedup();
        }
        CatalogView {
            tables: tables.into_values().collect(),
            catalogs,
        }
    }

    pub(crate) fn resolve_catalog_table(
        &self,
        name: &str,
    ) -> exn::Result<ResolvedCatalogTable, ControlError> {
        let _context = self.global.enter();
        let control = self.catalog_context();
        let state = control.catalog.read_state();
        if let Some(record) = state.table_record(name) {
            return Ok(ResolvedCatalogTable {
                source: state.session.catalog().get(&record.name).cloned(),
                record,
                read_only: false,
            });
        }
        let mut session = state.session.fork();
        drop(state);
        if let Some(tenant) = &self.tenant {
            session.set_tenant(tenant.clone());
            session.set_caller_identity(self.caller.clone());
        }
        let runtime = session.runtime_context();
        let (mount, namespace, table) = if let Some((alias, rest)) = name.split_once('.') {
            if let Some(mount) = runtime.mounts().resolve(alias) {
                let (namespace, table) = rest
                    .rsplit_once('.')
                    .map_or((None, rest), |(n, t)| (Some(n), t));
                (Some(mount), namespace, table)
            } else {
                (
                    runtime
                        .database()
                        .and_then(|name| runtime.mounts().resolve(name)),
                    Some(alias),
                    rest,
                )
            }
        } else {
            (
                runtime
                    .database()
                    .and_then(|name| runtime.mounts().resolve(name)),
                runtime.namespace(),
                name,
            )
        };
        if let Some(mount) = mount {
            let namespace = namespace.map(|ns| {
                if is_rest_mount(mount) {
                    ns.replace('.', "\u{1f}")
                } else {
                    ns.to_owned()
                }
            });
            if let Some(resolved) = mounted_table(&session, mount, namespace.as_deref(), table)? {
                return Ok(resolved);
            }
        }
        exn::bail!(ControlError::table_not_found(format!(
            "Table '{name}' not found"
        )));
    }

    pub fn catalog_maintenance(
        &self,
        name: &str,
    ) -> exn::Result<TableMaintenanceReport, ControlError> {
        let _context = self.global.enter();
        self.resolve_catalog_table(name)?.maintenance()
    }

    pub fn describe_catalog_table(
        &self,
        name: &str,
    ) -> exn::Result<(TableRecord, TableMaintenanceReport), ControlError> {
        let _context = self.global.enter();
        let table = self.resolve_catalog_table(name)?;
        let record = table.record.clone();
        Ok((record, table.maintenance()?))
    }
}

pub(crate) fn is_rest_mount(mount: &MountSpec) -> bool {
    mount.kind == MountKind::IcebergRest
}

fn mounted_table(
    session: &SessionContext,
    mount: &MountSpec,
    namespace: Option<&str>,
    table: &str,
) -> exn::Result<Option<ResolvedCatalogTable>, ControlError> {
    let namespace = if is_rest_mount(mount) {
        Some(namespace.unwrap_or("default"))
    } else if matches!(mount.kind, MountKind::Goose | MountKind::Sample) {
        namespace.filter(|&ns| ns != "main" && ns != "default")
    } else {
        namespace
    };
    let rest_namespace = if let Some(ns) = namespace {
        format!("{}\x1f{ns}", mount.alias)
    } else {
        mount.alias.clone()
    };
    let name = format!("{}.{table}", rest_namespace.replace('\x1f', "."));
    let Some(resolved) = session
        .inspect_mount_table(&mount.alias, namespace, table, &name)
        .map_err(ControlError::from_io)?
    else {
        return Ok(None);
    };
    Ok(Some(ResolvedCatalogTable {
        source: Some(resolved.source.clone()),
        record: TableRecord::from_mounted_table(name, rest_namespace, table, mount, resolved),
        read_only: mount.read_only,
    }))
}
