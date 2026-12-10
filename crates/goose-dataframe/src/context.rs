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

use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_exec::Coordinator;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionProfile;
use goose_io::SinkCommitSummary;
use goose_io::TableSource;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::StatisticsProvider;
use goose_ir::TableStatistics;
use goose_optimizer::Optimizer;
use goose_sql::sql_to_plan;
use goose_sql::SchemaProvider;
use goose_sql::SinkTableTarget;
use goose_sql::SqlStatement;
use goose_vector::RowVector;

use self::ddl::build_ddl_status_batch;
pub(crate) use self::ddl::single_utf8_batch;
use crate::error::DataFrameError;
use crate::stream::PlannedQuery;
use crate::stream::RecordBatchStream;

#[path = "ddl.rs"]
mod ddl;
#[path = "information_schema.rs"]
mod information_schema;
#[path = "metadata.rs"]
mod metadata;
#[path = "micro_sample.rs"]
pub mod micro_sample;
pub use metadata::format_ir_data_type;
#[path = "optimize.rs"]
pub mod optimize;
#[path = "registration.rs"]
mod registration;
#[path = "runtime.rs"]
mod runtime;
#[path = "sample_load.rs"]
mod sample_load;
#[path = "scan_uri.rs"]
mod scan_uri;
#[path = "temporary.rs"]
mod temporary;

pub use information_schema::is_information_schema_table;
use information_schema::InformationView;
pub use optimize::optimize_output;
pub use optimize::MaintenanceCounts;
pub use optimize::OptimizeLocation;
pub use optimize::OptimizeOptions;
pub use runtime::MountedTable;
pub use runtime::RuntimeContext;
pub use sample_load::sample_load_output;
pub use sample_load::SampleLoadTable;

struct PhysicalResources {
    catalog: HashMap<String, Arc<dyn TableSource>>,
    runtime: Arc<dyn goose_vector::SinkRuntime>,
}

#[derive(Debug, Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "The public query result exposes the profile by value and avoids a separate allocation"
)]
pub enum SqlOutput {
    Rows {
        batches: Vec<RowVector>,
        schema: Schema,
        profile: ExecutionProfile,
    },
    Explain(String),
}

impl SqlOutput {
    pub fn sink_summary(&self) -> Option<&SinkCommitSummary> {
        match self {
            SqlOutput::Rows { profile, .. } => profile
                .sink_summary
                .as_ref()
                .and_then(SinkCommitSummary::from_commit_info_ref),
            SqlOutput::Explain(_) => None,
        }
    }
}

#[derive(Debug, Clone)]
enum TableStorageOwnership {
    Directory { location: String },
    Files { paths: Vec<String> },
    Memory,
    PinnedOrExternal { reason: &'static str },
}

pub struct SessionContext {
    catalog_suggestions: bool,
    caller: Option<goose_io::auth::CallerIdentity>,
    tenant: goose_ir::TenantTag,
    global: Arc<goose_ir::GlobalContext>,
    pub(crate) config: ExecutionConfig,
    base_stage_mode: goose_ir::StageExecutionMode,
    pub(crate) query_pool: Option<Arc<goose_exec::MemoryPool>>,
    pub(crate) cancel_flag: Option<Arc<std::sync::atomic::AtomicBool>>,
    catalog: HashMap<String, Arc<dyn TableSource>>,
    inherited_tables: HashMap<String, Arc<dyn TableSource>>,
    catalog_revision: u64,
    inherited_revision: Option<u64>,
    pub(crate) format_registry: Arc<goose_io::FormatRegistry>,
    adhoc_sources: parking_lot::RwLock<HashMap<String, Arc<dyn TableSource>>>,
    default_storage_credentials: goose_io::credentials::StorageCredentials,
    location_policy: goose_io::LocationPolicy,
    sink_targets: HashMap<String, SinkTableTarget>,
    table_storage: HashMap<String, TableStorageOwnership>,
    stdin_buffer: Option<Arc<goose_io::StdinBuffer>>,
    read_only: bool,
    runtime: Arc<RuntimeContext>,
    restricted_runtime: bool,
    workspace_baseline: Option<Arc<RuntimeContext>>,
    spill_dir: Option<PathBuf>,
    optimizer: Optimizer,
    micro_samples: Arc<micro_sample::MicroSampleCache>,
}

impl Default for SessionContext {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionContext {
    fn resolve_sink_target(
        &self,
        name: &str,
    ) -> exn::Result<Option<SinkTableTarget>, goose_io::IoError> {
        let mounted = self.runtime_mount_for_table(name);
        if mounted
            .as_ref()
            .is_some_and(|(mount, _, _)| mount.read_only)
        {
            return Ok(None);
        }
        if let Some(target) = self.sink_targets.get(name) {
            return Ok(Some(target.clone()));
        }
        let Some((mount, namespace, table)) = mounted else {
            return Ok(None);
        };
        match mount.kind {
            goose_io::mounts::MountKind::Goose => {
                let Some(source) = self.resolve_adhoc_uri_source_checked(name)? else {
                    return Ok(None);
                };
                let Some(source) = source.as_any().downcast_ref::<goose_io::GooseTableSource>()
                else {
                    return Ok(None);
                };
                let mut options = source.write_options().to_sink_options();
                options.goose_table = Some(table.to_owned());
                Ok(Some(SinkTableTarget {
                    path: mount.source.clone(),
                    format: SinkFormat::Goose,
                    partition_by: Vec::new(),
                    options,
                }))
            }
            goose_io::mounts::MountKind::IcebergDirectory => {
                let credentials = self.mount_credentials(mount, &mount.source)?;
                let catalog = goose_io::iceberg::directory_catalog::DirectoryCatalog::open(
                    &mount.source,
                    credentials.clone(),
                )?;
                let id = runtime::directory_table_id(namespace, table);
                let Some((entry, head)) = catalog.lookup(&id)? else {
                    return Ok(None);
                };
                let source = goose_io::IcebergTableSource::open_location(
                    name,
                    &head.metadata_location,
                    None,
                    credentials,
                )?;
                let mut options = source.write_options()?;
                options.iceberg_catalog = Some(goose_ir::plan::IcebergCatalogWrite {
                    warehouse: mount.source.clone(),
                    namespace: id.namespace,
                    name: id.name,
                    base: Some((head.commit_id, head.metadata_location)),
                });
                Ok(Some(SinkTableTarget {
                    path: entry.location,
                    format: SinkFormat::Iceberg,
                    partition_by: source.partition_columns(),
                    options,
                }))
            }
            goose_io::mounts::MountKind::Directory => {
                let Some(resolved) =
                    self.inspect_mount_table(&mount.alias, namespace, table, name)?
                else {
                    return Ok(None);
                };
                if !runtime::location_within_directory(&mount.source, &resolved.location) {
                    return Ok(None);
                }
                registration::directory_sink_target(&resolved)
            }
            _ => Ok(None),
        }
    }
}

fn io_to_sql(err: exn::Exn<goose_io::IoError>) -> exn::Exn<goose_sql::SqlError> {
    let sql = goose_sql::SqlError::new(err.code, err.message.clone());
    err.raise(sql)
}

fn df_to_sql(err: exn::Exn<DataFrameError>) -> exn::Exn<goose_sql::SqlError> {
    let sql = goose_sql::SqlError::new(err.code, err.message.clone());
    err.raise(sql)
}

impl SchemaProvider for SessionContext {
    fn candidate_table_names(&self, parts: &[String]) -> Vec<String> {
        use goose_io::mounts::MountKind;
        if !self.catalog_suggestions {
            return Vec::new();
        }
        let mut names: Vec<_> = self.catalog.keys().cloned().collect();
        names.extend(
            [
                "information_schema.schemata",
                "information_schema.tables",
                "information_schema.columns",
            ]
            .map(str::to_owned),
        );
        let active = self.runtime.database();
        for mount in self.runtime.mounts().catalogs() {
            if mount.kind == MountKind::IcebergRest
                || mount.is_delegated()
                || goose_io::is_remote_uri(&mount.source)
                || (mount.kind != MountKind::Sample
                    && self
                        .location_policy()
                        .check_read_path(&mount.source)
                        .is_err())
            {
                continue;
            }
            let namespace = match parts {
                [_, ns, _] => Some(ns.as_str()),
                [ns, _]
                    if active == Some(&mount.alias)
                        && self.runtime.mounts().resolve(ns).is_none() =>
                {
                    Some(ns.as_str())
                }
                [_] if active == Some(&mount.alias) => self.runtime.namespace(),
                _ => None,
            };
            let mut tables = self
                .list_mounted_tables(&mount.alias, namespace)
                .unwrap_or_default();
            if tables.is_empty() && namespace.is_some() {
                tables = self
                    .list_mounted_tables(&mount.alias, None)
                    .unwrap_or_default();
            }
            for (table, ns) in tables {
                if parts.len() == 2
                    && active == Some(&mount.alias)
                    && namespace == Some(ns.as_str())
                {
                    names.push(format!("{ns}.{table}"));
                }
                names.push(if ns == "main" && namespace != Some("main") {
                    format!("{}.{table}", mount.alias)
                } else {
                    format!("{}.{ns}.{table}", mount.alias)
                });
            }
        }
        names
    }

    fn sample_query(
        &self,
        dataset: &str,
        query_nr: i32,
    ) -> exn::Result<&'static str, goose_sql::SqlError> {
        goose_io::sample::lookup_sample_query(dataset, query_nr).map_err(io_to_sql)
    }

    fn sample_dataset_tables(
        &self,
        dataset: &str,
    ) -> exn::Result<Option<&'static [&'static str]>, goose_sql::SqlError> {
        goose_io::sample::sample_dataset_tables(dataset)
            .map(Some)
            .map_err(io_to_sql)
    }

    fn validate_table_write(
        &self,
        name: &str,
        temporary: bool,
    ) -> exn::Result<(), goose_sql::SqlError> {
        if is_information_schema_table(name) {
            exn::bail!(goose_sql::SqlError::invalid_sql(
                "The information_schema is read-only"
            ));
        }
        if (!temporary || name.contains('.'))
            && self
                .runtime_mount_for_table(name)
                .is_some_and(|(mount, _, _)| {
                    mount.kind == goose_io::mounts::MountKind::Sample && mount.sample().is_none()
                })
        {
            exn::bail!(goose_sql::SqlError::invalid_sql(
                "Cannot write to the read-only sample catalog"
            ));
        }
        Ok(())
    }

    fn has_custom_format(&self, name: &str) -> bool {
        self.format_driver(name).is_some()
    }

    fn table_schema(&self, name: &str) -> Option<Schema> {
        if is_information_schema_table(name) {
            return InformationView::named(name).map(|view| view.schema());
        }
        if let Some(ts) = self.catalog.get(name) {
            return Some(ts.schema().clone());
        }
        self.resolve_adhoc_uri_source(name)
            .map(|ts| ts.schema().clone())
    }

    fn catalog_table_exists(&self, name: &str) -> exn::Result<bool, goose_sql::SqlError> {
        let _context = self.enter_context();
        if is_information_schema_table(name) {
            return Ok(InformationView::named(name).is_some());
        }
        Ok(self.catalog.contains_key(name)
            || self.mounted_table(name).map_err(io_to_sql)?.is_some())
    }

    fn table_schema_checked(&self, name: &str) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        if is_information_schema_table(name) {
            return Ok(InformationView::named(name).map(|view| view.schema()));
        }
        if let Some(ts) = self.catalog.get(name) {
            return Ok(Some(ts.schema().clone()));
        }
        self.resolve_adhoc_uri_source_checked(name)
            .map(|ts| ts.map(|ts| ts.schema().clone()))
            .map_err(io_to_sql)
    }

    fn table_scan_schema_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        if is_information_schema_table(name) {
            return Ok(InformationView::named(name).map(|view| view.schema()));
        }
        if let Some(source) = self.catalog.get(name) {
            return Ok(Some(source.scan_schema().clone()));
        }
        self.resolve_adhoc_uri_source_checked(name)
            .map(|source| source.map(|source| source.scan_schema().clone()))
            .map_err(io_to_sql)
    }

    fn discover_pivot_values(
        &self,
        plan: LogicalPlan,
    ) -> exn::Result<Vec<ScalarValue>, goose_sql::SqlError> {
        self.pivot_values(plan).map_err(df_to_sql)
    }

    fn sink_target(&self, name: &str) -> Option<SinkTableTarget> {
        self.sink_target_checked(name).ok().flatten()
    }

    fn sink_target_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<SinkTableTarget>, goose_sql::SqlError> {
        self.resolve_sink_target(name).map_err(io_to_sql)
    }

    fn default_table_format(&self) -> Option<SinkFormat> {
        self.default_table_format_for("")
    }

    fn default_table_format_for(&self, name: &str) -> Option<SinkFormat> {
        let (mount, namespace, _) = self.runtime_mount_for_table(name)?;
        if !mount.read_only && mount.kind == goose_io::mounts::MountKind::IcebergDirectory {
            return Some(SinkFormat::Iceberg);
        }
        (!mount.read_only
            && mount.kind == goose_io::mounts::MountKind::Goose
            && namespace.is_none_or(|ns| matches!(ns, "main" | "default")))
        .then_some(SinkFormat::Goose)
    }

    fn iceberg_catalog_for_create(
        &self,
        name: &str,
        location: &str,
        format: &SinkFormat,
        replace: bool,
    ) -> exn::Result<Option<goose_ir::plan::IcebergCatalogWrite>, goose_sql::SqlError> {
        let Some((mount, namespace, table)) = self.runtime_mount_for_table(name) else {
            return Ok(None);
        };
        if mount.kind != goose_io::mounts::MountKind::IcebergDirectory {
            return Ok(None);
        }
        if mount.read_only || *format != SinkFormat::Iceberg {
            exn::bail!(goose_sql::SqlError::invalid_sql(
                "A writable Iceberg mount and the Iceberg format are required"
            ));
        }
        let credentials = self
            .mount_credentials(mount, &mount.source)
            .map_err(io_to_sql)?;
        let catalog = goose_io::iceberg::directory_catalog::DirectoryCatalog::open(
            &mount.source,
            credentials,
        )
        .map_err(io_to_sql)?;
        catalog
            .bind_write(
                &runtime::directory_table_id(namespace, table),
                location,
                replace,
            )
            .map(Some)
            .map_err(io_to_sql)
    }

    fn default_table_location(&self, name: &str) -> Option<String> {
        use goose_io::mounts::MountKind;

        use self::runtime::safe_child;

        let (mount, namespace, table) = self.runtime_mount_for_table(name)?;
        if mount.read_only {
            return None;
        }
        match mount.kind {
            MountKind::Goose if namespace.is_none_or(|ns| matches!(ns, "main" | "default")) => {
                Some(mount.source.clone())
            }
            MountKind::IcebergDirectory => Some(
                goose_io::iceberg::directory_catalog::DirectoryCatalog::default_location(
                    &mount.source,
                    &runtime::directory_table_id(namespace, table),
                ),
            ),
            MountKind::Directory => {
                let parent = match namespace {
                    Some(namespace) => safe_child(&mount.source, namespace).ok()?,
                    None => mount.source.clone(),
                };
                safe_child(&parent, table).ok()
            }
            _ => None,
        }
    }
}

impl SessionContext {
    /// Statistics lookups may inspect sources already opened by binding.
    fn resident_source(&self, name: &str) -> Option<Arc<dyn TableSource>> {
        if is_information_schema_table(name) {
            return None;
        }
        self.catalog
            .get(name)
            .cloned()
            .or_else(|| self.adhoc_sources.read().get(name).cloned())
    }
}

impl StatisticsProvider for SessionContext {
    fn integer_bounds(&self, table: &str, column: &str) -> Option<(i128, i128)> {
        self.resident_source(table)?.integer_bounds(column)
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<goose_ir::ColumnStatistics> {
        self.resident_source(table)?.column_stats(column)
    }

    fn distinct_estimate(
        &self,
        table: &str,
        column: &str,
    ) -> Option<goose_ir::stats::Estimate<u64>> {
        self.resident_source(table)?.distinct_estimate(column)
    }

    fn equi_join_distinct_estimate(
        &self,
        table: &str,
        column: &str,
    ) -> Option<goose_ir::stats::Estimate<u64>> {
        self.resident_source(table)?
            .equi_join_distinct_estimate(column)
    }

    fn equality_rows(
        &self,
        table: &str,
        column: &str,
        value: &goose_ir::ScalarValue,
    ) -> Option<f64> {
        self.resident_source(table)?
            .estimated_equality_rows(column, value)
    }

    fn column_distinct_count(&self, table: &str, column: &str) -> Option<u64> {
        self.resident_source(table)?
            .estimated_distinct_count(column)
    }

    fn sampled_selectivity(&self, table: &str, filters: &[goose_ir::Expr]) -> Option<f64> {
        if !self.micro_samples.enabled() {
            return None;
        }
        let source = self.resident_source(table)?;
        self.micro_samples
            .selectivity(&self.global, table, &source, filters)
    }

    fn ignored_statistics(&self, name: &str) -> Vec<&'static str> {
        self.resident_source(name)
            .map(|source| source.ignored_statistics().to_vec())
            .unwrap_or_default()
    }

    fn table_stats(&self, name: &str) -> Option<TableStatistics> {
        let ts = self.resident_source(name)?;
        Some(TableStatistics {
            num_rows: ts.estimated_row_count(),
            total_byte_size: ts.estimated_size_bytes(),
        })
    }
}

impl SessionContext {
    pub fn new() -> Self {
        Self::with_config(ExecutionConfig::default())
    }

    fn optimizer_for(config: &ExecutionConfig) -> Optimizer {
        Optimizer::for_worker_pool(config.planning_workers(1), config.broadcast_threshold_bytes)
    }

    pub fn with_config(config: ExecutionConfig) -> Self {
        let optimizer = Self::optimizer_for(&config);
        let global = goose_ir::GlobalContext::current();
        Self {
            catalog_suggestions: true,
            caller: None,
            tenant: Default::default(),
            micro_samples: Arc::new(micro_sample::MicroSampleCache::for_host(&global)),
            global,
            base_stage_mode: config.stage_execution_mode,
            config,
            query_pool: None,
            cancel_flag: None,
            catalog: HashMap::new(),
            inherited_tables: HashMap::new(),
            catalog_revision: 0,
            inherited_revision: None,
            format_registry: Arc::default(),
            adhoc_sources: parking_lot::RwLock::new(HashMap::new()),
            default_storage_credentials: Default::default(),
            location_policy: Default::default(),
            sink_targets: HashMap::new(),
            table_storage: HashMap::new(),
            stdin_buffer: None,
            read_only: false,
            runtime: Arc::new(RuntimeContext::default()),
            restricted_runtime: false,
            workspace_baseline: None,
            spill_dir: None,
            optimizer,
        }
    }

    /// Limits diagnostic name discovery to callers authorized to read the catalog.
    pub fn set_catalog_suggestions(&mut self, enabled: bool) {
        self.catalog_suggestions = enabled;
    }

    pub fn set_caller_identity(&mut self, caller: Option<goose_io::auth::CallerIdentity>) {
        self.caller = caller;
        self.clear_adhoc_sources();
    }

    pub fn with_tenant(mut self, tenant: goose_ir::TenantTag) -> Self {
        self.set_tenant(tenant);
        self
    }
    pub fn set_tenant(&mut self, tenant: goose_ir::TenantTag) {
        self.tenant = tenant;
    }
    pub fn tenant(&self) -> &goose_ir::TenantTag {
        &self.tenant
    }

    pub(crate) fn enter_context(
        &self,
    ) -> (
        goose_ir::GlobalContextGuard,
        Option<goose_ir::tenant::TenantScope>,
    ) {
        (
            self.global.enter(),
            (!self.tenant.is_default()).then(|| self.tenant.enter()),
        )
    }

    /// Uses explicit host inputs for subsequent operations on this session.
    pub fn with_global_context(mut self, global: Arc<goose_ir::GlobalContext>) -> Self {
        self.micro_samples = Arc::new(micro_sample::MicroSampleCache::for_host(&global));
        self.global = global;
        self.clear_adhoc_sources();
        self
    }

    pub fn global_context(&self) -> &Arc<goose_ir::GlobalContext> {
        &self.global
    }

    /// Predicates sampled for cardinality estimation by this session and its forks.
    #[doc(hidden)]
    pub fn micro_samples(&self) -> Vec<micro_sample::MicroSample> {
        self.micro_samples.log()
    }

    pub(crate) fn is_restricted_runtime(&self) -> bool {
        self.restricted_runtime
    }

    pub(crate) fn with_session_read_only(mut self, read_only: bool) -> Self {
        self.read_only |= read_only;
        if self.read_only && !self.restricted_runtime {
            return self.with_restricted_runtime(true);
        }
        self
    }

    /// Restricts mutations through the SQL entry points of this session.
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.set_read_only(read_only);
        self
    }

    pub fn set_read_only(&mut self, read_only: bool) {
        self.read_only = read_only;
    }

    pub fn set_stdin_available(&mut self, available: bool) {
        if available {
            self.stdin_buffer.get_or_insert_with(Arc::default);
        } else {
            self.stdin_buffer = None;
        }
        self.clear_adhoc_sources();
    }

    /// Clones registered tables and settings for an isolated request or connection.
    pub fn fork(&self) -> Self {
        Self {
            catalog_suggestions: self.catalog_suggestions,
            caller: self.caller.clone(),
            tenant: self.tenant.clone(),
            global: self.global.clone(),
            config: self.config.clone(),
            base_stage_mode: self.base_stage_mode,
            query_pool: None,
            cancel_flag: None,
            catalog: self.catalog.clone(),
            inherited_tables: self.catalog.clone(),
            catalog_revision: self.catalog_revision,
            inherited_revision: Some(self.catalog_revision),
            format_registry: Arc::clone(&self.format_registry),
            adhoc_sources: Default::default(),
            default_storage_credentials: self.default_storage_credentials.clone(),
            location_policy: self.location_policy.clone(),
            sink_targets: self.sink_targets.clone(),
            table_storage: self.table_storage.clone(),
            stdin_buffer: self.stdin_buffer.clone(),
            read_only: self.read_only,
            runtime: self.runtime.clone(),
            restricted_runtime: self.restricted_runtime,
            workspace_baseline: self.workspace_baseline.clone(),
            spill_dir: self.spill_dir.clone(),
            optimizer: Self::optimizer_for(&self.config),
            micro_samples: Arc::clone(&self.micro_samples),
        }
    }

    /// Forks a catalog for binding that may execute a data-dependent subquery.
    /// Its drivers participate in the request's scan, timeout and cancellation scopes.
    #[doc(hidden)]
    pub fn fork_for_discovery(&self, cancel: Option<Arc<std::sync::atomic::AtomicBool>>) -> Self {
        let mut session = self.fork();
        session.query_pool = self.query_pool.clone();
        let _deadline = self.config.query_deadline.enter();
        session.config.query_deadline = goose_vector::QueryDeadline::current();
        if let Some(budget) = goose_vector::ScanByteBudget::current_entered() {
            session.config.scan_byte_budget = budget;
        }
        session.cancel_flag = cancel.or_else(|| self.cancel_flag.clone());
        session
    }

    /// Registers a driver for this session and future forks.
    pub fn register_format_driver(
        &mut self,
        driver: Arc<dyn goose_io::FormatDriver>,
    ) -> exn::Result<Option<Arc<dyn goose_io::FormatDriver>>, DataFrameError> {
        let previous = Arc::make_mut(&mut self.format_registry)
            .register(driver)
            .map_err(DataFrameError::from_io)?;
        self.clear_adhoc_sources();
        Ok(previous)
    }

    pub fn unregister_format_driver(
        &mut self,
        name: &str,
    ) -> Option<Arc<dyn goose_io::FormatDriver>> {
        let previous = Arc::make_mut(&mut self.format_registry).unregister(name);
        if previous.is_some() {
            self.clear_adhoc_sources();
        }
        previous
    }

    pub fn format_driver(&self, name: &str) -> Option<Arc<dyn goose_io::FormatDriver>> {
        let _context = self.enter_context();
        self.format_registry.resolve(name)
    }

    /// An empty catalog for building replacement table readers under the same host and grants.
    pub fn registration_context(&self) -> Self {
        let mut ctx = Self::with_config(self.config.clone())
            .with_global_context(self.global.clone())
            .with_location_policy(self.location_policy.clone());
        ctx.format_registry = self.format_registry.clone();
        ctx.default_storage_credentials = self.default_storage_credentials.clone();
        ctx.runtime = self.runtime.clone();
        ctx.restricted_runtime = self.restricted_runtime;
        ctx.workspace_baseline = self.workspace_baseline.clone();
        ctx.base_stage_mode = self.base_stage_mode;
        ctx
    }

    /// The custom formats registered for this session.
    pub fn format_registry(&self) -> &Arc<goose_io::FormatRegistry> {
        &self.format_registry
    }

    /// Copies a table and its write metadata from an operator bootstrap session.
    pub fn import_session_table(&mut self, name: &str, bootstrap: &Self) -> Option<SinkFormat> {
        let source = Arc::clone(bootstrap.catalog.get(name)?);
        self.register_table(name, source);
        if let Some(ownership) = bootstrap.table_storage.get(name) {
            self.table_storage
                .insert(name.to_owned(), ownership.clone());
        }
        let target = bootstrap.sink_targets.get(name)?;
        self.sink_targets.insert(name.to_owned(), target.clone());
        Some(target.format.clone())
    }

    pub fn with_spill_dir(mut self, spill_dir: impl Into<PathBuf>) -> Self {
        self.spill_dir = Some(spill_dir.into());
        self
    }

    pub fn spill_dir(&self) -> Option<&Path> {
        self.spill_dir.as_deref()
    }

    pub fn with_storage_credentials(
        mut self,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> Self {
        self.location_policy = credentials.location_policy().clone();
        self.set_storage_credentials(credentials);
        self
    }

    pub fn set_storage_credentials(
        &mut self,
        credentials: goose_io::credentials::StorageCredentials,
    ) {
        self.default_storage_credentials = credentials.with_location_policy(Default::default());
        self.clear_adhoc_sources();
    }

    pub(super) fn default_credentials(&self) -> goose_io::credentials::StorageCredentials {
        self.default_storage_credentials
            .clone()
            .with_location_policy(self.location_policy.clone())
    }

    pub fn with_location_policy(mut self, policy: goose_io::LocationPolicy) -> Self {
        self.set_location_policy(policy);
        self
    }

    pub fn set_location_policy(&mut self, policy: goose_io::LocationPolicy) {
        self.location_policy = policy;
        self.clear_adhoc_sources();
    }

    pub fn location_policy(&self) -> &goose_io::LocationPolicy {
        &self.location_policy
    }

    /// Attaches a Goose database and selects it as the default.
    pub fn open_goose(path: impl AsRef<Path>) -> exn::Result<Self, DataFrameError> {
        let mut session = Self::new();
        let spec = goose_io::workspace::WorkspaceSpec {
            database: Some("main".into()),
            mounts: [(
                "main".into(),
                goose_io::workspace::WorkspaceMount {
                    kind: "goose".into(),
                    uri: path.as_ref().to_string_lossy().into_owned(),
                    auth: None,
                    options: Default::default(),
                },
            )]
            .into(),
            ..Default::default()
        };
        session.apply_workspace(&spec, goose_io::workspace::WorkspacePosture::TrustedHost)?;
        Ok(session)
    }

    /// Applies a per-request ceiling to the session and each of its scheduled stages.
    pub fn clamp_memory_limit(&mut self, ceiling: usize) {
        self.config.remote_stage_memory_limit_bytes = Some(
            self.config
                .remote_stage_memory_limit_bytes
                .map_or(ceiling, |current| current.min(ceiling)),
        );
        self.config.memory_limit_bytes = Some(
            self.config
                .memory_limit_bytes
                .map_or(ceiling, |current| current.min(ceiling)),
        );
    }

    /// Overrides the workspace preference on a request-local session.
    pub fn set_stage_execution_mode(&mut self, mode: goose_ir::StageExecutionMode) {
        self.config.stage_execution_mode = mode;
    }

    pub fn config(&self) -> &ExecutionConfig {
        &self.config
    }

    pub fn catalog(&self) -> &HashMap<String, Arc<dyn TableSource>> {
        &self.catalog
    }

    pub fn optimizer(&self) -> &Optimizer {
        &self.optimizer
    }

    /// Prepare snapshot statistics once per referenced table, outside cost enumeration.
    #[doc(hidden)]
    pub fn prepare_statistics(&self, plan: &LogicalPlan) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        for name in goose_optimizer::rules::cte::statistics_tables(plan) {
            if let Some(source) = self.resident_source(&name) {
                source
                    .prepare_statistics()
                    .map_err(DataFrameError::from_io)?;
            }
        }
        Ok(())
    }

    /// Plans a bound query for the optimizer and physical engine.
    #[doc(hidden)]
    pub fn optimize_logical(&self, plan: &LogicalPlan) -> exn::Result<LogicalPlan, DataFrameError> {
        self.optimize_owned_plan(plan.clone())
    }

    pub(crate) fn optimize_owned_plan(
        &self,
        plan: LogicalPlan,
    ) -> exn::Result<LogicalPlan, DataFrameError> {
        let _context = self.enter_context();
        self.prepare_statistics(&plan)?;
        self.optimizer()
            .optimize_with_stats(plan, Some(self))
            .map_err(|e| exn::Exn::new(DataFrameError::from(e)))
    }

    #[doc(hidden)]
    pub fn scan_location_key(
        format: &str,
        location: &str,
        options: &std::collections::BTreeMap<String, String>,
    ) -> exn::Result<String, DataFrameError> {
        scan_uri::scan_uri_key(format, location, options).map_err(DataFrameError::from_io)
    }

    #[doc(hidden)]
    pub fn physical_query_plan(
        &self,
        plan: &LogicalPlan,
    ) -> exn::Result<goose_exec::PhysicalPlan, DataFrameError> {
        let _context = self.enter_context();
        let optimized = self.optimize_logical(plan)?;
        Ok(self.plan_optimized(&optimized, true)?.0)
    }

    #[doc(hidden)]
    pub fn execute_logical_plan(
        &self,
        plan: LogicalPlan,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        PlannedQuery { ctx: self, plan }.collect_with_profile()
    }

    fn pivot_values(&self, plan: LogicalPlan) -> exn::Result<Vec<ScalarValue>, DataFrameError> {
        let query = PlannedQuery { ctx: self, plan };
        let mut values = Vec::new();
        for batch in query.execute_stream()? {
            let compact = batch?.compact();
            values.extend((0..compact.num_rows).map(|row| compact.column(0).get_scalar(row)));
        }
        Ok(values)
    }

    pub fn resolve_dynamic_pivot(
        &self,
        statement: SqlStatement,
    ) -> exn::Result<SqlStatement, DataFrameError> {
        if let SqlStatement::DynamicPivot(pivot) = statement {
            let values = self.pivot_values(pivot.discovery_plan())?;
            pivot.resolve(values).map_err(DataFrameError::from_sql)
        } else {
            Ok(statement)
        }
    }

    pub(crate) fn bound_sql(&self, query: &str) -> exn::Result<SqlStatement, DataFrameError> {
        if self.read_only {
            goose_sql::validate_read_only_sql(query).map_err(|reason| {
                DataFrameError::invalid_sql(format!("Read-only SQL session: {reason}"))
            })?;
        }
        let statement = sql_to_plan(query, self).map_err(DataFrameError::from_sql)?;
        let statement = self.runtime_statement(statement);
        let statement = self.resolve_dynamic_pivot(statement)?;
        self.validate_statement_location(&statement)?;
        Ok(statement)
    }

    /// Resolves the physical Goose table name for a sink into an attached database.
    pub fn mounted_goose_table_name<'a>(&self, name: &'a str, location: &str) -> Option<&'a str> {
        let (mount, namespace, _) = self.runtime_mount_for_table(name)?;
        (mount.kind == goose_io::mounts::MountKind::Goose
            && namespace.is_none_or(|ns| matches!(ns, "main" | "default"))
            && goose_io::same_storage_location(&mount.source, location))
        .then(|| name.rsplit('.').next())
        .flatten()
    }

    pub fn runtime_statement(&self, mut statement: SqlStatement) -> SqlStatement {
        let sink = match &mut statement {
            SqlStatement::Query(LogicalPlan::Sink { spec, .. })
            | SqlStatement::Explain {
                plan: LogicalPlan::Sink { spec, .. },
                ..
            } => Some(spec),
            _ => None,
        };
        if let Some(spec) = sink.filter(|spec| spec.format == SinkFormat::Goose) {
            if let Some(table) = spec
                .table_name
                .as_deref()
                .and_then(|name| self.mounted_goose_table_name(name, &spec.target_path))
            {
                spec.options.goose_table = Some(table.to_owned());
            }
        }
        statement
    }

    #[doc(hidden)]
    pub fn query_logical_plan(&self, query: &str) -> exn::Result<LogicalPlan, DataFrameError> {
        let _context = self.enter_context();
        match self.bound_sql(query)? {
            SqlStatement::DynamicPivot(_) => unreachable!("dynamic pivot resolved during binding"),
            SqlStatement::Query(plan) => Ok(plan),
            SqlStatement::Explain { .. } => exn::bail!(DataFrameError::invalid_sql(
                "EXPLAIN requires statement execution"
            )),
            metadata @ (SqlStatement::ShowTables | SqlStatement::DescribeTable { .. }) => {
                let (batches, schema) = self.metadata_batches(metadata, |_| None)?;
                let rows = batches
                    .iter()
                    .flat_map(|batch| {
                        (0..batch.num_rows).map(|row| {
                            batch
                                .columns
                                .iter()
                                .map(|col| col.get_scalar(row))
                                .collect()
                        })
                    })
                    .collect::<Vec<_>>();
                let plan = if rows.is_empty() {
                    LogicalPlan::EmptyRelation {
                        schema,
                        produce_one_row: false,
                    }
                } else {
                    LogicalPlan::Values { schema, rows }
                };
                Ok(plan)
            }
            SqlStatement::Context(_) => exn::bail!(DataFrameError::invalid_sql(
                "Catalog statements require statement execution"
            )),
            SqlStatement::LoadSample(_) => exn::bail!(DataFrameError::invalid_sql(
                "Sample imports require execute_etl_sql"
            )),
            SqlStatement::CreateTable { .. }
            | SqlStatement::DropTable { .. }
            | SqlStatement::NoOp { .. } => exn::bail!(DataFrameError::invalid_sql(
                "DDL requires statement execution"
            )),
        }
    }

    pub fn execute_etl_sql(&mut self, query: &str) -> exn::Result<SqlOutput, DataFrameError> {
        let _context = self.enter_context();
        let statements = goose_sql::split_sql_statement_ranges(query);
        let Some((last, prior)) = statements.split_last() else {
            return self.execute_etl_statement(query);
        };
        let mut execute = |range: &std::ops::Range<usize>| {
            self.execute_etl_statement(&query[range.clone()])
                .map_err(|e| DataFrameError::remap_sql(e, query, |s| s.offset(range.start)))
        };
        for range in prior {
            execute(range)?;
        }
        execute(last)
    }

    fn execute_etl_statement(&mut self, query: &str) -> exn::Result<SqlOutput, DataFrameError> {
        let prev_hash = self.config.query_hash.take();
        match goose_exec::flow::resolve_config_checked() {
            goose_exec::flow::FlowSampleConfigResolution::Enabled(_) => {
                self.config.query_hash = Some(goose_exec::flow::hash_query_text(query));
            }
            goose_exec::flow::FlowSampleConfigResolution::Disabled => {}
            goose_exec::flow::FlowSampleConfigResolution::Invalid(msg) => {
                goose_io::execution_log::warn_message("flow_sampling_disabled", &msg);
            }
        }
        let result = self
            .bound_sql(query)
            .and_then(|stmt| self.execute_bound_etl_statement(stmt));
        self.config.query_hash = prev_hash;
        result
    }

    pub(crate) fn execute_bound_etl_statement(
        &mut self,
        stmt: SqlStatement,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        match stmt {
            SqlStatement::LoadSample(spec) => self.execute_sample_load(&spec),
            SqlStatement::Context(statement) => self.execute_context_statement(*statement),
            SqlStatement::DynamicPivot(_) => unreachable!("dynamic pivot resolved during binding"),
            SqlStatement::Query(plan) => {
                let (plan, temp) = Self::split_temp_sink(plan);
                if let Some(spec) = temp {
                    let (batches, profile) = self.execute_temp_input(plan, &spec)?;
                    return Ok(SqlOutput::Rows {
                        batches,
                        schema: SinkSpec::output_schema(),
                        profile,
                    });
                }
                let sink_spec: Option<SinkSpec> = match &plan {
                    LogicalPlan::Sink { spec, .. } => Some(spec.clone()),
                    _ => None,
                };
                let (batches, schema, profile) = {
                    let df = PlannedQuery { ctx: self, plan };
                    let schema = df.schema();
                    let (batches, profile) = df.collect_with_profile()?;
                    (batches, schema, profile)
                };
                if let Some(spec) = sink_spec {
                    self.clear_adhoc_sources();
                    self.refresh_committed_sink(&spec)?;
                }
                Ok(SqlOutput::Rows {
                    batches,
                    schema,
                    profile,
                })
            }
            SqlStatement::Explain {
                plan,
                verbose,
                analyze,
            } => {
                let (plan, temp) = if analyze {
                    Self::split_temp_sink(plan)
                } else {
                    (plan, None)
                };
                if let Some(spec) = temp {
                    let tree = plan.display_tree();
                    let (_, profile) = self.execute_temp_input(plan, &spec)?;
                    return Ok(SqlOutput::Explain(goose_io::redact_uri_in_text(&format!(
                        "{tree}\n{}",
                        profile.format_tree()
                    ))));
                }
                let sink_spec: Option<SinkSpec> = if analyze {
                    match &plan {
                        LogicalPlan::Sink { spec, .. } => Some(spec.clone()),
                        _ => None,
                    }
                } else {
                    None
                };
                let text = {
                    let df = PlannedQuery { ctx: self, plan };
                    explain_dataframe(&df, verbose, analyze)?
                };
                if let Some(spec) = sink_spec {
                    self.clear_adhoc_sources();
                    self.refresh_committed_sink(&spec)?;
                }
                Ok(SqlOutput::Explain(goose_io::redact_uri_in_text(&text)))
            }
            direct => self.execute_direct_ddl_or_metadata(direct, |_| None),
        }
    }

    pub(crate) fn execute_physical_stream(
        &self,
        plan: goose_exec::PhysicalPlan,
        schema: Schema,
        catalog: HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<RecordBatchStream, DataFrameError> {
        let _context = self.enter_context();
        let PhysicalResources { catalog, runtime } = self.execution_resources(&plan, catalog)?;
        plan.register_scan_progress(&self.config.scan_byte_budget, &catalog);
        if !matches!(self.config.execution_mode, goose_exec::ExecutionMode::Local) {
            let coordinator = Coordinator::with_sink_runtime(runtime);
            let config = self.config.clone();
            let global = self.global.clone();
            let tenant = self.tenant.clone();
            let cancelled = self.cancel_flag.clone().unwrap_or_default();
            if matches!(plan, goose_exec::PhysicalPlan::Sink { .. }) {
                let (batches, profile) = coordinator
                    .execute_plan_cancellable(&plan, &config, &catalog, Some(cancelled))
                    .map_err(DataFrameError::from_distributed)?;
                return Ok(RecordBatchStream::collected(schema, batches, profile));
            }
            return RecordBatchStream::distributed(
                schema,
                cancelled.clone(),
                config.query_deadline,
                move |output| {
                    let _global = global.enter();
                    let _tenant = tenant.enter();
                    let _deadline = config.query_deadline.enter();
                    let _budget = config.scan_byte_budget.enter();
                    let (batches, profile) = coordinator
                        .execute_plan_with_output(
                            &plan,
                            &config,
                            &catalog,
                            Some(cancelled),
                            None,
                            None,
                            Some(&output),
                        )
                        .map_err(DataFrameError::from_distributed)?;
                    for batch in batches {
                        output(batch).map_err(DataFrameError::from_exec)?;
                    }
                    Ok(profile)
                },
            );
        }
        let spill = runtime
            .open_spill_runtime()
            .map_err(DataFrameError::from_io)?;
        let mut context =
            goose_exec::ExecutionContext::local(&self.config, &catalog).with_sink_runtime(runtime);
        if let Some(flag) = &self.cancel_flag {
            context = context.with_shared_cancelled(flag.clone());
        }
        context.memory_pool = self.query_pool.clone();
        context.spill_runtime = spill;
        let stream = goose_exec::LocalStreamContext::capture(&context)
            .and_then(|resources| resources.open(plan, catalog))
            .map_err(DataFrameError::from_exec)?;
        Ok(RecordBatchStream::pull(schema, stream))
    }

    pub fn execute_physical(
        &self,
        plan: &goose_exec::PhysicalPlan,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        let _context = self.enter_context();
        let mut names = plan.base_tables();
        names.sort_unstable();
        names.dedup();
        let catalog = self.catalog_for_plan_tables(&names, false)?;
        self.execute_physical_with_catalog(plan, catalog)
    }

    pub(crate) fn execute_physical_with_catalog(
        &self,
        plan: &goose_exec::PhysicalPlan,
        catalog: HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        let _context = self.enter_context();
        let PhysicalResources { catalog, runtime } = self.execution_resources(plan, catalog)?;
        Coordinator::with_sink_runtime(runtime)
            .execute_plan_cancellable(plan, &self.config, &catalog, self.cancel_flag.clone())
            .map_err(DataFrameError::from_distributed)
    }

    fn execution_resources(
        &self,
        plan: &goose_exec::PhysicalPlan,
        catalog: HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<PhysicalResources, DataFrameError> {
        if let goose_exec::PhysicalPlan::Sink { spec, input } = plan {
            self.validate_sink_write(spec, &input.schema())?;
        }
        let credentials = if let goose_exec::PhysicalPlan::Sink { spec, .. } = plan {
            self.credentials_for_sink(&spec.target_path, spec.table_name.as_deref())
                .map_err(DataFrameError::from_io)?
        } else {
            self.default_credentials()
        };
        let runtime: Arc<dyn goose_vector::SinkRuntime> = Arc::new(
            goose_io::IoStorageProvider::with_credentials(credentials)
                .with_spill_dir(self.spill_dir.clone())
                .with_format_registry(Arc::clone(&self.format_registry)),
        );
        Ok(PhysicalResources { catalog, runtime })
    }
}

fn explain_dataframe(
    df: &PlannedQuery<'_>,
    verbose: bool,
    analyze: bool,
) -> exn::Result<String, DataFrameError> {
    if analyze {
        df.explain_analyze_with_trace(verbose)
    } else if verbose {
        df.explain_verbose()
    } else {
        df.explain()
    }
}

pub(super) fn rows_output(batches: Vec<RowVector>, schema: Schema) -> SqlOutput {
    SqlOutput::Rows {
        batches,
        schema,
        profile: ExecutionProfile::default(),
    }
}

pub(super) fn ddl_status_output(msg: &str) -> exn::Result<SqlOutput, DataFrameError> {
    let (batches, schema) = build_ddl_status_batch(msg)?;
    Ok(rows_output(batches, schema))
}

#[cfg(test)]
#[path = "context_tests.rs"]
mod tests;
