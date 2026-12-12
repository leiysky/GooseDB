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

//! Stateless SQL coordination, session overlays, worker routing, and protocol gateways.

pub mod catalog;
pub mod cluster;
mod direct;
pub mod error;
mod execution;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod fuzzing;
pub mod history;
pub mod jobs;
pub mod notebooks;
pub use error::ControlError;
pub use goose_sql::ContextStatement;
pub use goose_sql::parse_context_sql;
pub use goose_sql::split_sql_prefix;
pub use goose_sql::split_sql_statement_ranges;
pub use goose_sql::split_sql_statements;
pub use goose_sql::validate_sql_syntax;
pub use jobs::BearerToken;
pub use jobs::DEFAULT_MAX_INPUT_BYTES;
pub use jobs::DEFAULT_MAX_INPUT_ROWS;
pub use jobs::JobManager;
pub use jobs::JobOptions;
pub use jobs::JobRecord;
pub use jobs::JobRequest;
pub use jobs::JobState;
pub use jobs::JobStore;
pub use jobs::MemoryJobStore;
pub use notebooks::SourceVersionDriftDto;
pub use notebooks::SourceVersionDto;
mod catalog_refresh;
mod http_client;
mod http_protocol;
pub mod http_server;
mod local_admission;
mod metrics;
mod planning;
mod pool;
pub mod provisioner;
mod routing;
mod worker_bootstrap;
use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

pub use catalog::CatalogView;
pub use catalog::ControlCatalog;
pub use catalog::FieldDto;
pub use catalog::FileDiagnosticDto;
pub use catalog::IcebergSnapshotDto;
pub use catalog::SMALL_FILE_THRESHOLD_BYTES;
pub use catalog::TableKind;
pub use catalog::TableMaintenanceReport;
pub use catalog::TableRecord;
pub use cluster::AutoscalerMetrics;
pub use cluster::ClusterSnapshot;
pub use cluster::ClusterState;
pub use cluster::DEFAULT_SCALE_OUT_THRESHOLD_BYTES;
pub use cluster::WorkerEntry;
pub use cluster::WorkerLifecycleState;
pub use cluster::estimate_logical_scan_bytes;
pub use cluster::estimate_physical_scan_bytes;
use fastant::Instant;
use fastrace::prelude::*;
use goose_dataframe::SessionContext;
pub use goose_dataframe::context::OptimizeOptions;
use goose_exec::Coordinator;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::PhysicalPlanner;
use goose_io::ParquetEncodeReport;
use goose_io::SinkCommitSummary;
use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_sql::SchemaProvider;
use goose_sql::SinkTableTarget;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;
use goose_vector::RowVector;
pub use history::MetricsDto;
pub use history::ProfileNodeDto;
pub use history::QueryHistory;
pub use history::QueryRecord;
pub use history::QueryStatus;
pub use history::RboTraceDto;
pub use history::RoutingMode;
pub use history::ShuffleProfileDto;
pub use history::aggregate_bytes_scanned;
pub use history::batches_to_json_rows;
pub use history::execution_profile_to_dto;
pub use history::metrics_to_dto;
pub use history::now_epoch_ms;
pub use history::profile_node_to_dto;
pub use history::rbo_trace_to_dtos;
pub use history::scalar_to_json;
pub use http_client::HttpResponse;
pub use http_client::http_post_json;
pub use http_client::http_request;
pub use http_client::http_request_with_timeout;
pub use http_server::HttpControlServer;
pub use pool::PoolConfig;
pub use pool::PoolGuard;
pub use provisioner::DesiredPoolState;
pub use provisioner::ManualProvisioner;
pub use provisioner::WebhookProvisioner;
pub use provisioner::WorkerProvisioner;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
pub use worker_bootstrap::WorkerBootstrapDto;
pub use worker_bootstrap::detect_advertise_host;
pub use worker_bootstrap::discover_worker_bootstrap;
pub use worker_bootstrap::format_host_port;
pub use worker_bootstrap::is_usable_advertise_ip;
pub use worker_bootstrap::parse_coordinator_urls;

#[derive(Clone)]
pub struct ControlPlaneConfig {
    pub allow_local_paths: bool,
    pub allowed_local_roots: Vec<PathBuf>,
    pub cors_allow_origins: Vec<String>,
    pub mode: String,
    /// Host explicitly advertised to direct workers for shared query scan budgets.
    pub coordinator_advertise_host: Option<String>,
    pub scale_out_threshold_bytes: u64,
    pub num_threads: usize,
    pub max_history: usize,
    pub warehouse_dir: Option<PathBuf>,
    /// Optional unified warehouse location URI (`./lake`, `file:///...`, `s3://bucket/lake`,
    /// `gs://...`, `az://...`) used for unqualified `CREATE TABLE` / `CTAS` targets.
    pub warehouse_location: Option<String>,
    /// Default scoped storage credentials used for remote object-storage sinks, discovery, and
    /// compaction when a table does not carry its own vended grants.
    pub default_storage_credentials: goose_io::credentials::StorageCredentials,
    /// Local coordinator memory ceiling. Each remote worker has an independent budget.
    pub memory_limit_bytes: Option<usize>,
    /// Distributed shuffle transfer strategy (`Auto` / `DirectTcp` / `ObjectStore`).
    pub shuffle_mode: goose_exec::ShuffleMode,
    /// Inter-worker TCP shuffle wire compression policy (`Auto` / `Always` / `Never`).
    pub shuffle_wire_compression: goose_exec::ShuffleWireCompression,
    /// Optional object-store shuffle root URI (e.g. `s3://bucket/_goose_shuffle`). When `None`
    /// and `warehouse_location` is a remote URI, defaults to
    /// `<warehouse_location>/_goose_shuffle`.
    pub shuffle_uri: Option<String>,
    /// Optional explicit local spill directory (`<scratch_dir>/spill`) enabling external operator
    /// spill (`Sort`, `HashAgg`, `HashJoin`). `None` by default (100% zero-disk).
    pub spill_dir: Option<PathBuf>,
}

impl std::fmt::Debug for ControlPlaneConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlPlaneConfig")
            .field("mode", &self.mode)
            .field("allow_local_paths", &self.allow_local_paths)
            .field(
                "warehouse_location",
                &self.warehouse_location.as_deref().map(goose_io::redact_uri),
            )
            .field("num_threads", &self.num_threads)
            .field("memory_limit_bytes", &self.memory_limit_bytes)
            .field("shuffle_mode", &self.shuffle_mode)
            .field("shuffle_wire_compression", &self.shuffle_wire_compression)
            .field(
                "shuffle_uri",
                &self.shuffle_uri.as_deref().map(goose_io::redact_uri),
            )
            .finish_non_exhaustive()
    }
}

impl Default for ControlPlaneConfig {
    fn default() -> Self {
        let cpus = goose_ir::GlobalContext::current().available_parallelism();
        Self {
            allow_local_paths: false,
            allowed_local_roots: Vec::new(),
            cors_allow_origins: Vec::new(),
            mode: "serve".into(),
            coordinator_advertise_host: None,
            scale_out_threshold_bytes: DEFAULT_SCALE_OUT_THRESHOLD_BYTES,
            num_threads: cpus,
            max_history: 200,
            warehouse_dir: None,
            warehouse_location: None,
            default_storage_credentials: Default::default(),
            memory_limit_bytes: None,
            shuffle_mode: goose_exec::ShuffleMode::Auto,
            shuffle_wire_compression: goose_exec::ShuffleWireCompression::Auto,
            shuffle_uri: None,
            spill_dir: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExplainResponse {
    pub logical_plan: String,
    pub optimized_plan: String,
    pub physical_plan: String,
    pub rbo_trace: Vec<RboTraceDto>,
    pub estimated_scan_bytes: u64,
    pub recommended_routing: RoutingMode,
}

#[derive(Debug, Clone)]
pub struct QueryExecutionResponse {
    pub(crate) committed: bool,
    pub query_id: u64,
    pub routing_mode: RoutingMode,
    pub wall_ms: f64,
    pub schema: Schema,
    pub batches: Vec<RowVector>,
    pub columns: Vec<FieldDto>,
    pub rows: Vec<Vec<Value>>,
    pub total_rows: usize,
    pub truncated: bool,
    pub bytes_scanned: u64,
    pub spilled_bytes: u64,
    pub pruned_row_groups: u64,
    pub pruned_files: u64,
    pub logical_plan: String,
    pub optimized_plan: String,
    pub physical_plan: String,
    pub rbo_trace: Vec<RboTraceDto>,
    pub profile: Option<ProfileNodeDto>,
    pub sink_summary: Option<SinkCommitSummary>,
    pub explain_text: Option<String>,
}

impl QueryExecutionResponse {
    fn empty(query_id: u64, routing_mode: RoutingMode, wall_ms: f64) -> Self {
        Self {
            committed: false,
            query_id,
            routing_mode,
            wall_ms,
            schema: Schema::empty(),
            batches: vec![],
            columns: vec![],
            rows: vec![],
            total_rows: 0,
            truncated: false,
            bytes_scanned: 0,
            spilled_bytes: 0,
            pruned_row_groups: 0,
            pruned_files: 0,
            logical_plan: String::new(),
            optimized_plan: String::new(),
            physical_plan: String::new(),
            rbo_trace: vec![],
            profile: None,
            sink_summary: None,
            explain_text: None,
        }
    }

    /// Returns a consolidated white-box `ParquetEncodeReport` across all written sink shards.
    pub fn aggregated_encode_report(&self) -> Option<ParquetEncodeReport> {
        self.sink_summary
            .as_ref()?
            .aggregated_encode_report(self.wall_ms)
    }
}

/// Operator configuration snapshotted once when a request or connection begins.
#[derive(Default)]
struct InstanceBaseline {
    runtime: Arc<goose_dataframe::RuntimeContext>,
    local_roots: Vec<PathBuf>,
    tables: Option<SessionContext>,
}

/// Unified Control Plane facade coordinating live catalog, RBO/physical planner,
/// adaptive scale-up/scale-out routing, query history, and white-box telemetry.
#[derive(Clone)]
pub struct ControlPlane {
    principal: Arc<goose_io::auth::Principal>,
    caller: Option<goose_io::auth::CallerIdentity>,
    tenant: Option<goose_ir::TenantTag>,
    global: Arc<goose_ir::GlobalContext>,
    coordinator: Arc<Coordinator>,
    pub jobs: Arc<JobManager>,
    pub catalog: ControlCatalog,
    baseline: Arc<parking_lot::RwLock<InstanceBaseline>>,
    operator_runtime: Option<Arc<goose_dataframe::RuntimeContext>>,
    overlay: bool,
    pub history: Arc<QueryHistory>,
    pub cluster: Arc<ClusterState>,
    draining: Arc<std::sync::atomic::AtomicBool>,
    coordinator_http_url: Arc<parking_lot::RwLock<Option<String>>>,
    spilled_bytes: Arc<std::sync::atomic::AtomicU64>,
    pub(crate) cors_allow_origins: Arc<[String]>,
    pub mode: String,
    pub warehouse_dir: Option<PathBuf>,
    pub warehouse_location: Option<String>,
    pub spill_dir: Option<PathBuf>,
    pub default_storage_credentials: goose_io::credentials::StorageCredentials,
    catalog_update: Arc<CatalogGate>,
    adhoc_write_epoch: Arc<std::sync::atomic::AtomicU64>,
}

#[derive(Default)]
struct CatalogGate {
    // Serialize binding and execution of mutations while staged output is private.
    writer: parking_lot::Mutex<()>,
    // Readers hold a consistent view across storage publication and catalog refresh.
    snapshot: parking_lot::RwLock<()>,
}

impl CatalogGate {
    fn read(&self) -> parking_lot::RwLockReadGuard<'_, ()> {
        self.snapshot.read()
    }

    fn write(
        &self,
    ) -> (
        parking_lot::MutexGuard<'_, ()>,
        parking_lot::RwLockWriteGuard<'_, ()>,
    ) {
        (self.writer.lock(), self.snapshot.write())
    }
}

fn parse_tenant(
    id: Option<&str>,
    weight: Option<&str>,
) -> Result<goose_ir::TenantTag, ControlError> {
    let weight = match weight {
        None => goose_ir::tenant::DEFAULT_TENANT_WEIGHT,
        Some(s) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => s
            .parse()
            .map_err(|_| ControlError::invalid_sql("Invalid tenant weight"))?,
        Some(_) => return Err(ControlError::invalid_sql("Invalid tenant weight")),
    };
    goose_ir::TenantTag::new(id.unwrap_or(goose_ir::tenant::DEFAULT_TENANT_ID), weight)
        .map_err(|e| ControlError::invalid_sql(e.to_string()))
}

fn spawn_blocking<F, T>(run: F) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let global = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    tokio::task::spawn_blocking(move || {
        let _tenant = tenant.enter();
        let _context = global.enter();
        run()
    })
}

impl ControlPlane {
    pub fn new(cfg: ControlPlaneConfig) -> Self {
        let effective_shuffle_uri = cfg.shuffle_uri.clone().or_else(|| {
            cfg.warehouse_location
                .as_deref()
                .filter(|loc| goose_io::is_remote_uri(loc))
                .map(|loc| format!("{}/_goose_shuffle", loc.trim_end_matches('/')))
        });
        let mut exec_cfg = ExecutionConfig::default()
            .with_num_drivers(cfg.num_threads.max(1))
            .with_memory_limit_bytes(cfg.memory_limit_bytes);
        exec_cfg.shuffle_mode = cfg.shuffle_mode;
        exec_cfg.shuffle_wire_compression = cfg.shuffle_wire_compression;
        exec_cfg.shuffle_uri = effective_shuffle_uri.clone();
        let location_policy = if cfg.allow_local_paths {
            let mut policy = goose_io::LocationPolicy::default();
            if !matches!(cfg.mode.as_str(), "cli" | "sql") {
                policy.http = goose_io::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback;
            }
            policy
        } else {
            let roots = cfg
                .allowed_local_roots
                .iter()
                .chain(&cfg.warehouse_dir)
                .filter_map(|path| path.canonicalize().ok())
                .collect();
            goose_io::LocationPolicy::confined(roots)
        };
        let catalog = ControlCatalog::new(exec_cfg).with_location_policy(location_policy);
        if !cfg.default_storage_credentials.is_empty() {
            catalog.set_default_storage_credentials(cfg.default_storage_credentials.clone());
        }
        let sink_runtime: Arc<dyn goose_vector::SinkRuntime> = Arc::new(
            goose_io::IoStorageProvider::with_credentials(cfg.default_storage_credentials.clone())
                .with_spill_dir(cfg.spill_dir.clone()),
        );
        let cluster = Arc::new(ClusterState::new(cfg.scale_out_threshold_bytes));
        cluster.set_shuffle_uri(effective_shuffle_uri);
        Self {
            principal: Arc::new(goose_io::auth::Principal::operator()),
            caller: None,
            tenant: Default::default(),
            global: goose_ir::GlobalContext::current(),
            coordinator: Arc::new(
                Coordinator::with_sink_runtime(sink_runtime)
                    .with_worker_activity(cluster.clone())
                    .with_advertise_host(cfg.coordinator_advertise_host),
            ),
            jobs: Arc::new(JobManager::in_memory(Arc::new(MemoryJobStore::new(
                cfg.max_history,
            )))),
            catalog,
            baseline: Arc::default(),
            operator_runtime: None,
            overlay: false,
            history: Arc::new(QueryHistory::new(cfg.max_history)),
            cluster,
            draining: Arc::default(),
            coordinator_http_url: Arc::default(),
            spilled_bytes: Default::default(),
            cors_allow_origins: cfg.cors_allow_origins.into(),
            mode: cfg.mode,
            warehouse_dir: cfg.warehouse_dir,
            warehouse_location: cfg.warehouse_location,
            spill_dir: cfg.spill_dir,
            default_storage_credentials: cfg.default_storage_credentials,
            catalog_update: Arc::default(),
            adhoc_write_epoch: Arc::default(),
        }
    }

    pub fn with_tenant(mut self, tenant: goose_ir::TenantTag) -> Self {
        self.tenant = Some(tenant);
        self
    }
    pub fn tenant(&self) -> goose_ir::TenantTag {
        self.tenant
            .clone()
            .unwrap_or_else(goose_ir::TenantTag::current)
    }
    pub fn session_overlay_with_tenant(&self, tenant: goose_ir::TenantTag) -> Self {
        self.session_overlay().with_tenant(tenant)
    }
    fn enter_tenant(&self) -> Option<goose_ir::TenantScope> {
        self.tenant.as_ref().map(goose_ir::TenantTag::enter)
    }

    /// Uses an explicit host context for requests and new SQL session overlays.
    pub fn with_global_context(mut self, global: Arc<goose_ir::GlobalContext>) -> Self {
        self.catalog = self.catalog.fork_with_global_context(global.clone());
        self.global = global;
        self
    }

    pub fn global_context(&self) -> &Arc<goose_ir::GlobalContext> {
        &self.global
    }

    /// Applies a complete operator bootstrap and publishes it only after every statement succeeds.
    pub fn reload_workspace(
        &self,
        warehouse: Option<&str>,
        spec: Option<&goose_io::workspace::WorkspaceSpec>,
    ) -> exn::Result<(), ControlError> {
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        let mut session = self
            .catalog
            .read_session()
            .fork()
            .with_runtime_context(Arc::default());
        session.set_location_policy(goose_io::LocationPolicy::default());
        use goose_io::workspace::WorkspaceMount;
        use goose_io::workspace::WorkspacePosture;
        let mut full = spec.cloned().unwrap_or_default();
        if full.mounts.values().any(|m| m.compute().is_some()) {
            exn::bail!(ControlError::invalid_sql(
                "Remote catalog bindings are client-only. Configure the storage mount on the coordinator"
            ));
        }
        if let Some(location) = warehouse {
            let inferred = goose_io::mounts::MountSpec::new(
                location,
                Some("main".into()),
                [],
                session.location_policy(),
            )
            .map_err(ControlError::from_io)?;
            full.mounts.entry("main".into()).or_insert(WorkspaceMount {
                kind: inferred.kind.as_str().into(),
                uri: location.into(),
                auth: None,
                options: Default::default(),
            });
            full.database.get_or_insert_with(|| "main".into());
        }
        session
            .apply_workspace(&full, WorkspacePosture::TrustedHost)
            .map_err(ControlError::from_dataframe)?;
        let runtime = session.runtime_context();
        let mut local_roots = Vec::new();
        for mount in runtime.mounts().iter() {
            if matches!(
                mount.kind,
                goose_io::mounts::MountKind::Goose | goose_io::mounts::MountKind::Directory
            ) && !goose_io::is_remote_uri(&mount.source)
            {
                let path = goose_io::local_path_from_location(&mount.source)
                    .map_err(ControlError::from_io)?;
                local_roots.push(
                    goose_io::LocalPathPolicy::resolve_path(&path)
                        .map_err(ControlError::from_io)?,
                );
            }
        }
        *self.baseline.write() = InstanceBaseline {
            runtime,
            local_roots,
            tables: Some(session),
        };
        self.invalidate_adhoc_epoch();
        Ok(())
    }

    pub(crate) fn sync_adhoc_epoch(&self) {
        self.catalog.sync_adhoc_epoch(
            self.adhoc_write_epoch
                .load(std::sync::atomic::Ordering::Acquire),
        );
    }

    pub(crate) fn invalidate_adhoc_epoch(&self) {
        self.catalog.clear_adhoc_sources();
        self.adhoc_write_epoch
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    /// Creates an isolated SQL session using the current operator baseline.
    pub fn session_overlay(&self) -> Self {
        let baseline = self.baseline.read();
        let mut overlay = self.clone();
        overlay.overlay = true;
        overlay.operator_runtime = Some(Arc::clone(&baseline.runtime));
        overlay.catalog = self.catalog.fork_for_session(
            baseline.runtime.clone(),
            &baseline.local_roots,
            baseline.tables.as_ref(),
            !matches!(self.mode.as_str(), "cli" | "sql"),
        );
        {
            let mut state = overlay.catalog.write_state();
            state.session.set_caller_identity(self.caller.clone());
            state
                .session
                .set_catalog_suggestions(self.principal.scopes.contains("query:read"));
        }
        overlay
    }

    fn query_read_limits(
        &self,
        overlay: Option<&goose_io::workspace::WorkspaceSpec>,
        submission: Option<std::num::NonZeroU32>,
    ) -> exn::Result<goose_vector::ReadLimits, ControlError> {
        let host = self
            .operator_runtime
            .clone()
            .unwrap_or_else(|| self.baseline.read().runtime.clone());
        let mut limits = host.read_limits().map_err(ControlError::from_io)?;
        limits.intersect(
            self.catalog
                .read_session()
                .workspace()
                .read_limits()
                .map_err(ControlError::from_io)?,
        );
        if let Some(workspace) = overlay {
            limits.intersect(workspace.read_limits().map_err(ControlError::from_io)?);
        }
        limits.max_inflight = limits.max_inflight.into_iter().chain(submission).min();
        Ok(limits)
    }

    fn configure_shuffle(&self, config: &mut ExecutionConfig) -> exn::Result<(), ControlError> {
        if !matches!(
            config.execution_mode,
            goose_exec::ExecutionMode::DistributedTcp { .. }
        ) || config.shuffle_mode != goose_exec::ShuffleMode::ObjectStore
        {
            return Ok(());
        }
        let Some(root) = config.shuffle_uri.as_deref() else {
            return Ok(());
        };
        let runtime = self
            .operator_runtime
            .clone()
            .unwrap_or_else(|| self.baseline.read().runtime.clone());
        let credentials = match runtime.secrets().for_object_location(root, false) {
            Some(secret) => secret
                .storage_credentials(root)
                .map_err(ControlError::from_io)?,
            None => self.default_storage_credentials.clone(),
        };
        config.shuffle_credentials = credentials
            .wire_entries_for_root(root)
            .map_err(ControlError::from_io)?;
        Ok(())
    }

    /// Registers a format for this coordinator and the sessions created from it.
    pub fn register_format_driver(
        &self,
        driver: Arc<dyn goose_io::FormatDriver>,
    ) -> exn::Result<Option<Arc<dyn goose_io::FormatDriver>>, ControlError> {
        let _update = self.catalog_update.write();
        self.catalog
            .write_state()
            .session
            .register_format_driver(driver)
            .map_err(ControlError::from_dataframe)
    }

    pub fn unregister_format_driver(&self, name: &str) -> Option<Arc<dyn goose_io::FormatDriver>> {
        let _update = self.catalog_update.write();
        self.catalog
            .write_state()
            .session
            .unregister_format_driver(name)
    }

    pub fn format_driver(&self, name: &str) -> Option<Arc<dyn goose_io::FormatDriver>> {
        self.catalog.read_session().format_driver(name)
    }

    pub(crate) fn enter_inspection_limits(&self, timeout_ms: Option<u64>) -> impl Drop {
        struct Limits<D, B>(D, B);
        impl<D, B> Drop for Limits<D, B> {
            fn drop(&mut self) {}
        }

        let timeout = timeout_ms
            .into_iter()
            .chain(self.jobs.options.default_timeout_ms)
            .chain(self.principal.quota.max_timeout_ms)
            .min();
        let deadline = goose_vector::QueryDeadline::after_ms(timeout).enter();
        let current = goose_vector::ScanByteBudget::current();
        let budget = if current.remaining().is_none() && current.progress().is_none() {
            Some(
                goose_vector::ScanByteBudget::new(
                    self.jobs
                        .options
                        .default_max_scan_bytes
                        .into_iter()
                        .chain(self.principal.quota.max_scan_bytes)
                        .min(),
                )
                .enter(),
            )
        } else {
            None
        };
        Limits(deadline, budget)
    }

    pub fn apply_workspace(
        &self,
        spec: &goose_io::workspace::WorkspaceSpec,
        posture: goose_io::workspace::WorkspacePosture,
    ) -> exn::Result<(), ControlError> {
        self.catalog
            .write_state()
            .session
            .apply_workspace(spec, posture)
            .map_err(ControlError::from_dataframe)?;
        Ok(())
    }

    pub fn with_job_store(
        mut self,
        store: Arc<dyn JobStore>,
        mut options: JobOptions,
    ) -> exn::Result<Self, ControlError> {
        if options.requires_auth() && options.cluster_auth.is_none() {
            // No worker secret was provisioned. Keep the internal listeners inaccessible.
            let secret = goose_io::auth::generate_dev_token().map_err(ControlError::from_io)?;
            options.cluster_auth = Some(BearerToken::new(secret)?);
        }
        if let Some(last) = store.list(None, 1).first() {
            self.history.resume_after(last.job_id);
        }
        let auth = options
            .cluster_auth
            .as_ref()
            .map(|token| goose_exec::distributed::transport::RpcAuthToken::new(token.as_str()));
        self.coordinator.set_rpc_auth(auth.clone());
        self.cluster.set_rpc_auth(auth);
        self.jobs = Arc::new(JobManager::new(store, options)?);
        Ok(self)
    }

    pub fn begin_drain(&self) {
        self.draining
            .store(true, std::sync::atomic::Ordering::Release);
        self.cluster.set_reconcile_enabled(false);
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn set_coordinator_http_url(&self, url: String) {
        *self.coordinator_http_url.write() = Some(url);
    }

    pub(crate) fn worker_bootstrap(&self) -> WorkerBootstrapDto {
        WorkerBootstrapDto {
            status: "ok".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            mode: self.mode.clone(),
            draining: self.is_draining(),
            coordinator_http_url: self.coordinator_http_url.read().clone(),
        }
    }

    /// Resolves a data source without registering it in the catalog.
    pub fn inspect_source(
        &self,
        location: &str,
    ) -> exn::Result<Arc<dyn goose_vector::TableSource>, ControlError> {
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        let _limits = self.enter_inspection_limits(None);
        self.catalog
            .read_session()
            .inspect_adhoc_location(location)
            .map_err(ControlError::from_io)?
            .ok_or_else(|| {
                ControlError::table_not_found("No source at the requested location").into()
            })
    }

    /// Registers a catalog-free stateless worker in cluster state after a single `Ping`/`Pong`
    /// health probe (O(1) join with zero catalog lock and zero per-table RPCs).
    pub fn register_worker(
        &self,
        worker_id: String,
        rpc_addr: String,
        http_addr: Option<String>,
        cpu_cores: usize,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.register_worker_instance(worker_id, rpc_addr, http_addr, cpu_cores, None)
    }

    fn register_worker_instance(
        &self,
        worker_id: String,
        rpc_addr: String,
        http_addr: Option<String>,
        cpu_cores: usize,
        expected_instance: Option<u64>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        use goose_exec::distributed::protocol::WireMessage;
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        ClusterState::validate_worker_endpoint(&worker_id, &rpc_addr)?;
        let observed = self.cluster.registration_snapshot(&worker_id);
        let auth = self.cluster.rpc_auth();
        let _scope = goose_exec::distributed::transport::RpcAuthScope::enter(auth.as_ref());
        let probe = goose_exec::distributed::transport::send_rpc(&rpc_addr, &WireMessage::ping())
            .map_err(ControlError::from_distributed)
            .and_then(|response| match response {
                WireMessage::Pong {
                    instance_id,
                    slot_capacity,
                    ..
                } => Ok((instance_id, slot_capacity)),
                _ => Err(ControlError::transport(
                    "Worker did not acknowledge the registration probe",
                )
                .into()),
            });
        let (instance_id, capacity) = probe.inspect_err(|_| {
            if let Some(entry) = observed.as_ref().filter(|entry| {
                entry.rpc_addr == rpc_addr
                    && expected_instance.is_none_or(|id| id == entry.instance_id)
            }) {
                self.cluster.invalidate_worker(entry);
            }
        })?;
        if expected_instance.is_some_and(|expected| expected != instance_id) {
            exn::bail!(ControlError::cas_conflict(
                "Worker instance changed during join"
            ));
        }
        let entry = self.cluster.start_worker_registration(
            worker_id,
            rpc_addr,
            http_addr,
            (cpu_cores, capacity as usize),
            instance_id,
            observed.map(|entry| entry.generation),
        )?;
        self.cluster.finish_worker_registration(&entry)
    }
}

#[cfg(test)]
mod shuffle_tests {
    use goose_io::workspace::WorkspaceParseMode;
    use goose_io::workspace::WorkspacePosture;
    use goose_io::workspace::WorkspaceSpec;

    use super::*;

    #[test]
    fn coordinator_rejects_client_compute_bindings() {
        let spec = WorkspaceSpec::parse(
            r#"mount prod remote "sg""#,
            WorkspaceParseMode::File,
            WorkspacePosture::TrustedHost,
        )
        .unwrap();
        let control = ControlPlane::new(ControlPlaneConfig::default());
        assert!(control.reload_workspace(None, Some(&spec)).is_err());
    }

    #[test]
    fn shuffle_uses_the_operator_snapshot_with_a_prefix_limited_grant() {
        let workspace = |region| {
            WorkspaceSpec::parse(
                &format!(r#"secret warehouse s3 {{ scope="s3://warehouse" region="{region}" }};"#),
                WorkspaceParseMode::File,
                WorkspacePosture::TrustedHost,
            )
            .unwrap()
        };
        let root = "s3://warehouse/tmp/shuffle";
        let control = ControlPlane::new(ControlPlaneConfig {
            shuffle_uri: Some(root.into()),
            shuffle_mode: goose_exec::ShuffleMode::ObjectStore,
            ..Default::default()
        });
        control
            .reload_workspace(None, Some(&workspace("one")))
            .unwrap();
        let session = control.session_overlay();
        control
            .reload_workspace(None, Some(&workspace("two")))
            .unwrap();
        session
            .apply_workspace(&workspace("request"), WorkspacePosture::TrustedHost)
            .unwrap();
        for (request, region) in [(session, "one"), (control.session_overlay(), "two")] {
            let mut cfg = request
                .catalog
                .read_session()
                .config()
                .clone()
                .with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
                    worker_addrs: vec!["worker:1".into()],
                });
            request.configure_shuffle(&mut cfg).unwrap();
            assert_eq!(cfg.shuffle_credentials.len(), 1);
            let (prefix, properties, _) = &cfg.shuffle_credentials[0];
            assert_eq!(prefix, root);
            assert!(properties.contains(&("s3.region".into(), region.into())));
        }
    }
}
