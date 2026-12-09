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
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use goose_exec::ExecutionProfile;
use goose_io::caching::close_process_cache;
use goose_io::caching::install_process_cache;
use goose_io::caching::CachingObjectStore;
use goose_io::caching::LocalFileStore;
use goose_io::workspace::WorkspaceMount;
use goose_io::workspace::WorkspaceParseMode;
use goose_io::workspace::WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TenantTag;
use goose_sql::SqlStatement;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;

use crate::stream::PlannedQuery;
use crate::stream::RecordBatchStream;
use crate::ArrowArrayStream;
use crate::DataFrameError;
use crate::ExecutionConfig;
use crate::LocationPolicy;
use crate::SessionContext;
use crate::SqlOutput;

pub struct DatabaseOptions {
    pub workspace: Option<WorkspaceSpec>,
    pub workspace_dsl: Option<String>,
    pub scratch_dir: Option<PathBuf>,
    pub cache_settings: Option<goose_io::CacheSettings>,
    pub num_threads: Option<usize>,
    pub memory_limit_bytes: Option<usize>,
    pub allow_local_paths: bool,
    pub allowed_local_roots: Vec<PathBuf>,
    pub location_policy: Option<LocationPolicy>,
}

impl Default for DatabaseOptions {
    fn default() -> Self {
        Self {
            workspace: None,
            workspace_dsl: None,
            scratch_dir: None,
            cache_settings: None,
            num_threads: None,
            memory_limit_bytes: None,
            allow_local_paths: true,
            allowed_local_roots: Vec::new(),
            location_policy: None,
        }
    }
}

#[derive(Default)]
pub struct SessionOptions {
    pub memory_limit_bytes: Option<usize>,
    pub num_threads: Option<usize>,
    pub read_only: bool,
    pub tenant_id: Option<String>,
    pub tenant_weight: Option<u32>,
}

/// Names and schemas for local catalog completion. Each name retains its SQL identifier components.
#[doc(hidden)]
#[derive(Default)]
pub struct CatalogMetadata {
    pub databases: Vec<String>,
    pub tables: std::collections::BTreeMap<Vec<String>, Schema>,
}

pub struct Database {
    global: Arc<GlobalContext>,
    baseline: Mutex<SessionContext>,
    owns_cache: bool,
}

impl Database {
    pub fn open(
        uri_or_path: &str,
        opts: DatabaseOptions,
    ) -> exn::Result<Arc<Self>, DataFrameError> {
        let global = goose_vector::ContainerMemory::fork_database_host(&GlobalContext::current());
        let _scope = global.enter();
        let mut config =
            ExecutionConfig::default().with_memory_limit_bytes(opts.memory_limit_bytes);
        if let Some(n) = opts.num_threads {
            config = config.with_num_drivers(n);
        }
        let explicit_policy = opts.location_policy.is_some();
        let mut policy = opts.location_policy.unwrap_or_else(|| {
            if opts.allow_local_paths && opts.allowed_local_roots.is_empty() {
                LocationPolicy::default()
            } else {
                LocationPolicy::confined(Vec::new())
            }
        });
        if !opts.allow_local_paths {
            policy.local = goose_io::LocalPathPolicy::Confined { roots: Vec::new() };
        } else if !opts.allowed_local_roots.is_empty() {
            let roots = opts
                .allowed_local_roots
                .iter()
                .map(|root| {
                    let canonical = root.canonicalize().map_err(|e| {
                        DataFrameError::invalid_sql(format!(
                            "Cannot resolve allowed local root {}: {e}",
                            root.display()
                        ))
                    })?;
                    if !canonical.is_dir() {
                        exn::bail!(DataFrameError::invalid_sql(
                            "Allowed local root must be a directory"
                        ));
                    }
                    if explicit_policy {
                        policy
                            .local
                            .check_path(&canonical)
                            .map_err(DataFrameError::from_io)?;
                    }
                    Ok(canonical)
                })
                .collect::<exn::Result<Vec<_>, DataFrameError>>()?;
            policy.local = goose_io::LocalPathPolicy::Confined { roots };
        }
        let restricted = policy != LocationPolicy::default();
        let posture = if restricted {
            WorkspacePosture::RemoteUntrusted
        } else {
            WorkspacePosture::TrustedHost
        };
        let mut ctx = SessionContext::with_config(config).with_location_policy(policy);
        let mut workspace = opts.workspace.unwrap_or_default();
        if let Some(dsl) = opts.workspace_dsl {
            workspace = workspace
                .overlay_dsl(&dsl, WorkspaceParseMode::File, posture)
                .map_err(DataFrameError::from_io)?;
        }
        if !matches!(uri_or_path, "" | ":memory:") {
            if let std::collections::btree_map::Entry::Vacant(entry) =
                workspace.mounts.entry("main".into())
            {
                let mount = goose_io::mounts::MountSpec::new(
                    uri_or_path,
                    Some("main".into()),
                    [],
                    ctx.location_policy(),
                )
                .map_err(DataFrameError::from_io)?;
                if restricted && !goose_io::is_remote_uri(uri_or_path) {
                    // The host supplied this path and MountSpec checked its allowed roots.
                    ctx.install_database_mount(mount.with_restricted(true));
                } else {
                    entry.insert(WorkspaceMount {
                        kind: mount.kind.as_str().into(),
                        uri: uri_or_path.into(),
                        auth: None,
                        options: Default::default(),
                    });
                }
            }
            workspace.database.get_or_insert_with(|| "main".into());
        }
        ctx = ctx.with_restricted_runtime(restricted);
        ctx.apply_workspace(&workspace, posture)?;
        let settings = opts.cache_settings.unwrap_or_else(|| {
            let defaults = goose_io::CacheSettings::default();
            goose_io::CacheSettings {
                cache_disk_bytes: defaults.cache_disk_bytes.min(64 << 20),
                cache_memory_bytes: defaults.cache_memory_bytes.min(96 << 20),
                cache_l1_bytes: defaults.cache_l1_bytes.min(4 << 20),
                ..defaults
            }
        });
        settings.validate().map_err(DataFrameError::from_io)?;
        let cache_dir = settings
            .cache_dir
            .clone()
            .or_else(|| {
                opts.scratch_dir
                    .as_deref()
                    .and_then(goose_io::CacheSettings::implicit_cache_dir)
            })
            .filter(|_| settings.cache_memory_bytes > 0);
        if let Some(dir) = opts.scratch_dir {
            if dir.as_os_str().is_empty() || (dir.exists() && !dir.is_dir()) {
                exn::bail!(DataFrameError::invalid_sql(
                    "scratch_dir must be a directory"
                ));
            }
            let spill = dir.join("spill");
            goose_io::DiskSpillRuntime::reclaim_orphans(&spill).map_err(|e| {
                DataFrameError::invalid_sql(format!("Cannot recover scratch directory: {e}"))
            })?;
            ctx = ctx.with_spill_dir(spill);
        }
        if let Some(dir) = &cache_dir {
            if dir.as_os_str().is_empty() || (dir.exists() && !dir.is_dir()) {
                exn::bail!(DataFrameError::invalid_sql("cache_dir must be a directory"));
            }
            let cache = goose_io::block_on_io(CachingObjectStore::open(
                dir,
                &settings,
                Arc::new(LocalFileStore::with_policy(
                    ctx.location_policy().local.clone(),
                )),
            ))
            .map_err(DataFrameError::from_io)?;
            install_process_cache(Arc::new(cache)).map_err(DataFrameError::from_io)?;
        }
        Ok(Arc::new(Self {
            global,
            baseline: Mutex::new(ctx),
            owns_cache: cache_dir.is_some(),
        }))
    }

    /// Executes SQL in a fresh session and returns the last statement’s result.
    pub fn query(
        self: &Arc<Self>,
        sql: &str,
        params: &[(&str, ScalarValue)],
    ) -> exn::Result<QueryStream, DataFrameError> {
        self.session(SessionOptions::default())?.query(sql, params)
    }

    /// Builds an embedded database from an engine catalog and execution configuration.
    #[doc(hidden)]
    pub fn from_context(ctx: SessionContext) -> Arc<Self> {
        let global = ctx.global_context().clone();
        Arc::new(Self {
            baseline: Mutex::new(ctx),
            global,
            owns_cache: false,
        })
    }

    pub fn session(self: &Arc<Self>, opts: SessionOptions) -> exn::Result<Session, DataFrameError> {
        let mut ctx = self
            .baseline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .fork();
        if opts.tenant_id.is_some() || opts.tenant_weight.is_some() {
            let tenant = TenantTag::new(
                opts.tenant_id.as_deref().unwrap_or(ctx.tenant().id()),
                opts.tenant_weight.unwrap_or(ctx.tenant().weight()),
            )
            .map_err(|e| DataFrameError::invalid_sql(e.to_string()))?;
            ctx = ctx.with_tenant(tenant);
        }
        ctx = ctx.with_session_read_only(opts.read_only);
        let restricted = ctx.is_restricted_runtime();
        if let Some(n) = opts.num_threads {
            ctx.config = ctx.config.clone().with_num_drivers(n);
        }
        if let Some(bytes) = opts.memory_limit_bytes {
            ctx.config.memory_limit_bytes = Some(bytes);
            ctx.config.remote_stage_memory_limit_bytes = Some(
                ctx.config
                    .remote_stage_memory_limit_bytes
                    .map_or(bytes, |limit| limit.min(bytes)),
            );
        }
        let state = Arc::new(QueryState::default());
        ctx.cancel_flag = Some(state.cancel.clone());
        Ok(Session {
            db: self.clone(),
            table_budget: TableBudget::new(&ctx),
            ctx: Mutex::new(ctx),
            state: Mutex::new(state),
            posture: if restricted {
                WorkspacePosture::RemoteUntrusted
            } else {
                WorkspacePosture::TrustedHost
            },
        })
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        if self.owns_cache {
            let _scope = self.global.enter();
            let _ = goose_io::block_on_io(close_process_cache());
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionProgressSnapshot<P = String> {
    pub phase: P,
    pub current_stage: u64,
    pub total_stages: u64,
    pub splits_done: u64,
    pub splits_total: u64,
    pub rows_scanned: u64,
    pub bytes_scanned: u64,
    /// Storage bytes attributed to completed scan ranges, in the same units as the plan.
    pub completed_scan_bytes: u64,
    pub planned_scan_bytes: Option<u64>,
    /// Query executor thread CPU nanoseconds and worker CPU capacity.
    pub cpu: Option<(u64, u64)>,

    pub spilled_bytes: u64,
}

const PHASES: [&str; 6] = [
    "idle",
    "planning",
    "running",
    "succeeded",
    "failed",
    "cancelled",
];

/// Progress fields that are read with atomic loads only.
pub(crate) struct ProgressCounters {
    pub(crate) phase: u8,
    pub(crate) current_stage: u64,
    pub(crate) total_stages: u64,
    pub(crate) splits_done: u64,
    pub(crate) splits_total: u64,
    pub(crate) rows_scanned: u64,
    pub(crate) bytes_scanned: u64,
    pub(crate) spilled_bytes: u64,
}

/// Memory-table bytes still available to the session, published whenever its catalog
/// changes. Progress readers load it without waiting for a running statement, which
/// holds the session context and may hold the database catalog.
struct TableBudget(AtomicU64);

impl TableBudget {
    const UNLIMITED: u64 = u64::MAX;

    fn new(ctx: &SessionContext) -> Self {
        let budget = Self(AtomicU64::new(Self::UNLIMITED));
        budget.publish(ctx);
        budget
    }

    fn publish(&self, ctx: &SessionContext) {
        let remaining = ctx
            .remaining_table_bytes()
            .map_or(Self::UNLIMITED, |bytes| bytes as u64);
        self.0.store(remaining, Ordering::Release);
    }

    fn remaining(&self) -> Option<usize> {
        match self.0.load(Ordering::Acquire) {
            Self::UNLIMITED => None,
            bytes => Some(bytes as usize),
        }
    }
}

struct QueryState {
    stream: Mutex<Option<RecordBatchStream>>,
    phase: AtomicU8,
    cancel: Arc<AtomicBool>,
    scans: ScanByteBudget,
    spilled: AtomicU64,
    stages: AtomicU64,
}

impl Default for QueryState {
    fn default() -> Self {
        let cancel = Arc::<AtomicBool>::default();
        Self {
            stream: Mutex::new(None),
            phase: 0.into(),
            scans: ScanByteBudget::tracked_with_cancellation(None, Some(cancel.clone())),
            cancel,
            spilled: 0.into(),
            stages: 0.into(),
        }
    }
}

pub struct Session {
    posture: WorkspacePosture,
    db: Arc<Database>,
    ctx: Mutex<SessionContext>,
    state: Mutex<Arc<QueryState>>,
    table_budget: TableBudget,
}

impl Session {
    pub fn cancel(&self) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cancel
            .store(true, Ordering::Release);
    }
    /// Reports the current query without waiting for the statement that runs it.
    pub fn progress(&self) -> ExecutionProgressSnapshot {
        let state = self.current_query();
        let counters = state.counters();
        let (completed_scan_bytes, planned_scan_bytes) = state.scans.scan_bytes();
        ExecutionProgressSnapshot {
            completed_scan_bytes,
            planned_scan_bytes,
            cpu: state.scans.query_cpu(),
            phase: PHASES[usize::from(counters.phase)].to_owned(),
            total_stages: counters.total_stages,
            current_stage: counters.current_stage,
            splits_done: counters.splits_done,
            splits_total: counters.splits_total,
            rows_scanned: counters.rows_scanned,
            bytes_scanned: counters.bytes_scanned,
            spilled_bytes: counters.spilled_bytes,
        }
    }

    /// Reads the progress counters with atomic loads. Unlike [`Session::progress`], this
    /// skips the scan-plan and CPU ledgers that executor threads update under a lock.
    pub(crate) fn progress_counters(&self) -> ProgressCounters {
        self.current_query().counters()
    }

    /// The generation lock guards only a pointer swap, never planning or execution.
    fn current_query(&self) -> Arc<QueryState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Reports whether a statement holds both the session context and the database catalog.
    #[cfg(test)]
    pub(crate) fn statement_holds_catalog(&self) -> bool {
        self.ctx.try_lock().is_err() && self.db.baseline.try_lock().is_err()
    }

    pub fn workspace(&self) -> WorkspaceSpec {
        self.ctx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .workspace()
            .clone()
    }

    /// Captures the session catalog before inspecting external mounts without holding session
    /// locks.
    #[doc(hidden)]
    pub fn catalog_metadata(&self) -> CatalogMetadata {
        let snapshot = {
            let mut ctx = self.ctx.lock().unwrap_or_else(|p| p.into_inner());
            let shared = self.db.baseline.lock().unwrap_or_else(|p| p.into_inner());
            ctx.refresh_shared_catalog(&shared);
            self.table_budget.publish(&ctx);
            ctx.fork()
        };
        snapshot.catalog_metadata()
    }

    pub fn set_stdin_available(&self, available: bool) {
        self.ctx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_stdin_available(available);
    }

    pub fn apply_workspace(&self, spec: &WorkspaceSpec) -> exn::Result<(), DataFrameError> {
        let mut ctx = self.ctx.lock().unwrap_or_else(|e| e.into_inner());
        let _global = self.db.global.enter();
        let _tenant = ctx.tenant().enter();
        ctx.apply_workspace(spec, self.posture)
    }

    pub fn apply_workspace_dsl(&self, dsl: &str) -> exn::Result<(), DataFrameError> {
        let mut ctx = self.ctx.lock().unwrap_or_else(|e| e.into_inner());
        let _global = self.db.global.enter();
        let _tenant = ctx.tenant().enter();
        ctx.apply_workspace_dsl(dsl, WorkspaceParseMode::Interactive, self.posture)
    }

    /// Takes ownership of an Arrow C Stream, including its release callback.
    ///
    /// # Safety
    /// The stream and its callbacks must satisfy the Arrow C Stream Interface.
    pub unsafe fn import_arrow_stream(
        &self,
        name: &str,
        mut stream: ArrowArrayStream,
    ) -> exn::Result<(), DataFrameError> {
        let name = name.trim();
        if name.is_empty() {
            exn::bail!(DataFrameError::invalid_sql("Table name must not be empty"));
        }
        let mut ctx = self.ctx.lock().unwrap_or_else(|e| e.into_inner());
        let _global = self.db.global.enter();
        let _tenant = ctx.tenant().enter();
        // SAFETY: The caller guarantees the stream contract and transfers ownership.
        let registered = unsafe { ctx.register_arrow_c_stream(name, &mut stream) };
        self.table_budget.publish(&ctx);
        registered
    }

    pub fn query(
        &self,
        sql: &str,
        params: &[(&str, ScalarValue)],
    ) -> exn::Result<QueryStream, DataFrameError> {
        self.query_with_tables(sql, params, Vec::new())
    }

    /// Returns the memory-table budget published when the session catalog last changed.
    pub(crate) fn remaining_table_bytes(&self) -> Option<usize> {
        self.table_budget.remaining()
    }

    pub(crate) fn query_binding_budget(
        &self,
    ) -> impl FnMut(&RowVector) -> exn::Result<(), goose_io::IoError> + use<> {
        self.ctx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .memory_table_budget("")
    }

    pub(crate) fn query_with_tables(
        &self,
        sql: &str,
        params: &[(&str, ScalarValue)],
        tables: Vec<goose_io::arrow_ffi::ArrowTableArgument>,
    ) -> exn::Result<QueryStream, DataFrameError> {
        self.run_statements(sql, params, tables, "Expected a SQL statement")
    }

    pub fn execute_sql_script(&self, script: &str) -> exn::Result<QueryStream, DataFrameError> {
        self.run_statements(script, &[], Vec::new(), "Expected a SQL script")
    }

    fn run_statements(
        &self,
        sql: &str,
        params: &[(&str, ScalarValue)],
        tables: Vec<goose_io::arrow_ffi::ArrowTableArgument>,
        empty_error: &'static str,
    ) -> exn::Result<QueryStream, DataFrameError> {
        let mut prior = goose_sql::split_sql_statement_ranges(sql).into_iter();
        let Some(last) = prior.next_back() else {
            exn::bail!(DataFrameError::invalid_sql(empty_error));
        };
        if !tables.is_empty() && prior.len() > 0 {
            exn::bail!(DataFrameError::invalid_sql(
                "Table bindings apply to a single read query"
            ));
        }
        let mut session = self.ctx.lock().unwrap_or_else(|e| e.into_inner());
        let scoped = !tables.is_empty();
        let mut local = scoped.then(|| {
            let shared = self.db.baseline.lock().unwrap_or_else(|e| e.into_inner());
            session.refresh_shared_catalog(&shared);
            self.table_budget.publish(&session);
            session.fork()
        });
        let ctx = local.as_mut().unwrap_or(&mut session);
        for table in tables {
            if ctx.catalog().contains_key(&table.name) {
                continue;
            }
            ctx.check_memory_table_size(&table.name, &table.batches)?;
            ctx.register_memory(table.name, table.schema, table.batches);
        }
        // Progress, cancellation and the producer belong to one query generation.
        // Releasing an older handle therefore cannot cancel its successor.
        let state = Arc::new(QueryState::default());
        if prior.len() > 0 {
            state.scans.register_scan_plan(|| None);
        }
        let limits = ctx
            .workspace()
            .read_limits()
            .map_err(DataFrameError::from_io)?;
        state
            .scans
            .set_read_limits(limits)
            .map_err(DataFrameError::from_io)?;
        let previous = std::mem::replace(
            &mut *self.state.lock().unwrap_or_else(|e| e.into_inner()),
            state.clone(),
        );
        if matches!(previous.phase.load(Ordering::Acquire), 1 | 2) {
            previous.cancel.store(true, Ordering::Release);
            previous
                .stream
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            previous.phase.store(5, Ordering::Release);
        }
        ctx.cancel_flag = Some(state.cancel.clone());
        let _scope = ctx.enter_context();
        let tenant = ctx.tenant().clone();
        let _tenant = tenant.enter();
        state.phase.store(1, Ordering::Release);
        let budget = state.scans.with_ambient_limit();
        let _scan = budget.enter();
        budget.set_cpu_capacity(ctx.config.num_drivers);
        let old_budget = std::mem::replace(&mut ctx.config.scan_byte_budget, budget);
        let old_query_hash = ctx.config.query_hash.take();
        let mut guard = QuerySetup {
            ctx,
            state: &state,
            table_budget: (!scoped).then_some(&self.table_budget),
            old_budget,
            old_query_hash,
            armed: true,
        };
        let pool = guard.ctx.config.memory_limit_bytes.map_or_else(
            goose_exec::MemoryPool::unbounded,
            goose_exec::MemoryPool::new,
        );
        guard.ctx.query_pool = Some(pool.clone());
        let flow_active = match goose_exec::flow::resolve_config_checked() {
            goose_exec::flow::FlowSampleConfigResolution::Enabled(_) => true,
            goose_exec::flow::FlowSampleConfigResolution::Disabled => false,
            goose_exec::flow::FlowSampleConfigResolution::Invalid(msg) => {
                goose_io::execution_log::warn_message("flow_sampling_disabled", &msg);
                false
            }
        };
        let mut execute = |range: std::ops::Range<usize>, scoped| {
            let bound = bind_params(&sql[range.clone()], params)
                .map_err(|e| DataFrameError::remap_sql(e, sql, |s| s.offset(range.start)))?;
            guard.ctx.config.query_hash =
                flow_active.then(|| goose_exec::flow::hash_query_text(&bound.sql));
            self.execute_one(guard.ctx, &state, &bound.sql, scoped)
                .map_err(|e| {
                    DataFrameError::remap_sql(e, sql, |s| {
                        bound.original_span(s).offset(range.start)
                    })
                })
        };
        for range in prior {
            let (stream, _, _) = execute(range, false)?;
            for batch in stream {
                batch?;
            }
        }
        let (stream, explain, eager) = execute(last, scoped)?;
        if eager {
            state.phase.store(3, Ordering::Release);
        }
        guard.armed = false;
        let schema = stream.schema().clone();
        *state.stream.lock().unwrap_or_else(|e| e.into_inner()) = Some(stream);
        Ok(QueryStream {
            schema,
            tenant,
            pool,
            finished: false,
            profile: None,
            explain,
            db: self.db.clone(),
            state: state.clone(),
            tracks_progress: !eager,
        })
    }

    fn execute_one(
        &self,
        ctx: &mut SessionContext,
        state: &QueryState,
        sql: &str,
        scoped: bool,
    ) -> exn::Result<(RecordBatchStream, Option<String>, bool), DataFrameError> {
        if state.cancel.load(Ordering::Acquire) {
            exn::bail!(DataFrameError::new(ErrorCode::Cancelled, "Query cancelled"));
        }
        // Refresh and commit against a single catalog revision. A SELECT keeps its
        // bound snapshot and releases the catalog before starting its producer.
        let mut shared = self.db.baseline.lock().unwrap_or_else(|e| e.into_inner());
        if !scoped {
            ctx.refresh_shared_catalog(&shared);
        }
        ctx.clear_adhoc_sources();
        let statement = ctx.bound_sql(sql)?;
        if scoped
            && !matches!(&statement, SqlStatement::Query(plan) if !matches!(plan, LogicalPlan::Sink { .. }))
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Table bindings apply to a read query"
            ));
        }
        state.stages.store(1, Ordering::Release);
        state.phase.store(2, Ordering::Release);
        match statement {
            SqlStatement::Query(plan) if !matches!(plan, LogicalPlan::Sink { .. }) => {
                drop(shared);
                let stream = PlannedQuery { ctx, plan }.execute_stream()?;
                Ok((stream, None, false))
            }
            statement => {
                let previous = ctx.fork();
                let output = ctx.execute_bound_etl_statement(statement)?;
                ctx.publish_catalog_changes(&mut shared, &previous);
                if !scoped {
                    self.table_budget.publish(ctx);
                }
                let (schema, batches, profile, explain) = match output {
                    SqlOutput::Rows {
                        batches,
                        schema,
                        profile,
                    } => (schema, batches, profile, None),
                    SqlOutput::Explain(text) => {
                        let (batches, schema) = crate::context::single_utf8_batch("plan", &text)?;
                        (schema, batches, ExecutionProfile::default(), Some(text))
                    }
                };
                state.record_profile(&profile);
                Ok((
                    RecordBatchStream::collected(schema, batches, profile),
                    explain,
                    true,
                ))
            }
        }
    }
}

struct QuerySetup<'a> {
    ctx: &'a mut SessionContext,
    state: &'a QueryState,
    /// Absent when the context is a fork that carries per-query table bindings.
    table_budget: Option<&'a TableBudget>,
    old_budget: ScanByteBudget,
    old_query_hash: Option<String>,
    armed: bool,
}

impl Drop for QuerySetup<'_> {
    fn drop(&mut self) {
        self.ctx.query_pool = None;
        self.ctx.config.scan_byte_budget = std::mem::take(&mut self.old_budget);
        self.ctx.config.query_hash = self.old_query_hash.take();
        if let Some(budget) = self.table_budget {
            budget.publish(self.ctx);
        }
        if self.armed {
            let cancelled = self.state.cancel.load(Ordering::Acquire);
            self.state
                .phase
                .store(if cancelled { 5 } else { 4 }, Ordering::Release);
        }
    }
}

impl QueryState {
    fn counters(&self) -> ProgressCounters {
        let (splits_total, splits_done, rows_scanned, bytes_scanned) =
            self.scans.progress().unwrap_or_default();
        let terminal_stages = self.stages.load(Ordering::Acquire);
        let (current, total, spilled) = self.scans.stage_progress();
        ProgressCounters {
            phase: self.phase.load(Ordering::Acquire),
            current_stage: current.max(terminal_stages),
            total_stages: total.max(terminal_stages),
            splits_done,
            splits_total,
            rows_scanned,
            bytes_scanned,
            spilled_bytes: spilled.max(self.spilled.load(Ordering::Acquire)),
        }
    }

    fn record_profile(&self, profile: &ExecutionProfile) {
        self.spilled
            .store(profile.aggregate_spilled_bytes(), Ordering::Release);
        self.stages.store(
            profile.stage_telemetry.len().max(1) as u64,
            Ordering::Release,
        );
    }
}

fn bind_params<'a>(
    sql: &'a str,
    params: &[(&str, ScalarValue)],
) -> exn::Result<goose_sql::BoundSql<'a>, DataFrameError> {
    let mut values = HashMap::with_capacity(params.len());
    for (name, value) in params {
        if name.is_empty() {
            exn::bail!(DataFrameError::invalid_sql("Empty parameter name"));
        }
        if values.insert(*name, value).is_some() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Duplicate parameter '{name}'"
            )));
        }
    }
    if !sql.contains(['$', ':']) {
        return Ok(goose_sql::BoundSql::borrowed(sql));
    }
    goose_sql::bind_named_literals_mapped(sql, |name| {
        let value = values.get(name).ok_or_else(|| {
            goose_sql::SqlError::invalid_sql(format!("Missing parameter '{name}'"))
        })?;
        let ty = match value.data_type() {
            DataType::Null => return Ok("NULL".into()),
            DataType::Boolean => "BOOLEAN",
            DataType::Int8 => "TINYINT",
            DataType::Int16 => "SMALLINT",
            DataType::Int32 => "INTEGER",
            DataType::Int64 => "BIGINT",
            DataType::UInt8 => "UINT8",
            DataType::UInt16 => "UINT16",
            DataType::UInt32 => "UINT32",
            DataType::UInt64 => "UINT64",
            DataType::Float32 => "REAL",
            DataType::Float64 => "DOUBLE",
            DataType::Date32 => "DATE",
            DataType::TimestampMicros => "TIMESTAMP",
            DataType::Utf8 => "VARCHAR",
            DataType::Variant => "VARIANT",
            DataType::Binary => "BINARY",
            DataType::Decimal(p, s) => {
                goose_ir::decimal::decimal_type(p.into(), s.into())
                    .map_err(|e| goose_sql::SqlError::invalid_sql(e.to_string()))?;
                &format!("DECIMAL({p},{s})")
            }
        };
        if matches!(value, ScalarValue::Null(_)) {
            return Ok(format!("CAST(NULL AS {ty})"));
        }
        let text = value.to_string();
        if matches!(value, ScalarValue::Binary(_)) {
            return Ok(format!("unhex('{}')", &text[2..]));
        }
        let literal = text.replace('\'', "''");
        if matches!(value, ScalarValue::Utf8(_)) {
            return Ok(format!("'{literal}'"));
        }
        if matches!(value, ScalarValue::Int64(n) if *n >= 0)
            || matches!(value, ScalarValue::Boolean(_))
        {
            return Ok(text);
        }
        if matches!(value, ScalarValue::Variant(_)) {
            return Ok(format!("parse_json('{literal}')"));
        }
        Ok(format!("CAST('{literal}' AS {ty})"))
    })
    .map_err(DataFrameError::from_sql)
}

pub struct QueryStream {
    tracks_progress: bool,
    tenant: TenantTag,
    pool: Arc<goose_exec::MemoryPool>,
    schema: Schema,
    finished: bool,
    profile: Option<ExecutionProfile>,
    explain: Option<String>,
    db: Arc<Database>,
    state: Arc<QueryState>,
}

impl QueryStream {
    pub fn profile(&self) -> Option<&ExecutionProfile> {
        self.profile.as_ref()
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }
    pub fn explain_text(&self) -> Option<&str> {
        self.explain.as_deref()
    }
    pub fn next_batch(&mut self) -> exn::Result<Option<RowVector>, DataFrameError> {
        self.next().transpose()
    }
    fn finish(&mut self, phase: u8) {
        self.finished = true;
        if let Some(stream) = self
            .state
            .stream
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            self.profile = stream.profile().cloned();
            drop(stream);
            if !self.tracks_progress {
                return;
            }
            if let Some(profile) = &self.profile {
                self.state.record_profile(profile);
            }
            self.state.phase.store(phase, Ordering::Release);
        }
    }
    pub fn into_sql_output(mut self) -> exn::Result<SqlOutput, DataFrameError> {
        if let Some(text) = self.explain.take() {
            return Ok(SqlOutput::Explain(text));
        }
        let schema = self.schema.clone();
        let (batches, profile) = self.collect_with_profile()?;
        Ok(SqlOutput::Rows {
            schema,
            batches,
            profile,
        })
    }
    pub fn collect_with_profile(
        mut self,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        let mut collector = goose_exec::engine::BoundedBatchCollector::new(self.pool.clone());
        while let Some(batch) = self.next_batch()? {
            if let Err(error) = collector.extend([batch]) {
                self.finish(4);
                return Err(DataFrameError::from_exec(error));
            }
        }
        let batches = collector.into_batches();
        Ok((batches, self.profile.take().unwrap_or_default()))
    }
    pub fn into_arrow_c_stream(mut self) -> exn::Result<ArrowArrayStream, DataFrameError> {
        let schema = self.schema.clone();
        let first = self
            .by_ref()
            .find(|b| b.as_ref().is_ok_and(|b| b.active_rows() != 0) || b.is_err())
            .transpose()?;
        let batches = first.into_iter().map(Ok).chain(self).map(|r| {
            r.map_err(|e| {
                let error = goose_io::IoError::new(e.code, e.message.clone());
                e.raise(error)
            })
        });
        Ok(goose_io::arrow_ffi::export_arrow_stream_from_iter(
            schema, batches,
        ))
    }
}

impl Iterator for QueryStream {
    type Item = exn::Result<RowVector, DataFrameError>;
    fn next(&mut self) -> Option<Self::Item> {
        let _scope = self.db.global.enter();
        let _tenant = self.tenant.enter();
        if self.finished {
            return None;
        }
        if self.tracks_progress && self.state.cancel.load(Ordering::Acquire) {
            self.finish(5);
            return Some(Err(DataFrameError::new(
                ErrorCode::Cancelled,
                "Query cancelled",
            )
            .into()));
        }
        let item = self
            .state
            .stream
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()?
            .next();
        match &item {
            None => self.finish(3),
            Some(Err(e)) => self.finish(if e.code == ErrorCode::Cancelled { 5 } else { 4 }),
            Some(Ok(_)) => {}
        }
        item
    }
}

impl Drop for QueryStream {
    fn drop(&mut self) {
        self.finish(5);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(session: &Session, sql: &str) -> Vec<Vec<ScalarValue>> {
        session
            .query(sql, &[])
            .unwrap()
            .collect_with_profile()
            .unwrap()
            .0
            .iter()
            .flat_map(|batch| (0..batch.num_rows).map(move |i| batch.get_row(i)))
            .collect()
    }

    #[test]
    fn binding_errors_locate_the_original_script_after_parameter_substitution() {
        let db = Database::open(":memory:", Default::default()).unwrap();
        let session = db.session(Default::default()).unwrap();
        let sql = "SELECT 1;\r\n SELECT '市', :value, abs(不存在)";
        let result = session.query(
            sql,
            &[("value", ScalarValue::Utf8("long parameter value".into()))],
        );
        let err = result.err().expect("unknown column");
        let span = err.sql_error.as_ref().unwrap().span.unwrap();
        assert_eq!(&sql[span.start..span.end], "不存在");
        assert_eq!(span.line_column(sql), Some((2, 26)));
        let script = "SELECT 1;\n  SELECT CASE WHEN TRUE THEN 42 ELSE '错' END";
        let err = session
            .execute_sql_script(script)
            .err()
            .expect("incompatible case results");
        let diagnostic = err.sql_error.as_ref().unwrap();
        let span = diagnostic.span.unwrap();
        let other = diagnostic.related_span.unwrap();
        assert_eq!(&script[span.start..span.end], "'错'");
        assert_eq!(&script[other.start..other.end], "42");
    }

    #[test]
    fn parameter_binding_borrows_plain_statements_and_validates_names() {
        let arg = ("x", ScalarValue::Int64(42));
        let sql = "SELECT 1";
        assert!(matches!(
            bind_params(sql, &[]).unwrap().sql,
            std::borrow::Cow::Borrowed(_)
        ));
        assert!(matches!(
            bind_params(sql, std::slice::from_ref(&arg)).unwrap().sql,
            std::borrow::Cow::Borrowed(_)
        ));
        assert!(bind_params(sql, &[arg.clone(), arg]).is_err());
        assert!(bind_params(sql, &[("", ScalarValue::Int64(42))]).is_err());
        for sql in ["SELECT $missing", "SELECT :missing"] {
            assert!(bind_params(sql, &[])
                .unwrap_err()
                .to_string()
                .contains("Missing parameter"));
        }
        let session = Database::open(":memory:", Default::default())
            .unwrap()
            .session(Default::default())
            .unwrap();
        assert!(session.query("SELECT 'unterminated", &[]).is_err());
        assert_eq!(
            rows(&session, "SELECT 1; SELECT '$x;:x' -- $x"),
            [vec![ScalarValue::Utf8("$x;:x".into())]]
        );
    }

    #[test]
    fn apply_workspace_enters_the_database_runtime_from_a_plain_thread() {
        let db = Database::open(":memory:", Default::default()).unwrap();
        let session = Arc::new(db.session(Default::default()).unwrap());
        let spec = session
            .workspace()
            .overlay_dsl(
                r#"mount ref sample "tpch""#,
                WorkspaceParseMode::Interactive,
                WorkspacePosture::TrustedHost,
            )
            .unwrap();
        let mounts = |spec: &WorkspaceSpec| spec.mounts.keys().cloned().collect::<Vec<_>>();
        let expected = mounts(&spec);
        assert!(!expected.is_empty());
        assert_ne!(mounts(&session.workspace()), expected);
        let worker = session.clone();
        std::thread::spawn(move || {
            let ambient = GlobalContext::current();
            assert!(Arc::ptr_eq(&ambient, GlobalContext::global()));
            worker.apply_workspace(&spec).unwrap();
            assert!(Arc::ptr_eq(&GlobalContext::current(), &ambient));
            assert_eq!(mounts(&worker.workspace()), mounts(&spec));
            assert_eq!(rows(&worker, "SELECT 1"), [vec![ScalarValue::Int64(1)]]);
        })
        .join()
        .unwrap();
        assert_eq!(mounts(&session.workspace()), expected);
    }

    #[test]
    fn table_budget_follows_catalog_changes() {
        let limit = 64 << 20;
        let db = Database::open(":memory:", Default::default()).unwrap();
        let unlimited = db.session(Default::default()).unwrap();
        assert_eq!(unlimited.remaining_table_bytes(), None);
        let s = db
            .session(SessionOptions {
                memory_limit_bytes: Some(limit),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(s.progress().phase, "idle");
        assert_eq!(s.remaining_table_bytes(), Some(limit));
        rows(
            &s,
            "CREATE TEMP TABLE kept AS SELECT * FROM sample.tpch.nation",
        );
        let retained = s.remaining_table_bytes().unwrap();
        assert!(retained < limit, "{retained}");
        assert_eq!(s.progress().phase, "succeeded");
        rows(&s, "DROP TABLE kept");
        assert_eq!(s.remaining_table_bytes(), Some(limit));
        assert!(s.query("SELECT * FROM missing_table", &[]).is_err());
        assert_eq!(s.remaining_table_bytes(), Some(limit));
    }

    #[test]
    fn writable_sessions_inherit_the_database_workspace_posture() {
        for allow_local_paths in [false, true] {
            let db = Database::open(
                ":memory:",
                DatabaseOptions {
                    allow_local_paths,
                    ..Default::default()
                },
            )
            .unwrap();
            let session = db.session(SessionOptions::default()).unwrap();
            assert_eq!(
                matches!(session.posture, WorkspacePosture::TrustedHost),
                allow_local_paths
            );
            assert_eq!(rows(&session, "SELECT 1"), [vec![ScalarValue::Int64(1)]]);
        }
    }

    #[test]
    fn explicit_directory_mount_survives_restricted_workspace_updates() {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("orders.csv"), "id\n7\n").unwrap();
        let db = Database::open(
            root.to_str().unwrap(),
            DatabaseOptions {
                allowed_local_roots: vec![root.clone()],
                ..Default::default()
            },
        )
        .unwrap();
        let session = db.session(Default::default()).unwrap();
        assert!(matches!(session.posture, WorkspacePosture::RemoteUntrusted));
        session.apply_workspace_dsl("use main").unwrap();
        assert_eq!(
            rows(&session, "SELECT id FROM orders"),
            [vec![ScalarValue::Int64(7)]]
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_new_query_releases_an_abandoned_stream() {
        let db = Database::open(":memory:", Default::default()).unwrap();
        let session = db.session(Default::default()).unwrap();
        let mut abandoned = session
            .query("SELECT * FROM sample.tpch.lineitem", &[])
            .unwrap();
        let next = session
            .query("SELECT $x; SELECT $x + 1", &[("x", ScalarValue::Int64(41))])
            .unwrap();
        assert_eq!(
            abandoned.next_batch().unwrap_err().code,
            ErrorCode::Cancelled
        );
        drop(abandoned);
        assert_eq!(session.progress().phase, "running");
        assert_eq!(
            next.collect_with_profile().unwrap().0[0].get_row(0),
            [ScalarValue::Int64(42)]
        );
    }

    #[test]
    fn missing_tables_suggest_visible_neighbors() {
        let db = Database::open(":memory:", Default::default()).unwrap();
        let s = db.session(Default::default()).unwrap();
        rows(&s, "CREATE TEMP TABLE receipts AS SELECT 1 AS id");
        for (sql, name, candidate) in [
            (
                "SELECT * FROM sample.tpch.lineite",
                "sample.tpch.lineite",
                "sample.tpch.lineitem",
            ),
            ("INSERT INTO receiptz VALUES (9)", "receiptz", "receipts"),
            ("DROP TABLE receiptz", "receiptz", "receipts"),
            (
                "SELECT * FROM information_schema.columnz",
                "information_schema.columnz",
                "information_schema.columns",
            ),
        ] {
            let err = s.query(sql, &[]).err().unwrap();
            assert_eq!(err.code, ErrorCode::TableNotFound);
            assert_eq!(
                err.message,
                format!("Table '{name}' not found. Did you mean '{candidate}'?")
            );
        }
        for typo in [
            "tpch.lineite",
            "sample2.tpch.lineitem",
            "sample.tpchh.lineitem",
        ] {
            let err = s
                .query(&format!("SELECT * FROM {typo}"), &[])
                .err()
                .unwrap();
            assert!(
                err.message
                    .ends_with("Did you mean 'sample.tpch.lineitem'?"),
                "{err}"
            );
        }
        let err = s.query("DESCRIBE receiptz", &[]).err().unwrap();
        assert!(err.message.ends_with("Did you mean 'receipts'?"));
        let err = s.query("SELECT * FROM lineitem", &[]).err().unwrap();
        assert!(err
            .message
            .ends_with("Did you mean 'sample.tpch.lineitem'?"));
        let err = s.query("DROP TABLE nonexistent", &[]).err().unwrap();
        assert_eq!(err.message, "Table 'nonexistent' not found");
        s.apply_workspace_dsl("use sample.tpch").unwrap();
        let err = s.query("SELECT * FROM lineite", &[]).err().unwrap();
        assert_eq!(
            err.message,
            "Table 'lineite' not found. Did you mean 'sample.tpch.lineitem'?"
        );
    }

    #[test]
    fn catalog_discovery_across_mounts_and_private_session_tables() {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        std::fs::create_dir(&root).unwrap();
        let db = Database::open(
            root.join("ledger.goose").to_str().unwrap(),
            Default::default(),
        )
        .unwrap();
        let s = db.session(Default::default()).unwrap();
        let folder = root.join("files");
        std::fs::create_dir(&folder).unwrap();
        std::fs::write(folder.join("orders.csv"), "id\n1\n").unwrap();
        s.apply_workspace_dsl(&format!(r#"mount files directory "{}""#, folder.display()))
            .unwrap();
        let strings = |values: &[&str]| {
            values
                .iter()
                .map(|s| ScalarValue::Utf8((*s).to_string()))
                .collect::<Vec<_>>()
        };
        assert_eq!(rows(&s, "SHOW CATALOGS"), rows(&s, "SHOW DATABASES"));
        let samples = rows(&s, "SHOW SCHEMAS FROM sample");
        assert_eq!(
            samples,
            ["market", "telemetry", "tpch"].map(|ns| strings(&[ns, "sample"]))
        );
        assert!(rows(&s, "SHOW SCHEMAS").contains(&strings(&["default", "main"])));
        assert!(s.query("SHOW NAMESPACES IN missing", &[]).is_err());
        rows(&s, "CREATE TABLE posted AS SELECT 2 AS amount");
        rows(&s, "CREATE TEMP TABLE pending AS SELECT 3 AS amount");
        let names = rows(
            &s,
            "SELECT table_catalog, table_schema, table_name FROM information_schema.tables",
        );
        for expected in [
            ["main", "default", "posted"],
            ["files", "default", "orders"],
            ["memory", "default", "pending"],
            ["sample", "tpch", "nation"],
        ] {
            assert!(names.contains(&strings(&expected)), "{expected:?}");
        }
        assert!(!names.contains(&strings(&["memory", "default", "posted"])));
        let columns = rows(
            &s,
            "SELECT c.column_name, c.ordinal_position, c.data_type, c.is_nullable FROM information_schema.columns c JOIN information_schema.schemata s ON c.table_catalog = s.catalog_name AND c.table_schema = s.schema_name WHERE c.table_catalog = 'memory' AND c.table_name = 'pending' ORDER BY c.ordinal_position",
        );
        assert_eq!(columns.len(), 1);
        assert_eq!(
            &columns[0][..3],
            &[
                ScalarValue::Utf8("amount".into()),
                ScalarValue::Int64(1),
                ScalarValue::Utf8("INT64".into())
            ]
        );
        assert!(matches!(&columns[0][3], ScalarValue::Utf8(flag) if flag == "YES" || flag == "NO"));
        for (name, width) in [("schemata", 2), ("tables", 4), ("columns", 7)] {
            assert_eq!(
                rows(&s, &format!("DESCRIBE information_schema.{name}")).len(),
                width
            );
        }
        for sql in [
            "CREATE TEMP TABLE information_schema.foo AS SELECT 1",
            "INSERT INTO information_schema.tables SELECT 1",
            "DROP TABLE IF EXISTS INFORMATION_SCHEMA.columns",
        ] {
            let Err(err) = s.query(sql, &[]) else {
                panic!("Unexpected write: {sql}")
            };
            assert!(err.message.contains("read-only"), "{sql}: {err}");
        }
        s.apply_workspace_dsl("use sample.tpch").unwrap();
        let Err(error) = s.query("SELECT * FROM information_schema.missing", &[]) else {
            panic!("Unknown metadata view succeeded")
        };
        assert_eq!(error.code, ErrorCode::TableNotFound);
        rows(&s, "DROP TEMP TABLE pending");
        assert!(rows(
            &s,
            "SELECT table_name FROM information_schema.tables WHERE table_name = 'pending'"
        )
        .is_empty());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn embedded_sessions_share_durable_catalog_and_keep_parameters_and_temp_isolated() {
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let db = Database::open(":memory:", DatabaseOptions::default()).unwrap();
        let a = db.session(Default::default()).unwrap();
        let b = db.session(Default::default()).unwrap();
        let path = dir.display();
        rows(
            &a,
            &format!("CREATE TABLE saved USING PARQUET LOCATION '{path}' AS SELECT 7 AS n"),
        );
        assert_eq!(
            rows(&b, "SELECT n FROM saved"),
            vec![vec![ScalarValue::Int64(7)]]
        );
        a.execute_sql_script("CREATE TEMP TABLE tmp AS SELECT 1 AS v; SELECT v FROM tmp")
            .unwrap()
            .collect_with_profile()
            .unwrap();
        assert!(b.query("SELECT * FROM tmp", &[]).is_err());
        assert_eq!(
            rows(&a, "SELECT 1; SELECT 2"),
            vec![vec![ScalarValue::Int64(2)]]
        );
        let negative = a
            .query(
                "SELECT $n::VARCHAR, $n::BIGINT",
                &[("n", ScalarValue::Int64(i64::MIN))],
            )
            .unwrap()
            .collect_with_profile()
            .unwrap()
            .0;
        assert_eq!(
            negative[0].get_row(0),
            [
                ScalarValue::Utf8(i64::MIN.to_string()),
                ScalarValue::Int64(i64::MIN)
            ]
        );
        let values = [
            ("s", ScalarValue::Utf8("O'Brien".into())),
            ("u", ScalarValue::UInt64(u64::MAX)),
            ("b", ScalarValue::Binary(vec![0, 255])),
        ];
        let (batches, _) = a
            .query("SELECT $s, $u, $b", &values)
            .unwrap()
            .collect_with_profile()
            .unwrap();
        assert_eq!(batches[0].get_row(0), values.map(|(_, v)| v));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn read_only_sessions_confine_workspace_and_report_scan_progress() {
        let db = Database::open(":memory:", DatabaseOptions::default()).unwrap();
        let s = db
            .session(SessionOptions {
                read_only: true,
                tenant_id: Some("analytics".into()),
                ..Default::default()
            })
            .unwrap();
        assert!(s.query("CREATE TEMP TABLE t AS SELECT 1", &[]).is_err());
        for dsl in [
            r#"mount local directory "/tmp""#,
            r#"secret x bearer { token = env("GOOSE_TOKEN") }"#,
            r#"secret x bearer { token = file("/tmp/token") }"#,
        ] {
            assert!(s.apply_workspace_dsl(dsl).is_err());
        }
        s.query(
            "SELECT count(*) FROM sample.tpch.lineitem WHERE l_quantity > 0",
            &[],
        )
        .unwrap()
        .collect_with_profile()
        .unwrap();
        let p = s.progress();
        assert_eq!(p.phase, "succeeded");
        assert!(
            p.rows_scanned > 0 && p.bytes_scanned > 0 && p.splits_total > 0 && p.splits_done > 0,
            "{p:?}"
        );
        assert_eq!(
            db.query("SELECT 42", &[])
                .unwrap()
                .next_batch()
                .unwrap()
                .unwrap()
                .get_row(0),
            [ScalarValue::Int64(42)]
        );
    }

    #[test]
    fn embedded_catalog_commits_concurrent_writes_and_publishes_drops() {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let db = Database::open("", Default::default()).unwrap();
        let a = db.session(Default::default()).unwrap();
        let b = db.session(Default::default()).unwrap();
        rows(
            &a,
            &format!(
                "CREATE TABLE t USING PARQUET LOCATION '{}' AS SELECT 0 AS n",
                root.display()
            ),
        );
        a.apply_workspace_dsl(r#"mount ref sample "tpch""#).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| rows(&a, "INSERT INTO t SELECT 1"));
            scope.spawn(|| rows(&b, "INSERT INTO t SELECT 2"));
        });
        assert_eq!(
            rows(&a, "SELECT SUM(n) FROM t"),
            vec![vec![ScalarValue::Int64(3)]]
        );
        drop(a.query("DROP TABLE t", &[]).unwrap());
        assert_eq!(a.progress().phase, "succeeded");
        assert!(b.query("SELECT * FROM t", &[]).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn embedded_eager_results_preserve_progress_and_literal_arguments() {
        let db = Database::open("sample://tpch", Default::default()).unwrap();
        let s = db.session(Default::default()).unwrap();
        let eager = s
            .query(
                "CREATE TEMP TABLE tmp AS SELECT n_nationkey FROM nation",
                &[],
            )
            .unwrap();
        let done = s.progress();
        assert_eq!(done.phase, "succeeded");
        assert!(
            done.rows_scanned > 0 && done.bytes_scanned > 0 && done.splits_done > 0,
            "{done:?}"
        );
        let lazy = s
            .query(
                "SELECT * FROM tmp LIMIT $n",
                &[("n", ScalarValue::Int64(1))],
            )
            .unwrap();
        drop(eager);
        assert_eq!(s.progress().phase, "running");
        assert_eq!(lazy.collect_with_profile().unwrap().0[0].num_rows, 1);
        assert!(s
            .query("SELECT $d", &[("d", ScalarValue::Decimal128(1, 3, -1))])
            .is_err());
        assert!(!rows(&s, "SELECT 1").is_empty());
    }

    #[test]
    fn context_sessions_preserve_the_database_tenant_and_read_only_posture() {
        let tenant = TenantTag::new("baseline", 310).unwrap();
        let ctx = SessionContext::new()
            .with_tenant(tenant.clone())
            .with_read_only(true);
        let db = Database::from_context(ctx);
        let session = db.session(Default::default()).unwrap();
        assert!(session
            .apply_workspace_dsl(r#"mount local directory "/tmp""#)
            .is_err());
        assert_eq!(session.ctx.lock().unwrap().tenant(), &tenant);
        let other = db
            .session(SessionOptions {
                tenant_weight: Some(500),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(other.ctx.lock().unwrap().tenant().id(), "baseline");
    }

    #[test]
    fn embedded_open_validates_directory_and_cache_options() {
        for settings in [
            goose_io::CacheSettings {
                cache_dir: Some(PathBuf::new()),
                ..Default::default()
            },
            goose_io::CacheSettings {
                cache_block_bytes: 0,
                ..Default::default()
            },
        ] {
            assert!(Database::open(
                "",
                DatabaseOptions {
                    cache_settings: Some(settings),
                    ..Default::default()
                }
            )
            .is_err());
        }
        let root = std::env::temp_dir();
        let db = Database::open(
            "",
            DatabaseOptions {
                allow_local_paths: false,
                allowed_local_roots: vec![root.clone()],
                ..Default::default()
            },
        )
        .unwrap();
        assert!(db
            .baseline
            .lock()
            .unwrap()
            .location_policy()
            .local
            .check_path(&root)
            .is_err());
        let db = Database::open(
            "",
            DatabaseOptions {
                allowed_local_roots: vec![root.clone()],
                ..Default::default()
            },
        )
        .unwrap();
        assert!(db
            .baseline
            .lock()
            .unwrap()
            .location_policy()
            .local
            .check_path(&root)
            .is_ok());
    }

    #[test]
    fn instance_cache_records_parquet_hits_and_closes_on_last_handle() {
        use std::io::Read;
        use std::io::Write;
        use std::net::TcpListener;

        let root = std::env::temp_dir().join(goose_io::new_run_id());
        std::fs::create_dir_all(&root).unwrap();
        let db = Database::open(
            "",
            DatabaseOptions {
                scratch_dir: Some(root.join("scratch")),
                cache_settings: Some(goose_io::CacheSettings {
                    cache_dir: Some(root.join("scratch").join("cache")),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .unwrap();
        let global = db.global.clone();
        let stats = || {
            let _scope = global.enter();
            goose_io::caching::process_stats()
        };
        let path = root.join("data.parquet");
        let session = db.session(Default::default()).unwrap();
        rows(
            &session,
            &format!(
                "COPY (SELECT 6 AS n) TO '{}' (FORMAT PARQUET)",
                path.display()
            ),
        );
        // 1. Local Parquet reads bypass the remote process object cache (no L1/L2 open or hits).
        let initial = stats().unwrap();
        for _ in 0..2 {
            assert_eq!(
                rows(
                    &session,
                    &format!("SELECT sum(n) FROM read_parquet('{}')", path.display())
                ),
                vec![vec![ScalarValue::Int64(6)]]
            );
        }
        let after_local = stats().unwrap();
        assert_eq!(after_local.startup_mode, "Unopened");
        assert_eq!(after_local.l1_hits, initial.l1_hits);
        assert_eq!(after_local.l2_hits, initial.l2_hits);
        assert_eq!(after_local.peak_disk_bytes, 0);

        // 2. Remote HTTP Parquet reads populate and hit the instance-scoped object cache.
        let payload = Arc::new(std::fs::read(&path).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let payload_bg = Arc::clone(&payload);
        let server = std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut sock, _)) => {
                        let _ = sock.set_nonblocking(false);
                        let mut buf = [0u8; 4096];
                        let n = sock.read(&mut buf).unwrap_or(0);
                        if n == 0 {
                            continue;
                        }
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let method = req
                            .lines()
                            .next()
                            .and_then(|l| l.split_whitespace().next())
                            .unwrap_or("GET");
                        let range = req.lines().find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.eq_ignore_ascii_case("range")
                                .then(|| v.trim().strip_prefix("bytes="))
                                .flatten()
                        });
                        let total = payload_bg.len();
                        if method == "HEAD" {
                            let hdr = format!(
                                "HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nAccept-Ranges: bytes\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n"
                            );
                            let _ = sock.write_all(hdr.as_bytes());
                        } else if let Some((s, e)) = range.and_then(|r| r.split_once('-')) {
                            let start = s.parse::<usize>().unwrap_or(0);
                            let end = e
                                .parse::<usize>()
                                .unwrap_or(total.saturating_sub(1))
                                .min(total.saturating_sub(1));
                            let slice = &payload_bg[start..=end];
                            let hdr = format!(
                                "HTTP/1.1 206 Partial Content\r\nETag: \"v1\"\r\nAccept-Ranges: bytes\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                slice.len()
                            );
                            let _ = sock.write_all(hdr.as_bytes());
                            let _ = sock.write_all(slice);
                        } else {
                            let hdr = format!(
                                "HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nAccept-Ranges: bytes\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n"
                            );
                            let _ = sock.write_all(hdr.as_bytes());
                            let _ = sock.write_all(&payload_bg);
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        let url = format!("http://{addr}/data.parquet");
        for _ in 0..2 {
            assert_eq!(
                rows(
                    &session,
                    &format!("SELECT sum(n) FROM read_parquet('{url}')")
                ),
                vec![vec![ScalarValue::Int64(6)]]
            );
        }
        let warm = stats().unwrap();
        assert!(warm.l1_hits + warm.l2_hits > after_local.l1_hits + after_local.l2_hits);

        stop.store(true, Ordering::Relaxed);
        let _ = server.join();
        drop((session, db));
        assert!(stats().is_none());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn database_cache_lifetime_and_query_cancellation_are_instance_local() {
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        std::fs::create_dir_all(&dir).unwrap();
        let open = |name| {
            Database::open(
                "",
                DatabaseOptions {
                    scratch_dir: Some(dir.join(name)),
                    cache_settings: Some(goose_io::CacheSettings {
                        cache_dir: Some(dir.join(name).join("cache")),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .unwrap()
        };
        let a = open("a");
        let b = open("b");
        let cache = |db: &Database| {
            let _scope = db.global.enter();
            goose_io::caching::process_cache().unwrap()
        };
        assert!(!Arc::ptr_eq(&cache(&a), &cache(&b)));
        let live = b.session(Default::default()).unwrap();
        let other = b.session(Default::default()).unwrap();
        drop(a);
        assert!(Arc::ptr_eq(&cache(&b), &cache(&live.db)));
        drop(b);
        let mut stream = live
            .query("SELECT * FROM sample.tpch.lineitem", &[])
            .unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| live.cancel());
            scope.spawn(|| assert_eq!(rows(&other, "SELECT 42").len(), 1));
        });
        assert_eq!(stream.next_batch().unwrap_err().code, ErrorCode::Cancelled);
        assert_eq!(live.progress().phase, "cancelled");
        assert_eq!(rows(&live, "SELECT 1").len(), 1);
        assert_eq!(live.progress().phase, "succeeded");
        drop((live, other, stream));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
