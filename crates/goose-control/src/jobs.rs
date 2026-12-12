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

pub(crate) mod format;
pub(crate) mod live;
mod results;
mod store;
pub(crate) mod view;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fastant::Instant;
use goose_sql::SchemaProvider;
use parking_lot::Mutex;
pub use results::PageError;
pub(crate) use results::ResultData;
use results::Results;
pub(crate) use results::lossless_value;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
pub use store::JobStore;
pub use store::MemoryJobStore;

use crate::ControlError;
use crate::ControlPlane;
use crate::FieldDto;
use crate::ProfileNodeDto;
use crate::QueryExecutionResponse;
use crate::RboTraceDto;
use crate::RoutingMode;
use crate::now_epoch_ms;

#[derive(Clone)]
pub struct BearerToken {
    secret: String,
    digest: [u8; 32],
}

impl BearerToken {
    pub fn new(token: String) -> exn::Result<Self, ControlError> {
        if !goose_io::auth::valid_bearer(&token) {
            return Err(ControlError::auth_required("Invalid bearer credential").into());
        }
        let digest = goose_io::auth::token_digest(&token);
        Ok(Self {
            secret: token,
            digest,
        })
    }

    pub fn verify_secret(&self, value: &str) -> bool {
        goose_io::auth::matches_digest(&self.digest, value)
    }

    pub fn authenticate(&self, header: Option<&str>) -> bool {
        let Some((scheme, value)) = header.and_then(|h| h.split_once(' ')) else {
            return false;
        };
        scheme.eq_ignore_ascii_case("Bearer") && self.verify_secret(value)
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.secret
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobState {
    Queued,
    Provisioning,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}
impl JobState {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct JobRequest {
    #[serde(skip)]
    pub tenant: goose_ir::TenantTag,
    pub sql: String,
    #[serde(default)]
    pub memory_limit: Option<u64>,
    #[serde(default)]
    pub params: BTreeMap<String, Value>,
    pub idempotency_key: Option<String>,
    pub timeout_ms: Option<u64>,
    pub max_scan_bytes: Option<u64>,
    #[serde(default, deserialize_with = "job_workspace")]
    pub workspace: Option<goose_io::workspace::WorkspaceSpec>,
    pub wait_ms: Option<u64>,
    #[serde(default)]
    pub limits: JobLimits,
    pub result_mode: Option<String>,
    #[serde(default, deserialize_with = "stage_execution_mode")]
    pub stage_execution_mode: Option<goose_ir::StageExecutionMode>,
    /// Optional upstream materialized job results bound as read-only cell tables (`alias ->
    /// job_id`).
    #[serde(default)]
    pub inputs: BTreeMap<String, u64>,
}
pub(super) fn parse_remote_workspace(
    value: Value,
) -> exn::Result<goose_io::workspace::WorkspaceSpec, ControlError> {
    use goose_io::workspace::WorkspaceParseMode;
    use goose_io::workspace::WorkspacePosture::RemoteUntrusted;
    use goose_io::workspace::WorkspaceSpec;
    let spec = match value {
        Value::String(dsl) => WorkspaceSpec::parse(&dsl, WorkspaceParseMode::File, RemoteUntrusted)
            .map_err(ControlError::from_io)?,
        value => WorkspaceSpec::from_remote_json(value).map_err(ControlError::from_io)?,
    };
    spec.validate(RemoteUntrusted)
        .map_err(ControlError::from_io)?;
    Ok(spec)
}

fn stage_execution_mode<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<goose_ir::StageExecutionMode>, D::Error> {
    Option::<String>::deserialize(deserializer)?
        .map(|s| s.parse().map_err(serde::de::Error::custom))
        .transpose()
}

fn job_workspace<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<goose_io::workspace::WorkspaceSpec>, D::Error> {
    Option::<Value>::deserialize(deserializer)?
        .map(|value| {
            parse_remote_workspace(value).map_err(|err| {
                serde::de::Error::custom(format!("Invalid workspace: {}", err.message))
            })
        })
        .transpose()
}
impl JobRequest {
    pub fn sql(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct JobLimits {
    pub memory_limit: Option<u64>,
    pub timeout_ms: Option<u64>,
    pub max_scan_bytes: Option<u64>,
    pub max_inflight_reads: Option<std::num::NonZeroU32>,
}

fn invalid_job_syntax(
    statement: &str,
    original: &str,
    primary: Option<goose_ir::SourceSpan>,
) -> ControlError {
    let category = if statement
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .find(|s| !s.is_empty())
        .is_some_and(|s| s.eq_ignore_ascii_case("CALL"))
    {
        "CALL"
    } else {
        "SQL"
    };
    match primary.and_then(|s| Some((s, s.line_column(original)?))) {
        Some((span, (line, column))) => {
            let mut error = ControlError::invalid_sql(format!(
                "Invalid {category} statement at Line: {line}, Column: {column}"
            ));
            error.sql_location = Some(Box::new(crate::error::SqlLocation {
                primary: span.start..span.end,
                related: None,
                types: None,
            }));
            error
        }
        None => ControlError::invalid_sql(format!("Invalid {category} statement")),
    }
}

pub const CHUNK_ROWS: usize = 65_536;
pub const DEFAULT_MAX_INPUT_ROWS: usize = 1_000_000;
pub const DEFAULT_MAX_INPUT_BYTES: usize = 128 * 1024 * 1024;
const MAX_INPUTS_PER_JOB: usize = 32;

fn is_valid_cell_alias(alias: &str) -> bool {
    let mut bytes = alias.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    alias.len() <= 64
        && (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FragmentAttemptDto {
    pub stage: u64,
    pub shard: usize,
    pub width: usize,
    pub attempt: u64,
    pub worker: String,
    pub replay: bool,
    pub committed: bool,
    pub scanned_splits: u64,
    pub output_chunks: u64,
}

impl From<goose_vector::FragmentAttempt> for FragmentAttemptDto {
    fn from(v: goose_vector::FragmentAttempt) -> Self {
        Self {
            stage: v.stage,
            shard: v.shard,
            width: v.width,
            attempt: v.attempt,
            worker: v.worker,
            replay: v.replay,
            committed: v.committed,
            scanned_splits: v.scanned_splits,
            output_chunks: v.output_chunks,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct JobProgressDto {
    /// Time spent waiting for a worker lease, including provisioning.
    #[serde(default)]
    pub pool_wait_ms: u64,
    #[serde(default)]
    pub provisioning_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fragment_attempts: Vec<FragmentAttemptDto>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distributed_execution_id: Option<u64>,
    pub phase: String,
    pub current_stage: u64,
    pub total_stages: u64,
    pub splits_done: u64,
    pub splits_total: u64,
    pub rows_scanned: u64,
    /// Cumulative logical scan output observed across statements.
    pub bytes_scanned: u64,
    /// Bytes accepted by the source reader under this job's scan limit, across all statements.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub charged_scan_bytes: Option<u64>,
    #[serde(default)]
    pub completed_scan_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planned_scan_bytes: Option<u64>,
    pub estimated_scan_bytes: Option<u64>,
    pub spilled_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_capacity: Option<u64>,
    pub active_workers: usize,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobResultManifestDto {
    pub total_rows: Option<usize>,
    pub total_bytes: Option<usize>,
    pub chunk_count: usize,
    pub preferred_chunk_rows: usize,
    pub binary_encoding: String,
    pub expires_at_ms: Option<u64>,
}
impl Default for JobResultManifestDto {
    fn default() -> Self {
        Self {
            total_rows: None,
            total_bytes: None,
            chunk_count: 0,
            preferred_chunk_rows: CHUNK_ROWS,
            binary_encoding: "hex".into(),
            expires_at_ms: None,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobRecord {
    #[serde(default = "default_owner")]
    pub owner_subject: String,
    #[serde(default = "crate::history::default_tenant_id")]
    pub tenant_id: String,
    #[serde(default = "crate::history::default_tenant_weight")]
    pub tenant_weight: u32,
    pub job_id: u64,
    pub sql: String,
    pub params: BTreeMap<String, Value>,
    pub idempotency_key: Option<String>,
    pub state: JobState,
    pub routing_mode: Option<RoutingMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage_execution_mode: Option<String>,
    pub needed_workers: usize,
    pub submitted_at_ms: u64,
    pub started_at_ms: Option<u64>,
    pub finished_at_ms: Option<u64>,
    pub wall_ms: f64,
    pub total_rows: usize,

    pub bytes_scanned: u64,
    pub pruned_row_groups: u64,
    pub pruned_files: u64,
    #[serde(rename = "schema")]
    pub columns: Vec<FieldDto>,
    #[serde(default)]
    pub coordinator_id: String,
    #[serde(default)]
    pub result: JobResultManifestDto,
    #[serde(default)]
    pub progress: JobProgressDto,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    payload_hash: Option<String>,
    pub logical_plan: Option<String>,
    pub optimized_plan: Option<String>,
    pub physical_plan: Option<String>,
    pub rbo_trace: Vec<RboTraceDto>,
    pub profile: Option<ProfileNodeDto>,
    pub sink_summary: Option<goose_io::SinkCommitSummary>,
    #[serde(default)]
    pub encode_report: Option<goose_io::ParquetEncodeReport>,
    pub result_uri: Option<String>,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_detail: Option<Box<crate::error::ErrorDetailDto>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql_location: Option<Box<crate::error::SqlLocation>>,
    pub explain_text: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_versions: Vec<crate::notebooks::SourceVersionDto>,
}
fn default_owner() -> String {
    "operator".into()
}

impl JobRecord {
    fn observe_scan(&mut self, budget: &goose_vector::ScanByteBudget) {
        if let Some((total, done, rows, bytes)) = budget.progress() {
            let (stage, stages, spilled) = budget.stage_progress();
            self.progress.distributed_execution_id = budget.distributed_execution_id();
            self.progress.fragment_attempts = budget
                .fragment_attempts()
                .into_iter()
                .map(Into::into)
                .collect();
            self.progress.current_stage = stage;
            self.progress.total_stages = stages;
            self.progress.spilled_bytes = spilled;
            self.progress.splits_total = total.max(done);
            self.progress.splits_done = done;
            self.progress.rows_scanned = rows;
            self.progress.bytes_scanned = bytes;
            (
                self.progress.completed_scan_bytes,
                self.progress.planned_scan_bytes,
            ) = budget.scan_bytes();
            (self.progress.cpu_ns, self.progress.cpu_capacity) = budget.query_cpu().unzip();
            self.progress.charged_scan_bytes = budget.charged_bytes();
        }
    }
    pub(crate) fn public(mut self) -> Self {
        self.payload_hash = None;
        self
    }

    pub fn into_query_response(
        self,
        schema: goose_ir::Schema,
        batches: Vec<goose_vector::RowVector>,
    ) -> QueryExecutionResponse {
        QueryExecutionResponse {
            committed: self.sink_summary.is_some(),
            query_id: self.job_id,
            routing_mode: self.routing_mode.unwrap_or(RoutingMode::LocalScaleUp),
            wall_ms: self.wall_ms,
            schema,
            batches,
            columns: self.columns,
            rows: vec![],
            total_rows: self.total_rows,
            truncated: false,
            bytes_scanned: self.bytes_scanned,
            spilled_bytes: self.progress.spilled_bytes,
            pruned_row_groups: self.pruned_row_groups,
            pruned_files: self.pruned_files,
            logical_plan: self.logical_plan.unwrap_or_default(),
            optimized_plan: self.optimized_plan.unwrap_or_default(),
            physical_plan: self.physical_plan.unwrap_or_default(),
            rbo_trace: self.rbo_trace,
            profile: self.profile,
            sink_summary: self.sink_summary,
            explain_text: self.explain_text,
        }
    }
}

impl JobRecord {
    fn new(id: u64, q: &JobRequest) -> Self {
        Self {
            job_id: id,
            stage_execution_mode: None,
            coordinator_id: Default::default(),
            result: Default::default(),
            progress: JobProgressDto {
                phase: "queued".into(),
                ..Default::default()
            },
            payload_hash: None,
            owner_subject: default_owner(),
            tenant_id: q.tenant.id().into(),
            tenant_weight: q.tenant.weight(),
            sql: goose_io::redact_uri_in_text(&q.sql),
            params: q.params.clone(),
            idempotency_key: q.idempotency_key.clone(),
            state: JobState::Queued,
            routing_mode: None,
            needed_workers: 0,
            submitted_at_ms: now_epoch_ms(),
            started_at_ms: None,
            finished_at_ms: None,
            wall_ms: 0.,
            total_rows: 0,
            bytes_scanned: 0,
            pruned_row_groups: 0,
            pruned_files: 0,
            columns: Vec::new(),
            logical_plan: None,
            optimized_plan: None,
            physical_plan: None,
            rbo_trace: Vec::new(),
            profile: None,
            sink_summary: None,
            encode_report: None,
            result_uri: None,
            error: None,
            error_code: None,
            error_detail: None,
            sql_location: None,
            explain_text: None,
            source_versions: Vec::new(),
        }
    }
    fn finish(&mut self, state: JobState, error: Option<(goose_ir::ErrorCode, String)>) {
        self.state = state;
        self.progress.phase = format!("{state:?}").to_ascii_lowercase();
        self.progress.active_workers = 0;
        self.error_code = error.as_ref().map(|(code, _)| code.as_str().to_owned());
        if self.error_detail.is_none()
            && let Some((code, message)) = &error
        {
            let report = goose_ir::ErrorReport::new(*code, message.clone());
            self.error_detail = Some(Box::new(crate::error::ErrorDetailDto::from_report(&report)));
        }
        self.error = error.map(|(_, message)| goose_io::redact_uri_in_text(&message));
        let now = now_epoch_ms();
        self.finished_at_ms = Some(now);
        if state != JobState::Succeeded {
            self.wall_ms =
                now.saturating_sub(self.started_at_ms.unwrap_or(self.submitted_at_ms)) as f64;
        }
    }
}
pub enum Authenticator {
    Static(goose_io::auth::StaticTokens),
    Jwt(goose_io::auth::JwtVerifier),
}

pub struct JobOptions {
    pub authenticator: Option<Authenticator>,
    pub insecure_no_auth: bool,
    pub scratch_dir: Option<PathBuf>,
    pub default_timeout_ms: Option<u64>,
    pub default_max_scan_bytes: Option<u64>,
    pub max_inline_result_bytes: usize,
    pub max_cached_result_bytes: usize,
    pub max_input_rows: usize,
    pub max_input_bytes: usize,
    pub notebooks_dir: Option<PathBuf>,
    pub auth: Option<BearerToken>,
    pub cluster_auth: Option<BearerToken>,
}
impl JobOptions {
    pub fn requires_auth(&self) -> bool {
        self.auth.is_some() || self.authenticator.is_some()
    }

    /// Checks a bearer credential without I/O before a large request body is read. It mirrors
    /// the route authorization: internal worker routes accept only the cluster token, and other
    /// routes accept only client credentials. A signed token is verified once the body has
    /// arrived, so any non-empty bearer value passes here; `caller` makes the final decision.
    pub(crate) fn may_authenticate(&self, internal: bool, header: Option<&str>) -> bool {
        if internal {
            return self
                .cluster_auth
                .as_ref()
                .map_or(!self.requires_auth(), |token| token.authenticate(header));
        }
        if !self.requires_auth() {
            return true;
        }
        let Some((scheme, value)) = header.and_then(|header| header.split_once(' ')) else {
            return false;
        };
        if !scheme.eq_ignore_ascii_case("Bearer") || value.is_empty() {
            return false;
        }
        match &self.authenticator {
            Some(Authenticator::Static(table)) => table.verify(value).is_some(),
            Some(Authenticator::Jwt(_)) => true,
            None => self
                .auth
                .as_ref()
                .is_some_and(|token| token.verify_secret(value)),
        }
    }

    pub(crate) async fn caller(
        &self,
        header: Option<&str>,
    ) -> Option<(
        goose_io::auth::Principal,
        Option<goose_io::auth::CallerIdentity>,
    )> {
        use goose_io::auth::Principal;
        if !self.requires_auth() {
            return (!self
                .cluster_auth
                .as_ref()
                .is_some_and(|token| token.authenticate(header)))
            .then(|| (Principal::operator(), None));
        }
        let (scheme, value) = header?.split_once(' ')?;
        if !scheme.eq_ignore_ascii_case("Bearer") || value.is_empty() {
            return None;
        }
        match &self.authenticator {
            Some(Authenticator::Static(table)) => table.verify(value).map(|p| (p, None)),
            Some(Authenticator::Jwt(jwt)) => {
                jwt.verify_caller(value).await.map(|(p, c)| (p, Some(c)))
            }
            None => self
                .auth
                .as_ref()?
                .verify_secret(value)
                .then(|| (Principal::operator(), None)),
        }
    }
}
impl Default for JobOptions {
    fn default() -> Self {
        Self {
            scratch_dir: None,
            default_timeout_ms: None,
            default_max_scan_bytes: None,
            max_inline_result_bytes: 16 << 20,
            max_cached_result_bytes: 64 << 20,
            max_input_rows: DEFAULT_MAX_INPUT_ROWS,
            max_input_bytes: DEFAULT_MAX_INPUT_BYTES,
            notebooks_dir: None,
            auth: None,
            cluster_auth: None,
            authenticator: None,
            insecure_no_auth: false,
        }
    }
}
pub struct JobManager {
    pub(crate) submitted_jobs: AtomicU64,
    pub(crate) coordinator_id: String,
    pub store: Arc<dyn JobStore>,
    pub options: JobOptions,
    results: Results,
    // This lock serializes idempotency lookup/creation and all state transitions.
    active: Mutex<HashMap<u64, Active>>,
    preflight_finished: parking_lot::Condvar,
}
struct DurableAttempt {
    writer: results::ResultWriter,
    logical_bytes: usize,
}

struct Active {
    pool_wait: Option<(JobState, Instant)>,
    pending_key: Option<String>,
    tenant: String,
    subject: String,
    cluster: std::sync::Weak<crate::ClusterState>,
    flag: Arc<AtomicBool>,
    live: Option<Arc<live::LiveArrow>>,
    durable_mode: Option<bool>,
    attempt: Option<Arc<Mutex<DurableAttempt>>>,
    budget: goose_vector::ScanByteBudget,
    reason: Option<&'static str>,
    done: Arc<asyncband::event::ManualResetEvent>,
    timer: Option<tokio::task::AbortHandle>,
}
impl Active {
    // Polling observes the current interval on a copy. Only transitions charge
    // the stored record, including cancellation and failures before dispatch.
    fn observe_pool_wait(&self, progress: &mut JobProgressDto) {
        if let Some((state, start)) = self.pool_wait {
            let elapsed = start.elapsed().as_millis() as u64;
            progress.pool_wait_ms += elapsed;
            if state == JobState::Provisioning {
                progress.provisioning_ms += elapsed;
            }
        }
    }
}
impl Drop for Active {
    fn drop(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.abort()
        }
        if let Some(live) = self.live.take() {
            live.publish(false);
        }
        self.done.set();
    }
}
struct JobReservation {
    manager: Arc<JobManager>,
    id: u64,
    published: bool,
}

impl Drop for JobReservation {
    fn drop(&mut self) {
        // The normal completion and cancellation paths have already published a terminal state.
        let mut active = self.manager.active.lock();
        if let Some(entry) = active.remove(&self.id) {
            if entry.pending_key.is_some() {
                self.manager.preflight_finished.notify_all();
            }
            if !self.published {
                return;
            }
            let store = &self.manager.store;
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if let Some(mut record) = store.get(self.id)
                    && !record.state.terminal()
                {
                    record.finish(
                        JobState::Failed,
                        Some((
                            goose_ir::ErrorCode::Internal,
                            "Job execution interrupted".into(),
                        )),
                    );
                    let _ = store.update(&record);
                }
            }));
            drop(entry);
        }
    }
}

fn runtime() -> tokio::runtime::Handle {
    tokio::runtime::Handle::try_current()
        .unwrap_or_else(|_| goose_io::io_runtime().handle().clone())
}
const TIMEOUT: &str = "Job timed out";
const CANCELLED: &str = "Job cancelled";

impl JobManager {
    pub fn in_memory(store: Arc<dyn JobStore>) -> Self {
        let options = JobOptions::default();
        let results = Results::memory(
            options.max_inline_result_bytes,
            options.max_cached_result_bytes,
        );
        Self::with_results(store, options, results)
    }

    pub fn new(store: Arc<dyn JobStore>, options: JobOptions) -> exn::Result<Self, ControlError> {
        let results = Results::new(
            options.scratch_dir.as_deref(),
            options.max_inline_result_bytes,
            options.max_cached_result_bytes,
        )?;
        Ok(Self::with_results(store, options, results))
    }

    fn with_results(store: Arc<dyn JobStore>, options: JobOptions, results: Results) -> Self {
        Self {
            store,
            options,
            results,
            submitted_jobs: AtomicU64::new(0),
            coordinator_id: goose_io::new_run_id(),
            active: Mutex::default(),
            preflight_finished: parking_lot::Condvar::new(),
        }
    }
    fn reserve<T>(
        self: &Arc<Self>,
        control: &ControlPlane,
        req: &JobRequest,
        prepare: impl FnOnce(&mut JobRecord) -> exn::Result<T, ControlError>,
    ) -> exn::Result<(JobRecord, Option<(JobReservation, T)>), ControlError> {
        let _context = control.global.enter();
        for statement in goose_sql::split_sql_statements(&req.sql) {
            goose_sql::parse_context_sql(&statement).map_err(ControlError::from_sql)?;
        }
        let mut hash = None;
        if req.idempotency_key.is_some() {
            let mut h = blake3::Hasher::new();
            let fingerprint = req
                .workspace
                .as_ref()
                .cloned()
                .unwrap_or_default()
                .fingerprint();
            serde_json::to_writer(
                &mut h,
                &(
                    &req.sql,
                    &req.params,
                    fingerprint,
                    req.timeout_ms,
                    req.memory_limit,
                    req.max_scan_bytes,
                    &req.result_mode,
                    &req.inputs,
                ),
            )
            .map_err(|e| ControlError::internal(e.to_string()))?;
            if let Some(mode) = req.stage_execution_mode {
                h.update(mode.as_str().as_bytes());
            }
            if let Some(limit) = req.limits.max_inflight_reads {
                h.update(b"max_inflight_reads");
                h.update(&limit.get().to_le_bytes());
            }
            hash = Some(h.finalize().to_hex().to_string());
        }
        let read_limits =
            control.query_read_limits(req.workspace.as_ref(), req.limits.max_inflight_reads)?;
        let mut active = self.active.lock();
        if let Some(key) = &req.idempotency_key {
            // Concurrent retries share the first submission even when it occupies the last slot.
            while active.values().any(|entry| {
                entry.tenant == req.tenant.id()
                    && entry.subject == control.principal.subject
                    && entry.pending_key.as_ref() == Some(key)
            }) {
                self.preflight_finished.wait(&mut active);
            }
            if let Some(existing) =
                self.store
                    .find_for_owner(req.tenant.id(), &control.principal.subject, key)
            {
                if existing.payload_hash != hash {
                    exn::bail!(ControlError::cas_conflict(
                        "Idempotency key already binds a different request"
                    ));
                }
                return Ok((existing, None));
            }
        }
        if !matches!(
            req.result_mode.as_deref(),
            None | Some("auto" | "spill_parquet" | "stream_arrow")
        ) {
            return Err(exn::Exn::new(ControlError::invalid_sql(
                "Invalid result_mode",
            )));
        }
        if control.principal.quota.max_concurrency.is_some_and(|max| {
            active
                .values()
                .filter(|entry| {
                    entry.tenant == req.tenant.id() && entry.subject == control.principal.subject
                })
                .count()
                >= max as usize
        }) {
            return Err(ControlError::new(
                goose_ir::ErrorCode::QuotaExceeded,
                "Principal concurrent job quota reached",
            )
            .into());
        }
        let mut job = JobRecord::new(control.history.next_id(), req);
        job.owner_subject = control.principal.subject.clone();
        if req.result_mode.as_deref() == Some("stream_arrow") {
            job.result_uri = Some("stream://pending".into());
        }
        job.payload_hash = hash;
        job.coordinator_id = self.coordinator_id.clone();
        let flag = Arc::<AtomicBool>::default();
        let budget = goose_vector::ScanByteBudget::tracked_with_cancellation(
            ceiling(req.max_scan_bytes, self.options.default_max_scan_bytes),
            Some(flag.clone()),
        );
        budget
            .set_read_limits(read_limits)
            .map_err(ControlError::from_io)?;
        // Preflight shares cancellation and read admission. Its byte ceiling is independent of
        // execution.
        let preflight = budget.with_stage_limit(ceiling(
            req.max_scan_bytes,
            self.options.default_max_scan_bytes,
        ));
        active.insert(
            job.job_id,
            Active {
                pool_wait: None,
                tenant: req.tenant.id().into(),
                subject: control.principal.subject.clone(),
                cluster: Arc::downgrade(&control.cluster),
                durable_mode: None,
                attempt: None,
                live: (req.result_mode.as_deref() == Some("stream_arrow"))
                    .then(|| Arc::new(live::LiveArrow::new(flag.clone()))),
                budget,
                flag,
                reason: None,
                done: Arc::default(),
                timer: None,
                pending_key: req.idempotency_key.clone(),
            },
        );
        drop(active);
        let mut reservation = JobReservation {
            manager: self.clone(),
            id: job.job_id,
            published: false,
        };
        // Bind against the request's workspace outside the shared state lock. A failed
        // preflight drops its slot without ever publishing a job or idempotency record.
        let prepared = {
            let _scope = preflight.enter();
            prepare(&mut job)?
        };
        let mut active = self.active.lock();
        let timeout = ceiling(req.timeout_ms, self.options.default_timeout_ms);
        self.store.create(&job)?;
        self.submitted_jobs.fetch_add(1, Ordering::Relaxed);
        reservation.published = true;
        self.results.prune_expired_files(&*self.store);
        if timeout == Some(0) {
            let mut expired = job;
            expired.finish(
                JobState::Failed,
                Some((goose_ir::ErrorCode::Cancelled, TIMEOUT.into())),
            );
            self.store.update(&expired)?;
            return Ok((expired, None));
        }
        let timer = timeout.map(|ms| {
            let manager = Arc::downgrade(self);
            let id = job.job_id;
            runtime()
                .spawn(control.global.scope(async move {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                    if let Some(manager) = manager.upgrade() {
                        match crate::spawn_blocking(move || manager.stop(id, TIMEOUT)).await {
                            Ok(Ok(_)) => {}
                            Ok(Err(err)) => {
                                log::warn!("Failed to stop timed-out job {id}: {err}");
                            }
                            Err(err) => {
                                log::warn!("Timeout stop task failed for job {id}: {err}");
                            }
                        }
                    }
                }))
                .abort_handle()
        });
        let entry = active
            .get_mut(&job.job_id)
            .expect("reserved job remains active until publication");
        entry.timer = timer;
        if entry.pending_key.take().is_some() {
            self.preflight_finished.notify_all();
        }
        Ok((job, Some((reservation, prepared))))
    }
    fn stop(&self, id: u64, reason: &'static str) -> exn::Result<JobRecord, ControlError> {
        let mut active = self.active.lock();
        let mut job = self
            .store
            .get(id)
            .ok_or_else(|| ControlError::table_not_found("Unknown job"))?;
        let cluster = active.get(&id).and_then(|a| a.cluster.upgrade());
        if let Some(a) = active.get_mut(&id) {
            a.reason.get_or_insert(reason);
            a.flag.store(true, Ordering::Release);
            if matches!(job.state, JobState::Queued | JobState::Provisioning) {
                a.observe_pool_wait(&mut job.progress);
                a.pool_wait = None;
                job.finish(
                    if a.reason == Some(TIMEOUT) {
                        JobState::Failed
                    } else {
                        JobState::Cancelled
                    },
                    a.reason
                        .map(|reason| (goose_ir::ErrorCode::Cancelled, reason.to_owned())),
                );
                self.store.update(&job)?;
                // The entry keeps its concurrency slot until the worker that owns the
                // reservation observes the cancellation and releases it.
            }
        }
        drop(active);
        if let Some(c) = cluster {
            c.wake_pool();
        }
        Ok(job)
    }
    pub(crate) fn live_record(&self, mut job: JobRecord) -> JobRecord {
        if !job.state.terminal() {
            if let Some(active) = self.active.lock().get(&job.job_id) {
                active.observe_pool_wait(&mut job.progress);
                job.observe_scan(&active.budget);
            } else if let Some(finished) = self.store.get(job.job_id) {
                // Publication can complete after the caller reads the running record.
                // The terminal record already contains the final observation.
                job = finished;
            }
        }
        job.public()
    }
    pub async fn wait(&self, id: u64, timeout: Duration) -> Option<JobRecord> {
        let done = self.active.lock().get(&id).map(|a| a.done.clone());
        if let Some(done) = done {
            let _ = tokio::time::timeout(timeout, done.wait()).await;
        }
        self.store.get(id).map(|job| self.live_record(job))
    }
    /// Each physical attempt starts with an empty unpublished writer. Dropping an
    /// earlier failed attempt releases both inline batches and scratch files.
    pub(crate) fn root_output(
        &self,
        id: u64,
        schema: &goose_ir::Schema,
    ) -> Option<goose_exec::engine::RootOutput> {
        let mut active = self.active.lock();
        let job = active.get_mut(&id)?;
        let schema = Arc::new(schema.clone());
        if let Some(stream) = job.live.clone() {
            return Some(Arc::new(move |mut batch| {
                batch.schema = schema.clone();
                stream.push(&batch).map_err(|e| {
                    let error = goose_exec::ExecError::new(e.code, e.message.clone());
                    e.raise(error)
                })
            }));
        }
        let force = job.durable_mode?;
        let attempt = Arc::new(Mutex::new(DurableAttempt {
            writer: self.results.writer(id, &schema, force),
            logical_bytes: 0,
        }));
        job.attempt = Some(attempt.clone());
        let flag = job.flag.clone();
        Some(Arc::new(move |mut batch| {
            if flag.load(Ordering::Acquire) {
                return Err(goose_exec::ExecError::cancelled(CANCELLED).into());
            }
            batch.schema = schema.clone();
            if batch.selection.is_some() {
                batch = batch.compact();
            }
            let mut output = attempt.lock();
            output.logical_bytes = output
                .logical_bytes
                .saturating_add(batch.logical_byte_size());
            output.writer.push(batch).map_err(|e| {
                let error = goose_exec::ExecError::new(e.code, e.message.clone());
                e.raise(error)
            })
        }))
    }

    pub(crate) fn emitted_rows(&self, id: u64) -> Option<usize> {
        let active = self.active.lock();
        let job = active.get(&id)?;
        if let Some(live) = &job.live {
            return Some(live.rows.load(Ordering::Acquire));
        }
        job.attempt
            .as_ref()
            .map(|attempt| attempt.lock().writer.rows())
    }

    pub(crate) fn live_output(&self, id: u64) -> Option<Arc<live::LiveArrow>> {
        self.active.lock().get(&id)?.live.clone()
    }
    pub fn cancel_job(&self, id: u64) -> exn::Result<JobRecord, ControlError> {
        self.stop(id, CANCELLED)
    }

    /// Counts in-flight submissions, including requests binding before job publication.
    pub fn active_job_count(&self) -> usize {
        self.active.lock().len()
    }

    pub(crate) fn data(&self, r: &JobRecord) -> Result<ResultData, PageError> {
        self.results.open(r)
    }
    pub fn page(
        &self,
        r: &JobRecord,
        cursor: usize,
        limit: usize,
    ) -> Result<Vec<Vec<Value>>, results::PageError> {
        self.results.page(r, cursor, limit)
    }
    pub fn column_stats(
        &self,
        r: &JobRecord,
    ) -> Result<results::JobColumnStats, results::PageError> {
        self.results.column_stats(r)
    }

    pub(crate) fn query_view(
        &self,
        r: &JobRecord,
        filters: &[view::ResultFilterSpec],
        sort: Option<&view::ResultSortSpec>,
    ) -> exn::Result<(ResultData, usize), ControlError> {
        self.results.query_view(
            r,
            filters,
            sort,
            self.options.max_input_rows,
            self.options.max_input_bytes,
        )
    }

    pub(crate) fn column_stats_filtered(
        &self,
        r: &JobRecord,
        filters: &[view::ResultFilterSpec],
    ) -> exn::Result<results::JobColumnStats, ControlError> {
        self.results.column_stats_filtered(
            r,
            filters,
            self.options.max_input_rows,
            self.options.max_input_bytes,
        )
    }

    fn bind_job_inputs(
        &self,
        control: &ControlPlane,
        req: &JobRequest,
    ) -> exn::Result<(), ControlError> {
        if req.inputs.is_empty() {
            return Ok(());
        }
        if req.inputs.len() > MAX_INPUTS_PER_JOB {
            exn::bail!(ControlError::invalid_sql(format!(
                "Too many cell inputs ({}); maximum is {MAX_INPUTS_PER_JOB}",
                req.inputs.len()
            )));
        }
        // Per-request workspace settings are untrusted: they may only tighten below the server cap.
        let max_rows = req
            .workspace
            .as_ref()
            .and_then(|w| w.max_cell_input_rows().ok().flatten())
            .map_or(self.options.max_input_rows, |req_cap| {
                req_cap.min(self.options.max_input_rows)
            });
        let max_bytes = req
            .workspace
            .as_ref()
            .and_then(|w| w.max_cell_input_bytes().ok().flatten())
            .map_or(self.options.max_input_bytes, |req_cap| {
                req_cap.min(self.options.max_input_bytes)
            });

        let mut seen_lower = std::collections::HashSet::with_capacity(req.inputs.len());
        let catalog_view = control.catalog_view();
        let active_db = req
            .workspace
            .as_ref()
            .and_then(|w| w.database.as_deref())
            .map(str::to_ascii_lowercase);

        {
            let state = control.catalog.read_state();
            let effective = state.session.effective_catalog();
            let is_sample_qualified = |full: &str, ns: Option<&str>| -> bool {
                let lower = full.to_ascii_lowercase();
                let ns_lower = ns.map(str::to_ascii_lowercase);
                lower.starts_with("sample.")
                    || ns_lower
                        .as_deref()
                        .is_some_and(|n| n == "sample" || n.starts_with("sample."))
            };
            let matches_name = |full: &str, ns: Option<&str>, alias: &str| -> bool {
                if full.eq_ignore_ascii_case(alias) {
                    return true;
                }
                let sample = is_sample_qualified(full, ns);
                if sample {
                    let active_matches = active_db.as_deref().is_some_and(|db| {
                        full.to_ascii_lowercase().starts_with(&format!("{db}."))
                            || ns.is_some_and(|n| n.eq_ignore_ascii_case(db))
                    });
                    if !active_matches {
                        return false;
                    }
                }
                full.rsplit('.')
                    .next()
                    .is_some_and(|leaf| leaf.eq_ignore_ascii_case(alias))
            };

            for alias in req.inputs.keys() {
                if !is_valid_cell_alias(alias) {
                    exn::bail!(ControlError::invalid_sql(format!(
                        "Invalid cell input alias '{alias}': expected SQL identifier [A-Za-z_][A-Za-z0-9_]*"
                    )));
                }
                let lower = alias.to_ascii_lowercase();
                if !seen_lower.insert(lower) {
                    exn::bail!(ControlError::invalid_sql(format!(
                        "Duplicate cell input alias '{alias}' (case-insensitive)"
                    )));
                }
                let conflicts_catalog_view = catalog_view
                    .tables
                    .iter()
                    .any(|t| matches_name(&t.name, t.namespace.as_deref(), alias))
                    || catalog_view.catalogs.iter().any(|(cat, members)| {
                        let cat_sample = cat.eq_ignore_ascii_case("sample")
                            || cat.to_ascii_lowercase().starts_with("sample.");
                        members.iter().any(|m| {
                            let fq = if m.contains('.') {
                                m.clone()
                            } else {
                                format!("{cat}.{m}")
                            };
                            if cat_sample {
                                matches_name(&fq, Some(cat.as_str()), alias)
                            } else {
                                fq.eq_ignore_ascii_case(alias)
                                    || m.rsplit('.')
                                        .next()
                                        .is_some_and(|leaf| leaf.eq_ignore_ascii_case(alias))
                            }
                        })
                    });
                let conflicts = conflicts_catalog_view
                    || state.session.catalog_table_exists(alias).unwrap_or(false)
                    || state.session.table_schema(alias).is_some()
                    || state
                        .registrations
                        .keys()
                        .any(|k| matches_name(k, None, alias))
                    || effective.keys().any(|k| matches_name(k, None, alias));
                if conflicts {
                    exn::bail!(ControlError::invalid_sql(format!(
                        "Cell input alias '{alias}' conflicts with an existing table or view in the workspace/catalog; rename the cell to avoid ambiguity"
                    )));
                }
            }
        }

        let mut total_rows: usize = 0;
        let mut total_bytes: usize = 0;
        // Stage descriptors are replicated to each worker. Charge each alias,
        // even when several aliases refer to the same retained result. Leave
        // space for encoding and decoding under the tighter execution limit.
        let width = control.cluster.pool.get().map_or_else(
            || control.cluster.healthy_workers().len(),
            |pool| pool.cfg.max_workers,
        );
        let mut stage_budget = {
            let session = control.catalog.read_session();
            let config = session.config();
            let broadcast = usize::try_from(config.broadcast_threshold_bytes).unwrap_or(usize::MAX);
            let memory = config.memory_limit_bytes.unwrap_or(usize::MAX);
            self.options
                .max_inline_result_bytes
                .min(broadcast / width.max(1))
                .min(memory / 5)
        };
        // Deduplicate cumulative row/byte accounting when multiple aliases (e.g. `cell_1` and
        // `orders_by_day`) reference the same upstream job_id.
        let mut counted_jobs: std::collections::HashSet<u64> =
            std::collections::HashSet::with_capacity(req.inputs.len());
        let mut bound_sources: Vec<(String, Arc<dyn goose_io::TableSource>)> =
            Vec::with_capacity(req.inputs.len());

        for (alias, &upstream_id) in &req.inputs {
            let Some(upstream) = self.store.get(upstream_id) else {
                exn::bail!(ControlError::new(
                    goose_ir::ErrorCode::Expired,
                    format!(
                        "Materialized result for cell '{alias}' (job #{upstream_id}) has expired or is no longer retained; re-run the upstream cell"
                    ),
                ));
            };
            if upstream.tenant_id != req.tenant.id()
                || upstream.owner_subject != control.principal.subject
            {
                exn::bail!(ControlError::access_denied(format!(
                    "Upstream job #{upstream_id} for cell '{alias}' is not accessible to this caller"
                )));
            }
            if upstream.state != JobState::Succeeded {
                exn::bail!(ControlError::invalid_sql(format!(
                    "Upstream cell '{alias}' (job #{upstream_id}) is in state {:?}, expected SUCCEEDED",
                    upstream.state
                )));
            }
            let rows = upstream.total_rows;
            let first_seen = counted_jobs.insert(upstream_id);
            if first_seen {
                total_rows = total_rows.saturating_add(rows);
            }
            if rows > max_rows || total_rows > max_rows {
                exn::bail!(ControlError::invalid_sql(format!(
                    "Upstream cell '{alias}' (job #{upstream_id}: {rows} rows, cumulative {total_rows} rows) exceeds cell input row limit ({max_rows} rows). Add a LIMIT, aggregate earlier, or raise the server limit via server Goosefile (`set max_cell_input_rows = ...`) or `goose serve --max-cell-input-rows`."
                )));
            }
            let data = self.results.open(&upstream).map_err(|err| match err {
                PageError::Expired => ControlError::new(
                    goose_ir::ErrorCode::Expired,
                    format!(
                        "Materialized result for cell '{alias}' (job #{upstream_id}) has expired; re-run the upstream cell"
                    ),
                ),
                PageError::Io(msg) => ControlError::internal(format!(
                    "Cannot open materialized result for cell '{alias}' (job #{upstream_id}): {msg}"
                )),
            })?;
            let bytes = match upstream.result.total_bytes {
                Some(b) => b,
                None if rows == 0 => 0,
                None => data.actual_bytes().ok_or_else(|| {
                    ControlError::invalid_sql(format!(
                        "Cannot determine materialized byte size for upstream cell '{alias}' (job #{upstream_id}); refusing to bypass byte limit ({max_bytes} bytes)"
                    ))
                })?,
            };
            if first_seen {
                total_bytes = total_bytes.saturating_add(bytes);
            }
            if bytes > max_bytes || total_bytes > max_bytes {
                exn::bail!(ControlError::invalid_sql(format!(
                    "Upstream cell '{alias}' (job #{upstream_id}: {bytes} bytes, cumulative {total_bytes} bytes) exceeds cell input byte limit ({max_bytes} bytes). Add a LIMIT, aggregate earlier, or raise the server limit via server Goosefile (`set max_cell_input_bytes = ...`) or `goose serve --max-cell-input-bytes`."
                )));
            }
            bound_sources.push((
                alias.clone(),
                data.into_table_source(alias.clone(), &mut stage_budget),
            ));
        }

        let mut state = control.catalog.write_state();
        for (alias, source) in bound_sources {
            state.session.register_table(alias, source);
        }
        Ok(())
    }
    pub fn submit(
        self: &Arc<Self>,
        control: ControlPlane,
        req: JobRequest,
    ) -> exn::Result<JobRecord, ControlError> {
        let _context = control.global.enter();
        let mut req = req;
        if control.tenant.is_some() || req.tenant.is_default() {
            req.tenant = control.tenant();
        }
        let bound = bind_params_mapped(&req.sql, &req.params)?;
        let statements = bound.statements();
        if statements.is_empty() {
            exn::bail!(ControlError::invalid_sql("SQL is empty"));
        }
        let stream = req.result_mode.as_deref() == Some("stream_arrow");
        if stream && statements.len() != 1 {
            exn::bail!(ControlError::invalid_sql(
                "stream_arrow requires a single read-only statement"
            ));
        }
        let scopes = &control.principal.scopes;
        let write = scopes.contains("query:write");
        let mut checks = Vec::with_capacity(statements.len());
        for &(offset, statement) in &statements {
            if let Err(error) = goose_sql::validate_sql_syntax(statement)
                && !goose_sql::mutates_temp_tables(statement)
            {
                let primary = error.span.map(|s| bound.original_span(s.offset(offset)));
                return Err(invalid_job_syntax(statement, &req.sql, primary).into());
            }
            let read_only = goose_sql::validate_read_only_sql(statement).is_ok();
            if stream && !read_only {
                return Err(ControlError::invalid_sql(
                    "stream_arrow requires a single read-only statement",
                )
                .into());
            }
            let required = if read_only {
                "query:read"
            } else {
                "query:write"
            };
            if !scopes.contains(required) {
                return Err(ControlError::access_denied(format!("Requires {required}")).into());
            }
            checks.push((statement, read_only));
        }
        if !write
            && req
                .workspace
                .as_ref()
                .is_some_and(|s| s != &goose_io::workspace::WorkspaceSpec::default())
        {
            return Err(
                ControlError::access_denied("Workspace changes require query:write").into(),
            );
        }
        let quota = &control.principal.quota;
        req.timeout_ms = ceiling(
            ceiling(req.timeout_ms, req.limits.timeout_ms),
            quota.max_timeout_ms,
        );
        req.max_scan_bytes = ceiling(
            ceiling(req.max_scan_bytes, req.limits.max_scan_bytes),
            quota.max_scan_bytes,
        );
        req.memory_limit = ceiling(
            ceiling(req.memory_limit, req.limits.memory_limit),
            quota.max_memory_bytes,
        );
        let capture_final_read = !stream && checks.last().is_some_and(|(_, read_only)| *read_only);
        let control = control.session_overlay_with_tenant(req.tenant.clone());
        let (r, reservation) = self.reserve(&control, &req, |job| {
            let control = control.clone();
            if let Some(spec) = req.workspace.as_ref() {
                control.apply_workspace(
                    spec,
                    goose_io::workspace::WorkspacePosture::RemoteUntrusted,
                )?;
            }
            if let Some(mode) = req.stage_execution_mode {
                control
                    .catalog
                    .write_state()
                    .session
                    .set_stage_execution_mode(mode);
            }
            if let Some(memory) = req.memory_limit {
                control
                    .catalog
                    .write_state()
                    .session
                    .clamp_memory_limit(usize::try_from(memory).unwrap_or(usize::MAX));
            }
            self.bind_job_inputs(&control, &req)?;
            {
                let _limits = control.enter_inspection_limits(req.timeout_ms);
                if checks.len() > 1 && checks.iter().any(|(_, read_only)| !read_only) {
                    control.check_job_script(&bound, &statements)?;
                } else {
                    for (statement, read_only) in checks {
                        control.check_job_statement(statement, read_only)?;
                    }
                }
            }
            job.stage_execution_mode = Some(
                control
                    .catalog
                    .read_session()
                    .config()
                    .stage_execution_mode
                    .as_str()
                    .into(),
            );
            Ok(control)
        })?;
        if let Some((guard, control)) = reservation {
            let id = r.job_id;
            let m = self.clone();
            runtime().spawn_blocking(move || {
                let _reservation = guard;
                if let Err(e) = m.run(&control, id, req, None, capture_final_read) {
                    log::debug!("Job {id}: {e}");
                }
            });
        }
        Ok(r)
    }
    pub fn execute(
        self: &Arc<Self>,
        control: &ControlPlane,
        sql: &str,
        max_rows: Option<usize>,
    ) -> exn::Result<QueryExecutionResponse, ControlError> {
        let mut req = JobRequest::sql(sql);
        req.tenant = control.tenant();
        let (record, _reservation) = self.reserve(control, &req, |job| {
            job.stage_execution_mode = Some(
                control
                    .catalog
                    .read_session()
                    .config()
                    .stage_execution_mode
                    .as_str()
                    .into(),
            );
            Ok(())
        })?;
        self.run(control, record.job_id, req, max_rows, false)
    }
    pub(crate) fn waiting(
        &self,
        id: u64,
        need: usize,
        state: JobState,
    ) -> exn::Result<(), ControlError> {
        let mut active = self.active.lock();
        let a = active
            .get_mut(&id)
            .ok_or_else(|| ControlError::cancelled(CANCELLED))?;
        if let Some(r) = a.reason {
            exn::bail!(ControlError::cancelled(r));
        }
        let mut j = self
            .store
            .get(id)
            .ok_or_else(|| ControlError::table_not_found("Unknown job"))?;
        a.observe_pool_wait(&mut j.progress);
        a.pool_wait = Some((state, Instant::now()));
        j.state = state;
        j.progress.routing_reason = None;
        j.progress.active_workers = 0;
        j.progress.phase = format!("{state:?}").to_ascii_lowercase();
        j.needed_workers = need;
        j.routing_mode = Some(RoutingMode::DistributedCluster);
        self.store.update(&j)
    }
    pub(crate) fn routed(
        &self,
        id: u64,
        mode: RoutingMode,
        workers: usize,
        estimated_bytes: Option<u64>,
        reason: &'static str,
    ) -> exn::Result<(), ControlError> {
        let mut active = self.active.lock();
        let a = active
            .get_mut(&id)
            .ok_or_else(|| ControlError::cancelled(CANCELLED))?;
        if let Some(reason) = a.reason {
            exn::bail!(ControlError::cancelled(reason));
        }
        let mut j = self
            .store
            .get(id)
            .ok_or_else(|| ControlError::table_not_found("Unknown job"))?;
        a.observe_pool_wait(&mut j.progress);
        a.pool_wait = None;
        j.progress.routing_reason = Some(reason.into());
        j.state = JobState::Running;
        j.progress.phase = "running".into();
        j.progress.active_workers = workers;
        if estimated_bytes.is_some() {
            j.progress.estimated_scan_bytes = estimated_bytes;
        }
        j.routing_mode = Some(mode);
        j.needed_workers = workers;
        self.store.update(&j)
    }
    fn run(
        &self,
        control: &ControlPlane,
        id: u64,
        req: JobRequest,
        max_rows: Option<usize>,
        capture_final_read: bool,
    ) -> exn::Result<QueryExecutionResponse, ControlError> {
        let _context = control.global.enter();
        let _tenant = req.tenant.enter();
        let (flag, deadline, budget) = {
            let active = self.active.lock();
            let mut r = self
                .store
                .get(id)
                .ok_or_else(|| ControlError::table_not_found("Unknown job"))?;
            let Some(a) = active.get(&id) else {
                exn::bail!(ControlError::cancelled(
                    r.error.unwrap_or_else(|| CANCELLED.into())
                ));
            };
            if let Some(reason) = a.reason {
                exn::bail!(ControlError::cancelled(reason));
            }
            r.started_at_ms = Some(now_epoch_ms());
            if control.cluster.pool.get().is_none() {
                r.state = JobState::Running;
                r.progress.phase = "running".into();
            }
            self.store.update(&r)?;
            let elapsed = now_epoch_ms().saturating_sub(r.submitted_at_ms);
            let budget = ceiling(req.timeout_ms, self.options.default_timeout_ms)
                .map(|v| v.saturating_sub(elapsed));
            (
                a.flag.clone(),
                goose_vector::QueryDeadline::after_ms(budget),
                a.budget.clone(),
            )
        };
        let live = self.live_output(id);
        let _scope = deadline.enter();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let bound = bind_params_mapped(&req.sql, &req.params)?;
            let statements = bound.statements();
            let (last, prelude) = statements
                .split_last()
                .ok_or_else(|| ControlError::invalid_sql("SQL is empty"))?;
            let limit = ceiling(req.max_scan_bytes, self.options.default_max_scan_bytes);
            if !prelude.is_empty() {
                budget.register_scan_plan(|| None);
            }
            let _scan = budget.enter();
            let execute = |&(offset, statement): &(usize, &str), rows| {
                control
                    .execute_sql_with_job(
                        id,
                        statement,
                        rows,
                        Some(flag.clone()),
                        limit,
                        Some(&req.params),
                    )
                    .map_err(|e| ControlError::in_script(e, &bound, offset))
            };
            for statement in prelude {
                execute(statement, Some(0))?;
            }
            if capture_final_read && let Some(active) = self.active.lock().get_mut(&id) {
                active.durable_mode = Some(req.result_mode.as_deref() == Some("spill_parquet"));
            }
            let mut q = execute(last, max_rows)?;
            if let Some(plan) = &q.explain_text {
                let schema = Arc::new(goose_ir::Schema::new(vec![goose_ir::Field::new(
                    "plan",
                    goose_ir::DataType::Utf8,
                    false,
                )]));
                let v = goose_vector::Vector::from_scalars(
                    &goose_ir::DataType::Utf8,
                    &[goose_ir::ScalarValue::Utf8(plan.clone())],
                )
                .map_err(|e| ControlError::internal(e.to_string()))?;
                q.batches = vec![
                    goose_vector::RowVector::new(schema.clone(), vec![Arc::new(v)])
                        .map_err(|e| ControlError::internal(e.to_string()))?,
                ];
                q.schema = (*schema).clone();
                q.columns = crate::catalog::schema_to_field_dtos(&schema);
                q.total_rows = 1;
            }
            let attempt = self
                .active
                .lock()
                .get_mut(&id)
                .and_then(|a| a.attempt.take());
            let mut bytes = q.batches.iter().map(|b| b.logical_byte_size()).sum();
            let uri = if let Some(stream) = &live {
                for batch in &q.batches {
                    stream.push(batch)?;
                }
                stream.start_empty(&q.schema)?;
                stream.finish_encoder()?;
                q.total_rows = stream.rows.load(Ordering::Relaxed);
                bytes = stream.bytes.load(Ordering::Relaxed);
                Some("stream://consumed".into())
            } else if let Some(attempt) = attempt {
                let attempt = Arc::try_unwrap(attempt)
                    .map_err(|_| ControlError::internal("Unfinished root output producer"))?
                    .into_inner();
                q.total_rows = attempt.writer.rows();
                bytes = attempt.logical_bytes;
                attempt.writer.finish(&self.results)?
            } else {
                self.results.save(
                    id,
                    &q,
                    req.result_mode.as_deref() == Some("spill_parquet"),
                    &flag,
                )?
            };
            Ok::<_, exn::Exn<ControlError>>((q, uri, bytes))
        }))
        .unwrap_or_else(|_| Err(exn::Exn::new(ControlError::internal("Job worker panicked"))));
        // Roll back already saved batches when cancellation wins publication or a store update
        // fails.
        struct Publication<'a> {
            results: &'a Results,
            id: u64,
            keep: bool,
        }
        impl Drop for Publication<'_> {
            fn drop(&mut self) {
                if !self.keep {
                    self.results.discard(self.id);
                }
            }
        }
        let mut publication = Publication {
            results: &self.results,
            id,
            keep: false,
        };
        // Source versions may stat remote objects and hash local files. Resolve them before
        // taking the state lock shared by every tenant's submit, cancel, wait and status call.
        let source_versions = match &result {
            Ok((q, _, _)) if q.committed || !flag.load(Ordering::Acquire) => {
                let input_aliases: std::collections::BTreeSet<String> =
                    req.inputs.keys().cloned().collect();
                crate::notebooks::collect_source_versions(control, &req.sql, &input_aliases)
            }
            _ => Vec::new(),
        };
        let mut active = self.active.lock();
        let a = active
            .get_mut(&id)
            .ok_or_else(|| ControlError::cancelled(CANCELLED))?;
        let mut r = self
            .store
            .get(id)
            .ok_or_else(|| ControlError::table_not_found("Unknown job"))?;
        if deadline.remaining_ms() == Some(0) {
            a.reason.get_or_insert(TIMEOUT);
        }
        if flag.load(Ordering::Acquire)
            && live
                .as_ref()
                .is_some_and(|s| s.disconnected.load(Ordering::Acquire))
        {
            a.reason.get_or_insert(CANCELLED);
        }
        a.observe_pool_wait(&mut r.progress);
        r.observe_scan(&budget);
        // A queued cancellation already published the terminal record.
        let cancelled_while_queued = r.state.terminal();
        let answer = match result {
            _ if cancelled_while_queued => Err(exn::Exn::new(ControlError::cancelled(
                a.reason.unwrap_or(CANCELLED),
            ))),
            Ok((q, uri, bytes)) if a.reason.is_none() || q.committed => {
                r.routing_mode = Some(q.routing_mode);
                r.total_rows = q.total_rows;
                r.result.total_rows = Some(q.total_rows);
                r.result.total_bytes = Some(bytes);
                r.result.chunk_count = q.total_rows.div_ceil(CHUNK_ROWS);
                if let Some(profile) = &q.profile {
                    fn count_leaves(node: &ProfileNodeDto) -> (u64, u64) {
                        if node.children.is_empty() {
                            return (node.metrics.rows_out, node.metrics.morsels_processed);
                        }
                        node.children
                            .iter()
                            .map(count_leaves)
                            .fold((0, 0), |(a, b), (c, d)| (a + c, b + d))
                    }
                    let (rows, splits) = count_leaves(profile);
                    r.progress.rows_scanned = r.progress.rows_scanned.max(rows);
                    r.progress.splits_done = r.progress.splits_done.max(splits);
                    r.progress.splits_total = r.progress.splits_total.max(r.progress.splits_done);
                }
                r.progress.total_stages =
                    r.progress.total_stages.max(u64::from(q.profile.is_some()));
                r.progress.current_stage = r.progress.total_stages;
                r.progress.spilled_bytes = r.progress.spilled_bytes.max(q.spilled_bytes);
                r.wall_ms = q.wall_ms;
                r.bytes_scanned = q.bytes_scanned;
                r.pruned_files = q.pruned_files;
                r.pruned_row_groups = q.pruned_row_groups;
                r.columns = q.columns.clone();
                r.logical_plan = Some(q.logical_plan.clone());
                r.optimized_plan = Some(q.optimized_plan.clone());
                r.physical_plan = Some(q.physical_plan.clone());
                r.rbo_trace = q.rbo_trace.clone();
                r.encode_report = q.aggregated_encode_report();
                r.sink_summary = q.sink_summary.clone();
                r.profile = q.profile.clone();
                r.explain_text = q.explain_text.clone();
                r.result_uri = uri;
                r.source_versions = source_versions;
                r.finish(JobState::Succeeded, None);
                Ok(q)
            }
            other => {
                let err = if let Some(reason) = a.reason {
                    exn::Exn::new(ControlError::cancelled(reason))
                } else if let Err(e) = other {
                    e
                } else {
                    exn::Exn::new(ControlError::cancelled(CANCELLED))
                };
                r.sql_location = err.sql_location.clone();
                let mut report = err.error_report();
                report.context.merge_missing(&goose_ir::ErrorContext {
                    query_id: Some(id.to_string()),
                    ..Default::default()
                });
                r.error_detail = Some(Box::new(crate::error::ErrorDetailDto::from_report(&report)));
                r.finish(
                    if a.reason == Some(CANCELLED) {
                        JobState::Cancelled
                    } else {
                        JobState::Failed
                    },
                    Some((err.code, err.message.clone())),
                );
                Err(err)
            }
        };
        let update = if cancelled_while_queued {
            Ok(())
        } else {
            self.store.update(&r)
        };
        let stream = a.live.take();
        active.remove(&id);
        drop(active);
        if let Some(stream) = stream {
            stream.publish(update.is_ok() && answer.is_ok());
        }
        update?;
        publication.keep = answer.is_ok();
        answer
    }
}

fn ceiling(request: Option<u64>, configured: Option<u64>) -> Option<u64> {
    match (request, configured) {
        (Some(a), Some(b)) => Some(a.min(b)),
        _ => request.or(configured),
    }
}
pub fn bind_params(
    sql: &str,
    params: &BTreeMap<String, Value>,
) -> exn::Result<String, ControlError> {
    Ok(bind_params_mapped(sql, params)?.sql.into_owned())
}

fn bind_params_mapped<'a>(
    sql: &'a str,
    params: &BTreeMap<String, Value>,
) -> exn::Result<goose_sql::BoundSql<'a>, ControlError> {
    goose_sql::bind_named_literals_mapped(sql, |name| {
        let v = params.get(name).ok_or_else(|| {
            goose_sql::SqlError::invalid_sql(format!("Missing parameter '{name}'"))
        })?;
        match v {
            Value::String(s) => Ok(format!("'{}'", s.replace('\'', "''"))),
            Value::Number(n) if n.as_u64().is_some_and(|i| i > i64::MAX as u64) => {
                Ok(format!("CAST('{n}' AS UINT64)"))
            }
            Value::Number(n) => Ok(n.to_string()),
            Value::Bool(b) => Ok(if *b { "TRUE" } else { "FALSE" }.into()),
            Value::Null => Ok("NULL".into()),
            _ => exn::bail!(goose_sql::SqlError::type_mismatch(format!(
                "Parameter '{name}' must be scalar"
            ))),
        }
    })
    .map_err(ControlError::from_sql)
}

#[cfg(test)]
mod tests;
