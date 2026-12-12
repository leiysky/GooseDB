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

use std::borrow::Cow;
use std::collections::HashMap;
use std::panic::catch_unwind;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use exn::Exn;
use fastant::Instant;
use goose_ir::ErrorCode;
use goose_ir::Partitioning;
use goose_vector::decode_row_vector_chunk;
use goose_vector::RowVector;
use goose_vector::SinkCommitInfo;
use goose_vector::SinkRuntime;
use goose_vector::TableSource;
use parking_lot::Mutex;

use super::aqe::plan_stage_inputs;
use super::broadcast_job_control;
use super::encode_stage_scans_for_plan;
use super::exchange_stream::read_exchange;
use super::exchange_stream::CompletedExchange;
use super::exchange_stream::StageExchanges;
use super::exchange_stream::StageInboxes;
use super::merge_optional_profile;
use super::worker_stage_sample;
use super::FragmentSources;
use super::StageInputPlan;
use super::TcpExecEnv;
use super::NEXT_DISTRIBUTED_ID;
use super::SHARED_EXCHANGE;
use crate::config::ExecutionConfig;
use crate::config::ExecutionMode;
use crate::config::StageExecutionMode;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::protocol::EncodedStageScan;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::KeyRange;
use crate::distributed::protocol::ObjectStoreShuffleSpec;
use crate::distributed::protocol::OutgoingExchange;
use crate::distributed::protocol::WireMessage;
use crate::distributed::shuffle::DIRECT_BLOOM_MIN_WORDS;
use crate::distributed::transport::send_rpc_typed;
use crate::distributed::transport::send_rpc_typed_in_pool;
use crate::distributed::transport::spawn_rpc;
use crate::distributed::transport::RpcAuthScope;
use crate::distributed::transport::RpcAuthToken;
use crate::distributed::DistributedError;
use crate::engine::execute_physical_plan;
use crate::engine::sink_summary_to_batch;
use crate::engine::BoundedBatchCollector;
use crate::engine::ExchangeOverride;
use crate::engine::ExecutionContext;
use crate::engine::RemoteSinkAbortCleanup;
use crate::engine::SinkStagingCleanup;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfile;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::StageExecutionSummary;
use crate::metrics::WorkerStageSample;
use crate::operators::exchange::partition_batch;
use crate::planner::PhysicalPlan;

pub(super) type WorkerSinkOutcomes = Vec<(usize, Vec<u8>)>;
type StageRows<T = BucketStat> = (Vec<RowVector>, ExecutionProfileNode, Vec<T>);
type QueryRows = (Vec<RowVector>, ExecutionProfileNode, Option<SinkCommitInfo>);
type TcpStageResult = (StageRows, WorkerSinkOutcomes);

#[derive(Clone, Copy)]
struct TcpSink<'a> {
    run_id: &'a str,
    credentials: &'a [goose_vector::WireGrantEntry],
    single_file: bool,
}

/// Workers eligible at a materialized stage boundary, in admission order.
#[derive(Clone, Copy)]
pub struct StageMembership<'a> {
    pub capacity: usize,
    pub discover: &'a (dyn Fn() -> Vec<(String, u64, String)> + Sync),
}

/// Distributed query coordinator supporting both `DistributedInProcess` and `DistributedTcp`.
#[derive(Default)]
pub struct Coordinator {
    worker_activity: Option<Arc<dyn super::WorkerActivityObserver>>,
    pub(super) advertise_host: Option<String>,
    pub(super) auth: Mutex<Option<RpcAuthToken>>,
    pub(super) credit_servers: Mutex<HashMap<String, Arc<super::scan_credit::CreditServer>>>,
    pub(super) sink_runtime: Option<Arc<dyn SinkRuntime>>,
}

/// Local and TCP stages consume the same graph, with local inboxes preserving
/// each shared producer's worker ownership.
struct LocalStages<'a> {
    execution: u64,
    workers: usize,
    state: &'a StageExchanges<'a>,
    config: &'a ExecutionConfig,
    inboxes: StageInboxes,
    output: Option<&'a crate::engine::RootOutput>,
}

impl LocalStages<'_> {
    fn execute(
        &self,
        plan: &PhysicalPlan,
        layouts: &super::stage_layout::Layouts,
        runtime: Option<&Arc<dyn SinkRuntime>>,
    ) -> Result<QueryRows, DistributedError> {
        let sink = runtime_for_sink(plan, runtime)?;
        let mut plan = match sink {
            Some(rt) => constrain_custom_sink_stage(plan, rt.as_ref(), self.workers).into_owned(),
            None => plan.clone(),
        };
        self.state
            .resolve(&mut plan, self.workers, layouts, &|child, eid, part| {
                let (_, profile, _) = self.dispatch(child, Some((eid, part)), None)?;
                self.state.record_exchange_profile(eid, profile);
                Ok(())
            })?;
        crate::planner::build_side::prepare(&mut plan, self.state.catalog);
        let Some(runtime) = sink else {
            let (rows, profile, _) = self.dispatch(&plan, None, None)?;
            return Ok((rows, profile, None));
        };
        run_staged_sink(&plan, runtime, self.state, |_, run_id| {
            let (_, profile, outcomes) = self.dispatch(&plan, None, Some((runtime, run_id)))?;
            Ok((profile, StagedOutcomes::Local(outcomes)))
        })
    }

    fn dispatch(
        &self,
        plan: &PhysicalPlan,
        outgoing: Option<(u64, Partitioning)>,
        sink: Option<(&Arc<dyn SinkRuntime>, &str)>,
    ) -> Result<StageRows<Vec<u8>>, DistributedError> {
        let single_sink = matches!((plan,sink),(PhysicalPlan::Sink{spec,..},Some((rt,_))) if rt.is_single_file_target(spec));
        let sources = FragmentSources::inspect(plan, self.state);
        let single_reader = outgoing
            .as_ref()
            .is_some_and(|(id, _)| self.state.single_reader_outputs.lock().contains(id));
        let n = if single_sink || single_reader || sources.single {
            1
        } else {
            self.workers
        };
        let _progress = goose_vector::ScanByteBudget::current().enter_stage();
        let stage = self.state.next_stage.fetch_add(1, Ordering::Relaxed);
        let start = Instant::now();
        let cfg = self
            .config
            .clone()
            .with_execution_mode(ExecutionMode::Local);
        let run = |wid: usize| -> exn::Result<_, ExecError> {
            let started = Instant::now();
            let mut cfg = cfg.clone();
            cfg.scan_byte_budget =
                cfg.scan_byte_budget
                    .with_scan_shard(self.execution, stage, wid, n);
            let mut ctx = ExecutionContext::local(&cfg, self.state.catalog);
            ctx.cancelled = Some(&self.state.cancelled);
            ctx.parent_cancelled = self.state.parent_cancelled;
            ctx.shared_cancelled = Some(self.state.cancelled.clone());
            ctx.worker_shard = Some((wid, n));
            ctx.stage_split_policy = Some(self.config.stage_split_policy(n));
            ctx.exchange_override = Some(build_in_process_exchange_override(
                &sources.exchanges,
                &self.inboxes,
                wid,
            ));
            if let Some((rt, id)) = sink {
                ctx.sink_runtime = Some(rt.clone());
                ctx.staged_sink_run_id = Some(id.to_owned());
                ctx.staged_sink_outcomes = Some(Default::default());
            }
            let (mut batches, profile) =
                match self.output.filter(|_| outgoing.is_none() && sink.is_none()) {
                    Some(output) => crate::engine::execute_to_output(plan, &ctx, output)?,
                    None => execute_physical_plan(plan, &ctx)?,
                };
            let root = profile
                .root
                .ok_or_else(|| ExecError::internal("Stage returned no profile"))?;
            let sample = worker_stage_sample(
                format!("inproc://worker-{wid}"),
                started.elapsed().as_secs_f64() * 1000.,
                &root,
                profile.peak_memory_bytes,
            );
            if let Some((eid, part)) = &outgoing {
                if eid & SHARED_EXCHANGE != 0 && n == self.workers {
                    self.inboxes
                        .lock()
                        .entry((wid, *eid))
                        .or_default()
                        .append(&mut batches);
                } else {
                    let rr = Default::default();
                    for batch in batches.drain(..) {
                        for (target, batch) in partition_batch(batch, part, self.workers, &rr)? {
                            self.inboxes
                                .lock()
                                .entry((target, *eid))
                                .or_default()
                                .push(batch);
                        }
                    }
                }
            }
            let outcomes = ctx
                .staged_sink_outcomes
                .map(|o| std::mem::take(&mut *o.lock()))
                .unwrap_or_default();
            Ok((batches, outcomes, root, sample))
        };
        let run = |wid| {
            run(wid).map_err(|e| {
                self.state
                    .record_failure(DistributedError::from_exec_value(&e))
            })
        };
        let results = map_workers(0..n, run);
        let mut batches = BoundedBatchCollector::new(self.state.coordinator_pool.clone());
        let mut outcomes = Vec::new();
        let mut profiles = WorkerProfiles::default();
        for result in results {
            let (rows, out, profile, sample) = result?;
            if sink.is_none() {
                batches
                    .extend(rows)
                    .map_err(|e| DistributedError::from_exec_value(&e))?;
            }
            outcomes.extend(out);
            profiles.merge(profile, sample);
        }
        Ok((
            batches.into_batches(),
            profiles.finish(self.state, stage, start)?,
            outcomes,
        ))
    }
}

#[derive(Default)]
struct WorkerProfiles {
    profile: Option<ExecutionProfileNode>,
    samples: Vec<WorkerStageSample>,
    peak: u64,
}
impl WorkerProfiles {
    fn merge(&mut self, profile: ExecutionProfileNode, sample: WorkerStageSample) {
        self.peak = self.peak.saturating_add(sample.peak_memory_bytes);
        self.samples.push(sample);
        merge_optional_profile(&mut self.profile, profile);
    }
    fn finish(
        self,
        state: &StageExchanges<'_>,
        id: u64,
        start: Instant,
    ) -> Result<ExecutionProfileNode, DistributedError> {
        record_stage_telemetry(state, id, start, self.peak, self.samples);
        self.profile
            .ok_or_else(|| DistributedError::internal("Distributed stage returned no profile"))
    }
}

fn overlap_producer_panicked() -> DistributedError {
    DistributedError::internal("Overlap producer stage panicked")
}

struct OverlapStageGuard<'a> {
    job_id: u64,
    workers: &'a [String],
    finished: bool,
}

impl OverlapStageGuard<'_> {
    fn run<T>(
        env: &TcpExecEnv<'_>,
        f: impl FnOnce() -> Result<T, DistributedError>,
    ) -> Result<T, DistributedError> {
        let mut guard = OverlapStageGuard {
            job_id: env.job_id,
            workers: env.worker_addrs,
            finished: false,
        };
        let result = f().map_err(|error| env.stages.record_failure(error));
        guard.finished = result.is_ok();
        result
    }
}

impl Drop for OverlapStageGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            broadcast_job_control(
                self.workers,
                &WireMessage::CancelJob {
                    job_id: self.job_id,
                },
            );
        }
    }
}

struct ShuffleJobCleanupGuard {
    store: Option<Arc<dyn goose_vector::ShuffleStore>>,
    job_id: u64,
}

impl Drop for ShuffleJobCleanupGuard {
    fn drop(&mut self) {
        if let Some(ref store) = self.store {
            let _ = store.cleanup_job(self.job_id);
        }
    }
}

fn resolve_object_store_shuffle(
    config: &ExecutionConfig,
) -> exn::Result<Option<ObjectStoreShuffleSpec>, DistributedError> {
    if config.shuffle_mode != crate::ShuffleMode::ObjectStore {
        return Ok(None);
    }
    let uri =
        config
            .shuffle_uri
            .as_deref()
            .filter(|uri| !uri.trim().is_empty())
            .ok_or_else(|| {
                Exn::new(DistributedError::new(ErrorCode::InvalidSql,
            "ShuffleMode::ObjectStore requires shuffle_uri (--shuffle-uri or remote warehouse)"))
            })?;
    Ok(Some(ObjectStoreShuffleSpec {
        shuffle_uri: uri.to_owned(),
        credentials: config.shuffle_credentials.clone(),
    }))
}

pub(super) fn finalize_execution_profile_fields(profile: &mut ExecutionProfile) {
    profile.spilled_bytes = profile.aggregate_spilled_bytes();
    profile.spill_files = profile.aggregate_spill_files();
}

fn finalize_execution_profile(
    t0: Instant,
    root: ExecutionProfileNode,
    sink_summary: Option<SinkCommitInfo>,
    stages: StageExchanges<'_>,
) -> ExecutionProfile {
    let task_tails = stages.task_tails.map(|tails| {
        let mut tails = tails.into_inner();
        let completed = stages.completed_exchanges.lock();
        for id in tails.stages.values().filter_map(|stage| stage.exchange) {
            if let Some(edge) = completed.get(&id) {
                tails.buckets.entry(id).or_insert_with(|| {
                    crate::metrics::tails::BucketSummary::new(
                        &edge.per_bucket_rows,
                        &edge.per_bucket_bytes,
                    )
                });
            }
        }
        tails
    });
    let mut profile = ExecutionProfile {
        task_tails,
        shuffle: None,
        missing_shuffle_workers: Vec::new(),
        total_wall_ns: t0.elapsed().as_nanos() as u64,
        query_timing: None,
        root: Some(root),
        sink_summary,
        peak_memory_bytes: stages.peak_memory_bytes.load(Ordering::Relaxed),
        spilled_bytes: 0,
        spill_files: 0,
        stage_telemetry: stages.stage_telemetry.into_inner(),
        exchange_profiles: stages.exchange_profiles.into_inner(),
        aqe: stages.aqe.into_inner(),
    };
    finalize_execution_profile_fields(&mut profile);
    profile
}

fn record_stage_telemetry(
    stages: &StageExchanges<'_>,
    stage_id: u64,
    stage_t0: Instant,
    stage_peak: u64,
    samples: Vec<WorkerStageSample>,
) {
    stages.record_stage_peak(stage_peak);
    stages.record_stage_summary(StageExecutionSummary {
        stage_id,
        wall_ms: stage_t0.elapsed().as_secs_f64() * 1000.0,
        worker_samples: samples,
    });
}

enum StagedOutcomes {
    Local(Vec<Vec<u8>>),
    Remote(WorkerSinkOutcomes),
}

fn runtime_for_sink<'a>(
    plan: &PhysicalPlan,
    runtime: Option<&'a Arc<dyn SinkRuntime>>,
) -> Result<Option<&'a Arc<dyn SinkRuntime>>, DistributedError> {
    if matches!(plan, PhysicalPlan::Sink { .. }) && runtime.is_none() {
        return Err(DistributedError::internal(
            "Distributed sink execution requires a SinkRuntime configured on Coordinator",
        ));
    }
    Ok(runtime.filter(|_| matches!(plan, PhysicalPlan::Sink { .. })))
}

fn run_staged_sink(
    plan: &PhysicalPlan,
    runtime: &Arc<dyn SinkRuntime>,
    stages: &StageExchanges<'_>,
    run: impl FnOnce(
        &goose_ir::SinkSpec,
        &str,
    ) -> Result<(ExecutionProfileNode, StagedOutcomes), DistributedError>,
) -> Result<QueryRows, DistributedError> {
    let PhysicalPlan::Sink { input, spec } = plan else {
        unreachable!("stage extraction preserves the sink root")
    };
    let schema = input.schema();
    runtime
        .prepare_remote_sink(spec, &schema)
        .map_err(|e| DistributedError::from_io_value(&e))?;
    let run_id = runtime.new_run_id();
    let cleanup = SinkStagingCleanup {
        runtime: runtime.clone(),
        staging_dir: runtime.staging_dir_for(&spec.target_path, &run_id),
    };
    let mut abort = RemoteSinkAbortCleanup::new(runtime.as_ref(), spec, &run_id);
    let (mut profile, outcomes) = run(spec, &run_id)?;
    stages.check_aborted()?;
    let start = Instant::now();
    let result = match outcomes {
        StagedOutcomes::Local(outcomes) => runtime.commit_sink_local(spec, &schema, &outcomes),
        StagedOutcomes::Remote(outcomes) => {
            runtime.commit_sink_distributed(spec, &schema, &cleanup.staging_dir, &outcomes)
        }
    };
    abort.observe_commit(&result);
    let summary = result.map_err(|e| DistributedError::from_io_value(&e))?;
    let commit_ns = start.elapsed().as_nanos() as u64;
    let batch =
        sink_summary_to_batch(&summary).map_err(|e| DistributedError::from_exec_value(&e))?;
    profile.metrics.rows_out = 1;
    profile.metrics.batches_out = 1;
    profile.metrics.wall_time_ns += commit_ns;
    Ok((vec![batch], profile, Some(summary)))
}

fn constrain_custom_sink_stage<'a>(
    plan: &'a PhysicalPlan,
    runtime: &dyn SinkRuntime,
    workers: usize,
) -> Cow<'a, PhysicalPlan> {
    let PhysicalPlan::Sink { input, spec } = plan else {
        return Cow::Borrowed(plan);
    };
    if workers <= 1 || spec.format.custom_driver().is_none() || !runtime.is_single_file_target(spec)
    {
        return Cow::Borrowed(plan);
    }
    // The planner cannot resolve a custom driver's layout. Gather before the sink so any
    // existing upstream exchanges can retain their original worker topology.
    Cow::Owned(PhysicalPlan::Sink {
        input: Box::new(crate::planner::wrap_single_exchange(
            input.as_ref().clone(),
            workers,
        )),
        spec: spec.clone(),
    })
}

fn build_in_process_exchange_override(
    needed: &[u64],
    inboxes: &StageInboxes,
    wid: usize,
) -> ExchangeOverride {
    let ex_map: HashMap<u64, Vec<RowVector>> = {
        let mut guard = inboxes.lock();
        needed
            .iter()
            .map(|&eid| (eid, read_exchange(&mut guard, (wid, eid), eid)))
            .collect()
    };
    let ex_arc = Arc::new(ex_map);
    Arc::new(move |node| {
        if let PhysicalPlan::ExchangeSource { exchange_id, .. } = node {
            Some(ex_arc.get(exchange_id).cloned().unwrap_or_default())
        } else {
            None
        }
    })
}

pub(super) fn send_tracked_stage(
    env: &TcpExecEnv<'_>,
    addr: &str,
    msg: &WireMessage,
    attempt_id: Option<u64>,
    replay: bool,
) -> Result<WireMessage, DistributedError> {
    if let Some(observer) = env.config.dispatch_observer {
        if let WireMessage::RunStage {
            stage_id,
            worker_id,
            ..
        }
        | WireMessage::RunSinkStage {
            stage_id,
            worker_id,
            ..
        } = msg
        {
            (observer.emit)(
                observer.job,
                env.job_id,
                crate::config::DispatchEvent::Fragment {
                    stage: *stage_id & !super::PREPARED_STAGE,
                    shard: *worker_id,
                    attempt: attempt_id,
                    address: addr,
                    replay,
                },
            );
        }
    }
    let Some(tails) = &env.stages.task_tails else {
        return send_stage_rpc(env, addr, msg);
    };
    let start_ns = env.stages.task_origin.elapsed().as_nanos() as u64;
    let response = send_stage_rpc(env, addr, msg);
    let end_ns = env.stages.task_origin.elapsed().as_nanos() as u64;
    let (stage, shard, exchange) = match msg {
        WireMessage::RunStage {
            stage_id,
            worker_id,
            outgoing,
            ..
        } => (
            *stage_id,
            *worker_id,
            outgoing.as_ref().map(|out| out.exchange_id),
        ),
        WireMessage::RunSinkStage {
            stage_id,
            worker_id,
            ..
        } => (*stage_id, *worker_id, None),
        _ => return response,
    };
    let (success, path, rows) = match &response {
        Ok(
            WireMessage::StageResult {
                task_path, profile, ..
            }
            | WireMessage::SinkStageResult {
                task_path, profile, ..
            },
        ) => (
            true,
            *task_path,
            Some(profile.sum_metric(|n| {
                if n.children.is_empty() {
                    n.metrics.rows_out
                } else {
                    0
                }
            })),
        ),
        _ => (false, None, None),
    };
    let mut tails = tails.lock();
    let stage = stage & !super::PREPARED_STAGE;
    if tails.stages.len() >= crate::metrics::tails::MAX_STAGES && !tails.stages.contains_key(&stage)
    {
        tails.truncated = true;
        return response;
    }
    let summary = tails.stages.entry(stage).or_default();
    summary.exchange = exchange;
    summary.is_root = exchange.is_none();
    let (parts, rest_breakdown) = crate::metrics::tails::partition(end_ns - start_ns, path);
    summary.record(
        crate::metrics::tails::Attempt {
            id: attempt_id,
            shard,
            worker: addr.chars().take(128).collect(),
            start_ns,
            end_ns,
            input_rows: rows,
            success,
            replay,
            skew: path.and_then(|p| p.skew),
            parts,
            rest_breakdown,
            first_frame_ns: path.and_then(|p| p.first_frame_ns),
        },
        env.stages.task_details,
    );
    response
}

fn send_stage_rpc(
    env: &TcpExecEnv<'_>,
    addr: &str,
    msg: &WireMessage,
) -> Result<WireMessage, DistributedError> {
    if goose_vector::ScanByteBudget::current().progress().is_some() {
        env.stages
            .static_progress
            .lock()
            .entry(addr.to_owned())
            .or_default();
    }
    let response = match (msg, env.output) {
        (
            WireMessage::RunStage {
                stream_results: true,
                ..
            },
            Some(output),
        ) => super::super::transport::send_result_stage(
            addr,
            msg,
            output,
            env.stages.coordinator_pool.clone(),
        ),
        _ => send_rpc_typed_in_pool(addr, msg, &env.stages.coordinator_pool),
    };
    let resp = match response {
        Ok(reply) => reply,
        Err(error) if error.code == goose_ir::ErrorCode::Transport => {
            // A producer can lose its reply after sealing the attempt. Read back that
            // exact completion record before the scheduler fences or replays its inputs.
            let (out, fragment) = match msg {
                WireMessage::RunStage {
                    outgoing: Some(out),
                    worker_id,
                    ..
                } => (out, *worker_id),
                _ => return Err((*error).clone()),
            };
            let Some(attempt) = out.attempt else {
                return Err((*error).clone());
            };
            let bucket = crate::distributed::protocol::COMPLETION_BUCKET;
            let bytes = if let Some(store) = env.shuffle_store {
                let id = goose_vector::ShuffleSegmentId {
                    job: env.job_id,
                    attempt,
                    fragment: fragment as u32,
                };
                match store.completion(id, crate::distributed::transport::MAX_FRAME_BYTES) {
                    Ok(bytes) => Some(ChunkPayload::from(bytes)),
                    Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => None,
                    Err(e) => return Err(DistributedError::from_io_value(&e)),
                }
            } else {
                match send_rpc_typed_in_pool(
                    addr,
                    &WireMessage::ReadCommittedChunk {
                        route: None,
                        job: env.job_id,
                        attempt,
                        bucket,
                        seq: 0,
                        feedback: None,
                    },
                    &env.stages.coordinator_pool,
                ) {
                    Ok(WireMessage::CommittedChunk { bytes }) => Some(bytes),
                    _ => None,
                }
            };
            let bytes = bytes.ok_or_else(|| (*error).clone())?;
            let result = WireMessage::decode(&bytes).map_err(|e| (*e).clone())?;
            if !matches!(&result,WireMessage::StageResult{bucket_stats,..} if bucket_stats.iter().all(|s| s.output.is_some_and(|r|r.attempt==attempt && r.fragment as usize==fragment)))
            {
                return Err(DistributedError::data_corruption(
                    "Invalid exchange completion record",
                ));
            }
            result
        }
        Err(error) => return Err((*error).clone()),
    };
    if let WireMessage::StageResult { progress, .. }
    | WireMessage::SinkStageResult { progress, .. } = &resp
    {
        {
            let mut workers = env.stages.static_progress.lock();
            let prior = workers.entry(addr.to_owned()).or_default();
            goose_vector::ScanByteBudget::current().observe_worker_cpu(addr, progress.cpu);
            goose_vector::ScanByteBudget::current()
                .merge_static_snapshot(prior, env.job_id, progress);
        }
    }
    Ok(resp)
}

impl Coordinator {
    pub fn with_worker_activity(
        mut self,
        observer: Arc<dyn super::WorkerActivityObserver>,
    ) -> Self {
        self.worker_activity = Some(observer);
        self
    }

    /// Sets the host advertised to direct workers for coordinator-owned split jobs.
    pub fn with_advertise_host(mut self, host: Option<String>) -> Self {
        self.advertise_host = host
            .as_deref()
            .map(str::trim)
            .filter(|host| !host.is_empty())
            .map(str::to_owned);
        self
    }

    pub fn set_rpc_auth(&self, auth: Option<RpcAuthToken>) {
        let mut servers = self.credit_servers.lock();
        let mut current = self.auth.lock();
        if *current != auth {
            *current = auth;
            servers.clear();
        }
    }

    pub fn with_sink_runtime(sink_runtime: Arc<dyn SinkRuntime>) -> Self {
        Self {
            sink_runtime: Some(sink_runtime),
            ..Self::default()
        }
    }

    pub fn execute(
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        Self::default().execute_plan(plan, config, catalog)
    }

    pub fn execute_with_sink_runtime(
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        sink_runtime: Arc<dyn SinkRuntime>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        Self::with_sink_runtime(sink_runtime).execute_plan(plan, config, catalog)
    }

    /// Keep scan credit listeners and their pooled connections across independent jobs.
    pub fn execute_plan(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_cancellable(plan, config, catalog, None)
    }

    /// Cancel an active local pipeline or signal every participant of this TCP job.
    pub fn execute_plan_cancellable(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_typed(plan, config, catalog, cancel)
    }

    /// Execute a physical plan and preserve the typed `ErrorCode` across local and TCP boundaries.
    pub fn execute_plan_typed(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_with_sink_runtime(plan, config, catalog, cancel, None)
    }

    /// Execute a physical plan with an optional per-query [`SinkRuntime`] override (for per-table
    /// remote sink credentials) while reusing this coordinator's pooled split servers.
    pub fn execute_plan_with_sink_runtime(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
        sink_runtime_override: Option<Arc<dyn SinkRuntime>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_with_membership(
            plan,
            config,
            catalog,
            cancel,
            sink_runtime_override,
            None,
        )
    }

    /// Discover eligible workers again at materialized stage boundaries.
    pub fn execute_plan_with_membership(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
        sink_runtime_override: Option<Arc<dyn SinkRuntime>>,
        membership: Option<&(dyn Fn() -> Vec<(String, u64)> + Sync)>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        let by_endpoint = || {
            membership
                .into_iter()
                .flat_map(|get| get())
                .map(|(addr, instance)| (addr.clone(), instance, addr))
                .collect()
        };

        self.execute_plan_with_stage_membership(
            plan,
            config,
            catalog,
            cancel,
            sink_runtime_override,
            membership.map(|_| StageMembership {
                capacity: usize::MAX,
                discover: &by_endpoint,
            }),
        )
    }

    /// Rediscover replacements while keeping stages within the admitted capacity.
    pub fn execute_plan_with_stage_membership(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
        sink_runtime_override: Option<Arc<dyn SinkRuntime>>,
        membership: Option<StageMembership<'_>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_with_output(
            plan,
            config,
            catalog,
            cancel,
            sink_runtime_override,
            membership,
            None,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Execution resources and optional output are independent"
    )]
    pub fn execute_plan_with_output(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
        sink_runtime_override: Option<Arc<dyn SinkRuntime>>,
        membership: Option<StageMembership<'_>>,
        output: Option<&crate::engine::RootOutput>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_attempt(
            plan,
            config,
            catalog,
            cancel,
            sink_runtime_override,
            membership,
            output,
            true,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Execution resources and optional output are independent"
    )]
    fn execute_plan_attempt(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
        sink_runtime_override: Option<Arc<dyn SinkRuntime>>,
        membership: Option<StageMembership<'_>>,
        output: Option<&crate::engine::RootOutput>,
        allow_restart: bool,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        let _auth = RpcAuthScope::enter(self.auth.lock().as_ref());
        let effective_sink_runtime = sink_runtime_override.or_else(|| self.sink_runtime.clone());
        let is_cancelled = || {
            cancel
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
        };
        if is_cancelled() {
            exn::bail!(DistributedError::cancelled("Job cancelled"));
        }
        let t0 = Instant::now();
        let job_id = NEXT_DISTRIBUTED_ID.fetch_add(1, Ordering::Relaxed);
        match &config.execution_mode {
            ExecutionMode::Local => {
                let query_spill = effective_sink_runtime
                    .as_ref()
                    .map(|rt| rt.open_spill_runtime())
                    .transpose()
                    .map_err(DistributedError::from_io)?
                    .flatten();
                let mut ctx = ExecutionContext::local(config, catalog);
                ctx.sink_runtime = effective_sink_runtime;
                ctx.spill_runtime = query_spill;
                ctx.cancelled = cancel.as_deref();
                ctx.shared_cancelled = cancel.clone();
                match output.filter(|_| !matches!(plan, PhysicalPlan::Sink { .. })) {
                    Some(sink) => crate::engine::execute_to_output(plan, &ctx, sink),
                    None => execute_physical_plan(plan, &ctx),
                }
                .map_err(|e| {
                    if is_cancelled() {
                        Exn::new(DistributedError::cancelled("Job cancelled"))
                    } else {
                        DistributedError::from_exec(e)
                    }
                })
            }
            ExecutionMode::DistributedInProcess { num_workers } => {
                let nw = (*num_workers).max(1);
                let mut stages =
                    StageExchanges::with_workers(catalog, config.memory_limit_bytes, nw);
                stages.parent_cancelled = cancel.as_deref();
                let local = LocalStages {
                    execution: job_id,
                    workers: nw,
                    state: &stages,
                    config,
                    inboxes: Default::default(),
                    output,
                };
                let (batches, root, summary) = local
                    .execute(
                        plan,
                        &super::stage_layout::Layouts::new(config.dispatch_observer, job_id),
                        effective_sink_runtime.as_ref(),
                    )
                    .map_err(Exn::new)?;
                Ok((
                    batches,
                    finalize_execution_profile(t0, root, summary, stages),
                ))
            }
            ExecutionMode::DistributedTcp { worker_addrs } => {
                goose_vector::ScanByteBudget::current().set_cpu_workers(worker_addrs);
                goose_vector::ScanByteBudget::current().set_distributed_execution_id(job_id);
                if let Some(observer) = config.dispatch_observer {
                    (observer.emit)(observer.job, job_id, crate::config::DispatchEvent::Started);
                }
                if worker_addrs.is_empty() {
                    exn::bail!(DistributedError::internal(
                        "DistributedTcp requires at least one worker address"
                    ));
                }
                let shuffle_spec = resolve_object_store_shuffle(config)?;
                let shuffle_cleanup_store = match (&shuffle_spec, &effective_sink_runtime) {
                    (Some(spec), Some(rt)) => rt
                        .open_query_shuffle_store(
                            &spec.shuffle_uri,
                            spec.credentials.clone(),
                            cancel.clone(),
                        )
                        .map_err(DistributedError::from_io)?,
                    _ => None,
                };
                let _shuffle_cleanup = ShuffleJobCleanupGuard {
                    store: shuffle_cleanup_store,
                    job_id,
                };
                let mut stages = StageExchanges::with_workers(
                    catalog,
                    config.memory_limit_bytes,
                    worker_addrs.len(),
                );
                stages.parent_cancelled = cancel.as_deref();

                let credit_server = if goose_vector::ScanByteBudget::current()
                    .remaining()
                    .is_some()
                {
                    self.register_credit_job(job_id, worker_addrs)?
                } else {
                    None
                };
                let open_job_t0 = Instant::now();
                let start = run_workers(
                    &stages.failure,
                    job_id,
                    worker_addrs,
                    worker_addrs.len(),
                    |_, addr| match send_rpc_typed(
                        addr,
                        &super::scan_credit::CreditJob::open_message(
                            job_id,
                            credit_server.as_ref(),
                            addr,
                        )?,
                    )
                    .map_err(|e| (*e).clone())?
                    {
                        WireMessage::Ack => Ok(()),
                        _ => Err(DistributedError::transport("Unexpected OpenJob response")),
                    },
                );
                let open_job_ns = open_job_t0.elapsed().as_nanos() as u64;
                let memory_limit_bytes = config.memory_limit_bytes.map(|n| n as u64);
                // Pushed inbox partitions and stream credit belong to these physical workers.
                // Moving a downstream fragment to a different worker loses those rows.
                let fixed = config.stage_execution_mode == StageExecutionMode::Interactive;
                let roster = super::stage_recovery::StageRoster::new(
                    worker_addrs,
                    membership.filter(|_| !fixed),
                );
                let output_started = Arc::new(AtomicBool::new(false));
                let guarded_output = output.map(|sink| {
                    let started = output_started.clone();
                    let sink = sink.clone();
                    Arc::new(move |batch| {
                        started.store(true, Ordering::Release);
                        sink(batch)
                    }) as crate::engine::RootOutput
                });
                let mut read_only = true;
                plan.visit(&mut |node| read_only &= !matches!(node, PhysicalPlan::Sink { .. }));
                let checkpoint = (allow_restart && read_only)
                    .then(|| goose_vector::ScanByteBudget::current().checkpoint());
                let live_pair = AtomicBool::new(false);
                let mark_live_query = || live_pair.store(true, Ordering::Release);
                let tcp_env = TcpExecEnv {
                    direct_output: None,
                    mark_live_query: &mark_live_query,
                    output: guarded_output.as_ref(),
                    output_started: &output_started,
                    roster: &roster,
                    job_id,
                    worker_addrs,
                    stages: &stages,
                    config,
                    credit_job: credit_server.as_ref(),
                    shuffle_spec: shuffle_spec.as_ref(),
                    shuffle_store: _shuffle_cleanup.store.as_ref(),
                    memory_limit_bytes,
                };
                let run = || {
                    start?;
                    if let Some(members) = membership.filter(|_| fixed) {
                        roster.freeze_identities(members)?;
                    }
                    if is_cancelled() {
                        return Err(DistributedError::cancelled("Job cancelled"));
                    }
                    if let Some(runtime) = runtime_for_sink(plan, effective_sink_runtime.as_ref())?
                    {
                        Self::exec_tcp_sink_stage(plan, &tcp_env, runtime)
                    } else {
                        let root = super::stage_dag::StageDag::resolve_tcp(
                            plan,
                            &tcp_env,
                            Self::can_overlap_pipeline(&tcp_env),
                        )?;
                        Self::run_tcp_fragment(&root.plan, root.pipeline, &tcp_env, None, None)
                            .map(|((rows, profile, _), _)| (rows, profile, None))
                    }
                };
                // A static partition has no split-claim RPC. Sample its cumulative counters
                // over the existing worker transport while a tracked query is running.
                let flow_workers = crate::flow::resolve_config()
                    .map(|_| crate::flow::DistributedFlowWorkers::new(worker_addrs));
                let mut flow_sampler = flow_workers.as_ref().and_then(|workers| {
                    crate::flow::FlowSampler::start_distributed(
                        plan,
                        Arc::clone(workers),
                        config.query_hash.as_deref(),
                        config.build_commit.as_deref(),
                    )
                });
                let run = || {
                    let budget = goose_vector::ScanByteBudget::current();
                    if budget.progress().is_none() && flow_workers.is_none() {
                        return run();
                    }
                    std::thread::scope(|scope| {
                        let (done, finished) = std::sync::mpsc::channel::<()>();
                        let stages = &stages;
                        let flow_workers = flow_workers.clone();
                        spawn_rpc(scope, move || {
                            use std::sync::mpsc::RecvTimeoutError;
                            use std::time::Duration;
                            while finished.recv_timeout(Duration::from_millis(150))
                                == Err(RecvTimeoutError::Timeout)
                            {
                                let mut workers = worker_addrs.clone();
                                for addr in stages.static_progress.lock().keys() {
                                    if !workers.contains(addr) {
                                        workers.push(addr.clone());
                                    }
                                }
                                for addr in workers {
                                    if finished.try_recv().is_err_and(|e| {
                                        e == std::sync::mpsc::TryRecvError::Disconnected
                                    }) {
                                        return;
                                    }
                                    if let Ok(WireMessage::StaticProgress { sample }) =
                                        crate::distributed::transport::read_static_progress(
                                            &addr, job_id,
                                        )
                                    {
                                        if let Some(flow) = &flow_workers {
                                            flow.update(&addr, sample.clone());
                                        }
                                        let mut seen = stages.static_progress.lock();
                                        budget.observe_worker_cpu(&addr, sample.cpu);
                                        budget.merge_static_snapshot(
                                            seen.entry(addr).or_default(),
                                            job_id,
                                            &sample,
                                        );
                                    } else {
                                        budget.observe_worker_cpu(&addr, None);
                                    }
                                }
                            }
                        });
                        let result = run();
                        drop(done);
                        result
                    })
                };
                let res = if cancel.is_some() {
                    std::thread::scope(|scope| {
                        let (done, finished) = std::sync::mpsc::channel::<()>();
                        // OpenJob has completed. A cancellation cannot arrive before
                        // the workers have installed their per-job flags.
                        let stages = &stages;
                        let roster = &roster;
                        spawn_rpc(scope, move || loop {
                            if is_cancelled() {
                                stages.record_failure(DistributedError::cancelled("Job cancelled"));
                                broadcast_job_control(
                                    &roster.opened(),
                                    &WireMessage::CancelJob { job_id },
                                );
                                break;
                            }
                            if finished.recv_timeout(std::time::Duration::from_millis(10))
                                != Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                            {
                                break;
                            }
                        });
                        let result = run();
                        drop(done);
                        result.map_err(|e| {
                            if is_cancelled() {
                                DistributedError::cancelled("Job cancelled")
                            } else {
                                e
                            }
                        })
                    })
                } else {
                    run()
                };
                if let Some(sampler) = &mut flow_sampler {
                    sampler.finish();
                }
                drop(credit_server);
                let collect_shuffle = res.is_ok() && crate::metrics::shuffle::enabled();
                let totals =
                    parking_lot::Mutex::new(crate::metrics::shuffle::ShuffleProfile::default());
                let missing = parking_lot::Mutex::new(Vec::new());
                // Clear every opened worker, even after a CancelJob broadcast: a worker
                // recruited while the cancellation was in flight never received it, and
                // the ClearJob reply refreshes each worker's activity. Clearing is
                // idempotent on workers that already dropped the job.
                let clear_job_t0 = Instant::now();
                super::broadcast_job_control_observed(
                    &roster.opened(),
                    &WireMessage::ClearJob { job_id },
                    self.worker_activity.as_deref(),
                    |addr, edges| {
                        if collect_shuffle {
                            match edges {
                                Some(edges) => {
                                    crate::metrics::shuffle::merge(&mut totals.lock(), edges)
                                }
                                None => missing.lock().push(addr.to_owned()),
                            }
                        }
                    },
                );
                let clear_job_ns = clear_job_t0.elapsed().as_nanos() as u64;
                // Workers have stopped and the first execution's exchange state was cleared.
                let lost_fragment = roster.restart_required.load(Ordering::Acquire);
                if let (Some(checkpoint), Err(error)) = (&checkpoint, &res) {
                    let live_failure = live_pair.load(Ordering::Acquire)
                        && (error.code == ErrorCode::Transport
                            || (error.code == ErrorCode::MemoryLimitExceeded
                                && roster.owns_inboxes()));
                    if (live_failure
                        || (lost_fragment
                            && matches!(error.code, ErrorCode::Transport | ErrorCode::CasConflict)))
                        && !output_started.load(Ordering::Acquire)
                        && !is_cancelled()
                        && config.query_deadline.remaining_ms() != Some(0)
                    {
                        let candidates = membership.map_or_else(
                            || worker_addrs.clone(),
                            |members| {
                                (members.discover)()
                                    .into_iter()
                                    .map(|(addr, _, _)| addr)
                                    .collect()
                            },
                        );
                        let workers: Vec<_> = candidates
                            .into_iter()
                            .filter(|addr| {
                                crate::distributed::transport::probe_worker(addr).is_ok()
                            })
                            .take(membership.map_or(worker_addrs.len(), |members| members.capacity))
                            .collect();
                        if !workers.is_empty() {
                            if let Some(observer) = config.dispatch_observer {
                                (observer.emit)(
                                    observer.job,
                                    job_id,
                                    crate::config::DispatchEvent::Restart {
                                        reason: if lost_fragment {
                                            "lost_fragment"
                                        } else {
                                            "live_pipeline_failed"
                                        },
                                        error: error.code,
                                        remaining_workers: workers.len(),
                                    },
                                );
                            }
                            let mut retry =
                                config
                                    .clone()
                                    .with_execution_mode(ExecutionMode::DistributedTcp {
                                        worker_addrs: workers,
                                    });
                            retry.pipeline_overlap_enabled = false;
                            retry.stage_execution_mode = StageExecutionMode::Batch;
                            drop(roster);
                            drop(stages);
                            drop(_shuffle_cleanup);
                            goose_vector::ScanByteBudget::current().restore_checkpoint(checkpoint);
                            let (rows, mut profile) = self.execute_plan_attempt(
                                plan,
                                &retry,
                                catalog,
                                cancel,
                                effective_sink_runtime,
                                membership,
                                output,
                                false,
                            )?;
                            if let Some(shuffle) = &mut profile.shuffle {
                                shuffle.prior_attempt_missing = true;
                            }
                            return Ok((rows, profile));
                        }
                    }
                }
                let (batches, prof_root, sink_summary) = res.map_err(Exn::new)?;
                let final_stage_ns = stages.final_stage_ns.load(Ordering::Relaxed);
                let result_collect_ns = stages.result_collect_ns.load(Ordering::Relaxed);
                let finalize_t0 = Instant::now();
                let mut profile = finalize_execution_profile(t0, prof_root, sink_summary, stages);
                if collect_shuffle {
                    profile.shuffle = Some(totals.into_inner());
                    profile.missing_shuffle_workers = missing.into_inner();
                    profile.missing_shuffle_workers.sort();
                }
                profile.query_timing = Some(crate::metrics::QueryTiming {
                    planning_ns: 0,
                    open_job_ns,
                    final_stage_ns,
                    result_collect_ns,
                    clear_job_ns,
                    post_exec_ns: finalize_t0.elapsed().as_nanos() as u64,
                });
                Ok((batches, profile))
            }
        }
    }

    pub(super) fn run_and_record_exchange(
        input: &PhysicalPlan,
        eid: u64,
        part: Partitioning,
        filter_keys: &[(u32, bool)],
        pipeline: Option<super::stage_dag::PipelineEdge>,
        push_estimate: Option<(u64, u64)>,
        env: &TcpExecEnv<'_>,
    ) -> Result<Vec<(u32, KeyRange)>, DistributedError> {
        let mut out =
            build_outgoing_exchange(eid, part.clone(), env.worker_addrs.to_vec(), env, false);
        if !filter_keys.is_empty() {
            let rows = crate::engine::estimated_filter_rows(input, env.stages.catalog);
            out.filter_keys = filter_keys
                .iter()
                .map(|&(slot, want_membership)| {
                    let words = if want_membership {
                        key_words(input, slot, rows, env.stages.catalog)
                    } else {
                        0
                    };
                    (slot, words)
                })
                .collect();
        }
        let budget = env.direct_exchange_budget();
        let retain = env.stages.retain_after_input(input, budget);
        let paired = pipeline.is_some();
        let direct = push_estimate.is_some()
            && !retain
            && env.roster.workers(env.job_id, env.credit_job)? == env.worker_addrs
            && env.roster.pin_inboxes(env.worker_addrs);
        let env = &TcpExecEnv {
            direct_output: direct.then_some(eid),
            ..*env
        };
        let ((_, mut prof, mut bucket_stats), _) =
            Self::run_tcp_fragment(input, pipeline, env, Some(out.clone()), None)?;
        let key_ranges = bucket_stats
            .iter_mut()
            .find_map(|s| (!s.key_ranges.is_empty()).then(|| std::mem::take(&mut s.key_ranges)))
            .unwrap_or_else(|| {
                filter_keys
                    .iter()
                    .map(|&(slot, _)| (slot, KeyRange::default()))
                    .collect()
            });
        let mut completed = CompletedExchange::from_stage_result(&part, &out, &bucket_stats);
        if let Some(estimate) = push_estimate.filter(|_| direct) {
            completed.check_direct_volume(estimate, env.worker_addrs.len(), budget);
            let next = if completed.retain_next {
                ", retain downstream"
            } else {
                ""
            };
            prof.operator.push_str(&format!(
                " [direct exchange, {} rows, {} bytes, 0 retained{next}]",
                completed.total_rows, completed.total_bytes
            ));
        }
        // A materialized intermediate still carries the observed decision to
        // every dependent exchange. A paired input may only now be complete.
        completed.retain_next |= retain || (paired && env.stages.retain_after_input(input, budget));
        env.stages.record_exchange_profile(eid, prof);
        env.stages.record_completed_exchange(eid, completed);
        Ok(key_ranges)
    }

    fn can_overlap_pipeline(env: &TcpExecEnv<'_>) -> bool {
        (match env.config.stage_execution_mode {
            StageExecutionMode::Auto => env.config.pipeline_overlap_enabled,
            StageExecutionMode::Interactive => true,
            StageExecutionMode::Batch => false,
        }) && env.shuffle_spec.is_none()
            && env.worker_addrs.len() > 1
            && env.worker_addrs.len() <= 32
    }

    fn run_with_overlap_producer(
        producer: super::stage_dag::PipelineEdge,
        cons_plan: &PhysicalPlan,
        outgoing: Option<OutgoingExchange>,
        env: &TcpExecEnv<'_>,
        sink: Option<TcpSink<'_>>,
    ) -> Result<TcpStageResult, DistributedError> {
        let single_file_consumer = sink.is_some_and(|s| s.single_file);
        let terminal = outgoing.is_none();
        let super::stage_dag::PipelineEdge {
            plan: resolved_prod,
            partition: part,
            exchange: eid,
        } = producer;
        // The live edge starts at this producer; its own inputs are already committed.
        let resolved_prod =
            super::aqe::swap_committed_build_sides(&resolved_prod, env).unwrap_or(resolved_prod);
        let consumer_workers = if matches!(part, Partitioning::Single) || single_file_consumer {
            1
        } else {
            env.worker_addrs.len()
        };
        let mut prod_inputs = plan_stage_inputs(
            &resolved_prod,
            false,
            false,
            matches!(part, Partitioning::Broadcast),
            env,
        )?;
        // Catalog encoding can fail without contacting a worker. Finish it before
        // claiming either seat and reuse these descriptors on the fallback path.
        let producer_scans = encode_stage_scans_for_plan(&resolved_prod, env.stages.catalog)?;
        let consumer_scans = encode_stage_scans_for_plan(cons_plan, env.stages.catalog)?;
        let consumer_broadcast = outgoing
            .as_ref()
            .is_some_and(|out| matches!(out.partitioning, Partitioning::Broadcast));
        let run_consumer = |inputs| {
            Self::dispatch_tcp(cons_plan, env, outgoing, inputs, Some(consumer_scans), sink)
        };
        // Repair lost committed predecessors before either half takes its seat. Replay
        // needs an ordinary worker slot and could otherwise wait behind both halves.
        for inputs in &mut prod_inputs.per_worker_specs {
            env.roster.refresh_inputs(env, inputs)?;
        }
        let producer_workers = prod_inputs.active_workers;
        let producer_stage = env.stages.next_stage.fetch_add(1, Ordering::Relaxed);
        let consumer_stage = env.stages.next_stage.fetch_add(1, Ordering::Relaxed);
        let participants = [
            (producer_stage, producer_workers),
            (consumer_stage, consumer_workers),
        ];
        let prepare = |reserve| {
            let ready = run_workers(
                &env.stages.failure,
                env.job_id,
                env.worker_addrs,
                producer_workers.max(consumer_workers),
                |wid, addr| {
                    let mut prepared_instance = None;
                    for &(stage_id, count) in &participants {
                        if wid >= count {
                            continue;
                        }
                        let request = WireMessage::PreparePipelineStage {
                            job_id: env.job_id,
                            stage_id: stage_id | super::PREPARED_STAGE,
                            reserve,
                            tenant: goose_ir::TenantTag::current(),
                            deadline: env.config.query_deadline,
                        };
                        match send_rpc_typed(addr, &request).map_err(|e| (*e).clone())? {
                            WireMessage::Pong { instance_id, .. } if reserve => {
                                if prepared_instance.is_some_and(|id| id != instance_id)
                                    || !env.roster.matches_instance(addr, instance_id)
                                {
                                    return Err(DistributedError::transport(
                                        "Pipeline worker instance changed",
                                    ));
                                }
                                prepared_instance = Some(instance_id);
                            }
                            // Earlier workers acknowledge the seat without enforcing it at
                            // dispatch. Release it and run the materialized stages instead.
                            WireMessage::Ack if reserve => return Ok(None),
                            WireMessage::Ack => {}
                            WireMessage::PipelineBusy if reserve => return Ok(None),
                            _ => {
                                return Err(DistributedError::transport(
                                    "Unexpected pipeline reservation response",
                                ))
                            }
                        }
                    }
                    Ok(prepared_instance)
                },
            )?;
            Ok::<Option<Arc<[u64]>>, DistributedError>(ready.into_iter().collect())
        };
        // Neither side may wait while holding a seat needed by its peer. If a worker
        // cannot admit the whole pair immediately, run the stages in dependency order.
        let overlap = OverlapStageGuard::run(env, || {
            let overlap = prepare(true)?;
            if overlap.is_some() {
                open_consumer_stream_exchange(env, eid, consumer_workers, producer_workers)?;
            } else {
                prepare(false)?;
            }
            Ok(overlap)
        })?;
        if let Some(instances) = &overlap {
            prod_inputs.reserved_stage = Some((producer_stage, instances.clone()));
            if let Some(tails) = &env.stages.task_tails {
                let mut tails = tails.lock();
                if tails.pipelines.len() < crate::metrics::tails::MAX_STAGES {
                    tails.pipelines.insert(producer_stage, consumer_stage);
                } else {
                    tails.truncated = true;
                }
            }
        }
        let prod_out = build_outgoing_exchange(
            eid,
            part.clone(),
            env.worker_addrs[..consumer_workers].to_vec(),
            env,
            overlap.is_some(),
        );
        let Some(instances) = overlap else {
            let ((_, profile, stats), _) = Self::dispatch_tcp(
                &resolved_prod,
                env,
                Some(prod_out.clone()),
                prod_inputs,
                Some(producer_scans),
                None,
            )?;
            env.stages.record_exchange_profile(eid, profile);
            env.stages.record_completed_exchange(
                eid,
                CompletedExchange::from_stage_result(&part, &prod_out, &stats),
            );
            let inputs = plan_stage_inputs(
                cons_plan,
                false,
                single_file_consumer,
                consumer_broadcast,
                env,
            )?;
            return run_consumer(inputs);
        };
        env.stages.record_completed_exchange(
            eid,
            CompletedExchange::from_stage_result(&part, &prod_out, &[]),
        );
        let cons_inputs = StageInputPlan {
            reserved_stage: Some((consumer_stage, instances)),
            active_workers: consumer_workers,
            per_worker_specs: (0..consumer_workers)
                .map(|w| {
                    vec![IncomingExchangeSpec::assigned(
                        eid,
                        prod_out.num_buckets,
                        false,
                        (0..prod_out.num_buckets)
                            .filter(|b| usize::from(prod_out.bucket_owners[usize::from(*b)]) == w)
                            .collect(),
                    )]
                })
                .collect(),
        };
        let stops_gather = terminal
            && sink.is_none()
            && env.output.is_some()
            && consumer_workers == 1
            && matches!(cons_plan, PhysicalPlan::Limit { fetch: Some(_), .. });
        let (prod_res, cons_res, stopped) = std::thread::scope(|scope| {
            let prod_out_ref = &prod_out;
            let resolved_prod_ref = &resolved_prod;
            let h_prod = spawn_rpc(scope, move || {
                OverlapStageGuard::run(env, || {
                    // Record a panic as a stage failure so the consumer stops promptly.
                    catch_unwind(AssertUnwindSafe(|| {
                        Self::dispatch_tcp(
                            resolved_prod_ref,
                            env,
                            Some(prod_out_ref.clone()),
                            prod_inputs,
                            Some(producer_scans),
                            None,
                        )
                    }))
                    .unwrap_or_else(|_| Err(overlap_producer_panicked()))
                })
            });
            let cons_res = OverlapStageGuard::run(env, || run_consumer(cons_inputs));
            // Fence a successful terminal LIMIT before CancelJob removes the remote
            // inbox. Late producer RPCs then observe this stop or an earlier failure.
            let stopped = stops_gather && cons_res.is_ok() && !h_prod.is_finished() && {
                let stop = DistributedError::cancelled("Root gather limit satisfied");
                env.stages.record_failure(stop.clone()) == stop
            };
            if stopped {
                // The final consumer has released the only live edge. Cancellation
                // wakes blocked remote credits and local scans before joining.
                broadcast_job_control(
                    env.worker_addrs,
                    &WireMessage::CancelJob { job_id: env.job_id },
                );
            }
            let prod_res = h_prod
                .join()
                .unwrap_or_else(|_| Err(env.stages.record_failure(overlap_producer_panicked())));
            (prod_res, cons_res, stopped)
        });
        if stopped
            && prod_res
                .as_ref()
                .is_err_and(|e| e.code == goose_ir::ErrorCode::Cancelled)
            && !env
                .stages
                .parent_cancelled
                .is_some_and(|f| f.load(Ordering::Acquire))
            && env.config.query_deadline.remaining_ms() != Some(0)
        {
            return cons_res;
        }
        let ((_, prod_prof, prod_stats), _) = prod_res?;
        env.stages.record_exchange_profile(eid, prod_prof);
        env.stages.record_completed_exchange(
            eid,
            CompletedExchange::from_stage_result(&part, &prod_out, &prod_stats),
        );
        cons_res
    }

    fn run_tcp_fragment(
        plan: &PhysicalPlan,
        pipeline: Option<super::stage_dag::PipelineEdge>,
        env: &TcpExecEnv<'_>,
        outgoing: Option<OutgoingExchange>,
        sink: Option<TcpSink<'_>>,
    ) -> Result<TcpStageResult, DistributedError> {
        let mut workers = env.roster.workers(env.job_id, env.credit_job)?;
        if let Some(producer) = pipeline {
            if workers == env.worker_addrs
                && !env
                    .stages
                    .retain_after_input(&producer.plan, env.direct_exchange_budget())
            {
                return Self::run_with_overlap_producer(producer, plan, outgoing, env, sink);
            }
            // A completed dependency may have replayed on a survivor. The initial
            // reservation pair is stale; dispatch both stages at normal boundaries.
            let live = TcpExecEnv {
                worker_addrs: &workers,
                ..*env
            };
            Self::run_and_record_exchange(
                &producer.plan,
                producer.exchange,
                producer.partition,
                &[],
                None,
                None,
                &live,
            )?;
            workers = env.roster.workers(env.job_id, env.credit_job)?;
        }
        let env = TcpExecEnv {
            worker_addrs: &workers,
            ..*env
        };
        let keep_ring = outgoing
            .as_ref()
            .is_some_and(|out| out.exchange_id & SHARED_EXCHANGE != 0);
        let single_reader = outgoing.as_ref().is_some_and(|out| {
            env.stages
                .single_reader_outputs
                .lock()
                .contains(&out.exchange_id)
        });
        // Every input of this stage is committed here, so observed sizes may reverse a join.
        let swapped = super::aqe::swap_committed_build_sides(plan, &env);
        let plan = swapped.as_ref().unwrap_or(plan);
        let inputs = plan_stage_inputs(
            plan,
            keep_ring,
            single_reader || sink.is_some_and(|s| s.single_file),
            outgoing
                .as_ref()
                .is_some_and(|out| matches!(out.partitioning, Partitioning::Broadcast)),
            &env,
        )?;
        Self::dispatch_tcp(plan, &env, outgoing, inputs, None, sink)
    }

    fn dispatch_tcp(
        stage_plan: &PhysicalPlan,
        env: &TcpExecEnv<'_>,
        mut outgoing: Option<OutgoingExchange>,
        input_plan: StageInputPlan,
        stage_scans: Option<Vec<EncodedStageScan>>,
        sink: Option<TcpSink<'_>>,
    ) -> Result<TcpStageResult, DistributedError> {
        let stage_scans = match stage_scans {
            Some(scans) => scans,
            None => encode_stage_scans_for_plan(stage_plan, env.stages.catalog)?,
        };
        let _progress_stage = goose_vector::ScanByteBudget::current().enter_stage();
        let stage_id = input_plan
            .reserved_stage
            .as_ref()
            .map(|(id, _)| *id)
            .unwrap_or_else(|| env.stages.next_stage.fetch_add(1, Ordering::Relaxed));
        let active_workers = input_plan.active_workers;
        let mut split_policy = env.config.stage_split_policy(active_workers);
        if active_workers > 1 {
            split_policy.all_loopback = loopback_endpoints(&env.worker_addrs[..active_workers]);
            split_policy.worker_ring = env
                .roster
                .affinity_ring(&env.worker_addrs[..active_workers]);
        }

        let pool = env.stages.filter_state.lock().pool().cloned();
        let mut response_charge = MemoryReservation::new(pool, "Exchange filter responses");
        if let Some(out) = outgoing.as_mut().filter(|out| !out.filter_keys.is_empty()) {
            for (slot, words) in &mut out.filter_keys {
                if *words == 0 {
                    continue;
                }
                if let Some(eid) =
                    super::join_filter::key_source_exchange(stage_plan, *slot as usize)
                {
                    if let Some(source) = env.stages.completed_exchanges.lock().get(&eid) {
                        let rows = Some(source.total_rows as f64);
                        *words = key_words(stage_plan, *slot, rows, env.stages.catalog);
                    }
                }
            }
            let total_words =
                |keys: &[(u32, u32)]| -> usize { keys.iter().map(|&(_, w)| w as usize).sum() };
            let shrink_largest = |keys: &mut [(u32, u32)]| -> bool {
                if let Some((_, w)) = keys
                    .iter_mut()
                    .filter(|(_, w)| *w > 0)
                    .max_by_key(|(_, w)| *w)
                {
                    *w /= 2;
                    true
                } else {
                    false
                }
            };
            while total_words(&out.filter_keys) > KeyRange::MAX_WORDS
                && shrink_largest(&mut out.filter_keys)
            {}
            let worker_budget = env.config.worker_inbox_limit_bytes.min(
                env.config
                    .remote_stage_memory_limit_bytes
                    .unwrap_or(usize::MAX),
            ) / 4;
            // A large key is one Bloom shared by a worker's drivers. Each driver
            // keeps its own copy of a small exact ring.
            let drivers = env.config.num_drivers.max(1);
            let worker_bytes = |keys: &[(u32, u32)]| -> usize {
                keys.iter()
                    .map(|&(_, w)| {
                        let copies = if w as usize > DIRECT_BLOOM_MIN_WORDS {
                            1
                        } else {
                            drivers
                        };
                        (w as usize).saturating_mul(8).saturating_mul(copies)
                    })
                    .fold(0, usize::saturating_add)
            };
            while worker_bytes(&out.filter_keys) > worker_budget
                && shrink_largest(&mut out.filter_keys)
            {}
            // Each response can overlap its encoded frame. Merging two exact rings
            // may need a scratch ring to convert the observed keys to Bloom form.
            let copies = active_workers.saturating_mul(2).saturating_add(2);
            loop {
                let tw = total_words(&out.filter_keys);
                if tw == 0
                    || response_charge
                        .try_grow(tw.saturating_mul(8).saturating_mul(copies))
                        .is_ok()
                {
                    break;
                }
                if !shrink_largest(&mut out.filter_keys) {
                    break;
                }
            }
        }
        let stage_t0 = Instant::now();
        // Inbox partitions and overlapped streams may be consumed once. Stages with such
        // assigned input cannot be retried independently of their producers.
        let mut inputs = input_plan.per_worker_specs.iter().flatten();
        let retained_output = matches!(stage_plan, PhysicalPlan::OrderedProducer { .. })
            || env.config.stage_execution_mode != StageExecutionMode::Interactive
            || env.shuffle_spec.is_some()
            || outgoing
                .as_ref()
                .is_some_and(|out| out.exchange_id & SHARED_EXCHANGE != 0);
        let stream_results = sink.is_none() && outgoing.is_none() && env.output.is_some();
        let materialized = sink.is_none()
            && retained_output
            && outgoing.as_ref().is_none_or(|out| {
                !out.stream_overlap && Some(out.exchange_id) != env.direct_output
            })
            && (inputs.all(|spec| !spec.producer_addrs.is_empty())
                // Keep the output of an interior live pair as immutable runs. Its
                // consumer cannot be re-executed separately against drained input.
                || ((input_plan.reserved_stage.is_some() || env.roster.owns_inboxes()) && outgoing.is_some()));
        let merged_keys = Mutex::new(
            outgoing
                .as_ref()
                .map(|out| {
                    out.filter_keys
                        .iter()
                        .map(|&(slot, _)| (slot, KeyRange::default()))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default(),
        );
        let run = |wid, addr: &str| {
            let wt0 = Instant::now();
            let mut out_opt = outgoing.clone();
            if let Some(out) = &mut out_opt {
                if out.object_store.is_some() {
                    out.local_target_idx = None;
                } else {
                    out.local_target_idx = out.target_addrs.iter().position(|a| a == addr);
                }
            }
            let mut incoming_exchanges: Vec<_> = input_plan
                .per_worker_specs
                .get(wid)
                .cloned()
                .unwrap_or_default();

            let pinned = input_plan
                .reserved_stage
                .as_ref()
                .map(|(_, instances)| instances[wid]);
            if !materialized && pinned.is_none() {
                env.roster.refresh_inputs(env, &mut incoming_exchanges)?;
            }
            // These messages have the same stage envelope and distinct output
            // payloads. A write stage is always sent once to its assigned worker.
            macro_rules! request {
                ($kind:ident, $($name:ident : $value:expr),+) => { WireMessage::$kind {
                job_id: env.job_id,
                stage_id: if pinned.is_some() { stage_id | super::PREPARED_STAGE } else { stage_id },
                worker_id: wid,
                num_workers: active_workers,
                plan: stage_plan.clone(),
                stage_scans: stage_scans.clone(),
                $($name: $value),+,
                incoming_shuffle: env.shuffle_spec.cloned(),
                incoming_exchanges,
                split_policy: Some(split_policy.clone()),
                deadline: env.config.query_deadline,
                tenant: goose_ir::TenantTag::current(),
                max_scan_bytes: goose_vector::ScanByteBudget::current().remaining(),
                memory_limit_bytes: env.config.remote_stage_memory_limit_bytes.map(|n| n as u64),
                } };
            }
            let msg = if let Some(sink) = sink {
                request!(RunSinkStage,run_id:sink.run_id.to_owned(),sink_credentials:sink.credentials.to_vec())
            } else {
                request!(RunStage,outgoing:out_opt,stream_results:stream_results)
            };

            let (actual, resp) = if materialized {
                env.roster.run_fragment(env, stage_id, addr, msg, pinned)?
            } else {
                (
                    addr.to_owned(),
                    send_tracked_stage(env, addr, &msg, None, false)?,
                )
            };

            let (batches, mut stats, outcome, profile, peak, effective_limit) = match resp {
                WireMessage::StageResult {
                    batches_bytes,
                    profile,
                    peak_memory_bytes,
                    effective_memory_limit_bytes,
                    bucket_stats,
                    ..
                } if sink.is_none() => {
                    let batches = if stream_results {
                        if !batches_bytes.is_empty() {
                            return Err(DistributedError::data_corruption(
                                "Unexpected materialized rows after result stream",
                            ));
                        }
                        Vec::new()
                    } else {
                        let decode_t0 = outgoing.is_none().then(Instant::now);
                        let decoded = decode_row_vector_chunk(&batches_bytes)
                            .map_err(|e| DistributedError::from_vector_value(&e))?;
                        if let Some(t0) = decode_t0 {
                            env.stages
                                .result_collect_ns
                                .fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
                        }
                        decoded
                    };
                    (
                        batches,
                        bucket_stats,
                        None,
                        profile,
                        peak_memory_bytes,
                        effective_memory_limit_bytes,
                    )
                }
                WireMessage::SinkStageResult {
                    outcomes_json,
                    effective_memory_limit_bytes,
                    profile,
                    peak_memory_bytes,
                    ..
                } if sink.is_some() => (
                    Vec::new(),
                    Vec::new(),
                    Some((wid, outcomes_json)),
                    profile,
                    peak_memory_bytes,
                    effective_memory_limit_bytes,
                ),
                other => {
                    return Err(DistributedError::transport(format!(
                        "Unexpected stage response: {other:?}"
                    )))
                }
            };
            let mut worker_ranges = Vec::new();
            for stat in &mut stats {
                if !stat.key_ranges.is_empty() {
                    worker_ranges.extend(std::mem::take(&mut stat.key_ranges));
                }
            }
            if !worker_ranges.is_empty() {
                let mut merged = merged_keys.lock();
                for (slot, key) in worker_ranges {
                    if let Some((_, dst)) = merged.iter_mut().find(|(s, _)| *s == slot) {
                        dst.merge(key, None);
                    }
                }
            }
            let mut sample =
                worker_stage_sample(actual, wt0.elapsed().as_secs_f64() * 1000., &profile, peak);
            sample.remote_memory = Some(crate::metrics::RemoteStageMemory {
                dispatched_bytes: env.config.remote_stage_memory_limit_bytes.map(|n| n as u64),
                effective_bytes: effective_limit,
            });
            Ok((batches, stats, outcome, profile, sample))
        };
        let responses = run_workers(
            &env.stages.failure,
            env.job_id,
            env.worker_addrs,
            active_workers,
            run,
        )?;

        let collect_t0 = outgoing.is_none().then(Instant::now);
        let mut all_batches = BoundedBatchCollector::new(env.stages.coordinator_pool.clone());
        let mut profiles = WorkerProfiles::default();
        let mut all_bucket_stats = Vec::new();
        let summary = merged_keys.into_inner();
        let mut outcomes = Vec::new();
        for (bs, bstats, outcome, p, sample) in responses {
            outcomes.extend(outcome);
            all_batches
                .extend(bs)
                .map_err(|e| DistributedError::from_exec_value(&e))?;
            all_bucket_stats.extend(bstats);
            profiles.merge(p, sample);
        }
        if let Some(t0) = collect_t0 {
            env.stages
                .result_collect_ns
                .fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
        if outgoing.is_none() {
            env.stages
                .final_stage_ns
                .store(stage_t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
        if let Some(first) = all_bucket_stats.first_mut().filter(|_| {
            outgoing
                .as_ref()
                .is_some_and(|out| !out.filter_keys.is_empty())
        }) {
            let bytes: usize = summary.iter().map(|(_, k)| k.words.capacity() * 8).sum();
            let mut state = env.stages.filter_state.lock();
            state
                .take_charge(&mut response_charge, bytes)
                .map_err(|e| DistributedError::from_exec_value(&e))?;
            first.key_ranges = summary;
        }
        Ok((
            (
                all_batches.into_batches(),
                profiles.finish(env.stages, stage_id, stage_t0)?,
                all_bucket_stats,
            ),
            outcomes,
        ))
    }

    fn exec_tcp_sink_stage(
        plan: &PhysicalPlan,
        env: &TcpExecEnv<'_>,
        sink_runtime: &Arc<dyn SinkRuntime>,
    ) -> Result<QueryRows, DistributedError> {
        let plan = constrain_custom_sink_stage(plan, sink_runtime.as_ref(), env.worker_addrs.len());
        let super::stage_dag::ResolvedRoot {
            plan: stage_plan,
            pipeline,
        } = super::stage_dag::StageDag::resolve_tcp(&plan, env, Self::can_overlap_pipeline(env))?;
        run_staged_sink(&stage_plan, sink_runtime, env.stages, |spec, run_id| {
            let credentials = sink_runtime
                .try_sink_credentials_wire(spec)
                .map_err(|error| DistributedError::from_io_value(&error))?;
            let ((_, profile, _), outcomes) = Self::run_tcp_fragment(
                &stage_plan,
                pipeline,
                env,
                None,
                Some(TcpSink {
                    run_id,
                    credentials: &credentials,
                    single_file: sink_runtime.is_single_file_target(spec),
                }),
            )?;
            Ok((profile, StagedOutcomes::Remote(outcomes)))
        })
    }
}

fn parse_canonical_ip(addr: &str) -> Option<std::net::IpAddr> {
    addr.parse::<std::net::SocketAddr>()
        .ok()
        .map(|socket| socket.ip().to_canonical())
}

/// Membership words for one published key. Duplicate keys set no new bits, so the
/// row estimate is capped by the key's distinct count where the plan derives one.
fn key_words(
    plan: &PhysicalPlan,
    slot: u32,
    rows: Option<f64>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> u32 {
    let ndv = plan
        .schema()
        .fields
        .get(slot as usize)
        .and_then(|field| crate::planner::cardinality::key_ndv(plan, &field.name, catalog));
    let keys = rows.map(|rows| ndv.map_or(rows, |ndv| rows.min(ndv as f64)));
    KeyRange::capacity(keys) as u32
}

fn loopback_endpoints(addrs: &[String]) -> bool {
    !addrs.is_empty()
        && addrs
            .iter()
            .all(|addr| parse_canonical_ip(addr).is_some_and(|ip| ip.is_loopback()))
}

fn same_host_endpoints(sources: &[String], targets: &[String]) -> bool {
    if sources.is_empty() || targets.is_empty() {
        return false;
    }
    if loopback_endpoints(sources) && loopback_endpoints(targets) {
        return true;
    }
    let Some(first) = parse_canonical_ip(&sources[0]) else {
        return false;
    };
    sources
        .iter()
        .chain(targets.iter())
        .all(|addr| parse_canonical_ip(addr) == Some(first))
}

fn resolve_wire_compression(
    policy: crate::ShuffleWireCompression,
    object_store: bool,
    worker_addrs: &[String],
    target_addrs: &[String],
) -> crate::ShuffleWireCompression {
    if object_store {
        return crate::ShuffleWireCompression::Always;
    }
    if target_addrs.len() <= 1 {
        return crate::ShuffleWireCompression::Never;
    }
    match policy {
        crate::ShuffleWireCompression::Auto => {
            if same_host_endpoints(worker_addrs, target_addrs) {
                crate::ShuffleWireCompression::Never
            } else {
                crate::ShuffleWireCompression::Auto
            }
        }
        crate::ShuffleWireCompression::Always => crate::ShuffleWireCompression::Always,
        crate::ShuffleWireCompression::Never => crate::ShuffleWireCompression::Never,
    }
}

/// Virtual buckets of an exchange with `targets` consumers. Across several consumers the
/// count is a multiple of `targets`, so every consumer owns the same number of buckets.
fn shuffle_bucket_count(part: &Partitioning, targets: usize, virtual_buckets: usize) -> usize {
    if targets > 1 {
        virtual_buckets.max(targets).div_ceil(targets) * targets
    } else if matches!(part, Partitioning::Hash(_, n) if *n > 1) {
        virtual_buckets.max(targets)
    } else {
        1
    }
}

fn build_outgoing_exchange(
    eid: u64,
    part: Partitioning,
    target_addrs: Vec<String>,
    env: &TcpExecEnv<'_>,
    stream_overlap: bool,
) -> OutgoingExchange {
    let hash_buckets = shuffle_bucket_count(
        &part,
        target_addrs.len(),
        env.config.virtual_shuffle_buckets,
    );
    let object_store = env.shuffle_spec.cloned();
    let wire_compression = resolve_wire_compression(
        env.config.shuffle_wire_compression,
        object_store.is_some(),
        env.worker_addrs,
        &target_addrs,
    );
    let mut out = OutgoingExchange::for_targets(
        eid,
        part,
        target_addrs,
        hash_buckets,
        object_store,
        wire_compression,
    );
    out.stream_overlap = stream_overlap;
    out
}

fn open_consumer_stream_exchange(
    env: &TcpExecEnv<'_>,
    eid: u64,
    consumer_workers: usize,
    expected_producers: usize,
) -> Result<(), DistributedError> {
    let expected = u16::try_from(expected_producers).unwrap_or(u16::MAX);
    let credit = env.config.exchange_credit_window_bytes as u64;
    run_workers(
        &env.stages.failure,
        env.job_id,
        env.worker_addrs,
        consumer_workers,
        |_, addr| match send_rpc_typed(
            addr,
            &WireMessage::OpenStreamExchange {
                job_id: env.job_id,
                exchange_id: eid,
                expected_producers: expected,
                credit_window_bytes: credit,
            },
        )
        .map_err(|e| (*e).clone())?
        {
            WireMessage::Ack => Ok(()),
            other => Err(DistributedError::transport(format!(
                "Unexpected OpenStreamExchange response: {other:?}"
            ))),
        },
    )?;
    Ok(())
}

pub(super) fn run_workers<T: Send>(
    first: &Mutex<Option<DistributedError>>,
    job: u64,
    addrs: &[String],
    n: usize,
    run: impl Fn(usize, &str) -> Result<T, DistributedError> + Sync,
) -> Result<Vec<T>, DistributedError> {
    run_tasks(
        first,
        job,
        addrs,
        addrs.iter().take(n).enumerate(),
        |(i, addr)| run(i, addr),
    )
}

impl TcpExecEnv<'_> {
    pub(super) fn run_tasks<I: Send, T: Send>(
        &self,
        tasks: impl IntoIterator<Item = I>,
        run: impl Fn(I) -> Result<T, DistributedError> + Sync,
    ) -> Result<Vec<T>, DistributedError> {
        run_tasks(
            &self.stages.failure,
            self.job_id,
            self.worker_addrs,
            tasks,
            run,
        )
    }
}

fn map_workers<I: Send, T: Send>(
    workers: impl IntoIterator<Item = I>,
    run: impl Fn(I) -> T + Sync,
) -> Vec<T> {
    let mut workers = workers.into_iter();
    let Some(first) = workers.next() else {
        return Vec::new();
    };
    std::thread::scope(|scope| {
        let run = &run;
        let handles: Vec<_> = workers.map(|i| spawn_rpc(scope, move || run(i))).collect();
        std::iter::once(run(first))
            .chain(
                handles
                    .into_iter()
                    .map(|h| h.join().expect("stage worker panicked")),
            )
            .collect()
    })
}

fn run_tasks<I: Send, T: Send>(
    first: &Mutex<Option<DistributedError>>,
    job: u64,
    addrs: &[String],
    tasks: impl IntoIterator<Item = I>,
    run: impl Fn(I) -> Result<T, DistributedError> + Sync,
) -> Result<Vec<T>, DistributedError> {
    let results = map_workers(tasks, |i| match run(i) {
        Ok(value) => Some(value),
        Err(error) => {
            let notify = {
                let mut guard = first.lock();
                if guard.is_none() {
                    *guard = Some(error);
                    true
                } else {
                    false
                }
            };
            if notify {
                broadcast_job_control(addrs, &WireMessage::CancelJob { job_id: job });
            }
            None
        }
    });
    match first.lock().clone() {
        Some(e) => Err(e),
        None => Ok(results.into_iter().flatten().collect()),
    }
}

#[cfg(test)]
#[path = "single_join_tests.rs"]
mod single_join_tests;
#[cfg(test)]
#[path = "stage_layout_tests.rs"]
mod stage_layout_tests;

#[cfg(test)]
#[path = "layout_test_workers.rs"]
mod layout_test_workers;

#[cfg(test)]
#[path = "layout_execution_tests.rs"]
mod layout_property_execution;

#[cfg(test)]
mod wire_compression_tests {
    use super::*;
    use crate::ShuffleWireCompression;

    #[test]
    fn resolve_wire_compression_respects_policy_same_host_and_object_store() {
        let loopback = vec!["127.0.0.1:9001".to_string(), "[::1]:9002".to_string()];
        let same_lan_ip = vec!["10.0.1.5:9001".to_string(), "10.0.1.5:9002".to_string()];
        let multi_lan_ip = vec!["10.0.1.5:9001".to_string(), "10.0.1.6:9002".to_string()];
        let hostnames = vec!["worker-0:9001".to_string(), "worker-1:9002".to_string()];
        let single_target = vec!["10.0.1.5:9001".to_string()];

        // Auto disables loopback and same-host IP pairs, delegates cross-host to worker-side
        // adaptive peer-link estimation, and always compresses object-store shuffle.
        assert_eq!(
            resolve_wire_compression(ShuffleWireCompression::Auto, false, &loopback, &loopback),
            ShuffleWireCompression::Never
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Auto,
                false,
                &same_lan_ip,
                &same_lan_ip
            ),
            ShuffleWireCompression::Never
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Auto,
                false,
                &multi_lan_ip,
                &multi_lan_ip
            ),
            ShuffleWireCompression::Auto
        );
        assert_eq!(
            resolve_wire_compression(ShuffleWireCompression::Auto, false, &hostnames, &hostnames),
            ShuffleWireCompression::Auto
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Auto,
                false,
                &multi_lan_ip,
                &single_target
            ),
            ShuffleWireCompression::Never
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Auto,
                true,
                &loopback,
                &single_target
            ),
            ShuffleWireCompression::Always
        );

        // Always compresses multi-target TCP even on loopback.
        assert_eq!(
            resolve_wire_compression(ShuffleWireCompression::Always, false, &loopback, &loopback),
            ShuffleWireCompression::Always
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Always,
                false,
                &multi_lan_ip,
                &single_target
            ),
            ShuffleWireCompression::Never
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Always,
                true,
                &loopback,
                &single_target
            ),
            ShuffleWireCompression::Always
        );

        // Never disables inter-worker TCP compression across hosts, while keeping object store
        // compressed.
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Never,
                false,
                &multi_lan_ip,
                &multi_lan_ip
            ),
            ShuffleWireCompression::Never
        );
        assert_eq!(
            resolve_wire_compression(ShuffleWireCompression::Never, false, &hostnames, &hostnames),
            ShuffleWireCompression::Never
        );
        assert_eq!(
            resolve_wire_compression(
                ShuffleWireCompression::Never,
                true,
                &multi_lan_ip,
                &multi_lan_ip
            ),
            ShuffleWireCompression::Always
        );
    }
}

#[cfg(test)]
mod bucket_count_tests {
    use super::*;

    #[test]
    fn shuffle_bucket_count_is_a_multiple_of_consumers() {
        let hash = Partitioning::Hash(vec![], 64);
        for (targets, want) in [
            (1, 64),
            (2, 64),
            (4, 64),
            (8, 64),
            (16, 64),
            (24, 72),
            (32, 64),
            (48, 96),
            (63, 63 * 2),
            (64, 64),
            (100, 100),
        ] {
            assert_eq!(shuffle_bucket_count(&hash, targets, 64), want, "{targets}");
        }
        assert_eq!(
            shuffle_bucket_count(&Partitioning::Hash(vec![], 1), 1, 64),
            1
        );
        assert_eq!(shuffle_bucket_count(&Partitioning::Broadcast, 1, 64), 1);
        assert_eq!(shuffle_bucket_count(&Partitioning::Broadcast, 0, 64), 1);
        assert_eq!(shuffle_bucket_count(&Partitioning::Broadcast, 24, 64), 72);
    }
}
