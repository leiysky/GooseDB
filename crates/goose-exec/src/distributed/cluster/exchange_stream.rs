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

//! Stage exchange stream construction and coordinator exchange lifecycle tracking.

mod committed;
mod peer_feedback;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::Partitioning;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::WorkerStorageProvider;
use parking_lot::Mutex;

use self::committed::ChunkSource;
use self::committed::CommittedCursor;
use self::committed::CommittedInner;
use self::committed::CommittedStream;
use self::committed::PREFETCH_MIN_CHUNKS;
use self::committed::PREFETCH_MIN_POOL_BYTES;
use self::committed::SEGMENT_OPEN_CONCURRENCY;
use self::committed::TtffExchangeStream;
use self::committed::committed_chunks_for_store;
use self::committed::committed_chunks_rotated;
pub(super) use self::peer_feedback::RemoteReads;
use super::SHARED_EXCHANGE;
use super::open_worker_shuffle_store;
use crate::distributed::DistributedError;
use crate::distributed::inbox::WorkerInbox;
use crate::distributed::packed;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::ChunkRun;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::ObjectStoreShuffleSpec;
use crate::distributed::protocol::OutgoingExchange;
use crate::engine::ExchangeStreamOverride;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::StageExecutionSummary;
use crate::metrics::shuffle;
use crate::planner::PhysicalPlan;

pub(super) type StageInboxes = Arc<Mutex<HashMap<(usize, u64), Vec<RowVector>>>>;

pub(super) struct StageStreamParams<'a> {
    pub(super) worker_id: u32,
    pub(super) pool: Arc<MemoryPool>,
    pub(super) reads: Arc<RemoteReads>,
    pub(super) storage: Option<&'a Arc<dyn WorkerStorageProvider>>,
    pub(super) inbox: &'a Arc<WorkerInbox>,
    pub(super) job_id: u64,
    pub(super) retained: Arc<crate::distributed::retained::RetainedFrames>,
    pub(super) auth: Option<crate::distributed::transport::RpcAuthToken>,
    pub(super) needs_exchange: bool,
    pub(super) cancelled: &'a Arc<AtomicBool>,
    pub(super) incoming_shuffle: Option<&'a ObjectStoreShuffleSpec>,
    pub(super) incoming_exchanges: &'a [IncomingExchangeSpec],
    pub(super) stage_ttff_ns: Option<Arc<AtomicU64>>,
}

pub(super) fn build_stage_exchange_stream_override(
    params: StageStreamParams<'_>,
) -> Result<ExchangeStreamOverride, DistributedError> {
    let StageStreamParams {
        worker_id,
        pool,
        reads,
        storage,
        inbox,
        job_id,
        retained,
        auth,
        needs_exchange,
        cancelled,
        incoming_shuffle,
        incoming_exchanges,
        stage_ttff_ns,
    } = params;
    let spec_map: HashMap<u64, IncomingExchangeSpec> = incoming_exchanges
        .iter()
        .cloned()
        .map(|s| (s.exchange_id, s))
        .collect();
    let shuffle_store = incoming_shuffle
        .filter(|_| needs_exchange)
        .map(|spec| open_worker_shuffle_store(storage, spec, cancelled.clone()))
        .transpose()?;
    // All exchanges and consumers of this stage share one cap for resident indexes.
    let directories = pool.child(packed::directory_budget(pool.limit_bytes()));
    let inbox = Arc::clone(inbox);
    let cancelled_arc = Arc::clone(cancelled);
    let spec_map_arc = Arc::new(spec_map);
    Ok(Arc::new(move |node| {
        let PhysicalPlan::ExchangeSource { exchange_id, .. } = node else {
            return Ok(None);
        };
        let shared = *exchange_id & SHARED_EXCHANGE != 0;
        let bucket_filter = spec_map_arc
            .get(exchange_id)
            .map(|s| s.assigned_buckets.clone());
        if let Some(spec) = spec_map_arc
            .get(exchange_id)
            .filter(|s| !s.producer_addrs.is_empty())
        {
            let source = match &shuffle_store {
                Some(store) => {
                    let mut seen = HashSet::new();
                    let unique_runs: Vec<ChunkRun> = spec
                        .committed
                        .iter()
                        .copied()
                        .filter(|run| seen.insert((run.attempt, run.fragment)))
                        .collect();
                    // Each segment keeps only the index entries of the buckets read here.
                    let mut read_buckets: HashMap<(u64, u32), Vec<u16>> = HashMap::new();
                    for run in &spec.committed {
                        read_buckets
                            .entry((run.attempt, run.fragment))
                            .or_default()
                            .push(run.bucket);
                    }
                    for buckets in read_buckets.values_mut() {
                        buckets.sort_unstable();
                        buckets.dedup();
                    }
                    let mut segments = HashMap::with_capacity(unique_runs.len());
                    if !unique_runs.is_empty() {
                        if cancelled_arc.load(Ordering::Acquire) {
                            return Err(exn::Exn::new(ExecError::cancelled(
                                "Worker job cancelled",
                            )));
                        }
                        let prefix_bytes =
                            crate::distributed::packed::index_prefix_budget(&directories);
                        let mut observed_stores = Vec::with_capacity(unique_runs.len());
                        let mut prefix_reqs = Vec::with_capacity(unique_runs.len());
                        for &run in &unique_runs {
                            let peer = inbox.shuffle_profile(job_id).map(|p| {
                                p.peer(crate::metrics::shuffle::ShuffleEdge {
                                    exchange: *exchange_id,
                                    sender: Some(run.fragment),
                                    receiver: Some(worker_id),
                                })
                            });
                            let observed = crate::metrics::shuffle::observe_store(store, peer);
                            prefix_reqs.push((
                                crate::distributed::packed::segment_id(job_id, run),
                                prefix_bytes,
                                observed.request_observer(),
                            ));
                            observed_stores.push(observed);
                        }
                        let prefixes = store
                            .segment_index_prefixes(
                                &prefix_reqs,
                                unique_runs.len().clamp(1, SEGMENT_OPEN_CONCURRENCY),
                            )
                            .map_err(ExecError::from_io)?;
                        for ((run, observed), prefetched) in
                            unique_runs.into_iter().zip(observed_stores).zip(prefixes)
                        {
                            if cancelled_arc.load(Ordering::Acquire) {
                                return Err(exn::Exn::new(ExecError::cancelled(
                                    "Worker job cancelled",
                                )));
                            }
                            segments.insert(
                                (run.attempt, run.fragment),
                                crate::distributed::packed::Segment::open_with_prefix_for_buckets(
                                    &observed,
                                    job_id,
                                    run,
                                    &directories,
                                    prefetched,
                                    read_buckets
                                        .get(&(run.attempt, run.fragment))
                                        .map(Vec::as_slice),
                                )?,
                            );
                        }
                    }
                    ChunkSource::Store { segments }
                }
                None => ChunkSource::Worker {
                    reads: reads.clone(),
                    addrs: spec.producer_addrs.clone(),
                    retained: retained.clone(),
                    auth: auth.clone(),
                },
            };
            let mut peers = HashMap::new();
            if let Some(recorder) = inbox.shuffle_profile(job_id) {
                for run in &spec.committed {
                    peers.entry(run.fragment).or_insert_with(|| {
                        recorder.peer(shuffle::ShuffleEdge {
                            exchange: *exchange_id,
                            sender: Some(run.fragment),
                            receiver: Some(worker_id),
                        })
                    });
                }
            }
            let total_chunks: u64 = spec.committed.iter().map(|r| r.count).sum();
            // Single-producer streams may carry `OrderedProducer` (e.g. ASOF join tie-breaks)
            // that require strict `seq = 0, 1, 2, ...` delivery, so only prefetch multi-producer
            // unordered exchanges.
            let enable_prefetch = spec.producer_addrs.len() > 1
                && match &source {
                    ChunkSource::Worker { retained, .. } => {
                        retained.limit_bytes() >= PREFETCH_MIN_POOL_BYTES
                    }
                    ChunkSource::Store { segments } => segments
                        .values()
                        .any(crate::distributed::packed::Segment::inline),
                }
                && pool.limit_bytes() >= PREFETCH_MIN_POOL_BYTES
                && total_chunks >= PREFETCH_MIN_CHUNKS;
            let chunks = match &source {
                ChunkSource::Store { segments } => {
                    committed_chunks_for_store(spec, worker_id, segments)
                }
                ChunkSource::Worker { .. } => committed_chunks_rotated(spec, worker_id),
            };
            let stream: Arc<dyn crate::engine::ExchangeBatchStream> = Arc::new(CommittedStream {
                inner: Arc::new(CommittedInner {
                    peers,
                    route: (*exchange_id, worker_id),
                    pool: pool.clone(),
                    job: job_id,
                    source,
                    cancelled: cancelled_arc.clone(),
                    cursor: Arc::new(Mutex::new(CommittedCursor::new(chunks))),
                    cv: Default::default(),
                    enable_prefetch,
                    prefetch_stopped: AtomicBool::new(false),
                }),
                prefetch_handles: Mutex::default(),
            });
            return Ok(Some(TtffExchangeStream::wrap(
                stream,
                stage_ttff_ns.as_ref(),
            )));
        }
        inbox.profile_consumer(job_id, *exchange_id, worker_id);
        let stream = inbox
            .open_stream(job_id, *exchange_id, bucket_filter, shared, pool.clone())
            .map_err(|e| ExecError::new(e.code, e.message))?;
        Ok(Some(TtffExchangeStream::wrap(
            stream,
            stage_ttff_ns.as_ref(),
        )))
    }))
}

pub(super) fn virtual_bucket_assignment_for_stage(
    incoming_exchanges: &[IncomingExchangeSpec],
) -> Option<(usize, Arc<Vec<u16>>)> {
    incoming_exchanges
        .iter()
        .find(|spec| !spec.is_broadcast && spec.total_buckets > 0)
        .map(|spec| {
            (
                usize::from(spec.total_buckets),
                Arc::new(spec.assigned_buckets.clone()),
            )
        })
}

#[derive(Debug, Clone)]
pub(super) struct CompletedExchange {
    pub(super) retain_next: bool,
    pub(super) replayable: bool,
    /// The location of the committed runs, independent of the consumer's configuration.
    pub(super) object_store: bool,
    pub(super) committed: Vec<crate::distributed::protocol::ChunkRun>,
    pub(super) is_single: bool,
    pub(super) is_broadcast: bool,
    pub(super) is_hash: bool,
    pub(super) num_buckets: u16,
    pub(super) total_rows: u64,
    pub(super) total_bytes: u64,
    pub(super) per_bucket_rows: Vec<u64>,
    pub(super) per_bucket_bytes: Vec<u64>,
    pub(super) bucket_owners: Vec<u16>,
    pub(super) broadcast_buckets: Vec<u16>,
}

impl CompletedExchange {
    /// Actual destination volume determines whether later producers can also
    /// dispense with replay. The already completed inbox remains consumable.
    pub(super) fn check_direct_volume(
        &mut self,
        estimate: (u64, u64),
        workers: usize,
        budget: u64,
    ) {
        let (rows, bytes) = estimate;
        let count = workers.max(1);
        let mut loads = vec![(0u64, 0u64); count];
        for ((&r, &b), &owner) in self
            .per_bucket_rows
            .iter()
            .zip(&self.per_bucket_bytes)
            .zip(&self.bucket_owners)
        {
            let load = &mut loads[usize::from(owner)];
            load.0 = load.0.saturating_add(r);
            load.1 = load.1.saturating_add(b);
        }
        let rows = rows.max(1).saturating_mul(4);
        let bytes = bytes.max(1).saturating_mul(4);
        self.replayable = false;
        self.retain_next = self.total_bytes > budget
            || self.total_rows >= rows
            || self.total_bytes >= bytes
            || loads.iter().any(|&(r, b)| {
                r >= rows.div_ceil(count as u64).max(65_536)
                    || b >= bytes.div_ceil(count as u64).max(16 << 20)
            });
    }

    pub(super) fn from_stage_result(
        part: &Partitioning,
        out: &OutgoingExchange,
        stats: &[BucketStat],
    ) -> Self {
        let num_buckets = out.num_buckets.max(1);
        let mut per_bucket_rows = vec![0u64; usize::from(num_buckets)];
        let mut per_bucket_bytes = vec![0u64; usize::from(num_buckets)];
        let mut total_rows = 0u64;
        let mut total_bytes = 0u64;
        for st in stats {
            let idx = usize::from(st.bucket_id);
            if idx < per_bucket_rows.len() {
                per_bucket_rows[idx] = per_bucket_rows[idx].saturating_add(st.rows);
                per_bucket_bytes[idx] = per_bucket_bytes[idx].saturating_add(st.bytes);
            }
            total_rows = total_rows.saturating_add(st.rows);
            total_bytes = total_bytes.saturating_add(st.bytes);
        }
        let mut committed: Vec<_> = stats.iter().filter_map(|s| s.output).collect();
        committed.sort_by_key(|run| (run.bucket, run.fragment));
        let is_single = matches!(part, Partitioning::Single);
        let is_broadcast = matches!(part, Partitioning::Broadcast);
        let is_hash = matches!(part, Partitioning::Hash(_, _));
        let broadcast_buckets = if is_broadcast { vec![0] } else { Vec::new() };
        Self {
            retain_next: false,
            object_store: out.object_store.is_some(),
            replayable: !out.stream_overlap && stats.iter().all(|st| st.output.is_some()),
            committed,
            is_single,
            is_broadcast,
            is_hash,
            num_buckets,
            total_rows,
            total_bytes,
            per_bucket_rows,
            per_bucket_bytes,
            bucket_owners: out.bucket_owners.clone(),
            broadcast_buckets,
        }
    }
}

pub(super) struct StageExchanges<'a> {
    pub(super) coordinator_pool: Arc<MemoryPool>,
    pub(super) filter_state: Mutex<MemoryReservation>,
    pub(super) static_progress: Mutex<HashMap<String, [u64; 5]>>,
    pub(super) catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    pub(super) next_exchange: AtomicU64,
    pub(super) next_stage: AtomicU64,
    pub(super) task_origin: fastant::Instant,
    pub(super) task_tails: Option<Mutex<crate::metrics::tails::TaskTails>>,
    pub(super) task_details: bool,
    pub(super) single: Mutex<HashSet<u64>>,
    pub(super) replicated: Mutex<HashSet<u64>>,
    pub(super) single_reader_outputs: Mutex<HashSet<u64>>,
    pub(super) failure: Mutex<Option<DistributedError>>,
    pub(super) cancelled: Arc<AtomicBool>,
    pub(super) parent_cancelled: Option<&'a AtomicBool>,
    pub(super) peak_memory_bytes: AtomicU64,
    pub(super) final_stage_ns: AtomicU64,
    pub(super) result_collect_ns: AtomicU64,
    pub(super) stage_telemetry: Mutex<Vec<StageExecutionSummary>>,
    pub(super) exchange_profiles: Mutex<HashMap<u64, ExecutionProfileNode>>,
    pub(super) completed_exchanges: Mutex<HashMap<u64, CompletedExchange>>,
    pub(super) aqe: Mutex<crate::metrics::AqeCounters>,
}

impl<'a> StageExchanges<'a> {
    #[cfg(test)]
    pub(super) fn new(
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
        limit: Option<usize>,
    ) -> Self {
        Self::with_workers(catalog, limit, 1)
    }

    pub(super) fn with_workers(
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
        limit: Option<usize>,
        workers: usize,
    ) -> Self {
        let coordinator_pool = MemoryPool::new(limit.unwrap_or(usize::MAX));
        // Optional scan filters share a bounded fraction of the coordinator budget.
        // Scale headroom with worker width so transient per-worker RPC responses do
        // not force filter word counts to halve as clusters widen.
        let max_filter_bytes =
            crate::distributed::protocol::KeyRange::MAX_WORDS * std::mem::size_of::<u64>();
        let desired = max_filter_bytes
            .saturating_mul(workers.max(1).saturating_mul(2).saturating_add(4))
            .saturating_mul(2)
            .max(32 << 20);
        let filter_pool = coordinator_pool.child((coordinator_pool.limit_bytes() / 4).min(desired));
        Self {
            filter_state: Mutex::new(MemoryReservation::new(
                Some(filter_pool),
                "Exchange filters",
            )),
            coordinator_pool,
            catalog,
            static_progress: Mutex::default(),
            next_exchange: 1.into(),
            next_stage: 1.into(),
            task_origin: fastant::Instant::now(),
            task_tails: shuffle::enabled().then(Mutex::default),
            task_details: goose_ir::GlobalContext::current()
                .env_var("GOOSE_PROFILE_TASK_DETAILS")
                .as_deref()
                == Some("1"),
            single: Mutex::default(),
            replicated: Mutex::default(),
            single_reader_outputs: Mutex::default(),
            failure: Mutex::default(),
            cancelled: Arc::new(AtomicBool::new(false)),
            parent_cancelled: None,
            peak_memory_bytes: AtomicU64::new(0),
            final_stage_ns: AtomicU64::new(0),
            result_collect_ns: AtomicU64::new(0),
            stage_telemetry: Mutex::default(),
            exchange_profiles: Mutex::default(),
            completed_exchanges: Mutex::default(),
            aqe: Mutex::default(),
        }
    }

    pub(super) fn check_aborted(&self) -> Result<(), DistributedError> {
        if self
            .parent_cancelled
            .is_some_and(|f| f.load(Ordering::Acquire))
        {
            return Err(DistributedError::cancelled("Job cancelled"));
        }
        if let Some(e) = self.failure.lock().as_ref() {
            return Err(e.clone());
        }
        Ok(())
    }

    pub(super) fn record_stage_peak(&self, stage_peak: u64) {
        self.peak_memory_bytes
            .fetch_max(stage_peak, Ordering::Relaxed);
    }

    pub(super) fn record_stage_summary(&self, summary: StageExecutionSummary) {
        self.stage_telemetry.lock().push(summary);
    }

    pub(super) fn record_exchange_profile(&self, exchange_id: u64, profile: ExecutionProfileNode) {
        self.exchange_profiles.lock().insert(exchange_id, profile);
    }

    pub(super) fn retain_after_input(&self, plan: &PhysicalPlan, budget: u64) -> bool {
        let completed = self.completed_exchanges.lock();
        let mut retain = false;
        plan.visit(&mut |node| {
            if let PhysicalPlan::ExchangeSource {
                exchange_id,
                schema,
                estimated_base_rows,
                ..
            } = node
            {
                let width = schema.nominal_row_bytes().max(1) as u64;
                retain |= completed.get(exchange_id).is_some_and(|edge| {
                    edge.retain_next
                        || edge.total_bytes.max(edge.total_rows.saturating_mul(width)) > budget
                        || estimated_base_rows.is_some_and(|rows| {
                            let limit = rows.max(1).saturating_mul(4);
                            edge.total_rows >= limit
                                || edge.total_bytes >= limit.saturating_mul(width)
                        })
                });
            }
        });
        retain
    }

    pub(super) fn record_completed_exchange(&self, exchange_id: u64, info: CompletedExchange) {
        self.completed_exchanges.lock().insert(exchange_id, info);
    }

    pub(super) fn source(&self, id: u64, input: &PhysicalPlan) -> PhysicalPlan {
        PhysicalPlan::ExchangeSource {
            exchange_id: id,
            schema: input.schema(),
            has_filter_or_reduction: crate::planner::cardinality::plan_has_filter_or_reduction(
                input,
            ),
            estimated_base_rows: crate::planner::cardinality::plan_base_rows(input, self.catalog),
        }
    }

    pub(super) fn resolve(
        &self,
        plan: &mut PhysicalPlan,
        workers: usize,
        layouts: &super::stage_layout::Layouts,
        run: &(impl Fn(&PhysicalPlan, u64, Partitioning) -> Result<(), DistributedError> + Sync),
    ) -> Result<(), DistributedError> {
        super::stage_dag::StageDag::resolve(plan, workers, self, layouts, run)
    }

    pub(super) fn record_failure(&self, error: DistributedError) -> DistributedError {
        self.record_first_failure(error).0
    }

    /// Records `error` unless an earlier failure is already recorded. Returns the recorded
    /// failure and whether this call recorded it, so exactly one caller cancels the workers.
    pub(super) fn record_first_failure(&self, error: DistributedError) -> (DistributedError, bool) {
        let mut failure = self.failure.lock();
        let first = failure.is_none();
        let recorded = failure.get_or_insert(error).clone();
        drop(failure);
        self.cancelled.store(true, Ordering::Release);
        (recorded, first)
    }
}

pub(super) fn read_exchange<K: std::hash::Hash + Eq>(
    inbox: &mut HashMap<K, Vec<RowVector>>,
    key: K,
    exchange_id: u64,
) -> Vec<RowVector> {
    if exchange_id & SHARED_EXCHANGE != 0 {
        inbox.get(&key).cloned().unwrap_or_default()
    } else {
        inbox.remove(&key).unwrap_or_default()
    }
}
