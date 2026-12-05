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

//! Distributed worker/coordinator runtime and adaptive exchange planning.

mod aqe;
#[cfg(test)]
mod cancellation_tests;
mod coordinator;
mod exchange_stream;
mod join_filter;
mod scan_credit;
mod stage_dag;
mod stage_join;
mod stage_recovery;
#[cfg(test)]
mod tests;
mod worker;

use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::BuildHasher;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::LazyLock;

pub use coordinator::Coordinator;
pub use coordinator::StageMembership;
use exchange_stream::StageExchanges;
use goose_ir::ErrorCode;
use goose_vector::MemoryTableSource;
use goose_vector::TableSource;
use goose_vector::WorkerStorageProvider;
use goose_vector::STAGE_SOURCE_KIND_IO;
use goose_vector::STAGE_SOURCE_KIND_MEMORY;
pub use worker::FragmentObserver;
pub use worker::WorkerNode;

use super::protocol::EncodedStageScan;
use super::protocol::IncomingExchangeSpec;
use super::protocol::ObjectStoreShuffleSpec;
use super::protocol::WireMessage;
use super::transport::send_rpc;
use super::transport::spawn_rpc;
use super::DistributedError;
use crate::config::ExecutionConfig;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::WorkerStageSample;
use crate::planner::PhysicalPlan;

// Shared CTE partitions live until the query finishes. Ordinary exchanges are consumed once.
pub(super) const SHARED_EXCHANGE: u64 = 1 << 63;

// Marked stages must consume the seat granted by this worker instance at prepare time.
const PREPARED_STAGE: u64 = 1 << 63;

static NEXT_DISTRIBUTED_ID: LazyLock<AtomicU64> =
    LazyLock::new(|| AtomicU64::new(RandomState::new().hash_one(0_u8)));

/// Allocates a unique distributed job identifier for coordinator-driven RPC tasks.
pub fn next_distributed_job_id() -> u64 {
    NEXT_DISTRIBUTED_ID.fetch_add(1, Ordering::Relaxed)
}

struct ActiveTaskGuard<'a>(&'a AtomicUsize);

impl<'a> ActiveTaskGuard<'a> {
    fn new(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}

impl Drop for ActiveTaskGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

#[derive(Clone, Copy)]
struct TcpExecEnv<'a> {
    direct_output: Option<u64>,
    output: Option<&'a crate::engine::RootOutput>,
    output_started: &'a AtomicBool,
    mark_live_query: &'a (dyn Fn() + Sync),
    roster: &'a stage_recovery::StageRoster<'a>,
    job_id: u64,
    worker_addrs: &'a [String],
    stages: &'a StageExchanges<'a>,
    config: &'a ExecutionConfig,
    credit_job: Option<&'a scan_credit::CreditJob>,
    shuffle_spec: Option<&'a ObjectStoreShuffleSpec>,
    shuffle_store: Option<&'a Arc<dyn goose_vector::ShuffleStore>>,
    memory_limit_bytes: Option<u64>,
}

impl TcpExecEnv<'_> {
    fn direct_exchange_budget(&self) -> u64 {
        // Bound a direct in-memory transfer even when all workers have ample inbox space.
        const MAX_DIRECT_EXCHANGE_BYTES: u64 = 256 << 20;
        self.config
            .aqe_target_stage_bytes_per_worker
            .saturating_mul(self.worker_addrs.len() as u64)
            .min((self.config.worker_inbox_limit_bytes / 4) as u64)
            .min(MAX_DIRECT_EXCHANGE_BYTES)
            .min(self.memory_limit_bytes.unwrap_or(u64::MAX) / 2)
    }

    // Repeated build buckets compete with the consumer hash table and its probe.
    fn replication_budget(&self) -> u64 {
        self.config
            .aqe_target_stage_bytes_per_worker
            .min(self.memory_limit_bytes.unwrap_or(u64::MAX) / 4)
    }
}

struct StageInputPlan {
    reserved_stage: Option<(u64, Arc<[u64]>)>,
    active_workers: usize,
    per_worker_specs: Vec<Vec<IncomingExchangeSpec>>,
}

/// A successful job drain can refresh admission pressure using the same worker reply.
pub trait WorkerActivityObserver: Send + Sync {
    fn observe(&self, addr: &str, instance: u64, sampled_after: fastant::Instant, active: usize);
}

fn broadcast_job_control(addrs: &[String], msg: &WireMessage) -> bool {
    broadcast_job_control_observed(addrs, msg, None, |_, _| {})
}

fn broadcast_job_control_observed(
    addrs: &[String],
    msg: &WireMessage,
    observer: Option<&dyn WorkerActivityObserver>,
    collect: impl Fn(&str, Option<&crate::metrics::shuffle::ShuffleProfile>) + Sync,
) -> bool {
    let collect = &collect;
    let all_acked = AtomicBool::new(true);
    let all_acked_ref = &all_acked;
    std::thread::scope(|scope| {
        for addr in addrs {
            spawn_rpc(scope, move || {
                let started = fastant::Instant::now();
                let reply = send_rpc(addr, msg);
                let mut edges = None;
                let activity = match &reply {
                    Ok(WireMessage::Pong {
                        instance_id,
                        active_tasks,
                        ..
                    }) => Some((*instance_id, *active_tasks)),
                    Ok(WireMessage::ShuffleProfile {
                        instance_id,
                        active_tasks,
                        edges: counters,
                    }) => {
                        edges = Some(counters);
                        Some((*instance_id, *active_tasks))
                    }
                    _ => None,
                };
                if let Some((instance, active)) =
                    activity.filter(|_| matches!(msg, WireMessage::ClearJob { .. }))
                {
                    if let Some(observer) = observer {
                        observer.observe(addr, instance, started, active as usize);
                    }
                } else if !matches!(reply, Ok(WireMessage::Ack)) {
                    all_acked_ref.store(false, Ordering::Relaxed);
                }
                collect(addr, edges);
            });
        }
    });
    all_acked.load(Ordering::Relaxed)
}

fn open_worker_spill_runtime(
    storage: Option<&Arc<dyn WorkerStorageProvider>>,
) -> Result<Option<Arc<dyn goose_vector::SpillRuntime>>, DistributedError> {
    storage
        .map(|s| s.open_spill_runtime())
        .transpose()
        .map_err(|e| DistributedError::from_io_value(&e))
        .map(Option::flatten)
}

fn open_worker_shuffle_store(
    storage: Option<&Arc<dyn WorkerStorageProvider>>,
    spec: &ObjectStoreShuffleSpec,
    cancelled: Arc<AtomicBool>,
) -> Result<Arc<dyn goose_vector::ShuffleStore>, DistributedError> {
    let storage = storage.ok_or_else(|| {
        DistributedError::internal(
            "ObjectStore shuffle requires a WorkerStorageProvider configured on worker",
        )
    })?;
    storage
        .open_query_shuffle_store(&spec.shuffle_uri, spec.credentials.clone(), Some(cancelled))
        .map_err(|e| DistributedError::from_io_value(&e))?
        .ok_or_else(|| {
            DistributedError::internal("Worker storage provider does not support ShuffleStore")
        })
}

fn encode_stage_scans_for_plan(
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Result<Vec<EncodedStageScan>, DistributedError> {
    let mut scan_occurrences: HashMap<&str, (usize, &[goose_ir::Expr])> = HashMap::new();
    plan.visit(&mut |node| {
        if let PhysicalPlan::Scan { spec } = node {
            scan_occurrences
                .entry(spec.table_name.as_str())
                .and_modify(|(count, _)| *count += 1)
                .or_insert((1, spec.filters.as_slice()));
        }
    });
    if scan_occurrences.is_empty() {
        return Ok(Vec::new());
    }
    // Sort table names deterministically so every worker in a stage receives byte-identical
    // stage scan descriptors.
    let mut names: Vec<&str> = scan_occurrences.keys().copied().collect();
    names.sort_unstable();
    let mut out = Vec::with_capacity(names.len());
    for table_name in names {
        let (count, single_filters) = scan_occurrences[table_name];
        let source = catalog.get(table_name).ok_or_else(|| {
            DistributedError::new(
                ErrorCode::TableNotFound,
                format!("Table '{table_name}' not found in coordinator catalog"),
            )
        })?;
        // Self-join / multi-scan safety: only pre-prune with a scan's filters when this table
        // appears once in the stage; when scanned multiple times in the same stage, ship the
        // unpruned file list so each scan operator applies its own predicate independently.
        let prune_filters: &[goose_ir::Expr] = if count == 1 { single_filters } else { &[] };
        let payload = source
            .encode_stage_source(prune_filters)
            .map_err(|e| DistributedError::from_io_value(&e))?
            .ok_or_else(|| {
                DistributedError::internal(format!(
                    "Table '{table_name}' cannot be serialized for catalog-free distributed stage execution"
                ))
            })?;
        let kind_tag = if source.as_any().is::<MemoryTableSource>() {
            STAGE_SOURCE_KIND_MEMORY
        } else {
            STAGE_SOURCE_KIND_IO
        };
        out.push(EncodedStageScan {
            table_name: table_name.to_owned(),
            schema: source.schema().clone(),
            kind_tag,
            payload,
            credentials: source.storage_credentials_wire(),
        });
    }
    Ok(out)
}

/// Sources consumed by one resolved worker fragment, in plan order.
#[derive(Default)]
struct FragmentSources {
    exchanges: Vec<u64>,
    has_leaf: bool,
    single: bool,
}

impl FragmentSources {
    fn inspect(plan: &PhysicalPlan, singles: &HashSet<u64>) -> Self {
        let mut sources = Self::default();
        sources.single = sources.collect(plan, singles);
        sources
    }

    #[stacksafe::stacksafe]
    fn collect(&mut self, plan: &PhysicalPlan, singles: &HashSet<u64>) -> bool {
        match plan {
            PhysicalPlan::OrderedProducer { .. } => true,
            PhysicalPlan::ExchangeSource { exchange_id, .. } => {
                if !self.exchanges.contains(exchange_id) {
                    self.exchanges.push(*exchange_id);
                }
                singles.contains(exchange_id)
            }
            PhysicalPlan::Scan { .. }
            | PhysicalPlan::Values { .. }
            | PhysicalPlan::EmptyRelation { .. } => {
                self.has_leaf = true;
                false
            }
            PhysicalPlan::Union { inputs, .. } | PhysicalPlan::SetOperation { inputs, .. } => {
                // Every independent input must already be single. Visit all of
                // them even if an earlier branch needs the whole worker ring.
                inputs.iter().fold(!inputs.is_empty(), |single, p| {
                    self.collect(p, singles) & single
                })
            }
            p => {
                let mut one = false;
                p.for_each_child(|child| one |= self.collect(child, singles));
                one && !matches!(
                    p,
                    PhysicalPlan::WithCtes { .. } | PhysicalPlan::Exchange { .. }
                )
            }
        }
    }
}

fn worker_stage_sample(
    worker_addr: String,
    wall_ms: f64,
    profile: &ExecutionProfileNode,
    peak_memory_bytes: u64,
) -> WorkerStageSample {
    WorkerStageSample {
        remote_memory: None,
        worker_addr,
        wall_ms,
        bytes_scanned: profile.sum_metric(|n| n.metrics.bytes_scanned),
        decoded_scan_bytes: profile.sum_scan_metric(|m| m.output_bytes),
        morsels_processed: profile.sum_metric(|n| n.metrics.morsels_processed),
        rows_out: profile.metrics.rows_out,
        peak_memory_bytes,
        spilled_bytes: profile.sum_metric(|n| n.metrics.spilled_bytes),
        spill_files: profile.sum_metric(|n| n.metrics.spill_files),
    }
}

fn merge_profile_trees(dst: &mut ExecutionProfileNode, src: &ExecutionProfileNode) {
    fn merge(
        dst: &mut ExecutionProfileNode,
        src: &ExecutionProfileNode,
        joins: &mut Vec<(u64, u64)>,
    ) {
        if dst.kind != src.kind {
            return;
        }
        dst.metrics.merge_from(&src.metrics);
        let local = &mut dst.rf_meta;
        let remote = &src.rf_meta;
        local.elided_exact_rf |= remote.elided_exact_rf;
        for producer in &remote.applied_producer_join_ids {
            if let Some((_, id)) = joins.iter().rev().find(|(remote, _)| remote == producer) {
                if !local.applied_producer_join_ids.contains(id) {
                    local.applied_producer_join_ids.push(*id);
                }
            }
        }
        let join = remote.join_id != 0 && local.join_id != 0;
        if join {
            joins.push((remote.join_id, local.join_id));
        }
        for (dc, sc) in dst.children.iter_mut().zip(&src.children) {
            merge(dc, sc, joins);
        }
        if join {
            joins.pop();
        }
    }
    merge(dst, src, &mut Vec::new());
}

fn merge_optional_profile(slot: &mut Option<ExecutionProfileNode>, next: ExecutionProfileNode) {
    match slot {
        None => *slot = Some(next),
        Some(mp) => merge_profile_trees(mp, &next),
    }
}
