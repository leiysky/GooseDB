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

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::HashMap;

use super::FragmentSources;
use super::SHARED_EXCHANGE;
use super::StageInputPlan;
use super::TcpExecEnv;
use super::exchange_stream::CompletedExchange;
use crate::distributed::DistributedError;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::SkewChunkSlice;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::push_chunk_blocking;
use crate::distributed::transport::restore_exchange_chunks;
use crate::distributed::transport::send_rpc_typed;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

fn find_skew_split_join(
    plan: &PhysicalPlan,
) -> Option<(&PhysicalPlan, &PhysicalPlan, goose_ir::JoinType)> {
    match plan {
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::Expand { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::TopN { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Sink { input, .. } => find_skew_split_join(input),
        PhysicalPlan::HashAgg {
            input,
            mode: HashAggMode::Partial | HashAggMode::RollupPartial(_),
            ..
        } => find_skew_split_join(input),
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            ..
        } if matches!(
            join_type,
            goose_ir::JoinType::Inner
                | goose_ir::JoinType::Left
                | goose_ir::JoinType::LeftSemi
                | goose_ir::JoinType::LeftAnti
        ) =>
        {
            Some((left.as_ref(), right.as_ref(), *join_type))
        }
        _ => None,
    }
}

/// The exchange that supplies every row of a join input, through row-preserving or
/// row-removing operators only.
fn only_source(mut plan: &PhysicalPlan) -> Option<u64> {
    loop {
        match plan {
            PhysicalPlan::ExchangeSource { exchange_id, .. } => return Some(*exchange_id),
            PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } => {
                plan = input
            }
            _ => return None,
        }
    }
}

/// The exchange that supplies every row of a join input without post-exchange filtering.
fn unfiltered_only_source(mut plan: &PhysicalPlan) -> Option<u64> {
    loop {
        match plan {
            PhysicalPlan::ExchangeSource { exchange_id, .. } => return Some(*exchange_id),
            PhysicalPlan::Project { input, .. } => plan = input,
            _ => return None,
        }
    }
}

/// Whether a hash join reads two committed, co-partitioned hash exchanges whose observed
/// right (build) bytes reach the configured multiple of the left (probe) bytes.
fn build_swap_wanted(
    join: &PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
    config: &crate::ExecutionConfig,
) -> bool {
    let PhysicalPlan::HashJoin { left, right, .. } = join else {
        return false;
    };
    let (Some(probe_eid), Some(build_eid)) = (only_source(left), unfiltered_only_source(right))
    else {
        return false;
    };
    if probe_eid == build_eid {
        return false;
    }
    let (Some(probe), Some(build)) = (completed.get(&probe_eid), completed.get(&build_eid)) else {
        return false;
    };
    probe.is_hash
        && build.is_hash
        && probe.num_buckets == build.num_buckets
        && build.total_bytes >= config.aqe_swap_build_min_bytes
        && build.total_bytes
            >= probe
                .total_bytes
                .saturating_mul(config.aqe_swap_build_ratio)
}

#[stacksafe::stacksafe]
fn swap_build_sides(
    node: &mut PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
    config: &crate::ExecutionConfig,
) -> u64 {
    if build_swap_wanted(node, completed, config)
        && let Some(swapped) = crate::planner::swap_build_side(node)
    {
        *node = swapped;
        return 1;
    }
    let mut swaps = 0;
    node.for_each_child_mut(|child| swaps += swap_build_sides(child, completed, config));
    swaps
}

/// Reverses each hash join of a stage whose inputs were both committed by earlier stages
/// and whose observed build is much larger than its probe. The decision reads only
/// existing exchange statistics, so it never adds or delays a stage boundary.
pub(super) fn swap_committed_build_sides(
    stage_plan: &PhysicalPlan,
    env: &TcpExecEnv<'_>,
) -> Option<PhysicalPlan> {
    if !env.config.aqe_enabled || env.config.aqe_swap_build_ratio == 0 {
        return None;
    }
    let completed = env.stages.completed_exchanges.lock();
    let mut wanted = false;
    stage_plan.visit(&mut |node| wanted |= build_swap_wanted(node, &completed, env.config));
    if !wanted {
        return None;
    }
    let mut plan = stage_plan.clone();
    let swaps = swap_build_sides(&mut plan, &completed, env.config);
    drop(completed);
    if swaps == 0 {
        return None;
    }
    env.stages.aqe.lock().build_swaps += swaps;
    Some(plan)
}

impl IncomingExchangeSpec {
    /// Bucket ownership is set by the stage planner. Fragment replay attaches
    /// committed runs and producer addresses at the dispatch boundary.
    pub(super) fn assigned(
        exchange_id: u64,
        total_buckets: u16,
        is_broadcast: bool,
        assigned_buckets: Vec<u16>,
    ) -> Self {
        Self {
            exchange_id,
            total_buckets,
            is_broadcast,
            assigned_buckets,
            skew_slices: Vec::new(),
            committed: Vec::new(),
            producer_addrs: Vec::new(),
        }
    }
}

fn build_default_stage_inputs(
    source_eids: &[u64],
    active_workers: usize,
    completed: &HashMap<u64, CompletedExchange>,
) -> StageInputPlan {
    let mut per_worker_specs = vec![Vec::new(); active_workers];
    for &eid in source_eids {
        let Some(ce) = completed.get(&eid) else {
            continue;
        };
        for (w, worker_specs) in per_worker_specs.iter_mut().enumerate() {
            let (total, buckets) = if ce.is_broadcast {
                (1, ce.broadcast_buckets.clone())
            } else if ce.is_single {
                (1, if w == 0 { vec![0] } else { Vec::new() })
            } else {
                (
                    ce.num_buckets,
                    (0..ce.num_buckets)
                        .filter(|b| usize::from(*b) % active_workers == w)
                        .collect(),
                )
            };
            worker_specs.push(IncomingExchangeSpec::assigned(
                eid,
                total,
                ce.is_broadcast,
                buckets,
            ));
        }
    }
    StageInputPlan {
        reserved_stage: None,
        active_workers,
        per_worker_specs,
    }
}

fn try_plan_skew_split(
    stage_plan: &PhysicalPlan,
    source_eids: &[u64],
    env: &TcpExecEnv<'_>,
    completed: &HashMap<u64, CompletedExchange>,
) -> Option<StageInputPlan> {
    if source_eids.len() != 2 {
        return None;
    }
    let (left, right, _) = find_skew_split_join(stage_plan)?;
    let probe_eid = only_source(left)?;
    let build_eid = only_source(right)?;
    if probe_eid == build_eid {
        return None;
    }
    let ce_probe = completed.get(&probe_eid)?;
    let ce_build = completed.get(&build_eid)?;
    if !ce_probe.is_hash || !ce_build.is_hash || ce_probe.num_buckets != ce_build.num_buckets {
        return None;
    }
    if !ce_probe.replayable || !ce_build.replayable {
        return None;
    }
    let direct = env.shuffle_spec.is_none();
    let m = usize::from(ce_probe.num_buckets);
    let n = env.worker_addrs.len();
    if m == 0 || n <= 1 {
        return None;
    }

    let mut nonzero: Vec<u64> = ce_probe
        .per_bucket_bytes
        .iter()
        .copied()
        .filter(|&b| b > 0)
        .collect();
    if nonzero.is_empty() {
        return None;
    }
    nonzero.sort_unstable();
    let median = nonzero[nonzero.len() / 2];
    let replica_budget = env.replication_budget();
    let minimum = env.config.aqe_skew_bucket_min_bytes.min(replica_budget);
    let factor_limit = env.config.aqe_skew_factor.saturating_mul(median.max(1));
    let mut hot_buckets: Vec<u16> = (0..m)
        .filter(|&b| {
            let bytes = ce_probe.per_bucket_bytes[b];
            bytes >= minimum && bytes > factor_limit
        })
        .map(|b| b as u16)
        .collect();
    if hot_buckets.is_empty() {
        return None;
    }
    hot_buckets.sort_by_key(|&b| Reverse(ce_probe.per_bucket_bytes[usize::from(b)]));

    let target = replica_budget.max(1);
    let mut is_hot = vec![false; m];
    let mut worker_load = vec![0u64; n];
    let mut probe_assigned = vec![Vec::<u16>::new(); n];
    let mut probe_slices = vec![Vec::<SkewChunkSlice>::new(); n];
    let mut probe_runs = vec![Vec::new(); n];
    let mut build_assigned = vec![Vec::<u16>::new(); n];
    let mut replicated = 0u64;

    for b in hot_buckets {
        let bytes = ce_probe.per_bucket_bytes[usize::from(b)];
        let build_bytes = ce_build.per_bucket_bytes[usize::from(b)];
        let mut k = bytes.div_ceil(target).clamp(2, n as u64) as usize;
        let mut runs = Vec::new();
        if direct {
            runs.extend(ce_probe.committed.iter().filter(|r| r.bucket == b).copied());
            k = k.min(runs.len());
            // Whole producer runs retain their identity across replay and rechunking.
            runs.sort_unstable_by_key(|r| Reverse(r.count));
        }
        // Both transports read the entire build bucket on every additional worker.
        let extra = build_bytes.saturating_mul(k.saturating_sub(1) as u64);
        if k < 2 || extra > replica_budget.saturating_sub(replicated) || extra >= bytes {
            continue;
        }
        replicated += extra;
        is_hot[usize::from(b)] = true;
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&w| (worker_load[w], w));
        let share = bytes.div_ceil(k as u64);
        for (j, &w) in order.iter().take(k).enumerate() {
            if !direct {
                probe_slices[w].push(SkewChunkSlice {
                    bucket_id: b,
                    chunk_offset: j as u16,
                    chunk_stride: k as u16,
                });
            }
            build_assigned[w].push(b);
            worker_load[w] = worker_load[w]
                .saturating_add(share)
                .saturating_add(build_bytes);
        }
        for (idx, run) in runs.into_iter().enumerate() {
            probe_runs[order[idx % k]].push(run);
        }
    }
    let hot = is_hot.iter().filter(|hot| **hot).count() as u64;
    if hot == 0 {
        return None;
    }
    let mut counters = env.stages.aqe.lock();
    counters.skew_splits += 1;
    counters.skew_hot_buckets += hot;
    drop(counters);

    let mut non_hot: Vec<usize> = (0..m).filter(|&b| !is_hot[b]).collect();
    non_hot.sort_by_key(|&b| {
        (
            Reverse(ce_probe.per_bucket_bytes[b].saturating_add(ce_build.per_bucket_bytes[b])),
            b,
        )
    });
    for b in non_hot {
        let w = (0..n)
            .min_by_key(|&idx| (worker_load[idx], idx))
            .unwrap_or(0);
        let load = ce_probe.per_bucket_bytes[b].saturating_add(ce_build.per_bucket_bytes[b]);
        worker_load[w] = worker_load[w].saturating_add(load);
        probe_assigned[w].push(b as u16);
        build_assigned[w].push(b as u16);
    }

    let mut per_worker_specs = Vec::with_capacity(n);
    for w in 0..n {
        probe_assigned[w].sort_unstable();
        build_assigned[w].sort_unstable();
        let mut probe = IncomingExchangeSpec::assigned(
            probe_eid,
            ce_probe.num_buckets,
            false,
            std::mem::take(&mut probe_assigned[w]),
        );
        probe.skew_slices = std::mem::take(&mut probe_slices[w]);
        probe.committed = std::mem::take(&mut probe_runs[w]);
        let build = IncomingExchangeSpec::assigned(
            build_eid,
            ce_build.num_buckets,
            false,
            std::mem::take(&mut build_assigned[w]),
        );
        per_worker_specs.push(vec![probe, build]);
    }
    Some(StageInputPlan {
        reserved_stage: None,
        active_workers: n,
        per_worker_specs,
    })
}

fn drain_exchange_chunks(
    source_workers: &[usize],
    eid: u64,
    env: &TcpExecEnv<'_>,
) -> Result<Vec<(u16, Vec<u8>)>, DistributedError> {
    let pieces = env.run_tasks(source_workers, |&w| {
        let addr = &env.worker_addrs[w];
        let request = WireMessage::TakeExchangeChunks {
            job_id: env.job_id,
            exchange_id: eid,
        };
        match send_rpc_typed(addr, &request).map_err(|e| (*e).clone())? {
            WireMessage::ExchangeChunks { chunks } => Ok(chunks),
            other => Err(DistributedError::transport(format!(
                "Unexpected TakeExchangeChunks response: {other:?}"
            ))),
        }
    })?;
    Ok(pieces.into_iter().flatten().collect())
}

fn redistribute_inbox_buckets(
    eid: u64,
    old_owners: &[u16],
    new_owners: &[u16],
    env: &TcpExecEnv<'_>,
) -> Result<(), DistributedError> {
    if old_owners.len() != new_owners.len() {
        return Err(DistributedError::internal(
            "Bucket owner length mismatch during AQE bucket coalescing",
        ));
    }
    let mut workers_to_drain: Vec<usize> = old_owners
        .iter()
        .enumerate()
        .filter_map(|(b, &old_w)| (new_owners[b] != old_w).then_some(usize::from(old_w)))
        .collect();
    workers_to_drain.sort_unstable();
    workers_to_drain.dedup();
    if workers_to_drain.is_empty() {
        return Ok(());
    }
    let drained_chunks = drain_exchange_chunks(&workers_to_drain, eid, env)?;

    let mut per_dest: BTreeMap<usize, Vec<(u16, Vec<u8>)>> = BTreeMap::new();
    for (bid, bytes) in drained_chunks {
        let dst = *new_owners.get(usize::from(bid)).ok_or_else(|| {
            DistributedError::data_corruption("Drained chunk bucket_id out of bounds")
        })?;
        per_dest
            .entry(usize::from(dst))
            .or_default()
            .push((bid, bytes));
    }
    env.run_tasks(per_dest, |(dst, chunks)| {
        restore_exchange_chunks(
            &env.worker_addrs[dst],
            env.job_id,
            eid,
            chunks,
            &env.stages.cancelled,
        )
        .map_err(|e| (*e).clone())
    })?;
    Ok(())
}

// A mixed consumer can read adjacent ranges from packed objects without
// moving TCP data only if every hash input supports replay by bucket.
fn prefer_stored_ranges<'a>(inputs: impl IntoIterator<Item = &'a CompletedExchange>) -> bool {
    let mut stored = false;
    for input in inputs {
        if !input.replayable {
            return false;
        }
        stored |= input.object_store;
    }
    stored
}

fn try_plan_bucket_coalescing(
    source_eids: &[u64],
    env: &TcpExecEnv<'_>,
) -> Result<Option<StageInputPlan>, DistributedError> {
    let mut hash_eids = Vec::new();
    let mut bcast_eids = Vec::new();
    let mut num_buckets: Option<u16> = None;
    let prefer_contiguous = {
        let guard = env.stages.completed_exchanges.lock();
        for &eid in source_eids {
            let Some(ce) = guard.get(&eid) else {
                return Ok(None);
            };
            if ce.is_broadcast {
                bcast_eids.push(eid);
            } else if ce.is_hash {
                match num_buckets {
                    None => num_buckets = Some(ce.num_buckets),
                    Some(prev) if prev != ce.num_buckets => return Ok(None),
                    Some(_) => {}
                }
                hash_eids.push(eid);
            } else {
                return Ok(None);
            }
        }
        prefer_stored_ranges(hash_eids.iter().map(|eid| &guard[eid]))
    };
    let Some(m_u16) = num_buckets else {
        return Ok(None);
    };
    let m = usize::from(m_u16);
    if m == 0 || env.worker_addrs.len() <= 1 {
        return Ok(None);
    }

    // Keep room for the operator's build state, output and spill/codec buffers.
    let byte_target = env
        .config
        .aqe_target_stage_bytes_per_worker
        .min(env.memory_limit_bytes.map_or(u64::MAX, |n| n / 4))
        .max(1);
    let row_target = env.config.morsel_size.max(1) as u64;
    let mut buckets = vec![(0u64, 0u64); m];
    let mut pushed_bytes = 0u64;
    {
        let guard = env.stages.completed_exchanges.lock();
        for &eid in &hash_eids {
            let ce = &guard[&eid];
            for ((bytes, rows), (&b, &r)) in buckets
                .iter_mut()
                .zip(ce.per_bucket_bytes.iter().zip(&ce.per_bucket_rows))
            {
                *bytes = bytes.saturating_add(b);
                *rows = rows.saturating_add(r);
            }
            if env.shuffle_spec.is_none() && !ce.replayable {
                // Reassigning a pushed inbox may drain and repush all its chunks.
                pushed_bytes = pushed_bytes.saturating_add(ce.total_bytes);
            }
        }
    }
    // A narrow or dictionary-encoded bucket can still have many rows to hash.
    // Normalize row work to the byte target so both dimensions guide placement.
    let bucket_work: Vec<u128> = buckets
        .into_iter()
        .map(|(bytes, rows)| {
            u128::from(bytes)
                .max(u128::from(rows) * u128::from(byte_target) / u128::from(row_target))
        })
        .collect();
    let total_work = bucket_work
        .iter()
        .copied()
        .fold(u128::from(pushed_bytes), u128::saturating_add);
    let w_eff = total_work
        .div_ceil(u128::from(byte_target))
        .clamp(1, env.worker_addrs.len() as u128) as usize;
    if !prefer_contiguous && w_eff == env.worker_addrs.len() {
        return Ok(None);
    }

    let (buckets_for_worker, new_owners) =
        assign_buckets_to_workers(&bucket_work, w_eff, prefer_contiguous);
    if w_eff < env.worker_addrs.len() {
        let mut counters = env.stages.aqe.lock();
        counters.bucket_coalesces += 1;
        counters.coalesced_workers_released += (env.worker_addrs.len() - w_eff) as u64;
    }

    if env.shuffle_spec.is_none() {
        let to_move: Vec<(u64, Vec<u16>)> = {
            let guard = env.stages.completed_exchanges.lock();
            hash_eids
                .iter()
                .filter_map(|&eid| {
                    let ce = &guard[&eid];
                    (!ce.replayable && ce.bucket_owners != new_owners)
                        .then(|| (eid, ce.bucket_owners.clone()))
                })
                .collect()
        };
        for (eid, old_owners) in to_move {
            redistribute_inbox_buckets(eid, &old_owners, &new_owners, env)?;
            if let Some(ce) = env.stages.completed_exchanges.lock().get_mut(&eid) {
                ce.bucket_owners = new_owners.clone();
            }
        }
    }

    let mut per_worker_specs = vec![Vec::new(); w_eff];
    let bcast_specs: Vec<IncomingExchangeSpec> = {
        let guard = env.stages.completed_exchanges.lock();
        bcast_eids
            .iter()
            .map(|&eid| {
                IncomingExchangeSpec::assigned(eid, 1, true, guard[&eid].broadcast_buckets.clone())
            })
            .collect()
    };
    for (w, worker_specs) in per_worker_specs.iter_mut().enumerate() {
        for &eid in &hash_eids {
            worker_specs.push(IncomingExchangeSpec::assigned(
                eid,
                m_u16,
                false,
                buckets_for_worker[w].clone(),
            ));
        }
        worker_specs.extend(bcast_specs.iter().cloned());
    }
    Ok(Some(StageInputPlan {
        reserved_stage: None,
        active_workers: w_eff,
        per_worker_specs,
    }))
}

pub(super) fn plan_stage_inputs(
    stage_plan: &PhysicalPlan,
    keep_worker_ring: bool,
    force_single_sink: bool,
    broadcast_output: bool,
    env: &TcpExecEnv<'_>,
) -> Result<StageInputPlan, DistributedError> {
    let mut plan = assign_stage_inputs(
        stage_plan,
        keep_worker_ring,
        force_single_sink,
        broadcast_output,
        env,
    )?;
    attach_committed_runs(
        &mut plan.per_worker_specs,
        &env.stages.completed_exchanges.lock(),
        env.worker_addrs,
    );
    Ok(plan)
}

/// Gives each spec of a replayable exchange the committed runs of its assigned
/// and skew-split buckets, in commit order. A dense bucket mask makes this
/// linear in specs times runs, including broadcast specs that own every bucket.
fn attach_committed_runs(
    per_worker_specs: &mut [Vec<IncomingExchangeSpec>],
    completed: &HashMap<u64, CompletedExchange>,
    producer_addrs: &[String],
) {
    let mut wanted = Vec::new();
    for spec in per_worker_specs.iter_mut().flatten() {
        let Some(exchange) = completed.get(&spec.exchange_id).filter(|e| e.replayable) else {
            continue;
        };
        spec.producer_addrs = producer_addrs.to_vec();
        wanted.clear();
        let buckets = spec.assigned_buckets.iter().copied();
        for bucket in buckets.chain(spec.skew_slices.iter().map(|s| s.bucket_id)) {
            let bucket = usize::from(bucket);
            if bucket >= wanted.len() {
                wanted.resize(bucket + 1, false);
            }
            wanted[bucket] = true;
        }
        spec.committed.extend(
            exchange
                .committed
                .iter()
                .filter(|run| wanted.get(usize::from(run.bucket)) == Some(&true)),
        );
    }
}

/// Upper bound on total estimated resident scan input bytes for collapsing a leaf stage
/// onto a single worker instead of fanning out to the full cluster.
const SMALL_LEAF_STAGE_MAX_BYTES: u64 = 16 * 1024 * 1024;
/// Upper bound on total resident row-count upper bound for single-worker leaf collapse.
const SMALL_LEAF_STAGE_MAX_ROWS: u64 = 256_000;

fn scan_leaf_input_bytes(
    spec: &goose_ir::TableScanSpec,
    source: &dyn goose_vector::TableSource,
) -> Option<u64> {
    let effective_proj = spec.projection.as_ref().map(|cols| {
        if spec.filters.is_empty() {
            return cols.clone();
        }
        let mut refs = std::collections::HashSet::new();
        for f in &spec.filters {
            f.referenced_columns(&mut refs);
        }
        let mut combined = cols.clone();
        combined.extend(refs.iter().filter_map(|name| spec.schema.index_of(name)));
        combined.sort_unstable();
        combined.dedup();
        combined
    });
    source
        .estimated_scan_input_bytes(effective_proj.as_deref(), &spec.filters)
        .or_else(|| source.estimated_size_bytes())
}

/// Returns `true` when a leaf stage only scans small resident-known inputs (e.g., dimension
/// tables, `VALUES`, `EmptyRelation`) and has no sharded exchange inputs or row-multiplying
/// operators, so fanning out across all workers would only waste RPCs and broadcast edges.
fn should_collapse_small_leaf_stage(
    stage_plan: &PhysicalPlan,
    source_eids: &[u64],
    worker_count: usize,
    byte_cap: u64,
    catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
    completed: &HashMap<u64, CompletedExchange>,
) -> bool {
    if worker_count <= 1 || byte_cap == 0 || source_eids.iter().any(|id| id & SHARED_EXCHANGE != 0)
    {
        return false;
    }
    let byte_cap = SMALL_LEAF_STAGE_MAX_BYTES.min(byte_cap);
    let mut total_bytes = 0u64;
    let mut total_rows = 0u64;
    for &eid in source_eids {
        let Some(ce) = completed.get(&eid) else {
            return false;
        };
        if !ce.is_broadcast && !ce.is_single {
            return false;
        }
        total_bytes = total_bytes.saturating_add(ce.total_bytes);
        total_rows = total_rows.saturating_add(ce.total_rows);
    }
    if total_bytes > byte_cap || total_rows > SMALL_LEAF_STAGE_MAX_ROWS {
        return false;
    }
    let mut eligible = true;
    stage_plan.visit(&mut |node| {
        if !eligible {
            return;
        }
        match node {
            PhysicalPlan::Sink { .. }
            | PhysicalPlan::Unnest { .. }
            | PhysicalPlan::Expand { .. } => {
                eligible = false;
            }
            PhysicalPlan::HashJoin { join_type, on, .. }
                if matches!(join_type, goose_ir::JoinType::Cross) || on.is_empty() =>
            {
                eligible = false;
            }
            PhysicalPlan::Scan { spec } => {
                let Some(source) = catalog.get(&spec.table_name) else {
                    eligible = false;
                    return;
                };
                let Some(rows) = source.row_count_upper_bound() else {
                    eligible = false;
                    return;
                };
                let Some(bytes) = scan_leaf_input_bytes(spec, source.as_ref()) else {
                    eligible = false;
                    return;
                };
                total_bytes = total_bytes.saturating_add(bytes);
                total_rows = total_rows.saturating_add(rows);
            }
            PhysicalPlan::Values { schema, rows } => {
                let n = rows.len() as u64;
                total_rows = total_rows.saturating_add(n);
                total_bytes =
                    total_bytes.saturating_add(n.saturating_mul(schema.nominal_row_bytes() as u64));
            }
            _ => {}
        }
    });
    eligible && total_bytes <= byte_cap && total_rows <= SMALL_LEAF_STAGE_MAX_ROWS
}

fn assign_stage_inputs(
    stage_plan: &PhysicalPlan,
    keep_worker_ring: bool,
    force_single_sink: bool,
    broadcast_output: bool,
    env: &TcpExecEnv<'_>,
) -> Result<StageInputPlan, DistributedError> {
    let sources = FragmentSources::inspect(stage_plan, env.stages);
    let source_eids = sources.exchanges;
    if force_single_sink || sources.single {
        let guard = env.stages.completed_exchanges.lock();
        return Ok(build_default_stage_inputs(&source_eids, 1, &guard));
    }
    if env.config.aqe_enabled
        && broadcast_output
        && sources.has_leaf
        && !keep_worker_ring
        && env.worker_addrs.len() > 1
    {
        let guard = env.stages.completed_exchanges.lock();
        if should_collapse_small_leaf_stage(
            stage_plan,
            &source_eids,
            env.worker_addrs.len(),
            env.config.aqe_target_stage_bytes_per_worker,
            env.stages.catalog,
            &guard,
        ) {
            env.stages.aqe.lock().small_leaf_collapses += 1;
            return Ok(build_default_stage_inputs(&source_eids, 1, &guard));
        }
    }
    if env.config.aqe_enabled
        && !sources.has_leaf
        && !keep_worker_ring
        && !source_eids.is_empty()
        && !source_eids.iter().any(|id| id & SHARED_EXCHANGE != 0)
    {
        {
            let guard = env.stages.completed_exchanges.lock();
            if let Some(skew) = try_plan_skew_split(stage_plan, &source_eids, env, &guard) {
                return Ok(skew);
            }
        }
        if let Some(coalesced) = try_plan_bucket_coalescing(&source_eids, env)? {
            return Ok(coalesced);
        }
    }

    let guard = env.stages.completed_exchanges.lock();
    Ok(build_default_stage_inputs(
        &source_eids,
        env.worker_addrs.len(),
        &guard,
    ))
}

pub(super) fn promote_exchange_to_broadcast(
    eid: u64,
    env: &TcpExecEnv<'_>,
) -> Result<(), DistributedError> {
    if env
        .stages
        .completed_exchanges
        .lock()
        .get(&eid)
        .is_some_and(|ce| ce.replayable)
    {
        let mut guard = env.stages.completed_exchanges.lock();
        if let Some(ce) = guard.get_mut(&eid) {
            ce.is_broadcast = true;
            ce.is_hash = false;
            ce.broadcast_buckets = (0..ce.num_buckets)
                .filter(|&b| {
                    let idx = usize::from(b);
                    ce.per_bucket_rows.get(idx).copied().unwrap_or(0) > 0
                        || ce.per_bucket_bytes.get(idx).copied().unwrap_or(0) > 0
                })
                .collect();
        }
        return Ok(());
    }

    let mut source_workers: Vec<usize> = {
        let guard = env.stages.completed_exchanges.lock();
        let Some(ce) = guard.get(&eid) else {
            return Ok(());
        };
        ce.bucket_owners.iter().map(|&w| usize::from(w)).collect()
    };
    source_workers.sort_unstable();
    source_workers.dedup();

    let drained_chunks: Vec<Vec<u8>> = drain_exchange_chunks(&source_workers, eid, env)?
        .into_iter()
        .map(|(_, bytes)| bytes)
        .collect();

    if !drained_chunks.is_empty() {
        env.run_tasks(env.worker_addrs, |addr| {
            for bytes in &drained_chunks {
                push_chunk_blocking(addr, env.job_id, eid, 0, bytes, Some(&env.stages.cancelled))
                    .map_err(|e| (*e).clone())?;
            }
            Ok(())
        })?;
    }

    if let Some(ce) = env.stages.completed_exchanges.lock().get_mut(&eid) {
        ce.is_broadcast = true;
        ce.is_hash = false;
        ce.num_buckets = 1;
        ce.bucket_owners = vec![0];
        ce.broadcast_buckets = if drained_chunks.is_empty() {
            Vec::new()
        } else {
            vec![0]
        };
    }
    Ok(())
}

/// Assigns `bucket_work.len()` virtual buckets across `w_eff` workers.
///
/// For object-store shuffles (`prefer_contiguous = true`), keeps contiguous bucket ranges
/// aligned with `OutgoingExchange::for_targets` so each consumer's frames stay adjacent inside
/// packed segments for range coalescing, falling back to LPT bin-packing whenever contiguous
/// blocks would exceed 1.15x the LPT max worker load.
fn assign_buckets_to_workers(
    bucket_work: &[u128],
    w_eff: usize,
    prefer_contiguous: bool,
) -> (Vec<Vec<u16>>, Vec<u16>) {
    let m = bucket_work.len();
    let mut order: Vec<usize> = (0..m).collect();
    order.sort_by_key(|&b| (Reverse(bucket_work[b]), b));
    let mut lpt_loads = vec![0u128; w_eff];
    let mut lpt_buckets = vec![Vec::<u16>::new(); w_eff];
    let mut lpt_owners = vec![0u16; m];
    for b in order {
        let w = (0..w_eff)
            .min_by_key(|&idx| (lpt_loads[idx], idx))
            .unwrap_or(0);
        lpt_loads[w] = lpt_loads[w].saturating_add(bucket_work[b]);
        lpt_buckets[w].push(b as u16);
        lpt_owners[b] = w as u16;
    }
    for list in &mut lpt_buckets {
        list.sort_unstable();
    }
    if prefer_contiguous && w_eff > 1 && m > w_eff {
        let lpt_max = lpt_loads.into_iter().max().unwrap_or(0);
        let mut contig_loads = vec![0u128; w_eff];
        let mut contig_buckets = vec![Vec::<u16>::new(); w_eff];
        let mut contig_owners = vec![0u16; m];
        for (b, &work) in bucket_work.iter().enumerate() {
            let w = (b * w_eff) / m;
            contig_loads[w] = contig_loads[w].saturating_add(work);
            contig_buckets[w].push(b as u16);
            contig_owners[b] = w as u16;
        }
        let contig_max = contig_loads.into_iter().max().unwrap_or(0);
        if contig_max.saturating_mul(100) <= lpt_max.saturating_mul(115) {
            return (contig_buckets, contig_owners);
        }
    }
    (lpt_buckets, lpt_owners)
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Arc;
    use std::sync::Mutex;

    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::Partitioning;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_vector::IoError;
    use goose_vector::IoMorsel;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::ScanPlanStats;
    use goose_vector::TableSource;
    use goose_vector::Vector;

    use super::*;
    use crate::config::DispatchEvent;
    use crate::config::DispatchObserver;
    use crate::config::ExecutionConfig;
    use crate::distributed::cluster::coordinator::Coordinator;
    use crate::distributed::cluster::worker::WorkerNode;
    use crate::planner::BuildSide;

    struct StubSource {
        name: String,
        schema: Schema,
        rows: Option<u64>,
        size_bytes: Option<u64>,
        col_bytes: Vec<u64>,
    }

    impl TableSource for StubSource {
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn name(&self) -> &str {
            &self.name
        }
        fn schema(&self) -> &Schema {
            &self.schema
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.size_bytes
        }
        fn estimated_scan_input_bytes(
            &self,
            projection: Option<&[usize]>,
            _filters: &[Expr],
        ) -> Option<u64> {
            if self.col_bytes.is_empty() {
                return None;
            }
            let sum: u64 = match projection {
                Some(cols) => cols
                    .iter()
                    .filter_map(|&idx| self.col_bytes.get(idx).copied())
                    .sum(),
                None => self.col_bytes.iter().copied().sum(),
            };
            Some(sum)
        }
        fn row_count_upper_bound(&self) -> Option<u64> {
            self.rows
        }
        fn plan_morsels(
            &self,
            _projection: Option<&[usize]>,
            _filters: &[Expr],
            _morsel_size: usize,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            Ok((Vec::new(), ScanPlanStats::default()))
        }
        fn read_morsel(
            &self,
            _morsel: &IoMorsel,
            _batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            Ok(vec![RowVector::empty(Arc::new(self.schema.clone()))])
        }
    }

    fn test_schema() -> Schema {
        Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Utf8, false),
        ])
    }

    fn scan_plan(table: &str, projection: Option<Vec<usize>>, filters: Vec<Expr>) -> PhysicalPlan {
        PhysicalPlan::Scan {
            spec: TableScanSpec {
                table_name: table.to_owned(),
                schema: test_schema(),
                projection,
                filters,
                limit: None,
                key_sets: Vec::new(),
            },
        }
    }

    fn stub_exchange(
        is_broadcast: bool,
        is_single: bool,
        rows: u64,
        bytes: u64,
    ) -> CompletedExchange {
        CompletedExchange {
            retain_next: false,
            object_store: false,
            replayable: false,
            committed: Vec::new(),
            is_single,
            is_broadcast,
            is_hash: !is_broadcast && !is_single,
            num_buckets: 8,
            total_rows: rows,
            total_bytes: bytes,
            per_bucket_rows: Vec::new(),
            per_bucket_bytes: Vec::new(),
            bucket_owners: Vec::new(),
            broadcast_buckets: vec![0],
        }
    }

    #[test]
    fn small_leaf_stage_collapses_within_resident_limits_and_respects_all_guards() {
        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "dim_small".into(),
            Arc::new(StubSource {
                name: "dim_small".into(),
                schema: test_schema(),
                rows: Some(73_049),
                size_bytes: Some(2 * 1024 * 1024),
                col_bytes: vec![1024 * 1024, 1024 * 1024],
            }),
        );
        catalog.insert(
            "dim_many_rows".into(),
            Arc::new(StubSource {
                name: "dim_many_rows".into(),
                schema: test_schema(),
                rows: Some(SMALL_LEAF_STAGE_MAX_ROWS + 1),
                size_bytes: Some(1024 * 1024),
                col_bytes: vec![512 * 1024, 512 * 1024],
            }),
        );
        catalog.insert(
            "dim_wide_filter_col".into(),
            Arc::new(StubSource {
                name: "dim_wide_filter_col".into(),
                schema: test_schema(),
                rows: Some(100_000),
                size_bytes: Some(25 * 1024 * 1024),
                col_bytes: vec![1024 * 1024, 24 * 1024 * 1024],
            }),
        );
        catalog.insert(
            "dim_unknown".into(),
            Arc::new(StubSource {
                name: "dim_unknown".into(),
                schema: test_schema(),
                rows: None,
                size_bytes: Some(1024),
                col_bytes: vec![512, 512],
            }),
        );

        let mut completed = HashMap::new();
        completed.insert(10, stub_exchange(true, false, 1_000, 64 * 1024));
        completed.insert(11, stub_exchange(true, false, 10_000, 20 * 1024 * 1024));
        completed.insert(12, stub_exchange(false, false, 1_000, 64 * 1024));

        let cap = 64 * 1024 * 1024;
        let small = scan_plan("dim_small", Some(vec![0]), vec![]);
        assert!(should_collapse_small_leaf_stage(
            &small,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
        assert!(!should_collapse_small_leaf_stage(
            &small,
            &[],
            1,
            cap,
            &catalog,
            &completed
        ));
        // Respects smaller AQE per-worker byte cap.
        assert!(!should_collapse_small_leaf_stage(
            &small,
            &[],
            8,
            512 * 1024,
            &catalog,
            &completed
        ));

        // Values and EmptyRelation collapse cleanly.
        let values = PhysicalPlan::Values {
            schema: test_schema(),
            rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Utf8("a".into())]],
        };
        assert!(should_collapse_small_leaf_stage(
            &values,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
        let empty = PhysicalPlan::EmptyRelation {
            produce_one_row: true,
            schema: test_schema(),
        };
        assert!(should_collapse_small_leaf_stage(
            &empty,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));

        // Row upper bound, filter-referenced column bytes, and unknown metadata keep full width.
        let many_rows = scan_plan("dim_many_rows", Some(vec![0]), vec![]);
        assert!(!should_collapse_small_leaf_stage(
            &many_rows,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
        let wide_proj_only = scan_plan("dim_wide_filter_col", Some(vec![0]), vec![]);
        assert!(should_collapse_small_leaf_stage(
            &wide_proj_only,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
        let wide_with_filter = scan_plan(
            "dim_wide_filter_col",
            Some(vec![0]),
            vec![col("v").eq(lit("x"))],
        );
        assert!(!should_collapse_small_leaf_stage(
            &wide_with_filter,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
        let unknown = scan_plan("dim_unknown", Some(vec![0]), vec![]);
        assert!(!should_collapse_small_leaf_stage(
            &unknown,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));

        // Broadcast exchange within budget collapses; oversized broadcast or sharded exchange does
        // not.
        assert!(should_collapse_small_leaf_stage(
            &small,
            &[10],
            8,
            cap,
            &catalog,
            &completed
        ));
        assert!(!should_collapse_small_leaf_stage(
            &small,
            &[11],
            8,
            cap,
            &catalog,
            &completed
        ));
        assert!(!should_collapse_small_leaf_stage(
            &small,
            &[12],
            8,
            cap,
            &catalog,
            &completed
        ));
        assert!(!should_collapse_small_leaf_stage(
            &small,
            &[SHARED_EXCHANGE | 10],
            8,
            cap,
            &catalog,
            &completed
        ));

        // Cross join, Unnest, and Expand keep full width.
        let cross = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(small.clone()),
            right: Box::new(small.clone()),
            join_type: JoinType::Cross,
            on: vec![],
            null_equals_null: vec![],
            filter: None,
            schema: test_schema(),
            output_projection: None,
        };
        assert!(!should_collapse_small_leaf_stage(
            &cross,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
        let expand = PhysicalPlan::Expand {
            input: Box::new(small.clone()),
            projections: vec![
                vec![col("k")],
                vec![lit(ScalarValue::Null(DataType::Int64))],
            ],
            schema: Schema::new(vec![Field::new("k", DataType::Int64, true)]),
        };
        assert!(!should_collapse_small_leaf_stage(
            &expand,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
    }

    #[test]
    fn small_dimension_leaf_dispatches_one_fragment_while_large_fact_fans_out() {
        static DISPATCHED: Mutex<Vec<(u64, u64, usize)>> = Mutex::new(Vec::new());
        fn record(job: u64, _exec: u64, event: DispatchEvent<'_>) {
            if let DispatchEvent::Fragment { stage, shard, .. } = event {
                DISPATCHED.lock().unwrap().push((job, stage, shard));
            }
        }

        let dim_schema = Arc::new(Schema::new(vec![Field::new("dk", DataType::Int64, false)]));
        let fact_schema = Arc::new(Schema::new(vec![
            Field::new("fk", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]));
        let dim_batch = RowVector::new(
            dim_schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..16i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let fact_rows = (SMALL_LEAF_STAGE_MAX_ROWS as usize) + 1_024;
        let fact_batch = RowVector::new(
            fact_schema.clone(),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(0..fact_rows as i64)
                            .map(|i| ScalarValue::Int64(i % 32))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                ),
                Arc::new(Vector::new_constant(ScalarValue::Int64(1), fact_rows)),
            ],
        )
        .unwrap();

        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "dim".into(),
            Arc::new(MemoryTableSource::new(
                "dim",
                dim_schema.as_ref().clone(),
                vec![dim_batch],
            )),
        );
        catalog.insert(
            "fact".into(),
            Arc::new(MemoryTableSource::new(
                "fact",
                fact_schema.as_ref().clone(),
                vec![fact_batch],
            )),
        );

        let mut cfg = ExecutionConfig::default().with_num_drivers(1);
        cfg.aqe_enabled = true;
        let workers: Vec<_> = (0..4)
            .map(|_| WorkerNode::start("127.0.0.1:0", cfg.clone()).unwrap())
            .collect();
        let addrs: Vec<String> = workers.iter().map(WorkerNode::addr).collect();

        let join_schema = Schema::new(vec![
            Field::new("fk", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
            Field::new("dk", DataType::Int64, false),
        ]);
        let dim_scan = PhysicalPlan::Scan {
            spec: TableScanSpec {
                table_name: "dim".into(),
                schema: dim_schema.as_ref().clone(),
                projection: None,
                filters: vec![],
                limit: None,
                key_sets: Vec::new(),
            },
        };
        let fact_scan = PhysicalPlan::Scan {
            spec: TableScanSpec {
                table_name: "fact".into(),
                schema: fact_schema.as_ref().clone(),
                projection: None,
                filters: vec![],
                limit: None,
                key_sets: Vec::new(),
            },
        };
        let plan = PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::HashJoin {
                build_side: BuildSide::Right,
                left: Box::new(fact_scan),
                right: Box::new(PhysicalPlan::Exchange {
                    input: Box::new(dim_scan.clone()),
                    partitioning: Partitioning::Broadcast,
                }),
                join_type: JoinType::Inner,
                on: vec![(col("fk"), col("dk"))],
                null_equals_null: vec![],
                filter: None,
                schema: join_schema,
                output_projection: None,
            }),
            partitioning: Partitioning::Single,
        };

        let job_tag = 77_001u64;
        DISPATCHED.lock().unwrap().retain(|&(j, _, _)| j != job_tag);
        cfg.dispatch_observer = Some(DispatchObserver {
            job: job_tag,
            emit: record,
        });
        cfg.execution_mode = crate::config::ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        };
        let (batches, _profile) = Coordinator::default()
            .execute_plan(&plan, &cfg, &catalog)
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
        assert_eq!(total_rows, fact_rows / 2);

        let mut per_stage: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
        for &(j, stage, shard) in DISPATCHED.lock().unwrap().iter() {
            if j == job_tag {
                per_stage.entry(stage).or_default().push(shard);
            }
        }
        let widths: Vec<usize> = per_stage.values().map(Vec::len).collect();
        // Stage 1: small dim leaf collapses to 1 worker; Stage 2: large fact probe fans out to 4;
        // Stage 3: Single root gather runs on 1 worker.
        assert!(
            widths.contains(&4),
            "expected large fact stage to fan out to 4 workers, got stage widths {widths:?}"
        );
        assert!(
            widths.iter().filter(|&&w| w == 1).count() >= 2,
            "expected small dim leaf and root gather to run on 1 worker, got stage widths {widths:?}"
        );

        // Non-broadcast small leaf stages (e.g. a single-stage distributed scan feeding Single)
        // must keep full cluster fanout instead of collapsing to worker 0.
        let small_gather_plan = PhysicalPlan::Exchange {
            input: Box::new(dim_scan),
            partitioning: Partitioning::Single,
        };
        let gather_job_tag = 77_002u64;
        DISPATCHED
            .lock()
            .unwrap()
            .retain(|&(j, _, _)| j != gather_job_tag);
        cfg.dispatch_observer = Some(DispatchObserver {
            job: gather_job_tag,
            emit: record,
        });
        let (gather_batches, _) = Coordinator::default()
            .execute_plan(&small_gather_plan, &cfg, &catalog)
            .unwrap();
        let gather_rows: usize = gather_batches.iter().map(|b| b.num_rows).sum();
        assert_eq!(gather_rows, 16);
        let mut gather_stages: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
        for &(j, stage, shard) in DISPATCHED.lock().unwrap().iter() {
            if j == gather_job_tag {
                gather_stages.entry(stage).or_default().push(shard);
            }
        }
        let gather_widths: Vec<usize> = gather_stages.values().map(Vec::len).collect();
        assert!(
            gather_widths.contains(&4),
            "expected non-broadcast small leaf stage to keep 4-worker fanout, got {gather_widths:?}"
        );
    }

    fn hash_input(rows: Vec<Vec<ScalarValue>>) -> PhysicalPlan {
        PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Values {
                schema: Schema::new(vec![
                    Field::new("k", DataType::Int64, true),
                    Field::new("id", DataType::Int64, false),
                ]),
                rows,
            }),
            partitioning: Partitioning::Hash(vec![col("k")], 4),
        }
    }

    #[test]
    fn build_swap_requires_two_committed_hash_inputs_and_the_configured_ratio() {
        let mut cfg = ExecutionConfig {
            aqe_swap_build_ratio: 3,
            aqe_swap_build_min_bytes: 1_000,
            ..ExecutionConfig::default()
        };
        let source = |exchange_id| PhysicalPlan::ExchangeSource {
            has_filter_or_reduction: false,
            estimated_base_rows: None,
            exchange_id,
            schema: test_schema(),
        };
        let join = |left, right| PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(PhysicalPlan::Filter {
                input: Box::new(source(left)),
                predicate: col("k").eq(lit(1i64)),
            }),
            right: Box::new(PhysicalPlan::Project {
                input: Box::new(source(right)),
                exprs: vec![col("k"), col("v")],
                schema: test_schema(),
            }),
            join_type: JoinType::Inner,
            on: vec![(col("k"), col("k"))],
            null_equals_null: vec![false],
            filter: None,
            schema: test_schema().merge(&test_schema()),
            output_projection: None,
        };
        let filtered_build = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(source(1)),
            right: Box::new(PhysicalPlan::Filter {
                input: Box::new(source(2)),
                predicate: col("k").eq(lit(1i64)),
            }),
            join_type: JoinType::Inner,
            on: vec![(col("k"), col("k"))],
            null_equals_null: vec![false],
            filter: None,
            schema: test_schema().merge(&test_schema()),
            output_projection: None,
        };
        let completed = HashMap::from([
            (1, stub_exchange(false, false, 10, 1_000)),
            (2, stub_exchange(false, false, 30, 3_000)),
            (3, stub_exchange(false, false, 29, 2_999)),
            (4, stub_exchange(true, false, 30, 3_000)),
            (5, stub_exchange(false, false, 1, 300)),
            (6, stub_exchange(false, false, 1, 900)),
        ]);
        assert!(build_swap_wanted(&join(1, 2), &completed, &cfg));
        // A post-exchange filter on the build side invalidates its pre-filter exchange size;
        // self-joins on the same exchange, below-ratio, replicated, uncommitted, and tiny builds
        // stay.
        assert!(!build_swap_wanted(&filtered_build, &completed, &cfg));
        assert!(!build_swap_wanted(&join(2, 2), &completed, &cfg));
        assert!(!build_swap_wanted(&join(1, 3), &completed, &cfg));
        assert!(!build_swap_wanted(&join(1, 4), &completed, &cfg));
        assert!(!build_swap_wanted(&join(1, 7), &completed, &cfg));
        assert!(!build_swap_wanted(&join(5, 6), &completed, &cfg));
        cfg.aqe_swap_build_min_bytes = 0;
        assert!(build_swap_wanted(&join(5, 6), &completed, &cfg));
    }

    /// Runs one co-partitioned join with the swap off and on, and checks that the swapped
    /// stage returns identical rows, NULL padding and positional schema.
    #[test]
    fn build_swap_over_committed_inputs_preserves_rows_nulls_and_column_order() {
        let base = ExecutionConfig::default().with_num_drivers(2);
        let workers: Vec<_> = (0..4)
            .map(|_| WorkerNode::start("127.0.0.1:0", base.clone()).unwrap())
            .collect();
        let mut cfg = base.with_execution_mode(crate::ExecutionMode::DistributedTcp {
            worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
        });
        // Keep both inputs hash partitioned so the join stage reads two committed exchanges.
        cfg.aqe_broadcast_join_threshold_bytes = 0;
        cfg.aqe_swap_build_min_bytes = 0;
        let key = |k: i64| {
            if k % 17 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(k)
            }
        };
        let probe: Vec<_> = (0..64)
            .map(|i| vec![key(i), ScalarValue::Int64(1_000 + i)])
            .collect();
        let build: Vec<_> = (0..1_280)
            .map(|i| vec![key(i % 48), ScalarValue::Int64(i)])
            .collect();
        let pair = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("id", DataType::Int64, false),
        ]);
        let cases = [
            (JoinType::Inner, None),
            (JoinType::Inner, Some((vec![1], vec![1, 0]))),
            (JoinType::Left, None),
            (JoinType::Left, Some((vec![1], vec![1]))),
            (JoinType::LeftSemi, None),
            (JoinType::LeftSemi, Some((vec![1], vec![]))),
        ];
        for (join_type, projection) in cases {
            let padded = |f: &Field| {
                let mut f = f.clone();
                f.nullable |= join_type == JoinType::Left;
                f
            };
            let schema = match &projection {
                Some((l, r)) => Schema::new(
                    l.iter()
                        .map(|&i| pair.field(i).clone())
                        .chain(r.iter().map(|&i| padded(pair.field(i))))
                        .collect(),
                ),
                None if join_type == JoinType::LeftSemi => pair.clone(),
                None => Schema::new(
                    pair.fields
                        .iter()
                        .cloned()
                        .chain(pair.fields.iter().map(padded))
                        .collect(),
                ),
            };
            let plan = PhysicalPlan::Exchange {
                input: Box::new(PhysicalPlan::HashJoin {
                    build_side: BuildSide::Right,
                    left: Box::new(hash_input(probe.clone())),
                    right: Box::new(hash_input(build.clone())),
                    join_type,
                    on: vec![(col("k"), col("k"))],
                    null_equals_null: vec![false],
                    filter: None,
                    schema,
                    output_projection: projection.clone(),
                }),
                partitioning: Partitioning::Single,
            };
            let mut arms = Vec::new();
            for ratio in [0, 3] {
                cfg.aqe_swap_build_ratio = ratio;
                let (batches, profile) =
                    Coordinator::execute(&plan, &cfg, &HashMap::new()).unwrap();
                let fields: Vec<_> = batches
                    .first()
                    .map(|b| b.schema.fields.iter().map(|f| f.nullable).collect())
                    .unwrap_or_default();
                let mut rows: Vec<_> = batches
                    .iter()
                    .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
                    .collect();
                rows.sort();
                assert_eq!(
                    profile.aqe.build_swaps,
                    u64::from(ratio > 0),
                    "{join_type:?} {projection:?}"
                );
                arms.push((fields, rows));
            }
            assert!(!arms[0].1.is_empty());
            assert_eq!(arms[0], arms[1], "{join_type:?} {projection:?}");
            if join_type == JoinType::Left && projection.is_none() {
                let padded = arms[1].1.iter().filter(|row| row[2].is_null()).count();
                // NULL keys and keys 48..64 without a build match.
                assert_eq!(padded, 4 + 16 - 1);
            }
        }
    }

    #[test]
    fn mixed_ranges_require_a_stored_input_and_no_pushed_inbox() {
        let mut tcp = stub_exchange(false, false, 100, 800);
        tcp.replayable = true;
        let mut stored = stub_exchange(false, false, 100, 800);
        stored.replayable = true;
        stored.object_store = true;
        assert!(!prefer_stored_ranges([&tcp]));
        assert!(prefer_stored_ranges([&stored]));
        assert!(prefer_stored_ranges([&tcp, &stored]));
        assert!(prefer_stored_ranges([&stored, &tcp]));
        tcp.replayable = false;
        assert!(!prefer_stored_ranges([&stored, &tcp]));
        assert!(!prefer_stored_ranges([&tcp, &stored]));
    }

    #[test]
    fn assign_buckets_preserves_contiguous_blocks_for_uniform_object_store_and_uses_lpt_on_skew() {
        // Uniform-ish 16 buckets across 4 workers -> contiguous [0..4], [4..8], [8..12], [12..16].
        let uniform = vec![
            100, 104, 98, 102, 99, 101, 103, 97, 100, 96, 105, 99, 102, 98, 101, 100,
        ];
        let (buckets, owners) = assign_buckets_to_workers(&uniform, 4, true);
        assert_eq!(
            buckets,
            vec![
                vec![0, 1, 2, 3],
                vec![4, 5, 6, 7],
                vec![8, 9, 10, 11],
                vec![12, 13, 14, 15],
            ]
        );
        assert_eq!(owners, vec![0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3]);

        // Heavily skewed buckets 0..4 (all hot) -> contiguous would overload worker 0 (4000 vs
        // 400), so LPT must spread buckets 0..4 across distinct workers.
        let mut skewed = vec![100u128; 16];
        for w in &mut skewed[0..4] {
            *w = 1000;
        }
        let (_, skewed_owners) = assign_buckets_to_workers(&skewed, 4, true);
        let mut hot_workers: Vec<u16> = skewed_owners[0..4].to_vec();
        hot_workers.sort_unstable();
        hot_workers.dedup();
        assert_eq!(hot_workers.len(), 4);
    }

    const SCALE_WORKERS: usize = 256;
    const SCALE_BUCKETS: u16 = 1024;
    const SCALE_FRAGMENTS: u32 = 4;

    fn completed_scale_exchange(is_broadcast: bool) -> CompletedExchange {
        let committed = (0..SCALE_FRAGMENTS)
            .flat_map(|fragment| {
                (0..SCALE_BUCKETS).map(move |bucket| crate::distributed::protocol::ChunkRun {
                    attempt: u64::from(fragment) + 1,
                    fragment,
                    bucket,
                    count: u64::from(bucket % 3) + 1,
                })
            })
            .collect();
        CompletedExchange {
            retain_next: false,
            object_store: false,
            replayable: true,
            committed,
            is_single: false,
            is_broadcast,
            is_hash: !is_broadcast,
            num_buckets: SCALE_BUCKETS,
            total_rows: 0,
            total_bytes: 0,
            per_bucket_rows: vec![0; usize::from(SCALE_BUCKETS)],
            per_bucket_bytes: vec![0; usize::from(SCALE_BUCKETS)],
            bucket_owners: (0..SCALE_BUCKETS)
                .map(|b| b % SCALE_WORKERS as u16)
                .collect(),
            broadcast_buckets: if is_broadcast {
                (0..SCALE_BUCKETS).collect()
            } else {
                Vec::new()
            },
        }
    }

    fn scale_addrs() -> Vec<String> {
        (0..SCALE_WORKERS).map(|w| format!("w{w}:7000")).collect()
    }

    #[test]
    fn hash_replay_routes_each_committed_run_to_its_bucket_owner_at_256_workers() {
        let exchanges = HashMap::from([(7, completed_scale_exchange(false))]);
        let mut plan = build_default_stage_inputs(&[7], SCALE_WORKERS, &exchanges);
        let addrs = scale_addrs();
        attach_committed_runs(&mut plan.per_worker_specs, &exchanges, &addrs);

        let mut seen = 0;
        for (w, specs) in plan.per_worker_specs.iter().enumerate() {
            let [spec] = specs.as_slice() else {
                panic!("one spec per worker");
            };
            assert_eq!(spec.producer_addrs, addrs);
            assert_eq!(
                spec.assigned_buckets.len(),
                usize::from(SCALE_BUCKETS) / SCALE_WORKERS
            );
            assert_eq!(
                spec.committed.len(),
                spec.assigned_buckets.len() * SCALE_FRAGMENTS as usize
            );
            assert!(
                spec.committed
                    .iter()
                    .all(|run| usize::from(run.bucket) % SCALE_WORKERS == w)
            );
            // Commit order survives the filter.
            assert!(spec.committed.windows(2).all(
                |pair| (pair[0].fragment, pair[0].bucket) < (pair[1].fragment, pair[1].bucket)
            ));
            seen += spec.committed.len();
        }
        assert_eq!(seen, exchanges[&7].committed.len());
    }

    #[test]
    fn broadcast_replay_gives_every_worker_all_runs_at_256_workers() {
        let exchanges = HashMap::from([(9, completed_scale_exchange(true))]);
        let mut plan = build_default_stage_inputs(&[9], SCALE_WORKERS, &exchanges);
        attach_committed_runs(&mut plan.per_worker_specs, &exchanges, &scale_addrs());
        for specs in &plan.per_worker_specs {
            let [spec] = specs.as_slice() else {
                panic!("one spec per worker");
            };
            assert!(spec.is_broadcast);
            assert_eq!(spec.assigned_buckets.len(), usize::from(SCALE_BUCKETS));
            assert_eq!(spec.committed, exchanges[&9].committed);
        }
    }

    #[test]
    fn skew_slices_and_non_replayable_exchanges_select_runs_exactly() {
        let mut replay = completed_scale_exchange(false);
        replay
            .committed
            .push(crate::distributed::protocol::ChunkRun {
                attempt: 9,
                fragment: 9,
                bucket: crate::distributed::protocol::COMPLETION_BUCKET,
                count: 1,
            });
        let mut direct = completed_scale_exchange(false);
        direct.replayable = false;
        let exchanges = HashMap::from([(1, replay), (2, direct)]);
        let mut skewed = IncomingExchangeSpec::assigned(1, SCALE_BUCKETS, false, vec![3]);
        skewed.skew_slices.push(SkewChunkSlice {
            bucket_id: SCALE_BUCKETS - 1,
            chunk_offset: 0,
            chunk_stride: 2,
        });
        let mut specs = vec![vec![
            skewed,
            IncomingExchangeSpec::assigned(2, SCALE_BUCKETS, false, vec![3]),
        ]];
        attach_committed_runs(&mut specs, &exchanges, &scale_addrs());
        let buckets: Vec<u16> = specs[0][0].committed.iter().map(|r| r.bucket).collect();
        assert_eq!(
            buckets,
            [3, SCALE_BUCKETS - 1].repeat(SCALE_FRAGMENTS as usize)
        );
        assert!(specs[0][1].committed.is_empty());
        assert!(specs[0][1].producer_addrs.is_empty());
    }
}
