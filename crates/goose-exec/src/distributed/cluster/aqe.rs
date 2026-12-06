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

use super::exchange_stream::CompletedExchange;
use super::FragmentSources;
use super::StageInputPlan;
use super::TcpExecEnv;
use super::SHARED_EXCHANGE;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::SkewChunkSlice;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::push_chunk_blocking;
use crate::distributed::transport::send_rpc_typed;
use crate::distributed::DistributedError;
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
    let only_source = |mut p: &PhysicalPlan| loop {
        match p {
            PhysicalPlan::ExchangeSource { exchange_id, .. } => break Some(*exchange_id),
            PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } => p = input,
            _ => break None,
        }
    };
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
    if !is_hot.iter().any(|hot| *hot) {
        return None;
    }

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
        for (bucket, bytes) in chunks {
            push_chunk_blocking(
                &env.worker_addrs[dst],
                env.job_id,
                eid,
                bucket,
                &bytes,
                Some(&env.stages.cancelled),
            )
            .map_err(|e| (*e).clone())?;
        }
        Ok(())
    })?;
    Ok(())
}

fn try_plan_bucket_coalescing(
    source_eids: &[u64],
    env: &TcpExecEnv<'_>,
) -> Result<Option<StageInputPlan>, DistributedError> {
    let mut hash_eids = Vec::new();
    let mut bcast_eids = Vec::new();
    let mut num_buckets: Option<u16> = None;
    {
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
    }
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
    if env.shuffle_spec.is_none() && w_eff == env.worker_addrs.len() {
        return Ok(None);
    }

    let mut order: Vec<usize> = (0..m).collect();
    order.sort_by_key(|&b| (Reverse(bucket_work[b]), b));
    let mut loads = vec![0u128; w_eff];
    let mut buckets_for_worker = vec![Vec::<u16>::new(); w_eff];
    let mut new_owners = vec![0u16; m];
    for b in order {
        let w = (0..w_eff).min_by_key(|&idx| (loads[idx], idx)).unwrap_or(0);
        loads[w] = loads[w].saturating_add(bucket_work[b]);
        buckets_for_worker[w].push(b as u16);
        new_owners[b] = w as u16;
    }
    for list in &mut buckets_for_worker {
        list.sort_unstable();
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
    env: &TcpExecEnv<'_>,
) -> Result<StageInputPlan, DistributedError> {
    let mut plan = assign_stage_inputs(stage_plan, keep_worker_ring, force_single_sink, env)?;
    let completed = env.stages.completed_exchanges.lock();
    for spec in plan.per_worker_specs.iter_mut().flatten() {
        if let Some(exchange) = completed.get(&spec.exchange_id).filter(|e| e.replayable) {
            spec.producer_addrs = env.worker_addrs.to_vec();
            spec.committed
                .extend(exchange.committed.iter().filter(|run| {
                    spec.assigned_buckets.contains(&run.bucket)
                        || spec.skew_slices.iter().any(|s| s.bucket_id == run.bucket)
                }));
        }
    }
    Ok(plan)
}

fn assign_stage_inputs(
    stage_plan: &PhysicalPlan,
    keep_worker_ring: bool,
    force_single_sink: bool,
    env: &TcpExecEnv<'_>,
) -> Result<StageInputPlan, DistributedError> {
    let sources = FragmentSources::inspect(stage_plan, env.stages);
    let source_eids = sources.exchanges;
    if force_single_sink || sources.single {
        let guard = env.stages.completed_exchanges.lock();
        return Ok(build_default_stage_inputs(&source_eids, 1, &guard));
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
