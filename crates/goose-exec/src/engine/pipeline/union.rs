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

//! Budget-bounded parallel scheduling for unordered `UnionExec` branches.
//!
//! Sequential branch execution leaves cores idle whenever individual branches have
//! small dimension builds, few surviving morsels after pruning, or serial tails.
//! Running all branches unconditionally in parallel, however, multiplies peak memory
//! when multiple branches build large hash joins or high-cardinality aggregations.
//!
//! We bound incremental memory overhead:
//!   `delta_m(S) = sum_{i in S} M_i - max_{i in S} M_i <= extra_budget`
//! where `M_i` is the estimated working-memory footprint of branch `i` (`None` denotes
//! unknown/unbounded working memory and acts as the unique maximum in `S`). Combined
//! with live `MemoryPool` headroom checks before admitting each concurrent branch,
//! lightweight branches overlap freely (including alongside a single heavy branch)
//! on the shared `MorselThreadPool`, while multiple heavy branches never overlap.

use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::JoinType;
use goose_ir::Schema;
use parking_lot::Mutex;

use super::ExecutionContext;
use crate::error::ExecError;
use crate::metrics::ExecutionProfileNode;
use crate::planner::BuildSide;
use crate::planner::PhysicalPlan;
use crate::planner::cardinality;
use crate::pool::MorselThreadPool;

/// Maximum incremental working-memory overhead permitted for concurrently executing
/// non-largest `UnionExec` branches.
pub(super) const UNION_PARALLEL_EXTRA_BUDGET_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct BranchEstimate {
    pub(super) idx: usize,
    pub(super) est_rows: f64,
    pub(super) working_bytes: Option<u64>,
}

#[derive(Debug)]
pub(super) struct UnionSchedule {
    pub(super) extra_budget: u64,
    pub(super) max_concurrency: usize,
    pub(super) ordered: Vec<BranchEstimate>,
}

/// Computes the extra working-memory budget available for overlapping `UnionExec` branches.
pub(super) fn union_extra_budget(ctx: &ExecutionContext<'_>) -> u64 {
    match ctx.memory_pool.as_ref().filter(|pool| pool.is_bounded()) {
        Some(pool) => UNION_PARALLEL_EXTRA_BUDGET_BYTES.min((pool.limit_bytes() / 4) as u64),
        None => UNION_PARALLEL_EXTRA_BUDGET_BYTES,
    }
}

/// Computes `sum(active ∪ {candidate}) - max(active ∪ {candidate})`.
/// Returns `None` if more than one branch in the combined set has unknown (`None`) memory.
fn incremental_extra_bytes(active: &[Option<u64>], candidate: Option<u64>) -> Option<u64> {
    let mut unknowns = 0usize;
    let mut sum = 0u64;
    let mut max_known = 0u64;
    for b in active.iter().copied().chain(std::iter::once(candidate)) {
        match b {
            None => {
                unknowns += 1;
                if unknowns > 1 {
                    return None;
                }
            }
            Some(bytes) => {
                sum = sum.saturating_add(bytes);
                max_known = max_known.max(bytes);
            }
        }
    }
    if unknowns == 1 {
        // The unknown branch is treated as the largest element; every known branch
        // counts toward the incremental overhead.
        Some(sum)
    } else {
        Some(sum.saturating_sub(max_known))
    }
}

fn schedule_from_estimates(
    mut ordered: Vec<BranchEstimate>,
    drivers: usize,
    extra_budget: u64,
) -> Option<UnionSchedule> {
    if ordered.len() <= 1 || drivers <= 1 {
        return None;
    }

    // Longest-processing-time-first: start unknown/heavy/larger branches first so they
    // overlap with lighter branches instead of creating a straggler tail.
    ordered.sort_by(|a, b| {
        b.working_bytes
            .is_none()
            .cmp(&a.working_bytes.is_none())
            .then_with(|| {
                b.working_bytes
                    .unwrap_or(u64::MAX)
                    .cmp(&a.working_bytes.unwrap_or(u64::MAX))
            })
            .then_with(|| b.est_rows.total_cmp(&a.est_rows))
            .then_with(|| a.idx.cmp(&b.idx))
    });

    // Maximum concurrent branches whose incremental overhead `sum - max <= extra_budget`:
    // the largest branch (`ordered[0]`) is the anchor, and the remaining smallest known
    // branches are packed greedily into `extra_budget`.
    let mut non_anchor_known: Vec<u64> = ordered[1..]
        .iter()
        .filter_map(|b| b.working_bytes)
        .collect();
    non_anchor_known.sort_unstable();
    let mut extra_slots = 0usize;
    let mut sum = 0u64;
    for bytes in non_anchor_known {
        if sum.saturating_add(bytes) <= extra_budget {
            sum = sum.saturating_add(bytes);
            extra_slots += 1;
        } else {
            break;
        }
    }
    let max_concurrency = (1 + extra_slots).min(ordered.len()).min(drivers);
    if max_concurrency <= 1 {
        return None;
    }

    Some(UnionSchedule {
        extra_budget,
        max_concurrency,
        ordered,
    })
}

/// Plans a budget-bounded parallel schedule for `inputs`, returning `None` when
/// sequential execution is preferable (at most one branch can run at a time, or the
/// pool has only a single worker).
pub(super) fn plan_union_schedule(
    inputs: &[PhysicalPlan],
    drivers: usize,
    ctx: &ExecutionContext<'_>,
) -> Option<UnionSchedule> {
    if inputs.len() <= 1 || drivers <= 1 || MorselThreadPool::global().num_workers() <= 1 {
        return None;
    }
    let extra_budget = union_extra_budget(ctx);
    let estimates: Vec<BranchEstimate> = inputs
        .iter()
        .enumerate()
        .map(|(idx, plan)| {
            let (est_rows, working_bytes) = match estimate_branch(plan, drivers, ctx) {
                Some((rows, bytes)) => (rows, Some(bytes)),
                None => (f64::INFINITY, None),
            };
            BranchEstimate {
                idx,
                est_rows,
                working_bytes,
            }
        })
        .collect();
    schedule_from_estimates(estimates, drivers, extra_budget)
}

struct SchedulerState {
    pending: VecDeque<BranchEstimate>,
    active_bytes: Vec<Option<u64>>,
    wave_completed: usize,
    worker_exited_blocked: bool,
}

fn pool_over_half(ctx: &ExecutionContext<'_>) -> bool {
    ctx.memory_pool
        .as_ref()
        .is_some_and(|pool| pool.is_bounded() && pool.reserved_bytes() > pool.limit_bytes() / 2)
}

fn pool_allows_concurrent(est_bytes: u64, ctx: &ExecutionContext<'_>) -> bool {
    let Some(pool) = ctx.memory_pool.as_ref().filter(|p| p.is_bounded()) else {
        return true;
    };
    let reserved = pool.reserved_bytes() as u64;
    let half_limit = (pool.limit_bytes() / 2) as u64;
    reserved.saturating_add(est_bytes) <= half_limit
}

fn claim_next_branch(
    sched: &Mutex<SchedulerState>,
    extra_budget: u64,
    flush_between_waves: bool,
    ctx: &ExecutionContext<'_>,
    done: &(dyn Fn() -> bool + Sync),
    failed: &AtomicBool,
) -> Option<BranchEstimate> {
    if failed.load(Ordering::Acquire) || done() {
        return None;
    }
    let mut state = sched.lock();
    if state.pending.is_empty() {
        return None;
    }
    if state.active_bytes.is_empty()
        && state.wave_completed > 0
        && (state.worker_exited_blocked || (flush_between_waves && pool_over_half(ctx)))
    {
        // End the current wave so the outer loop can flush memory if needed and
        // respawn full `wave_workers` concurrency for the remaining branches.
        return None;
    }
    let pos = state.pending.iter().position(|b| {
        if state.active_bytes.is_empty() {
            // Always admit the first branch of a wave so forward progress is guaranteed.
            return true;
        }
        incremental_extra_bytes(&state.active_bytes, b.working_bytes)
            .is_some_and(|delta| delta <= extra_budget)
            && pool_allows_concurrent(b.working_bytes.unwrap_or(extra_budget), ctx)
    });
    let Some(pos) = pos else {
        state.worker_exited_blocked = true;
        return None;
    };
    let branch = state.pending.remove(pos)?;
    state.active_bytes.push(branch.working_bytes);
    Some(branch)
}

fn release_branch(sched: &Mutex<SchedulerState>, branch: BranchEstimate) {
    let mut state = sched.lock();
    if let Some(pos) = state
        .active_bytes
        .iter()
        .position(|&b| b == branch.working_bytes)
    {
        state.active_bytes.swap_remove(pos);
    }
    state.wave_completed += 1;
}

/// Runs `inputs` according to `schedule` on the shared `MorselThreadPool`, returning
/// child profiles in original `0..inputs.len()` order.
pub(super) fn run_parallel_union_branches(
    schedule: UnionSchedule,
    flush_between_waves: bool,
    ctx: &ExecutionContext<'_>,
    done: &(dyn Fn() -> bool + Sync),
    flush: &(dyn Fn() -> exn::Result<(), ExecError> + Sync),
    run_branch: &(
         dyn Fn(usize, &AtomicBool) -> exn::Result<ExecutionProfileNode, ExecError> + Sync
     ),
) -> exn::Result<Vec<ExecutionProfileNode>, ExecError> {
    let num_inputs = schedule.ordered.len();
    let outcomes: Vec<Mutex<Option<exn::Result<ExecutionProfileNode, ExecError>>>> =
        (0..num_inputs).map(|_| Mutex::new(None)).collect();
    let sched = Mutex::new(SchedulerState {
        pending: VecDeque::from(schedule.ordered),
        active_bytes: Vec::with_capacity(schedule.max_concurrency),
        wave_completed: 0,
        worker_exited_blocked: false,
    });
    let failed = AtomicBool::new(false);

    while !failed.load(Ordering::Acquire) && !done() {
        let wave_workers = {
            let mut state = sched.lock();
            if state.pending.is_empty() {
                break;
            }
            state.wave_completed = 0;
            state.worker_exited_blocked = false;
            schedule.max_concurrency.min(state.pending.len())
        };

        MorselThreadPool::global().scope(wave_workers, &|_| {
            while let Some(branch) = claim_next_branch(
                &sched,
                schedule.extra_budget,
                flush_between_waves,
                ctx,
                done,
                &failed,
            ) {
                let result = ctx
                    .check_cancelled()
                    .and_then(|()| run_branch(branch.idx, &failed));
                let is_err = result.is_err();
                *outcomes[branch.idx].lock() = Some(result);
                release_branch(&sched, branch);
                if is_err {
                    failed.store(true, Ordering::Release);
                    break;
                }
            }
        });

        if flush_between_waves && !failed.load(Ordering::Acquire) {
            let has_more = !sched.lock().pending.is_empty();
            if has_more && pool_over_half(ctx) {
                flush()?;
            }
        }
    }

    let mut children = Vec::with_capacity(num_inputs);
    for slot in outcomes {
        if let Some(outcome) = slot.into_inner() {
            children.push(outcome?);
        }
    }
    Ok(children)
}

fn estimated_row_bytes(schema: &Schema) -> u64 {
    schema
        .fields
        .iter()
        .map(|f| match f.data_type {
            DataType::Null => 1,
            DataType::Boolean | DataType::Int8 | DataType::UInt8 => 1,
            DataType::Int16 | DataType::UInt16 => 2,
            DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => 4,
            DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::TimestampMicros => 8,
            DataType::Decimal(..) => 16,
            DataType::Utf8 | DataType::Binary | DataType::Variant => 32,
        })
        .sum::<u64>()
        .max(8)
}

fn sat_rows_to_u64(rows: f64) -> u64 {
    if !rows.is_finite() || rows <= 0.0 {
        0
    } else if rows >= u64::MAX as f64 {
        u64::MAX
    } else {
        rows.ceil() as u64
    }
}

/// Estimates `(output_rows, peak_working_bytes)` for a `UnionExec` branch using resident
/// catalog statistics and operator structure. Returns `None` when memory cannot be
/// estimated safely (e.g. unmaterialized CTE reference or unknown source).
fn estimate_branch(
    plan: &PhysicalPlan,
    drivers: usize,
    ctx: &ExecutionContext<'_>,
) -> Option<(f64, u64)> {
    use PhysicalPlan::*;
    match plan {
        Scan { spec } => Some((cardinality::estimated_scan_rows(spec, ctx.catalog)?, 0)),
        Values { rows, .. } => Some((rows.len() as f64, 0)),
        EmptyRelation {
            produce_one_row, ..
        } => Some((if *produce_one_row { 1.0 } else { 0.0 }, 0)),
        Filter { input, predicate } => {
            let (in_rows, work) = estimate_branch(input, drivers, ctx)?;
            let factor = if matches!(input.as_ref(), Scan { spec } if spec.filters.contains(predicate))
            {
                1.0
            } else {
                goose_ir::stats::estimate_predicate_selectivity(predicate)
            };
            Some((in_rows * factor, work))
        }
        Project { input, .. } | OrderedProducer { input } | Exchange { input, .. } => {
            estimate_branch(input, drivers, ctx)
        }
        Limit { input, skip, fetch } => {
            let (in_rows, work) = estimate_branch(input, drivers, ctx)?;
            let out = goose_ir::stats::cardinality::limited_rows(in_rows, *skip, *fetch);
            Some((out, work))
        }
        TopN { input, fetch, .. } => {
            let (in_rows, work) = estimate_branch(input, drivers, ctx)?;
            let row_w = estimated_row_bytes(&input.schema_ref());
            let topn_bytes = (*fetch as u64).saturating_mul(row_w.saturating_add(16));
            Some((in_rows.min(*fetch as f64), work.saturating_add(topn_bytes)))
        }
        Expand {
            input, projections, ..
        } => {
            let (in_rows, work) = estimate_branch(input, drivers, ctx)?;
            Some((in_rows * projections.len().max(1) as f64, work))
        }
        Unnest { input, .. } => {
            let (in_rows, work) = estimate_branch(input, drivers, ctx)?;
            Some((in_rows * 4.0, work))
        }
        HashJoin {
            build_side,
            left,
            right,
            join_type,
            on,
            ..
        } => {
            let (l_rows, l_work) = estimate_branch(left, drivers, ctx)?;
            let (r_rows, r_work) = estimate_branch(right, drivers, ctx)?;
            let (probe_plan, probe_rows, build_plan, build_rows) = match build_side {
                BuildSide::Right => (left.as_ref(), l_rows, right.as_ref(), r_rows),
                BuildSide::Left(_) => (right.as_ref(), r_rows, left.as_ref(), l_rows),
            };
            let build_row_w = estimated_row_bytes(&build_plan.schema_ref());
            let ht_bytes = sat_rows_to_u64(build_rows)
                .saturating_mul(build_row_w.saturating_add(16))
                .saturating_mul(2);

            let out_rows = if join_type.appends_subquery_value() {
                l_rows
            } else if matches!(
                join_type,
                JoinType::Inner | JoinType::LeftSemi | JoinType::LeftAnti
            ) {
                let ndv_sel = on
                    .iter()
                    .filter_map(|(l, r)| {
                        let (p_expr, b_expr) = match build_side {
                            BuildSide::Right => (l, r),
                            BuildSide::Left(_) => (r, l),
                        };
                        let p_col = cardinality::bare(p_expr)?;
                        let b_col = cardinality::bare(b_expr)?;
                        let p_ndv = cardinality::key_ndv(probe_plan, p_col, ctx.catalog)?;
                        let b_ndv = cardinality::key_ndv(build_plan, b_col, ctx.catalog)
                            .map_or(build_rows, |n| (n as f64).min(build_rows));
                        Some((b_ndv / p_ndv.max(1) as f64).clamp(0.0, 1.0))
                    })
                    .reduce(f64::min);
                match ndv_sel {
                    Some(sel) => probe_rows * sel,
                    None if *join_type == JoinType::Inner
                        && !cardinality::plan_has_filter_or_reduction(build_plan) =>
                    {
                        probe_rows
                    }
                    None => probe_rows * 0.25,
                }
            } else if *join_type == JoinType::Cross {
                probe_rows * build_rows.max(1.0)
            } else if *join_type == JoinType::RightSemi {
                build_rows
            } else {
                // Left / Right / Full outer join preserves at least the outer side.
                probe_rows.max(build_rows)
            };

            Some((
                out_rows,
                l_work.saturating_add(r_work).saturating_add(ht_bytes),
            ))
        }
        HashAgg {
            input,
            group_exprs,
            schema,
            ..
        } => {
            let (in_rows, in_work) = estimate_branch(input, drivers, ctx)?;
            let groups = if group_exprs.is_empty() {
                1.0
            } else {
                goose_ir::stats::cardinality::grouped_rows(group_exprs, in_rows, |e| {
                    cardinality::key_ndv(input, cardinality::bare(e)?, ctx.catalog)
                })
            };
            // Partial/Single aggregations keep per-driver local hash tables before merging.
            let total_entries = (groups * (drivers.min(4) as f64)).min(in_rows).max(groups);
            let row_w = estimated_row_bytes(schema);
            let agg_bytes = sat_rows_to_u64(total_entries)
                .saturating_mul(row_w.saturating_add(24))
                .saturating_mul(2);
            Some((groups, in_work.saturating_add(agg_bytes)))
        }
        Distinct { input, .. } => {
            let (in_rows, in_work) = estimate_branch(input, drivers, ctx)?;
            let row_w = estimated_row_bytes(&input.schema_ref());
            let dist_bytes = sat_rows_to_u64(in_rows)
                .saturating_mul(row_w.saturating_add(24))
                .saturating_mul(2);
            Some((in_rows, in_work.saturating_add(dist_bytes)))
        }
        Sort { input, .. } | Window { input, .. } => {
            let (in_rows, in_work) = estimate_branch(input, drivers, ctx)?;
            let row_w = estimated_row_bytes(&input.schema_ref());
            let buf_bytes = sat_rows_to_u64(in_rows).saturating_mul(row_w.saturating_add(16));
            Some((in_rows, in_work.saturating_add(buf_bytes)))
        }
        Union { inputs, .. } if !inputs.is_empty() => {
            let mut total_rows = 0.0;
            let mut max_work = 0u64;
            for input in inputs {
                let (r, w) = estimate_branch(input, drivers, ctx)?;
                total_rows += r;
                max_work = max_work.max(w);
            }
            Some((total_rows, max_work))
        }
        CteRef { id, .. } => {
            // Only treat an already-materialized CTE as estimable; unmaterialized CTEs
            // would block sibling threads on OnceLock::get_or_init and have unknown size.
            let rows = ctx.cte_results?.materialized_rows(*id)?;
            Some((rows as f64, 0))
        }
        _ => None,
    }
}

pub(in crate::engine) fn execute_filtered_union(
    inputs: &[PhysicalPlan],
    schema: &Schema,
    filters: &[goose_vector::RuntimeFilter],
    ctx: &ExecutionContext<'_>,
    sink: &mut Option<goose_vector::SinkCommitInfo>,
) -> exn::Result<(crate::spill_buffer::BatchStream, ExecutionProfileNode), ExecError> {
    let metrics = crate::metrics::OperatorMetrics::new_arc();
    let start = fastant::Instant::now();
    let mut streams = Vec::with_capacity(inputs.len());
    let mut children = vec![];
    let out_schema = std::sync::Arc::new(schema.clone());
    for input in inputs {
        let routed = crate::planner::filter_lineage::union_filters(input, schema, filters);
        let (out, profile) = if routed.is_empty() {
            crate::engine::execute_node_stream(input, ctx, sink)?
        } else {
            let run = super::run_pipeline_with_filters(
                input,
                super::PipelineSinkKind::Collect,
                ctx,
                routed,
            )?;
            let crate::engine::steps::GlobalSinkResult::Batches(out) = run.sink_result else {
                unreachable!()
            };
            (out, run.profile)
        };
        streams.push(out.with_schema(std::sync::Arc::clone(&out_schema)));
        children.push(profile);
    }
    let batches = crate::spill_buffer::BatchStream::concat(streams);
    metrics.add_rows_out(batches.num_rows() as u64);
    metrics.add_batches_out(batches.num_batches() as u64);
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    Ok((
        batches,
        ExecutionProfileNode {
            kind: crate::ProfileOperatorKind::Union,
            rf_meta: Default::default(),
            operator: "UnionExec".into(),
            metrics: metrics.snapshot(),
            children,
        },
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use super::*;
    use crate::config::ExecutionConfig;
    use crate::memory_pool::MemoryPool;
    use crate::metrics::MetricsSnapshot;
    use crate::metrics::ProfileOperatorKind;

    const MIB: u64 = 1024 * 1024;

    fn branch(idx: usize, working_bytes: Option<u64>) -> BranchEstimate {
        BranchEstimate {
            idx,
            est_rows: 1000.0,
            working_bytes,
        }
    }

    fn dummy_profile(label: &str) -> ExecutionProfileNode {
        ExecutionProfileNode {
            kind: ProfileOperatorKind::Values,
            rf_meta: Default::default(),
            operator: label.to_owned(),
            metrics: MetricsSnapshot::default(),
            children: vec![],
        }
    }

    #[test]
    fn incremental_overhead_enforces_sum_minus_max_budget() {
        // Three 28 MiB branches: sum - max = 56 MiB <= 64 MiB -> all 3 concurrent.
        let s = schedule_from_estimates(
            vec![
                branch(0, Some(28 * MIB)),
                branch(1, Some(28 * MIB)),
                branch(2, Some(28 * MIB)),
            ],
            8,
            64 * MIB,
        )
        .expect("three 28 MiB branches fit inside 64 MiB extra budget");
        assert_eq!(s.max_concurrency, 3);

        // One heavy (670 MiB) + two light (5 MiB, 8 MiB): delta = 13 MiB <= 64 MiB -> all 3,
        // and heavy branch is scheduled first (LPT).
        let s = schedule_from_estimates(
            vec![
                branch(0, Some(5 * MIB)),
                branch(1, Some(8 * MIB)),
                branch(2, Some(670 * MIB)),
            ],
            8,
            64 * MIB,
        )
        .expect("one heavy + two light branches overlap cleanly");
        assert_eq!(s.max_concurrency, 3);
        assert_eq!(s.ordered[0].idx, 2);

        // Multiple heavy branches (> 64 MiB each): sequential (None).
        assert!(
            schedule_from_estimates(
                vec![branch(0, Some(200 * MIB)), branch(1, Some(300 * MIB))],
                8,
                64 * MIB,
            )
            .is_none()
        );

        // Multiple unknown-memory branches: sequential (None).
        assert!(
            schedule_from_estimates(vec![branch(0, None), branch(1, None)], 8, 64 * MIB).is_none()
        );

        // One unknown + one light (10 MiB): overlap allowed (delta = 10 MiB <= 64 MiB).
        let s = schedule_from_estimates(
            vec![branch(0, Some(10 * MIB)), branch(1, None)],
            8,
            64 * MIB,
        )
        .expect("one unknown + one light branch overlap");
        assert_eq!(s.max_concurrency, 2);
        assert_eq!(s.ordered[0].idx, 1);
    }

    #[test]
    fn parallel_union_prevents_heavy_overlap_and_preserves_profile_order() {
        let cfg = ExecutionConfig::default();
        let catalog = HashMap::new();
        let ctx = ExecutionContext::local(&cfg, &catalog);

        // 2 heavy branches (idx 0, 2) + 1 light branch (idx 1):
        // heavy branches must never overlap with each other, while light overlaps with heavy.
        let schedule = schedule_from_estimates(
            vec![
                branch(0, Some(200 * MIB)),
                branch(1, Some(8 * MIB)),
                branch(2, Some(300 * MIB)),
            ],
            4,
            64 * MIB,
        )
        .expect("heavy + light should produce 2-way schedule");
        assert_eq!(schedule.max_concurrency, 2);

        let heavy_in_flight = AtomicUsize::new(0);
        let max_heavy_in_flight = AtomicUsize::new(0);
        let done = || false;
        let flush = || Ok(());
        let profiles =
            run_parallel_union_branches(schedule, false, &ctx, &done, &flush, &|idx, _| {
                let is_heavy = idx != 1;
                if is_heavy {
                    let cur = heavy_in_flight.fetch_add(1, Ordering::AcqRel) + 1;
                    max_heavy_in_flight.fetch_max(cur, Ordering::AcqRel);
                    std::thread::sleep(Duration::from_millis(15));
                    heavy_in_flight.fetch_sub(1, Ordering::AcqRel);
                } else {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Ok(dummy_profile(&format!("branch-{idx}")))
            })
            .expect("all branches succeed");

        assert_eq!(max_heavy_in_flight.load(Ordering::Acquire), 1);
        let names: Vec<&str> = profiles.iter().map(|p| p.operator.as_str()).collect();
        assert_eq!(names, vec!["branch-0", "branch-1", "branch-2"]);
    }

    #[test]
    fn parallel_union_respects_live_pool_headroom_and_propagates_errors() {
        let cfg = ExecutionConfig::default();
        let catalog = HashMap::new();
        let pool = MemoryPool::new(100 * MIB as usize);
        // Reserve 55 MiB (> 50% of 100 MiB): live headroom must prevent concurrent overlap.
        pool.try_reserve(55 * MIB as usize, "test")
            .expect("reserve");
        let ctx = ExecutionContext {
            memory_pool: Some(pool),
            ..ExecutionContext::local(&cfg, &catalog)
        };
        let schedule = schedule_from_estimates(
            vec![branch(0, Some(4 * MIB)), branch(1, Some(4 * MIB))],
            4,
            union_extra_budget(&ctx),
        )
        .expect("static schedule admits 2 light branches");

        let in_flight = AtomicUsize::new(0);
        let max_in_flight = AtomicUsize::new(0);
        let flush_calls = AtomicUsize::new(0);
        let done = || false;
        let flush = || {
            flush_calls.fetch_add(1, Ordering::AcqRel);
            Ok(())
        };
        let profiles =
            run_parallel_union_branches(schedule, true, &ctx, &done, &flush, &|idx, _| {
                let cur = in_flight.fetch_add(1, Ordering::AcqRel) + 1;
                max_in_flight.fetch_max(cur, Ordering::AcqRel);
                std::thread::sleep(Duration::from_millis(10));
                in_flight.fetch_sub(1, Ordering::AcqRel);
                Ok(dummy_profile(&format!("b-{idx}")))
            })
            .expect("branches finish sequentially under pressure");
        assert_eq!(max_in_flight.load(Ordering::Acquire), 1);
        assert_eq!(
            flush_calls.load(Ordering::Acquire),
            1,
            "flush must run between waves when pool stays above half capacity"
        );
        assert_eq!(profiles.len(), 2);

        // After flush relieves memory pressure, the next wave must respawn parallel workers.
        let pool2 = MemoryPool::new(100 * MIB as usize);
        pool2
            .try_reserve(55 * MIB as usize, "initial-pressure")
            .expect("reserve");
        let ctx2 = ExecutionContext {
            memory_pool: Some(pool2.clone()),
            ..ExecutionContext::local(&cfg, &catalog)
        };
        let schedule_reentry = schedule_from_estimates(
            vec![
                branch(0, Some(4 * MIB)),
                branch(1, Some(4 * MIB)),
                branch(2, Some(4 * MIB)),
            ],
            4,
            union_extra_budget(&ctx2),
        )
        .expect("3 light branches admit up to 3-way concurrency");
        let wave2_in_flight = AtomicUsize::new(0);
        let wave2_max_in_flight = AtomicUsize::new(0);
        let flush2 = || {
            pool2.release(55 * MIB as usize);
            Ok(())
        };
        let profiles2 = run_parallel_union_branches(
            schedule_reentry,
            true,
            &ctx2,
            &done,
            &flush2,
            &|idx, _| {
                let cur = wave2_in_flight.fetch_add(1, Ordering::AcqRel) + 1;
                wave2_max_in_flight.fetch_max(cur, Ordering::AcqRel);
                std::thread::sleep(Duration::from_millis(20));
                wave2_in_flight.fetch_sub(1, Ordering::AcqRel);
                Ok(dummy_profile(&format!("r-{idx}")))
            },
        )
        .expect("post-flush wave finishes");
        assert_eq!(profiles2.len(), 3);
        assert!(
            wave2_max_in_flight.load(Ordering::Acquire) >= 2,
            "remaining branches must run in parallel after flush relieves pressure"
        );

        // Error propagation stops cleanly and surfaces the error.
        let schedule_err = schedule_from_estimates(
            vec![branch(0, Some(MIB)), branch(1, Some(MIB))],
            4,
            64 * MIB,
        )
        .unwrap();
        let err =
            run_parallel_union_branches(schedule_err, false, &ctx, &done, &flush, &|idx, _| {
                if idx == 1 {
                    exn::bail!(ExecError::internal("synthetic branch failure"));
                }
                Ok(dummy_profile("ok"))
            })
            .expect_err("branch failure must surface");
        assert!(err.to_string().contains("synthetic branch failure"));
    }

    #[test]
    fn union_passes_filters_through_nested_membership_joins() {
        use std::sync::Arc;

        use goose_ir::Field;
        use goose_ir::ScalarValue;
        use goose_ir::TableScanSpec;
        use goose_ir::col;
        use goose_vector::MemoryTableSource;
        use goose_vector::RowVector;
        use goose_vector::RuntimeFilter;
        use goose_vector::TableSource;
        use goose_vector::Vector;

        let schema = Schema::new(vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("ts", DataType::TimestampMicros, true),
        ]);
        let mut catalog = HashMap::<String, Arc<dyn TableSource>>::new();
        let mut scan = |name: &str, n: usize| {
            let flat = |ty: &DataType, make: &dyn Fn(usize) -> ScalarValue| {
                Arc::new(Vector::from_scalars(ty, &(0..n).map(make).collect::<Vec<_>>()).unwrap())
            };
            let strings = flat(&DataType::Utf8, &|i| {
                ScalarValue::Utf8(if i % 2 == 0 { "first" } else { "second" }.into())
            });
            let times = flat(&DataType::TimestampMicros, &|i| {
                if i % 3 == 2 {
                    ScalarValue::Null(DataType::TimestampMicros)
                } else {
                    ScalarValue::TimestampMicros((i % 2) as i64)
                }
            });
            let batch = RowVector::new(Arc::new(schema.clone()), vec![strings, times]).unwrap();
            catalog.insert(
                name.into(),
                Arc::new(MemoryTableSource::new(name, schema.clone(), vec![batch])),
            );
            PhysicalPlan::Scan {
                spec: TableScanSpec::new(name, schema.clone()),
            }
        };
        let small = scan("small", 3);
        let big = scan("big", 5000);
        let join = |ty| PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(small.clone()),
            right: Box::new(big.clone()),
            join_type: ty,
            on: vec![(col("text"), col("text")), (col("ts"), col("ts"))],
            filter: None,
            null_equals_null: Vec::new(),
            output_projection: Some((vec![1, 0], vec![])),
            schema: Schema::new(vec![schema.fields[1].clone(), schema.fields[0].clone()]),
        };
        let config = ExecutionConfig::default();
        let ctx = ExecutionContext::local(&config, &catalog);
        for (ty, n) in [
            (JoinType::LeftSemi, 2),
            (JoinType::LeftAnti, 1),
            (JoinType::Left, 3335),
        ] {
            let mut plan = join(ty);
            crate::planner::build_side::prepare(&mut plan, &catalog);
            let PhysicalPlan::HashJoin {
                build_side:
                    crate::planner::BuildSide::Left(crate::planner::LeftBuild::Membership {
                        keys, ..
                    }),
                ..
            } = &plan
            else {
                panic!("missing preserved-side filters")
            };
            assert_eq!(keys.as_slice(), [(0, "text".into()), (1, "ts".into())]);
            use crate::distributed::protocol::BufReader;
            use crate::distributed::protocol::BufWriter;
            use crate::distributed::protocol::decode_physical_plan;
            use crate::distributed::protocol::encode_physical_plan;
            let mut wire = BufWriter::new();
            encode_physical_plan(&mut wire, &plan);
            let mut restored = decode_physical_plan(&mut BufReader::new(&wire.buf)).unwrap();
            let mut reencoded = BufWriter::new();
            encode_physical_plan(&mut reencoded, &restored);
            assert_eq!(wire.buf, reencoded.buf);
            assert!(!restored.display_tree().contains("build=left"));
            crate::planner::build_side::prepare(&mut restored, &catalog);
            assert_eq!(plan.display_tree(), restored.display_tree());
            let (out, prof) = crate::engine::execute_node(&restored, &ctx, &mut None).unwrap();
            assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), n);
            let profile = format!("{prof:?}");
            assert!(
                profile.contains("build scan filtered=true")
                    && profile.contains("RuntimeFilterExec ([text, ts])"),
                "{profile}"
            );
        }
        let children = vec![join(JoinType::LeftSemi), join(JoinType::LeftAnti)];
        let public = Schema::new(vec![
            Field::new("time_alias", DataType::TimestampMicros, true),
            Field::new("key_alias", DataType::Utf8, true),
        ]);
        let keep = Vector::new_constant(ScalarValue::TimestampMicros(1), 1).to_flat();
        let rf = RuntimeFilter::from_key_vectors("time_alias", &DataType::TimestampMicros, &[keep])
            .unwrap();
        let (out, prof) =
            execute_filtered_union(&children, &public, &[rf], &ctx, &mut None).unwrap();
        let rows = out
            .into_batches()
            .unwrap()
            .into_iter()
            .map(|b| b.compact())
            .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        assert_eq!(
            rows,
            [vec![
                ScalarValue::TimestampMicros(1),
                ScalarValue::Utf8("second".into())
            ]]
        );
        assert!(format!("{prof:?}").contains("RuntimeFilterExec ([ts])"));
    }
}
