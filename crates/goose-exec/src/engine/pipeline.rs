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

mod scan_timer;
mod union;

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::ScanMorsels;
use goose_vector::SinkDriverWriter;
use goose_vector::SinkRuntime;
use goose_vector::SpillFileReader;
use goose_vector::TableSource;
use goose_vector::Vector;
use parking_lot::Mutex;
use scan_timer::ScanReadTimer;

use super::buffer_batches;
use super::execute_node;
use super::execute_node_stream;
use super::filter_lineage;
use super::grouping::compute_step_needed_cols;
use super::grouping::execute_grouping_filtered;
use super::grouping::partial::DriverPartialAgg;
use super::grouping::partial::PartialSink;
use super::grouping::sink::AggregateSink;
use super::grouping::GroupingRequest;
use super::plan_base_rows;
use super::plan_has_filter_or_reduction;
use super::pull::PhysicalPullSink;
use super::semi;
use super::steps::apply_steps_and_feed;
use super::steps::coerce_join_key;
use super::steps::pipeline_limit_exhausted;
use super::steps::step_profile_node;
use super::steps::try_push_simple_step;
use super::steps::DriverSink;
use super::steps::ForwardBatch;
use super::steps::GlobalSinkResult;
use super::steps::PipelineResult;
use super::steps::PipelineSource;
use super::steps::StreamStep;
use super::ExchangeBatchStream;
use super::ExecutionContext;
use crate::config::ExecutionConfig;
use crate::distributed::shuffle::StreamingShuffle;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::MetricsSnapshot;
use crate::metrics::OperatorMetrics;
use crate::morsel::MorselDispatcher;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::spill::can_grace_spill;
use crate::operators::hash_join::spill::GraceBuildCollector;
use crate::operators::hash_join::spill::GraceBuildOutcome;
use crate::operators::hash_join::spill::GracePartitionWriters;
use crate::operators::hash_join::spill::GraceSource;
use crate::operators::hash_join::spill::SpillKeyRange;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::JoinProbeScratch;
use crate::operators::hash_join::RF_DEFAULT_SELECTIVITY;
use crate::operators::hash_join::RF_MAX_SELECTIVITY;
use crate::operators::project::ProjectOp;
use crate::operators::sort::LocalSortState;
use crate::operators::sort::LocalTopNState;
use crate::planner::PhysicalPlan;
use crate::pool::DriverBlock;
use crate::pool::DriverTicket;
use crate::pool::MorselThreadPool;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;

#[derive(Clone)]
pub(super) enum PipelineSinkKind<'a> {
    Branch {
        push: &'a ForwardBatch<'a>,
        target: &'a PipelineSinkKind<'a>,
        done: &'a (dyn Fn() -> bool + Sync),
        flush: &'a (dyn Fn() -> exn::Result<(), ExecError> + Sync),
        ordered: bool,
    },

    Stream(&'a StreamingShuffle<'a>),
    Pull(&'a PhysicalPullSink),
    GracePull(&'a PhysicalPullSink),
    Witness(&'a super::witness::CandidateIndex),
    Collect,
    SpillBoundary,
    WindowInput(
        Arc<OperatorMetrics>,
        Option<crate::operators::window::RankPrefix>,
    ),
    HashAgg(Arc<HashAggExec>, Option<Arc<AggSpillCoordinator>>),
    HashAggStreamingPartial(Arc<HashAggExec>, PartialSink<'a>),
    GroupedTopK(super::grouped_topk::Spec),
    TopN(usize, Arc<Schema>, Arc<Vec<SortExpr>>, Arc<OperatorMetrics>),
    Sort(Arc<Schema>, Arc<Vec<SortExpr>>, Arc<OperatorMetrics>),
    SetInput(
        crate::operators::distinct::SetResources,
        Option<Arc<ProjectOp>>,
    ),
    GraceBuild(Arc<GraceBuildCollector>),
    GracePartition(Arc<GracePartitionWriters>),
    TableSink {
        runtime: Arc<dyn SinkRuntime>,
        spec: Arc<SinkSpec>,
        input_schema: Arc<Schema>,
        staging_dir: PathBuf,
        worker_id: usize,
        shared_writer: Option<Arc<Mutex<Box<dyn SinkDriverWriter>>>>,
        metrics: Arc<OperatorMetrics>,
    },
}

impl PipelineSinkKind<'_> {
    fn branch_done(&self) -> bool {
        matches!(self, Self::Branch {done, ..} if done())
    }

    fn branch_ordered(&self) -> bool {
        match self {
            Self::Branch { ordered: true, .. } => true,
            Self::Branch { target, .. } => target.branch_ordered(),
            _ => false,
        }
    }

    fn target(&self) -> &Self {
        match self {
            Self::Branch { target, .. } => target.target(),
            _ => self,
        }
    }

    fn supports_parallel_unmatched(&self) -> bool {
        match self.target() {
            Self::HashAgg(exec, _) | Self::HashAggStreamingPartial(exec, _) => exec
                .agg_specs
                .iter()
                .all(|spec| spec.capabilities().radix_stage_final),
            Self::Collect
            | Self::SpillBoundary
            | Self::WindowInput(..)
            | Self::SetInput(..)
            | Self::Sort(..)
            | Self::TopN(..)
            | Self::GroupedTopK(..)
            | Self::Witness(..)
            | Self::GraceBuild(..)
            | Self::GracePartition(..) => true,
            _ => false,
        }
    }

    fn can_flush_memory(&self) -> bool {
        matches!(
            self.target(),
            Self::HashAggStreamingPartial(..) | Self::HashAgg(_, Some(_))
        )
    }
}

enum BuiltJoin {
    Full {
        table: Arc<HashJoinTable>,
        right_profile: ExecutionProfileNode,
        filters: Vec<RuntimeFilter>,
    },
    ElidedExactRf {
        charge: MemoryReservation,
        rf: RuntimeFilter,
        metrics: Arc<OperatorMetrics>,
        right_profile: ExecutionProfileNode,
    },
    GraceSpilled(GraceSpilledJoin),
}

struct GraceSpilledJoin {
    filter: Option<RuntimeFilter>,
    build_readers: Vec<Option<Box<dyn SpillFileReader>>>,
    metrics: Arc<OperatorMetrics>,
    right_profile: ExecutionProfileNode,
    probe_keys: Vec<Expr>,
    build_keys: Vec<Expr>,
}

enum GraceProbeInput<'a> {
    Plan(&'a PhysicalPlan, Vec<RuntimeFilter>),
    Decomposed(Box<PipelineSource<'a>>, Vec<StreamStep>),
}

enum DriverSourcePlan<'plan> {
    Union(&'plan [PhysicalPlan], Arc<Schema>, Vec<RuntimeFilter>),
    Grace(Box<GraceSource>),
    Materialized(BatchStream, Arc<Schema>),
    Table {
        source: Arc<dyn TableSource>,
        morsels: ScanMorsels,
        scan_schema_override: Option<Arc<Schema>>,
        scan_pass: Option<goose_vector::ScanPass>,
    },
    ExchangeStream {
        stream: Arc<dyn ExchangeBatchStream>,
        output_schema: Arc<Schema>,
    },
}

pub(super) fn plan_is_simple_single_stage(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. } => true,
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Limit { input, .. } => plan_is_simple_single_stage(input),
        _ => false,
    }
}

fn union_branch_is_streaming(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. } => true,
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Limit { input, .. } => union_branch_is_streaming(input),
        PhysicalPlan::Union { inputs, .. } => inputs.iter().all(union_branch_is_streaming),
        _ => false,
    }
}

pub(super) fn run_driver_tasks<T: Send>(
    count: usize,
    missing_msg: &'static str,
    work: impl Fn(usize) -> exn::Result<T, ExecError> + Sync,
) -> exn::Result<Vec<T>, ExecError> {
    let outcomes: Vec<Mutex<Option<exn::Result<T, ExecError>>>> =
        (0..count).map(|_| Mutex::new(None)).collect();
    MorselThreadPool::global().scope(count, &|idx| {
        *outcomes[idx].lock() = Some(work(idx));
    });
    outcomes
        .into_iter()
        .map(|slot| slot.into_inner().expect(missing_msg))
        .collect()
}

/// Keeps one sink, join scratch set, and source cursor with each logical driver.
struct SinkDriverState<'a, S> {
    sink: DriverSink<'a>,
    scratches: Vec<JoinProbeScratch>,
    cursor: S,
    blocked: Option<DriverBlock>,
    // A leased scan must acknowledge its claimed indices even after a sibling reaches LIMIT.
    has_open_claim: bool,
}

fn run_sink_driver_tasks_quanta<'a, S: Send>(
    sink_kind: &PipelineSinkKind<'a>,
    count: usize,
    steps: &[StreamStep],
    ctx: &ExecutionContext<'_>,
    metrics: &Arc<OperatorMetrics>,
    cursor: impl Fn(usize) -> S + Sync,
    advance: impl Fn(&mut SinkDriverState<'a, S>) -> exn::Result<bool, ExecError> + Sync,
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    let init = |driver| -> exn::Result<_, ExecError> {
        Ok(SinkDriverState {
            sink: build_driver_sink(sink_kind, driver, count, ctx, metrics)?,
            scratches: (0..steps.len())
                .map(|_| JoinProbeScratch::default())
                .collect(),
            cursor: cursor(driver),
            blocked: None,
            has_open_claim: false,
        })
    };
    let more = |state: &mut SinkDriverState<'a, S>| {
        if !state.has_open_claim && (pipeline_limit_exhausted(steps) || sink_kind.branch_done()) {
            return Ok(false);
        }
        advance(state)
    };
    schedule_sink_drivers(sink_kind, count, &init, &more)
}

fn schedule_sink_drivers<'a, S: Send>(
    sink_kind: &PipelineSinkKind<'a>,
    count: usize,
    init: &(impl Fn(usize) -> exn::Result<SinkDriverState<'a, S>, ExecError> + Sync),
    more: &(impl Fn(&mut SinkDriverState<'a, S>) -> exn::Result<bool, ExecError> + Sync),
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    let sink_kind = sink_kind.target();
    if let PipelineSinkKind::Pull(sink)
    | PipelineSinkKind::GracePull(sink)
    | PipelineSinkKind::HashAggStreamingPartial(_, PartialSink::Pull(sink)) = sink_kind
    {
        return run_scoped_sink_drivers(
            count,
            "Missing pull driver outcome",
            &|| sink.cancel_producer(),
            &|d| {
                let mut state = init(d)?;
                while !sink.producer_aborted() && more(&mut state)? {
                    if let Some(reason) = state.blocked.take() {
                        reason.wait_local();
                    }
                }
                Ok(state.sink)
            },
        );
    }
    if matches!(
        sink_kind,
        PipelineSinkKind::Stream(_)
            | PipelineSinkKind::HashAggStreamingPartial(_, PartialSink::Shuffle(_))
    ) {
        return crate::pool::credit::run(count, |d| {
            let mut state = init(d)?;
            while more(&mut state)? {
                crate::pool::credit::checkpoint(state.blocked.take())?;
            }
            Ok(state.sink)
        });
    }
    run_driver_tasks_quanta(count, init, more)
}

fn run_driver_tasks_quanta<'a, S: Send>(
    count: usize,
    init: &(impl Fn(usize) -> exn::Result<SinkDriverState<'a, S>, ExecError> + Sync),
    advance: &(impl Fn(&mut SinkDriverState<'a, S>) -> exn::Result<bool, ExecError> + Sync),
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use crate::pool::QuantumStep;
    let results: Vec<_> = (0..count).map(|_| Mutex::new(None)).collect();
    // The first failure retires every sibling at its next step, so no driver keeps
    // producing into, or waiting on, a pipeline whose result is already an error.
    let aborted = AtomicBool::new(false);
    let first_error = Mutex::new(None);
    let init = |d| (!aborted.load(Ordering::Acquire)).then(|| init(d));
    MorselThreadPool::global().scope_quanta(count, &init, &|d, state, budget| {
        let Some(state) = state else {
            return QuantumStep::Done;
        };
        let outcome = state.and_then(|mut state| {
            while !aborted.load(Ordering::Acquire) && advance(&mut state)? {
                if let Some(reason) = state.blocked.take() {
                    return Ok(QuantumStep::Blocked(Some(Ok(state)), reason));
                }
                if budget.should_yield() {
                    return Ok(QuantumStep::Continue(Some(Ok(state))));
                }
            }
            if !aborted.load(Ordering::Acquire) {
                *results[d].lock() = Some(state.sink);
            }
            Ok(QuantumStep::Done)
        });
        outcome.unwrap_or_else(|e| {
            first_error.lock().get_or_insert(e);
            aborted.store(true, Ordering::Release);
            QuantumStep::Done
        })
    });
    if let Some(error) = first_error.into_inner() {
        return Err(error);
    }
    results
        .into_iter()
        .map(|r| {
            r.into_inner()
                .ok_or_else(|| ExecError::internal("Missing driver result").into())
        })
        .collect()
}

/// Runs pull-stream drivers outside `MorselThreadPool::global()` so a paused consumer
/// holding a channel-full pull stream cannot block a pool worker during nested scopes.
fn run_scoped_sink_drivers<T: Send>(
    count: usize,
    missing_msg: &'static str,
    abort: &(dyn Fn() + Sync),
    work: &(dyn Fn(usize) -> exn::Result<T, ExecError> + Sync),
) -> exn::Result<Vec<T>, ExecError> {
    if count <= 1 {
        return match work(0) {
            Ok(value) => Ok(vec![value]),
            Err(error) => {
                abort();
                Err(error)
            }
        };
    }
    let first_error = Mutex::new(None);
    let outcomes: Vec<Mutex<Option<T>>> = (0..count).map(|_| Mutex::new(None)).collect();
    let global = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    let deadline = goose_vector::QueryDeadline::current();
    let scan_budget = goose_vector::ScanByteBudget::current();
    let record_error = |error: exn::Exn<ExecError>| {
        let mut first = first_error.lock();
        if first.is_none() {
            *first = Some(error);
            abort();
        }
    };
    let run_one = |driver: usize| {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| work(driver)))
            .unwrap_or_else(|_| Err(ExecError::internal("Pipeline driver panicked").into()));
        match outcome {
            Ok(value) => *outcomes[driver].lock() = Some(value),
            Err(error) => record_error(error),
        }
    };
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(count - 1);
        for driver in 1..count {
            let global = global.clone();
            let tenant = tenant.clone();
            let scan_budget = scan_budget.clone();
            let record_error = &record_error;
            let run_one = &run_one;
            match std::thread::Builder::new()
                .name(format!("goose-pull-{driver}"))
                .spawn_scoped(scope, move || {
                    let _global = global.enter();
                    let _tenant = tenant.enter();
                    let _deadline = deadline.enter();
                    let _scan_budget = scan_budget.enter();
                    run_one(driver);
                }) {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    record_error(
                        ExecError::internal(format!(
                            "Could not start pipeline driver thread: {error}"
                        ))
                        .into(),
                    );
                    break;
                }
            }
        }
        run_one(0);
        for handle in handles {
            if handle.join().is_err() {
                record_error(ExecError::internal("Pipeline driver panicked").into());
            }
        }
    });
    if let Some(error) = first_error.into_inner() {
        return Err(error);
    }
    outcomes
        .into_iter()
        .map(|slot| {
            slot.into_inner()
                .ok_or_else(|| ExecError::internal(missing_msg).into())
        })
        .collect()
}

/// Push join-key-only drops through the initial chain of probes to the scan.
fn fold_elided_join_projections(
    spec: &TableScanSpec,
    steps: &mut [StreamStep],
) -> exn::Result<Option<Vec<usize>>, ExecError> {
    let mut has_drop = false;
    let prefix = steps
        .iter()
        .take_while(|step| match step {
            StreamStep::ElidedJoinProject { left_indices, .. } => {
                has_drop |= left_indices.is_some();
                true
            }
            StreamStep::HashJoinProbe {
                table,
                residual_filter: None,
                ..
            } => !matches!(table.join_type, JoinType::Right | JoinType::Full),
            _ => false,
        })
        .count();
    if !has_drop {
        return Ok(spec.projection.clone());
    }
    let scan = spec.try_projected_schema().map_err(ExecError::from)?;
    let schema_at = |after: usize| -> &Schema {
        if after == 0 {
            return &scan;
        }
        match &steps[after - 1] {
            StreamStep::ElidedJoinProject { output_schema, .. }
            | StreamStep::HashJoinProbe { output_schema, .. } => output_schema,
            _ => unreachable!(),
        }
    };
    let mut needed: Vec<usize> = (0..schema_at(prefix).len()).collect();
    let mut rewrites = Vec::with_capacity(prefix);
    for i in (0..prefix).rev() {
        let input = schema_at(i);
        let mut left_out = Vec::new();
        let mut right_out = Vec::new();
        let (keys, full_right) = match &steps[i] {
            StreamStep::ElidedJoinProject { left_indices, .. } => {
                left_out.extend(
                    needed
                        .iter()
                        .map(|&slot| left_indices.as_ref().map_or(slot, |l| l[slot])),
                );
                (&[][..], Some(0))
            }
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                probe_schema,
                output_projection,
                ..
            } => {
                for &slot in &needed {
                    let (left, right) = crate::planner::properties::join_input_slots(
                        slot,
                        probe_schema.len(),
                        output_projection.as_ref(),
                    );
                    left_out.extend(left);
                    right_out.extend(right);
                }
                let full_right =
                    if matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                        Some(0)
                    } else {
                        table
                            .right_col_map
                            .is_none()
                            .then_some(table.build_batch.columns.len())
                    };
                (probe_keys.as_slice(), full_right)
            }
            _ => unreachable!(),
        };
        let output = Arc::new(schema_at(i + 1).project(&needed).map_err(ExecError::from)?);
        needed.clone_from(&left_out);
        let mut refs = HashSet::new();
        for key in keys {
            key.referenced_keys_in(input, &mut refs);
        }
        for key in refs {
            let Some(slot) = input.index_of_key(&key) else {
                return Ok(spec.projection.clone());
            };
            needed.push(slot);
        }
        needed.sort_unstable();
        needed.dedup();
        let mut positions = vec![0; input.len()];
        for (position, &slot) in needed.iter().enumerate() {
            positions[slot] = position;
        }
        for slot in &mut left_out {
            *slot = positions[*slot];
        }
        let identity = left_out.iter().copied().eq(0..needed.len())
            && full_right.is_some_and(|n| right_out.iter().copied().eq(0..n));
        let projection = (!identity).then_some((left_out, right_out));
        rewrites.push((
            input.project(&needed).map_err(ExecError::from)?,
            output,
            projection,
        ));
    }
    // Commit only after every probe key resolved, so a refused fold keeps the original chain.
    for (step, (input, output, projection)) in steps.iter_mut().zip(rewrites.into_iter().rev()) {
        match step {
            StreamStep::ElidedJoinProject {
                left_indices,
                output_schema,
                ..
            } => {
                *left_indices = projection.map(|(left, _)| left);
                *output_schema = output;
            }
            StreamStep::HashJoinProbe {
                probe_schema,
                output_schema,
                output_projection,
                ..
            } => {
                *probe_schema = input;
                *output_schema = output;
                *output_projection = projection;
            }
            _ => unreachable!(),
        }
    }
    if let Some(original) = &spec.projection {
        for slot in &mut needed {
            *slot = original[*slot];
        }
    }
    Ok((!needed.iter().copied().eq(0..spec.schema.len())).then_some(needed))
}

fn estimate_build_selectivity(
    build_rows: usize,
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> f64 {
    if build_rows == 0 {
        0.0
    } else {
        plan_base_rows(plan, ctx.catalog).map_or(RF_DEFAULT_SELECTIVITY, |base| {
            (build_rows as f64 / base.max(1) as f64).min(1.0)
        })
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Internal RF elision probe checks table source capability, build batches, and memory pool charge"
)]
fn try_build_elided_exact_rf(
    scan_table_source: Option<&Arc<dyn TableSource>>,
    scan_proj_schema: Option<&Schema>,
    keys: &[(usize, String)],
    right: &PhysicalPlan,
    right_key: &Expr,
    join_type: JoinType,
    build_batches: &[RowVector],
    join_metrics: &Arc<OperatorMetrics>,
    right_profile: &ExecutionProfileNode,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<BuiltJoin>, ExecError> {
    let (Some(ts), Some(scan_s), Some((_, p_col))) =
        (scan_table_source, scan_proj_schema, keys.first())
    else {
        return Ok(None);
    };
    if !ts.supports_unprojected_filters() {
        return Ok(None);
    }
    let Some(f) = scan_s.field_by_name(p_col) else {
        return Ok(None);
    };
    let build_rows: usize = build_batches.iter().map(RowVector::active_rows).sum();
    let est_sel = estimate_build_selectivity(build_rows, right, ctx);
    let mut charge = MemoryReservation::new(ctx.memory_pool.clone(), "RuntimeFilter");
    let Some(rf) = HashJoinTable::try_build_reserved_exact_rf(
        build_batches,
        right_key,
        join_type,
        p_col,
        &f.data_type,
        est_sel,
        join_metrics,
        &mut charge,
    )?
    else {
        return Ok(None);
    };
    if !ts.supports_exact_runtime_filter(&rf) {
        return Ok(None);
    }
    Ok(Some(BuiltJoin::ElidedExactRf {
        charge,
        rf: rf.with_producer_join_id(join_metrics.join_id),
        metrics: Arc::clone(join_metrics),
        right_profile: right_profile.clone(),
    }))
}

fn collect_join_advisory_filters(
    ht: &HashJoinTable,
    right: &PhysicalPlan,
    multiple_keys: bool,
    spec: &filter_lineage::JoinFilterSpec,
    scan_proj_schema: Option<&Schema>,
    ctx: &ExecutionContext<'_>,
) -> Vec<RuntimeFilter> {
    let join_id = ht.metrics.join_id;
    let mut filters = Vec::new();
    let Some(scan_s) = scan_proj_schema else {
        return filters;
    };
    if !spec.keys.is_empty() {
        let rows = ht.build_batch.num_rows;
        let sel = estimate_build_selectivity(rows, right, ctx);
        // Separate key filters cannot exploit joint selectivity through an aggregation.
        // Avoid constructing them for an unreduced grouped build.
        if (multiple_keys && !spec.grouped)
            || rows == 0
            || (plan_has_filter_or_reduction(right) && sel < RF_MAX_SELECTIVITY)
        {
            for (i, name) in &spec.keys {
                let Some(field) = scan_s.field_by_name(name) else {
                    continue;
                };
                if let Some(filter) = ht.build_runtime_filter_at(*i, name, &field.data_type, sel) {
                    filters.push(filter.with_producer_join_id(join_id).advisory());
                }
            }
        }
    }
    for rb in &spec.residual_bounds {
        let Some(field) = scan_s.field_by_name(&rb.scan_col) else {
            continue;
        };
        if let Some(filter) =
            ht.build_residual_bound_rf(rb.build_col_idx, rb.op, &rb.scan_col, &field.data_type)
        {
            filters.push(filter.with_producer_join_id(join_id).advisory());
        }
    }
    filters
}

/// If an earlier inner (or semi) join has already restricted the probe key, every
/// matching row of this inner build has that membership too. Reuse the completed
/// filter's shared payload; the original joins still check equality and multiplicity.
fn sibling_filters(
    nodes: &[&PhysicalPlan],
    built: &[Option<BuiltJoin>],
    spec: &filter_lineage::JoinFilterSpec,
    scan: Option<&Schema>,
    incoming: &[RuntimeFilter],
    ctx: &ExecutionContext<'_>,
) -> Vec<RuntimeFilter> {
    let Some(scan) = scan else { return Vec::new() };
    let PhysicalPlan::HashJoin {
        right,
        on,
        null_equals_null,
        join_type: JoinType::Inner | JoinType::LeftSemi,
        ..
    } = nodes[spec.rev_idx]
    else {
        return Vec::new();
    };
    let schema = right.schema();
    if !on
        .iter()
        .all(|(_, r)| goose_function::expr_is_infallible(r, Some(&schema)))
    {
        return Vec::new();
    }
    let mut filters = Vec::new();
    for (i, name) in &spec.keys {
        if null_equals_null.get(*i) == Some(&true) {
            continue;
        }
        let Some(slot) = filter_lineage::column_index(&on[*i].1, &schema) else {
            continue;
        };
        if scan.fields.iter().filter(|f| &f.name == name).count() != 1
            || !scan
                .field_by_name(name)
                .is_some_and(|f| f.data_type == schema.field(slot).data_type)
        {
            continue;
        }
        let Some(dest) = filter_lineage::sibling_column(right, slot, ctx) else {
            continue;
        };
        for rf in incoming.iter().filter(|rf| {
            rf.is_advisory()
                && &rf.column_name == name
                && rf.estimated_selectivity < RF_MAX_SELECTIVITY
        }) {
            let mut routed = rf.clone().advisory();
            routed.column_name.clone_from(&dest);
            filters.push(routed);
        }
        for (node, built) in nodes[..spec.rev_idx].iter().zip(built) {
            if !matches!(
                node,
                PhysicalPlan::HashJoin {
                    join_type: JoinType::Inner | JoinType::LeftSemi,
                    ..
                }
            ) {
                continue;
            }
            let previous = match built {
                Some(BuiltJoin::Full { filters, .. }) => filters.as_slice(),
                Some(BuiltJoin::ElidedExactRf { rf, .. }) => std::slice::from_ref(rf),
                _ => continue,
            };
            for rf in previous.iter().filter(|rf| {
                &rf.column_name == name && rf.estimated_selectivity < RF_MAX_SELECTIVITY
            }) {
                let mut routed = rf.clone().advisory();
                routed.column_name.clone_from(&dest);
                filters.push(routed);
            }
        }
    }
    filters
}

/// Follow the input a pinned hash table will probe. Blocking operators below it can
/// materialize output before emitting their first row, including lazily initialized CTEs.
/// A sibling build or an unused CTE definition has its own execution lifetime.
#[stacksafe::stacksafe]
fn probe_may_read_spill(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::WithCtes { body, .. } => probe_may_read_spill(body),
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Expand { input, .. }
        | PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::OrderedProducer { input } => probe_may_read_spill(input),
        PhysicalPlan::Union { inputs, .. } => inputs.iter().any(probe_may_read_spill),
        PhysicalPlan::HashJoin {
            build_side: crate::planner::BuildSide::Right,
            join_type,
            left,
            ..
        } if !join_type.appends_subquery_value() => probe_may_read_spill(left),
        PhysicalPlan::Window { input, .. } if super::steps::streams_row_numbers(plan) => {
            probe_may_read_spill(input)
        }
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. } => false,
        // An exchange without a streaming override can replay buffered input.
        PhysicalPlan::ExchangeSource { .. }
        | PhysicalPlan::CteRef { .. }
        | PhysicalPlan::Sort { .. }
        | PhysicalPlan::TopN { .. }
        | PhysicalPlan::Window { .. }
        | PhysicalPlan::HashAgg { .. }
        | PhysicalPlan::Distinct { .. }
        | PhysicalPlan::HashJoin { .. }
        | PhysicalPlan::AsofJoin { .. }
        | PhysicalPlan::SetOperation { .. }
        | PhysicalPlan::Exchange { .. }
        | PhysicalPlan::Sink { .. } => true,
    }
}

fn build_one_join(
    node: &PhysicalPlan,
    spec: &filter_lineage::JoinFilterSpec,
    scan_proj_schema: Option<&Schema>,
    scan_table_source: Option<&Arc<dyn TableSource>>,
    mut build_filters: Vec<RuntimeFilter>,
    release_redundant_keys: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BuiltJoin, ExecError> {
    let keys = &spec.keys;
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        on,
        null_equals_null,
        filter,
        output_projection,
        schema,
        ..
    } = node
    else {
        unreachable!()
    };
    let join_metrics = OperatorMetrics::new_join();
    ctx.register_flow_plan(node, &join_metrics);
    for rf in &mut build_filters {
        rf.producer_join_id.get_or_insert(join_metrics.join_id);
    }
    let left_schema = left.schema();
    let right_schema = right.schema();
    let (probe_keys, build_keys): (Vec<Expr>, Vec<Expr>) = on
        .iter()
        .map(|(l, r)| coerce_join_key(l, &left_schema, r, &right_schema))
        .unzip();
    let right_output_indices = if filter.is_none() {
        if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
            Some(&[][..])
        } else {
            output_projection.as_ref().map(|(_, r)| r.as_slice())
        }
    } else {
        None
    };
    let grace_spill_rt = ctx.spill_runtime.as_ref().filter(|_| {
        can_grace_spill(
            *join_type,
            on,
            &left_schema,
            &right_schema,
            &probe_keys,
            &build_keys,
        )
    });

    // A resident build stays pinned while drivers read the probe and pass batches downstream.
    // Leave those batches room to run when spilling the build is an available alternative.
    let build_pool = ctx.memory_pool.as_ref().map(|pool| {
        if grace_spill_rt.is_none() || !pool.is_bounded() {
            return pool.clone();
        }
        let available = pool.available_bytes();
        let probe_work = left_schema
            .nominal_row_bytes()
            .saturating_add(schema.nominal_row_bytes())
            .saturating_mul(ctx.config.batch_size)
            .saturating_mul(ctx.config.num_drivers);
        // Published build tables stay pinned across the probe subtree, including any
        // intermediate input it materializes before producing a row.
        const MIN_DOWNSTREAM_HEADROOM_DIVISOR: usize = 10;
        const MAX_PROBE_HEADROOM_DIVISOR: usize = 4;
        let replay_floor = if probe_may_read_spill(left) {
            available / MIN_DOWNSTREAM_HEADROOM_DIVISOR
        } else {
            0
        };
        let headroom = probe_work.clamp(replay_floor, available / MAX_PROBE_HEADROOM_DIVISOR);
        pool.child(available.saturating_sub(headroom))
    });

    let spill_filter = grace_spill_rt.and_then(|_| {
        let scan = scan_proj_schema?;
        // Each routed key has been proven safe across the intervening nodes.
        // Do not bypass errors from another key expression by pruning its rows.
        if !probe_keys
            .iter()
            .all(|e| goose_function::expr_is_infallible(e, Some(&left_schema)))
        {
            return None;
        }
        spec.keys.iter().find_map(|(index, name)| {
            SpillKeyRange::new(
                *index,
                scan.field_by_name(name)?,
                &build_keys[*index].data_type(&right_schema).ok()?,
            )
        })
    });
    // Exact-RF Semi-Join Build+Probe Elision:
    // When the scan TableSource guarantees exact enforcement of exact bitset RFs,
    // 0 right-side columns are needed, no residual filter exists, and (for Inner) build keys
    // are strictly unique, skip allocating the hash table / build_batch and elide probe!
    let zero_right_cols = matches!(join_type, JoinType::LeftSemi)
        || output_projection
            .as_ref()
            .is_some_and(|(_, r)| r.is_empty())
        || right_schema.is_empty();
    let can_elide = !null_equals_null.iter().any(|&flag| flag)
        && !keys.is_empty()
        && filter.is_none()
        && on.len() == 1
        && matches!(join_type, JoinType::Inner | JoinType::LeftSemi)
        && zero_right_cols;

    let spilled_membership = scan_table_source
        .filter(|s| {
            can_elide
                && right_schema.len() == 1
                && matches!(build_keys.as_slice(), [Expr::Column { .. }])
                && s.supports_unprojected_filters()
        })
        .zip(spill_filter.as_deref());
    let finish_spill = |build_readers: Vec<Option<Box<dyn SpillFileReader>>>,
                        right_profile|
     -> exn::Result<BuiltJoin, ExecError> {
        if let Some((source, range)) = spilled_membership {
            let start = Instant::now();
            let mut charge =
                MemoryReservation::new(ctx.memory_pool.clone(), "GraceExactMembership");
            if let Some((rf, rows)) = range.exact_spilled_membership(
                &build_readers,
                *join_type == JoinType::Inner,
                &mut charge,
                || ctx.check_cancelled(),
            )? {
                if source.supports_exact_runtime_filter(&rf) {
                    join_metrics.add_rows_in(rows as u64);
                    join_metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
                    return Ok(BuiltJoin::ElidedExactRf {
                        charge,
                        rf: rf.with_producer_join_id(join_metrics.join_id),
                        metrics: Arc::clone(&join_metrics),
                        right_profile,
                    });
                }
            }
        }
        Ok(BuiltJoin::GraceSpilled(GraceSpilledJoin {
            filter: spill_filter
                .as_ref()
                .map(|f| f.finish(join_metrics.join_id)),
            build_readers,
            metrics: Arc::clone(&join_metrics),
            right_profile,
            probe_keys: probe_keys.clone(),
            build_keys: build_keys.clone(),
        }))
    };
    let (mut build_batches, right_prof, grace_writers, mut input_charge) =
        if let Some(spill_rt) = grace_spill_rt {
            let collector = Arc::new(
                GraceBuildCollector::new(
                    build_keys.clone(),
                    Arc::clone(spill_rt),
                    Arc::clone(&join_metrics),
                    build_pool.clone(),
                    right_schema
                        .nominal_row_bytes()
                        .saturating_mul(ctx.config.morsel_size),
                    ctx.config.num_drivers,
                )
                .with_spill_filter(spill_filter.clone()),
            );
            let registration = build_pool
                .as_ref()
                .map(|pool| pool.spill_arbiter.register(&collector));
            let right_pipe = run_pipeline_with_filters(
                right,
                PipelineSinkKind::GraceBuild(Arc::clone(&collector)),
                ctx,
                build_filters,
            )?;
            drop(registration);
            let outcome = Arc::try_unwrap(collector)
                .map_err(|_| ExecError::internal("GraceBuildCollector still referenced"))?
                .into_outcome()?;
            match outcome {
                GraceBuildOutcome::Spilled(build_readers) => {
                    return finish_spill(build_readers, right_pipe.profile);
                }
                GraceBuildOutcome::InMemory {
                    batches,
                    writers,
                    reservation,
                } => (
                    batches,
                    right_pipe.profile,
                    Some(writers),
                    Some(reservation),
                ),
            }
        } else if build_filters.is_empty() {
            let (batches, prof) = execute_node(right, ctx, &mut None)?;
            (batches, prof, None, None)
        } else {
            let result =
                run_pipeline_with_filters(right, PipelineSinkKind::Collect, ctx, build_filters)?;
            let GlobalSinkResult::Batches(batches) = result.sink_result else {
                unreachable!()
            };
            (batches.into_batches()?, result.profile, None, None)
        };

    if can_elide {
        if let Some(elided) = try_build_elided_exact_rf(
            scan_table_source,
            scan_proj_schema,
            keys,
            right,
            &on[0].1,
            *join_type,
            &build_batches,
            &join_metrics,
            &right_prof,
            ctx,
        )? {
            return Ok(elided);
        }
    }

    let build_rows: usize = build_batches.iter().map(RowVector::active_rows).sum();
    // Retain a fallback copy of `build_batches` only when Grace spill is armed on a
    // bounded memory pool (the only case where `build_with_input_charge` can return
    // `MemoryLimitExceeded` and spill). Otherwise move `build_batches` directly so
    // `build_with_input_charge` frees raw input buffers before allocating the lookup table.
    let retain_for_grace =
        grace_writers.is_some() && build_pool.as_ref().is_some_and(|pool| pool.is_bounded());
    let build_input = if retain_for_grace {
        build_batches.clone()
    } else {
        std::mem::take(&mut build_batches)
    };
    let build_result = {
        let _flow_op = crate::flow::enter_op(&join_metrics);
        let _span = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Compute {
            operator: "HashJoinBuild",
            instance: Some(join_metrics.profile_id()),
            rows: build_rows,
        });
        HashJoinTable::build_with_input_charge(
            build_input,
            Arc::new(right_schema),
            &build_keys,
            *join_type,
            right_output_indices,
            Arc::clone(&join_metrics),
            ctx.config.num_drivers,
            build_pool,
            input_charge.as_mut(),
            null_equals_null,
        )
    };
    let mut ht = match build_result {
        Ok(table) => {
            drop(build_batches);
            drop(input_charge);
            table
        }
        Err(err)
            if err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                && grace_writers.is_some()
                && retain_for_grace =>
        {
            let writers = grace_writers.expect("grace writers present");
            for batch in build_batches {
                writers.write_batch(batch)?;
            }
            let build_readers = writers.finish()?;
            drop(input_charge);
            return finish_spill(build_readers, right_prof);
        }
        Err(err) => return Err(err),
    };
    let filters = {
        let _flow_op = crate::flow::enter_op(&join_metrics);
        collect_join_advisory_filters(&ht, right, on.len() > 1, spec, scan_proj_schema, ctx)
    };
    // Free redundant build key vectors immediately whenever no adjacent join's
    // `preceding_build_key` pass will later build a runtime filter from `table.keys`.
    if release_redundant_keys {
        if let Ok(probe_types) = probe_keys
            .iter()
            .map(|e| e.data_type(&left_schema))
            .collect::<Result<Vec<_>, _>>()
        {
            ht.release_redundant_keys(&probe_types);
        }
    }
    Ok(BuiltJoin::Full {
        table: Arc::new(ht),
        right_profile: right_prof,
        filters,
    })
}

fn full_join_step(
    node: &PhysicalPlan,
    table: Arc<HashJoinTable>,
    right_profile: ExecutionProfileNode,
    ctx: &ExecutionContext<'_>,
    filtered: Option<bool>,
) -> StreamStep {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        on,
        filter,
        schema,
        output_projection,
        ..
    } = node
    else {
        unreachable!()
    };
    let left_schema = left.schema();
    let right_schema = right.schema();
    let probe_keys: Vec<Expr> = on
        .iter()
        .map(|(l, r)| coerce_join_key(l, &left_schema, r, &right_schema).0)
        .collect();
    StreamStep::HashJoinProbe {
        table,
        probe_keys,
        residual_filter: filter.clone(),
        probe_schema: left_schema,
        output_schema: Arc::new(schema.clone()),
        output_projection: output_projection.clone(),
        batch_size: ctx.config.batch_size,
        name: match filtered {
            Some(applied) => format!("HashJoinExec ({join_type}, build scan filtered={applied})"),
            None => format!("HashJoinExec ({join_type})"),
        },
        right_profile,
    }
}

/// Resume a regular join from captured candidates before consuming its witness subtree.
pub(super) fn join_materialized_probe<'plan>(
    node: &PhysicalPlan,
    source: PipelineSource<'plan>,
    filters: Option<Vec<RuntimeFilter>>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'plan>, Option<StreamStep>), ExecError> {
    let filtered = filters.as_ref().map(|f| !f.is_empty());
    let built = build_one_join(
        node,
        &Default::default(),
        None,
        None,
        filters.unwrap_or_default(),
        true,
        ctx,
    )?;
    attach_built_join(node, built, source, &mut Vec::new(), filtered, ctx)
}

fn attach_built_join<'plan>(
    node: &PhysicalPlan,
    built: BuiltJoin,
    source: PipelineSource<'plan>,
    probe_steps: &mut Vec<StreamStep>,
    filtered: Option<bool>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'plan>, Option<StreamStep>), ExecError> {
    match built {
        BuiltJoin::Full {
            table,
            right_profile,
            ..
        } => Ok((
            source,
            Some(full_join_step(node, table, right_profile, ctx, filtered)),
        )),
        BuiltJoin::GraceSpilled(spilled) => {
            let probe = GraceProbeInput::Decomposed(Box::new(source), std::mem::take(probe_steps));
            Ok((execute_grace_join_step(node, probe, spilled, ctx)?, None))
        }
        BuiltJoin::ElidedExactRf { .. } => unreachable!("no scan filter requested"),
    }
}

fn execute_grace_join_step(
    node: &PhysicalPlan,
    probe_input: GraceProbeInput<'_>,
    spilled: GraceSpilledJoin,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        null_equals_null,
        filter,
        schema,
        output_projection,
        ..
    } = node
    else {
        unreachable!()
    };
    let spill_rt = Arc::clone(
        ctx.spill_runtime
            .as_ref()
            .expect("GraceSpilled requires SpillRuntime"),
    );
    let probe_schema = Arc::new(left.schema());
    let build_schema = Arc::new(right.schema());
    let probe_writers = Arc::new(GracePartitionWriters::new(
        "grace_probe",
        spilled.probe_keys.clone(),
        Arc::clone(&spill_rt),
        Arc::clone(&spilled.metrics),
        0,
        spilled.build_readers.len(),
    ));
    let left_pipe = match probe_input {
        GraceProbeInput::Plan(plan, mut filters) => {
            filters.extend(spilled.filter);
            run_pipeline_with_filters(
                plan,
                PipelineSinkKind::GracePartition(Arc::clone(&probe_writers)),
                ctx,
                filters,
            )?
        }
        GraceProbeInput::Decomposed(source, tail_steps) => run_decomposed_pipeline(
            *source,
            tail_steps,
            false,
            PipelineSinkKind::GracePartition(Arc::clone(&probe_writers)),
            ctx,
        )?,
    };
    let probe_readers = Arc::try_unwrap(probe_writers)
        .map_err(|_| ExecError::internal("Grace probe writers still referenced"))?
        .finish()?;
    let source = GraceSource {
        partitions: spilled
            .build_readers
            .into_iter()
            .zip(probe_readers)
            .filter(|(build, probe)| build.is_some() || probe.is_some())
            .collect(),
        join_type: *join_type,
        probe_schema,
        build_schema,
        output_schema: Arc::new(schema.clone()),
        probe_keys: spilled.probe_keys,
        build_keys: spilled.build_keys,
        null_equals_null: null_equals_null.clone(),
        residual_filter: filter.clone(),
        output_projection: output_projection.clone(),
        metrics: spilled.metrics.clone(),
        spill_runtime: spill_rt,
    };
    Ok(PipelineSource::Grace {
        source: Box::new(source),
        profile: Box::new(ExecutionProfileNode {
            metrics: Default::default(),
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: spilled.metrics.join_id,
                ..Default::default()
            },
            operator: format!("HashJoinExec ({join_type}, grace-spill)"),
            children: vec![left_pipe.profile, spilled.right_profile],
        }),
    })
}

fn build_scan_source(
    spec: &TableScanSpec,
    steps: &mut Vec<StreamStep>,
    mut runtime_filters: Vec<RuntimeFilter>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    if let Some(set) = spec.key_set.as_deref() {
        let filter = RuntimeFilter::from_exchange_keys(spec.schema.field(set.slot), set);
        // Local join IDs start at one. Zero marks a completed exchange in scan feedback.
        runtime_filters.push(filter.with_producer_join_id(0).advisory());
    }
    let _deadline = ctx.config.query_deadline.enter();
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_scan(spec, &metrics);
    let _flow_op = crate::flow::enter_op(&metrics);
    let ts = ctx.catalog.get(&spec.table_name).ok_or_else(|| {
        ExecError::table_not_found(format!("Table '{}' not found in catalog", spec.table_name))
    })?;
    let effective_proj = if ts.supports_unprojected_filters() {
        fold_elided_join_projections(spec, steps)?
    } else {
        spec.projection.clone()
    };
    // Sources may expose extra columns only when a projection is explicit.
    let visible = (ts.schema().len() != spec.schema.len())
        .then(|| (0..spec.schema.len()).collect::<Vec<_>>());
    let shared_projection = spec.projection.as_deref().or(visible.as_deref());

    let has_filters = !spec.filters.is_empty() || !runtime_filters.is_empty();
    let projection = effective_proj.as_deref().or(visible.as_deref());
    // Only the committed exchange domain and static predicates are shared
    // across shards. Keep them together for scan sizing and ownership.
    runtime_filters.sort_by_key(|rf| rf.producer_join_id != Some(0));
    let shared_count = runtime_filters.partition_point(|rf| rf.producer_join_id == Some(0));
    let shared_filters = &runtime_filters[..shared_count];
    let (morsel_size, target_drivers) = match &ctx.stage_split_policy {
        Some(policy) => (
            ExecutionConfig::morsel_size_for_policy(
                policy,
                &spec.schema,
                shared_projection,
                !spec.filters.is_empty() || !shared_filters.is_empty(),
            ),
            policy.target_drivers.max(1),
        ),
        None => (
            ctx.config
                .effective_morsel_size(&spec.schema, projection, has_filters),
            ctx.config.num_drivers.max(1),
        ),
    };
    let (mut morsels, scan_stats) =
        if ctx.worker_shard.is_none() && ctx.stage_split_policy.is_none() {
            ts.plan_local_morsels(
                projection,
                &spec.filters,
                &runtime_filters,
                morsel_size,
                target_drivers,
            )
        } else {
            ts.plan_morsels_for_drivers(
                projection,
                &spec.filters,
                &runtime_filters,
                morsel_size,
                target_drivers,
            )
            .map(|(morsels, stats)| (ScanMorsels::Fixed(morsels), stats))
        }
        .map_err(ExecError::from_io)?;
    let mut name = format!("MorselScanExec ({})", spec.table_name);
    if !runtime_filters.is_empty() {
        let routed = runtime_filters
            .iter()
            .map(|rf| {
                let kind = match &rf.kind {
                    RuntimeFilterKind::Empty => "empty",
                    RuntimeFilterKind::Int32 {
                        exact_bitset: Some(_),
                        ..
                    }
                    | RuntimeFilterKind::Int64 {
                        exact_bitset: Some(_),
                        ..
                    } => "exact",
                    RuntimeFilterKind::Int32 { bloom: Some(_), .. }
                    | RuntimeFilterKind::Int64 { bloom: Some(_), .. }
                    | RuntimeFilterKind::Utf8 { .. } => "bloom",
                    _ => "range",
                };
                format!("{} {kind}", rf.column_name)
            })
            .collect::<Vec<_>>()
            .join(", ");
        name.push_str(&format!(" [runtime filters: {routed}]"));
    }
    let rf_meta = RfMeta::applied(&runtime_filters);
    if let Some((shard, width)) = ctx.worker_shard {
        let ScanMorsels::Fixed(fixed) = &mut morsels else {
            unreachable!("Distributed scans plan indexed morsels");
        };
        let ring = ctx
            .stage_split_policy
            .as_ref()
            .map(|p| p.worker_ring.as_ref())
            .unwrap_or_default();
        let shared_cache = ctx
            .stage_split_policy
            .as_ref()
            .is_some_and(|p| p.all_loopback)
            && ts.host_page_cache();
        // On one host, native file owners share the kernel page cache. Scan-only
        // stages have identical split lists and can stripe their morsels directly.
        let needs_inventory = !shared_cache || !ctx.stage_can_subdivide_scan_ranges;
        let mut placements = None;
        if needs_inventory
            && width > 1
            && !ring.is_empty()
            && !fixed.is_empty()
            && ts.prefers_cache_affinity()
        {
            if ring.len() != width {
                return Err(exn::Exn::new(ExecError::internal(
                    "Scan affinity ring does not match the stage width",
                )));
            }
            // Only a committed exchange filter is shared by every shard. A
            // worker-local build may prune a different set of row groups. Price
            // the common storage ranges, then retain each owner's surviving work.
            let row_bytes = spec.schema.nominal_row_bytes().max(1);
            let shared_inventory;
            let splits = if shared_count < runtime_filters.len() || projection != shared_projection
            {
                (shared_inventory, _) = ts
                    .plan_morsels_for_drivers(
                        shared_projection,
                        &spec.filters,
                        shared_filters,
                        morsel_size,
                        target_drivers,
                    )
                    .map_err(ExecError::from_io)?;
                &shared_inventory
            } else {
                &*fixed
            };
            placements = super::affinity::Placements::inventory(
                splits,
                row_bytes,
                width,
                ctx.stage_can_subdivide_scan_ranges,
                ctx.memory_pool.clone(),
            )?;
        }
        if let Some(placements) = placements {
            placements.retain(fixed, ring, shard, shared_cache)?;
        } else if width > 1 {
            let mut index = 0;
            fixed.retain(|_| {
                let keep = index % width == shard;
                index += 1;
                keep
            });
        }
    }
    let needs_stream_rf = !runtime_filters.is_empty()
        && (!ts.supports_unprojected_filters()
            || matches!(&morsels, ScanMorsels::Fixed(fixed) if matches!(fixed.first(), Some(IoMorsel::Memory(_)))));
    if needs_stream_rf {
        let rf_names: Vec<String> = runtime_filters
            .iter()
            .map(|r| r.column_name.clone())
            .collect();
        steps.insert(
            0,
            StreamStep::RuntimeFilter {
                filters: Arc::new(runtime_filters),
                metrics: OperatorMetrics::new_arc(),
                name: format!("RuntimeFilterExec ([{}])", rf_names.join(", ")),
            },
        );
    }
    if let ScanMorsels::Fixed(fixed) = &morsels {
        ts.arm_morsels(fixed);
    }
    // Weight exactly the ranges retained by file, Bloom, page, runtime and shard pruning.
    let scan_pass = ctx.scan_occurrences.as_ref().map(|scans| {
        scans.open(
            std::ptr::from_ref(spec) as usize,
            &ctx.config.scan_byte_budget,
            || match &morsels {
                ScanMorsels::Fixed(fixed) => fixed.iter().try_fold(0_u64, |sum, range| {
                    sum.checked_add(range.planned_scan_bytes()?)
                }),
                ScanMorsels::Deferred(_) => None,
            },
        )
    });
    let report_scan_stats = ctx.worker_shard.is_none_or(|(wid, _)| wid == 0);
    if report_scan_stats {
        metrics.add_bytes_scanned(scan_stats.bytes_scanned);
        metrics.add_pruned_row_groups(scan_stats.pruned_row_groups as u64);
        metrics.add_pruned_files(scan_stats.pruned_files as u64);
    }
    let scan_output_schema = match projection {
        Some(indices) => Arc::new(spec.schema.project(indices).map_err(ExecError::from)?),
        None => Arc::new(spec.schema.clone()),
    };
    Ok(PipelineSource::Table {
        scan_table: spec.table_name.clone(),
        scan_pass,
        rf_meta,
        source: Arc::clone(ts),
        morsels,
        output_schema: scan_output_schema,
        metrics,
        name,
    })
}

pub(super) struct UnionSemiFilterSpec {
    pub(super) tables: Vec<Arc<HashJoinTable>>,
    pub(super) src_key_slots: Vec<usize>,
}

/// Detects a chain of 2+ `Left` joins sharing identical probe keys (from `source_plan`)
/// followed by an infallible `Filter` containing a conjunct that depends solely on
/// those joins' build-side columns and rejects the all-NULL (all-unmatched) case.
/// Every surviving probe row must match at least one of the collected build tables.
fn detect_disjunctive_left_semi_filter(
    source_plan: &PhysicalPlan,
    rev_nodes: &[&PhysicalPlan],
    built_joins: &[Option<BuiltJoin>],
) -> Option<UnionSemiFilterSpec> {
    if !matches!(
        source_plan,
        PhysicalPlan::HashAgg {
            mode: HashAggMode::Single,
            default_groups,
            ..
        } if default_groups.is_empty()
    ) {
        return None;
    }
    let mut cur_schema = source_plan.schema();
    let mut origin: Vec<Option<usize>> = (0..cur_schema.len()).map(Some).collect();
    let mut from_left_build: Vec<Option<usize>> = vec![None; cur_schema.len()];
    let mut left_joins: Vec<(Arc<HashJoinTable>, Option<Vec<usize>>)> = Vec::new();

    for (rev_idx, node) in rev_nodes.iter().enumerate() {
        match node {
            PhysicalPlan::Project { exprs, schema, .. } => {
                if !exprs
                    .iter()
                    .all(|e| goose_function::expr_is_infallible(e, Some(&cur_schema)))
                {
                    return None;
                }
                let mut next_origin = Vec::with_capacity(exprs.len());
                let mut next_from_build = Vec::with_capacity(exprs.len());
                for e in exprs {
                    let slot = goose_ir::properties::direct_slot(e, &cur_schema);
                    next_origin.push(slot.and_then(|s| origin[s]));
                    next_from_build.push(slot.and_then(|s| from_left_build[s]));
                }
                origin = next_origin;
                from_left_build = next_from_build;
                cur_schema = schema.clone();
            }
            PhysicalPlan::HashJoin {
                join_type: JoinType::Left,
                on,
                null_equals_null,
                filter: None,
                schema,
                output_projection,
                ..
            } if !on.is_empty() && null_equals_null.iter().all(|&n| !n) => {
                let Some(BuiltJoin::Full { table, .. }) = &built_joins[rev_idx] else {
                    return None;
                };
                let key_slots: Option<Vec<usize>> = on
                    .iter()
                    .map(|(l, _)| {
                        goose_ir::properties::direct_slot(l, &cur_schema).and_then(|s| origin[s])
                    })
                    .collect();
                let join_idx = left_joins.len();
                left_joins.push((Arc::clone(table), key_slots));
                let mut next_origin = Vec::with_capacity(schema.len());
                let mut next_from_build = Vec::with_capacity(schema.len());
                for slot in 0..schema.len() {
                    let (l, _) = crate::planner::properties::join_input_slots(
                        slot,
                        cur_schema.len(),
                        output_projection.as_ref(),
                    );
                    match l {
                        Some(i) => {
                            next_origin.push(origin[i]);
                            next_from_build.push(from_left_build[i]);
                        }
                        None => {
                            next_origin.push(None);
                            next_from_build.push(Some(join_idx));
                        }
                    }
                }
                origin = next_origin;
                from_left_build = next_from_build;
                cur_schema = schema.clone();
            }
            PhysicalPlan::Filter { predicate, .. } => {
                if !goose_function::expr_is_infallible(predicate, Some(&cur_schema)) {
                    return None;
                }
                if left_joins.len() >= 2 {
                    let conjuncts = goose_ir::split_conjunction(predicate.clone());
                    for conjunct in conjuncts {
                        if !goose_function::expr_is_infallible(&conjunct, Some(&cur_schema)) {
                            continue;
                        }
                        // Only allow pure deterministic functions when probing the all-NULL case.
                        let has_non_pure_fn = conjunct.any_expr(&mut |e| {
                            matches!(
                                e,
                                Expr::ScalarFunction { func, .. }
                                    if !matches!(func, goose_ir::ScalarFunc::Coalesce)
                            )
                        });
                        if has_non_pure_fn {
                            continue;
                        }
                        let mut refs = std::collections::HashSet::new();
                        conjunct.referenced_keys_in(&cur_schema, &mut refs);
                        if refs.is_empty() {
                            continue;
                        }
                        let mut used_indices: Vec<usize> = Vec::new();
                        let mut all_from_left_builds = true;
                        for k in &refs {
                            let Some(join_idx) = cur_schema
                                .index_of_key(k)
                                .and_then(|idx| from_left_build[idx])
                            else {
                                all_from_left_builds = false;
                                break;
                            };
                            if !used_indices.contains(&join_idx) {
                                used_indices.push(join_idx);
                            }
                        }
                        if !all_from_left_builds || used_indices.len() < 2 {
                            continue;
                        }
                        used_indices.sort_unstable();
                        let mut shared_key_slots: Option<&Vec<usize>> = None;
                        let mut keys_match = true;
                        for &join_idx in &used_indices {
                            let Some(keys) = left_joins[join_idx].1.as_ref() else {
                                keys_match = false;
                                break;
                            };
                            if let Some(prev) = shared_key_slots {
                                if prev != keys {
                                    keys_match = false;
                                    break;
                                }
                            } else {
                                shared_key_slots = Some(keys);
                            }
                        }
                        let Some(src_key_slots) = shared_key_slots.filter(|_| keys_match) else {
                            continue;
                        };
                        let null_cols: Vec<Arc<Vector>> = cur_schema
                            .fields
                            .iter()
                            .map(|f| Arc::new(Vector::new_null(f.data_type.clone(), 1)))
                            .collect();
                        let Ok(null_row) =
                            RowVector::new_with_rows(Arc::new(cur_schema.clone()), null_cols, 1)
                        else {
                            continue;
                        };
                        if crate::expr_eval::eval_filter(&conjunct, &null_row)
                            .is_ok_and(|sel| sel.active_count() == 0)
                        {
                            let mut tables: Vec<Arc<HashJoinTable>> = used_indices
                                .into_iter()
                                .map(|idx| Arc::clone(&left_joins[idx].0))
                                .collect();
                            tables.sort_by_key(|t| t.build_batch.num_rows);
                            return Some(UnionSemiFilterSpec {
                                tables,
                                src_key_slots: src_key_slots.clone(),
                            });
                        }
                    }
                }
            }
            _ => return None,
        }
    }
    None
}

fn build_pipeline_source<'plan>(
    plan: &'plan PhysicalPlan,
    steps: &mut Vec<StreamStep>,
    runtime_filters: Vec<RuntimeFilter>,
    grouped: Option<&std::collections::HashMap<String, String>>,
    rank: Option<(usize, &[SortExpr])>,
    semi_filter: Option<UnionSemiFilterSpec>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'plan>, ExecError> {
    match plan {
        PhysicalPlan::Scan { spec } => build_scan_source(spec, steps, runtime_filters, ctx),
        PhysicalPlan::Values { schema, rows } => {
            let (worker, workers) = ctx.worker_shard.unwrap_or((0, 1));
            let rows: Vec<_> = rows.iter().skip(worker).step_by(workers.max(1)).collect();
            let mut batches = Vec::new();
            if !rows.is_empty() {
                let mut cols = Vec::with_capacity(schema.len());
                for (ci, f) in schema.fields.iter().enumerate() {
                    let scalars: Vec<_> = rows.iter().map(|r| r[ci].clone()).collect();
                    cols.push(Arc::new(
                        Vector::from_scalars(&f.data_type, &scalars)
                            .map_err(ExecError::from_vector)?,
                    ));
                }
                batches.push(
                    RowVector::new_with_rows(Arc::new(schema.clone()), cols, rows.len())
                        .map_err(ExecError::from_vector)?,
                );
            }
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            Ok(PipelineSource::Materialized {
                batches: buffer_batches(batches, ctx, &metrics, "Values")?,
                schema: schema.clone(),
                metrics,
                preserved_metrics: None,
                profile_kind: Kind::Values,
                rf_meta: Default::default(),
                name: "ValuesExec".to_string(),
                children_profiles: vec![],
            })
        }
        PhysicalPlan::EmptyRelation {
            produce_one_row,
            schema,
        } => {
            let batches = if *produce_one_row && ctx.worker_shard.is_none_or(|(id, _)| id == 0) {
                vec![
                    RowVector::new_with_rows(Arc::new(schema.clone()), vec![], 1)
                        .map_err(ExecError::from_vector)?,
                ]
            } else {
                vec![]
            };
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            Ok(PipelineSource::Materialized {
                batches: buffer_batches(batches, ctx, &metrics, "EmptyRelation")?,
                schema: schema.clone(),
                metrics,
                preserved_metrics: None,
                profile_kind: Kind::EmptyRelation,
                rf_meta: Default::default(),
                name: "EmptyRelationExec".to_string(),
                children_profiles: vec![],
            })
        }
        PhysicalPlan::ExchangeSource {
            exchange_id,
            schema,
            ..
        } => {
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            let stream = ctx
                .exchange_stream_override
                .as_ref()
                .map(|open| open(plan))
                .transpose()?
                .flatten();
            if let Some(stream) = stream {
                Ok(PipelineSource::ExchangeStream {
                    exchange_id: *exchange_id,
                    stream,
                    output_schema: Arc::new(schema.clone()),
                    metrics,
                    name: format!("ExchangeSourceExec ({exchange_id})"),
                })
            } else {
                let batches = ctx
                    .exchange_override
                    .as_ref()
                    .and_then(|f| f(plan))
                    .unwrap_or_default();
                Ok(PipelineSource::Materialized {
                    batches: buffer_batches(batches, ctx, &metrics, "ExchangeInput")?,
                    schema: schema.clone(),
                    metrics,
                    preserved_metrics: None,
                    profile_kind: Kind::ExchangeSource {
                        exchange_id: *exchange_id,
                    },
                    rf_meta: Default::default(),
                    name: format!("ExchangeSourceExec ({exchange_id})"),
                    children_profiles: vec![],
                })
            }
        }
        PhysicalPlan::Union { inputs, schema } if super::union_streams(plan) => Ok(
            PipelineSource::Union(inputs, Arc::new(schema.clone()), runtime_filters),
        ),
        PhysicalPlan::Union { inputs, schema } => {
            let (batches, profile) =
                filter_lineage::union(inputs, schema, &runtime_filters, ctx, &mut None)?;
            Ok(PipelineSource::replay(batches, schema.clone(), profile))
        }
        PhysicalPlan::AsofJoin { .. } => super::asof_join::build_source(plan, ctx),
        other => {
            let (batches, child_prof) = match other {
                PhysicalPlan::HashAgg {
                    default_key_positions,
                    default_groups,
                    input,
                    group_exprs,
                    aggr_exprs,
                    mode,
                    schema,
                } if default_groups.is_empty()
                    && (*mode == HashAggMode::Single
                        || (*mode == HashAggMode::Final && runtime_filters.is_empty())) =>
                {
                    let needed = compute_step_needed_cols(steps, schema);
                    let filters = runtime_filters
                        .into_iter()
                        .filter_map(|mut rf| {
                            if !rf.is_advisory() {
                                return None;
                            }
                            rf.column_name = grouped?.get(&rf.column_name)?.clone();
                            Some(rf)
                        })
                        .collect();
                    match execute_grouping_filtered(
                        GroupingRequest {
                            plan: Some(other),
                            input,
                            group_exprs: group_exprs.clone(),
                            aggr_exprs,
                            mode: mode.clone(),
                            schema,
                            default_groups,
                            default_key_positions,
                            operator: format!("HashAggExec ({mode:?})"),
                            needed_output_cols: needed.as_deref(),
                            positional_input: None,
                        },
                        ctx,
                        filters,
                        steps,
                        rank,
                        semi_filter,
                    )? {
                        super::grouping::GroupingOutput::Complete(rows, profile) => (rows, profile),
                        super::grouping::GroupingOutput::Pipeline(source, mut prefix) => {
                            prefix.append(steps);
                            *steps = prefix;
                            return Ok(source);
                        }
                    }
                }
                PhysicalPlan::Window {
                    input,
                    window_exprs,
                    partition_limit,
                    schema,
                    ..
                } if !super::steps::streams_row_numbers(other) => {
                    let post_filter = match steps.first() {
                        Some(StreamStep::Filter { op, .. })
                            if op.can_filter_final_groups(schema) =>
                        {
                            match steps.remove(0) {
                                StreamStep::Filter { op, name } => Some((op, name)),
                                _ => unreachable!(),
                            }
                        }
                        _ => None,
                    };
                    super::execute_window(
                        other,
                        input,
                        window_exprs,
                        *partition_limit,
                        schema,
                        post_filter,
                        ctx,
                    )?
                }
                _ => execute_node_stream(other, ctx, &mut None)?,
            };
            Ok(PipelineSource::replay(batches, other.schema(), child_prof))
        }
    }
}

pub(super) fn decompose_pipeline<'plan>(
    plan: &'plan PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    runtime_filters: Vec<RuntimeFilter>,
) -> exn::Result<(PipelineSource<'plan>, Vec<StreamStep>), ExecError> {
    decompose_for_sink(plan, ctx, runtime_filters, None)
}

fn decompose_for_sink<'plan>(
    plan: &'plan PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    mut runtime_filters: Vec<RuntimeFilter>,
    rank: Option<(usize, &[SortExpr])>,
) -> exn::Result<(PipelineSource<'plan>, Vec<StreamStep>), ExecError> {
    let mut plan = plan;
    let mut rev_nodes: Vec<&PhysicalPlan> = Vec::new();
    let mut preserved_build = None;
    let mut crossed_mark = false;
    loop {
        // A reversed semi join materializes its own probe side. Keep incoming
        // scan filters on the ordinary pipeline, including mandatory elisions.
        if runtime_filters.is_empty() && !crossed_mark {
            if let PhysicalPlan::HashJoin {
                build_side: crate::planner::BuildSide::Left(build),
                join_type,
                ..
            } = plan
            {
                use crate::planner::LeftBuild;
                let admitted = match build {
                    LeftBuild::Witness(spec) => super::witness::admitted(spec, ctx),
                    LeftBuild::Membership { replay_bytes, .. } => {
                        ctx.spill_runtime.is_none()
                            || ctx
                                .memory_pool
                                .as_ref()
                                .is_none_or(|p| *replay_bytes <= p.available_bytes() / 2)
                    }
                };
                if !admitted {
                    let _event = goose_ir::timeline::phase(
                        "candidate build fallback: insufficient headroom",
                    );
                }
                // An enclosing join that may itself publish selective filters while
                // its build runs below stays on the ordinary grouped pipeline. Plain
                // unfiltered dimension lookups (e.g. `nation` in TPC-H Q10) or
                // left outer joins do not emit selective filters onto the probe side
                // and should not block a grouped-probe membership filter.
                let nested_grouped = *join_type == JoinType::Inner
                    && rev_nodes.iter().any(|node| enclosing_join_may_filter(node));
                if admitted && !nested_grouped {
                    preserved_build = Some(build);
                    break;
                }
            }
        }
        if super::ordered_range(plan, ctx) {
            break;
        }
        if let Some(spec) = super::not_in::Spec::new(plan) {
            // Collect the membership subtree before an enclosing LIMIT can stop
            // reading it: the historical mark evaluates the whole probe input.
            if !runtime_filters.is_empty()
                || rev_nodes
                    .iter()
                    .any(|node| matches!(node, PhysicalPlan::Limit { .. }))
            {
                break;
            }
            // Keep the subquery mark on its original side of materialization.
            crossed_mark = true;
            rev_nodes.push(plan);
            plan = spec.left;
            continue;
        }
        match plan {
            PhysicalPlan::Window { input, .. } if super::steps::streams_row_numbers(plan) => {
                rev_nodes.push(plan);
                plan = input;
            }
            PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Unnest { input, .. }
            | PhysicalPlan::Expand { input, .. }
            | PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Limit { input, .. } => {
                rev_nodes.push(plan);
                plan = input;
            }
            PhysicalPlan::HashJoin {
                left, join_type, ..
            } if !join_type.appends_subquery_value() => {
                rev_nodes.push(plan);
                plan = left;
            }
            _ => break,
        }
    }

    rev_nodes.reverse();
    let has_join = rev_nodes
        .iter()
        .any(|node| matches!(node, PhysicalPlan::HashJoin { .. }));
    let grouped = (has_join || !runtime_filters.is_empty())
        .then(|| filter_lineage::grouped_columns(plan, ctx))
        .flatten();
    let (scan_proj_schema, scan_table_source) = match plan {
        PhysicalPlan::Scan { spec } => (
            Some(spec.projected_schema()),
            ctx.catalog.get(&spec.table_name),
        ),
        PhysicalPlan::Union { schema, .. } => (Some(schema.clone()), None),
        _ if grouped.is_some() => (Some(plan.schema()), None),
        _ => (None, None),
    };
    let join_specs = if has_join {
        filter_lineage::keys(plan, &rev_nodes, grouped.as_ref())
    } else {
        Vec::new()
    };

    let mut built_joins: Vec<Option<BuiltJoin>> = (0..rev_nodes.len()).map(|_| None).collect();
    let build_morsel_size = ctx.config.morsel_size as u64;
    let mut small_joins: Vec<&filter_lineage::JoinFilterSpec> = Vec::new();
    let mut large_joins: Vec<&filter_lineage::JoinFilterSpec> = Vec::new();
    for spec in &join_specs {
        let PhysicalPlan::HashJoin { right, .. } = rev_nodes[spec.rev_idx] else {
            unreachable!()
        };
        let is_small = plan_is_simple_single_stage(right)
            && plan_base_rows(right, ctx.catalog).is_some_and(|rows| rows <= build_morsel_size);
        if is_small {
            small_joins.push(spec);
        } else {
            large_joins.push(spec);
        }
    }
    let keep_keys_for_preceding = |rev_idx: usize| {
        ctx.spill_runtime.is_none()
            && rev_idx > 0
            && filter_lineage::preceding_build_key(rev_nodes[rev_idx - 1], rev_nodes[rev_idx], ctx)
                .is_some()
    };
    if !small_joins.is_empty() {
        let built = run_driver_tasks(
            small_joins.len(),
            "Missing parallel join build outcome",
            |j| {
                let spec = small_joins[j];
                let filters = sibling_filters(
                    &rev_nodes,
                    &[],
                    spec,
                    scan_proj_schema.as_ref(),
                    &runtime_filters,
                    ctx,
                );
                build_one_join(
                    rev_nodes[spec.rev_idx],
                    spec,
                    scan_proj_schema.as_ref(),
                    scan_table_source,
                    filters,
                    !keep_keys_for_preceding(spec.rev_idx),
                    ctx,
                )
            },
        )?;
        for (spec, join) in small_joins.iter().zip(built) {
            built_joins[spec.rev_idx] = Some(join);
        }
    }

    // Large multi-morsel builds saturate the persistent global pool internally without nesting.
    let build = |spec: &filter_lineage::JoinFilterSpec,
                 completed: &[Option<BuiltJoin>],
                 extra: Option<RuntimeFilter>| {
        let mut filters = sibling_filters(
            &rev_nodes,
            completed,
            spec,
            scan_proj_schema.as_ref(),
            &runtime_filters,
            ctx,
        );
        filters.extend(extra);
        build_one_join(
            rev_nodes[spec.rev_idx],
            spec,
            scan_proj_schema.as_ref(),
            scan_table_source,
            filters,
            !keep_keys_for_preceding(spec.rev_idx),
            ctx,
        )
    };
    let mut pending = large_joins.into_iter().peekable();
    while let Some(spec) = pending.next() {
        let mut incoming = None;
        // Grace can drop an upper table and rebuild it after replay. Only reuse
        // its membership when the original table will also check the final join.
        let next_idx = spec.rev_idx + 1;
        let target = rev_nodes
            .get(next_idx)
            .filter(|_| ctx.spill_runtime.is_none())
            .and_then(|next| {
                filter_lineage::preceding_build_key(rev_nodes[spec.rev_idx], next, ctx)
            });
        if let Some((field, source)) = target {
            // The early build still receives compatible filters from completed
            // siblings. A filter from the current unbuilt join is advisory.
            if let Some(next) = pending.next_if(|next| next.rev_idx == next_idx) {
                built_joins[next_idx] = Some(build(next, &built_joins, None)?);
            }
            match &built_joins[next_idx] {
                Some(BuiltJoin::Full { table, .. }) => {
                    let selectivity = plan_base_rows(source, ctx.catalog)
                        .map_or(1.0, |n| table.build_batch.num_rows as f64 / n.max(1) as f64);
                    if selectivity < RF_MAX_SELECTIVITY {
                        incoming = table
                            .build_runtime_filter_at(0, &field.name, &field.data_type, selectivity)
                            .map(|f| f.with_producer_join_id(table.metrics.join_id).advisory());
                    }
                }
                Some(BuiltJoin::ElidedExactRf { rf, .. })
                    if scan_proj_schema
                        .as_ref()
                        .and_then(|schema| schema.field_by_name(&rf.column_name))
                        .is_some_and(|source| source.data_type == field.data_type) =>
                {
                    // A widened probe can have a narrower exact bitset at its source scan.
                    let mut filter = rf.clone().advisory();
                    filter.column_name = field.name;
                    incoming = Some(filter);
                }
                _ => {}
            }
        }
        built_joins[spec.rev_idx] = Some(build(spec, &built_joins, incoming)?);
    }
    for (rev_idx, built) in built_joins.iter_mut().enumerate() {
        if let Some(BuiltJoin::Full { table, .. }) = built {
            if let Some(ht) = Arc::get_mut(table) {
                if let PhysicalPlan::HashJoin {
                    left, right, on, ..
                } = rev_nodes[rev_idx]
                {
                    let left_schema = left.schema();
                    let right_schema = right.schema();
                    if let Ok(probe_types) = on
                        .iter()
                        .map(|(l, r)| {
                            coerce_join_key(l, &left_schema, r, &right_schema)
                                .0
                                .data_type(&left_schema)
                        })
                        .collect::<Result<Vec<_>, _>>()
                    {
                        ht.release_redundant_keys(&probe_types);
                    }
                }
            }
        }
    }

    // If any join in the spine overflowed into Grace Hash Join, execute the highest spilled join
    // via 16-way radix partitioning (releasing all other join hash tables first) and continue the
    // remaining upper pipeline steps from its materialized output.
    if let Some(spill_idx) = built_joins
        .iter()
        .rposition(|j| matches!(j, Some(BuiltJoin::GraceSpilled(_))))
    {
        let Some(BuiltJoin::GraceSpilled(spilled)) = built_joins[spill_idx].take() else {
            unreachable!()
        };
        let mut tail_joins = built_joins.split_off(spill_idx + 1);
        drop(built_joins);
        // A small dimension can still filter the probe before it reaches disk.
        // Reuse the same build at probe time so its filter and joined rows refer
        // to the same evaluation, even for a one-shot build input.
        let mut budget = ctx
            .memory_pool
            .as_ref()
            .map_or(0, |p| p.available_bytes() / 8);
        for join in &mut tail_joins {
            if let Some(BuiltJoin::Full { table, filters, .. }) = join {
                let bytes = table.pool_charge();
                if !filters.is_empty() && bytes <= budget {
                    budget -= bytes;
                    runtime_filters.append(filters);
                    continue;
                }
            }
            *join = None;
        }
        let PhysicalPlan::HashJoin { left, .. } = rev_nodes[spill_idx] else {
            unreachable!()
        };
        let mut source = execute_grace_join_step(
            rev_nodes[spill_idx],
            GraceProbeInput::Plan(left, runtime_filters),
            spilled,
            ctx,
        )?;
        let mut tail_steps = Vec::new();
        for (node, retained) in rev_nodes[spill_idx + 1..].iter().zip(tail_joins) {
            if retained.is_none()
                && matches!(node, PhysicalPlan::HashJoin { .. })
                && matches!(source, PipelineSource::Grace { .. })
            {
                // Partition probes must finish before an upper build can pin the pool.
                source = seal_pipeline_output(source, ctx)?;
            }
            if try_push_simple_step(&mut tail_steps, node, ctx)? {
                continue;
            }
            let built = match retained {
                Some(join) => join,
                None => build_one_join(node, &Default::default(), None, None, vec![], true, ctx)?,
            };
            let (next, step) = attach_built_join(node, built, source, &mut tail_steps, None, ctx)?;
            source = next;
            tail_steps.extend(step);
        }
        return Ok((source, tail_steps));
    }

    let semi_filter = if preserved_build.is_none() {
        detect_disjunctive_left_semi_filter(plan, &rev_nodes, &built_joins)
    } else {
        None
    };

    let mut steps = Vec::with_capacity(rev_nodes.len());
    for (rev_idx, node) in rev_nodes.into_iter().enumerate() {
        if try_push_simple_step(&mut steps, node, ctx)? {
            continue;
        }
        match node {
            PhysicalPlan::HashJoin {
                join_type,
                schema,
                output_projection,
                ..
            } => match built_joins[rev_idx].take().expect("Missing HashJoinTable") {
                BuiltJoin::Full {
                    table: ht,
                    right_profile: right_prof,
                    filters,
                } => {
                    runtime_filters.extend(filters);
                    steps.push(full_join_step(node, ht, right_prof, ctx, None));
                }
                BuiltJoin::ElidedExactRf {
                    charge,
                    rf,
                    metrics,
                    right_profile,
                } => {
                    runtime_filters.push(rf);
                    let left_indices = output_projection.as_ref().map(|(l, _)| l.clone());
                    steps.push(StreamStep::ElidedJoinProject {
                        _filter_charge: charge,
                        left_indices,
                        output_schema: Arc::new(schema.clone()),
                        metrics,
                        name: format!("HashJoinExec ({join_type}, elided-exact-rf)"),
                        right_profile,
                    });
                }
                BuiltJoin::GraceSpilled(_) => unreachable!(),
            },
            _ => unreachable!(),
        }
    }

    if let Some(build) = preserved_build {
        let (source, step) = match build {
            crate::planner::LeftBuild::Witness(spec) => super::witness::build(plan, *spec, ctx)?,
            crate::planner::LeftBuild::Membership { keys, base, .. } => {
                semi::build(plan, keys, *base, ctx)?
            }
        };
        if let Some(step) = step {
            steps.insert(0, step);
        }
        return Ok((source, steps));
    }
    let source = build_pipeline_source(
        plan,
        &mut steps,
        runtime_filters,
        grouped.as_ref().map(|g| &g.names),
        rank,
        semi_filter,
        ctx,
    )?;
    Ok((source, steps))
}

pub(super) fn run_streaming_pipeline(
    plan: &PhysicalPlan,
    sink_kind: PipelineSinkKind,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineResult, ExecError> {
    run_pipeline_with_filters(plan, sink_kind, ctx, vec![])
}

pub(super) fn run_pipeline_with_filters(
    plan: &PhysicalPlan,
    sink_kind: PipelineSinkKind,
    ctx: &ExecutionContext<'_>,
    filters: Vec<RuntimeFilter>,
) -> exn::Result<PipelineResult, ExecError> {
    let rank = match &sink_kind {
        PipelineSinkKind::TopN(fetch, _, order, _) => Some((*fetch, order.as_slice())),
        _ => None,
    };
    let (source, steps) = decompose_for_sink(plan, ctx, filters, rank)?;
    let ordered = plan.produces_ordered_rows()
        && matches!(
            sink_kind,
            PipelineSinkKind::Collect
                | PipelineSinkKind::Branch { .. }
                | PipelineSinkKind::Pull(_)
                | PipelineSinkKind::WindowInput(..)
        );
    run_decomposed_pipeline(source, steps, ordered, sink_kind, ctx)
}

fn prepare_driver_source<'plan>(
    source: PipelineSource<'plan>,
) -> exn::Result<
    (
        DriverSourcePlan<'plan>,
        Arc<OperatorMetrics>,
        Option<MetricsSnapshot>,
        ExecutionProfileNode,
    ),
    ExecError,
> {
    match source {
        PipelineSource::Union(inputs, schema, filters) => Ok((
            DriverSourcePlan::Union(inputs, schema, filters),
            OperatorMetrics::new_arc(),
            None,
            ExecutionProfileNode {
                kind: Kind::Union,
                rf_meta: Default::default(),
                operator: "UnionExec".into(),
                metrics: Default::default(),
                children: vec![],
            },
        )),
        PipelineSource::Grace { source, profile } => {
            let metrics = source.metrics.clone();
            Ok((DriverSourcePlan::Grace(source), metrics, None, *profile))
        }
        PipelineSource::Table {
            scan_table,
            scan_pass,
            rf_meta,
            source,
            morsels,
            output_schema,
            metrics,
            name,
        } => {
            let prof = ExecutionProfileNode {
                kind: Kind::Scan {
                    table_name: scan_table,
                },
                rf_meta,
                operator: name,
                metrics: MetricsSnapshot::default(),
                children: vec![],
            };
            Ok((
                DriverSourcePlan::Table {
                    source,
                    morsels,
                    scan_schema_override: Some(output_schema),
                    scan_pass,
                },
                metrics,
                None,
                prof,
            ))
        }
        PipelineSource::ExchangeStream {
            exchange_id,
            stream,
            output_schema,
            metrics,
            name,
        } => {
            let prof = ExecutionProfileNode {
                kind: Kind::ExchangeSource { exchange_id },
                rf_meta: Default::default(),
                operator: name,
                metrics: MetricsSnapshot::default(),
                children: vec![],
            };
            Ok((
                DriverSourcePlan::ExchangeStream {
                    stream,
                    output_schema,
                },
                metrics,
                None,
                prof,
            ))
        }
        PipelineSource::Materialized {
            batches,
            schema,
            metrics,
            profile_kind,
            rf_meta,
            preserved_metrics,
            name,
            children_profiles,
        } => {
            let prof = ExecutionProfileNode {
                kind: profile_kind,
                rf_meta,
                operator: name,
                metrics: metrics.snapshot(),
                children: children_profiles,
            };
            Ok((
                DriverSourcePlan::Materialized(batches, Arc::new(schema)),
                metrics,
                preserved_metrics.map(|snapshot| *snapshot),
                prof,
            ))
        }
    }
}

pub(super) fn topn_state(
    fetch: usize,
    schema: &Arc<Schema>,
    exprs: &Arc<Vec<SortExpr>>,
    metrics: &Arc<OperatorMetrics>,
    ctx: &ExecutionContext<'_>,
) -> LocalTopNState {
    let fallback = ctx.spill_runtime.as_ref().map(|runtime| {
        LocalSortState::new(
            Arc::clone(schema),
            Arc::clone(exprs),
            ctx.config.batch_size,
            ctx.memory_pool.clone(),
            Some(Arc::clone(runtime)),
            Arc::clone(metrics),
        )
        .with_cancellation(ctx.shared_cancelled.clone())
    });
    LocalTopNState::new_with_pool(fetch, Arc::clone(exprs), ctx.memory_pool.clone())
        .with_fallback(fallback)
}

fn build_driver_sink<'a>(
    sink_kind: &PipelineSinkKind<'a>,
    driver_id: usize,
    effective_drivers: usize,
    ctx: &ExecutionContext<'_>,
    source_metrics: &Arc<OperatorMetrics>,
) -> exn::Result<DriverSink<'a>, ExecError> {
    match sink_kind {
        PipelineSinkKind::Branch { push, .. } => Ok(DriverSink::Branch(*push, driver_id)),
        PipelineSinkKind::Collect | PipelineSinkKind::SpillBoundary => Ok(DriverSink::Collect(
            SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                Arc::clone(source_metrics),
                "Result collection",
            )
            .split_budget(effective_drivers)
            .spill_output(matches!(sink_kind, PipelineSinkKind::SpillBoundary)),
        )),
        PipelineSinkKind::WindowInput(metrics, prefix) => Ok(DriverSink::WindowInput(
            SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                Arc::clone(metrics),
                "WindowExec input",
            )
            .split_budget(effective_drivers),
            Arc::clone(metrics),
            prefix
                .as_ref()
                .map(crate::operators::window::RankPrefix::driver),
        )),
        PipelineSinkKind::Stream(stream) => Ok(DriverSink::Stream(stream.writer())),
        PipelineSinkKind::Pull(sink) => Ok(DriverSink::Pull(sink)),
        PipelineSinkKind::GracePull(sink) => {
            Ok(DriverSink::GracePull(sink, None, source_metrics.clone()))
        }
        PipelineSinkKind::Witness(index) => Ok(DriverSink::Witness(index)),
        PipelineSinkKind::HashAgg(exec, spill) => Ok(DriverSink::HashAgg(AggregateSink::new(
            exec.clone(),
            spill.clone(),
            ctx.memory_pool.clone(),
        ))),
        PipelineSinkKind::HashAggStreamingPartial(exec, target) => {
            Ok(DriverSink::HashAggStreamingPartial(Box::new(
                DriverPartialAgg::new(Arc::clone(exec), *target, effective_drivers, ctx),
            )))
        }
        PipelineSinkKind::GroupedTopK(spec) => Ok(DriverSink::GroupedTopK(
            super::grouped_topk::Candidates::new(*spec, ctx),
        )),
        PipelineSinkKind::TopN(fetch, schema, exprs, topn_metrics) => Ok(DriverSink::TopN(
            topn_state(*fetch, schema, exprs, topn_metrics, ctx),
            Arc::clone(topn_metrics),
        )),

        PipelineSinkKind::Sort(schema, exprs, sort_metrics) => Ok(DriverSink::Sort(
            LocalSortState::new(
                Arc::clone(schema),
                Arc::clone(exprs),
                ctx.config.batch_size,
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                Arc::clone(sort_metrics),
            )
            .with_cancellation(ctx.shared_cancelled.clone()),
        )),
        PipelineSinkKind::SetInput(c, op) => Ok(DriverSink::SetInput(
            c.collector(effective_drivers),
            op.clone(),
        )),
        PipelineSinkKind::GraceBuild(collector) => {
            Ok(DriverSink::GraceBuild(Arc::clone(collector)))
        }
        PipelineSinkKind::GracePartition(writers) => {
            Ok(DriverSink::GracePartition(Arc::clone(writers)))
        }
        PipelineSinkKind::TableSink {
            runtime,
            spec,
            input_schema,
            staging_dir,
            worker_id,
            shared_writer,
            metrics,
        } => {
            if let Some(sw) = shared_writer {
                Ok(DriverSink::SharedTableSink(
                    Arc::clone(sw),
                    Arc::clone(metrics),
                ))
            } else {
                let mut writer = runtime
                    .open_driver_writer(spec, input_schema, staging_dir, *worker_id, driver_id)
                    .map_err(ExecError::from_io)?;
                super::configure_sink_writer(writer.as_mut(), ctx);
                Ok(DriverSink::TableSink(writer, Arc::clone(metrics)))
            }
        }
    }
}

fn run_exchange_stream_source<'a>(
    stream: Arc<dyn ExchangeBatchStream>,
    output_schema: Arc<Schema>,
    source_metrics: &Arc<OperatorMetrics>,
    steps: &[StreamStep],
    effective_drivers: usize,
    sink_kind: &PipelineSinkKind<'a>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    let sinks = run_sink_driver_tasks_quanta(
        sink_kind,
        effective_drivers,
        steps,
        ctx,
        source_metrics,
        |_| (),
        |state| {
            ctx.check_cancelled()?;
            let t_read = Instant::now();
            let signal = stream.input_signal();
            let observed = signal.map(|s| s.generation());
            let next = stream.poll_batch()?;
            source_metrics.add_wall_ns(t_read.elapsed().as_nanos() as u64);

            let mut rb = match next {
                std::task::Poll::Pending => {
                    state.blocked = Some(DriverBlock::ExchangeInput(
                        signal.zip(observed).map(|(s, n)| DriverTicket::new(s, n)),
                    ));
                    return Ok(true);
                }
                std::task::Poll::Ready(None) => return Ok(false),
                std::task::Poll::Ready(Some(batch)) => batch,
            };
            ctx.check_cancelled()?;
            if rb.columns.len() == output_schema.len()
                && rb.schema.as_ref() != output_schema.as_ref()
            {
                rb.schema = Arc::clone(&output_schema);
            }
            let rows = rb.active_rows() as u64;
            if rows == 0 {
                return Ok(true);
            }
            source_metrics.add_morsels(1);
            source_metrics.add_rows_out(rows);
            source_metrics.add_batches_out(1);
            apply_steps_and_feed(rb, steps, &mut state.scratches, &mut state.sink, ctx)?;
            Ok(true)
        },
    )?;
    let (spilled_bytes, spill_files) = stream.take_spill_stats();
    if spilled_bytes > 0 {
        source_metrics.add_spilled_bytes(spilled_bytes);
    }
    if spill_files > 0 {
        source_metrics.add_spill_files(spill_files);
    }
    Ok(sinks)
}

/// An error or unwind may abandon the driver's unclaimed local queue.
struct ScanTailDriver<'a> {
    aborted: &'a std::sync::atomic::AtomicBool,
    finished: bool,
}
impl Drop for ScanTailDriver<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.aborted
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Table source execution takes decoded schema override, claimer, metrics, steps, and sink specification"
)]
fn run_table_source<'a>(
    tbl_src: Arc<dyn TableSource>,
    morsels: ScanMorsels,
    scan_schema_override: Option<Arc<Schema>>,
    scan_pass: Option<goose_vector::ScanPass>,
    source_metrics: &Arc<OperatorMetrics>,
    steps: &[StreamStep],
    ordered: bool,
    has_limit: bool,
    num_drivers: usize,
    sink_kind: &PipelineSinkKind<'a>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    let budget = &ctx.config.scan_byte_budget;
    let batch_size = ctx.config.batch_size;
    let grain = batch_size.max(1);
    let allow_tail = !ordered && !has_limit && num_drivers > 1;
    let effective_drivers = match &morsels {
        ScanMorsels::Fixed(fixed) => {
            budget.plan_splits(fixed.len());
            if ordered && has_limit {
                1
            } else if allow_tail && fixed.len() < num_drivers {
                fixed
                    .iter()
                    .fold(0usize, |slots, m| {
                        slots.saturating_add((tbl_src.scan_tail_rows(m) / grain).max(1))
                    })
                    .clamp(1, num_drivers)
            } else {
                num_drivers.min(fixed.len()).max(1)
            }
        }
        ScanMorsels::Deferred(_) if ordered => 1,
        ScanMorsels::Deferred(cursor) => num_drivers.min(cursor.estimated_splits()).max(1),
    };
    let target_bytes = ctx.stage_split_policy.as_ref().map_or_else(
        || ctx.config.target_morsel_bytes(),
        |p| p.target_morsel_bytes,
    );
    let max_bytes = ctx.memory_pool.as_ref().map_or(target_bytes, |p| {
        target_bytes.min((p.limit_bytes() / effective_drivers / 4).max(1))
    });
    // Keep room for every concurrent decoder while spillable sinks retain state
    // between callbacks. A full sink can then spill on its next ingestion.
    let scan_slot = ctx
        .memory_pool
        .as_ref()
        .filter(|p| p.is_bounded() && (ctx.spill_runtime.is_some() || sink_kind.can_flush_memory()))
        .map_or(0, |p| {
            max_bytes.min(p.available_bytes() / effective_drivers / 4)
        });
    let mut scan_workspace = MemoryReservation::new(ctx.memory_pool.clone(), "MorselScanExec");
    scan_workspace.try_resize(scan_slot.saturating_mul(effective_drivers))?;

    let input_slot = if matches!(morsels, ScanMorsels::Deferred(_)) {
        scan_slot / 2
    } else {
        0
    };
    let decoder_slot = scan_slot - input_slot;
    let scan_sequence = std::sync::atomic::AtomicU64::new(0);
    let scan_width = scan_schema_override
        .as_ref()
        .map_or_else(
            || tbl_src.schema().nominal_row_bytes(),
            |s| s.nominal_row_bytes(),
        )
        .max(1);
    // A LIMIT or completed UNION branch may retire every driver while fixed ranges
    // are still unclaimed. Settle those ranges only after the scan succeeds.
    let early_stop_bytes = match &morsels {
        ScanMorsels::Fixed(fixed)
            if budget.tracks_progress()
                && (has_limit || matches!(sink_kind, PipelineSinkKind::Branch { .. })) =>
        {
            fixed.iter().try_fold(0_u64, |total, split| {
                total.checked_add(split.planned_scan_bytes()?)
            })
        }
        _ => None,
    };
    let retired = std::sync::atomic::AtomicU64::new(0);
    let finish_scan = |sinks| {
        if let Some(total) = early_stop_bytes {
            let done = retired.load(std::sync::atomic::Ordering::Relaxed);
            if let Some(pass) = &scan_pass {
                pass.complete(budget, total.saturating_sub(done));
            }
        }
        sinks
    };
    let read_split = |morsel: &IoMorsel,
                      prepaid: Option<MemoryReservation>,
                      scratches: &mut [JoinProbeScratch],
                      sink: &mut DriverSink|
     -> exn::Result<(), ExecError> {
        let _scope = ctx.config.query_deadline.enter();
        let _budget = ctx.config.scan_byte_budget.enter();
        ctx.check_cancelled()?;
        let mut charge = prepaid
            .unwrap_or_else(|| MemoryReservation::new(ctx.memory_pool.clone(), "MorselScanExec"));
        let mut failure = None;
        let sequence = scan_sequence.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _morsel =
            goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Morsel { id: sequence });
        let _scan = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Compute {
            operator: "Scan",
            instance: Some(source_metrics.profile_id()),
            rows: 0,
        });
        let _flow_op = crate::flow::enter_op(source_metrics);
        let mut timer = ScanReadTimer::new(sequence);
        // Reserve room for width variation between a row-group average and the next
        // decoded batch. Charge any overshoot before downstream operators see it.
        let headroom = if decoder_slot > 0 {
            (decoder_slot / 2).max(1)
        } else {
            ctx.memory_pool.as_ref().map_or(max_bytes, |pool| {
                max_bytes.min(
                    (pool.available_bytes() / effective_drivers / 2)
                        .saturating_add(charge.bytes())
                        .max(1),
                )
            })
        };
        let read_rows = batch_size.min((headroom / scan_width).max(1));
        let io = tbl_src.read_morsel_streaming(morsel, read_rows, headroom, &mut |mut batch| {
            source_metrics.add_wall_ns(timer.stop());
            let processed = (|| -> exn::Result<(), ExecError> {
                ctx.check_cancelled()?;
                if let Some(schema) = scan_schema_override
                    .as_ref()
                    .filter(|s| s.len() == batch.columns.len())
                {
                    batch.schema = Arc::clone(schema);
                }
                if pipeline_limit_exhausted(steps) || sink_kind.branch_done() {
                    return Ok(());
                }
                let bytes = batch.decoded_bytes();
                budget.observe_scan(batch.active_rows(), bytes);
                charge.try_resize(bytes.saturating_sub(decoder_slot))?;
                goose_ir::timeline::output(|| (batch.active_rows(), Some(bytes)));
                source_metrics.add_output_bytes(bytes as u64);
                source_metrics.add_rows_out(batch.active_rows() as u64);
                source_metrics.add_batches_out(1);
                let flow_bytes = ctx.flow_sampling_active().then_some(bytes as u64);
                if steps.is_empty() {
                    return super::steps::feed_sink_with_bytes(
                        sink,
                        batch,
                        flow_bytes,
                        Some(&mut charge),
                        ctx,
                    );
                }
                super::steps::apply_steps_and_feed_with_bytes(
                    batch, flow_bytes, steps, scratches, sink, ctx,
                )?;
                Ok(())
            })();
            charge.shrink(charge.bytes());
            timer.start();
            if let Err(err) = processed {
                failure = Some(err);
                return Ok(false);
            }
            Ok(!pipeline_limit_exhausted(steps) && !sink_kind.branch_done())
        });
        source_metrics.add_wall_ns(timer.stop());
        source_metrics.record_scan_timing(&timer.timing);
        source_metrics.add_morsels(1);
        if let Some(err) = failure {
            return Err(err);
        }
        io.map_err(ExecError::from_io)?;
        if let Some(pass) = &scan_pass {
            if let Some(bytes) = morsel.planned_scan_bytes() {
                if early_stop_bytes.is_some() {
                    retired.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
                }
                pass.complete(budget, bytes);
            }
        }
        budget.finish_split();
        Ok(())
    };

    let morsels = match morsels {
        ScanMorsels::Fixed(fixed) => fixed,
        ScanMorsels::Deferred(cursor) => {
            return run_sink_driver_tasks_quanta(
                sink_kind,
                effective_drivers,
                steps,
                ctx,
                source_metrics,
                |driver| (driver, None),
                |state| {
                    ctx.check_cancelled()?;
                    let (driver, pending) = &mut state.cursor;
                    let (morsel, input) = if let Some(saved) = pending.take() {
                        saved
                    } else {
                        let capacity = ctx.memory_pool.as_ref().map_or(usize::MAX, |pool| {
                            (pool.available_bytes() / effective_drivers / 4)
                                .saturating_add(input_slot)
                                .max(1)
                        });
                        let _deadline = ctx.config.query_deadline.enter();
                        let _budget = budget.enter();
                        let started = Instant::now();
                        let claim =
                            cursor.next(*driver, capacity, &|| ctx.check_cancelled().is_err());
                        let ns = started.elapsed().as_nanos() as u64;
                        source_metrics.add_wall_ns(ns);
                        source_metrics.record_claim_ns(ns);
                        let Some((morsel, bytes)) = claim.map_err(ExecError::from_io)? else {
                            return Ok(false);
                        };
                        let mut input =
                            MemoryReservation::new(ctx.memory_pool.clone(), "MorselScanExec");
                        input.try_resize(bytes.saturating_sub(input_slot))?;
                        budget.plan_splits(1);
                        (morsel, input)
                    };
                    if morsel.waiting_for_io() {
                        state.blocked = Some(DriverBlock::ScanIo);
                        *pending = Some((morsel, input));
                        return Ok(true);
                    }
                    read_split(&morsel, None, &mut state.scratches, &mut state.sink)?;
                    Ok(true)
                },
            );
        }
    };

    if ordered || effective_drivers == 1 {
        // Merge contiguous source ranges by their index, independently of completion order.
        return run_sink_driver_tasks_quanta(
            sink_kind,
            effective_drivers,
            steps,
            ctx,
            source_metrics,
            |driver| {
                driver * morsels.len() / effective_drivers
                    ..(driver + 1) * morsels.len() / effective_drivers
            },
            |state| {
                if state.cursor.is_empty() {
                    return Ok(false);
                }
                let i = state.cursor.start;
                ctx.check_cancelled()?;
                if morsels[i].waiting_for_io() {
                    state.blocked = Some(DriverBlock::ScanIo);
                    return Ok(true);
                }
                state.cursor.start += 1;
                read_split(&morsels[i], None, &mut state.scratches, &mut state.sink)?;
                Ok(true)
            },
        )
        .map(finish_scan);
    }
    // A driver that has removed a split may still publish its unread suffix.
    // Count through publication so a peer cannot retire in that interval.
    let unclaimed = std::sync::atomic::AtomicUsize::new(morsels.len());
    let aborted = std::sync::atomic::AtomicBool::new(false);
    let fair_rows = morsels
        .iter()
        .map(IoMorsel::estimated_rows)
        .fold(0usize, usize::saturating_add)
        .div_ceil(effective_drivers);
    let dispatcher =
        MorselDispatcher::new(morsels.into_iter().map(|m| (m, None)), effective_drivers);
    run_sink_driver_tasks_quanta(
        sink_kind,
        effective_drivers,
        steps,
        ctx,
        source_metrics,
        |d| {
            (
                dispatcher.take_worker(d),
                d,
                None,
                ScanTailDriver {
                    aborted: &aborted,
                    finished: false,
                },
            )
        },
        |state| {
            use std::sync::atomic::Ordering;
            ctx.check_cancelled()?;
            let (worker, driver, pending, guard) = &mut state.cursor;
            if aborted.load(Ordering::Acquire) {
                return Ok(false);
            }
            let (morsel, prepaid) = if let Some(saved) = pending.take() {
                saved
            } else {
                let started = Instant::now();
                let next = dispatcher.pop(worker, *driver);
                source_metrics.record_claim_ns(started.elapsed().as_nanos() as u64);
                let Some((mut morsel, mut prepaid)) = next else {
                    state.blocked = (allow_tail && unclaimed.load(Ordering::Acquire) != 0)
                        .then_some(DriverBlock::ScanIo);
                    guard.finished = state.blocked.is_none();
                    return Ok(state.blocked.is_some());
                };
                let split = (|| -> exn::Result<(), ExecError> {
                    let _deadline = ctx.config.query_deadline.enter();
                    let _budget = budget.enter();
                    if !allow_tail {
                        return Ok(());
                    }
                    loop {
                        let rows = tbl_src.scan_tail_rows(&morsel);
                        if rows / 2 < grain
                            || rows <= fair_rows / 2
                            || (rows <= fair_rows
                                && unclaimed.load(Ordering::Relaxed) >= effective_drivers)
                        {
                            break;
                        }
                        let window = rows.saturating_mul(scan_width);
                        // Split only if a child can use its seekable native decoder.
                        // A tight-memory sequential decoder must retain one owner.
                        if window > max_bytes || (decoder_slot != 0 && window > decoder_slot / 2) {
                            break;
                        }
                        let Some((left, right)) = tbl_src
                            .split_scan_tail(&morsel, grain)
                            .map_err(ExecError::from_io)?
                        else {
                            break;
                        };
                        let right_rows = right.estimated_rows();
                        if right_rows < grain
                            || left.estimated_rows() < grain
                            || left.estimated_rows().checked_add(right_rows) != Some(rows)
                        {
                            return Err(ExecError::internal("Invalid scan tail ranges").into());
                        }
                        let donor = prepaid.get_or_insert_with(|| {
                            MemoryReservation::new(ctx.memory_pool.clone(), "Scan tail")
                        });
                        if donor.bytes() == 0
                            && (ctx
                                .memory_pool
                                .as_ref()
                                .is_some_and(|p| window > p.available_bytes() / 2)
                                || donor.try_resize(window).is_err())
                        {
                            break;
                        }
                        let mut transferred =
                            MemoryReservation::new(ctx.memory_pool.clone(), "Scan tail");
                        transferred.take_charge(donor, right_rows.saturating_mul(scan_width))?;
                        unclaimed.fetch_add(1, Ordering::Relaxed);
                        budget.plan_splits(1);
                        worker.push((right, Some(transferred)));
                        morsel = left;
                    }
                    Ok(())
                })();
                unclaimed.fetch_sub(1, Ordering::Release);
                split?;
                (morsel, prepaid)
            };
            if morsel.waiting_for_io() {
                state.blocked = Some(DriverBlock::ScanIo);
                *pending = Some((morsel, prepaid));
                return Ok(true);
            }
            read_split(&morsel, prepaid, &mut state.scratches, &mut state.sink)?;
            Ok(true)
        },
    )
    .map(finish_scan)
}

fn emit_unmatched_right_rows<'a>(
    steps: &[StreamStep],
    sinks: &mut Vec<DriverSink<'a>>,
    kind: &PipelineSinkKind<'a>,
    ordered: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(), ExecError> {
    for (idx, step) in steps.iter().enumerate() {
        let StreamStep::HashJoinProbe {
            table,
            probe_schema,
            output_schema,
            output_projection,
            ..
        } = step
        else {
            continue;
        };
        if !matches!(table.join_type, JoinType::Right | JoinType::Full) {
            continue;
        }
        let tail = &steps[idx + 1..];
        let size = ctx.config.batch_size.max(1);
        let rows = table.matched_build.len();
        let batches = rows.div_ceil(size);
        // Unordered driver-local sinks (including Union branches targeting them) can
        // consume disjoint unmatched build ranges and execute tail steps in parallel.
        // Keep positional operations and order-sensitive reductions in build order.
        let parallel_reduction = kind.supports_parallel_unmatched()
            && !ordered
            && !kind.branch_ordered()
            && !tail
                .iter()
                .any(|s| matches!(s, StreamStep::Limit { .. } | StreamStep::RowNumbers { .. }));
        // A tiny probe can finish with a single driver sink even when the
        // unmatched build side spans many morsels. Extra local group tables can
        // duplicate every group, so reuse the admitted states under a hard cap.
        let max_drivers = if ctx
            .memory_pool
            .as_ref()
            .is_none_or(|pool| !pool.is_bounded())
        {
            ctx.config.num_drivers
        } else {
            sinks.len()
        };
        let workers = MorselThreadPool::effective_workers(rows, 8, max_drivers).min(batches);
        if parallel_reduction && workers > 1 {
            for d in sinks.len()..workers {
                sinks.push(build_driver_sink(kind, d, workers, ctx, &table.metrics)?);
            }
            let slots: Vec<_> = sinks
                .drain(..workers)
                .map(|sink| Mutex::new(Some(sink)))
                .collect();
            let next_batch = std::sync::atomic::AtomicUsize::new(0);
            let restored = schedule_sink_drivers(
                kind,
                workers,
                &|d| {
                    Ok(SinkDriverState {
                        sink: slots[d].lock().take().expect("prepared driver sink"),
                        scratches: (0..tail.len())
                            .map(|_| JoinProbeScratch::default())
                            .collect(),
                        cursor: (),
                        blocked: None,
                        has_open_claim: false,
                    })
                },
                &|driver| {
                    ctx.check_cancelled()?;
                    if kind.branch_done() {
                        return Ok(false);
                    }
                    let i = next_batch.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if i >= batches {
                        return Ok(false);
                    }
                    let start = i * size;
                    if let Some(batch) = table.unmatched_right_batch(
                        start..(start + size).min(rows),
                        probe_schema,
                        output_schema,
                        output_projection.as_ref(),
                    )? {
                        apply_steps_and_feed(
                            batch,
                            tail,
                            &mut driver.scratches,
                            &mut driver.sink,
                            ctx,
                        )?;
                    }
                    Ok(true)
                },
            )?;
            sinks.splice(..0, restored);
        } else {
            let mut scratches = (0..tail.len())
                .map(|_| JoinProbeScratch::default())
                .collect::<Vec<_>>();
            table.for_each_unmatched_right(
                probe_schema,
                output_schema,
                output_projection.as_ref(),
                size,
                || ctx.check_cancelled(),
                |batch| apply_steps_and_feed(batch, tail, &mut scratches, &mut sinks[0], ctx),
            )?;
        }
    }
    Ok(())
}

fn collect_global_sink_result(
    sink_kind: PipelineSinkKind,
    sinks: Vec<DriverSink>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<GlobalSinkResult, ExecError> {
    match sink_kind {
        PipelineSinkKind::Stream(_) => {
            for sink in sinks {
                if let DriverSink::Stream(w) = sink {
                    w.finish()?;
                }
            }
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::Pull(pull) | PipelineSinkKind::GracePull(pull) => {
            for sink in sinks {
                if let DriverSink::GracePull(_, Some(buffer), _) = sink {
                    let batches = buffer.finish()?;
                    while let Some(batch) = batches.next_batch()? {
                        ctx.check_cancelled()?;
                        pull.push(batch)?;
                    }
                }
            }
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::Witness(_) | PipelineSinkKind::Branch { .. } => {
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::Collect
        | PipelineSinkKind::SpillBoundary
        | PipelineSinkKind::WindowInput(..) => {
            let mut streams = Vec::with_capacity(sinks.len());
            for sink in sinks {
                if let DriverSink::Collect(buffer) | DriverSink::WindowInput(buffer, ..) = sink {
                    streams.push(buffer.finish()?);
                }
            }
            Ok(GlobalSinkResult::Batches(BatchStream::concat(streams)))
        }
        PipelineSinkKind::HashAgg(_, _) => {
            let mut states = Vec::with_capacity(sinks.len());
            for s in sinks {
                let DriverSink::HashAgg(agg) = s else {
                    unreachable!("hash aggregate has a dedicated driver sink")
                };
                states.push(agg.finish()?);
            }
            Ok(GlobalSinkResult::AggStates(states))
        }
        PipelineSinkKind::HashAggStreamingPartial(exec, _) => {
            let identity = exec.group_exprs.is_empty() && sinks.iter().all(|sink| {
                matches!(sink, DriverSink::HashAggStreamingPartial(agg) if agg.is_empty())
            });
            for (i, sink) in sinks.into_iter().enumerate() {
                let DriverSink::HashAggStreamingPartial(agg) = sink else {
                    unreachable!("streaming partial aggregate has a dedicated driver sink")
                };
                agg.finish(identity && i == 0, ctx)?;
            }
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::GroupedTopK(_) => {
            let states = sinks
                .into_iter()
                .map(|sink| match sink {
                    DriverSink::GroupedTopK(state) => state,
                    _ => unreachable!("grouped extrema have a dedicated driver sink"),
                })
                .collect();
            Ok(GlobalSinkResult::GroupedTopK(states))
        }
        PipelineSinkKind::TopN(..) => {
            let mut states = Vec::with_capacity(sinks.len());
            for s in sinks {
                if let DriverSink::TopN(st, _) = s {
                    states.push(st);
                }
            }
            Ok(GlobalSinkResult::TopNStates(states))
        }
        PipelineSinkKind::Sort(_, _, _) => {
            let mut states = Vec::with_capacity(sinks.len());
            for s in sinks {
                if let DriverSink::Sort(st) = s {
                    states.push(st);
                }
            }
            Ok(GlobalSinkResult::SortStates(states))
        }
        PipelineSinkKind::SetInput(..) => {
            let mut inputs = Vec::with_capacity(sinks.len());
            for sink in sinks {
                let DriverSink::SetInput(collector, _) = sink else {
                    unreachable!()
                };
                inputs.push(collector.finish()?);
            }
            Ok(GlobalSinkResult::SetInput(BatchStream::concat(inputs)))
        }
        PipelineSinkKind::GraceBuild(_) | PipelineSinkKind::GracePartition(_) => {
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::TableSink {
            shared_writer,
            metrics,
            ..
        } => {
            let t_fin = Instant::now();
            let outcomes = if let Some(sw) = shared_writer {
                drop(sinks);
                let mutex = Arc::try_unwrap(sw).map_err(|_| {
                    ExecError::internal(
                        "Internal error: shared single-file sink writer still referenced",
                    )
                })?;
                let writer = mutex.into_inner();
                ctx.check_cancelled()?;
                vec![writer.finish().map_err(ExecError::from_io)?]
            } else {
                let writers: Vec<Box<dyn SinkDriverWriter>> = sinks
                    .into_iter()
                    .filter_map(|s| match s {
                        DriverSink::TableSink(w, _) => Some(w),
                        _ => None,
                    })
                    .collect();
                if writers.is_empty() {
                    Vec::new()
                } else {
                    let slots: Vec<Mutex<Option<Box<dyn SinkDriverWriter>>>> =
                        writers.into_iter().map(|w| Mutex::new(Some(w))).collect();
                    run_driver_tasks(slots.len(), "Missing sink finish outcome", |d| {
                        let w = slots[d].lock().take().expect("Missing sink writer");
                        ctx.check_cancelled()?;
                        w.finish().map_err(ExecError::from_io)
                    })?
                }
            };
            metrics.add_wall_ns(t_fin.elapsed().as_nanos() as u64);
            Ok(GlobalSinkResult::SinkOutcomes(outcomes))
        }
    }
}

/// Keep physical row identity when the query can observe which row received an
/// ordinal. If only the ordinals reach a permutation-invariant aggregate, every
/// assignment presents exactly the same input multiset 1..=N to that operator.
fn needs_ordered_numbering(steps: &[StreamStep], sink: &PipelineSinkKind<'_>) -> bool {
    let Some(index) = steps
        .iter()
        .position(|step| matches!(step, StreamStep::RowNumbers { .. }))
    else {
        return false;
    };
    let [StreamStep::RowNumbers { schema, .. }, StreamStep::Project { op, .. }] = &steps[index..]
    else {
        return true;
    };
    let (PipelineSinkKind::HashAgg(exec, _) | PipelineSinkKind::HashAggStreamingPartial(exec, _)) =
        sink
    else {
        return true;
    };
    steps[..index]
        .iter()
        .any(|s| matches!(s, StreamStep::Limit { .. }))
        || !op
            .exprs
            .iter()
            .all(|e| super::filter_lineage::column_index(e, schema) == schema.len().checked_sub(1))
        || !exec
            .agg_specs
            .iter()
            .all(|s| s.capabilities().order_insensitive_ordinal)
}

pub(super) fn run_decomposed_pipeline(
    source: PipelineSource,
    steps: Vec<StreamStep>,
    ordered: bool,
    sink_kind: PipelineSinkKind,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineResult, ExecError> {
    let _stage = ctx
        .worker_shard
        .is_none()
        .then(|| ctx.config.scan_byte_budget.enter_stage());
    run_decomposed_pipeline_in_stage(source, steps, ordered, sink_kind, ctx)
}

// A downstream build or blocking sink can keep memory across partitions. Finish the join
// before admitting that state, so even a serial Grace retry has its full working budget.
fn seal_pipeline_output<'plan>(
    source: PipelineSource<'plan>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'plan>, ExecError> {
    let schema = match &source {
        PipelineSource::Grace { source, .. } => &source.output_schema,
        PipelineSource::Union(_, schema, _) => schema,
        _ => return Ok(source),
    };
    if ctx
        .memory_pool
        .as_ref()
        .is_none_or(|pool| !pool.is_bounded())
    {
        return Ok(source);
    }
    let schema = schema.as_ref().clone();
    let run = run_decomposed_pipeline_in_stage(
        source,
        vec![],
        false,
        PipelineSinkKind::SpillBoundary,
        ctx,
    )?;
    let GlobalSinkResult::Batches(batches) = run.sink_result else {
        unreachable!()
    };
    Ok(PipelineSource::replay(batches, schema, run.profile))
}

pub(super) fn run_decomposed_pipeline_in_stage(
    mut source: PipelineSource,
    mut steps: Vec<StreamStep>,
    ordered: bool,
    mut sink_kind: PipelineSinkKind,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineResult, ExecError> {
    let bounded = ctx
        .memory_pool
        .as_ref()
        .is_some_and(|pool| pool.is_bounded());
    if bounded {
        match (&source, &sink_kind) {
            (
                PipelineSource::Grace { .. } | PipelineSource::Union(..),
                PipelineSinkKind::Collect,
            ) => {
                sink_kind = PipelineSinkKind::SpillBoundary;
            }
            (
                PipelineSource::Grace { .. },
                PipelineSinkKind::Pull(_)
                | PipelineSinkKind::GracePartition(_)
                | PipelineSinkKind::SpillBoundary,
            ) => {}
            (PipelineSource::Grace { .. }, _) => source = seal_pipeline_output(source, ctx)?,
            (PipelineSource::Union(..), _)
                if ctx.spill_runtime.is_some()
                    && !matches!(
                        sink_kind.target(),
                        PipelineSinkKind::Pull(_)
                            | PipelineSinkKind::Stream(_)
                            | PipelineSinkKind::GracePartition(_)
                            | PipelineSinkKind::SpillBoundary
                            | PipelineSinkKind::HashAggStreamingPartial(..)
                            | PipelineSinkKind::HashAgg(_, Some(_))
                    ) =>
            {
                source = seal_pipeline_output(source, ctx)?;
            }
            _ => {}
        }
    }
    super::variant_projection::apply(&mut source, &mut steps, &mut sink_kind);
    let num_drivers = if matches!(sink_kind, PipelineSinkKind::Branch { ordered: true, .. })
        || needs_ordered_numbering(&steps, &sink_kind)
    {
        1
    } else {
        ctx.config.num_drivers.max(1)
    };
    let has_limit = steps.iter().any(|s| matches!(s, StreamStep::Limit { .. }));
    // LIMIT/OFFSET consumes sorted batches in order even when its downstream
    // aggregate or join does not itself require ordered input.
    let ordered = ordered
        || steps.iter().any(|s| {
            matches!(
                s,
                StreamStep::Limit {
                    ordered_input: true,
                    ..
                }
            )
        });
    let (driver_plan, source_metrics, preserved_source_metrics, mut source_profile) =
        prepare_driver_source(source)?;

    let mut sinks = match driver_plan {
        DriverSourcePlan::Union(inputs, schema, filters) => {
            let drivers = if ordered { 1 } else { num_drivers };
            // Child pipelines reuse the same downstream driver states. Empty
            // branches require no extra hash tables, sort buffers or sink writers.
            let slots: Vec<_> = (0..drivers).map(|_| Mutex::new(None)).collect();
            let done = || sink_kind.branch_done() || pipeline_limit_exhausted(&steps);
            let flush = || {
                if let PipelineSinkKind::Branch { flush, .. } = &sink_kind {
                    return flush();
                }
                for slot in &slots {
                    match slot.lock().as_mut() {
                        Some((DriverSink::HashAggStreamingPartial(agg), _)) => {
                            agg.flush_groups(ctx)?;
                        }
                        Some((DriverSink::HashAgg(agg), _)) => {
                            agg.flush_memory()?;
                        }
                        _ => {}
                    }
                }
                Ok(())
            };
            let stride = (drivers / inputs.len().max(1)).max(1);
            let push_for_branch =
                |branch_idx: usize,
                 driver: usize,
                 mut batch: RowVector,
                 donor: Option<&mut MemoryReservation>| {
                    let preferred = (driver + branch_idx * stride) % drivers;
                    let mut acquired = slots[preferred].try_lock().map(|g| (preferred, g));
                    if acquired.is_none() {
                        for offset in 1..drivers {
                            let idx = (preferred + offset) % drivers;
                            if let Some(g) = slots[idx].try_lock() {
                                acquired = Some((idx, g));
                                break;
                            }
                        }
                    }
                    let (slot_idx, mut slot) =
                        acquired.unwrap_or_else(|| (preferred, slots[preferred].lock()));
                    if slot.is_none() {
                        *slot = Some((
                            build_driver_sink(&sink_kind, slot_idx, drivers, ctx, &source_metrics)?,
                            steps
                                .iter()
                                .map(|_| JoinProbeScratch::default())
                                .collect::<Vec<_>>(),
                        ));
                    }
                    let (sink, scratches) = slot.as_mut().expect("initialized union driver");
                    batch.schema = schema.clone();
                    source_metrics.add_rows_out(batch.active_rows() as u64);
                    source_metrics.add_batches_out(1);
                    if steps.is_empty() {
                        return super::steps::feed_sink(sink, batch, donor, ctx);
                    }
                    apply_steps_and_feed(batch, &steps, scratches, sink, ctx)
                };
            let tight_memory_budget = bounded
                && ctx.memory_pool.as_ref().is_some_and(|pool| {
                    (pool.limit_bytes() as u64) < union::UNION_PARALLEL_EXTRA_BUDGET_BYTES * 4
                });
            let parallel_sink_ok = !has_limit
                && !tight_memory_budget
                && !matches!(
                    sink_kind.target(),
                    PipelineSinkKind::Pull(_)
                        | PipelineSinkKind::GracePull(_)
                        | PipelineSinkKind::Stream(_)
                        | PipelineSinkKind::HashAggStreamingPartial(
                            _,
                            PartialSink::Pull(_) | PartialSink::Shuffle(_)
                        )
                );
            let parallel_schedule = if parallel_sink_ok {
                union::plan_union_schedule(inputs, drivers, ctx)
            } else {
                None
            };
            let started = Instant::now();
            let children = if let Some(schedule) = parallel_schedule {
                union::run_parallel_union_branches(
                    schedule,
                    bounded && sink_kind.can_flush_memory(),
                    ctx,
                    &done,
                    &flush,
                    &|idx, failed| {
                        let input = &inputs[idx];
                        let push =
                            |driver: usize,
                             batch: RowVector,
                             donor: Option<&mut MemoryReservation>| {
                                push_for_branch(idx, driver, batch, donor)
                            };
                        let branch_done =
                            || done() || failed.load(std::sync::atomic::Ordering::Acquire);
                        let branch = PipelineSinkKind::Branch {
                            push: &push,
                            target: &sink_kind,
                            done: &branch_done,
                            flush: &flush,
                            ordered: false,
                        };
                        let routed = filter_lineage::union_filters(input, &schema, &filters);
                        Ok(run_pipeline_with_filters(input, branch, ctx, routed)?.profile)
                    },
                )?
            } else {
                let mut children = Vec::with_capacity(inputs.len());
                for (idx, input) in inputs.iter().enumerate() {
                    if done() {
                        break;
                    }
                    ctx.check_cancelled()?;
                    let push =
                        |driver: usize, batch: RowVector, donor: Option<&mut MemoryReservation>| {
                            push_for_branch(idx, driver, batch, donor)
                        };
                    let branch = PipelineSinkKind::Branch {
                        push: &push,
                        target: &sink_kind,
                        done: &done,
                        flush: &flush,
                        ordered: drivers == 1,
                    };
                    let routed = filter_lineage::union_filters(input, &schema, &filters);
                    children.push(run_pipeline_with_filters(input, branch, ctx, routed)?.profile);
                    if bounded && sink_kind.can_flush_memory() {
                        let flush_between_branches = match sink_kind.target() {
                            PipelineSinkKind::HashAggStreamingPartial(..) => true,
                            PipelineSinkKind::HashAgg(_, Some(_)) => {
                                inputs.get(idx + 1).is_some_and(|next| {
                                    !union_branch_is_streaming(next)
                                        || ctx.memory_pool.as_ref().is_some_and(|pool| {
                                            pool.reserved_bytes() > pool.limit_bytes() / 2
                                        })
                                })
                            }
                            _ => false,
                        };
                        if flush_between_branches {
                            flush()?;
                        }
                    }
                }
                children
            };
            source_profile.children = children;
            source_metrics.add_wall_ns(started.elapsed().as_nanos() as u64);
            let mut sinks: Vec<_> = slots
                .into_iter()
                .filter_map(|slot| slot.into_inner().map(|(sink, _)| sink))
                .collect();
            if sinks.is_empty() {
                sinks.push(build_driver_sink(&sink_kind, 0, 1, ctx, &source_metrics)?);
            }
            sinks
        }
        DriverSourcePlan::Grace(mut source) => {
            // The serial retry uses driver zero's sink even when another driver
            // claimed every first-pass partition. Protect every sink at creation.
            if let PipelineSinkKind::Pull(pull) = sink_kind {
                sink_kind = PipelineSinkKind::GracePull(pull);
            }
            let drivers = source.drivers(
                if ordered { 1 } else { num_drivers },
                ctx.memory_pool.as_deref(),
            );
            let parts = Mutex::new(std::mem::take(&mut source.partitions).into_iter());
            let retry = Mutex::new(Vec::new());
            let mut sinks = run_sink_driver_tasks_quanta(
                &sink_kind,
                drivers,
                &steps,
                ctx,
                &source_metrics,
                |_| (),
                |state| {
                    let Some(part) = parts.lock().next() else {
                        return Ok(false);
                    };
                    if let Some(part) =
                        source.push_partition(part, ctx, drivers > 1, &mut |batch| {
                            ctx.check_cancelled()?;
                            apply_steps_and_feed(
                                batch,
                                &steps,
                                &mut state.scratches,
                                &mut state.sink,
                                ctx,
                            )
                        })?
                    {
                        retry.lock().push(part);
                    }
                    Ok(true)
                },
            )?;
            let mut scratches: Vec<_> = steps.iter().map(|_| JoinProbeScratch::default()).collect();
            for part in retry.into_inner() {
                if pipeline_limit_exhausted(&steps) {
                    break;
                }
                // A parallel partition can give back its readers only before emitting its first
                // row.
                source.push_partition(part, ctx, false, &mut |batch| {
                    ctx.check_cancelled()?;
                    apply_steps_and_feed(batch, &steps, &mut scratches, &mut sinks[0], ctx)
                })?;
            }
            sinks
        }
        DriverSourcePlan::Materialized(batches, schema) => {
            let count = num_drivers.min(batches.num_batches()).max(1);
            let ranges = if ordered
                && !has_limit
                && matches!(
                    sink_kind,
                    PipelineSinkKind::Collect | PipelineSinkKind::WindowInput(..)
                ) {
                batches.into_ordered_ranges(count)
            } else {
                vec![batches]
            };
            let drivers = if ordered { ranges.len() } else { count };
            run_sink_driver_tasks_quanta(
                &sink_kind,
                drivers,
                &steps,
                ctx,
                &source_metrics,
                |driver| if ordered { driver } else { 0 },
                |state| {
                    let read = Instant::now();
                    let Some((mut batch, _charge)) = ranges[state.cursor]
                        .next_charged_batch_checking(None, "Pipeline replay", &|| {
                            ctx.check_cancelled()
                        })?
                    else {
                        return Ok(false);
                    };
                    source_metrics.add_wall_ns(read.elapsed().as_nanos() as u64);
                    if batch.columns.len() == schema.len()
                        && batch.schema.as_ref() != schema.as_ref()
                    {
                        batch.schema = Arc::clone(&schema);
                    }
                    source_metrics.add_morsels(1);
                    source_metrics.add_rows_out(batch.active_rows() as u64);
                    source_metrics.add_batches_out(1);
                    apply_steps_and_feed(
                        batch,
                        &steps,
                        &mut state.scratches,
                        &mut state.sink,
                        ctx,
                    )?;
                    Ok(true)
                },
            )?
        }

        DriverSourcePlan::ExchangeStream {
            stream,
            output_schema,
        } => {
            // A shared exchange cursor hands each batch to its next caller. Several
            // callers can complete in a different order, including on equal ASOF times.
            let effective_drivers = if ordered { 1 } else { num_drivers };
            run_exchange_stream_source(
                stream,
                output_schema,
                &source_metrics,
                &steps,
                effective_drivers,
                &sink_kind,
                ctx,
            )?
        }
        DriverSourcePlan::Table {
            source: tbl_src,
            scan_pass,
            morsels,
            scan_schema_override,
        } => run_table_source(
            tbl_src,
            morsels,
            scan_schema_override,
            scan_pass,
            &source_metrics,
            &steps,
            ordered,
            has_limit,
            num_drivers,
            &sink_kind,
            ctx,
        )?,
    };

    emit_unmatched_right_rows(&steps, &mut sinks, &sink_kind, ordered, ctx)?;
    let sink_result = collect_global_sink_result(sink_kind, sinks, ctx)?;

    let source_snapshot = source_metrics.snapshot();
    let metrics = if let Some(mut preserved) = preserved_source_metrics {
        preserved.merge_spills_from(&source_snapshot);
        preserved
    } else {
        source_snapshot
    };
    // Build nested ExecutionProfileNode chain bottom-up
    let mut current_prof = ExecutionProfileNode {
        kind: source_profile.kind,
        rf_meta: source_profile.rf_meta,
        operator: source_profile.operator,
        metrics,
        children: source_profile.children,
    };
    for step in &steps {
        current_prof = step_profile_node(step, current_prof);
    }

    Ok(PipelineResult {
        sink_result,
        profile: current_prof,
    })
}

fn is_unfiltered_scan_side(mut plan: &PhysicalPlan) -> bool {
    loop {
        match plan {
            PhysicalPlan::Scan { spec } => {
                return spec.filters.is_empty() && spec.key_set.is_none() && spec.limit.is_none();
            }
            PhysicalPlan::ExchangeSource {
                has_filter_or_reduction,
                ..
            } => return !*has_filter_or_reduction,
            PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Sort { input, .. }
            | PhysicalPlan::Exchange { input, .. } => plan = input,
            _ => return false,
        }
    }
}

fn enclosing_join_may_filter(node: &PhysicalPlan) -> bool {
    let PhysicalPlan::HashJoin {
        right,
        join_type,
        filter,
        ..
    } = node
    else {
        return false;
    };
    if *join_type == JoinType::Left {
        return false;
    }
    *join_type != JoinType::Inner || filter.is_some() || !is_unfiltered_scan_side(right)
}

#[cfg(test)]
mod affinity_tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;

    use super::*;

    #[test]
    fn retained_join_build_reserves_for_its_probe_before_the_probe_opens() {
        let schema = |name| Schema::new(vec![Field::new(name, DataType::Int64, false)]);
        let values = |name| PhysicalPlan::Values {
            schema: schema(name),
            rows: vec![vec![ScalarValue::Int64(1)]],
        };
        let sorted = PhysicalPlan::Sort {
            input: Box::new(values("p")),
            exprs: vec![SortExpr::new(goose_ir::col("p"), true, false)],
        };
        let cte = PhysicalPlan::CteRef {
            id: 1,
            schema: schema("p"),
            partitioning: None,
        };
        let definition = crate::planner::PhysicalCteDef {
            id: 1,
            plan: sorted.clone(),
        };
        let with_cte = |body| PhysicalPlan::WithCtes {
            ctes: vec![definition.clone()],
            body: Box::new(body),
        };
        let r_schema = Schema::new(vec![
            Field::new("p", DataType::Int64, true),
            Field::new("tag", DataType::Int64, false),
            Field::new("n", DataType::Int64, false),
        ]);
        let lit = |n| Expr::Literal(ScalarValue::Int64(n));
        let rollup = PhysicalPlan::HashAgg {
            input: Box::new(PhysicalPlan::Expand {
                input: Box::new(values("p")),
                projections: vec![
                    vec![goose_ir::col("p"), lit(0), goose_ir::col("p")],
                    vec![
                        Expr::Literal(ScalarValue::Null(DataType::Int64)),
                        lit(1),
                        goose_ir::col("p"),
                    ],
                ],
                schema: r_schema.clone(),
            }),
            group_exprs: vec![goose_ir::col("p"), goose_ir::col("tag")],
            aggr_exprs: vec![goose_ir::count_star()],
            mode: HashAggMode::Rollup,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: r_schema,
        };
        let config = ExecutionConfig {
            num_drivers: 1,
            batch_size: 128,
            ..Default::default()
        };
        let catalog = Default::default();
        let budget = 64 << 20;
        for (probe, buffered) in [
            (sorted, true),
            (with_cte(cte), true),
            (rollup, true),
            (with_cte(values("p")), false),
        ] {
            let mut fields = probe.schema().fields;
            fields.extend(schema("b").fields);
            let joined = Schema::new(fields);
            let nominal = (probe.schema().nominal_row_bytes() + joined.nominal_row_bytes())
                * config.batch_size;
            let join = PhysicalPlan::HashJoin {
                left: Box::new(probe),
                right: Box::new(values("b")),
                build_side: Default::default(),
                join_type: JoinType::Inner,
                on: vec![(goose_ir::col("p"), goose_ir::col("b"))],
                filter: None,
                null_equals_null: vec![],
                schema: joined,
                output_projection: None,
            };
            let cache = crate::engine::CteResults::default();
            let mut ctx = ExecutionContext::local(&config, &catalog)
                .with_memory_pool(crate::MemoryPool::new(budget))
                .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(
                    std::env::temp_dir(),
                )));
            ctx.cte_results = Some(&cache);
            let BuiltJoin::Full { table, .. } =
                build_one_join(&join, &Default::default(), None, None, vec![], true, &ctx).unwrap()
            else {
                panic!("small build should stay resident");
            };
            assert_eq!(
                table.build_pool_limit(),
                budget - if buffered { budget / 10 } else { nominal }
            );
            drop(table);
            let (rows, _) = execute_node(&join, &ctx, &mut None).unwrap();
            assert_eq!(rows.iter().map(RowVector::active_rows).sum::<usize>(), 1);
        }
    }

    #[test]
    fn grace_retry_sink_defers_first_output_until_partition_reservations_drop() {
        use std::collections::HashMap;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        let pool = crate::MemoryPool::new(8192);
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let config = crate::ExecutionConfig::default();
        let catalog = HashMap::new();
        let ctx = ExecutionContext::local(&config, &catalog)
            .with_memory_pool(pool.clone())
            .with_spill_runtime(runtime);
        let rows = Arc::new(AtomicUsize::new(0));
        let written = rows.clone();
        let output = PhysicalPullSink::for_output(
            Arc::new(move |batch| {
                written.fetch_add(batch.num_rows, Relaxed);
                Ok(())
            }),
            pool.clone(),
            Arc::default(),
        );
        let kind = PipelineSinkKind::GracePull(&output);
        let mut sink = build_driver_sink(&kind, 0, 2, &ctx, &OperatorMetrics::new_arc()).unwrap();
        let mut table = MemoryReservation::new(Some(pool.clone()), "Grace retry table");
        table.try_grow(pool.limit_bytes()).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(goose_vector::Vector::new_constant(
                ScalarValue::Int64(4),
                3,
            ))],
        )
        .unwrap();
        // This is the serial fallback's first batch for an idle first-pass driver.
        apply_steps_and_feed(batch, &[], &mut [], &mut sink, &ctx).unwrap();
        assert_eq!(rows.load(Relaxed), 0);
        drop(table);
        collect_global_sink_result(kind, vec![sink], &ctx).unwrap();
        assert_eq!(rows.load(Relaxed), 3);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn mixed_committed_and_worker_local_filters_keep_every_shared_row_once() {
        let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
        let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
        let mut writer = goose_io::StreamingParquetWriter::new(&path, &schema, 32).unwrap();
        let values: Vec<_> = (0..256).map(ScalarValue::Int64).collect();
        let col = Vector::from_scalars(&DataType::Int64, &values).unwrap();
        let batch =
            RowVector::new_with_rows(Arc::new(schema.clone()), vec![Arc::new(col)], 256).unwrap();
        writer.write_batch(&batch).unwrap();
        writer.finish().unwrap();
        let source: Arc<dyn TableSource> =
            Arc::new(goose_io::ParquetTableSource::open("t", vec![path.clone()]).unwrap());
        let catalog = [("t".to_string(), source.clone())].into_iter().collect();
        let cfg = ExecutionConfig::default().with_morsel_size(8);
        let mut policy = cfg.stage_split_policy(4);
        policy.worker_ring = vec![21, 22, 23, 24].into();
        let spec = TableScanSpec::new("t", schema);
        for has_shared in [true, false] {
            for local_shard in 0..4 {
                let mut rows = Vec::new();
                for shard in 0..4 {
                    let mut ctx = ExecutionContext::local(&cfg, &catalog);
                    ctx.worker_shard = Some((shard, 4));
                    ctx.stage_split_policy = Some(policy.clone());
                    let mut filters = Vec::new();
                    if shard == local_shard {
                        filters.push(
                            RuntimeFilter::from_i64_range("v", 0, 255, 1.).with_producer_join_id(1),
                        );
                    }
                    if has_shared {
                        filters.push(
                            RuntimeFilter::from_i64_range("v", 96, 127, 0.125)
                                .with_producer_join_id(0),
                        );
                    }
                    let PipelineSource::Table {
                        morsels: ScanMorsels::Fixed(splits),
                        ..
                    } = build_scan_source(&spec, &mut vec![], filters, &ctx).unwrap()
                    else {
                        panic!("expected a fixed stage scan");
                    };
                    for split in splits {
                        for batch in source.read_morsel(&split, 32).unwrap() {
                            for row in batch.active_indices() {
                                let ScalarValue::Int64(id) = batch.column(0).get_scalar(row) else {
                                    panic!("bad integer")
                                };
                                rows.push(id);
                            }
                        }
                    }
                }
                rows.sort_unstable();
                let expected = if has_shared { 96..128 } else { 0..256 };
                assert_eq!(rows, expected.collect::<Vec<_>>());
            }
        }
        let scan = PhysicalPlan::Scan { spec };
        let progress = |plan: &PhysicalPlan, filters, drivers| {
            let mut config = cfg.clone().with_num_drivers(drivers);
            config.scan_byte_budget = goose_vector::ScanByteBudget::tracked(None);
            plan.register_scan_progress(&config.scan_byte_budget, &catalog);
            let ctx = ExecutionContext::local(&config, &catalog);
            run_pipeline_with_filters(plan, PipelineSinkKind::Collect, &ctx, filters).unwrap();
            let (done, total) = config.scan_byte_budget.scan_bytes();
            assert_eq!(Some(done), total);
            (done, config.scan_byte_budget.progress().unwrap())
        };
        let (full, _) = progress(&scan, vec![], 1);
        let (pruned, _) = progress(
            &scan,
            vec![RuntimeFilter::from_i64_range("v", 96, 127, 0.125)],
            1,
        );
        assert!(0 < pruned && pruned < full);
        let early_limit = PhysicalPlan::Limit {
            input: Box::new(scan),
            skip: 0,
            fetch: Some(1),
        };
        assert!(!early_limit.produces_ordered_rows());
        for drivers in [1, 4] {
            let (bytes, (splits, finished, _, _)) = progress(&early_limit, vec![], drivers);
            assert!(splits >= drivers as u64 && finished < splits);
            assert_eq!(bytes, full);
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn parallel_unmatched_right_collect_and_union_branch() {
        use goose_vector::MemoryTableSource;

        let probe_schema = Schema::new(vec![
            Field::new("pk", DataType::Int64, true),
            Field::new("pv", DataType::Int64, true),
        ]);
        let build_schema = Schema::new(vec![
            Field::new("bk", DataType::Int64, true),
            Field::new("bv", DataType::Int64, true),
        ]);
        // Build side > 65,536 rows so MorselThreadPool::effective_workers(rows, 8, 4) > 1.
        let n_build = 70_000_usize;
        let build_keys: Vec<_> = (0..n_build)
            .map(|i| {
                if i % 500 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64((i as i64) / 2)
                }
            })
            .collect();
        let build_vals: Vec<_> = (0..n_build).map(|i| ScalarValue::Int64(i as i64)).collect();
        let build_batches: Vec<_> = (0..n_build)
            .step_by(4096)
            .map(|s| {
                let e = (s + 4096).min(n_build);
                RowVector::new_with_rows(
                    Arc::new(build_schema.clone()),
                    vec![
                        Arc::new(
                            Vector::from_scalars(&DataType::Int64, &build_keys[s..e]).unwrap(),
                        ),
                        Arc::new(
                            Vector::from_scalars(&DataType::Int64, &build_vals[s..e]).unwrap(),
                        ),
                    ],
                    e - s,
                )
                .unwrap()
            })
            .collect();

        // Probe side matches ~10% of build keys plus unmatched probe rows (for Full join).
        let probe_batches: Vec<_> = (0..8)
            .map(|chunk| {
                let base = chunk * 500;
                let pk: Vec<_> = (0..500)
                    .map(|j| {
                        let k = (base + j) as i64;
                        if k % 10 == 0 {
                            ScalarValue::Int64(1_000_000 + k)
                        } else {
                            ScalarValue::Int64(k * 7)
                        }
                    })
                    .collect();
                let pv: Vec<_> = (0..500)
                    .map(|j| ScalarValue::Int64((base + j) as i64))
                    .collect();
                RowVector::new_with_rows(
                    Arc::new(probe_schema.clone()),
                    vec![
                        Arc::new(Vector::from_scalars(&DataType::Int64, &pk).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int64, &pv).unwrap()),
                    ],
                    500,
                )
                .unwrap()
            })
            .collect();

        let catalog: std::collections::HashMap<String, Arc<dyn TableSource>> = [
            (
                "probe".to_string(),
                Arc::new(MemoryTableSource::new(
                    "probe",
                    probe_schema.clone(),
                    probe_batches,
                )) as Arc<dyn TableSource>,
            ),
            (
                "build".to_string(),
                Arc::new(MemoryTableSource::new(
                    "build",
                    build_schema.clone(),
                    build_batches,
                )) as Arc<dyn TableSource>,
            ),
        ]
        .into_iter()
        .collect();

        let join_schema = Schema::new(vec![
            Field::new("pk", DataType::Int64, true),
            Field::new("pv", DataType::Int64, true),
            Field::new("bk", DataType::Int64, true),
            Field::new("bv", DataType::Int64, true),
        ]);
        let proj_schema = Schema::new(vec![
            Field::new("pv", DataType::Int64, true),
            Field::new("bv2", DataType::Int64, true),
        ]);
        let make_join_proj = |join_type: JoinType, offset: i64| PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::HashJoin {
                build_side: crate::planner::BuildSide::Right,
                left: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("probe", probe_schema.clone()),
                }),
                right: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("build", build_schema.clone()),
                }),
                join_type,
                on: vec![(goose_ir::col("pk"), goose_ir::col("bk"))],
                null_equals_null: vec![],
                filter: None,
                schema: join_schema.clone(),
                output_projection: None,
            }),
            exprs: vec![
                goose_ir::col("pv"),
                goose_ir::Expr::BinaryExpr {
                    left: Box::new(goose_ir::col("bv")),
                    op: goose_ir::BinaryOp::Add,
                    right: Box::new(goose_ir::lit(ScalarValue::Int64(offset))),
                    data_type: DataType::Int64,
                },
            ],
            schema: proj_schema.clone(),
        };

        let collect_pairs = |plan: &PhysicalPlan, drivers: usize, ordered: bool, bounded: bool| {
            let cfg = ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_batch_size(512);
            let mut ctx = ExecutionContext::local(&cfg, &catalog);
            if bounded {
                ctx.memory_pool = Some(crate::memory_pool::MemoryPool::new(256 * 1024 * 1024));
            }
            let (source, steps) = decompose_pipeline(plan, &ctx, vec![]).unwrap();
            let pipe =
                run_decomposed_pipeline(source, steps, ordered, PipelineSinkKind::Collect, &ctx)
                    .unwrap();
            let GlobalSinkResult::Batches(stream) = pipe.sink_result else {
                panic!("expected Collect batches");
            };
            let mut out = Vec::new();
            while let Some(batch) = stream.next_batch().unwrap() {
                for r in batch.active_indices() {
                    let pv = match batch.column(0).get_scalar(r) {
                        ScalarValue::Int64(v) => Some(v),
                        ScalarValue::Null(_) => None,
                        other => panic!("unexpected pv {other:?}"),
                    };
                    let bv = match batch.column(1).get_scalar(r) {
                        ScalarValue::Int64(v) => Some(v),
                        ScalarValue::Null(_) => None,
                        other => panic!("unexpected bv {other:?}"),
                    };
                    out.push((pv, bv));
                }
            }
            out
        };

        // 1. Direct Right join + Project -> Collect (unbounded and bounded pool)
        let right_plan = make_join_proj(JoinType::Right, 1);
        let mut expected_right = collect_pairs(&right_plan, 1, false, false);
        expected_right.sort_unstable();
        for bounded in [false, true] {
            let mut actual = collect_pairs(&right_plan, 4, false, bounded);
            actual.sort_unstable();
            assert_eq!(actual, expected_right, "Right join bounded={bounded}");
        }

        // 2. Ordered Right join -> Collect preserves exact unmatched build order
        let single_build_batch = RowVector::new_with_rows(
            Arc::new(build_schema.clone()),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &build_keys).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &build_vals).unwrap()),
            ],
            n_build,
        )
        .unwrap();
        let mut ordered_catalog = catalog.clone();
        ordered_catalog.insert(
            "build".to_string(),
            Arc::new(MemoryTableSource::new(
                "build",
                build_schema.clone(),
                vec![single_build_batch],
            )) as Arc<dyn TableSource>,
        );
        let run_ordered = |drivers: usize| {
            let build_cfg = ExecutionConfig::default()
                .with_num_drivers(1)
                .with_batch_size(512);
            let build_ctx = ExecutionContext::local(&build_cfg, &ordered_catalog);
            let (source, steps) = decompose_pipeline(&right_plan, &build_ctx, vec![]).unwrap();
            let cfg = ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_batch_size(512);
            let ctx = ExecutionContext::local(&cfg, &ordered_catalog);
            let pipe =
                run_decomposed_pipeline(source, steps, true, PipelineSinkKind::Collect, &ctx)
                    .unwrap();
            let GlobalSinkResult::Batches(stream) = pipe.sink_result else {
                panic!("expected Collect batches");
            };
            let mut out = Vec::new();
            while let Some(batch) = stream.next_batch().unwrap() {
                for r in batch.active_indices() {
                    if matches!(batch.column(0).get_scalar(r), ScalarValue::Null(_)) {
                        let ScalarValue::Int64(bv) = batch.column(1).get_scalar(r) else {
                            panic!("expected Int64 bv");
                        };
                        out.push(bv);
                    }
                }
            }
            out
        };
        assert_eq!(run_ordered(4), run_ordered(1));

        // 3. Union of two Right join + Project branches -> Collect (Branch -> Collect)
        let union_plan = PhysicalPlan::Union {
            inputs: vec![
                make_join_proj(JoinType::Right, 1),
                make_join_proj(JoinType::Right, 100),
            ],
            schema: proj_schema.clone(),
        };
        let mut expected_union = collect_pairs(&union_plan, 1, false, false);
        expected_union.sort_unstable();
        for bounded in [false, true] {
            let mut actual = collect_pairs(&union_plan, 4, false, bounded);
            actual.sort_unstable();
            assert_eq!(actual, expected_union, "Union Right join bounded={bounded}");
        }

        // 4. Full join + Project -> Collect
        let full_plan = make_join_proj(JoinType::Full, 7);
        let mut expected_full = collect_pairs(&full_plan, 1, false, false);
        expected_full.sort_unstable();
        let mut actual_full = collect_pairs(&full_plan, 4, false, false);
        actual_full.sort_unstable();
        assert_eq!(actual_full, expected_full);
    }

    #[test]
    fn incoming_advisory_rf_forwards_to_inner_build_and_skips_null_safe_or_outer() {
        use std::collections::HashMap;

        use goose_ir::DataType;
        use goose_ir::Field;
        use goose_ir::JoinType;
        use goose_ir::ScalarValue;
        use goose_ir::Schema;
        use goose_ir::TableScanSpec;
        use goose_vector::MemoryTableSource;
        use goose_vector::RowVector;
        use goose_vector::Vector;

        let probe_schema = Schema::new(vec![
            Field::new("pk", DataType::Int64, true),
            Field::new("pv", DataType::Int64, false),
        ]);
        let build_schema = Schema::new(vec![
            Field::new("bk", DataType::Int64, true),
            Field::new("bv", DataType::Int64, false),
        ]);
        let n = 500i64;
        let mut p_keys: Vec<ScalarValue> = (0..n).map(ScalarValue::Int64).collect();
        p_keys.push(ScalarValue::Null(DataType::Int64));
        let p_vals: Vec<ScalarValue> = (0..=n).map(ScalarValue::Int64).collect();
        let mut b_keys: Vec<ScalarValue> = (0..n).map(ScalarValue::Int64).collect();
        b_keys.push(ScalarValue::Null(DataType::Int64));
        let b_vals: Vec<ScalarValue> = (0..=n).map(|i| ScalarValue::Int64(i * 10)).collect();

        let probe_batch = RowVector::new(
            Arc::new(probe_schema.clone()),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &p_keys).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &p_vals).unwrap()),
            ],
        )
        .unwrap();
        let build_batch = RowVector::new(
            Arc::new(build_schema.clone()),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &b_keys).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &b_vals).unwrap()),
            ],
        )
        .unwrap();
        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "probe_t".to_string(),
            Arc::new(MemoryTableSource::new(
                "probe_t",
                probe_schema.clone(),
                vec![probe_batch],
            )),
        );
        catalog.insert(
            "build_t".to_string(),
            Arc::new(MemoryTableSource::new(
                "build_t",
                build_schema.clone(),
                vec![build_batch],
            )),
        );

        let make_join = |join_type: JoinType, null_safe: bool| {
            let mut fields = probe_schema.fields.clone();
            fields.extend(build_schema.fields.clone());
            PhysicalPlan::HashJoin {
                left: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("probe_t", probe_schema.clone()),
                }),
                right: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("build_t", build_schema.clone()),
                }),
                join_type,
                on: vec![(goose_ir::col("pk"), goose_ir::col("bk"))],
                null_equals_null: vec![null_safe],
                filter: None,
                output_projection: None,
                build_side: crate::planner::BuildSide::Right,
                schema: Schema::new(fields),
            }
        };

        let build_pipeline_out = |node: &ExecutionProfileNode| -> u64 {
            fn find_join(node: &ExecutionProfileNode) -> Option<&ExecutionProfileNode> {
                if node.operator.starts_with("HashJoin") {
                    return Some(node);
                }
                for child in &node.children {
                    if let Some(found) = find_join(child) {
                        return Some(found);
                    }
                }
                None
            }
            let join = find_join(node).expect("missing HashJoin profile");
            join.children
                .get(1)
                .expect("missing HashJoin build child profile")
                .metrics
                .rows_out
        };

        let cfg = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_morsel_size(64);
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let incoming = vec![RuntimeFilter::from_i64_range("pk", 10, 19, 0.02).advisory()];

        // 1. Inner join: incoming advisory RF forwards to build_t, pruning its build input to 10
        //    rows.
        let inner_plan = make_join(JoinType::Inner, false);
        let res = run_pipeline_with_filters(
            &inner_plan,
            PipelineSinkKind::Collect,
            &ctx,
            incoming.clone(),
        )
        .unwrap();
        assert_eq!(
            build_pipeline_out(&res.profile),
            10,
            "inner build side should be pruned by forwarded advisory RF"
        );
        let GlobalSinkResult::Batches(stream) = res.sink_result else {
            panic!("expected batches");
        };
        let mut out_rows = 0usize;
        while let Some(batch) = stream.next_batch().unwrap() {
            out_rows += batch.active_rows();
        }
        assert_eq!(out_rows, 10);

        // 2. Null-safe Inner join (IS NOT DISTINCT FROM): must NOT forward non-null advisory RF.
        let null_safe_plan = make_join(JoinType::Inner, true);
        let res = run_pipeline_with_filters(
            &null_safe_plan,
            PipelineSinkKind::Collect,
            &ctx,
            incoming.clone(),
        )
        .unwrap();
        assert_eq!(
            build_pipeline_out(&res.profile),
            (n + 1) as u64,
            "null-safe join must not forward advisory RF to build side"
        );

        // 3. Full outer join: must NOT forward advisory RF to build side (unmatched build rows
        //    stay).
        let full_plan = make_join(JoinType::Full, false);
        let res = run_pipeline_with_filters(&full_plan, PipelineSinkKind::Collect, &ctx, incoming)
            .unwrap();
        assert_eq!(
            build_pipeline_out(&res.profile),
            (n + 1) as u64,
            "full outer join must not forward advisory RF to build side"
        );
    }

    #[test]
    fn nested_grouped_membership_allows_unfiltered_enclosing_lookup_and_guards_selective() {
        use goose_io::MemoryTableSource;
        use goose_ir::col;
        use goose_ir::BinaryOp;
        use goose_ir::TableScanSpec;

        use crate::engine::HashMap;
        use crate::planner::BuildSide;
        use crate::planner::LeftBuild;

        let fact_schema = Arc::new(Schema::new(vec![Field::new(
            "f_ck",
            DataType::Int64,
            false,
        )]));
        let cust_schema = Arc::new(Schema::new(vec![
            Field::new("c_ck", DataType::Int64, false),
            Field::new("c_nk", DataType::Int64, false),
        ]));
        let nat_schema = Arc::new(Schema::new(vec![
            Field::new("n_nk", DataType::Int64, false),
            Field::new("n_tag", DataType::Int64, false),
        ]));

        // 100 matching customers out of 2,000 total so the grouped-probe membership
        // ratio (100 <= 2000 / 2) triggers filtering when admitted.
        let fact_batch = RowVector::new(
            fact_schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..100i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let cust_batch = RowVector::new(
            cust_schema.clone(),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(0..2000i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(0..2000i64)
                            .map(|i| ScalarValue::Int64(i % 5))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let nat_batch = RowVector::new(
            nat_schema.clone(),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(0..5i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(10..15i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let empty_nat_batch = RowVector::new(
            nat_schema.clone(),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &[]).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &[]).unwrap()),
            ],
        )
        .unwrap();

        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "fact".to_string(),
            Arc::new(MemoryTableSource::new(
                "fact",
                (*fact_schema).clone(),
                vec![fact_batch],
            )),
        );
        catalog.insert(
            "cust".to_string(),
            Arc::new(MemoryTableSource::new(
                "cust",
                (*cust_schema).clone(),
                vec![cust_batch],
            )),
        );
        catalog.insert(
            "nat".to_string(),
            Arc::new(MemoryTableSource::new(
                "nat",
                (*nat_schema).clone(),
                vec![nat_batch],
            )),
        );
        catalog.insert(
            "empty_nat".to_string(),
            Arc::new(MemoryTableSource::new(
                "empty_nat",
                (*nat_schema).clone(),
                vec![empty_nat_batch],
            )),
        );

        let inner_schema = Schema::new(vec![
            Field::new("f_ck", DataType::Int64, false),
            Field::new("c_ck", DataType::Int64, false),
            Field::new("c_nk", DataType::Int64, false),
        ]);
        let outer_schema = Schema::new(vec![
            Field::new("f_ck", DataType::Int64, false),
            Field::new("c_ck", DataType::Int64, false),
            Field::new("c_nk", DataType::Int64, false),
            Field::new("n_nk", DataType::Int64, false),
            Field::new("n_tag", DataType::Int64, false),
        ]);

        let make_plan = |nat_plan: PhysicalPlan, outer_filter: Option<Expr>| {
            let inner = PhysicalPlan::HashJoin {
                build_side: BuildSide::Left(LeftBuild::Membership {
                    keys: vec![(0, "c_ck".to_string())],
                    base: 2000,
                    replay_bytes: 1024,
                }),
                left: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("fact", (*fact_schema).clone()),
                }),
                right: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("cust", (*cust_schema).clone()),
                }),
                join_type: JoinType::Inner,
                on: vec![(col("f_ck"), col("c_ck"))],
                filter: None,
                null_equals_null: Vec::new(),
                output_projection: None,
                schema: inner_schema.clone(),
            };
            PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(inner),
                right: Box::new(nat_plan),
                join_type: JoinType::Inner,
                on: vec![(col("c_nk"), col("n_nk"))],
                filter: outer_filter,
                null_equals_null: Vec::new(),
                output_projection: None,
                schema: outer_schema.clone(),
            }
        };

        let cfg = ExecutionConfig::default().with_num_drivers(2);
        let ctx = ExecutionContext::local(&cfg, &catalog);

        // 1. Plain unfiltered dimension lookup above eager grouped-probe join:
        // membership filter is admitted and filters the inner build scan.
        let plan_unfiltered = make_plan(
            PhysicalPlan::Scan {
                spec: TableScanSpec::new("nat", (*nat_schema).clone()),
            },
            None,
        );
        let (out, prof) = execute_node(&plan_unfiltered, &ctx, &mut None).unwrap();
        assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 100);
        let prof_text = format!("{prof:?}");
        assert!(
            prof_text.contains("build scan filtered=true"),
            "unfiltered enclosing lookup should admit inner membership filter: {prof_text}"
        );

        // 2. Empty unfiltered lookup table still produces exact 0-row result.
        let plan_empty = make_plan(
            PhysicalPlan::Scan {
                spec: TableScanSpec::new("empty_nat", (*nat_schema).clone()),
            },
            None,
        );
        let (out_empty, _) = execute_node(&plan_empty, &ctx, &mut None).unwrap();
        assert_eq!(
            out_empty.iter().map(RowVector::active_rows).sum::<usize>(),
            0
        );

        // 3. Selective enclosing join (Filter over right scan, or scan with pushed
        // filters/limit) keeps nested_grouped=true so its selective filter stays
        // on the ordinary pipeline.
        let pred_nk0 = Expr::BinaryExpr {
            left: Box::new(col("n_nk")),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
            data_type: DataType::Boolean,
        };
        let plan_filtered = make_plan(
            PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("nat", (*nat_schema).clone()),
                }),
                predicate: pred_nk0.clone(),
            },
            None,
        );
        let (out_filtered, prof_filtered) = execute_node(&plan_filtered, &ctx, &mut None).unwrap();
        assert_eq!(
            out_filtered
                .iter()
                .map(RowVector::active_rows)
                .sum::<usize>(),
            20
        );
        let prof_filtered_text = format!("{prof_filtered:?}");
        assert!(
            !prof_filtered_text.contains("build scan filtered="),
            "filtered enclosing join must keep nested_grouped guard: {prof_filtered_text}"
        );

        let mut scan_with_filter = TableScanSpec::new("nat", (*nat_schema).clone());
        scan_with_filter.filters.push(pred_nk0);
        assert!(enclosing_join_may_filter(&make_plan(
            PhysicalPlan::Scan {
                spec: scan_with_filter,
            },
            None
        )));
        let mut scan_with_limit = TableScanSpec::new("nat", (*nat_schema).clone());
        scan_with_limit.limit = Some(1);
        assert!(enclosing_join_may_filter(&make_plan(
            PhysicalPlan::Scan {
                spec: scan_with_limit,
            },
            None
        )));

        // 4. Enclosing join with non-equi filter also keeps nested_grouped=true.
        let plan_join_filter = make_plan(
            PhysicalPlan::Scan {
                spec: TableScanSpec::new("nat", (*nat_schema).clone()),
            },
            Some(Expr::BinaryExpr {
                left: Box::new(col("n_tag")),
                op: BinaryOp::Eq,
                right: Box::new(Expr::Literal(ScalarValue::Int64(10))),
                data_type: DataType::Boolean,
            }),
        );
        let (out_jf, prof_jf) = execute_node(&plan_join_filter, &ctx, &mut None).unwrap();
        assert_eq!(out_jf.iter().map(RowVector::active_rows).sum::<usize>(), 20);
        let prof_jf_text = format!("{prof_jf:?}");
        assert!(
            !prof_jf_text.contains("build scan filtered="),
            "enclosing join with filter must keep nested_grouped guard: {prof_jf_text}"
        );
    }

    #[test]
    fn disjunctive_left_semi_filter_pushes_below_hash_agg_and_guards_unsound_cases() {
        use std::collections::HashMap;

        use goose_ir::col_ref;
        use goose_ir::next_column_id;
        use goose_ir::BinaryOp;
        use goose_ir::Field;
        use goose_ir::ScalarFunc;
        use goose_ir::TableScanSpec;
        use goose_vector::MemoryTableSource;
        use goose_vector::TableSource;

        let make_field =
            |name: &str, dt: DataType| Field::new(name, dt, true).with_id(next_column_id());
        let f_k1 = make_field("ss_item_sk", DataType::Int32);
        let f_k2 = make_field("ss_customer_sk", DataType::Int32);
        let f_qty = make_field("ss_qty", DataType::Int32);
        let f_big = make_field("ss_big", DataType::Int64);
        let fact_schema = Schema::new(vec![
            f_k1.clone(),
            f_k2.clone(),
            f_qty.clone(),
            f_big.clone(),
        ]);

        let t1_k1 = make_field("ws_item_sk", DataType::Int32);
        let t1_k2 = make_field("ws_customer_sk", DataType::Int32);
        let t1_v = make_field("ws_qty", DataType::Int64);
        let t1_schema = Schema::new(vec![t1_k1.clone(), t1_k2.clone(), t1_v.clone()]);

        let t2_k1 = make_field("cs_item_sk", DataType::Int32);
        let t2_k2 = make_field("cs_customer_sk", DataType::Int32);
        let t2_v = make_field("cs_qty", DataType::Int64);
        let t2_schema = Schema::new(vec![t2_k1.clone(), t2_k2.clone(), t2_v.clone()]);

        // Groups:
        // (1, 10): matches T1 only (ws_qty=5) -> survives
        // (2, 20): matches T2 only (cs_qty=7) -> survives
        // (3, 30): matches both T1 (0) and T2 (9) -> survives
        // (4, 40): matches T1 (0) only -> survives semi-filter, rejected by Filter (ws_qty=0)
        // (5, 50)..(24, 240): unmatched in both -> dropped by UnionSemiFilterExec before HashAgg
        // (NULL, 99): NULL key -> dropped by UnionSemiFilterExec before HashAgg
        let mut fk1 = vec![
            ScalarValue::Int32(1),
            ScalarValue::Int32(1),
            ScalarValue::Int32(2),
            ScalarValue::Int32(3),
            ScalarValue::Int32(4),
            ScalarValue::Null(DataType::Int32),
        ];
        let mut fk2 = vec![
            ScalarValue::Int32(10),
            ScalarValue::Int32(10),
            ScalarValue::Int32(20),
            ScalarValue::Int32(30),
            ScalarValue::Int32(40),
            ScalarValue::Int32(99),
        ];
        let mut fqty = vec![
            ScalarValue::Int32(3),
            ScalarValue::Int32(4),
            ScalarValue::Int32(8),
            ScalarValue::Int32(9),
            ScalarValue::Int32(11),
            ScalarValue::Int32(2),
        ];
        let mut fbig = vec![
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
            ScalarValue::Int64(3),
            ScalarValue::Int64(4),
            ScalarValue::Int64(5),
            ScalarValue::Int64(6),
        ];
        for i in 5..25i32 {
            fk1.push(ScalarValue::Int32(i));
            fk2.push(ScalarValue::Int32(i * 10));
            fqty.push(ScalarValue::Int32(1));
            fbig.push(ScalarValue::Int64(1));
        }
        let make_fact = |k1: &[ScalarValue],
                         k2: &[ScalarValue],
                         qty: &[ScalarValue],
                         big_vals: &[ScalarValue]| {
            RowVector::new(
                Arc::new(fact_schema.clone()),
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Int32, k1).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int32, k2).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int32, qty).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int64, big_vals).unwrap()),
                ],
            )
            .unwrap()
        };
        let t1_batch = RowVector::new(
            Arc::new(t1_schema.clone()),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int32,
                        &[
                            ScalarValue::Int32(1),
                            ScalarValue::Int32(3),
                            ScalarValue::Int32(4),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int32,
                        &[
                            ScalarValue::Int32(10),
                            ScalarValue::Int32(30),
                            ScalarValue::Int32(40),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[
                            ScalarValue::Int64(5),
                            ScalarValue::Int64(0),
                            ScalarValue::Int64(0),
                        ],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let t2_batch = RowVector::new(
            Arc::new(t2_schema.clone()),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int32,
                        &[ScalarValue::Int32(2), ScalarValue::Int32(3)],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int32,
                        &[ScalarValue::Int32(20), ScalarValue::Int32(30)],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[ScalarValue::Int64(7), ScalarValue::Int64(9)],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();

        let sum_f = make_field("ss_qty_sum", DataType::Int64);
        let agg_schema = Schema::new(vec![f_k1.clone(), f_k2.clone(), sum_f.clone()]);
        let j1_schema = Schema::new(vec![
            f_k1.clone(),
            f_k2.clone(),
            sum_f.clone(),
            t1_k1.clone(),
            t1_k2.clone(),
            t1_v.clone(),
        ]);
        let j2_schema = Schema::new(vec![
            f_k1.clone(),
            f_k2.clone(),
            sum_f.clone(),
            t1_k1.clone(),
            t1_k2.clone(),
            t1_v.clone(),
            t2_k1.clone(),
            t2_k2.clone(),
            t2_v.clone(),
        ]);

        let build_plan = |sum_col: &Field, predicate: Expr| {
            let agg = PhysicalPlan::HashAgg {
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("fact", fact_schema.clone()),
                }),
                group_exprs: vec![col_ref(&f_k1), col_ref(&f_k2)],
                aggr_exprs: vec![goose_ir::sum(col_ref(sum_col))],
                mode: HashAggMode::Single,
                default_groups: vec![],
                default_key_positions: vec![],
                schema: agg_schema.clone(),
            };
            let j1 = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(agg),
                right: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("t1", t1_schema.clone()),
                }),
                join_type: JoinType::Left,
                on: vec![
                    (col_ref(&f_k1), col_ref(&t1_k1)),
                    (col_ref(&f_k2), col_ref(&t1_k2)),
                ],
                null_equals_null: vec![false, false],
                filter: None,
                schema: j1_schema.clone(),
                output_projection: None,
            };
            let j2 = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(j1),
                right: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("t2", t2_schema.clone()),
                }),
                join_type: JoinType::Left,
                on: vec![
                    (col_ref(&f_k1), col_ref(&t2_k1)),
                    (col_ref(&f_k2), col_ref(&t2_k2)),
                ],
                null_equals_null: vec![false, false],
                filter: None,
                schema: j2_schema.clone(),
                output_projection: None,
            };
            PhysicalPlan::Filter {
                input: Box::new(j2),
                predicate,
            }
        };

        let coalesce_gt_zero = |col: &Field, default: i64| Expr::BinaryExpr {
            left: Box::new(Expr::ScalarFunction {
                func: ScalarFunc::Coalesce,
                args: vec![col_ref(col), Expr::Literal(ScalarValue::Int64(default))],
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
            data_type: DataType::Boolean,
        };
        let ds78_pred = Expr::BinaryExpr {
            left: Box::new(coalesce_gt_zero(&t1_v, 0)),
            op: BinaryOp::Or,
            right: Box::new(coalesce_gt_zero(&t2_v, 0)),
            data_type: DataType::Boolean,
        };

        let has_semi_node = |profile: &crate::ExecutionProfile| {
            fn walk(n: &ExecutionProfileNode) -> Option<u64> {
                if n.operator.starts_with("UnionSemiFilterExec") {
                    return Some(n.metrics.rows_out);
                }
                n.children.iter().find_map(walk)
            }
            profile.root.as_ref().and_then(walk)
        };

        let catalog = HashMap::from([
            (
                "fact".to_string(),
                Arc::new(MemoryTableSource::new(
                    "fact",
                    fact_schema.clone(),
                    vec![make_fact(&fk1, &fk2, &fqty, &fbig)],
                )) as Arc<dyn TableSource>,
            ),
            (
                "t1".to_string(),
                Arc::new(MemoryTableSource::new(
                    "t1",
                    t1_schema.clone(),
                    vec![t1_batch],
                )) as Arc<dyn TableSource>,
            ),
            (
                "t2".to_string(),
                Arc::new(MemoryTableSource::new(
                    "t2",
                    t2_schema.clone(),
                    vec![t2_batch],
                )) as Arc<dyn TableSource>,
            ),
        ]);
        let cfg = ExecutionConfig::default().with_num_drivers(2);
        let ctx = ExecutionContext::local(&cfg, &catalog);

        // 1. Positive DS78-shaped case: fires UnionSemiFilterExec, drops 21 unmatched/NULL rows
        //    before HashAgg, and produces exact surviving groups.
        let plan = build_plan(&f_qty, ds78_pred.clone());
        let (batches, profile) = crate::engine::execute_physical_plan(&plan, &ctx).unwrap();
        assert_eq!(
            has_semi_node(&profile),
            Some(5),
            "only the 5 rows matching T1 U T2 should reach HashAgg"
        );
        let mut got: Vec<(i32, i64)> = Vec::new();
        for b in batches {
            let b = b.compact();
            for r in 0..b.num_rows {
                let ScalarValue::Int32(k1) = b.column(0).get_scalar(r) else {
                    panic!("expected Int32 k1");
                };
                let ScalarValue::Int64(sum) = b.column(2).get_scalar(r) else {
                    panic!("expected Int64 sum");
                };
                got.push((k1, sum));
            }
        }
        got.sort_unstable();
        assert_eq!(got, vec![(1, 7), (2, 8), (3, 9)]);

        // 2. Both build tables empty: fires UnionSemiFilterExec, drops all rows, returns empty.
        let empty_catalog = HashMap::from([
            ("fact".to_string(), Arc::clone(&catalog["fact"])),
            (
                "t1".to_string(),
                Arc::new(MemoryTableSource::new("t1", t1_schema.clone(), vec![]))
                    as Arc<dyn TableSource>,
            ),
            (
                "t2".to_string(),
                Arc::new(MemoryTableSource::new("t2", t2_schema.clone(), vec![]))
                    as Arc<dyn TableSource>,
            ),
        ]);
        let empty_ctx = ExecutionContext::local(&cfg, &empty_catalog);
        let (empty_batches, empty_prof) =
            crate::engine::execute_physical_plan(&plan, &empty_ctx).unwrap();
        assert_eq!(has_semi_node(&empty_prof), Some(0));
        assert_eq!(
            empty_batches.iter().map(|b| b.active_rows()).sum::<usize>(),
            0
        );

        // 3. Negative case: non-null-rejecting filter (COALESCE(ws_qty, 1) > 0) must NOT fire.
        let non_rejecting = Expr::BinaryExpr {
            left: Box::new(coalesce_gt_zero(&t1_v, 1)),
            op: BinaryOp::Or,
            right: Box::new(coalesce_gt_zero(&t2_v, 0)),
            data_type: DataType::Boolean,
        };
        let (nr_batches, nr_prof) =
            crate::engine::execute_physical_plan(&build_plan(&f_qty, non_rejecting), &ctx).unwrap();
        assert_eq!(has_semi_node(&nr_prof), None);
        assert_eq!(
            nr_batches.iter().map(|b| b.active_rows()).sum::<usize>(),
            24
        );

        // 4. Negative case: filter referencing probe column must NOT fire.
        let probe_ref = Expr::BinaryExpr {
            left: Box::new(coalesce_gt_zero(&t1_v, 0)),
            op: BinaryOp::Or,
            right: Box::new(Expr::BinaryExpr {
                left: Box::new(col_ref(&sum_f)),
                op: BinaryOp::Gt,
                right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
                data_type: DataType::Boolean,
            }),
            data_type: DataType::Boolean,
        };
        let (pr_batches, pr_prof) =
            crate::engine::execute_physical_plan(&build_plan(&f_qty, probe_ref), &ctx).unwrap();
        assert_eq!(has_semi_node(&pr_prof), None);
        assert_eq!(
            pr_batches.iter().map(|b| b.active_rows()).sum::<usize>(),
            25
        );

        // 5. Negative case: unproved SUM(Int64) -> Int64 overflow on an unmatched group must NOT be
        //    hidden by UnionSemiFilterExec.
        fk1.push(ScalarValue::Int32(999));
        fk2.push(ScalarValue::Int32(9990));
        fqty.push(ScalarValue::Int32(1));
        fbig.push(ScalarValue::Int64(i64::MAX));
        fk1.push(ScalarValue::Int32(999));
        fk2.push(ScalarValue::Int32(9990));
        fqty.push(ScalarValue::Int32(1));
        fbig.push(ScalarValue::Int64(1));
        let mut overflow_catalog = catalog.clone();
        overflow_catalog.insert(
            "fact".to_string(),
            Arc::new(MemoryTableSource::new(
                "fact",
                fact_schema.clone(),
                vec![make_fact(&fk1, &fk2, &fqty, &fbig)],
            )) as Arc<dyn TableSource>,
        );
        let overflow_ctx = ExecutionContext::local(&cfg, &overflow_catalog);
        let overflow_res =
            crate::engine::execute_physical_plan(&build_plan(&f_big, ds78_pred), &overflow_ctx);
        assert!(
            overflow_res.is_err(),
            "unproved SUM(Int64) overflow on unmatched group must not be hidden"
        );
    }
}

#[cfg(test)]
mod driver_abort_tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;

    #[test]
    fn first_driver_error_retires_siblings() {
        // Siblings would spin until this bound if the failure did not stop them.
        const SIBLING_STEP_BOUND: usize = 1 << 26;
        let failed = AtomicBool::new(false);
        let sibling_steps = AtomicUsize::new(0);
        let exhausted = AtomicBool::new(false);
        let init = |driver| {
            Ok(SinkDriverState {
                sink: DriverSink::Collect(SpillableBatchBuffer::new(
                    None,
                    None,
                    OperatorMetrics::new_arc(),
                    "Driver abort test",
                )),
                scratches: Vec::new(),
                cursor: driver,
                blocked: None,
                has_open_claim: false,
            })
        };
        let advance = |state: &mut SinkDriverState<'_, usize>| {
            if state.cursor == 0 {
                failed.store(true, Ordering::Release);
                return Err(ExecError::internal("first driver failed").into());
            }
            if sibling_steps.fetch_add(1, Ordering::Relaxed) >= SIBLING_STEP_BOUND {
                exhausted.store(true, Ordering::Relaxed);
                return Ok(false);
            }
            Ok(true)
        };
        let err = run_driver_tasks_quanta(4, &init, &advance)
            .err()
            .expect("the failing driver must fail the pipeline");
        assert!(failed.load(Ordering::Acquire));
        assert!(err.to_string().contains("first driver failed"), "{err}");
        assert!(
            !exhausted.load(Ordering::Relaxed),
            "siblings kept running after the first error"
        );
    }
}
