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

//! Hash join build: materialize a build side, pin or spill its table, and attach the
//! resulting probe step (including grace partition replay) to a pipeline source.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::SpillFileReader;
use goose_vector::TableSource;
use parking_lot::Mutex;

use super::join_filters::collect_join_advisory_filters;
use super::join_filters::try_build_elided_exact_rf;
use super::run_pipeline_with_filters;
use super::stage::run_decomposed_pipeline;
use super::PipelineSinkKind;
use crate::engine::execute_node;
use crate::engine::steps::coerce_join_key;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::ExecutionContext;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_join::spill::can_grace_spill;
use crate::operators::hash_join::spill::GraceBuildCollector;
use crate::operators::hash_join::spill::GraceBuildOutcome;
use crate::operators::hash_join::spill::GracePartitionWriters;
use crate::operators::hash_join::spill::GraceSource;
use crate::operators::hash_join::spill::SpillKeyRange;
use crate::operators::hash_join::HashJoinTable;
use crate::planner::filter_lineage;
use crate::planner::PhysicalPlan;
use crate::pool::MorselThreadPool;
use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;

pub(super) enum BuiltJoin {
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

pub(super) struct GraceSpilledJoin {
    filter: Option<RuntimeFilter>,
    build_readers: Vec<Option<Box<dyn SpillFileReader>>>,
    metrics: Arc<OperatorMetrics>,
    right_profile: ExecutionProfileNode,
    probe_keys: Vec<Expr>,
    build_keys: Vec<Expr>,
}

pub(super) enum GraceProbeInput<'a> {
    Plan(&'a PhysicalPlan, Vec<RuntimeFilter>),
    Decomposed(Box<PipelineSource<'a>>, Vec<StreamStep>),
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
        PhysicalPlan::Window { input, .. } if crate::engine::steps::streams_row_numbers(plan) => {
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

pub(super) fn build_one_join(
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
            let mut donor = input_charge.take().expect("charged Grace build");
            // Convert the collector's deduplicated charge to per-batch leases before
            // any worker drops a batch. Shared slabs stay charged through their last use.
            let mut pending = Vec::with_capacity(build_batches.len());
            for batch in build_batches {
                let mut slabs = SharedSlabs::default();
                batch.visit_allocations(|id, bytes| {
                    slabs.insert((id, bytes), bytes);
                });
                let mut lease = MemoryReservation::new(donor.pool().cloned(), "GraceBuildDrain");
                let private = size_of::<RowVector>()
                    + batch.columns.capacity() * size_of::<Arc<goose_vector::Vector>>();
                lease.charge_batch(private, slabs, Some(&mut donor))?;
                pending.push(Mutex::new(Some((batch, lease))));
            }
            drop(donor);
            MorselThreadPool::global()
                .map(pending.len(), ctx.config.num_drivers, |i| {
                    ctx.check_cancelled()?;
                    let (batch, _lease) = pending[i].lock().take().expect("batch claimed once");
                    writers.write_batch(batch)
                })
                .into_iter()
                .collect::<exn::Result<(), _>>()?;
            let build_readers = writers.finish()?;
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

pub(super) fn full_join_step(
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
pub(in crate::engine) fn join_materialized_probe<'plan>(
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

pub(super) fn attach_built_join<'plan>(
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

pub(super) fn execute_grace_join_step(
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
    let probe_writers = Arc::new(
        GracePartitionWriters::new(
            "grace_probe",
            spilled.probe_keys.clone(),
            Arc::clone(&spill_rt),
            Arc::clone(&spilled.metrics),
            0,
            spilled.build_readers.len(),
        )
        .with_memory_pool(ctx.memory_pool.clone()),
    );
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

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::count_star;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_vector::SpillRuntime;
    use goose_vector::Vector;

    use super::*;
    use crate::engine::grouping::sink::AggregateSink;
    use crate::memory_pool::MemoryPool;
    use crate::operators::hash_agg::spill::AggSpillCoordinator;
    use crate::operators::hash_agg::HashAggExec;
    use crate::operators::hash_agg::HashAggMode;

    #[test]
    fn aggregate_sink_flush_releases_partition_staging() {
        let pool = MemoryPool::new(16 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let output = Arc::new(Schema::new(vec![
            schema.fields[0].clone(),
            Field::new("n", DataType::Int64, false),
        ]));
        let exec = Arc::new(
            HashAggExec::new(
                vec![col("k")],
                &[count_star()],
                &schema,
                HashAggMode::Single,
                output,
                1,
                OperatorMetrics::new_arc(),
            )
            .unwrap()
            .with_memory_pool(Some(&pool)),
        );
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let spill = Arc::new(AggSpillCoordinator::new(
            exec.clone(),
            runtime.clone(),
            256,
            Some(&pool),
            1,
        ));
        let mut sink = AggregateSink::new(exec, Some(spill), Some(pool.clone()));
        let key = Arc::new(Vector::new_constant(ScalarValue::Int64(42), 1));
        sink.ingest(&RowVector::new(schema, vec![key]).unwrap(), None)
            .unwrap();
        assert!(pool.reserved_bytes() > 0);
        sink.flush_memory().unwrap();
        assert!(runtime.files_created() > 0);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
