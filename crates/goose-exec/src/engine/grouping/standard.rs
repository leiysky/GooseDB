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

//! Hash grouping over a decomposed pipeline: parallel group sizing from certified key
//! domains, spill coordination, and finalization of per-driver states.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;

use super::bare_column_index;
use super::dictionary::GroupDictionary;
use crate::engine::pipeline::run_decomposed_pipeline;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::ExecutionContext;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::distinct::SetResources;
use crate::operators::filter::FilterOp;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::operators::hash_agg::spill::DistinctAggregation;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::project::ProjectOp;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

pub(super) struct StreamingDistinctPlan {
    dedup_exec: Arc<HashAggExec>,
    parent_exec: Arc<HashAggExec>,
}

fn rewrite_single_distinct_agg_expr(expr: &Expr, distinct_col: &Expr) -> Option<Expr> {
    match expr {
        Expr::Alias { expr: inner, name } => Some(Expr::Alias {
            expr: Box::new(rewrite_single_distinct_agg_expr(inner, distinct_col)?),
            name: name.clone(),
        }),
        Expr::Aggregate {
            func,
            args,
            distinct: true,
            filter: None,
            order_by,
            data_type,
        } if args.len() == 1
            && order_by.is_empty()
            && matches!(
                func,
                AggFunc::Count | AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max
            ) =>
        {
            Some(Expr::Aggregate {
                func: *func,
                args: vec![distinct_col.clone()],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: data_type.clone(),
            })
        }
        _ => None,
    }
}

fn expr_uses_any_input_slot(expr: &Expr, schema: &Schema, slots: &[usize]) -> bool {
    if slots.is_empty() {
        return false;
    }
    expr.any_expr(&mut |node| {
        matches!(node, Expr::Column { .. })
            && bare_column_index(node, schema).is_some_and(|slot| slots.contains(&slot))
    })
}

/// Lowers single-distinct-expression `HashAgg(Single)` into a streaming two-stage pipeline:
/// Stage 1 deduplicates `(group_keys..., distinct_arg)` through the standard parallel radix +
/// spillable `HashAggExec`, and streams finalized partitions directly into Stage 2's non-distinct
/// `HashAggExec` without materializing raw input rows or per-group `TableSet`s.
pub(super) fn prepare_streaming_distinct_grouping(
    agg_exec: &HashAggExec,
    raw_aggr_exprs: &[Expr],
    input_schema: &Schema,
    dictionaries: &[GroupDictionary],
    default_groups: &[Vec<ScalarValue>],
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<StreamingDistinctPlan>, ExecError> {
    if agg_exec.mode != HashAggMode::Single
        || agg_exec.positional_groups
        || !default_groups.is_empty()
        || agg_exec.agg_specs.is_empty()
        || agg_exec.agg_specs.len() != raw_aggr_exprs.len()
    {
        return Ok(None);
    }
    let first = &agg_exec.agg_specs[0];
    let Some(distinct_expr) = first.arg_expr.as_ref() else {
        return Ok(None);
    };
    let distinct_type = &first.input_type;
    let all_compatible = agg_exec.agg_specs.iter().all(|spec| {
        spec.distinct
            && spec.filter_expr.is_none()
            && spec.order_by.is_empty()
            && spec.extra_arg.is_none()
            && matches!(
                spec.func,
                AggFunc::Count | AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max
            )
            && spec.arg_expr.as_ref() == Some(distinct_expr)
            && &spec.input_type == distinct_type
    });
    if !all_compatible {
        return Ok(None);
    }
    // Dictionary-encoded slots replace raw strings with opaque integer codes. `COUNT` is invariant
    // under any bijection preserving NULLs, while value-sensitive aggregates require raw values.
    if !dictionaries.is_empty()
        && !agg_exec
            .agg_specs
            .iter()
            .all(|spec| spec.func == AggFunc::Count)
    {
        let dict_slots: Vec<usize> = dictionaries.iter().map(|d| d.input_slot).collect();
        if expr_uses_any_input_slot(distinct_expr, input_schema, &dict_slots) {
            return Ok(None);
        }
    }

    let num_groups = agg_exec.group_exprs.len();
    let mut dedup_group_exprs = Vec::with_capacity(num_groups + 1);
    dedup_group_exprs.extend(agg_exec.group_exprs.iter().cloned());
    dedup_group_exprs.push(distinct_expr.clone());

    let mut dedup_fields = Vec::with_capacity(num_groups + 1);
    for i in 0..num_groups {
        dedup_fields.push(
            agg_exec
                .output_schema
                .field(i)
                .clone()
                .with_name(format!("__dedup_key_{i}"))
                .with_id(goose_ir::next_column_id()),
        );
    }
    dedup_fields.push(
        goose_ir::Field::new("__distinct_arg", distinct_type.clone(), true)
            .with_id(goose_ir::next_column_id()),
    );
    let dedup_schema = Arc::new(Schema::new(dedup_fields));
    let distinct_col_ref = goose_ir::col_ref(&dedup_schema.fields[num_groups]);
    let Some(parent_aggr_exprs) = raw_aggr_exprs
        .iter()
        .map(|expr| rewrite_single_distinct_agg_expr(expr, &distinct_col_ref))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };

    let dedup_metrics = OperatorMetrics::new_arc();
    let mut dedup_exec = HashAggExec::new(
        dedup_group_exprs,
        &[],
        input_schema,
        HashAggMode::Single,
        Arc::clone(&dedup_schema),
        ctx.config.aggregate_partitions(),
        dedup_metrics,
    )?
    .with_memory_pool(ctx.memory_pool.as_ref());
    configure_parallel_groups(&mut dedup_exec, input_schema, ctx);

    let parent_group_exprs: Vec<Expr> = dedup_schema.fields[..num_groups]
        .iter()
        .map(goose_ir::col_ref)
        .collect();
    let parent_metrics = OperatorMetrics::new_arc();
    let mut parent_exec = HashAggExec::new(
        parent_group_exprs,
        &parent_aggr_exprs,
        &dedup_schema,
        HashAggMode::Single,
        Arc::clone(&agg_exec.output_schema),
        ctx.config.aggregate_partitions(),
        parent_metrics,
    )?
    .with_memory_pool(ctx.memory_pool.as_ref());
    configure_parallel_groups(&mut parent_exec, &dedup_schema, ctx);

    Ok(Some(StreamingDistinctPlan {
        dedup_exec: Arc::new(dedup_exec),
        parent_exec: Arc::new(parent_exec),
    }))
}

pub(super) fn execute_streaming_distinct_grouping(
    plan: StreamingDistinctPlan,
    source: PipelineSource,
    steps: Vec<StreamStep>,
    final_filter: Option<&FilterOp>,
    nonowner_global: bool,
    metrics: &Arc<OperatorMetrics>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(ExecutionProfileNode, BatchStream, Arc<HashAggExec>), ExecError> {
    let StreamingDistinctPlan {
        dedup_exec,
        parent_exec,
    } = plan;
    let dedup_spill = aggregate_spill_coordinator(&dedup_exec, ctx);
    let dedup_pipe = run_decomposed_pipeline(
        source,
        steps,
        false,
        PipelineSinkKind::HashAgg(Arc::clone(&dedup_exec), dedup_spill.clone()),
        ctx,
    )?;
    let GlobalSinkResult::AggStates(dedup_parts) = dedup_pipe.sink_result else {
        unreachable!()
    };

    let parent_spill = aggregate_spill_coordinator(&parent_exec, ctx);
    let make_parent_sink = || {
        super::sink::AggregateSink::new(
            Arc::clone(&parent_exec),
            parent_spill.clone(),
            ctx.memory_pool.clone(),
        )
    };
    let parent_sinks = parking_lot::Mutex::new(vec![make_parent_sink()]);
    let parallel_parent = ctx.config.num_drivers > 1
        && ctx.memory_pool.as_ref().is_none_or(|p| {
            p.limit_bytes() >= ctx.config.num_drivers.saturating_mul(16 * 1024 * 1024)
        });

    let dedup_coordinated = dedup_spill
        .as_ref()
        .filter(|c| c.handles_finalization(&dedup_parts));
    let consume = |batch: RowVector| -> exn::Result<Option<RowVector>, ExecError> {
        ctx.check_cancelled()?;
        if batch.active_rows() == 0 {
            return Ok(None);
        }
        if parallel_parent {
            let mut sink = parent_sinks.lock().pop().unwrap_or_else(make_parent_sink);
            let res = sink.ingest(&batch, None);
            parent_sinks.lock().push(sink);
            res?;
        } else {
            parent_sinks.lock()[0].ingest(&batch, None)?;
        }
        Ok(None)
    };

    if let Some(coord) = dedup_coordinated {
        coord.finalize(
            dedup_parts,
            Some(&consume),
            ctx.memory_pool.clone(),
            ctx.effective_cancelled(),
            ctx.parent_cancelled,
        )?;
    } else {
        let (states, reservations): (Vec<DriverAggState>, Vec<MemoryReservation>) =
            dedup_parts.into_iter().unzip();
        let start = Instant::now();
        dedup_exec.finalize_with_sink(
            states,
            ctx.config.num_drivers,
            ctx.config.batch_size,
            Some(&consume),
        )?;
        dedup_exec
            .metrics
            .add_wall_ns(start.elapsed().as_nanos() as u64);
        let num_drivers = ctx.config.num_drivers.max(1);
        if reservations.len() > 1 && num_drivers > 1 {
            let _ = crate::operators::hash_agg::run_partition_merge_tasks(
                reservations,
                num_drivers,
                |reservation| {
                    drop(reservation);
                    Ok(Vec::<()>::new())
                },
            );
        } else {
            drop(reservations);
        }
    }

    let parent_states: Vec<(DriverAggState, MemoryReservation)> = parent_sinks
        .into_inner()
        .into_iter()
        .map(super::sink::AggregateSink::finish)
        .collect::<exn::Result<Vec<_>, ExecError>>()?;

    let out_batches = finalize_standard_grouping_states(
        &parent_exec,
        parent_spill.as_ref(),
        parent_states,
        final_filter,
        None,
        nonowner_global,
        ctx,
    )?;

    let dedup_snap = dedup_exec.metrics.snapshot();
    let parent_snap = parent_exec.metrics.snapshot();
    metrics.add_rows_in(dedup_snap.rows_in);
    metrics.add_batches_in(dedup_snap.batches_in);
    metrics.add_rows_out(parent_snap.rows_out);
    metrics.add_batches_out(parent_snap.batches_out);
    metrics.add_output_bytes(parent_snap.output_bytes);
    metrics.add_wall_ns(
        dedup_snap
            .wall_time_ns
            .saturating_add(parent_snap.wall_time_ns),
    );
    metrics.add_spilled_bytes(
        dedup_snap
            .spilled_bytes
            .saturating_add(parent_snap.spilled_bytes),
    );
    metrics.add_spill_files(
        dedup_snap
            .spill_files
            .saturating_add(parent_snap.spill_files),
    );
    Ok((dedup_pipe.profile, out_batches, parent_exec))
}

pub(super) fn execute_raw_spill_grouping(
    mut agg_exec_inner: HashAggExec,
    source: PipelineSource,
    steps: Vec<StreamStep>,
    metrics: &Arc<OperatorMetrics>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(ExecutionProfileNode, BatchStream, Arc<HashAggExec>), ExecError> {
    // Persist only group keys and aggregate arguments. Evaluate expressions once,
    // while the input selection still describes their SQL evaluation domain.
    let mut exprs = Vec::new();
    let mut fields = Vec::new();
    let mut bind = |expr: &mut Expr, dt: &DataType| {
        let field = goose_ir::Field::new(format!("value_{}", fields.len()), dt.clone(), true);
        exprs.push(std::mem::replace(expr, goose_ir::col_ref(&field)));
        fields.push(field);
    };
    for (expr, dt) in agg_exec_inner
        .group_exprs
        .iter_mut()
        .zip(&agg_exec_inner.key_types)
    {
        bind(expr, dt);
    }
    for spec in Arc::make_mut(&mut agg_exec_inner.agg_specs) {
        let predicate = spec.filter_expr.clone();
        if let Some(filter) = &mut spec.filter_expr {
            bind(filter, &DataType::Boolean);
        }
        let mut bind_arg = |arg: &mut Expr, dt: &DataType| {
            if let Some(pred) = &predicate {
                *arg = Expr::Case {
                    operand: None,
                    when_then: vec![(pred.clone(), arg.take())],
                    else_expr: None,
                    data_type: dt.clone(),
                };
            }
            bind(arg, dt);
        };
        if let Some(expr) = &mut spec.arg_expr {
            bind_arg(expr, &spec.input_type);
        }
        for sort in Arc::make_mut(&mut spec.order_by) {
            let dt = sort.expr.get_type();
            bind_arg(&mut sort.expr, &dt);
        }
        // The HLL accuracy argument is configuration read from a literal.
        if !spec.capabilities().config_extra_arg {
            if let Some(expr) = &mut spec.extra_arg {
                bind_arg(expr, &spec.extra_type);
            }
        }
    }
    let projected = OperatorMetrics::new_arc();
    let op = Arc::new(ProjectOp::new(
        exprs,
        Arc::new(Schema::new(fields)),
        projected.clone(),
    ));
    let resources = SetResources {
        pool: ctx.memory_pool.clone(),
        spill: ctx.spill_runtime.clone(),
        metrics: metrics.clone(),
    };
    let result = run_decomposed_pipeline(
        source,
        steps,
        false,
        PipelineSinkKind::SetInput(resources.clone(), Some(op)),
        ctx,
    )?;
    let GlobalSinkResult::SetInput(input) = result.sink_result else {
        unreachable!()
    };
    let out = if nonowner_global && input.num_rows() == 0 {
        BatchStream::default()
    } else {
        DistinctAggregation {
            exec: &agg_exec_inner,
            resources,
            batch_size: ctx.config.batch_size,
            cancelled: ctx.effective_cancelled(),
            parent_cancelled: ctx.parent_cancelled,
        }
        .evaluate(input, ctx.config.num_drivers)?
    };
    let raw = projected.snapshot();
    metrics.add_rows_in(raw.rows_in);
    metrics.add_batches_in(raw.batches_in);
    metrics.add_rows_out(out.num_rows() as u64);
    metrics.add_batches_out(out.num_batches() as u64);
    Ok((result.profile, out, Arc::new(agg_exec_inner)))
}

pub(in crate::engine) fn configure_parallel_groups(
    exec: &mut HashAggExec,
    schema: &Schema,
    ctx: &ExecutionContext<'_>,
) {
    configure_parallel_groups_with_domain(exec, schema, None, ctx);
}

pub(super) fn configure_parallel_groups_with_domain(
    exec: &mut HashAggExec,
    schema: &Schema,
    certified_max_groups: Option<usize>,
    ctx: &ExecutionContext<'_>,
) {
    let memory_limit = ctx
        .memory_pool
        .as_ref()
        .map(|pool| pool.limit_bytes())
        .or(ctx.config.memory_limit_bytes);
    if certified_max_groups.is_some_and(|max_groups| {
        exec.prefers_partitioned_for_bounded_domain(
            max_groups,
            ctx.config.num_drivers,
            memory_limit,
        )
    }) {
        return;
    }
    exec.enable_shared_partitions(
        schema,
        ctx.config.num_drivers,
        memory_limit,
        ctx.spill_runtime.is_some(),
    );
}

/// Traces a bare single-column integral group key backward through strictly domain-preserving
/// pipeline steps (and join probe sides) to a base `TableSource`, returning the certified upper
/// bound `(max - min + 1) + 1(NULL)` on distinct groups from `TableSource::integer_bounds`.
pub(super) fn certified_single_int_group_domain(
    source: &PipelineSource<'_>,
    steps: &[StreamStep],
    eff_input_schema: &Schema,
    group_exprs: &[Expr],
) -> Option<usize> {
    if group_exprs.len() != 1 {
        return None;
    }
    let PipelineSource::Table {
        source: table_source,
        output_schema,
        ..
    } = source
    else {
        return None;
    };
    let final_slot = bare_column_index(&group_exprs[0], eff_input_schema)?;
    let mut schemas = Vec::with_capacity(steps.len() + 1);
    schemas.push(output_schema.as_ref().clone());
    for step in steps {
        let next = match step {
            StreamStep::RuntimeFilter { .. }
            | StreamStep::Filter { .. }
            | StreamStep::UnionSemiFilter { .. }
            | StreamStep::NotIn(_)
            | StreamStep::CandidateJoin(_) => schemas.last().unwrap().clone(),
            StreamStep::Project { op, .. } => op.output_schema.as_ref().clone(),
            StreamStep::ElidedJoinProject { output_schema, .. } => output_schema.as_ref().clone(),
            StreamStep::HashJoinProbe {
                table,
                output_schema,
                ..
            } if matches!(
                table.join_type,
                JoinType::Inner
                    | JoinType::Left
                    | JoinType::Right
                    | JoinType::Full
                    | JoinType::LeftSemi
                    | JoinType::LeftAnti
            ) =>
            {
                output_schema.as_ref().clone()
            }
            _ => return None,
        };
        schemas.push(next);
    }
    if schemas.last().unwrap().len() != eff_input_schema.len() {
        return None;
    }
    let mut slot = final_slot;
    for idx in (0..steps.len()).rev() {
        let prev_schema = &schemas[idx];
        slot = match &steps[idx] {
            StreamStep::RuntimeFilter { .. }
            | StreamStep::Filter { .. }
            | StreamStep::UnionSemiFilter { .. }
            | StreamStep::NotIn(_)
            | StreamStep::CandidateJoin(_) => slot,
            StreamStep::Project { op, .. } => bare_column_index(op.exprs.get(slot)?, prev_schema)?,
            StreamStep::ElidedJoinProject { left_indices, .. } => match left_indices {
                Some(indices) => *indices.get(slot)?,
                None => slot,
            },
            StreamStep::HashJoinProbe {
                probe_schema,
                output_projection,
                ..
            } => {
                crate::planner::properties::join_input_slots(
                    slot,
                    probe_schema.len(),
                    output_projection.as_ref(),
                )
                .0?
            }
            _ => return None,
        };
    }
    let base_field = output_schema.field(slot);
    if base_field.data_type != eff_input_schema.field(final_slot).data_type
        || !matches!(
            base_field.data_type,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        )
    {
        return None;
    }
    let (lo, hi) = table_source.integer_bounds(&base_field.name)?;
    if hi < lo {
        return None;
    }
    // Non-null span `(hi - lo + 1)` plus `+ 1` for NULL (nullable scan or outer-join NULL pad).
    let max_groups = hi.checked_sub(lo)?.checked_add(2)?;
    usize::try_from(max_groups).ok()
}

pub(in crate::engine) fn aggregate_spill_coordinator(
    agg_exec: &Arc<HashAggExec>,
    ctx: &ExecutionContext<'_>,
) -> Option<Arc<AggSpillCoordinator>> {
    if agg_exec.can_spill() && !agg_exec.needs_raw_spill() {
        ctx.spill_runtime.as_ref().map(|rt| {
            Arc::new(AggSpillCoordinator::new(
                Arc::clone(agg_exec),
                Arc::clone(rt),
                ctx.config.batch_size,
                ctx.memory_pool.as_deref(),
                ctx.config.num_drivers,
            ))
        })
    } else {
        None
    }
}

pub(super) fn execute_standard_grouping(
    agg_exec: Arc<HashAggExec>,
    source: PipelineSource,
    steps: Vec<StreamStep>,
    final_filter: Option<&FilterOp>,
    ownership: Option<&super::ranges::Ownership<'_>>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(ExecutionProfileNode, BatchStream, Arc<HashAggExec>), ExecError> {
    let spill_coord = aggregate_spill_coordinator(&agg_exec, ctx);

    let run = if ownership.is_some() {
        crate::engine::pipeline::run_decomposed_pipeline_in_stage
    } else {
        run_decomposed_pipeline
    };
    let pipe_res = run(
        source,
        steps,
        false,
        PipelineSinkKind::HashAgg(Arc::clone(&agg_exec), spill_coord.clone()),
        ctx,
    )?;
    let GlobalSinkResult::AggStates(state_pairs) = pipe_res.sink_result else {
        unreachable!()
    };
    let out_batches = finalize_standard_grouping_states(
        &agg_exec,
        spill_coord.as_ref(),
        state_pairs,
        final_filter,
        ownership,
        nonowner_global,
        ctx,
    )?;
    Ok((pipe_res.profile, out_batches, agg_exec))
}

pub(super) fn finalize_standard_grouping_states(
    agg_exec: &Arc<HashAggExec>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    state_pairs: Vec<(DriverAggState, MemoryReservation)>,
    final_filter: Option<&FilterOp>,
    ownership: Option<&super::ranges::Ownership<'_>>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let coordinated = spill_coord.filter(|c| c.handles_finalization(&state_pairs));
    let filter_batch = final_filter.map(|filter| {
        let metrics = &agg_exec.metrics;
        let in_memory = coordinated.is_none();
        move |batch: RowVector| {
            ctx.check_cancelled()?;
            if in_memory {
                metrics.add_rows_out(batch.num_rows as u64);
                metrics.add_batches_out(1);
            }
            if ownership.is_some_and(|range| !range.accepts(&batch)) {
                return Ok(None);
            }
            Ok(filter.process(batch)?.map(|batch| {
                if batch.selection.is_some() {
                    batch.compact()
                } else {
                    batch
                }
            }))
        }
    });
    let consume = filter_batch
        .as_ref()
        .map(|f| f as crate::operators::hash_agg::FinalGroupSink<'_>);
    let out_batches = if let Some(coord) = coordinated {
        coord.finalize(
            state_pairs,
            consume,
            ctx.memory_pool.clone(),
            ctx.effective_cancelled(),
            ctx.parent_cancelled,
        )?
    } else {
        let (states, driver_reservations): (Vec<DriverAggState>, Vec<MemoryReservation>) =
            state_pairs.into_iter().unzip();
        let out = if nonowner_global
            && states.iter().all(|state| {
                matches!(
                    state,
                    DriverAggState::Global {
                        has_rows: false,
                        ..
                    }
                )
            }) {
            Vec::new()
        } else if consume.is_some() {
            let start = Instant::now();
            let out = agg_exec.finalize_with_sink(
                states,
                ctx.config.num_drivers,
                ctx.config.batch_size,
                consume,
            )?;
            agg_exec
                .metrics
                .add_wall_ns(start.elapsed().as_nanos() as u64);
            out
        } else {
            agg_exec.finalize_parallel(states, ctx.config.num_drivers, ctx.config.batch_size)?
        };
        let num_drivers = ctx.config.num_drivers.max(1);
        if driver_reservations.len() > 1 && num_drivers > 1 {
            let _ = crate::operators::hash_agg::run_partition_merge_tasks(
                driver_reservations,
                num_drivers,
                |reservation| {
                    drop(reservation);
                    Ok(Vec::<()>::new())
                },
            );
        } else {
            drop(driver_reservations);
        }
        let mut buffer = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            agg_exec.metrics.clone(),
            "HashAggOutput",
        );
        if out.len() >= num_drivers && num_drivers > 1 && ctx.memory_pool.is_some() {
            let out_pool = buffer.pool();
            let out_label = buffer.label();
            let allow_spill = buffer.has_spill_runtime();
            let mut remaining = out.into_iter();
            while remaining.len() > 0 {
                if buffer.is_spilling() {
                    buffer.extend(remaining)?;
                    break;
                }
                let chunk_rows = num_drivers.saturating_mul(16).max(64);
                let chunk: Vec<RowVector> = remaining.by_ref().take(chunk_rows).collect();
                let headroom = buffer.soft_limit_headroom();
                let chunk_budget =
                    (headroom < usize::MAX).then(|| std::sync::atomic::AtomicUsize::new(headroom));
                let charged = crate::operators::hash_agg::run_partition_merge_tasks(
                    chunk,
                    num_drivers,
                    |batch| {
                        let precharged = if batch.active_rows() > 0 {
                            crate::spill_buffer::try_precharge_batch(
                                &batch,
                                out_pool.clone(),
                                out_label,
                                allow_spill,
                                chunk_budget.as_ref(),
                            )?
                        } else {
                            None
                        };
                        Ok(vec![(batch, precharged)])
                    },
                )?;
                for (batch, precharged) in charged {
                    buffer.push_precharged(batch, precharged)?;
                }
            }
        } else {
            buffer.extend(out)?;
        }
        buffer.finish()?
    };
    Ok(out_batches)
}
