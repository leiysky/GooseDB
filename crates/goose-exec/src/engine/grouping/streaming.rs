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

//! Stream a child `Distinct` or `HashAgg(Single)` into its parent `HashAgg` without
//! materializing the child's finalized batches.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::RowVector;

use super::standard::aggregate_spill_coordinator;
use super::standard::configure_parallel_groups;
use super::standard::finalize_standard_grouping_states;
use super::GroupingOutput;
use super::GroupingRequest;
use crate::engine::pipeline::decompose_pipeline;
use crate::engine::pipeline::run_decomposed_pipeline;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::UnionSemiFilterSpec;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::StreamStep;
use crate::engine::ExecutionContext;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::ProfileHashAggMode as AggProfile;
use crate::ProfileOperatorKind as Kind;

pub(super) fn expr_is_order_independent_mergeable_agg(expr: &Expr) -> bool {
    let Expr::Aggregate {
        func,
        distinct,
        order_by,
        ..
    } = expr
    else {
        return false;
    };
    !*distinct
        && order_by.is_empty()
        && matches!(
            func,
            goose_ir::AggFunc::Count
                | goose_ir::AggFunc::Sum
                | goose_ir::AggFunc::Avg
                | goose_ir::AggFunc::Min
                | goose_ir::AggFunc::Max
                | goose_ir::AggFunc::BoolAnd
                | goose_ir::AggFunc::BoolOr
        )
}

/// Streams a child `Distinct` or `HashAgg(Single)` directly into a parent `HashAgg` via
/// `FinalGroupSink`, avoiding full materialization of the child's finalized batches and
/// skipping a redundant second radix staging pass in the parent.
#[expect(
    clippy::too_many_arguments,
    reason = "Mirrors execute_grouping_filtered_inner inputs to keep streaming fallback self-contained"
)]
pub(super) fn try_execute_streaming_child_grouping<'plan>(
    req: &GroupingRequest<'plan, '_>,
    agg_kind: Kind,
    metrics: &Arc<OperatorMetrics>,
    ctx: &ExecutionContext<'_>,
    filters: &[goose_vector::RuntimeFilter],
    output_steps: &mut Vec<StreamStep>,
    rank: Option<(usize, &[SortExpr])>,
    semi_filter: &Option<UnionSemiFilterSpec>,
    has_keep_dictionaries: bool,
) -> exn::Result<Option<GroupingOutput<'plan>>, ExecError> {
    if !matches!(req.mode, HashAggMode::Single | HashAggMode::Partial)
        || !req.default_groups.is_empty()
        || req.positional_input.is_some()
        || !filters.is_empty()
        || rank.is_some()
        || semi_filter.is_some()
        || has_keep_dictionaries
        || !req
            .aggr_exprs
            .iter()
            .all(expr_is_order_independent_mergeable_agg)
    {
        return Ok(None);
    }

    struct ChildAggSpec<'a> {
        input: &'a PhysicalPlan,
        group_exprs: Vec<Expr>,
        aggr_exprs: &'a [Expr],
        input_schema: Schema,
        output_schema: Schema,
        positional_groups: bool,
        kind: Kind,
        operator: String,
    }

    let child_spec = match req.input {
        PhysicalPlan::Distinct { input, partial } => {
            let schema = input.schema();
            if schema.fields.is_empty() {
                return Ok(None);
            }
            let positional = schema.with_global_ids();
            let group_exprs = positional.fields.iter().map(goose_ir::col_ref).collect();
            ChildAggSpec {
                input,
                group_exprs,
                aggr_exprs: &[],
                input_schema: positional,
                output_schema: schema,
                positional_groups: true,
                kind: Kind::Distinct { partial: *partial },
                operator: "DistinctExec".into(),
            }
        }
        PhysicalPlan::HashAgg {
            input,
            group_exprs,
            aggr_exprs,
            mode: HashAggMode::Single,
            default_groups,
            schema,
            ..
        } if default_groups.is_empty()
            && !group_exprs.is_empty()
            && !schema
                .fields
                .iter()
                .any(|f| matches!(f.data_type, DataType::Utf8)) =>
        {
            ChildAggSpec {
                input,
                group_exprs: group_exprs.clone(),
                aggr_exprs,
                input_schema: input.schema(),
                output_schema: schema.clone(),
                positional_groups: false,
                kind: Kind::HashAgg(AggProfile::Single),
                operator: "HashAggExec (Single)".into(),
            }
        }
        _ => return Ok(None),
    };

    let child_metrics = OperatorMetrics::new_arc();
    ctx.register_flow_plan(req.input, &child_metrics);
    let mut child_exec_inner = HashAggExec::new(
        child_spec.group_exprs,
        child_spec.aggr_exprs,
        &child_spec.input_schema,
        HashAggMode::Single,
        Arc::new(child_spec.output_schema.clone()),
        ctx.config.aggregate_partitions(),
        Arc::clone(&child_metrics),
    )?
    .with_memory_pool(ctx.memory_pool.as_ref());
    child_exec_inner.positional_groups = child_spec.positional_groups;
    if child_exec_inner.needs_raw_spill() {
        return Ok(None);
    }
    configure_parallel_groups(&mut child_exec_inner, &child_spec.input_schema, ctx);
    let child_exec = Arc::new(child_exec_inner);

    let parent_input_schema = req.input.schema();
    let parent_exec = Arc::new(
        HashAggExec::new(
            req.group_exprs.clone(),
            req.aggr_exprs,
            &parent_input_schema,
            req.mode.clone(),
            Arc::new(req.schema.clone()),
            ctx.config.aggregate_partitions(),
            Arc::clone(metrics),
        )?
        .with_memory_pool(ctx.memory_pool.as_ref()),
    );
    if parent_exec.needs_raw_spill() {
        return Ok(None);
    }

    let final_filter = match output_steps.first() {
        Some(StreamStep::Filter { op, .. })
            if !parent_exec.group_exprs.is_empty()
                && parent_exec.mode == HashAggMode::Single
                && op.can_filter_final_groups(req.schema) =>
        {
            Some(op)
        }
        _ => None,
    };

    let child_spill = aggregate_spill_coordinator(&child_exec, ctx);
    let (child_source, child_steps) = decompose_pipeline(child_spec.input, ctx, vec![])?;
    let child_pipe = run_decomposed_pipeline(
        child_source,
        child_steps,
        false,
        PipelineSinkKind::HashAgg(Arc::clone(&child_exec), child_spill.clone()),
        ctx,
    )?;
    let GlobalSinkResult::AggStates(child_parts) = child_pipe.sink_result else {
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

    let child_coordinated = child_spill
        .as_ref()
        .filter(|c| c.handles_finalization(&child_parts));
    let child_in_memory = child_coordinated.is_none();
    let consume = |batch: RowVector| -> exn::Result<Option<RowVector>, ExecError> {
        ctx.check_cancelled()?;
        let rows = batch.active_rows() as u64;
        if child_in_memory {
            child_metrics.add_rows_out(rows);
            child_metrics.add_batches_out(1);
        }
        if rows == 0 {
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

    if let Some(coord) = child_coordinated {
        coord.finalize(
            child_parts,
            Some(&consume),
            ctx.memory_pool.clone(),
            ctx.effective_cancelled(),
            ctx.parent_cancelled,
        )?;
    } else {
        let (states, reservations): (Vec<DriverAggState>, Vec<MemoryReservation>) =
            child_parts.into_iter().unzip();
        let start = Instant::now();
        child_exec.finalize_with_sink(
            states,
            ctx.config.num_drivers,
            ctx.config.batch_size,
            Some(&consume),
        )?;
        child_metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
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

    let mut child_label = child_spec.operator;
    if let Some(note) = child_exec.radix_finalize_note() {
        child_label.push_str(&format!(" [{note}]"));
    }
    let child_profile = ExecutionProfileNode {
        kind: child_spec.kind,
        rf_meta: Default::default(),
        operator: child_label,
        metrics: child_metrics.snapshot(),
        children: vec![child_pipe.profile],
    };

    let parent_states: Vec<(DriverAggState, MemoryReservation)> = parent_sinks
        .into_inner()
        .into_iter()
        .map(super::sink::AggregateSink::finish)
        .collect::<exn::Result<Vec<_>, ExecError>>()?;

    let nonowner_global = parent_exec.group_exprs.is_empty()
        && req.mode != HashAggMode::Partial
        && ctx.worker_shard.is_some_and(|(id, _)| id != 0);
    let out_batches = finalize_standard_grouping_states(
        &parent_exec,
        parent_spill.as_ref(),
        parent_states,
        final_filter,
        None,
        nonowner_global,
        ctx,
    )?;

    let mut parent_label = req.operator.clone();
    if let Some(note) = parent_exec.radix_finalize_note() {
        parent_label.push_str(&format!(" [{note}]"));
    }
    let node_prof = ExecutionProfileNode {
        kind: agg_kind,
        rf_meta: Default::default(),
        operator: parent_label,
        metrics: metrics.snapshot(),
        children: vec![child_profile],
    };
    let profile = if final_filter.is_some() {
        let mut profile =
            crate::engine::steps::step_profile_node(&output_steps.remove(0), node_prof);
        profile.operator.push_str(" [final groups]");
        profile
    } else {
        node_prof
    };
    Ok(Some(GroupingOutput::Complete(out_batches, profile)))
}
