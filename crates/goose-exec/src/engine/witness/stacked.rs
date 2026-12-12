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

//! Stacked dual-witness join fusion and execution builder.

use fastant::Instant;
use goose_ir::BinaryOp;

use super::super::*;
use super::CandidateIndex;
use super::CandidateJoin;
use super::FusedObserve;
use super::NotEqState;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::planner::WitnessSpec as Spec;

pub(super) struct StackedFilterSpec {
    /// Extrema slot 0 check (unfiltered side).
    pub(super) val0: usize,
    pub(super) cmp0: BinaryOp,
    pub(super) semi0: bool,
    /// Extrema slot 1 check (filtered side).
    pub(super) val1: usize,
    pub(super) cmp1: BinaryOp,
    pub(super) semi1: bool,
}

struct WitnessScanInfo<'a> {
    spec: &'a goose_ir::TableScanSpec,
    key_col: usize,
    val_col: usize,
    residual_filter: Option<goose_ir::Expr>,
    predicates: Vec<goose_ir::Expr>,
}

fn extract_witness_scan<'a>(
    mut plan: &'a PhysicalPlan,
    mut key_slot: usize,
    mut val_slot: usize,
) -> Option<WitnessScanInfo<'a>> {
    let mut predicates = Vec::new();
    let mut residual_filter = None;
    if let PhysicalPlan::Project { input, exprs, .. } = plan {
        let input_schema = input.schema();
        if !exprs
            .iter()
            .all(|e| goose_function::expr_is_infallible(e, Some(&input_schema)))
        {
            return None;
        }
        key_slot =
            crate::planner::filter_lineage::column_index(exprs.get(key_slot)?, &input_schema)?;
        val_slot =
            crate::planner::filter_lineage::column_index(exprs.get(val_slot)?, &input_schema)?;
        plan = input;
    }
    if let PhysicalPlan::Filter { input, predicate } = plan {
        let input_schema = input.schema();
        if !goose_function::expr_is_infallible(predicate, Some(&input_schema)) {
            return None;
        }
        residual_filter = Some(predicate.clone());
        predicates.push(predicate.clone());
        plan = input;
    }
    let PhysicalPlan::Scan { spec } = plan else {
        return None;
    };
    if spec.limit.is_some() || !spec.key_sets.is_empty() {
        return None;
    }
    for f in &spec.filters {
        if !goose_function::expr_is_infallible(f, Some(&spec.schema)) {
            return None;
        }
        if !predicates.contains(f) {
            predicates.push(f.clone());
        }
    }
    let map_proj = |slot: usize| -> Option<usize> {
        match &spec.projection {
            Some(proj) => proj.get(slot).copied(),
            None => (slot < spec.schema.len()).then_some(slot),
        }
    };
    let key_col = map_proj(key_slot)?;
    let val_col = map_proj(val_slot)?;
    Some(WitnessScanInfo {
        spec,
        key_col,
        val_col,
        residual_filter,
        predicates,
    })
}

pub(super) struct StackedWitnessPlan<'a> {
    inner_plan: &'a PhysicalPlan,
    inner_left: &'a PhysicalPlan,
    inner_join_type: JoinType,
    outer_join_type: JoinType,
    pub(super) fused_scan: PhysicalPlan,
    fused_spec: Spec,
    pub(super) fused_observe: FusedObserve,
    stacked_filter: StackedFilterSpec,
    combined_projection: Option<Vec<usize>>,
    output_schema: Arc<Schema>,
}

fn column_excludes_not_eq_sentinels(
    spec: &goose_ir::TableScanSpec,
    col_idx: usize,
    ctx: &ExecutionContext<'_>,
) -> bool {
    let field = spec.schema.field(col_idx);
    match field.data_type {
        DataType::Int32 => true,
        DataType::Int64 => ctx
            .catalog
            .get(&spec.table_name)
            .and_then(|source| source.integer_bounds(&field.name))
            .is_some_and(|(lo, hi)| {
                lo > i128::from(NotEqState::EMPTY) && hi < i128::from(NotEqState::MULTIPLE)
            }),
        _ => false,
    }
}

pub(super) fn match_stacked_witness<'a>(
    outer_plan: &'a PhysicalPlan,
    outer_spec: Spec,
    ctx: &ExecutionContext<'_>,
) -> Option<StackedWitnessPlan<'a>> {
    let PhysicalPlan::HashJoin {
        left: outer_left,
        right: outer_right,
        join_type: outer_join_type,
        output_projection: outer_proj,
        schema: outer_schema,
        ..
    } = outer_plan
    else {
        return None;
    };
    let PhysicalPlan::HashJoin {
        left: inner_left,
        right: inner_right,
        join_type: inner_join_type,
        output_projection: inner_proj,
        build_side: crate::planner::BuildSide::Left(crate::planner::LeftBuild::Witness(inner_spec)),
        ..
    } = outer_left.as_ref()
    else {
        return None;
    };
    if !matches!(inner_join_type, JoinType::LeftSemi | JoinType::LeftAnti)
        || !matches!(outer_join_type, JoinType::LeftSemi | JoinType::LeftAnti)
    {
        return None;
    }
    let map_through_inner = |slot: usize| -> Option<usize> {
        match inner_proj {
            Some((l_cols, _)) => l_cols.get(slot).copied(),
            None => Some(slot),
        }
    };
    let outer_left_key = map_through_inner(outer_spec.left_key)?;
    let outer_left_value = map_through_inner(outer_spec.left_value)?;
    if outer_left_key != inner_spec.left_key {
        return None;
    }
    let combined_projection = match (inner_proj, outer_proj) {
        (None, None) => None,
        (Some((il, _)), None) => Some(il.clone()),
        (None, Some((ol, _))) => Some(ol.clone()),
        (Some((il, _)), Some((ol, _))) => ol
            .iter()
            .map(|&i| il.get(i).copied())
            .collect::<Option<Vec<_>>>()
            .map(Some)?,
    };
    let expected_cols = combined_projection
        .as_ref()
        .map_or_else(|| inner_left.schema().len(), Vec::len);
    if expected_cols != outer_schema.len() {
        return None;
    }

    let inner_scan =
        extract_witness_scan(inner_right, inner_spec.right_key, inner_spec.right_value)?;
    let outer_scan =
        extract_witness_scan(outer_right, outer_spec.right_key, outer_spec.right_value)?;
    let same_table_layout = inner_scan.spec.table_name == outer_scan.spec.table_name
        && inner_scan.spec.schema.len() == outer_scan.spec.schema.len()
        && inner_scan
            .spec
            .schema
            .fields
            .iter()
            .zip(&outer_scan.spec.schema.fields)
            .all(|(a, b)| a.name == b.name && a.data_type == b.data_type);
    if !same_table_layout || inner_scan.key_col != outer_scan.key_col {
        return None;
    }

    // Slot 0 = unfiltered (or shared-filter) witness, Slot 1 = conditionally filtered witness.
    // Always keep the filtered scan's `TableScanSpec` as `base_spec` so `cond_preds`'s bound
    // `ColumnId`s resolve against `base_spec.schema`.
    let (
        base_spec,
        shared_filters,
        shared_residual,
        cond_preds,
        unfiltered_val_col,
        filtered_val_col,
        stacked_filter,
    ) = if outer_scan.predicates.is_empty() {
        (
            inner_scan.spec,
            Vec::new(),
            None,
            inner_scan.predicates,
            outer_scan.val_col,
            inner_scan.val_col,
            StackedFilterSpec {
                val0: outer_left_value,
                cmp0: outer_spec.comparison,
                semi0: *outer_join_type == JoinType::LeftSemi,
                val1: inner_spec.left_value,
                cmp1: inner_spec.comparison,
                semi1: *inner_join_type == JoinType::LeftSemi,
            },
        )
    } else if inner_scan.predicates.is_empty() {
        (
            outer_scan.spec,
            Vec::new(),
            None,
            outer_scan.predicates,
            inner_scan.val_col,
            outer_scan.val_col,
            StackedFilterSpec {
                val0: inner_spec.left_value,
                cmp0: inner_spec.comparison,
                semi0: *inner_join_type == JoinType::LeftSemi,
                val1: outer_left_value,
                cmp1: outer_spec.comparison,
                semi1: *outer_join_type == JoinType::LeftSemi,
            },
        )
    } else if inner_scan.predicates == outer_scan.predicates
        && inner_scan.spec.filters == outer_scan.spec.filters
        && inner_scan.residual_filter == outer_scan.residual_filter
    {
        (
            inner_scan.spec,
            inner_scan.spec.filters.clone(),
            inner_scan.residual_filter,
            Vec::new(),
            inner_scan.val_col,
            outer_scan.val_col,
            StackedFilterSpec {
                val0: inner_spec.left_value,
                cmp0: inner_spec.comparison,
                semi0: *inner_join_type == JoinType::LeftSemi,
                val1: outer_left_value,
                cmp1: outer_spec.comparison,
                semi1: *outer_join_type == JoinType::LeftSemi,
            },
        )
    } else {
        return None;
    };

    let mut proj_cols = vec![inner_scan.key_col, unfiltered_val_col, filtered_val_col];
    let mut all_resolved = true;
    for pred in cond_preds.iter().chain(shared_residual.iter()) {
        let _ = pred.any_expr(&mut |node| {
            if let goose_ir::Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = node
            {
                if let Some(slot) = base_spec
                    .schema
                    .resolve_column(*id, qualifier.as_deref(), name)
                {
                    proj_cols.push(slot);
                } else {
                    all_resolved = false;
                }
            }
            false
        });
    }
    if !all_resolved {
        return None;
    }
    proj_cols.sort_unstable();
    proj_cols.dedup();
    let fused_right_key = proj_cols.binary_search(&inner_scan.key_col).ok()?;
    let unfiltered_val = proj_cols.binary_search(&unfiltered_val_col).ok()?;
    let filtered_val = proj_cols.binary_search(&filtered_val_col).ok()?;

    let mut fused_table_spec = base_spec.clone();
    fused_table_spec.projection = Some(proj_cols);
    fused_table_spec.filters = shared_filters;
    fused_table_spec.key_sets.clear();
    fused_table_spec.limit = None;
    let cond_pred = cond_preds.into_iter().reduce(goose_ir::Expr::and);
    let mut fused_scan = PhysicalPlan::Scan {
        spec: fused_table_spec,
    };
    if let Some(predicate) = shared_residual {
        fused_scan = PhysicalPlan::Filter {
            input: Box::new(fused_scan),
            predicate,
        };
    }
    let witness_rows = inner_spec.witness_rows.max(outer_spec.witness_rows);
    let fused_spec = Spec {
        left_key: inner_spec.left_key,
        right_key: fused_right_key,
        left_value: inner_spec.left_value,
        right_value: unfiltered_val,
        comparison: inner_spec.comparison,
        witness_rows,
        candidate_rows: inner_spec.candidate_rows,
        candidate_width: inner_spec.candidate_width,
        can_filter_scan: inner_spec.can_filter_scan && outer_spec.can_filter_scan,
    };
    let compact_not_eq = stacked_filter.cmp0 == BinaryOp::NotEq
        && stacked_filter.cmp1 == BinaryOp::NotEq
        && column_excludes_not_eq_sentinels(base_spec, unfiltered_val_col, ctx)
        && column_excludes_not_eq_sentinels(base_spec, filtered_val_col, ctx);
    Some(StackedWitnessPlan {
        inner_plan: outer_left.as_ref(),
        inner_left: inner_left.as_ref(),
        inner_join_type: *inner_join_type,
        outer_join_type: *outer_join_type,
        fused_scan,
        fused_spec,
        fused_observe: FusedObserve {
            unfiltered_val,
            filtered_val,
            cond_pred,
            compact_not_eq,
        },
        stacked_filter,
        combined_projection,
        output_schema: Arc::new(outer_schema.clone()),
    })
}

pub(super) fn build_stacked(
    outer_plan: &PhysicalPlan,
    stacked: StackedWitnessPlan<'_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'static>, Option<StreamStep>), ExecError> {
    let left_result = run_streaming_pipeline(stacked.inner_left, PipelineSinkKind::Collect, ctx)?;
    let GlobalSinkResult::Batches(batches) = left_result.sink_result else {
        unreachable!()
    };
    let metrics = OperatorMetrics::new_join();
    ctx.register_flow_plan(outer_plan, &metrics);
    let start = Instant::now();
    let actual_rows = batches.num_rows();
    let within_ratio = actual_rows as u64 <= stacked.fused_spec.witness_rows / 4;
    let index = if within_ratio {
        CandidateIndex::create(
            stacked.fused_spec,
            Some(stacked.fused_observe),
            &batches,
            ctx,
            Arc::clone(&metrics),
        )?
    } else {
        None
    };
    let batches = if index.is_none() && ctx.spill_runtime.is_some() && ctx.memory_pool.is_some() {
        let disk = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            Arc::clone(&metrics),
            "Candidate join fallback",
        )
        .spill_output(true);
        batches.into_buffer(disk, &|| ctx.check_cancelled())?
    } else {
        batches
    };
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    let Some(index) = index else {
        let source =
            PipelineSource::replay(batches, stacked.inner_left.schema(), left_result.profile);
        let (mid_src, mid_step) =
            super::pipeline::join_materialized_probe(stacked.inner_plan, source, None, ctx)?;
        let mid_res = super::pipeline::run_decomposed_pipeline(
            mid_src,
            mid_step.into_iter().collect(),
            false,
            PipelineSinkKind::Collect,
            ctx,
        )?;
        let GlobalSinkResult::Batches(mid_batches) = mid_res.sink_result else {
            unreachable!()
        };
        let outer_src =
            PipelineSource::replay(mid_batches, stacked.inner_plan.schema(), mid_res.profile);
        return super::pipeline::join_materialized_probe(outer_plan, outer_src, None, ctx);
    };
    let source = PipelineSource::replay(batches, stacked.inner_left.schema(), left_result.profile);
    let filter_start = Instant::now();
    let mut filter_charge = MemoryReservation::new(ctx.memory_pool.clone(), "RuntimeFilter");
    let filters = index
        .scan_filter(&stacked.fused_scan, ctx, &mut filter_charge)
        .into_iter()
        .collect();
    metrics.add_wall_ns(filter_start.elapsed().as_nanos() as u64);
    let right_result = run_pipeline_with_filters(
        &stacked.fused_scan,
        PipelineSinkKind::Witness(&index),
        ctx,
        filters,
    )?;
    drop(filter_charge);
    let name = format!(
        "HashJoinExec ({}+{}, fused candidate extrema, rows={actual_rows}, keys={})",
        stacked.outer_join_type,
        stacked.inner_join_type,
        index.groups.len()
    );
    Ok((
        source,
        Some(StreamStep::CandidateJoin(Box::new(CandidateJoin {
            index,
            semi: stacked.outer_join_type == JoinType::LeftSemi,
            stacked: Some(stacked.stacked_filter),
            output: stacked.output_schema,
            projection: stacked.combined_projection,
            metrics,
            witness: right_result.profile,
            name,
        }))),
    ))
}
