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

pub(super) mod dictionary;
pub(super) mod partial;
mod ranges;
pub(super) mod sink;
mod unique;

use std::collections::HashSet;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::pipeline::decompose_pipeline;
use super::pipeline::run_decomposed_pipeline;
use super::pipeline::PipelineSinkKind;
use super::pipeline::UnionSemiFilterSpec;
use super::steps::GlobalSinkResult;
use super::steps::PipelineSource;
use super::steps::StreamStep;
use super::ExecutionContext;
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
use crate::operators::hash_join::HashJoinTable;
use crate::operators::project::ProjectOp;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::ProfileHashAggMode as AggProfile;
use crate::ProfileOperatorKind as Kind;

pub(super) struct GroupingRequest<'plan, 'a> {
    pub(super) plan: Option<&'plan PhysicalPlan>,
    pub(super) input: &'plan PhysicalPlan,
    pub(super) group_exprs: Vec<Expr>,
    pub(super) aggr_exprs: &'a [Expr],
    pub(super) mode: HashAggMode,
    pub(super) schema: &'a Schema,
    pub(super) default_groups: &'a [Vec<ScalarValue>],
    pub(super) default_key_positions: &'a [usize],
    pub(super) operator: String,
    pub(super) needed_output_cols: Option<&'a [bool]>,
    pub(super) positional_input: Option<&'a Schema>,
}

pub(super) fn compute_step_needed_cols(
    steps: &[StreamStep],
    source_schema: &Schema,
) -> Option<Vec<bool>> {
    let mut needed = vec![false; source_schema.len()];
    let mut mark_expr = |expr: &Expr| {
        let mut keys = HashSet::new();
        expr.referenced_keys_in(source_schema, &mut keys);
        for k in keys {
            if let Some(idx) = source_schema.index_of_key(&k) {
                needed[idx] = true;
            }
        }
    };
    for step in steps {
        match step {
            StreamStep::Filter { op, .. } => mark_expr(&op.predicate),
            StreamStep::Project { op, .. } => {
                for e in &op.exprs {
                    mark_expr(e);
                }
                return Some(needed);
            }
            _ => return None,
        }
    }
    None
}

struct DeferredFdRecovery {
    table: Arc<HashJoinTable>,
    anchor_reduced_idx: usize,
    /// For each original group position `0..orig_group_len`:
    /// `Ok(reduced_idx)` for kept group keys, or `Err(orig_right_col)` for deferred FD keys.
    group_slots: Vec<Result<usize, usize>>,
    reduced_group_len: usize,
}

pub(super) use goose_ir::properties::direct_slot as bare_column_index;

/// O(1) structural check for a single-integer inner join whose build key can
/// stand in for an equal, losslessly comparable probe column once verified unique.
fn single_integer_inner_keys(
    table: &HashJoinTable,
    probe_keys: &[Expr],
    probe_schema: &Schema,
) -> Option<(usize, Option<usize>)> {
    let [probe] = probe_keys else { return None };
    if table.join_type != JoinType::Inner {
        return None;
    }
    let (build, build_type) = table.single_integer_key_col()?;
    let probe = bare_column_index(probe, probe_schema).filter(|&i| {
        let ty = &probe_schema.field(i).data_type;
        *ty == build_type
            || matches!(
                (ty, &build_type),
                (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32)
            )
    });
    Some((build, probe))
}

struct BuildLineage<'a> {
    group_input: &'a Schema,
    columns: Vec<Option<usize>>,
    protected: HashSet<usize>,
    suffix_joins: Vec<usize>,
}

/// Trace a build's columns structurally through direct projections and subsequent
/// single-integer inner probes. Records suffix join indices whose uniqueness must
/// be verified before committing deferral.
fn through_single_int_probes<'a>(
    steps: &'a [StreamStep],
    mut schema: &'a Schema,
) -> Option<BuildLineage<'a>> {
    let mut columns: Vec<_> = (0..schema.len()).map(Some).collect();
    let mut protected = HashSet::new();
    let mut suffix_joins = Vec::new();
    for (step_idx, step) in steps.iter().enumerate() {
        match step {
            StreamStep::Project { op, .. } => {
                columns = op
                    .exprs
                    .iter()
                    .map(|e| columns.get(bare_column_index(e, schema)?).copied())
                    .collect::<Option<_>>()?;
                schema = &op.output_schema;
            }
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                residual_filter: None,
                probe_schema,
                output_schema,
                output_projection,
                ..
            } if probe_schema == schema => {
                let (_, probe) = single_integer_inner_keys(table, probe_keys, schema)?;
                suffix_joins.push(step_idx);
                if let Some(slot) = *columns.get(probe?)? {
                    protected.insert(slot);
                }
                columns = (0..output_schema.len())
                    .map(|i| {
                        let (left, _) = crate::planner::properties::join_input_slots(
                            i,
                            schema.len(),
                            output_projection.as_ref(),
                        );
                        left.and_then(|j| columns[j])
                    })
                    .collect();
                schema = output_schema;
            }
            _ => return None,
        }
    }
    Some(BuildLineage {
        group_input: schema,
        columns,
        protected,
        suffix_joins,
    })
}

fn try_defer_unique_join_group_keys(
    steps: &mut Vec<StreamStep>,
    req: &GroupingRequest<'_, '_>,
    rank_slots: &[usize],
    retention_limit: usize,
) -> Option<(Vec<Expr>, Schema, Schema, DeferredFdRecovery)> {
    if req.mode != HashAggMode::Single
        || !req.default_groups.is_empty()
        || req.group_exprs.len() < 2
    {
        return None;
    }
    (0..steps.len())
        .rev()
        .find_map(|i| defer_build_keys(steps, i, req, rank_slots, retention_limit))
}

fn defer_build_keys(
    steps: &mut Vec<StreamStep>,
    index: usize,
    req: &GroupingRequest<'_, '_>,
    rank_slots: &[usize],
    retention_limit: usize,
) -> Option<(Vec<Expr>, Schema, Schema, DeferredFdRecovery)> {
    let (schema, group_exprs, aggr_exprs) = (req.schema, &req.group_exprs, req.aggr_exprs);
    let (prefix, suffix) = steps.split_at_mut(index + 1);
    let Some(StreamStep::HashJoinProbe {
        table,
        probe_keys,
        residual_filter: None,
        probe_schema,
        output_schema,
        output_projection,
        ..
    }) = prefix.last_mut()
    else {
        return None;
    };
    if table.retained_bytes() > retention_limit {
        return None;
    }
    let (orig_build_key_col, probe_key_col) =
        single_integer_inner_keys(table, probe_keys, probe_schema)?;
    let join_out_schema = output_schema.as_ref();
    let (left_idxs, right_idxs): (Vec<usize>, Vec<usize>) = match output_projection {
        Some((l, r)) => (l.clone(), r.clone()),
        None => (
            (0..probe_schema.len()).collect(),
            (0..table.build_batch.schema.len()).collect(),
        ),
    };
    if left_idxs.len() + right_idxs.len() != join_out_schema.len() {
        return None;
    }
    let BuildLineage {
        group_input,
        columns,
        mut protected,
        suffix_joins,
    } = through_single_int_probes(suffix, join_out_schema)?;
    let mut referenced = HashSet::new();
    for expr in aggr_exprs.iter().chain(
        group_exprs
            .iter()
            .filter(|e| bare_column_index(e, group_input).is_none()),
    ) {
        expr.referenced_keys_in(group_input, &mut referenced);
    }
    for key in referenced {
        // A name-only key omits its qualifier. Protect every matching occurrence.
        group_input.index_of_key(&key)?;
        for (field, &slot) in group_input.fields.iter().zip(&columns) {
            if field.key() == key {
                protected.extend(slot);
            }
        }
    }
    let group_join_cols: Vec<_> = group_exprs
        .iter()
        .map(|e| bare_column_index(e, group_input).and_then(|i| columns[i]))
        .collect();
    let anchor_group_idx = group_join_cols.iter().position(|slot| {
        slot.is_some_and(|i| {
            left_idxs.get(i).map_or_else(
                || right_idxs[i - left_idxs.len()] == orig_build_key_col,
                |&left| Some(left) == probe_key_col,
            )
        })
    })?;

    // Keep secondary sort keys if another payload can still be recovered. When
    // every dependent field participates in ordering, favor narrow aggregation.
    let order_columns: HashSet<_> = rank_slots
        .iter()
        .filter_map(|&i| *group_join_cols.get(i)?)
        .collect();
    if group_join_cols.iter().flatten().any(|i| {
        let right = i
            .checked_sub(left_idxs.len())
            .and_then(|r| right_idxs.get(r));
        right.is_some_and(|&r| r != orig_build_key_col)
            && !protected.contains(i)
            && !order_columns.contains(i)
    }) {
        protected.extend(order_columns);
    }
    // Every other bare build-side group column (not referenced by aggregates) is functionally
    // determined by the anchor key and can be deferred until after aggregation.
    let mut kept_group_exprs = Vec::with_capacity(group_exprs.len());
    let mut kept_agg_fields = Vec::with_capacity(schema.len());
    let mut group_slots = Vec::with_capacity(group_exprs.len());
    let mut deferred_join_outs = HashSet::new();
    for (gi, (g, slot)) in group_exprs.iter().zip(group_join_cols).enumerate() {
        let deferred = slot.and_then(|i| {
            let right = *right_idxs.get(i.checked_sub(left_idxs.len())?)?;
            (right != orig_build_key_col && !protected.contains(&i)).then_some((i, right))
        });
        if let Some((i, right)) = deferred {
            deferred_join_outs.insert(i);
            group_slots.push(Err(right));
        } else {
            group_slots.push(Ok(kept_group_exprs.len()));
            kept_group_exprs.push(g.clone());
            kept_agg_fields.push(schema.field(gi).clone());
        }
    }
    if deferred_join_outs.is_empty() {
        return None;
    }
    let anchor_reduced_idx = group_slots[anchor_group_idx].ok()?;

    // Verify integer key uniqueness only after structural deferral checks succeed.
    // Check smaller builds first so duplicate small tables fail before large ones.
    let mut tables_to_verify = Vec::with_capacity(1 + suffix_joins.len());
    tables_to_verify.push((table.build_batch.num_rows, table.as_ref()));
    for &suffix_idx in &suffix_joins {
        if let StreamStep::HashJoinProbe { table: t, .. } = &suffix[suffix_idx] {
            tables_to_verify.push((t.build_batch.num_rows, t.as_ref()));
        }
    }
    tables_to_verify.sort_unstable_by_key(|(rows, _)| *rows);
    for (_, t) in tables_to_verify {
        t.unique_integer_key_col()?;
    }

    // Prune deferred right-side columns out of the HashJoinProbe step so they are never gathered
    // across raw probe rows.
    let new_right_idxs = right_idxs
        .into_iter()
        .enumerate()
        .filter_map(|(i, right)| {
            (!deferred_join_outs.contains(&(left_idxs.len() + i))).then_some(right)
        })
        .collect();
    let new_join_out_schema = Schema::new(
        join_out_schema
            .fields
            .iter()
            .enumerate()
            .filter(|(i, _)| !deferred_join_outs.contains(i))
            .map(|(_, field)| field.clone())
            .collect(),
    );
    // Intermediate operators retain their bound positions. Restore elided slots
    // with typed constants; the proof above excludes all uses except passthroughs.
    let restore = if suffix.is_empty() {
        None
    } else {
        let exprs = join_out_schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| {
                if deferred_join_outs.contains(&i) {
                    Some(goose_ir::lit(ScalarValue::Null(f.data_type.clone())))
                } else {
                    let e = goose_ir::col_ref(f);
                    bare_column_index(&e, &new_join_out_schema)?;
                    Some(e)
                }
            })
            .collect::<Option<_>>()?;
        Some(StreamStep::Project {
            op: ProjectOp::new(exprs, Arc::clone(output_schema), OperatorMetrics::new_arc()),
            name: "ProjectExec (deferred payload)".into(),
        })
    };
    let effective_input = if restore.is_some() {
        group_input.clone()
    } else {
        new_join_out_schema.clone()
    };
    *output_projection = Some((left_idxs, new_right_idxs));
    *output_schema = Arc::new(new_join_out_schema);
    let reduced_group_len = kept_group_exprs.len();
    kept_agg_fields.extend_from_slice(&schema.fields[group_exprs.len()..]);
    let reduced_agg_schema = Schema::new(kept_agg_fields);

    let recovery = DeferredFdRecovery {
        table: Arc::clone(table),
        anchor_reduced_idx,
        group_slots,
        reduced_group_len,
    };
    if let Some(restore) = restore {
        steps.insert(index + 1, restore);
    }
    Some((
        kept_group_exprs,
        effective_input,
        reduced_agg_schema,
        recovery,
    ))
}

pub(super) fn partial_agg_group_count(mut plan: &PhysicalPlan) -> Option<usize> {
    loop {
        match plan {
            PhysicalPlan::Filter { input, .. } | PhysicalPlan::Project { input, .. } => {
                plan = input;
            }
            PhysicalPlan::HashJoin {
                left,
                join_type: JoinType::Inner,
                filter: None,
                ..
            } => {
                plan = left;
            }
            PhysicalPlan::HashAgg {
                mode: HashAggMode::Partial,
                group_exprs,
                ..
            } if !group_exprs.is_empty() => return Some(group_exprs.len()),
            _ => return None,
        }
    }
}

#[derive(Clone, Copy)]
enum PartialOrigin<'a> {
    /// Column is provably equal to partial group key `origin`.
    Direct(usize),
    /// Column comes from a runtime-verified unique Inner join's build batch whose join key is
    /// equal to partial group key `origin`. Proving this build column unique (all distinct,
    /// `<= 1` NULL) makes it injective onto the build row and therefore determines `origin`.
    BuildCol {
        origin: usize,
        table: &'a HashJoinTable,
        phys_col: usize,
        col_name: &'a str,
    },
}

enum FinalAggUniqueBypass {
    Direct,
    BuildColProved {
        cols: Vec<(String, usize)>,
        check_ms: f64,
    },
    BuildColFallback {
        reason: &'static str,
        check_ms: f64,
    },
    NotEligible,
}

/// Checks whether the pipeline feeding `HashAgg(Final)` starts from a local
/// `HashAgg(Partial)` whose group key remains a proven unique key of the final group columns
/// after passing only through filters, projections, and runtime-verified unique inner joins
/// (optionally proving uniqueness of a build-side natural key on `table.build_batch`).
fn check_unique_final_agg_pipeline(
    input: &PhysicalPlan,
    source: &PipelineSource,
    steps: &[StreamStep],
    final_group_len: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<FinalAggUniqueBypass, ExecError> {
    let Some(partial_k) = partial_agg_group_count(input) else {
        return Ok(FinalAggUniqueBypass::NotEligible);
    };
    let PipelineSource::Materialized {
        profile_kind,
        schema,
        ..
    } = source
    else {
        return Ok(FinalAggUniqueBypass::NotEligible);
    };
    if *profile_kind != Kind::HashAgg(AggProfile::Partial) || schema.len() < partial_k {
        return Ok(FinalAggUniqueBypass::NotEligible);
    }
    let mut cur_schema = schema;
    // Track every alias for each partial group key. A verified one-to-one inner join exposes
    // the build join key directly and any other build column as a runtime-verifiable key.
    let mut origins: Vec<Option<PartialOrigin<'_>>> = (0..schema.len())
        .map(|i| (i < partial_k).then_some(PartialOrigin::Direct(i)))
        .collect();
    let mut join_tables: Vec<&HashJoinTable> = Vec::new();
    for step in steps {
        match step {
            StreamStep::Filter { .. }
            | StreamStep::RuntimeFilter { .. }
            | StreamStep::UnionSemiFilter { .. } => {}
            StreamStep::Project { op, .. } => {
                origins = op
                    .exprs
                    .iter()
                    .map(|e| bare_column_index(e, cur_schema).and_then(|i| origins[i]))
                    .collect();
                cur_schema = &op.output_schema;
            }
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                residual_filter: None,
                probe_schema,
                output_schema,
                output_projection,
                ..
            } => {
                let Some((build, probe)) =
                    single_integer_inner_keys(table, probe_keys, probe_schema)
                else {
                    return Ok(FinalAggUniqueBypass::NotEligible);
                };
                if output_projection.is_none() && table.right_col_map.is_some() {
                    return Ok(FinalAggUniqueBypass::NotEligible);
                }
                join_tables.push(table.as_ref());
                let equivalent = probe.and_then(|i| match origins[i] {
                    Some(PartialOrigin::Direct(o)) => Some(o),
                    _ => None,
                });
                let build_selectable = table.build_batch.selection.is_none();
                origins = (0..output_schema.len())
                    .map(|slot| {
                        let (left, right) = crate::planner::properties::join_input_slots(
                            slot,
                            probe_schema.len(),
                            output_projection.as_ref(),
                        );
                        match left {
                            Some(i) => origins[i],
                            None if right == Some(build) => equivalent.map(PartialOrigin::Direct),
                            None => {
                                let origin = equivalent?;
                                if !build_selectable {
                                    return None;
                                }
                                let orig_right = right?;
                                let phys_col = match &table.right_col_map {
                                    Some(map) => *map.get(orig_right)?,
                                    None => orig_right,
                                };
                                let field = table.build_batch.schema.fields.get(phys_col)?;
                                table.build_batch.columns.get(phys_col)?;
                                Some(PartialOrigin::BuildCol {
                                    origin,
                                    table: table.as_ref(),
                                    phys_col,
                                    col_name: field.name.as_str(),
                                })
                            }
                        }
                    })
                    .collect();
                cur_schema = output_schema;
            }
            _ => return Ok(FinalAggUniqueBypass::NotEligible),
        }
    }
    let mut seen = vec![false; partial_k];
    let mut build_candidates: Vec<Vec<(&HashJoinTable, usize, &str)>> = vec![Vec::new(); partial_k];
    for origin in origins.into_iter().take(final_group_len).flatten() {
        match origin {
            PartialOrigin::Direct(o) => seen[o] = true,
            PartialOrigin::BuildCol {
                origin,
                table,
                phys_col,
                col_name,
            } => {
                let list = &mut build_candidates[origin];
                if !list
                    .iter()
                    .any(|&(t, c, _)| std::ptr::eq(t, table) && c == phys_col)
                {
                    list.push((table, phys_col, col_name));
                }
            }
        }
    }
    for o in 0..partial_k {
        if !seen[o] && build_candidates[o].is_empty() {
            return Ok(FinalAggUniqueBypass::NotEligible);
        }
    }
    // Verify integer join-key uniqueness only after confirming output lineage covers all keys.
    join_tables.sort_unstable_by_key(|t| t.build_batch.num_rows);
    for t in join_tables {
        if t.unique_integer_key_col().is_none() {
            return Ok(FinalAggUniqueBypass::NotEligible);
        }
    }
    if seen.iter().all(|&present| present) {
        return Ok(FinalAggUniqueBypass::Direct);
    }
    let t0 = Instant::now();
    let mut proved_cols = Vec::new();
    let mut checked_any = false;
    let mut last_fail = unique::BuildColUniqueCheck::Unsupported;
    for o in 0..partial_k {
        if seen[o] {
            continue;
        }
        let mut proved = false;
        for &(table, phys_col, col_name) in &build_candidates[o] {
            let col = &table.build_batch.columns[phys_col];
            let status = unique::verify_build_column_unique(col, table.build_batch.num_rows, ctx)?;
            checked_any = true;
            if status == unique::BuildColUniqueCheck::Unique {
                proved_cols.push((col_name.to_string(), table.build_batch.num_rows));
                proved = true;
                break;
            }
            if status != unique::BuildColUniqueCheck::Unsupported
                || last_fail == unique::BuildColUniqueCheck::Unsupported
            {
                last_fail = status;
            }
        }
        if !proved {
            let check_ms = t0.elapsed().as_secs_f64() * 1000.0;
            if !checked_any {
                return Ok(FinalAggUniqueBypass::NotEligible);
            }
            return Ok(FinalAggUniqueBypass::BuildColFallback {
                reason: last_fail.fallback_reason(),
                check_ms,
            });
        }
    }
    let check_ms = t0.elapsed().as_secs_f64() * 1000.0;
    Ok(FinalAggUniqueBypass::BuildColProved {
        cols: proved_cols,
        check_ms,
    })
}

fn execute_raw_spill_grouping(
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

pub(super) fn configure_parallel_groups(
    exec: &mut HashAggExec,
    schema: &Schema,
    ctx: &ExecutionContext<'_>,
) {
    configure_parallel_groups_with_domain(exec, schema, None, ctx);
}

fn configure_parallel_groups_with_domain(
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
fn certified_single_int_group_domain(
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

pub(super) fn aggregate_spill_coordinator(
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

fn execute_standard_grouping(
    agg_exec: Arc<HashAggExec>,
    source: PipelineSource,
    steps: Vec<StreamStep>,
    final_filter: Option<&FilterOp>,
    ownership: Option<&ranges::Ownership<'_>>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(ExecutionProfileNode, BatchStream, Arc<HashAggExec>), ExecError> {
    let spill_coord = aggregate_spill_coordinator(&agg_exec, ctx);

    let run = if ownership.is_some() {
        super::pipeline::run_decomposed_pipeline_in_stage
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

fn finalize_standard_grouping_states(
    agg_exec: &Arc<HashAggExec>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    state_pairs: Vec<(DriverAggState, MemoryReservation)>,
    final_filter: Option<&FilterOp>,
    ownership: Option<&ranges::Ownership<'_>>,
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
                let wave_size = num_drivers.saturating_mul(16).max(64);
                let chunk: Vec<RowVector> = remaining.by_ref().take(wave_size).collect();
                let headroom = buffer.soft_limit_headroom();
                let wave_budget =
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
                                wave_budget.as_ref(),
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

fn expr_is_order_independent_mergeable_agg(expr: &Expr) -> bool {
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
fn try_execute_streaming_child_grouping<'plan>(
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
        sink::AggregateSink::new(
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
        .map(sink::AggregateSink::finish)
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
        let mut profile = super::steps::step_profile_node(&output_steps.remove(0), node_prof);
        profile.operator.push_str(" [final groups]");
        profile
    } else {
        node_prof
    };
    Ok(Some(GroupingOutput::Complete(out_batches, profile)))
}

/// Trace a direct ORDER BY back through pure projections. No other expressions or
/// pipeline steps may bypass evaluation for rows removed from the prefix.
fn order_slots(steps: &[StreamStep], original: &Schema, order: &[SortExpr]) -> Option<Vec<usize>> {
    let mut source = original;
    let mut slots: Vec<_> = (0..original.len()).collect();
    for step in steps {
        let StreamStep::Project { op, .. } = step else {
            return None;
        };
        slots = op
            .exprs
            .iter()
            .map(|e| slots.get(bare_column_index(e, source)?).copied())
            .collect::<Option<_>>()?;
        source = &op.output_schema;
    }
    order
        .iter()
        .map(|s| slots.get(bare_column_index(&s.expr, source)?).copied())
        .collect()
}

impl DeferredFdRecovery {
    fn rank_order(
        &self,
        reduced: &Schema,
        order: &[SortExpr],
        slots: &[usize],
    ) -> Option<Vec<SortExpr>> {
        order
            .iter()
            .zip(slots)
            .map(|(s, &i)| {
                let slot = if i < self.group_slots.len() {
                    self.group_slots[i].ok()?
                } else {
                    i - self.group_slots.len() + self.reduced_group_len
                };
                let field = reduced.fields.get(slot)?;
                let column = goose_ir::col_with_id(
                    field.column_id(),
                    field.qualifier.clone(),
                    field.name.clone(),
                    field.data_type.clone(),
                );
                (bare_column_index(&column, reduced) == Some(slot))
                    .then(|| SortExpr::new(column, s.asc, s.nulls_first))
            })
            .collect()
    }
}

fn rank_before_recovery(
    batches: BatchStream,
    schema: Arc<Schema>,
    order: Vec<SortExpr>,
    fetch: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let metrics = OperatorMetrics::new_arc();
    let order = Arc::new(order);
    let mut heap = super::pipeline::topn_state(fetch, &schema, &order, &metrics, ctx);
    while let Some(batch) = batches.next_batch()? {
        ctx.check_cancelled()?;
        heap.ingest(&batch)?;
    }
    super::merge_topn_states(
        vec![heap],
        super::FinishSortParams {
            schema,
            sort_exprs: &order,
            batch_size: ctx.config.batch_size,
            drivers: ctx.config.num_drivers,
            skip: 0,
            fetch: Some(fetch),
            memory_pool: ctx.memory_pool.clone(),
            spill_runtime: ctx.spill_runtime.clone(),
            cancelled: ctx.effective_cancelled(),
            parent_cancelled: ctx.parent_cancelled,
            metrics: &metrics,
        },
    )
}

fn reconstruct_deferred_fd_batches(
    fd: &DeferredFdRecovery,
    schema: &Schema,
    needed_output_cols: Option<&[bool]>,
    out_batches: BatchStream,
    ctx: &ExecutionContext<'_>,
    metrics: &Arc<OperatorMetrics>,
) -> exn::Result<BatchStream, ExecError> {
    let out_schema = Arc::new(schema.clone());
    let reconstruct = |batch: RowVector| -> exn::Result<RowVector, ExecError> {
        let mut cols = Vec::with_capacity(schema.len());
        let mut build_rows = None;
        for (gi, slot) in fd.group_slots.iter().enumerate() {
            match *slot {
                Ok(reduced_idx) => cols.push(Arc::clone(&batch.columns[reduced_idx])),
                Err(orig_right_col) => {
                    if needed_output_cols.is_some_and(|need| !need[gi]) {
                        cols.push(Arc::new(Vector::new_null(
                            schema.field(gi).data_type.clone(),
                            batch.num_rows,
                        )));
                    } else {
                        let rows = build_rows.get_or_insert_with(|| {
                            fd.table
                                .unique_build_rows(&batch.columns[fd.anchor_reduced_idx])
                        });
                        cols.push(fd.table.gather_build_rows(rows, orig_right_col));
                    }
                }
            }
        }
        for agg_col in &batch.columns[fd.reduced_group_len..] {
            cols.push(Arc::clone(agg_col));
        }
        RowVector::new_with_rows(Arc::clone(&out_schema), cols, batch.num_rows)
            .map_err(ExecError::from_vector)
    };
    map_group_output(out_batches, ctx, metrics, reconstruct)
}

fn map_group_output(
    out_batches: BatchStream,
    ctx: &ExecutionContext<'_>,
    metrics: &Arc<OperatorMetrics>,
    reconstruct: impl Fn(RowVector) -> exn::Result<RowVector, ExecError>,
) -> exn::Result<BatchStream, ExecError> {
    let mut out = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        metrics.clone(),
        "HashAggRecoveredOutput",
    );
    while let Some(batch) = out_batches.next_batch()? {
        ctx.check_cancelled()?;
        out.push(reconstruct(batch)?)?;
    }
    out.finish()
}

pub(super) enum GroupingOutput<'plan> {
    Complete(BatchStream, ExecutionProfileNode),
    Pipeline(PipelineSource<'plan>, Vec<StreamStep>),
}

pub(super) fn execute_grouping(
    req: GroupingRequest<'_, '_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let (rows, profile, _) = execute_grouping_with_dict_sink(req, ctx, None)?;
    Ok((rows, profile))
}

/// Runs a grouping stage while allowing the caller (such as `CascadingRollupExec`) to
/// retain dictionary-encoded group keys across downstream grouping before decoding once.
pub(super) fn execute_grouping_keep_dicts(
    req: GroupingRequest<'_, '_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<
    (
        BatchStream,
        ExecutionProfileNode,
        Vec<dictionary::GroupDictionary>,
    ),
    ExecError,
> {
    let mut dicts = Vec::new();
    let (rows, profile, _) = execute_grouping_with_dict_sink(req, ctx, Some(&mut dicts))?;
    Ok((rows, profile, dicts))
}

fn execute_grouping_with_dict_sink(
    req: GroupingRequest<'_, '_>,
    ctx: &ExecutionContext<'_>,
    keep_dictionaries: Option<&mut Vec<dictionary::GroupDictionary>>,
) -> exn::Result<(BatchStream, ExecutionProfileNode, ()), ExecError> {
    match execute_grouping_filtered_inner(
        req,
        ctx,
        vec![],
        &mut Vec::new(),
        None,
        None,
        keep_dictionaries,
    )? {
        GroupingOutput::Complete(rows, profile) => Ok((rows, profile, ())),
        GroupingOutput::Pipeline(source, steps) => {
            let result =
                run_decomposed_pipeline(source, steps, false, PipelineSinkKind::Collect, ctx)?;
            let GlobalSinkResult::Batches(rows) = result.sink_result else {
                unreachable!()
            };
            Ok((rows, result.profile, ()))
        }
    }
}

fn into_owned_pipeline_source<'plan>(source: PipelineSource<'_>) -> Option<PipelineSource<'plan>> {
    match source {
        PipelineSource::Union(..) => None,
        PipelineSource::Grace { source, profile } => {
            Some(PipelineSource::Grace { source, profile })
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
        } => Some(PipelineSource::Table {
            scan_table,
            scan_pass,
            rf_meta,
            source,
            morsels,
            output_schema,
            metrics,
            name,
        }),
        PipelineSource::ExchangeStream {
            exchange_id,
            stream,
            output_schema,
            metrics,
            name,
        } => Some(PipelineSource::ExchangeStream {
            exchange_id,
            stream,
            output_schema,
            metrics,
            name,
        }),
        PipelineSource::Materialized {
            profile_kind,
            rf_meta,
            batches,
            schema,
            metrics,
            preserved_metrics,
            name,
            children_profiles,
        } => Some(PipelineSource::Materialized {
            profile_kind,
            rf_meta,
            batches,
            schema,
            metrics,
            preserved_metrics,
            name,
            children_profiles,
        }),
    }
}

#[derive(Clone, Copy)]
enum StaticPartialOrigin {
    Direct(usize),
    BuildCol(usize),
}

fn is_build_unique_supported_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8
            | DataType::Binary
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::TimestampMicros
    )
}

/// Counts projected scan columns and right-side join output columns along the
/// `Filter`/`Project`/`HashJoin(Inner)` chain above `HashAgg(Partial)`.
fn unique_chain_right_cols(mut plan: &PhysicalPlan) -> usize {
    let mut total = 0usize;
    loop {
        match plan {
            PhysicalPlan::Filter { input, .. } | PhysicalPlan::Project { input, .. } => {
                plan = input;
            }
            PhysicalPlan::HashJoin {
                left,
                right,
                join_type: JoinType::Inner,
                filter: None,
                output_projection,
                ..
            } => {
                total += output_projection
                    .as_ref()
                    .map_or_else(|| right.schema().len(), |(_, r)| r.len());
                if let PhysicalPlan::Scan { spec } = right.as_ref() {
                    total += spec
                        .projection
                        .as_ref()
                        .map_or_else(|| spec.schema.len(), Vec::len);
                }
                plan = left;
            }
            _ => return total,
        }
    }
}

/// O(depth) static pre-check mirroring `check_unique_final_agg_pipeline`: confirms
/// that every partial group key `0..partial_k` still has at least one `Direct` or
/// runtime-verifiable `BuildCol` candidate in `0..final_group_len` after dead-key pruning.
fn static_unique_pipeline_eligible(
    plan: &PhysicalPlan,
    partial_k: usize,
    final_group_len: usize,
) -> bool {
    let mut chain = Vec::new();
    let mut cur = plan;
    let partial_schema = loop {
        match cur {
            PhysicalPlan::Filter { input, .. } | PhysicalPlan::Project { input, .. } => {
                chain.push(cur);
                cur = input;
            }
            PhysicalPlan::HashJoin {
                left,
                join_type: JoinType::Inner,
                filter: None,
                on,
                ..
            } if on.len() == 1 => {
                chain.push(cur);
                cur = left;
            }
            PhysicalPlan::HashAgg {
                mode: HashAggMode::Partial,
                group_exprs,
                schema,
                ..
            } if group_exprs.len() == partial_k && schema.len() >= partial_k => break schema,
            _ => return false,
        }
    };
    let mut cur_schema = partial_schema.clone();
    let mut origins: Vec<Option<StaticPartialOrigin>> = (0..cur_schema.len())
        .map(|i| (i < partial_k).then_some(StaticPartialOrigin::Direct(i)))
        .collect();
    for node in chain.into_iter().rev() {
        match node {
            PhysicalPlan::Filter { .. } => {}
            PhysicalPlan::Project { exprs, schema, .. } => {
                origins = exprs
                    .iter()
                    .map(|e| bare_column_index(e, &cur_schema).and_then(|i| origins[i]))
                    .collect();
                cur_schema = schema.clone();
            }
            PhysicalPlan::HashJoin {
                right,
                on,
                schema,
                output_projection,
                ..
            } => {
                let [(probe_expr, build_expr)] = on.as_slice() else {
                    return false;
                };
                let r_schema = right.schema();
                let Some(build) = bare_column_index(build_expr, &r_schema) else {
                    return false;
                };
                let build_dt = &r_schema.field(build).data_type;
                if !matches!(build_dt, DataType::Int32 | DataType::Int64) {
                    return false;
                }
                let probe = bare_column_index(probe_expr, &cur_schema).filter(|&i| {
                    let ty = &cur_schema.field(i).data_type;
                    *ty == *build_dt
                        || matches!(
                            (ty, build_dt),
                            (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32)
                        )
                });
                let equivalent = probe.and_then(|i| match origins[i] {
                    Some(StaticPartialOrigin::Direct(o)) => Some(o),
                    _ => None,
                });
                origins = (0..schema.len())
                    .map(|slot| {
                        let (l, r) = crate::planner::properties::join_input_slots(
                            slot,
                            cur_schema.len(),
                            output_projection.as_ref(),
                        );
                        match l {
                            Some(i) => origins[i],
                            None if r == Some(build) => equivalent.map(StaticPartialOrigin::Direct),
                            None => {
                                let origin = equivalent?;
                                let orig_right = r?;
                                let field = r_schema.fields.get(orig_right)?;
                                is_build_unique_supported_type(&field.data_type)
                                    .then_some(StaticPartialOrigin::BuildCol(origin))
                            }
                        }
                    })
                    .collect();
                cur_schema = schema.clone();
            }
            _ => return false,
        }
    }
    let mut covered = vec![false; partial_k];
    for origin in origins.into_iter().take(final_group_len).flatten() {
        match origin {
            StaticPartialOrigin::Direct(o) | StaticPartialOrigin::BuildCol(o) => covered[o] = true,
        }
    }
    covered.into_iter().all(|ok| ok)
}

/// Speculatively prunes dead (parent-unused) group-key columns from the build scans and
/// join outputs feeding a `HashAgg(Final)` that is eligible for `unique_bypass`.
///
/// The pruned top `Project` preserves the exact input schema by filling dead slots with
/// typed `NULL` literals (which parent operators never read, as guaranteed by
/// `needed_output_cols`). If runtime uniqueness verification fails or falls back, the
/// caller drops the speculative pipeline and runs the original unpruned `req.input`.
fn build_speculative_pruned_unique_input(
    req: &GroupingRequest<'_, '_>,
    raw_input_schema: &Schema,
    final_group_len: usize,
    filters: &[goose_vector::RuntimeFilter],
    ctx: &ExecutionContext<'_>,
) -> Option<(PhysicalPlan, usize)> {
    // Never risk consuming a one-shot distributed exchange stream twice on fallback.
    if ctx.exchange_stream_override.is_some() || ctx.exchange_override.is_some() {
        return None;
    }
    let needed = req.needed_output_cols?;
    if !needed.iter().take(final_group_len).any(|&need| !need) {
        return None;
    }
    let partial_k = partial_agg_group_count(req.input)?;

    let mut live_slots = vec![false; raw_input_schema.len()];
    // HashAggMode::Final consumes partial aggregate state columns positionally
    // after the `final_group_len` group-key slots, so every trailing state slot
    // must remain live.
    for slot in live_slots.iter_mut().skip(final_group_len) {
        *slot = true;
    }
    let mut mark_expr = |expr: &Expr| {
        let mut keys = HashSet::new();
        expr.referenced_keys_in(raw_input_schema, &mut keys);
        for k in keys {
            if let Some(idx) = raw_input_schema.index_of_key(&k) {
                live_slots[idx] = true;
            }
        }
    };
    for expr in req.aggr_exprs {
        mark_expr(expr);
    }
    for (gi, expr) in req.group_exprs.iter().enumerate() {
        if needed.get(gi).copied().unwrap_or(true) {
            mark_expr(expr);
        }
    }
    for rf in filters {
        if let Some(idx) = raw_input_schema.index_of(&rf.column_name) {
            live_slots[idx] = true;
        }
    }
    if live_slots.iter().all(|&live| live) {
        return None;
    }

    let before_cols = unique_chain_right_cols(req.input);
    let mut pruned = req.input.clone();
    let mut cur = &mut pruned;
    loop {
        match cur {
            PhysicalPlan::Filter { input, predicate } => {
                let s = input.schema();
                let mut keys = HashSet::new();
                predicate.referenced_keys_in(&s, &mut keys);
                for k in keys {
                    if let Some(idx) = s.index_of_key(&k) {
                        if let Some(slot) = live_slots.get_mut(idx) {
                            *slot = true;
                        }
                    }
                }
                cur = input;
            }
            PhysicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let in_schema = input.schema();
                let mut replaced_any = false;
                for (i, expr) in exprs.iter_mut().enumerate() {
                    if !live_slots.get(i).copied().unwrap_or(true)
                        && goose_function::expr_is_infallible(expr, Some(&in_schema))
                    {
                        *expr = Expr::Literal(ScalarValue::Null(schema.field(i).data_type.clone()));
                        replaced_any = true;
                    }
                }
                if !replaced_any {
                    return None;
                }
                let mut required = HashSet::new();
                for expr in exprs.iter() {
                    expr.referenced_keys_in(&in_schema, &mut required);
                }
                crate::planner::prune_join_outputs(input, &required, ctx.catalog);
                break;
            }
            _ => return None,
        }
    }

    let after_cols = unique_chain_right_cols(&pruned);
    if after_cols >= before_cols {
        return None;
    }
    if !static_unique_pipeline_eligible(&pruned, partial_k, final_group_len) {
        return None;
    }
    Some((pruned, before_cols - after_cols))
}

fn source_schema_and_bound(source: &PipelineSource<'_>) -> Option<(Schema, u64)> {
    match source {
        PipelineSource::Table {
            source,
            output_schema,
            ..
        } => Some((
            output_schema.as_ref().clone(),
            source.row_count_upper_bound()?,
        )),
        PipelineSource::Materialized {
            batches, schema, ..
        } => Some((schema.clone(), batches.num_rows() as u64)),
        _ => None,
    }
}

fn map_slot_backward(step: &StreamStep, prev_schema: &Schema, slot: usize) -> Option<usize> {
    match step {
        StreamStep::RuntimeFilter { .. }
        | StreamStep::Filter { .. }
        | StreamStep::UnionSemiFilter { .. } => Some(slot),
        StreamStep::Project { op, .. } => bare_column_index(op.exprs.get(slot)?, prev_schema),
        StreamStep::ElidedJoinProject { left_indices, .. } => match left_indices {
            Some(indices) => indices.get(slot).copied(),
            None => Some(slot),
        },
        StreamStep::HashJoinProbe {
            table,
            output_projection,
            ..
        } if matches!(
            table.join_type,
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::Inner
        ) =>
        {
            crate::planner::properties::join_input_slots(
                slot,
                prev_schema.len(),
                output_projection.as_ref(),
            )
            .0
        }
        _ => None,
    }
}

fn bounded_int_sum_fits(
    source: &PipelineSource<'_>,
    steps: &[StreamStep],
    schemas: &[Schema],
    arg: &Expr,
    out: &DataType,
    max_rows: u64,
) -> bool {
    let PipelineSource::Table {
        source: table_source,
        output_schema,
        ..
    } = source
    else {
        return false;
    };
    let Some(mut slot) = bare_column_index(arg, schemas.last().unwrap()) else {
        return false;
    };
    for idx in (0..steps.len()).rev() {
        let Some(prev) = map_slot_backward(&steps[idx], &schemas[idx], slot) else {
            return false;
        };
        slot = prev;
    }
    let Some((lo, hi)) = table_source.integer_bounds(&output_schema.field(slot).name) else {
        return false;
    };
    let rows = i128::from(max_rows);
    let (Some(min_sum), Some(max_sum)) = (rows.checked_mul(lo.min(0)), rows.checked_mul(hi.max(0)))
    else {
        return false;
    };
    match out {
        DataType::Int64 => min_sum >= i128::from(i64::MIN) && max_sum <= i128::from(i64::MAX),
        DataType::UInt64 => min_sum >= 0 && max_sum <= i128::from(u64::MAX),
        DataType::Decimal(p @ 1..=38, 0) => {
            let Some(limit) = 10_i128.checked_pow(u32::from(*p)).map(|v| v - 1) else {
                return false;
            };
            min_sum >= -limit && max_sum <= limit
        }
        _ => false,
    }
}

/// Inserts a disjunctive semi-filter on group keys into a `HashAgg(Single)` input
/// pipeline once row-count upper bounds and expression infallibility prove that
/// dropping non-matching groups cannot hide any projection, filter, or SUM overflow error.
fn try_insert_group_semi_filter(
    source: &PipelineSource<'_>,
    steps: &mut Vec<StreamStep>,
    req: &GroupingRequest<'_, '_>,
    semi: UnionSemiFilterSpec,
) {
    if req.mode != HashAggMode::Single
        || !req.default_groups.is_empty()
        || req.positional_input.is_some()
        || semi.tables.is_empty()
        || semi.src_key_slots.is_empty()
    {
        return;
    }
    let raw_schema = req.input.schema();
    if !req
        .group_exprs
        .iter()
        .all(|g| goose_function::expr_is_infallible(g, Some(&raw_schema)))
    {
        return;
    }
    let mut input_key_slots = Vec::with_capacity(semi.src_key_slots.len());
    for &slot in &semi.src_key_slots {
        let Some(group_expr) = req.group_exprs.get(slot) else {
            return;
        };
        let Some(raw_slot) = bare_column_index(group_expr, &raw_schema) else {
            return;
        };
        if raw_schema.field(raw_slot).data_type != req.schema.field(slot).data_type {
            return;
        }
        input_key_slots.push(raw_slot);
    }
    let Some((src_schema, max_rows)) = source_schema_and_bound(source) else {
        return;
    };
    // Verify every step in the input pipeline preserves `<= max_rows` and is infallible,
    // while recording the exact schema at every boundary `0..=steps.len()`.
    let mut schemas = Vec::with_capacity(steps.len() + 1);
    schemas.push(src_schema);
    for step in steps.iter() {
        let cur_schema = schemas.last().unwrap();
        let next_schema = match step {
            StreamStep::RuntimeFilter { .. } | StreamStep::UnionSemiFilter { .. } => {
                cur_schema.clone()
            }
            StreamStep::Filter { op, .. } => {
                if !goose_function::expr_is_infallible(&op.predicate, Some(cur_schema)) {
                    return;
                }
                cur_schema.clone()
            }
            StreamStep::Project { op, .. } => {
                if !op
                    .exprs
                    .iter()
                    .all(|e| goose_function::expr_is_infallible(e, Some(cur_schema)))
                {
                    return;
                }
                op.output_schema.as_ref().clone()
            }
            StreamStep::ElidedJoinProject { output_schema, .. } => output_schema.as_ref().clone(),
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                residual_filter: None,
                output_schema,
                ..
            } if (matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
                || (table.join_type == JoinType::Inner
                    && (table.build_batch.num_rows == 0
                        || table.unique_integer_key_col().is_some())))
                && probe_keys
                    .iter()
                    .all(|k| goose_function::expr_is_infallible(k, Some(cur_schema))) =>
            {
                output_schema.as_ref().clone()
            }
            _ => return,
        };
        schemas.push(next_schema);
    }
    // Verify every aggregate expression cannot fail on dropped groups.
    for e in req.aggr_exprs {
        let expr = match e {
            Expr::Alias { expr, .. } => expr.as_ref(),
            e => e,
        };
        let Expr::Aggregate {
            func,
            args,
            filter,
            order_by,
            ..
        } = expr
        else {
            return;
        };
        if !args
            .iter()
            .all(|a| goose_function::expr_is_infallible(a, Some(&raw_schema)))
            || !filter
                .as_deref()
                .is_none_or(|f| goose_function::expr_is_infallible(f, Some(&raw_schema)))
            || !order_by.is_empty()
        {
            return;
        }
        match func {
            AggFunc::Count | AggFunc::Min | AggFunc::Max => {}
            AggFunc::Avg => {
                let Some(arg) = args.first() else {
                    return;
                };
                if !arg.data_type(&raw_schema).is_ok_and(|dt| {
                    matches!(
                        dt,
                        DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Float32
                            | DataType::Float64
                    )
                }) {
                    return;
                }
            }
            AggFunc::Sum => {
                let Some(arg) = args.first() else {
                    return;
                };
                let (Ok(src_dt), Ok(out_dt)) = (
                    arg.data_type(&raw_schema).map_err(|_| ()),
                    expr.data_type(&raw_schema).map_err(|_| ()),
                ) else {
                    return;
                };
                match (src_dt, out_dt) {
                    (DataType::Float32 | DataType::Float64, DataType::Float64) => {}
                    (src, out) => {
                        if goose_ir::properties::sum_bound(&src, &out, max_rows).is_none()
                            && !bounded_int_sum_fits(source, steps, &schemas, arg, &out, max_rows)
                        {
                            return;
                        }
                    }
                }
            }
            _ => return,
        }
    }

    // Push the semi-filter as early as possible across steps that preserve the bare key columns.
    let mut insert_at = steps.len();
    let mut cur_slots = input_key_slots;
    while insert_at > 0 {
        let step = &steps[insert_at - 1];
        let prev_schema = &schemas[insert_at - 1];
        let mapped: Option<Vec<usize>> = cur_slots
            .iter()
            .map(|&s| map_slot_backward(step, prev_schema, s))
            .collect();
        let Some(prev_slots) = mapped else {
            break;
        };
        cur_slots = prev_slots;
        insert_at -= 1;
    }
    // Keep cheap scan-side RuntimeFilter / Filter steps ahead of hash-table probes;
    // those steps preserve column slots identically.
    while matches!(
        steps.get(insert_at),
        Some(StreamStep::RuntimeFilter { .. } | StreamStep::Filter { .. })
    ) {
        insert_at += 1;
    }

    let insert_schema = &schemas[insert_at];
    let col_names: Vec<&str> = cur_slots
        .iter()
        .map(|&s| insert_schema.field(s).name.as_str())
        .collect();
    let name = format!(
        "UnionSemiFilterExec ([{}], tables={})",
        col_names.join(", "),
        semi.tables.len()
    );
    steps.insert(
        insert_at,
        StreamStep::UnionSemiFilter {
            tables: semi.tables,
            key_slots: cur_slots,
            metrics: OperatorMetrics::new_arc(),
            name,
        },
    );
}

pub(super) fn execute_grouping_filtered<'plan>(
    req: GroupingRequest<'plan, '_>,
    ctx: &ExecutionContext<'_>,
    filters: Vec<goose_vector::RuntimeFilter>,
    output_steps: &mut Vec<StreamStep>,
    rank: Option<(usize, &[SortExpr])>,
    semi_filter: Option<UnionSemiFilterSpec>,
) -> exn::Result<GroupingOutput<'plan>, ExecError> {
    execute_grouping_filtered_inner(req, ctx, filters, output_steps, rank, semi_filter, None)
}

fn execute_grouping_filtered_inner<'plan>(
    req: GroupingRequest<'plan, '_>,
    ctx: &ExecutionContext<'_>,
    filters: Vec<goose_vector::RuntimeFilter>,
    output_steps: &mut Vec<StreamStep>,
    rank: Option<(usize, &[SortExpr])>,
    semi_filter: Option<UnionSemiFilterSpec>,
    keep_dictionaries: Option<&mut Vec<dictionary::GroupDictionary>>,
) -> exn::Result<GroupingOutput<'plan>, ExecError> {
    let agg_kind = Kind::HashAgg(match req.mode {
        HashAggMode::Partial
        | HashAggMode::RollupPartial(_)
        | HashAggMode::RollupPrunedPartial(_) => AggProfile::Partial,
        HashAggMode::Final => AggProfile::Final,
        HashAggMode::Rollup | HashAggMode::Single => AggProfile::Single,
    });
    let metrics = OperatorMetrics::new_arc();
    if let Some(plan) = req.plan {
        ctx.register_flow_plan(plan, &metrics);
    }
    let _flow_op = crate::flow::enter_op(&metrics);

    if let Some(streamed) = try_execute_streaming_child_grouping(
        &req,
        agg_kind.clone(),
        &metrics,
        ctx,
        &filters,
        output_steps,
        rank,
        &semi_filter,
        keep_dictionaries.is_some(),
    )? {
        return Ok(streamed);
    }

    let final_unique_eligible = req.mode == HashAggMode::Final
        && req.positional_input.is_none()
        && req.default_groups.is_empty();
    let probe_exec = if final_unique_eligible {
        let raw_input_schema = req.input.schema();
        let exec = HashAggExec::new(
            req.group_exprs.clone(),
            req.aggr_exprs,
            &raw_input_schema,
            req.mode.clone(),
            Arc::new(req.schema.clone()),
            ctx.config.aggregate_partitions(),
            Arc::clone(&metrics),
        )?
        .with_memory_pool(ctx.memory_pool.as_ref());
        if exec.can_finalize_unique_partial(&raw_input_schema) {
            if let Some((pruned_input, saved_cols)) = build_speculative_pruned_unique_input(
                &req,
                &raw_input_schema,
                exec.group_exprs.len(),
                &filters,
                ctx,
            ) {
                let (pruned_source, mut pruned_steps) =
                    decompose_pipeline(&pruned_input, ctx, filters.clone())?;
                match check_unique_final_agg_pipeline(
                    &pruned_input,
                    &pruned_source,
                    &pruned_steps,
                    exec.group_exprs.len(),
                    ctx,
                )? {
                    FinalAggUniqueBypass::Direct => {
                        if let Some(owned) = into_owned_pipeline_source(pruned_source) {
                            pruned_steps.push(StreamStep::UniqueGroup {
                                agg: Arc::new(exec),
                                project: None,
                                kind: agg_kind,
                                name: format!(
                                    "{} (unique-passthrough, pruned_cols={saved_cols})",
                                    req.operator
                                ),
                            });
                            return Ok(GroupingOutput::Pipeline(owned, pruned_steps));
                        }
                    }
                    FinalAggUniqueBypass::BuildColProved { cols, check_ms } => {
                        if let Some(owned) = into_owned_pipeline_source(pruned_source) {
                            let col_desc = cols
                                .iter()
                                .map(|(c, _)| c.as_str())
                                .collect::<Vec<_>>()
                                .join("+");
                            let build_rows = cols.first().map_or(0, |(_, n)| *n);
                            pruned_steps.push(StreamStep::UniqueGroup {
                                agg: Arc::new(exec),
                                project: None,
                                kind: agg_kind,
                                name: format!(
                                    "{} [unique_bypass=proved, col={col_desc}, build_rows={build_rows}, check_ms={check_ms:.2}, pruned_cols={saved_cols}]",
                                    req.operator
                                ),
                            });
                            return Ok(GroupingOutput::Pipeline(owned, pruned_steps));
                        }
                    }
                    FinalAggUniqueBypass::BuildColFallback { .. }
                    | FinalAggUniqueBypass::NotEligible => {
                        // Fall through cleanly to the unpruned input so all original group
                        // keys remain intact for final aggregation (or an alternative key).
                    }
                }
            }
            Some(exec)
        } else {
            None
        }
    } else {
        None
    };

    let (source, mut steps) = decompose_pipeline(req.input, ctx, filters)?;
    if let Some(semi) = semi_filter {
        try_insert_group_semi_filter(&source, &mut steps, &req, semi);
    }
    let rank = rank.and_then(|(fetch, order)| {
        (req.mode == HashAggMode::Single
            && req.group_exprs.len() >= 2
            && !steps.is_empty()
            && fetch > 0)
            .then_some(())?;
        Some((fetch, order, order_slots(output_steps, req.schema, order)?))
    });
    let mut unique_bypass_fallback: Option<String> = None;
    if let Some(probe_exec) = probe_exec {
        match check_unique_final_agg_pipeline(
            req.input,
            &source,
            &steps,
            probe_exec.group_exprs.len(),
            ctx,
        )? {
            FinalAggUniqueBypass::Direct => {
                steps.push(StreamStep::UniqueGroup {
                    agg: Arc::new(probe_exec),
                    project: None,
                    kind: agg_kind,
                    name: format!("{} (unique-passthrough)", req.operator),
                });
                return Ok(GroupingOutput::Pipeline(source, steps));
            }
            FinalAggUniqueBypass::BuildColProved { cols, check_ms } => {
                let col_desc = cols
                    .iter()
                    .map(|(c, _)| c.as_str())
                    .collect::<Vec<_>>()
                    .join("+");
                let build_rows = cols.first().map_or(0, |(_, n)| *n);
                steps.push(StreamStep::UniqueGroup {
                    agg: Arc::new(probe_exec),
                    project: None,
                    kind: agg_kind,
                    name: format!(
                        "{} [unique_bypass=proved, col={col_desc}, build_rows={build_rows}, check_ms={check_ms:.2}]",
                        req.operator
                    ),
                });
                return Ok(GroupingOutput::Pipeline(source, steps));
            }
            FinalAggUniqueBypass::BuildColFallback { reason, check_ms } => {
                unique_bypass_fallback = Some(format!(
                    "unique_bypass=fallback({reason}), check_ms={check_ms:.2}"
                ));
            }
            FinalAggUniqueBypass::NotEligible => {}
        }
    }
    let mut dictionaries = Vec::new();
    let (eff_group_exprs, eff_input_schema, eff_agg_schema, deferred_fd) = if let Some(positional) =
        req.positional_input
    {
        (
            req.group_exprs,
            positional.clone(),
            req.schema.clone(),
            None,
        )
    } else {
        match try_defer_unique_join_group_keys(
            &mut steps,
            &req,
            rank.as_ref().map_or(&[], |(_, _, slots)| slots.as_slice()),
            ctx.memory_pool
                .as_ref()
                .map_or(usize::MAX, |p| p.limit_bytes() / 3),
        ) {
            Some((g, in_s, out_s, fd)) => (g, in_s, out_s, Some(fd)),
            None => {
                let mut input = req.input.schema();
                let mut output = req.schema.clone();
                dictionaries = dictionary::prepare(&mut steps, &req, ctx);
                let mut groups = req.group_exprs;
                for encoded in &dictionaries {
                    input.fields[encoded.input_slot].data_type = encoded.code_type.clone();
                    output.fields[encoded.group_slot].data_type = encoded.code_type.clone();
                    groups[encoded.group_slot] = goose_ir::col_ref(input.field(encoded.input_slot));
                }
                (groups, input, output, None)
            }
        }
    };
    // A global result belongs to the Single exchange's first worker. A UNION
    // stage can also run this branch on workers with no input for that exchange.
    let nonowner_global = eff_group_exprs.is_empty()
        && req.mode != HashAggMode::Partial
        && ctx.worker_shard.is_some_and(|(id, _)| id != 0);
    let mut agg_exec_inner = HashAggExec::new(
        eff_group_exprs,
        req.aggr_exprs,
        &eff_input_schema,
        req.mode,
        Arc::new(eff_agg_schema),
        ctx.config.aggregate_partitions(),
        Arc::clone(&metrics),
    )?
    .with_memory_pool(ctx.memory_pool.as_ref());
    agg_exec_inner.positional_groups = req.positional_input.is_some();
    let candidate = if deferred_fd.is_some()
        || !dictionaries.is_empty()
        || !req.default_groups.is_empty()
        || unique_bypass_fallback.is_some()
    {
        None
    } else if req.positional_input.is_none() {
        unique::Candidate::new(
            req.input,
            req.aggr_exprs,
            &agg_exec_inner,
            &eff_input_schema,
            ctx,
        )
    } else {
        None
    };
    let mut source = source;
    if let Some(candidate) = candidate {
        let collected = run_decomposed_pipeline(
            source,
            std::mem::take(&mut steps),
            false,
            PipelineSinkKind::Collect,
            ctx,
        )?;
        let GlobalSinkResult::Batches(input) = collected.sink_result else {
            unreachable!()
        };
        let start = Instant::now();
        let proven = candidate.proven(&input, ctx)?;
        metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        source = PipelineSource::replay(input, eff_input_schema.clone(), collected.profile);
        if proven {
            steps.push(StreamStep::UniqueGroup {
                agg: Arc::new(agg_exec_inner),
                project: candidate.into_project(),
                kind: agg_kind,
                name: format!("{} (unique-passthrough)", req.operator),
            });
            return Ok(GroupingOutput::Pipeline(source, steps));
        }
    }
    let certified_max_groups = if dictionaries.is_empty() && deferred_fd.is_none() {
        certified_single_int_group_domain(
            &source,
            &steps,
            &eff_input_schema,
            &agg_exec_inner.group_exprs,
        )
    } else {
        None
    };
    configure_parallel_groups_with_domain(
        &mut agg_exec_inner,
        &eff_input_schema,
        certified_max_groups,
        ctx,
    );
    let use_raw_spill = agg_exec_inner.needs_raw_spill()
        && ctx.spill_runtime.is_some()
        && ctx.memory_pool.as_ref().is_some_and(|p| p.is_bounded());
    // Synthetic default groups, deferred join attributes and raw DISTINCT states
    // need further processing before an expression can see the final output schema.
    let final_filter = match output_steps.first() {
        Some(StreamStep::Filter { op, .. })
            if !use_raw_spill
                && deferred_fd.is_none()
                && dictionaries.is_empty()
                && req.default_groups.is_empty()
                && !agg_exec_inner.group_exprs.is_empty()
                && matches!(
                    agg_exec_inner.mode,
                    HashAggMode::Single | HashAggMode::Final
                )
                && op.can_filter_final_groups(req.schema) =>
        {
            Some(op)
        }
        _ => None,
    };
    if steps.is_empty() && !agg_exec_inner.positional_groups {
        if let Some(filter) = final_filter {
            if agg_exec_inner.mode == HashAggMode::Single {
                if let Some((out, node, filter_metrics)) = ranges::try_execute(
                    &source,
                    &agg_exec_inner,
                    req.aggr_exprs,
                    Some(filter),
                    &req.operator,
                    ctx,
                )? {
                    let StreamStep::Filter { mut op, name } = output_steps.remove(0) else {
                        unreachable!()
                    };
                    op.metrics = filter_metrics.expect("filter metrics");
                    let filter = StreamStep::Filter {
                        op,
                        name: format!("{name} [final groups]"),
                    };
                    return Ok(GroupingOutput::Complete(
                        out,
                        super::steps::step_profile_node(&filter, node),
                    ));
                }
            }
        } else if agg_exec_inner.mode == HashAggMode::Partial
            && ctx.worker_shard.is_some()
            && !use_raw_spill
            && req.default_groups.is_empty()
            && keep_dictionaries.is_none()
            && dictionaries.is_empty()
            && deferred_fd.is_none()
        {
            if let Some((out, node, _)) = ranges::try_execute(
                &source,
                &agg_exec_inner,
                req.aggr_exprs,
                None,
                &req.operator,
                ctx,
            )? {
                return Ok(GroupingOutput::Complete(out, node));
            }
        }
    }
    let (source_profile, mut out_batches, agg_exec) = if use_raw_spill {
        execute_raw_spill_grouping(
            agg_exec_inner,
            source,
            steps,
            &metrics,
            nonowner_global,
            ctx,
        )?
    } else {
        execute_standard_grouping(
            Arc::new(agg_exec_inner),
            source,
            steps,
            final_filter,
            None,
            nonowner_global,
            ctx,
        )?
    };
    if !dictionaries.is_empty() && keep_dictionaries.is_none() {
        out_batches =
            dictionary::decode_all(&mut dictionaries, out_batches, req.schema, ctx, &metrics)?;
    }
    let mut prefix = None;
    if let Some(fd) = &deferred_fd {
        if let Some((fetch, order, slots)) = rank.filter(|(n, _, _)| {
            *n > 0
                && *n < out_batches.num_rows()
                && ctx
                    .memory_pool
                    .as_ref()
                    .is_none_or(|p| !p.is_bounded() || ctx.spill_runtime.is_some())
        }) {
            if let Some(order) = fd.rank_order(&agg_exec.output_schema, order, &slots) {
                out_batches = rank_before_recovery(
                    out_batches,
                    agg_exec.output_schema.clone(),
                    order,
                    fetch,
                    ctx,
                )?;
                prefix = Some(fetch);
            }
        }
        out_batches = reconstruct_deferred_fd_batches(
            fd,
            req.schema,
            req.needed_output_cols,
            out_batches,
            ctx,
            &metrics,
        )?;
    }
    if !req.default_groups.is_empty() {
        let mut completed = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            metrics.clone(),
            "HashAggDefaultGroups",
        );
        agg_exec.append_missing_groups(
            out_batches,
            &mut completed,
            req.default_groups,
            req.default_key_positions,
            ctx.worker_shard,
            ctx.virtual_bucket_assignment
                .as_ref()
                .map(|(m, assigned)| (*m, assigned.as_slice())),
        )?;
        out_batches = completed.finish()?;
    }
    let mut operator_label = match &deferred_fd {
        Some(_) if prefix.is_some() => format!(
            "{} [deferred group keys, ranked rows={}]",
            req.operator,
            out_batches.num_rows()
        ),
        Some(fd) => format!(
            "{} [deferred group keys={}]",
            req.operator,
            fd.group_slots.len() - fd.reduced_group_len
        ),
        None if !dictionaries.is_empty() => {
            let desc = dictionaries
                .iter()
                .map(|d| d.description.as_str())
                .collect::<Vec<_>>()
                .join("; ");
            format!("{} [{desc}]", req.operator)
        }
        None => req.operator,
    };
    if let Some(note) = unique_bypass_fallback {
        operator_label.push_str(&format!(" [{note}]"));
    }
    if let Some(note) = agg_exec.radix_finalize_note() {
        operator_label.push_str(&format!(" [{note}]"));
    }
    let node_prof = ExecutionProfileNode {
        kind: agg_kind,
        rf_meta: Default::default(),
        operator: operator_label,
        metrics: metrics.snapshot(),
        children: vec![source_profile],
    };
    let profile = if final_filter.is_some() {
        let mut profile = super::steps::step_profile_node(&output_steps.remove(0), node_prof);
        profile.operator.push_str(" [final groups]");
        profile
    } else {
        node_prof
    };
    if let Some(sink_dicts) = keep_dictionaries {
        *sink_dicts = dictionaries;
    }
    Ok(GroupingOutput::Complete(out_batches, profile))
}

#[cfg(test)]
mod uniqueness_gating_tests {
    use std::collections::HashMap;

    use goose_ir::col;
    use goose_ir::Field;

    use super::*;
    use crate::config::ExecutionConfig;

    fn build_sparse_int64_join(
        build_schema: Schema,
        keys: &[i64],
        payload_col: Vector,
    ) -> Arc<HashJoinTable> {
        let key_vec = Vector::from_scalars(
            &DataType::Int64,
            &keys
                .iter()
                .copied()
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let batch = RowVector::new_with_rows(
            Arc::new(build_schema.clone()),
            vec![Arc::new(key_vec), Arc::new(payload_col)],
            keys.len(),
        )
        .unwrap();
        let table = HashJoinTable::build_with_input_charge(
            vec![batch],
            Arc::new(build_schema),
            &[col("o_orderkey")],
            JoinType::Inner,
            None,
            OperatorMetrics::new_join(),
            1,
            None,
            None,
            &[false],
        )
        .unwrap();
        // Sparse Int64 keys force Storage::DomainU64 { layout: NarrowDomain::SingleInt }.
        assert_eq!(table.single_integer_key_col(), Some((0, DataType::Int64)));
        assert!(!table.unique_single_int_checked());
        Arc::new(table)
    }

    #[test]
    fn q9_shaped_orders_join_skips_uniqueness_scans_in_defer_and_dictionary() {
        // Mirror TPC-H Q9: orders join outputs only Date32 (no Utf8), and GROUP BY uses
        // (nation, o_year) — not o_orderkey. Neither try_defer_unique_join_group_keys nor
        // dictionary::prepare should touch Lookup::unique_integer_type().
        let sparse_keys: Vec<i64> = (0..64).map(|i| (i + 1) * 1_000_000_000_i64).collect();
        let dates = Vector::from_scalars(
            &DataType::Date32,
            &(0..64)
                .map(|i| ScalarValue::Date32(10_000 + i))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let build_schema = Schema::new(vec![
            Field::new("o_orderkey", DataType::Int64, false),
            Field::new("o_orderdate", DataType::Date32, false),
        ]);
        let table = build_sparse_int64_join(build_schema, &sparse_keys, dates);

        let probe_schema = Schema::new(vec![
            Field::new("l_orderkey", DataType::Int64, false),
            Field::new("nation", DataType::Utf8, false),
        ]);
        let join_out_schema = Arc::new(Schema::new(vec![
            Field::new("nation", DataType::Utf8, false),
            Field::new("o_orderdate", DataType::Date32, false),
        ]));
        let mut steps = vec![StreamStep::HashJoinProbe {
            table: Arc::clone(&table),
            probe_keys: vec![col("l_orderkey")],
            residual_filter: None,
            probe_schema,
            output_schema: Arc::clone(&join_out_schema),
            output_projection: Some((vec![1], vec![1])),
            batch_size: 1024,
            name: "HashJoinExec (Inner)".into(),
            right_profile: ExecutionProfileNode {
                kind: Kind::Values,
                rf_meta: Default::default(),
                operator: "ValuesExec".into(),
                metrics: Default::default(),
                children: vec![],
            },
        }];

        let input_plan = PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: join_out_schema.as_ref().clone(),
        };
        let agg_schema = Schema::new(vec![
            Field::new("nation", DataType::Utf8, false),
            Field::new("o_orderdate", DataType::Date32, false),
        ]);
        let req = GroupingRequest {
            plan: None,
            input: &input_plan,
            group_exprs: vec![col("nation"), col("o_orderdate")],
            aggr_exprs: &[],
            mode: HashAggMode::Single,
            schema: &agg_schema,
            default_groups: &[],
            default_key_positions: &[],
            operator: "HashAggExec (Single)".into(),
            needed_output_cols: None,
            positional_input: None,
        };

        assert!(try_defer_unique_join_group_keys(&mut steps, &req, &[], usize::MAX).is_none());
        assert!(
            !table.unique_single_int_checked(),
            "defer_build_keys must not scan DomainU64 uniqueness when join key is not in GROUP BY"
        );

        // Drop our extra Arc ref so dictionary::prepare passes Arc::get_mut and reaches the
        // per-column Utf8 guard.
        let mut steps_for_dict = steps;
        let weak = Arc::downgrade(&table);
        drop(table);
        let catalog = HashMap::new();
        let config = ExecutionConfig::default();
        let ctx = ExecutionContext::local(&config, &catalog);
        let dicts = dictionary::prepare(&mut steps_for_dict, &req, &ctx);
        assert!(dicts.is_empty());
        let strong = weak.upgrade().expect("step holds sole table ref");
        assert!(
            !strong.unique_single_int_checked(),
            "dictionary::prepare must not scan DomainU64 uniqueness when join has no Utf8 outputs"
        );
    }

    #[test]
    fn defer_build_keys_verifies_uniqueness_when_structurally_eligible() {
        let sparse_keys: Vec<i64> = (0..64).map(|i| (i + 1) * 1_000_000_000_i64).collect();
        let names = Vector::from_scalars(
            &DataType::Utf8,
            &(0..64)
                .map(|i| ScalarValue::Utf8(format!("customer_name_{i:04}")))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let build_schema = Schema::new(vec![
            Field::new("o_orderkey", DataType::Int64, false),
            Field::new("c_name", DataType::Utf8, false),
        ]);

        let make_case = |keys: &[i64]| {
            let table = build_sparse_int64_join(build_schema.clone(), keys, names.clone());
            let probe_schema = Schema::new(vec![Field::new("l_orderkey", DataType::Int64, false)]);
            let join_out_schema = Arc::new(Schema::new(vec![
                Field::new("l_orderkey", DataType::Int64, false),
                Field::new("c_name", DataType::Utf8, false),
            ]));
            let mut steps = vec![StreamStep::HashJoinProbe {
                table: Arc::clone(&table),
                probe_keys: vec![col("l_orderkey")],
                residual_filter: None,
                probe_schema,
                output_schema: Arc::clone(&join_out_schema),
                output_projection: Some((vec![0], vec![1])),
                batch_size: 1024,
                name: "HashJoinExec (Inner)".into(),
                right_profile: ExecutionProfileNode {
                    kind: Kind::Values,
                    rf_meta: Default::default(),
                    operator: "ValuesExec".into(),
                    metrics: Default::default(),
                    children: vec![],
                },
            }];
            let input_plan = PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: join_out_schema.as_ref().clone(),
            };
            let agg_schema = join_out_schema.as_ref().clone();
            let req = GroupingRequest {
                plan: None,
                input: &input_plan,
                group_exprs: vec![col("l_orderkey"), col("c_name")],
                aggr_exprs: &[],
                mode: HashAggMode::Single,
                schema: &agg_schema,
                default_groups: &[],
                default_key_positions: &[],
                operator: "HashAggExec (Single)".into(),
                needed_output_cols: None,
                positional_input: None,
            };
            let deferred = try_defer_unique_join_group_keys(&mut steps, &req, &[], usize::MAX);
            (deferred.is_some(), table.unique_single_int_checked())
        };

        // Unique sparse Int64 keys -> verifies uniqueness and defers c_name.
        assert_eq!(make_case(&sparse_keys), (true, true));

        // Duplicate sparse Int64 keys -> verifies uniqueness and safely rejects deferral.
        let mut dup_keys = sparse_keys;
        dup_keys[31] = dup_keys[7];
        assert_eq!(make_case(&dup_keys), (false, true));
    }

    #[test]
    fn bounded_integer_domain_radix_gate_guards_and_spills() {
        use std::any::Any;

        use goose_ir::Expr;
        use goose_vector::IoMorsel;
        use goose_vector::ScanPlanStats;
        use goose_vector::TableSource;

        struct BoundedIntSource {
            inner: goose_vector::MemoryTableSource,
            bounds: Option<(i128, i128)>,
        }

        impl TableSource for BoundedIntSource {
            fn name(&self) -> &str {
                self.inner.name()
            }
            fn schema(&self) -> &Schema {
                self.inner.schema()
            }
            fn estimated_size_bytes(&self) -> Option<u64> {
                self.inner.estimated_size_bytes()
            }
            fn plan_morsels(
                &self,
                projection: Option<&[usize]>,
                filters: &[Expr],
                morsel_size: usize,
            ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_vector::IoError> {
                self.inner.plan_morsels(projection, filters, morsel_size)
            }
            fn read_morsel(
                &self,
                morsel: &IoMorsel,
                batch_size: usize,
            ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
                self.inner.read_morsel(morsel, batch_size)
            }
            fn integer_bounds(&self, column: &str) -> Option<(i128, i128)> {
                (column == "k").then_some(self.bounds).flatten()
            }
            fn as_any(&self) -> &dyn Any {
                self
            }
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let make_source = |bounds: Option<(i128, i128)>, batches: Vec<RowVector>| {
            let src: Arc<dyn TableSource> = Arc::new(BoundedIntSource {
                inner: goose_vector::MemoryTableSource::new("t", schema.as_ref().clone(), batches),
                bounds,
            });
            PipelineSource::Table {
                scan_table: "t".into(),
                scan_pass: None,
                rf_meta: Default::default(),
                source: src,
                morsels: goose_vector::ScanMorsels::Fixed(vec![]),
                output_schema: Arc::clone(&schema),
                metrics: OperatorMetrics::new_arc(),
                name: "ScanExec (t)".into(),
            }
        };

        let agg_exprs = vec![Expr::Aggregate {
            func: goose_ir::AggFunc::Sum,
            args: vec![col("v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
        }];
        let out_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("s", DataType::Int64, true),
        ]));
        let catalog = HashMap::new();
        let config = ExecutionConfig {
            num_drivers: 4,
            ..Default::default()
        };

        let check_uses_radix = |source: &PipelineSource<'_>,
                                steps: &[StreamStep],
                                eff_schema: &Schema,
                                group_exprs: Vec<Expr>,
                                pool: Option<Arc<crate::memory_pool::MemoryPool>>,
                                spill: bool|
         -> bool {
            let mut exec = HashAggExec::new(
                group_exprs,
                &agg_exprs,
                eff_schema,
                HashAggMode::Partial,
                Arc::clone(&out_schema),
                16,
                OperatorMetrics::new_arc(),
            )
            .unwrap()
            .with_memory_pool(pool.as_ref());
            let mut ctx = ExecutionContext::local(&config, &catalog);
            ctx.memory_pool = pool;
            if spill {
                ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(
                    std::env::temp_dir(),
                )));
            }
            let max_groups =
                certified_single_int_group_domain(source, steps, eff_schema, &exec.group_exprs);
            configure_parallel_groups_with_domain(&mut exec, eff_schema, max_groups, &ctx);
            exec.uses_radix()
        };

        // 1. Bare integer key with small certified domain (1..=204_000) skips raw Radix.
        let small_src = make_source(Some((1, 204_000)), vec![]);
        assert_eq!(
            certified_single_int_group_domain(&small_src, &[], &schema, &[col("k")]),
            Some(204_001)
        );
        assert!(
            !check_uses_radix(&small_src, &[], &schema, vec![col("k")], None, false),
            "small certified integer domain should skip raw Radix staging"
        );

        // 2. Cast or expression on group key must NOT trigger the gate.
        let cast_key = Expr::Cast {
            expr: Box::new(col("k")),
            data_type: DataType::Int64,
        };
        assert_eq!(
            certified_single_int_group_domain(
                &small_src,
                &[],
                &schema,
                std::slice::from_ref(&cast_key)
            ),
            None
        );
        assert!(check_uses_radix(
            &small_src,
            &[],
            &schema,
            vec![cast_key],
            None,
            false
        ));
        let add_key = Expr::BinaryExpr {
            left: Box::new(col("k")),
            op: goose_ir::BinaryOp::Add,
            right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
            data_type: DataType::Int64,
        };
        assert_eq!(
            certified_single_int_group_domain(
                &small_src,
                &[],
                &schema,
                std::slice::from_ref(&add_key)
            ),
            None
        );
        assert!(check_uses_radix(
            &small_src,
            &[],
            &schema,
            vec![add_key],
            None,
            false
        ));

        // 3. Widened bounds (e.g. after write/append in a new table snapshot) fall back to Radix.
        let wide_src = make_source(Some((1, 500_000)), vec![]);
        assert_eq!(
            certified_single_int_group_domain(&wide_src, &[], &schema, &[col("k")]),
            Some(500_001)
        );
        assert!(
            check_uses_radix(&wide_src, &[], &schema, vec![col("k")], None, false),
            "widened integer bounds past threshold must keep Radix enabled"
        );

        // 4. Outer join probe-side column preserves domain (+1 NULL already counted), while
        //    build-side column is rejected.
        let build_schema = Schema::new(vec![
            Field::new("o_orderkey", DataType::Int64, false),
            Field::new("bv", DataType::Int64, false),
        ]);
        let build_table = build_sparse_int64_join(
            build_schema,
            &[1, 2],
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(10), ScalarValue::Int64(20)],
            )
            .unwrap(),
        );
        let join_out = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
            Field::new("o_orderkey", DataType::Int64, true),
        ]));
        let join_steps = vec![StreamStep::HashJoinProbe {
            table: build_table,
            probe_keys: vec![col("k")],
            residual_filter: None,
            probe_schema: schema.as_ref().clone(),
            output_schema: Arc::clone(&join_out),
            output_projection: Some((vec![0, 1], vec![0])),
            batch_size: 1024,
            name: "HashJoinExec (Inner)".into(),
            right_profile: ExecutionProfileNode {
                kind: Kind::Values,
                rf_meta: Default::default(),
                operator: "ValuesExec".into(),
                metrics: Default::default(),
                children: vec![],
            },
        }];
        assert_eq!(
            certified_single_int_group_domain(&small_src, &join_steps, &join_out, &[col("k")]),
            Some(204_001)
        );
        assert_eq!(
            certified_single_int_group_domain(
                &small_src,
                &join_steps,
                &join_out,
                &[col("o_orderkey")]
            ),
            None,
            "build-side column must not inherit probe-side TableSource bounds"
        );

        // 5. Tight memory limit keeps Radix + spill enabled and spills cleanly to disk.
        let tight_pool = crate::memory_pool::MemoryPool::new(2 * 1024 * 1024);
        assert!(
            check_uses_radix(
                &small_src,
                &[],
                &schema,
                vec![col("k")],
                Some(Arc::clone(&tight_pool)),
                true,
            ),
            "tight memory pool must retain Radix for spill"
        );
        let mut batches = Vec::new();
        for chunk in 0..8_i64 {
            let ks: Vec<ScalarValue> = (0..4_096_i64)
                .map(|i| ScalarValue::Int64((chunk * 4_096 + i) % 16_384 + 1))
                .collect();
            let vs: Vec<ScalarValue> = (0..4_096_i64).map(|_| ScalarValue::Int64(1)).collect();
            batches.push(
                RowVector::new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Vector::from_scalars(&DataType::Int64, &ks).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int64, &vs).unwrap()),
                    ],
                )
                .unwrap(),
            );
        }
        let bounded_table: Arc<dyn TableSource> = Arc::new(BoundedIntSource {
            inner: goose_vector::MemoryTableSource::new("t", schema.as_ref().clone(), batches),
            bounds: Some((1, 16_384)),
        });
        let mut spill_catalog = HashMap::new();
        spill_catalog.insert("t".to_string(), bounded_table);
        let scan = PhysicalPlan::Scan {
            spec: goose_ir::TableScanSpec::new("t", schema.as_ref().clone()),
        };
        let agg_plan = PhysicalPlan::HashAgg {
            input: Box::new(scan),
            group_exprs: vec![col("k")],
            aggr_exprs: agg_exprs.clone(),
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: out_schema.as_ref().clone(),
        };
        let spill_dir =
            std::env::temp_dir().join(format!("goose_bounded_domain_spill_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&spill_dir);
        let spill_cfg = ExecutionConfig {
            num_drivers: 4,
            memory_limit_bytes: Some(512 * 1024),
            ..Default::default()
        };
        let mut spill_ctx = ExecutionContext::local(&spill_cfg, &spill_catalog);
        spill_ctx.memory_pool = Some(crate::memory_pool::MemoryPool::new(512 * 1024));
        spill_ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(&spill_dir)));
        let (out_batches, profile) = crate::execute_physical_plan(&agg_plan, &spill_ctx).unwrap();
        let total_rows: usize = out_batches.iter().map(RowVector::active_rows).sum();
        assert_eq!(total_rows, 16_384);
        assert!(
            profile.root.as_ref().unwrap().metrics.spilled_bytes > 0,
            "tight memory budget should still spill bounded-domain HashAgg to disk"
        );
        let _ = std::fs::remove_dir_all(&spill_dir);
    }

    #[test]
    fn streaming_child_agg_guards_order_sensitive_aggs_and_handles_spill() {
        use goose_ir::AggFunc;
        use goose_ir::Expr;
        use goose_vector::TableSource;

        // 1. Guard: only order-independent, non-DISTINCT mergeable aggregates are admitted.
        let make_agg = |func: AggFunc, distinct: bool, ordered: bool| Expr::Aggregate {
            func,
            args: vec![col("v")],
            distinct,
            filter: None,
            order_by: if ordered {
                vec![SortExpr {
                    expr: col("k"),
                    asc: true,
                    nulls_first: false,
                }]
            } else {
                vec![]
            },
            data_type: DataType::Int64,
        };
        assert!(expr_is_order_independent_mergeable_agg(&make_agg(
            AggFunc::Sum,
            false,
            false
        )));
        assert!(expr_is_order_independent_mergeable_agg(&make_agg(
            AggFunc::Count,
            false,
            false
        )));
        assert!(expr_is_order_independent_mergeable_agg(&make_agg(
            AggFunc::Avg,
            false,
            false
        )));
        assert!(!expr_is_order_independent_mergeable_agg(&make_agg(
            AggFunc::Sum,
            true,
            false
        )));
        assert!(!expr_is_order_independent_mergeable_agg(&make_agg(
            AggFunc::StringAgg,
            false,
            true
        )));
        assert!(!expr_is_order_independent_mergeable_agg(&make_agg(
            AggFunc::ArrayAgg,
            false,
            false
        )));
        assert!(!expr_is_order_independent_mergeable_agg(&make_agg(
            AggFunc::AnyValue,
            false,
            false
        )));
        assert!(!expr_is_order_independent_mergeable_agg(&make_agg(
            AggFunc::ArgMax,
            false,
            false
        )));

        // 2. End-to-end Distinct -> HashAgg(Single): unbounded parallel + tight-memory spill must
        //    match exact oracle (256 distinct (g, k, v) pairs per group across 64 groups, with
        //    duplicate rows dropped by Distinct).
        let schema = Arc::new(Schema::new(vec![
            Field::new("g", DataType::Int64, false),
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let mut batches = Vec::new();
        for rep in 0..2_i64 {
            for chunk in 0..4_i64 {
                let mut gs = Vec::with_capacity(4_096);
                let mut ks = Vec::with_capacity(4_096);
                let mut vs = Vec::with_capacity(4_096);
                for i in 0..4_096_i64 {
                    let row = chunk * 4_096 + i;
                    let g = row % 64;
                    let k = row / 64; // 0..256 per group; rep=0 and rep=1 produce exact duplicates
                    let v = (k + 1) * 3;
                    gs.push(ScalarValue::Int64(g));
                    ks.push(ScalarValue::Int64(k + if rep == 2 { 10_000 } else { 0 }));
                    vs.push(ScalarValue::Int64(v));
                }
                batches.push(
                    RowVector::new(
                        Arc::clone(&schema),
                        vec![
                            Arc::new(Vector::from_scalars(&DataType::Int64, &gs).unwrap()),
                            Arc::new(Vector::from_scalars(&DataType::Int64, &ks).unwrap()),
                            Arc::new(Vector::from_scalars(&DataType::Int64, &vs).unwrap()),
                        ],
                    )
                    .unwrap(),
                );
            }
        }
        let table: Arc<dyn TableSource> = Arc::new(goose_vector::MemoryTableSource::new(
            "t",
            schema.as_ref().clone(),
            batches,
        ));
        let mut catalog = HashMap::new();
        catalog.insert("t".to_string(), table);

        let scan = PhysicalPlan::Scan {
            spec: goose_ir::TableScanSpec::new("t", schema.as_ref().clone()),
        };
        let distinct = PhysicalPlan::Distinct {
            input: Box::new(scan),
            partial: false,
        };
        let parent_schema = Schema::new(vec![
            Field::new("g", DataType::Int64, false),
            Field::new("s", DataType::Int64, true),
        ]);
        let plan = PhysicalPlan::HashAgg {
            input: Box::new(distinct),
            group_exprs: vec![col("g")],
            aggr_exprs: vec![Expr::Aggregate {
                func: AggFunc::Sum,
                args: vec![col("v")],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
            }],
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: parent_schema.clone(),
        };

        // Expected sum per group g: sum_{k=0..256} (k + 1) * 3 = 3 * 256 * 257 / 2 = 98_688.
        let expected_sum: i64 = 3 * 256 * 257 / 2;
        let check_results = |batches: &[RowVector]| {
            let mut got = HashMap::new();
            for b in batches {
                for row in 0..b.active_rows() {
                    let g = match b.columns[0].get_scalar(row) {
                        ScalarValue::Int64(v) => v,
                        other => panic!("unexpected group scalar {other:?}"),
                    };
                    let s = match b.columns[1].get_scalar(row) {
                        ScalarValue::Int64(v) => v,
                        other => panic!("unexpected sum scalar {other:?}"),
                    };
                    assert!(got.insert(g, s).is_none(), "duplicate group {g}");
                }
            }
            assert_eq!(got.len(), 64);
            for g in 0..64_i64 {
                assert_eq!(got.get(&g), Some(&expected_sum), "wrong sum for group {g}");
            }
        };

        // 2a. Unbounded multi-driver streaming execution.
        let cfg = ExecutionConfig {
            num_drivers: 4,
            ..Default::default()
        };
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let (out_unbounded, prof_unbounded) = crate::execute_physical_plan(&plan, &ctx).unwrap();
        check_results(&out_unbounded);
        let root_unbounded = prof_unbounded.root.as_ref().unwrap();
        assert_eq!(root_unbounded.children.len(), 1);
        assert!(
            matches!(root_unbounded.children[0].kind, Kind::Distinct { .. }),
            "child profile should preserve Distinct node"
        );

        // 2b. Tight-memory spill path: forces AggSpillCoordinator::finalize(..., Some(&consume)).
        let spill_dir = std::env::temp_dir().join(format!(
            "goose_stream_child_agg_spill_{}",
            std::process::id()
        ));
        let _ = std::fs::create_dir_all(&spill_dir);
        let spill_cfg = ExecutionConfig {
            num_drivers: 4,
            memory_limit_bytes: Some(512 * 1024),
            ..Default::default()
        };
        let mut spill_ctx = ExecutionContext::local(&spill_cfg, &catalog);
        spill_ctx.memory_pool = Some(crate::memory_pool::MemoryPool::new(512 * 1024));
        spill_ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(&spill_dir)));
        let (out_spilled, prof_spilled) = crate::execute_physical_plan(&plan, &spill_ctx).unwrap();
        check_results(&out_spilled);
        let child_spilled = prof_spilled.root.as_ref().unwrap().children[0]
            .metrics
            .spilled_bytes;
        assert!(
            child_spilled > 0,
            "tight memory budget should spill child Distinct through AggSpillCoordinator::finalize(..., Some(&consume))"
        );
        let _ = std::fs::remove_dir_all(&spill_dir);

        // 3. Empty Distinct child under global scalar COUNT(*) must still emit 1 identity row [0].
        let empty_table: Arc<dyn TableSource> = Arc::new(goose_vector::MemoryTableSource::new(
            "empty_t",
            schema.as_ref().clone(),
            vec![],
        ));
        let mut empty_catalog = HashMap::new();
        empty_catalog.insert("empty_t".to_string(), empty_table);
        let empty_plan = PhysicalPlan::HashAgg {
            input: Box::new(PhysicalPlan::Distinct {
                input: Box::new(PhysicalPlan::Scan {
                    spec: goose_ir::TableScanSpec::new("empty_t", schema.as_ref().clone()),
                }),
                partial: false,
            }),
            group_exprs: vec![],
            aggr_exprs: vec![Expr::Aggregate {
                func: AggFunc::Count,
                args: vec![],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
            }],
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(vec![Field::new("cnt", DataType::Int64, false)]),
        };
        let empty_ctx = ExecutionContext::local(&cfg, &empty_catalog);
        let (empty_out, _) = crate::execute_physical_plan(&empty_plan, &empty_ctx).unwrap();
        let total_rows: usize = empty_out.iter().map(RowVector::active_rows).sum();
        assert_eq!(total_rows, 1);
        assert_eq!(empty_out[0].columns[0].get_scalar(0), ScalarValue::Int64(0));
    }
}
