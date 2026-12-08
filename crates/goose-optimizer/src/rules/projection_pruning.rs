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

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::col_ref;
use goose_ir::properties::LogicalProperties;
use goose_ir::ColumnKey;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;

use crate::OptimizerRule;

/// Top-down column pruning: tracks required column keys (`ColumnId` when bound) from root to
/// leaves, pruning unused `Project` outputs and populating `TableScan.projection`.
pub struct ProjectionPruning;

impl OptimizerRule for ProjectionPruning {
    fn name(&self) -> &'static str {
        "ProjectionPruning"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        prune_output(plan, false)
    }
}

/// Install narrow exchange payloads after join reordering reaches its fixed point.
/// Reordering can otherwise expand and rebuild the very same projection on each pass.
pub(crate) struct FinalProjectionPruning;

impl OptimizerRule for FinalProjectionPruning {
    fn name(&self) -> &'static str {
        "FinalProjectionPruning"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        prune_output(plan, true)
    }
}

fn prune_output(plan: LogicalPlan, join_payloads: bool) -> Result<(LogicalPlan, bool), IrError> {
    let required = plan.schema_ref().fields.iter().map(|f| f.key()).collect();
    prune_node(plan, &required, join_payloads)
}

fn prune_node(
    plan: LogicalPlan,
    required: &HashSet<ColumnKey>,
    join_payloads: bool,
) -> Result<(LogicalPlan, bool), IrError> {
    let mut uses = HashMap::new();
    if super::cte::contains_cte(&plan) {
        // Read-only walk records consumer requirements across all shared CTE references
        // without cloning or rebuilding the plan tree.
        collect_cte_uses(&plan, required, &mut uses)?;
    }
    let state = PruneState {
        join_payloads,
        uses,
        schemas: HashMap::new(),
        facts: HashMap::new(),
    };
    prune(plan, required, &state)
}

type Columns = HashMap<u64, HashSet<ColumnKey>>;

#[derive(Clone)]
struct PruneState {
    join_payloads: bool,
    uses: Columns,
    schemas: HashMap<u64, Schema>,
    facts: HashMap<u64, LogicalProperties>,
}

fn window_keep_flags(
    window_exprs: &[goose_ir::WindowExpr],
    partition_limit: Option<usize>,
    schema: &Schema,
    required: &HashSet<ColumnKey>,
) -> Vec<bool> {
    let base_len = schema.len().saturating_sub(window_exprs.len());
    let win_required = |idx: usize, w: &goose_ir::WindowExpr| {
        window_may_fail(w, schema)
            || schema
                .fields
                .get(base_len + idx)
                .map(|f| required.contains(&f.key()))
                .unwrap_or_else(|| required.contains(&ColumnKey::Name(w.output_name.clone())))
    };
    let selected = window_exprs
        .iter()
        .enumerate()
        .filter(|(idx, w)| win_required(*idx, w))
        .map(|(_, w)| w);
    let retain_all = partition_limit.is_some()
        && goose_ir::WindowExpr::prefix_function(window_exprs)
            != goose_ir::WindowExpr::prefix_function(selected);
    if retain_all {
        vec![true; window_exprs.len()]
    } else {
        window_exprs
            .iter()
            .enumerate()
            .map(|(idx, w)| win_required(idx, w))
            .collect()
    }
}

/// An unused output that can raise an error still decides whether the query fails,
/// so pruning keeps it.
fn may_fail(expr: &Expr, input: &Schema) -> bool {
    !goose_function::expr_is_infallible(expr, Some(input))
}

/// Whether pruning keeps a projection output. Shared CTE consumers and the
/// rewrite itself must agree, or a kept output would read a pruned column.
fn keeps_projection(
    expr: &Expr,
    field: &goose_ir::Field,
    required: &HashSet<ColumnKey>,
    input: &Schema,
) -> bool {
    required.contains(&field.key()) || may_fail(expr, input)
}

/// Whether pruning keeps an aggregate output; see [`keeps_projection`].
fn keeps_aggregate(
    agg: &Expr,
    field: &goose_ir::Field,
    required: &HashSet<ColumnKey>,
    input: &Schema,
) -> bool {
    required.contains(&field.key()) || aggregate_inputs_may_fail(agg, input)
}

/// Whether an unused aggregate reads an input expression that can fail. The
/// interpreter evaluates those inputs for every row the aggregate consumes.
fn aggregate_inputs_may_fail(agg: &Expr, input: &Schema) -> bool {
    match super::bindings::unalias(agg) {
        Expr::Aggregate {
            args,
            filter,
            order_by,
            ..
        } => args
            .iter()
            .chain(filter.as_deref())
            .chain(order_by.iter().map(|key| &key.expr))
            .any(|e| may_fail(e, input)),
        other => may_fail(other, input),
    }
}

/// Whether an unused window function reads an input expression that can fail.
fn window_may_fail(w: &goose_ir::WindowExpr, schema: &Schema) -> bool {
    w.expressions().any(|e| may_fail(e, schema))
}

fn required_for<'a>(
    input: &LogicalPlan,
    mut keys: HashSet<ColumnKey>,
    expressions: impl IntoIterator<Item = &'a Expr>,
) -> HashSet<ColumnKey> {
    let schema = input.schema_ref();
    for expr in expressions {
        expr.referenced_keys_in(&schema, &mut keys);
    }
    keys
}

fn narrow_union_indices(
    inputs: &[LogicalPlan],
    all: bool,
    schema: &Schema,
    required: &HashSet<ColumnKey>,
) -> Option<Vec<usize>> {
    if !all {
        return None;
    }
    let keep = schema.required_indices(required);
    let valid = !keep.is_empty()
        && keep.len() < schema.len()
        && inputs.iter().all(|p| {
            let s = p.schema_ref();
            s.len() == schema.len()
                && keep
                    .iter()
                    .all(|&i| s.index_of_key(&s.fields[i].key()) == Some(i))
        });
    valid.then_some(keep)
}

fn sink_required_keys(in_schema: &Schema, spec: &goose_ir::SinkSpec) -> HashSet<ColumnKey> {
    let mut child_req: HashSet<ColumnKey> = in_schema.fields.iter().map(|f| f.key()).collect();
    for part_col in &spec.partition_by {
        if let Some(f) = in_schema.field_by_name(part_col) {
            child_req.insert(f.key());
        } else {
            child_req.insert(ColumnKey::Name(part_col.clone()));
        }
    }
    child_req
}

fn validate_expand_width(projections: &[Vec<Expr>], schema: &Schema) -> Result<(), IrError> {
    if projections.iter().any(|set| set.len() != schema.len()) {
        return Err(IrError::invalid_plan("Invalid Expand projection width"));
    }
    Ok(())
}

/// Input requirements for operators whose own schema and expressions need no rewrite.
fn passthrough_input<'a>(
    plan: &'a LogicalPlan,
    required: &HashSet<ColumnKey>,
) -> Option<(&'a LogicalPlan, HashSet<ColumnKey>)> {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            Some((input, required_for(input, required.clone(), [predicate])))
        }
        LogicalPlan::Unnest {
            input,
            exprs,
            outer_on,
            ..
        } => Some((
            input,
            required_for(input, required.clone(), exprs.iter().chain(outer_on)),
        )),
        LogicalPlan::Sort { input, exprs } | LogicalPlan::TopN { input, exprs, .. } => Some((
            input,
            required_for(input, required.clone(), exprs.iter().map(|e| &e.expr)),
        )),
        LogicalPlan::Limit { input, .. } => Some((input, required.clone())),
        LogicalPlan::Distinct { input } => Some((
            input,
            input.schema_ref().fields.iter().map(|f| f.key()).collect(),
        )),
        LogicalPlan::Sink { input, spec } => {
            Some((input, sink_required_keys(&input.schema_ref(), spec)))
        }
        _ => None,
    }
}

fn collect_cte_uses(
    plan: &LogicalPlan,
    required: &HashSet<ColumnKey>,
    found: &mut Columns,
) -> Result<(), IrError> {
    if let Some((input, keys)) = passthrough_input(plan, required) {
        return collect_cte_uses(input, &keys, found);
    }
    let mut collect = |input: &LogicalPlan, required| collect_cte_uses(input, &required, found);
    match plan {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let input_schema = input.schema_ref();
            let kept = exprs
                .iter()
                .zip(&schema.fields)
                .filter(|(expr, field)| keeps_projection(expr, field, required, &input_schema))
                .map(|(expr, _)| expr);
            collect(input, required_for(input, HashSet::new(), kept))
        }
        LogicalPlan::Expand {
            input,
            projections,
            schema,
        } => {
            let keep = schema.required_indices(required);
            validate_expand_width(projections, schema)?;
            let exprs = projections
                .iter()
                .flat_map(|set| keep.iter().map(move |&i| &set[i]));
            collect(input, required_for(input, HashSet::new(), exprs))
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            schema,
        } => {
            let flags = window_keep_flags(window_exprs, *partition_limit, schema, required);
            let exprs = window_exprs
                .iter()
                .zip(flags)
                .filter(|(_, keep)| *keep)
                .flat_map(|(w, _)| w.expressions());
            collect(input, required_for(input, required.clone(), exprs))
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            schema,
            ..
        } => {
            let input_schema = input.schema_ref();
            let kept = aggr_exprs
                .iter()
                .zip(schema.fields.iter().skip(group_exprs.len()))
                .filter(|(agg, f)| keeps_aggregate(agg, f, required, &input_schema))
                .map(|(e, _)| e);
            collect(
                input,
                required_for(input, HashSet::new(), group_exprs.iter().chain(kept)),
            )
        }
        LogicalPlan::AsofJoin {
            left,
            right,
            on,
            left_time,
            right_time,
            ..
        } => {
            let (left_req, right_req) = JoinType::Inner.input_columns(
                (&left.schema_ref(), &right.schema_ref()),
                on,
                None,
                Some((left_time, right_time)),
                required,
            );
            collect_cte_uses(left, &left_req, found)?;
            collect_cte_uses(right, &right_req, found)
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            filter,
            ..
        } => {
            let (left_req, right_req) = join_type.input_columns(
                (&left.schema_ref(), &right.schema_ref()),
                on,
                filter.as_ref(),
                None,
                required,
            );
            collect_cte_uses(left, &left_req, found)?;
            collect_cte_uses(right, &right_req, found)
        }
        LogicalPlan::SubqueryAlias { input, .. } => collect_cte_uses(input, required, found),
        LogicalPlan::CteRef { id, .. } => {
            found
                .entry(*id)
                .or_default()
                .extend(required.iter().cloned());
            Ok(())
        }
        LogicalPlan::WithCtes { ctes, body } => {
            collect_cte_uses(body, required, found)?;
            for cte in ctes.iter().rev() {
                let wanted = found.get(&cte.id).cloned().unwrap_or_else(|| {
                    cte.plan
                        .schema_ref()
                        .fields
                        .iter()
                        .map(|f| f.key())
                        .collect()
                });
                collect_cte_uses(&cte.plan, &wanted, found)?;
            }
            Ok(())
        }
        LogicalPlan::SetOperation { inputs, .. } => {
            for branch in inputs {
                let all_cols: HashSet<ColumnKey> =
                    branch.schema_ref().fields.iter().map(|f| f.key()).collect();
                collect_cte_uses(branch, &all_cols, found)?;
            }
            Ok(())
        }
        LogicalPlan::Union {
            inputs,
            all,
            schema,
        } => {
            let keep = narrow_union_indices(inputs, *all, schema, required);
            for branch in inputs {
                let s = branch.schema_ref();
                let req: HashSet<ColumnKey> = match &keep {
                    Some(indices) => indices.iter().map(|&i| s.fields[i].key()).collect(),
                    None => s.fields.iter().map(|f| f.key()).collect(),
                };
                collect_cte_uses(branch, &req, found)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Join keys and pushed scan predicates need input columns that need not travel to
/// the next join. Expose its actual payload width to the distribution cost model.
fn prune_join_input(
    plan: LogicalPlan,
    required: &HashSet<ColumnKey>,
    uses: &PruneState,
) -> Result<(LogicalPlan, bool), IrError> {
    let (plan, changed) = prune(plan, required, uses)?;
    if uses.join_payloads && matches!(plan, LogicalPlan::Join { .. } | LogicalPlan::TableScan(_)) {
        let schema = plan.schema();
        let width = schema.len();
        let fields: Vec<_> = schema
            .fields
            .into_iter()
            .filter(|f| required.contains(&f.key()))
            .collect();
        if !fields.is_empty() && fields.len() < width {
            let exprs = fields.iter().map(col_ref).collect();
            return Ok((
                LogicalPlan::Project {
                    input: Box::new(plan),
                    exprs,
                    schema: Schema::new(fields),
                },
                true,
            ));
        }
    }
    Ok((plan, changed))
}

#[stacksafe::stacksafe]
fn prune(
    mut plan: LogicalPlan,
    required: &HashSet<ColumnKey>,
    uses: &PruneState,
) -> Result<(LogicalPlan, bool), IrError> {
    if let Some((_, keys)) = passthrough_input(&plan, required) {
        let result = goose_ir::map_plan_children(plan, |p| {
            let (data, transformed) = prune(p, &keys, uses)?;
            Ok(goose_ir::Transformed { data, transformed })
        })?;
        return Ok((result.data, result.transformed));
    }
    match &mut plan {
        LogicalPlan::TableScan(spec) => {
            let mut needed = required.clone();
            for predicate in &spec.filters {
                predicate.referenced_keys_in(&spec.schema, &mut needed);
            }
            let indices = spec.schema.required_indices(&needed);

            // Only update if strict subset of full schema (or already projected differently)
            let new_proj = if indices.len() == spec.schema.len() {
                None
            } else {
                Some(indices)
            };
            let changed = spec.projection != new_proj;
            spec.projection = new_proj;
            Ok((plan, changed))
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let mut kept_exprs = Vec::new();
            let mut kept_fields = Vec::new();
            let mut dropped = false;
            let input_schema = input.schema_ref();
            for (expr, field) in exprs.iter().zip(schema.fields.iter()) {
                if keeps_projection(expr, field, required, &input_schema) {
                    kept_exprs.push(expr.clone());
                    kept_fields.push(field.clone());
                } else {
                    dropped = true;
                }
            }
            // A constant carries cardinality without keeping payloads alive under COUNT(*).
            let (final_exprs, final_schema, proj_changed) =
                if kept_exprs.is_empty() && !exprs.is_empty() {
                    let constant = vec![goose_ir::lit(true).alias("__const")];
                    let fields = Schema::new(vec![goose_ir::Field::new(
                        "__const",
                        goose_ir::DataType::Boolean,
                        false,
                    )]);
                    let changed = constant != *exprs || fields != *schema;
                    (constant, fields, changed)
                } else {
                    (kept_exprs, Schema::new(kept_fields), dropped)
                };

            let child_req = required_for(input, HashSet::new(), &final_exprs);
            let (new_input, child_changed) = prune(input.take(), &child_req, uses)?;
            **input = new_input;
            *exprs = final_exprs;
            *schema = final_schema;
            Ok((plan, proj_changed || child_changed))
        }
        LogicalPlan::Expand {
            input,
            projections,
            schema,
        } => {
            let indices = schema.required_indices(required);
            let schema_changed = indices.len() != schema.len();
            validate_expand_width(projections, schema)?;
            for set in projections.iter_mut() {
                let mut fields = std::mem::take(set);
                *set = indices.iter().map(|&i| fields[i].take()).collect();
            }
            let child_req = required_for(input, HashSet::new(), projections.iter().flatten());
            let (new_input, changed) = prune(input.take(), &child_req, uses)?;
            **input = new_input;
            *schema = schema.project(&indices)?;
            Ok((plan, schema_changed || changed))
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            schema: old_schema,
        } => {
            let before = window_exprs.len();
            let base_len = old_schema.len().saturating_sub(window_exprs.len());
            let old_win_ids: Vec<Option<goose_ir::ColumnId>> = (0..window_exprs.len())
                .map(|idx| old_schema.fields.get(base_len + idx).and_then(|f| f.id))
                .collect();
            let keep_flags =
                window_keep_flags(window_exprs, *partition_limit, old_schema, required);
            let mut kept_windows = Vec::with_capacity(window_exprs.len());
            let mut kept_win_ids = Vec::with_capacity(window_exprs.len());
            for ((w, id), keep) in std::mem::take(window_exprs)
                .into_iter()
                .zip(old_win_ids)
                .zip(keep_flags)
            {
                if keep {
                    kept_windows.push(w);
                    kept_win_ids.push(id);
                }
            }
            let child_req = required_for(
                input,
                required.clone(),
                kept_windows.iter().flat_map(|w| w.expressions()),
            );
            let (new_input, child_changed) = prune(input.take(), &child_req, uses)?;
            if kept_windows.is_empty() {
                return Ok((new_input, true));
            }
            let mut new_schema = new_input.schema();
            let fields = kept_windows
                .iter()
                .zip(kept_win_ids)
                .map(|(w, id)| Ok(w.field(&new_schema)?.with_id_opt(id)))
                .collect::<Result<Vec<_>, IrError>>()?;
            new_schema.fields.extend(fields);
            let changed =
                child_changed || before != kept_windows.len() || new_schema != *old_schema;
            **input = new_input;
            *window_exprs = kept_windows;
            *old_schema = new_schema;
            Ok((plan, changed))
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            schema,
            ..
        } => {
            if schema.len() != group_exprs.len() + aggr_exprs.len() {
                return Err(IrError::invalid_plan(
                    "Aggregate schema width differs from its expressions",
                ));
            }
            let original = aggr_exprs.len();
            let carrier_already =
                aggr_exprs.as_slice() == [goose_ir::count_star()] && group_exprs.is_empty();
            let fields = schema.fields.split_off(group_exprs.len());
            let mut kept = Vec::new();
            let input_schema = input.schema_ref();
            for (agg, f) in std::mem::take(aggr_exprs).into_iter().zip(fields) {
                if keeps_aggregate(&agg, &f, required, &input_schema) {
                    kept.push(agg);
                    schema.fields.push(f);
                }
            }
            let mut changed = kept.len() != original;
            if group_exprs.is_empty() && kept.is_empty() {
                // Keep a well-typed, one-row carrier even on empty input.
                let count = goose_ir::count_star();
                let f = count.to_field(&input.schema_ref())?;
                changed = !carrier_already;
                schema.fields.push(f);
                kept.push(count);
            }
            *aggr_exprs = kept;
            let child_req = required_for(
                input,
                HashSet::new(),
                group_exprs.iter().chain(aggr_exprs.iter()),
            );
            let (new_input, input_changed) = prune(input.take(), &child_req, uses)?;
            **input = new_input;
            Ok((plan, changed || input_changed))
        }
        LogicalPlan::AsofJoin {
            left,
            right,
            join_type,
            on,
            left_time,
            right_time,
            schema,
            ..
        } => {
            let (left_req, right_req) = JoinType::Inner.input_columns(
                (&left.schema_ref(), &right.schema_ref()),
                on,
                None,
                Some((left_time, right_time)),
                required,
            );
            let (new_left, lc) = prune(left.take(), &left_req, uses)?;
            let (new_right, rc) = prune(right.take(), &right_req, uses)?;
            let new_schema = Schema::new(JoinType::from(*join_type).output_columns(
                new_left.schema().fields,
                new_right.schema().fields,
                |f| f.nullable = true,
            ));
            let schema_changed = new_schema != *schema;
            **left = new_left;
            **right = new_right;
            *schema = new_schema;
            Ok((plan, lc || rc || schema_changed))
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            filter,
            schema,
        } => {
            let (left_req, right_req) = join_type.input_columns(
                (&left.schema_ref(), &right.schema_ref()),
                on,
                filter.as_ref(),
                None,
                required,
            );

            let (new_left, lc) = prune_join_input(left.take(), &left_req, uses)?;
            let (new_right, rc) = prune_join_input(right.take(), &right_req, uses)?;
            let ls = new_left.schema();
            let rs = new_right.schema();
            if *join_type == JoinType::Left
                && required
                    .iter()
                    .all(|k| ls.index_of_key(k).is_some() && rs.index_of_key(k).is_none())
                && filter.as_ref().is_none_or(goose_ir::Expr::is_infallible)
            {
                let keys = on
                    .iter()
                    .map(|(l, r)| {
                        if !l.is_infallible() || l.data_type(&ls).ok()? != r.data_type(&rs).ok()? {
                            return None;
                        }
                        super::bindings::slot(r, &rs)
                    })
                    .collect::<Option<Vec<_>>>();
                if keys.is_some_and(|k| {
                    let facts = LogicalProperties::in_scope(&new_right, &uses.facts);
                    facts.infallible && facts.unique_on(&k)
                }) {
                    // Required solely for the former join, the left keys may now be pruned.
                    return Ok((prune(new_left, required, uses)?.0, true));
                }
            }
            let mut fields = join_type.output_columns(ls.fields, rs.fields, |f| f.nullable = true);
            if join_type.appends_subquery_value() {
                fields.push(
                    schema
                        .fields
                        .last()
                        .ok_or_else(|| IrError::invalid_plan("Missing subquery join field"))?
                        .clone(),
                );
            }
            let new_schema = Schema::new(fields);
            let schema_changed = new_schema != *schema;
            **left = new_left;
            **right = new_right;
            *schema = new_schema;
            Ok((plan, lc || rc || schema_changed))
        }
        LogicalPlan::CteRef { id, schema } => {
            if let Some(pruned_schema) = uses.schemas.get(id) {
                if *pruned_schema != *schema {
                    *schema = pruned_schema.clone();
                    return Ok((plan, true));
                }
            }
            Ok((plan, false))
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let mut local = uses.clone();
            let mut changed = false;
            for cte in ctes.iter_mut() {
                local.facts.remove(&cte.id);
                local.schemas.remove(&cte.id);
                let all: HashSet<ColumnKey> = cte
                    .plan
                    .schema_ref()
                    .fields
                    .iter()
                    .map(|f| f.key())
                    .collect();
                let wanted = local.uses.get(&cte.id).unwrap_or(&all).clone();
                let (mut child, child_changed) = prune(cte.plan.take(), &wanted, &local)?;
                changed |= child_changed;
                let schema = child.schema();
                let fields: Vec<_> = schema
                    .fields
                    .iter()
                    .filter(|f| wanted.contains(&f.key()))
                    .cloned()
                    .collect();
                if !fields.is_empty()
                    && fields.len() < schema.len()
                    && fields
                        .iter()
                        .all(|f| schema.fields.iter().filter(|x| x.key() == f.key()).count() == 1)
                {
                    child = LogicalPlan::Project {
                        input: Box::new(child),
                        exprs: fields.iter().map(col_ref).collect(),
                        schema: Schema::new(fields),
                    };
                    changed = true;
                }
                local
                    .facts
                    .insert(cte.id, LogicalProperties::in_scope(&child, &local.facts));
                local.schemas.insert(cte.id, child.schema());
                cte.plan = child;
            }
            let (new_body, body_changed) = prune(body.take(), required, &local)?;
            changed |= body_changed;
            **body = new_body;
            Ok((plan, changed))
        }
        LogicalPlan::SubqueryAlias {
            input,
            schema,
            alias,
        } => {
            let (new_input, changed) = prune(input.take(), required, uses)?;
            let new_schema = new_input.schema().with_qualifier(alias.as_str());
            let sch_changed = new_schema != *schema;
            **input = new_input;
            *schema = new_schema;
            Ok((plan, changed || sch_changed))
        }
        LogicalPlan::SetOperation { inputs, .. } => {
            let (new_inputs, any_changed) = prune_set_inputs(std::mem::take(inputs), uses)?;
            *inputs = new_inputs;
            Ok((plan, any_changed))
        }
        LogicalPlan::Union {
            inputs,
            all,
            schema,
        } => {
            if let Some(keep) = narrow_union_indices(inputs, *all, schema, required) {
                let mut branches = Vec::new();
                for branch in std::mem::take(inputs) {
                    let fields = branch.schema().project(&keep)?;
                    let projected = LogicalPlan::Project {
                        input: Box::new(branch),
                        exprs: fields.fields.iter().map(col_ref).collect(),
                        schema: fields.clone(),
                    };
                    let wanted = fields.fields.iter().map(|f| f.key()).collect();
                    branches.push(prune(projected, &wanted, uses)?.0);
                }
                *inputs = branches;
                *schema = schema.project(&keep)?;
                return Ok((plan, true));
            }
            let (new_inputs, any_changed) = prune_set_inputs(std::mem::take(inputs), uses)?;
            *inputs = new_inputs;
            Ok((plan, any_changed))
        }
        _ => Ok((plan, false)),
    }
}

// Set inputs are combined by position. Each branch may have different field names.
fn prune_set_inputs(
    inputs: Vec<LogicalPlan>,
    uses: &PruneState,
) -> Result<(Vec<LogicalPlan>, bool), IrError> {
    let mut changed = false;
    let mut children = Vec::with_capacity(inputs.len());
    for input in inputs {
        let required = input.schema_ref().fields.iter().map(|f| f.key()).collect();
        let (child, pruned) = prune(input, &required, uses)?;
        changed |= pruned;
        children.push(child);
    }
    Ok((children, changed))
}

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::TableScanSpec;

    use super::*;

    #[test]
    fn row_count_projection_is_stable_and_drops_the_scan_payload() {
        let schema = Schema::new(vec![Field::new("payload", DataType::Utf8, true)]);
        let project = LogicalPlan::Project {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t",
                schema.clone(),
            ))),
            exprs: vec![col("payload")],
            schema,
        };
        let (pruned, changed) = prune_node(project, &HashSet::new(), false).unwrap();
        assert!(changed);
        let (pruned, changed) = prune_node(pruned, &HashSet::new(), false).unwrap();
        assert!(!changed);
        let LogicalPlan::Project { input, exprs, .. } = &pruned else {
            panic!()
        };
        assert_eq!(*exprs, vec![goose_ir::lit(true).alias("__const")]);
        let LogicalPlan::TableScan(scan) = input.as_ref() else {
            panic!()
        };
        assert_eq!(scan.projection, Some(vec![]));
    }
}
