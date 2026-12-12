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

//! Track passthrough columns by position. A join still checks every key and residual.
//! Stop at operators that change row membership independently of the key.
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) use goose_ir::properties::direct_slot as column_index;
use goose_ir::properties::sum_bound;
use goose_ir::properties::NumericBound;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_vector::RuntimeFilter;
use goose_vector::TableSource;

use super::cardinality::estimated_filter_rows;
use super::cardinality::plan_base_rows;
use super::cardinality::plan_has_filter_or_reduction;
use super::properties::filter_origin;
use super::properties::join_exprs_are_infallible;
use super::properties::join_input_slots;
use super::properties::LineageUse;
use super::properties::ProbeScope;
use super::PhysicalPlan;
use crate::operators::hash_agg::HashAggMode;

/// Recognized `Filter(NOT(marker), HashJoin(LeftMarkIn))` shape whose mark can be
/// fused into a probe-side membership selection.
pub(crate) struct FusedNotInPlan<'a> {
    pub(crate) plan: &'a PhysicalPlan,
    pub(crate) left: &'a PhysicalPlan,
    pub(crate) right: &'a PhysicalPlan,
    pub(crate) probe: usize,
    pub(crate) member: usize,
    pub(crate) schema: &'a Schema,
}

impl<'a> FusedNotInPlan<'a> {
    pub(crate) fn match_plan(plan: &'a PhysicalPlan) -> Option<Self> {
        let PhysicalPlan::Filter {
            input,
            predicate:
                Expr::UnaryExpr {
                    op: UnaryOp::Not,
                    expr,
                    ..
                },
        } = plan
        else {
            return None;
        };
        let PhysicalPlan::HashJoin {
            left,
            right,
            on,
            join_type: JoinType::LeftMarkIn,
            filter: None,
            null_equals_null,
            output_projection: None,
            schema,
            ..
        } = input.as_ref()
        else {
            return None;
        };
        let [(probe, member)] = on.as_slice() else {
            return None;
        };
        let ls = left.schema();
        let rs = right.schema();
        let marker = column_index(expr, schema)?;
        if marker != ls.len()
            || schema.len() != marker + 1
            || null_equals_null.iter().any(|&flag| flag)
        {
            return None;
        }
        let probe = column_index(probe, &ls)?;
        let member = column_index(member, &rs)?;
        if ls.field(probe).data_type != rs.field(member).data_type {
            return None;
        }
        Some(Self {
            plan,
            left,
            right,
            probe,
            member,
            schema,
        })
    }
}

// Equality membership survives an injective widening. Reverse/union propagation
// still requires an identical physical type because those paths reuse a built filter.
fn equality_column(expr: &Expr, schema: &Schema) -> Option<usize> {
    match expr {
        Expr::Alias { expr, .. } => equality_column(expr, schema),
        Expr::Cast { expr, data_type } => {
            let source = expr.data_type(schema).ok()?;
            if source.is_integer()
                && data_type.is_integer()
                && source.is_signed_integer() == data_type.is_signed_integer()
                && source.nominal_byte_width() <= data_type.nominal_byte_width()
            {
                equality_column(expr, schema)
            } else {
                None
            }
        }
        _ => column_index(expr, schema),
    }
}

pub(crate) struct ResidualBoundSpec {
    pub(crate) scan_col: String,
    pub(crate) build_col_idx: usize,
    /// Normalized to `probe_col <op> build_col` (`Lt`, `LtEq`, `Gt`, or `GtEq`).
    pub(crate) op: goose_ir::BinaryOp,
}

#[derive(Default)]
pub(crate) struct JoinFilterSpec {
    pub(crate) grouped: bool,
    pub(crate) rev_idx: usize,
    pub(crate) keys: Vec<(usize, String)>,
    pub(crate) residual_bounds: Vec<ResidualBoundSpec>,
}

fn unwrap_int_cast<'a>(e: &Expr, schema: &'a Schema) -> Option<(usize, &'a DataType)> {
    let idx = equality_column(e, schema)?;
    let ty = &schema.field(idx).data_type;
    matches!(
        ty,
        DataType::Int32 | DataType::Int64 | DataType::Date32 | DataType::TimestampMicros
    )
    .then_some((idx, ty))
}

fn compatible_bound_types(probe_ty: &DataType, build_ty: &DataType) -> bool {
    matches!(
        (probe_ty, build_ty),
        (
            DataType::Int32 | DataType::Int64,
            DataType::Int32 | DataType::Int64
        ) | (DataType::Date32, DataType::Date32)
            | (DataType::TimestampMicros, DataType::TimestampMicros)
    )
}

fn collect_residual_bounds(
    expr: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
    columns: &[Option<String>],
    out: &mut Vec<ResidualBoundSpec>,
) {
    use goose_ir::BinaryOp;
    match expr {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            collect_residual_bounds(left, left_schema, right_schema, columns, out);
            collect_residual_bounds(right, left_schema, right_schema, columns, out);
        }
        Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq),
            right,
            ..
        } => {
            // Check both `probe op build` and `build op probe`, rejecting columns present on both
            // sides.
            let try_side =
                |p_expr: &Expr, b_expr: &Expr, norm_op: BinaryOp| -> Option<ResidualBoundSpec> {
                    let (l_idx, l_ty) = unwrap_int_cast(p_expr, left_schema)?;
                    let (r_idx, r_ty) = unwrap_int_cast(b_expr, right_schema)?;
                    // Guard against ambiguous column names resolving in both schemas.
                    if unwrap_int_cast(p_expr, right_schema).is_some()
                        || unwrap_int_cast(b_expr, left_schema).is_some()
                    {
                        return None;
                    }
                    if !compatible_bound_types(l_ty, r_ty) {
                        return None;
                    }
                    let scan_col = columns.get(l_idx)?.as_ref()?.clone();
                    Some(ResidualBoundSpec {
                        scan_col,
                        build_col_idx: r_idx,
                        op: norm_op,
                    })
                };
            if let Some(spec) = try_side(left, right, *op) {
                out.push(spec);
            } else if let Some(spec) =
                try_side(right, left, op.flip_comparison().expect("inequality"))
            {
                out.push(spec);
            }
        }
        _ => {}
    }
}

pub(crate) struct GroupedColumns {
    pub(crate) names: HashMap<String, String>,
    // Maximum absolute coefficient and scale, indexed by aggregate output slot.
    decimal_bounds: HashMap<usize, NumericBound>,
}

/// Route advisory membership on a group key to the same raw column. Filtering
/// whole groups commutes with aggregation; filtering their measures does not.
pub(crate) fn grouped_columns(
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<GroupedColumns> {
    grouped_layout(plan, HashAggMode::Single, catalog)
}

/// A published equality domain may restrict a complete group only after proving
/// that dropping every other group cannot suppress a projection or aggregate error.
pub(crate) fn published_group_key(
    plan: &PhysicalPlan,
    slot: usize,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<usize> {
    let PhysicalPlan::HashAgg {
        group_exprs,
        input,
        schema,
        ..
    } = plan
    else {
        return None;
    };
    let key = group_exprs.get(slot)?;
    let groups = grouped_layout(plan, HashAggMode::Single, catalog)?;
    groups
        .names
        .contains_key(&schema.fields.get(slot)?.name)
        .then(|| column_index(key, &input.schema_ref()))?
}

// A join can repeat either input. Only a proved bound on *all* row pairs
// can certify a grouped SUM across it, including intermediate accumulations.
#[stacksafe::stacksafe]
fn input_row_bound(
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<u64> {
    match plan {
        PhysicalPlan::Scan { spec } => catalog.get(&spec.table_name)?.row_count_upper_bound(),
        PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } => {
            input_row_bound(input, catalog)
        }
        PhysicalPlan::HashJoin {
            join_type: JoinType::Inner,
            left,
            right,
            ..
        } => input_row_bound(left, catalog)?.checked_mul(input_row_bound(right, catalog)?),
        _ => None,
    }
}

fn grouped_layout(
    plan: &PhysicalPlan,
    expected_mode: HashAggMode,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<GroupedColumns> {
    let PhysicalPlan::HashAgg {
        mode,
        input,
        group_exprs,
        aggr_exprs,
        schema,
        default_groups,
        ..
    } = plan
    else {
        return None;
    };
    if *mode != expected_mode
        || group_exprs.is_empty()
        || !default_groups.is_empty()
        || !ProbeScope::Group.safe(input)
    {
        return None;
    }
    let raw = input.schema();
    let rows = input_row_bound(input, catalog);
    let mut decimal_bounds = HashMap::new();
    for (index, e) in aggr_exprs.iter().enumerate() {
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
            return None;
        };
        if !args.iter().all(|e| {
            e.is_infallible_with(
                Some(&raw),
                false,
                &goose_function::scalar_is_total,
                Some((true, None)),
            )
        }) || !filter.as_deref().is_none_or(Expr::is_infallible)
            || !order_by.is_empty()
        {
            return None;
        }
        match func {
            goose_ir::AggFunc::Count
            | goose_ir::AggFunc::Avg
            | goose_ir::AggFunc::Min
            | goose_ir::AggFunc::Max => {}
            goose_ir::AggFunc::Sum => match (
                args.first()?.data_type(&raw).ok()?,
                expr.data_type(&raw).ok()?,
            ) {
                (DataType::Float32 | DataType::Float64, DataType::Float64) => {}
                (src, out) => match sum_bound(&src, &out, rows?)? {
                    b @ NumericBound::Decimal(..) => {
                        decimal_bounds.insert(group_exprs.len() + index, b);
                    }
                    NumericBound::Integer(..) => {}
                },
            },
            _ => return None,
        }
    }
    let mut columns = HashMap::new();
    for (i, e) in group_exprs.iter().enumerate() {
        let slot = column_index(e, &raw)?;
        if raw.field(slot).data_type != schema.field(i).data_type {
            return None;
        }
        if LineageUse::Filter.field(schema, i).is_some() {
            if let Some(name) = build_scan_column(input, slot) {
                columns.insert(schema.field(i).name.clone(), name);
            }
        }
    }
    (!columns.is_empty()).then_some(GroupedColumns {
        names: columns,
        decimal_bounds,
    })
}

/// A committed join-key domain may prune whole groups below a partial/final merge.
/// Verify the final keys and aggregates still refer to the same partial state before
/// using the single-stage aggregate safety proof on the raw input.
pub(crate) fn partial_group_targets<'a>(
    mut plan: &'a mut PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<(&'a mut goose_ir::TableScanSpec, Vec<Option<usize>>)> {
    let mut projections = Vec::new();
    while let PhysicalPlan::Project {
        input,
        exprs,
        schema,
    } = plan
    {
        projections.push((input.schema(), &*exprs, &*schema));
        plan = input;
    }
    let PhysicalPlan::HashAgg {
        mode: HashAggMode::Final,
        group_exprs,
        aggr_exprs,
        default_groups,
        schema: final_schema,
        input,
        ..
    } = plan
    else {
        return None;
    };
    if !default_groups.is_empty() {
        return None;
    }
    let PhysicalPlan::Exchange {
        partitioning: goose_ir::Partitioning::Hash(keys, _),
        input: partial,
    } = input.as_mut()
    else {
        return None;
    };
    let schema = partial.schema();
    if !keys.iter().all(Expr::is_infallible)
        || !group_exprs.iter().enumerate().all(|(i, e)| {
            column_index(e, &schema) == Some(i)
                && final_schema
                    .fields
                    .get(i)
                    .is_some_and(|f| f.data_type == schema.field(i).data_type)
        })
    {
        return None;
    }
    let groups = grouped_layout(partial, HashAggMode::Partial, catalog)?;
    if !groups.decimal_bounds.iter().all(|(&slot, &bound)| {
        matches!((bound, final_schema.fields.get(slot).map(|f| &f.data_type)), (NumericBound::Decimal(max, scale), Some(DataType::Decimal(p, s))) if *s == scale && 10_i128.checked_pow((*p).into()).is_some_and(|limit| max < limit))
    }) {
        return None;
    }
    let PhysicalPlan::HashAgg {
        aggr_exprs: partial_aggs,
        group_exprs: partial_keys,
        input,
        ..
    } = partial.as_mut()
    else {
        return None;
    };
    if partial_aggs != aggr_exprs || partial_keys.len() != group_exprs.len() {
        return None;
    }
    let mut raw = input.as_mut();
    while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = raw {
        raw = input;
    }
    let PhysicalPlan::Scan { spec } = raw else {
        return None;
    };
    let mut columns: Vec<_> = schema
        .fields
        .iter()
        .take(group_exprs.len())
        .map(|f| spec.schema.index_of(groups.names.get(&f.name)?))
        .collect();
    for (depth, (input, exprs, output)) in projections.into_iter().rev().enumerate() {
        if !safe_group_project(exprs, &input, (depth == 0).then_some(&groups)) {
            return None;
        }
        columns = (0..exprs.len())
            .map(|slot| {
                let i = LineageUse::Estimate.project_slot(&input, exprs, output, slot)?;
                *columns.get(i)?
            })
            .collect();
    }
    Some((spec, columns))
}

fn safe_group_project(exprs: &[Expr], schema: &Schema, bounds: Option<&GroupedColumns>) -> bool {
    exprs.iter().all(|e| safe_group_expr(e, schema, bounds))
}

fn safe_group_expr(e: &Expr, schema: &Schema, bounds: Option<&GroupedColumns>) -> bool {
    let lookup = |i: usize| bounds.and_then(|g| g.decimal_bounds.get(&i).copied());
    e.is_infallible_with(
        Some(schema),
        false,
        &goose_function::scalar_is_total,
        bounds.map(|_| (true, Some(&lookup as _))),
    )
}

pub(crate) fn keys(
    source: &PhysicalPlan,
    nodes: &[&PhysicalPlan],
    grouped: Option<&GroupedColumns>,
) -> Vec<JoinFilterSpec> {
    let mut columns: Vec<_> = source
        .schema()
        .fields
        .into_iter()
        .enumerate()
        .map(|(i, f)| match source {
            PhysicalPlan::Scan { .. } | PhysicalPlan::Union { .. } => destination(source, i),
            _ => grouped
                .filter(|g| g.names.contains_key(&f.name))
                .map(|_| f.name),
        })
        .collect();
    let mut joins = vec![];
    for (index, node) in nodes.iter().enumerate() {
        match node {
            PhysicalPlan::Project { input, exprs, .. } => {
                let schema = input.schema();
                let bounds = grouped.filter(|_| std::ptr::eq(input.as_ref(), source));
                if !safe_group_project(exprs, &schema, bounds) {
                    columns = vec![None; exprs.len()];
                    continue;
                }
                columns = exprs
                    .iter()
                    .map(|e| equality_column(e, &schema).and_then(|i| columns.get(i)?.clone()))
                    .collect();
            }
            PhysicalPlan::Filter { input, predicate } => {
                // Fusing the mark does not authorize new scan-side pruning
                // across the subquery boundary or its other probe expressions.
                if FusedNotInPlan::match_plan(node).is_some()
                    || !safe_group_expr(
                        predicate,
                        &input.schema_ref(),
                        grouped.filter(|_| std::ptr::eq(input.as_ref(), source)),
                    )
                {
                    columns = vec![None; node.schema().len()];
                }
            }
            PhysicalPlan::HashJoin {
                left,
                right,
                on,
                null_equals_null,
                filter,
                join_type,
                output_projection,
                schema,
                ..
            } => {
                let mut keys = vec![];
                let mut residual_bounds = vec![];
                let ls = left.schema();
                let rs = right.schema();
                if matches!(
                    join_type,
                    JoinType::Inner | JoinType::LeftSemi | JoinType::Right | JoinType::RightSemi
                ) {
                    for (i, (probe, _)) in on.iter().enumerate() {
                        if null_equals_null.get(i) == Some(&true) {
                            continue;
                        }
                        if let Some(name) =
                            equality_column(probe, &ls).and_then(|i| columns.get(i)?.as_ref())
                        {
                            keys.push((i, name.clone()));
                        }
                    }
                    if let Some(flt) = filter {
                        collect_residual_bounds(flt, &ls, &rs, &columns, &mut residual_bounds);
                    }
                }
                joins.push(JoinFilterSpec {
                    grouped: grouped.is_some(),
                    rev_idx: index,
                    keys,
                    residual_bounds,
                });
                let peers: Vec<_> =
                    goose_ir::properties::equal_key_slots(on, null_equals_null, &ls, &rs)
                        .filter(|&(i, _)| {
                            goose_ir::properties::is_substitutable_eq_type(&ls.field(i).data_type)
                        })
                        .collect();
                columns = (0..schema.len())
                    .map(|out| {
                        let (l, r) = join_input_slots(out, ls.len(), output_projection.as_ref());
                        let probe = l.or_else(|| {
                            let build = r?;
                            (*join_type == JoinType::Inner)
                                .then(|| peers.iter().find(|(_, b)| *b == build).map(|(l, _)| *l))
                                .flatten()
                        })?;
                        columns.get(probe)?.clone()
                    })
                    .collect();
                if matches!(
                    join_type,
                    JoinType::Full | JoinType::Right | JoinType::RightSemi
                ) || !join_exprs_are_infallible(on, filter.as_ref(), &ls, &rs)
                {
                    columns.fill(None);
                }
            }
            _ => columns = vec![None; node.schema().len()],
        }
    }
    joins
}

/// A later inner join may constrain a column supplied by the preceding join's
/// build scan. Bind the destination by output slot so aliases and repeated scans
/// cannot route a filter to another occurrence of the same column.
pub(crate) fn preceding_build_key<'a>(
    consumer: &'a PhysicalPlan,
    producer: &'a PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<(goose_ir::Field, &'a PhysicalPlan)> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        on,
        null_equals_null,
        filter: None,
        join_type: JoinType::Inner,
        ..
    } = producer
    else {
        return None;
    };
    let [(probe, build)] = on.as_slice() else {
        return None;
    };
    if !std::ptr::eq(left.as_ref(), consumer)
        || null_equals_null.contains(&true)
        || !plan_has_filter_or_reduction(right)
    {
        return None;
    }
    let PhysicalPlan::HashJoin {
        left: fact,
        right: input,
        output_projection,
        on: input_keys,
        filter: None,
        join_type: JoinType::Inner,
        ..
    } = consumer
    else {
        return None;
    };
    if !join_exprs_are_infallible(input_keys, None, &fact.schema_ref(), &input.schema_ref()) {
        return None;
    }
    let probe_schema = fact.schema_ref();
    let input_schema = input.schema_ref();
    if !input_keys.iter().all(|(l, r)| {
        l.data_type(&probe_schema)
            .ok()
            .zip(r.data_type(&input_schema).ok())
            .is_some_and(|(l, r)| l == r)
    }) {
        return None;
    }
    let slot = column_index(probe, &consumer.schema_ref())?;
    let (fact_slot, input_slot) =
        join_input_slots(slot, fact.schema_ref().len(), output_projection.as_ref());
    let field = if let (Some(slot), PhysicalPlan::Scan { spec }) = (input_slot, input.as_ref()) {
        spec.schema
            .fields
            .get(LineageUse::Filter.scan_slot(spec, slot)?)?
            .clone()
    } else {
        // A subsequent lookup on a preserved fact key can also prune the
        // same key on an inner grouped build. Keep both original joins.
        let [(l, r)] = input_keys.as_slice() else {
            return None;
        };
        let (left_slot, right_slot) =
            goose_ir::properties::equal_slots(l, r, &probe_schema, &input_schema)?;
        if Some(left_slot) != fact_slot {
            return None;
        }
        let mut source = input.as_ref();
        while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = source
        {
            source = input;
        }
        if !matches!(source, PhysicalPlan::HashAgg { .. }) {
            return None;
        }
        let name = sibling_column(input, right_slot, catalog)?;
        let mut field = input_schema.fields.get(right_slot)?.clone();
        field.name = name;
        field
    };
    let build_schema = right.schema_ref();
    let key = build_schema
        .fields
        .get(column_index(build, &build_schema)?)?;
    // Price both reductions before changing build order. Only publish a
    // smaller dimension when it can prune a substantially larger build scan.
    let producer_rows = estimated_filter_rows(right, catalog)?;
    let receiver_rows = if matches!(input.as_ref(), PhysicalPlan::Scan { .. }) {
        estimated_filter_rows(input, catalog)?
    } else {
        plan_base_rows(input, catalog)? as f64
    };
    (field.data_type == key.data_type
        && matches!(field.data_type, DataType::Int32 | DataType::Int64)
        && producer_rows * 2.0 < receiver_rows)
        .then_some((field, right))
}

/// A sibling build consumes advisory filters in the scan's namespace or, for
/// a grouped source, in the aggregate's own group-key namespace. Trace aliases
/// above the group without pushing a restriction past a fallible expression.
pub(crate) fn sibling_column(
    mut plan: &PhysicalPlan,
    mut slot: usize,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<String> {
    if let Some(name) = build_scan_column(plan, slot) {
        return Some(name);
    }
    loop {
        match plan {
            PhysicalPlan::Project {
                exprs,
                input,
                schema,
            } => {
                let source = input.schema_ref();
                let groups = grouped_columns(input, catalog);
                if !safe_group_project(exprs, &source, groups.as_ref()) {
                    return None;
                }
                slot = LineageUse::Estimate.project_slot(&source, exprs, schema, slot)?;
                plan = input;
            }
            PhysicalPlan::Filter { predicate, input }
                if safe_group_expr(
                    predicate,
                    &input.schema_ref(),
                    grouped_columns(input, catalog).as_ref(),
                ) =>
            {
                plan = input;
            }
            _ => {
                let groups = grouped_columns(plan, catalog)?;
                let schema = plan.schema_ref();
                let name = &schema.fields.get(slot)?.name;
                return groups.names.contains_key(name).then(|| name.clone());
            }
        }
    }
}

/// Name the source column that a membership filter on `plan`'s output `slot`
/// restricts. Follow the same probe spine the pipeline decomposes; an inner
/// join's build column crosses to its equal, identically typed probe key.
/// A grouped source accepts the filter in its own group-key namespace.
pub(crate) fn membership_target_column(
    mut plan: &PhysicalPlan,
    mut slot: usize,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<String> {
    loop {
        if let Some(name) = build_scan_column(plan, slot) {
            return Some(name);
        }
        match plan {
            PhysicalPlan::Window { input, .. }
                if plan.streams_row_numbers() && slot < input.schema_ref().len() =>
            {
                plan = input;
            }
            PhysicalPlan::Project {
                exprs,
                input,
                schema,
            } => {
                let source = input.schema_ref();
                let groups = grouped_layout(input, HashAggMode::Single, catalog);
                if !safe_group_project(exprs, &source, groups.as_ref()) {
                    return None;
                }
                slot = LineageUse::Estimate.project_slot(&source, exprs, schema, slot)?;
                plan = input;
            }
            PhysicalPlan::Filter { predicate, input } => {
                let groups = grouped_layout(input, HashAggMode::Single, catalog);
                if FusedNotInPlan::match_plan(plan).is_some()
                    || !safe_group_expr(predicate, &input.schema_ref(), groups.as_ref())
                {
                    return None;
                }
                plan = input;
            }
            PhysicalPlan::HashJoin {
                left,
                right,
                on,
                null_equals_null,
                filter,
                join_type,
                output_projection,
                ..
            } if matches!(
                join_type,
                JoinType::Inner | JoinType::LeftSemi | JoinType::Left | JoinType::LeftAnti
            ) =>
            {
                let ls = left.schema_ref();
                let rs = right.schema_ref();
                if !join_exprs_are_infallible(on, filter.as_ref(), &ls, &rs) {
                    return None;
                }
                let (l, r) = join_input_slots(slot, ls.len(), output_projection.as_ref());
                slot = match (l, r) {
                    (Some(l), _) => l,
                    (None, Some(r)) if *join_type == JoinType::Inner => {
                        goose_ir::properties::equal_key_slots(on, null_equals_null, &ls, &rs)
                            .find(|&(l, b)| {
                                b == r
                                    && goose_ir::properties::is_substitutable_eq_type(
                                        &ls.field(l).data_type,
                                    )
                            })?
                            .0
                    }
                    _ => return None,
                };
                plan = left;
            }
            _ => {
                let groups = grouped_layout(plan, HashAggMode::Single, catalog)?;
                let schema = plan.schema_ref();
                let name = &schema.fields.get(slot)?.name;
                return groups.names.contains_key(name).then(|| name.clone());
            }
        }
    }
}

pub(crate) fn build_scan_column(plan: &PhysicalPlan, slot: usize) -> Option<String> {
    let (source, field) = filter_origin(plan, slot, LineageUse::Filter)?;
    matches!(source, PhysicalPlan::Scan { .. }).then(|| field.name.clone())
}

pub(crate) fn origin(plan: &PhysicalPlan, slot: usize) -> Option<(&PhysicalPlan, String)> {
    filter_origin(plan, slot, LineageUse::Estimate)
        .map(|(source, field)| (source, field.name.clone()))
}

fn destination(plan: &PhysicalPlan, slot: usize) -> Option<String> {
    filter_origin(plan, slot, LineageUse::Filter).map(|(_, field)| field.name.clone())
}

pub(crate) fn union_filters(
    input: &PhysicalPlan,
    schema: &Schema,
    filters: &[RuntimeFilter],
) -> Vec<RuntimeFilter> {
    filters
        .iter()
        .filter_map(|rf| {
            let i = schema.index_of(&rf.column_name)?;
            let field = input.schema().fields.get(i)?.clone();
            if field.data_type != schema.fields[i].data_type {
                return None;
            }
            let mut rf = rf.clone();
            rf.column_name = destination(input, i)?;
            Some(rf)
        })
        .collect::<Vec<_>>()
}

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::TableScanSpec;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    use super::*;
    #[test]
    fn integer_group_sums_use_the_full_source_bound() {
        for (input, out, rows) in [
            (DataType::Int32, DataType::Int64, 1 << 32),
            (DataType::Int64, DataType::Int64, 1),
            (DataType::UInt32, DataType::UInt64, 1 + (1 << 32)),
            (DataType::UInt64, DataType::UInt64, 1),
        ] {
            assert!(sum_bound(&input, &out, rows).is_some());
            assert!(sum_bound(&input, &out, rows + 1).is_none());
        }
    }

    #[test]
    fn grouped_decimal_projections_preserve_intermediate_overflow() {
        let ty = DataType::Decimal(38, 2);
        let schema = Schema::new(vec![Field::new("quantity", ty.clone(), true)]);
        let sum = goose_ir::col_typed(None, "quantity", ty.clone());
        let half = Expr::Literal(ScalarValue::Decimal128(-5, 1, 1));
        let times_half = sum * half;
        let bound = sum_bound(&DataType::Decimal(15, 2), &ty, 6_000_000).unwrap();
        let NumericBound::Decimal(max_abs, _) = bound else {
            unreachable!()
        };
        let decimal_expr_bound =
            |expr: &Expr, schema: &Schema, bounds: &HashMap<usize, NumericBound>| {
                goose_ir::properties::expr_numeric_bound(expr, schema, true, &|i| {
                    bounds.get(&i).copied()
                })
            };
        let bounds = HashMap::from([(0, bound)]);
        assert_eq!(
            decimal_expr_bound(&times_half, &schema, &bounds),
            Some(NumericBound::Decimal(max_abs * 5, 3))
        );
        assert!(decimal_expr_bound(&times_half, &schema, &HashMap::new()).is_none());

        let almost_full = sum_bound(&ty, &ty, 1).unwrap();
        assert!(sum_bound(&ty, &ty, 2).is_none());
        let compare =
            goose_ir::col_typed(None, "quantity", DataType::Decimal(38, 2)).gt(times_half.clone());
        let groups = |bound| GroupedColumns {
            names: HashMap::new(),
            decimal_bounds: HashMap::from([(0, bound)]),
        };
        assert!(safe_group_expr(&compare, &schema, Some(&groups(bound))));
        assert!(!safe_group_expr(
            &compare,
            &schema,
            Some(&groups(almost_full))
        ));
        assert!(!safe_group_expr(&compare, &schema, None));
        // A zero result is no guarantee: the inner product can overflow first.
        let times_zero = times_half * Expr::Literal(ScalarValue::Decimal128(0, 1, 0));
        assert!(
            decimal_expr_bound(&times_zero, &schema, &HashMap::from([(0, almost_full)])).is_none()
        );
    }

    #[test]
    fn grouped_decimal_sum_uses_scan_bound_through_total_filters_and_projections() {
        let ty = DataType::Decimal(15, 2);
        let key = col("k");
        let measure = goose_ir::col_typed(None, "q", ty.clone());
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("q", ty.clone(), true),
        ]);
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Vector::new_constant(ScalarValue::Int32(1), 2)),
                Arc::new(Vector::new_constant(ScalarValue::Decimal128(77, 15, 2), 2)),
            ],
        )
        .unwrap();
        let table: Arc<dyn TableSource> = Arc::new(goose_vector::MemoryTableSource::new(
            "fact",
            schema.clone(),
            vec![batch],
        ));
        let catalog = HashMap::from([("fact".into(), table)]);
        let scan = PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact", schema.clone()),
        };
        let filter = PhysicalPlan::Filter {
            input: Box::new(scan.clone()),
            predicate: goose_ir::is_not_null(key.clone()),
        };
        let project = |measure| PhysicalPlan::Project {
            input: Box::new(filter.clone()),
            schema: schema.clone(),
            exprs: vec![key.clone(), measure],
        };
        let agg = |input| {
            grouped_columns(
                &PhysicalPlan::HashAgg {
                    input: Box::new(input),
                    mode: HashAggMode::Single,
                    group_exprs: vec![key.clone()],
                    aggr_exprs: vec![goose_ir::sum(measure.clone())],
                    schema: Schema::new(vec![
                        schema.field(0).clone(),
                        Field::new("sum", DataType::Decimal(38, 2), true),
                    ]),
                    default_key_positions: vec![],
                    default_groups: vec![],
                },
                &catalog,
            )
        };
        let grouped = PhysicalPlan::HashAgg {
            input: Box::new(project(measure.clone())),
            mode: HashAggMode::Single,
            group_exprs: vec![key.clone()],
            aggr_exprs: vec![goose_ir::sum(measure.clone())],
            schema: Schema::new(vec![
                Field::new("bucket", DataType::Int32, true),
                Field::new("total", DataType::Decimal(38, 2), true),
            ]),
            default_key_positions: vec![],
            default_groups: vec![],
        };
        let mut renamed = PhysicalPlan::Project {
            schema: Schema::new(vec![Field::new("alias", DataType::Int32, true)]),
            input: Box::new(grouped.clone()),
            exprs: vec![col("bucket").alias("alias")],
        };
        assert_eq!(
            sibling_column(&renamed, 0, &catalog).as_deref(),
            Some("bucket")
        );
        assert!(sibling_column(&grouped, 1, &catalog).is_none());
        let published =
            crate::planner::properties::probe_columns(&mut renamed, 0, true, false, &catalog);
        assert_eq!(published.len(), 1);
        assert_eq!((&*published[0].0.table_name, published[0].1), ("fact", 0));
        assert!(
            crate::planner::properties::probe_columns(&mut renamed, 0, true, true, &catalog)
                .is_empty()
        );

        let proven = agg(project(measure.clone())).unwrap();
        assert_eq!(
            proven.decimal_bounds[&1],
            sum_bound(&DataType::Decimal(15, 2), &DataType::Decimal(38, 2), 2).unwrap()
        );
        let invalid = goose_ir::cast(goose_ir::lit(ScalarValue::Utf8("invalid".into())), ty);
        assert!(agg(project(invalid)).is_none());
        let fanout = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(filter),
            right: Box::new(scan),
            join_type: JoinType::Inner,
            on: vec![(key.clone(), key.clone())],
            filter: None,
            null_equals_null: vec![],
            output_projection: Some((vec![0, 1], vec![])),
            schema: schema.clone(),
        };
        let proven = agg(fanout).unwrap();
        assert_eq!(
            proven.decimal_bounds[&1],
            sum_bound(&DataType::Decimal(15, 2), &DataType::Decimal(38, 2), 4).unwrap()
        );
    }

    #[test]
    fn membership_target_crosses_only_equal_inner_keys_to_the_probe_spine() {
        let fact = Schema::new(vec![
            Field::new("f_key", DataType::Int64, true),
            Field::new("f_narrow", DataType::Int32, true),
        ]);
        let dim = Schema::new(vec![
            Field::new("d_key", DataType::Int64, true),
            Field::new("d_wide", DataType::Int64, true),
        ]);
        let scan = |name: &str, schema: &Schema| {
            Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new(name, schema.clone()),
            })
        };
        let mut both = fact.fields.clone();
        both.extend(dim.fields.iter().cloned());
        let join = |join_type, on: Vec<(Expr, Expr)>, filter| PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: scan("fact", &fact),
            right: scan("dim", &dim),
            null_equals_null: vec![false; on.len()],
            on,
            join_type,
            filter,
            output_projection: None,
            schema: Schema::new(both.clone()),
        };
        let catalog = HashMap::new();
        let target = |plan: &PhysicalPlan, slot| membership_target_column(plan, slot, &catalog);
        let keyed = join(JoinType::Inner, vec![(col("f_key"), col("d_key"))], None);
        // A build key maps to its probe peer; another build column has no peer.
        assert_eq!(target(&keyed, 2).as_deref(), Some("f_key"));
        assert_eq!(target(&keyed, 0).as_deref(), Some("f_key"));
        assert!(target(&keyed, 3).is_none());
        // Unequal key types, a preserved build side, or a fallible residual stop the walk.
        let widened = join(
            JoinType::Inner,
            vec![(col("f_narrow"), col("d_wide"))],
            None,
        );
        assert!(target(&widened, 3).is_none());
        let full = join(JoinType::Full, vec![(col("f_key"), col("d_key"))], None);
        assert!(target(&full, 0).is_none() && target(&full, 2).is_none());
        let fallible = join(
            JoinType::Inner,
            vec![(col("f_key"), col("d_key"))],
            Some(
                goose_ir::col_typed(None, "f_key", DataType::Int64)
                    .div(goose_ir::col_typed(None, "d_wide", DataType::Int64))
                    .gt(goose_ir::lit(ScalarValue::Int64(0))),
            ),
        );
        assert!(target(&fallible, 2).is_none());
        let limited = PhysicalPlan::Limit {
            input: Box::new(keyed),
            skip: 0,
            fetch: Some(1),
        };
        assert!(target(&limited, 2).is_none());
    }

    #[test]
    fn union_routes_only_passthrough_keys_and_stops_at_membership_barriers() {
        let schema = Schema::new(vec![Field::new("raw", DataType::Int32, true)]);
        let scan = PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema.clone()),
        };
        let output = Schema::new(vec![Field::new("alias", DataType::Int32, true)]);
        let project = |e| PhysicalPlan::Project {
            input: Box::new(scan.clone()),
            exprs: vec![e],
            schema: output.clone(),
        };
        assert_eq!(
            destination(&project(col("raw").alias("alias")), 0).as_deref(),
            Some("raw")
        );
        assert!(destination(&project(goose_ir::cast(col("raw"), DataType::Int64)), 0).is_none());
        assert_eq!(
            equality_column(&goose_ir::cast(col("raw"), DataType::Int64), &schema),
            Some(0)
        );
        for ty in [DataType::Int16, DataType::UInt64, DataType::Float64] {
            assert_eq!(
                equality_column(&goose_ir::cast(col("raw"), ty), &schema),
                None
            );
        }
        let join = |ty| PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(scan.clone()),
            right: Box::new(scan.clone()),
            schema: schema.clone(),
            on: vec![(col("raw"), col("raw"))],
            join_type: ty,
            filter: None,
            null_equals_null: Vec::new(),
            output_projection: Some((vec![0], vec![])),
        };
        assert_eq!(
            destination(&join(JoinType::Left), 0).as_deref(),
            Some("raw")
        );
        assert!(destination(&join(JoinType::Full), 0).is_none());
        let limited = PhysicalPlan::Limit {
            input: Box::new(scan),
            skip: 0,
            fetch: Some(2),
        };
        assert!(destination(&limited, 0).is_none());
    }
}
