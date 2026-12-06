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

//! Place the existing typed partial/final aggregate stages around expansion or a dimension join.
//! Final reads states by position, so each rewrite explicitly lays out keys followed by states.
use goose_ir::transform_expr_up;
use goose_ir::AggFunc;
use goose_ir::Transformed;

use super::cardinality::bare;
use super::cardinality::fact_rows as rows;
use super::cardinality::key_ndv;
use super::cardinality::selectivity;
use super::*;
use crate::error::ExecError;

fn expand(
    input: &PhysicalPlan,
    groups: &[Expr],
    args: &[Expr],
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> exn::Result<Option<PhysicalPlan>, ExecError> {
    let PhysicalPlan::Expand {
        input,
        projections,
        schema,
    } = input
    else {
        return Ok(None);
    };
    if projections.len() < 2 {
        return Ok(None);
    }
    let mut indices = vec![];
    for g in groups {
        let Some(i) = bare(g).and_then(|n| schema.index_of(n)) else {
            return Ok(None);
        };
        indices.push(i);
    }
    let mut keys = Vec::new();
    for set in projections {
        for &i in &indices {
            match &set[i] {
                Expr::Literal(_) => {}
                Expr::Column { .. } => {
                    if !keys.contains(&set[i]) {
                        keys.push(set[i].clone());
                    }
                }
                _ => return Ok(None),
            }
        }
    }
    // Grouping this partition before duplicating rows into grouping sets can
    // only reduce its size when the union of the grouping keys can repeat.
    if keys.is_empty()
        || super::properties::partition_keys_of(input).unique_on_exprs(&keys, &input.schema_ref())
    {
        return Ok(None);
    }
    let mut translated = vec![];
    for arg in args {
        let mut ok = true;
        let r = transform_expr_up(arg.clone(), &mut |e| {
            if let Expr::Column { name, .. } = &e {
                if let Some(i) = schema.index_of(name) {
                    let first = &projections[0][i];
                    if projections.iter().all(|p| p[i] == *first) {
                        return Ok(Transformed::yes(first.clone()));
                    }
                }
                ok = false;
            }
            Ok(Transformed::no(e))
        })
        .map_err(ExecError::from)?;
        if !ok {
            return Ok(None);
        }
        translated.push(r.data);
    }
    let (base, states) = match join(
        input,
        &keys,
        &translated,
        catalog,
        stats,
        schema,
        AggregatePlacement::UnderExpand,
    )? {
        Some(p) => {
            let states = p.schema().fields[keys.len()..].to_vec();
            (p, states)
        }
        None => super::aggregate::partial((**input).clone(), keys, &translated, Some(schema))?,
    };
    let sets = projections
        .iter()
        .map(|p| {
            indices
                .iter()
                .map(|&i| p[i].clone())
                .chain(states.iter().map(col_ref))
                .collect()
        })
        .collect::<Vec<Vec<_>>>();
    if sets.len() == 2 && !crate::operators::hash_agg::rollup::prefix_chain(&sets, groups.len()) {
        return Ok(None);
    }
    let names = groups
        .iter()
        .map(Expr::output_name)
        .chain(states.iter().map(|f| f.name.clone()))
        .collect::<Vec<_>>();
    let mut schema =
        goose_ir::plan::expand_schema(&base.schema(), &sets, &names).map_err(ExecError::from)?;
    for f in &mut schema.fields {
        if !f.column_id().is_bound() {
            f.id = Some(next_column_id());
        }
    }
    Ok(Some(PhysicalPlan::Expand {
        input: Box::new(base),
        projections: sets,
        schema,
    }))
}

/// Hashing touches the partial keys once per input row. The second pass pays
/// for the join and the final key only on rows surviving that reduction.
fn cheaper_partial(
    rows: f64,
    groups: f64,
    partial_width: usize,
    final_width: usize,
    join_width: usize,
) -> bool {
    let single = (join_width + final_width) as f64;
    rows * partial_width as f64 + groups.min(rows) * single < rows * single
}

/// Under `Expand`/rollup, declining pre-join partial aggregation lets a single post-join
/// `HashAgg(Partial)` double as Level 0 (avoiding a second full Level-0 hash aggregation and
/// extra partial-state serialization). Pre-join pushdown must pay for both passes plus state
/// transfer and still beat the single post-join pass.
fn cheaper_partial_under_expand(
    rows: f64,
    groups: f64,
    partial_width: usize,
    final_width: usize,
    join_width: usize,
    state_width: usize,
) -> bool {
    let without_pushdown = rows * (join_width + final_width + state_width) as f64;
    let with_pushdown = rows * (partial_width + state_width) as f64
        + groups.min(rows) * (join_width + final_width * 2 + state_width * 2) as f64;
    with_pushdown < without_pushdown
}
// Moving a scalar expression below the join also changes its available bindings.
fn total_argument(
    expr: &Expr,
    fact_schema: &Schema,
    bounds: Option<(bool, Option<goose_ir::properties::ColBound<'_>>)>,
) -> bool {
    let unavailable = expr.any_expr(&mut |node| match node {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => fact_schema
            .resolve_column(*id, qualifier.as_deref(), name)
            .is_none(),
        Expr::OuterColumn { .. } | Expr::Aggregate { .. } | Expr::WindowFunction(_) => true,
        _ => false,
    });
    !unavailable
        && expr.is_infallible_with(
            Some(fact_schema),
            false,
            &|func| func == goose_ir::ScalarFunc::Coalesce,
            bounds,
        )
}

// An unfiltered dimension may itself be a tree of inner equijoins after join
// reordering. Its duplicate matches still duplicate each fact partial state.
fn unfiltered_dimension(p: &PhysicalPlan) -> bool {
    match p {
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type: JoinType::Inner,
            on,
            filter: None,
            ..
        } => {
            !on.is_empty()
                && on
                    .iter()
                    .all(|(l, r)| bare(l).is_some() && bare(r).is_some())
                && unfiltered_dimension(left)
                && unfiltered_dimension(right)
        }
        PhysicalPlan::Project { input, .. } | PhysicalPlan::Exchange { input, .. } => {
            unfiltered_dimension(input)
        }
        _ => !crate::engine::plan_has_filter_or_reduction(p),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AggregatePlacement {
    Local,
    Distributed,
    UnderExpand,
}

impl AggregatePlacement {
    fn for_workers(workers: usize) -> Self {
        if workers == 1 {
            Self::Local
        } else {
            Self::Distributed
        }
    }
}

fn join(
    input: &PhysicalPlan,
    groups: &[Expr],
    args: &[Expr],
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
    reserved: &Schema,
    placement: AggregatePlacement,
) -> exn::Result<Option<PhysicalPlan>, ExecError> {
    let under_expand = placement == AggregatePlacement::UnderExpand;
    // Most aggregations have no dimension join to push through.
    if !matches!(
        input,
        PhysicalPlan::HashJoin {
            join_type: JoinType::Inner,
            ..
        } | PhysicalPlan::Project { .. }
    ) {
        return Ok(None);
    }
    let input_schema = input.schema();
    let output_groups = groups
        .iter()
        .map(|g| g.to_field(&input_schema))
        .collect::<Result<Vec<_>, _>>()
        .map_err(ExecError::from)?;
    let mut groups = groups.to_vec();
    let mut args = args.to_vec();
    let mut p = input;
    while let PhysicalPlan::Project {
        input,
        exprs,
        schema,
    } = p
    {
        // Inlining the referenced columns must not drop an error on another column.
        let input_schema = input.schema();
        if !exprs.iter().all(|e| total_argument(e, &input_schema, None)) {
            return Ok(None);
        }
        for expr in groups.iter_mut().chain(&mut args) {
            let Some(inlined) = super::prune::inline_projection(expr.take(), schema, exprs) else {
                return Ok(None);
            };
            *expr = inlined;
        }
        p = input;
    }
    let PhysicalPlan::HashJoin {
        left,
        right,
        on,
        null_equals_null,
        join_type: JoinType::Inner,
        filter,
        output_projection,
        ..
    } = p
    else {
        return Ok(None);
    };
    if null_equals_null.iter().any(|&flag| flag) {
        return Ok(None);
    }
    let mut join_keys = on.clone();
    if let Some(filter) = filter {
        let ls = left.schema();
        let rs = right.schema();
        let combined = ls.merge(&rs);
        let side = |e: &Expr| goose_ir::properties::column_slot(e, &combined).map(|i| i < ls.len());
        for predicate in split_conjunction(filter.clone()) {
            let Expr::BinaryExpr {
                left,
                op: goose_ir::BinaryOp::Eq,
                right,
                ..
            } = &predicate
            else {
                return Ok(None);
            };
            let pair = match (side(left), side(right)) {
                (Some(true), Some(false)) => ((**left).clone(), (**right).clone()),
                (Some(false), Some(true)) => ((**right).clone(), (**left).clone()),
                _ => return Ok(None),
            };
            if pair
                .0
                .data_type(&ls)
                .ok()
                .zip(pair.1.data_type(&rs).ok())
                .is_none_or(|(a, b)| a != b)
            {
                return Ok(None);
            }
            if !join_keys.contains(&pair) {
                join_keys.push(pair);
            }
        }
    }
    let on = &join_keys;
    if on.is_empty() {
        return Ok(None);
    }
    let Some((l, r)) = rows(left, catalog).zip(rows(right, catalog)) else {
        return Ok(None);
    };
    let swapped = r > l;
    let (fact, dim) = if swapped {
        (right, left)
    } else {
        (left, right)
    };
    if !unfiltered_dimension(dim) {
        return Ok(None);
    }
    let fs = fact.schema();
    let ds = dim.schema();
    if fs
        .fields
        .iter()
        .any(|f| ds.index_of_key(&f.key()).is_some())
    {
        return Ok(None);
    }
    if let Some((li, ri)) = output_projection {
        let projected = left
            .schema()
            .project(li)
            .map_err(ExecError::from)?
            .merge(&right.schema_ref().project(ri).map_err(ExecError::from)?);
        if projected != p.schema() {
            return Ok(None);
        }
    }
    let mut dimension_key = false;
    for g in &groups {
        let mut columns = HashSet::new();
        g.referenced_keys_in(&ds, &mut columns);
        if !columns.is_empty() && columns.iter().all(|c| ds.index_of_key(c).is_some()) {
            dimension_key = true;
        } else if !total_argument(g, &fs, None) {
            return Ok(None);
        }
    }
    if !dimension_key {
        return Ok(None);
    }
    // COUNT and wide decimal SUM carry exact partial states without finalizing
    // a group that might still be discarded by a later join.
    let exact = args.iter().all(|agg| match agg {
        Expr::Aggregate {
            func: AggFunc::Count,
            ..
        } => true,
        Expr::Aggregate {
            func: AggFunc::Sum,
            args,
            ..
        } => matches!(
            args.first().and_then(|e| e.data_type(&fs).ok()),
            Some(DataType::Decimal(19..=38, _))
        ),
        _ => false,
    });
    // Evaluating a fallible expression below an inner join could raise an error on
    // an unmatched fact row. Restrict early evaluation to total arguments.
    for a in &args {
        let Expr::Aggregate { args: inputs, .. } = a else {
            return Ok(None);
        };
        let col_bound = |slot: usize| match super::properties::filter_origin(
            fact,
            slot,
            super::properties::LineageUse::ExchangeSource,
        ) {
            Some((PhysicalPlan::Scan { spec }, field)) => catalog
                .get(&spec.table_name)?
                .integer_bounds(&field.name)
                .map(|(lo, hi)| goose_ir::properties::NumericBound::Integer(lo, hi)),
            _ => None,
        };
        if !inputs
            .iter()
            .all(|e| total_argument(e, &fs, Some((exact, Some(&col_bound)))))
        {
            return Ok(None);
        }
    }
    let mut keys = Vec::new();
    for (l, r) in on {
        let e = if swapped { r } else { l };
        if bare(e).is_none() {
            return Ok(None);
        }
        if !keys.contains(e) {
            keys.push(e.clone());
        }
    }
    enum OutputSlot {
        FactKey(usize),
        Expr(Expr),
    }
    let mut output_slots = Vec::with_capacity(groups.len());
    for g in &groups {
        if total_argument(g, &fs, None) {
            let idx = keys.iter().position(|k| k == g).unwrap_or_else(|| {
                keys.push(g.clone());
                keys.len() - 1
            });
            output_slots.push(OutputSlot::FactKey(idx));
        } else {
            output_slots.push(OutputSlot::Expr(g.clone()));
        }
    }
    if super::properties::partition_keys_of(fact).unique_on_exprs(&keys, &fs) {
        return Ok(None);
    }
    let mut key_fields = Vec::with_capacity(keys.len());
    for k in &keys {
        key_fields.push(k.to_field(&fs).map_err(ExecError::from)?);
    }
    let mut key_keys = HashSet::new();
    if key_fields
        .iter()
        .any(|f| !key_keys.insert(f.key()) || ds.index_of_key(&f.key()).is_some())
    {
        return Ok(None);
    }

    let fact_rows = (l.max(r) as f64 * selectivity(fact, catalog, stats)).max(1.0);
    let estimate = {
        let mut est = 1.0;
        for k in &keys {
            let mut columns = HashSet::new();
            k.referenced_columns(&mut columns);
            let ndv = on
                .iter()
                .find(|(l, r)| (if swapped { r } else { l }) == k)
                .and_then(|(l, r)| bare(if swapped { l } else { r }))
                .and_then(|n| key_ndv(dim, n, catalog).or_else(|| rows(dim, catalog)));
            let expression_domain = columns.iter().try_fold(1u64, |n, c| {
                Some(n.saturating_mul(key_ndv(fact, c, catalog)?))
            });
            let ndv = ndv.into_iter().chain(expression_domain).min();
            est *= ndv.map_or(fact_rows, |n| n.max(1) as f64);
        }
        est
    };
    // After filtering rows, not every distinct group from the full source
    // survives. A key with n/d occurrences survives with probability 1-(1-f)^(n/d).
    let base_rows = l.max(r) as f64;
    let estimate = if exact && fact_rows < base_rows && estimate < base_rows {
        -estimate * ((-fact_rows / base_rows).ln_1p() * (base_rows / estimate)).exp_m1()
    } else {
        estimate
    };
    let key_width = |exprs: &[Expr], schema: &Schema| -> exn::Result<usize, ExecError> {
        exprs
            .iter()
            .map(|e| e.data_type(schema).map(|t| t.nominal_byte_width()))
            .sum::<Result<usize, _>>()
            .map_err(|e| exn::Exn::new(ExecError::from(e)))
    };
    let final_width = key_width(&groups, &fs.merge(&ds))?;
    let partial_width = key_width(&keys, &fs)?;
    let join_width = ds
        .fields
        .iter()
        .map(|f| f.data_type.nominal_byte_width())
        .sum();
    let cheaper = if under_expand {
        let state_width: usize = args
            .iter()
            .filter_map(|a| AggSpec::from_expr(a, &fs).ok())
            .flat_map(|spec| spec.partial_fields(0))
            .map(|f| f.data_type.nominal_byte_width())
            .sum::<usize>()
            .max(8);
        cheaper_partial_under_expand(
            fact_rows,
            estimate,
            partial_width,
            final_width,
            join_width,
            state_width,
        )
    } else {
        cheaper_partial(fact_rows, estimate, partial_width, final_width, join_width)
    };
    // A wide outer join may have no cheap grouping of its own, while a join
    // further down can aggregate on a narrow foreign key. Carry those states
    // through the outer join and let the original final aggregation merge them.
    if !cheaper && (!exact || under_expand) {
        return Ok(None);
    }
    let reserved = reserved.merge(&p.schema());
    let (base, states) = match join(fact, &keys, &args, catalog, stats, &reserved, placement)? {
        Some(base) => {
            let states = base.schema().fields[keys.len()..].to_vec();
            (base, states)
        }
        None if cheaper => {
            // A producer can send mergeable states when the exchange can route
            // those states on the same keys. Final above the join combines states
            // for groups that occurred on more than one producer.
            // Every partial key other than a join key already comes from GROUP BY.
            // The unique Final fast path can carry a single join key through either
            // equal column. Keep Partial on the receiver so it sees the whole group.
            let keeps_join_key = || {
                let [(left, right)] = on.as_slice() else {
                    return false;
                };
                let schema = fs.merge(&ds);
                let slot = |e: &Expr| goose_ir::properties::direct_slot(e, &schema);
                let key_slots = [slot(left), slot(right)];
                groups
                    .iter()
                    .filter_map(slot)
                    .any(|i| key_slots.contains(&Some(i)))
            };
            let exchange = match fact.as_ref() {
                PhysicalPlan::Exchange {
                    input,
                    partitioning,
                } => match partitioning {
                    Partitioning::Broadcast => Some((input, partitioning)),
                    Partitioning::Hash(route, _)
                        if !args.is_empty()
                            && !keeps_join_key()
                            && route.iter().all(|key| {
                                matches!(key, Expr::Column { .. }) && keys.contains(key)
                            }) =>
                    {
                        Some((input, partitioning))
                    }
                    _ => None,
                },
                _ => None,
            };
            if let Some((input, partitioning)) = exchange {
                let (p, states) =
                    super::aggregate::partial((**input).clone(), keys, &args, Some(&reserved))?;
                (
                    PhysicalPlan::Exchange {
                        input: Box::new(p),
                        partitioning: partitioning.clone(),
                    },
                    states,
                )
            } else {
                super::aggregate::partial((**fact).clone(), keys, &args, Some(&reserved))?
            }
        }
        None => return Ok(None),
    };
    let base_schema = base.schema();
    let (left, right) = if swapped {
        (dim.clone(), Box::new(base))
    } else {
        (Box::new(base), dim.clone())
    };
    let schema = left.schema().merge(&right.schema_ref());
    let mut join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left,
        right,
        schema: schema.clone(),
        join_type: JoinType::Inner,
        on: on.clone(),
        filter: None,
        null_equals_null: Vec::new(),
        output_projection: None,
    };
    // The local partial is materialized once in either order. Reuse its keys
    // before building the dimension, then probe normally so final grouping
    // can still verify the dimension's uniqueness from the built hash table.
    if placement == AggregatePlacement::Local && !swapped {
        super::build_side::prepare_grouped_probe(&mut join, catalog, estimate.min(fact_rows));
    }
    let exprs = output_slots
        .into_iter()
        .zip(&output_groups)
        .map(|(slot, field)| {
            let expr = match slot {
                OutputSlot::FactKey(idx) => col_ref(&base_schema.fields[idx]),
                OutputSlot::Expr(e) => e,
            };
            if expr.output_name() == field.name {
                expr
            } else {
                expr.alias(&field.name)
            }
        })
        .chain(states.iter().map(col_ref))
        .collect::<Vec<_>>();
    let mut fields = Vec::with_capacity(exprs.len());
    for (expr, mut original) in exprs.iter().zip(output_groups) {
        if expr.data_type(&schema).map_err(ExecError::from)? != original.data_type {
            return Ok(None);
        }
        if !original.column_id().is_bound() {
            original = original.with_id(next_column_id());
        }
        fields.push(original);
    }
    fields.extend(states);
    Ok(Some(PhysicalPlan::Project {
        input: Box::new(join),
        exprs,
        schema: Schema::new(fields),
    }))
}

/// Aggregate a shared fact-side payload once before testing dimension predicates.
/// The final aggregate reads typed partial states positionally. A false predicate
/// therefore needs the partial state for the original ELSE branch.
fn conditional_join(
    input: &PhysicalPlan,
    groups: &[Expr],
    args: &[Expr],
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
    reserved: &Schema,
    placement: AggregatePlacement,
) -> exn::Result<Option<PhysicalPlan>, ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type: JoinType::Inner,
        ..
    } = input
    else {
        return Ok(None);
    };
    let Some((l, r)) = rows(left, catalog).zip(rows(right, catalog)) else {
        return Ok(None);
    };
    let (fact, dim) = if r > l { (right, left) } else { (left, right) };
    let fs = fact.schema();
    let ds = dim.schema();
    let mut keys = groups.to_vec();
    let mut partials = Vec::new();
    let mut widths = Vec::new();
    let mut masks = Vec::new();
    // Share COUNT(*) and repeated bound fact columns. General expression equality
    // omits binding metadata and cannot certify that two computed inputs are identical.
    let shared_key = |e: &Expr| {
        let Expr::Aggregate {
            func,
            args,
            data_type,
            ..
        } = e
        else {
            return None;
        };
        let slot = match args.as_slice() {
            [] => None,
            [arg] => Some(goose_ir::properties::column_slot(arg, &fs)?),
            _ => return None,
        };
        Some((*func, data_type.clone(), slot))
    };
    let mut partial_index = |agg: Expr| -> exn::Result<usize, ExecError> {
        if let Some(key) = shared_key(&agg) {
            if let Some(index) = partials
                .iter()
                .position(|p| shared_key(p).as_ref() == Some(&key))
            {
                return Ok(index);
            }
        }
        widths.push(AggSpec::from_expr(&agg, &fs)?.partial_fields(0).len());
        partials.push(agg);
        Ok(partials.len() - 1)
    };
    for agg in args {
        let Expr::Aggregate {
            func: func @ (AggFunc::Sum | AggFunc::Count),
            args: inputs,
            data_type,
            ..
        } = agg
        else {
            return Ok(None);
        };
        let [Expr::Case {
            operand: None,
            when_then,
            else_expr,
            data_type: case_type,
        }] = inputs.as_slice()
        else {
            return Ok(None);
        };
        let [(pred, value)] = when_then.as_slice() else {
            return Ok(None);
        };
        if pred.any_expr(&mut |e| matches!(e, Expr::Try(_) | Expr::ScalarFunction { .. }))
            || value.any_expr(&mut |e| matches!(e, Expr::Try(_) | Expr::ScalarFunction { .. }))
            || !total_argument(pred, &ds, None)
            || !total_argument(value, &fs, None)
            || value.data_type(&fs).ok().as_ref() != Some(case_type)
            || (*func == AggFunc::Sum
                && !case_type.is_signed_integer()
                && !matches!(case_type, DataType::Decimal(..)))
        {
            return Ok(None);
        }
        let null_else = match else_expr.as_deref() {
            None | Some(Expr::Literal(ScalarValue::Null(_))) => true,
            Some(Expr::Literal(v))
                if goose_ir::decimal::coefficient(v).is_some_and(|(n, _)| n == 0) =>
            {
                false
            }
            _ => return Ok(None),
        };
        let agg = |func, args, data_type| Expr::Aggregate {
            func,
            args,
            data_type,
            distinct: false,
            filter: None,
            order_by: vec![],
        };
        let i = partial_index(agg(*func, vec![value.clone()], data_type.clone()))?;
        let count = *func == AggFunc::Count;
        let population = if count && !null_else {
            Some(partial_index(agg(AggFunc::Count, vec![], DataType::Int64))?)
        } else {
            None
        };
        let k = keys.len();
        keys.push(pred.clone());
        masks.push((k, i, population, count, null_else));
    }
    let Some(stream) = join(input, &keys, &partials, catalog, stats, reserved, placement)? else {
        return Ok(None);
    };
    let schema = stream.schema();
    let mut fields = schema.fields[..groups.len()].to_vec();
    let mut exprs: Vec<_> = fields.iter().map(col_ref).collect();
    let start = |i: usize| keys.len() + widths[..i].iter().sum::<usize>();
    // Signed SUM carries the full i128 accumulator as two nullable i64 limbs.
    // A partial can exceed the SQL result range even when CASE discards it.
    // Mask every limb before the final aggregate narrows the selected sum.
    for (k, i, population, count, null_else) in masks {
        for (j, state) in schema.fields[start(i)..start(i) + widths[i]]
            .iter()
            .enumerate()
        {
            let ty = &state.data_type;
            // Wide decimal SUM stores (non-null count, low limb, high limb).
            let alternative = if let Some(pop) = population {
                col_ref(&schema.fields[start(pop)])
            } else if null_else && !count && widths[i] != 3 {
                Expr::Literal(ScalarValue::Null(ty.clone()))
            } else {
                let n = i64::from(!null_else && widths[i] == 3 && j == 0);
                Expr::Literal(ScalarValue::Int64(n).cast_to(ty).map_err(ExecError::from)?)
            };
            let id = next_column_id();
            fields.push(
                state
                    .clone()
                    .with_name(format!("__pivot_{}", fields.len()))
                    .with_id(id),
            );
            exprs.push(Expr::Case {
                operand: None,
                when_then: vec![(col_ref(&schema.fields[k]), col_ref(state))],
                else_expr: Some(Box::new(alternative)),
                data_type: ty.clone(),
            });
        }
    }
    Ok(Some(PhysicalPlan::Project {
        input: Box::new(stream),
        exprs,
        schema: Schema::new(fields),
    }))
}

pub(super) fn plan(
    input: &PhysicalPlan,
    groups: &[Expr],
    args: &[Expr],
    schema: &Schema,
    workers: usize,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> exn::Result<Option<(PhysicalPlan, HashAggMode)>, ExecError> {
    if args.is_empty()
        || args.iter().any(|e| {
            !matches!(
                e,
                Expr::Aggregate {
                    distinct: false,
                    filter: None,
                    order_by,
                    func: AggFunc::Sum
                        | AggFunc::Min
                        | AggFunc::Max
                        | AggFunc::Avg
                        | AggFunc::StddevSamp
                        | AggFunc::StddevSampCentered
                        | AggFunc::Count,
                    ..
                } if order_by.is_empty()
            )
        })
    {
        return Ok(None);
    }
    let stream = match expand(input, groups, args, catalog, stats)? {
        Some(p) => Some(p),
        None => join(
            input,
            groups,
            args,
            catalog,
            stats,
            schema,
            AggregatePlacement::for_workers(workers),
        )?,
    };
    let stream = match stream {
        None => conditional_join(
            input,
            groups,
            args,
            catalog,
            stats,
            schema,
            AggregatePlacement::for_workers(workers),
        )?,
        found => found,
    };
    let Some(mut stream) = stream else {
        return Ok(None);
    };
    let stream_schema = stream.schema();
    let keys = stream_schema
        .fields
        .iter()
        .take(groups.len())
        .map(col_ref)
        .collect::<Vec<_>>();
    if matches!(&stream, PhysicalPlan::Expand{projections,..} if crate::operators::hash_agg::rollup::prefix_chain(projections,keys.len()))
    {
        if workers == 1 {
            return Ok(Some((stream, HashAggMode::Rollup)));
        }
        let states = stream.schema();
        stream = PhysicalPlan::HashAgg {
            input: Box::new(stream),
            group_exprs: keys.clone(),
            aggr_exprs: args.to_vec(),
            mode: HashAggMode::RollupPartial(
                schema.fields[keys.len()..]
                    .iter()
                    .map(|f| f.data_type.clone())
                    .collect(),
            ),
            default_groups: vec![],
            default_key_positions: vec![],
            schema: states,
        };
    }
    Ok(Some((stream, HashAggMode::Final)))
}

/// Pushes a partial deduplication (`HashAgg(Single, aggr_exprs: [])`) below an inner dimension
/// join when `SELECT DISTINCT` projects dimension attributes over a fact table and cardinality +
/// byte-width savings beat joining the raw fact stream first.
pub(super) fn plan_distinct(
    input: &PhysicalPlan,
    workers: usize,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> exn::Result<Option<PhysicalPlan>, ExecError> {
    let schema = input.schema();
    if schema.fields.is_empty()
        || !schema
            .fields
            .iter()
            .enumerate()
            .all(|(i, f)| schema.index_of_key(&f.key()) == Some(i))
    {
        return Ok(None);
    }
    let groups: Vec<Expr> = schema.fields.iter().map(col_ref).collect();
    let candidate = join(
        input,
        &groups,
        &[],
        catalog,
        stats,
        &schema,
        AggregatePlacement::for_workers(workers),
    )?;
    Ok(candidate.filter(|plan| plan.schema() == schema))
}

#[cfg(test)]
mod tests {
    use goose_ir::lit;
    use goose_ir::BinaryOp;
    use goose_ir::ScalarFunc;

    use super::*;
    #[test]
    fn eager_exchange_routes_partial_states_only_on_retained_keys() {
        let values = |names: [&str; 2], n| PhysicalPlan::Values {
            schema: Schema::new(
                names
                    .map(|name| Field::new(name, DataType::Int64, false))
                    .to_vec(),
            ),
            rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(2)]; n],
        };
        let fact = values(["fk", "amount"], 1024);
        let dim = values(["pk", "label"], 2);
        let schema = dim.schema().merge(&fact.schema());
        let amount = col_ref(fact.schema().field(1));
        for route in [
            Partitioning::Broadcast,
            Partitioning::Hash(vec![col("fk")], 4),
            Partitioning::Hash(vec![col("amount")], 4),
        ] {
            let input = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(dim.clone()),
                right: Box::new(PhysicalPlan::Exchange {
                    input: Box::new(fact.clone()),
                    partitioning: route.clone(),
                }),
                schema: schema.clone(),
                join_type: JoinType::Inner,
                on: vec![(col("pk"), col("fk"))],
                filter: None,
                null_equals_null: vec![],
                output_projection: None,
            };
            assert!(plan(
                &input,
                &[col("label")],
                &[goose_ir::count_distinct(amount.clone())],
                &schema,
                4,
                &HashMap::new(),
                None,
            )
            .unwrap()
            .is_none());
            if route == Partitioning::Hash(vec![col("fk")], 4) {
                for retained in [col("pk"), col("fk")] {
                    let rewritten = join(
                        &input,
                        &[col("label"), retained],
                        &[goose_ir::sum(amount.clone())],
                        &HashMap::new(),
                        None,
                        &schema,
                        AggregatePlacement::Distributed,
                    )
                    .unwrap()
                    .unwrap();
                    let PhysicalPlan::Project { input, .. } = rewritten else {
                        panic!("expected eager projection")
                    };
                    let PhysicalPlan::HashJoin { right, .. } = *input else {
                        panic!("expected join")
                    };
                    assert!(matches!(*right, PhysicalPlan::HashAgg {
                        mode: HashAggMode::Partial, input, ..
                    } if matches!(*input, PhysicalPlan::Exchange { .. })));
                }
            }
            for agg in [goose_ir::avg(amount.clone()), goose_ir::sum(amount.clone())] {
                let rewritten = join(
                    &input,
                    &[col("label")],
                    &[agg],
                    &HashMap::new(),
                    None,
                    &schema,
                    AggregatePlacement::Distributed,
                )
                .unwrap()
                .unwrap();
                let PhysicalPlan::Project { input, .. } = rewritten else {
                    panic!("expected eager projection")
                };
                let PhysicalPlan::HashJoin { right, .. } = *input else {
                    panic!("expected join")
                };
                if route == Partitioning::Hash(vec![col("amount")], 4) {
                    assert!(matches!(
                        *right,
                        PhysicalPlan::HashAgg {
                            mode: HashAggMode::Partial,
                            ..
                        }
                    ));
                    continue;
                }
                let PhysicalPlan::Exchange {
                    input,
                    partitioning,
                } = *right
                else {
                    panic!("the join must receive exchanged partial states")
                };
                assert_eq!(partitioning, route);
                assert!(matches!(
                    *input,
                    PhysicalPlan::HashAgg {
                        mode: HashAggMode::Partial,
                        ..
                    }
                ));
            }
        }
    }

    #[test]
    fn eager_rollup_keeps_raw_rows_when_its_keys_already_identify_every_row() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        let source = PhysicalPlan::Scan {
            spec: TableScanSpec::new("base", schema.clone()),
        };
        let expand_input = |input| PhysicalPlan::Expand {
            input: Box::new(input),
            projections: vec![
                vec![col("k"), lit(0i64)],
                vec![lit(ScalarValue::Null(DataType::Int64)), lit(1i64)],
            ],
            schema: schema.merge(&Schema::new(vec![Field::new(
                "tag",
                DataType::Int64,
                false,
            )])),
        };
        let candidate = |input| {
            expand(
                &expand_input(input),
                &[col("k"), col("tag")],
                &[goose_ir::count(lit(1i64))],
                &HashMap::new(),
                None,
            )
            .unwrap()
        };
        assert!(candidate(source.clone()).is_some());
        assert!(candidate(PhysicalPlan::Distinct {
            input: Box::new(source),
            partial: true
        })
        .is_none());
    }

    #[test]
    fn eager_savings_depend_on_bytes_and_distinct_keys() {
        for t in [
            DataType::Utf8,
            DataType::Int64,
            DataType::Decimal(30, 2),
            DataType::Boolean,
        ] {
            let bytes = t.nominal_byte_width();
            assert!(cheaper_partial(10000., 100., 4, bytes + 4, bytes + 4));
            assert!(!cheaper_partial(10000., 10000., 4, bytes + 4, bytes + 4));
        }
        assert!(!cheaper_partial(100., 80., 8, 4, 4));
        assert!(cheaper_partial(100., 80., 8, 48, 48));
        // Under Expand, high-reduction rollup pushes down while near-unique rollup declines.
        assert!(cheaper_partial_under_expand(10_000., 1_000., 8, 48, 48, 16));
        assert!(!cheaper_partial_under_expand(
            10_000., 9_000., 8, 48, 48, 16
        ));
    }
    #[test]
    fn eager_arguments_require_total_operations_on_the_fact_schema() {
        let schema = Schema::new(vec![
            Field::new("x", DataType::Decimal(12, 2), true),
            Field::new("text", DataType::Utf8, true),
        ]);
        let divide = |right| Expr::BinaryExpr {
            left: Box::new(col("x")),
            op: BinaryOp::Div,
            right: Box::new(right),
            data_type: DataType::Float64,
        };
        assert!(total_argument(&divide(lit(2i64)), &schema, None));
        assert!(!total_argument(&divide(lit(0i64)), &schema, None));
        let wide = Schema::new(vec![Field::new("x", DataType::Decimal(38, 2), true)]);
        assert!(total_argument(&divide(lit(2i64)), &wide, None));
        assert!(!total_argument(&divide(col("x")), &schema, None));
        assert!(!total_argument(
            &goose_ir::cast(col("text"), DataType::Int64),
            &schema,
            None,
        ));
        assert!(total_argument(
            &Expr::ScalarFunction {
                func: ScalarFunc::Coalesce,
                args: vec![col("x"), lit(0i64)],
                data_type: DataType::Null,
            },
            &schema,
            None,
        ));
        assert!(!total_argument(&col("dimension_value"), &schema, None));
        assert!(!total_argument(
            &Expr::Try(Box::new(col("dimension_value"))),
            &schema,
            None,
        ));
    }
}
