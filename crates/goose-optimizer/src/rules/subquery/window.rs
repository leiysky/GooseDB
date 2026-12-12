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

//! Share aggregate inputs when a scalar subquery can use a whole-partition window.
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::next_column_id;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::split_conjunction;

use super::super::bindings::canonical;
use super::super::bindings::map_columns;
use super::super::bindings::slot;
use super::super::bindings::total;
use super::super::bindings::unalias;
use super::Rewrite;

// Translate the scalar's projection chain into one expression over its aggregate row.
fn scalar_aggregate(mut plan: &LogicalPlan) -> Option<(&LogicalPlan, Expr)> {
    let schema = plan.schema();
    let [field] = schema.fields.as_slice() else {
        return None;
    };
    let mut value = col_ref(field);
    while let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = plan
    {
        value = map_columns(&value, |c| {
            Some(unalias(exprs.get(slot(c, schema)?)?).clone())
        })?;
        plan = input;
    }
    matches!(plan, LogicalPlan::Aggregate { group_exprs, default_groups, .. }
        if group_exprs.is_empty() && default_groups.is_empty())
    .then_some((plan, value))
}

impl Rewrite {
    fn append_window(&mut self, input: &mut LogicalPlan, mut window: WindowExpr) -> Option<Expr> {
        window.output_name = self.fresh();
        let mut schema =
            WindowExpr::stage_schema(std::slice::from_ref(&window), None, &input.schema()).ok()?;
        let field = schema.fields.last_mut()?;
        field.id = Some(next_column_id());
        let value = col_ref(field);
        *input = LogicalPlan::Window {
            input: Box::new(input.take()),
            window_exprs: vec![window],
            partition_limit: None,
            schema,
        };
        Some(value)
    }

    pub(super) fn scalar_window(
        &mut self,
        outer: &mut LogicalPlan,
        subquery: &LogicalPlan,
    ) -> Option<Expr> {
        let (aggregate, post) = scalar_aggregate(subquery)?;
        let post = super::super::constant_folding::fold_expr(post, &aggregate.schema())
            .ok()?
            .data;
        if super::has_parent_reference(aggregate) {
            return self.correlated_window(outer, aggregate, &post);
        }
        let LogicalPlan::Aggregate {
            input: scalar_input,
            aggr_exprs,
            schema: scalar_schema,
            ..
        } = aggregate
        else {
            return None;
        };
        let [agg] = aggr_exprs.as_slice() else {
            return None;
        };
        let Expr::Aggregate {
            func,
            args,
            distinct: false,
            filter: None,
            order_by,
            data_type,
        } = unalias(agg)
        else {
            return None;
        };
        if !order_by.is_empty() || data_type.is_float() {
            return None;
        }
        let LogicalPlan::Aggregate {
            input: group_input,
            group_exprs,
            aggr_exprs: grouped,
            default_groups,
            schema,
        } = outer
        else {
            return None;
        };
        if group_exprs.is_empty()
            || !default_groups.is_empty()
            || !repeatable_input(group_input)
            || !repeatable_input(scalar_input)
            || canonical(group_input)? != canonical(scalar_input)?
        {
            return None;
        }
        // Both aggregates read the same bag. The group result has already checked each
        // partial value. Regroup exact sums/extrema without changing their SQL type.
        let group_source = group_input.schema();
        let scalar_source = scalar_input.schema();
        let translated = map_columns(agg, |c| {
            Some(col_ref(group_source.fields.get(slot(c, &scalar_source)?)?))
        })?;
        let idx = grouped
            .iter()
            .position(|a| unalias(a) == unalias(&translated))?;
        let func = match func {
            AggFunc::Sum
                if data_type.is_integer()
                    || matches!(data_type, goose_ir::DataType::Decimal(..)) =>
            {
                WindowFunc::Sum
            }
            AggFunc::Min => WindowFunc::Min,
            AggFunc::Max => WindowFunc::Max,
            _ => return None,
        };
        if args.len() != 1 {
            return None;
        }
        let arg = col_ref(schema.fields.get(group_exprs.len() + idx)?);
        // A global aggregate still runs its scalar projection on empty input. Only
        // fuse strict projections that propagate its NULL without raising an error.
        if !strict_scalar(&post, scalar_schema) {
            return None;
        }
        let window = row_window(func, vec![arg], vec![], data_type.clone());
        let value = self.append_window(outer, window)?;
        map_columns(&post, |_| Some(value.clone()))
    }
}

fn strict_scalar(expr: &Expr, schema: &goose_ir::Schema) -> bool {
    match unalias(expr) {
        e @ Expr::Column { .. } => slot(e, schema) == Some(0),
        Expr::Cast { expr, .. } => strict_scalar(expr, schema),
        Expr::BinaryExpr {
            left,
            right,
            op: BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div,
            ..
        } => {
            (matches!(right.as_ref(), Expr::Literal(_)) && strict_scalar(left, schema))
                || (matches!(left.as_ref(), Expr::Literal(_)) && strict_scalar(right, schema))
        }
        _ => false,
    }
}

// A bag of inner joins and predicates. Alias nodes are relation boundaries: their
// output IDs and positions, not the spelling of column names, define the binding.
#[derive(Default)]
struct JoinBag<'a> {
    inputs: Vec<&'a LogicalPlan>,
    predicates: Vec<Expr>,
}

impl<'a> JoinBag<'a> {
    fn collect(&mut self, plan: &'a LogicalPlan) -> Option<()> {
        match plan {
            LogicalPlan::Join {
                join_type: JoinType::Cross | JoinType::Inner,
                left,
                right,
                on,
                filter,
                schema,
            } => {
                if schema != &left.schema().merge(&right.schema()) {
                    return None;
                }
                self.collect(left)?;
                self.collect(right)?;
                self.predicates
                    .extend(on.iter().map(|(l, r)| l.clone().eq(r.clone())));
                if let Some(f) = filter {
                    self.predicates.extend(split_conjunction(f.clone()));
                }
            }
            LogicalPlan::Filter { input, predicate } => {
                self.collect(input)?;
                self.predicates.extend(split_conjunction(predicate.clone()));
            }
            LogicalPlan::TableScan(_)
            | LogicalPlan::CteRef { .. }
            | LogicalPlan::SubqueryAlias { .. } => self.inputs.push(plan),
            _ => return None,
        }
        Some(())
    }
}

fn same_equality(expr: &Expr, a: &Expr, b: &Expr) -> bool {
    matches!(expr, Expr::BinaryExpr { left, right, op: BinaryOp::Eq, .. } if (left.as_ref() == a && right.as_ref() == b) || (left.as_ref() == b && right.as_ref() == a))
}

fn bound_column<'a>(c: &Expr, schema: &'a Schema) -> Option<&'a goose_ir::Field> {
    let Expr::Column { id, .. } = c else {
        return None;
    };
    let field = schema.fields.get(slot(c, schema)?)?;
    (field.id == Some(*id)).then_some(field)
}

fn row_window(
    func: WindowFunc,
    args: Vec<Expr>,
    partition_by: Vec<Expr>,
    data_type: DataType,
) -> WindowExpr {
    WindowExpr {
        func,
        args,
        partition_by,
        data_type,
        order_by: Vec::new(),
        frame: None,
        filter: None,
        output_name: String::new(),
    }
}

impl Rewrite {
    fn correlated_window(
        &mut self,
        outer: &mut LogicalPlan,
        aggregate: &LogicalPlan,
        post: &Expr,
    ) -> Option<Expr> {
        let LogicalPlan::Aggregate {
            input,
            aggr_exprs,
            schema,
            ..
        } = aggregate
        else {
            return None;
        };
        let [agg] = aggr_exprs.as_slice() else {
            return None;
        };
        let Expr::Aggregate {
            func,
            args,
            distinct: false,
            order_by,
            filter,
            data_type,
        } = unalias(agg)
        else {
            return None;
        };
        let func = match func {
            AggFunc::Count => WindowFunc::Count,
            AggFunc::Sum => WindowFunc::Sum,
            AggFunc::Avg => WindowFunc::Avg,
            AggFunc::Min => WindowFunc::Min,
            AggFunc::Max => WindowFunc::Max,
            _ => return None,
        };
        if !order_by.is_empty() || !strict_scalar(post, schema) {
            return None;
        }
        let mut inner = JoinBag::default();
        inner.collect(input)?;
        let mut outer_bag = JoinBag::default();
        outer_bag.collect(outer)?;
        let mut mapping = HashMap::new();
        let mut matched = HashSet::new();
        let outer_keys = outer_bag
            .inputs
            .iter()
            .map(|p| canonical(p))
            .collect::<Option<Vec<_>>>()?;
        for source in inner.inputs {
            if !repeatable_input(source) {
                return None;
            }
            let key = canonical(source)?;
            let mut matches = outer_keys.iter().enumerate().filter(|(_, k)| **k == key);
            let (i, _) = matches.next()?;
            if matches.next().is_some() || !matched.insert(i) {
                return None;
            }
            let schema = outer_bag.inputs[i].schema();
            for (from, to) in source.schema().fields.iter().zip(&schema.fields) {
                if from.id.is_none()
                    || to.id.is_none()
                    || from.data_type != to.data_type
                    || mapping.insert(from.id?, col_ref(to)).is_some()
                {
                    return None;
                }
            }
        }
        let remap = |expr: &Expr| {
            map_columns(expr, |c| match c {
                Expr::Column { id, .. } => mapping.get(id).cloned(),
                _ => None,
            })
        };
        let os = outer.schema();
        let normalize = |expr: &Expr| map_columns(expr, |c| Some(col_ref(bound_column(c, &os)?)));
        let outer_predicates = outer_bag
            .predicates
            .iter()
            .map(normalize)
            .collect::<Option<Vec<_>>>()?;
        if !outer_predicates.iter().all(|e| total(e, &os)) {
            return None;
        }
        let mut partition = vec![];
        let mut filters = vec![];
        let mut shared = Vec::new();
        for p in &inner.predicates {
            if let Some((outer_key, op, inner_key)) = super::correlation_key(p) {
                let outer_key = normalize(&super::bind_outer(outer_key).ok()?)?;
                let key = remap(&inner_key)?;
                let i = slot(&key, &os)?;
                if !is_substitutable_eq_type(&os.field(i).data_type)
                    || outer_key.get_type() != key.get_type()
                    || bound_column(&outer_key, &os).is_none()
                    || (key != outer_key
                        && !outer_predicates
                            .iter()
                            .any(|p| same_equality(p, &key, &outer_key)))
                {
                    return None;
                }
                if op == BinaryOp::Eq && os.field(i).nullable {
                    filters.push(goose_ir::is_not_null(key.clone()));
                }
                partition.push(key);
            } else {
                let p = remap(p)?;
                if !total(&p, &os) {
                    return None;
                }
                if outer_predicates.contains(&p) {
                    shared.push(p);
                } else {
                    filters.push(p);
                }
            }
        }
        if partition.is_empty() {
            return None;
        }
        let args = args.iter().map(remap).collect::<Option<Vec<_>>>()?;
        // Integer AVG in HashAgg accumulates floating values incrementally, while
        // Window uses a widened integer sum. Only decimal AVG shares an exact fold.
        if func == WindowFunc::Avg && !matches!(args.first()?.get_type(), DataType::Decimal(..)) {
            return None;
        }
        if !args.iter().all(|arg| {
            total(arg, &os) && !arg.get_type().is_float() && arg.get_type() != DataType::Variant
        }) {
            return None;
        }
        if let Some(f) = filter {
            let f = remap(f)?;
            if !total(&f, &os) {
                return None;
            }
            filters.push(f);
        }
        // Every extra outer predicate must keep or discard the *whole* common
        // partition for each combination of additional dimension rows.
        let extra = outer_bag
            .inputs
            .iter()
            .enumerate()
            .filter(|(i, _)| !matched.contains(i))
            .map(|(_, p)| p.schema())
            .collect::<Vec<_>>();
        for p in &outer_predicates {
            if !shared.contains(p) {
                map_columns(p, |c| {
                    (partition.contains(c) || extra.iter().any(|s| bound_column(c, s).is_some()))
                        .then(|| c.clone())
                })?;
            }
        }
        let mut candidate = outer.clone();
        if !extra.is_empty() && !matches!(func, WindowFunc::Min | WindowFunc::Max) {
            // Repeated dimension rows multiply SUM and COUNT and can change the
            // rounding of AVG. An ordinal distinguishes their original identities.
            let [dim] = extra.as_slice() else {
                return None;
            };
            let own = outer_predicates
                .iter()
                .filter(|p| map_columns(p, |c| bound_column(c, dim).map(|_| c.clone())).is_some())
                .cloned()
                .collect();
            partition.push(self.tag_dimension(&mut candidate, dim, own)?);
        }
        let mut window = row_window(func, args, partition, data_type.clone());
        window.filter = combine_conjunction(filters).map(Box::new);
        let value = self.append_window(&mut candidate, window)?;
        let post = map_columns(post, |_| Some(value.clone()))?;
        *outer = candidate;
        Some(post)
    }

    fn tag_dimension(
        &mut self,
        plan: &mut LogicalPlan,
        dim: &Schema,
        predicates: Vec<Expr>,
    ) -> Option<Expr> {
        match plan {
            LogicalPlan::Filter { input, .. } => self.tag_dimension(input, dim, predicates),
            LogicalPlan::Join {
                left,
                right,
                schema,
                ..
            } => {
                let id = dim.fields.first()?.id?;
                let branch = if left.schema().fields.iter().any(|f| f.id == Some(id)) {
                    &mut *left
                } else {
                    &mut *right
                };
                let ordinal = self.tag_dimension(branch, dim, predicates)?;
                *schema = left.schema().merge(&right.schema());
                Some(ordinal)
            }
            _ if plan.schema() == *dim => {
                *plan = super::super::bindings::wrap_filter(plan.take(), predicates);
                self.append_window(
                    plan,
                    row_window(WindowFunc::RowNumber, vec![], vec![], DataType::Int64),
                )
            }
            _ => None,
        }
    }
}

// Materializing two independent ordinal or truncated subqueries can produce
// different bags even when their typed plans compare equal.
fn repeatable_input(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(scan) => scan.limit.is_none(),
        LogicalPlan::CteRef { .. }
        | LogicalPlan::Values { .. }
        | LogicalPlan::EmptyRelation { .. } => true,
        LogicalPlan::SubqueryAlias { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. } => repeatable_input(input),
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Cross | JoinType::Inner,
            ..
        } => repeatable_input(left) && repeatable_input(right),
        _ => false,
    }
}
