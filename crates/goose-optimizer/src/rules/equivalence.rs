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

//! Propagate literal comparisons, ranges and membership tests within an inner-join region.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::ColumnKey;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::expression_constant;
pub(super) use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::properties::rewrite_with_properties;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up;
use goose_ir::transform_plan_up;

use super::bindings::column_key;
use super::bindings::unalias;
use crate::OptimizerRule;

pub struct EquivalencePropagation;

fn bound(e: &Expr, s: &goose_ir::Schema) -> Option<Expr> {
    super::bindings::map_columns(e, |c| {
        Some(col_ref(&s.fields[super::bindings::slot(c, s)?]))
    })
}
fn literal(e: &Expr) -> bool {
    matches!(e, Expr::Literal(_))
}
fn constrained_column(e: &Expr) -> Option<ColumnKey> {
    match e {
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() && literal(right) => column_key(left),
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() && literal(left) => column_key(right),
        Expr::Between {
            expr, low, high, ..
        } if literal(low) && literal(high) => column_key(expr),
        Expr::InList { expr, list, .. } if list.iter().all(literal) => column_key(expr),
        Expr::IsNotNull(e) => column_key(e),
        _ => None,
    }
}

#[derive(Default)]
struct Facts {
    neighbors: BTreeMap<ColumnKey, BTreeSet<ColumnKey>>,
    predicates: Vec<Expr>,
    seen: HashSet<Expr>,
}
impl Facts {
    fn equality(&mut self, l: &Expr, r: &Expr) {
        if let (Some(l), Some(r)) = (column_key(l), column_key(r))
            && l != r
        {
            self.neighbors
                .entry(l.clone())
                .or_default()
                .insert(r.clone());
            self.neighbors.entry(r).or_default().insert(l);
        }
    }
    fn record(&mut self, p: &Expr) {
        for e in split_conjunction(p.clone()) {
            if let Expr::BinaryExpr {
                left,
                op: BinaryOp::Eq,
                right,
                ..
            } = &e
            {
                self.equality(left, right);
            }
            if self.seen.insert(e.clone()) && constrained_column(&e).is_some() {
                self.predicates.push(e);
            }
        }
    }
    fn collect(&mut self, p: &LogicalPlan) {
        match p {
            LogicalPlan::Filter { input, predicate } => {
                if let Some(pred) = bound(predicate, &input.schema()) {
                    self.record(&pred);
                }
                self.collect(input);
            }
            LogicalPlan::Join {
                left,
                right,
                join_type: JoinType::Inner | JoinType::Cross,
                on,
                filter,
                ..
            } => {
                for (a, b) in on {
                    if let (Some(a), Some(b)) =
                        (bound(a, &left.schema()), bound(b, &right.schema()))
                    {
                        self.equality(&a, &b);
                    }
                }
                if let Some(p) = filter
                    && let Some(pred) = bound(p, &left.schema().merge(&right.schema()))
                {
                    self.record(&pred);
                }
                self.collect(left);
                self.collect(right);
            }
            LogicalPlan::SubqueryAlias { input, .. } => self.collect(input),
            LogicalPlan::Project { .. } | LogicalPlan::Aggregate { .. } => {
                let schema = p.schema();
                for (i, val) in LogicalProperties::derive(p).constants {
                    let e = col_ref(schema.field(i));
                    if goose_ir::properties::column_slot(&e, &schema) == Some(i) {
                        self.record(&e.eq(lit(val)));
                    }
                }
            }
            LogicalPlan::TableScan(s) => {
                for f in &s.filters {
                    if let Some(pred) = bound(f, &s.schema) {
                        self.record(&pred);
                    }
                }
            }
            _ => {}
        }
    }
}
// Return restrictions on the rows that reach an output column. Only descend through
// operators which preserve that column's values, including nonempty grouping keys.
fn constraints(plan: &LogicalPlan, key: &ColumnKey) -> Vec<Expr> {
    let mut out = Vec::new();
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            out.extend(
                split_conjunction(predicate.clone())
                    .into_iter()
                    .filter_map(|p| bound(&p, &input.schema()))
                    .filter(|p| constrained_column(p).as_ref() == Some(key)),
            );
            out.extend(constraints(input, key));
        }
        LogicalPlan::TableScan(s) => out.extend(
            s.filters
                .iter()
                .filter_map(|p| bound(p, &s.schema))
                .filter(|p| constrained_column(p).as_ref() == Some(key)),
        ),
        LogicalPlan::SubqueryAlias { input, .. } | LogicalPlan::WithCtes { body: input, .. } => {
            out.extend(constraints(input, key))
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        }
        | LogicalPlan::Aggregate {
            input,
            group_exprs: exprs,
            schema,
            ..
        } => {
            if matches!(plan,LogicalPlan::Aggregate{default_groups,..} if !default_groups.is_empty())
            {
                return out;
            }
            if let Some(idx) = schema.index_of_key(key)
                && let Some(expr) = exprs.get(idx).map(unalias)
            {
                let target_field = schema.field(idx);
                if let Expr::Literal(val) = expr {
                    if !val.is_null()
                        && !target_field.data_type.is_float()
                        && val.data_type() == target_field.data_type
                    {
                        out.push(col_ref(target_field).eq(lit(val.clone())));
                    }
                } else if let Some(src) = column_key(expr) {
                    out.extend(
                        constraints(input, &src)
                            .into_iter()
                            .map(|p| rename_constraint(p, target_field)),
                    );
                }
            }
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            ..
        } => {
            let l = left.schema().index_of_key(key).is_some();
            let r = right.schema().index_of_key(key).is_some();
            if l && !r
                && matches!(
                    join_type,
                    JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
                )
            {
                out.extend(constraints(left, key));
            }
            if r && !l && matches!(join_type, JoinType::Inner | JoinType::Right) {
                out.extend(constraints(right, key));
            }
        }
        _ => {}
    }
    out
}
fn rename_constraint(p: Expr, target: &Field) -> Expr {
    transform_expr_up(p, &mut |e| {
        Ok(if column_key(&e).is_some() {
            Transformed::yes(col_ref(target))
        } else {
            Transformed::no(e)
        })
    })
    .unwrap()
    .data
}
fn substitute_constant_columns(
    plan: LogicalPlan,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    rewrite_with_properties(plan, &mut |mut p, children| match &mut p {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let in_consts = &children[0].constants;
            if in_consts.is_empty() {
                return Ok(Transformed::no(p));
            }
            let in_schema = input.schema();
            let mut changed = false;
            for (expr, field) in exprs.iter_mut().zip(&schema.fields) {
                let res = transform_expr_up(expr.take(), &mut |e| {
                    if let Expr::Column { .. } = &e
                        && let Some(slot) = super::bindings::slot(&e, &in_schema)
                    {
                        let in_f = in_schema.field(slot);
                        if let Some(val) = in_consts.get(&slot)
                            && val.data_type() == in_f.data_type
                        {
                            return Ok(Transformed::yes(lit(val.clone())));
                        }
                    }
                    Ok(Transformed::no(e))
                })?;
                if res.transformed {
                    changed = true;
                    *expr = if res.data.output_name() == field.name {
                        res.data
                    } else {
                        res.data.alias(&field.name)
                    };
                } else {
                    *expr = res.data;
                }
            }
            Ok(Transformed {
                data: p,
                transformed: changed,
            })
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            default_groups,
            schema,
        } if default_groups.is_empty() && group_exprs.len() >= 2 => {
            let in_consts = &children[0].constants;
            let in_schema = input.schema();
            let mut const_slots: Vec<Option<ScalarValue>> = Vec::with_capacity(group_exprs.len());
            let mut const_count = 0usize;
            for (i, g) in group_exprs.iter().enumerate() {
                let c = expression_constant(g, &in_schema, in_consts)
                    .cloned()
                    .filter(|v| v.data_type() == schema.field(i).data_type);
                if c.is_some() {
                    const_count += 1;
                }
                const_slots.push(c);
            }
            if const_count == 0 || const_count == group_exprs.len() {
                return Ok(Transformed::no(p));
            }
            let orig_schema = schema.clone();
            let mut kept_groups = Vec::with_capacity(group_exprs.len() - const_count);
            let mut kept_fields = Vec::with_capacity(orig_schema.len() - const_count);
            let mut proj_exprs = Vec::with_capacity(orig_schema.len());
            let old_groups = std::mem::take(group_exprs);
            for (i, (g, c)) in old_groups.into_iter().zip(const_slots).enumerate() {
                let orig_f = orig_schema.field(i);
                if let Some(val) = c {
                    let e = lit(val);
                    proj_exprs.push(if e.output_name() == orig_f.name {
                        e
                    } else {
                        e.alias(&orig_f.name)
                    });
                } else {
                    kept_groups.push(g);
                    kept_fields.push(orig_f.clone());
                    proj_exprs.push(col_ref(orig_f));
                }
            }
            for orig_f in &orig_schema.fields[kept_groups.len() + const_count..] {
                kept_fields.push(orig_f.clone());
                proj_exprs.push(col_ref(orig_f));
            }
            let agg = LogicalPlan::Aggregate {
                input: Box::new(input.take()),
                group_exprs: kept_groups,
                aggr_exprs: std::mem::take(aggr_exprs),
                default_groups: vec![],
                schema: Schema::new(kept_fields),
            };
            Ok(Transformed::yes(LogicalPlan::Project {
                input: Box::new(agg),
                exprs: proj_exprs,
                schema: orig_schema,
            }))
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            ..
        } if matches!(
            join_type,
            JoinType::Inner
                | JoinType::Left
                | JoinType::Right
                | JoinType::Full
                | JoinType::LeftSemi
                | JoinType::LeftAnti
        ) && on.len() >= 2 =>
        {
            let lc = &children[0].constants;
            let rc = &children[1].constants;
            if lc.is_empty() && rc.is_empty() {
                return Ok(Transformed::no(p));
            }
            let ls = left.schema();
            let rs = right.schema();
            let mut kept = Vec::with_capacity(on.len());
            let mut dropped = false;
            let orig_len = on.len();
            for (idx, pair) in std::mem::take(on).into_iter().enumerate() {
                let remaining = orig_len - idx - 1;
                let same_const = match (
                    expression_constant(&pair.0, &ls, lc),
                    expression_constant(&pair.1, &rs, rc),
                ) {
                    (Some(lv), Some(rv)) => lv == rv && lv.data_type() == rv.data_type(),
                    _ => false,
                };
                if same_const && kept.len() + remaining >= 1 {
                    dropped = true;
                } else {
                    kept.push(pair);
                }
            }
            *on = kept;
            Ok(Transformed {
                data: p,
                transformed: dropped,
            })
        }
        _ => Ok(Transformed::no(p)),
    })
}

fn propagate_key_bounds(
    source: &LogicalPlan,
    target: &mut LogicalPlan,
    on: &[(Expr, Expr)],
    reverse: bool,
) -> Result<bool, goose_ir::IrError> {
    let mut changed = false;
    let (src_schema, dst_schema) = (source.schema(), target.schema());
    for (a, b) in on {
        let (from, to) = if reverse { (b, a) } else { (a, b) };
        let (Some(li), Some(ri)) = (
            super::bindings::slot(from, &src_schema),
            super::bindings::slot(to, &dst_schema),
        ) else {
            continue;
        };
        let (lf, rf) = (src_schema.field(li), dst_schema.field(ri));
        if lf.data_type != rf.data_type {
            continue;
        }
        let (lk, rk) = (lf.key(), rf.key());
        for predicate in constraints(source, &lk) {
            let implied = rename_constraint(predicate, rf);
            if !constraints(target, &rk).contains(&implied) {
                changed |= super::predicate_pushdown::push_implied(target, implied)?;
            }
        }
    }
    Ok(changed)
}

impl OptimizerRule for EquivalencePropagation {
    fn name(&self) -> &'static str {
        "EquivalencePropagation"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let changed = transform_plan_up(plan, &mut |mut p| {
            let changed = match &mut p {
                LogicalPlan::Join {
                    join_type: JoinType::Right,
                    left,
                    right,
                    on,
                    ..
                } => Some(propagate_key_bounds(right, left, on, true)?),
                LogicalPlan::Join {
                    join_type: JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti,
                    left,
                    right,
                    on,
                    ..
                }
                | LogicalPlan::AsofJoin {
                    left, right, on, ..
                } => Some(propagate_key_bounds(left, right, on, false)?),
                _ => None,
            };
            if let Some(transformed) = changed {
                return Ok(Transformed {
                    data: p,
                    transformed,
                });
            }
            if !matches!(
                p,
                LogicalPlan::Filter { .. }
                    | LogicalPlan::Join {
                        join_type: JoinType::Inner | JoinType::Cross,
                        ..
                    }
            ) {
                return Ok(Transformed::no(p));
            }
            let mut facts = Facts::default();
            facts.collect(&p);
            if facts.neighbors.is_empty() || facts.predicates.is_empty() {
                return Ok(Transformed::no(p));
            }
            let schema = p.schema();
            let mut inferred = vec![];
            for predicate in facts.predicates {
                let source = constrained_column(&predicate).unwrap();
                let Some(src_idx) = schema.index_of_key(&source) else {
                    continue;
                };
                let field = schema.field(src_idx);
                if super::bindings::slot(&col_ref(field), &schema).is_none() {
                    continue;
                }
                let mut queue = vec![source.clone()];
                let mut seen = BTreeSet::from([source.clone()]);
                while let Some(key) = queue.pop() {
                    for target in facts.neighbors.get(&key).into_iter().flatten() {
                        // A chain through a lossy coercion does not imply exact literal bounds.
                        let Some(target_idx) = schema.index_of_key(target) else {
                            continue;
                        };
                        let target_field = schema.field(target_idx);
                        if target_field.data_type != field.data_type
                            || super::bindings::slot(&col_ref(target_field), &schema).is_none()
                            || !seen.insert(target.clone())
                        {
                            continue;
                        }
                        queue.push(target.clone());
                        let rewrite = transform_expr_up(predicate.clone(), &mut |e| {
                            if column_key(&e).as_ref() == Some(&source) {
                                Ok(Transformed::yes(col_ref(target_field)))
                            } else {
                                Ok(Transformed::no(e))
                            }
                        })?
                        .data;
                        if facts.seen.insert(rewrite.clone()) {
                            inferred.push(rewrite);
                        }
                    }
                }
            }
            match combine_conjunction(inferred) {
                Some(predicate) => Ok(Transformed::yes(LogicalPlan::Filter {
                    input: Box::new(p),
                    predicate,
                })),
                None => Ok(Transformed::no(p)),
            }
        })?;
        let substituted = substitute_constant_columns(changed.data)?;
        Ok((
            substituted.data,
            changed.transformed || substituted.transformed,
        ))
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::lit;

    use super::*;
    #[test]
    fn propagates_preserved_keys_through_inner_joins_and_onto_the_optional_input() {
        let scan = |name: &str| {
            LogicalPlan::TableScan(TableScanSpec::new(
                name,
                Schema::new(vec![Field::new(name, DataType::Int64, true)]),
            ))
        };
        let join = |a: LogicalPlan, b: LogicalPlan, key: &str, to: &str, ty| LogicalPlan::Join {
            schema: a.schema().merge(&b.schema()),
            left: Box::new(a),
            right: Box::new(b),
            on: vec![(col(key), col(to))],
            join_type: ty,
            filter: None,
        };
        let input = join(
            join(
                join(scan("a"), scan("b"), "a", "b", JoinType::Inner),
                scan("c"),
                "b",
                "c",
                JoinType::Inner,
            ),
            scan("d"),
            "c",
            "d",
            JoinType::Left,
        );
        let pred = col("a").gt(lit(5i64)).and(Expr::InList {
            expr: Box::new(col("a")),
            list: vec![lit(6i64), lit(9i64)],
            negated: false,
        });
        let plan = crate::Optimizer::new()
            .optimize(LogicalPlan::Filter {
                input: Box::new(input),
                predicate: pred,
            })
            .unwrap();
        fn verify(plan: &LogicalPlan) {
            if let LogicalPlan::TableScan(spec) = plan {
                assert!(spec.filters.contains(&col(&spec.table_name).gt(lit(5i64))));
                assert!(
                    spec.filters
                        .iter()
                        .any(|e| matches!(e, Expr::InList { .. }))
                );
            }
            for child in plan.children() {
                verify(child);
            }
        }
        verify(&plan);
    }

    #[test]
    fn substitutes_constant_dimension_column_and_drops_constant_group_and_join_keys() {
        let fact = LogicalPlan::TableScan(TableScanSpec::new(
            "sales",
            Schema::new(vec![
                Field::new("s_date_sk", DataType::Int32, false),
                Field::new("s_item_sk", DataType::Int32, false),
                Field::new("s_amt", DataType::Int64, false),
            ]),
        ));
        let dim = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "date_dim",
                Schema::new(vec![
                    Field::new("d_date_sk", DataType::Int32, false),
                    Field::new("d_year", DataType::Int32, false),
                ]),
            ))),
            predicate: col("d_year").eq(lit(2000i32)),
        };
        let joined = LogicalPlan::Join {
            schema: fact.schema().merge(&dim.schema()),
            left: Box::new(fact),
            right: Box::new(dim),
            on: vec![(col("s_date_sk"), col("d_date_sk"))],
            join_type: JoinType::Inner,
            filter: None,
        };
        let agg = LogicalPlan::Aggregate {
            input: Box::new(joined),
            group_exprs: vec![col("d_year"), col("s_item_sk")],
            aggr_exprs: vec![goose_ir::sum(col("s_amt"))],
            default_groups: vec![],
            schema: Schema::new(vec![
                Field::new("d_year", DataType::Int32, false),
                Field::new("s_item_sk", DataType::Int32, false),
                Field::new("SUM(s_amt)", DataType::Int64, true),
            ]),
        };
        let optimized = crate::Optimizer::new().optimize(agg).unwrap();
        let mut saw_agg = false;
        let mut saw_const_year = false;
        fn walk(p: &LogicalPlan, saw_agg: &mut bool, saw_const_year: &mut bool) {
            match p {
                LogicalPlan::Aggregate { group_exprs, .. } => {
                    *saw_agg = true;
                    assert_eq!(
                        group_exprs.len(),
                        1,
                        "constant d_year group key must be dropped"
                    );
                }
                LogicalPlan::Project { exprs, .. }
                    if exprs
                        .iter()
                        .any(|e| matches!(unalias(e), Expr::Literal(ScalarValue::Int32(2000)))) =>
                {
                    *saw_const_year = true;
                }
                _ => {}
            }
            for c in p.children() {
                walk(c, saw_agg, saw_const_year);
            }
        }
        walk(&optimized, &mut saw_agg, &mut saw_const_year);
        assert!(saw_agg);
        assert!(saw_const_year);
    }
}
