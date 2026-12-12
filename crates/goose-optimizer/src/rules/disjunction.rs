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

use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::ColumnKey;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_ir::combine_conjunction;
use goose_ir::split_conjunction;
pub(crate) use goose_ir::stats::scan_bounds;
pub(super) fn side_predicate(
    expr: &Expr,
    side: &HashSet<ColumnKey>,
    other: &HashSet<ColumnKey>,
    schema: Option<&Schema>,
) -> Option<Expr> {
    let branches = goose_ir::stats::disjunction_arms(expr);
    let mut projected = Vec::new();
    for arm in branches {
        let conjuncts = split_conjunction(arm.clone())
            .into_iter()
            .filter(|c| {
                let mut refs = HashSet::new();
                c.referenced_column_keys(&mut refs);
                goose_function::expr_is_infallible(c, schema)
                    && !refs.is_empty()
                    && refs.is_subset(side)
                    && refs.is_disjoint(other)
            })
            .collect();
        let projection = combine_conjunction(conjuncts)?;
        if !projected.contains(&projection) {
            projected.push(projection);
        }
    }
    projected.into_iter().reduce(Expr::or)
}

use goose_ir::stats::column_literal;

pub(super) fn fold_equalities(left: &Expr, right: &Expr, schema: &Schema) -> Option<Expr> {
    fn terms(expr: &Expr) -> Option<(&Expr, Vec<Expr>)> {
        match expr {
            Expr::BinaryExpr {
                left,
                op: BinaryOp::Eq,
                right,
                ..
            } => {
                let (key, val) =
                    column_literal(left, right).or_else(|| column_literal(right, left))?;
                Some((key, vec![Expr::Literal(val.clone())]))
            }
            Expr::InList {
                expr,
                list,
                negated: false,
            } if matches!(expr.as_ref(), Expr::Column { .. })
                && list.iter().all(|v| matches!(v, Expr::Literal(_))) =>
            {
                Some((expr, list.clone()))
            }
            _ => None,
        }
    }
    let (key, mut list) = terms(left)?;
    let (other, rhs) = terms(right)?;
    if key != other {
        return None;
    }
    for val in rhs {
        if !list.contains(&val) {
            list.push(val);
        }
    }
    let target = key.data_type(schema).ok()?;
    if !list.iter().all(|item| matches!(item, Expr::Literal(v) if v.is_null()
            || v.data_type() == target || (v.data_type().is_integer() && target.is_integer())
            || (matches!(v.data_type(), DataType::Decimal(..)) && matches!(target, DataType::Decimal(..))))) {
        return None;
    }
    Some(Expr::InList {
        expr: Box::new(key.clone()),
        list,
        negated: false,
    })
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::LogicalPlan;
    use goose_ir::ScalarValue;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::lit;

    use super::*;
    use crate::OptimizerRule;
    use crate::PredicatePushdown;

    #[test]
    fn projected_or_is_idempotent_and_respects_outer_joins() {
        let a = col("a");
        let b = col("b");
        let pred = a
            .clone()
            .eq(lit(2i64))
            .and(b.clone().eq(lit(3i64)))
            .or(a.eq(lit(5i64)).and(b.eq(lit(7i64))));
        let scan = |key: &str| {
            LogicalPlan::TableScan(TableScanSpec::new(
                key,
                Schema::new(vec![Field::new(key, DataType::Int32, true)]),
            ))
        };
        for (jt, expected) in [
            (JoinType::Inner, [true, true]),
            (JoinType::Cross, [true, true]),
            (JoinType::Left, [true, false]),
            (JoinType::Right, [false, true]),
            (JoinType::Full, [false, false]),
        ] {
            let l = scan("a");
            let r = scan("b");
            let schema = l.schema().merge(&r.schema());
            let join = LogicalPlan::Join {
                left: Box::new(l),
                right: Box::new(r),
                join_type: jt,
                on: vec![],
                filter: None,
                schema,
            };
            let (plan, _) = PredicatePushdown
                .optimize(LogicalPlan::Filter {
                    input: Box::new(join),
                    predicate: pred.clone(),
                })
                .unwrap();
            let (again, changed) = PredicatePushdown.optimize(plan.clone()).unwrap();
            assert!(!changed && again == plan, "{jt:?} {}", plan.display_tree());
            let LogicalPlan::Filter { input, predicate } = &plan else {
                panic!()
            };
            assert_eq!(*predicate, pred);
            let LogicalPlan::Join { left, right, .. } = input.as_ref() else {
                panic!()
            };
            for (child, want) in [left.as_ref(), right.as_ref()].into_iter().zip(expected) {
                if !want {
                    assert!(matches!(child, LogicalPlan::TableScan(s) if s.filters.is_empty()));
                    continue;
                }
                let LogicalPlan::Filter {
                    input,
                    predicate: Expr::InList { .. },
                } = child
                else {
                    panic!()
                };
                let LogicalPlan::TableScan(spec) = input.as_ref() else {
                    panic!()
                };
                assert_eq!(spec.filters.len(), 3);
                assert!(
                    matches!(spec.filters[1], Expr::BinaryExpr{op:BinaryOp::GtEq,ref right,..} if matches!(**right,Expr::Literal(ScalarValue::Int32(_))))
                );
            }
        }
    }

    #[test]
    fn bounding_boxes_require_every_arm_and_lossless_coercions() {
        let schema = Schema::new(vec![
            Field::new("v", DataType::Decimal(7, 2), true),
            Field::new("i", DataType::Int32, true),
        ]);
        let dec = |v, p, s| Expr::Literal(ScalarValue::Decimal128(v, p, s));
        let in_list = |values| Expr::InList {
            expr: Box::new(col("v")),
            list: values,
            negated: false,
        };
        let pred = in_list(vec![
            dec(10000, 5, 2),
            lit(150i64),
            Expr::Literal(ScalarValue::Null(DataType::Null)),
        ]);
        let bounds = scan_bounds(&pred, &schema);
        assert_eq!(
            bounds,
            vec![
                col("v").gte(dec(10000, 7, 2)),
                col("v").lte(dec(15000, 7, 2))
            ]
        );
        assert!(scan_bounds(&in_list(vec![dec(10001, 6, 3), lit(8i64)]), &schema).is_empty());
        assert!(
            scan_bounds(&col("i").lt(lit(4i64)).or(col("v").gt(lit(3i64))), &schema).is_empty()
        );
        assert!(
            scan_bounds(
                &col("i").lt(lit(i64::MAX)).or(col("i").lt(lit(3i64))),
                &schema
            )
            .is_empty()
        );
        assert_eq!(
            scan_bounds(&col("i").lt(lit(4i64)).or(lit(7i64).gt(col("i"))), &schema),
            vec![col("i").lte(lit(7i32))]
        );
    }
}
