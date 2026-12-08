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

use goose_function::FuncRegistry;
use goose_ir::transform_expr_up;
use goose_ir::transform_plan_exprs;
use goose_ir::transform_plan_up;
use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Transformed;
use goose_ir::UnaryOp;

use crate::OptimizerRule;

/// Evaluates constant expressions via 1-row `FuncRegistry` evaluation and simplifies
/// boolean/arithmetic algebraic identities.
pub struct ConstantFolding;

impl OptimizerRule for ConstantFolding {
    fn name(&self) -> &'static str {
        "ConstantFolding"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let res = transform_plan_up(plan, &mut |node| {
            let mut cached_schema: Option<goose_ir::Schema> = None;
            let input_schema = || -> goose_ir::Schema {
                let inputs = node.children();
                match inputs.as_slice() {
                    [] => node.schema(),
                    [one] => one.schema(),
                    [left, right] => left.schema().merge(&right.schema()),
                    _ => node.schema(),
                }
            };
            if matches!(
                node,
                LogicalPlan::Limit { .. }
                    | LogicalPlan::Distinct { .. }
                    | LogicalPlan::WithCtes { .. }
                    | LogicalPlan::CteRef { .. }
                    | LogicalPlan::SubqueryAlias { .. }
                    | LogicalPlan::Union { .. }
                    | LogicalPlan::SetOperation { .. }
                    | LogicalPlan::Sink { .. }
            ) {
                return Ok(Transformed::no(node));
            }
            let schema = cached_schema.get_or_insert_with(input_schema).clone();
            let expr_res = transform_plan_exprs(node, &mut |expr| fold_expr(expr, &schema))?;
            Ok(expr_res)
        })?;
        Ok((res.data, res.transformed))
    }
}

fn fold_bounded(reg: &FuncRegistry, node: &Expr) -> Option<ScalarValue> {
    fn small(value: &ScalarValue) -> bool {
        match value {
            ScalarValue::Utf8(text) => text.len() <= goose_vector::MAX_STRING_BYTES,
            ScalarValue::Variant(value) => value.as_bytes().len() <= goose_vector::MAX_STRING_BYTES,
            _ => true,
        }
    }
    let children: &[&Expr] = match node {
        Expr::BinaryExpr { left, right, .. } => &[left, right],
        Expr::UnaryExpr { expr, .. } | Expr::Cast { expr, .. } | Expr::TryCast { expr, .. } => {
            &[expr]
        }
        Expr::ScalarFunction { args, .. } => {
            let safe = args
                .iter()
                .all(|arg| matches!(arg, Expr::Literal(value) if small(value)));
            return safe
                .then(|| reg.eval_constant_expr(node).filter(small))
                .flatten();
        }
        Expr::InList { expr, list, .. } => {
            let safe = matches!(expr.as_ref(), Expr::Literal(value) if small(value))
                && list
                    .iter()
                    .all(|item| matches!(item, Expr::Literal(value) if small(value)));
            return safe
                .then(|| reg.eval_constant_expr(node).filter(small))
                .flatten();
        }
        _ => &[],
    };
    if children
        .iter()
        .all(|child| matches!(child, Expr::Literal(value) if small(value)))
    {
        reg.eval_constant_expr(node).filter(small)
    } else {
        None
    }
}

fn try_fold_literal_node(reg: &FuncRegistry, node: &Expr, all_literals: bool) -> Option<Expr> {
    all_literals
        .then(|| fold_bounded(reg, node).map(Expr::Literal))
        .flatten()
}

/// Folds `x AND TRUE`, `x OR FALSE` and their absorbing counterparts. AND and OR
/// evaluate left to right, so `x AND FALSE` folds to FALSE only when `x` cannot fail.
fn fold_boolean_identity(
    op: BinaryOp,
    left: &mut Expr,
    right: &mut Expr,
    schema: &goose_ir::Schema,
) -> Option<Expr> {
    let (identity, absorb) = match op {
        BinaryOp::And => (true, false),
        BinaryOp::Or => (false, true),
        _ => return None,
    };
    if matches!(right, Expr::Literal(ScalarValue::Boolean(b)) if *b == identity) {
        return Some(left.take());
    }
    if matches!(left, Expr::Literal(ScalarValue::Boolean(b)) if *b == identity) {
        return Some(right.take());
    }
    if matches!(left, Expr::Literal(ScalarValue::Boolean(b)) if *b == absorb)
        || (matches!(right, Expr::Literal(ScalarValue::Boolean(b)) if *b == absorb)
            && goose_function::expr_is_infallible(left, Some(schema)))
    {
        return Some(Expr::Literal(ScalarValue::Boolean(absorb)));
    }
    None
}

pub(super) fn fold_expr(
    expr: Expr,
    schema: &goose_ir::Schema,
) -> Result<Transformed<Expr>, goose_ir::IrError> {
    let reg = FuncRegistry::get();
    transform_expr_up(expr, &mut |mut node| {
        let all_lit = match &node {
            Expr::BinaryExpr { left, right, .. } => matches!(
                (left.as_ref(), right.as_ref()),
                (Expr::Literal(_), Expr::Literal(_))
            ),
            Expr::UnaryExpr { expr: inner, .. }
            | Expr::Cast { expr: inner, .. }
            | Expr::TryCast { expr: inner, .. } => matches!(inner.as_ref(), Expr::Literal(_)),
            Expr::Try(inner) => !inner.any_expr(&mut |expr| {
                matches!(expr, Expr::Literal(value)
                    if matches!(value, ScalarValue::Utf8(text) if text.len() > goose_vector::MAX_STRING_BYTES)
                    || matches!(value, ScalarValue::Variant(value) if value.as_bytes().len() > goose_vector::MAX_STRING_BYTES))
            }),
            Expr::ScalarFunction { args, .. } => {
                !args.is_empty() && args.iter().all(|a| matches!(a, Expr::Literal(_)))
            }
            Expr::InList { expr, list, .. } => {
                !list.is_empty()
                    && matches!(expr.as_ref(), Expr::Literal(_))
                    && list.iter().all(|item| matches!(item, Expr::Literal(_)))
            }
            _ => false,
        };
        if let Some(folded) = try_fold_literal_node(reg, &node, all_lit) {
            return Ok(Transformed::yes(folded));
        }
        match &mut node {
            Expr::BinaryExpr {
                left, op, right, ..
            } => {
                if all_lit {
                    return Ok(Transformed::no(node));
                }
                // Algebraic & 3-valued boolean identities
                if let Some(folded) = fold_boolean_identity(*op, left, right, schema) {
                    return Ok(Transformed::yes(folded));
                }
                if matches!(*op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) {
                    let op = *op;
                    let identity = if op == BinaryOp::Mul {
                        is_one_lit
                    } else {
                        is_zero_lit
                    };
                    let operand_is_left = if identity(right) {
                        Some(true)
                    } else if op != BinaryOp::Sub && identity(left) {
                        Some(false)
                    } else {
                        None
                    };
                    if let (Some(is_left), Ok(left_type), Ok(right_type)) = (
                        operand_is_left,
                        left.data_type(schema),
                        right.data_type(schema),
                    ) {
                        let result_type =
                            goose_ir::decimal::arithmetic_type(&left_type, op, &right_type);
                        let operand_type = if is_left { &left_type } else { &right_type };
                        // `-0.0 + 0` is `+0.0`, so a float sum keeps its zero operand.
                        let signed_zero = op == BinaryOp::Add && operand_type.is_float();
                        if result_type.as_ref() == Some(operand_type) && !signed_zero {
                            return Ok(Transformed::yes(if is_left {
                                left.take()
                            } else {
                                right.take()
                            }));
                        }
                    }
                }
                Ok(Transformed::no(node))
            }
            Expr::UnaryExpr {
                op, expr: inner, ..
            } => {
                if let (
                    UnaryOp::Not,
                    Expr::UnaryExpr {
                        op: UnaryOp::Not,
                        expr: double_inner,
                        ..
                    },
                ) = (*op, inner.as_mut())
                {
                    return Ok(Transformed::yes(double_inner.take()));
                }
                Ok(Transformed::no(node))
            }
            Expr::IsNull(inner) => {
                if let Expr::Literal(v) = inner.as_ref() {
                    return Ok(Transformed::yes(Expr::Literal(ScalarValue::Boolean(
                        v.is_null(),
                    ))));
                }
                Ok(Transformed::no(node))
            }
            Expr::IsNotNull(inner) => {
                if let Expr::Literal(v) = inner.as_ref() {
                    return Ok(Transformed::yes(Expr::Literal(ScalarValue::Boolean(
                        !v.is_null(),
                    ))));
                }
                Ok(Transformed::no(node))
            }
            _ => Ok(Transformed::no(node)),
        }
    })
}

fn is_zero_lit(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Literal(ScalarValue::Int32(0) | ScalarValue::Int64(0))
    )
}

fn is_one_lit(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Literal(ScalarValue::Int32(1) | ScalarValue::Int64(1))
    )
}

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;

    use super::*;

    fn lit_str(s: &str) -> Expr {
        Expr::Literal(ScalarValue::Utf8(s.into()))
    }

    fn lit_i32(v: i32) -> Expr {
        Expr::Literal(ScalarValue::Int32(v))
    }

    fn fold(expr: Expr, schema: &Schema) -> Expr {
        fold_expr(expr, schema).unwrap().data
    }

    #[test]
    fn folding_preserves_short_circuit_errors_and_signed_zero() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("x", DataType::Float64, true),
        ]);
        let a = goose_ir::col_typed(None, "a", DataType::Int64);
        let x = goose_ir::col_typed(None, "x", DataType::Float64);
        let falsy = || Expr::Literal(ScalarValue::Boolean(false));
        let truthy = || Expr::Literal(ScalarValue::Boolean(true));

        // `1 / a > 1` runs before the FALSE on its right, so its error must remain.
        let ratio = goose_ir::binary(lit_i32(1), BinaryOp::Div, a.clone()).gt(lit_i32(1));
        for kept in [ratio.clone().and(falsy()), ratio.clone().or(truthy())] {
            assert_eq!(fold(kept.clone(), &schema), kept);
        }
        assert_eq!(fold(falsy().and(ratio.clone()), &schema), falsy());
        assert_eq!(fold(truthy().or(ratio), &schema), truthy());
        assert_eq!(
            fold(a.clone().gt(lit_i32(0)).and(falsy()), &schema),
            falsy()
        );

        // `-0.0 + 0` is `+0.0`; subtraction and multiplication keep the operand.
        let zero = Expr::Literal(ScalarValue::Int64(0));
        let one = Expr::Literal(ScalarValue::Int64(1));
        for sum in [x.clone() + zero.clone(), zero.clone() + x.clone()] {
            assert_eq!(fold(sum.clone(), &schema), sum);
        }
        assert_eq!(fold(x.clone() - zero, &schema), x);
        assert_eq!(fold(x.clone() * one, &schema), x);
        assert_eq!(
            fold(a.clone() + Expr::Literal(ScalarValue::Int64(0)), &schema),
            a
        );
    }

    #[test]
    fn folds_literal_in_list_with_three_valued_null_semantics() {
        let schema = Schema::new(vec![Field::new("x", DataType::Int32, true)]);
        let null_str = Expr::Literal(ScalarValue::Null(DataType::Utf8));
        let null_i32 = Expr::Literal(ScalarValue::Null(DataType::Int32));

        // 1. Literal hit & miss (IN / NOT IN).
        assert_eq!(
            fold(
                Expr::InList {
                    expr: Box::new(lit_str("s")),
                    list: vec![lit_str("s"), lit_str("w")],
                    negated: false,
                },
                &schema,
            ),
            Expr::Literal(ScalarValue::Boolean(true))
        );
        assert_eq!(
            fold(
                Expr::InList {
                    expr: Box::new(lit_str("x")),
                    list: vec![lit_str("s"), lit_str("w")],
                    negated: false,
                },
                &schema,
            ),
            Expr::Literal(ScalarValue::Boolean(false))
        );
        assert_eq!(
            fold(
                Expr::InList {
                    expr: Box::new(lit_str("s")),
                    list: vec![lit_str("s"), lit_str("w")],
                    negated: true,
                },
                &schema,
            ),
            Expr::Literal(ScalarValue::Boolean(false))
        );
        assert_eq!(
            fold(
                Expr::InList {
                    expr: Box::new(lit_str("x")),
                    list: vec![lit_str("s"), lit_str("w")],
                    negated: true,
                },
                &schema,
            ),
            Expr::Literal(ScalarValue::Boolean(true))
        );

        // 2. NULL lhs -> NULL for both IN and NOT IN.
        for negated in [false, true] {
            assert_eq!(
                fold(
                    Expr::InList {
                        expr: Box::new(null_str.clone()),
                        list: vec![lit_str("s"), lit_str("w")],
                        negated,
                    },
                    &schema,
                ),
                Expr::Literal(ScalarValue::Null(DataType::Boolean))
            );
        }

        // 3. List containing NULL: miss -> NULL (for both IN and NOT IN); hit -> true/false.
        for negated in [false, true] {
            assert_eq!(
                fold(
                    Expr::InList {
                        expr: Box::new(lit_i32(3)),
                        list: vec![lit_i32(1), null_i32.clone()],
                        negated,
                    },
                    &schema,
                ),
                Expr::Literal(ScalarValue::Null(DataType::Boolean))
            );
        }
        assert_eq!(
            fold(
                Expr::InList {
                    expr: Box::new(lit_i32(1)),
                    list: vec![lit_i32(1), null_i32.clone()],
                    negated: false,
                },
                &schema,
            ),
            Expr::Literal(ScalarValue::Boolean(true))
        );
        assert_eq!(
            fold(
                Expr::InList {
                    expr: Box::new(lit_i32(1)),
                    list: vec![lit_i32(1), null_i32],
                    negated: true,
                },
                &schema,
            ),
            Expr::Literal(ScalarValue::Boolean(false))
        );

        // 4. Composes with boolean identity (`x > 0 AND ('s' IN ('s', 'w'))` -> `x > 0`), while
        //    non-literal lhs is left untouched.
        let pred = col("x").gt(lit_i32(0)).and(Expr::InList {
            expr: Box::new(lit_str("s")),
            list: vec![lit_str("s"), lit_str("w")],
            negated: false,
        });
        assert_eq!(fold(pred, &schema), col("x").gt(lit_i32(0)));

        let col_in = Expr::InList {
            expr: Box::new(col("x")),
            list: vec![lit_i32(1), lit_i32(2)],
            negated: false,
        };
        assert_eq!(fold(col_in.clone(), &schema), col_in);
    }
}
