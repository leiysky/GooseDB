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

//! Unified function registry, active-lane-aware vectorization combinators, co-located
//! `eval_range` zone-map interval propagation, and two-phase `UntypedExpr -> type_check -> Expr`.

pub mod aggr;
pub mod arith;
pub mod cast;
pub mod check;
pub mod cmp;
pub mod common_type;
pub mod error;
mod overload;
pub mod range;
mod regex;
pub mod registry;
pub mod string;
pub mod temporal;
pub mod variant;
pub mod vectorize;

pub use aggr::AggregateDescriptor;
pub use aggr::WindowDescriptor;
pub use check::coerce_to;
pub use check::type_check;
pub use check::type_check_expr;
pub use error::FunctionError;
pub use range::eval_expr_range;
pub use range::eval_expr_range_with;
pub use registry::single_row_batch;
pub use registry::BinaryOpEntry;
pub use registry::FuncRegistry;
pub use registry::FunctionSig;
pub use registry::ScalarFuncEntry;
pub use registry::UnaryOpEntry;
pub use vectorize::vectorize_1;
pub use vectorize::vectorize_1_fallible;
pub use vectorize::vectorize_1_nullable;
pub use vectorize::vectorize_1_nullable_fallible;
pub use vectorize::vectorize_2;
pub use vectorize::vectorize_2_fallible;
pub use vectorize::vectorize_2_nullable;
pub use vectorize::vectorize_2_nullable_fallible;
pub use vectorize::vectorize_3;
pub use vectorize::vectorize_3_fallible;

/// Whether a bound expression can be evaluated outside its current selection.
pub fn expr_is_infallible(expr: &goose_ir::Expr, schema: Option<&goose_ir::Schema>) -> bool {
    expr_is_infallible_with_bounds(expr, schema, None)
}

pub fn expr_is_infallible_with_bounds(
    expr: &goose_ir::Expr,
    schema: Option<&goose_ir::Schema>,
    bounds: Option<goose_ir::bounds::BoundContext<'_>>,
) -> bool {
    expr.is_infallible_with_bounds(
        schema,
        false,
        &|func| {
            FuncRegistry::get()
                .scalar(func)
                .is_some_and(|entry| !entry.sig.fallible)
        },
        bounds,
    )
}

#[cfg(test)]
mod tests {
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarFunc;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::UntypedExpr;
    use goose_vector::Bitmap;
    use goose_vector::DataRange;
    use goose_vector::NullRange;
    use goose_vector::SelectivityVector;
    use goose_vector::Vector;

    use super::*;

    #[test]
    fn folded_results_keep_physical_rows_and_skip_unselected_errors() {
        use goose_vector::Int64Type;

        use crate::vectorize::vectorize_3_fallible;

        let reg = FuncRegistry::get();
        let first = Vector::new_constant(ScalarValue::Int64(8), 4);
        let second = Vector::new_constant(ScalarValue::Int64(2), 4);
        let selected =
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, true, false, true]));
        let args = [&first, &second];
        let check = |vector: Vector, value: ScalarValue| {
            assert_eq!(vector.len(), 4);
            for r in 0..4 {
                if selected.is_selected(r) {
                    assert_eq!(vector.get_scalar(r), value);
                } else {
                    assert!(vector.is_null(r));
                }
            }
        };
        check(
            reg.eval_scalar(
                ScalarFunc::NullIf,
                &args,
                Some(&selected),
                &DataType::Int64,
                4,
            )
            .unwrap(),
            ScalarValue::Int64(8),
        );
        check(
            reg.eval_binary(
                BinaryOp::IntDiv,
                &first,
                &second,
                Some(&selected),
                &DataType::Int64,
            )
            .unwrap(),
            ScalarValue::Int64(4),
        );
        for op in [
            BinaryOp::Gt,
            BinaryOp::IsDistinctFrom,
            BinaryOp::IsNotDistinctFrom,
        ] {
            check(
                reg.eval_binary(op, &first, &second, Some(&selected), &DataType::Boolean)
                    .unwrap(),
                ScalarValue::Boolean(op != BinaryOp::IsNotDistinctFrom),
            );
        }
        let hex = Vector::new_constant(ScalarValue::Utf8("4142".to_owned()), 4);
        check(
            reg.eval_scalar(
                ScalarFunc::Unhex,
                &[&hex],
                Some(&selected),
                &DataType::Binary,
                4,
            )
            .unwrap(),
            ScalarValue::Binary(vec![65, 66]),
        );
        let typed = first.downcast::<Int64Type>().unwrap();
        for (active, expected_calls) in [(&selected, 1), (&SelectivityVector::empty(4), 0)] {
            let mut calls = 0;
            let out = vectorize_3_fallible::<Int64Type, Int64Type, Int64Type, Int64Type, _>(
                &typed,
                &typed,
                &typed,
                Some(active),
                (),
                |a, b, c| {
                    calls += 1;
                    Ok(goose_vector::Int64(a.0 + b.0 + c.0))
                },
            )
            .unwrap()
            .upcast();
            assert_eq!(calls, expected_calls);
            assert!((0..4).all(|r| out.is_null(r) != active.is_selected(r)));
        }
    }

    #[test]
    fn vectorize_fallible_skips_unselected_lanes_for_div_zero_and_min_overflow() {
        let reg = FuncRegistry::get();
        let lhs = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(10),
                ScalarValue::Int64(1),        // unselected: 1 / 0
                ScalarValue::Int64(i64::MIN), // unselected: i64::MIN / -1
                ScalarValue::Int64(20),
            ],
        )
        .unwrap();
        let rhs = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(2),
                ScalarValue::Int64(0),
                ScalarValue::Int64(-1),
                ScalarValue::Int64(5),
            ],
        )
        .unwrap();
        let active =
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, false, true]));

        let out = reg
            .eval_binary(
                BinaryOp::IntDiv,
                &lhs,
                &rhs,
                Some(&active),
                &DataType::Int64,
            )
            .unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(5));
        assert!(out.get_scalar(1).is_null());
        assert!(out.get_scalar(2).is_null());
        assert_eq!(out.get_scalar(3), ScalarValue::Int64(4));

        // Checked cast on unselected invalid UTF-8 lane must not error either.
        let strs = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("42".into()),
                ScalarValue::Utf8("not_an_int".into()),
            ],
        )
        .unwrap();
        let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false]));
        let casted = reg.eval_cast(&strs, Some(&mask), &DataType::Int64).unwrap();
        assert_eq!(casted.get_scalar(0), ScalarValue::Int64(42));
        assert!(casted.get_scalar(1).is_null());

        // DATEADD overflow on unselected lane must not error.
        let units = Vector::new_constant(ScalarValue::Utf8("day".into()), 2);
        let counts = Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Int64(1), ScalarValue::Int64(i64::MAX)],
        )
        .unwrap();
        let dates = Vector::from_scalars(
            &DataType::Date32,
            &[ScalarValue::Date32(100), ScalarValue::Date32(i32::MAX)],
        )
        .unwrap();
        let added = reg
            .eval_scalar(
                ScalarFunc::DateAdd,
                &[&units, &counts, &dates],
                Some(&mask),
                &DataType::Date32,
                2,
            )
            .unwrap();
        assert_eq!(added.get_scalar(0), ScalarValue::Date32(101));
        assert!(added.get_scalar(1).is_null());
    }

    #[test]
    fn type_check_inserts_explicit_casts_and_stamps_o1_get_type() {
        let schema = Schema::new(vec![
            Field::new("i32_col", DataType::Int32, false),
            Field::new("i64_col", DataType::Int64, false),
            Field::new("dec_col", DataType::Decimal(10, 2), false),
            Field::new("f64_col", DataType::Float64, false),
        ]);

        let ucol = |name: &str| UntypedExpr::Column {
            id: goose_ir::ColumnId::UNBOUND,
            qualifier: None,
            name: name.into(),
        };

        // Int32 + Int64 -> Cast(i32_col AS Int64) + i64_col, type Int64
        let untyped = UntypedExpr::BinaryExpr {
            left: Box::new(ucol("i32_col")),
            op: BinaryOp::Add,
            right: Box::new(ucol("i64_col")),
        };
        let checked = type_check(untyped, &schema).unwrap();
        assert_eq!(checked.get_type(), DataType::Int64);
        assert!(matches!(
            &checked,
            Expr::BinaryExpr { left, .. } if matches!(left.as_ref(), Expr::Cast { data_type: DataType::Int64, .. })
        ));

        // Decimal division returns DOUBLE and keeps the original operand types for zero checks.
        let dec_div = UntypedExpr::BinaryExpr {
            left: Box::new(ucol("dec_col")),
            op: BinaryOp::Div,
            right: Box::new(ucol("i32_col")),
        };
        let checked_div = type_check(dec_div, &schema).unwrap();
        assert_eq!(checked_div.get_type(), DataType::Float64);
        assert!(matches!(
            &checked_div,
            Expr::BinaryExpr { left, right, .. }
                if matches!(left.as_ref(), Expr::Column { .. })
                    && matches!(right.as_ref(), Expr::Column { .. })
        ));

        // CASE widens integer branches and requires an explicit cast across numeric families.
        let case_expr = |else_col| UntypedExpr::Case {
            operand: None,
            when_then: vec![(
                UntypedExpr::Literal(ScalarValue::Boolean(true)),
                ucol("i32_col"),
            )],
            else_expr: Some(Box::new(ucol(else_col))),
        };
        let error = type_check(case_expr("f64_col"), &schema).expect_err("integer and float");
        assert_eq!(
            error.diagnostic,
            Some(goose_ir::TypeDiagnostic::NoCommonType)
        );
        let checked_case = type_check(case_expr("i64_col"), &schema).unwrap();
        assert_eq!(checked_case.get_type(), DataType::Int64);
        assert!(matches!(
            &checked_case,
            Expr::Case { when_then, .. }
                if matches!(&when_then[0].1, Expr::Cast { data_type: DataType::Int64, .. })
        ));
    }

    #[test]
    fn eval_range_propagates_arithmetic_and_extract_year_for_zone_map_pruning() {
        let schema = Schema::new(vec![
            Field::new("price", DataType::Int64, false),
            Field::new("shipdate", DataType::Date32, false),
        ]);
        let col_ranges = vec![
            Some(DataRange::Int64(NullRange::non_null((10, 50)))),
            Some(DataRange::Date32(NullRange::non_null((
                goose_ir::days_from_civil(2022, 1, 1),
                goose_ir::days_from_civil(2023, 12, 31),
            )))),
        ];

        // price + 10 > 100 -> [20, 60] > 100 -> always false!
        let arith_pred = type_check(
            UntypedExpr::BinaryExpr {
                left: Box::new(UntypedExpr::BinaryExpr {
                    left: Box::new(UntypedExpr::Column {
                        id: goose_ir::ColumnId::UNBOUND,
                        qualifier: None,
                        name: "price".into(),
                    }),
                    op: BinaryOp::Add,
                    right: Box::new(UntypedExpr::Literal(ScalarValue::Int64(10))),
                }),
                op: BinaryOp::Gt,
                right: Box::new(UntypedExpr::Literal(ScalarValue::Int64(100))),
            },
            &schema,
        )
        .unwrap();
        let range = eval_expr_range(&arith_pred, &schema, &col_ranges).unwrap();
        assert!(range.is_always_false_or_null());

        // EXTRACT(YEAR FROM shipdate) = 2025 -> [2022, 2023] = 2025 -> always false!
        let year_pred = type_check(
            UntypedExpr::BinaryExpr {
                left: Box::new(UntypedExpr::ScalarFunction {
                    func: ScalarFunc::ExtractYear,
                    args: vec![UntypedExpr::Column {
                        id: goose_ir::ColumnId::UNBOUND,
                        qualifier: None,
                        name: "shipdate".into(),
                    }],
                }),
                op: BinaryOp::Eq,
                right: Box::new(UntypedExpr::Literal(ScalarValue::Int32(2025))),
            },
            &schema,
        )
        .unwrap();
        let yr_range = eval_expr_range(&year_pred, &schema, &col_ranges).unwrap();
        assert!(yr_range.is_always_false_or_null());
    }

    #[test]
    fn stacksafe_deep_2000_and_chain_type_checks_without_overflow() {
        let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
        let mut expr = UntypedExpr::BinaryExpr {
            left: Box::new(UntypedExpr::Column {
                id: goose_ir::ColumnId::UNBOUND,
                qualifier: None,
                name: "x".into(),
            }),
            op: BinaryOp::Gt,
            right: Box::new(UntypedExpr::Literal(ScalarValue::Int64(0))),
        };
        for i in 1..2000i64 {
            let term = UntypedExpr::BinaryExpr {
                left: Box::new(UntypedExpr::Column {
                    id: goose_ir::ColumnId::UNBOUND,
                    qualifier: None,
                    name: "x".into(),
                }),
                op: BinaryOp::GtEq,
                right: Box::new(UntypedExpr::Literal(ScalarValue::Int64(i % 10))),
            };
            expr = UntypedExpr::BinaryExpr {
                left: Box::new(expr),
                op: BinaryOp::And,
                right: Box::new(term),
            };
        }
        let checked = type_check(expr, &schema).unwrap();
        assert_eq!(checked.get_type(), DataType::Boolean);
        let cloned = checked.clone();
        assert_eq!(checked, cloned);
    }
}
