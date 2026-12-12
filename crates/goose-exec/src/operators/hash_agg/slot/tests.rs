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

use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::Vector;

use super::AggSlot;
use super::AggSpec;
use super::ColumnarAccs;
use super::HashAggMode;
use super::TypedAccCol;

#[test]
fn centered_moment_reservations_match_owned_slots() {
    // Non-distinct integer centered stddev uses columnar flat arrays (no Box<ExtendedAgg>).
    let int_schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
    let expr_int = Expr::Aggregate {
        func: AggFunc::StddevSampCentered,
        args: vec![goose_ir::col("v")],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Float64,
    };
    let spec_int = AggSpec::from_expr(&expr_int, &int_schema).unwrap();
    let mut col_int = TypedAccCol::new(&spec_int);
    for g in 0..5 {
        col_int.push_default(&spec_int);
        for n in 0..g {
            col_int.add_scalar_at(g, &ScalarValue::Int64(n as i64));
        }
    }
    let TypedAccCol::Numeric(col) = &col_int else {
        unreachable!("integer centered stddev should use columnar NumericAcc")
    };
    assert_eq!(
        col_int.approx_memory_bytes(&spec_int),
        col.approx_memory_bytes()
    );
    assert!(col.approx_memory_bytes() >= 5 * 32);

    // Distinct integer and Decimal centered stddev keep Fallback(AggSlot) accounting.
    for (dt, distinct, is_decimal) in [
        (DataType::Int64, true, false),
        (DataType::Decimal(20, 0), false, true),
    ] {
        let schema = Schema::new(vec![Field::new("v", dt, true)]);
        let expr = Expr::Aggregate {
            func: AggFunc::StddevSampCentered,
            args: vec![goose_ir::col("v")],
            distinct,
            filter: None,
            order_by: vec![],
            data_type: DataType::Float64,
        };
        let spec = AggSpec::from_expr(&expr, &schema).unwrap();
        let mut col = TypedAccCol::new(&spec);
        for g in 0..5 {
            col.push_default(&spec);
            for n in 0..g {
                let sv = if is_decimal {
                    ScalarValue::Decimal128(n as i128, 20, 0)
                } else {
                    ScalarValue::Int64(n as i64)
                };
                col.add_scalar_at(g, &sv);
            }
        }
        let TypedAccCol::Fallback(slots) = &col else {
            unreachable!()
        };
        let expected = slots.capacity() * size_of::<AggSlot>()
            + slots
                .iter()
                .map(AggSlot::approx_memory_bytes)
                .sum::<usize>();
        assert_eq!(col.approx_memory_bytes(&spec), expected);
    }
}

#[test]
fn decimal_totals_survive_every_merge_order() {
    let ty = DataType::Decimal(38, 0);
    let schema = Schema::new(vec![Field::new("v", ty.clone(), true)]);
    let max = 10i128.pow(38) - 1;
    for expr in [
        goose_ir::sum(goose_ir::col("v")),
        goose_ir::avg(goose_ir::col("v")),
    ] {
        let mut spec = AggSpec::from_expr(&expr, &schema).unwrap();
        for distinct in [false, true] {
            spec.distinct = distinct;
            for sign in [1, -1] {
                let values = [sign * max, sign * (max - 1), -sign * max];
                let parts = values.map(|v| {
                    let mut slot = AggSlot::new(&spec);
                    slot.add_scalar(&ScalarValue::Decimal128(v, 38, 0));
                    slot
                });
                for order in [
                    [0, 1, 2],
                    [0, 2, 1],
                    [1, 0, 2],
                    [1, 2, 0],
                    [2, 0, 1],
                    [2, 1, 0],
                ] {
                    let mut total = AggSlot::new(&spec);
                    for index in order {
                        total.merge(&parts[index]);
                    }
                    let expected = match spec.func {
                        AggFunc::Sum => ScalarValue::Decimal128(values[1], 38, 0),
                        AggFunc::Avg => ScalarValue::Float64(values[1] as f64 / 3.0),
                        _ => unreachable!(),
                    };
                    assert_eq!(total.finalize(&spec.output_type).unwrap(), expected);
                }
                if spec.func == AggFunc::Sum {
                    for order in [[0, 1], [1, 0]] {
                        let mut total = AggSlot::new(&spec);
                        for index in order {
                            total.merge(&parts[index]);
                        }
                        assert_eq!(
                            total.finalize(&ty).unwrap_err().code,
                            goose_ir::ErrorCode::Overflow
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn signed_sum_checks_emission_after_combining_wide_accumulators() {
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
    let spec = AggSpec::from_expr(&goose_ir::sum(goose_ir::col("v")), &schema).unwrap();
    let max = ScalarValue::Int64(i64::MAX);
    let plus = ScalarValue::Int64(5);
    let minus = ScalarValue::Int64(-5);

    let mut scalar = AggSlot::new(&spec);
    let mut cancelling = AggSlot::new(&spec);
    scalar.add_scalar(&max);
    scalar.add_scalar(&plus);
    assert_eq!(
        scalar.finalize(&DataType::Int64).unwrap_err().code,
        goose_ir::ErrorCode::Overflow
    );
    cancelling.add_scalar(&minus);
    scalar.merge(&cancelling);
    assert_eq!(scalar.finalize(&DataType::Int64).unwrap(), max);

    let specs = Arc::new(vec![spec]);
    let partial = |values: &[ScalarValue], groups: &[u32], count| {
        let mut accs = ColumnarAccs::new(Arc::clone(&specs));
        for _ in 0..count {
            accs.push_group();
        }
        let values = Vector::from_scalars(&DataType::Int64, values).unwrap();
        accs.cols[0].update_grouped(&specs[0], groups, &[], Some(&values));
        accs
    };
    let min = ScalarValue::Int64(i64::MIN);
    let null = ScalarValue::Null(DataType::Int64);
    let states = partial(
        &[
            max.clone(),
            ScalarValue::Int64(5),
            min.clone(),
            ScalarValue::Int64(-5),
        ],
        &[0, 0, 1, 1],
        3,
    );
    let cancel = partial(&[ScalarValue::Int64(-5), ScalarValue::Int64(5)], &[0, 1], 2)
        .emit_columns(0, 2, HashAggMode::Partial)
        .unwrap();
    assert_eq!(
        states
            .emit_columns(0, 3, HashAggMode::Single)
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::Overflow
    );
    let encoded = states.emit_columns(0, 3, HashAggMode::Partial).unwrap();
    assert_eq!(encoded.len(), 2);
    assert_eq!(encoded[0].get_scalar(0), ScalarValue::Int64(i64::MIN + 4));
    assert_eq!(encoded[1].get_scalar(0), ScalarValue::Int64(0));
    assert_eq!(encoded[0].get_scalar(1), ScalarValue::Int64(i64::MAX - 4));
    assert_eq!(encoded[1].get_scalar(1), ScalarValue::Int64(-1));
    assert_eq!(encoded[0].get_scalar(2), null);
    assert_eq!(encoded[1].get_scalar(2), null);

    let mut dst = ColumnarAccs::new(Arc::clone(&specs));
    for _ in 0..3 {
        dst.push_group();
    }
    dst.merge_partials(&[0, 1, 2], &[], &encoded).unwrap();
    for group in 0..2 {
        assert_eq!(
            dst.emit_columns(group, 1, HashAggMode::Final)
                .unwrap_err()
                .code,
            goose_ir::ErrorCode::Overflow
        );
    }
    dst.merge_partials(&[0, 1], &[], &cancel).unwrap();
    let output = dst.emit_columns(0, 3, HashAggMode::Final).unwrap();
    assert_eq!(output[0].get_scalar(0), max);
    assert_eq!(output[0].get_scalar(1), min);
    assert_eq!(output[0].get_scalar(2), null);
}

#[test]
fn merge_partials_rejects_negative_count() {
    let specs = Arc::new(vec![AggSpec {
        func: AggFunc::Count,
        arg_expr: None,
        extra_arg: None,
        extra_type: DataType::Null,
        filter_expr: None,
        order_by: Default::default(),
        input_type: DataType::Int64,
        output_type: DataType::Int64,
        wide_decimal_sum: false,
        distinct: false,
        name: "c".into(),
    }]);
    let mut accs = ColumnarAccs::new(specs);
    accs.push_group();
    let bad = Arc::new(Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(-1)]).unwrap());
    let err = accs.merge_partials(&[0], &[], &[bad]).unwrap_err();
    assert!(err.message.contains("Negative partial aggregate count"));
}

#[test]
fn signed_sum_emits_its_declared_width() {
    let spec = AggSpec {
        func: AggFunc::Sum,
        arg_expr: Some(goose_ir::col("v")),
        extra_arg: None,
        extra_type: DataType::Null,
        filter_expr: None,
        order_by: Default::default(),
        input_type: DataType::Int32,
        output_type: DataType::Int32,
        wide_decimal_sum: false,
        distinct: false,
        name: "s".into(),
    };
    let mut slot = AggSlot::new(&spec);
    slot.add_scalar(&ScalarValue::Int32(7));
    slot.add_scalar(&ScalarValue::Int32(-2));
    assert_eq!(
        slot.finalize(&DataType::Int32).unwrap(),
        ScalarValue::Int32(5)
    );
    slot.add_scalar(&ScalarValue::Int32(i32::MAX));
    assert_eq!(
        slot.finalize(&DataType::Int32).unwrap_err().code,
        goose_ir::ErrorCode::Overflow
    );
    let col = TypedAccCol::SumI64 {
        sums: vec![5, 0, i128::from(i32::MAX) + 1],
        has_val: vec![1, 0, 1],
    };
    let out = col.emit_slice(0, 2, &spec, HashAggMode::Single).unwrap();
    assert_eq!(out[0].data_type(), DataType::Int32);
    assert_eq!(out[0].get_scalar(0), ScalarValue::Int32(5));
    assert_eq!(out[0].get_scalar(1), ScalarValue::Null(DataType::Int32));
    assert_eq!(
        col.emit_slice(2, 1, &spec, HashAggMode::Single)
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::Overflow
    );
}

#[test]
fn signed_sum_partial_emits_constant_high_and_validates_null_consistency() {
    let spec = AggSpec {
        func: AggFunc::Sum,
        arg_expr: Some(goose_ir::col("v")),
        extra_arg: None,
        extra_type: DataType::Null,
        filter_expr: None,
        order_by: Default::default(),
        input_type: DataType::Int64,
        output_type: DataType::Int64,
        wide_decimal_sum: false,
        distinct: false,
        name: "s".into(),
    };
    let col = TypedAccCol::SumI64 {
        sums: vec![10, 20, 30],
        has_val: vec![1, 1, 1],
    };
    let partial = col.emit_slice(0, 3, &spec, HashAggMode::Partial).unwrap();
    assert!(matches!(
        partial[1].as_ref(),
        Vector::Constant(c) if c.value == ScalarValue::Int64(0) && c.len == 3
    ));
    let mut dst = ColumnarAccs::new(Arc::new(vec![spec.clone()]));
    for _ in 0..3 {
        dst.push_group();
    }
    dst.merge_partials(&[0, 1, 2], &[], &partial).unwrap();
    let out = dst.emit_columns(0, 3, HashAggMode::Final).unwrap();
    assert_eq!(out[0].get_scalar(0), ScalarValue::Int64(10));
    assert_eq!(out[0].get_scalar(2), ScalarValue::Int64(30));

    // Inconsistent validity (nullable low with non-null constant high) must error.
    let bad_low = Arc::new(
        Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Null(DataType::Int64), ScalarValue::Int64(1)],
        )
        .unwrap(),
    );
    let const_high = Arc::new(Vector::new_constant(ScalarValue::Int64(0), 2));
    let err = dst
        .merge_partials(&[0, 1], &[], &[bad_low, const_high])
        .unwrap_err();
    assert!(
        err.message
            .contains("Inconsistent signed SUM partial validity")
    );
}

#[test]
fn finalize_partial_column_fast_paths_handle_constant_high_and_count() {
    let dec_spec = AggSpec {
        func: AggFunc::Sum,
        arg_expr: Some(goose_ir::col("v")),
        extra_arg: None,
        extra_type: DataType::Null,
        filter_expr: None,
        order_by: Default::default(),
        input_type: DataType::Decimal(18, 2),
        output_type: DataType::Decimal(38, 2),
        wide_decimal_sum: true,
        distinct: false,
        name: "s".into(),
    };
    let low = Arc::new(
        Vector::from_scalars(
            &DataType::Decimal(38, 2),
            &[
                ScalarValue::Decimal128(100, 38, 2),
                ScalarValue::Decimal128(-250, 38, 2),
                ScalarValue::Decimal128(500, 38, 2),
            ],
        )
        .unwrap(),
    );
    let zero_hi = Arc::new(Vector::new_constant(ScalarValue::Decimal128(0, 38, 0), 3));
    let const_one = Arc::new(Vector::new_constant(ScalarValue::Int64(1), 3));
    let const_zero = Arc::new(Vector::new_constant(ScalarValue::Int64(0), 3));
    let flat_counts = Arc::new(
        Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(2),
                ScalarValue::Int64(0),
                ScalarValue::Int64(1),
            ],
        )
        .unwrap(),
    );

    // Constant count >= 1 and constant zero high limb reuse `low` zero-copy.
    let reused = dec_spec
        .finalize_partial_column(&[const_one.clone(), low.clone(), zero_hi.clone()])
        .unwrap();
    assert!(Arc::ptr_eq(&reused, &low));

    // Constant count == 0 produces all nulls of the output type.
    let all_null = dec_spec
        .finalize_partial_column(&[const_zero, low.clone(), zero_hi.clone()])
        .unwrap();
    for i in 0..3 {
        assert_eq!(
            all_null.get_scalar(i),
            ScalarValue::Null(DataType::Decimal(38, 2))
        );
    }

    // Flat count with zero entries attaches the exact validity bitmap while reusing `low`.
    let mixed = dec_spec
        .finalize_partial_column(&[flat_counts, low.clone(), zero_hi.clone()])
        .unwrap();
    assert_eq!(mixed.get_scalar(0), ScalarValue::Decimal128(100, 38, 2));
    assert_eq!(
        mixed.get_scalar(1),
        ScalarValue::Null(DataType::Decimal(38, 2))
    );
    assert_eq!(mixed.get_scalar(2), ScalarValue::Decimal128(500, 38, 2));

    // Overflow in low limb must still be rejected even on constant zero high limb.
    let overflow_low = Arc::new(
        Vector::from_scalars(
            &DataType::Decimal(38, 2),
            &[ScalarValue::Decimal128(i128::MIN, 38, 2)],
        )
        .unwrap(),
    );
    let err = dec_spec
        .finalize_partial_column(&[
            Arc::new(Vector::new_constant(ScalarValue::Int64(1), 1)),
            overflow_low,
            Arc::new(Vector::new_constant(ScalarValue::Decimal128(0, 38, 0), 1)),
        ])
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Overflow);

    // Signed SUM fast path reuses flat low zero-copy for matching constant high limb (0 or -1)
    // and still rejects sign-mismatch overflows.
    let i64_spec = AggSpec {
        func: AggFunc::Sum,
        arg_expr: Some(goose_ir::col("v")),
        extra_arg: None,
        extra_type: DataType::Null,
        filter_expr: None,
        order_by: Default::default(),
        input_type: DataType::Int64,
        output_type: DataType::Int64,
        wide_decimal_sum: false,
        distinct: false,
        name: "si".into(),
    };
    let pos_low = Arc::new(
        Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Int64(10), ScalarValue::Int64(20)],
        )
        .unwrap(),
    );
    let hi0 = Arc::new(Vector::new_constant(ScalarValue::Int64(0), 2));
    let hi_neg1 = Arc::new(Vector::new_constant(ScalarValue::Int64(-1), 2));
    let reused_pos = i64_spec
        .finalize_partial_column(&[pos_low.clone(), hi0.clone()])
        .unwrap();
    assert!(Arc::ptr_eq(&reused_pos, &pos_low));

    let neg_low = Arc::new(
        Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Int64(-10), ScalarValue::Int64(-20)],
        )
        .unwrap(),
    );
    let reused_neg = i64_spec
        .finalize_partial_column(&[neg_low.clone(), hi_neg1])
        .unwrap();
    assert!(Arc::ptr_eq(&reused_neg, &neg_low));

    let overflow_signed = i64_spec
        .finalize_partial_column(&[neg_low, hi0])
        .unwrap_err();
    assert_eq!(overflow_signed.code, goose_ir::ErrorCode::Overflow);
}
