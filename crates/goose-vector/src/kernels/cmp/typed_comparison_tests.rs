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

use goose_ir::ErrorCode;

use super::*;
use crate::buffer::AlignedBuffer;
use crate::vector::DictionaryVector;

const OPS: [BinaryOp; 6] = [
    BinaryOp::Eq,
    BinaryOp::NotEq,
    BinaryOp::Lt,
    BinaryOp::LtEq,
    BinaryOp::Gt,
    BinaryOp::GtEq,
];

fn column(data_type: DataType, values: &[ScalarValue]) -> Vector {
    Vector::from_scalars(&data_type, values).unwrap()
}

fn selected(lhs: &Vector, op: BinaryOp, rhs: &Vector) -> Vec<u32> {
    eval_cmp_selection(lhs, op, rhs).unwrap().to_indices()
}

fn between(
    values: &Vector,
    low: ScalarValue,
    high: ScalarValue,
    active: Option<&SelectivityVector>,
) -> Vec<u32> {
    eval_between_selection(values, &low, &high, active)
        .unwrap()
        .to_indices()
}

#[test]
fn float_comparisons_sort_nan_last_and_treat_signed_zeros_as_equal() {
    let values = column(
        DataType::Float64,
        &[
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(-0.0),
            ScalarValue::Float64(0.0),
            ScalarValue::Float64(f64::NEG_INFINITY),
            ScalarValue::Float64(f64::INFINITY),
            ScalarValue::Float64(1.0),
            ScalarValue::Null(DataType::Float64),
        ],
    );
    let constant = |v: f64| Vector::new_constant(ScalarValue::Float64(v), 7);
    let cases: [(BinaryOp, f64, &[u32]); 10] = [
        (BinaryOp::Eq, 0.0, &[1, 2]),
        (BinaryOp::Eq, -0.0, &[1, 2]),
        (BinaryOp::Eq, f64::NAN, &[0]),
        (BinaryOp::NotEq, f64::NAN, &[1, 2, 3, 4, 5]),
        (BinaryOp::Lt, f64::NAN, &[1, 2, 3, 4, 5]),
        (BinaryOp::GtEq, f64::NAN, &[0]),
        (BinaryOp::Gt, f64::INFINITY, &[0]),
        (BinaryOp::Lt, -0.0, &[3]),
        (BinaryOp::LtEq, f64::NEG_INFINITY, &[3]),
        (BinaryOp::Gt, 0.0, &[0, 4, 5]),
    ];
    for (op, rhs, expected) in cases {
        assert_eq!(
            selected(&values, op, &constant(rhs)),
            expected,
            "{op} {rhs}"
        );
    }

    let left = column(
        DataType::Float32,
        &[
            ScalarValue::Float32(f32::NAN),
            ScalarValue::Float32(-0.0),
            ScalarValue::Float32(1.0),
            ScalarValue::Null(DataType::Float32),
            ScalarValue::Float32(2.0),
        ],
    );
    let right = column(
        DataType::Float32,
        &[
            ScalarValue::Float32(f32::NAN),
            ScalarValue::Float32(0.0),
            ScalarValue::Float32(f32::NAN),
            ScalarValue::Float32(1.0),
            ScalarValue::Null(DataType::Float32),
        ],
    );
    assert_eq!(selected(&left, BinaryOp::Eq, &right), [0, 1]);
    assert_eq!(selected(&left, BinaryOp::Lt, &right), [2]);
    assert!(selected(&left, BinaryOp::Gt, &right).is_empty());
    let eq = eval_comparison(&left, BinaryOp::Eq, &right).unwrap();
    let truth = [Some(true), Some(true), Some(false), None, None];
    for (row, expected) in truth.into_iter().enumerate() {
        match expected {
            Some(v) => assert_eq!(eq.get_scalar(row), ScalarValue::Boolean(v), "row {row}"),
            None => assert!(eq.is_null(row), "row {row}"),
        }
    }

    // A REAL column compared with a DOUBLE constant is widened exactly.
    let reals = column(
        DataType::Float32,
        &[
            ScalarValue::Float32(0.1),
            ScalarValue::Float32(0.5),
            ScalarValue::Float32(f32::NAN),
        ],
    );
    let double = |v: f64| Vector::new_constant(ScalarValue::Float64(v), 3);
    assert!(selected(&reals, BinaryOp::Eq, &double(0.1)).is_empty());
    assert_eq!(selected(&reals, BinaryOp::Eq, &double(0.5)), [1]);
    assert_eq!(selected(&reals, BinaryOp::Eq, &double(f64::NAN)), [2]);
}

#[test]
fn narrow_and_unsigned_integers_compare_by_value_across_signedness() {
    let tiny = column(
        DataType::Int8,
        &[
            ScalarValue::Int8(i8::MIN),
            ScalarValue::Int8(-1),
            ScalarValue::Int8(0),
            ScalarValue::Int8(i8::MAX),
            ScalarValue::Null(DataType::Int8),
        ],
    );
    let tiny_const = |v: i8| Vector::new_constant(ScalarValue::Int8(v), 5);
    assert_eq!(selected(&tiny, BinaryOp::Lt, &tiny_const(0)), [0, 1]);
    assert_eq!(
        selected(&tiny, BinaryOp::GtEq, &tiny_const(i8::MIN)),
        [0, 1, 2, 3]
    );
    assert_eq!(selected(&tiny, BinaryOp::Eq, &tiny_const(i8::MAX)), [3]);
    // -1 and 255 share the byte 0xff, but compare by value.
    let bytes = column(
        DataType::UInt8,
        &[
            ScalarValue::UInt8(0),
            ScalarValue::UInt8(u8::MAX),
            ScalarValue::UInt8(128),
            ScalarValue::UInt8(127),
            ScalarValue::UInt8(1),
        ],
    );
    assert_eq!(selected(&tiny, BinaryOp::Lt, &bytes), [0, 1, 2]);
    assert_eq!(selected(&tiny, BinaryOp::Eq, &bytes), [3]);
    assert_eq!(selected(&bytes, BinaryOp::Gt, &tiny), [0, 1, 2]);

    let small = column(
        DataType::Int16,
        &[ScalarValue::Int16(i16::MIN), ScalarValue::Int16(i16::MAX)],
    );
    let small_min = Vector::new_constant(ScalarValue::Int16(i16::MIN), 2);
    assert_eq!(selected(&small, BinaryOp::GtEq, &small_min), [0, 1]);
    assert_eq!(selected(&small, BinaryOp::Gt, &small_min), [1]);

    let unsigned = column(
        DataType::UInt64,
        &[
            ScalarValue::UInt64(u64::MAX),
            ScalarValue::UInt64(1 << 63),
            ScalarValue::UInt64(0),
            ScalarValue::UInt64(5),
        ],
    );
    let signed = column(
        DataType::Int64,
        &[
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Int64(-1),
            ScalarValue::Int64(5),
        ],
    );
    assert_eq!(selected(&unsigned, BinaryOp::Gt, &signed), [0, 1, 2]);
    assert_eq!(selected(&signed, BinaryOp::Lt, &unsigned), [0, 1, 2]);
    assert_eq!(selected(&unsigned, BinaryOp::Eq, &signed), [3]);
    let minus_one = Vector::new_constant(ScalarValue::Int64(-1), 4);
    assert_eq!(selected(&unsigned, BinaryOp::Gt, &minus_one), [0, 1, 2, 3]);
    let i64_min = Vector::new_constant(ScalarValue::Int64(i64::MIN), 4);
    assert!(selected(&unsigned, BinaryOp::LtEq, &i64_min).is_empty());

    let words = column(
        DataType::UInt32,
        &[ScalarValue::UInt32(u32::MAX), ScalarValue::UInt32(0)],
    );
    let negative = Vector::new_constant(ScalarValue::Int32(-1), 2);
    assert_eq!(selected(&words, BinaryOp::Gt, &negative), [0, 1]);
    let halves = column(
        DataType::UInt16,
        &[ScalarValue::UInt16(256), ScalarValue::UInt16(255)],
    );
    let byte_max = Vector::new_constant(ScalarValue::UInt8(u8::MAX), 2);
    assert_eq!(selected(&halves, BinaryOp::Eq, &byte_max), [1]);
    assert_eq!(selected(&halves, BinaryOp::Gt, &byte_max), [0]);
}

#[test]
fn text_and_binary_comparisons_use_unsigned_byte_order() {
    let long_a = "prefix-shared-by-both-sides-a";
    let long_b = "prefix-shared-by-both-sides-b";
    let left = column(
        DataType::Utf8,
        &[
            "a".into(),
            "B".into(),
            "".into(),
            "abc".into(),
            "ab".into(),
            "\u{e9}".into(),
            long_a.into(),
            ScalarValue::Null(DataType::Utf8),
            "same".into(),
        ],
    );
    let right = column(
        DataType::Utf8,
        &[
            "b".into(),
            "a".into(),
            "a".into(),
            "abe".into(),
            "abc".into(),
            "z".into(),
            long_b.into(),
            "x".into(),
            "same".into(),
        ],
    );
    assert_eq!(selected(&left, BinaryOp::Lt, &right), [0, 1, 2, 3, 4, 6]);
    assert_eq!(selected(&left, BinaryOp::Gt, &right), [5]);
    assert_eq!(selected(&left, BinaryOp::Eq, &right), [8]);
    assert_eq!(
        selected(&left, BinaryOp::NotEq, &right),
        [0, 1, 2, 3, 4, 5, 6]
    );
    let text = |v: &str| Vector::new_constant(v.into(), 9);
    assert_eq!(
        selected(&left, BinaryOp::GtEq, &text("ab")),
        [3, 4, 5, 6, 8]
    );
    assert_eq!(
        selected(&left, BinaryOp::Lt, &text(long_b)),
        [0, 1, 2, 3, 4, 6]
    );
    assert_eq!(selected(&left, BinaryOp::Eq, &text("")), [2]);

    let mut long_low = vec![0xaa; 20];
    long_low.push(0x00);
    let mut long_high = vec![0xaa; 20];
    long_high.push(0x01);
    let blobs = |values: [Option<Vec<u8>>; 6]| {
        let scalars = values.map(|v| match v {
            Some(bytes) => ScalarValue::Binary(bytes),
            None => ScalarValue::Null(DataType::Binary),
        });
        column(DataType::Binary, &scalars)
    };
    let lb = blobs([
        Some(vec![0x00]),
        Some(vec![0x7f]),
        Some(vec![]),
        Some(vec![0x01, 0x00]),
        Some(long_low),
        None,
    ]);
    let rb = blobs([
        Some(vec![0xff]),
        Some(vec![0x80]),
        Some(vec![0x00]),
        Some(vec![0x01]),
        Some(long_high),
        Some(vec![0x00]),
    ]);
    assert_eq!(selected(&lb, BinaryOp::Lt, &rb), [0, 1, 2, 4]);
    assert_eq!(selected(&lb, BinaryOp::Gt, &rb), [3]);
    assert!(selected(&lb, BinaryOp::Eq, &rb).is_empty());
    let empty = Vector::new_constant(ScalarValue::Binary(vec![]), 6);
    assert_eq!(selected(&lb, BinaryOp::Gt, &empty), [0, 1, 3, 4]);

    // Text never compares implicitly with bytes.
    let err = eval_cmp_selection(&left.slice(0, 6), BinaryOp::Eq, &lb).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);
    let err = eval_comparison(
        &Vector::new_constant("a".into(), 1),
        BinaryOp::Eq,
        &Vector::new_constant(ScalarValue::Binary(vec![b'a']), 1),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);
}

#[test]
fn nulls_and_active_rows_propagate_across_word_boundaries() {
    let len = 130;
    let values: Vec<ScalarValue> = (0..len)
        .map(|i| {
            if i % 5 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(i)
            }
        })
        .collect();
    let values = column(DataType::Int64, &values);
    let threshold = Vector::new_constant(ScalarValue::Int64(100), len as usize);
    let mask: Vec<bool> = (0..len).map(|i| i % 2 == 0).collect();
    let active_bits = Bitmap::from_bools(&mask);
    let active = SelectivityVector::from_bitmap(active_bits.clone());

    let expected: Vec<u32> = (0..len as u32)
        .filter(|i| i % 2 == 0 && i % 5 != 0 && *i > 100)
        .collect();
    assert_eq!(
        eval_cmp_selection_with_active(&values, BinaryOp::Gt, &threshold, Some(&active))
            .unwrap()
            .to_indices(),
        expected
    );
    let out =
        eval_comparison_with_active(&values, BinaryOp::Gt, &threshold, Some(&active_bits)).unwrap();
    assert_eq!(out.len(), len as usize);
    for row in 0..len as usize {
        if row % 2 != 0 || row % 5 == 0 {
            assert!(out.is_null(row), "row {row}");
        } else {
            assert_eq!(
                out.get_scalar(row),
                ScalarValue::Boolean(row > 100),
                "row {row}"
            );
        }
    }

    let inactive = Bitmap::new_all_unset(len as usize);
    let out =
        eval_comparison_with_active(&values, BinaryOp::Eq, &threshold, Some(&inactive)).unwrap();
    assert!((0..len as usize).all(|row| out.is_null(row)));

    let null = Vector::new_null(DataType::Int64, len as usize);
    let out = eval_comparison(&values, BinaryOp::Eq, &null).unwrap();
    assert!((0..len as usize).all(|row| out.is_null(row)));
    assert_eq!(
        eval_cmp_selection(&null, BinaryOp::NotEq, &values)
            .unwrap()
            .active_count(),
        0
    );

    // Constant operands fold to a single truth value.
    let one = Vector::new_constant(ScalarValue::Int64(1), 3);
    let one_f = Vector::new_constant(ScalarValue::Float64(1.0), 3);
    let out = eval_comparison(&one, BinaryOp::LtEq, &one_f).unwrap();
    assert_eq!(out.len(), 3);
    assert_eq!(out.get_scalar(2), ScalarValue::Boolean(true));
    let nan = Vector::new_constant(ScalarValue::Float64(f64::NAN), 3);
    assert_eq!(selected(&nan, BinaryOp::Eq, &nan), [0, 1, 2]);
    assert!(selected(&nan, BinaryOp::Lt, &nan).is_empty());
    let err =
        eval_cmp_selection(&Vector::new_constant("1".into(), 3), BinaryOp::Eq, &one).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);

    let empty = column(DataType::Int64, &[]);
    let none = Vector::new_constant(ScalarValue::Int64(0), 0);
    assert_eq!(
        eval_cmp_selection(&empty, BinaryOp::Eq, &none)
            .unwrap()
            .len(),
        0
    );
}

#[test]
fn dictionary_and_constant_inputs_match_flat_results() {
    let dictionary_values = column(
        DataType::Utf8,
        &[
            "apple".into(),
            "kiwi".into(),
            ScalarValue::Null(DataType::Utf8),
        ],
    );
    let dictionary = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0, 1, 2, 1, 0]),
        values: Arc::new(dictionary_values),
        nulls: Some(Bitmap::from_bools(&[true, true, true, false, true])),
    });
    let flat = column(
        DataType::Utf8,
        &[
            "apple".into(),
            "kiwi".into(),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Null(DataType::Utf8),
            "apple".into(),
        ],
    );
    let banana = Vector::new_constant("banana".into(), 5);
    for op in OPS {
        assert_eq!(
            selected(&dictionary, op, &banana),
            selected(&flat, op, &banana),
            "{op}"
        );
    }
    assert_eq!(selected(&dictionary, BinaryOp::Lt, &banana), [0, 4]);
    assert_eq!(selected(&dictionary, BinaryOp::Gt, &banana), [1]);

    let five = Vector::new_constant(ScalarValue::Int32(5), 4);
    let ints = column(
        DataType::Int32,
        &[
            ScalarValue::Int32(4),
            ScalarValue::Int32(5),
            ScalarValue::Int32(6),
            ScalarValue::Null(DataType::Int32),
        ],
    );
    assert_eq!(selected(&five, BinaryOp::Gt, &ints), [0]);
    assert_eq!(selected(&ints, BinaryOp::Lt, &five), [0]);
    assert_eq!(selected(&five, BinaryOp::GtEq, &ints), [0, 1]);
}

#[test]
fn between_handles_nan_signed_zero_reversed_and_null_bounds() {
    let floats = column(
        DataType::Float64,
        &[
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(-0.0),
            ScalarValue::Float64(0.0),
            ScalarValue::Float64(1.0),
            ScalarValue::Float64(f64::INFINITY),
            ScalarValue::Null(DataType::Float64),
        ],
    );
    let f = ScalarValue::Float64;
    assert_eq!(between(&floats, f(-0.0), f(0.0), None), [1, 2]);
    assert_eq!(
        between(&floats, f(0.0), f(f64::INFINITY), None),
        [1, 2, 3, 4]
    );
    assert_eq!(between(&floats, f(1.0), f(f64::NAN), None), [0, 3, 4]);
    assert!(between(&floats, f(1.0), f(0.0), None).is_empty());
    assert!(between(&floats, ScalarValue::Null(DataType::Float64), f(1.0), None).is_empty());

    let tiny = column(
        DataType::Int8,
        &[
            ScalarValue::Int8(i8::MIN),
            ScalarValue::Int8(-1),
            ScalarValue::Int8(0),
            ScalarValue::Int8(i8::MAX),
            ScalarValue::Null(DataType::Int8),
        ],
    );
    assert_eq!(
        between(
            &tiny,
            ScalarValue::Int8(-1),
            ScalarValue::Int8(i8::MAX),
            None
        ),
        [1, 2, 3]
    );

    let ints = column(
        DataType::Int32,
        &[
            ScalarValue::Int32(i32::MIN),
            ScalarValue::Int32(0),
            ScalarValue::Int32(i32::MAX),
        ],
    );
    assert_eq!(
        between(
            &ints,
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Int64(0),
            None
        ),
        [0, 1]
    );
    assert!(
        between(
            &ints,
            ScalarValue::Int64(i64::from(i32::MAX) + 1),
            ScalarValue::Int64(i64::MAX),
            None
        )
        .is_empty()
    );

    let constant = Vector::new_constant(ScalarValue::Int64(5), 3);
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true]));
    assert_eq!(
        between(
            &constant,
            ScalarValue::Int64(5),
            ScalarValue::Int64(5),
            Some(&active)
        ),
        [0, 2]
    );
}

#[test]
fn boolean_selection_and_null_tests_never_match_null_rows() {
    let flags = column(
        DataType::Boolean,
        &[
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(false),
            ScalarValue::Null(DataType::Boolean),
            ScalarValue::Boolean(true),
        ],
    );
    let select = |input: &Vector, expected: bool, active: Option<&SelectivityVector>| {
        select_boolean(input, expected, active)
            .unwrap()
            .to_indices()
    };
    assert_eq!(select(&flags, true, None), [0, 3]);
    assert_eq!(select(&flags, false, None), [1]);
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, true, true, true]));
    assert_eq!(select(&flags, true, Some(&active)), [3]);
    assert_eq!(select(&flags, false, Some(&active)), [1]);
    assert!(select(&Vector::new_null(DataType::Boolean, 4), true, None).is_empty());
    assert!(select(&Vector::new_null(DataType::Null, 4), false, None).is_empty());
    let always_false = Vector::new_constant(ScalarValue::Boolean(false), 4);
    assert_eq!(select(&always_false, false, None), [0, 1, 2, 3]);
    assert!(select(&always_false, true, None).is_empty());

    let ints = Vector::new_constant(ScalarValue::Int64(1), 4);
    let err = select_boolean(&ints, true, None).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);
    let short = SelectivityVector::all(3);
    let err = select_boolean(&flags, true, Some(&short)).unwrap_err();
    assert_eq!(err.code, ErrorCode::Internal);

    let is_null = eval_is_null(&flags, false);
    let is_not_null = eval_is_null(&flags, true);
    for row in 0..4 {
        assert_eq!(is_null.get_scalar(row), ScalarValue::Boolean(row == 2));
        assert_eq!(is_not_null.get_scalar(row), ScalarValue::Boolean(row != 2));
    }
    let dense = eval_is_null(&always_false, false);
    assert!(matches!(&dense, Vector::Constant(c) if c.value == ScalarValue::Boolean(false)));
}

#[test]
fn exact_float_integer_comparisons_keep_boundaries_and_masks() {
    let integer = Vector::from_scalars(
        &DataType::UInt64,
        &[
            ScalarValue::UInt64(u64::MAX),
            ScalarValue::UInt64((1 << 53) + 1),
            ScalarValue::UInt64(0),
            ScalarValue::UInt64(1),
            ScalarValue::Null(DataType::UInt64),
        ],
    )
    .unwrap();
    let floats = Vector::from_scalars(
        &DataType::Float64,
        &[
            ScalarValue::Float64(18_446_744_073_709_551_616.0),
            ScalarValue::Float64((1u64 << 53) as f64),
            ScalarValue::Float64(-0.0),
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(0.0),
        ],
    )
    .unwrap();
    let gt = eval_cmp_selection(&integer, BinaryOp::Gt, &floats).unwrap();
    assert_eq!(gt.to_indices(), [1]);
    assert_eq!(
        eval_cmp_selection(&floats, BinaryOp::Gt, &integer)
            .unwrap()
            .to_indices(),
        [0, 3]
    );
    let eq = eval_comparison(&integer, BinaryOp::Eq, &floats).unwrap();
    assert_eq!(eq.get_scalar(2), ScalarValue::Boolean(true));
    assert_eq!(eq.get_scalar(3), ScalarValue::Boolean(false));
    assert!(eq.is_null(4));
    let bound = Vector::new_constant(ScalarValue::Float32((1u64 << 53) as f32), 5);
    let active =
        SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, true, false, false, true]));
    assert_eq!(
        eval_cmp_selection_with_active(&bound, BinaryOp::Lt, &integer, Some(&active))
            .unwrap()
            .to_indices(),
        [1]
    );
    let signed = Vector::new_constant(ScalarValue::Int64(-((1i64 << 53) + 1)), 5);
    assert_eq!(
        eval_cmp_selection(&signed, BinaryOp::Lt, &bound)
            .unwrap()
            .active_count(),
        5
    );
}

#[test]
fn decimal_cross_scale_and_narrow_integer_comparison_and_arithmetic() {
    let decimal = Vector::from_scalars(
        &DataType::Decimal(8, 2),
        &[
            ScalarValue::Decimal128(123, 8, 2),
            ScalarValue::Decimal128(-100, 8, 2),
            ScalarValue::Null(DataType::Decimal(8, 2)),
        ],
    )
    .unwrap();
    let same = Vector::new_constant(ScalarValue::Decimal128(123, 8, 2), 3);
    let cross = Vector::new_constant(ScalarValue::Decimal128(1230, 8, 3), 3);
    for right in [&same, &cross] {
        assert_eq!(
            eval_cmp_selection(&decimal, BinaryOp::Eq, right)
                .unwrap()
                .to_indices(),
            [0]
        );
    }
    let unsigned = Vector::new_constant(ScalarValue::UInt16(1), 3);
    let signed = Vector::new_constant(ScalarValue::Int8(-1), 3);
    assert_eq!(
        eval_cmp_selection(&decimal, BinaryOp::Gt, &unsigned)
            .unwrap()
            .to_indices(),
        [0]
    );
    let product = super::super::eval_binary(&decimal, BinaryOp::Mul, &signed).unwrap();
    assert_eq!(product.get_scalar(0).to_string(), "-1.23");
    assert!(product.is_null(2));
    let division = super::super::eval_binary(&decimal, BinaryOp::Div, &same).unwrap();
    assert_eq!(division.data_type(), DataType::Float64);
    assert_eq!(division.get_scalar(0), ScalarValue::Float64(1.0));
}
