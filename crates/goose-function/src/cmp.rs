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

//! Comparison and boolean logical kernels backed by `goose-vector`'s fast paths.

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_binary as vec_eval_binary;
use goose_vector::eval_unary_not as vec_eval_unary_not;

use crate::error::FunctionError;

/// Evaluates comparison (`=`, `!=`, `<`, `<=`, `>`, `>=`) and logical (`AND`, `OR`) ops.
///
/// Comparisons and boolean logic are infallible across Goose's concrete types and preserve
/// `goose-vector`'s word-level/SIMD fast paths; when `active` is empty we short-circuit in O(1).
pub fn eval_cmp_or_logic(
    op: BinaryOp,
    lhs: &Vector,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if lhs.is_empty() || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Boolean, lhs.len()));
    }
    let mask = active.and_then(SelectivityVector::bitmap);
    if op.is_comparison() {
        return goose_vector::kernels::eval_comparison_with_active(lhs, op, rhs, mask)
            .map_err(FunctionError::from_vector);
    }
    vec_eval_binary(lhs, op, rhs)
        .and_then(|v| v.with_active_rows(mask))
        .map_err(FunctionError::from_vector)
}

/// Evaluates unary boolean `NOT`.
pub fn eval_not(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if arg.is_empty() || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Boolean, arg.len()));
    }
    vec_eval_unary_not(arg)
        .and_then(|v| v.with_active_rows(active.and_then(SelectivityVector::bitmap)))
        .map_err(FunctionError::from_vector)
}

/// Evaluates a two-valued DISTINCT comparison, retaining only active rows in the result.
pub fn eval_distinct_selection(
    op: BinaryOp,
    lhs: &Vector,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, FunctionError> {
    use goose_vector::FlatVector;

    let len = lhs.len();
    if len != rhs.len() {
        exn::bail!(FunctionError::invalid_sql(
            "DISTINCT operand lengths differ"
        ));
    }
    if len == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(SelectivityVector::empty(len));
    }
    let negated = op == BinaryOp::IsDistinctFrom;
    if let (Vector::Constant(left), Vector::Constant(right)) = (lhs, rhs) {
        let equal = constant_not_distinct(&left.value, &right.value)?;
        return Ok(if equal != negated {
            active
                .cloned()
                .unwrap_or_else(|| SelectivityVector::all(len))
        } else {
            SelectivityVector::empty(len)
        });
    }
    let null_constant = |v: &Vector| matches!(v, Vector::Constant(c) if c.value.is_null());
    let single_null = if null_constant(lhs) {
        Some(rhs)
    } else if null_constant(rhs) {
        Some(lhs)
    } else {
        None
    };
    if let Some(other) = single_null {
        let selection = match goose_vector::eval_is_null(other, negated) {
            Vector::Constant(c) if matches!(c.value, goose_ir::ScalarValue::Boolean(true)) => {
                SelectivityVector::all(len)
            }
            Vector::Constant(_) => SelectivityVector::empty(len),
            Vector::Flat(FlatVector::Boolean { values, .. }) => {
                SelectivityVector::from_bitmap(values)
            }
            _ => unreachable!("IS NULL is Boolean"),
        };
        return Ok(if let Some(act) = active {
            selection.intersect(act)
        } else {
            selection
        });
    }

    let mut equal = goose_vector::eval_cmp_selection_with_active(lhs, BinaryOp::Eq, rhs, active)
        .map_err(FunctionError::from_vector)?;
    let left_valid = lhs.null_bitmap();
    let right_valid = rhs.null_bitmap();
    if let (Some(left), Some(right)) = (&left_valid, &right_valid) {
        let both_null = left.bitwise_or(right).bitwise_not();
        equal = equal.union(&SelectivityVector::from_bitmap(both_null));
    }
    let result = if negated {
        if equal.is_all_selected() {
            SelectivityVector::empty(len)
        } else {
            SelectivityVector::from_bitmap(equal.into_bitmap().bitwise_not())
        }
    } else {
        equal
    };
    Ok(if let Some(act) = active {
        result.intersect(act)
    } else {
        result
    })
}

fn constant_not_distinct(
    left: &goose_ir::ScalarValue,
    right: &goose_ir::ScalarValue,
) -> exn::Result<bool, FunctionError> {
    if left.is_null() || right.is_null() {
        return Ok(left.is_null() && right.is_null());
    }
    Ok(left
        .sql_partial_cmp(right)
        .ok_or_else(|| FunctionError::type_mismatch("Incomparable DISTINCT operands"))?
        .is_eq())
}

pub fn eval_distinct(
    op: BinaryOp,
    lhs: &Vector,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if let (Vector::Constant(left), Vector::Constant(right)) = (lhs, rhs)
        && lhs.len() == rhs.len()
        && active.is_none_or(SelectivityVector::is_all_selected)
    {
        let equal = constant_not_distinct(&left.value, &right.value)?;
        return Ok(Vector::new_constant(
            goose_ir::ScalarValue::Boolean(equal == (op == BinaryOp::IsNotDistinctFrom)),
            lhs.len(),
        ));
    }
    let selected = eval_distinct_selection(op, lhs, rhs, active)?;
    let len = selected.len();
    let active = active.and_then(SelectivityVector::bitmap);
    if selected.is_all_selected() || selected.is_empty_selection() {
        return Vector::new_constant(
            goose_ir::ScalarValue::Boolean(selected.is_all_selected()),
            len,
        )
        .with_active_rows(active)
        .map_err(FunctionError::from_vector);
    }
    Ok(Vector::Flat(goose_vector::FlatVector::Boolean {
        values: selected.into_bitmap(),
        nulls: active.cloned(),
        len,
    }))
}

#[cfg(test)]
mod distinct_tests {
    use goose_ir::ScalarValue;
    use goose_vector::Bitmap;
    use goose_vector::MutableBitmap;

    use super::*;

    #[test]
    fn distinct_comparisons_preserve_null_nan_and_exact_numeric_keys() {
        let make =
            |values: &[ScalarValue], data_type| Vector::from_scalars(&data_type, values).unwrap();
        let values = make(
            &[
                ScalarValue::Float64(-0.0),
                ScalarValue::Float64(f64::NAN),
                ScalarValue::Null(DataType::Float64),
                ScalarValue::Float64(9_007_199_254_740_992.0),
                ScalarValue::Float64(18_446_744_073_709_551_616.0),
            ],
            DataType::Float64,
        );
        let mixed = make(
            &[
                ScalarValue::UInt64(0),
                ScalarValue::UInt64(1),
                ScalarValue::Null(DataType::UInt64),
                ScalarValue::UInt64(9_007_199_254_740_993),
                ScalarValue::UInt64(u64::MAX),
            ],
            DataType::UInt64,
        );
        for (lhs, rhs) in [(&values, &mixed), (&mixed, &values)] {
            let result =
                eval_distinct_selection(BinaryOp::IsNotDistinctFrom, lhs, rhs, None).unwrap();
            assert_eq!(result.to_indices(), vec![0, 2]);
        }
        let other = make(
            &[
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(f64::from_bits(0xfff8_0000_0000_0001)),
                ScalarValue::Null(DataType::Float64),
                ScalarValue::Float64(1.0),
                ScalarValue::Float64(1.0),
            ],
            DataType::Float64,
        );
        let mut active = MutableBitmap::new_all_unset(5);
        active.set(1);
        active.set(3);
        let selected = SelectivityVector::from_bitmap(active.freeze());
        assert_eq!(
            eval_distinct_selection(
                BinaryOp::IsNotDistinctFrom,
                &values,
                &other,
                Some(&selected)
            )
            .unwrap()
            .to_indices(),
            vec![1]
        );
        assert_eq!(
            eval_distinct_selection(BinaryOp::IsDistinctFrom, &values, &other, Some(&selected))
                .unwrap()
                .to_indices(),
            vec![3]
        );
        let null = Vector::new_null(DataType::Float64, values.len());
        let nulls =
            eval_distinct_selection(BinaryOp::IsNotDistinctFrom, &values, &null, None).unwrap();
        assert_eq!(nulls.to_indices(), vec![2]);
        assert_eq!(nulls.bitmap().map(Bitmap::count_ones), Some(1));
    }
}
