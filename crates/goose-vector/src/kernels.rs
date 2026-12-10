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

mod arith;
mod cast;
mod cmp;
mod hash;

pub use arith::decimal_magnitude_bound;
pub use arith::eval_abs;
pub use arith::eval_binary;
pub use arith::eval_bit_not;
pub use arith::eval_unary_neg;
pub use arith::try_adjusted_decimal_product;
pub use arith::try_adjusted_decimal_product_selected;
pub use cast::cast_vector;
pub use cast::cast_vector_with_active;
pub use cast::try_cast_vector;
pub use cmp::eval_between_selection;
pub use cmp::eval_cmp_selection;
pub use cmp::eval_cmp_selection_with_active;
pub use cmp::eval_comparison;
pub use cmp::eval_comparison_with_active;
pub use cmp::eval_is_null;
pub use cmp::select_boolean;
use goose_ir::DataType;
use goose_ir::ScalarValue;
pub use hash::hash_key_column;
pub use hash::hash_key_row;
pub use hash::hash_vector;

use crate::bitmap::Bitmap;
use crate::buffer::MutableBuffer;
use crate::error::VectorError;
use crate::vector::FlatVector;
use crate::vector::StringViewBuilder;
use crate::vector::Vector;

pub const MAX_STRING_BYTES: usize = 16 * 1024 * 1024;

pub(crate) fn combine_nulls(a: Option<&Bitmap>, b: Option<&Bitmap>) -> Option<Bitmap> {
    match (a, b) {
        (None, None) => None,
        (Some(x), None) => Some(x.clone()),
        (None, Some(y)) => Some(y.clone()),
        (Some(x), Some(y)) => Some(x.bitwise_and(y)),
    }
}

pub fn eval_unary_not(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if let Vector::Constant(c) = vec {
        if c.value.is_null() {
            // An untyped NULL operand still produces a BOOLEAN result.
            return Ok(Vector::new_null(DataType::Boolean, c.len));
        }
        if let ScalarValue::Boolean(b) = c.value {
            return Ok(Vector::new_constant(ScalarValue::Boolean(!b), c.len));
        }
        exn::bail!(VectorError::type_mismatch(format!(
            "NOT requires Boolean, got {:?}",
            c.value
        )));
    }
    let FlatVector::Boolean { values, nulls, len } = vec.to_flat() else {
        exn::bail!(VectorError::type_mismatch(format!(
            "NOT requires Boolean, got {:?}",
            vec.data_type()
        )));
    };
    Ok(Vector::Flat(FlatVector::Boolean {
        values: values.bitwise_not(),
        nulls,
        len,
    }))
}

pub fn eval_extract_year(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if let Vector::Constant(c) = vec {
        if c.value.is_null() {
            return Ok(Vector::new_null(DataType::Int32, c.len));
        }
        let year = match &c.value {
            ScalarValue::Date32(days) => goose_ir::civil_from_days(*days).0,
            ScalarValue::TimestampMicros(us) => {
                let days = us.div_euclid(86_400_000_000) as i32;
                goose_ir::civil_from_days(days).0
            }
            other => exn::bail!(VectorError::type_mismatch(format!(
                "EXTRACT(YEAR) not supported on {other}"
            ))),
        };
        return Ok(Vector::new_constant(ScalarValue::Int32(year), c.len));
    }
    let out = match vec.to_flat() {
        FlatVector::Date32 { values, nulls } => {
            let mut out = MutableBuffer::with_capacity(values.len());
            for &d in values.as_slice() {
                out.push(goose_ir::civil_from_days(d).0);
            }
            FlatVector::Int32 {
                values: out.freeze(),
                nulls,
            }
        }
        FlatVector::TimestampMicros { values, nulls } => {
            let mut out = MutableBuffer::with_capacity(values.len());
            for &us in values.as_slice() {
                let d = us.div_euclid(86_400_000_000) as i32;
                out.push(goose_ir::civil_from_days(d).0);
            }
            FlatVector::Int32 {
                values: out.freeze(),
                nulls,
            }
        }
        other => exn::bail!(VectorError::type_mismatch(format!(
            "EXTRACT(YEAR) not supported on {:?}",
            other.data_type()
        ))),
    };
    Ok(Vector::Flat(out))
}

pub fn write_string_case(
    input: &str,
    upper: bool,
    out: &mut String,
) -> exn::Result<(), VectorError> {
    let overflow = || VectorError::overflow("String result exceeds 16 MiB");
    out.clear();
    if input.is_ascii() {
        if input.len() > MAX_STRING_BYTES {
            exn::bail!(overflow());
        }
        out.try_reserve(input.len()).map_err(|_| overflow())?;
        out.push_str(input);
        if upper {
            out.make_ascii_uppercase();
        } else {
            out.make_ascii_lowercase();
        }
        return Ok(());
    }
    if !upper && input.contains('Σ') {
        // The standard library handles contextual final sigma across case-ignorable characters.
        let bytes = input
            .chars()
            .flat_map(char::to_lowercase)
            .map(char::len_utf8)
            .sum::<usize>();
        if bytes > MAX_STRING_BYTES {
            exn::bail!(overflow());
        }
        let lowercase = input.to_lowercase();
        out.try_reserve(lowercase.len()).map_err(|_| overflow())?;
        out.push_str(&lowercase);
        return Ok(());
    }
    let mut append = |ch: char| {
        if out.len() + ch.len_utf8() > MAX_STRING_BYTES {
            return Err(overflow());
        }
        out.try_reserve(ch.len_utf8()).map_err(|_| overflow())?;
        out.push(ch);
        Ok(())
    };
    if upper {
        input
            .chars()
            .flat_map(char::to_uppercase)
            .try_for_each(&mut append)?;
    } else {
        input
            .chars()
            .flat_map(char::to_lowercase)
            .try_for_each(&mut append)?;
    }
    Ok(())
}

pub fn convert_string_case(input: &str, upper: bool) -> exn::Result<String, VectorError> {
    let mut out = String::new();
    write_string_case(input, upper, &mut out)?;
    Ok(out)
}

pub fn eval_string_upper_lower(vec: &Vector, upper: bool) -> exn::Result<Vector, VectorError> {
    eval_string_upper_lower_with_active(vec, upper, None)
}

pub fn eval_string_upper_lower_with_active(
    vec: &Vector,
    upper: bool,
    active: Option<&Bitmap>,
) -> exn::Result<Vector, VectorError> {
    let len = vec.len();
    if len == 0 || vec.data_type() == DataType::Null || active.is_some_and(|a| !a.any_set()) {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    if let Vector::Constant(c) = vec {
        if c.value.is_null() {
            return Ok(Vector::new_null(DataType::Utf8, len));
        }
        let ScalarValue::Utf8(s) = &c.value else {
            exn::bail!(VectorError::type_mismatch("Expected Utf8"));
        };
        let converted = convert_string_case(s, upper)?;
        let constant = Vector::new_constant(ScalarValue::Utf8(converted), len);
        return constant.with_active_rows(active);
    }
    let FlatVector::Utf8 {
        views,
        buffers,
        nulls,
    } = vec.try_to_flat()?
    else {
        exn::bail!(VectorError::type_mismatch("Expected Utf8"));
    };
    let valid = combine_nulls(nulls.as_ref(), active);
    let mut builder = StringViewBuilder::with_capacity(len);
    let mut scratch = String::new();
    for (i, view) in views.as_slice().iter().enumerate() {
        if valid.as_ref().is_none_or(|valid| valid.is_set(i)) {
            write_string_case(view.try_as_str(&buffers)?, upper, &mut scratch)?;
            builder.try_append_str(&scratch)?;
        } else {
            builder.append_null();
        }
    }
    Ok(Vector::Flat(builder.finish()))
}

fn char_count(bytes: &[u8]) -> usize {
    if bytes.is_ascii() {
        bytes.len()
    } else {
        bytes.iter().filter(|b| *b & 0xc0 != 0x80).count()
    }
}

pub fn eval_string_length(vec: &Vector) -> exn::Result<Vector, VectorError> {
    eval_string_length_with_active(vec, None)
}

pub fn eval_string_length_with_active(
    vec: &Vector,
    active: Option<&Bitmap>,
) -> exn::Result<Vector, VectorError> {
    eval_byte_length(vec, active, false)
}

pub fn eval_octet_length(
    vec: &Vector,
    active: Option<&Bitmap>,
) -> exn::Result<Vector, VectorError> {
    eval_byte_length(vec, active, true)
}

fn eval_byte_length(
    vec: &Vector,
    active: Option<&Bitmap>,
    octets: bool,
) -> exn::Result<Vector, VectorError> {
    let len = vec.len();
    if len == 0 || vec.data_type() == DataType::Null || active.is_some_and(|a| !a.any_set()) {
        return Ok(Vector::new_null(DataType::Int32, len));
    }
    let overflow = || VectorError::overflow("String length exceeds INT");
    let expected = || VectorError::type_mismatch("Expected text or binary");
    if let Vector::Constant(c) = vec {
        let length = match &c.value {
            ScalarValue::Null(_) => return Ok(Vector::new_null(DataType::Int32, len)),
            ScalarValue::Utf8(text) => {
                if octets {
                    text.len()
                } else {
                    char_count(text.as_bytes())
                }
            }
            ScalarValue::Binary(bytes) if octets => bytes.len(),
            _ => return Err(expected().into()),
        };
        let length = i32::try_from(length).map_err(|_| overflow())?;
        return Vector::new_constant(ScalarValue::Int32(length), len).with_active_rows(active);
    }
    let flat = vec.try_to_flat()?;
    let nulls = combine_nulls(flat.nulls(), active);
    let mut out = MutableBuffer::with_capacity(len);
    macro_rules! write_lengths {
        ($views:expr, |$view:ident| $length:expr) => {
            for (row, $view) in $views.as_slice().iter().enumerate() {
                out.push(if nulls.as_ref().is_none_or(|n| n.is_set(row)) {
                    i32::try_from($length).map_err(|_| overflow())?
                } else {
                    0
                });
            }
        };
    }
    match flat {
        FlatVector::Utf8 { views, .. } if octets => write_lengths!(views, |view| view.len),
        FlatVector::Binary { views, .. } if octets => write_lengths!(views, |view| view.0.len),
        FlatVector::Utf8 { views, buffers, .. } => {
            write_lengths!(views, |view| char_count(view.as_bytes(&buffers)))
        }
        _ => return Err(expected().into()),
    }
    Ok(Vector::Flat(FlatVector::Int32 {
        values: out.freeze(),
        nulls,
    }))
}

#[cfg(test)]
mod arithmetic_and_null_lane_tests {
    use goose_ir::BinaryOp;

    use super::*;
    use crate::bitmap::Bitmap;
    use crate::buffer::AlignedBuffer;

    #[test]
    fn checked_div_mod_neg_abs_handle_min_and_null_lanes_without_panicking() {
        let valid_min = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[i64::MIN, 10]),
            nulls: None,
        });
        let neg_one = Vector::new_constant(ScalarValue::Int64(-1), 2);
        let zero = Vector::new_constant(ScalarValue::Int64(0), 2);
        assert!(eval_binary(&valid_min, BinaryOp::IntDiv, &neg_one).is_err());
        assert_eq!(
            eval_binary(&valid_min, BinaryOp::Mod, &neg_one)
                .unwrap()
                .get_scalar(0),
            ScalarValue::Int64(0)
        );
        assert!(eval_unary_neg(&valid_min).is_err());
        assert!(eval_abs(&valid_min).is_err());

        // Inactive/NULL lane carrying i64::MIN or dividing by constant 0 must NOT error or panic.
        let masked_min = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[i64::MIN, 10]),
            nulls: Some(Bitmap::from_bools(&[false, true])),
        });
        let div_res = eval_binary(&masked_min, BinaryOp::IntDiv, &neg_one).unwrap();
        assert!(div_res.is_null(0));
        assert_eq!(div_res.get_scalar(1), ScalarValue::Int64(-10));
        let mod_res = eval_binary(&masked_min, BinaryOp::Mod, &neg_one).unwrap();
        assert!(mod_res.is_null(0));
        assert_eq!(mod_res.get_scalar(1), ScalarValue::Int64(0));
        let neg_res = eval_unary_neg(&masked_min).unwrap();
        assert!(neg_res.is_null(0));
        assert_eq!(neg_res.get_scalar(1), ScalarValue::Int64(-10));
        let abs_res = eval_abs(&masked_min).unwrap();
        assert!(abs_res.is_null(0));
        assert_eq!(abs_res.get_scalar(1), ScalarValue::Int64(10));

        let all_null = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[1, 2]),
            nulls: Some(Bitmap::from_bools(&[false, false])),
        });
        let div_zero = eval_binary(&all_null, BinaryOp::IntDiv, &zero).unwrap();
        assert!(div_zero.is_null(0) && div_zero.is_null(1));
        let mod_zero = eval_binary(&all_null, BinaryOp::Mod, &zero).unwrap();
        assert!(mod_zero.is_null(0) && mod_zero.is_null(1));

        let empty = Vector::Flat(FlatVector::Int32 {
            values: AlignedBuffer::empty(),
            nulls: None,
        });
        let empty_zero = Vector::new_constant(ScalarValue::Int32(0), 0);
        assert_eq!(
            eval_binary(&empty, BinaryOp::IntDiv, &empty_zero)
                .unwrap()
                .len(),
            0
        );
    }
}
