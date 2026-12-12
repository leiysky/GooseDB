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

//! Vectorized arithmetic kernels built on [`ConcreteVector`] + `vectorize_*` + `macroweave`.

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::ConcreteFlatVector;
use goose_vector::ConcreteFlatVectorBuilder;
use goose_vector::ConcreteType;
use goose_vector::ConcreteVector;
use goose_vector::Decimal128;
use goose_vector::Decimal128Type;
use goose_vector::DecimalMeta;
use goose_vector::Float64;
use goose_vector::Float64Type;
use goose_vector::Int32;
use goose_vector::Int32Type;
use goose_vector::Int64Type;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_abs as vec_eval_abs;
use goose_vector::eval_binary as vec_eval_binary;
use goose_vector::eval_unary_neg as vec_eval_unary_neg;

use crate::cast::eval_cast;
use crate::error::FunctionError;
use crate::vectorize::vectorize_1;
use crate::vectorize::vectorize_1_fallible;
use crate::vectorize::vectorize_2_fallible;

/// Evaluates binary arithmetic (`+`, `-`, `*`, `/`, `%`) respecting `active` lanes.
///
/// When `active` is `None` (all lanes active) and both operands already match `out_type` for
/// non-decimal primitives, delegates directly to `goose-vector`'s contiguous slice fast paths.
/// When `active` is `Some(sel)`, unselected lanes NEVER execute division/modulo/decimal overflow
/// checks.
pub fn eval_binary_arith(
    op: BinaryOp,
    lhs: &Vector,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
    out_type: &DataType,
) -> exn::Result<Vector, FunctionError> {
    let len = lhs.len();
    let selected = active.map_or(len, SelectivityVector::active_count);
    if selected == 0 {
        let dt = if *out_type != DataType::Null {
            out_type.clone()
        } else {
            goose_ir::decimal::arithmetic_type(&lhs.data_type(), op, &rhs.data_type())
                .unwrap_or(DataType::Null)
        };
        return Ok(Vector::new_null(dt, len));
    }

    let target_dt = if *out_type != DataType::Null {
        out_type.clone()
    } else {
        goose_ir::decimal::arithmetic_type(&lhs.data_type(), op, &rhs.data_type()).ok_or_else(
            || {
                FunctionError::type_mismatch(format!(
                    "Cannot apply {op} to {:?} and {:?}",
                    lhs.data_type(),
                    rhs.data_type()
                ))
            },
        )?
    };

    if lhs.data_type() == DataType::Null || rhs.data_type() == DataType::Null {
        return Ok(Vector::new_null(target_dt, len));
    }

    // The dense kernels derive their output type from the operands. Preserve a
    // caller's explicit decimal scale, a wider numeric output, and the masked
    // evaluator's coercions.
    let native = goose_ir::decimal::arithmetic_type(&lhs.data_type(), op, &rhs.data_type());
    let native_type = || native.as_ref() == Some(&target_dt);
    let widened = native
        .as_ref()
        .is_some_and(|n| *n != target_dt && n.is_numeric() && target_dt.is_numeric());
    if selected == len
        && (active.is_none() && !widened && !matches!(target_dt, DataType::Decimal(..))
            || native_type())
    {
        return vec_eval_binary(lhs, op, rhs).map_err(FunctionError::from_vector);
    }

    if matches!(op, BinaryOp::Div | BinaryOp::IntDiv)
        && goose_ir::decimal::parts(&lhs.data_type()).is_some()
        && goose_ir::decimal::parts(&rhs.data_type()).is_some()
    {
        return vec_eval_binary(&mask_vector(lhs, active)?, op, rhs)
            .map_err(FunctionError::from_vector);
    }
    if let DataType::Decimal(p, s) = target_dt {
        // In a mostly selected batch the contiguous coefficient loop is cheaper
        // than a scalar builder. Mark inactive rows NULL on one operand so the
        // binary kernel skips their arithmetic, including any overflow checks.
        if selected >= len.div_ceil(2) && native_type() {
            let masked = match (lhs, rhs) {
                (Vector::Flat(_), Vector::Flat(_) | Vector::Constant(_)) => {
                    vec_eval_binary(&mask_vector(lhs, active)?, op, rhs)
                }
                (Vector::Constant(_), Vector::Flat(_)) => {
                    vec_eval_binary(lhs, op, &mask_vector(rhs, active)?)
                }
                _ => return eval_fixed_decimal(lhs, op, rhs, active, p, s),
            };
            return masked.map_err(FunctionError::from_vector);
        }
        return eval_fixed_decimal(lhs, op, rhs, active, p, s);
    }
    // Cast operands lazily on active lanes only if types differ.
    let l_cast;
    let l_ref = if lhs.data_type() == target_dt {
        lhs
    } else {
        l_cast = eval_cast(lhs, active, &target_dt)?;
        &l_cast
    };
    let r_cast;
    let r_ref = if rhs.data_type() == target_dt {
        rhs
    } else {
        r_cast = eval_cast(rhs, active, &target_dt)?;
        &r_cast
    };

    // One masked operand supplies the result validity for all primitive operations.
    // Preserve a constant right operand for the scalar-broadcast kernels.
    let masked = if matches!(l_ref, Vector::Constant(_)) && !matches!(r_ref, Vector::Constant(_)) {
        vec_eval_binary(l_ref, op, &mask_vector(r_ref, active)?)
    } else {
        vec_eval_binary(&mask_vector(l_ref, active)?, op, r_ref)
    };
    masked.map_err(FunctionError::from_vector)
}

fn eval_fixed_decimal(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
    p: u8,
    s: i8,
) -> exn::Result<Vector, FunctionError> {
    let l_dec = coerce_to_decimal_input(lhs, active)?;
    let r_dec = coerce_to_decimal_input(rhs, active)?;
    let l_meta = l_dec.meta();
    let r_meta = r_dec.meta();
    let out = vectorize_2_fallible::<Decimal128Type, Decimal128Type, Decimal128Type, _>(
        &l_dec,
        &r_dec,
        active,
        DecimalMeta::new(p, s),
        |a, b| {
            let coeff = goose_ir::decimal::fixed_arithmetic(
                (a.0, l_meta.scale),
                op,
                (b.0, r_meta.scale),
                p,
                s,
            )
            .map_err(FunctionError::from_ir)?;
            Ok(Decimal128(coeff))
        },
    )?;
    Ok(out.upcast())
}

fn mask_vector(
    vector: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    vector
        .clone()
        .with_active_rows(active.and_then(SelectivityVector::bitmap))
        .map_err(FunctionError::from_vector)
}

pub fn eval_bit_not(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(arg.data_type(), arg.len()));
    }
    goose_vector::kernels::eval_bit_not(&mask_vector(arg, active)?)
        .map_err(FunctionError::from_vector)
}

fn coerce_to_decimal_input(
    vec: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<ConcreteVector<Decimal128Type>, FunctionError> {
    match vec.data_type() {
        DataType::Decimal(..) => vec
            .downcast::<Decimal128Type>()
            .ok_or_else(|| exn::Exn::new(FunctionError::type_mismatch("Expected Decimal128"))),
        DataType::Int32 => {
            let c = vec
                .downcast::<Int32Type>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected Int32"))?;
            Ok(vectorize_1::<Int32Type, Decimal128Type, _>(
                &c,
                active,
                DecimalMeta::new(10, 0),
                |v| Decimal128(i128::from(v.0)),
            ))
        }
        DataType::Int64 => {
            let c = vec
                .downcast::<Int64Type>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected Int64"))?;
            Ok(vectorize_1::<Int64Type, Decimal128Type, _>(
                &c,
                active,
                DecimalMeta::new(19, 0),
                |v| Decimal128(i128::from(v.0)),
            ))
        }
        ref dt if dt.is_integer() => {
            let (p, s) = goose_ir::decimal::parts(dt).expect("integer precision");
            eval_cast(vec, active, &DataType::Decimal(p, s))?
                .downcast::<Decimal128Type>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected Decimal128").into())
        }
        other => Err(exn::Exn::new(FunctionError::type_mismatch(format!(
            "Expected fixed-point numeric operand, got {other}"
        )))),
    }
}

fn masked_signed_unary(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    eval: fn(&Vector) -> exn::Result<Vector, goose_vector::VectorError>,
) -> exn::Result<Vector, FunctionError> {
    if arg.data_type() == DataType::Null
        || arg.is_empty()
        || active.is_some_and(SelectivityVector::is_empty_selection)
    {
        return Ok(Vector::new_null(arg.data_type(), arg.len()));
    }
    if active.is_none() {
        return eval(arg).map_err(FunctionError::from_vector);
    }
    eval(&mask_vector(arg, active)?).map_err(FunctionError::from_vector)
}

/// Evaluates unary negation on selected lanes.
pub fn eval_unary_neg(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    masked_signed_unary(arg, active, vec_eval_unary_neg)
}

/// Evaluates absolute value on selected lanes.
pub fn eval_abs(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    masked_signed_unary(arg, active, vec_eval_abs)
}

fn round_quotient(value: i128, divisor: i128) -> i128 {
    let adjustment = if (value % divisor).unsigned_abs() >= divisor as u128 / 2 {
        value.signum()
    } else {
        0
    };
    value / divisor + adjustment
}

fn round_integer(value: i128, digits: i64) -> exn::Result<i128, FunctionError> {
    if digits >= 0 {
        return Ok(value);
    }
    if digits < -38 {
        return Ok(0);
    }
    let divisor = 10i128.pow(digits.unsigned_abs() as u32);
    round_quotient(value, divisor)
        .checked_mul(divisor)
        .ok_or_else(|| FunctionError::overflow("ROUND overflow").into())
}

fn round_decimal(
    value: i128,
    scale: i8,
    digits: i64,
    precision: u8,
    out_scale: i8,
) -> exn::Result<i128, FunctionError> {
    let diff = i64::from(scale).saturating_sub(digits);
    let coefficient = if diff <= 0 {
        goose_ir::decimal::rescale(value, scale, out_scale).map_err(FunctionError::from_ir)?
    } else if diff > 38 {
        0
    } else {
        let rounded = round_quotient(value, 10i128.pow(diff as u32));
        if digits >= 0 {
            goose_ir::decimal::rescale(rounded, digits as i8, out_scale)
                .map_err(FunctionError::from_ir)?
        } else if rounded == 0 {
            0
        } else {
            10i128
                .checked_pow((i64::from(out_scale) - digits) as u32)
                .and_then(|factor| rounded.checked_mul(factor))
                .ok_or_else(|| FunctionError::overflow("ROUND overflow"))?
        }
    };
    goose_ir::decimal::checked_coefficient(coefficient, precision, out_scale)
        .map_err(|e| FunctionError::from_ir(e).into())
}

fn round_float(x: f64, digits: i64) -> f64 {
    if digits > 308 || !x.is_finite() {
        return x;
    }
    if digits < -308 {
        return 0.0f64.copysign(x);
    }
    if digits == 0 {
        return x.round();
    }
    let factor = 10f64.powi(digits.unsigned_abs() as i32);
    let magnitude = x.abs();
    let scaled = if digits > 0 {
        magnitude * factor
    } else {
        magnitude / factor
    };
    if !scaled.is_finite() {
        return x;
    }
    let rounded = if scaled.fract() == 0.5 {
        let below = if digits > 0 {
            magnitude.mul_add(factor, -scaled) < 0.
        } else {
            (-scaled).mul_add(factor, magnitude) < 0.
        };
        if below { scaled.floor() } else { scaled.ceil() }
    } else {
        scaled.round()
    };
    let result = if digits > 0 {
        rounded / factor
    } else {
        rounded * factor
    };
    result.copysign(x)
}

enum RoundDigits {
    Fixed(i64),
    Column {
        values: goose_vector::AlignedBuffer<i64>,
        valid: Option<goose_vector::Bitmap>,
    },
}

fn round_values<T: Copy + Default + Send + Sync + 'static>(
    source: &[T],
    valid: Option<&goose_vector::Bitmap>,
    digits: &RoundDigits,
    mut round: impl FnMut(T, i64) -> exn::Result<T, FunctionError>,
) -> exn::Result<(goose_vector::AlignedBuffer<T>, Option<goose_vector::Bitmap>), FunctionError> {
    let mut out = goose_vector::MutableBuffer::with_capacity(source.len());
    macro_rules! apply {
        ($valid:expr, |$i:ident| $digits:expr) => {{
            let valid: Option<&goose_vector::Bitmap> = $valid;
            if let Some(valid) = valid {
                for ($i, &value) in source.iter().enumerate() {
                    out.push(if valid.is_set($i) {
                        round(value, $digits)?
                    } else {
                        T::default()
                    });
                }
            } else {
                for ($i, &value) in source.iter().enumerate() {
                    out.push(round(value, $digits)?);
                }
            }
        }};
    }
    let validity = match digits {
        RoundDigits::Fixed(digits) => {
            apply!(valid, |_row| *digits);
            valid.cloned()
        }
        RoundDigits::Column {
            values,
            valid: digit_valid,
        } => {
            let validity = merge_validity(valid, digit_valid.as_ref());
            apply!(validity.as_ref(), |row| values[row]);
            validity
        }
    };
    Ok((out.freeze(), validity))
}

fn merge_validity(
    left: Option<&goose_vector::Bitmap>,
    right: Option<&goose_vector::Bitmap>,
) -> Option<goose_vector::Bitmap> {
    match (left, right) {
        (Some(a), Some(b)) => Some(a.bitwise_and(b)),
        (a, b) => a.or(b).cloned(),
    }
}

/// Evaluates ROUND on typed values and either fixed or per-row precision.
pub fn eval_round(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    use goose_vector::FlatVector;
    if args.is_empty() || args.len() > 2 {
        exn::bail!(FunctionError::invalid_sql("ROUND expects 1 or 2 arguments"));
    }
    let dt = if *out_type == DataType::Null {
        args[0].data_type()
    } else {
        out_type.clone()
    };
    let active = active.and_then(SelectivityVector::bitmap);
    if len == 0
        || dt == DataType::Null
        || args[0].data_type() == DataType::Null
        || active.is_some_and(|mask| !mask.any_set())
    {
        return Ok(Vector::new_null(dt, len));
    }
    let constant = args.iter().all(|arg| matches!(arg, Vector::Constant(_)));
    let first = if constant {
        args[0].slice(0, 1)
    } else {
        args[0].clone()
    };
    let source = first.try_to_flat().map_err(FunctionError::from_vector)?;
    let valid = merge_validity(source.nulls(), if constant { None } else { active });
    if valid.as_ref().is_some_and(|valid| !valid.any_set()) {
        return Ok(Vector::new_null(dt, len));
    }
    let digits = if let Some(digits) = args.get(1) {
        let digits = if constant {
            digits.slice(0, 1)
        } else {
            (*digits).clone()
        };
        let digits = if digits.data_type() == DataType::Int64 {
            digits
        } else {
            goose_vector::cast_vector_with_active(&digits, valid.as_ref(), &DataType::Int64, false)
                .map_err(FunctionError::from_vector)?
        };
        match digits {
            Vector::Constant(c) => match c.value {
                ScalarValue::Int64(value) => RoundDigits::Fixed(value),
                ScalarValue::Null(_) => return Ok(Vector::new_null(dt, len)),
                _ => unreachable!("Int64 digits"),
            },
            v => {
                let FlatVector::Int64 { values, nulls } =
                    v.try_to_flat().map_err(FunctionError::from_vector)?
                else {
                    unreachable!("Int64 digits");
                };
                RoundDigits::Column {
                    values,
                    valid: nulls,
                }
            }
        }
    } else {
        RoundDigits::Fixed(0)
    };

    macro_rules! integer {
        ($($variant:ident),+) => {
            match source {
                $(FlatVector::$variant { values, .. } => {
                    let (values, nulls) = round_values(values.as_slice(), valid.as_ref(), &digits, |value, digits| {
                        round_integer(i128::from(value), digits)?.try_into()
                            .map_err(|_| FunctionError::overflow("ROUND overflow").into())
                    })?;
                    FlatVector::$variant { values, nulls }
                })+
                FlatVector::Float32 { values, .. } => {
                    let (values, nulls) = round_values(values.as_slice(), valid.as_ref(), &digits, |value, digits| {
                        Ok(round_float(f64::from(value), digits) as f32)
                    })?;
                    FlatVector::Float32 { values, nulls }
                }
                FlatVector::Float64 { values, .. } => {
                    let (values, nulls) = round_values(values.as_slice(), valid.as_ref(), &digits, |value, digits| {
                        Ok(round_float(value, digits))
                    })?;
                    FlatVector::Float64 { values, nulls }
                }
                FlatVector::Decimal128 { values, precision, scale, .. } => {
                    let (precision, out_scale) = match dt {
                        DataType::Decimal(precision, out_scale) => (precision, out_scale),
                        _ => (precision, scale),
                    };
                    let (values, nulls) = round_values(values.as_slice(), valid.as_ref(), &digits, |value, digits| {
                        round_decimal(value, scale, digits, precision, out_scale)
                    })?;
                    FlatVector::Decimal128 { values, precision, scale: out_scale, nulls }
                }
                _ => exn::bail!(FunctionError::type_mismatch("ROUND expects a numeric argument")),
            }
        };
    }
    let result = Vector::Flat(integer!(
        Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64
    ));
    let result = goose_vector::cast_vector(&result, &dt).map_err(FunctionError::from_vector)?;
    Ok(if constant {
        Vector::new_constant(result.get_scalar(0), len)
    } else {
        result
    })
}

// The binder coerces comparable arguments to a common type. Keep borrowed
// strings and binary slices until the winning value is appended.
fn extrema<T: ConcreteType>(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    greatest: bool,
    cmp: impl for<'a> Fn(T::DatumRef<'a>, T::DatumRef<'a>) -> std::cmp::Ordering,
) -> exn::Result<Vector, FunctionError> {
    let inputs: Vec<_> = args
        .iter()
        .map(|v| v.downcast::<T>().expect("common type"))
        .collect();
    let len = inputs[0].len();
    let mut out = T::Builder::with_capacity_and_meta(len, inputs[0].meta());
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row)) {
            out.append_null();
            continue;
        }
        let values = inputs.iter().filter_map(|v| v.get(row));
        // Match Iterator::max (last equal) and min (first equal), including signed zero.
        let winner = if greatest {
            values.max_by(|a, b| cmp(*a, *b))
        } else {
            values.min_by(|a, b| cmp(*a, *b))
        };
        if let Some(v) = winner {
            out.try_append(v).map_err(FunctionError::from_vector)?;
        } else {
            out.append_null();
        }
    }
    Ok(Vector::Flat(out.finish().upcast()))
}

fn eval_extrema(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
    greatest: bool,
) -> exn::Result<Vector, FunctionError> {
    if args.iter().all(|v| v.data_type() == *out_type)
        && args.iter().any(|v| !matches!(v, Vector::Constant(_)))
    {
        if args.len() == 1 {
            return mask_vector(args[0], active);
        }
        goose_vector::with_number_types!(|T| {
            if <T as ConcreteType>::default_data_type() == *out_type {
                return extrema::<T>(args, active, greatest, |a, b| {
                    a.to_range_elem().cmp(&b.to_range_elem())
                });
            }
        });
        macro_rules! ordered {
            ($ty:ty) => {
                return extrema::<$ty>(args, active, greatest, |a, b| a.cmp(&b))
            };
        }
        match out_type {
            DataType::Decimal(..) => ordered!(Decimal128Type),
            DataType::Date32 => ordered!(goose_vector::Date32Type),
            DataType::TimestampMicros => ordered!(goose_vector::TimestampMicrosType),
            DataType::Boolean => ordered!(goose_vector::BooleanType),
            DataType::Utf8 => ordered!(goose_vector::Utf8Type),
            DataType::Binary => ordered!(goose_vector::concrete::BinaryType),
            _ => {}
        }
    }
    crate::vectorize::eval_masked_scalar(args, active, out_type, len, |row| {
        let values = row.iter().filter(|v| !v.is_null());
        let result = if greatest { values.max() } else { values.min() };
        Ok(result
            .cloned()
            .unwrap_or_else(|| ScalarValue::Null(out_type.clone())))
    })
}

pub(crate) fn eval_numeric_func(
    func: ScalarFunc,
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    use ScalarFunc::*;
    if len == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(out_type.clone(), len));
    }
    if matches!(func, Greatest | Least) {
        return eval_extrema(args, active, out_type, len, func == Greatest);
    }
    if args.iter().any(|v| {
        v.data_type() == DataType::Null || matches!(v, Vector::Constant(c) if c.value.is_null())
    }) {
        return Ok(Vector::new_null(out_type.clone(), len));
    }
    let arg = args[0];
    let dt = arg.data_type();
    let invalid = || FunctionError::type_mismatch(format!("Invalid arguments for {func}"));
    if func == Sign {
        goose_vector::with_number_types!(|T| {
            if dt == <T as ConcreteType>::default_data_type() {
                let input = arg.downcast::<T>().ok_or_else(invalid)?;
                return Ok(vectorize_1::<T, Int32Type, _>(&input, active, (), |x| {
                    // Both comparisons are false for NaN and for either signed zero.
                    Int32(i32::from(x.0 > Default::default()) - i32::from(x.0 < Default::default()))
                })
                .upcast());
            }
        });
        let input = arg.downcast::<Decimal128Type>().ok_or_else(invalid)?;
        return Ok(
            vectorize_1::<Decimal128Type, Int32Type, _>(&input, active, (), |x| {
                Int32(x.0.signum() as i32)
            })
            .upcast(),
        );
    }
    if matches!(func, Floor | Ceil | Trunc) {
        macro_rules! round_float {
            ($ty:ident, $kind:ident) => {{
                let input = arg.downcast::<goose_vector::$ty>().ok_or_else(invalid)?;
                vectorize_1::<goose_vector::$ty, goose_vector::$ty, _>(&input, active, (), |x| {
                    goose_vector::$kind(match func {
                        Floor => x.0.floor(),
                        Ceil => x.0.ceil(),
                        _ => x.0.trunc(),
                    })
                })
                .upcast()
            }};
        }
        return Ok(match dt {
            dt if dt.is_integer() => return mask_vector(arg, active),
            DataType::Float32 => round_float!(Float32Type, Float32),
            DataType::Float64 => round_float!(Float64Type, Float64),
            DataType::Decimal(p, s) => {
                let input = arg.downcast::<Decimal128Type>().ok_or_else(invalid)?;
                let factor = 10_i128.pow(s as u32);
                vectorize_1_fallible::<Decimal128Type, Decimal128Type, _>(
                    &input,
                    active,
                    DecimalMeta::new(p, 0),
                    |x| {
                        let rounded = match func {
                            Floor => x.0.div_euclid(factor),
                            Ceil => {
                                x.0.div_euclid(factor) + i128::from(x.0.rem_euclid(factor) != 0)
                            }
                            _ => x.0 / factor,
                        };
                        goose_ir::decimal::checked_coefficient(rounded, p, 0)
                            .map(Decimal128)
                            .map_err(|e| FunctionError::from_ir(e).into())
                    },
                )?
                .upcast()
            }
            _ => exn::bail!(invalid()),
        });
    }
    let input = arg.downcast::<Float64Type>().ok_or_else(invalid)?;
    if func == Power {
        let exponent = args[1].downcast::<Float64Type>().ok_or_else(invalid)?;
        return Ok(
            vectorize_2_fallible::<Float64Type, Float64Type, Float64Type, _>(
                &input,
                &exponent,
                active,
                (),
                |Float64(base), Float64(exp)| {
                    if base < 0.0 && exp.is_finite() && exp.fract() != 0.0 {
                        exn::bail!(FunctionError::invalid_sql(
                            "POWER expects an integral exponent for a negative base"
                        ));
                    }
                    Ok(Float64(base.powf(exp)))
                },
            )?
            .upcast(),
        );
    }
    Ok(
        vectorize_1_fallible::<Float64Type, Float64Type, _>(&input, active, (), |Float64(x)| {
            Ok(Float64(match func {
                Sqrt if x < 0.0 => exn::bail!(FunctionError::invalid_sql(
                    "SQRT expects a non-negative argument"
                )),
                Ln | Log10 | Log2 if x <= 0.0 => exn::bail!(FunctionError::invalid_sql(format!(
                    "{func} expects a positive argument"
                ))),
                Sqrt => x.sqrt(),
                Exp => x.exp(),
                Ln => x.ln(),
                Log10 => x.log10(),
                Log2 => x.log2(),
                _ => exn::bail!(invalid()),
            }))
        })?
        .upcast(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floor_ceil_and_sign_accept_every_integer_width() {
        let one = |func, value: ScalarValue, out: &DataType| {
            let arg = Vector::new_constant(value, 1);
            eval_numeric_func(func, &[&arg], None, out, 1)
                .unwrap()
                .get_scalar(0)
        };
        for value in [
            ScalarValue::Int8(-7),
            ScalarValue::Int16(-300),
            ScalarValue::UInt8(200),
            ScalarValue::UInt16(60_000),
            ScalarValue::UInt32(4_000_000_000),
            ScalarValue::UInt64(u64::MAX),
        ] {
            let dt = value.data_type();
            for func in [ScalarFunc::Floor, ScalarFunc::Ceil] {
                assert_eq!(one(func, value.clone(), &dt), value);
            }
            let sign = value.as_integer().unwrap().signum() as i32;
            assert_eq!(
                one(ScalarFunc::Sign, value, &DataType::Int32),
                ScalarValue::Int32(sign)
            );
        }
        assert_eq!(
            one(ScalarFunc::Sign, ScalarValue::UInt8(0), &DataType::Int32),
            ScalarValue::Int32(0)
        );
    }

    #[test]
    fn round_keeps_non_finite_values_at_any_precision() {
        for digits in [-400, -309, -1, 0, 2, 400] {
            assert_eq!(round_float(f64::INFINITY, digits), f64::INFINITY);
            assert_eq!(round_float(f64::NEG_INFINITY, digits), f64::NEG_INFINITY);
            assert!(round_float(f64::NAN, digits).is_nan());
        }
        assert_eq!(round_float(-5.0, -309).to_bits(), (-0.0f64).to_bits());
    }

    #[test]
    fn dense_arithmetic_honors_a_wider_output_type() {
        let lhs = Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(i32::MAX)]).unwrap();
        let rhs = Vector::new_constant(ScalarValue::Int32(1), 1);
        let sum = eval_binary_arith(BinaryOp::Add, &lhs, &rhs, None, &DataType::Int64).unwrap();
        assert_eq!(sum.data_type(), DataType::Int64);
        assert_eq!(
            sum.get_scalar(0),
            ScalarValue::Int64(i64::from(i32::MAX) + 1)
        );
    }

    #[test]
    fn dense_decimal_agrees_with_masked_arithmetic_and_respects_bound_precision() {
        let dt = DataType::Decimal(38, 2);
        let dec = |v| ScalarValue::Decimal128(v, 38, 2);
        let rhs = Vector::new_constant(dec(1), 3);
        let add = |values, active: Option<&SelectivityVector>, output: &DataType| {
            let lhs = Vector::from_scalars(&dt, values).unwrap();
            eval_binary_arith(BinaryOp::Add, &lhs, &rhs, active, output)
        };
        let rows = [dec(1), ScalarValue::Null(dt.clone()), dec(-1)];
        for mask in [None, Some(&SelectivityVector::all(3))] {
            let result = add(&rows, mask, &dt).unwrap();
            assert_eq!(result.get_scalar(0), dec(2));
            assert_eq!(result.get_scalar(1), ScalarValue::Null(dt.clone()));
            assert_eq!(result.get_scalar(2), dec(0));
            let custom = add(&rows, mask, &DataType::Decimal(5, 2)).unwrap();
            assert_eq!(custom.get_scalar(0), ScalarValue::Decimal128(2, 5, 2));
        }
        let dictionary = Vector::Dictionary(goose_vector::DictionaryVector {
            values: std::sync::Arc::new(Vector::from_scalars(&dt, &rows).unwrap()),
            indices: goose_vector::AlignedBuffer::from_slice(&[2, 1, 0]),
            nulls: Some(goose_vector::Bitmap::from_bools(&[true, true, false])),
        });
        let result = eval_binary_arith(BinaryOp::Add, &dictionary, &rhs, None, &dt).unwrap();
        assert_eq!(result.get_scalar(0), dec(0));
        assert!(result.is_null(1) && result.is_null(2));
        let overflow = [dec(1), dec(10_i128.pow(38) - 1), dec(-1)];
        assert!(add(&overflow, None, &dt).is_err());
        let active =
            SelectivityVector::from_bitmap(goose_vector::Bitmap::from_bools(&[true, false, true]));
        let result = add(&overflow, Some(&active), &dt).unwrap();
        assert_eq!(result.get_scalar(0), dec(2));
        assert_eq!(result.get_scalar(2), dec(0));
        let rhs = Vector::from_scalars(&dt, &[dec(3), dec(1 - 10_i128.pow(38)), dec(0)]).unwrap();
        let left = Vector::new_constant(dec(1), 3);
        let diff = eval_binary_arith(BinaryOp::Sub, &left, &rhs, Some(&active), &dt).unwrap();
        assert_eq!(diff.get_scalar(0), dec(-2));
        assert!(diff.is_null(1));
        assert_eq!(diff.get_scalar(2), dec(1));
    }
}
