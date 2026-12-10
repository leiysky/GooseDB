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

use std::borrow::Cow;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;

use crate::bitmap::Bitmap;
use crate::buffer::MutableBuffer;
use crate::error::VectorError;
use crate::kernels::cast::cast_vector;
use crate::kernels::cmp::eval_comparison;
use crate::kernels::cmp::eval_logical;
use crate::kernels::combine_nulls;
use crate::vector::FlatVector;
use crate::vector::Vector;

pub(super) fn flatten_dictionary(input: &Vector) -> exn::Result<Cow<'_, Vector>, VectorError> {
    if matches!(input, Vector::Dictionary(_)) {
        Ok(Cow::Owned(Vector::Flat(input.try_to_flat()?)))
    } else {
        Ok(Cow::Borrowed(input))
    }
}

// Read native coefficients without constructing a scalar for every operand.
#[derive(Clone, Copy)]
pub(super) enum Coefficients<'a> {
    Decimal(&'a [i128]),
    I8(&'a [i8]),
    I16(&'a [i16]),
    I32(&'a [i32]),
    I64(&'a [i64]),
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
    U64(&'a [u64]),
    Constant(i128),
}

impl<'a> Coefficients<'a> {
    pub(super) fn from_vector(v: &'a Vector) -> Option<(Self, i8)> {
        Some(match v {
            Vector::Flat(FlatVector::Decimal128 { values, scale, .. }) => {
                (Self::Decimal(values.as_slice()), *scale)
            }
            Vector::Flat(FlatVector::Int8 { values, .. }) => (Self::I8(values.as_slice()), 0),
            Vector::Flat(FlatVector::Int16 { values, .. }) => (Self::I16(values.as_slice()), 0),
            Vector::Flat(FlatVector::Int32 { values, .. }) => (Self::I32(values.as_slice()), 0),
            Vector::Flat(FlatVector::Int64 { values, .. }) => (Self::I64(values.as_slice()), 0),
            Vector::Flat(FlatVector::UInt8 { values, .. }) => (Self::U8(values.as_slice()), 0),
            Vector::Flat(FlatVector::UInt16 { values, .. }) => (Self::U16(values.as_slice()), 0),
            Vector::Flat(FlatVector::UInt32 { values, .. }) => (Self::U32(values.as_slice()), 0),
            Vector::Flat(FlatVector::UInt64 { values, .. }) => (Self::U64(values.as_slice()), 0),
            Vector::Constant(c) => {
                let (v, s) = goose_ir::decimal::coefficient(&c.value)?;
                (Self::Constant(v), s)
            }
            _ => return None,
        })
    }

    #[inline(always)]
    pub(super) fn get(&self, i: usize) -> i128 {
        match self {
            Self::Decimal(v) => v[i],
            Self::I8(v) => i128::from(v[i]),
            Self::I16(v) => i128::from(v[i]),
            Self::I32(v) => i128::from(v[i]),
            Self::I64(v) => i128::from(v[i]),
            Self::U8(v) => i128::from(v[i]),
            Self::U16(v) => i128::from(v[i]),
            Self::U32(v) => i128::from(v[i]),
            Self::U64(v) => i128::from(v[i]),
            Self::Constant(v) => *v,
        }
    }
}

fn decimal_lanes(
    left: Coefficients<'_>,
    right: Coefficients<'_>,
    len: usize,
    nulls: Option<&Bitmap>,
    limit: u128,
    op: impl Fn(i128, i128) -> Option<i128>,
) -> Option<crate::AlignedBuffer<i128>> {
    fn fill(
        pairs: impl ExactSizeIterator<Item = (i128, i128)>,
        nulls: Option<&Bitmap>,
        checked: impl Fn(i128, i128) -> Option<i128>,
    ) -> Option<crate::AlignedBuffer<i128>> {
        let mut out = MutableBuffer::zeroed(pairs.len());
        for (i, (dst, (a, b))) in out.iter_mut().zip(pairs).enumerate() {
            if nulls.is_none_or(|valid| valid.is_set(i)) {
                *dst = checked(a, b)?;
            }
        }
        Some(out.freeze())
    }

    let checked = |a, b| op(a, b).filter(|v| v.unsigned_abs() < limit);
    // Expose plain slice iterators and broadcast constants to the optimizer.
    // Other physical integer widths still use the same checked operation.
    match (left, right) {
        (Coefficients::Decimal(a), Coefficients::Decimal(b)) => {
            fill(a.iter().copied().zip(b.iter().copied()), nulls, checked)
        }
        (Coefficients::Decimal(a), Coefficients::Constant(b)) => {
            fill(a.iter().copied().map(|v| (v, b)), nulls, checked)
        }
        (Coefficients::Constant(a), Coefficients::Decimal(b)) => {
            fill(b.iter().copied().map(|v| (a, v)), nulls, checked)
        }
        _ => fill(
            (0..len).map(|i| (left.get(i), right.get(i))),
            nulls,
            checked,
        ),
    }
}

#[inline]
fn checked_decimal_product(a: i128, b: i128) -> Option<i128> {
    match (i64::try_from(a), i64::try_from(b)) {
        (Ok(a), Ok(b)) => Some(i128::from(a) * i128::from(b)),
        _ => a.checked_mul(b),
    }
}

/// Upper bound on absolute coefficients. Sign normalization maps a negative
/// coefficient to its magnitude minus one, including at the signed minimum.
pub fn decimal_magnitude_bound(values: &[i128]) -> u128 {
    let mut lo0 = 0u64;
    let mut hi0 = 0u64;
    let mut lo1 = 0u64;
    let mut hi1 = 0u64;
    let (chunks, rem) = values.as_chunks::<2>();
    for &[x0, x1] in chunks {
        let h0 = (x0 >> 64) as i64;
        let s0 = (h0 >> 63) as u64;
        lo0 |= (x0 as u64) ^ s0;
        hi0 |= (h0 as u64) ^ s0;

        let h1 = (x1 >> 64) as i64;
        let s1 = (h1 >> 63) as u64;
        lo1 |= (x1 as u64) ^ s1;
        hi1 |= (h1 as u64) ^ s1;
    }
    for &x in rem {
        let h = (x >> 64) as i64;
        let s = (h >> 63) as u64;
        lo0 |= (x as u64) ^ s;
        hi0 |= (h as u64) ^ s;
    }
    (u128::from(lo0 | lo1) | (u128::from(hi0 | hi1) << 64)).saturating_add(1)
}

/// Evaluate a dense exact product with a literal addition or subtraction on one
/// operand. The boolean in `adjustment` identifies a left-hand literal. Any
/// unsupported scale or failed check returns to the ordinary two kernels,
/// preserving their error ordering and wide-intermediate semantics.
pub fn try_adjusted_decimal_product(
    factor: &Vector,
    input: &Vector,
    literal: &goose_ir::ScalarValue,
    adjustment: (BinaryOp, bool),
    intermediate: &DataType,
    output: &DataType,
) -> Option<Vector> {
    try_adjusted_decimal_product_selected(
        factor,
        input,
        literal,
        adjustment,
        intermediate,
        output,
        None,
    )
}

pub fn try_adjusted_decimal_product_selected(
    factor: &Vector,
    input: &Vector,
    literal: &goose_ir::ScalarValue,
    adjustment: (BinaryOp, bool),
    intermediate: &DataType,
    output: &DataType,
    active: Option<&Bitmap>,
) -> Option<Vector> {
    fn dense<'a>(v: &'a Vector, active: Option<&Bitmap>) -> Option<(&'a [i128], i8)> {
        match v {
            Vector::Flat(FlatVector::Decimal128 {
                values,
                precision: p @ 1..=38,
                scale,
                nulls,
            }) if (0..=(*p as i8)).contains(scale)
                && (nulls.is_none() || nulls.as_ref() == active) =>
            {
                Some((values.as_slice(), *scale))
            }
            _ => None,
        }
    }
    let (factor, factor_scale) = dense(factor, active)?;
    let (input, input_scale) = dense(input, active)?;
    let (DataType::Decimal(ip @ 1..=38, is), DataType::Decimal(p @ 1..=38, s)) =
        (intermediate, output)
    else {
        return None;
    };
    let (constant, cs) = goose_ir::decimal::coefficient(literal)?;
    if !(0..=(*ip as i8)).contains(is)
        || !(0..=(*p as i8)).contains(s)
        || cs < 0
        || input_scale != *is
        || cs > *is
        || i16::from(factor_scale) + i16::from(*is) != i16::from(*s)
        || input.len() != factor.len()
        || active.is_some_and(|mask| mask.len() != input.len())
        || !matches!(adjustment.0, BinaryOp::Add | BinaryOp::Sub)
    {
        return None;
    }
    let constant = goose_ir::decimal::rescale(constant, cs, *is).ok()?;
    let inner_limit = 10u128.pow((*ip).into());
    let limit = 10u128.pow((*p).into());
    // Single-pass optimistic narrow i64 multiply + exact magnitude proof: avoids two
    // extra full-array scans of `factor` and `input` before the multiply loop.
    fn try_narrow_products_single_pass(
        factor: &[i128],
        input: &[i128],
        constant_abs: u128,
        inner_limit: u128,
        limit: u128,
        adjust: impl Fn(i64) -> i64,
    ) -> Option<crate::AlignedBuffer<i128>> {
        let mut f_lo = 0u64;
        let mut f_hi = 0u64;
        let mut x_lo = 0u64;
        let mut x_hi = 0u64;
        let out = crate::AlignedBuffer::from_fn(input.len(), |i| {
            let f = factor[i];
            let fh = (f >> 64) as i64;
            let fs = (fh >> 63) as u64;
            f_lo |= (f as u64) ^ fs;
            f_hi |= (fh as u64) ^ fs;

            let x = input[i];
            let xh = (x >> 64) as i64;
            let xs = (xh >> 63) as u64;
            x_lo |= (x as u64) ^ xs;
            x_hi |= (xh as u64) ^ xs;

            i128::from((f as i64).wrapping_mul(adjust(x as i64)))
        });
        let f_bound = (u128::from(f_lo) | (u128::from(f_hi) << 64)).saturating_add(1);
        let adj_bound = (u128::from(x_lo) | (u128::from(x_hi) << 64))
            .saturating_add(1)
            .saturating_add(constant_abs);
        let ok = f_bound <= i64::MAX as u128
            && adj_bound <= i64::MAX as u128
            && adj_bound < inner_limit
            && f_bound.saturating_mul(adj_bound) <= i64::MAX as u128
            && f_bound.saturating_mul(adj_bound) < limit;
        ok.then_some(out)
    }
    let fast = if input.len() >= 32 {
        i64::try_from(constant).ok().and_then(|k| {
            let cabs = constant.unsigned_abs();
            match adjustment {
                (BinaryOp::Add, _) => {
                    try_narrow_products_single_pass(factor, input, cabs, inner_limit, limit, |x| {
                        x.wrapping_add(k)
                    })
                }
                (BinaryOp::Sub, false) => {
                    try_narrow_products_single_pass(factor, input, cabs, inner_limit, limit, |x| {
                        x.wrapping_sub(k)
                    })
                }
                (BinaryOp::Sub, true) => {
                    try_narrow_products_single_pass(factor, input, cabs, inner_limit, limit, |x| {
                        k.wrapping_sub(x)
                    })
                }
                _ => None,
            }
        })
    } else {
        None
    };
    let values = match fast {
        Some(out) => out,
        None => crate::AlignedBuffer::try_from_fn(input.len(), |i| {
            if active.is_some_and(|mask| !mask.is_set(i)) {
                return Some(0);
            }
            let x = input[i];
            let adjusted = match adjustment {
                (BinaryOp::Add, _) => x.checked_add(constant),
                (BinaryOp::Sub, false) => x.checked_sub(constant),
                (BinaryOp::Sub, true) => constant.checked_sub(x),
                _ => None,
            }
            .filter(|x| x.unsigned_abs() < inner_limit)?;
            checked_decimal_product(factor[i], adjusted).filter(|x| x.unsigned_abs() < limit)
        })?,
    };
    Some(Vector::Flat(FlatVector::Decimal128 {
        values,
        precision: *p,
        scale: *s,
        nulls: active.cloned(),
    }))
}

fn unscaled_arithmetic(
    left: &Coefficients<'_>,
    right: &Coefficients<'_>,
    scales: (i8, i8),
    op: BinaryOp,
    output: (u8, i8),
    len: usize,
    nulls: &Option<Bitmap>,
) -> Option<exn::Result<Vector, VectorError>> {
    let (precision, scale) = output;
    // Align a broadcast addend once per batch. If scaling does not fit i128,
    // leave it to fixed_arithmetic, which supports wide intermediate cancellation.
    let align = |operand, from| match operand {
        Coefficients::Constant(value)
            if from != scale && matches!(op, BinaryOp::Add | BinaryOp::Sub) =>
        {
            goose_ir::decimal::rescale(value, from, scale)
                .map_or((operand, from), |v| (Coefficients::Constant(v), scale))
        }
        _ => (operand, from),
    };
    let (left, sx) = align(*left, scales.0);
    let (right, sy) = align(*right, scales.1);
    let limit = 10u128.pow(precision.into());
    let fast_add_sub = |is_add: bool| -> Option<crate::AlignedBuffer<i128>> {
        // `decimal_magnitude_bound(s)` satisfies `|s[i]| <= bound` (equality holds for negative
        // values like `-(10^38 - 1)` whose complement + 1 equals `|x|`). Strict `< limit`
        // guarantees `|a[i] ± b[i]| <= bound(a) + bound(b) < limit` on every lane.
        let can_wrap = match (left, right) {
            (Coefficients::Decimal(a), Coefficients::Decimal(b)) => {
                decimal_magnitude_bound(a).saturating_add(decimal_magnitude_bound(b)) < limit
            }
            (Coefficients::Decimal(a), Coefficients::Constant(b))
            | (Coefficients::Constant(b), Coefficients::Decimal(a)) => {
                decimal_magnitude_bound(a).saturating_add(b.unsigned_abs()) < limit
            }
            _ => false,
        };
        if !can_wrap {
            return None;
        }
        let _phase = goose_ir::timeline::phase("decimal fast add/sub");
        Some(match (left, right, is_add) {
            (Coefficients::Decimal(a), Coefficients::Decimal(b), true) => {
                crate::AlignedBuffer::from_fn(len, |i| a[i].wrapping_add(b[i]))
            }
            (Coefficients::Decimal(a), Coefficients::Decimal(b), false) => {
                crate::AlignedBuffer::from_fn(len, |i| a[i].wrapping_sub(b[i]))
            }
            (Coefficients::Decimal(a), Coefficients::Constant(b), true) => {
                crate::AlignedBuffer::from_fn(len, |i| a[i].wrapping_add(b))
            }
            (Coefficients::Decimal(a), Coefficients::Constant(b), false) => {
                crate::AlignedBuffer::from_fn(len, |i| a[i].wrapping_sub(b))
            }
            (Coefficients::Constant(a), Coefficients::Decimal(b), true) => {
                crate::AlignedBuffer::from_fn(len, |i| a.wrapping_add(b[i]))
            }
            (Coefficients::Constant(a), Coefficients::Decimal(b), false) => {
                crate::AlignedBuffer::from_fn(len, |i| a.wrapping_sub(b[i]))
            }
            _ => unreachable!(),
        })
    };
    let values = match op {
        BinaryOp::Add if sx == scale && sy == scale => fast_add_sub(true)
            .or_else(|| decimal_lanes(left, right, len, nulls.as_ref(), limit, i128::checked_add)),
        BinaryOp::Sub if sx == scale && sy == scale => fast_add_sub(false)
            .or_else(|| decimal_lanes(left, right, len, nulls.as_ref(), limit, i128::checked_sub)),
        BinaryOp::Mul if i16::from(sx) + i16::from(sy) == i16::from(scale) => {
            // Two signed machine words always have an exact i128 product. The
            // first pair selects a loop; every later pair still checks its width.
            if len > 0 && i64::try_from(left.get(0)).is_ok() && i64::try_from(right.get(0)).is_ok()
            {
                decimal_lanes(
                    left,
                    right,
                    len,
                    nulls.as_ref(),
                    limit,
                    checked_decimal_product,
                )
            } else {
                decimal_lanes(left, right, len, nulls.as_ref(), limit, i128::checked_mul)
            }
        }
        _ => return None,
    };
    let Some(values) = values else {
        return Some(Err(VectorError::overflow(format!(
            "DECIMAL({precision},{scale}) overflow"
        ))
        .into()));
    };
    Some(Ok(Vector::Flat(FlatVector::Decimal128 {
        values,
        precision,
        scale,
        nulls: nulls.clone(),
    })))
}

/// Vectorized binary arithmetic and comparison kernels.
macro_rules! checked_integer_op {
    ($op:expr, $a:expr, $b:expr) => {{
        let a = $a;
        let b = $b;
        let value = match $op {
            BinaryOp::Add => a.checked_add(b),
            BinaryOp::Sub => a.checked_sub(b),
            BinaryOp::Mul => a.checked_mul(b),
            BinaryOp::IntDiv | BinaryOp::Mod if b == 0 => {
                exn::bail!(VectorError::division_by_zero(if $op == BinaryOp::IntDiv {
                    "Division by zero"
                } else {
                    "Modulo by zero"
                }));
            }
            BinaryOp::IntDiv => a.checked_div(b),
            // The divisor has been checked. MIN % -1 has the representable remainder zero.
            BinaryOp::Mod => Some(a.wrapping_rem(b)),
            BinaryOp::BitAnd => Some(a & b),
            BinaryOp::BitOr => Some(a | b),
            BinaryOp::BitXor => Some(a ^ b),
            BinaryOp::ShiftLeft => u32::try_from(b)
                .ok()
                .and_then(|n| a.checked_shl(n).filter(|&res| (res >> n) == a)),
            BinaryOp::ShiftRight => u32::try_from(b).ok().and_then(|n| a.checked_shr(n)),
            _ => unreachable!(),
        };
        value.ok_or_else(|| {
            VectorError::overflow(match $op {
                BinaryOp::IntDiv => "Integer division overflow",
                _ => "Integer arithmetic overflow",
            })
        })?
    }};
}

/// Integer inputs use true division with a checked divisor. Preserve the input
/// types until this point so an explicit float divisor retains IEEE semantics.
fn integer_true_division(lhs: &Vector, rhs: &Vector) -> exn::Result<Vector, VectorError> {
    let quotient = |a: i128, b: i128| {
        if b == 0 {
            Err(VectorError::division_by_zero("Division by zero"))
        } else {
            Ok(a as f64 / b as f64)
        }
    };
    let len = lhs.len();
    if len == 0 {
        return Ok(Vector::new_null(DataType::Float64, 0));
    }
    if let (Vector::Constant(a), Vector::Constant(b)) = (lhs, rhs) {
        let value = match (a.value.as_integer(), b.value.as_integer()) {
            (Some(x), Some(y)) => ScalarValue::Float64(quotient(x, y)?),
            _ => ScalarValue::Null(DataType::Float64),
        };
        return Ok(Vector::new_constant(value, len));
    }
    let lhs = flatten_dictionary(lhs)?;
    let rhs = flatten_dictionary(rhs)?;
    let nulls = combine_nulls(lhs.null_bitmap().as_ref(), rhs.null_bitmap().as_ref());
    if nulls.as_ref().is_some_and(|valid| !valid.any_set()) {
        return Ok(Vector::new_null(DataType::Float64, len));
    }
    let (a, _) = Coefficients::from_vector(&lhs).expect("integer dividend");
    let (b, _) = Coefficients::from_vector(&rhs).expect("integer divisor");
    let mut values = MutableBuffer::zeroed(len);
    for (i, value) in values.iter_mut().enumerate() {
        if nulls.as_ref().is_none_or(|valid| valid.is_set(i)) {
            *value = quotient(a.get(i), b.get(i))?;
        }
    }
    Ok(Vector::Flat(FlatVector::Float64 {
        values: values.freeze(),
        nulls,
    }))
}

pub fn eval_binary(lhs: &Vector, op: BinaryOp, rhs: &Vector) -> exn::Result<Vector, VectorError> {
    assert_eq!(lhs.len(), rhs.len());
    let len = lhs.len();

    if op.is_logical() {
        return eval_logical(lhs, op, rhs);
    }
    if op.is_comparison() {
        return eval_comparison(lhs, op, rhs);
    }

    let lt = lhs.data_type();
    let rt = rhs.data_type();
    if matches!(op, BinaryOp::Div | BinaryOp::IntDiv) {
        let result = goose_ir::decimal::arithmetic_type(&lt, op, &rt).ok_or_else(|| {
            VectorError::type_mismatch(format!("Cannot apply {op} to {lt} and {rt}"))
        })?;
        if lt == DataType::Null || rt == DataType::Null {
            return Ok(Vector::new_null(result, len));
        }
        if op == BinaryOp::Div && lt.is_integer() && rt.is_integer() {
            return integer_true_division(lhs, rhs);
        }
    }
    let common = DataType::coerce(&lt, &rt);
    if op.is_bitwise()
        && !common
            .as_ref()
            .is_some_and(|dt| dt.is_integer() || *dt == DataType::Null)
    {
        exn::bail!(VectorError::type_mismatch(
            "Bitwise operations require integer operands"
        ));
    }
    if matches!(lhs.data_type(), DataType::Decimal(..))
        || matches!(rhs.data_type(), DataType::Decimal(..))
        || matches!(common, Some(DataType::Decimal(..)))
    {
        let dt = goose_ir::decimal::arithmetic_type(&lhs.data_type(), op, &rhs.data_type())
            .ok_or_else(|| VectorError::type_mismatch("Incompatible decimal operands"))?;
        if len == 0 {
            return Ok(Vector::new_null(dt, 0));
        }
        if let (Vector::Constant(a), Vector::Constant(b)) = (lhs, rhs) {
            return Ok(Vector::new_constant(
                goose_ir::decimal::arithmetic(&a.value, op, &b.value).map_err(VectorError::from)?,
                len,
            ));
        }
        let nulls = combine_nulls(lhs.null_bitmap().as_ref(), rhs.null_bitmap().as_ref());
        if dt == DataType::Float64 {
            if let Vector::Constant(rhs_const) = rhs {
                let ScalarValue::Float64(y) = rhs_const
                    .value
                    .cast_to(&DataType::Float64)
                    .map_err(VectorError::from)?
                else {
                    return Ok(Vector::new_null(dt, len));
                };
                if op == BinaryOp::Div && !lt.is_float() && !rt.is_float() && y == 0.0 {
                    if nulls.as_ref().is_none_or(Bitmap::any_set) {
                        exn::bail!(VectorError::division_by_zero("Division by zero"));
                    }
                    return Ok(Vector::new_null(dt, len));
                }
                // Fused single-pass Decimal128 / constant -> Float64 (avoids intermediate
                // Float64 cast buffer, Constant expansion, and software i128->f64).
                if op == BinaryOp::Div {
                    if let Vector::Flat(FlatVector::Decimal128 { values, scale, .. }) = lhs {
                        let slice = values.as_slice();
                        if decimal_magnitude_bound(slice) <= i64::MAX as u128 {
                            let _phase = goose_ir::timeline::phase("decimal fused div const");
                            let d = 10f64.powi(i32::from(*scale));
                            let exact_pow2 = y.is_finite()
                                && y != 0.0
                                && (y.to_bits() & ((1u64 << 52) - 1)) == 0
                                && (-18..=18).contains(scale)
                                && y.abs() >= f64::from_bits(0x39B0_0000_0000_0000) // 2^-100
                                && y.abs() <= f64::from_bits(0x4630_0000_0000_0000); // 2^100
                            let out = if exact_pow2 {
                                let denom = d * y;
                                crate::AlignedBuffer::from_fn(len, |i| {
                                    (slice[i] as i64) as f64 / denom
                                })
                            } else if *scale == 0 {
                                crate::AlignedBuffer::from_fn(len, |i| (slice[i] as i64) as f64 / y)
                            } else {
                                crate::AlignedBuffer::from_fn(len, |i| {
                                    ((slice[i] as i64) as f64 / d) / y
                                })
                            };
                            return Ok(Vector::Flat(FlatVector::Float64 { values: out, nulls }));
                        }
                    }
                }
                let left = cast_vector(lhs, &dt)?.to_flat();
                let FlatVector::Float64 { values: a, .. } = &left else {
                    unreachable!()
                };
                let slice = a.as_slice();
                let out = match op {
                    BinaryOp::Add => crate::AlignedBuffer::from_fn(len, |i| slice[i] + y),
                    BinaryOp::Sub => crate::AlignedBuffer::from_fn(len, |i| slice[i] - y),
                    BinaryOp::Mul => crate::AlignedBuffer::from_fn(len, |i| slice[i] * y),
                    BinaryOp::Div => crate::AlignedBuffer::from_fn(len, |i| slice[i] / y),
                    BinaryOp::Mod => crate::AlignedBuffer::from_fn(len, |i| slice[i] % y),
                    _ => unreachable!(),
                };
                return Ok(Vector::Flat(FlatVector::Float64 { values: out, nulls }));
            }
            let left = cast_vector(lhs, &dt)?.to_flat();
            let right = cast_vector(rhs, &dt)?.to_flat();
            let (FlatVector::Float64 { values: a, .. }, FlatVector::Float64 { values: b, .. }) =
                (&left, &right)
            else {
                unreachable!()
            };
            let mut out = MutableBuffer::with_capacity(len);
            for (i, (&x, &y)) in a.as_slice().iter().zip(b.as_slice()).enumerate() {
                let valid = nulls.as_ref().is_none_or(|n| n.is_set(i));
                let v = if !valid {
                    0.0
                } else {
                    match op {
                        BinaryOp::Add => x + y,
                        BinaryOp::Sub => x - y,
                        BinaryOp::Mul => x * y,
                        BinaryOp::Div if !lt.is_float() && !rt.is_float() && y == 0.0 => {
                            exn::bail!(VectorError::division_by_zero("Division by zero"));
                        }
                        BinaryOp::Div => x / y,
                        BinaryOp::Mod => x % y,
                        _ => unreachable!(),
                    }
                };
                out.push(v);
            }
            return Ok(Vector::Flat(FlatVector::Float64 {
                values: out.freeze(),
                nulls,
            }));
        }
        let DataType::Decimal(precision, scale) = dt else {
            unreachable!()
        };
        if nulls.as_ref().is_some_and(|n| !n.any_set()) {
            return Ok(Vector::new_null(dt, len));
        }
        let lhs = flatten_dictionary(lhs)?;
        let rhs = flatten_dictionary(rhs)?;
        let mismatch = || VectorError::type_mismatch("Expected fixed-point operand");
        let (left, sx) = Coefficients::from_vector(&lhs).ok_or_else(mismatch)?;
        let (right, sy) = Coefficients::from_vector(&rhs).ok_or_else(mismatch)?;
        if let Some(result) =
            unscaled_arithmetic(&left, &right, (sx, sy), op, (precision, scale), len, &nulls)
        {
            return result;
        }
        let mut out = MutableBuffer::with_capacity(len);
        for i in 0..len {
            if nulls.as_ref().is_some_and(|valid| !valid.is_set(i)) {
                out.push(0);
                continue;
            }
            let a = (left.get(i), sx);
            let b = (right.get(i), sy);
            out.push(
                goose_ir::decimal::fixed_arithmetic(a, op, b, precision, scale)
                    .map_err(VectorError::from)?,
            );
        }
        return Ok(Vector::Flat(FlatVector::Decimal128 {
            values: out.freeze(),
            precision,
            scale,
            nulls,
        }));
    }
    let target_dt = common.ok_or_else(|| {
        VectorError::type_mismatch(format!(
            "Cannot apply {op} to {:?} and {:?}",
            lhs.data_type(),
            rhs.data_type()
        ))
    })?;
    if len == 0 {
        return Ok(Vector::new_null(target_dt, 0));
    }
    if let (Vector::Constant(lc), Vector::Constant(rc)) = (lhs, rhs) {
        let val = eval_scalar_arith(&lc.value, op, &rc.value)?;
        return Ok(Vector::new_constant(val, len));
    }
    let lhs_cast = if lhs.data_type() != target_dt {
        cast_vector(lhs, &target_dt)?
    } else {
        lhs.clone()
    };
    let rhs_cast = if rhs.data_type() != target_dt {
        cast_vector(rhs, &target_dt)?
    } else {
        rhs.clone()
    };

    macro_rules! flat_prim_pair {
        ($variant:ident, $lvec:expr) => {{
            let l_holder;
            let (l_vals, l_nulls) = match &$lvec {
                Vector::Flat(FlatVector::$variant { values, nulls }) => {
                    (values.clone(), nulls.clone())
                }
                _ => {
                    l_holder = $lvec.to_flat();
                    let FlatVector::$variant { values, nulls } = l_holder else {
                        unreachable!()
                    };
                    (values, nulls)
                }
            };
            (l_vals, l_nulls)
        }};
    }

    macro_rules! checked_pairs {
        ($pairs:expr, $nulls:expr, $out:expr, $method:ident) => {{
            $out.resize(len, 0);
            let slots = $out.as_mut_slice().iter_mut().zip($pairs);
            let mut overflow = false;
            if let Some(valid) = $nulls {
                for (i, (slot, (a, b))) in slots.enumerate() {
                    if valid.is_set(i) {
                        let (value, failed) = a.$method(b);
                        *slot = value;
                        overflow |= failed;
                    }
                }
            } else {
                for (slot, (a, b)) in slots {
                    let (value, failed) = a.$method(b);
                    *slot = value;
                    overflow |= failed;
                }
            }
            if overflow {
                exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
            }
        }};
    }

    // Pick the constant or flat right-hand representation once, outside the typed loop.
    macro_rules! arithmetic_lanes {
        ($kind:ident, $ty:ty, $kernel:ident) => {{
            let (left, left_nulls) = flat_prim_pair!($kind, lhs_cast);
            let left = left.as_slice().iter().copied();
            let mut out = MutableBuffer::<$ty>::with_capacity(len);
            let nulls = match &rhs_cast {
                Vector::Constant(c) => {
                    let ScalarValue::$kind(right) = c.value else {
                        return Ok(Vector::new_null(target_dt, len));
                    };
                    $kernel!(left.zip(std::iter::repeat(right)), left_nulls.as_ref(), out);
                    left_nulls
                }
                _ => {
                    let (right, right_nulls) = flat_prim_pair!($kind, rhs_cast);
                    let nulls = combine_nulls(left_nulls.as_ref(), right_nulls.as_ref());
                    $kernel!(
                        left.zip(right.as_slice().iter().copied()),
                        nulls.as_ref(),
                        out
                    );
                    nulls
                }
            };
            Vector::Flat(FlatVector::$kind {
                values: out.freeze(),
                nulls,
            })
        }};
    }

    macro_rules! integer_lanes {
        ($pairs:expr, $nulls:expr, $out:expr) => {{
            match op {
                BinaryOp::Add => checked_pairs!($pairs, $nulls, $out, overflowing_add),
                BinaryOp::Sub => checked_pairs!($pairs, $nulls, $out, overflowing_sub),
                BinaryOp::Mul => checked_pairs!($pairs, $nulls, $out, overflowing_mul),
                BinaryOp::IntDiv | BinaryOp::Mod => {
                    for (i, (a, b)) in $pairs.enumerate() {
                        $out.push(if $nulls.is_none_or(|valid| valid.is_set(i)) {
                            checked_integer_op!(op, a, b)
                        } else {
                            0
                        });
                    }
                }
                _ => unreachable!(),
            }
        }};
    }

    macro_rules! float_lanes {
        ($pairs:expr, $nulls:expr, $out:expr) => {{
            match op {
                BinaryOp::Add => $pairs.for_each(|(a, b)| $out.push(a + b)),
                BinaryOp::Sub => $pairs.for_each(|(a, b)| $out.push(a - b)),
                BinaryOp::Mul => $pairs.for_each(|(a, b)| $out.push(a * b)),
                BinaryOp::Div | BinaryOp::Mod => {
                    for (i, (a, b)) in $pairs.enumerate() {
                        $out.push(if $nulls.is_some_and(|valid| !valid.is_set(i)) {
                            0.0
                        } else if op == BinaryOp::Div {
                            a / b
                        } else {
                            a % b
                        });
                    }
                }
                _ => unreachable!(),
            }
        }};
    }

    macro_rules! checked_arith_loop {
        ($variant:ident) => {{
            let (left, ln) = flat_prim_pair!($variant, lhs_cast);
            let (right, rn) = flat_prim_pair!($variant, rhs_cast);
            let nulls = combine_nulls(ln.as_ref(), rn.as_ref());
            let mut out = MutableBuffer::with_capacity(len);
            for (i, (&a, &b)) in left.iter().zip(right.iter()).enumerate() {
                out.push(if nulls.as_ref().is_none_or(|n| n.is_set(i)) {
                    checked_integer_op!(op, a, b)
                } else {
                    0
                });
            }
            Vector::Flat(FlatVector::$variant {
                values: out.freeze(),
                nulls,
            })
        }};
    }

    let out = match target_dt {
        DataType::Int8 => checked_arith_loop!(Int8),
        DataType::Int16 => checked_arith_loop!(Int16),
        DataType::UInt8 => checked_arith_loop!(UInt8),
        DataType::UInt16 => checked_arith_loop!(UInt16),
        DataType::UInt32 => checked_arith_loop!(UInt32),
        DataType::UInt64 => checked_arith_loop!(UInt64),
        DataType::Int32 if op.is_bitwise() => checked_arith_loop!(Int32),
        DataType::Int64 if op.is_bitwise() => checked_arith_loop!(Int64),
        DataType::Int32 => arithmetic_lanes!(Int32, i32, integer_lanes),
        DataType::Int64 => arithmetic_lanes!(Int64, i64, integer_lanes),
        DataType::Float32 => arithmetic_lanes!(Float32, f32, float_lanes),
        DataType::Float64 => arithmetic_lanes!(Float64, f64, float_lanes),
        DataType::Null => Vector::new_null(DataType::Null, len),
        other => exn::bail!(VectorError::type_mismatch(format!(
            "Arithmetic not supported on {other:?}"
        ))),
    };
    Ok(out)
}

fn eval_scalar_arith(
    l: &ScalarValue,
    op: BinaryOp,
    r: &ScalarValue,
) -> exn::Result<ScalarValue, VectorError> {
    if l.is_null() || r.is_null() {
        let dt = DataType::coerce(&l.data_type(), &r.data_type()).unwrap_or(DataType::Null);
        return Ok(ScalarValue::Null(dt));
    }
    let dt = DataType::coerce(&l.data_type(), &r.data_type())
        .ok_or_else(|| VectorError::type_mismatch(format!("Cannot apply {op} to {l} and {r}")))?;
    let lc = l.cast_to(&dt).map_err(VectorError::from)?;
    let rc = r.cast_to(&dt).map_err(VectorError::from)?;
    macroweave::splice!(
        Var in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64] {
            match (&lc, &rc) {
                #( (ScalarValue::Var(a), ScalarValue::Var(b)) =>
                    return Ok(ScalarValue::Var(checked_integer_op!(op, *a, *b))), )*
                _ => {}
            }
        }
    );
    macroweave::splice!(
        FltVar in [Float32, Float64] {
            match (lc, rc) {
                #(
                    (ScalarValue::FltVar(a), ScalarValue::FltVar(b)) => Ok(ScalarValue::FltVar(match op {
                        BinaryOp::Add => a + b,
                        BinaryOp::Sub => a - b,
                        BinaryOp::Mul => a * b,
                        BinaryOp::Div => a / b,
                        BinaryOp::Mod => a % b,
                        _ => unreachable!(),
                    })),
                )*
                _ => exn::bail!(VectorError::type_mismatch(format!(
                    "Unsupported arithmetic operands {l} {op} {r}"
                ))),
            }
        }
    )
}

#[inline]
fn eval_checked_int_slice<T: Copy + Default + Send + Sync + 'static>(
    values: &[T],
    nulls: Option<&Bitmap>,
    overflow_msg: &str,
    mut f: impl FnMut(T) -> Option<T>,
) -> exn::Result<crate::buffer::AlignedBuffer<T>, VectorError> {
    let mut out = MutableBuffer::with_capacity(values.len());
    for (i, &v) in values.iter().enumerate() {
        if nulls.is_none_or(|n| n.is_set(i)) {
            let res = f(v).ok_or_else(|| VectorError::overflow(overflow_msg))?;
            out.push(res);
        } else {
            out.push(T::default());
        }
    }
    Ok(out.freeze())
}

macro_rules! eval_signed_unary {
    (
        $vec:expr,
        op_name: $op_name:literal,
        int_overflow: $int_overflow:literal,
        dec_overflow: $dec_overflow:literal,
        int_fn: $int_fn:ident,
        f32_fn: $f32_fn:expr,
        f64_fn: $f64_fn:expr
    ) => {{
        let vec = $vec;
        let f32_fn = $f32_fn;
        let f64_fn = $f64_fn;
        if matches!(vec.data_type(), DataType::Decimal(..)) {
            let FlatVector::Decimal128 {
                values,
                precision,
                scale,
                nulls,
            } = vec.to_flat()
            else {
                unreachable!()
            };
            let frozen = eval_checked_int_slice(
                values.as_slice(),
                nulls.as_ref(),
                $dec_overflow,
                i128::$int_fn,
            )?;
            return Ok(Vector::Flat(FlatVector::Decimal128 {
                values: frozen,
                precision,
                scale,
                nulls,
            }));
        }
        if let Vector::Constant(c) = vec {
            if c.value.is_null() || c.len == 0 {
                return Ok(vec.clone());
            }
            let v = match &c.value {
                ScalarValue::Int8(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int8)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Int16(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int16)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Int32(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int32)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Int64(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int64)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Float32(x) => ScalarValue::Float32(f32_fn(*x)),
                ScalarValue::Float64(x) => ScalarValue::Float64(f64_fn(*x)),
                other => exn::bail!(VectorError::type_mismatch(format!(
                    "{} not supported on {other}",
                    $op_name
                ))),
            };
            return Ok(Vector::new_constant(v, c.len));
        }
        let out = match vec.to_flat() {
            FlatVector::Int8 { values, nulls } => FlatVector::Int8 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i8::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Int16 { values, nulls } => FlatVector::Int16 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i16::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Int32 { values, nulls } => FlatVector::Int32 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i32::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Int64 { values, nulls } => FlatVector::Int64 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i64::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Float32 { values, nulls } => {
                let mut mb = MutableBuffer::with_capacity(values.len());
                for &v in values.as_slice() {
                    mb.push(f32_fn(v));
                }
                FlatVector::Float32 {
                    values: mb.freeze(),
                    nulls,
                }
            }
            FlatVector::Float64 { values, nulls } => {
                let mut mb = MutableBuffer::with_capacity(values.len());
                for &v in values.as_slice() {
                    mb.push(f64_fn(v));
                }
                FlatVector::Float64 {
                    values: mb.freeze(),
                    nulls,
                }
            }
            other => exn::bail!(VectorError::type_mismatch(format!(
                "{} not supported on {:?}",
                $op_name,
                other.data_type()
            ))),
        };
        Ok(Vector::Flat(out))
    }};
}

pub fn eval_unary_neg(vec: &Vector) -> exn::Result<Vector, VectorError> {
    eval_signed_unary!(
        vec,
        op_name: "Negation",
        int_overflow: "Integer negation overflow",
        dec_overflow: "Decimal negation overflow",
        int_fn: checked_neg,
        f32_fn: |v: f32| -v,
        f64_fn: |v: f64| -v
    )
}

pub fn eval_abs(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if vec.data_type().is_unsigned_integer() {
        return Ok(vec.clone());
    }
    eval_signed_unary!(
        vec,
        op_name: "ABS",
        int_overflow: "Integer abs overflow",
        dec_overflow: "Decimal abs overflow",
        int_fn: checked_abs,
        f32_fn: f32::abs,
        f64_fn: f64::abs
    )
}

pub fn eval_bit_not(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if vec.data_type() == DataType::Null {
        return Ok(vec.clone());
    }
    macroweave::splice!(
        Var in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64] {{
            if let Vector::Constant(c) = vec {
                return match &c.value {
                    #(ScalarValue::Var(v) => Ok(Vector::new_constant(ScalarValue::Var(!v), c.len)),)*
                    ScalarValue::Null(dt) if dt.is_integer() => Ok(vec.clone()),
                    _ => exn::bail!(VectorError::type_mismatch("Bitwise NOT requires an integer")),
                };
            }
            match vec.try_to_flat()? {
                #(FlatVector::Var { values, nulls } => {
                    let mut out = MutableBuffer::with_capacity(values.len());
                    for value in values.iter() { out.push(!value); }
                    Ok(Vector::Flat(FlatVector::Var { values: out.freeze(), nulls }))
                },)*
                _ => exn::bail!(VectorError::type_mismatch("Bitwise NOT requires an integer")),
            }
        }}
    )
}

#[cfg(test)]
mod overflow_tests {
    use super::*;

    #[test]
    fn decimal_column_pairs_and_constants_check_only_valid_lanes() {
        let dt = DataType::Decimal(38, 0);
        let max = 10_i128.pow(38) - 1;
        let values = |v| ScalarValue::Decimal128(v, 38, 0);
        for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul] {
            let operand = if op == BinaryOp::Sub { -2 } else { 2 };
            let constant = Vector::new_constant(values(operand), 2);
            let column = Vector::from_scalars(&dt, &[values(3), values(max)]).unwrap();
            for right in [&constant, &Vector::Flat(constant.to_flat())] {
                assert!(eval_binary(&column, op, right).is_err());
                let masked = Vector::Flat(
                    column
                        .to_flat()
                        .with_validity(Some(Bitmap::from_bools(&[true, false]))),
                );
                let result = eval_binary(&masked, op, right).unwrap();
                assert!(result.is_null(1));
                assert_eq!(
                    result.get_scalar(0),
                    goose_ir::decimal::arithmetic(&values(3), op, &values(operand)).unwrap()
                );
            }
        }
    }

    #[test]
    fn mixed_width_decimal_products_match_the_scalar_result_in_both_orders() {
        let ty = DataType::Decimal(38, 0);
        let value = |v| ScalarValue::Decimal128(v, 38, 0);
        for wide_first in [false, true] {
            let mut coefficients = [i128::from(i64::MIN), (1_i128 << 88) + 7, -(1_i128 << 90)];
            if wide_first {
                coefficients.reverse();
            }
            let left = Vector::from_scalars(&ty, &coefficients.map(value)).unwrap();
            let right = Vector::new_constant(value(-3), 3);
            for right in [&right, &Vector::Flat(right.to_flat())] {
                let products = eval_binary(&left, BinaryOp::Mul, right).unwrap();
                for (row, c) in coefficients.iter().enumerate() {
                    assert_eq!(products.get_scalar(row), value(c * -3));
                }
            }
        }
    }

    #[test]
    fn decimal_broadcast_alignment_preserves_wide_cancellation() {
        let scale = 10_i128.pow(35);
        let rhs = Vector::from_scalars(
            &DataType::Decimal(38, 1),
            &[ScalarValue::Decimal128(-900 * scale, 38, 1)],
        )
        .unwrap();
        // This constant cannot be rescaled in i128, but cancellation gives a valid result.
        let large = Vector::new_constant(ScalarValue::Decimal128(172 * scale, 38, 0), 1);
        let small = Vector::new_constant(ScalarValue::Int32(3), 1);
        for (left, right) in [
            (&large, &rhs),
            (&rhs, &large),
            (&small, &rhs),
            (&rhs, &small),
        ] {
            let expected = goose_ir::decimal::arithmetic(
                &left.get_scalar(0),
                BinaryOp::Add,
                &right.get_scalar(0),
            )
            .unwrap();
            assert_eq!(
                eval_binary(left, BinaryOp::Add, right)
                    .unwrap()
                    .get_scalar(0),
                expected
            );
        }
    }

    #[test]
    fn checked_batches_report_only_visible_overflow_for_constants_and_columns() {
        for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul] {
            let (bad, operand, good) = match op {
                BinaryOp::Add => (i32::MAX, 1, 4),
                BinaryOp::Sub => (i32::MIN, 1, 2),
                BinaryOp::Mul => (i32::MIN, -1, -3),
                _ => unreachable!(),
            };
            for row in [0, 63, 64, 128] {
                let mut raw = [3_i32; 129];
                raw[row] = bad;
                let left = Vector::Flat(FlatVector::Int32 {
                    values: crate::AlignedBuffer::from_slice(&raw),
                    nulls: None,
                });
                let literal = Vector::new_constant(ScalarValue::Int32(operand), raw.len());
                for right in [&literal, &Vector::Flat(literal.to_flat())] {
                    let err = eval_binary(&left, op, right).unwrap_err();
                    assert_eq!(err.code, goose_ir::ErrorCode::Overflow);
                }
                let mut valid = [true; 129];
                valid[row] = false;
                let right = Vector::Flat(FlatVector::Int32 {
                    values: crate::AlignedBuffer::new_filled(operand, raw.len()),
                    nulls: Some(Bitmap::from_bools(&valid)),
                });
                let out = eval_binary(&left, op, &right).unwrap();
                assert!(out.is_null(row));
                assert_eq!(
                    out.get_scalar((row + 1) % raw.len()),
                    ScalarValue::Int32(good)
                );
            }
        }
    }

    #[test]
    fn signed_arithmetic_skips_null_payloads_in_both_flat_paths() {
        let rhs = Vector::new_constant(ScalarValue::Int64(1), 2);
        let values = crate::AlignedBuffer::from_slice(&[i64::MAX, 2]);
        let left = |nulls| {
            Vector::Flat(FlatVector::Int64 {
                values: values.clone(),
                nulls,
            })
        };
        let right_flat = Vector::Flat(rhs.to_flat());
        for right in [&rhs, &right_flat] {
            let masked = left(Some(Bitmap::from_bools(&[false, true])));
            let computed = eval_binary(&masked, BinaryOp::Add, right).unwrap();
            assert!(computed.is_null(0));
            assert_eq!(computed.get_scalar(1), ScalarValue::Int64(3));
            let err = eval_binary(&left(None), BinaryOp::Add, right).unwrap_err();
            assert_eq!(err.code, goose_ir::ErrorCode::Overflow);
        }
    }

    #[test]
    fn decimal_add_sub_and_fused_constant_div_match_scalar_bit_for_bit() {
        let raw_a = vec![0i128, 12345, -987654, 9_999_999, -9_999_999, 777];
        let raw_b = vec![500i128, -45, 987654, 1_234_567, -1_234_567, 1];
        let nulls = Some(Bitmap::from_bools(&[true, true, true, true, true, false]));
        let lhs = Vector::Flat(FlatVector::Decimal128 {
            values: crate::AlignedBuffer::from_slice(&raw_a),
            precision: 7,
            scale: 2,
            nulls: nulls.clone(),
        });
        let rhs = Vector::Flat(FlatVector::Decimal128 {
            values: crate::AlignedBuffer::from_slice(&raw_b),
            precision: 7,
            scale: 2,
            nulls: None,
        });

        // 1. Fast branchless Decimal128 Add / Sub (precision 7 + 7 -> 8, cannot overflow).
        for op in [BinaryOp::Add, BinaryOp::Sub] {
            let out = eval_binary(&lhs, op, &rhs).unwrap();
            assert!(out.is_null(5));
            for i in 0..5 {
                let expected = if op == BinaryOp::Add {
                    raw_a[i] + raw_b[i]
                } else {
                    raw_a[i] - raw_b[i]
                };
                assert_eq!(out.get_scalar(i), ScalarValue::Decimal128(expected, 8, 2));
            }
        }

        // 2. NULL lane holding huge i128::MAX falls back to checked path without false overflow.
        let huge_masked = Vector::Flat(FlatVector::Decimal128 {
            values: crate::AlignedBuffer::from_slice(&[i128::MAX, 100]),
            precision: 38,
            scale: 2,
            nulls: Some(Bitmap::from_bools(&[false, true])),
        });
        let one = Vector::new_constant(ScalarValue::Decimal128(1, 38, 2), 2);
        let added = eval_binary(&huge_masked, BinaryOp::Add, &one).unwrap();
        assert!(added.is_null(0));
        assert_eq!(added.get_scalar(1), ScalarValue::Decimal128(101, 38, 2));

        // 3. Fused Decimal128 / constant -> Float64 (power-of-2 and non-power-of-2) bit-identical
        //    to scalar ((v as f64) / 10^scale) / y, plus wide (> i64::MAX) fallback and
        //    div-by-zero.
        for divisor in [2i32, -4, 3, 100] {
            let c = Vector::new_constant(ScalarValue::Int32(divisor), raw_a.len());
            let out = eval_binary(&lhs, BinaryOp::Div, &c).unwrap();
            assert!(out.is_null(5));
            for (i, &v) in raw_a.iter().enumerate().take(5) {
                let expected = ((v as f64) / 100.0) / f64::from(divisor);
                let ScalarValue::Float64(actual) = out.get_scalar(i) else {
                    panic!("expected Float64");
                };
                assert_eq!(
                    actual.to_bits(),
                    expected.to_bits(),
                    "bit mismatch for v={v} / {divisor}"
                );
            }
        }

        // Wide Decimal128 (> i64::MAX) falls back cleanly.
        let wide_val: i128 = 10i128.pow(25) + 12345;
        let wide = Vector::Flat(FlatVector::Decimal128 {
            values: crate::AlignedBuffer::from_slice(&[wide_val, -wide_val]),
            precision: 30,
            scale: 2,
            nulls: None,
        });
        let two = Vector::new_constant(ScalarValue::Int32(2), 2);
        let out = eval_binary(&wide, BinaryOp::Div, &two).unwrap();
        assert_eq!(
            out.get_scalar(0),
            ScalarValue::Float64((wide_val as f64 / 100.0) / 2.0)
        );
        assert_eq!(
            out.get_scalar(1),
            ScalarValue::Float64((-wide_val as f64 / 100.0) / 2.0)
        );

        // Division by zero on active rows errors; all-NULL input stays NULL.
        let zero = Vector::new_constant(ScalarValue::Int32(0), raw_a.len());
        let err = eval_binary(&lhs, BinaryOp::Div, &zero).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::DivisionByZero);
        let all_null = Vector::Flat(FlatVector::Decimal128 {
            values: crate::AlignedBuffer::from_slice(&[100, 200]),
            precision: 7,
            scale: 2,
            nulls: Some(Bitmap::from_bools(&[false, false])),
        });
        let zero2 = Vector::new_constant(ScalarValue::Int32(0), 2);
        let null_out = eval_binary(&all_null, BinaryOp::Div, &zero2).unwrap();
        assert!(null_out.is_null(0) && null_out.is_null(1));

        // Near-subnormal and out-of-range power-of-2 boundary cases must fall back from `d * y`
        // fusion and stay bit-identical to `((v as f64) / 10^scale) / y`.
        let tiny_dec = Vector::Flat(FlatVector::Decimal128 {
            values: crate::AlignedBuffer::from_slice(&[1, -7, 123_456_789]),
            precision: 20,
            scale: 18,
            nulls: None,
        });
        for y in [
            f64::from_bits(0x4640_0000_0000_0000), // 2^101 (just outside 2^100 guard)
            f64::from_bits(0x39A0_0000_0000_0000), // 2^-101 (just outside 2^-100 guard)
            2f64.powi(970),                        // produces subnormal result for 1e-18 / 2^970
        ] {
            let rhs_c = Vector::new_constant(ScalarValue::Float64(y), 3);
            let out = eval_binary(&tiny_dec, BinaryOp::Div, &rhs_c).unwrap();
            let d = 10f64.powi(18);
            for (i, &v) in [1i128, -7, 123_456_789].iter().enumerate() {
                let expected = ((v as f64) / d) / y;
                let ScalarValue::Float64(actual) = out.get_scalar(i) else {
                    panic!("expected Float64");
                };
                assert_eq!(
                    actual.to_bits(),
                    expected.to_bits(),
                    "near-subnormal bit mismatch for v={v} / {y:e}"
                );
            }
        }
        // Scale > 18 also falls back from `d * y` fusion and stays bit-identical.
        let high_scale = Vector::Flat(FlatVector::Decimal128 {
            values: crate::AlignedBuffer::from_slice(&[1, -5]),
            precision: 22,
            scale: 20,
            nulls: None,
        });
        let two_hs = Vector::new_constant(ScalarValue::Int32(2), 2);
        let out_hs = eval_binary(&high_scale, BinaryOp::Div, &two_hs).unwrap();
        for (i, &v) in [1i128, -5].iter().enumerate() {
            let expected = ((v as f64) / 10f64.powi(20)) / 2.0;
            let ScalarValue::Float64(actual) = out_hs.get_scalar(i) else {
                panic!("expected Float64");
            };
            assert_eq!(actual.to_bits(), expected.to_bits());
        }

        // 4. Cast Decimal128 -> Float64 fast path matches scalar across narrow, wide, and scale=0.
        let cast_narrow = super::cast_vector(&lhs, &DataType::Float64).unwrap();
        assert!(cast_narrow.is_null(5));
        for (i, &v) in raw_a.iter().enumerate().take(5) {
            let ScalarValue::Float64(actual) = cast_narrow.get_scalar(i) else {
                panic!("expected Float64");
            };
            assert_eq!(actual.to_bits(), ((v as f64) / 100.0).to_bits());
        }
        let cast_wide = super::cast_vector(&wide, &DataType::Float64).unwrap();
        assert_eq!(
            cast_wide.get_scalar(0),
            ScalarValue::Float64(wide_val as f64 / 100.0)
        );
    }

    #[test]
    fn decimal_fast_paths_match_slow_paths_on_overflow_halfway_above_2p53_and_null_zero() {
        // 1. Add/Sub overflow & boundary agreement with `fixed_arithmetic` slow path. Precision 38
        //    (limit 10^38) keeps output precision=38 so addition/subtraction can genuinely overflow
        //    or land at exact 10^38 - 1.
        let max_p38 = 10i128.pow(38) - 1;
        let boundary_cases = [
            (max_p38, 0i128, BinaryOp::Add, Ok(max_p38)),
            (
                max_p38,
                1i128,
                BinaryOp::Add,
                Err(goose_ir::ErrorCode::Overflow),
            ),
            (
                -max_p38,
                -1i128,
                BinaryOp::Add,
                Err(goose_ir::ErrorCode::Overflow),
            ),
            (
                -max_p38,
                1i128,
                BinaryOp::Sub,
                Err(goose_ir::ErrorCode::Overflow),
            ),
            (
                max_p38,
                -1i128,
                BinaryOp::Sub,
                Err(goose_ir::ErrorCode::Overflow),
            ),
            (max_p38 - 5, 5i128, BinaryOp::Add, Ok(max_p38)),
        ];
        for (a, b, op, expected) in boundary_cases {
            let lhs = Vector::Flat(FlatVector::Decimal128 {
                values: crate::AlignedBuffer::from_slice(&[a]),
                precision: 38,
                scale: 2,
                nulls: None,
            });
            let rhs_col = Vector::Flat(FlatVector::Decimal128 {
                values: crate::AlignedBuffer::from_slice(&[b]),
                precision: 38,
                scale: 2,
                nulls: None,
            });
            let rhs_const = Vector::new_constant(ScalarValue::Decimal128(b, 38, 2), 1);
            let slow = goose_ir::decimal::fixed_arithmetic((a, 2), op, (b, 2), 38, 2);
            for rhs in [&rhs_col, &rhs_const] {
                let fast = eval_binary(&lhs, op, rhs);
                match (expected, &slow, &fast) {
                    (Ok(exp), Ok(sv), Ok(fv)) => {
                        assert_eq!(*sv, exp);
                        assert_eq!(fv.get_scalar(0), ScalarValue::Decimal128(exp, 38, 2));
                    }
                    (Err(code), Err(se), Err(fe)) => {
                        assert_eq!(se.code(), code);
                        assert_eq!(fe.code, code);
                    }
                    other => panic!("mismatch for ({a}, {b}, {op:?}): {other:?}"),
                }
            }
        }

        // 2. Divide by constant vs flat-RHS slow path on negative values, exact .5 midpoints, and
        //    values with |v| > 2^53 (ties-to-even IEEE-754 rounding boundary).
        let p53 = 1i128 << 53;
        let test_vals: Vec<i128> = vec![
            0,
            1,
            -1,
            2,
            -2,
            3,
            -3,
            5,
            -5,
            7,
            -7,
            15,
            -15,
            25,
            -25,
            50,
            -50,
            100,
            -100,
            105,
            -105,
            p53 - 1,
            p53,
            p53 + 1,
            p53 + 2,
            p53 + 3,
            -(p53 - 1),
            -p53,
            -(p53 + 1),
            -(p53 + 2),
            -(p53 + 3),
            i128::from(i64::MAX - 1),
            -i128::from(i64::MAX - 1),
            12345, // masked NULL slot
        ];
        let mut valid = vec![true; test_vals.len()];
        *valid.last_mut().unwrap() = false;
        let nulls = Some(Bitmap::from_bools(&valid));
        for scale in [0i8, 2, 6] {
            let lhs = Vector::Flat(FlatVector::Decimal128 {
                values: crate::AlignedBuffer::from_slice(&test_vals),
                precision: 19,
                scale,
                nulls: nulls.clone(),
            });
            // 3. Cast Decimal128 -> Float64 (including |v| > 2^53) vs i128->f64 reference.
            let cast_out = super::cast_vector(&lhs, &DataType::Float64).unwrap();
            assert!(cast_out.is_null(test_vals.len() - 1));
            let d = 10f64.powi(i32::from(scale));
            for (i, &v) in test_vals.iter().enumerate().take(test_vals.len() - 1) {
                let slow_f = (v as f64) / d;
                let ScalarValue::Float64(fast_f) = cast_out.get_scalar(i) else {
                    panic!("expected Float64");
                };
                assert_eq!(
                    fast_f.to_bits(),
                    slow_f.to_bits(),
                    "cast mismatch for v={v} scale={scale}"
                );
            }
            // Fused Decimal128 / Constant vs flat-RHS slow path (all divisors: pow2, neg, odd).
            for divisor in [2i32, -2, 4, -4, 3, -3, 5, -5] {
                let rhs_const = Vector::new_constant(ScalarValue::Int32(divisor), test_vals.len());
                let rhs_flat = Vector::Flat(rhs_const.to_flat());
                let fast = eval_binary(&lhs, BinaryOp::Div, &rhs_const).unwrap();
                let slow = eval_binary(&lhs, BinaryOp::Div, &rhs_flat).unwrap();
                assert!(fast.is_null(test_vals.len() - 1) && slow.is_null(test_vals.len() - 1));
                for (i, &v) in test_vals.iter().enumerate().take(test_vals.len() - 1) {
                    let (ScalarValue::Float64(f), ScalarValue::Float64(s)) =
                        (fast.get_scalar(i), slow.get_scalar(i))
                    else {
                        panic!("expected Float64");
                    };
                    assert_eq!(
                        f.to_bits(),
                        s.to_bits(),
                        "div mismatch for v={v} scale={scale} / {divisor}",
                    );
                }
            }
            // 4. NULL divisor and Float64 0.0 divisor match slow path bit-for-bit.
            let rhs_null =
                Vector::new_constant(ScalarValue::Null(DataType::Int32), test_vals.len());
            let fast_null = eval_binary(&lhs, BinaryOp::Div, &rhs_null).unwrap();
            let slow_null =
                eval_binary(&lhs, BinaryOp::Div, &Vector::Flat(rhs_null.to_flat())).unwrap();
            for i in 0..test_vals.len() {
                assert!(fast_null.is_null(i) && slow_null.is_null(i));
            }
            let rhs_fzero = Vector::new_constant(ScalarValue::Float64(0.0), test_vals.len());
            let fast_fz = eval_binary(&lhs, BinaryOp::Div, &rhs_fzero).unwrap();
            let slow_fz =
                eval_binary(&lhs, BinaryOp::Div, &Vector::Flat(rhs_fzero.to_flat())).unwrap();
            assert!(fast_fz.is_null(test_vals.len() - 1) && slow_fz.is_null(test_vals.len() - 1));
            for (i, &v) in test_vals.iter().enumerate().take(test_vals.len() - 1) {
                let (ScalarValue::Float64(f), ScalarValue::Float64(s)) =
                    (fast_fz.get_scalar(i), slow_fz.get_scalar(i))
                else {
                    panic!("expected Float64");
                };
                if s.is_nan() {
                    assert!(f.is_nan(), "expected NaN for v={v}");
                } else {
                    assert_eq!(f.to_bits(), s.to_bits());
                }
            }
        }
    }

    #[test]
    fn adjusted_decimal_product_single_pass_matches_checked_and_falls_back() {
        let mk_dec = |vals: Vec<i128>, precision: u8, scale: i8, nulls: Option<Bitmap>| {
            Vector::Flat(FlatVector::Decimal128 {
                values: crate::AlignedBuffer::from(vals),
                precision,
                scale,
                nulls,
            })
        };
        let n = 64usize;
        let factors: Vec<i128> = (0..n).map(|i| (i as i128 - 20) * 123_456).collect();
        let inputs: Vec<i128> = (0..n).map(|i| (i as i128 % 11) - 5).collect();
        let factor_vec = mk_dec(factors.clone(), 15, 2, None);
        let input_vec = mk_dec(inputs.clone(), 15, 2, None);
        let lit = ScalarValue::Decimal128(100, 15, 2);
        let inter = DataType::Decimal(16, 2);
        let out_dt = DataType::Decimal(31, 4);

        for (op, left_lit) in [
            (BinaryOp::Add, false),
            (BinaryOp::Sub, false),
            (BinaryOp::Sub, true),
        ] {
            let got = try_adjusted_decimal_product_selected(
                &factor_vec,
                &input_vec,
                &lit,
                (op, left_lit),
                &inter,
                &out_dt,
                None,
            )
            .expect("narrow values must take single-pass fast path");
            for i in 0..n {
                let adj = match (op, left_lit) {
                    (BinaryOp::Add, _) => inputs[i] + 100,
                    (BinaryOp::Sub, false) => inputs[i] - 100,
                    (BinaryOp::Sub, true) => 100 - inputs[i],
                    _ => unreachable!(),
                };
                assert_eq!(
                    got.get_scalar(i),
                    ScalarValue::Decimal128(factors[i] * adj, 31, 4)
                );
            }
        }

        // Wide i128 factor (> i64::MAX) must fall back to checked i128 path and match exactly.
        let mut wide_factors = factors.clone();
        wide_factors[17] = 10_i128.pow(20);
        let wide_vec = mk_dec(wide_factors.clone(), 22, 2, None);
        let wide_out = try_adjusted_decimal_product_selected(
            &wide_vec,
            &input_vec,
            &lit,
            (BinaryOp::Sub, true),
            &inter,
            &DataType::Decimal(38, 4),
            None,
        )
        .expect("wide i128 product still fits Decimal(38, 4)");
        assert_eq!(
            wide_out.get_scalar(17),
            ScalarValue::Decimal128(10_i128.pow(20) * (100 - inputs[17]), 38, 4)
        );

        // Inactive lane overflowing precision must still succeed when masked out by `active`.
        let mut bad_factors = factors;
        bad_factors[5] = 10_i128.pow(35);
        let active = Bitmap::from_bools(&(0..n).map(|i| i != 5).collect::<Vec<_>>());
        let masked_factor = mk_dec(bad_factors, 36, 2, Some(active.clone()));
        let masked_input = mk_dec(inputs, 15, 2, Some(active.clone()));
        let masked_out = try_adjusted_decimal_product_selected(
            &masked_factor,
            &masked_input,
            &lit,
            (BinaryOp::Add, false),
            &inter,
            &DataType::Decimal(38, 4),
            Some(&active),
        )
        .expect("inactive overflowing lane must be ignored");
        assert!(masked_out.is_null(5));
        assert!(!masked_out.is_null(6));
    }
}
