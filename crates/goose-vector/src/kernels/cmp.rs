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

use std::cmp::Ordering;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;

use crate::bitmap::Bitmap;
use crate::bitmap::MutableBitmap;
use crate::bitmap::SelectivityVector;
use crate::buffer::MutableBuffer;
use crate::error::VectorError;
use crate::kernels::arith::flatten_dictionary;
use crate::kernels::arith::Coefficients;
use crate::kernels::cast::cast_vector_with_active;
use crate::kernels::combine_nulls;
use crate::vector::FlatVector;
use crate::vector::StringView;
use crate::vector::Vector;

/// Selects active rows that equal `expected`; SQL NULL matches neither truth value.
pub fn select_boolean(
    input: &Vector,
    expected: bool,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, VectorError> {
    let all = SelectivityVector::all(input.len());
    let rows = active.unwrap_or(&all);
    if rows.len() != input.len() {
        exn::bail!(VectorError::internal(
            "Boolean selection and input lengths differ"
        ));
    }
    if input.data_type() == DataType::Null
        || matches!(input, Vector::Constant(c) if c.value.is_null())
    {
        return Ok(SelectivityVector::empty(input.len()));
    }
    let Some(input) = input.downcast::<crate::BooleanType>() else {
        exn::bail!(VectorError::type_mismatch(format!(
            "Expected Boolean predicate, got {:?}",
            input.data_type()
        )));
    };
    match input {
        crate::ConcreteVector::Const { value, len, .. } => Ok(if value == Some(expected) {
            rows.clone()
        } else {
            SelectivityVector::empty(len)
        }),
        crate::ConcreteVector::Flat(flat) => {
            let bits = if expected {
                flat.values
            } else {
                flat.values.bitwise_not()
            };
            let bits = match flat.nulls {
                Some(valid) => valid.bitwise_and(&bits),
                None => bits,
            };
            Ok(rows.intersect(&SelectivityVector::from_bitmap(bits)))
        }
        crate::ConcreteVector::Dictionary { .. } => {
            let mut matches = MutableBitmap::new_all_unset(input.len());
            for row in rows.iter_selected() {
                if input.get(row) == Some(expected) {
                    matches.set(row);
                }
            }
            Ok(SelectivityVector::from_bitmap(matches.freeze()))
        }
    }
}

#[inline]
fn op_matches_ord(op: BinaryOp, ord: Ordering) -> bool {
    match op {
        BinaryOp::Eq => ord.is_eq(),
        BinaryOp::NotEq => ord.is_ne(),
        BinaryOp::Lt => ord.is_lt(),
        BinaryOp::LtEq => ord.is_le(),
        BinaryOp::Gt => ord.is_gt(),
        BinaryOp::GtEq => ord.is_ge(),
        _ => false,
    }
}

pub(super) fn eval_logical(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
) -> exn::Result<Vector, VectorError> {
    let len = lhs.len();
    let l_flat = lhs.to_flat();
    let r_flat = rhs.to_flat();
    let (
        FlatVector::Boolean {
            values: lv,
            nulls: ln,
            ..
        },
        FlatVector::Boolean {
            values: rv,
            nulls: rn,
            ..
        },
    ) = (l_flat, r_flat)
    else {
        exn::bail!(VectorError::type_mismatch(format!(
            "Logical operator {op} requires Boolean inputs, got {:?} and {:?}",
            lhs.data_type(),
            rhs.data_type()
        )));
    };

    let (values, nulls) = if ln.is_none() && rn.is_none() {
        (
            match op {
                BinaryOp::And => lv.bitwise_and(&rv),
                BinaryOp::Or => lv.bitwise_or(&rv),
                _ => unreachable!(),
            },
            None,
        )
    } else {
        let mut values = MutableBuffer::with_capacity(lv.num_words());
        let mut validity = MutableBuffer::with_capacity(lv.num_words());
        for word in 0..lv.num_words() {
            let left_valid = ln.as_ref().map_or(u64::MAX, |bits| bits.get_word(word));
            let right_valid = rn.as_ref().map_or(u64::MAX, |bits| bits.get_word(word));
            let left = lv.get_word(word);
            let right = rv.get_word(word);
            let both_valid = left_valid & right_valid;
            let (value, valid) = match op {
                BinaryOp::And => (
                    left & right & both_valid,
                    both_valid | (left_valid & !left) | (right_valid & !right),
                ),
                BinaryOp::Or => {
                    let truth = (left_valid & left) | (right_valid & right);
                    (truth, both_valid | truth)
                }
                _ => unreachable!(),
            };
            values.push(value);
            validity.push(valid);
        }
        let valid = Bitmap::from_raw_words(validity.freeze(), len);
        (
            Bitmap::from_raw_words(values.freeze(), len),
            (!valid.all_set()).then_some(valid),
        )
    };
    Ok(Vector::Flat(FlatVector::Boolean { values, nulls, len }))
}

fn is_exact_float_mix(lhs: &DataType, rhs: &DataType) -> bool {
    (matches!(lhs, DataType::Int64 | DataType::UInt64) && rhs.is_float())
        || (lhs.is_float() && matches!(rhs, DataType::Int64 | DataType::UInt64))
}

fn compare_constants(
    lhs: &ScalarValue,
    op: BinaryOp,
    rhs: &ScalarValue,
) -> Result<bool, VectorError> {
    if let Some(order) = lhs.sql_partial_cmp(rhs) {
        return Ok(op_matches_ord(op, order));
    }
    Err(VectorError::type_mismatch(format!(
        "Cannot compare {lhs:?} and {rhs:?}"
    )))
}

pub fn eval_comparison(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
) -> exn::Result<Vector, VectorError> {
    eval_comparison_with_active(lhs, op, rhs, None)
}

pub fn eval_comparison_with_active(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
    active: Option<&Bitmap>,
) -> exn::Result<Vector, VectorError> {
    let len = lhs.len();
    if active.is_some_and(|mask| !mask.any_set()) {
        return Ok(Vector::new_null(DataType::Boolean, len));
    }
    if let (Vector::Constant(lc), Vector::Constant(rc)) = (lhs, rhs) {
        if lc.value.is_null() || rc.value.is_null() {
            return Ok(Vector::new_null(DataType::Boolean, len));
        }
        return Vector::new_constant(
            ScalarValue::Boolean(compare_constants(&lc.value, op, &rc.value)?),
            len,
        )
        .with_active_rows(active);
    }

    let (bm, nulls) = eval_cmp_bitmaps_inner(lhs, op, rhs, active, false)?;
    Ok(Vector::Flat(FlatVector::Boolean {
        values: bm,
        nulls: combine_nulls(nulls.as_ref(), active),
        len,
    }))
}

/// Evaluates comparison directly into a `SelectivityVector` without allocating a Boolean Vector.
pub fn eval_cmp_selection(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
) -> exn::Result<SelectivityVector, VectorError> {
    eval_cmp_selection_with_active(lhs, op, rhs, None)
}

/// Evaluates comparison into a `SelectivityVector`, skipping 64-row blocks that are all-zero in
/// `active` and fusing null + active masks into the resulting selection bitmap in one pass.
pub fn eval_cmp_selection_with_active(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, VectorError> {
    let len = lhs.len();
    if len == 0 {
        return Ok(SelectivityVector::all(0));
    }
    if let Some(act) = active {
        assert_eq!(act.len(), len);
        if act.is_empty_selection() {
            return Ok(SelectivityVector::empty(len));
        }
    }
    let active_bm = active.and_then(|s| s.as_bitmap());

    if let (Vector::Constant(lc), Vector::Constant(rc)) = (lhs, rhs) {
        if lc.value.is_null() || rc.value.is_null() {
            return Ok(SelectivityVector::empty(len));
        }
        return if !compare_constants(&lc.value, op, &rc.value)? {
            Ok(SelectivityVector::empty(len))
        } else if let Some(act) = active {
            Ok(act.clone())
        } else {
            Ok(SelectivityVector::all(len))
        };
    }

    let (bm, nulls) = eval_cmp_bitmaps_inner(lhs, op, rhs, active_bm, true)?;
    let selected = match (nulls, active_bm) {
        (Some(n), Some(a)) => bm.bitwise_and(&n).bitwise_and(a),
        (Some(n), None) => bm.bitwise_and(&n),
        (None, _) => bm,
    };
    Ok(SelectivityVector::from_bitmap(selected))
}

/// Fused single-pass `vec BETWEEN low AND high` selection evaluation using 64-bit word loops
/// and active-word short-circuiting.
pub fn eval_between_selection(
    vec: &Vector,
    low: &ScalarValue,
    high: &ScalarValue,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, VectorError> {
    let len = vec.len();
    if len == 0 {
        return Ok(SelectivityVector::all(0));
    }
    if let Some(act) = active {
        assert_eq!(act.len(), len);
        if act.is_empty_selection() {
            return Ok(SelectivityVector::empty(len));
        }
    }
    if low.is_null() || high.is_null() {
        return Ok(SelectivityVector::empty(len));
    }

    if let Vector::Constant(c) = vec {
        if c.value.is_null() {
            return Ok(SelectivityVector::empty(len));
        }
        let ge = c
            .value
            .sql_partial_cmp(low)
            .ok_or_else(|| {
                VectorError::type_mismatch(format!("Cannot compare {:?} and {:?}", c.value, low))
            })?
            .is_ge();
        let le = c
            .value
            .sql_partial_cmp(high)
            .ok_or_else(|| {
                VectorError::type_mismatch(format!("Cannot compare {:?} and {:?}", c.value, high))
            })?
            .is_le();
        return if !(ge && le) {
            Ok(SelectivityVector::empty(len))
        } else if let Some(act) = active {
            Ok(act.clone())
        } else {
            Ok(SelectivityVector::all(len))
        };
    }

    // Compare in the stored coefficient domain only if both bounds are exactly representable.
    if let Vector::Flat(FlatVector::Decimal128 { values, nulls, .. }) = vec {
        let bound = |v: &ScalarValue| {
            goose_ir::decimal::coefficient(v)?;
            let cast = v.cast_to(&vec.data_type()).ok()?;
            if v.sql_partial_cmp(&cast)? != Ordering::Equal {
                return None;
            }
            if let ScalarValue::Decimal128(x, ..) = cast {
                Some(x)
            } else {
                None
            }
        };
        if let (Some(lo), Some(hi)) = (bound(low), bound(high)) {
            let mask = eval_prim_slice_words(
                values.as_slice(),
                active.and_then(|s| s.as_bitmap()),
                nulls.as_ref(),
                true,
                |v| v >= lo && v <= hi,
            );
            return Ok(SelectivityVector::from_bitmap(mask));
        }
    }

    let norm_i32 = |v: &ScalarValue| match (vec.data_type(), v) {
        (DataType::Int32, ScalarValue::Int64(x)) => i32::try_from(*x)
            .map(ScalarValue::Int32)
            .unwrap_or_else(|_| v.clone()),
        _ => v.clone(),
    };
    let lo_norm = norm_i32(low);
    let hi_norm = norm_i32(high);

    let dt1 = DataType::coerce(&vec.data_type(), &lo_norm.data_type()).ok_or_else(|| {
        VectorError::type_mismatch(format!(
            "Cannot compare {:?} and {:?}",
            vec.data_type(),
            lo_norm.data_type()
        ))
    })?;
    let dt = DataType::coerce(&dt1, &hi_norm.data_type()).ok_or_else(|| {
        VectorError::type_mismatch(format!(
            "Cannot compare {:?} and {:?}",
            dt1,
            hi_norm.data_type()
        ))
    })?;

    // Preserve exact Int64 vs Float comparison (avoid lossy Int64 -> Float64 cast for |k| > 2^53).
    let int64_float_mix = is_exact_float_mix(&vec.data_type(), &low.data_type())
        || is_exact_float_mix(&vec.data_type(), &high.data_type());
    let is_fast_prim = !int64_float_mix
        && matches!(
            dt,
            DataType::Int32
                | DataType::Date32
                | DataType::Int64
                | DataType::TimestampMicros
                | DataType::Float32
                | DataType::Float64
        );

    if !is_fast_prim {
        let s1 = eval_cmp_selection_with_active(
            vec,
            BinaryOp::GtEq,
            &Vector::new_constant(low.clone(), len),
            active,
        )?;
        if s1.active_count() == 0 {
            return Ok(s1);
        }
        return eval_cmp_selection_with_active(
            vec,
            BinaryOp::LtEq,
            &Vector::new_constant(high.clone(), len),
            Some(&s1),
        );
    }

    let lo_cast = lo_norm.cast_to(&dt).map_err(VectorError::from)?;
    let hi_cast = hi_norm.cast_to(&dt).map_err(VectorError::from)?;
    let flat_holder;
    let casted_holder;
    let v_flat = if vec.data_type() == dt {
        match vec {
            Vector::Flat(f) => f,
            _ => {
                flat_holder = vec.to_flat();
                &flat_holder
            }
        }
    } else {
        casted_holder = cast_vector_with_active(
            vec,
            active.and_then(SelectivityVector::as_bitmap),
            &dt,
            false,
        )?;
        match &casted_holder {
            Vector::Flat(f) => f,
            _ => {
                flat_holder = casted_holder.to_flat();
                &flat_holder
            }
        }
    };

    let active_bm = active.and_then(|s| s.as_bitmap());
    macro_rules! between_prim {
        ($vals:expr, $nulls:expr, $ty:ty, $lo:expr, $hi:expr, $key:path) => {{
            let lo: $ty = $lo;
            let hi: $ty = $hi;
            let (lo, hi) = ($key(lo), $key(hi));
            if lo > hi {
                return Ok(SelectivityVector::empty(len));
            }
            let bm =
                eval_prim_slice_words($vals.as_slice(), active_bm, $nulls.as_ref(), true, |v| {
                    let value = $key(v);
                    value >= lo && value <= hi
                });
            Ok(SelectivityVector::from_bitmap(bm))
        }};
    }

    macroweave::splice!(
        (Variant, Prim, Key) in [
            (Int32, i32, std::convert::identity),
            (Date32, i32, std::convert::identity),
            (Int64, i64, std::convert::identity),
            (TimestampMicros, i64, std::convert::identity),
            (Float32, f32, crate::OrderedF32),
            (Float64, f64, crate::OrderedF64),
        ] {
            match (v_flat, &lo_cast, &hi_cast) {
                #(
                    (
                        FlatVector::Variant { values, nulls },
                        ScalarValue::Variant(lo),
                        ScalarValue::Variant(hi),
                    ) => between_prim!(values, nulls, Prim, *lo, *hi, Key),
                )*
                _ => unreachable!(),
            }
        }
    )
}

#[inline]
fn eval_masked_words(
    len: usize,
    active_bm: Option<&Bitmap>,
    nulls_bm: Option<&Bitmap>,
    fuse_nulls: bool,
    mut eval_chunk: impl FnMut(usize, usize, u64) -> u64,
) -> Bitmap {
    let num_words = len.div_ceil(64);
    let mut words = MutableBuffer::<u64>::with_capacity(num_words);
    let eff_nulls = if fuse_nulls { nulls_bm } else { None };
    for w_idx in 0..num_words {
        let start = w_idx * 64;
        let end = (start + 64).min(len);
        let bits = end - start;
        let full_mask = if bits == 64 {
            u64::MAX
        } else {
            (1u64 << bits) - 1
        };
        let base_mask = match (active_bm, eff_nulls) {
            (Some(a), Some(n)) => a.get_word(w_idx) & n.get_word(w_idx),
            (Some(a), None) => a.get_word(w_idx),
            (None, Some(n)) => n.get_word(w_idx),
            (None, None) => full_mask,
        } & full_mask;
        if base_mask == 0 {
            words.push(0);
            continue;
        }
        words.push(eval_chunk(start, end, base_mask) & base_mask);
    }
    Bitmap::from_raw_words(words.freeze(), len)
}

#[inline]
fn eval_sparse_mask_bits(mut mask: u64, mut pred: impl FnMut(usize) -> bool) -> u64 {
    let mut out = 0u64;
    while mask != 0 {
        let bit = mask.trailing_zeros() as usize;
        mask &= mask - 1;
        out |= u64::from(pred(bit)) << bit;
    }
    out
}

#[inline]
fn eval_prim_slice_words<T: Copy>(
    vals: &[T],
    active_bm: Option<&Bitmap>,
    nulls_bm: Option<&Bitmap>,
    fuse_nulls: bool,
    mut pred: impl FnMut(T) -> bool,
) -> Bitmap {
    eval_masked_words(
        vals.len(),
        active_bm,
        nulls_bm,
        fuse_nulls,
        |start, end, _| {
            let mut word = 0u64;
            for (bit, &v) in vals[start..end].iter().enumerate() {
                word |= u64::from(pred(v)) << bit;
            }
            word
        },
    )
}

#[inline]
fn eval_prim_pair_words<T: Copy>(
    l_vals: &[T],
    r_vals: &[T],
    active_bm: Option<&Bitmap>,
    nulls_bm: Option<&Bitmap>,
    fuse_nulls: bool,
    mut pred: impl FnMut(T, T) -> bool,
) -> Bitmap {
    eval_masked_words(
        l_vals.len(),
        active_bm,
        nulls_bm,
        fuse_nulls,
        |start, end, _| {
            let mut word = 0u64;
            for (bit, (&lv, &rv)) in l_vals[start..end]
                .iter()
                .zip(r_vals[start..end].iter())
                .enumerate()
            {
                word |= u64::from(pred(lv, rv)) << bit;
            }
            word
        },
    )
}

enum FloatValues<'a> {
    Float32(&'a [f32]),
    Float64(&'a [f64]),
    Constant(f64),
}

impl<'a> FloatValues<'a> {
    fn new(vector: &'a Vector) -> Option<Self> {
        match vector {
            Vector::Flat(FlatVector::Float32 { values, .. }) => {
                Some(Self::Float32(values.as_slice()))
            }
            Vector::Flat(FlatVector::Float64 { values, .. }) => {
                Some(Self::Float64(values.as_slice()))
            }
            Vector::Constant(c) => match c.value {
                ScalarValue::Float32(v) => Some(Self::Constant(f64::from(v))),
                ScalarValue::Float64(v) => Some(Self::Constant(v)),
                _ => None,
            },
            _ => None,
        }
    }

    fn get(&self, row: usize) -> f64 {
        match self {
            Self::Float32(values) => f64::from(values[row]),
            Self::Float64(values) => values[row],
            Self::Constant(value) => *value,
        }
    }
}

fn eval_order_words(
    len: usize,
    active: Option<&Bitmap>,
    valid: Option<&Bitmap>,
    op: BinaryOp,
    mut compare: impl FnMut(usize) -> Option<Ordering>,
) -> Bitmap {
    eval_masked_words(len, active, valid, true, |start, _, mask| {
        eval_sparse_mask_bits(mask, |i| {
            compare(start + i).is_some_and(|o| op_matches_ord(op, o))
        })
    })
}

fn eval_cmp_bitmaps_inner(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
    active_bm: Option<&Bitmap>,
    fuse_nulls_and_active: bool,
) -> exn::Result<(Bitmap, Option<Bitmap>), VectorError> {
    let len = lhs.len();
    let rhs_norm_holder;
    let rhs_eff = match (lhs.data_type(), rhs) {
        (DataType::Int32, Vector::Constant(c)) => {
            if let ScalarValue::Int64(x) = c.value {
                if let Ok(x32) = i32::try_from(x) {
                    rhs_norm_holder = Vector::new_constant(ScalarValue::Int32(x32), len);
                    &rhs_norm_holder
                } else {
                    rhs
                }
            } else {
                rhs
            }
        }
        _ => rhs,
    };

    let dt = DataType::coerce(&lhs.data_type(), &rhs_eff.data_type()).ok_or_else(|| {
        VectorError::type_mismatch(format!(
            "Cannot compare {:?} and {:?}",
            lhs.data_type(),
            rhs_eff.data_type()
        ))
    })?;
    let lhs_type = lhs.data_type();
    let rhs_type = rhs_eff.data_type();
    let exact_float_mix = is_exact_float_mix(&lhs_type, &rhs_type);
    if matches!(dt, DataType::Decimal(..)) || exact_float_mix {
        let lhs = flatten_dictionary(lhs)?;
        let rhs = flatten_dictionary(rhs_eff)?;
        let nulls = combine_nulls(lhs.null_bitmap().as_ref(), rhs.null_bitmap().as_ref());
        let retained = if fuse_nulls_and_active {
            None
        } else {
            nulls.clone()
        };
        if nulls.as_ref().is_some_and(|valid| !valid.any_set()) {
            return Ok((Bitmap::new_all_unset(len), retained));
        }
        let bits = if exact_float_mix {
            let (ints, floats, int_type, reverse) = if lhs_type.is_float() {
                (&*rhs, &*lhs, &rhs_type, true)
            } else {
                (&*lhs, &*rhs, &lhs_type, false)
            };
            let (ints, _) = Coefficients::from_vector(ints).expect("integer operands");
            let floats = FloatValues::new(floats).expect("float operands");
            eval_order_words(len, active_bm, nulls.as_ref(), op, |i| {
                let value = ints.get(i);
                let float = floats.get(i);
                let cmp = if *int_type == DataType::Int64 {
                    goose_ir::types::cmp_i64_f64(value as i64, float)
                } else {
                    goose_ir::types::cmp_u64_f64(value as u64, float)
                };
                cmp.map(|ord| if reverse { ord.reverse() } else { ord })
            })
        } else {
            let (lhs, ls) = Coefficients::from_vector(&lhs)
                .ok_or_else(|| VectorError::type_mismatch("Expected fixed-point operand"))?;
            let (rhs, rs) = Coefficients::from_vector(&rhs)
                .ok_or_else(|| VectorError::type_mismatch("Expected fixed-point operand"))?;
            if ls == rs {
                eval_order_words(len, active_bm, nulls.as_ref(), op, |i| {
                    Some(lhs.get(i).cmp(&rhs.get(i)))
                })
            } else {
                eval_order_words(len, active_bm, nulls.as_ref(), op, |i| {
                    Some(goose_ir::decimal::compare(lhs.get(i), ls, rhs.get(i), rs))
                })
            }
        };
        return Ok((bits, retained));
    }
    if dt == DataType::Null {
        return Ok((Bitmap::new_all_unset(len), Some(Bitmap::new_all_unset(len))));
    }

    let lhs_cast = if lhs.data_type() != dt {
        cast_vector_with_active(lhs, active_bm, &dt, false)?
    } else {
        lhs.clone()
    };
    let rhs_cast = if rhs_eff.data_type() != dt {
        cast_vector_with_active(rhs_eff, active_bm, &dt, false)?
    } else {
        rhs_eff.clone()
    };

    macro_rules! cmp_prim {
        ($variant:ident, $ty:ty, $lvec:expr, $rvec:expr) => {
            cmp_prim!($variant, $ty, $lvec, $rvec, std::convert::identity)
        };
        ($variant:ident, $ty:ty, $lvec:expr, $rvec:expr, $key:path) => {{
            let l_holder;
            let (l_vals_buf, l_nulls) = match &$lvec {
                Vector::Flat(FlatVector::$variant { values, nulls }) => (values, nulls),
                _ => {
                    l_holder = $lvec.to_flat();
                    let FlatVector::$variant { values, nulls } = &l_holder else {
                        unreachable!()
                    };
                    (values, nulls)
                }
            };
            let l_vals = l_vals_buf.as_slice();
            match &$rvec {
                Vector::Constant(c) => {
                    if c.value.is_null() {
                        return Ok((Bitmap::new_all_unset(len), Some(Bitmap::new_all_unset(len))));
                    }
                    let rv = $key(extract_prim::<$ty>(&c.value));
                    macro_rules! slice_op {
                        ($cmp_fn:expr) => {
                            eval_prim_slice_words(
                                l_vals,
                                active_bm,
                                l_nulls.as_ref(),
                                fuse_nulls_and_active,
                                $cmp_fn,
                            )
                        };
                    }
                    let bm = match op {
                        BinaryOp::Eq => slice_op!(|lv| $key(lv) == rv),
                        BinaryOp::NotEq => slice_op!(|lv| $key(lv) != rv),
                        BinaryOp::Lt => slice_op!(|lv| $key(lv) < rv),
                        BinaryOp::LtEq => slice_op!(|lv| $key(lv) <= rv),
                        BinaryOp::Gt => slice_op!(|lv| $key(lv) > rv),
                        BinaryOp::GtEq => slice_op!(|lv| $key(lv) >= rv),
                        _ => unreachable!(),
                    };
                    let ret_nulls = if fuse_nulls_and_active {
                        None
                    } else {
                        l_nulls.clone()
                    };
                    (bm, ret_nulls)
                }
                _ => {
                    let r_holder;
                    let (r_vals_buf, r_nulls) = match &$rvec {
                        Vector::Flat(FlatVector::$variant { values, nulls }) => (values, nulls),
                        _ => {
                            r_holder = $rvec.to_flat();
                            let FlatVector::$variant { values, nulls } = &r_holder else {
                                unreachable!()
                            };
                            (values, nulls)
                        }
                    };
                    let r_vals = r_vals_buf.as_slice();
                    let nulls = combine_nulls(l_nulls.as_ref(), r_nulls.as_ref());
                    macro_rules! pair_op {
                        ($cmp_fn:expr) => {
                            eval_prim_pair_words(
                                l_vals,
                                r_vals,
                                active_bm,
                                nulls.as_ref(),
                                fuse_nulls_and_active,
                                $cmp_fn,
                            )
                        };
                    }
                    let bm = match op {
                        BinaryOp::Eq => pair_op!(|lv, rv| $key(lv) == $key(rv)),
                        BinaryOp::NotEq => pair_op!(|lv, rv| $key(lv) != $key(rv)),
                        BinaryOp::Lt => pair_op!(|lv, rv| $key(lv) < $key(rv)),
                        BinaryOp::LtEq => pair_op!(|lv, rv| $key(lv) <= $key(rv)),
                        BinaryOp::Gt => pair_op!(|lv, rv| $key(lv) > $key(rv)),
                        BinaryOp::GtEq => pair_op!(|lv, rv| $key(lv) >= $key(rv)),
                        _ => unreachable!(),
                    };
                    let ret_nulls = if fuse_nulls_and_active { None } else { nulls };
                    (bm, ret_nulls)
                }
            }
        }};
    }

    let res = match dt {
        DataType::Decimal(..) | DataType::Null => unreachable!(),
        DataType::Int32 => cmp_prim!(Int32, i32, lhs_cast, rhs_cast),
        DataType::Int8 => cmp_prim!(Int8, i8, lhs_cast, rhs_cast),
        DataType::Int16 => cmp_prim!(Int16, i16, lhs_cast, rhs_cast),
        DataType::UInt8 => cmp_prim!(UInt8, u8, lhs_cast, rhs_cast),
        DataType::UInt16 => cmp_prim!(UInt16, u16, lhs_cast, rhs_cast),
        DataType::UInt32 => cmp_prim!(UInt32, u32, lhs_cast, rhs_cast),
        DataType::UInt64 => cmp_prim!(UInt64, u64, lhs_cast, rhs_cast),
        DataType::Date32 => cmp_prim!(Date32, i32, lhs_cast, rhs_cast),
        DataType::Int64 => cmp_prim!(Int64, i64, lhs_cast, rhs_cast),
        DataType::TimestampMicros => cmp_prim!(TimestampMicros, i64, lhs_cast, rhs_cast),
        DataType::Float32 => cmp_prim!(Float32, f32, lhs_cast, rhs_cast, crate::OrderedF32),
        DataType::Float64 => cmp_prim!(Float64, f64, lhs_cast, rhs_cast, crate::OrderedF64),
        DataType::Boolean => {
            let (
                FlatVector::Boolean {
                    values: lv,
                    nulls: ln,
                    ..
                },
                FlatVector::Boolean {
                    values: rv,
                    nulls: rn,
                    ..
                },
            ) = (lhs_cast.to_flat(), rhs_cast.to_flat())
            else {
                unreachable!()
            };
            let nulls = combine_nulls(ln.as_ref(), rn.as_ref());
            let nw = len.div_ceil(64);
            let mut words = MutableBuffer::<u64>::with_capacity(nw);
            for w_idx in 0..nw {
                let lw = lv.get_word(w_idx);
                let rw = rv.get_word(w_idx);
                let mut w = match op {
                    BinaryOp::Eq => !(lw ^ rw),
                    BinaryOp::NotEq => lw ^ rw,
                    BinaryOp::Lt => (!lw) & rw,
                    BinaryOp::LtEq => (!lw) | rw,
                    BinaryOp::Gt => lw & (!rw),
                    BinaryOp::GtEq => lw | (!rw),
                    _ => unreachable!(),
                };
                if w_idx + 1 == nw {
                    let rem = len % 64;
                    if rem != 0 {
                        w &= (1u64 << rem) - 1;
                    }
                }
                if let Some(a) = active_bm {
                    w &= a.get_word(w_idx);
                }
                if fuse_nulls_and_active {
                    if let Some(n) = &nulls {
                        w &= n.get_word(w_idx);
                    }
                }
                words.push(w);
            }
            (
                Bitmap::from_raw_words(words.freeze(), len),
                if fuse_nulls_and_active { None } else { nulls },
            )
        }
        DataType::Binary => {
            let (
                FlatVector::Binary {
                    views: left,
                    buffers: lb,
                    nulls: ln,
                },
                FlatVector::Binary {
                    views: right,
                    buffers: rb,
                    nulls: rn,
                },
            ) = (lhs_cast.try_to_flat()?, rhs_cast.try_to_flat()?)
            else {
                unreachable!()
            };
            let nulls = combine_nulls(ln.as_ref(), rn.as_ref());
            let bits = eval_masked_words(len, active_bm, nulls.as_ref(), true, |start, _, mask| {
                eval_sparse_mask_bits(mask, |i| {
                    let row = start + i;
                    op_matches_ord(op, left[row].0.cmp_view(&right[row].0, &lb, &rb))
                })
            });
            (bits, if fuse_nulls_and_active { None } else { nulls })
        }
        DataType::Utf8 => {
            let l_holder;
            let (l_views, l_bufs, l_nulls) = match &lhs_cast {
                Vector::Flat(FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                }) => (views, buffers, nulls),
                _ => {
                    l_holder = lhs_cast.to_flat();
                    let FlatVector::Utf8 {
                        views,
                        buffers,
                        nulls,
                    } = &l_holder
                    else {
                        unreachable!()
                    };
                    (views, buffers, nulls)
                }
            };
            let l_views_slice = l_views.as_slice();
            let cmp_view =
                |lv: &StringView, rv: &StringView, r_bufs: &[crate::vector::StringBuffer]| match op
                {
                    BinaryOp::Eq => lv.eq_view(rv, l_bufs, r_bufs),
                    BinaryOp::NotEq => !lv.eq_view(rv, l_bufs, r_bufs),
                    _ => op_matches_ord(op, lv.cmp_view(rv, l_bufs, r_bufs)),
                };
            match &rhs_cast {
                Vector::Constant(c) => {
                    if c.value.is_null() {
                        return Ok((Bitmap::new_all_unset(len), Some(Bitmap::new_all_unset(len))));
                    }
                    let ScalarValue::Utf8(rs) = &c.value else {
                        unreachable!()
                    };
                    let r_bytes = rs.as_bytes();
                    let r_view = if r_bytes.len() <= StringView::INLINE_MAX {
                        StringView::new_inline(r_bytes)
                    } else {
                        StringView::try_new_out_of_line(r_bytes, 0, 0)?
                    };
                    let r_single_buf_storage;
                    let r_single_buf: &[crate::vector::StringBuffer] = if r_view.is_inline() {
                        &[]
                    } else {
                        r_single_buf_storage =
                            [crate::vector::StringBuffer::from(r_bytes.to_vec())];
                        &r_single_buf_storage
                    };
                    let bm = eval_masked_words(
                        len,
                        active_bm,
                        l_nulls.as_ref(),
                        true,
                        |start, end, valid_mask| {
                            if active_bm.is_some() || l_nulls.is_some() {
                                eval_sparse_mask_bits(valid_mask, |bit| {
                                    cmp_view(&l_views_slice[start + bit], &r_view, r_single_buf)
                                })
                            } else {
                                let mut out_w = 0u64;
                                for (bit, lv) in l_views_slice[start..end].iter().enumerate() {
                                    out_w |= u64::from(cmp_view(lv, &r_view, r_single_buf)) << bit;
                                }
                                out_w
                            }
                        },
                    );
                    (
                        bm,
                        if fuse_nulls_and_active {
                            None
                        } else {
                            l_nulls.clone()
                        },
                    )
                }
                _ => {
                    let r_holder;
                    let (r_views, r_bufs, r_nulls) = match &rhs_cast {
                        Vector::Flat(FlatVector::Utf8 {
                            views,
                            buffers,
                            nulls,
                        }) => (views, buffers, nulls),
                        _ => {
                            r_holder = rhs_cast.to_flat();
                            let FlatVector::Utf8 {
                                views,
                                buffers,
                                nulls,
                            } = &r_holder
                            else {
                                unreachable!()
                            };
                            (views, buffers, nulls)
                        }
                    };
                    let r_views_slice = r_views.as_slice();
                    let nulls = combine_nulls(l_nulls.as_ref(), r_nulls.as_ref());
                    let bm = eval_masked_words(
                        len,
                        active_bm,
                        nulls.as_ref(),
                        true,
                        |start, _end, valid_mask| {
                            eval_sparse_mask_bits(valid_mask, |bit| {
                                cmp_view(
                                    &l_views_slice[start + bit],
                                    &r_views_slice[start + bit],
                                    r_bufs,
                                )
                            })
                        },
                    );
                    (bm, if fuse_nulls_and_active { None } else { nulls })
                }
            }
        }
        DataType::Variant => {
            let l_holder;
            let (l_slices, l_arena, l_nulls) = match &lhs_cast {
                Vector::Flat(FlatVector::Variant {
                    slices,
                    arena,
                    nulls,
                }) => (slices, arena, nulls),
                _ => {
                    l_holder = lhs_cast.to_flat();
                    let FlatVector::Variant {
                        slices,
                        arena,
                        nulls,
                    } = &l_holder
                    else {
                        unreachable!()
                    };
                    (slices, arena, nulls)
                }
            };
            let l_slices_s = l_slices.as_slice();
            let l_arena_s = l_arena.as_slice();
            let cmp_variant = |lv: goose_ir::VariantRef<'_>, rv: goose_ir::VariantRef<'_>| match op
            {
                BinaryOp::Eq => lv == rv,
                BinaryOp::NotEq => lv != rv,
                _ => op_matches_ord(op, lv.cmp(&rv)),
            };
            match &rhs_cast {
                Vector::Constant(c) => {
                    if c.value.is_null() {
                        return Ok((Bitmap::new_all_unset(len), Some(Bitmap::new_all_unset(len))));
                    }
                    let ScalarValue::Variant(rv_val) = &c.value else {
                        unreachable!()
                    };
                    let rv = rv_val.as_ref();
                    let bm = eval_masked_words(
                        len,
                        active_bm,
                        l_nulls.as_ref(),
                        true,
                        |start, _end, valid_mask| {
                            eval_sparse_mask_bits(valid_mask, |bit| {
                                cmp_variant(l_slices_s[start + bit].as_variant(l_arena_s), rv)
                            })
                        },
                    );
                    (
                        bm,
                        if fuse_nulls_and_active {
                            None
                        } else {
                            l_nulls.clone()
                        },
                    )
                }
                _ => {
                    let r_holder;
                    let (r_slices, r_arena, r_nulls) = match &rhs_cast {
                        Vector::Flat(FlatVector::Variant {
                            slices,
                            arena,
                            nulls,
                        }) => (slices, arena, nulls),
                        _ => {
                            r_holder = rhs_cast.to_flat();
                            let FlatVector::Variant {
                                slices,
                                arena,
                                nulls,
                            } = &r_holder
                            else {
                                unreachable!()
                            };
                            (slices, arena, nulls)
                        }
                    };
                    let r_slices_s = r_slices.as_slice();
                    let r_arena_s = r_arena.as_slice();
                    let nulls = combine_nulls(l_nulls.as_ref(), r_nulls.as_ref());
                    let bm = eval_masked_words(
                        len,
                        active_bm,
                        nulls.as_ref(),
                        true,
                        |start, _end, valid_mask| {
                            eval_sparse_mask_bits(valid_mask, |bit| {
                                cmp_variant(
                                    l_slices_s[start + bit].as_variant(l_arena_s),
                                    r_slices_s[start + bit].as_variant(r_arena_s),
                                )
                            })
                        },
                    );
                    (bm, if fuse_nulls_and_active { None } else { nulls })
                }
            }
        }
    };
    Ok(res)
}

trait FromScalarPrim {
    fn from_scalar(s: &ScalarValue) -> Self;
}

impl FromScalarPrim for i8 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::Int8(x) => *x,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for i16 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::Int16(x) => *x,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for u8 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::UInt8(x) => *x,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for u16 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::UInt16(x) => *x,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for u32 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::UInt32(x) => *x,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for u64 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::UInt64(x) => *x,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for i32 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::Int32(x) | ScalarValue::Date32(x) => *x,
            ScalarValue::Int64(x) => *x as i32,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for i64 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => *x,
            ScalarValue::Int32(x) | ScalarValue::Date32(x) => *x as i64,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for f32 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::Float32(x) => *x,
            ScalarValue::Float64(x) => *x as f32,
            ScalarValue::Int32(x) => *x as f32,
            ScalarValue::Int64(x) => *x as f32,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for f64 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::Float64(x) => *x,
            ScalarValue::Float32(x) => *x as f64,
            ScalarValue::Int32(x) => *x as f64,
            ScalarValue::Int64(x) => *x as f64,
            _ => unreachable!(),
        }
    }
}

fn extract_prim<T: FromScalarPrim>(s: &ScalarValue) -> T {
    T::from_scalar(s)
}

pub fn eval_is_null(vec: &Vector, negated: bool) -> Vector {
    let len = vec.len();
    match vec.null_bitmap() {
        None => Vector::new_constant(ScalarValue::Boolean(negated), len),
        Some(nulls) => {
            let bm = if negated { nulls } else { nulls.bitwise_not() };
            Vector::Flat(FlatVector::Boolean {
                values: bm,
                nulls: None,
                len,
            })
        }
    }
}

#[cfg(test)]
mod typed_comparison_tests {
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
            eval_comparison_with_active(&values, BinaryOp::Gt, &threshold, Some(&active_bits))
                .unwrap();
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
        let out = eval_comparison_with_active(&values, BinaryOp::Eq, &threshold, Some(&inactive))
            .unwrap();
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
        let err = eval_cmp_selection(&Vector::new_constant("1".into(), 3), BinaryOp::Eq, &one)
            .unwrap_err();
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
        assert!(between(
            &ints,
            ScalarValue::Int64(i64::from(i32::MAX) + 1),
            ScalarValue::Int64(i64::MAX),
            None
        )
        .is_empty());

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
}
