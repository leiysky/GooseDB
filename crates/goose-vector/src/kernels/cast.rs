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

use std::fmt::Write as _;

use goose_ir::decimal;
use goose_ir::types::float_to_bool;
use goose_ir::types::int_cast_error;
use goose_ir::types::parse_cast_bool;
use goose_ir::types::parse_iso_timestamp_micros;
use goose_ir::types::rounded_integer;
use goose_ir::types::write_date32;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantRef;

use crate::bitmap::Bitmap;
use crate::bitmap::MutableBitmap;
use crate::buffer::MutableBuffer;
use crate::error::VectorError;
use crate::vector::BinaryViewBuilder;
use crate::vector::FlatVector;
use crate::vector::StringViewBuilder;
use crate::vector::VariantVectorBuilder;
use crate::vector::Vector;

const MICROS_PER_DAY: i64 = 86_400_000_000;

#[derive(Clone, Copy)]
enum CastValue<'a> {
    Integer(i128),
    Boolean(bool),
    Float32(f32),
    Float64(f64),
    Decimal(i128, i8),
    Utf8(&'a str),
    Binary(&'a [u8]),
    Date32(i32),
    TimestampMicros(i64),
    Variant(VariantRef<'a>),
}

fn cast_lanes(
    flat: &FlatVector,
    mut visit: impl FnMut(Option<CastValue<'_>>) -> exn::Result<(), VectorError>,
) -> exn::Result<(), VectorError> {
    let valid = flat.nulls();
    macro_rules! lanes {
        ($rows:expr, |$row:ident| $value:expr) => {
            for $row in 0..$rows {
                if valid.is_none_or(|n| n.is_set($row)) {
                    visit(Some($value))?;
                } else {
                    visit(None)?;
                }
            }
        };
    }
    macro_rules! ints {
        ($($variant:ident),+) => {
            match flat {
                $(FlatVector::$variant { values, .. } => {
                    lanes!(values.len(), |i| CastValue::Integer(i128::from(values[i])));
                })+
                FlatVector::Boolean { values, len, .. } => {
                    lanes!(*len, |i| CastValue::Boolean(values.is_set(i)));
                }
                FlatVector::Float32 { values, .. } => {
                    lanes!(values.len(), |i| CastValue::Float32(values[i]));
                }
                FlatVector::Float64 { values, .. } => {
                    lanes!(values.len(), |i| CastValue::Float64(values[i]));
                }
                FlatVector::Decimal128 { values, scale, .. } => {
                    lanes!(values.len(), |i| CastValue::Decimal(values[i], *scale));
                }
                FlatVector::Date32 { values, .. } => {
                    lanes!(values.len(), |i| CastValue::Date32(values[i]));
                }
                FlatVector::TimestampMicros { values, .. } => {
                    lanes!(values.len(), |i| CastValue::TimestampMicros(values[i]));
                }
                FlatVector::Utf8 { views, buffers, .. } => {
                    lanes!(views.len(), |i| CastValue::Utf8(views[i].try_as_str(buffers)?));
                }
                FlatVector::Binary { views, buffers, .. } => {
                    lanes!(views.len(), |i| CastValue::Binary(views[i].0.as_bytes(buffers)));
                }
                FlatVector::Variant { slices, arena, .. } => {
                    lanes!(slices.len(), |i| CastValue::Variant(slices[i].as_variant(arena.as_slice())));
                }
            }
        };
    }
    ints!(Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64);
    Ok(())
}

fn on_cast_lane<T>(
    value: Option<CastValue<'_>>,
    try_mode: bool,
    convert: impl FnOnce(CastValue<'_>) -> exn::Result<Option<T>, VectorError>,
) -> exn::Result<Option<T>, VectorError> {
    match value.map(convert).transpose() {
        Ok(value) => Ok(value.flatten()),
        Err(_) if try_mode => Ok(None),
        Err(error) => Err(error),
    }
}

fn cast_primitives<T: Default + Copy + Send + Sync + 'static>(
    flat: &FlatVector,
    try_mode: bool,
    mut convert: impl FnMut(CastValue<'_>) -> exn::Result<Option<T>, VectorError>,
) -> exn::Result<(crate::AlignedBuffer<T>, Option<Bitmap>), VectorError> {
    let mut out = MutableBuffer::with_capacity(flat.len());
    let mut validity = MutableBitmap::with_capacity(flat.len());
    let mut has_null = false;
    cast_lanes(flat, |value| {
        let value = on_cast_lane(value, try_mode, &mut convert)?;
        has_null |= value.is_none();
        validity.push(value.is_some());
        out.push(value.unwrap_or_default());
        Ok(())
    })?;
    Ok((out.freeze(), has_null.then(|| validity.freeze())))
}

/// When every value of the integer type fits, scaling cannot overflow even in
/// the physical slots hidden by the validity mask.
fn widen_decimal(flat: &FlatVector, source: &DataType, p: u8, s: i8) -> Option<FlatVector> {
    if !source.is_integer() || decimal::parts(source)?.0 > p - s as u8 {
        return None;
    }
    let factor = 10i128.pow(s as u32);
    let mut out = MutableBuffer::zeroed(flat.len());
    fn scale<T: Copy + Into<i128>>(input: &[T], factor: i128, output: &mut [i128]) {
        for (&value, slot) in input.iter().zip(output) {
            *slot = value.into() * factor;
        }
    }
    macro_rules! integers {
        ($($variant:ident),+) => {
            match flat {
                $(FlatVector::$variant { values, .. } => scale(values, factor, &mut out),)+
                _ => return None,
            }
        };
    }
    integers!(Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64);
    Some(FlatVector::Decimal128 {
        values: out.freeze(),
        precision: p,
        scale: s,
        nulls: flat.nulls().cloned(),
    })
}

fn unsupported(source: &DataType, target: &DataType) -> VectorError {
    VectorError::type_mismatch(format!("Unsupported cast from {source:?} to {target:?}"))
}

fn parse_int<T: std::str::FromStr<Err = std::num::ParseIntError>>(
    text: &str,
    target: &DataType,
) -> Result<T, VectorError> {
    text.trim().parse().map_err(|e| {
        VectorError::from(int_cast_error(
            &e,
            format!("Cannot cast Utf8 '{text}' to {target}: {e}"),
        ))
    })
}

fn to_integer(
    value: CastValue<'_>,
    source: &DataType,
    target: &DataType,
) -> Result<i128, VectorError> {
    match value {
        CastValue::Integer(value) => Ok(value),
        CastValue::Boolean(value) => Ok(i128::from(value)),
        CastValue::Float32(value) => {
            rounded_integer(f64::from(value), target).map_err(VectorError::from)
        }
        CastValue::Float64(value) => rounded_integer(value, target).map_err(VectorError::from),
        CastValue::Decimal(value, scale) => {
            decimal::rescale(value, scale, 0).map_err(VectorError::from)
        }
        CastValue::Date32(value) if matches!(target, DataType::Int32 | DataType::Int64) => {
            Ok(i128::from(value))
        }
        CastValue::TimestampMicros(value) if *target == DataType::Int64 => Ok(i128::from(value)),
        _ => Err(unsupported(source, target)),
    }
}

fn format_value(value: CastValue<'_>, scratch: &mut String) {
    scratch.clear();
    let formatted = match value {
        CastValue::Integer(value) => write!(scratch, "{value}"),
        CastValue::Boolean(value) => write!(scratch, "{value}"),
        CastValue::Float32(value) => write!(scratch, "{value}"),
        CastValue::Float64(value) => write!(scratch, "{value}"),
        CastValue::Decimal(value, scale) => decimal::write_decimal(value, scale, scratch),
        CastValue::Date32(value) => write_date32(value, scratch),
        CastValue::TimestampMicros(value) => goose_ir::write_timestamp_micros(value, scratch),
        CastValue::Binary(bytes) => {
            scratch.push_str("\\x");
            for byte in bytes {
                write!(scratch, "{byte:02x}").expect("write to String");
            }
            Ok(())
        }
        _ => unreachable!("formatted primitive cast input"),
    };
    formatted.expect("write to String");
}

/// Casts selected lanes, producing SQL NULL for inactive lanes and for failed TRY_CAST lanes.
pub fn cast_vector_with_active(
    vec: &Vector,
    active: Option<&Bitmap>,
    target: &DataType,
    try_mode: bool,
) -> exn::Result<Vector, VectorError> {
    let len = vec.len();
    if let Some(mask) = active {
        if mask.len() != len {
            exn::bail!(VectorError::internal(format!(
                "CAST selection has {} rows for an input of length {len}",
                mask.len()
            )));
        }
    }
    let source = vec.data_type();
    if len == 0
        || *target == DataType::Null
        || source == DataType::Null
        || active.is_some_and(|mask| !mask.any_set())
    {
        return Ok(Vector::new_null(target.clone(), len));
    }
    if source == *target {
        return vec.clone().with_active_rows(active);
    }
    if let Vector::Constant(constant) = vec {
        let value = match constant.value.cast_to(target) {
            Ok(value) => value,
            Err(_) if try_mode => ScalarValue::Null(target.clone()),
            Err(error) => return Err(VectorError::from(error).into()),
        };
        return Vector::new_constant(value, len).with_active_rows(active);
    }
    if let Vector::Dictionary(dict) = vec {
        if dict.values.len() < len {
            // Only represented, selected codes may raise a conversion error.
            let (valid, used) = dict.active_codes(active);
            if !used.any_set() {
                return Ok(Vector::new_null(target.clone(), len));
            }
            // On failure the ordinary path reports the first failing input row,
            // which need not have the first failing dictionary code.
            if let Ok(values) = cast_vector_with_active(&dict.values, Some(&used), target, try_mode)
            {
                return Ok(Vector::Dictionary(crate::DictionaryVector {
                    indices: dict.indices.clone(),
                    values: std::sync::Arc::new(values),
                    nulls: valid,
                }));
            }
        }
    }
    let flat = if active.is_some() {
        vec.clone().with_active_rows(active)?.try_to_flat()?
    } else {
        vec.try_to_flat()?
    };

    macro_rules! widen {
        ($values:expr, $nulls:expr, $variant:ident, $ty:ty) => {{
            let mut values = MutableBuffer::with_capacity(len);
            for &value in $values.as_slice() {
                values.push(value as $ty);
            }
            return Ok(Vector::Flat(FlatVector::$variant {
                values: values.freeze(),
                nulls: $nulls.clone(),
            }));
        }};
    }
    match (&flat, target) {
        (FlatVector::Int32 { values, nulls }, DataType::Int64) => widen!(values, nulls, Int64, i64),
        (FlatVector::Int32 { values, nulls }, DataType::Float64) => {
            widen!(values, nulls, Float64, f64)
        }
        (FlatVector::Int64 { values, nulls }, DataType::Float64) => {
            widen!(values, nulls, Float64, f64)
        }
        (FlatVector::Float32 { values, nulls }, DataType::Float64) => {
            widen!(values, nulls, Float64, f64)
        }
        (
            FlatVector::Decimal128 {
                values,
                scale,
                nulls,
                ..
            },
            DataType::Float64,
        ) => {
            let slice = values.as_slice();
            let decimal_divisor = 10f64.powi(i32::from(*scale));
            let narrow = super::arith::decimal_magnitude_bound(slice) <= i64::MAX as u128;
            let out = match (narrow, *scale == 0) {
                (true, true) => {
                    let _phase = goose_ir::timeline::phase("decimal cast i64->f64");
                    crate::AlignedBuffer::from_fn(len, |i| (slice[i] as i64) as f64)
                }
                (true, false) => {
                    let _phase = goose_ir::timeline::phase("decimal cast i64->f64");
                    crate::AlignedBuffer::from_fn(len, |i| {
                        (slice[i] as i64) as f64 / decimal_divisor
                    })
                }
                (false, true) => crate::AlignedBuffer::from_fn(len, |i| slice[i] as f64),
                (false, false) => {
                    crate::AlignedBuffer::from_fn(len, |i| slice[i] as f64 / decimal_divisor)
                }
            };
            return Ok(Vector::Flat(FlatVector::Float64 {
                values: out,
                nulls: nulls.clone(),
            }));
        }
        _ => {}
    }

    macro_rules! cast_variant {
        ($value:expr, $variant:ident $(, $extra:pat)*) => {
            match goose_ir::cast_variant_ref($value, target).map_err(VectorError::from)? {
                ScalarValue::Null(_) => Ok(None),
                ScalarValue::$variant(value $(, $extra)*) => Ok(Some(value)),
                _ => unreachable!("variant cast returns its target type"),
            }
        };
    }
    macro_rules! cast_int {
        ($variant:ident) => {{
            let (values, nulls) = cast_primitives(&flat, try_mode, |value| match value {
                CastValue::Variant(value) => cast_variant!(value, $variant),
                CastValue::Utf8(value) => Ok(Some(parse_int(value, target)?)),
                value => {
                    let value = to_integer(value, &source, target)?;
                    let value = value.try_into().map_err(|_| {
                        VectorError::overflow(format!("Integer {value} overflows {target}"))
                    })?;
                    Ok(Some(value))
                }
            })?;
            FlatVector::$variant { values, nulls }
        }};
    }
    macro_rules! cast_float {
        ($variant:ident, $ty:ty) => {{
            let decimal_divisor = match source {
                DataType::Decimal(_, scale) => 10f64.powi(i32::from(scale)),
                _ => 1.0,
            };
            let (values, nulls) = cast_primitives(&flat, try_mode, |value| {
                let result = match value {
                    CastValue::Variant(value) => return cast_variant!(value, $variant),
                    CastValue::Integer(value) => value as $ty,
                    CastValue::Boolean(value) => u8::from(value) as $ty,
                    CastValue::Float32(value) => value as $ty,
                    CastValue::Float64(value) => value as $ty,
                    CastValue::Decimal(value, _) => (value as f64 / decimal_divisor) as $ty,
                    CastValue::Utf8(value) => value.trim().parse().map_err(|e| {
                        VectorError::type_mismatch(format!(
                            "Cannot cast Utf8 '{value}' to {target}: {e}"
                        ))
                    })?,
                    _ => return Err(unsupported(&source, target).into()),
                };
                Ok(Some(result))
            })?;
            FlatVector::$variant { values, nulls }
        }};
    }
    let result = match target {
        DataType::Null => unreachable!(),
        DataType::Int8 => cast_int!(Int8),
        DataType::Int16 => cast_int!(Int16),
        DataType::Int32 => {
            if let FlatVector::Date32 { values, nulls } = flat {
                FlatVector::Int32 { values, nulls }
            } else {
                cast_int!(Int32)
            }
        }
        DataType::Int64 => {
            if let FlatVector::TimestampMicros { values, nulls } = flat {
                FlatVector::Int64 { values, nulls }
            } else {
                cast_int!(Int64)
            }
        }
        DataType::UInt8 => cast_int!(UInt8),
        DataType::UInt16 => cast_int!(UInt16),
        DataType::UInt32 => cast_int!(UInt32),
        DataType::UInt64 => cast_int!(UInt64),
        DataType::Float32 => cast_float!(Float32, f32),
        DataType::Float64 => cast_float!(Float64, f64),
        DataType::Boolean => {
            let mut values = MutableBitmap::with_capacity(len);
            let mut validity = MutableBitmap::with_capacity(len);
            let mut has_null = false;
            cast_lanes(&flat, |value| {
                let value = on_cast_lane(value, try_mode, |value| {
                    let b = match value {
                        CastValue::Variant(value) => return cast_variant!(value, Boolean),
                        CastValue::Integer(value) | CastValue::Decimal(value, _) => value != 0,
                        CastValue::Float32(value) => {
                            float_to_bool(f64::from(value)).map_err(VectorError::from)?
                        }
                        CastValue::Float64(value) => {
                            float_to_bool(value).map_err(VectorError::from)?
                        }
                        CastValue::Utf8(value) => {
                            parse_cast_bool(value, "Utf8").map_err(VectorError::from)?
                        }
                        _ => return Err(unsupported(&source, target).into()),
                    };
                    Ok(Some(b))
                })?;
                has_null |= value.is_none();
                validity.push(value.is_some());
                values.push(value.unwrap_or_default());
                Ok(())
            })?;
            FlatVector::Boolean {
                values: values.freeze(),
                nulls: has_null.then(|| validity.freeze()),
                len,
            }
        }
        DataType::Decimal(precision, scale) => {
            let (p, s) = (*precision, *scale);
            decimal::decimal_type(p.into(), s.into()).map_err(VectorError::from)?;
            if let Some(widened) = widen_decimal(&flat, &source, p, s) {
                return Ok(Vector::Flat(widened));
            }
            let mut scratch = String::new();
            let (values, nulls) = cast_primitives(&flat, try_mode, |value| {
                let (coefficient, input_scale) = match value {
                    CastValue::Variant(value) => return cast_variant!(value, Decimal128, _, _),
                    CastValue::Integer(value) => (value, 0),
                    CastValue::Boolean(value) => (i128::from(value), 0),
                    CastValue::Decimal(value, scale) => (value, scale),
                    CastValue::Utf8(value) => {
                        return decimal::parse_coefficient(value, p, s)
                            .map(Some)
                            .map_err(|e| VectorError::from(e).into())
                    }
                    value => {
                        format_value(value, &mut scratch);
                        return decimal::parse_coefficient(&scratch, p, s)
                            .map(Some)
                            .map_err(|e| VectorError::from(e).into());
                    }
                };
                let coefficient =
                    decimal::rescale(coefficient, input_scale, s).map_err(VectorError::from)?;
                Ok(Some(
                    decimal::checked_coefficient(coefficient, p, s).map_err(VectorError::from)?,
                ))
            })?;
            FlatVector::Decimal128 {
                values,
                precision: p,
                scale: s,
                nulls,
            }
        }
        DataType::Date32 => {
            if let FlatVector::Int32 { values, nulls } = flat {
                FlatVector::Date32 { values, nulls }
            } else {
                let (values, nulls) = cast_primitives(&flat, try_mode, |value| match value {
                    CastValue::Variant(value) => cast_variant!(value, Date32),
                    CastValue::Integer(value) if source == DataType::Int64 => {
                        Ok(Some(i32::try_from(value).map_err(|_| {
                            VectorError::overflow("Integer exceeds Date32 range")
                        })?))
                    }
                    CastValue::TimestampMicros(value) => {
                        Ok(Some(value.div_euclid(MICROS_PER_DAY) as i32))
                    }
                    CastValue::Utf8(value) => Ok(Some(
                        goose_ir::parse_date32(value).map_err(VectorError::from)?,
                    )),
                    _ => Err(unsupported(&source, target).into()),
                })?;
                FlatVector::Date32 { values, nulls }
            }
        }
        DataType::TimestampMicros => {
            if let FlatVector::Int64 { values, nulls } = flat {
                FlatVector::TimestampMicros { values, nulls }
            } else {
                let (values, nulls) = cast_primitives(&flat, try_mode, |value| match value {
                    CastValue::Variant(value) => cast_variant!(value, TimestampMicros),
                    CastValue::Date32(value) => Ok(Some(
                        i64::from(value)
                            .checked_mul(MICROS_PER_DAY)
                            .ok_or_else(|| VectorError::overflow("Date exceeds timestamp range"))?,
                    )),
                    CastValue::Utf8(value) => Ok(Some(
                        parse_iso_timestamp_micros(value).map_err(VectorError::from)?,
                    )),
                    _ => Err(unsupported(&source, target).into()),
                })?;
                FlatVector::TimestampMicros { values, nulls }
            }
        }
        DataType::Utf8 => {
            let mut output = StringViewBuilder::with_capacity(len);
            let mut scratch = String::new();
            cast_lanes(&flat, |value| {
                let written = on_cast_lane(value, try_mode, |value| {
                    match value {
                        CastValue::Variant(value) => {
                            if let Some(value) = value.display_text(&mut scratch) {
                                output.try_append_str(value)?;
                            } else {
                                return Ok(None);
                            }
                        }
                        CastValue::Binary(value) => {
                            output.try_append_str(std::str::from_utf8(value).map_err(|_| {
                                VectorError::type_mismatch("Binary value is not valid UTF-8")
                            })?)?
                        }
                        value => {
                            format_value(value, &mut scratch);
                            output.try_append_str(&scratch)?;
                        }
                    }
                    Ok(Some(()))
                })?;
                if written.is_none() {
                    output.append_null();
                }
                Ok(())
            })?;
            output.finish()
        }
        DataType::Binary => {
            let mut output = BinaryViewBuilder::with_capacity(len);
            cast_lanes(&flat, |value| {
                let written = on_cast_lane(value, try_mode, |value| {
                    match value {
                        CastValue::Utf8(value) | CastValue::Variant(VariantRef::String(value)) => {
                            output.try_append(value.as_bytes())?
                        }
                        CastValue::Variant(VariantRef::Binary(value)) => {
                            output.try_append(value)?
                        }
                        CastValue::Variant(VariantRef::JsonNull) => return Ok(None),
                        CastValue::Variant(value) => {
                            return Err(VectorError::type_mismatch(format!(
                                "Cannot cast Variant {} to Binary",
                                value.type_name()
                            ))
                            .into())
                        }
                        _ => return Err(unsupported(&source, target).into()),
                    }
                    Ok(Some(()))
                })?;
                if written.is_none() {
                    output.append_null();
                }
                Ok(())
            })?;
            output.finish()
        }
        DataType::Variant => return cast_flat_to_variant(&flat),
    };
    Ok(Vector::Flat(result))
}

pub fn cast_vector(vec: &Vector, target: &DataType) -> exn::Result<Vector, VectorError> {
    cast_vector_with_active(vec, None, target, false)
}

/// Fault-tolerant TRY_CAST with SQL NULL for individual conversion errors.
pub fn try_cast_vector(vec: &Vector, target: &DataType) -> exn::Result<Vector, VectorError> {
    cast_vector_with_active(vec, None, target, true)
}

fn cast_flat_to_variant(flat: &FlatVector) -> exn::Result<Vector, VectorError> {
    let len = flat.len();
    let mut out = VariantVectorBuilder::with_capacity(len);
    let mut vb = goose_ir::VariantBuilder::new();
    macro_rules! encode_slice {
        ($slice:expr, $nulls:expr, |$item:ident| $add:stmt) => {
            for (i, $item) in $slice.iter().enumerate() {
                if $nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                    out.append_null();
                } else {
                    $add
                    out.try_append_builder(&mut vb)?;
                }
            }
        };
    }
    match flat {
        FlatVector::Boolean { values, nulls, .. } => {
            for i in 0..len {
                if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                    out.append_null();
                } else {
                    vb.add_bool(values.is_set(i));
                    out.try_append_builder(&mut vb)?;
                }
            }
        }
        FlatVector::Int8 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_i64(i64::from(*v)));
        }
        FlatVector::Int16 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_i64(i64::from(*v)));
        }
        FlatVector::UInt8 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_u64(u64::from(*v)));
        }
        FlatVector::UInt16 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_u64(u64::from(*v)));
        }
        FlatVector::UInt32 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_u64(u64::from(*v)));
        }
        FlatVector::UInt64 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_u64(*v));
        }
        FlatVector::Int32 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_i64(i64::from(*v)));
        }
        FlatVector::Int64 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_i64(*v));
        }
        FlatVector::Float32 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_f32(*v));
        }
        FlatVector::Float64 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_f64(*v));
        }
        FlatVector::Decimal128 {
            values,
            scale,
            nulls,
            ..
        } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_decimal128(*v, *scale));
        }
        FlatVector::Date32 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_date32(*v));
        }
        FlatVector::TimestampMicros { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_timestamp_micros(*v));
        }
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } => {
            encode_slice!(views.as_slice(), nulls, |v| vb
                .add_string(v.try_as_str(buffers)?)
                .map_err(VectorError::from)?);
        }
        FlatVector::Binary {
            views,
            buffers,
            nulls,
        } => {
            encode_slice!(views.as_slice(), nulls, |v| vb
                .add_binary(v.0.as_bytes(buffers))
                .map_err(VectorError::from)?);
        }
        FlatVector::Variant { .. } => return Ok(Vector::Flat(flat.clone())),
    }
    Ok(Vector::Flat(out.finish()))
}

#[cfg(test)]
mod typed_cast_tests {
    use super::*;

    #[test]
    fn flat_cast_matrix_agrees_with_scalar_conversions() {
        let samples = [
            ScalarValue::Int8(-100),
            ScalarValue::Int16(32_767),
            ScalarValue::Int32(-1),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::UInt8(255),
            ScalarValue::UInt16(65_535),
            ScalarValue::UInt32(u32::MAX),
            ScalarValue::UInt64(u64::MAX),
            ScalarValue::Boolean(true),
            ScalarValue::Float32(-0.0),
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(18_446_744_073_709_551_616.0),
            ScalarValue::Decimal128(-1235, 7, 3),
            ScalarValue::Utf8("2026-11-27T00:00:00.000005Z".to_owned()),
            ScalarValue::Utf8(" 255 ".to_owned()),
            ScalarValue::Utf8(" -0.5 ".to_owned()),
            ScalarValue::Binary("Zürich".as_bytes().to_vec()),
            ScalarValue::Binary(vec![0xff]),
            ScalarValue::Date32(-1),
            ScalarValue::TimestampMicros(i64::MIN),
            ScalarValue::Variant(goose_ir::variant::parse_json("null").unwrap()),
            ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"x":["é",1]}"#).unwrap()),
            ScalarValue::Variant(goose_ir::variant::parse_json(r#""42""#).unwrap()),
        ];
        let destinations = [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Float32,
            DataType::Float64,
            DataType::Boolean,
            DataType::Decimal(22, 3),
            DataType::Date32,
            DataType::TimestampMicros,
            DataType::Utf8,
            DataType::Binary,
            DataType::Variant,
        ];
        for source in samples {
            let input = Vector::from_scalars(
                &source.data_type(),
                &[source.clone(), ScalarValue::Null(source.data_type())],
            )
            .unwrap();
            for target in &destinations {
                let expected = source.cast_to(target);
                let actual = cast_vector(&input, target);
                match (&expected, actual) {
                    (Ok(expected), Ok(actual)) => {
                        assert_eq!(&actual.get_scalar(0), expected, "{source:?} -> {target}")
                    }
                    (Err(expected), Err(actual)) => {
                        assert_eq!(actual.code, expected.code(), "{source:?} -> {target}")
                    }
                    (expected, actual) => {
                        panic!("{source:?} -> {target}: {expected:?} != {actual:?}")
                    }
                }
                let actual = try_cast_vector(&input, target).unwrap();
                assert_eq!(
                    actual.get_scalar(0),
                    expected.unwrap_or_else(|_| ScalarValue::Null(target.clone()))
                );
                assert!(actual.is_null(1));
            }
        }
    }

    #[test]
    fn integer_decimal_widening_preserves_extremes_and_masked_nulls() {
        let dt = DataType::UInt64;
        let src = Vector::from_scalars(
            &dt,
            &[
                ScalarValue::UInt64(u64::MAX),
                ScalarValue::Null(dt.clone()),
                ScalarValue::UInt64(1),
            ],
        )
        .unwrap();
        let mask = Bitmap::from_bools(&[true, true, false]);
        let target = DataType::Decimal(38, 18);
        let out = cast_vector_with_active(&src, Some(&mask), &target, false).unwrap();
        assert_eq!(
            out.get_scalar(0),
            ScalarValue::UInt64(u64::MAX).cast_to(&target).unwrap()
        );
        assert!(out.is_null(1) && out.is_null(2));

        let signed =
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(i64::MIN)]).unwrap();
        let target = DataType::Decimal(38, 19);
        assert_eq!(
            cast_vector(&signed, &target).unwrap().get_scalar(0),
            ScalarValue::Int64(i64::MIN).cast_to(&target).unwrap()
        );
        let narrow = DataType::Decimal(38, 20);
        assert!(cast_vector(&signed, &narrow).is_err());
        assert!(try_cast_vector(&signed, &narrow).unwrap().is_null(0));
    }

    #[test]
    fn dictionary_cast_ignores_unused_codes_and_preserves_row_errors() {
        let values = ["invalid", "42", "999999", "-8"].map(|s| ScalarValue::Utf8(s.into()));
        let dict = Vector::Dictionary(crate::DictionaryVector {
            values: std::sync::Arc::new(Vector::from_scalars(&DataType::Utf8, &values).unwrap()),
            indices: crate::AlignedBuffer::from_slice(&[2, 1, 3, 0, 1, 3]),
            nulls: Some(Bitmap::from_bools(&[true, true, true, false, true, true])),
        });
        let mask = Bitmap::from_bools(&[false, true, true, true, true, true]);
        let result = cast_vector_with_active(&dict, Some(&mask), &DataType::Int8, false).unwrap();
        assert!(matches!(result, Vector::Dictionary(_)));
        assert!(result.is_null(0) && result.is_null(3));
        assert_eq!(result.get_scalar(1), ScalarValue::Int8(42));
        assert_eq!(result.get_scalar(5), ScalarValue::Int8(-8));
        let flat = Vector::Flat(dict.to_flat());
        assert_eq!(
            cast_vector(&dict, &DataType::Int8).unwrap_err().code,
            cast_vector(&flat, &DataType::Int8).unwrap_err().code
        );
    }

    #[test]
    fn masked_float_and_text_casts_skip_inactive_failures() {
        let mask = Bitmap::from_bools(&[false, false, true, false]);
        let target = DataType::Int64;
        let float = Vector::from_scalars(
            &DataType::Float64,
            &[
                ScalarValue::Float64(f64::NAN),
                ScalarValue::Float64(1e30),
                ScalarValue::Float64(-1.75),
                ScalarValue::Float64(f64::INFINITY),
            ],
        )
        .unwrap();
        let dict = Vector::Dictionary(crate::DictionaryVector {
            values: std::sync::Arc::new(float.clone()),
            indices: crate::AlignedBuffer::from_slice(&[1u32, 0, 2, 3]),
            nulls: None,
        });
        for vec in [float, dict] {
            let result = cast_vector_with_active(&vec, Some(&mask), &target, false).unwrap();
            assert_eq!(result.get_scalar(2), ScalarValue::Int64(-2));
            assert!([0, 1, 3].iter().all(|&i| result.is_null(i)));
        }
        let text = Vector::new_constant(ScalarValue::Utf8("not numeric".to_owned()), 4);
        assert!(
            cast_vector_with_active(&text, Some(&Bitmap::new_all_unset(4)), &target, false)
                .unwrap()
                .is_null(2)
        );
        assert!(cast_vector_with_active(&text, Some(&mask), &target, true)
            .unwrap()
            .is_null(2));
    }
}
