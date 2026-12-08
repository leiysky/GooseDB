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

//! Self-contained reference semantics for scalar functions and numeric casts.
//!
//! The oracle evaluates these instead of the engine's function kernels, so a kernel defect
//! cannot hide behind shared code. The references encode the intended SQL semantics; the unit
//! tests check that the engine agrees and that every argument type the binder produces for a
//! modeled function is covered. The few unmodeled inputs listed in the tests' expected
//! fallbacks (Variant values, text compared with a date, and the text form of dates outside
//! years 0000-9999) return `None`, and the caller then uses the function registry.
//!
//! [`cast`] models integer-to-integer, float-to-integer and text-to-number conversions. Every
//! other cast, including those the binder inserts to coerce function arguments, still uses
//! [`ScalarValue::cast_to`], which the engine shares.

use std::cmp::Ordering;

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;

use crate::TestUtilError;

#[cfg(test)]
mod tests;

type Reference = exn::Result<Option<ScalarValue>, TestUtilError>;

/// Largest string, in bytes, that a scalar function may produce.
const MAX_STRING_BYTES: u128 = 16 * 1024 * 1024;
const MICROS_PER_DAY: i128 = 86_400_000_000;
/// Every 400-year Gregorian cycle has exactly 97 leap years.
const DAYS_PER_400_YEARS: i64 = 400 * 365 + 97;

/// Evaluates `func` without the function registry, or returns `None` for unmodeled inputs.
pub(super) fn reference_scalar(
    func: ScalarFunc,
    values: &[ScalarValue],
    target: &DataType,
) -> Reference {
    use ScalarFunc::*;
    match func {
        Abs | Ceil | Floor | Trunc | Sign => numeric_unary(func, values, target),
        Sqrt | Exp | Ln | Log10 | Log2 | Power => float_math(func, values, target),
        NullIf => null_if(values, target),
        Greatest | Least => extreme(func == Greatest, values, target),
        Concat | ConcatStrict | ConcatWs => concat(func, values, target),
        Trim | Ltrim | Rtrim | Substring | Replace | Left | Right | Reverse | Repeat
        | SplitPart | Strpos | Lpad | Rpad => text(func, values, target),
        ExtractYear | ExtractMonth | ExtractDay | DatePart | DateTrunc | DateDiff | DateAdd => {
            temporal(func, values, target)
        }
        _ => Ok(None),
    }
}

/// Casts with the reference rules for integer, float-to-integer and text-to-number
/// conversions, and with [`ScalarValue::cast_to`] for every other pair.
pub(super) fn cast(
    value: &ScalarValue,
    target: &DataType,
) -> exn::Result<ScalarValue, TestUtilError> {
    reference_cast(value, target)
        .unwrap_or_else(|| value.cast_to(target).map_err(TestUtilError::from_ir))
}

fn reference_cast(
    value: &ScalarValue,
    target: &DataType,
) -> Option<exn::Result<ScalarValue, TestUtilError>> {
    let invalid = || {
        let message = format!("Cannot cast {value} to {target}");
        Err(TestUtilError::type_mismatch(message).into())
    };
    let parsed = match (value, target) {
        (ScalarValue::Utf8(text), DataType::Float64) => {
            text.trim().parse().map(ScalarValue::Float64).ok()
        }
        (ScalarValue::Utf8(text), DataType::Float32) => {
            text.trim().parse().map(ScalarValue::Float32).ok()
        }
        _ => return integer_cast(value, target, invalid),
    };
    Some(parsed.map_or_else(invalid, Ok))
}

fn integer_cast(
    value: &ScalarValue,
    target: &DataType,
    invalid: impl Fn() -> exn::Result<ScalarValue, TestUtilError>,
) -> Option<exn::Result<ScalarValue, TestUtilError>> {
    let (min, max) = integer_range(target)?;
    // `None` marks a value outside the target's range.
    let number = match value {
        ScalarValue::Float32(x) => round_to_integer(f64::from(*x)),
        ScalarValue::Float64(x) => round_to_integer(*x),
        ScalarValue::Utf8(text) => match parse_integer(text, min, max) {
            Err(false) => return Some(invalid()),
            parsed => parsed.ok(),
        },
        other => Some(integer(other)?),
    };
    Some(match number {
        Some(n) if (min..=max).contains(&n) => Ok(integer_value(n, target)),
        _ => Err(TestUtilError::overflow(format!("{value} overflows {target}")).into()),
    })
}

/// Rounds half away from zero; `None` for non-finite input. The `2^100` cutoff lies far
/// outside every 64-bit integer range, so it only keeps the conversion to `i128` exact.
fn round_to_integer(x: f64) -> Option<i128> {
    if !x.is_finite() {
        return None;
    }
    let rounded = x.round();
    Some(if rounded.abs() >= 2f64.powi(100) {
        i128::MAX
    } else {
        rounded as i128
    })
}

/// Parses SQL integer text: surrounding whitespace, an optional sign and ASCII digits.
/// Malformed text is invalid input (`Err(false)`) even when its leading digits already exceed
/// the target, as is a minus sign for an unsigned target, including `-0`: unsigned text has no
/// sign to negate. A well-formed number outside `min..=max` overflows (`Err(true)`).
fn parse_integer(text: &str, min: i128, max: i128) -> Result<i128, bool> {
    let text = text.trim();
    let (negative, digits) = match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    };
    if digits.is_empty()
        || !digits.bytes().all(|byte| byte.is_ascii_digit())
        || negative && min == 0
    {
        return Err(false);
    }
    let bound = max.max(-min);
    let mut magnitude = 0i128;
    for byte in digits.bytes() {
        magnitude = magnitude * 10 + i128::from(byte - b'0');
        if magnitude > bound {
            return Err(true);
        }
    }
    let value = if negative { -magnitude } else { magnitude };
    if (min..=max).contains(&value) {
        Ok(value)
    } else {
        Err(true)
    }
}

fn integer(value: &ScalarValue) -> Option<i128> {
    Some(match *value {
        ScalarValue::Int8(x) => x.into(),
        ScalarValue::Int16(x) => x.into(),
        ScalarValue::Int32(x) => x.into(),
        ScalarValue::Int64(x) => x.into(),
        ScalarValue::UInt8(x) => x.into(),
        ScalarValue::UInt16(x) => x.into(),
        ScalarValue::UInt32(x) => x.into(),
        ScalarValue::UInt64(x) => x.into(),
        _ => return None,
    })
}

fn integer_range(data_type: &DataType) -> Option<(i128, i128)> {
    Some(match data_type {
        DataType::Int8 => (i8::MIN.into(), i8::MAX.into()),
        DataType::Int16 => (i16::MIN.into(), i16::MAX.into()),
        DataType::Int32 => (i32::MIN.into(), i32::MAX.into()),
        DataType::Int64 => (i64::MIN.into(), i64::MAX.into()),
        DataType::UInt8 => (0, u8::MAX.into()),
        DataType::UInt16 => (0, u16::MAX.into()),
        DataType::UInt32 => (0, u32::MAX.into()),
        DataType::UInt64 => (0, u64::MAX.into()),
        _ => return None,
    })
}

/// Builds an integer of `data_type` from a value already checked against [`integer_range`].
fn integer_value(n: i128, data_type: &DataType) -> ScalarValue {
    match data_type {
        DataType::Int8 => ScalarValue::Int8(n as i8),
        DataType::Int16 => ScalarValue::Int16(n as i16),
        DataType::Int32 => ScalarValue::Int32(n as i32),
        DataType::Int64 => ScalarValue::Int64(n as i64),
        DataType::UInt8 => ScalarValue::UInt8(n as u8),
        DataType::UInt16 => ScalarValue::UInt16(n as u16),
        DataType::UInt32 => ScalarValue::UInt32(n as u32),
        DataType::UInt64 => ScalarValue::UInt64(n as u64),
        _ => unreachable!("integer target"),
    }
}

fn null(target: &DataType) -> Reference {
    Ok(Some(ScalarValue::Null(target.clone())))
}

// ---------------------------------------------------------------------------------------------
// Numeric functions

fn numeric_unary(func: ScalarFunc, values: &[ScalarValue], target: &DataType) -> Reference {
    use ScalarFunc::*;
    let [value] = values else {
        return Ok(None);
    };
    if value.is_null() {
        // ABS keeps the input's typed NULL; the rounding functions report the bound type.
        return if func == Abs {
            Ok(Some(value.clone()))
        } else {
            null(target)
        };
    }
    let float = |x: f64| match func {
        Abs => x.abs(),
        Ceil => x.ceil(),
        Floor => x.floor(),
        _ => x.trunc(),
    };
    let result = match value {
        _ if func == Sign => ScalarValue::Int32(match value {
            ScalarValue::Float32(x) => float_sign(f64::from(*x)),
            ScalarValue::Float64(x) => float_sign(*x),
            ScalarValue::Decimal128(c, ..) => c.signum() as i32,
            other => match integer(other) {
                Some(n) => n.signum() as i32,
                None => return Ok(None),
            },
        }),
        // Every f32 widens to f64 exactly, and these operations are exact on both.
        ScalarValue::Float32(x) => ScalarValue::Float32(float(f64::from(*x)) as f32),
        ScalarValue::Float64(x) => ScalarValue::Float64(float(*x)),
        ScalarValue::Decimal128(c, p, s) if func == Abs => ScalarValue::Decimal128(
            c.checked_abs()
                .ok_or_else(|| TestUtilError::overflow("Decimal abs overflow"))?,
            *p,
            *s,
        ),
        ScalarValue::Decimal128(c, _, s) if (0..=38).contains(s) => {
            // The result has scale 0 and the precision the binder assigned.
            let DataType::Decimal(precision, 0) = *target else {
                return Ok(None);
            };
            let unit = 10i128.pow(*s as u32);
            let (whole, fraction) = (c / unit, c % unit);
            let rounded = match func {
                Floor if fraction < 0 => whole - 1,
                Ceil if fraction > 0 => whole + 1,
                _ => whole,
            };
            if rounded.unsigned_abs() >= 10u128.pow(u32::from(precision.min(38))) {
                exn::bail!(TestUtilError::overflow(format!(
                    "{rounded} overflows {target}"
                )));
            }
            ScalarValue::Decimal128(rounded, precision, 0)
        }
        other => match (integer(other), integer_range(&other.data_type())) {
            // The magnitude of a signed minimum exceeds the type's maximum.
            (Some(n), Some((min, max))) if func == Abs && min < 0 => {
                if n.abs() > max {
                    exn::bail!(TestUtilError::overflow("Integer abs overflow"));
                }
                integer_value(n.abs(), &other.data_type())
            }
            (Some(_), _) => other.clone(),
            _ => return Ok(None),
        },
    };
    Ok(Some(result))
}

/// SIGN(NaN) is 0: NaN is neither positive nor negative, and the result type has no NaN.
fn float_sign(x: f64) -> i32 {
    if x > 0.0 {
        1
    } else if x < 0.0 {
        -1
    } else {
        0
    }
}

fn float_math(func: ScalarFunc, values: &[ScalarValue], target: &DataType) -> Reference {
    use ScalarFunc::*;
    if values.iter().any(ScalarValue::is_null) {
        return null(target);
    }
    let domain = |message: &str| -> Reference {
        Err(TestUtilError::invalid_sql(format!("{func}: {message}")).into())
    };
    let result = match (func, values) {
        (Power, [ScalarValue::Float64(base), ScalarValue::Float64(exponent)]) => {
            if *base < 0.0 && exponent.is_finite() && exponent.trunc() != *exponent {
                return domain("a negative base needs an integral exponent");
            }
            base.powf(*exponent)
        }
        (Sqrt, [ScalarValue::Float64(x)]) if *x < 0.0 => return domain("negative argument"),
        (Ln | Log10 | Log2, [ScalarValue::Float64(x)]) if *x <= 0.0 => {
            return domain("non-positive argument")
        }
        (Sqrt, [ScalarValue::Float64(x)]) => x.sqrt(),
        (Exp, [ScalarValue::Float64(x)]) => x.exp(),
        (Ln, [ScalarValue::Float64(x)]) => x.ln(),
        (Log10, [ScalarValue::Float64(x)]) => x.log10(),
        (Log2, [ScalarValue::Float64(x)]) => x.log2(),
        _ => return Ok(None),
    };
    Ok(Some(ScalarValue::Float64(result)))
}

// ---------------------------------------------------------------------------------------------
// Comparison functions

/// SQL ordering of two values: NaN equals NaN and sorts above every number, and `-0.0` equals
/// `0.0`. Integers and decimals compare exactly with each other and with floats, except that
/// a decimal compares with a float as the nearest double. A date is midnight of its day when
/// compared with a timestamp. `None` for pairs that are not modeled.
fn compare(a: &ScalarValue, b: &ScalarValue) -> Option<Ordering> {
    use ScalarValue as V;
    Some(match (a, b) {
        (V::Boolean(x), V::Boolean(y)) => x.cmp(y),
        (V::Utf8(x), V::Utf8(y)) => x.as_bytes().cmp(y.as_bytes()),
        (V::Binary(x), V::Binary(y)) => x.cmp(y),
        _ if temporal_micros(a).is_some() => temporal_micros(a)?.cmp(&temporal_micros(b)?),
        _ => match (float(a), float(b)) {
            (Some(x), Some(y)) => float_order(x, y),
            (None, Some(y)) => exact_float_order(a, y)?,
            (Some(x), None) => exact_float_order(b, x)?.reverse(),
            (None, None) => exact_order(exact(a)?, exact(b)?),
        },
    })
}

/// Widens a float to `f64`, which is exact for `f32`.
fn float(value: &ScalarValue) -> Option<f64> {
    match value {
        ScalarValue::Float32(x) => Some(f64::from(*x)),
        ScalarValue::Float64(x) => Some(*x),
        _ => None,
    }
}

/// An integer or decimal as `(coefficient, scale)`.
fn exact(value: &ScalarValue) -> Option<(i128, i8)> {
    match value {
        ScalarValue::Decimal128(c, _, s) if (0..=38).contains(s) => Some((*c, *s)),
        other => Some((integer(other)?, 0)),
    }
}

/// Compares `c1 / 10^s1` with `c2 / 10^s2` by their floors and then by their fractions scaled
/// to 38 digits, which avoids overflowing a common scale.
fn exact_order((c1, s1): (i128, i8), (c2, s2): (i128, i8)) -> Ordering {
    let split = |c: i128, s: i8| {
        let unit = 10i128.pow(s as u32);
        (
            c.div_euclid(unit),
            c.rem_euclid(unit) * 10i128.pow(38 - s as u32),
        )
    };
    split(c1, s1).cmp(&split(c2, s2))
}

/// Orders an integer exactly against a float, and a decimal of any scale, including a scale-0
/// coefficient beyond the integer range, as its nearest double.
fn exact_float_order(value: &ScalarValue, y: f64) -> Option<Ordering> {
    if let ScalarValue::Decimal128(c, _, s) = value {
        // Rust's float parser rounds decimal text to the nearest double.
        let x: f64 = format!("{c}e-{s}").parse().expect("decimal text");
        return Some(float_order(x, y));
    }
    let c = integer(value)?;
    // Every integer operand lies strictly inside +-2^64, where `floor` is exact.
    let limit = 2f64.powi(64);
    if y.is_nan() || y >= limit {
        return Some(Ordering::Less);
    }
    if y <= -limit {
        return Some(Ordering::Greater);
    }
    let floor = y.floor();
    Some(match c.cmp(&(floor as i128)) {
        Ordering::Equal if y > floor => Ordering::Less,
        order => order,
    })
}

fn float_order(x: f64, y: f64) -> Ordering {
    match (x.is_nan(), y.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ if x < y => Ordering::Less,
        _ if x > y => Ordering::Greater,
        _ => Ordering::Equal,
    }
}

fn null_if(values: &[ScalarValue], target: &DataType) -> Reference {
    let [a, b] = values else {
        return Ok(None);
    };
    let target = if *target == DataType::Null {
        a.data_type()
    } else {
        target.clone()
    };
    if a.is_null() {
        return null(&target);
    }
    if a.data_type() != target {
        return Ok(None);
    }
    if b.is_null() {
        return Ok(Some(a.clone()));
    }
    Ok(compare(a, b).map(|order| {
        if order.is_eq() {
            ScalarValue::Null(target)
        } else {
            a.clone()
        }
    }))
}

/// GREATEST and LEAST skip NULLs. Among equal extremes, GREATEST keeps the last argument and
/// LEAST the first, which is observable for `-0.0` and `0.0`.
fn extreme(greatest: bool, values: &[ScalarValue], target: &DataType) -> Reference {
    let mut best: Option<&ScalarValue> = None;
    for value in values.iter().filter(|v| !v.is_null()) {
        best = Some(match best {
            None => value,
            Some(current) => {
                let Some(order) = compare(value, current) else {
                    return Ok(None);
                };
                if (greatest && order.is_ge()) || (!greatest && order.is_lt()) {
                    value
                } else {
                    current
                }
            }
        });
    }
    Ok(Some(
        best.cloned()
            .unwrap_or_else(|| ScalarValue::Null(target.clone())),
    ))
}

// ---------------------------------------------------------------------------------------------
// String functions

fn string_overflow() -> Reference {
    Err(TestUtilError::overflow("String result exceeds 16 MiB").into())
}

fn bounded(text: String) -> Reference {
    if text.len() as u128 > MAX_STRING_BYTES {
        return string_overflow();
    }
    Ok(Some(ScalarValue::Utf8(text)))
}

/// Returns the text arguments, with `None` for NULL, or `None` if any argument is not text.
fn texts(values: &[ScalarValue]) -> Option<Vec<Option<&str>>> {
    values
        .iter()
        .map(|value| match value {
            ScalarValue::Utf8(text) => Some(Some(text.as_str())),
            ScalarValue::Null(_) => Some(None),
            _ => None,
        })
        .collect()
}

fn concat(func: ScalarFunc, values: &[ScalarValue], target: &DataType) -> Reference {
    if func == ScalarFunc::Concat {
        // CONCAT accepts any type, formats each value as text and skips NULLs.
        let mut out = String::new();
        for value in values.iter().filter(|value| !value.is_null()) {
            let Some(text) = display(value) else {
                return Ok(None);
            };
            out.push_str(&text);
        }
        return bounded(out);
    }
    let Some(parts) = texts(values) else {
        return Ok(None);
    };
    match (func, parts.as_slice()) {
        // `||` propagates NULLs.
        (ScalarFunc::ConcatStrict, [Some(a), Some(b)]) => bounded(format!("{a}{b}")),
        (ScalarFunc::ConcatStrict, [_, _]) => null(target),
        // CONCAT_WS returns NULL only for a NULL separator and skips NULL values.
        (ScalarFunc::ConcatWs, [None, ..]) => null(&DataType::Utf8),
        (ScalarFunc::ConcatWs, [Some(separator), rest @ ..]) => {
            let kept: Vec<&str> = rest.iter().flatten().copied().collect();
            bounded(kept.join(separator))
        }
        _ => Ok(None),
    }
}

/// Text form of a value: shortest round-trip digits for floats, every scale digit for
/// decimals, `\x` and lowercase hex for bytes, and ISO dates and timestamps with trailing
/// fractional zeros removed. Variants are not modeled, nor are dates and timestamps outside
/// years 0000-9999, whose extended-year notation is not part of the reference.
fn display(value: &ScalarValue) -> Option<String> {
    use std::fmt::Write;
    Some(match value {
        ScalarValue::Utf8(text) => text.clone(),
        ScalarValue::Boolean(b) => b.to_string(),
        ScalarValue::Float32(x) => x.to_string(),
        ScalarValue::Float64(x) => x.to_string(),
        ScalarValue::Decimal128(c, _, s) if (0..=38).contains(s) => {
            let unit = 10u128.pow(*s as u32);
            let (whole, fraction) = (c.unsigned_abs() / unit, c.unsigned_abs() % unit);
            let sign = if *c < 0 { "-" } else { "" };
            if *s == 0 {
                format!("{sign}{whole}")
            } else {
                format!("{sign}{whole}.{fraction:0width$}", width = *s as usize)
            }
        }
        ScalarValue::Date32(days) => date_text(i64::from(*days))?,
        ScalarValue::TimestampMicros(micros) => {
            let (days, time) = split_micros(i128::from(*micros));
            let seconds = time / 1_000_000;
            let mut out = format!(
                "{} {:02}:{:02}:{:02}",
                date_text(days)?,
                seconds / 3600,
                seconds / 60 % 60,
                seconds % 60
            );
            let fraction = format!("{:06}", time % 1_000_000);
            let fraction = fraction.trim_end_matches('0');
            if !fraction.is_empty() {
                out.push('.');
                out.push_str(fraction);
            }
            out
        }
        ScalarValue::Binary(bytes) => {
            let mut out = String::from("\\x");
            for byte in bytes {
                write!(out, "{byte:02x}").expect("write to String");
            }
            out
        }
        other => integer(other)?.to_string(),
    })
}

fn date_text(days: i64) -> Option<String> {
    let (year, month, day) = civil(days);
    (0..=9999)
        .contains(&year)
        .then(|| format!("{year:04}-{month:02}-{day:02}"))
}

fn text(func: ScalarFunc, values: &[ScalarValue], target: &DataType) -> Reference {
    use ScalarFunc::*;
    use ScalarValue::Int64;
    use ScalarValue::Utf8;
    if values.iter().any(ScalarValue::is_null) {
        return null(target);
    }
    let result = match (func, values) {
        (Trim | Ltrim | Rtrim, [Utf8(s)]) => trim(s, None, func),
        (Trim | Ltrim | Rtrim, [Utf8(s), Utf8(set)]) => trim(s, Some(set), func),
        (Substring, [Utf8(s), Int64(start)]) => substring(s, *start, None),
        (Substring, [Utf8(s), Int64(start), Int64(len)]) => substring(s, *start, Some(*len)),
        (Left | Right, [Utf8(s), Int64(n)]) => edge(s, *n, func == Left),
        (Reverse, [Utf8(s)]) => s.chars().rev().collect(),
        (Strpos, [Utf8(s), Utf8(needle)]) => return Ok(Some(Int64(strpos(s, needle)))),
        (SplitPart, [Utf8(s), Utf8(delimiter), Int64(index)]) => {
            split_part(s, delimiter, *index).to_owned()
        }
        (Replace, [Utf8(s), Utf8(from), Utf8(to)]) => return bounded(replace(s, from, to)),
        (Repeat, [Utf8(s), Int64(n)]) => {
            let count = (*n).max(0) as u128;
            if s.len() as u128 * count > MAX_STRING_BYTES {
                return string_overflow();
            }
            s.repeat(count as usize)
        }
        (Lpad | Rpad, [Utf8(s), Int64(n)]) => return pad(s, *n, " ", func == Lpad),
        (Lpad | Rpad, [Utf8(s), Int64(n), Utf8(fill)]) => return pad(s, *n, fill, func == Lpad),
        _ => return Ok(None),
    };
    Ok(Some(Utf8(result)))
}

/// Trims any character of `set`, or by default every Unicode whitespace character (such as
/// U+3000), since text in any script may be padded with its own spaces.
fn trim(s: &str, set: Option<&str>, func: ScalarFunc) -> String {
    let strip = |ch: char| set.map_or(ch.is_whitespace(), |set| set.chars().any(|c| c == ch));
    let chars: Vec<char> = s.chars().collect();
    let (mut lo, mut hi) = (0, chars.len());
    if func != ScalarFunc::Rtrim {
        while lo < hi && strip(chars[lo]) {
            lo += 1;
        }
    }
    if func != ScalarFunc::Ltrim {
        while hi > lo && strip(chars[hi - 1]) {
            hi -= 1;
        }
    }
    chars[lo..hi].iter().collect()
}

/// Positions count characters from 1; a negative start counts back from the end. A negative
/// length selects the characters before the start, as the SQL reference documents for
/// SUBSTRING, and the range is clipped to the string.
fn substring(s: &str, start: i64, len: Option<i64>) -> String {
    let chars: Vec<char> = s.chars().collect();
    let n = chars.len() as i128;
    let first = if start < 0 {
        n + i128::from(start)
    } else {
        i128::from(start) - 1
    };
    let (lo, hi) = match len {
        None => (first, n),
        Some(len) => {
            let end = first + i128::from(len);
            (first.min(end), first.max(end))
        }
    };
    let clip = |i: i128| i.clamp(0, n) as usize;
    chars[clip(lo)..clip(hi)].iter().collect()
}

/// LEFT keeps the first `n` characters and RIGHT the last `n`; a negative `n` drops `|n|`
/// characters from the opposite end.
fn edge(s: &str, n: i64, left: bool) -> String {
    let chars: Vec<char> = s.chars().collect();
    let len = chars.len() as i128;
    let n = i128::from(n);
    let keep = if n >= 0 { n.min(len) } else { (len + n).max(0) };
    let keep = keep as usize;
    let kept = if left {
        &chars[..keep]
    } else {
        &chars[chars.len() - keep..]
    };
    kept.iter().collect()
}

/// 1-based character position of the first match, 1 for an empty needle, 0 if absent.
fn strpos(s: &str, needle: &str) -> i64 {
    let starts = s.char_indices().map(|(at, _)| at).chain([s.len()]);
    for (position, at) in starts.enumerate() {
        if s[at..].starts_with(needle) {
            return position as i64 + 1;
        }
    }
    0
}

/// Non-overlapping, left-to-right replacement. An empty pattern leaves the text unchanged.
fn replace(s: &str, from: &str, to: &str) -> String {
    if from.is_empty() {
        return s.to_owned();
    }
    let mut out = String::new();
    let mut rest = s;
    while let Some(ch) = rest.chars().next() {
        if rest.starts_with(from) {
            out.push_str(to);
            rest = &rest[from.len()..];
        } else {
            out.push(ch);
            rest = &rest[ch.len_utf8()..];
        }
    }
    out
}

/// Field `index` counted from 1, or from the end when negative; 0 and missing fields are empty.
/// An empty delimiter leaves the whole text as the only field.
fn split_part<'a>(s: &'a str, delimiter: &str, index: i64) -> &'a str {
    let fields: Vec<&str> = if delimiter.is_empty() {
        vec![s]
    } else {
        s.split(delimiter).collect()
    };
    let n = fields.len() as i128;
    let at = match i128::from(index) {
        0 => return "",
        i if i > 0 => i - 1,
        i => n + i,
    };
    if (0..n).contains(&at) {
        fields[at as usize]
    } else {
        ""
    }
}

/// Pads to `n` characters by cycling `fill`, or truncates to the first `n` characters. An
/// empty fill leaves a shorter string unchanged.
fn pad(s: &str, n: i64, fill: &str, left: bool) -> Reference {
    let chars: Vec<char> = s.chars().collect();
    let width = n.max(0) as u128;
    if width <= chars.len() as u128 {
        return bounded(chars[..width as usize].iter().collect());
    }
    let fill_chars: Vec<char> = fill.chars().collect();
    if fill_chars.is_empty() {
        return bounded(s.to_owned());
    }
    let missing = width - chars.len() as u128;
    let cycles = missing / fill_chars.len() as u128;
    let partial: String = fill_chars[..(missing % fill_chars.len() as u128) as usize]
        .iter()
        .collect();
    let bytes = cycles * fill.len() as u128 + partial.len() as u128 + s.len() as u128;
    if bytes > MAX_STRING_BYTES {
        return string_overflow();
    }
    let padding = fill.repeat(cycles as usize) + &partial;
    bounded(if left {
        padding + s
    } else {
        s.to_owned() + &padding
    })
}

// ---------------------------------------------------------------------------------------------
// Calendar and temporal functions

fn is_leap(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

fn year_days(year: i64) -> i64 {
    if is_leap(year) {
        366
    } else {
        365
    }
}

fn month_days(year: i64, month: u32) -> i64 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Converts days since 1970-01-01 to `(year, month, day)` by skipping whole 400-year cycles
/// and then walking years and months.
fn civil(days: i64) -> (i64, u32, u32) {
    let mut year = 1970 + 400 * days.div_euclid(DAYS_PER_400_YEARS);
    let mut rest = days.rem_euclid(DAYS_PER_400_YEARS);
    while rest >= year_days(year) {
        rest -= year_days(year);
        year += 1;
    }
    let mut month = 1;
    while rest >= month_days(year, month) {
        rest -= month_days(year, month);
        month += 1;
    }
    (year, month, rest as u32 + 1)
}

/// Inverse of [`civil`] for a valid date.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let cycles = (year - 1970).div_euclid(400);
    let mut days = cycles * DAYS_PER_400_YEARS;
    for y in 1970 + 400 * cycles..year {
        days += year_days(y);
    }
    for m in 1..month {
        days += month_days(year, m);
    }
    days + i64::from(day) - 1
}

/// ISO weekday, Monday = 1 through Sunday = 7; 1970-01-01 was a Thursday.
fn iso_weekday(days: i64) -> i64 {
    (days + 3).rem_euclid(7) + 1
}

/// ISO-8601 week number: the week belongs to the year that contains its Thursday.
fn iso_week(days: i64) -> i64 {
    let thursday = days - iso_weekday(days) + 4;
    let (year, ..) = civil(thursday);
    (thursday - days_from_civil(year, 1, 1)) / 7 + 1
}

#[derive(Clone, Copy, PartialEq)]
enum Unit {
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl Unit {
    /// Case-insensitive unit name with surrounding whitespace and one optional plural `s`.
    fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        let text = text.strip_suffix(['s', 'S']).unwrap_or(text);
        Some(match text.to_ascii_lowercase().as_str() {
            "microsecond" => Self::Microsecond,
            "millisecond" => Self::Millisecond,
            "second" => Self::Second,
            "minute" => Self::Minute,
            "hour" => Self::Hour,
            "day" => Self::Day,
            "week" => Self::Week,
            "month" => Self::Month,
            "quarter" => Self::Quarter,
            "year" => Self::Year,
            _ => return None,
        })
    }

    /// Width in microseconds for units that do not depend on the calendar.
    fn micros(self) -> Option<i128> {
        Some(match self {
            Self::Microsecond => 1,
            Self::Millisecond => 1_000,
            Self::Second => 1_000_000,
            Self::Minute => 60_000_000,
            Self::Hour => 3_600_000_000,
            Self::Day => MICROS_PER_DAY,
            Self::Week => 7 * MICROS_PER_DAY,
            Self::Month | Self::Quarter | Self::Year => return None,
        })
    }

    fn months(self) -> i128 {
        match self {
            Self::Quarter => 3,
            Self::Year => 12,
            _ => 1,
        }
    }
}

fn date_overflow() -> exn::Exn<TestUtilError> {
    TestUtilError::overflow("Date or timestamp overflow").into()
}

fn temporal_micros(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Date32(days) => Some(i128::from(*days) * MICROS_PER_DAY),
        ScalarValue::TimestampMicros(micros) => Some(i128::from(*micros)),
        _ => None,
    }
}

fn split_micros(micros: i128) -> (i64, i128) {
    // Timestamps and dates both span far fewer than 2^63 days.
    (
        micros.div_euclid(MICROS_PER_DAY) as i64,
        micros.rem_euclid(MICROS_PER_DAY),
    )
}

/// Months since year 0 for the month containing `micros`.
fn month_number(micros: i128) -> i128 {
    let (year, month, _) = civil(split_micros(micros).0);
    i128::from(year) * 12 + i128::from(month) - 1
}

/// Day number of `day` (clamped to the month's length) in month number `months`; the year and
/// the day number must fit the engine's 32-bit date range.
fn month_day(months: i128, day: u32) -> exn::Result<i64, TestUtilError> {
    let year = i64::try_from(months.div_euclid(12))
        .ok()
        .filter(|y| i32::try_from(*y).is_ok())
        .ok_or_else(date_overflow)?;
    let month = months.rem_euclid(12) as u32 + 1;
    let day = i64::from(day).min(month_days(year, month)) as u32;
    let days = days_from_civil(year, month, day);
    i32::try_from(days).map_err(|_| date_overflow())?;
    Ok(days)
}

fn temporal_output(micros: i128, target: &DataType) -> Reference {
    let result = match target {
        DataType::Date32 => i32::try_from(micros.div_euclid(MICROS_PER_DAY))
            .map(ScalarValue::Date32)
            .map_err(|_| date_overflow())?,
        DataType::TimestampMicros => i64::try_from(micros)
            .map(ScalarValue::TimestampMicros)
            .map_err(|_| date_overflow())?,
        _ => return Ok(None),
    };
    Ok(Some(result))
}

/// An unrecognized unit or field name is invalid SQL, not a NULL result.
fn unknown_unit(unit: &str) -> TestUtilError {
    TestUtilError::invalid_sql(format!("Unsupported temporal unit '{unit}'"))
}

fn temporal(func: ScalarFunc, values: &[ScalarValue], target: &DataType) -> Reference {
    use ScalarFunc::*;
    use ScalarValue::Date32;
    use ScalarValue::Int64;
    use ScalarValue::Utf8;
    if values.iter().any(ScalarValue::is_null) {
        return null(target);
    }
    match (func, values) {
        (ExtractYear | ExtractMonth | ExtractDay, [Date32(days)]) => {
            let (year, month, day) = civil(i64::from(*days));
            Ok(Some(ScalarValue::Int32(match func {
                ExtractYear => year as i32,
                ExtractMonth => month as i32,
                _ => day as i32,
            })))
        }
        (DatePart, [Utf8(part), value]) => {
            let Some(micros) = temporal_micros(value) else {
                return Ok(None);
            };
            let part = Part::parse(part).ok_or_else(|| unknown_unit(part))?;
            Ok(Some(Int64(part.extract(micros))))
        }
        (DateTrunc, [Utf8(unit), value]) => {
            let Some(micros) = temporal_micros(value) else {
                return Ok(None);
            };
            let unit = Unit::parse(unit).ok_or_else(|| unknown_unit(unit))?;
            let start = if unit == Unit::Week {
                let (days, _) = split_micros(micros);
                i128::from(days - iso_weekday(days) + 1) * MICROS_PER_DAY
            } else if let Some(width) = unit.micros() {
                micros.div_euclid(width) * width
            } else {
                let months = month_number(micros).div_euclid(unit.months()) * unit.months();
                i128::from(month_day(months, 1)?) * MICROS_PER_DAY
            };
            temporal_output(start, target)
        }
        (DateAdd, [Utf8(unit), Int64(count), value]) => {
            let Some(micros) = temporal_micros(value) else {
                return Ok(None);
            };
            let unit = Unit::parse(unit).ok_or_else(|| unknown_unit(unit))?;
            let shifted = if let Some(width) = unit.micros() {
                micros + width * i128::from(*count)
            } else {
                let (days, time) = split_micros(micros);
                let months = month_number(micros) + unit.months() * i128::from(*count);
                i128::from(month_day(months, civil(days).2)?) * MICROS_PER_DAY + time
            };
            temporal_output(shifted, target)
        }
        (DateDiff, [Utf8(unit), start, end]) => {
            let (Some(start), Some(end)) = (temporal_micros(start), temporal_micros(end)) else {
                return Ok(None);
            };
            let unit = Unit::parse(unit).ok_or_else(|| unknown_unit(unit))?;
            // Count the unit boundaries crossed. Weeks start on Monday, and day -3
            // (1969-12-29) is a Monday, so `monday + 3` is a multiple of seven.
            let index = |micros: i128| match unit {
                Unit::Week => {
                    let (days, _) = split_micros(micros);
                    let monday = days - iso_weekday(days) + 1;
                    i128::from(monday + 3) / 7
                }
                _ => match unit.micros() {
                    Some(width) => micros.div_euclid(width),
                    None => month_number(micros).div_euclid(unit.months()),
                },
            };
            let delta = i64::try_from(index(end) - index(start)).map_err(|_| date_overflow())?;
            Ok(Some(Int64(delta)))
        }
        _ => Ok(None),
    }
}

/// A DATE_PART field.
#[derive(Clone, Copy)]
enum Part {
    IsoWeekday,
    /// Sunday = 0 through Saturday = 6.
    Weekday,
    DayOfYear,
    Unit(Unit),
}

impl Part {
    fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        Some(match text.to_ascii_lowercase().as_str() {
            "isodow" => Self::IsoWeekday,
            "dow" | "dayofweek" => Self::Weekday,
            "doy" | "dayofyear" => Self::DayOfYear,
            _ => Self::Unit(Unit::parse(text)?),
        })
    }

    fn extract(self, micros: i128) -> i64 {
        let (days, time) = split_micros(micros);
        let (year, month, day) = civil(days);
        match self {
            Self::IsoWeekday => iso_weekday(days),
            Self::Weekday => iso_weekday(days) % 7,
            Self::DayOfYear => days - days_from_civil(year, 1, 1) + 1,
            Self::Unit(Unit::Year) => year,
            Self::Unit(Unit::Quarter) => i64::from((month - 1) / 3 + 1),
            Self::Unit(Unit::Month) => i64::from(month),
            Self::Unit(Unit::Week) => iso_week(days),
            Self::Unit(Unit::Day) => i64::from(day),
            Self::Unit(Unit::Hour) => (time / 3_600_000_000) as i64,
            Self::Unit(Unit::Minute) => (time / 60_000_000 % 60) as i64,
            Self::Unit(Unit::Second) => (time / 1_000_000 % 60) as i64,
            // Milliseconds and microseconds include the whole seconds of the minute.
            Self::Unit(Unit::Millisecond) => (time / 1_000 % 60_000) as i64,
            Self::Unit(Unit::Microsecond) => (time % 60_000_000) as i64,
        }
    }
}
