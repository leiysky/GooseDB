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

//! Fixed-point SQL arithmetic. A coefficient is signed and its scale is nonnegative.
use std::cmp::Ordering;

use crate::BinaryOp;
use crate::DataType;
use crate::IrError;
use crate::ScalarValue;

pub fn decimal_type(precision: i32, scale: i32) -> Result<DataType, IrError> {
    if !(1..=38).contains(&precision) || !(0..=precision).contains(&scale) {
        return Err(IrError::invalid_decimal(format!(
            "Invalid DECIMAL({precision},{scale})"
        )));
    }
    Ok(DataType::Decimal(precision as u8, scale as i8))
}

/// Largest supported decimal precision and scale.
const MAX_PRECISION: u8 = 38;

/// Exclusive coefficient magnitude bound for a 38-digit decimal.
const MAX_COEFFICIENT_EXCLUSIVE: u128 = 10u128.pow(MAX_PRECISION as u32);

/// Validates a self-describing decimal whose precision is not recorded, such as a
/// `Variant` decimal: the scale lies in `0..=38` and the coefficient has at most 38 digits.
pub fn check_unbounded(value: i128, scale: i8) -> Result<(), IrError> {
    if !(0..=MAX_PRECISION as i8).contains(&scale) {
        return Err(IrError::invalid_decimal(format!(
            "Decimal scale {scale} is outside 0..={MAX_PRECISION}"
        )));
    }
    if value.unsigned_abs() >= MAX_COEFFICIENT_EXCLUSIVE {
        return Err(IrError::overflow(format!(
            "Decimal coefficient exceeds {MAX_PRECISION} digits"
        )));
    }
    Ok(())
}

pub fn checked(value: i128, p: u8, s: i8) -> Result<ScalarValue, IrError> {
    checked_coefficient(value, p, s).map(|v| ScalarValue::Decimal128(v, p, s))
}

pub fn checked_coefficient(value: i128, p: u8, s: i8) -> Result<i128, IrError> {
    decimal_type(p.into(), s.into())?;
    if value.unsigned_abs() >= 10u128.pow(u32::from(p)) {
        return Err(IrError::overflow(format!("DECIMAL({p},{s}) overflow")));
    }
    Ok(value)
}

pub fn rescale(value: i128, from: i8, to: i8) -> Result<i128, IrError> {
    if from <= to {
        return value
            .checked_mul(10i128.pow((to - from) as u32))
            .ok_or_else(|| IrError::overflow("DECIMAL overflow"));
    }
    let divisor = 10i128.pow((from - to) as u32);
    let rounded = (value % divisor).unsigned_abs() >= divisor as u128 / 2;
    Ok(value / divisor + if rounded { value.signum() } else { 0 })
}

pub fn normalize(mut value: i128, mut scale: i8) -> (i128, i8) {
    while scale > 0 && value % 10 == 0 {
        value /= 10;
        scale -= 1;
    }
    (value, scale)
}

pub fn compare(a: i128, sa: i8, b: i128, sb: i8) -> Ordering {
    if sa == sb {
        return a.cmp(&b);
    }
    if sa < sb {
        return compare(b, sb, a, sa).reverse();
    }
    let divisor = 10i128.pow((sa - sb) as u32);
    (a / divisor).cmp(&b).then_with(|| (a % divisor).cmp(&0))
}

pub fn format(value: i128, scale: i8) -> String {
    let mut out = String::with_capacity(42);
    write_decimal(value, scale, &mut out).expect("write to String");
    out
}

pub fn write_decimal(
    value: i128,
    scale: i8,
    out: &mut (impl std::fmt::Write + ?Sized),
) -> std::fmt::Result {
    if scale == 0 {
        return write!(out, "{value}");
    }
    let base = 10u128.pow(scale as u32);
    let mag = value.unsigned_abs();
    write!(
        out,
        "{}{}.{:0width$}",
        if value < 0 { "-" } else { "" },
        mag / base,
        mag % base,
        width = scale as usize
    )
}

pub fn parse(text: &str, p: u8, s: i8) -> Result<ScalarValue, IrError> {
    parse_coefficient(text, p, s).map(|v| ScalarValue::Decimal128(v, p, s))
}

pub fn parse_coefficient(text: &str, p: u8, s: i8) -> Result<i128, IrError> {
    decimal_type(p.into(), s.into())?;
    let text = text.trim();
    let negative = text.starts_with('-');
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (mantissa, exp) = match unsigned.split_once(['e', 'E']) {
        Some((m, e)) => (
            m,
            parse_exponent(e).ok_or_else(|| {
                IrError::invalid_decimal(format!("Invalid decimal exponent in '{text}'"))
            })?,
        ),
        None => (unsigned, 0),
    };
    let (whole, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if (whole.is_empty() && frac.is_empty())
        || !whole
            .bytes()
            .chain(frac.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return Err(IrError::invalid_decimal(format!(
            "Invalid decimal '{text}'"
        )));
    }
    let digits = whole.bytes().chain(frac.bytes());
    let Some(first) = digits.clone().position(|d| d != b'0') else {
        return checked_coefficient(0, p, s);
    };
    let keep = whole.len() as i64 + exp + i64::from(s) - first as i64;
    if keep < 0 {
        return checked_coefficient(0, p, s);
    }
    if keep > i64::from(p) {
        return Err(IrError::overflow(format!("DECIMAL({p},{s}) overflow")));
    }
    let mut significant = digits.skip(first);
    let mut value = 0i128;
    for _ in 0..keep {
        value = value * 10 + i128::from(significant.next().unwrap_or(b'0') - b'0');
    }
    if significant.next().is_some_and(|d| d >= b'5') {
        value += 1;
    }
    checked_coefficient(if negative { -value } else { value }, p, s)
}

/// Exponent magnitudes beyond this bound shift every digit of any input outside 38 digits,
/// so they saturate here and still yield an overflow error or a zero coefficient.
const MAX_EXPONENT_MAGNITUDE: i64 = 1 << 40;

/// Parses a signed decimal exponent of ASCII digits, saturating its magnitude.
fn parse_exponent(text: &str) -> Option<i64> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let magnitude = digits
        .parse::<i64>()
        .map_or(MAX_EXPONENT_MAGNITUDE, |n| n.min(MAX_EXPONENT_MAGNITUDE));
    Some(if text.starts_with('-') {
        -magnitude
    } else {
        magnitude
    })
}

pub fn parts(dt: &DataType) -> Option<(u8, i8)> {
    match dt {
        DataType::Decimal(p, s) => Some((*p, *s)),
        DataType::Int8 | DataType::UInt8 => Some((3, 0)),
        DataType::Int16 | DataType::UInt16 => Some((5, 0)),
        DataType::Int32 | DataType::UInt32 => Some((10, 0)),
        DataType::Int64 => Some((19, 0)),
        DataType::UInt64 => Some((20, 0)),
        _ => None,
    }
}

pub fn coefficient(v: &ScalarValue) -> Option<(i128, i8)> {
    match v {
        ScalarValue::Decimal128(c, _, s) => Some((*c, *s)),
        other => other.as_integer().map(|value| (value, 0)),
    }
}

pub fn arithmetic_type(a: &DataType, op: BinaryOp, b: &DataType) -> Option<DataType> {
    if op == BinaryOp::IntDiv {
        if [a, b]
            .iter()
            .any(|t| parts(t).is_none() && **t != DataType::Null)
        {
            return None;
        }
        return if matches!(a, DataType::Decimal(..)) || matches!(b, DataType::Decimal(..)) {
            Some(DataType::Decimal(38, 0))
        } else {
            DataType::coerce(a, b)
        };
    }
    if op == BinaryOp::Div
        && [a, b]
            .iter()
            .all(|t| t.is_numeric() || **t == DataType::Null)
        && (a.is_integer()
            || b.is_integer()
            || matches!(a, DataType::Decimal(..))
            || matches!(b, DataType::Decimal(..)))
    {
        return Some(DataType::Float64);
    }
    if op.is_bitwise() {
        return DataType::coerce(a, b).filter(|dt| dt.is_integer() || *dt == DataType::Null);
    }
    if !matches!(a, DataType::Decimal(..)) && !matches!(b, DataType::Decimal(..)) {
        return DataType::coerce(a, b);
    }
    if [a, b]
        .iter()
        .any(|dt| !dt.is_numeric() && **dt != DataType::Null)
    {
        return None;
    }
    if a.is_float() || b.is_float() {
        return Some(DataType::Float64);
    }
    let (p, s) = parts(if *a == DataType::Null { b } else { a })?;
    let (q, t) = parts(if *b == DataType::Null { a } else { b })?;
    let scale = s.max(t);
    Some(match op {
        BinaryOp::Mul => DataType::Decimal((p + q + 1).min(38), (s + t).min(38)),
        BinaryOp::Mod => DataType::Decimal(
            ((p - s as u8).min(q - t as u8) + scale as u8).clamp(1, 38),
            scale,
        ),
        _ => DataType::Decimal(
            ((p - s as u8).max(q - t as u8) + scale as u8 + 1).min(38),
            scale,
        ),
    })
}

pub fn arithmetic(a: &ScalarValue, op: BinaryOp, b: &ScalarValue) -> Result<ScalarValue, IrError> {
    let dt = arithmetic_type(&a.data_type(), op, &b.data_type())
        .ok_or_else(|| IrError::type_mismatch("Incompatible decimal operands"))?;
    if a.is_null() || b.is_null() {
        return Ok(ScalarValue::Null(dt));
    }
    if dt == DataType::Float64 {
        let (ScalarValue::Float64(x), ScalarValue::Float64(y)) = (a.cast_to(&dt)?, b.cast_to(&dt)?)
        else {
            unreachable!()
        };
        if op == BinaryOp::Div
            && coefficient(a).is_some()
            && coefficient(b).is_some_and(|(c, _)| c == 0)
        {
            return Err(IrError::division_by_zero("Division by zero"));
        }
        return Ok(ScalarValue::Float64(match op {
            BinaryOp::Add => x + y,
            BinaryOp::Sub => x - y,
            BinaryOp::Mul => x * y,
            BinaryOp::Div => x / y,
            BinaryOp::Mod => x % y,
            _ => return Err(IrError::type_mismatch("Expected arithmetic")),
        }));
    }
    let DataType::Decimal(p, s) = dt else {
        return Err(IrError::type_mismatch("Expected decimal result"));
    };
    let x = coefficient(a).ok_or_else(|| IrError::type_mismatch("Expected fixed-point operand"))?;
    let y = coefficient(b).ok_or_else(|| IrError::type_mismatch("Expected fixed-point operand"))?;
    Ok(ScalarValue::Decimal128(
        fixed_arithmetic(x, op, y, p, s)?,
        p,
        s,
    ))
}

/// Apply a bound arithmetic operation to scaled coefficients, checking the declared result
/// precision.
pub fn fixed_arithmetic(
    (x, sx): (i128, i8),
    op: BinaryOp,
    (y, sy): (i128, i8),
    p: u8,
    s: i8,
) -> Result<i128, IrError> {
    let value = match op {
        BinaryOp::IntDiv if s == 0 => Some(integer_quotient(x, y, i16::from(sy) - i16::from(sx))?),
        BinaryOp::Mul => x
            .checked_mul(y)
            .map(|v| rescale(v, sx + sy, s))
            .transpose()?,
        BinaryOp::Add | BinaryOp::Sub => rescale(x, sx, s)
            .ok()
            .zip(rescale(y, sy, s).ok())
            .and_then(|(x, y)| {
                if op == BinaryOp::Add {
                    x.checked_add(y)
                } else {
                    x.checked_sub(y)
                }
            }),
        BinaryOp::Mod => {
            if y == 0 {
                return Err(IrError::division_by_zero("Modulo by zero"));
            }
            if sx >= sy {
                Some(rescale(y, sy, s).map_or(x, |d| x % d))
            } else {
                let mut rem = x % y;
                for _ in sx..sy {
                    let (_, next) = next_quotient_digit(rem.unsigned_abs(), y.unsigned_abs());
                    rem = (next as i128) * rem.signum();
                }
                Some(rem)
            }
        }
        _ => return Err(IrError::type_mismatch("Expected decimal arithmetic")),
    };
    let v = match value {
        Some(v) => v,
        None => wide_arithmetic(x, sx, op, y, sy, s)?,
    };
    if v.unsigned_abs() >= 10u128.pow(p.into()) {
        return Err(IrError::overflow(format!("DECIMAL({p},{s}) overflow")));
    }
    Ok(v)
}

// Long multiplication/addition is needed only when the intermediate coefficient exceeds i128.
fn wide_arithmetic(x: i128, sx: i8, op: BinaryOp, y: i128, sy: i8, s: i8) -> Result<i128, IrError> {
    let digits = |v: i128| {
        v.unsigned_abs()
            .to_string()
            .bytes()
            .rev()
            .map(|b| i32::from(b - b'0'))
            .collect::<Vec<_>>()
    };
    let (a, b) = (digits(x), digits(y));
    let mut out = [0i32; 80];
    let negative;
    let mut discard = 0;
    if op == BinaryOp::Mul {
        negative = (x < 0) != (y < 0);
        for (i, d) in a.iter().enumerate() {
            for (j, e) in b.iter().enumerate() {
                out[i + j] += d * e;
            }
        }
        discard = (sx + sy - s) as usize;
    } else {
        let y = if op == BinaryOp::Sub { -y } else { y };
        negative = if (x < 0) == (y < 0) || compare(x.abs(), sx, y.abs(), sy).is_ge() {
            x < 0
        } else {
            y < 0
        };
        for (v, d, offset) in [(x, &a, s - sx), (y, &b, s - sy)] {
            let sign = if (v < 0) == negative { 1 } else { -1 };
            for (i, digit) in d.iter().enumerate() {
                out[i + offset as usize] += sign * digit;
            }
        }
    }
    for i in 0..out.len() - 1 {
        out[i + 1] += out[i].div_euclid(10);
        out[i] = out[i].rem_euclid(10);
    }
    let mut v = 0i128;
    for &digit in out[discard..].iter().rev() {
        v = v
            .checked_mul(10)
            .and_then(|n| n.checked_add(digit as i128))
            .ok_or_else(|| IrError::overflow("DECIMAL overflow"))?;
    }
    if discard > 0 && out[discard - 1] >= 5 {
        v = v
            .checked_add(1)
            .ok_or_else(|| IrError::overflow("DECIMAL overflow"))?;
    }
    Ok(if negative { -v } else { v })
}

/// Truncate the exact scaled quotient toward zero. Removing decimal digits
/// after integer division preserves the quotient when the left scale is larger.
fn integer_quotient(x: i128, y: i128, shift: i16) -> Result<i128, IrError> {
    if y == 0 {
        return Err(IrError::division_by_zero("Division by zero"));
    }
    let overflow = || IrError::overflow("DECIMAL division overflow");
    let (x_abs, y_abs) = (x.unsigned_abs(), y.unsigned_abs());
    let mut quotient = x_abs / y_abs;
    if shift < 0 {
        quotient /= 10u128
            .checked_pow(u32::from(shift.unsigned_abs()))
            .ok_or_else(overflow)?;
    } else {
        let mut rem = x_abs % y_abs;
        for _ in 0..shift {
            let (digit, next) = next_quotient_digit(rem, y_abs);
            quotient = quotient
                .checked_mul(10)
                .and_then(|q| q.checked_add(digit))
                .ok_or_else(overflow)?;
            rem = next;
        }
    }
    let magnitude = i128::try_from(quotient).map_err(|_| overflow())?;
    Ok(if (x < 0) != (y < 0) {
        -magnitude
    } else {
        magnitude
    })
}

/// Divide ten times a remainder by its divisor without overflowing at 38 digits.
fn next_quotient_digit(remainder: u128, divisor: u128) -> (u128, u128) {
    if let Some(scaled) = remainder.checked_mul(10) {
        return (scaled / divisor, scaled % divisor);
    }
    let mut digit = 0;
    let mut next = 0;
    for _ in 0..10 {
        if next >= divisor - remainder {
            next -= divisor - remainder;
            digit += 1;
        } else {
            next += remainder;
        }
    }
    (digit, next)
}

/// Decode a signed, big-endian two's-complement coefficient used in Parquet and Iceberg.
pub fn from_be_bytes(bytes: &[u8]) -> Result<i128, IrError> {
    let first = *bytes
        .first()
        .ok_or_else(|| IrError::invalid_decimal("Empty decimal encoding"))?;
    let mut bytes = bytes;
    while bytes.len() > 16
        && ((bytes[0] == 0 && bytes[1] < 128) || (bytes[0] == 255 && bytes[1] >= 128))
    {
        bytes = &bytes[1..];
    }
    if bytes.len() > 16 {
        return Err(IrError::overflow("Encoded decimal overflows i128"));
    }
    let mut buf = if first >= 128 { [255; 16] } else { [0; 16] };
    buf[16 - bytes.len()..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(buf))
}
pub fn minimal_be_bytes(v: i128) -> Vec<u8> {
    let b = v.to_be_bytes();
    let mut i = 0;
    while i < 15 && ((b[i] == 0 && b[i + 1] < 128) || (b[i] == 255 && b[i + 1] >= 128)) {
        i += 1;
    }
    b[i..].to_vec()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::collections::HashSet;

    use super::*;
    use crate::ErrorCode;

    #[test]
    fn equivalent_decimal_keys_and_wide_intermediates() {
        let a = parse("-1.20", 3, 2).unwrap();
        let b = parse("-1.2", 38, 1).unwrap();
        assert_eq!(a, b);
        assert_eq!(HashSet::from([a.clone(), b.clone()]).len(), 1);
        assert_eq!(BTreeSet::from([a, b]).len(), 1);
        let hi = checked(10i128.pow(38) - 1, 38, 38).unwrap();
        assert_eq!(
            arithmetic(&hi, BinaryOp::Mul, &hi).unwrap(),
            checked(10i128.pow(38) - 2, 38, 38).unwrap()
        );
        assert!(arithmetic(
            &checked(10i128.pow(38) - 1, 38, 0).unwrap(),
            BinaryOp::Add,
            &V_ONE
        )
        .is_err());
        assert_eq!(parse("-1.255", 4, 2).unwrap().to_string(), "-1.26");
        assert!(checked(1, 39, 2).is_err());
        assert_eq!(parse("1e-5", 12, 6).unwrap().to_string(), "0.000010");
        assert_eq!(parse("1.25E2", 5, 2).unwrap().to_string(), "125.00");
        assert!(V_ONE.cast_to(&DataType::Decimal(38, 100)).is_err());
        let zero = parse("0", 3, 2).unwrap();
        for numerator in [&hi, &zero] {
            assert!(matches!(
                arithmetic(numerator, BinaryOp::Div, &zero),
                Err(IrError::DivisionByZero(_))
            ));
        }
    }
    const V_ONE: ScalarValue = ScalarValue::Int64(1);

    #[test]
    fn exponents_beyond_32_bits_saturate_to_zero_or_overflow() {
        for zero in ["0e99999999999", "1e-99999999999999999999", "-5E-2147483649"] {
            assert_eq!(parse_coefficient(zero, 10, 4).unwrap(), 0, "{zero}");
        }
        for overflow in ["1e99999999999", "1e+99999999999999999999"] {
            assert!(
                matches!(
                    parse_coefficient(overflow, 38, 0),
                    Err(IrError::Overflow(_))
                ),
                "{overflow}"
            );
        }
        for invalid in ["1e", "1e+", "1e+-5", "1e5.5", "1e 5", "1e٣"] {
            assert!(
                matches!(
                    parse_coefficient(invalid, 10, 4),
                    Err(IrError::InvalidDecimal(_))
                ),
                "{invalid}"
            );
        }
        assert_eq!(parse_coefficient("-1.5e-3", 10, 4).unwrap(), -15);
    }

    fn max_coefficient(precision: u32) -> i128 {
        10i128.pow(precision) - 1
    }

    #[test]
    fn decimal_type_accepts_only_supported_precision_and_scale() {
        for (p, s) in [(1, 0), (1, 1), (10, 10), (38, 0), (38, 38)] {
            assert_eq!(
                decimal_type(p, s),
                Ok(DataType::Decimal(p as u8, s as i8)),
                "DECIMAL({p},{s})"
            );
        }
        for (p, s) in [
            (0, 0),
            (-1, 0),
            (39, 0),
            (i32::MAX, 0),
            (1, 2),
            (38, 39),
            (5, -1),
            (5, i32::MIN),
        ] {
            let err = decimal_type(p, s).unwrap_err();
            assert!(
                matches!(err, IrError::InvalidDecimal(_)),
                "DECIMAL({p},{s})"
            );
            assert_eq!(err.code(), ErrorCode::InvalidSql);
        }
    }

    #[test]
    fn parse_rounds_half_away_from_zero_at_precision_and_scale_bounds() {
        let cases: [(&str, u8, i8, i128); 24] = [
            ("0", 1, 0, 0),
            ("9", 1, 0, 9),
            ("-9", 1, 0, -9),
            ("+7", 1, 0, 7),
            ("0.5", 1, 0, 1),
            ("-0.5", 1, 0, -1),
            ("0.49", 1, 0, 0),
            ("1.5", 1, 0, 2),
            ("0.05", 1, 0, 0),
            (".5", 1, 1, 5),
            ("5.", 1, 0, 5),
            ("-0.95", 2, 1, -10),
            ("  \t12.345\n ", 5, 2, 1_235),
            ("-12.344", 5, 2, -1_234),
            ("1.2349", 5, 2, 123),
            ("-0", 1, 0, 0),
            ("-0.000", 5, 2, 0),
            ("1E2", 3, 0, 100),
            ("1e-1", 1, 1, 1),
            ("25e-2", 2, 1, 3),
            ("1e-2147483648", 38, 38, 0),
            ("00000000000000000000000000000000000000000001", 1, 0, 1),
            ("0.000000000000000000000000000000000000001", 38, 38, 0),
            ("0.000000000000000000000000000000000000005", 38, 38, 1),
        ];
        for (text, p, s, expected) in cases {
            assert_eq!(
                parse_coefficient(text, p, s).unwrap(),
                expected,
                "{text:?} as DECIMAL({p},{s})"
            );
            assert_eq!(
                parse(text, p, s).unwrap(),
                ScalarValue::Decimal128(expected, p, s)
            );
        }
        let nines = "9".repeat(38);
        let max = max_coefficient(38);
        assert_eq!(parse_coefficient(&nines, 38, 0).unwrap(), max);
        assert_eq!(
            parse_coefficient(&format!("-{nines}"), 38, 0).unwrap(),
            -max
        );
        assert_eq!(
            parse_coefficient(&format!("0.{nines}"), 38, 38).unwrap(),
            max
        );
        // A negative zero keeps no sign in the coefficient or the text.
        assert_eq!(parse("-0.00", 3, 2).unwrap().to_string(), "0.00");
    }

    #[test]
    fn parse_rejects_overflow_and_malformed_text_with_distinct_errors() {
        let nines = "9".repeat(39);
        let overflow: [(&str, u8, i8); 11] = [
            ("10", 1, 0),
            ("-10", 1, 0),
            ("9.5", 1, 0),
            ("-9.5", 1, 0),
            ("1", 1, 1),
            ("0.95", 1, 1),
            ("1", 3, 3),
            ("0.9995", 3, 3),
            (&nines, 38, 0),
            ("1e38", 38, 0),
            ("1e2147483647", 38, 0),
        ];
        for (text, p, s) in overflow {
            let err = parse_coefficient(text, p, s).unwrap_err();
            assert!(
                matches!(err, IrError::Overflow(_)),
                "{text:?} as DECIMAL({p},{s}): {err:?}"
            );
            assert_eq!(err.code(), ErrorCode::Overflow);
        }
        let malformed = [
            "",
            "   ",
            "+",
            "-",
            " - ",
            ".",
            "+.",
            "-.e5",
            "e5",
            "1.2.3",
            "1,5",
            "1 000",
            "- 1",
            "+-1",
            "--1",
            "abc",
            "NaN",
            "inf",
            "0x10",
            "12_3",
            "1e",
            "1e+",
            "1e1.5",
            "1e5e5",
            "\u{0661}",
        ];
        for text in malformed {
            let err = parse_coefficient(text, 10, 2).unwrap_err();
            assert!(
                matches!(err, IrError::InvalidDecimal(_)),
                "{text:?}: {err:?}"
            );
            assert_eq!(err.code(), ErrorCode::InvalidSql);
        }
        // A well-formed exponent beyond 32 bits saturates, so a huge one overflows.
        assert!(matches!(
            parse_coefficient("1e99999999999", 10, 2),
            Err(IrError::Overflow(_))
        ));
        for (p, s) in [(0, 0), (39, 0), (5, -1), (5, 6)] {
            assert!(matches!(parse("1", p, s), Err(IrError::InvalidDecimal(_))));
        }
    }

    #[test]
    fn rescale_rounds_half_away_from_zero_and_detects_upscale_overflow() {
        let half = 5 * 10i128.pow(37);
        let cases: [(i128, i8, i8, i128); 21] = [
            (15, 1, 0, 2),
            (-15, 1, 0, -2),
            (14, 1, 0, 1),
            (-14, 1, 0, -1),
            (5, 1, 0, 1),
            (-5, 1, 0, -1),
            (4, 1, 0, 0),
            (-4, 1, 0, 0),
            (12_345, 3, 1, 123),
            (12_350, 3, 1, 124),
            (-12_350, 3, 1, -124),
            (0, 38, 0, 0),
            (max_coefficient(38), 38, 0, 1),
            (half, 38, 0, 1),
            (half - 1, 38, 0, 0),
            (i128::MAX, 38, 0, 2),
            (i128::MIN, 38, 0, -2),
            (7, 0, 0, 7),
            (1, 0, 38, 10i128.pow(38)),
            (-1, 0, 38, -(10i128.pow(38))),
            (-17, 2, 5, -17_000),
        ];
        for (value, from, to, expected) in cases {
            assert_eq!(
                rescale(value, from, to).unwrap(),
                expected,
                "rescale({value}, {from}, {to})"
            );
        }
        for (value, from, to) in [
            (2, 0, 38),
            (-2, 0, 38),
            (i128::MAX, 0, 1),
            (i128::MIN, 0, 1),
            (i128::MIN / 10 - 1, 0, 1),
        ] {
            assert!(
                matches!(rescale(value, from, to), Err(IrError::Overflow(_))),
                "rescale({value}, {from}, {to})"
            );
        }
    }

    #[test]
    fn compare_normalize_and_format_handle_sign_scale_and_extremes() {
        let max = max_coefficient(38);
        let cases: [(i128, i8, i128, i8, Ordering); 11] = [
            (15, 1, 2, 0, Ordering::Less),
            (-15, 1, -1, 0, Ordering::Less),
            (-10, 1, -1, 0, Ordering::Equal),
            (1, 0, 10, 1, Ordering::Equal),
            (-5, 1, 0, 0, Ordering::Less),
            (5, 1, 0, 0, Ordering::Greater),
            (max, 38, 1, 0, Ordering::Less),
            (1, 38, 0, 0, Ordering::Greater),
            (-1, 38, 0, 0, Ordering::Less),
            (i128::MAX, 0, i128::MAX, 38, Ordering::Greater),
            (i128::MIN, 0, i128::MIN, 0, Ordering::Equal),
        ];
        for (a, sa, b, sb, expected) in cases {
            assert_eq!(compare(a, sa, b, sb), expected, "{a}e-{sa} vs {b}e-{sb}");
            assert_eq!(compare(b, sb, a, sa), expected.reverse());
        }
        assert_eq!(normalize(0, 5), (0, 0));
        assert_eq!(normalize(-1_200, 3), (-12, 1));
        assert_eq!(normalize(1_200, 0), (1_200, 0));
        assert_eq!(normalize(10i128.pow(38), 38), (1, 0));
        let texts: [(i128, i8, &str); 9] = [
            (0, 0, "0"),
            (0, 3, "0.000"),
            (-5, 3, "-0.005"),
            (5, 1, "0.5"),
            (-10, 1, "-1.0"),
            (max, 38, "0.99999999999999999999999999999999999999"),
            (-max, 0, "-99999999999999999999999999999999999999"),
            (i128::MIN, 0, "-170141183460469231731687303715884105728"),
            (i128::MIN, 38, "-1.70141183460469231731687303715884105728"),
        ];
        for (value, scale, text) in texts {
            assert_eq!(format(value, scale), text);
        }
    }

    #[test]
    fn coefficient_bounds_and_big_endian_encodings_round_trip() {
        for p in [1u8, 2, 18, 19, 37, 38] {
            let max = max_coefficient(p.into());
            assert_eq!(checked_coefficient(max, p, 0).unwrap(), max);
            assert_eq!(checked_coefficient(-max, p, p as i8).unwrap(), -max);
            for outside in [max + 1, -max - 1] {
                assert!(matches!(
                    checked_coefficient(outside, p, 0),
                    Err(IrError::Overflow(_))
                ));
            }
        }
        assert!(matches!(
            checked_coefficient(i128::MIN, 38, 0),
            Err(IrError::Overflow(_))
        ));
        assert!(matches!(
            checked_coefficient(0, 3, 4),
            Err(IrError::InvalidDecimal(_))
        ));

        let minimal: [(i128, &[u8]); 9] = [
            (0, &[0x00]),
            (1, &[0x01]),
            (127, &[0x7f]),
            (128, &[0x00, 0x80]),
            (255, &[0x00, 0xff]),
            (256, &[0x01, 0x00]),
            (-1, &[0xff]),
            (-128, &[0x80]),
            (-129, &[0xff, 0x7f]),
        ];
        for (value, bytes) in minimal {
            assert_eq!(minimal_be_bytes(value), bytes, "{value}");
            assert_eq!(from_be_bytes(bytes).unwrap(), value);
        }
        let max = max_coefficient(38);
        for value in [i128::MAX, i128::MIN, max, -max] {
            let bytes = minimal_be_bytes(value);
            assert_eq!(bytes.len(), 16, "{value}");
            assert_eq!(from_be_bytes(&bytes).unwrap(), value);
        }
        // Redundant sign-extension bytes beyond 16 are accepted.
        let mut negative = vec![0xff; 4];
        negative.extend_from_slice(&(-2i128).to_be_bytes());
        assert_eq!(from_be_bytes(&negative).unwrap(), -2);
        let mut positive = vec![0x00; 3];
        positive.extend_from_slice(&i128::MAX.to_be_bytes());
        assert_eq!(from_be_bytes(&positive).unwrap(), i128::MAX);
        // A 17th significant byte cannot be represented.
        let mut wide = vec![0x00];
        wide.extend_from_slice(&[0x80; 16]);
        let mut wide_one = vec![0x01];
        wide_one.extend_from_slice(&[0x00; 16]);
        for bytes in [wide, wide_one] {
            assert!(matches!(from_be_bytes(&bytes), Err(IrError::Overflow(_))));
        }
        assert!(matches!(
            from_be_bytes(&[]),
            Err(IrError::InvalidDecimal(_))
        ));
    }
}
