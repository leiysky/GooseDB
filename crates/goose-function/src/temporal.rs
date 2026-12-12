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

//! Active-lane-aware calendar and timestamp scalar functions.

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::civil_from_days;
use goose_ir::types::TemporalUnit;
use goose_ir::types::days_from_civil_wide;
use goose_vector::ConcreteType;
use goose_vector::ConcreteVector;
use goose_vector::Date32;
use goose_vector::Date32Type;
use goose_vector::Float64;
use goose_vector::Float64Type;
use goose_vector::Int32;
use goose_vector::Int32Type;
use goose_vector::Int64;
use goose_vector::Int64Type;
use goose_vector::SelectivityVector;
use goose_vector::TimestampMicros;
use goose_vector::TimestampMicrosType;
use goose_vector::Utf8Type;
use goose_vector::Vector;
use goose_vector::eval_extract_year as vec_eval_extract_year;

use crate::cast::eval_cast;
use crate::error::FunctionError;
use crate::vectorize::vectorize_1;
use crate::vectorize::vectorize_1_fallible;
use crate::vectorize::vectorize_2_fallible;
use crate::vectorize::vectorize_2_nullable;
use crate::vectorize::vectorize_3_fallible;

mod format;

pub fn eval_extract_part(
    func: ScalarFunc,
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if arg.is_empty() || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Int32, arg.len()));
    }
    if arg.data_type() == DataType::Null {
        return Ok(Vector::new_null(DataType::Int32, arg.len()));
    }
    if func == ScalarFunc::ExtractYear && active.is_none() && arg.data_type() == DataType::Date32 {
        return vec_eval_extract_year(arg).map_err(FunctionError::from_vector);
    }
    let date_vec;
    let date_ref = if arg.data_type() == DataType::Date32 {
        arg
    } else {
        date_vec = eval_cast(arg, active, &DataType::Date32)?;
        &date_vec
    };
    let c = date_ref
        .downcast::<Date32Type>()
        .ok_or_else(|| FunctionError::type_mismatch("Expected Date32"))?;
    let out = vectorize_1::<Date32Type, Int32Type, _>(&c, active, (), |days| {
        let (y, m, d) = civil_from_days(days.0);
        Int32(match func {
            ScalarFunc::ExtractYear => y,
            ScalarFunc::ExtractMonth => m as i32,
            ScalarFunc::ExtractDay => d as i32,
            _ => unreachable!(),
        })
    });
    Ok(out.upcast())
}

pub const MICROS_PER_DAY: i64 = 86_400_000_000;
const DAY: i128 = MICROS_PER_DAY as i128;
const WEEK: i128 = 7 * DAY;
const MONDAY_OFFSET: i128 = 3 * DAY;

fn checked_day(year: i32, month: u32, day: u32) -> Option<i32> {
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let days = i32::try_from(days_from_civil_wide(year, month, day)).ok()?;
    (civil_from_days(days) == (year, month, day)).then_some(days)
}

fn parse_unit(unit: &str) -> exn::Result<TemporalUnit, FunctionError> {
    TemporalUnit::parse(unit).ok_or_else(|| {
        FunctionError::invalid_sql(format!("Unsupported temporal unit '{unit}'")).into()
    })
}

fn date_overflow() -> FunctionError {
    FunctionError::overflow("Date or timestamp overflow")
}

fn day_of(micros: i128) -> exn::Result<i32, FunctionError> {
    i32::try_from(micros.div_euclid(DAY)).map_err(|_| date_overflow().into())
}

fn calendar_parts(micros: i128) -> exn::Result<(i32, u32, u32), FunctionError> {
    Ok(civil_from_days(day_of(micros)?))
}

fn fixed_width(unit: TemporalUnit) -> Option<i128> {
    use TemporalUnit::*;
    Some(match unit {
        Microsecond => 1,
        Millisecond => 1_000,
        Second => 1_000_000,
        Minute => 60_000_000,
        Hour => 3_600_000_000,
        Day => DAY,
        Week => WEEK,
        Month | Quarter | Year => return None,
    })
}

fn month_width(unit: TemporalUnit) -> i128 {
    match unit {
        TemporalUnit::Month => 1,
        TemporalUnit::Quarter => 3,
        TemporalUnit::Year => 12,
        _ => unreachable!("only calendar months have variable width"),
    }
}

fn month_index(year: i32, month: u32) -> i128 {
    i128::from(year) * 12 + i128::from(month) - 1
}

fn month_date(months: i128, day: u32) -> exn::Result<i32, FunctionError> {
    let year = i32::try_from(months.div_euclid(12)).map_err(|_| date_overflow())?;
    let month = months.rem_euclid(12) as u32 + 1;
    let max_day = match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    checked_day(year, month, day.min(max_day)).ok_or_else(|| date_overflow().into())
}

/// Adds an interval to a timestamp in microseconds, preserving calendar clamping.
pub fn date_add(unit: TemporalUnit, count: i64, micros: i128) -> exn::Result<i128, FunctionError> {
    let count = i128::from(count);
    if let Some(width) = fixed_width(unit) {
        return Ok(micros + width * count);
    }
    let (year, month, day) = calendar_parts(micros)?;
    let days = month_date(month_index(year, month) + month_width(unit) * count, day)?;
    Ok(i128::from(days) * DAY + micros.rem_euclid(DAY))
}

fn boundary_index(unit: TemporalUnit, micros: i128) -> exn::Result<i128, FunctionError> {
    if unit == TemporalUnit::Week {
        return Ok((micros + MONDAY_OFFSET).div_euclid(WEEK));
    }
    if let Some(width) = fixed_width(unit) {
        return Ok(micros.div_euclid(width));
    }
    let (year, month, _) = calendar_parts(micros)?;
    Ok(month_index(year, month).div_euclid(month_width(unit)))
}

fn date_trunc(unit: TemporalUnit, micros: i128) -> exn::Result<i128, FunctionError> {
    let boundary = boundary_index(unit, micros)?;
    if unit == TemporalUnit::Week {
        return Ok(boundary * WEEK - MONDAY_OFFSET);
    }
    if let Some(width) = fixed_width(unit) {
        return Ok(boundary * width);
    }
    let days = month_date(boundary * month_width(unit), 1)?;
    Ok(i128::from(days) * DAY)
}

fn timestamp(micros: i128) -> exn::Result<TimestampMicros, FunctionError> {
    i64::try_from(micros)
        .map(TimestampMicros)
        .map_err(|_| date_overflow().into())
}

fn iso_weekday(days: i64) -> i64 {
    (days + 3).rem_euclid(7) + 1
}

fn iso_week(days: i32) -> i64 {
    let year = civil_from_days(days).0;
    let days = i64::from(days);
    let monday = |year| {
        let jan4 = days_from_civil_wide(year, 1, 4);
        jan4 - iso_weekday(jan4) + 1
    };
    let start = if days < monday(year) {
        monday(year - 1)
    } else if days >= monday(year + 1) {
        monday(year + 1)
    } else {
        monday(year)
    };
    (days - start) / 7 + 1
}

fn date_part(part: &str, micros: i128) -> exn::Result<Int64, FunctionError> {
    let date = day_of(micros)?;
    let (year, month, day) = civil_from_days(date);
    let time = micros.rem_euclid(DAY) as i64;
    let days = i64::from(date);
    let part = part.trim();
    let value = if part.eq_ignore_ascii_case("isodow") {
        iso_weekday(days)
    } else if ["dow", "dayofweek"]
        .iter()
        .any(|p| part.eq_ignore_ascii_case(p))
    {
        iso_weekday(days) % 7
    } else if ["doy", "dayofyear"]
        .iter()
        .any(|p| part.eq_ignore_ascii_case(p))
    {
        days - days_from_civil_wide(year, 1, 1) + 1
    } else {
        use TemporalUnit::*;
        match parse_unit(part)? {
            Year => i64::from(year),
            Quarter => i64::from((month - 1) / 3 + 1),
            Month => i64::from(month),
            Week => iso_week(date),
            Day => i64::from(day),
            Hour => time / 3_600_000_000,
            Minute => time / 60_000_000 % 60,
            Second => time / 1_000_000 % 60,
            Millisecond => time / 1_000 % 60_000,
            Microsecond => time % 60_000_000,
        }
    };
    Ok(Int64(value))
}

trait TemporalType: ConcreteType {
    fn micros(value: Self::DatumRef<'_>) -> i128;
}

impl TemporalType for Date32Type {
    fn micros(value: Date32) -> i128 {
        i128::from(value.0) * DAY
    }
}

impl TemporalType for TimestampMicrosType {
    fn micros(value: TimestampMicros) -> i128 {
        i128::from(value.0)
    }
}

fn typed<T: ConcreteType>(arg: &Vector) -> exn::Result<ConcreteVector<T>, FunctionError> {
    arg.downcast::<T>().ok_or_else(|| {
        FunctionError::type_mismatch(format!("Unexpected scalar input {}", arg.data_type())).into()
    })
}

macro_rules! with_temporal {
    ($arg:expr, $t:ident, $vec:ident, $body:block) => {
        match $arg.data_type() {
            DataType::Date32 => {
                type $t = Date32Type;
                let $vec = typed::<$t>($arg)?;
                $body
            }
            DataType::TimestampMicros => {
                type $t = TimestampMicrosType;
                let $vec = typed::<$t>($arg)?;
                $body
            }
            dt => exn::bail!(FunctionError::type_mismatch(format!(
                "Expected date or timestamp, got {dt}"
            ))),
        }
    };
}

fn null_input(args: &[&Vector], active: Option<&SelectivityVector>, len: usize) -> bool {
    len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || args.iter().any(|v| v.data_type() == DataType::Null)
}

pub fn eval_date_add(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let unit = typed::<Utf8Type>(args[0])?;
    let count = typed::<Int64Type>(args[1])?;
    with_temporal!(args[2], Input, values, {
        Ok(if *out == DataType::Date32 {
            vectorize_3_fallible::<Utf8Type, Int64Type, Input, Date32Type, _>(
                &unit,
                &count,
                &values,
                active,
                (),
                |u, n, v| day_of(date_add(parse_unit(u)?, n.0, Input::micros(v))?).map(Date32),
            )?
            .upcast()
        } else {
            vectorize_3_fallible::<Utf8Type, Int64Type, Input, TimestampMicrosType, _>(
                &unit,
                &count,
                &values,
                active,
                (),
                |u, n, v| timestamp(date_add(parse_unit(u)?, n.0, Input::micros(v))?),
            )?
            .upcast()
        })
    })
}

pub(crate) fn eval_bucket(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
    calendar: bool,
) -> exn::Result<Vector, FunctionError> {
    use goose_ir::ScalarValue;
    let micros = |v: &ScalarValue| -> exn::Result<i128, FunctionError> {
        match v {
            ScalarValue::TimestampMicros(ts) => Ok(i128::from(*ts)),
            ScalarValue::Date32(days) => Ok(i128::from(*days) * DAY),
            _ => exn::bail!(FunctionError::type_mismatch(
                "Bucket origin and input must be temporal"
            )),
        }
    };
    crate::vectorize::eval_masked_scalar(args, active, out, len, |row| {
        if row.iter().any(ScalarValue::is_null) {
            return Ok(ScalarValue::Null(out.clone()));
        }
        let [
            ScalarValue::Utf8(unit),
            ScalarValue::Int64(count),
            value,
            rest @ ..,
        ] = row
        else {
            exn::bail!(FunctionError::type_mismatch("Invalid bucket width"));
        };
        if *count <= 0 {
            exn::bail!(FunctionError::invalid_sql("Bucket width must be positive"));
        }
        let unit = parse_unit(unit)?;
        let value = micros(value)?;
        let fixed = fixed_width(unit);
        // The default grid starts on Jan 1 for months and Monday Jan 3 for fixed widths.
        let origin = match rest {
            [origin] => micros(origin)?,
            _ => {
                i128::from(days_from_civil_wide(
                    2000,
                    1,
                    if fixed.is_some() { 3 } else { 1 },
                )) * DAY
            }
        };
        let count = i128::from(*count);
        let bucket = if let Some(width) = fixed {
            let stride = width * count;
            origin + (value - origin).div_euclid(stride) * stride
        } else if calendar {
            let stride = month_width(unit) * count;
            let (y, m, d) = calendar_parts(origin)?;
            let base = month_index(y, m);
            let (vy, vm, _) = calendar_parts(value)?;
            let pos = base + (month_index(vy, vm) - base).div_euclid(stride) * stride;
            let at = |idx| -> exn::Result<i128, FunctionError> {
                Ok(i128::from(month_date(idx, d)?) * DAY + origin.rem_euclid(DAY))
            };
            let edge = at(pos)?;
            if edge > value {
                at(pos - stride)?
            } else {
                edge
            }
        } else {
            exn::bail!(FunctionError::invalid_sql(
                "DATE_BIN requires a fixed-width interval"
            ));
        };
        Ok(if *out == DataType::Date32 {
            ScalarValue::Date32(day_of(bucket)?)
        } else {
            ScalarValue::TimestampMicros(timestamp(bucket)?.0)
        })
    })
}

pub fn eval_date_trunc(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let unit = typed::<Utf8Type>(args[0])?;
    with_temporal!(args[1], Input, values, {
        Ok(if *out == DataType::Date32 {
            vectorize_2_fallible::<Utf8Type, Input, Date32Type, _>(
                &unit,
                &values,
                active,
                (),
                |u, v| day_of(date_trunc(parse_unit(u)?, Input::micros(v))?).map(Date32),
            )?
            .upcast()
        } else {
            vectorize_2_fallible::<Utf8Type, Input, TimestampMicrosType, _>(
                &unit,
                &values,
                active,
                (),
                |u, v| timestamp(date_trunc(parse_unit(u)?, Input::micros(v))?),
            )?
            .upcast()
        })
    })
}

pub fn eval_date_diff(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let unit = typed::<Utf8Type>(args[0])?;
    with_temporal!(args[1], Start, starts, {
        with_temporal!(args[2], End, ends, {
            Ok(vectorize_3_fallible::<Utf8Type, Start, End, Int64Type, _>(
                &unit,
                &starts,
                &ends,
                active,
                (),
                |u, start, end| {
                    let unit = parse_unit(u)?;
                    let delta = boundary_index(unit, End::micros(end))?
                        - boundary_index(unit, Start::micros(start))?;
                    Ok(Int64(i64::try_from(delta).map_err(|_| date_overflow())?))
                },
            )?
            .upcast())
        })
    })
}

pub fn eval_date_part(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let part = typed::<Utf8Type>(args[0])?;
    with_temporal!(args[1], Input, values, {
        Ok(vectorize_2_fallible::<Utf8Type, Input, Int64Type, _>(
            &part,
            &values,
            active,
            (),
            |p, v| date_part(p, Input::micros(v)),
        )?
        .upcast())
    })
}

pub fn eval_epoch(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    with_temporal!(args[0], Input, values, {
        Ok(
            vectorize_1::<Input, Float64Type, _>(&values, active, (), |v| {
                Float64(Input::micros(v) as f64 / 1_000_000.0)
            })
            .upcast(),
        )
    })
}

pub fn eval_strftime(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let fmt = typed::<Utf8Type>(args[1])?;
    with_temporal!(args[0], Input, values, {
        Ok(vectorize_2_fallible::<Input, Utf8Type, Utf8Type, _>(
            &values,
            &fmt,
            active,
            (),
            |v, fmt| format::format(Input::micros(v), fmt),
        )?
        .upcast())
    })
}

pub fn eval_strptime(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let text = typed::<Utf8Type>(args[0])?;
    let fmt = typed::<Utf8Type>(args[1])?;
    Ok(
        vectorize_2_fallible::<Utf8Type, Utf8Type, TimestampMicrosType, _>(
            &text,
            &fmt,
            active,
            (),
            |text, fmt| {
                format::parse(text, fmt, format::FormatStyle::Posix).ok_or_else(|| {
                    FunctionError::invalid_sql(
                        "STRPTIME could not parse input with the supplied format",
                    )
                    .into()
                })
            },
        )?
        .upcast(),
    )
}

pub fn eval_date_parse(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let text = typed::<Utf8Type>(args[0])?;
    let fmt = typed::<Utf8Type>(args[1])?;
    Ok(
        vectorize_2_fallible::<Utf8Type, Utf8Type, TimestampMicrosType, _>(
            &text,
            &fmt,
            active,
            (),
            |text, fmt| {
                format::parse(text, fmt, format::FormatStyle::DateParse).ok_or_else(|| {
                    FunctionError::invalid_sql(
                        "DATE_PARSE could not parse input with the supplied format",
                    )
                    .into()
                })
            },
        )?
        .upcast(),
    )
}

fn float_unix_micros(seconds: f64) -> exn::Result<TimestampMicros, FunctionError> {
    let micros = (seconds * 1_000_000.0).round();
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    if !(-LIMIT..LIMIT).contains(&micros) {
        exn::bail!(date_overflow());
    }
    Ok(TimestampMicros(micros as i64))
}

pub fn eval_from_unixtime(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    macro_rules! convert {
        ($ty:ty, $convert:expr) => {{
            let values = typed::<$ty>(args[0])?;
            Ok(
                vectorize_1_fallible::<$ty, TimestampMicrosType, _>(&values, active, (), $convert)?
                    .upcast(),
            )
        }};
    }
    macro_rules! integer {
        ($ty:ty) => {
            convert!($ty, |value| timestamp(i128::from(value.0) * 1_000_000))
        };
    }
    match args[0].data_type() {
        DataType::Int8 => integer!(goose_vector::concrete::Int8Type),
        DataType::Int16 => integer!(goose_vector::concrete::Int16Type),
        DataType::Int32 => integer!(Int32Type),
        DataType::Int64 => integer!(Int64Type),
        DataType::UInt8 => integer!(goose_vector::concrete::UInt8Type),
        DataType::UInt16 => integer!(goose_vector::concrete::UInt16Type),
        DataType::UInt32 => integer!(goose_vector::concrete::UInt32Type),
        DataType::UInt64 => integer!(goose_vector::concrete::UInt64Type),
        DataType::Float32 => convert!(goose_vector::Float32Type, |value| float_unix_micros(
            f64::from(value.0)
        )),
        DataType::Float64 => convert!(Float64Type, |value| float_unix_micros(value.0)),
        DataType::Decimal(_, scale) => convert!(goose_vector::Decimal128Type, |value| {
            let micros =
                goose_ir::decimal::rescale(value.0, scale, 6).map_err(FunctionError::from_ir)?;
            timestamp(micros)
        }),
        _ => exn::bail!(FunctionError::type_mismatch(
            "FROM_UNIXTIME expects a numeric argument"
        )),
    }
}

pub fn eval_try_strptime(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let text = typed::<Utf8Type>(args[0])?;
    let fmt = typed::<Utf8Type>(args[1])?;
    Ok(
        vectorize_2_nullable::<Utf8Type, Utf8Type, TimestampMicrosType, _>(
            &text,
            &fmt,
            active,
            (),
            |text, fmt| format::parse(text?, fmt?, format::FormatStyle::Posix),
        )
        .upcast(),
    )
}

/// Parses an ISO date or timestamp literal in UTC.
pub fn parse_timestamp_literal(text: &str) -> Option<i64> {
    goose_ir::types::parse_iso_timestamp_micros(text).ok()
}

#[cfg(test)]
mod tests {
    use goose_ir::ErrorCode;
    use goose_ir::ScalarValue;
    use goose_vector::Bitmap;

    use super::*;

    const D: i64 = MICROS_PER_DAY;
    const HOUR: i64 = 3_600_000_000;
    // Days since 1970-01-01 for the calendar boundaries used below.
    const D_0000_12_31: i32 = -719_163;
    const D_0001_01_01: i32 = -719_162;
    const D_1900_01_01: i32 = -25_567;
    const D_1900_01_31: i32 = -25_537;
    const D_1900_02_28: i32 = -25_509;
    const D_1900_03_01: i32 = -25_508;
    const D_1900_12_31: i32 = -25_203;
    const D_1969_12_29: i32 = -3;
    const D_1999_12_31: i32 = 10_956;
    const D_2000_01_01: i32 = 10_957;
    const D_2000_01_31: i32 = 10_987;
    const D_2000_02_01: i32 = 10_988;
    const D_2000_02_28: i32 = 11_015;
    const D_2000_02_29: i32 = 11_016;
    const D_2000_03_01: i32 = 11_017;
    const D_2000_03_31: i32 = 11_047;
    const D_2000_12_31: i32 = 11_322;
    const D_2018_12_31: i32 = 17_896;
    const D_2021_01_01: i32 = 18_628;
    const D_9999_01_01: i32 = 2_932_532;
    const D_9999_12_31: i32 = 2_932_896;

    fn at(day: i32) -> i64 {
        i64::from(day) * D
    }

    fn text(value: &str, len: usize) -> Vector {
        Vector::new_constant(ScalarValue::Utf8(value.into()), len)
    }

    fn date(day: i32) -> Vector {
        Vector::new_constant(ScalarValue::Date32(day), 1)
    }

    fn stamp(micros: i64) -> Vector {
        Vector::new_constant(ScalarValue::TimestampMicros(micros), 1)
    }

    fn scalar(result: exn::Result<Vector, FunctionError>) -> Result<ScalarValue, ErrorCode> {
        result.map(|v| v.get_scalar(0)).map_err(|err| err.code)
    }

    fn add(
        unit: &str,
        count: i64,
        value: &Vector,
        out: &DataType,
    ) -> Result<ScalarValue, ErrorCode> {
        let count = Vector::new_constant(ScalarValue::Int64(count), 1);
        scalar(eval_date_add(
            &[&text(unit, 1), &count, value],
            None,
            out,
            1,
        ))
    }

    fn trunc(unit: &str, value: &Vector, out: &DataType) -> Result<ScalarValue, ErrorCode> {
        scalar(eval_date_trunc(&[&text(unit, 1), value], None, out, 1))
    }

    fn diff(unit: &str, start: &Vector, end: &Vector) -> Result<ScalarValue, ErrorCode> {
        scalar(eval_date_diff(
            &[&text(unit, 1), start, end],
            None,
            &DataType::Int64,
            1,
        ))
    }

    fn strftime(micros: i64, format: &str) -> Result<ScalarValue, ErrorCode> {
        scalar(eval_strftime(
            &[&stamp(micros), &text(format, 1)],
            None,
            &DataType::Utf8,
            1,
        ))
    }

    fn strptime(input: &str, format: &str) -> Result<ScalarValue, ErrorCode> {
        scalar(eval_strptime(
            &[&text(input, 1), &text(format, 1)],
            None,
            &DataType::TimestampMicros,
            1,
        ))
    }

    #[test]
    fn date_add_clamps_month_ends_and_reports_overflow() {
        let date_cases = [
            ("month", 1, D_2000_01_31, D_2000_02_29),
            ("month", 1, D_1900_01_31, D_1900_02_28),
            ("year", 1, D_2000_02_29, 11_381),
            ("years", 4, D_2000_02_29, 12_477),
            (" YEAR ", 100, D_2000_02_29, 47_540),
            ("month", -1, D_2000_03_31, D_2000_02_29),
            ("quarter", -1, 150, 58),
            ("day", -1, 0, -1),
            ("week", 1, D_1969_12_29, 4),
            ("day", 1, D_9999_12_31, D_9999_12_31 + 1),
            ("month", -12 * 1969, 0, D_0001_01_01),
        ];
        for (unit, count, input, expected) in date_cases {
            assert_eq!(
                add(unit, count, &date(input), &DataType::Date32),
                Ok(ScalarValue::Date32(expected)),
                "{unit} {count} {input}"
            );
        }
        let clock = 45_296_789_000; // 12:34:56.789
        let timestamp_cases = [
            (
                "month",
                1,
                at(D_2000_01_31) + clock,
                at(D_2000_02_29) + clock,
            ),
            ("month", 1, -1, 31 * D - 1),
            ("microsecond", -1, 0, -1),
            ("second", 0, i64::MAX, i64::MAX),
            ("hour", -1, i64::MIN + HOUR, i64::MIN),
        ];
        for (unit, count, input, expected) in timestamp_cases {
            assert_eq!(
                add(unit, count, &stamp(input), &DataType::TimestampMicros),
                Ok(ScalarValue::TimestampMicros(expected)),
                "{unit} {count} {input}"
            );
        }
        // A DATE input can produce a TIMESTAMP that keeps the calendar clamp.
        assert_eq!(
            add("month", 1, &date(D_2000_01_31), &DataType::TimestampMicros),
            Ok(ScalarValue::TimestampMicros(at(D_2000_02_29)))
        );

        let overflow = [
            ("day", 1, date(i32::MAX), DataType::Date32),
            ("day", -1, date(i32::MIN), DataType::Date32),
            ("month", i64::MAX, date(0), DataType::Date32),
            ("year", i64::MIN, date(0), DataType::Date32),
            ("week", i64::MAX, date(0), DataType::Date32),
            ("microsecond", 1, stamp(i64::MAX), DataType::TimestampMicros),
            (
                "microsecond",
                -1,
                stamp(i64::MIN),
                DataType::TimestampMicros,
            ),
            ("month", 1, stamp(i64::MAX), DataType::TimestampMicros),
        ];
        for (unit, count, input, out) in overflow {
            assert_eq!(
                add(unit, count, &input, &out),
                Err(ErrorCode::Overflow),
                "{unit} {count}"
            );
        }
        assert_eq!(
            add("fortnight", 1, &date(0), &DataType::Date32),
            Err(ErrorCode::InvalidSql)
        );

        // NULL counts produce NULL rows, and inactive rows cannot raise errors.
        let counts = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(i64::MAX),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(1),
            ],
        )
        .unwrap();
        let days = Vector::new_constant(ScalarValue::Date32(0), 3);
        let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, true, true]));
        let out = eval_date_add(
            &[&text("day", 3), &counts, &days],
            Some(&active),
            &DataType::Date32,
            3,
        )
        .unwrap();
        assert!(out.is_null(0) && out.is_null(1));
        assert_eq!(out.get_scalar(2), ScalarValue::Date32(1));
        assert!(
            eval_date_add(
                &[&text("day", 3), &counts, &days],
                None,
                &DataType::Date32,
                3
            )
            .is_err()
        );
    }

    #[test]
    fn trunc_and_diff_use_floor_boundaries_before_the_epoch() {
        let ts = DataType::TimestampMicros;
        let trunc_cases = [
            ("day", -1, -D),
            ("hour", -1, -HOUR),
            ("millisecond", -1, -1_000),
            ("microsecond", i64::MIN, i64::MIN),
            ("week", 0, at(D_1969_12_29)),
            ("week", at(D_1969_12_29), at(D_1969_12_29)),
            ("week", at(D_1969_12_29) - 1, at(D_1969_12_29) - 7 * D),
            ("month", at(D_2000_02_29) + 13 * HOUR, at(D_2000_02_01)),
            ("quarter", at(D_1900_03_01), at(D_1900_01_01)),
            ("year", at(-200), at(-365)),
            ("day", i64::MAX, 9_223_372_022_400_000_000),
        ];
        for (unit, input, expected) in trunc_cases {
            assert_eq!(
                trunc(unit, &stamp(input), &ts),
                Ok(ScalarValue::TimestampMicros(expected)),
                "{unit} {input}"
            );
        }
        for unit in ["day", "week", "month", "year"] {
            assert_eq!(
                trunc(unit, &stamp(i64::MIN), &ts),
                Err(ErrorCode::Overflow),
                "{unit}"
            );
        }
        for (unit, input, expected) in [
            ("month", D_2000_02_29, D_2000_02_01),
            ("week", 3, D_1969_12_29),
            ("year", D_9999_12_31, D_9999_01_01),
        ] {
            assert_eq!(
                trunc(unit, &date(input), &DataType::Date32),
                Ok(ScalarValue::Date32(expected)),
                "{unit} {input}"
            );
        }

        let diff_cases = [
            ("day", -1, 0, 1),
            ("day", 0, -1, -1),
            ("month", at(D_2000_01_31), at(D_2000_02_01), 1),
            ("year", at(D_1999_12_31), at(D_2000_01_01), 1),
            ("week", at(3), at(4), 1),
            ("week", at(4), at(10), 0),
            ("day", at(D_2000_02_28), at(D_2000_03_01), 2),
            ("day", at(D_1900_02_28), at(D_1900_03_01), 1),
            ("quarter", at(D_1900_01_01), at(D_2000_01_01), 400),
            ("second", i64::MIN, i64::MAX, 18_446_744_073_709),
        ];
        for (unit, start, end, expected) in diff_cases {
            assert_eq!(
                diff(unit, &stamp(start), &stamp(end)),
                Ok(ScalarValue::Int64(expected)),
                "{unit} {start} {end}"
            );
        }
        assert_eq!(
            diff("microsecond", &stamp(i64::MIN), &stamp(i64::MAX)),
            Err(ErrorCode::Overflow)
        );
        // DATE and TIMESTAMP operands mix on the same boundary grid.
        assert_eq!(
            diff("hour", &date(0), &stamp(-1)),
            Ok(ScalarValue::Int64(-1))
        );
        assert_eq!(
            diff("day", &date(D_0000_12_31), &date(D_0001_01_01)),
            Ok(ScalarValue::Int64(1))
        );
        assert_eq!(
            diff("year", &date(i32::MIN), &date(i32::MAX)),
            Ok(ScalarValue::Int64(5_881_580 + 5_877_641))
        );
    }

    #[test]
    fn date_part_fields_follow_iso_weeks_and_day_numbers() {
        let inputs = [
            at(D_2000_02_29),
            -1,
            at(D_1900_12_31),
            at(D_2000_12_31),
            at(D_2021_01_01),
            at(D_2018_12_31),
        ];
        let values = Vector::from_scalars(
            &DataType::TimestampMicros,
            &inputs.map(ScalarValue::TimestampMicros),
        )
        .unwrap();
        let part = |name: &str| -> Result<Vec<i64>, ErrorCode> {
            let out = eval_date_part(&[&text(name, 6), &values], None, &DataType::Int64, 6)
                .map_err(|err| err.code)?;
            Ok((0..6)
                .map(|row| match out.get_scalar(row) {
                    ScalarValue::Int64(v) => v,
                    other => panic!("unexpected {other:?}"),
                })
                .collect())
        };
        let cases: [(&str, [i64; 6]); 13] = [
            ("year", [2000, 1969, 1900, 2000, 2021, 2018]),
            ("Years ", [2000, 1969, 1900, 2000, 2021, 2018]),
            ("quarter", [1, 4, 4, 4, 1, 4]),
            ("month", [2, 12, 12, 12, 1, 12]),
            ("day", [29, 31, 31, 31, 1, 31]),
            ("doy", [60, 365, 365, 366, 1, 365]),
            ("isodow", [2, 3, 1, 7, 5, 1]),
            ("DOW", [2, 3, 1, 0, 5, 1]),
            ("week", [9, 1, 1, 52, 53, 1]),
            ("hour", [0, 23, 0, 0, 0, 0]),
            ("minute", [0, 59, 0, 0, 0, 0]),
            ("millisecond", [0, 59_999, 0, 0, 0, 0]),
            ("microsecond", [0, 59_999_999, 0, 0, 0, 0]),
        ];
        for (name, expected) in cases {
            assert_eq!(part(name), Ok(expected.to_vec()), "{name}");
        }
        for name in ["decade", "epoch", "", "fortnights"] {
            assert_eq!(part(name), Err(ErrorCode::InvalidSql), "{name:?}");
        }
    }

    #[test]
    fn extract_epoch_and_unix_time_cover_the_supported_range() {
        let days = Vector::from_scalars(
            &DataType::Date32,
            &[
                ScalarValue::Date32(D_0001_01_01),
                ScalarValue::Date32(D_0000_12_31),
                ScalarValue::Date32(D_9999_12_31),
                ScalarValue::Date32(D_2000_02_29),
                ScalarValue::Null(DataType::Date32),
                ScalarValue::Date32(i32::MIN),
                ScalarValue::Date32(i32::MAX),
            ],
        )
        .unwrap();
        let all = SelectivityVector::all(7);
        let expected = [
            (
                ScalarFunc::ExtractYear,
                [1, 0, 9999, 2000, -5_877_641, 5_881_580],
            ),
            (ScalarFunc::ExtractMonth, [1, 12, 12, 2, 6, 7]),
            (ScalarFunc::ExtractDay, [1, 31, 31, 29, 23, 11]),
        ];
        for (func, values) in expected {
            // The unmasked fast path and the masked path agree.
            for active in [None, Some(&all)] {
                let out = eval_extract_part(func, &days, active).unwrap();
                let rows = [0, 1, 2, 3, 5, 6];
                for (row, value) in rows.into_iter().zip(values) {
                    assert_eq!(
                        out.get_scalar(row),
                        ScalarValue::Int32(value),
                        "{func:?} {row}"
                    );
                }
                assert!(out.is_null(4));
            }
        }
        let stamps = Vector::from_scalars(
            &DataType::TimestampMicros,
            &[
                ScalarValue::TimestampMicros(-1),
                ScalarValue::TimestampMicros(i64::MIN),
                ScalarValue::TimestampMicros(i64::MAX),
            ],
        )
        .unwrap();
        for active in [None, Some(&SelectivityVector::all(3))] {
            let years = eval_extract_part(ScalarFunc::ExtractYear, &stamps, active).unwrap();
            for (row, year) in [1969, -290_308, 294_247].into_iter().enumerate() {
                assert_eq!(years.get_scalar(row), ScalarValue::Int32(year));
            }
        }

        let epoch = |value: Vector| scalar(eval_epoch(&[&value], None, &DataType::Float64, 1));
        assert_eq!(epoch(date(1)), Ok(ScalarValue::Float64(86_400.0)));
        assert_eq!(epoch(stamp(-1)), Ok(ScalarValue::Float64(-0.000_001)));
        assert_eq!(
            epoch(stamp(i64::MAX)),
            Ok(ScalarValue::Float64(9_223_372_036_854.775))
        );

        let unix = |value: ScalarValue| {
            scalar(eval_from_unixtime(
                &[&Vector::new_constant(value, 1)],
                None,
                &DataType::TimestampMicros,
                1,
            ))
        };
        let cases = [
            (ScalarValue::Int64(-1), -1_000_000),
            (ScalarValue::Int8(i8::MIN), -128_000_000),
            (
                ScalarValue::Int64(9_223_372_036_854),
                9_223_372_036_854_000_000,
            ),
            (ScalarValue::UInt32(u32::MAX), 4_294_967_295_000_000),
            (ScalarValue::Float64(1.5), 1_500_000),
            (ScalarValue::Float64(-1.5), -1_500_000),
            (ScalarValue::Float32(-0.0), 0),
            (ScalarValue::Decimal128(15, 10, 1), 1_500_000),
            (ScalarValue::Decimal128(-1_234_567_891, 18, 9), -1_234_568),
            (ScalarValue::Decimal128(-1_234_567_491, 18, 9), -1_234_567),
        ];
        for (input, expected) in cases {
            let label = format!("{input:?}");
            assert_eq!(
                unix(input),
                Ok(ScalarValue::TimestampMicros(expected)),
                "{label}"
            );
        }
        for input in [
            ScalarValue::Int64(9_223_372_036_855),
            ScalarValue::Int64(i64::MIN),
            ScalarValue::UInt64(u64::MAX),
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(f64::INFINITY),
            // The nearest double to this many seconds rounds up to 2^63 microseconds.
            ScalarValue::Float64(9_223_372_036_854.775),
            ScalarValue::Decimal128(10i128.pow(37), 38, 0),
        ] {
            let label = format!("{input:?}");
            assert_eq!(unix(input), Err(ErrorCode::Overflow), "{label}");
        }
        assert_eq!(unix("1".into()), Err(ErrorCode::TypeMismatch));
    }

    #[test]
    fn strftime_and_strptime_round_trip_calendar_extremes() {
        let full = "%Y-%m-%d %H:%M:%S.%f";
        let round_trips = [
            (-1, "1969-12-31 23:59:59.999999"),
            (at(D_9999_12_31) + D - 1, "9999-12-31 23:59:59.999999"),
            (at(D_0000_12_31), "0000-12-31 00:00:00.000000"),
            (at(-719_893), "-0001-01-01 00:00:00.000000"),
            (at(D_2000_02_29), "2000-02-29 00:00:00.000000"),
        ];
        for (micros, rendered) in round_trips {
            assert_eq!(strftime(micros, full), Ok(rendered.into()), "{micros}");
            assert_eq!(
                strptime(rendered, full),
                Ok(ScalarValue::TimestampMicros(micros)),
                "{rendered}"
            );
        }
        assert_eq!(
            strftime(i64::MIN, full),
            Ok("-290308-12-21 19:59:05.224192".into())
        );
        assert_eq!(
            strftime(i64::MAX, full),
            Ok("294247-01-10 04:00:54.775807".into())
        );
        let formatted = [
            (at(D_2000_12_31), "%j %u %w %%", "366 7 0 %"),
            (at(D_2000_02_29), "%F %T", "2000-02-29 00:00:00"),
            (-1, "%y|%e|%I %p", "69|31|11 PM"),
            (at(1) + 30 * 60_000_000, "%e %I:%M %p", " 2 12:30 AM"),
            (at(0) + 12 * HOUR, "%I %p", "12 PM"),
        ];
        for (micros, format, rendered) in formatted {
            assert_eq!(strftime(micros, format), Ok(rendered.into()), "{format}");
        }
        assert_eq!(strftime(0, "%Q"), Err(ErrorCode::InvalidSql));

        let parsed = [
            ("69-01-01", "%y-%m-%d", at(-365)),
            ("68-01-01", "%y-%m-%d", at(35_794)),
            ("2000 366", "%Y %j", at(D_2000_12_31)),
            (
                "2000-02-29 12:00 PM",
                "%Y-%m-%d %I:%M %p",
                at(D_2000_02_29) + 12 * HOUR,
            ),
            ("2000-02-29 12:00 AM", "%Y-%m-%d %I:%M %p", at(D_2000_02_29)),
            ("1970-01-01 00:00:00.5", full, 500_000),
        ];
        for (input, format, expected) in parsed {
            assert_eq!(
                strptime(input, format),
                Ok(ScalarValue::TimestampMicros(expected)),
                "{input}"
            );
        }
        for (input, format) in [
            ("1900-02-29", "%Y-%m-%d"),
            ("2000-02-30", "%Y-%m-%d"),
            ("1900 366", "%Y %j"),
            ("2000-01-32", "%Y-%m-%d"),
            ("2000-01-01 24", "%Y-%m-%d %H"),
            ("2000-01-01x", "%Y-%m-%d"),
            ("2000-01", "%Y-%m-%d"),
            ("10000-01-01", "%Y-%m-%d"),
        ] {
            assert_eq!(
                strptime(input, format),
                Err(ErrorCode::InvalidSql),
                "{input}"
            );
            let tried = eval_try_strptime(
                &[&text(input, 1), &text(format, 1)],
                None,
                &DataType::TimestampMicros,
                1,
            )
            .unwrap();
            assert!(tried.is_null(0), "{input}");
        }
    }
}
