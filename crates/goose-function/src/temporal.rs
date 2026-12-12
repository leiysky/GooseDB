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
use goose_vector::ConcreteFlatVector;
use goose_vector::ConcreteFlatVectorBuilder;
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
use goose_vector::StringViewBuilder;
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

// Only successful parses may be reused. Invalid units must still be
// reported lazily, after checking the selection and all argument validities.
fn constant_unit(unit: &ConcreteVector<Utf8Type>) -> Option<TemporalUnit> {
    match unit {
        ConcreteVector::Const { value: Some(s), .. } => TemporalUnit::parse(s),
        _ => None,
    }
}

fn unit_parser(
    units: &ConcreteVector<Utf8Type>,
) -> impl Fn(&str) -> exn::Result<TemporalUnit, FunctionError> + use<> {
    let unit = constant_unit(units);
    move |s| unit.map_or_else(|| parse_unit(s), Ok)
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

fn date_part(
    part: &str,
    unit: Option<TemporalUnit>,
    micros: i128,
) -> exn::Result<Int64, FunctionError> {
    let date = day_of(micros)?;
    let (year, month, day) = civil_from_days(date);
    let time = micros.rem_euclid(DAY) as i64;
    let days = i64::from(date);
    let part = part.trim();
    let value = if unit.is_none() && part.eq_ignore_ascii_case("isodow") {
        iso_weekday(days)
    } else if unit.is_none()
        && ["dow", "dayofweek"]
            .iter()
            .any(|p| part.eq_ignore_ascii_case(p))
    {
        iso_weekday(days) % 7
    } else if unit.is_none()
        && ["doy", "dayofyear"]
            .iter()
            .any(|p| part.eq_ignore_ascii_case(p))
    {
        days - days_from_civil_wide(year, 1, 1) + 1
    } else {
        use TemporalUnit::*;
        match unit.map_or_else(|| parse_unit(part), Ok)? {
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
    let parse = unit_parser(&unit);
    let count = typed::<Int64Type>(args[1])?;
    with_temporal!(args[2], Input, values, {
        Ok(if *out == DataType::Date32 {
            vectorize_3_fallible::<Utf8Type, Int64Type, Input, Date32Type, _>(
                &unit,
                &count,
                &values,
                active,
                (),
                |u, n, v| day_of(date_add(parse(u)?, n.0, Input::micros(v))?).map(Date32),
            )?
            .upcast()
        } else {
            vectorize_3_fallible::<Utf8Type, Int64Type, Input, TimestampMicrosType, _>(
                &unit,
                &count,
                &values,
                active,
                (),
                |u, n, v| timestamp(date_add(parse(u)?, n.0, Input::micros(v))?),
            )?
            .upcast()
        })
    })
}

#[derive(Clone, Copy)]
enum BucketGrid {
    Fixed {
        origin: i128,
        stride: i128,
    },
    Calendar {
        base: i128,
        day: u32,
        time: i128,
        stride: i128,
    },
}

impl BucketGrid {
    fn new(
        unit: &str,
        count: i64,
        origin: Option<i128>,
        calendar: bool,
    ) -> exn::Result<Self, FunctionError> {
        if count <= 0 {
            exn::bail!(FunctionError::invalid_sql("Bucket width must be positive"));
        }
        let unit = parse_unit(unit)?;
        let count = i128::from(count);
        // Fixed widths start on Monday Jan 3, calendar widths on Jan 1.
        if let Some(width) = fixed_width(unit) {
            return Ok(Self::Fixed {
                origin: origin
                    .unwrap_or_else(|| i128::from(days_from_civil_wide(2000, 1, 3)) * DAY),
                stride: width * count,
            });
        }
        if !calendar {
            exn::bail!(FunctionError::invalid_sql(
                "DATE_BIN requires a fixed-width interval"
            ));
        }
        let origin = origin.unwrap_or_else(|| i128::from(days_from_civil_wide(2000, 1, 1)) * DAY);
        let (y, m, day) = calendar_parts(origin)?;
        Ok(Self::Calendar {
            base: month_index(y, m),
            day,
            time: origin.rem_euclid(DAY),
            stride: month_width(unit) * count,
        })
    }

    fn bucket(self, value: i128) -> exn::Result<i128, FunctionError> {
        match self {
            Self::Fixed { origin, stride } => {
                Ok(origin + (value - origin).div_euclid(stride) * stride)
            }
            Self::Calendar {
                base,
                day,
                time,
                stride,
            } => {
                let (y, m, _) = calendar_parts(value)?;
                let pos = base + (month_index(y, m) - base).div_euclid(stride) * stride;
                let at = |idx| -> exn::Result<i128, FunctionError> {
                    Ok(i128::from(month_date(idx, day)?) * DAY + time)
                };
                let edge = at(pos)?;
                if edge > value {
                    at(pos - stride)
                } else {
                    Ok(edge)
                }
            }
        }
    }
}

enum TemporalColumn {
    Date(ConcreteVector<Date32Type>),
    Timestamp(ConcreteVector<TimestampMicrosType>),
}

impl TemporalColumn {
    fn new(arg: &Vector) -> exn::Result<Self, FunctionError> {
        Ok(match arg.data_type() {
            DataType::Date32 => Self::Date(typed(arg)?),
            DataType::TimestampMicros => Self::Timestamp(typed(arg)?),
            _ => exn::bail!(FunctionError::type_mismatch("Expected date or timestamp")),
        })
    }

    fn micros(&self, row: usize) -> Option<i128> {
        match self {
            Self::Date(v) => v.get(row).map(Date32Type::micros),
            Self::Timestamp(v) => v.get(row).map(TimestampMicrosType::micros),
        }
    }
}

pub(crate) fn eval_bucket(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
    calendar: bool,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len)
        || args
            .iter()
            .any(|v| matches!(v, Vector::Constant(c) if c.value.is_null()))
    {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let units = typed::<Utf8Type>(args[0])?;
    let counts = typed::<Int64Type>(args[1])?;
    let input = TemporalColumn::new(args[2])?;
    let origins = args.get(3).map(|v| TemporalColumn::new(v)).transpose()?;
    let fixed = args
        .iter()
        .enumerate()
        .all(|(i, v)| i == 2 || matches!(v, Vector::Constant(_)));
    let mut cached = None;
    let mut evaluate = |row: usize| -> exn::Result<Option<i128>, FunctionError> {
        if active.is_some_and(|s| !s.is_selected(row)) {
            return Ok(None);
        }
        let Some(value) = input.micros(row) else {
            return Ok(None);
        };
        let grid = if let Some(grid) = cached {
            grid
        } else {
            let Some((unit, count)) = units.get(row).zip(counts.get(row)) else {
                return Ok(None);
            };
            let origin = match &origins {
                Some(v) => match v.micros(row) {
                    Some(x) => Some(x),
                    None => return Ok(None),
                },
                None => None,
            };
            let grid = BucketGrid::new(unit, count.0, origin, calendar)?;
            if fixed {
                cached = Some(grid);
            }
            grid
        };
        grid.bucket(value).map(Some)
    };
    if fixed && matches!(args[2], Vector::Constant(_)) {
        let row = active
            .and_then(SelectivityVector::bitmap)
            .and_then(|b| b.iter_set_bits().next())
            .unwrap_or(0);
        let Some(bucket) = evaluate(row)? else {
            return Ok(Vector::new_null(out.clone(), len));
        };
        let value = if *out == DataType::Date32 {
            goose_ir::ScalarValue::Date32(day_of(bucket)?)
        } else {
            goose_ir::ScalarValue::TimestampMicros(timestamp(bucket)?.0)
        };
        return Vector::new_constant(value, len)
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }
    macro_rules! collect {
        ($ty:ty, $convert:expr) => {{
            let mut builder = <$ty as ConcreteType>::Builder::with_capacity(len);
            for row in 0..len {
                builder.append_option(evaluate(row)?.map($convert).transpose()?);
            }
            Vector::Flat(builder.finish().upcast())
        }};
    }
    Ok(if *out == DataType::Date32 {
        collect!(Date32Type, |v| day_of(v).map(Date32))
    } else {
        collect!(TimestampMicrosType, timestamp)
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
    let parse = unit_parser(&unit);
    with_temporal!(args[1], Input, values, {
        Ok(if *out == DataType::Date32 {
            vectorize_2_fallible::<Utf8Type, Input, Date32Type, _>(
                &unit,
                &values,
                active,
                (),
                |u, v| day_of(date_trunc(parse(u)?, Input::micros(v))?).map(Date32),
            )?
            .upcast()
        } else {
            vectorize_2_fallible::<Utf8Type, Input, TimestampMicrosType, _>(
                &unit,
                &values,
                active,
                (),
                |u, v| timestamp(date_trunc(parse(u)?, Input::micros(v))?),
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
    let parse = unit_parser(&unit);
    with_temporal!(args[1], Start, starts, {
        with_temporal!(args[2], End, ends, {
            Ok(vectorize_3_fallible::<Utf8Type, Start, End, Int64Type, _>(
                &unit,
                &starts,
                &ends,
                active,
                (),
                |u, start, end| {
                    let unit = parse(u)?;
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
    let unit = constant_unit(&part);
    with_temporal!(args[1], Input, values, {
        Ok(vectorize_2_fallible::<Utf8Type, Input, Int64Type, _>(
            &part,
            &values,
            active,
            (),
            |p, v| date_part(p, unit, Input::micros(v)),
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
    let input = TemporalColumn::new(args[0])?;
    let mut scratch = String::new();
    if args.iter().all(|v| matches!(v, Vector::Constant(_))) {
        let Some((value, format)) = input.micros(0).zip(fmt.get(0)) else {
            return Ok(Vector::new_null(out.clone(), len));
        };
        format::format_into(value, format, &mut scratch)?;
        return Vector::new_constant(goose_ir::ScalarValue::Utf8(scratch), len)
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }
    let mut output = StringViewBuilder::with_capacity(len);
    for row in 0..len {
        if active.is_none_or(|s| s.is_selected(row))
            && let Some((value, format)) = input.micros(row).zip(fmt.get(row))
        {
            format::format_into(value, format, &mut scratch)?;
            output
                .try_append_str(&scratch)
                .map_err(FunctionError::from_vector)?;
        } else {
            output.append_null();
        }
    }
    Ok(Vector::Flat(output.finish()))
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
mod tests;
