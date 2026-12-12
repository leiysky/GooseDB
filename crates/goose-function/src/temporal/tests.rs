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

fn add(unit: &str, count: i64, value: &Vector, out: &DataType) -> Result<ScalarValue, ErrorCode> {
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
