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

//! Run with `cargo run --release -p goose-function --example functions`.
//! Each case times the public function registry over a prebuilt column.

use common::ROWS;
use common::column;
use common::literal;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::Vector;

mod common;

fn main() {
    use ScalarFunc::*;
    use common::measure;
    let integer = |n| Vector::new_constant(ScalarValue::Int64(n), ROWS);
    let values = |dt, f: fn(i64) -> ScalarValue| {
        Vector::from_scalars(&dt, &(0..ROWS as i64).map(f).collect::<Vec<_>>()).unwrap()
    };
    let ints = values(DataType::Int64, |i| ScalarValue::Int64(i - 2048));
    let floats = values(DataType::Float64, |i| ScalarValue::Float64(i as f64 + 0.25));
    let decimal = values(DataType::Decimal(12, 2), |i| {
        ScalarValue::Decimal128(i128::from(i) - 2048, 12, 2)
    });
    let nullable = values(DataType::Int64, |i| {
        if i % 7 == 0 {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64(256 - i)
        }
    });
    let timestamps = values(DataType::TimestampMicros, |i| {
        ScalarValue::TimestampMicros((i - 2048) * 12345678901)
    });
    let text = column(|i| {
        format!(
            "{}:{i:04}:status=ok",
            ["event", "请求", "error", "log"][i % 4]
        )
    });
    let code = column(|i| format!("{i:04}"));
    for (func, name) in [
        (Floor, "floor"),
        (Ceil, "ceil"),
        (Trunc, "trunc"),
        (Sqrt, "sqrt"),
        (Ln, "ln"),
        (Exp, "exp"),
        (Log10, "log10"),
        (Log2, "log2"),
    ] {
        measure(name, func, &[&floats], DataType::Float64);
    }
    measure("floor_i64", Floor, &[&ints], DataType::Int64);
    measure(
        "floor_decimal",
        Floor,
        &[&decimal],
        DataType::Decimal(12, 0),
    );
    measure("sign", Sign, &[&ints], DataType::Int32);
    measure(
        "power",
        Power,
        &[
            &floats,
            &Vector::new_constant(ScalarValue::Float64(1.5), ROWS),
        ],
        DataType::Float64,
    );
    measure(
        "greatest",
        Greatest,
        &[&ints, &nullable, &integer(1)],
        DataType::Int64,
    );
    measure(
        "least_text",
        Least,
        &[&text, &literal("log")],
        DataType::Utf8,
    );
    measure("nullif", NullIf, &[&ints, &integer(0)], DataType::Int64);
    measure(
        "nullif_text",
        NullIf,
        &[&text, &literal("")],
        DataType::Utf8,
    );
    let kinds = column(|i| ["event", "请求", "error", "log"][i % 4].to_owned());
    measure(
        "nullif_text_hits",
        NullIf,
        &[&kinds, &literal("event")],
        DataType::Utf8,
    );
    measure("coalesce", Coalesce, &[&nullable, &ints], DataType::Int64);
    for (func, name, needle) in [
        (Contains, "contains", "error"),
        (StartsWith, "starts_with", "eve"),
        (EndsWith, "ends_with", "ok"),
    ] {
        measure(name, func, &[&text, &literal(needle)], DataType::Boolean);
    }
    measure(
        "strpos",
        Strpos,
        &[&text, &literal("status")],
        DataType::Int64,
    );
    let string = |name, func, args: &[&Vector]| measure(name, func, args, DataType::Utf8);
    for (func, name) in [(Left, "left"), (Right, "right")] {
        string(name, func, &[&text, &integer(4)]);
    }
    string("substring", Substring, &[&text, &integer(2), &integer(10)]);
    string(
        "split_part",
        SplitPart,
        &[&text, &literal(":"), &integer(-1)],
    );
    string(
        "replace",
        Replace,
        &[&text, &literal("ok"), &literal("good")],
    );
    string("reverse", Reverse, &[&text]);
    string("lpad", Lpad, &[&code, &integer(16), &literal("0")]);
    string("rpad", Rpad, &[&code, &integer(16)]);
    string("repeat", Repeat, &[&code, &integer(5)]);
    string("concat_ws", ConcatWs, &[&literal("-"), &text, &code]);
    string("concat", Concat, &[&text, &code]);
    string("lower", Lower, &[&text]);
    string("trim", Trim, &[&text]);
    measure(
        "string_split",
        StringSplit,
        &[&text, &literal(":")],
        DataType::Variant,
    );
    let json = column(|i| format!(r#"{{"id":{i},"kind":"event"}}"#));
    let parsed = goose_function::FuncRegistry::get()
        .eval_scalar(ParseJson, &[&json], None, &DataType::Variant, ROWS)
        .unwrap();
    measure("parse_json", ParseJson, &[&json], DataType::Variant);
    string("to_json", ToJson, &[&parsed]);
    string(
        "json_scalar",
        JsonExtractScalar,
        &[&parsed, &literal("$.kind")],
    );
    string("hex", Hex, &[&text]);
    measure("unhex", Unhex, &[&code], DataType::Binary);
    let hex_text = column(|i| format!("{i:08x}AAff1234deADbEEf0011aAbB"));
    measure("unhex_32", Unhex, &[&hex_text], DataType::Binary);
    measure("length", Length, &[&text], DataType::Int32);
    measure("round", Round, &[&floats, &integer(1)], DataType::Float64);
    let hour = literal("hour");
    let ts = DataType::TimestampMicros;
    measure(
        "date_part",
        DatePart,
        &[&hour, &timestamps],
        DataType::Int64,
    );
    string(
        "strftime",
        Strftime,
        &[&timestamps, &literal("%Y-%m-%d %H:%M:%S")],
    );
    measure(
        "date_diff",
        DateDiff,
        &[
            &hour,
            &timestamps,
            &Vector::new_constant(ScalarValue::TimestampMicros(0), ROWS),
        ],
        DataType::Int64,
    );
    measure("date_trunc", DateTrunc, &[&hour, &timestamps], ts.clone());
    measure(
        "date_add",
        DateAdd,
        &[&hour, &integer(7), &timestamps],
        ts.clone(),
    );
    measure(
        "time_bucket",
        TimeBucket,
        &[&hour, &integer(3), &timestamps],
        ts.clone(),
    );
    measure(
        "month_bucket",
        TimeBucket,
        &[&literal("month"), &integer(2), &timestamps],
        ts.clone(),
    );
    measure(
        "date_bin",
        DateBin,
        &[
            &hour,
            &integer(3),
            &timestamps,
            &Vector::new_constant(ScalarValue::TimestampMicros(0), ROWS),
        ],
        ts,
    );

    for (func, name) in [
        (Upper, "upper"),
        (Ltrim, "ltrim"),
        (Rtrim, "rtrim"),
        (TypeOf, "typeof"),
    ] {
        string(name, func, &[&text]);
    }
    string("concat_strict", ConcatStrict, &[&text, &code]);
    measure("octet_length", OctetLength, &[&text], DataType::Int32);
    measure("abs", Abs, &[&ints], DataType::Int64);
    measure(
        "sample_priority",
        SamplePriority,
        &[&ints, &integer(32), &integer(42)],
        DataType::Int64,
    );
    let dates = values(DataType::Date32, |i| ScalarValue::Date32(18000 + i as i32));
    for (func, name) in [
        (ExtractYear, "year"),
        (ExtractMonth, "month"),
        (ExtractDay, "day"),
    ] {
        measure(name, func, &[&dates], DataType::Int32);
    }
    measure("epoch", ExtractEpoch, &[&timestamps], DataType::Float64);
    measure(
        "from_unixtime",
        FromUnixtime,
        &[&ints],
        DataType::TimestampMicros,
    );
    let date_text = column(|i| format!("2024-{:02}-{:02}", 1 + i % 12, 1 + i % 28));
    for (func, name) in [
        (Strptime, "strptime"),
        (TryStrptime, "try_strptime"),
        (DateParse, "date_parse"),
    ] {
        measure(
            name,
            func,
            &[&date_text, &literal("%Y-%m-%d")],
            DataType::TimestampMicros,
        );
    }
    let variant = |name, func, args: &[&Vector]| measure(name, func, args, DataType::Variant);
    variant("try_parse_json", TryParseJson, &[&json]);
    variant("object_keys", ObjectKeys, &[&parsed]);
    string("variant_typeof", VariantTypeof, &[&parsed]);
    measure("is_null_value", IsNullValue, &[&parsed], DataType::Boolean);
    for (func, name, key) in [
        (VariantGet, "variant_get", "kind"),
        (VariantGetField, "variant_get_field", "kind"),
        (JsonExtract, "json_extract", "$.kind"),
    ] {
        variant(name, func, &[&parsed, &literal(key)]);
    }
    for (func, name, key) in [
        (VariantGetStr, "variant_get_str", "kind"),
        (VariantGetFieldStr, "variant_field_str", "kind"),
        (JsonExtractString, "json_extract_string", "$.kind"),
    ] {
        string(name, func, &[&parsed, &literal(key)]);
    }
    let arrays = goose_function::FuncRegistry::get()
        .eval_scalar(MakeArray, &[&text, &ints], None, &DataType::Variant, ROWS)
        .unwrap();
    let keys = goose_function::FuncRegistry::get()
        .eval_scalar(
            ParseJson,
            &[&literal(r#"["text","id"]"#)],
            None,
            &DataType::Variant,
            ROWS,
        )
        .unwrap();
    variant("make_array", MakeArray, &[&text, &ints]);
    variant("make_map", MakeMap, &[&keys, &arrays]);
    variant("array_element", ArrayElement, &[&arrays, &integer(1)]);
    variant(
        "array_slice",
        ArraySlice,
        &[&arrays, &integer(1), &integer(2)],
    );
    measure("array_length", ArrayLength, &[&arrays], DataType::Int64);
    let ends = values(DataType::Int64, |i| ScalarValue::Int64(i - 2044));
    variant("generate_series", GenerateSeries, &[&ints, &ends]);
    variant("range", Range, &[&ints, &ends]);
}
