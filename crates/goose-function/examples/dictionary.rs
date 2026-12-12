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

//! Run with `cargo run --release -p goose-function --example dictionary`.

use common::ROWS;
use common::column;
use common::literal;
use common::measure;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::DictionaryVector;
use goose_vector::Vector;

mod common;

fn main() {
    use ScalarFunc::*;

    let text = column(|i| format!("event:{i:04}:请求 from tenant {}", i % 11));
    let json = column(|i| format!(r#"{{"key":"value","id":{i}}}"#));
    let dates = column(|i| format!("2026-{:02}-{:02}", i % 12 + 1, i % 28 + 1));
    let index = Vector::new_constant(ScalarValue::Int64(2), ROWS);
    for size in [16, 512, 2048, ROWS] {
        let codes = AlignedBuffer::from_fn(ROWS, |i| ((i * 31) % size) as u32);
        let encode = |v: &Vector| {
            Vector::Dictionary(DictionaryVector {
                indices: codes.clone(),
                values: v.slice(0, size).into(),
                nulls: None,
            })
        };
        let input = encode(&text);
        for (name, func, args, dt) in [
            ("upper", Upper, vec![&input], DataType::Utf8),
            ("reverse", Reverse, vec![&input], DataType::Utf8),
            (
                "split",
                SplitPart,
                vec![&input, &literal(":"), &index],
                DataType::Utf8,
            ),
            (
                "replace",
                Replace,
                vec![&input, &literal("event"), &literal("request")],
                DataType::Utf8,
            ),
            ("length", Length, vec![&input], DataType::Int32),
            (
                "parse_json",
                ParseJson,
                vec![&encode(&json)],
                DataType::Variant,
            ),
            (
                "strptime",
                Strptime,
                vec![&encode(&dates), &literal("%Y-%m-%d")],
                DataType::TimestampMicros,
            ),
        ] {
            measure(&format!("{name}_{size}"), func, &args, dt);
        }
    }
}
