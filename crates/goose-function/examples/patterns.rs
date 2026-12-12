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

//! Single-thread pattern kernel benchmark. Run with
//! `cargo run --release -p goose-function --example patterns`.

use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::hint::black_box;

use goose_function::FuncRegistry;
use goose_ir::DataType;
use goose_ir::GlobalContext;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

const ROWS: usize = 4096;

fn column(mut value: impl FnMut(usize) -> String) -> Vector {
    let mut builder = StringViewBuilder::with_capacity(ROWS);
    for row in 0..ROWS {
        builder.append_str(&value(row));
    }
    Vector::Flat(builder.finish())
}

fn literal(text: &str) -> Vector {
    Vector::new_constant(ScalarValue::Utf8(text.into()), ROWS)
}

fn measure(name: &str, func: ScalarFunc, args: &[&Vector]) {
    let output = match func {
        ScalarFunc::Like | ScalarFunc::RegexpMatches => DataType::Boolean,
        _ => DataType::Utf8,
    };
    let registry = FuncRegistry::get();
    let run = || {
        registry
            .eval_scalar(func, black_box(args), None, &output, ROWS)
            .unwrap()
    };
    let result = run();
    let mut checksum = DefaultHasher::new();
    for row in 0..ROWS {
        result.get_scalar(row).hash(&mut checksum);
    }

    let host = GlobalContext::global();
    let now = || {
        host.thread_cpu_time_ns()
            .expect("requires a thread CPU clock")
    };
    let mut samples = [0.0; 7];
    for sample in &mut samples {
        let start = now();
        let mut batches = 0;
        loop {
            black_box(run());
            batches += 1;
            let elapsed = now() - start;
            if elapsed >= 10_000_000 {
                *sample = elapsed as f64 / (batches * ROWS) as f64;
                break;
            }
        }
    }
    samples.sort_by(f64::total_cmp);
    println!(
        "{name:20} {:9.2} ns/row  {:016x}",
        samples[samples.len() / 2],
        checksum.finish()
    );
}

fn main() {
    use ScalarFunc::*;

    let text = column(|row| {
        let kind = ["event", "request", "error", "雪"][row % 4];
        let separator = if kind == "雪" { "-" } else { "_" };
        format!("{kind}{separator}{row:04} tenant={} status=ok", row % 37)
    });
    for (name, pattern) in [
        ("like_exact", "雪-0003 tenant=3 status=ok"),
        ("like_prefix", "req%"),
        ("like_contains", "%error%"),
        ("like_ordered", "%event%status%"),
        ("like_single", "event_____ tenant=%"),
        ("like_infix", "%tenant=_ status%"),
    ] {
        measure(name, Like, &[&text, &literal(pattern)]);
    }
    measure(
        "like_escape",
        Like,
        &[&text, &literal("event!_%"), &literal("!")],
    );
    for (name, pattern) in [
        ("regex_prefix", "^request_"),
        ("regex_literal", "error"),
        ("regex_general", "^(event|request)_[0-9]{4} "),
    ] {
        measure(name, RegexpMatches, &[&text, &literal(pattern)]);
    }
    let patterns = column(|row| ["^event", "request", "_[0-9]+ ", "雪$"][(row / 3) % 4].into());
    measure("regex_column", RegexpMatches, &[&text, &patterns]);
    measure(
        "regex_extract",
        RegexpExtract,
        &[
            &text,
            &literal("tenant=([0-9]+)"),
            &Vector::new_constant(ScalarValue::Int64(1), ROWS),
        ],
    );
    measure(
        "regex_replace",
        RegexpReplace,
        &[&text, &literal("[0-9]+"), &literal("#"), &literal("g")],
    );
}
