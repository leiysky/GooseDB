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

pub const ROWS: usize = 4096;

pub fn column(mut value: impl FnMut(usize) -> String) -> Vector {
    let mut builder = StringViewBuilder::with_capacity(ROWS);
    for row in 0..ROWS {
        builder.append_str(&value(row));
    }
    Vector::Flat(builder.finish())
}

pub fn literal(text: &str) -> Vector {
    Vector::new_constant(ScalarValue::Utf8(text.into()), ROWS)
}

pub fn measure(name: &str, func: ScalarFunc, args: &[&Vector], output: DataType) {
    let registry = FuncRegistry::get();
    let run = || {
        registry
            .eval_scalar(func, black_box(args), None, &output, ROWS)
            .unwrap()
    };
    let result = run();
    assert_eq!(result.data_type(), output, "{name}");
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
