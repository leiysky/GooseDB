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

//! Replay native dictionary batches without timing Parquet reads or input construction.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::count_star;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::HashAggExec;
use super::HashAggMode;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::OperatorMetrics;

#[test]
#[ignore = "release-mode metered dictionary GROUP BY microbenchmark"]
fn group_by_ten_dictionary_values() {
    const ROWS: usize = 1024;
    const BATCHES: usize = 8192;
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let keys: Vec<_> = (0..10)
        .map(|i| ScalarValue::Utf8(format!("dictionary entry {i}")))
        .collect();
    let values = Arc::new(Vector::from_scalars(&DataType::Utf8, &keys).unwrap());
    let batch = RowVector::new(
        schema.clone(),
        vec![Arc::new(Vector::Dictionary(DictionaryVector {
            indices: (0..ROWS)
                .map(|i| (i % keys.len()) as u32)
                .collect::<Vec<_>>()
                .into(),
            values,
            nulls: None,
        }))],
    )
    .unwrap();
    let pool = MemoryPool::new(64 << 20);
    let agg = HashAggExec::new(
        vec![col("k")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output,
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    let mut state = agg.new_driver_state();
    let mut driver = MemoryReservation::new(Some(pool.clone()), "dictionary benchmark");
    let start = Instant::now();
    for _ in 0..BATCHES {
        agg.ingest_driver_batch(&mut state, &batch, Some(&mut driver))
            .unwrap();
        let (private, slabs) = state.memory_breakdown();
        driver.resize_state(private, slabs).unwrap();
    }
    let elapsed = start.elapsed();
    let out = agg.finalize_parallel(vec![state], 1, ROWS).unwrap();
    let mut counts = std::collections::HashMap::new();
    for batch in out {
        for row in 0..batch.num_rows {
            assert!(
                counts
                    .insert(
                        batch.column(0).get_scalar(row),
                        batch.column(1).get_scalar(row)
                    )
                    .is_none()
            );
        }
    }
    assert_eq!(counts.len(), keys.len());
    for (index, key) in keys.iter().enumerate() {
        let n = (ROWS / keys.len() + usize::from(index < ROWS % keys.len())) * BATCHES;
        assert_eq!(counts[key], ScalarValue::Int64(n as i64));
    }
    println!(
        "{} rows, {:.3} ns/row, {} peak reserved bytes",
        ROWS * BATCHES,
        elapsed.as_secs_f64() * 1e9 / (ROWS * BATCHES) as f64,
        pool.peak_bytes()
    );
}
