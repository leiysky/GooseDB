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

//! Native `.goose` file decoding: superblock slots, catalog, stripes, pages, and statistics.

use std::sync::Arc;
use std::sync::OnceLock;

use goose_io::credentials::StorageCredentials;
use goose_io::GooseDb;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::fixtures::TestDir;

/// Rows per seed table: enough for several pages and dictionary candidates, small enough to keep
/// one smoke case well under a millisecond of decoding.
const SEED_ROWS: usize = 300;
/// Morsels read per table, bounding work when a corrupt catalog declares many stripes.
const MAX_MORSELS: usize = 16;
const BATCH_ROWS: usize = 1024;

/// Writes `data` to a fresh file and reads every table, statistic, and morsel it declares.
pub fn fuzz_once(data: &[u8]) {
    let dir = TestDir::new("fuzz-goose");
    let path = dir.join("input.goose");
    std::fs::write(&path, data).expect("write fuzz input");
    read_all(&path.to_string_lossy());
}

fn read_all(location: &str) {
    let Ok(db) = GooseDb::inspect_location(location, StorageCredentials::default()) else {
        return;
    };
    let _ = db.storage_stats();
    let Ok(tables) = db.tables() else {
        return;
    };
    for (name, schema) in tables {
        let _ = db.table_sort_keys(&name);
        let Ok(source) = db.open_table(name.clone(), Some(&name)) else {
            continue;
        };
        assert_eq!(source.schema(), &schema);
        let _ = source.prepare_statistics();
        let _ = source.estimated_row_count();
        for field in &schema.fields {
            let _ = source.column_stats(&field.name);
            let _ = source.integer_bounds(&field.name);
            let _ = source.distinct_estimate(&field.name);
        }
        let Ok((morsels, _)) = source.plan_morsels(None, &[], BATCH_ROWS) else {
            continue;
        };
        for morsel in morsels.iter().take(MAX_MORSELS) {
            if let Ok(batches) = source.read_morsel(morsel, BATCH_ROWS) {
                for batch in batches {
                    assert_eq!(batch.columns.len(), schema.len());
                    for row in batch.active_indices().take(4) {
                        let _ = batch.get_row(row);
                    }
                }
            }
        }
    }
}

/// A valid two-table database with nullable fixed-width, string, decimal, and temporal columns.
pub fn corpus() -> Vec<Vec<u8>> {
    static SEED: OnceLock<Vec<u8>> = OnceLock::new();
    let seed = SEED.get_or_init(|| {
        let dir = TestDir::new("fuzz-goose-seed");
        let path = dir.join("seed.goose");
        let (schema, batch) = seed_batch();
        GooseDb::append_batches(&path, "events", &schema, std::slice::from_ref(&batch))
            .expect("write seed table");
        GooseDb::append_batches(&path, "copy", &schema, &[batch]).expect("write second table");
        std::fs::read(&path).expect("read seed database")
    });
    vec![seed.clone(), seed[..seed.len() / 2].to_vec()]
}

/// Nullable columns of the types the native file and wire chunk encoders specialize.
pub(super) fn seed_batch() -> (Schema, RowVector) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("small", DataType::Int8, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("score", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new("day", DataType::Date32, true),
        Field::new("amount", DataType::Decimal(18, 2), true),
    ]);
    let rows = 0..SEED_ROWS as i64;
    let nullable = |row: i64, data_type: DataType, value: ScalarValue| {
        if row % 7 == 3 {
            ScalarValue::Null(data_type)
        } else {
            value
        }
    };
    let columns: [(DataType, Vec<ScalarValue>); 7] = [
        (
            DataType::Int64,
            rows.clone().map(ScalarValue::Int64).collect(),
        ),
        (
            DataType::Int8,
            rows.clone()
                .map(|r| nullable(r, DataType::Int8, ScalarValue::Int8((r % 256 - 128) as i8)))
                .collect(),
        ),
        (
            DataType::Utf8,
            rows.clone()
                .map(|r| {
                    let text = ["héllo", "日本語", "", "goose"][(r % 4) as usize];
                    nullable(
                        r,
                        DataType::Utf8,
                        ScalarValue::Utf8(format!("{text}{}", r % 10)),
                    )
                })
                .collect(),
        ),
        (
            DataType::Float64,
            rows.clone()
                .map(|r| {
                    let value = [f64::NAN, -0.0, f64::INFINITY, r as f64 / 3.0][(r % 4) as usize];
                    nullable(r, DataType::Float64, ScalarValue::Float64(value))
                })
                .collect(),
        ),
        (
            DataType::Boolean,
            rows.clone()
                .map(|r| nullable(r, DataType::Boolean, ScalarValue::Boolean(r % 3 == 0)))
                .collect(),
        ),
        (
            DataType::Date32,
            rows.clone()
                .map(|r| {
                    nullable(
                        r,
                        DataType::Date32,
                        ScalarValue::Date32(r as i32 * 97 - 10_000),
                    )
                })
                .collect(),
        ),
        (
            DataType::Decimal(18, 2),
            rows.map(|r| {
                nullable(
                    r,
                    DataType::Decimal(18, 2),
                    ScalarValue::Decimal128(i128::from(r) * 12_345 - 1_000_000, 18, 2),
                )
            })
            .collect(),
        ),
    ];
    let vectors = columns
        .iter()
        .map(|(data_type, values)| {
            Arc::new(Vector::from_scalars(data_type, values).expect("seed column"))
        })
        .collect();
    let batch = RowVector::new(Arc::new(schema.clone()), vectors).expect("seed batch");
    (schema, batch)
}
