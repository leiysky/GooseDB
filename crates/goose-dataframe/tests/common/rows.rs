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

use std::sync::Arc;

use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

pub fn batch_from_columns(schema: &Schema, cols: &[&[ScalarValue]], rows: usize) -> RowVector {
    assert_eq!(schema.fields.len(), cols.len());
    let vectors = schema
        .fields()
        .iter()
        .zip(cols)
        .map(|(field, values)| Arc::new(Vector::from_scalars(&field.data_type, values).unwrap()))
        .collect();
    RowVector::new_with_rows(Arc::new(schema.clone()), vectors, rows).unwrap()
}

pub fn rows_from_columns(schema: &Schema, cols: &[&[ScalarValue]]) -> RowVector {
    batch_from_columns(schema, cols, cols.first().map_or(0, |col| col.len()))
}

pub fn collect_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut rows = Vec::new();
    for b in batches {
        let c = b.compact();
        for r in 0..c.num_rows {
            rows.push(c.get_row(r));
        }
    }
    rows
}
