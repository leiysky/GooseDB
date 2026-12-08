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

//! Grouping strategy gating tests.

mod deferred_keys;
mod standard;
mod streaming;

use std::sync::Arc;

use goose_ir::col;
use goose_ir::DataType;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::metrics::OperatorMetrics;
use crate::operators::hash_join::HashJoinTable;

fn build_sparse_int64_join(
    build_schema: Schema,
    keys: &[i64],
    payload_col: Vector,
) -> Arc<HashJoinTable> {
    let key_vec = Vector::from_scalars(
        &DataType::Int64,
        &keys
            .iter()
            .copied()
            .map(ScalarValue::Int64)
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let batch = RowVector::new_with_rows(
        Arc::new(build_schema.clone()),
        vec![Arc::new(key_vec), Arc::new(payload_col)],
        keys.len(),
    )
    .unwrap();
    let table = HashJoinTable::build_with_input_charge(
        vec![batch],
        Arc::new(build_schema),
        &[col("o_orderkey")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_join(),
        1,
        None,
        None,
        &[false],
    )
    .unwrap();
    // Sparse Int64 keys force Storage::DomainU64 { layout: NarrowDomain::SingleInt }.
    assert_eq!(table.single_integer_key_col(), Some((0, DataType::Int64)));
    assert!(!table.unique_single_int_checked());
    Arc::new(table)
}
