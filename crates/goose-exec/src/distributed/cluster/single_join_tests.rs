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

use goose_ir::col;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::Vector;

use super::*;
use crate::planner::PhysicalPlan as P;

type Row = Vec<ScalarValue>;

fn rows(batches: &[RowVector]) -> Vec<Row> {
    batches
        .iter()
        .flat_map(|batch| {
            batch.active_indices().map(|i| {
                batch
                    .columns
                    .iter()
                    .map(|column| column.get_scalar(i))
                    .collect()
            })
        })
        .collect()
}

// Install the real exchange output at its physical reader. Keep row and replica
// identities outside the schema so they cannot change DISTINCT or join semantics.
fn install(local: &LocalStages<'_>, schema: &Schema, input: &[Row], part: &Partitioning) -> P {
    let id = local.state.next_exchange.fetch_add(1, Ordering::Relaxed);

    let source = P::ExchangeSource {
        exchange_id: id,
        schema: schema.clone(),
        has_filter_or_reduction: false,
        estimated_base_rows: None,
    };

    if *part == Partitioning::Single {
        local.state.single.lock().insert(id);
    }
    if *part == Partitioning::Broadcast {
        local.state.replicated.lock().insert(id);
    }
    let rr = Default::default();
    let mut inboxes = local.inboxes.lock();
    for row in input {
        let columns = row
            .iter()
            .map(|v| Arc::new(Vector::new_constant(v.clone(), 1)))
            .collect();
        let batch = RowVector::new(Arc::new(schema.clone()), columns).unwrap();
        for (worker, batch) in partition_batch(batch, part, local.workers, &rr).unwrap() {
            inboxes.entry((worker, id)).or_default().push(batch);
        }
    }
    source
}

fn with_workers<T>(workers: usize, test: impl FnOnce(&LocalStages<'_>) -> T) -> T {
    let catalog = HashMap::new();
    let config = ExecutionConfig::default();
    let state = StageExchanges::new(&catalog, None);

    test(&LocalStages {
        execution: 1,
        workers,
        state: &state,
        config: &config,
        inboxes: Default::default(),
        output: None,
    })
}

#[test]
fn single_and_sharded_join_preserves_every_matching_row() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("id", DataType::Int32, false),
    ]);
    let row = |i| vec![ScalarValue::Int32(1), ScalarValue::Int32(i)];
    let sharded: Vec<_> = (0..4).map(row).collect();
    let mut observations = vec![];
    for single_on_left in [false, true] {
        with_workers(4, |local| {
            let single = install(local, &schema, &[row(99)], &Partitioning::Single);
            let shards = install(local, &schema, &sharded, &Partitioning::RoundRobin(4));
            let (left, right, projection) = if single_on_left {
                (single, shards, (vec![], vec![0, 1]))
            } else {
                (shards, single, (vec![0, 1], vec![]))
            };
            let plan = P::HashJoin {
                left: Box::new(left),
                right: Box::new(right),
                join_type: JoinType::Inner,
                on: vec![(col("k"), col("k"))],
                filter: None,
                null_equals_null: vec![],
                build_side: Default::default(),
                schema: schema.clone(),
                output_projection: Some(projection),
            };
            let mut actual = rows(&local.execute(&plan, None).unwrap().0);
            actual.sort();
            observations.push(actual);
        })
    }
    assert_eq!(observations, [sharded.clone(), sharded]);
}

#[test]
fn mixed_join_layouts_preserve_matches_and_unmatched_rows() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("id", DataType::Int32, false),
    ]);
    let row = |k, id| vec![ScalarValue::Int32(k), ScalarValue::Int32(id)];
    let singleton = [row(1, 99), row(3, 88)];
    let shards = [row(1, 0), row(1, 1), row(1, 2), row(2, 3)];
    for kind in [
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        for single_left in [true, false] {
            let execute = |workers, peer: Partitioning| {
                with_workers(workers, |local| {
                    let single = install(local, &schema, &singleton, &Partitioning::Single);
                    let other = install(local, &schema, &shards, &peer);
                    let (left, right) = if single_left {
                        (single, other)
                    } else {
                        (other, single)
                    };
                    let fields =
                        kind.output_columns(schema.fields.clone(), schema.fields.clone(), |f| {
                            f.nullable = true
                        });
                    let plan = P::HashJoin {
                        left: Box::new(left),
                        right: Box::new(right),
                        on: vec![(col("k"), col("k"))],
                        join_type: kind,
                        filter: None,
                        null_equals_null: vec![],
                        build_side: Default::default(),
                        output_projection: None,
                        schema: Schema::new(fields),
                    };
                    let mut result = rows(&local.execute(&plan, None).unwrap().0);
                    result.sort();
                    result
                })
            };
            let expected = execute(1, Partitioning::Single);
            for peer in [
                Partitioning::RoundRobin(4),
                Partitioning::Hash(vec![col("k")], 4),
                Partitioning::Broadcast,
            ] {
                assert_eq!(
                    execute(4, peer.clone()),
                    expected,
                    "{kind:?} single_left={single_left} peer={peer:?}"
                );
            }
        }
    }
}
