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

use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::Vector;

use super::super::stage_layout::Layouts;
use super::*;
use crate::planner::properties::Distribution;
use crate::planner::PhysicalPlan as P;
pub(super) type Row = Vec<ScalarValue>;

pub(super) fn rows(batches: &[RowVector]) -> Vec<Row> {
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
pub(super) fn install(
    local: &LocalStages<'_>,
    layouts: &Layouts,
    schema: &Schema,
    input: &[Row],
    part: &Partitioning,
) -> P {
    let id = local.state.next_exchange.fetch_add(1, Ordering::Relaxed);
    let source = P::ExchangeSource {
        exchange_id: id,
        schema: schema.clone(),
        has_filter_or_reduction: false,
        estimated_base_rows: None,
    };
    layouts.publish(id, part, &source, Distribution::Any);
    if *part == Partitioning::Broadcast {
        local.state.replicated.lock().insert(id);
    }
    if *part == Partitioning::Single {
        local.state.single.lock().insert(id);
    }
    let rr = Default::default();
    let mut inboxes = local.inboxes.lock();
    for (row_id, row) in input.iter().enumerate() {
        let columns = row
            .iter()
            .map(|v| Arc::new(Vector::new_constant(v.clone(), 1)))
            .collect();
        let batch = RowVector::new(Arc::new(schema.clone()), columns).unwrap();
        let destinations = partition_batch(batch, part, local.workers, &rr).unwrap();
        let mut seen = vec![false; local.workers];
        for (worker, batch) in destinations {
            assert!(
                !std::mem::replace(&mut seen[worker], true),
                "duplicate input replica ({row_id}, {worker})"
            );
            inboxes.entry((worker, id)).or_default().push(batch);
        }
        let expected = if *part == Partitioning::Broadcast {
            local.workers
        } else {
            1
        };
        assert_eq!(
            seen.into_iter().filter(|v| *v).count(),
            expected,
            "input row {row_id}"
        );
    }
    source
}

pub(super) fn with_workers<T>(
    workers: usize,
    config: &ExecutionConfig,
    reject_repairs: bool,
    test: impl FnOnce(&LocalStages<'_>, &Layouts) -> T,
) -> T {
    let catalog = HashMap::new();
    let state = StageExchanges::new(&catalog, None);
    let mut layouts = Layouts::new(None, 1);
    layouts.reject = reject_repairs;
    test(
        &LocalStages {
            execution: 1,
            workers,
            state: &state,
            config,
            inboxes: Default::default(),
            output: None,
        },
        &layouts,
    )
}
