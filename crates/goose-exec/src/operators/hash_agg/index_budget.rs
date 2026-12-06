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

//! Admit a slot replacement before any group in the input batch is accumulated.
//! An upper bound skips the lookup pass whenever all incoming rows could fit.
use std::sync::Arc;

use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use super::adaptive::AdaptiveState;
use super::adaptive::DriverAggState;
use super::table::AggHashTable;
use super::table::GroupKeyStore;
use super::table::KeyColReader;
use super::table::ResolvedKeyVec;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;

// A batch can rehash several times. Reserve the largest simultaneous old/new pair,
// then keep only actual slot growth. Optional early growth charges its own delta.
pub(super) struct SlotCredit {
    pub(super) charge: MemoryReservation,
    old_slots: usize,
    old_charge: usize,
}

impl SlotCredit {
    pub(super) fn settle(
        mut self,
        state: &DriverAggState,
        retained: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        fn bytes<K: GroupKeyStore>(state: &AdaptiveState<K>) -> usize {
            tables(state)
                .iter()
                .map(|t| size_of_val(t.slots.as_slice()))
                .sum()
        }
        let slots = match state {
            DriverAggState::Row(s) => bytes(s),
            DriverAggState::I64(s) => bytes(s),
            DriverAggState::Utf8(s) => bytes(s),
            _ => unreachable!("only adaptive tables borrow slot credit"),
        };
        let growth = slots - self.old_slots;
        let optional = retained.bytes() - self.old_charge;
        let mandatory = growth.saturating_sub(optional);
        debug_assert!(mandatory <= self.charge.bytes());
        retained.take_charge(&mut self.charge, mandatory)
    }
}

fn tables<K: GroupKeyStore>(state: &AdaptiveState<K>) -> &[AggHashTable<K>] {
    match state {
        AdaptiveState::Local { table, .. } => std::slice::from_ref(table),
        AdaptiveState::Partitioned { partitions, .. } => partitions,
    }
}

pub(super) fn admit(
    state: &mut DriverAggState,
    columns: &[Arc<Vector>],
    batch: &RowVector,
    charge: Option<&mut MemoryReservation>,
) -> exn::Result<Option<SlotCredit>, ExecError> {
    let Some(charge) = charge.filter(|r| r.pool().is_some()) else {
        return Ok(None);
    };
    match state {
        DriverAggState::Row(s) => admit_table(s, columns, batch, charge),
        DriverAggState::I64(s) => admit_table(s, columns, batch, charge),
        DriverAggState::Utf8(s) => admit_table(s, columns, batch, charge),
        _ => Ok(None),
    }
}

fn admit_table<K: GroupKeyStore>(
    state: &mut AdaptiveState<K>,
    columns: &[Arc<Vector>],
    batch: &RowVector,
    charge: &mut MemoryReservation,
) -> exn::Result<Option<SlotCredit>, ExecError> {
    let tables = tables(state);
    let rows = batch.active_rows();
    let count = columns.iter().fold(1usize, |product, col| {
        let domain = match col.as_ref() {
            Vector::Dictionary(d) => d.values.len() + usize::from(d.nulls.is_some()),
            Vector::Constant(_) => 1,
            Vector::Flat(_) => rows,
        };
        product.saturating_mul(domain).min(rows)
    });
    let mut peak = 0usize;
    for table in tables {
        if table.needs_slots(count) {
            let cap = table.slot_target(count);
            peak = peak.saturating_add((cap + cap / 2 - table.slots.len()) * size_of::<u32>());
        }
    }
    if peak == 0 {
        return Ok(None);
    }
    let old_slots = tables.iter().map(|t| size_of_val(t.slots.as_slice())).sum();
    if old_slots > charge.bytes() {
        charge.try_resize(old_slots)?;
    }
    let mut credit = MemoryReservation::new(charge.pool().cloned(), "HashAggBatchSlots");
    // Leave room for the native sparse-row index as well. Transfer its charge
    // before the kernel starts so the speculative reservation cannot starve it.
    if batch
        .selection
        .as_ref()
        .is_some_and(|s| !s.is_all_selected())
    {
        peak = peak.saturating_add(rows * size_of::<usize>());
    }
    if credit.try_grow(peak).is_ok() {
        return Ok(Some(SlotCredit {
            charge: credit,
            old_slots,
            old_charge: charge.bytes(),
        }));
    }

    // Under pressure admit only genuinely new keys. Leave native dictionary
    // code-to-group scratch intact so retry and ordinary hits can reuse it.
    let num_rows = batch.num_rows;
    let all = SelectivityVector::all(num_rows);
    let rows = batch.selection.as_ref().unwrap_or(&all);
    let inputs: Vec<_> = columns
        .iter()
        .map(|c| ResolvedKeyVec::from_vector(c))
        .collect();
    let readers: Vec<_> = inputs.iter().map(ResolvedKeyVec::as_reader).collect();
    let mut hashes = vec![0; num_rows];
    for (i, col) in columns.iter().enumerate() {
        goose_vector::hash_key_column(col, &mut hashes, i, columns.len());
    }
    match state {
        AdaptiveState::Local { table, .. } => {
            let mut misses: Vec<_> = rows
                .iter_selected()
                .filter(|&r| missing(table, columns, &readers, hashes[r], r))
                .collect();
            let additional = new_groups(table, &readers, &hashes, &mut misses);
            drop(misses);
            table.admit_groups(additional, charge)?;
        }
        AdaptiveState::Partitioned {
            partitions,
            part_rows,
            ..
        } => {
            for bucket in part_rows.iter_mut() {
                bucket.clear();
            }
            for r in rows.iter_selected() {
                let p = if K::SEPARATE_NULL && columns[0].is_null(r) {
                    0
                } else {
                    (hashes[r] >> 48) as usize & (partitions.len() - 1)
                };
                part_rows[p].push(r);
            }
            for (table, selected) in partitions.iter_mut().zip(part_rows) {
                if table.needs_slots(selected.len()) {
                    selected.retain(|&r| missing(table, columns, &readers, hashes[r], r));
                    let additional = new_groups(table, &readers, &hashes, selected);
                    table.admit_groups(additional, charge)?;
                }
            }
        }
    }
    Ok(None)
}

fn missing<K: GroupKeyStore>(
    table: &AggHashTable<K>,
    columns: &[Arc<Vector>],
    readers: &[KeyColReader<'_>],
    hash: u64,
    row: usize,
) -> bool {
    !(K::SEPARATE_NULL && columns[0].is_null(row)
        || table.contains_key(hash, |gid| table.keys.equals_input(gid, readers, row)))
}

fn new_groups<K: GroupKeyStore>(
    table: &AggHashTable<K>,
    readers: &[KeyColReader<'_>],
    hashes: &[u64],
    misses: &mut [usize],
) -> usize {
    if !table.needs_slots(misses.len()) {
        return 0;
    }
    misses.sort_unstable_by_key(|&r| hashes[r]);
    let mut additional = 0;
    for bucket in misses.chunk_by_mut(|a, b| hashes[*a] == hashes[*b]) {
        let mut unique = 1;
        for i in 1..bucket.len() {
            let row = bucket[i];
            if !bucket[..unique]
                .iter()
                .any(|&r| readers.iter().all(|c| equal_rows(c, row, r)))
            {
                bucket.swap(unique, i);
                unique += 1;
            }
        }
        additional += unique;
    }
    additional
}

fn equal_rows(reader: &KeyColReader<'_>, a: usize, b: usize) -> bool {
    match reader {
        KeyColReader::Const(_) => true,
        KeyColReader::Utf8 {
            views,
            buffers,
            nulls,
        } => {
            match (
                nulls.is_none_or(|n| n.is_set(a)),
                nulls.is_none_or(|n| n.is_set(b)),
            ) {
                (true, true) => views[a].as_bytes(buffers) == views[b].as_bytes(buffers),
                (left, right) => left == right,
            }
        }
        KeyColReader::Variant {
            slices,
            arena,
            nulls,
        } => {
            match (
                nulls.is_none_or(|n| n.is_set(a)),
                nulls.is_none_or(|n| n.is_set(b)),
            ) {
                (true, true) => slices[a].as_variant(arena) == slices[b].as_variant(arena),
                (left, right) => left == right,
            }
        }
        fixed => fixed.word(a) == fixed.word(b),
    }
}
