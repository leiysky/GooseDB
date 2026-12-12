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

//! Lock-free two-phase radix-partitioned hash aggregation.
//!
//! Each driver begins in an unpartitioned L1/L2-resident `Local` hash table. Once a driver
//! exceeds its byte-budget-derived local group threshold (and the radix-vs-partitioned
//! memory-traffic cost model favors staging over D-way merge), it preserves its small `Local`
//! table and switches to lock-free thread-local radix scatter across a dynamic power-of-two
//! number of columnar partition buffers.
//!
//! During `finalize_parallel`, the partitions are transposed by pointer ownership and
//! processed completely independently: each partition is aggregated in a single pass on one
//! core (zero mutexes, zero cross-core cache-line migration, zero D-way hash table merge),
//! emitted immediately, and dropped to keep peak memory low.

mod finalize;
mod stage;

use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableMap;
use goose_ir::hash::TableSet;
use goose_vector::BinaryView;
use goose_vector::ColumnBuilder;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

pub(super) use self::finalize::*;
pub(super) use self::stage::*;
use super::adaptive::AdaptiveState;
use super::adaptive::DriverAggState;
use super::adaptive::run_partition_merge_tasks;
use super::adaptive::scatter_partition_rows;
use super::packed;
use super::slot::AggSpec;
use super::slot::ColumnarAccs;
use super::slot::HashAggMode;
use super::table::AggHashTable;
use super::table::GenericAggTable;
use super::table::GroupKeyStore;
use super::table::I64AggTable;
use super::table::I64KeyStore;
use super::table::KeyColReader;
use super::table::ResolvedKeyVec;
use super::table::RowKeyStore;
use super::table::StoredKeyCol;
use super::table::StringArena;
use super::table::Utf8AggTable;
use super::table::Utf8KeyStore;
use super::table::build_nulls_from_u8;
use super::table::push_null_flag;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;

/// Computes the power-of-two radix partition count dynamically from `num_drivers`,
/// estimated staged row width, and any configured query `memory_limit_bytes`.
pub(super) fn compute_radix_partitions(
    num_drivers: usize,
    bytes_per_row: usize,
    memory_limit_bytes: Option<usize>,
) -> usize {
    let d = num_drivers.max(1);
    let mut parts = d.saturating_mul(16).next_power_of_two().clamp(32, 512);
    if let Some(limit) = memory_limit_bytes.filter(|&l| l < usize::MAX) {
        let per_part_overhead = bytes_per_row.max(16).saturating_mul(16).saturating_add(256);
        let budget = limit / 8;
        while parts > 4 && d.saturating_mul(parts).saturating_mul(per_part_overhead) > budget {
            parts >>= 1;
        }
    }
    parts
}

/// Saved pre-aggregated tables retained when a driver switches into lock-free radix scatter.
pub(super) enum SavedLocal {
    I64(Vec<I64AggTable>),
    Utf8(Vec<Utf8AggTable>),
    Row(Vec<GenericAggTable>),
}

/// Bounded L2-resident per-driver pre-aggregation table that periodically flushes partial
/// states directly into a 256-way `DriverRadixStage` (`final_stage = true`).
pub(super) enum PreAggBuffer {
    I64(AdaptiveState<I64KeyStore>),
    Utf8(AdaptiveState<Utf8KeyStore>),
    Row(AdaptiveState<RowKeyStore>),
}

macro_rules! on_preagg {
    ($buf:expr, $s:ident => $body:expr) => {
        match $buf {
            PreAggBuffer::I64($s) => $body,
            PreAggBuffer::Utf8($s) => $body,
            PreAggBuffer::Row($s) => $body,
        }
    };
}

impl PreAggBuffer {
    pub(super) fn num_groups(&self) -> usize {
        on_preagg!(self, s => match s {
            AdaptiveState::Local { table, .. } => table.num_groups,
            AdaptiveState::Partitioned { .. } => unreachable!("PreAggBuffer stays Local"),
        })
    }

    pub(super) fn has_groups(&self) -> bool {
        on_preagg!(self, s => s.has_groups())
    }

    pub(super) fn approx_memory_bytes(&self) -> usize {
        on_preagg!(self, s => s.approx_memory_bytes())
    }

    pub(super) fn approx_memory_bytes_dedup(&self, slabs: &mut SharedSlabs) -> usize {
        on_preagg!(self, s => s.approx_memory_bytes_dedup(slabs))
    }

    pub(super) fn flush_into_stage(
        &mut self,
        stage: &mut DriverRadixStage,
        init_cap: usize,
    ) -> exn::Result<usize, ExecError> {
        on_preagg!(self, s => match s {
            AdaptiveState::Local { table, .. } => {
                if table.num_groups == 0 {
                    return Ok(0);
                }
                let specs = Arc::clone(&table.accs.specs);
                let fresh = AggHashTable::with_config(&table.keys.config(), specs, init_cap);
                let full = std::mem::replace(table, fresh);
                flush_table_into_stage(full, stage)
            }
            AdaptiveState::Partitioned { .. } => unreachable!("PreAggBuffer stays Local"),
        })
    }

    pub(super) fn spill_partials(
        self,
        schema: &Arc<Schema>,
        batch_size: usize,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        on_preagg!(self, s => match s {
            AdaptiveState::Local { table, .. } => {
                if table.num_groups > 0 {
                    table.emit_batches_with(schema, &HashAggMode::Partial, batch_size, &mut emit)?;
                }
                Ok(())
            }
            AdaptiveState::Partitioned { .. } => unreachable!("PreAggBuffer stays Local"),
        })
    }
}

fn flush_table_into_stage<K: GroupKeyStore>(
    mut table: AggHashTable<K>,
    stage: &mut DriverRadixStage,
) -> exn::Result<usize, ExecError> {
    let total = table.num_groups;
    if total == 0 {
        return Ok(0);
    }
    let backing = table.keys.prepare_emit();
    let key_vecs = table.keys.emit_keys(0, total, &backing);
    let partial_cols = table.accs.emit_columns(0, total, HashAggMode::Partial)?;
    let arg_vecs: Vec<Option<Arc<Vector>>> = partial_cols.into_iter().map(Some).collect();
    stage.hash_buf.clear();
    stage.hash_buf.reserve(total);
    for gid in 0..total {
        stage.hash_buf.push(table.keys.hash_at(&table.hashes, gid));
    }
    stage.scatter_batch(&key_vecs, &arg_vecs, &[], total)?;
    Ok(total)
}

macro_rules! on_saved {
    ($saved:expr, $t:ident => $body:expr) => {
        match $saved {
            SavedLocal::I64($t) => $body,
            SavedLocal::Utf8($t) => $body,
            SavedLocal::Row($t) => $body,
        }
    };
}
pub(super) use on_saved;

impl SavedLocal {
    pub(super) fn approx_memory_bytes(&self) -> usize {
        on_saved!(self, ts => ts
            .iter()
            .fold(0usize, |n, t| n.saturating_add(t.approx_memory_bytes())))
    }

    pub(super) fn approx_memory_bytes_dedup(&self, slabs: &mut SharedSlabs) -> usize {
        on_saved!(self, ts => ts
            .iter()
            .fold(0usize, |n, t| n.saturating_add(t.approx_memory_bytes_dedup(slabs))))
    }

    pub(super) fn has_groups(&self) -> bool {
        on_saved!(self, ts => ts.iter().any(|t| t.num_groups > 0))
    }
}

/// Computes the staging argument column data types for `DriverRadixStage`.
pub(super) fn compute_arg_types(
    specs: &[AggSpec],
    final_stage: bool,
    input_schema: &Schema,
    num_keys: usize,
) -> Vec<Option<DataType>> {
    if final_stage {
        input_schema.fields[num_keys..]
            .iter()
            .map(|f| Some(f.data_type.clone()))
            .collect()
    } else {
        specs
            .iter()
            .map(|spec| spec.arg_expr.as_ref().map(|_| spec.input_type.clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scatter_scratch_and_consumed_pieces_release_their_driver_charge() {
        let pool = MemoryPool::unbounded();
        let mut charge = MemoryReservation::new(Some(pool.clone()), "RadixDriver");
        let saved = SavedLocal::I64(vec![I64AggTable::with_config(
            &DataType::Int64,
            Arc::default(),
            16,
        )]);
        let mut stage = DriverRadixStage::new(saved, 0, &[DataType::Int64], &[], false, 2);
        let data = (0..256)
            .map(goose_ir::ScalarValue::Int64)
            .collect::<Vec<_>>();
        let keys = Arc::new(Vector::from_scalars(&DataType::Int64, &data).unwrap());
        stage.hash_buf.resize(keys.len(), 0);
        goose_vector::hash_vector(&keys, &mut stage.hash_buf, false);
        stage.scatter_batch(&[keys], &[], &[], data.len()).unwrap();
        charge.try_grow(stage.approx_memory_bytes()).unwrap();
        let phase_one = pool.reserved_bytes();
        stage.finish_ingest(&mut charge).unwrap();
        let phase_two = pool.reserved_bytes();
        assert!(phase_two < phase_one);
        let pieces = stage.into_pieces().collect::<Vec<_>>();
        assert_eq!(pieces.len(), 2);
        assert_eq!(pool.reserved_bytes(), phase_two);
        for (_, piece) in pieces {
            let live = pool.reserved_bytes();
            let bytes = piece.part.allocated_bytes();
            assert!(bytes > 0);
            drop(piece);
            assert_eq!(pool.reserved_bytes(), live - bytes);
        }
        assert_eq!(pool.reserved_bytes(), charge.bytes());
        drop(charge);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
