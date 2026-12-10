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

mod assemble;
mod build;
mod filter;
pub(crate) mod lookup;
mod probe;
pub(crate) mod spill;
#[cfg(test)]
mod tests;

use std::mem::MaybeUninit;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

pub(crate) use assemble::take_with_null_sentinel;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use lookup::Lookup;
use parking_lot::Mutex;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::pool::MorselThreadPool;

pub(super) const EMPTY_BUCKET: u32 = u32::MAX;
pub(super) const NULL_ROW_SENTINEL: u32 = u32::MAX;
pub(super) const PARALLEL_INIT_MIN_ELEMS: usize = 65_536;
pub(super) const DEFAULT_RF_MEMORY_BUDGET_BYTES: usize = 128 * 1024 * 1024;
pub(crate) const RF_MAX_SELECTIVITY: f64 = 0.90;
pub(crate) const RF_DEFAULT_SELECTIVITY: f64 = 0.25;

pub(crate) fn rf_memory_budget_from_pool(pool: Option<&Arc<MemoryPool>>) -> usize {
    match pool.filter(|p| p.is_bounded()).map(|p| p.limit_bytes()) {
        Some(limit) => (limit / 32).clamp(256 * 1024, 512 * 1024 * 1024),
        None => DEFAULT_RF_MEMORY_BUDGET_BYTES,
    }
}

/// Optional probe-side membership must leave working space for the build scan.
pub(crate) fn membership_budget(pool: Option<&Arc<MemoryPool>>, retained: usize) -> usize {
    rf_memory_budget_from_pool(pool)
        .saturating_sub(retained)
        .min(pool.map_or(usize::MAX, |p| p.available_bytes() / 4))
}

pub(super) fn direct_memory_budget_from_pool(pool: Option<&Arc<MemoryPool>>) -> usize {
    match pool.filter(|p| p.is_bounded()) {
        // Lookup checks key density and reserves space for duplicate links before allocation.
        Some(p) => p.available_bytes() / 2,
        None => lookup::DEFAULT_MAX_DIRECT_BYTES,
    }
}

pub(super) use goose_ir::hash::hash_u64;

/// Outer joins emit unmatched build rows and right semi joins emit matched build
/// rows after every probe row has been seen, so each tracks a flag per build row.
pub(crate) fn emits_build_after_probe(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Right | JoinType::Full | JoinType::RightSemi
    )
}

pub(super) fn hash_bucket_count(rows: usize) -> exn::Result<usize, ExecError> {
    rows.checked_mul(2)
        .and_then(|count| count.max(16).checked_next_power_of_two())
        .ok_or_else(|| exn::Exn::new(ExecError::overflow("Hash join bucket count overflow")))
}

/// Allocate `len` bucket slots initialized to `EMPTY_BUCKET`. Large tables fill
/// disjoint chunks across `workers` so page faults and writes run in parallel
/// without single-threaded pre-zeroing.
pub(super) fn alloc_empty_buckets(len: usize, workers: usize) -> Vec<u32> {
    if workers <= 1 || len < PARALLEL_INIT_MIN_ELEMS {
        return vec![EMPTY_BUCKET; len];
    }
    let mut buckets = Vec::<u32>::with_capacity(len);
    let chunk = len.div_ceil(workers);
    let pieces: Vec<_> = buckets.spare_capacity_mut()[..len]
        .chunks_mut(chunk)
        .map(Mutex::new)
        .collect();
    MorselThreadPool::global().scope(pieces.len(), &|i| {
        pieces[i].lock().fill(MaybeUninit::new(EMPTY_BUCKET));
    });
    // SAFETY: Every element in `0..len` belongs to one disjoint chunk in `pieces`
    // and was initialized to `EMPTY_BUCKET` before `scope` returned.
    unsafe {
        buckets.set_len(len);
    }
    buckets
}

pub(super) enum DirectIntKey<'a> {
    I32(&'a [i32], Option<&'a Bitmap>),
    I64(&'a [i64], Option<&'a Bitmap>),
}

impl<'a> DirectIntKey<'a> {
    pub(super) fn from_flat(flat: &'a FlatVector, build_dt: &DataType) -> Option<Self> {
        match (flat, build_dt) {
            (FlatVector::Int32 { values, nulls }, DataType::Int32)
            | (FlatVector::Date32 { values, nulls }, DataType::Date32)
            | (FlatVector::Int32 { values, nulls }, DataType::Int64) => {
                Some(Self::I32(values.as_slice(), nulls.as_ref()))
            }
            (FlatVector::Int64 { values, nulls }, DataType::Int64)
            | (FlatVector::TimestampMicros { values, nulls }, DataType::TimestampMicros)
            | (FlatVector::Int64 { values, nulls }, DataType::Int32) => {
                Some(Self::I64(values.as_slice(), nulls.as_ref()))
            }
            _ => None,
        }
    }
}

/// Reusable per-driver scratch buffers for `HashJoinTable::probe_with_scratch`,
/// avoiding per-batch heap allocations across streaming pipeline iterations.
#[derive(Default)]
pub struct JoinProbeScratch {
    pub out_probe_indices: Vec<u32>,
    pub out_build_indices: Vec<u32>,
    pub probe_hashes: Vec<u64>,
    pub packed_wide: Vec<u128>,
}

/// Parameters describing a single `HashJoinTable::probe_with_scratch` invocation.
pub(crate) struct ProbeSpec<'a> {
    pub(crate) probe_keys: &'a [Expr],
    pub(crate) residual_filter: Option<&'a Expr>,
    pub(crate) output_schema: &'a Arc<Schema>,
    pub(crate) output_projection: Option<&'a (Vec<usize>, Vec<usize>)>,
    pub(crate) batch_size: usize,
}

/// Compact, lock-free read-only join index backed by `Lookup` (supporting direct-mapped
/// integer keys, hashed packed 64/128-bit keys, and generic multi-column / string keys).
pub struct HashJoinTable {
    pub build_batch: RowVector,
    pub right_col_map: Option<Vec<usize>>,
    pub(super) index: Option<Lookup>,
    pub(super) rf_reservation: Mutex<MemoryReservation>,
    pub(super) rf_pool: Option<Arc<MemoryPool>>,
    pub(super) build_key_col: Option<usize>,
    pub matched_build: Vec<AtomicBool>,
    pub(super) drivers: usize,
    pub(super) rf_memory_budget: usize,
    pub join_type: JoinType,
    pub metrics: Arc<OperatorMetrics>,
    pub(super) _reservation: MemoryReservation,
}

impl HashJoinTable {
    #[cfg(test)]
    pub(crate) fn build_pool_limit(&self) -> usize {
        self._reservation.pool().unwrap().limit_bytes()
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        self._reservation
            .bytes()
            .saturating_add(self.rf_reservation.lock().bytes())
    }

    /// A spillable build has its own child pool for both payload and filter state.
    pub(crate) fn pool_charge(&self) -> usize {
        self.rf_pool
            .as_ref()
            .map_or(usize::MAX, |p| p.reserved_bytes())
    }
}
