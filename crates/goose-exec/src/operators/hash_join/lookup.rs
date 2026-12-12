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

//! Shared equijoin and correlated-domain lookup. Chains retain original build
//! row IDs so residual predicates and payload gathers see the same row.
use std::mem::MaybeUninit;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::DataType;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use parking_lot::Mutex;

mod pack;
#[cfg(test)]
mod tests;

use self::pack::*;
use super::alloc_empty_buckets;
use super::hash_bucket_count;
use super::hash_u64;
use super::EMPTY_BUCKET;
use super::PARALLEL_INIT_MIN_ELEMS;
use crate::error::ExecError;
use crate::pool::MorselThreadPool;

/// Default upper cap on direct-mapped integer bucket table bytes when query memory is unbounded.
pub(crate) const DEFAULT_MAX_DIRECT_BYTES: usize = 256 * 1024 * 1024;

enum Storage {
    All,
    Empty,
    Direct {
        min: i64,
        max: i64,
        distinct: usize,
    },
    IntBitset {
        min: i64,
        max: i64,
        dt: DataType,
        words: Arc<Vec<u64>>,
    },
    DomainU64 {
        values: Vec<u64>,
        layout: NarrowDomain,
    },
    DomainU128 {
        values: Vec<u128>,
        fields: Vec<DomainField>,
    },
    Generic(Vec<u64>),
}

impl Storage {
    fn bucket(&self, row: usize, slots: usize) -> usize {
        match self {
            Self::DomainU64 { values, .. } => hash_u64(values[row]) as usize & (slots - 1),
            Self::DomainU128 { values, .. } => hash_wide(values[row]) as usize & (slots - 1),
            Self::Generic(hashes) => hashes[row] as usize & (slots - 1),
            Self::All | Self::Empty | Self::Direct { .. } | Self::IntBitset { .. } => {
                unreachable!()
            }
        }
    }
}

pub(crate) struct Lookup {
    pub keys: Vec<FlatVector>,
    key_types: Vec<DataType>,
    null_equals_null: Vec<bool>,
    storage: Storage,
    buckets: Vec<u32>,
    next: Vec<u32>,
    rows: usize,
    unique_single_int: OnceLock<bool>,
}

#[derive(Default)]
pub(crate) struct KeyScratch {
    narrow: Vec<u64>,
    wide: Vec<u128>,
}

impl KeyScratch {
    pub(crate) fn buffers(&mut self) -> (&mut Vec<u64>, &mut Vec<u128>) {
        (&mut self.narrow, &mut self.wide)
    }
}

fn fill_chunks<T: Copy + Default + Send>(
    rows: usize,
    workers: usize,
    fill: impl Fn(usize, &mut [T]) + Sync,
) -> Vec<T> {
    let _phase = goose_ir::timeline::phase("fill lookup arrays");
    if workers <= 1 || rows < PARALLEL_INIT_MIN_ELEMS {
        let mut out = vec![T::default(); rows];
        fill(0, &mut out);
        return out;
    }
    let mut out = Vec::<T>::with_capacity(rows);
    let size = rows.div_ceil(workers);
    let parts: Vec<_> = out.spare_capacity_mut()[..rows]
        .chunks_mut(size)
        .map(Mutex::new)
        .collect();
    MorselThreadPool::global().scope(parts.len(), &|i| {
        let mut raw = parts[i].lock();
        raw.fill(MaybeUninit::new(T::default()));
        // SAFETY: Every element of `raw` was initialized to `T::default()` above.
        let slice =
            unsafe { std::slice::from_raw_parts_mut(raw.as_mut_ptr().cast::<T>(), raw.len()) };
        fill(i * size, slice);
    });
    // SAFETY: Every element in `0..rows` belongs to one disjoint chunk in `parts`
    // and was initialized before `scope` returned.
    unsafe {
        out.set_len(rows);
    }
    out
}

/// A direct slot identifies the full key. Unique builds need only a row id per slot;
/// duplicate builds additionally link matching row ids in insertion order.
fn build_direct<T: Copy + Sync + Into<i64>>(
    values: &[T],
    valid: Option<&Bitmap>,
    min: i64,
    slots: usize,
    workers: usize,
    valid_rows: usize,
) -> (Vec<u32>, Vec<u32>, usize) {
    // Scatter an injective domain in parallel. Uniqueness is established from
    // actual inserts. Rebuild collision chains in row order if a key repeats.
    let mut heads = if workers > 1 && slots >= valid_rows && values.len() >= 65536 {
        let _phase = goose_ir::timeline::phase("scatter direct keys");
        let mut buckets = alloc_empty_buckets(slots, workers);
        let inserted = {
            let heads = AtomicU32::from_mut_slice(&mut buckets);
            let chunk = values.len().div_ceil(workers);
            MorselThreadPool::global().map(workers, workers, |worker| {
                let start = worker * chunk;
                let mut count = 0;
                for (row, &value) in values.iter().enumerate().skip(start).take(chunk) {
                    if valid.is_none_or(|v| v.is_set(row)) {
                        let slot = value.into().wrapping_sub(min) as usize;
                        count += usize::from(
                            heads[slot].swap(row as u32, Ordering::Relaxed) == EMPTY_BUCKET,
                        );
                    }
                }
                count
            })
        };
        if inserted.iter().sum::<usize>() == valid_rows {
            return (buckets, Vec::new(), valid_rows);
        }
        let chunk = slots.div_ceil(workers);
        let pieces: Vec<_> = buckets.chunks_mut(chunk).map(Mutex::new).collect();
        MorselThreadPool::global().scope(pieces.len(), &|i| {
            pieces[i].lock().fill(EMPTY_BUCKET);
        });
        buckets
    } else {
        alloc_empty_buckets(slots, workers)
    };
    let mut links = Vec::new();
    let mut distinct = 0;
    for (row, &value) in values.iter().enumerate() {
        if valid.is_some_and(|v| !v.is_set(row)) {
            continue;
        }
        let slot = value.into().wrapping_sub(min) as usize;
        let previous = std::mem::replace(&mut heads[slot], row as u32);
        if previous == EMPTY_BUCKET {
            distinct += 1;
        } else {
            if links.is_empty() {
                links.resize(values.len(), EMPTY_BUCKET);
            }
            links[row] = previous;
        }
    }
    (heads, links, distinct)
}

/// Upper bound on build threads for a sharded bucket table. Each worker keeps
/// one count and offset per shard, so the workspace grows with their product.
const MAX_SHARD_WORKERS: usize = 64;
/// Bucket heads owned by one shard: 256 KiB of `u32`, so a shard's slice stays
/// resident in a core's L2 cache while its chains are linked.
const TARGET_SHARD_SLOTS: usize = 65_536;
/// Bounds the per-worker counts and offsets and the partition write streams.
const MAX_BUILD_SHARDS: usize = 512;

/// At least one shard per worker; more for a large table so each shard's heads
/// stay cache-resident. Both inputs to `slots / shards` remain powers of two.
fn build_shards(slots: usize, workers: usize) -> usize {
    let desired = slots.div_ceil(TARGET_SHARD_SLOTS).next_power_of_two();
    desired
        .min(MAX_BUILD_SHARDS)
        .max(workers.next_power_of_two())
        .min(slots)
}

/// Partition build rows by bucket range. Each range has a single writer, including for skewed
/// duplicate keys. Links are stored by original build row and shared with the normal probe path.
fn build_sharded(
    storage: &Storage,
    valid: Option<&Bitmap>,
    rows: usize,
    slots: usize,
    workers: usize,
) -> (Vec<u32>, Vec<u32>) {
    debug_assert!(slots.is_power_of_two() && u32::try_from(slots - 1).is_ok());
    let pool = MorselThreadPool::global();
    let chunk = rows.div_ceil(workers);
    let shards = build_shards(slots, workers);
    let width = slots / shards;
    let shard_shift = width.trailing_zeros();
    let local_mask = width - 1;
    let partition_phase = goose_ir::timeline::phase("partition by bucket");
    let partitioned = pool.map(rows.div_ceil(chunk), workers, |task| {
        let start = task * chunk;
        let end = (start + chunk).min(rows);
        let len = end - start;
        let mut counts = vec![0usize; shards];
        let mut task_buckets = vec![0u32; len];
        let visit = |row| valid.is_none_or(|bitmap| bitmap.is_set(row));
        for (offset, dst) in task_buckets.iter_mut().enumerate() {
            let row = start + offset;
            if visit(row) {
                let bucket = storage.bucket(row, slots);
                *dst = bucket as u32;
                counts[bucket >> shard_shift] += 1;
            }
        }
        // One buffer per task, grouped by shard in row order, so each shard
        // reads a contiguous run and links its chains in ascending row order.
        let mut offsets = Vec::with_capacity(shards + 1);
        offsets.push(0);
        for &count in &counts {
            offsets.push(offsets[offsets.len() - 1] + count);
        }
        let mut cursor = offsets[..shards].to_vec();
        let mut entries = vec![(0u32, 0u32); offsets[shards]];
        for (offset, &bucket) in task_buckets.iter().enumerate() {
            let row = start + offset;
            if visit(row) {
                let b = bucket as usize;
                let pos = &mut cursor[b >> shard_shift];
                entries[*pos] = (row as u32, (b & local_mask) as u32);
                *pos += 1;
            }
        }
        (offsets, entries)
    });
    drop(partition_phase);
    let _phase = goose_ir::timeline::phase("link bucket chains");
    let mut buckets = Vec::<u32>::with_capacity(slots);
    let mut next = alloc_empty_buckets(rows, workers);
    {
        let next_atomic = AtomicU32::from_mut_slice(&mut next);
        let pieces: Vec<_> = buckets.spare_capacity_mut()[..slots]
            .chunks_mut(width)
            .map(Mutex::new)
            .collect();
        pool.map(shards, workers, |shard| {
            let mut raw = pieces[shard].lock();
            raw.fill(MaybeUninit::new(EMPTY_BUCKET));
            // SAFETY: Every element in this shard's `width`-slot slice was initialized above.
            let heads = unsafe {
                std::slice::from_raw_parts_mut(raw.as_mut_ptr().cast::<u32>(), raw.len())
            };
            for (offsets, entries) in &partitioned {
                for &(row, local_slot) in &entries[offsets[shard]..offsets[shard + 1]] {
                    let previous = std::mem::replace(&mut heads[local_slot as usize], row);
                    next_atomic[row as usize].store(previous, Ordering::Relaxed);
                }
            }
        });
    }
    // SAFETY: `shards * width == slots`, so every element in `0..slots` was initialized
    // by its owning shard before `scope` returned.
    unsafe {
        buckets.set_len(slots);
    }
    (buckets, next)
}

fn validity(keys: &[FlatVector], null_equals_null: &[bool]) -> Option<Bitmap> {
    keys.iter()
        .enumerate()
        .filter_map(|(idx, key)| {
            if null_equals_null.get(idx) == Some(&true) {
                None
            } else {
                key.nulls()
            }
        })
        .cloned()
        .reduce(|a, b| a.bitwise_and(&b))
}

impl Lookup {
    #[cfg(test)]
    pub(crate) fn build(
        keys: Vec<FlatVector>,
        rows: usize,
        drivers: usize,
    ) -> exn::Result<Self, ExecError> {
        Self::build_with_budget(keys, rows, drivers, DEFAULT_MAX_DIRECT_BYTES)
    }

    #[cfg(test)]
    pub(crate) fn build_with_budget(
        keys: Vec<FlatVector>,
        rows: usize,
        drivers: usize,
        max_direct_bytes: usize,
    ) -> exn::Result<Self, ExecError> {
        Self::build_reserved(keys, rows, drivers, max_direct_bytes, &[], |_| Ok(()))
    }

    pub(crate) fn build_reserved(
        keys: Vec<FlatVector>,
        rows: usize,
        drivers: usize,
        max_direct_bytes: usize,
        null_equals_null: &[bool],
        mut reserve: impl FnMut(usize) -> exn::Result<(), ExecError>,
    ) -> exn::Result<Self, ExecError> {
        if rows > EMPTY_BUCKET as usize {
            return Err(exn::Exn::new(ExecError::overflow(
                "Join build exceeds vector row limit",
            )));
        }
        if !null_equals_null.is_empty() && null_equals_null.len() != keys.len() {
            exn::bail!(ExecError::internal(
                "Null-safe join key flags do not match the key count"
            ));
        }
        let key_types: Vec<DataType> = keys.iter().map(FlatVector::data_type).collect();
        if keys.is_empty() {
            return Ok(Self {
                keys,
                key_types,
                null_equals_null: Vec::new(),
                storage: Storage::All,
                buckets: vec![],
                next: vec![],
                rows,
                unique_single_int: OnceLock::new(),
            });
        }
        let workers = MorselThreadPool::effective_workers(rows, 8, drivers);
        let all_int = !null_equals_null.iter().any(|&flag| flag)
            && keys.iter().all(|v| width(&v.data_type()).is_some());
        let valid = validity(&keys, null_equals_null);
        let mut allocations = goose_ir::hash::TableSet::default();
        let mut key_bytes = null_equals_null.len();
        let mut visit = |id, bytes| {
            if allocations.insert(id) {
                key_bytes = key_bytes.saturating_add(bytes);
            }
        };
        for key in &keys {
            key.visit_allocations(&mut visit);
        }
        if let Some(bits) = &valid {
            bits.visit_allocation(&mut visit);
        }
        let hashed_slots = hash_bucket_count(rows)?;
        let cost = |slots: usize, packed: usize| {
            key_bytes
                .saturating_add(rows.saturating_mul(packed + 4))
                .saturating_add(slots.saturating_mul(4))
        };
        let storage = if keys.len() == 1 && all_int {
            let valid_cnt = valid.as_ref().map_or(rows, |bits| bits.count_ones());
            let single_stats = compute_domain_bounds(&keys, valid.as_ref(), rows, workers)
                .map(|bounds| (bounds[0].0, bounds[0].1, valid_cnt));
            let Some((min, max, valid_cnt)) = single_stats else {
                return Ok(Self {
                    keys,
                    key_types,
                    null_equals_null: null_equals_null.to_vec(),
                    storage: Storage::Empty,
                    buckets: Vec::new(),
                    next: Vec::new(),
                    rows,
                    unique_single_int: OnceLock::new(),
                });
            };
            let direct = (|| {
                let span = i128::from(max) - i128::from(min);
                let num_slots = (span as u128).checked_add(1)?;
                let direct_bytes = num_slots.checked_mul(std::mem::size_of::<u32>() as u128)?;
                if direct_bytes > max_direct_bytes as u128 {
                    return None;
                }
                let hash_buckets = hash_bucket_count(valid_cnt).ok()? as u128;
                let hash_bytes = hash_buckets
                    .saturating_mul(std::mem::size_of::<u32>() as u128)
                    .saturating_add(
                        (valid_cnt as u128).saturating_mul(std::mem::size_of::<u64>() as u128),
                    );
                // Prefer direct array unconditionally when L1-sized (<= 16 KiB), up to 8x hash
                // footprint when L2-sized (<= 1 MiB), and up to 2x hash footprint above L2.
                let use_direct = direct_bytes <= 16_384
                    || (direct_bytes <= 1_048_576 && direct_bytes <= hash_bytes.saturating_mul(8))
                    || direct_bytes <= hash_bytes.saturating_mul(2);
                use_direct.then_some(num_slots as usize)
            })();
            if let Some(slots) = direct {
                // Budget the duplicate links before attempting this layout. Return the unused
                // portion once uniqueness has been established from the input itself.
                match reserve(cost(slots, 0)) {
                    Ok(()) => {
                        let (buckets, next, distinct) = with_int_slice!(&keys[0], |s| {
                            build_direct(s, valid.as_ref(), min, slots, workers, valid_cnt)
                        });
                        if next.is_empty() {
                            reserve(key_bytes.saturating_add(slots.saturating_mul(4)))?;
                        }
                        return Ok(Self {
                            keys,
                            key_types,
                            null_equals_null: null_equals_null.to_vec(),
                            storage: Storage::Direct { min, max, distinct },
                            buckets,
                            next,
                            rows,
                            unique_single_int: OnceLock::new(),
                        });
                    }
                    Err(e) if e.code == goose_ir::ErrorCode::MemoryLimitExceeded => {}
                    Err(e) => return Err(e),
                }
            }
            reserve(cost(hashed_slots, 8))?;
            Storage::DomainU64 {
                values: fill_chunks(rows, workers, |start, out| {
                    pack_single_u64(&keys[0], start, out)
                }),
                layout: NarrowDomain::SingleInt,
            }
        } else if keys.len() >= 2 && all_int {
            match compute_domain_bounds(&keys, valid.as_ref(), rows, workers) {
                None => {
                    return Ok(Self {
                        keys,
                        key_types,
                        null_equals_null: Vec::new(),
                        storage: Storage::Empty,
                        buckets: vec![],
                        next: vec![],
                        rows,
                        unique_single_int: OnceLock::new(),
                    });
                }
                Some(bounds) => {
                    let (fields, total_bits) = build_domain_fields(&bounds);
                    reserve(cost(
                        hashed_slots,
                        if total_bits > 64 && total_bits <= 128 {
                            16
                        } else {
                            8
                        },
                    ))?;
                    if total_bits <= 64 {
                        let values: Vec<u64> = fill_chunks(rows, workers, |start, out| {
                            pack_domain_build(&keys, &fields, start, out)
                        });
                        Storage::DomainU64 {
                            values,
                            layout: NarrowDomain::Integer(fields),
                        }
                    } else if total_bits <= 128 {
                        let values: Vec<u128> = fill_chunks(rows, workers, |start, out| {
                            pack_domain_build(&keys, &fields, start, out)
                        });
                        Storage::DomainU128 { values, fields }
                    } else {
                        let hashes =
                            fill_chunks(rows, workers, |start, out| hashed(&keys, start, out));
                        Storage::Generic(hashes)
                    }
                }
            }
        } else {
            reserve(cost(hashed_slots, 8))?;
            let layout = match &keys[..] {
                [_] if null_equals_null.contains(&true) => None,
                [FlatVector::Utf8 { views, .. }] => match &valid {
                    Some(bits) => short_text_domain(bits.iter_set_bits().map(|row| &views[row])),
                    None => short_text_domain(views.as_slice().iter()),
                }
                .map(NarrowDomain::Text),
                [FlatVector::Decimal128 { values, scale, .. }]
                    if values.as_slice().iter().all(|&v| i64::try_from(v).is_ok()) =>
                {
                    Some(NarrowDomain::Decimal(*scale))
                }
                [key]
                    if matches!(
                        key.data_type(),
                        DataType::Boolean
                            | DataType::Int8
                            | DataType::Int16
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Float32
                            | DataType::Float64
                    ) =>
                {
                    Some(NarrowDomain::Scalar)
                }
                _ => None,
            };
            if let Some(layout) = layout {
                let values = fill_chunks(rows, workers, |start, out| match (&layout, &keys[0]) {
                    (NarrowDomain::Text(text), FlatVector::Utf8 { views, .. }) => {
                        pack_short_text(&views.as_slice()[start..], text.prefix, out)
                    }
                    (NarrowDomain::Decimal(_), FlatVector::Decimal128 { values, .. }) => {
                        for (dst, &v) in out.iter_mut().zip(&values.as_slice()[start..]) {
                            *dst = v as u64;
                        }
                    }
                    (NarrowDomain::Scalar, key) => pack_scalar(key, start, out),
                    _ => unreachable!(),
                });
                Storage::DomainU64 { values, layout }
            } else {
                let hashes = fill_chunks(rows, workers, |start, out| hashed(&keys, start, out));
                Storage::Generic(hashes)
            }
        };
        let slots = hashed_slots;
        let packed_width = if matches!(storage, Storage::DomainU128 { .. }) {
            16
        } else {
            8
        };
        let retained = cost(slots, packed_width);
        let shard_workers = workers.min(MAX_SHARD_WORKERS);
        let sharded = if rows > 131_072
            && shard_workers > 1
            && slots >= shard_workers
            && u32::try_from(slots - 1).is_ok()
        {
            let shards = build_shards(slots, shard_workers);
            // Per task: shard counts, offsets and cursors; per row: one entry and one bucket.
            let workspace = rows
                .saturating_mul(size_of::<(u32, u32)>() + size_of::<u32>())
                .saturating_add(
                    shard_workers
                        .saturating_mul(shards + 1)
                        .saturating_mul(3 * size_of::<usize>()),
                );
            match reserve(retained.saturating_add(workspace)) {
                Ok(()) => true,
                Err(e) if e.code == goose_ir::ErrorCode::MemoryLimitExceeded => false,
                Err(e) => return Err(e),
            }
        } else {
            false
        };
        let (buckets, next) = if sharded {
            let table = build_sharded(&storage, valid.as_ref(), rows, slots, shard_workers);
            reserve(retained)?;
            table
        } else {
            let mut buckets = alloc_empty_buckets(slots, workers);
            let next = {
                let atomic_buckets = AtomicU32::from_mut_slice(&mut buckets);
                fill_chunks(rows, workers, |start, out| {
                    for (offset, link) in out.iter_mut().enumerate() {
                        let row = start + offset;
                        if valid.as_ref().is_some_and(|v| !v.is_set(row)) {
                            *link = EMPTY_BUCKET;
                        } else {
                            let bucket = storage.bucket(row, slots);
                            *link = atomic_buckets[bucket].swap(row as u32, Ordering::Relaxed);
                        }
                    }
                })
            };
            (buckets, next)
        };
        Ok(Self {
            keys,
            key_types,
            null_equals_null: null_equals_null.to_vec(),
            storage,
            rows,
            next,
            buckets,
            unique_single_int: OnceLock::new(),
        })
    }

    fn probe_types_compatible(&self, len: usize, probe_type: impl Fn(usize) -> DataType) -> bool {
        let exact =
            len == self.key_types.len() && (0..len).all(|i| probe_type(i) == self.key_types[i]);
        exact
            || match &self.storage {
                Storage::IntBitset { dt, .. } => {
                    len == 1 && {
                        let pt = probe_type(0);
                        pt == *dt
                            || matches!(
                                (&pt, dt),
                                (DataType::Int32, DataType::Int64)
                                    | (DataType::Int64, DataType::Int32)
                            )
                    }
                }
                Storage::DomainU64 {
                    layout: NarrowDomain::Decimal(_),
                    ..
                } => len == 1 && matches!(probe_type(0), DataType::Decimal(..)),
                Storage::Direct { .. } | Storage::DomainU64 { .. } | Storage::DomainU128 { .. } => {
                    len == self.key_types.len()
                        && (0..len).all(|i| {
                            let pt = probe_type(i);
                            let bt = &self.key_types[i];
                            pt == *bt
                                || matches!(
                                    (&pt, bt),
                                    (DataType::Int32, DataType::Int64)
                                        | (DataType::Int64, DataType::Int32)
                                )
                        })
                }
                Storage::Generic(_) => {
                    len == self.key_types.len()
                        && (0..len).all(|i| {
                            let pt = probe_type(i);
                            let bt = &self.key_types[i];
                            pt == *bt
                                || matches!(
                                    (&pt, bt),
                                    (DataType::Int32, DataType::Int64)
                                        | (DataType::Int64, DataType::Int32)
                                        | (DataType::Decimal(..), DataType::Decimal(..))
                                )
                        })
                }
                Storage::All | Storage::Empty => false,
            }
    }

    /// Drops retained raw build key vectors when probing with `probe_types` never
    /// reads `self.keys` (`Storage::Empty`, or `Direct`/`DomainU64`/`DomainU128`
    /// with compatible probe types). Callers must invoke this only after any
    /// runtime-filter construction on this table has finished.
    pub(crate) fn release_redundant_keys(&mut self, probe_types: &[DataType]) -> bool {
        if self.keys.is_empty() {
            return false;
        }
        let safe = match &self.storage {
            Storage::Empty | Storage::IntBitset { .. } => true,
            Storage::All | Storage::Generic(_) => false,
            Storage::Direct { .. } | Storage::DomainU64 { .. } | Storage::DomainU128 { .. } => {
                self.probe_types_compatible(probe_types.len(), |i| probe_types[i].clone())
            }
        };
        if !safe {
            return false;
        }
        self.keys.clear();
        self.keys.shrink_to_fit();
        true
    }

    pub(crate) fn is_null_safe_key(&self, idx: usize) -> bool {
        self.null_equals_null.get(idx) == Some(&true)
    }

    pub(crate) fn from_int_bitset(
        min: i64,
        max: i64,
        dt: DataType,
        words: Arc<Vec<u64>>,
        rows: usize,
    ) -> Self {
        Self {
            keys: Vec::new(),
            key_types: vec![dt.clone()],
            null_equals_null: Vec::new(),
            storage: Storage::IntBitset {
                min,
                max,
                dt,
                words,
            },
            buckets: Vec::new(),
            next: Vec::new(),
            rows,
            unique_single_int: OnceLock::new(),
        }
    }

    pub(crate) fn empty_existence(rows: usize) -> Self {
        Self {
            keys: Vec::new(),
            key_types: Vec::new(),
            null_equals_null: Vec::new(),
            storage: Storage::Empty,
            buckets: Vec::new(),
            next: Vec::new(),
            rows,
            unique_single_int: OnceLock::new(),
        }
    }

    pub(crate) fn is_empty_storage(&self) -> bool {
        matches!(self.storage, Storage::Empty)
    }

    pub(crate) fn int_bitset_info(&self) -> Option<(i64, u64, &[u64], DataType)> {
        match &self.storage {
            Storage::IntBitset {
                min,
                max,
                dt,
                words,
            } => Some((*min, min.abs_diff(*max), words.as_slice(), dt.clone())),
            _ => None,
        }
    }

    pub(crate) fn int_bitset_rf(&self) -> Option<(i64, i64, &DataType, &Arc<Vec<u64>>)> {
        match &self.storage {
            Storage::IntBitset {
                min,
                max,
                dt,
                words,
            } => Some((*min, *max, dt, words)),
            _ => None,
        }
    }

    pub(crate) fn unique_direct_info(&self) -> Option<(u64, &[u32], DataType)> {
        match self.storage {
            Storage::Direct { min, .. } if self.next.is_empty() => {
                Some((min as u64, &self.buckets, self.key_types[0].clone()))
            }
            _ => None,
        }
    }

    /// O(1) structural check for single-integer lookup layouts whose key uniqueness can
    /// be verified on demand via [`Self::unique_integer_type`].
    pub(crate) fn single_integer_type(&self) -> Option<DataType> {
        match &self.storage {
            Storage::Direct { .. }
            | Storage::DomainU64 {
                layout: NarrowDomain::SingleInt,
                ..
            } => Some(self.key_types[0].clone()),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn unique_single_int_checked(&self) -> bool {
        self.unique_single_int.get().is_some()
    }

    /// Prove uniqueness of matching integer keys. Hash collisions do not imply
    /// duplicate keys; abandon this optional proof if comparisons exceed O(rows).
    pub(crate) fn unique_integer_type(&self) -> Option<DataType> {
        let dt = self.single_integer_type()?;
        if matches!(self.storage, Storage::Direct { .. }) {
            return self.next.is_empty().then_some(dt);
        }
        let unique = *self.unique_single_int.get_or_init(|| {
            let Storage::DomainU64 {
                values,
                layout: NarrowDomain::SingleInt,
            } = &self.storage
            else {
                return false;
            };
            if self.rows < super::PARALLEL_INIT_MIN_ELEMS {
                let mut remaining = self.rows;
                for (row, &link) in self.next.iter().enumerate() {
                    let mut other = link;
                    while other != EMPTY_BUCKET {
                        let Some(left) = remaining.checked_sub(1) else {
                            return false;
                        };
                        remaining = left;
                        let i = other as usize;
                        if values[row] == values[i] {
                            return false;
                        }
                        other = self.next[i];
                    }
                }
                return true;
            }
            let workers = MorselThreadPool::global().num_workers().max(1);
            let chunk = self.rows.div_ceil(workers).max(1);
            let num_chunks = self.rows.div_ceil(chunk);
            let non_unique = std::sync::atomic::AtomicBool::new(false);
            MorselThreadPool::global().scope(num_chunks, &|ci| {
                let start = ci * chunk;
                let end = (start + chunk).min(self.rows);
                let mut remaining = (end - start).max(1024);
                for row in start..end {
                    if row & 1023 == 0 && non_unique.load(std::sync::atomic::Ordering::Relaxed) {
                        return;
                    }
                    let mut other = self.next[row];
                    while other != EMPTY_BUCKET {
                        let Some(left) = remaining.checked_sub(1) else {
                            non_unique.store(true, std::sync::atomic::Ordering::Relaxed);
                            return;
                        };
                        remaining = left;
                        let i = other as usize;
                        if values[row] == values[i] {
                            non_unique.store(true, std::sync::atomic::Ordering::Relaxed);
                            return;
                        }
                        other = self.next[i];
                    }
                }
            });
            !non_unique.load(std::sync::atomic::Ordering::Relaxed)
        });
        unique.then_some(dt)
    }

    pub(crate) fn hashed_u64_info(&self) -> Option<(&[u64], &[u32], &[u32])> {
        match &self.storage {
            Storage::DomainU64 { values, .. } => Some((
                values.as_slice(),
                self.buckets.as_slice(),
                self.next.as_slice(),
            )),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn is_direct_int(&self) -> bool {
        matches!(self.storage, Storage::Direct { .. })
    }

    #[cfg(test)]
    pub(crate) fn is_unique_direct(&self) -> bool {
        self.unique_direct_info().is_some()
    }

    pub(crate) fn is_all_null_single_int(&self) -> bool {
        self.key_types.len() == 1 && matches!(self.storage, Storage::Empty)
    }

    pub(crate) fn approx_memory_bytes(&self) -> usize {
        let mut seen = goose_ir::hash::TableSet::default();
        let mut keys_bytes = self.null_equals_null.capacity();
        let mut visit = |id: usize, bytes: usize| {
            if seen.insert(id) {
                keys_bytes = keys_bytes.saturating_add(bytes);
            }
        };
        for key in &self.keys {
            key.visit_allocations(&mut visit);
        }
        let storage_bytes = match &self.storage {
            Storage::All | Storage::Empty | Storage::Direct { .. } => 0,
            Storage::IntBitset { words, .. } => {
                words.capacity().saturating_mul(std::mem::size_of::<u64>())
            }
            Storage::DomainU64 { values, .. } => {
                values.capacity().saturating_mul(std::mem::size_of::<u64>())
            }
            Storage::DomainU128 { values, .. } => values
                .capacity()
                .saturating_mul(std::mem::size_of::<u128>()),
            Storage::Generic(v) => v.capacity().saturating_mul(std::mem::size_of::<u64>()),
        };
        let buckets_bytes = self
            .buckets
            .capacity()
            .saturating_mul(std::mem::size_of::<u32>());
        let next_bytes = self
            .next
            .capacity()
            .saturating_mul(std::mem::size_of::<u32>());
        keys_bytes
            .saturating_add(storage_bytes)
            .saturating_add(buckets_bytes)
            .saturating_add(next_bytes)
    }

    pub(crate) fn direct_domain(&self) -> Option<(i64, i64, usize)> {
        match self.storage {
            Storage::Direct { min, max, distinct } => Some((min, max, distinct)),
            _ => None,
        }
    }

    pub(crate) fn probe<'a>(
        &'a self,
        keys: &'a [FlatVector],
        rows: usize,
        scratch: (&'a mut Vec<u64>, &'a mut Vec<u128>),
    ) -> Probe<'a> {
        let mut compatible = self.probe_types_compatible(keys.len(), |i| keys[i].data_type());
        let mut probe_valid = validity(keys, &self.null_equals_null);
        if let (false, Storage::IntBitset { dt, .. }, [key]) = (compatible, &self.storage, keys) {
            // The bitset keeps no build keys, so map the probe into the build domain.
            scratch.0.resize(rows, 0);
            probe_valid = pack_cross_type_int_probe(key, dt, scratch.0, probe_valid);
            compatible = true;
        } else if compatible {
            match &self.storage {
                Storage::All | Storage::Empty => {}
                Storage::Direct { .. }
                | Storage::IntBitset { .. }
                | Storage::DomainU64 {
                    layout: NarrowDomain::SingleInt,
                    ..
                } => {
                    scratch.0.resize(rows, 0);
                    pack_single_u64(&keys[0], 0, scratch.0);
                }
                Storage::DomainU64 {
                    layout: NarrowDomain::Scalar,
                    ..
                } => {
                    scratch.0.resize(rows, 0);
                    pack_scalar(&keys[0], 0, scratch.0);
                }
                Storage::DomainU64 {
                    layout: NarrowDomain::Decimal(scale),
                    ..
                } => {
                    scratch.0.resize(rows, 0);
                    probe_valid = pack_decimal_probe(&keys[0], *scale, scratch.0, probe_valid);
                }
                Storage::DomainU64 {
                    layout: NarrowDomain::Text(layout),
                    ..
                } => {
                    let FlatVector::Utf8 { views, .. } = &keys[0] else {
                        unreachable!()
                    };
                    scratch.0.resize(rows, 0);
                    pack_short_text(views.as_slice(), layout.prefix, scratch.0);
                }
                Storage::DomainU64 {
                    layout: NarrowDomain::Integer(fields),
                    ..
                } => {
                    scratch.0.resize(rows, 0);
                    probe_valid = pack_domain_probe(keys, fields, scratch.0, probe_valid);
                }
                Storage::DomainU128 { fields, .. } => {
                    scratch.1.resize(rows, 0);
                    probe_valid = pack_domain_probe(keys, fields, scratch.1, probe_valid);
                }
                Storage::Generic(_) => {
                    scratch.0.resize(rows, 0);
                    hashed(keys, 0, scratch.0);
                }
            }
        }
        Probe {
            index: self,
            keys,
            narrow: scratch.0,
            wide: scratch.1,
            compatible,
            valid: probe_valid,
        }
    }
}

pub(crate) struct Probe<'a> {
    index: &'a Lookup,
    keys: &'a [FlatVector],
    narrow: &'a [u64],
    wide: &'a [u128],
    compatible: bool,
    valid: Option<Bitmap>,
}

impl Probe<'_> {
    pub(crate) fn hashed_u64_slices(&self) -> Option<(&[u64], Option<&Bitmap>)> {
        if self.compatible && matches!(self.index.storage, Storage::DomainU64 { .. }) {
            Some((self.narrow, self.valid.as_ref()))
        } else {
            None
        }
    }

    pub(crate) fn visit(&self, row: usize, mut visit: impl FnMut(u32) -> bool) {
        let index = self.index;
        if matches!(index.storage, Storage::Empty) {
            return;
        }
        if self.valid.as_ref().is_some_and(|v| !v.is_set(row)) {
            return;
        }
        let equal = |br: usize| {
            debug_assert_eq!(
                self.keys.len(),
                index.keys.len(),
                "Lookup::keys required for Generic/All/incompatible probe fallback"
            );
            self.keys
                .iter()
                .zip(&index.keys)
                .enumerate()
                .all(|(idx, (p, b))| {
                    equal_value_with_nulls(p, row, b, br, index.is_null_safe_key(idx))
                })
        };
        if !self.compatible {
            debug_assert!(
                !matches!(index.storage, Storage::IntBitset { .. }),
                "integer bitset probes are packed into the build domain"
            );
            for br in 0..index.rows {
                if equal(br) && !visit(br as u32) {
                    break;
                }
            }
            return;
        }
        if matches!(index.storage, Storage::All) {
            for br in 0..index.rows {
                if equal(br) && !visit(br as u32) {
                    break;
                }
            }
            return;
        }
        macro_rules! chain {
            ($slot:expr,$equal:expr) => {{
                let mut cur = index.buckets[$slot];
                while cur != EMPTY_BUCKET {
                    let br = cur as usize;
                    if $equal(br) && !visit(cur) {
                        break;
                    }
                    cur = index.next[br];
                }
            }};
        }
        if let Storage::IntBitset {
            min, max, words, ..
        } = &index.storage
        {
            let offset = self.narrow[row].wrapping_sub(*min as u64);
            if offset <= min.abs_diff(*max)
                && (words[(offset >> 6) as usize] & (1u64 << (offset & 63))) != 0
            {
                let _ = visit(0);
            }
            return;
        }
        let mask = index.buckets.len() - 1;
        match &index.storage {
            Storage::Direct { min, .. } => {
                let offset = self.narrow[row].wrapping_sub(*min as u64);
                if offset < index.buckets.len() as u64 {
                    let head = index.buckets[offset as usize];
                    if head != EMPTY_BUCKET && visit(head) && !index.next.is_empty() {
                        let mut cur = index.next[head as usize];
                        while cur != EMPTY_BUCKET && visit(cur) {
                            cur = index.next[cur as usize];
                        }
                    }
                }
            }
            Storage::DomainU64 { values, .. } => {
                let k = self.narrow[row];
                let slot = hash_u64(k) as usize & mask;
                chain!(slot, |br: usize| values[br] == k);
            }
            Storage::DomainU128 { values, .. } => {
                let k = self.wide[row];
                chain!(hash_wide(k) as usize & mask, |br: usize| values[br] == k);
            }
            Storage::Generic(hashes) => {
                let h = self.narrow[row];
                chain!(h as usize & mask, |br: usize| hashes[br] == h && equal(br));
            }
            Storage::All | Storage::Empty | Storage::IntBitset { .. } => unreachable!(),
        }
    }
    pub(crate) fn contains(&self, row: usize) -> bool {
        let mut found = false;
        self.visit(row, |_| {
            found = true;
            false
        });
        found
    }
}

pub(crate) fn equal_value(p: &FlatVector, i: usize, b: &FlatVector, j: usize) -> bool {
    equal_value_with_nulls(p, i, b, j, false)
}

fn equal_value_with_nulls(
    p: &FlatVector,
    i: usize,
    b: &FlatVector,
    j: usize,
    null_equals_null: bool,
) -> bool {
    use FlatVector::*;
    if p.is_null(i) || b.is_null(j) {
        return null_equals_null && p.is_null(i) && b.is_null(j);
    }
    match (p, b) {
        (Int8 { values: a, .. }, Int8 { values: b, .. }) => a[i] == b[j],
        (Int16 { values: a, .. }, Int16 { values: b, .. }) => a[i] == b[j],
        (UInt8 { values: a, .. }, UInt8 { values: b, .. }) => a[i] == b[j],
        (UInt16 { values: a, .. }, UInt16 { values: b, .. }) => a[i] == b[j],
        (UInt32 { values: a, .. }, UInt32 { values: b, .. }) => a[i] == b[j],
        (UInt64 { values: a, .. }, UInt64 { values: b, .. }) => a[i] == b[j],
        (Int32 { values: a, .. }, Int32 { values: b, .. })
        | (Date32 { values: a, .. }, Date32 { values: b, .. }) => a[i] == b[j],
        (Int64 { values: a, .. }, Int64 { values: b, .. })
        | (TimestampMicros { values: a, .. }, TimestampMicros { values: b, .. }) => a[i] == b[j],
        (
            Decimal128 {
                values: a,
                scale: s,
                ..
            },
            Decimal128 {
                values: b,
                scale: t,
                ..
            },
        ) => {
            if s == t {
                a[i] == b[j]
            } else {
                goose_ir::decimal::compare(a[i], *s, b[j], *t).is_eq()
            }
        }
        (Float64 { values: a, .. }, Float64 { values: b, .. }) => {
            goose_ir::types::OrderedF64(a[i]) == goose_ir::types::OrderedF64(b[j])
        }
        (Float32 { values: a, .. }, Float32 { values: b, .. }) => {
            goose_ir::types::OrderedF32(a[i]) == goose_ir::types::OrderedF32(b[j])
        }
        (Boolean { values: a, .. }, Boolean { values: b, .. }) => a.is_set(i) == b.is_set(j),
        (
            Utf8 {
                views: a,
                buffers: av,
                ..
            },
            Utf8 {
                views: b,
                buffers: bv,
                ..
            },
        ) => a[i].eq_view(&b[j], av, bv),
        (
            Binary {
                views: a,
                buffers: av,
                ..
            },
            Binary {
                views: b,
                buffers: bv,
                ..
            },
        ) => a[i].0.eq_view(&b[j].0, av, bv),
        (
            Variant {
                slices: a,
                arena: arena_a,
                ..
            },
            Variant {
                slices: b,
                arena: arena_b,
                ..
            },
        ) => a[i].as_variant(arena_a.as_slice()) == b[j].as_variant(arena_b.as_slice()),
        _ => p
            .get_scalar(i)
            .sql_partial_cmp(&b.get_scalar(j))
            .is_some_and(|o| o.is_eq()),
    }
}
