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

mod arena;
mod key_col;
mod stores;

use std::sync::Arc;
use std::sync::Weak;

use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_ir::variant::VariantRef;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryView;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::VariantSlice;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

pub(super) use self::arena::*;
pub(super) use self::key_col::*;
pub(crate) use self::stores::GenericAggTable;
pub(super) use self::stores::*;
use super::packed;
use super::probe;
use super::slot::AggSpec;
use super::slot::ColumnarAccs;
use super::slot::HashAggMode;
use crate::memory_pool::SharedSlabs;

// Small recurring input slabs may be adopted before their distinct-key density is known.
const MAX_ADOPTED_INPUT_SLAB_BYTES: usize = 16 * 1024 * 1024;
const MAX_ADOPTED_INPUT_GROUPS: usize = 4;

#[inline(always)]
pub(super) fn push_null_flag(
    nulls: &mut Vec<u8>,
    has_null: &mut bool,
    prev_len: usize,
    is_null: bool,
) {
    if is_null {
        if !*has_null {
            nulls.resize(prev_len, 0);
            *has_null = true;
        }
        nulls.push(1);
    } else if *has_null {
        nulls.push(0);
    }
}

pub(super) fn build_nulls_from_u8(nulls: &[u8], has_null: bool) -> Option<Bitmap> {
    if !has_null || nulls.iter().all(|&x| x == 0) {
        return None;
    }
    let mut bm = MutableBitmap::with_capacity(nulls.len());
    for &x in nulls {
        bm.push(x == 0);
    }
    Some(bm.freeze())
}

fn null_group_bitmap(null_group: Option<u32>, start: usize, len: usize) -> Option<Bitmap> {
    null_group
        .map(|g| g as usize)
        .filter(|g| (start..start + len).contains(g))
        .map(|g| {
            let mut bits = MutableBitmap::new_all_set(len);
            bits.unset(g - start);
            bits.freeze()
        })
}

/// Slot entries hold `u32` group IDs and `u32::MAX` marks an empty slot, so one
/// table assigns at most `u32::MAX` groups (IDs `0..u32::MAX`).
pub(crate) const MAX_GROUPS: usize = u32::MAX as usize;

/// Rejects a batch that could assign the empty-slot sentinel as a group ID.
/// `additional` is an upper bound on the groups the batch can insert.
pub(crate) fn check_group_capacity(
    num_groups: usize,
    additional: usize,
) -> exn::Result<(), crate::error::ExecError> {
    if num_groups.saturating_add(additional) > MAX_GROUPS {
        exn::bail!(crate::error::ExecError::new(
            goose_ir::ErrorCode::QuotaExceeded,
            format!(
                "Hash aggregation table holds {num_groups} groups; {additional} more would exceed \
                 the per-table limit of {MAX_GROUPS}"
            ),
        ));
    }
    Ok(())
}

/// Assigns the next dense group ID. Fallible batch entry points call
/// [`check_group_capacity`] first, so this never reaches the empty-slot sentinel.
#[inline(always)]
fn next_group_id(num_groups: &mut usize) -> u32 {
    let gid = u32::try_from(*num_groups)
        .ok()
        .filter(|&gid| gid != u32::MAX)
        .expect("group capacity is checked before insertion");
    *num_groups += 1;
    gid
}

/// Group hashes also route rows to exchange buckets (their low bits) and to radix
/// partitions (their high bits), so one table can receive keys that share both.
/// Folding the halves and multiplying carries every hash bit into the high
/// product bits that select the probe start, leaving the low ones for the tag.
#[inline(always)]
pub(super) fn slot_hash(hash: u64) -> u64 {
    (hash ^ (hash >> 32))
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .rotate_right(32)
}

pub(crate) struct AggHashTable<K: GroupKeyStore> {
    pub(super) slots: Vec<u32>,
    pub(super) hashes: Vec<u64>,
    pub(crate) num_groups: usize,
    pub(super) rehash_count: u64,
    pub(super) keys: K,
    pub(super) accs: ColumnarAccs,
}

impl<K: GroupKeyStore> AggHashTable<K> {
    pub(crate) fn approx_memory_bytes(&self) -> usize {
        let mut seen = SharedSlabs::default();
        self.approx_memory_bytes_dedup(&mut seen)
    }

    pub(crate) fn approx_memory_bytes_dedup(&self, seen_slabs: &mut SharedSlabs) -> usize {
        let slots_bytes = self
            .slots
            .capacity()
            .saturating_mul(std::mem::size_of::<u32>());
        let hashes_bytes = self
            .hashes
            .capacity()
            .saturating_mul(std::mem::size_of::<u64>());
        let keys_bytes = self.keys.allocated_key_bytes(seen_slabs);
        let accs_bytes = self.accs.approx_memory_bytes();
        slots_bytes
            .saturating_add(hashes_bytes)
            .saturating_add(keys_bytes)
            .saturating_add(accs_bytes)
    }

    pub(super) fn with_config(cfg: &K::Config, specs: Arc<Vec<AggSpec>>, init_cap: usize) -> Self {
        let cap = init_cap.max(16).next_power_of_two();
        Self {
            slots: vec![u32::MAX; cap],
            hashes: Vec::new(),
            num_groups: 0,
            rehash_count: 0,
            keys: K::new_store(cfg),
            accs: ColumnarAccs::grouped(specs),
        }
    }

    /// The value whose low bits select a group's home slot. Every probe and
    /// rehash of this table must derive both slot and tag from it.
    #[inline(always)]
    pub(super) fn slot_key(hash: u64) -> u64 {
        if K::MIX_SLOTS {
            slot_hash(hash)
        } else {
            hash
        }
    }

    // A group id always fits the current bucket mask at the table's load
    // factor. String keys use its remaining bits to reject a probe before
    // touching the out-of-line group hash or string descriptor.
    #[inline]
    fn slot_bits(mask: usize, key: u64) -> (u32, u32) {
        let ids = if K::TAG_SLOTS { mask as u32 } else { u32::MAX };
        (ids, (key >> 32) as u32 & !ids)
    }

    fn indexed_groups(&self) -> usize {
        self.num_groups - usize::from(self.keys.null_group().is_some())
    }

    /// See [`check_group_capacity`].
    pub(super) fn check_group_capacity(
        &self,
        additional: usize,
    ) -> exn::Result<(), crate::error::ExecError> {
        check_group_capacity(self.num_groups, additional)
    }

    pub(super) fn needs_slots(&self, additional: usize) -> bool {
        (self.indexed_groups() + additional) * 10 >= self.slots.len() * 7
    }

    pub(super) fn slot_target(&self, additional: usize) -> usize {
        ((self.indexed_groups() + additional) * 10 / 7 + 1).next_power_of_two()
    }

    pub(super) fn admit_groups(
        &mut self,
        additional: usize,
        charge: &mut crate::memory_pool::MemoryReservation,
    ) -> exn::Result<(), crate::error::ExecError> {
        self.check_group_capacity(additional)?;
        let target = self.slot_target(additional);
        if target > self.slots.len() {
            self.grow_slots(target, charge)?;
        }
        Ok(())
    }

    pub(super) fn contains_key(&self, hash: u64, matches: impl Fn(usize) -> bool) -> bool {
        let mask = self.slots.len() - 1;
        let key = Self::slot_key(hash);
        let (ids, tag) = Self::slot_bits(mask, key);
        let mut slot = key as usize & mask;
        loop {
            let entry = self.slots[slot];
            if entry == u32::MAX {
                return false;
            }
            let gid = (entry & ids) as usize;
            if entry & !ids == tag && (!K::CACHE_HASH || self.hashes[gid] == hash) && matches(gid) {
                return true;
            }
            slot = (slot + 1) & mask;
        }
    }

    fn grow_slots(
        &mut self,
        target: usize,
        retained: &mut crate::memory_pool::MemoryReservation,
    ) -> exn::Result<(), crate::error::ExecError> {
        let old_bytes = size_of_val(self.slots.as_slice());
        retained.try_grow(target * size_of::<u32>())?;
        self.rehash_to(target);
        retained.shrink(old_bytes);
        Ok(())
    }

    pub(super) fn rehash(&mut self) {
        self.rehash_to(self.slots.len() * 2);
    }

    fn rehash_to(&mut self, new_cap: usize) {
        self.rehash_count = self.rehash_count.saturating_add(1);
        let mask = new_cap - 1;
        let mut slots = vec![u32::MAX; new_cap];
        for group in 0..self.num_groups {
            if self.keys.null_group() == Some(group as u32) {
                continue;
            }
            let key = Self::slot_key(self.keys.hash_at(&self.hashes, group));
            let mut idx = key as usize & mask;
            while slots[idx] != u32::MAX {
                idx = (idx + 1) & mask;
            }
            slots[idx] = group as u32 | Self::slot_bits(mask, key).1;
        }
        self.slots = slots;
    }

    #[inline(always)]
    fn find_or_insert_by(
        &mut self,
        hash: u64,
        mut matches: impl FnMut(usize, &Self) -> bool,
        insert_key: impl FnOnce(&mut K),
    ) -> u32 {
        let mask = self.slots.len() - 1;
        let key = Self::slot_key(hash);
        let (ids, tag) = Self::slot_bits(mask, key);
        let mut idx = (key as usize) & mask;
        loop {
            let entry = self.slots[idx];
            if entry == u32::MAX {
                if self.needs_slots(1) {
                    self.rehash();
                    let new_mask = self.slots.len() - 1;
                    idx = (key as usize) & new_mask;
                    while self.slots[idx] != u32::MAX {
                        idx = (idx + 1) & new_mask;
                    }
                }
                let gid = next_group_id(&mut self.num_groups);
                insert_key(&mut self.keys);
                if K::CACHE_HASH {
                    self.hashes.push(hash);
                }
                self.accs.push_group();
                self.slots[idx] = gid | Self::slot_bits(self.slots.len() - 1, key).1;
                return gid;
            }
            let gid = entry & ids;
            if entry & !ids == tag && matches(gid as usize, self) {
                return gid;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline]
    fn find_or_insert_stored(
        &mut self,
        other: &K,
        o_gid: usize,
        hash: u64,
        ctx: &K::MergeCtx,
    ) -> u32 {
        if other.null_group() == Some(o_gid as u32) {
            return self.keys.find_or_insert_null(
                &mut self.num_groups,
                &mut self.hashes,
                &mut self.accs,
            );
        }
        self.find_or_insert_by(
            hash,
            |gid, table| {
                (!K::CACHE_HASH || table.hashes[gid] == hash)
                    && table.keys.eq_stored(gid, other, o_gid, ctx)
            },
            |keys| keys.push_from_stored(other, o_gid, ctx),
        )
    }

    pub(super) fn reserve_for_additional(&mut self, extra: usize) {
        if extra == 0 {
            return;
        }
        let target = ((self.num_groups + extra) * 10 / 7 + 1).next_power_of_two();
        if target > self.slots.len() {
            if self.num_groups == 0 {
                self.slots = vec![u32::MAX; target];
            } else {
                self.rehash_to(target);
            }
        }
        self.reserve_payload(extra);
    }

    fn reserve_payload(&mut self, extra: usize) {
        if K::CACHE_HASH {
            self.hashes.reserve(extra);
        }
        self.keys.reserve(extra);
        self.accs.reserve(extra);
    }

    pub(super) fn merge_from(
        &mut self,
        other: &mut Self,
        retained: &mut crate::memory_pool::MemoryReservation,
    ) -> exn::Result<(), crate::error::ExecError> {
        self.check_group_capacity(other.num_groups)?;
        let before = self.num_groups;
        let extra = other.num_groups.min(self.num_groups.max(64) / 2);
        let ctx = self
            .keys
            .prepare_merge(&mut other.keys, self.num_groups, other.num_groups);
        if retained.pool().is_some() {
            if self.needs_slots(other.num_groups) {
                // A donor has one row per group. Count misses before applying any partial states.
                let misses = (0..other.num_groups)
                    .filter(|&gid| {
                        if other.keys.null_group() == Some(gid as u32) {
                            return false;
                        }
                        let hash = other.keys.hash_at(&other.hashes, gid);
                        !self.contains_key(hash, |group| {
                            self.keys.eq_stored(group, &other.keys, gid, &ctx)
                        })
                    })
                    .count();
                if let Err(error) = self.admit_groups(misses, retained) {
                    self.keys.finish_merge(before, before, &other.keys, ctx);
                    return Err(error);
                }
            }
            self.reserve_payload(extra);
        } else {
            self.reserve_for_additional(extra);
        }
        for o_gid in 0..other.num_groups {
            let t_gid = self.find_or_insert_stored(
                &other.keys,
                o_gid,
                other.keys.hash_at(&other.hashes, o_gid),
                &ctx,
            );
            self.accs
                .merge_group_from(t_gid as usize, &other.accs, o_gid);
        }
        self.keys
            .finish_merge(before, self.num_groups, &other.keys, ctx);
        Ok(())
    }

    pub(super) fn split_into_partitions_nonempty(
        mut self,
        num_partitions: usize,
    ) -> Vec<(usize, Self)> {
        if self.num_groups == 0 {
            return Vec::new();
        }
        let p_mask = num_partitions - 1;
        let mut counts = vec![0usize; num_partitions];
        let null_group = self.keys.null_group();
        for o_gid in 0..self.num_groups {
            let p = if null_group == Some(o_gid as u32) {
                0
            } else {
                let h = self.keys.hash_at(&self.hashes, o_gid);
                ((h >> 48) as usize) & p_mask
            };
            counts[p] += 1;
        }
        let cfg = self.keys.config();
        let mut bucket_to_dense = vec![u32::MAX; num_partitions];
        let mut buckets = Vec::new();
        let mut parts = Vec::new();
        for (p, &count) in counts.iter().enumerate() {
            if count == 0 {
                continue;
            }
            let init_cap = (count * 10 / 7 + 1).next_power_of_two().max(16);
            bucket_to_dense[p] = parts.len() as u32;
            buckets.push(p);
            parts.push(Self::with_config(
                &cfg,
                Arc::clone(&self.accs.specs),
                init_cap,
            ));
        }
        let ctxs = self.keys.prepare_split_targets(&mut parts, self.num_groups);
        for o_gid in 0..self.num_groups {
            let h = self.keys.hash_at(&self.hashes, o_gid);
            let p = if null_group == Some(o_gid as u32) {
                0
            } else {
                ((h >> 48) as usize) & p_mask
            };
            let d = bucket_to_dense[p] as usize;
            let t_gid = parts[d].find_or_insert_stored(&self.keys, o_gid, h, &ctxs[d]);
            parts[d]
                .accs
                .merge_group_from(t_gid as usize, &self.accs, o_gid);
        }
        buckets.into_iter().zip(parts).collect()
    }

    pub(super) fn split_into_partitions(mut self, num_partitions: usize) -> Vec<Self> {
        let p_mask = num_partitions - 1;
        let cfg = self.keys.config();
        let per_part = (self.num_groups / num_partitions).max(16);
        let init_cap = (per_part * 10 / 7 + 1).next_power_of_two();
        let mut parts: Vec<Self> = (0..num_partitions)
            .map(|_| Self::with_config(&cfg, Arc::clone(&self.accs.specs), init_cap))
            .collect();
        let ctxs = self.keys.prepare_split_targets(&mut parts, self.num_groups);
        for o_gid in 0..self.num_groups {
            let h = self.keys.hash_at(&self.hashes, o_gid);
            let p = if self.keys.null_group() == Some(o_gid as u32) {
                0
            } else {
                ((h >> 48) as usize) & p_mask
            };
            let t_gid = parts[p].find_or_insert_stored(&self.keys, o_gid, h, &ctxs[p]);
            parts[p]
                .accs
                .merge_group_from(t_gid as usize, &self.accs, o_gid);
        }
        parts
    }

    /// Splits a single partition from an `old_partitions`-way table into
    /// `factor = new_partitions / old_partitions` finer sub-partitions using the next
    /// `log2(factor)` hash bits above `old_partitions - 1`.
    /// Each entry in partition `p` maps to sub-partition `sub` at global index `p + sub *
    /// old_partitions`, which is bit-identical to `((h >> 48) as usize) & (new_partitions -
    /// 1)`.
    pub(super) fn split_into_sub_partitions(
        mut self,
        old_partitions: usize,
        new_partitions: usize,
    ) -> Vec<Self> {
        debug_assert!(old_partitions.is_power_of_two());
        debug_assert!(new_partitions.is_power_of_two() && new_partitions > old_partitions);
        let factor = new_partitions / old_partitions;
        let shift = old_partitions.trailing_zeros();
        let sub_mask = factor - 1;
        let cfg = self.keys.config();
        if self.num_groups == 0 {
            return (0..factor)
                .map(|_| Self::with_config(&cfg, Arc::clone(&self.accs.specs), 16))
                .collect();
        }
        let per_part = (self.num_groups / factor).max(16);
        let init_cap = (per_part * 10 / 7 + 1).next_power_of_two();
        let mut parts: Vec<Self> = (0..factor)
            .map(|_| Self::with_config(&cfg, Arc::clone(&self.accs.specs), init_cap))
            .collect();
        let ctxs = self.keys.prepare_split_targets(&mut parts, self.num_groups);
        let null_group = self.keys.null_group();
        for o_gid in 0..self.num_groups {
            let h = self.keys.hash_at(&self.hashes, o_gid);
            let sub = if null_group == Some(o_gid as u32) {
                0
            } else {
                (((h >> 48) as usize) >> shift) & sub_mask
            };
            let t_gid = parts[sub].find_or_insert_stored(&self.keys, o_gid, h, &ctxs[sub]);
            parts[sub]
                .accs
                .merge_group_from(t_gid as usize, &self.accs, o_gid);
        }
        parts
    }

    pub(super) fn emit_batches_with(
        mut self,
        output_schema: &Arc<Schema>,
        mode: &HashAggMode,
        batch_size: usize,
        mut on_batch: impl FnMut(RowVector) -> exn::Result<(), crate::error::ExecError>,
    ) -> exn::Result<(), crate::error::ExecError> {
        let total = self.num_groups;
        if total == 0 {
            return Ok(());
        }
        let b_size = batch_size.max(1);
        let backing = self.keys.prepare_emit();
        let mut start = 0usize;
        while start < total {
            let len = (total - start).min(b_size);
            let mut cols = self.keys.emit_keys(start, len, &backing);
            cols.extend(self.accs.emit_columns(start, len, mode.clone())?);
            on_batch(
                RowVector::new_with_rows(Arc::clone(output_schema), cols, len)
                    .map_err(crate::error::ExecError::from_vector)?,
            )?;
            start += len;
        }
        Ok(())
    }

    pub(super) fn emit_batches(
        self,
        output_schema: &Arc<Schema>,
        mode: &HashAggMode,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, crate::error::ExecError> {
        self.emit_final_batches(output_schema, mode, batch_size, None)
    }

    pub(super) fn emit_final_batches(
        self,
        output_schema: &Arc<Schema>,
        mode: &HashAggMode,
        batch_size: usize,
        sink: Option<super::FinalGroupSink<'_>>,
    ) -> exn::Result<Vec<RowVector>, crate::error::ExecError> {
        let mut out = Vec::new();
        self.emit_batches_with(output_schema, mode, batch_size, |batch| {
            if let Some(consume) = sink {
                out.extend(consume(batch)?);
            } else {
                out.push(batch);
            }
            Ok(())
        })?;
        Ok(out)
    }
}

#[cfg(test)]
mod large_slab_tests {
    use super::*;

    #[test]
    fn substantial_first_batch_reuses_a_large_slab_after_observed_inserts() {
        let size = MAX_ADOPTED_INPUT_SLAB_BYTES * 2;
        let bytes = Arc::new(vec![b'a'; size]);
        let input = Arc::new(vec![StringBuffer::Owned(bytes.clone())]);
        let mut arena = StringArena::default();
        assert!(arena.prepare_shared_input(&input, usize::MAX).is_none());
        let first = StringView::new_out_of_line(&bytes[..size / 4], 0, 0);
        let copied = store_str_view_with_base(first, &input, None, &mut arena);
        let next = StringView::new_out_of_line(&bytes[size / 4..], 0, (size / 4) as u32);
        let reused = store_str_view_with_base(next, &input, None, &mut arena);
        assert_ne!(stored_view_bytes(&copied, &arena).as_ptr(), bytes.as_ptr());
        assert_eq!(
            stored_view_bytes(&reused, &arena).as_ptr(),
            bytes[size / 4..].as_ptr()
        );

        let mut copied = StringArena::default();
        let text = vec![b'b'; 600 * 1024];
        let a = store_str_bytes(&text, &mut copied);
        let b = store_str_bytes(&text, &mut copied);
        assert_ne!(a.out_of_line_loc().0, b.out_of_line_loc().0);
        assert_eq!(
            stored_view_bytes(&a, &copied),
            stored_view_bytes(&b, &copied)
        );
    }

    #[test]
    fn large_recurring_slab_adoption_requires_live_keys_and_headroom() {
        let size = MAX_ADOPTED_INPUT_SLAB_BYTES + 4096;
        let bytes = Arc::new(vec![b'x'; size]);
        let input = Arc::new(vec![StringBuffer::Owned(bytes.clone())]);
        let mut arena = StringArena::default();
        assert!(arena.prepare_shared_input(&input, usize::MAX).is_none());
        assert!(arena.prepare_shared_input(&input, usize::MAX).is_none());
        let first = StringView::new_out_of_line(&bytes[..size / 2], 0, 0);
        let copied = store_str_view_with_base(first, &input, None, &mut arena);
        assert!(arena.prepare_shared_input(&input, size - 1).is_none());
        let base = arena.prepare_shared_input(&input, size).unwrap();
        let last = StringView::new_out_of_line(&bytes[size / 2..], 0, (size / 2) as u32);
        let retained = store_str_view_with_base(last, &input, Some(base), &mut arena);
        assert_eq!(stored_view_bytes(&copied, &arena), &bytes[..size / 2]);
        assert_eq!(
            stored_view_bytes(&retained, &arena).as_ptr(),
            bytes[size / 2..].as_ptr()
        );
        let unrelated = Arc::new(vec![StringBuffer::Owned(Arc::new(vec![0; size]))]);
        assert!(arena.prepare_shared_input(&unrelated, usize::MAX).is_none());
        assert!(arena.prepare_shared_input(&unrelated, usize::MAX).is_none());
    }
}

#[cfg(test)]
mod group_id_tests {
    use super::*;

    #[test]
    fn group_capacity_rejects_the_empty_slot_sentinel_before_insertion() {
        assert!(check_group_capacity(MAX_GROUPS - 1, 1).is_ok());
        let error = check_group_capacity(MAX_GROUPS - 1, 2).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::QuotaExceeded);
        assert!(check_group_capacity(MAX_GROUPS, 1).is_err());
        assert!(check_group_capacity(usize::MAX, usize::MAX).is_err());

        let mut groups = MAX_GROUPS - 1;
        assert_eq!(next_group_id(&mut groups), u32::MAX - 1);
        assert_eq!(groups, MAX_GROUPS);
        let mut full = MAX_GROUPS;
        let insert = std::panic::catch_unwind(move || next_group_id(&mut full));
        assert!(insert.is_err(), "group u32::MAX must never be assigned");
    }
}

#[cfg(test)]
mod slot_hash_tests {
    use super::*;

    /// Mean distance from each group's home slot to the slot holding it.
    fn mean_probe_length<K: GroupKeyStore>(
        table: &AggHashTable<K>,
        hash: impl Fn(usize) -> u64,
    ) -> f64 {
        let mask = table.slots.len() - 1;
        let ids = if K::TAG_SLOTS { mask as u32 } else { u32::MAX };
        let mut total = 0;
        for (slot, &entry) in table.slots.iter().enumerate() {
            if entry != u32::MAX {
                let home =
                    AggHashTable::<K>::slot_key(hash((entry & ids) as usize)) as usize & mask;
                total += slot.wrapping_sub(home) & mask;
            }
        }
        total as f64 / table.num_groups as f64
    }

    #[test]
    fn keys_sharing_exchange_bucket_bits_spread_across_home_slots() {
        // A 64-bucket exchange routes on the low six hash bits, so one worker
        // can receive only keys that agree on them.
        let keys: Vec<i64> = (0..)
            .filter(|&k: &i64| goose_ir::hash::hash_u64(k as u64) & 63 == 0)
            .take(10_000)
            .collect();
        let mut table = I64AggTable::with_config(&DataType::Int64, Arc::new(vec![]), 16);
        for (gid, &k) in keys.iter().enumerate() {
            let hash = goose_ir::hash::hash_u64(k as u64);
            assert_eq!(table.find_or_insert(k, hash), gid as u32);
        }
        for (gid, &k) in keys.iter().enumerate() {
            let hash = goose_ir::hash::hash_u64(k as u64);
            assert_eq!(table.find_or_insert(k, hash), gid as u32);
        }
        assert_eq!(table.num_groups, keys.len());
        let mask = table.slots.len() - 1;
        let homes: goose_ir::hash::TableSet<usize> = keys
            .iter()
            .map(|&k| slot_hash(goose_ir::hash::hash_u64(k as u64)) as usize & mask)
            .collect();
        // The raw low bits would leave at most one home slot in 64 reachable.
        assert!(
            homes.len() > keys.len() / 2,
            "{} distinct homes",
            homes.len()
        );
        let mean = mean_probe_length(&table, |gid| goose_ir::hash::hash_u64(keys[gid] as u64));
        assert!(mean < 2.0, "mean probe length {mean}");

        // String keys also derive their slot tags from the mixed hash.
        let mut strings = Utf8AggTable::new(Arc::new(vec![]), 16);
        let names: Vec<String> = (0..).map(|i| format!("key-{i}")).take(4096).collect();
        let hash = |gid: usize| goose_ir::hash::hash_u64(gid as u64) << 6;
        for _ in 0..2 {
            for (gid, name) in names.iter().enumerate() {
                let view = StringView::new_inline(name.as_bytes());
                let found = strings.find_or_insert_view(view, &[], hash(gid));
                assert_eq!(found, gid as u32);
            }
        }
        assert!(mean_probe_length(&strings, hash) < 2.0);
    }
}
