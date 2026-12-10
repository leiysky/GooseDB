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

//! Per-query thread-safe memory accounting pool and RAII operator reservations.
//!
//! Stateful execution operators (`HashAgg`, `HashJoin`, `Sort`, `TopN`, `Window`) reserve memory
//! against a query-scoped [`MemoryPool`] before large allocations or table growth. When a
//! reservation would exceed the configured limit, [`MemoryReservation::try_grow`] returns
//! `ExecError::memory_limit_exceeded` (`ErrorCode::MemoryLimitExceeded`), and dropping the guard
//! releases all reserved bytes deterministically — even on error or panic unwind.

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use goose_ir::hash::TableMap;
use goose_vector::RowVector;
use parking_lot::RwLock;

pub(crate) type SharedSlabs = TableMap<SlabKey, usize>;

type SlabKey = (usize, usize);
type AcquiredAndMissing = (Vec<SlabKey>, Vec<(SlabKey, usize)>);

const SLAB_SHARDS: usize = 64;

#[inline]
fn try_inc_nonzero(refs: &AtomicUsize) -> bool {
    let mut cur = refs.load(Ordering::Acquire);
    while cur > 0 {
        match refs.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(actual) => cur = actual,
        }
    }
    false
}

#[inline]
fn try_dec_above_one(refs: &AtomicUsize) -> bool {
    let mut cur = refs.load(Ordering::Acquire);
    while cur > 1 {
        match refs.compare_exchange_weak(cur, cur - 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(actual) => cur = actual,
        }
    }
    false
}

#[derive(Debug, Default)]
#[repr(align(64))]
struct SlabShard {
    entries: RwLock<TableMap<(usize, usize), (AtomicUsize, usize)>>,
}

#[inline]
fn slab_shard_idx(key: (usize, usize)) -> usize {
    let mixed = (key.0 as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ (key.1 as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    ((mixed ^ (mixed >> 32)) as usize) & (SLAB_SHARDS - 1)
}

fn new_slab_shards() -> Box<[SlabShard; SLAB_SHARDS]> {
    Box::new(std::array::from_fn(|_| SlabShard::default()))
}

fn group_by_shard<T: Copy>(
    items: impl IntoIterator<Item = (usize, T)>,
    cap: usize,
) -> ([usize; SLAB_SHARDS + 1], Vec<T>) {
    let mut raw = Vec::with_capacity(cap);
    let mut counts = [0usize; SLAB_SHARDS];
    for (s, item) in items {
        counts[s] += 1;
        raw.push((s, item));
    }
    let mut offsets = [0usize; SLAB_SHARDS + 1];
    for s in 0..SLAB_SHARDS {
        offsets[s + 1] = offsets[s] + counts[s];
    }
    let total = offsets[SLAB_SHARDS];
    let mut grouped = Vec::with_capacity(total);
    if total == 0 {
        return (offsets, grouped);
    }
    let mut write_pos = [0usize; SLAB_SHARDS];
    write_pos.copy_from_slice(&offsets[..SLAB_SHARDS]);
    let first = raw[0].1;
    grouped.resize(total, first);
    for (s, item) in raw {
        let idx = write_pos[s];
        grouped[idx] = item;
        write_pos[s] = idx + 1;
    }
    (offsets, grouped)
}

use crate::error::ExecError;
use crate::spill_arbiter::SpillArbiter;

/// Leave space for the hash index and row metadata when rereading each spill partition.
pub(crate) fn spill_partitions(volume: usize, pool: Option<&MemoryPool>) -> usize {
    let available = pool.map_or(8 * 1024 * 1024, MemoryPool::available_bytes);
    volume
        .div_ceil((available / 4).max(1))
        .clamp(4, 64)
        .next_power_of_two()
}

/// Thread-safe per-query memory budget shared across all operators and driver threads.
#[derive(Debug)]
pub struct MemoryPool {
    pub(crate) spill_arbiter: Arc<SpillArbiter>,
    /// Executions below this pool arbitrate with its consumers instead of a fresh arbiter,
    /// so a worker job's stages and shuffle decoders can spill each other's state.
    inherit_arbiter: bool,
    limit_bytes: usize,
    container: Option<goose_vector::ContainerMemory>,
    parent: Option<Arc<MemoryPool>>,
    reserved_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
    slabs: Box<[SlabShard; SLAB_SHARDS]>,
}

impl MemoryPool {
    pub fn new(limit_bytes: usize) -> Arc<Self> {
        let container = goose_vector::ContainerMemory::current();
        let limit_bytes = container
            .as_ref()
            .map_or(limit_bytes, |budget| limit_bytes.min(budget.limit()));
        Arc::new(Self {
            limit_bytes,
            container,
            spill_arbiter: Arc::new(SpillArbiter::new(limit_bytes)),
            inherit_arbiter: false,
            parent: None,
            reserved_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
            slabs: new_slab_shards(),
        })
    }

    pub(crate) fn for_execution(parent: Option<&Arc<Self>>, limit: Option<usize>) -> Arc<Self> {
        let limit = limit.unwrap_or(usize::MAX);
        match parent {
            Some(parent) => {
                let limit = limit.min(parent.limit_bytes);
                let arbiter = if parent.inherit_arbiter {
                    parent.spill_arbiter.clone()
                } else {
                    Arc::new(SpillArbiter::new(limit))
                };
                parent.subpool(limit, arbiter, parent.inherit_arbiter)
            }
            None => Self::new(limit),
        }
    }

    /// Limits a group's retained state while charging every reservation to the
    /// enclosing query. The parent remains available for transient source work.
    pub(crate) fn child(self: &Arc<Self>, limit_bytes: usize) -> Arc<Self> {
        self.subpool(
            limit_bytes,
            self.spill_arbiter.clone(),
            self.inherit_arbiter,
        )
    }

    /// Like [`Self::child`], but every descendant, including each execution's pool,
    /// registers its spillable consumers with `arbiter`.
    pub(crate) fn child_with_arbiter(
        self: &Arc<Self>,
        limit_bytes: usize,
        arbiter: Arc<SpillArbiter>,
    ) -> Arc<Self> {
        self.subpool(limit_bytes, arbiter, true)
    }

    fn subpool(
        self: &Arc<Self>,
        limit_bytes: usize,
        spill_arbiter: Arc<SpillArbiter>,
        inherit_arbiter: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            limit_bytes: limit_bytes.min(self.limit_bytes),
            container: None,
            spill_arbiter,
            inherit_arbiter,
            parent: Some(self.clone()),
            reserved_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
            slabs: new_slab_shards(),
        })
    }

    /// Creates an unbounded tracking-only pool (`limit_bytes = usize::MAX`) that measures
    /// lock-free peak memory consumption without enforcing a hard cap.
    pub fn unbounded() -> Arc<Self> {
        Self::new(usize::MAX)
    }

    pub fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    pub fn is_bounded(&self) -> bool {
        self.limit_bytes < usize::MAX
    }

    pub fn reserved_bytes(&self) -> usize {
        self.reserved_bytes.load(Ordering::Acquire)
    }

    /// Current headroom for spill planning. Admission still checks every ancestor
    /// atomically because other stages may consume this space concurrently.
    pub(crate) fn available_bytes(&self) -> usize {
        let local = self.limit_bytes.saturating_sub(self.reserved_bytes());
        self.parent
            .as_ref()
            .map_or(local, |parent| local.min(parent.available_bytes()))
    }

    pub fn peak_bytes(&self) -> usize {
        self.peak_bytes.load(Ordering::Acquire)
    }

    /// Atomically attempts to reserve `bytes` for `operator`, failing with
    /// `ErrorCode::MemoryLimitExceeded` if `reserved + bytes > limit_bytes`.
    pub fn try_reserve(&self, bytes: usize, operator: &str) -> exn::Result<(), ExecError> {
        if bytes == 0 {
            return Ok(());
        }
        if let Some(parent) = &self.parent {
            // Record the peak only once every ancestor admits the bytes. A refused
            // reservation was never held, so it must not raise this pool's peak.
            let next = self.reserve_query(bytes, operator)?;
            if let Err(error) = parent.try_reserve(bytes, operator) {
                self.reserved_bytes.fetch_sub(bytes, Ordering::AcqRel);
                return Err(error);
            }
            self.peak_bytes.fetch_max(next, Ordering::Relaxed);
            return Ok(());
        }
        if let Some(container) = &self.container {
            container
                .try_reserve(bytes, operator)
                .map_err(ExecError::from_vector)?;
            let next = self
                .reserve_query(bytes, operator)
                .inspect_err(|_| container.release(bytes))?;
            self.peak_bytes.fetch_max(next, Ordering::Relaxed);
            return Ok(());
        }
        let next = self.reserve_query(bytes, operator)?;
        self.peak_bytes.fetch_max(next, Ordering::Relaxed);
        Ok(())
    }

    /// Adds `bytes` to this pool's own counter and returns the new total. The caller
    /// records the peak after all enclosing budgets admit the reservation.
    fn reserve_query(&self, bytes: usize, operator: &str) -> exn::Result<usize, ExecError> {
        if self.limit_bytes == usize::MAX {
            let prev = self.reserved_bytes.fetch_add(bytes, Ordering::Relaxed);
            return Ok(prev.saturating_add(bytes));
        }
        let mut cur = self.reserved_bytes.load(Ordering::Acquire);
        loop {
            let Some(next) = cur.checked_add(bytes) else {
                exn::bail!(ExecError::memory_limit_exceeded(format!(
                    "{operator} memory reservation overflow (requested {bytes} bytes, limit {} bytes)",
                    self.limit_bytes
                )));
            };
            if next > self.limit_bytes {
                exn::bail!(ExecError::memory_limit_exceeded(format!(
                    "{operator} exceeded query memory limit ({next} > {} bytes, currently reserved {cur} bytes)",
                    self.limit_bytes
                )));
            }
            match self.reserved_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(next),
                Err(actual) => cur = actual,
            }
        }
    }

    /// Releases previously reserved bytes back to the pool.
    pub fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let prev = self.reserved_bytes.fetch_sub(bytes, Ordering::AcqRel);
        if let Some(parent) = &self.parent {
            parent.release(bytes);
        }
        if let Some(container) = &self.container {
            container.release(bytes);
        }
        debug_assert!(
            prev >= bytes,
            "MemoryPool underflow: released {bytes} bytes with only {prev} reserved"
        );
    }

    fn try_acquire_existing_slabs(&self, slabs: &SharedSlabs) -> AcquiredAndMissing {
        let mut acquired = Vec::with_capacity(slabs.len());
        let mut missing = Vec::new();
        if slabs.len() <= 8 {
            for (&key, &bytes) in slabs {
                let shard = &self.slabs[slab_shard_idx(key)];
                let guard = shard.entries.read();
                if let Some((refs, _)) = guard.get(&key) {
                    if try_inc_nonzero(refs) {
                        acquired.push(key);
                        continue;
                    }
                }
                missing.push((key, bytes));
            }
            return (acquired, missing);
        }
        let (offsets, grouped) = group_by_shard(
            slabs
                .iter()
                .map(|(&key, &bytes)| (slab_shard_idx(key), (key, bytes))),
            slabs.len(),
        );
        for s in 0..SLAB_SHARDS {
            let slice = &grouped[offsets[s]..offsets[s + 1]];
            if slice.is_empty() {
                continue;
            }
            let guard = self.slabs[s].entries.read();
            for &(key, bytes) in slice {
                if let Some((refs, _)) = guard.get(&key) {
                    if try_inc_nonzero(refs) {
                        acquired.push(key);
                        continue;
                    }
                }
                missing.push((key, bytes));
            }
        }
        (acquired, missing)
    }

    fn release_slab_keys(&self, keys: impl IntoIterator<Item = SlabKey>, count_hint: usize) {
        if count_hint == 0 {
            return;
        }
        if count_hint <= 8 {
            for key in keys {
                let shard = &self.slabs[slab_shard_idx(key)];
                let released_fast = {
                    let guard = shard.entries.read();
                    guard
                        .get(&key)
                        .is_some_and(|(refs, _)| try_dec_above_one(refs))
                };
                if !released_fast {
                    let mut guard = shard.entries.write();
                    let remove_bytes = {
                        let (refs, bytes) = guard.get(&key).expect("referenced slab");
                        let prev = refs.fetch_sub(1, Ordering::AcqRel);
                        debug_assert!(prev >= 1);
                        (prev == 1).then_some(*bytes)
                    };
                    if let Some(bytes) = remove_bytes {
                        guard.remove(&key);
                        self.release(bytes);
                    }
                }
            }
            return;
        }
        let (offsets, grouped) = group_by_shard(
            keys.into_iter().map(|key| (slab_shard_idx(key), key)),
            count_hint,
        );
        let mut last_refs: Vec<(usize, SlabKey)> = Vec::new();
        for s in 0..SLAB_SHARDS {
            let slice = &grouped[offsets[s]..offsets[s + 1]];
            if slice.is_empty() {
                continue;
            }
            let guard = self.slabs[s].entries.read();
            for &key in slice {
                let ok = guard
                    .get(&key)
                    .is_some_and(|(refs, _)| try_dec_above_one(refs));
                if !ok {
                    last_refs.push((s, key));
                }
            }
        }
        let mut i = 0usize;
        while i < last_refs.len() {
            let s = last_refs[i].0;
            let mut end = i + 1;
            while end < last_refs.len() && last_refs[end].0 == s {
                end += 1;
            }
            let mut guard = self.slabs[s].entries.write();
            let mut freed = 0usize;
            for &(_, key) in &last_refs[i..end] {
                let remove_bytes = {
                    let (refs, bytes) = guard.get(&key).expect("referenced slab");
                    let prev = refs.fetch_sub(1, Ordering::AcqRel);
                    debug_assert!(prev >= 1);
                    (prev == 1).then_some(*bytes)
                };
                if let Some(bytes) = remove_bytes {
                    guard.remove(&key);
                    freed = freed.saturating_add(bytes);
                }
            }
            self.release(freed);
            i = end;
        }
    }

    #[cfg(test)]
    pub(crate) fn live_slab_count(&self) -> usize {
        self.slabs.iter().map(|s| s.entries.read().len()).sum()
    }
}

impl Drop for MemoryPool {
    fn drop(&mut self) {
        if let Some(parent) = &self.parent {
            parent.release(*self.reserved_bytes.get_mut());
        }
        if let Some(container) = &self.container {
            container.release(*self.reserved_bytes.get_mut());
        }
    }
}

/// RAII memory reservation owned by a stateful operator or driver state.
///
/// Automatically releases all held bytes to its [`MemoryPool`] on drop.
#[derive(Debug)]
pub struct MemoryReservation {
    pool: Option<Arc<MemoryPool>>,
    bytes: usize,
    label: &'static str,
    slabs: SharedSlabs,
}

impl MemoryReservation {
    pub fn new(pool: Option<Arc<MemoryPool>>, label: &'static str) -> Self {
        Self {
            pool,
            bytes: 0,
            label,
            slabs: SharedSlabs::default(),
        }
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Rank only charged bytes whose physical owner can release them. A row collector
    /// can hold externally borrowed vector buffers not represented by another pool lease.
    pub(crate) fn releasable_batch_bytes(&self, batches: &[RowVector]) -> usize {
        self.releasable_charge()
            .min(batches.iter().map(RowVector::exclusive_bytes).sum())
    }

    pub(crate) fn slab_keys(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        self.slabs.keys().copied()
    }

    /// Charge returned by dropping this reservation and any slabs it alone leases.
    pub(crate) fn releasable_charge(&self) -> usize {
        let Some(pool) = &self.pool else { return 0 };
        if self.slabs.is_empty() {
            return self.bytes;
        }
        let (offsets, grouped) = group_by_shard(
            self.slabs.keys().map(|&key| (slab_shard_idx(key), key)),
            self.slabs.len(),
        );
        let mut total = self.bytes;
        for s in 0..SLAB_SHARDS {
            let slice = &grouped[offsets[s]..offsets[s + 1]];
            if slice.is_empty() {
                continue;
            }
            let guard = pool.slabs[s].entries.read();
            for &key in slice {
                if let Some((refs, bytes)) = guard.get(&key) {
                    if refs.load(Ordering::Acquire) == 1 {
                        total = total.saturating_add(*bytes);
                    }
                }
            }
        }
        total
    }

    pub(crate) fn pool(&self) -> Option<&Arc<MemoryPool>> {
        self.pool.as_ref()
    }

    pub(crate) fn sync_shared_slabs(&mut self, next: SharedSlabs) -> exn::Result<(), ExecError> {
        self.resize_state(self.bytes, next)
    }

    /// Replaces both parts of a live operator's charge in one transaction.
    /// On admission failure the previous private bytes and slab references stay held.
    pub(crate) fn resize_state(
        &mut self,
        private: usize,
        next: SharedSlabs,
    ) -> exn::Result<(), ExecError> {
        if self.slabs == next || self.pool.is_none() {
            return self.try_resize(private);
        }
        let pool = self.pool.as_ref().expect("metered state");
        // Fast path for `clear()` / `Drop`: release private bytes and drop slabs using shared read
        // locks whenever another reservation still references them.
        if next.is_empty() && private <= self.bytes {
            let release_priv = self.bytes - private;
            if release_priv > 0 {
                pool.release(release_priv);
                self.bytes = private;
            }
            let old = std::mem::take(&mut self.slabs);
            let n = old.len();
            pool.release_slab_keys(old.into_keys(), n);
            return Ok(());
        }

        let removed_keys: Vec<(usize, usize)> = self
            .slabs
            .keys()
            .copied()
            .filter(|key| !next.contains_key(key))
            .collect();
        let added_entries: Vec<((usize, usize), usize)> = next
            .iter()
            .filter(|(key, _)| !self.slabs.contains_key(*key))
            .map(|(&key, &bytes)| (key, bytes))
            .collect();

        // Acquire write guards on all touched shards in strictly ascending shard order.
        let mut shard_ids = Vec::with_capacity(removed_keys.len() + added_entries.len());
        for &key in &removed_keys {
            shard_ids.push(slab_shard_idx(key));
        }
        for &(key, _) in &added_entries {
            shard_ids.push(slab_shard_idx(key));
        }
        shard_ids.sort_unstable();
        shard_ids.dedup();
        let mut guards: Vec<_> = shard_ids
            .iter()
            .map(|&s| (s, pool.slabs[s].entries.write()))
            .collect();

        let added = added_entries
            .iter()
            .filter(|(key, _)| {
                let s = slab_shard_idx(*key);
                let pos = shard_ids.binary_search(&s).expect("locked shard");
                !guards[pos].1.contains_key(key)
            })
            .map(|(_, bytes)| *bytes)
            .fold(private.saturating_sub(self.bytes), usize::saturating_add);
        let removed = removed_keys
            .iter()
            .filter_map(|key| {
                let s = slab_shard_idx(*key);
                let pos = shard_ids.binary_search(&s).expect("locked shard");
                guards[pos]
                    .1
                    .get(key)
                    .filter(|(refs, _)| refs.load(Ordering::Acquire) == 1)
                    .map(|(_, bytes)| *bytes)
            })
            .fold(self.bytes.saturating_sub(private), usize::saturating_add);
        // Reserve the net growth before publishing either refcount change.
        pool.try_reserve(added.saturating_sub(removed), self.label)?;
        for &key in &removed_keys {
            let s = slab_shard_idx(key);
            let pos = shard_ids.binary_search(&s).expect("locked shard");
            let remove = {
                let (refs, _) = guards[pos].1.get(&key).expect("referenced slab");
                let prev = refs.fetch_sub(1, Ordering::AcqRel);
                debug_assert!(prev >= 1);
                prev == 1
            };
            if remove {
                guards[pos].1.remove(&key);
            }
        }
        for &(key, bytes) in &added_entries {
            let s = slab_shard_idx(key);
            let pos = shard_ids.binary_search(&s).expect("locked shard");
            if let Some((refs, _)) = guards[pos].1.get(&key) {
                refs.fetch_add(1, Ordering::AcqRel);
            } else {
                guards[pos].1.insert(key, (AtomicUsize::new(1), bytes));
            }
        }
        pool.release(removed.saturating_sub(added));
        drop(guards);
        self.bytes = private;
        self.slabs = next;
        Ok(())
    }

    /// Acquires a batch's private bytes and backing slabs as one transaction. An
    /// upstream operator can transfer its existing private charge into this lease.
    pub(crate) fn charge_batch(
        &mut self,
        private: usize,
        slabs: SharedSlabs,
        donor: Option<&mut Self>,
    ) -> exn::Result<(), ExecError> {
        // Overwriting a live lease would leak its bytes and slab references for the
        // rest of the query, so this is checked in every build.
        if self.bytes != 0 || !self.slabs.is_empty() {
            exn::bail!(ExecError::internal(format!(
                "{} charged a batch into a reservation that already holds {} bytes",
                self.label, self.bytes
            )));
        }
        let Some(pool) = &self.pool else {
            return Ok(());
        };
        // Only a lease from the same pool can hand over its charge. Moving bytes out of
        // another pool's lease would strand them there and undercharge this pool.
        let donor = donor.filter(|donor| self.same_pool(donor));
        if slabs.is_empty() {
            let transfer = donor.as_ref().map_or(0, |d| d.bytes.min(private));
            pool.try_reserve(private - transfer, self.label)?;
            if let Some(donor) = donor {
                donor.bytes -= transfer;
            }
            self.bytes = private;
            return Ok(());
        }

        // Fast path: increment refcounts of already-tracked slabs under shared read locks.
        let (acquired, missing) = pool.try_acquire_existing_slabs(&slabs);
        if missing.is_empty() {
            let transfer = donor.as_ref().map_or(0, |d| d.bytes.min(private));
            if let Err(err) = pool.try_reserve(private - transfer, self.label) {
                let n = acquired.len();
                pool.release_slab_keys(acquired, n);
                return Err(err);
            }
            if let Some(donor) = donor {
                donor.bytes -= transfer;
            }
            self.bytes = private;
            self.slabs = slabs;
            return Ok(());
        }

        // Slow path: acquire write locks only for shards containing new slabs, in ascending order.
        let mut shard_ids: Vec<usize> = missing.iter().map(|&(k, _)| slab_shard_idx(k)).collect();
        shard_ids.sort_unstable();
        shard_ids.dedup();
        let mut guards: Vec<_> = shard_ids
            .iter()
            .map(|&s| (s, pool.slabs[s].entries.write()))
            .collect();

        let new_bytes = missing
            .iter()
            .filter(|(key, _)| {
                let s = slab_shard_idx(*key);
                let pos = shard_ids.binary_search(&s).expect("locked shard");
                !guards[pos].1.contains_key(key)
            })
            .fold(private, |sum, (_, bytes)| sum.saturating_add(*bytes));
        let transfer = donor.as_ref().map_or(0, |d| d.bytes.min(new_bytes));
        if let Err(err) = pool.try_reserve(new_bytes - transfer, self.label) {
            drop(guards);
            let n = acquired.len();
            pool.release_slab_keys(acquired, n);
            return Err(err);
        }
        if let Some(donor) = donor {
            donor.bytes -= transfer;
        }
        for &(key, bytes) in &missing {
            let s = slab_shard_idx(key);
            let pos = shard_ids.binary_search(&s).expect("locked shard");
            if let Some((refs, _)) = guards[pos].1.get(&key) {
                refs.fetch_add(1, Ordering::AcqRel);
            } else {
                guards[pos].1.insert(key, (AtomicUsize::new(1), bytes));
            }
        }
        drop(guards);
        self.bytes = private;
        self.slabs = slabs;
        Ok(())
    }

    /// Releases private capacity and slab memberships that no longer back live state.
    /// A donated or previously uncharged byte is never reserved again by shrinking.
    pub(crate) fn shrink_to(&mut self, private: usize, mut live_slabs: SharedSlabs) {
        self.shrink(self.bytes.saturating_sub(private));
        live_slabs.retain(|key, _| self.slabs.contains_key(key));
        self.sync_shared_slabs(live_slabs)
            .expect("shrinking a reservation cannot require growth");
    }

    pub(crate) fn clear(&mut self) {
        self.shrink_to(0, SharedSlabs::default());
    }

    fn same_pool(&self, other: &Self) -> bool {
        self.pool
            .as_ref()
            .zip(other.pool.as_ref())
            .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
    }

    /// Adopt already-reserved private ingress bytes without double charging the pool.
    pub(crate) fn try_adopt(
        &mut self,
        donor: &mut Self,
        target: usize,
    ) -> exn::Result<(), ExecError> {
        if target > self.bytes && self.same_pool(donor) {
            self.take_charge(donor, target - self.bytes)
        } else {
            self.try_resize(target)
        }
    }

    pub fn try_grow(&mut self, additional: usize) -> exn::Result<(), ExecError> {
        if additional == 0 {
            return Ok(());
        }
        if let Some(pool) = &self.pool {
            pool.try_reserve(additional, self.label)?;
        }
        self.bytes = self.bytes.saturating_add(additional);
        Ok(())
    }

    /// Moves ownership of an already-charged buffer without reopening a reservation race.
    pub(crate) fn take_charge(
        &mut self,
        donor: &mut Self,
        bytes: usize,
    ) -> exn::Result<(), ExecError> {
        debug_assert!(self.same_pool(donor) || (self.pool.is_none() && donor.pool.is_none()));
        let shared = donor.bytes.min(bytes);
        self.try_grow(bytes - shared)?;
        donor.bytes -= shared;
        self.bytes += shared;
        Ok(())
    }

    pub fn shrink(&mut self, delta: usize) {
        let release = delta.min(self.bytes);
        if release == 0 {
            return;
        }
        if let Some(pool) = &self.pool {
            pool.release(release);
        }
        self.bytes -= release;
    }

    /// Adjusts the held reservation to `target_bytes`, growing or shrinking atomically.
    pub fn try_resize(&mut self, target_bytes: usize) -> exn::Result<(), ExecError> {
        if target_bytes > self.bytes {
            self.try_grow(target_bytes - self.bytes)
        } else if target_bytes < self.bytes {
            self.shrink(self.bytes - target_bytes);
            Ok(())
        } else {
            Ok(())
        }
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.clear();
    }
}

/// Estimates total heap bytes held by a slice of [`RowVector`]s, deduplicating shared
/// underlying allocations (such as sliced batches) across the entire slice.
pub(crate) fn estimate_batches_bytes(batches: &[RowVector]) -> usize {
    let mut seen = goose_ir::hash::TableSet::default();
    let mut total = 0usize;
    for b in batches {
        total = total
            .saturating_add(std::mem::size_of::<RowVector>())
            .saturating_add(
                b.columns
                    .capacity()
                    .saturating_mul(std::mem::size_of::<Arc<goose_vector::Vector>>()),
            );
        b.visit_allocations(|id, bytes| {
            if seen.insert(id) {
                total = total.saturating_add(bytes);
            }
        });
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_child_leaves_headroom_without_bypassing_the_shared_limit() {
        let stage = MemoryPool::new(100);
        let operators = stage.child(75);
        let mut state = MemoryReservation::new(Some(operators.clone()), "state");
        state.try_grow(75).unwrap();
        assert!(state.try_grow(1).is_err());
        let mut decode = MemoryReservation::new(Some(stage.clone()), "decode");
        decode.try_grow(25).unwrap();
        assert!(decode.try_grow(1).is_err());
        drop(state);
        decode.try_grow(50).unwrap();
        assert!(operators.try_reserve(26, "state").is_err());
        assert_eq!(operators.reserved_bytes(), 0);
        operators.try_reserve(25, "state").unwrap();
        drop(operators);
        assert_eq!(stage.reserved_bytes(), 75);
        drop(decode);
        assert_eq!(stage.reserved_bytes(), 0);
        assert_eq!(stage.peak_bytes(), 100);
    }

    #[test]
    fn memory_reservation_enforces_limit_and_releases_on_drop() {
        let pool = MemoryPool::new(1024);
        {
            let mut r1 = MemoryReservation::new(Some(Arc::clone(&pool)), "OpA");
            let mut r2 = MemoryReservation::new(Some(Arc::clone(&pool)), "OpB");
            r1.try_grow(600).unwrap();
            r2.try_grow(400).unwrap();
            assert_eq!(pool.reserved_bytes(), 1000);
            assert_eq!(pool.peak_bytes(), 1000);

            let err = r2.try_grow(100).unwrap_err();
            assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
            assert_eq!(pool.reserved_bytes(), 1000);

            r1.try_resize(200).unwrap();
            assert_eq!(pool.reserved_bytes(), 600);
            r2.try_grow(400).unwrap();
            assert_eq!(pool.reserved_bytes(), 1000);
        }
        assert_eq!(pool.reserved_bytes(), 0);
        assert_eq!(pool.peak_bytes(), 1000);
    }
    #[test]
    fn separate_queries_share_container_capacity_and_roll_back_failed_growth() {
        let host = goose_ir::GlobalContext::isolated()
            .cgroup_memory_limit_bytes(Some(4096))
            .build();
        let _host = host.enter();
        let first = MemoryPool::new(1024);
        let second = MemoryPool::unbounded();
        let mut a = MemoryReservation::new(Some(first), "a");
        let mut b = MemoryReservation::new(Some(second), "b");
        a.try_grow(1024).unwrap();
        assert!(a.try_grow(1).is_err());
        b.try_grow(1024).unwrap();
        assert!(b.try_grow(1).is_err());
        drop(a);
        b.try_grow(1024).unwrap();
    }

    #[test]
    fn replacing_private_bytes_and_slabs_is_atomic_at_the_limit() {
        let pool = MemoryPool::new(100);
        let mut lease = MemoryReservation::new(Some(pool.clone()), "HashAgg");
        let old = SharedSlabs::from_iter([((1, 80), 80)]);
        lease.resize_state(20, old).unwrap();
        let next = SharedSlabs::from_iter([((2, 10), 10)]);
        assert!(lease.resize_state(91, next.clone()).is_err());
        assert_eq!(lease.bytes(), 20);
        assert_eq!(pool.reserved_bytes(), 100);
        // Shrinking the last old slab owner pays for growing the private table.
        lease.resize_state(90, next.clone()).unwrap();
        let mut other = MemoryReservation::new(Some(pool.clone()), "Other");
        other.resize_state(0, next).unwrap();
        assert!(lease.resize_state(100, SharedSlabs::default()).is_err());
        assert_eq!(lease.bytes(), 90);
        drop(other);
        lease.resize_state(100, SharedSlabs::default()).unwrap();
        drop(lease);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn failed_shared_slab_replacement_preserves_other_owners() {
        let pool = MemoryPool::new(100);
        let mut first = MemoryReservation::new(Some(pool.clone()), "first");
        let mut second = MemoryReservation::new(Some(pool.clone()), "second");
        let shared = SharedSlabs::from_iter([((1, 60), 60)]);
        first.sync_shared_slabs(shared.clone()).unwrap();
        second.sync_shared_slabs(shared).unwrap();
        let replacement = SharedSlabs::from_iter([((2, 70), 70)]);
        assert!(first.sync_shared_slabs(replacement.clone()).is_err());
        assert_eq!(pool.reserved_bytes(), 60);
        drop(second);
        assert_eq!(pool.reserved_bytes(), 60);
        first.sync_shared_slabs(replacement).unwrap();
        assert_eq!(pool.reserved_bytes(), 70);
        drop(first);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn shrinking_donor_keeps_live_slab_and_does_not_reclaim_transferred_bytes() {
        let pool = MemoryPool::new(100);
        let mut donor = MemoryReservation::new(Some(pool.clone()), "donor");
        let mut output = MemoryReservation::new(Some(pool.clone()), "output");
        let kept = ((1, 20), 20);
        let consumed = ((2, 25), 25);
        let uncharged = ((3, 30), 30);
        donor
            .charge_batch(55, SharedSlabs::from_iter([kept, consumed]), None)
            .unwrap();
        output
            .charge_batch(35, SharedSlabs::from_iter([consumed]), Some(&mut donor))
            .unwrap();
        donor.shrink_to(40, SharedSlabs::from_iter([kept, uncharged]));
        assert_eq!(donor.bytes(), 20);
        assert_eq!(pool.reserved_bytes(), 100);

        output.clear();
        assert_eq!(pool.reserved_bytes(), 40);
        donor.shrink_to(10, SharedSlabs::from_iter([kept]));
        assert_eq!(pool.reserved_bytes(), 30);
        drop(donor);
        assert_eq!(pool.reserved_bytes(), 0);
        assert_eq!(pool.live_slab_count(), 0);
    }

    #[test]
    fn sixteen_thread_shared_slab_push_pop_drop_returns_pool_counts_to_zero() {
        let pool = MemoryPool::new(512 * 1024 * 1024);
        // Simulate a materialized CTE holding 128 shared slabs while 16 consumers repeatedly
        // push/pop/resize/drop overlapping shared and ephemeral slabs (forcing both shared
        // read-lock fast paths and concurrent 1<->0 write-lock transitions).
        let cte_slabs: SharedSlabs = (1usize..=128)
            .map(|id| ((id * 64, 4096 + (id % 7) * 512), 4096 + (id % 7) * 512))
            .collect();
        let mut cte_anchor = MemoryReservation::new(Some(Arc::clone(&pool)), "cte_anchor");
        cte_anchor
            .charge_batch(1024, cte_slabs.clone(), None)
            .unwrap();

        let barrier = std::sync::Barrier::new(16);
        std::thread::scope(|scope| {
            for tid in 0..16usize {
                let pool = Arc::clone(&pool);
                let cte_slabs = &cte_slabs;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    let mut retained: Vec<MemoryReservation> = Vec::with_capacity(8);
                    for iter in 0..400usize {
                        // Mix CTE-anchored slabs (fast path) with ephemeral slabs shared across
                        // threads (racing 0->1 and 1->0 transitions across shards).
                        let mut batch_slabs = SharedSlabs::default();
                        let base = (tid * 13 + iter * 7) % 128;
                        for j in 0..24usize {
                            let id = ((base + j) % 128) + 1;
                            let size = 4096 + (id % 7) * 512;
                            batch_slabs.insert((id * 64, size), size);
                        }
                        for e in 0..6usize {
                            let eid = 10_000 + ((iter + e + tid) % 32);
                            let esize = 2048 + (eid % 5) * 256;
                            batch_slabs.insert((eid * 64, esize), esize);
                        }

                        let mut donor = MemoryReservation::new(Some(Arc::clone(&pool)), "donor");
                        donor.try_grow(512).unwrap();
                        let mut res = MemoryReservation::new(Some(Arc::clone(&pool)), "collect");
                        res.charge_batch(768, batch_slabs, Some(&mut donor))
                            .unwrap();

                        if iter % 5 == 0 {
                            let _ = res.releasable_charge();
                        }
                        if iter % 4 == 0 {
                            // Exercise multi-shard atomic `resize_state` replacing ephemeral slabs.
                            let mut next = SharedSlabs::default();
                            for (&k, &v) in cte_slabs.iter().take(16) {
                                next.insert(k, v);
                            }
                            let eid = 20_000 + ((tid * 17 + iter) % 24);
                            next.insert((eid * 64, 1024), 1024);
                            res.resize_state(384, next).unwrap();
                        }
                        if iter % 7 == 0 {
                            res.shrink_to(128, SharedSlabs::default());
                        }
                        retained.push(res);
                        if retained.len() >= 6 {
                            let popped = retained.swap_remove(iter % retained.len());
                            drop(popped);
                        }
                        drop(donor);
                    }
                    drop(retained);
                });
            }
        });

        let expected_cte_bytes: usize = 1024 + cte_slabs.values().sum::<usize>();
        assert_eq!(pool.reserved_bytes(), expected_cte_bytes);
        assert_eq!(pool.live_slab_count(), cte_slabs.len());
        drop(cte_anchor);
        assert_eq!(pool.reserved_bytes(), 0);
        assert_eq!(pool.live_slab_count(), 0);
    }

    #[test]
    fn sixteen_thread_tight_limit_rollback_stress_preserves_budget_and_zeros_out() {
        // Keep the budget tight enough that even 2 concurrent threads contend,
        // and periodically request an over-limit batch/resize so both rollback
        // paths are deterministically exercised on low-core CI runners.
        let limit = 128 * 1024;
        let pool = MemoryPool::new(limit);
        let charge_rejected = AtomicUsize::new(0);
        let resize_rejected = AtomicUsize::new(0);
        let barrier = std::sync::Barrier::new(16);

        std::thread::scope(|scope| {
            for tid in 0..16usize {
                let pool = Arc::clone(&pool);
                let charge_rejected = &charge_rejected;
                let resize_rejected = &resize_rejected;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    for iter in 0..300usize {
                        let mut slabs = SharedSlabs::default();
                        for j in 0..4usize {
                            let id = 1 + ((tid * 5 + iter + j) % 24);
                            let sz = 16 * 1024;
                            slabs.insert((id * 128, sz), sz);
                        }
                        let mut donor = MemoryReservation::new(Some(Arc::clone(&pool)), "donor");
                        let _ = donor.try_grow(4096);
                        let mut res = MemoryReservation::new(Some(Arc::clone(&pool)), "tight");
                        let charge_private = if iter % 23 == 0 { limit } else { 8192 };
                        match res.charge_batch(charge_private, slabs, Some(&mut donor)) {
                            Ok(()) => {
                                let mut replacement = SharedSlabs::default();
                                let rid = 100 + ((tid + iter) % 16);
                                replacement.insert((rid * 128, 32 * 1024), 32 * 1024);
                                let resize_private = if iter % 19 == 0 { limit } else { 12 * 1024 };
                                if res.resize_state(resize_private, replacement).is_err() {
                                    resize_rejected.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            Err(err) => {
                                assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
                                charge_rejected.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        drop(res);
                        drop(donor);
                    }
                });
            }
        });

        assert!(
            charge_rejected.load(Ordering::Relaxed) > 0
                && resize_rejected.load(Ordering::Relaxed) > 0,
            "tight-limit stress test must exercise both charge_batch and resize_state rollback paths"
        );
        assert!(pool.peak_bytes() <= limit);
        assert_eq!(pool.reserved_bytes(), 0);
        assert_eq!(pool.live_slab_count(), 0);
    }

    #[test]
    fn refused_parent_reservation_does_not_raise_child_peak() {
        let parent = MemoryPool::new(100);
        let child = parent.child(80);
        parent.try_reserve(60, "sibling").unwrap();
        // The child admits 50 locally, but the parent only has 40 left.
        assert!(child.try_reserve(50, "operator").is_err());
        assert_eq!(child.reserved_bytes(), 0);
        assert_eq!(child.peak_bytes(), 0);
        assert_eq!(parent.reserved_bytes(), 60);
        assert_eq!(parent.peak_bytes(), 60);

        child.try_reserve(30, "operator").unwrap();
        assert_eq!(child.peak_bytes(), 30);
        assert_eq!(parent.peak_bytes(), 90);
        // A local refusal leaves both peaks unchanged as well.
        assert!(child.try_reserve(60, "operator").is_err());
        assert_eq!(child.peak_bytes(), 30);
        assert_eq!(parent.peak_bytes(), 90);
        child.release(30);
        parent.release(60);
        assert_eq!(parent.reserved_bytes(), 0);
    }

    #[test]
    fn charge_batch_rejects_live_lease_and_ignores_foreign_donor() {
        let pool = MemoryPool::new(1_000);
        let mut lease = MemoryReservation::new(Some(pool.clone()), "lease");
        lease
            .charge_batch(10, SharedSlabs::from_iter([((1, 40), 40)]), None)
            .unwrap();
        assert_eq!(pool.reserved_bytes(), 50);
        // Charging again would overwrite the held bytes and slab and leak them.
        let error = lease
            .charge_batch(5, SharedSlabs::from_iter([((2, 30), 30)]), None)
            .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Internal);
        assert_eq!(pool.reserved_bytes(), 50);
        assert_eq!(lease.bytes(), 10);
        drop(lease);
        assert_eq!(pool.reserved_bytes(), 0);
        assert_eq!(pool.live_slab_count(), 0);

        // A donor from another pool cannot hand over its charge.
        let other = MemoryPool::new(1_000);
        let mut donor = MemoryReservation::new(Some(other.clone()), "donor");
        donor.try_grow(20).unwrap();
        let mut lease = MemoryReservation::new(Some(pool.clone()), "lease");
        lease
            .charge_batch(20, SharedSlabs::default(), Some(&mut donor))
            .unwrap();
        assert_eq!(pool.reserved_bytes(), 20);
        assert_eq!(donor.bytes(), 20);
        drop(donor);
        drop(lease);
        assert_eq!(other.reserved_bytes(), 0);
        assert_eq!(pool.reserved_bytes(), 0);

        // An unattached lease charges nothing and leaves a donor's charge with the donor.
        let mut donor = MemoryReservation::new(Some(pool.clone()), "donor");
        donor.try_grow(20).unwrap();
        let mut detached = MemoryReservation::new(None, "detached");
        detached
            .charge_batch(20, SharedSlabs::default(), Some(&mut donor))
            .unwrap();
        assert_eq!(detached.bytes(), 0);
        assert_eq!(donor.bytes(), 20);
        drop(donor);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn executions_below_an_arbitrated_pool_share_its_arbiter() {
        let root = MemoryPool::new(1 << 20);
        let standalone = MemoryPool::for_execution(Some(&root), None);
        assert!(!Arc::ptr_eq(&standalone.spill_arbiter, &root.spill_arbiter));
        assert!(!Arc::ptr_eq(
            &MemoryPool::for_execution(Some(&standalone.child(1024)), None).spill_arbiter,
            &standalone.spill_arbiter
        ));

        let job = Arc::new(SpillArbiter::new(1 << 20));
        let stage = root.child_with_arbiter(512 << 10, job.clone());
        let operators = stage.child(256 << 10);
        let execution = MemoryPool::for_execution(Some(&operators), Some(128 << 10));
        for pool in [&stage, &operators, &execution] {
            assert!(Arc::ptr_eq(&pool.spill_arbiter, &job));
        }
        assert_eq!(execution.limit_bytes(), 128 << 10);
        let nested = MemoryPool::for_execution(Some(&execution), None);
        assert!(Arc::ptr_eq(&nested.spill_arbiter, &job));
        assert_eq!(nested.limit_bytes(), 128 << 10);
        // The root keeps its own arbiter and per-execution behavior.
        assert!(!Arc::ptr_eq(&root.spill_arbiter, &job));
    }
}
