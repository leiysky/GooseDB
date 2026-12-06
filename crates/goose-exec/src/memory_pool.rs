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
use parking_lot::Mutex;

pub(crate) type SharedSlabs = TableMap<(usize, usize), usize>;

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
    limit_bytes: usize,
    container: Option<goose_vector::ContainerMemory>,
    parent: Option<Arc<MemoryPool>>,
    reserved_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
    slabs: Mutex<TableMap<(usize, usize), (usize, usize)>>,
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
            parent: None,
            reserved_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
            slabs: Mutex::default(),
        })
    }

    pub(crate) fn for_execution(parent: Option<&Arc<Self>>, limit: Option<usize>) -> Arc<Self> {
        let limit = limit.unwrap_or(usize::MAX);
        match parent {
            Some(parent) => {
                let limit = limit.min(parent.limit_bytes);
                parent.subpool(limit, Arc::new(SpillArbiter::new(limit)))
            }
            None => Self::new(limit),
        }
    }

    /// Limits a group's retained state while charging every reservation to the
    /// enclosing query. The parent remains available for transient source work.
    pub(crate) fn child(self: &Arc<Self>, limit_bytes: usize) -> Arc<Self> {
        self.subpool(limit_bytes, self.spill_arbiter.clone())
    }

    fn subpool(
        self: &Arc<Self>,
        limit_bytes: usize,
        spill_arbiter: Arc<SpillArbiter>,
    ) -> Arc<Self> {
        Arc::new(Self {
            limit_bytes: limit_bytes.min(self.limit_bytes),
            container: None,
            spill_arbiter,
            parent: Some(self.clone()),
            reserved_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
            slabs: Mutex::default(),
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
            self.reserve_query(bytes, operator)?;
            if let Err(error) = parent.try_reserve(bytes, operator) {
                self.reserved_bytes.fetch_sub(bytes, Ordering::AcqRel);
                return Err(error);
            }
            return Ok(());
        }
        if let Some(container) = &self.container {
            container
                .try_reserve(bytes, operator)
                .map_err(ExecError::from_vector)?;
            if let Err(error) = self.reserve_query(bytes, operator) {
                container.release(bytes);
                return Err(error);
            }
            return Ok(());
        }
        self.reserve_query(bytes, operator)
    }

    fn reserve_query(&self, bytes: usize, operator: &str) -> exn::Result<(), ExecError> {
        if self.limit_bytes == usize::MAX {
            let prev = self.reserved_bytes.fetch_add(bytes, Ordering::Relaxed);
            let next = prev.saturating_add(bytes);
            self.peak_bytes.fetch_max(next, Ordering::Relaxed);
            return Ok(());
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
                Ok(_) => {
                    self.peak_bytes.fetch_max(next, Ordering::Relaxed);
                    return Ok(());
                }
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

    /// Charge returned by dropping this reservation and any slabs it alone leases.
    pub(crate) fn releasable_charge(&self) -> usize {
        let Some(pool) = &self.pool else { return 0 };
        let shared = pool.slabs.lock();
        self.slabs
            .keys()
            .filter_map(|key| shared.get(key))
            .filter(|(refs, _)| *refs == 1)
            .fold(self.bytes, |total, (_, size)| total.saturating_add(*size))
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
        let mut shared = pool.slabs.lock();
        let added = next
            .iter()
            .filter(|(key, _)| !shared.contains_key(key))
            .map(|(_, bytes)| *bytes)
            .fold(private.saturating_sub(self.bytes), usize::saturating_add);
        let removed = self
            .slabs
            .keys()
            .filter(|key| !next.contains_key(key))
            .filter_map(|key| {
                shared
                    .get(key)
                    .filter(|(refs, _)| *refs == 1)
                    .map(|(_, bytes)| *bytes)
            })
            .fold(self.bytes.saturating_sub(private), usize::saturating_add);
        // Reserve the net growth before publishing either refcount change.
        pool.try_reserve(added.saturating_sub(removed), self.label)?;
        for key in self.slabs.keys().filter(|key| !next.contains_key(key)) {
            let (refs, _) = shared.get_mut(key).expect("referenced slab");
            *refs -= 1;
            if *refs == 0 {
                shared.remove(key);
            }
        }
        for (&key, &bytes) in next.iter().filter(|(key, _)| !self.slabs.contains_key(key)) {
            shared.entry(key).or_insert((0, bytes)).0 += 1;
        }
        pool.release(removed.saturating_sub(added));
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
        debug_assert!(self.bytes == 0 && self.slabs.is_empty());
        let Some(pool) = &self.pool else {
            return Ok(());
        };
        let mut shared = pool.slabs.lock();
        let new_bytes = slabs
            .iter()
            .filter(|(key, _)| !shared.contains_key(key))
            .fold(private, |sum, (_, bytes)| sum.saturating_add(*bytes));
        let transfer = donor.as_ref().map_or(0, |donor| {
            debug_assert!(donor
                .pool
                .as_ref()
                .is_some_and(|source| Arc::ptr_eq(pool, source)));
            donor.bytes.min(new_bytes)
        });
        pool.try_reserve(new_bytes - transfer, self.label)?;
        if let Some(donor) = donor {
            donor.bytes -= transfer;
        }
        for (&key, &bytes) in &slabs {
            shared.entry(key).or_insert((0, bytes)).0 += 1;
        }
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
    }
}
