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

//! Lock-free open-addressing extrema tables indexed by candidate equality key.

use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering::Relaxed;

use goose_ir::BinaryOp;

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;

pub(super) struct Extrema {
    pub(super) minimum: AtomicI64,
    pub(super) maximum: AtomicI64,
}

impl Extrema {
    fn empty() -> Self {
        Self {
            minimum: AtomicI64::new(i64::MAX),
            maximum: AtomicI64::new(i64::MIN),
        }
    }

    pub(super) fn observe(&self, minimum: i64, maximum: i64) {
        if minimum < self.minimum.load(Relaxed) {
            self.minimum.fetch_min(minimum, Relaxed);
        }
        if maximum > self.maximum.load(Relaxed) {
            self.maximum.fetch_max(maximum, Relaxed);
        }
    }

    pub(super) fn matches(&self, value: i64, comparison: BinaryOp) -> bool {
        let (min, max) = (self.minimum.load(Relaxed), self.maximum.load(Relaxed));
        min <= max
            && match comparison {
                BinaryOp::NotEq => value != min || value != max,
                BinaryOp::Lt => value < max,
                BinaryOp::LtEq => value <= max,
                BinaryOp::Gt => value > min,
                BinaryOp::GtEq => value >= min,
                _ => unreachable!("validated integer comparison"),
            }
    }
}

pub(super) trait WitnessSlotValue {
    fn empty() -> Self;
}

impl WitnessSlotValue for Extrema {
    fn empty() -> Self {
        Extrema::empty()
    }
}

impl WitnessSlotValue for [Extrema; 2] {
    fn empty() -> Self {
        [Extrema::empty(), Extrema::empty()]
    }
}

pub(super) struct NotEqState(AtomicI64);

impl NotEqState {
    pub(super) const EMPTY: i64 = i64::MIN;
    pub(super) const MULTIPLE: i64 = i64::MAX;

    pub(super) fn empty() -> Self {
        Self(AtomicI64::new(Self::EMPTY))
    }

    #[inline]
    pub(super) fn observe(&self, minimum: i64, maximum: i64) {
        debug_assert!(minimum > Self::EMPTY && maximum < Self::MULTIPLE);
        if minimum != maximum {
            if self.0.load(Relaxed) != Self::MULTIPLE {
                self.0.store(Self::MULTIPLE, Relaxed);
            }
            return;
        }
        let value = minimum;
        loop {
            let cur = self.0.load(Relaxed);
            if cur == Self::MULTIPLE || cur == value {
                return;
            }
            let next = if cur == Self::EMPTY {
                value
            } else {
                Self::MULTIPLE
            };
            if self
                .0
                .compare_exchange_weak(cur, next, Relaxed, Relaxed)
                .is_ok()
            {
                return;
            }
        }
    }

    #[inline]
    pub(super) fn matches(&self, candidate: i64) -> bool {
        let state = self.0.load(Relaxed);
        state != Self::EMPTY && (state == Self::MULTIPLE || candidate != state)
    }
}

impl WitnessSlotValue for [NotEqState; 2] {
    fn empty() -> Self {
        [NotEqState::empty(), NotEqState::empty()]
    }
}

pub(super) trait DualWitnessValue: WitnessSlotValue {
    fn observe_pair(&self, lo0: i64, hi0: i64, lo1: i64, hi1: i64);
    fn observe_first(&self, value: i64);
    fn observe_second(&self, value: i64);
    fn matches_first(&self, value: i64, comparison: BinaryOp) -> bool;
    fn matches_second(&self, value: i64, comparison: BinaryOp) -> bool;
}

impl DualWitnessValue for [Extrema; 2] {
    #[inline]
    fn observe_pair(&self, lo0: i64, hi0: i64, lo1: i64, hi1: i64) {
        if lo0 <= hi0 {
            self[0].observe(lo0, hi0);
        }
        if lo1 <= hi1 {
            self[1].observe(lo1, hi1);
        }
    }

    #[inline]
    fn observe_first(&self, value: i64) {
        self[0].observe(value, value);
    }

    #[inline]
    fn observe_second(&self, value: i64) {
        self[1].observe(value, value);
    }

    #[inline]
    fn matches_first(&self, value: i64, comparison: BinaryOp) -> bool {
        self[0].matches(value, comparison)
    }

    #[inline]
    fn matches_second(&self, value: i64, comparison: BinaryOp) -> bool {
        self[1].matches(value, comparison)
    }
}

impl DualWitnessValue for [NotEqState; 2] {
    #[inline]
    fn observe_pair(&self, lo0: i64, hi0: i64, lo1: i64, hi1: i64) {
        if lo0 <= hi0 {
            self[0].observe(lo0, hi0);
        }
        if lo1 <= hi1 {
            self[1].observe(lo1, hi1);
        }
    }

    #[inline]
    fn observe_first(&self, value: i64) {
        self[0].observe(value, value);
    }

    #[inline]
    fn observe_second(&self, value: i64) {
        self[1].observe(value, value);
    }

    #[inline]
    fn matches_first(&self, value: i64, comparison: BinaryOp) -> bool {
        debug_assert_eq!(comparison, BinaryOp::NotEq);
        self[0].matches(value)
    }

    #[inline]
    fn matches_second(&self, value: i64, comparison: BinaryOp) -> bool {
        debug_assert_eq!(comparison, BinaryOp::NotEq);
        self[1].matches(value)
    }
}

/// Keys and extrema share one probe slot. Zero has a separate slot so every
/// signed integer is representable without an occupancy flag on the hot path.
pub(super) struct WitnessGroups<V> {
    pub(super) slots: Vec<(i64, V)>,
    zero: Option<V>,
    count: usize,
}

impl<V> Default for WitnessGroups<V> {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            zero: None,
            count: 0,
        }
    }
}

impl<V: WitnessSlotValue> WitnessGroups<V> {
    pub(super) fn slots_for(entries: usize) -> Option<usize> {
        entries
            .max(4)
            .checked_mul(4)?
            .div_ceil(3)
            .checked_next_power_of_two()
    }

    fn position(slots: &[(i64, V)], key: i64) -> usize {
        let mask = slots.len() - 1;
        let mut pos = goose_ir::hash::hash_u64(key as u64) as usize & mask;
        while slots[pos].0 != 0 && slots[pos].0 != key {
            pos = (pos + 1) & mask;
        }
        pos
    }

    pub(super) fn get(&self, key: &i64) -> Option<&V> {
        if *key == 0 {
            return self.zero.as_ref();
        }
        if self.slots.is_empty() {
            return None;
        }
        let (found, extrema) = &self.slots[Self::position(&self.slots, *key)];
        (*found == *key).then_some(extrema)
    }

    fn reserve(
        &mut self,
        entries: usize,
        limit: usize,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        let (slots, bytes) = Self::slots_for(entries)
            .and_then(|n| n.checked_mul(size_of::<(i64, V)>()).map(|b| (n, b)))
            .filter(|(_, bytes)| charge.bytes().saturating_add(*bytes) <= limit)
            .ok_or_else(|| {
                ExecError::memory_limit_exceeded("Candidate join index exceeds headroom")
            })?;
        charge.try_grow(bytes)?;
        let mut next = Vec::new();
        if next.try_reserve_exact(slots).is_err() {
            charge.shrink(bytes);
            exn::bail!(ExecError::memory_limit_exceeded(
                "Candidate join index allocation refused"
            ));
        }
        next.resize_with(slots, || (0, V::empty()));
        for (key, extrema) in self.slots.drain(..).filter(|(key, _)| *key != 0) {
            let pos = Self::position(&next, key);
            next[pos] = (key, extrema);
        }
        self.slots = next;
        charge.shrink(charge.bytes() - bytes);
        Ok(())
    }

    pub(super) fn insert(
        &mut self,
        key: i64,
        budget: usize,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        if key == 0 {
            self.zero.get_or_insert_with(V::empty);
            return Ok(());
        }
        if self.count >= self.slots.len() / 4 * 3 {
            if self.get(&key).is_some() {
                return Ok(());
            }
            self.reserve(self.count + 1, budget, charge)?;
        }
        let pos = Self::position(&self.slots, key);
        if self.slots[pos].0 == 0 {
            self.slots[pos].0 = key;
            self.count += 1;
        }
        Ok(())
    }

    pub(super) fn len(&self) -> usize {
        self.count + usize::from(self.zero.is_some())
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = i64> + Clone + '_ {
        self.slots
            .iter()
            .map(|s| s.0)
            .filter(|key| *key != 0)
            .chain(self.zero.as_ref().map(|_| 0))
    }
}

pub(super) enum WitnessTable {
    Single(WitnessGroups<Extrema>),
    Dual(WitnessGroups<[Extrema; 2]>),
    DualNotEq(WitnessGroups<[NotEqState; 2]>),
}

impl WitnessTable {
    pub(super) fn insert(
        &mut self,
        key: i64,
        budget: usize,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Single(g) => g.insert(key, budget, charge),
            Self::Dual(g) => g.insert(key, budget, charge),
            Self::DualNotEq(g) => g.insert(key, budget, charge),
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Single(g) => g.len(),
            Self::Dual(g) => g.len(),
            Self::DualNotEq(g) => g.len(),
        }
    }

    pub(super) fn key_bounds(&self) -> (i64, i64) {
        match self {
            Self::Single(g) => g
                .keys()
                .fold((i64::MAX, i64::MIN), |(lo, hi), v| (lo.min(v), hi.max(v))),
            Self::Dual(g) => g
                .keys()
                .fold((i64::MAX, i64::MIN), |(lo, hi), v| (lo.min(v), hi.max(v))),
            Self::DualNotEq(g) => g
                .keys()
                .fold((i64::MAX, i64::MIN), |(lo, hi), v| (lo.min(v), hi.max(v))),
        }
    }
}
