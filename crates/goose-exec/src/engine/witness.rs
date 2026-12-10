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

//! For each candidate equality key, two extrema summarize all ordered witness comparisons.
//! Replaying the original candidate batches preserves their payload, duplicates and SQL NULLs.

use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering::Relaxed;

use fastant::Instant;
use goose_ir::BinaryOp;
use goose_vector::BloomFilter;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use super::*;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_join::membership_budget;
use crate::planner::WitnessSpec as Spec;

struct Extrema {
    minimum: AtomicI64,
    maximum: AtomicI64,
}

impl Extrema {
    fn empty() -> Self {
        Self {
            minimum: AtomicI64::new(i64::MAX),
            maximum: AtomicI64::new(i64::MIN),
        }
    }

    fn observe(&self, minimum: i64, maximum: i64) {
        if minimum < self.minimum.load(Relaxed) {
            self.minimum.fetch_min(minimum, Relaxed);
        }
        if maximum > self.maximum.load(Relaxed) {
            self.maximum.fetch_max(maximum, Relaxed);
        }
    }

    fn matches(&self, value: i64, comparison: BinaryOp) -> bool {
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

/// Flat integer lanes avoid scalar construction on the two witness columns of a scan.
/// Dictionary and constant vectors retain the vector's ordinary null and index semantics.
pub(super) fn integer(vector: &Vector, row: usize) -> Option<i64> {
    match vector {
        Vector::Flat(FlatVector::Int64 { values, nulls }) => nulls
            .as_ref()
            .is_none_or(|n| n.is_set(row))
            .then(|| values[row]),
        Vector::Flat(FlatVector::Int32 { values, nulls }) => nulls
            .as_ref()
            .is_none_or(|n| n.is_set(row))
            .then(|| i64::from(values[row])),
        _ => match vector.get_scalar(row) {
            ScalarValue::Int64(x) => Some(x),
            ScalarValue::Int32(x) => Some(i64::from(x)),
            ScalarValue::Null(_) => None,
            _ => unreachable!("validated integer vector"),
        },
    }
}

pub(super) struct CandidateIndex {
    spec: Spec,
    groups: WitnessTable,
    fused: Option<FusedObserve>,
    charge: MemoryReservation,
    pub(super) metrics: Arc<OperatorMetrics>,
}

struct FusedObserve {
    unfiltered_val: usize,
    filtered_val: usize,
    cond_pred: Option<goose_ir::Expr>,
    compact_not_eq: bool,
}

trait WitnessSlotValue {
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

struct NotEqState(AtomicI64);

impl NotEqState {
    const EMPTY: i64 = i64::MIN;
    const MULTIPLE: i64 = i64::MAX;

    fn empty() -> Self {
        Self(AtomicI64::new(Self::EMPTY))
    }

    #[inline]
    fn observe(&self, minimum: i64, maximum: i64) {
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
    fn matches(&self, candidate: i64) -> bool {
        let state = self.0.load(Relaxed);
        state != Self::EMPTY && (state == Self::MULTIPLE || candidate != state)
    }
}

impl WitnessSlotValue for [NotEqState; 2] {
    fn empty() -> Self {
        [NotEqState::empty(), NotEqState::empty()]
    }
}

trait DualWitnessValue: WitnessSlotValue {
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
struct WitnessGroups<V> {
    slots: Vec<(i64, V)>,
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
    fn slots_for(entries: usize) -> Option<usize> {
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

    fn get(&self, key: &i64) -> Option<&V> {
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

    fn insert(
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

    fn len(&self) -> usize {
        self.count + usize::from(self.zero.is_some())
    }

    fn keys(&self) -> impl Iterator<Item = i64> + Clone + '_ {
        self.slots
            .iter()
            .map(|s| s.0)
            .filter(|key| *key != 0)
            .chain(self.zero.as_ref().map(|_| 0))
    }
}

enum WitnessTable {
    Single(WitnessGroups<Extrema>),
    Dual(WitnessGroups<[Extrema; 2]>),
    DualNotEq(WitnessGroups<[NotEqState; 2]>),
}

impl WitnessTable {
    fn insert(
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

    fn len(&self) -> usize {
        match self {
            Self::Single(g) => g.len(),
            Self::Dual(g) => g.len(),
            Self::DualNotEq(g) => g.len(),
        }
    }

    fn key_bounds(&self) -> (i64, i64) {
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

// For a frequently probed witness filter, a larger exact bitmap can avoid materializing
// Bloom false positives. Limit the extra space by both its footprint relative to Bloom
// and the headroom available to this query and its ancestors.
fn repeated_probes_favor_exact(
    keys: usize,
    probe_rows: u64,
    exact_bytes: usize,
    bloom_bytes: usize,
    pool: Option<&MemoryPool>,
) -> bool {
    probe_rows / 16 >= keys as u64
        && exact_bytes <= bloom_bytes.saturating_mul(8)
        && pool.is_some_and(|p| {
            p.is_bounded() && exact_bytes <= (p.limit_bytes() / 64).min(p.available_bytes() / 16)
        })
}

/// Price candidate replay and index growth against the currently free pool. The index
/// retains one key and two extrema per slot and temporarily owns both tables on growth.
pub(super) fn admitted(spec: &Spec, ctx: &ExecutionContext<'_>) -> bool {
    if ctx.spill_runtime.is_some() {
        return true;
    }
    let Some(pool) = &ctx.memory_pool else {
        return true;
    };
    if !pool.is_bounded() {
        return true;
    }
    let Some(rows) = spec.candidate_rows else {
        return false;
    };
    let index = WitnessGroups::<Extrema>::slots_for(rows)
        .unwrap_or(usize::MAX)
        .saturating_mul(size_of::<(i64, Extrema)>());
    let bytes = rows
        .saturating_mul(spec.candidate_width)
        .saturating_add(index)
        .saturating_add(index / 2);
    bytes <= pool.available_bytes() / 2
}

impl CandidateIndex {
    fn create(
        spec: Spec,
        fused: Option<FusedObserve>,
        batches: &BatchStream,
        ctx: &ExecutionContext<'_>,
        metrics: Arc<OperatorMetrics>,
    ) -> exn::Result<Option<Self>, ExecError> {
        let groups = match &fused {
            None => WitnessTable::Single(WitnessGroups::default()),
            Some(f) if f.compact_not_eq => WitnessTable::DualNotEq(WitnessGroups::default()),
            Some(_) => WitnessTable::Dual(WitnessGroups::default()),
        };
        let mut index = Self {
            spec,
            groups,
            fused,
            metrics,
            charge: MemoryReservation::new(ctx.memory_pool.clone(), "Candidate join index"),
        };
        // Leave headroom for the witness scan and any neighboring live state. A refusal
        // resumes the ordinary join before its right input is opened.
        let budget = ctx
            .memory_pool
            .as_ref()
            .map_or(usize::MAX, |p| p.available_bytes() / 4);
        let result = batches.visit_batches(ctx.memory_pool.as_ref(), |b| {
            ctx.check_cancelled()?;
            for row in b.active_indices() {
                if let Some(key) = integer(b.column(spec.left_key), row) {
                    index.groups.insert(key, budget, &mut index.charge)?;
                }
            }
            Ok(())
        });
        match result {
            Ok(()) => Ok(Some(index)),
            Err(e) if e.code == goose_ir::ErrorCode::MemoryLimitExceeded => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Only the unchanged left side is replayed for anti output. A false-positive right
    /// key still goes through the full equality lookup and residual witness comparison.
    fn scan_filter(
        &self,
        right: &PhysicalPlan,
        ctx: &ExecutionContext<'_>,
        charge: &mut MemoryReservation,
    ) -> Option<RuntimeFilter> {
        if !self.spec.can_filter_scan || self.groups.len() == 0 {
            return None;
        }
        let (PhysicalPlan::Scan { spec }, name) =
            filter_lineage::origin(right, self.spec.right_key)?
        else {
            return None;
        };
        let source = ctx.catalog.get(&spec.table_name)?;
        let domain = source
            .estimated_distinct_count(&name)
            .unwrap_or(self.spec.witness_rows);
        let count = self.groups.len();
        if count as u64 > domain / 4 {
            return None;
        }
        let budget = membership_budget(ctx.memory_pool.as_ref(), charge.bytes());
        let (lo, hi) = self.groups.key_bounds();
        let selectivity = count as f64 / domain as f64;
        let schema = right.schema();
        let dt = &schema.field(self.spec.right_key).data_type;
        if !matches!(dt, DataType::Int32 | DataType::Int64) {
            return None;
        }
        let range = RuntimeFilter::from_int_domain(name, dt, lo, hi, None, selectivity)?;
        let span = i128::from(hi) - i128::from(lo);
        let exact_bytes = usize::try_from(span / 64 + 1)
            .unwrap_or(usize::MAX)
            .saturating_mul(8);
        let bloom_bytes = BloomFilter::estimated_bytes(count);
        let use_exact = (exact_bytes <= budget
            && goose_vector::exact_bitset_allowed_with_budget(span, count, budget))
            || repeated_probes_favor_exact(
                count,
                self.spec.witness_rows,
                exact_bytes,
                bloom_bytes,
                ctx.memory_pool.as_deref(),
            );
        let filter = if use_exact && charge.try_grow(exact_bytes).is_ok() {
            let built = match &self.groups {
                WitnessTable::Single(g) => range.with_integer_bitset(g.keys(), exact_bytes),
                WitnessTable::Dual(g) => range.with_integer_bitset(g.keys(), exact_bytes),
                WitnessTable::DualNotEq(g) => range.with_integer_bitset(g.keys(), exact_bytes),
            };
            built.or_else(|| {
                charge.shrink(exact_bytes);
                None
            })?
        } else {
            if bloom_bytes > budget {
                return None;
            }
            charge.try_grow(bloom_bytes).ok()?;
            match &self.groups {
                WitnessTable::Single(g) => range.with_integer_bloom(g.keys(), count)?,
                WitnessTable::Dual(g) => range.with_integer_bloom(g.keys(), count)?,
                WitnessTable::DualNotEq(g) => range.with_integer_bloom(g.keys(), count)?,
            }
        };
        Some(
            filter
                .with_producer_join_id(self.metrics.join_id)
                .advisory(),
        )
    }

    pub(super) fn observe(&self, batch: &RowVector) -> exn::Result<(), ExecError> {
        let start = Instant::now();
        match (&self.groups, &self.fused) {
            (WitnessTable::Single(groups), None) => {
                if let Some(sel) = &batch.selection {
                    self.observe_rows(groups, batch, sel.iter_selected());
                } else {
                    self.observe_rows(groups, batch, 0..batch.num_rows);
                }
            }
            (WitnessTable::Dual(groups), Some(fused)) => {
                self.observe_dual_batch(groups, fused, batch)?;
            }
            (WitnessTable::DualNotEq(groups), Some(fused)) => {
                self.observe_dual_batch(groups, fused, batch)?;
            }
            _ => unreachable!("WitnessTable variant matches fused config"),
        }
        self.metrics.add_rows_in(batch.active_rows() as u64);
        self.metrics.add_batches_in(1);
        self.metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        Ok(())
    }

    fn observe_rows(
        &self,
        groups: &WitnessGroups<Extrema>,
        batch: &RowVector,
        rows: impl Iterator<Item = usize>,
    ) {
        let keys = batch.column(self.spec.right_key);
        let values = batch.column(self.spec.right_value);
        // Merge adjacent witnesses in batch-local registers before sharing their extrema
        // with other drivers. Repeated runs of the same key still merge commutatively.
        let flush = |(key, lo, hi)| {
            if let Some(group) = groups.get(&key) {
                group.observe(lo, hi);
            }
        };
        let clustered = batch.num_rows >= 32
            && crate::operators::has_clustered_prefix(
                (0..batch.num_rows).map(|r| integer(keys, r)),
            );
        if !clustered {
            for row in rows {
                if let Some(group) = integer(keys, row).and_then(|k| groups.get(&k)) {
                    if let Some(value) = integer(values, row) {
                        group.observe(value, value);
                    }
                }
            }
            return;
        }
        let mut run: Option<(i64, i64, i64)> = None;
        for row in rows {
            if let (Some(key), Some(value)) = (integer(keys, row), integer(values, row)) {
                if let Some((last, lo, hi)) = &mut run {
                    if *last == key {
                        *lo = (*lo).min(value);
                        *hi = (*hi).max(value);
                        continue;
                    }
                    flush((*last, *lo, *hi));
                }
                run = Some((key, value, value));
            }
        }
        if let Some(last) = run {
            flush(last);
        }
    }

    fn observe_dual_batch<V: DualWitnessValue>(
        &self,
        groups: &WitnessGroups<V>,
        fused: &FusedObserve,
        batch: &RowVector,
    ) -> exn::Result<(), ExecError> {
        let cond_mask = match &fused.cond_pred {
            Some(pred) => Some(crate::expr_eval::eval_filter(pred, batch)?),
            None => None,
        };
        if let Some(sel) = &batch.selection {
            self.observe_dual_rows(
                groups,
                fused,
                cond_mask.as_ref(),
                batch,
                sel.iter_selected(),
            );
        } else {
            self.observe_dual_rows(groups, fused, cond_mask.as_ref(), batch, 0..batch.num_rows);
        }
        Ok(())
    }

    fn observe_dual_rows<V: DualWitnessValue>(
        &self,
        groups: &WitnessGroups<V>,
        fused: &FusedObserve,
        cond_mask: Option<&SelectivityVector>,
        batch: &RowVector,
        rows: impl Iterator<Item = usize>,
    ) {
        let keys = batch.column(self.spec.right_key);
        let vals0 = batch.column(fused.unfiltered_val);
        let vals1 = batch.column(fused.filtered_val);
        let same_val = fused.unfiltered_val == fused.filtered_val;
        let flush = |(key, lo0, hi0, lo1, hi1): (i64, i64, i64, i64, i64)| {
            if let Some(pair) = groups.get(&key) {
                pair.observe_pair(lo0, hi0, lo1, hi1);
            }
        };
        let clustered = batch.num_rows >= 32
            && crate::operators::has_clustered_prefix(
                (0..batch.num_rows).map(|r| integer(keys, r)),
            );
        if !clustered {
            for row in rows {
                let Some(pair) = integer(keys, row).and_then(|k| groups.get(&k)) else {
                    continue;
                };
                let v0 = integer(vals0, row);
                if let Some(v) = v0 {
                    pair.observe_first(v);
                }
                if cond_mask.is_none_or(|m| m.is_selected(row)) {
                    let v1 = if same_val { v0 } else { integer(vals1, row) };
                    if let Some(v) = v1 {
                        pair.observe_second(v);
                    }
                }
            }
            return;
        }
        let mut run: Option<(i64, i64, i64, i64, i64)> = None;
        for row in rows {
            let Some(key) = integer(keys, row) else {
                continue;
            };
            let v0 = integer(vals0, row);
            let cond = cond_mask.is_none_or(|m| m.is_selected(row));
            let v1 = if cond {
                if same_val {
                    v0
                } else {
                    integer(vals1, row)
                }
            } else {
                None
            };
            if v0.is_none() && v1.is_none() {
                continue;
            }
            if let Some((last, lo0, hi0, lo1, hi1)) = &mut run {
                if *last == key {
                    if let Some(v) = v0 {
                        *lo0 = (*lo0).min(v);
                        *hi0 = (*hi0).max(v);
                    }
                    if let Some(v) = v1 {
                        *lo1 = (*lo1).min(v);
                        *hi1 = (*hi1).max(v);
                    }
                    continue;
                }
                flush((*last, *lo0, *hi0, *lo1, *hi1));
            }
            let (lo0, hi0) = v0.map_or((i64::MAX, i64::MIN), |v| (v, v));
            let (lo1, hi1) = v1.map_or((i64::MAX, i64::MIN), |v| (v, v));
            run = Some((key, lo0, hi0, lo1, hi1));
        }
        if let Some(last) = run {
            flush(last);
        }
    }
}

struct StackedFilterSpec {
    /// Extrema slot 0 check (unfiltered side).
    val0: usize,
    cmp0: BinaryOp,
    semi0: bool,
    /// Extrema slot 1 check (filtered side).
    val1: usize,
    cmp1: BinaryOp,
    semi1: bool,
}

pub(super) struct CandidateJoin {
    index: CandidateIndex,
    semi: bool,
    stacked: Option<StackedFilterSpec>,
    output: Arc<Schema>,
    projection: Option<Vec<usize>>,
    pub(super) metrics: Arc<OperatorMetrics>,
    witness: ExecutionProfileNode,
    name: String,
}

impl CandidateJoin {
    pub(super) fn filter(&self, mut batch: RowVector) -> Option<RowVector> {
        let start = Instant::now();
        let spec = &self.index.spec;
        let mut keep = MutableBitmap::with_capacity(batch.num_rows);
        match (&self.index.groups, &self.stacked) {
            (WitnessTable::Single(groups), None) => {
                for row in 0..batch.num_rows {
                    let active = batch.selection.as_ref().is_none_or(|s| s.is_selected(row));
                    let matches = active
                        && integer(batch.column(spec.left_key), row)
                            .and_then(|key| groups.get(&key))
                            .zip(integer(batch.column(spec.left_value), row))
                            .is_some_and(|(group, value)| group.matches(value, spec.comparison));
                    keep.push(active && matches == self.semi);
                }
            }
            (WitnessTable::Dual(groups), Some(st)) => {
                Self::filter_dual(groups, st, spec.left_key, &batch, &mut keep);
            }
            (WitnessTable::DualNotEq(groups), Some(st)) => {
                Self::filter_dual(groups, st, spec.left_key, &batch, &mut keep);
            }
            _ => unreachable!("WitnessTable variant matches stacked config"),
        }
        self.metrics.add_rows_in(batch.active_rows() as u64);
        self.metrics.add_batches_in(1);
        batch = batch.with_selection(SelectivityVector::from_bitmap(keep.freeze()));
        let n = batch.active_rows();
        if n != 0 {
            if let Some(cols) = &self.projection {
                batch.columns = cols.iter().map(|i| Arc::clone(batch.column(*i))).collect();
            }
            batch.schema = Arc::clone(&self.output);
            self.metrics.add_rows_out(n as u64);
            self.metrics.add_batches_out(1);
        }
        self.metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        (n != 0).then_some(batch)
    }

    fn filter_dual<V: DualWitnessValue>(
        groups: &WitnessGroups<V>,
        st: &StackedFilterSpec,
        left_key: usize,
        batch: &RowVector,
        keep: &mut MutableBitmap,
    ) {
        let key_col = batch.column(left_key);
        let val0_col = batch.column(st.val0);
        let val1_col = batch.column(st.val1);
        let same_val = st.val0 == st.val1;
        for row in 0..batch.num_rows {
            let active = batch.selection.as_ref().is_none_or(|s| s.is_selected(row));
            if !active {
                keep.push(false);
                continue;
            }
            let pair = integer(key_col, row).and_then(|key| groups.get(&key));
            let v0 = integer(val0_col, row);
            let v1 = if same_val { v0 } else { integer(val1_col, row) };
            let m0 = pair
                .zip(v0)
                .is_some_and(|(p, v)| p.matches_first(v, st.cmp0));
            let m1 = pair
                .zip(v1)
                .is_some_and(|(p, v)| p.matches_second(v, st.cmp1));
            keep.push(m0 == st.semi0 && m1 == st.semi1);
        }
    }

    pub(super) fn profile(&self, child: ExecutionProfileNode) -> ExecutionProfileNode {
        ExecutionProfileNode {
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: self.metrics.join_id,
                ..Default::default()
            },
            operator: self.name.clone(),
            metrics: self.metrics.snapshot(),
            children: vec![child, self.witness.clone()],
        }
    }
}

struct WitnessScanInfo<'a> {
    spec: &'a goose_ir::TableScanSpec,
    key_col: usize,
    val_col: usize,
    residual_filter: Option<goose_ir::Expr>,
    predicates: Vec<goose_ir::Expr>,
}

fn extract_witness_scan<'a>(
    mut plan: &'a PhysicalPlan,
    mut key_slot: usize,
    mut val_slot: usize,
) -> Option<WitnessScanInfo<'a>> {
    let mut predicates = Vec::new();
    let mut residual_filter = None;
    if let PhysicalPlan::Project { input, exprs, .. } = plan {
        let input_schema = input.schema();
        if !exprs
            .iter()
            .all(|e| goose_function::expr_is_infallible(e, Some(&input_schema)))
        {
            return None;
        }
        key_slot = filter_lineage::column_index(exprs.get(key_slot)?, &input_schema)?;
        val_slot = filter_lineage::column_index(exprs.get(val_slot)?, &input_schema)?;
        plan = input;
    }
    if let PhysicalPlan::Filter { input, predicate } = plan {
        let input_schema = input.schema();
        if !goose_function::expr_is_infallible(predicate, Some(&input_schema)) {
            return None;
        }
        residual_filter = Some(predicate.clone());
        predicates.push(predicate.clone());
        plan = input;
    }
    let PhysicalPlan::Scan { spec } = plan else {
        return None;
    };
    if spec.limit.is_some() || !spec.key_sets.is_empty() {
        return None;
    }
    for f in &spec.filters {
        if !goose_function::expr_is_infallible(f, Some(&spec.schema)) {
            return None;
        }
        if !predicates.contains(f) {
            predicates.push(f.clone());
        }
    }
    let map_proj = |slot: usize| -> Option<usize> {
        match &spec.projection {
            Some(proj) => proj.get(slot).copied(),
            None => (slot < spec.schema.len()).then_some(slot),
        }
    };
    let key_col = map_proj(key_slot)?;
    let val_col = map_proj(val_slot)?;
    Some(WitnessScanInfo {
        spec,
        key_col,
        val_col,
        residual_filter,
        predicates,
    })
}

struct StackedWitnessPlan<'a> {
    inner_plan: &'a PhysicalPlan,
    inner_left: &'a PhysicalPlan,
    inner_join_type: JoinType,
    outer_join_type: JoinType,
    fused_scan: PhysicalPlan,
    fused_spec: Spec,
    fused_observe: FusedObserve,
    stacked_filter: StackedFilterSpec,
    combined_projection: Option<Vec<usize>>,
    output_schema: Arc<Schema>,
}

fn column_excludes_not_eq_sentinels(
    spec: &goose_ir::TableScanSpec,
    col_idx: usize,
    ctx: &ExecutionContext<'_>,
) -> bool {
    let field = spec.schema.field(col_idx);
    match field.data_type {
        DataType::Int32 => true,
        DataType::Int64 => ctx
            .catalog
            .get(&spec.table_name)
            .and_then(|source| source.integer_bounds(&field.name))
            .is_some_and(|(lo, hi)| {
                lo > i128::from(NotEqState::EMPTY) && hi < i128::from(NotEqState::MULTIPLE)
            }),
        _ => false,
    }
}

fn match_stacked_witness<'a>(
    outer_plan: &'a PhysicalPlan,
    outer_spec: Spec,
    ctx: &ExecutionContext<'_>,
) -> Option<StackedWitnessPlan<'a>> {
    let PhysicalPlan::HashJoin {
        left: outer_left,
        right: outer_right,
        join_type: outer_join_type,
        output_projection: outer_proj,
        schema: outer_schema,
        ..
    } = outer_plan
    else {
        return None;
    };
    let PhysicalPlan::HashJoin {
        left: inner_left,
        right: inner_right,
        join_type: inner_join_type,
        output_projection: inner_proj,
        build_side: crate::planner::BuildSide::Left(crate::planner::LeftBuild::Witness(inner_spec)),
        ..
    } = outer_left.as_ref()
    else {
        return None;
    };
    if !matches!(inner_join_type, JoinType::LeftSemi | JoinType::LeftAnti)
        || !matches!(outer_join_type, JoinType::LeftSemi | JoinType::LeftAnti)
    {
        return None;
    }
    let map_through_inner = |slot: usize| -> Option<usize> {
        match inner_proj {
            Some((l_cols, _)) => l_cols.get(slot).copied(),
            None => Some(slot),
        }
    };
    let outer_left_key = map_through_inner(outer_spec.left_key)?;
    let outer_left_value = map_through_inner(outer_spec.left_value)?;
    if outer_left_key != inner_spec.left_key {
        return None;
    }
    let combined_projection = match (inner_proj, outer_proj) {
        (None, None) => None,
        (Some((il, _)), None) => Some(il.clone()),
        (None, Some((ol, _))) => Some(ol.clone()),
        (Some((il, _)), Some((ol, _))) => ol
            .iter()
            .map(|&i| il.get(i).copied())
            .collect::<Option<Vec<_>>>()
            .map(Some)?,
    };
    let expected_cols = combined_projection
        .as_ref()
        .map_or_else(|| inner_left.schema().len(), Vec::len);
    if expected_cols != outer_schema.len() {
        return None;
    }

    let inner_scan =
        extract_witness_scan(inner_right, inner_spec.right_key, inner_spec.right_value)?;
    let outer_scan =
        extract_witness_scan(outer_right, outer_spec.right_key, outer_spec.right_value)?;
    let same_table_layout = inner_scan.spec.table_name == outer_scan.spec.table_name
        && inner_scan.spec.schema.len() == outer_scan.spec.schema.len()
        && inner_scan
            .spec
            .schema
            .fields
            .iter()
            .zip(&outer_scan.spec.schema.fields)
            .all(|(a, b)| a.name == b.name && a.data_type == b.data_type);
    if !same_table_layout || inner_scan.key_col != outer_scan.key_col {
        return None;
    }

    // Slot 0 = unfiltered (or shared-filter) witness, Slot 1 = conditionally filtered witness.
    // Always keep the filtered scan's `TableScanSpec` as `base_spec` so `cond_preds`'s bound
    // `ColumnId`s resolve against `base_spec.schema`.
    let (
        base_spec,
        shared_filters,
        shared_residual,
        cond_preds,
        unfiltered_val_col,
        filtered_val_col,
        stacked_filter,
    ) = if outer_scan.predicates.is_empty() {
        (
            inner_scan.spec,
            Vec::new(),
            None,
            inner_scan.predicates,
            outer_scan.val_col,
            inner_scan.val_col,
            StackedFilterSpec {
                val0: outer_left_value,
                cmp0: outer_spec.comparison,
                semi0: *outer_join_type == JoinType::LeftSemi,
                val1: inner_spec.left_value,
                cmp1: inner_spec.comparison,
                semi1: *inner_join_type == JoinType::LeftSemi,
            },
        )
    } else if inner_scan.predicates.is_empty() {
        (
            outer_scan.spec,
            Vec::new(),
            None,
            outer_scan.predicates,
            inner_scan.val_col,
            outer_scan.val_col,
            StackedFilterSpec {
                val0: inner_spec.left_value,
                cmp0: inner_spec.comparison,
                semi0: *inner_join_type == JoinType::LeftSemi,
                val1: outer_left_value,
                cmp1: outer_spec.comparison,
                semi1: *outer_join_type == JoinType::LeftSemi,
            },
        )
    } else if inner_scan.predicates == outer_scan.predicates
        && inner_scan.spec.filters == outer_scan.spec.filters
        && inner_scan.residual_filter == outer_scan.residual_filter
    {
        (
            inner_scan.spec,
            inner_scan.spec.filters.clone(),
            inner_scan.residual_filter,
            Vec::new(),
            inner_scan.val_col,
            outer_scan.val_col,
            StackedFilterSpec {
                val0: inner_spec.left_value,
                cmp0: inner_spec.comparison,
                semi0: *inner_join_type == JoinType::LeftSemi,
                val1: outer_left_value,
                cmp1: outer_spec.comparison,
                semi1: *outer_join_type == JoinType::LeftSemi,
            },
        )
    } else {
        return None;
    };

    let mut proj_cols = vec![inner_scan.key_col, unfiltered_val_col, filtered_val_col];
    let mut all_resolved = true;
    for pred in cond_preds.iter().chain(shared_residual.iter()) {
        let _ = pred.any_expr(&mut |node| {
            if let goose_ir::Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = node
            {
                if let Some(slot) = base_spec
                    .schema
                    .resolve_column(*id, qualifier.as_deref(), name)
                {
                    proj_cols.push(slot);
                } else {
                    all_resolved = false;
                }
            }
            false
        });
    }
    if !all_resolved {
        return None;
    }
    proj_cols.sort_unstable();
    proj_cols.dedup();
    let fused_right_key = proj_cols.binary_search(&inner_scan.key_col).ok()?;
    let unfiltered_val = proj_cols.binary_search(&unfiltered_val_col).ok()?;
    let filtered_val = proj_cols.binary_search(&filtered_val_col).ok()?;

    let mut fused_table_spec = base_spec.clone();
    fused_table_spec.projection = Some(proj_cols);
    fused_table_spec.filters = shared_filters;
    fused_table_spec.key_sets.clear();
    fused_table_spec.limit = None;
    let cond_pred = cond_preds.into_iter().reduce(goose_ir::Expr::and);
    let mut fused_scan = PhysicalPlan::Scan {
        spec: fused_table_spec,
    };
    if let Some(predicate) = shared_residual {
        fused_scan = PhysicalPlan::Filter {
            input: Box::new(fused_scan),
            predicate,
        };
    }
    let witness_rows = inner_spec.witness_rows.max(outer_spec.witness_rows);
    let fused_spec = Spec {
        left_key: inner_spec.left_key,
        right_key: fused_right_key,
        left_value: inner_spec.left_value,
        right_value: unfiltered_val,
        comparison: inner_spec.comparison,
        witness_rows,
        candidate_rows: inner_spec.candidate_rows,
        candidate_width: inner_spec.candidate_width,
        can_filter_scan: inner_spec.can_filter_scan && outer_spec.can_filter_scan,
    };
    let compact_not_eq = stacked_filter.cmp0 == BinaryOp::NotEq
        && stacked_filter.cmp1 == BinaryOp::NotEq
        && column_excludes_not_eq_sentinels(base_spec, unfiltered_val_col, ctx)
        && column_excludes_not_eq_sentinels(base_spec, filtered_val_col, ctx);
    Some(StackedWitnessPlan {
        inner_plan: outer_left.as_ref(),
        inner_left: inner_left.as_ref(),
        inner_join_type: *inner_join_type,
        outer_join_type: *outer_join_type,
        fused_scan,
        fused_spec,
        fused_observe: FusedObserve {
            unfiltered_val,
            filtered_val,
            cond_pred,
            compact_not_eq,
        },
        stacked_filter,
        combined_projection,
        output_schema: Arc::new(outer_schema.clone()),
    })
}

fn build_stacked(
    outer_plan: &PhysicalPlan,
    stacked: StackedWitnessPlan<'_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'static>, Option<StreamStep>), ExecError> {
    let left_result = run_streaming_pipeline(stacked.inner_left, PipelineSinkKind::Collect, ctx)?;
    let GlobalSinkResult::Batches(batches) = left_result.sink_result else {
        unreachable!()
    };
    let metrics = OperatorMetrics::new_join();
    ctx.register_flow_plan(outer_plan, &metrics);
    let start = Instant::now();
    let actual_rows = batches.num_rows();
    let within_ratio = actual_rows as u64 <= stacked.fused_spec.witness_rows / 4;
    let index = if within_ratio {
        CandidateIndex::create(
            stacked.fused_spec,
            Some(stacked.fused_observe),
            &batches,
            ctx,
            Arc::clone(&metrics),
        )?
    } else {
        None
    };
    let batches = if index.is_none() && ctx.spill_runtime.is_some() && ctx.memory_pool.is_some() {
        let disk = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            Arc::clone(&metrics),
            "Candidate join fallback",
        )
        .spill_output(true);
        batches.into_buffer(disk, &|| ctx.check_cancelled())?
    } else {
        batches
    };
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    let Some(index) = index else {
        let source =
            PipelineSource::replay(batches, stacked.inner_left.schema(), left_result.profile);
        let (mid_src, mid_step) =
            super::pipeline::join_materialized_probe(stacked.inner_plan, source, None, ctx)?;
        let mid_res = super::pipeline::run_decomposed_pipeline(
            mid_src,
            mid_step.into_iter().collect(),
            false,
            PipelineSinkKind::Collect,
            ctx,
        )?;
        let GlobalSinkResult::Batches(mid_batches) = mid_res.sink_result else {
            unreachable!()
        };
        let outer_src =
            PipelineSource::replay(mid_batches, stacked.inner_plan.schema(), mid_res.profile);
        return super::pipeline::join_materialized_probe(outer_plan, outer_src, None, ctx);
    };
    let source = PipelineSource::replay(batches, stacked.inner_left.schema(), left_result.profile);
    let filter_start = Instant::now();
    let mut filter_charge = MemoryReservation::new(ctx.memory_pool.clone(), "RuntimeFilter");
    let filters = index
        .scan_filter(&stacked.fused_scan, ctx, &mut filter_charge)
        .into_iter()
        .collect();
    metrics.add_wall_ns(filter_start.elapsed().as_nanos() as u64);
    let right_result = run_pipeline_with_filters(
        &stacked.fused_scan,
        PipelineSinkKind::Witness(&index),
        ctx,
        filters,
    )?;
    drop(filter_charge);
    let name = format!(
        "HashJoinExec ({}+{}, fused candidate extrema, rows={actual_rows}, keys={})",
        stacked.outer_join_type,
        stacked.inner_join_type,
        index.groups.len()
    );
    Ok((
        source,
        Some(StreamStep::CandidateJoin(Box::new(CandidateJoin {
            index,
            semi: stacked.outer_join_type == JoinType::LeftSemi,
            stacked: Some(stacked.stacked_filter),
            output: stacked.output_schema,
            projection: stacked.combined_projection,
            metrics,
            witness: right_result.profile,
            name,
        }))),
    ))
}

pub(super) fn build(
    plan: &PhysicalPlan,
    spec: Spec,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'static>, Option<StreamStep>), ExecError> {
    if let Some(stacked) = match_stacked_witness(plan, spec, ctx) {
        return build_stacked(plan, stacked, ctx);
    }
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        output_projection,
        schema,
        ..
    } = plan
    else {
        unreachable!()
    };
    let left_result = run_streaming_pipeline(left, PipelineSinkKind::Collect, ctx)?;
    let GlobalSinkResult::Batches(batches) = left_result.sink_result else {
        unreachable!()
    };
    let metrics = OperatorMetrics::new_join();
    ctx.register_flow_plan(plan, &metrics);
    let start = Instant::now();
    let actual_rows = batches.num_rows();
    let within_ratio = actual_rows as u64 <= spec.witness_rows / 4;
    let index = if within_ratio {
        CandidateIndex::create(spec, None, &batches, ctx, Arc::clone(&metrics))?
    } else {
        None
    };
    // The full hash build normally runs before any probe batches are held. Preserve
    // that headroom on fallback, without re-opening an exchange or one-shot scan.
    let batches = if index.is_none() && ctx.spill_runtime.is_some() && ctx.memory_pool.is_some() {
        let disk = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            Arc::clone(&metrics),
            "Candidate join fallback",
        )
        .spill_output(true);
        batches.into_buffer(disk, &|| ctx.check_cancelled())?
    } else {
        batches
    };
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    let profile = if index.is_none() {
        metrics.add_rows_out(batches.num_rows() as u64);
        metrics.add_batches_out(batches.num_batches() as u64);
        ExecutionProfileNode {
            kind: Kind::Other,
            rf_meta: Default::default(),
            operator: format!(
                "CandidateReplay (regular join fallback, reason={})",
                if within_ratio {
                    "index headroom"
                } else {
                    "observed row ratio"
                }
            ),
            metrics: metrics.snapshot(),
            children: vec![left_result.profile],
        }
    } else {
        left_result.profile
    };
    let source = PipelineSource::replay(batches, left.schema(), profile);
    let Some(index) = index else {
        return super::pipeline::join_materialized_probe(plan, source, None, ctx);
    };
    let filter_start = Instant::now();
    let mut filter_charge = MemoryReservation::new(ctx.memory_pool.clone(), "RuntimeFilter");
    let filters = index
        .scan_filter(right, ctx, &mut filter_charge)
        .into_iter()
        .collect();
    metrics.add_wall_ns(filter_start.elapsed().as_nanos() as u64);
    let right_result =
        run_pipeline_with_filters(right, PipelineSinkKind::Witness(&index), ctx, filters)?;
    drop(filter_charge);
    let name = format!(
        "HashJoinExec ({join_type}, candidate extrema, rows={actual_rows}, keys={})",
        index.groups.len()
    );
    Ok((
        source,
        Some(StreamStep::CandidateJoin(Box::new(CandidateJoin {
            index,
            semi: *join_type == JoinType::LeftSemi,
            stacked: None,
            output: Arc::new(schema.clone()),
            projection: output_projection.as_ref().map(|(left, _)| left.clone()),
            metrics,
            witness: right_result.profile,
            name,
        }))),
    ))
}

#[cfg(test)]
mod tests {
    use goose_ir::Field;
    use goose_ir::TableScanSpec;
    use goose_vector::MemoryTableSource;

    use super::*;

    #[test]
    fn repeated_witness_probes_require_headroom_and_density() {
        let mib = 1024 * 1024;
        let keys = 2 * mib;
        let pool = MemoryPool::new(2048 * mib);
        let exact = |keys: usize, probes, pool: Option<&MemoryPool>| {
            repeated_probes_favor_exact(
                keys,
                probes,
                24 * mib,
                BloomFilter::estimated_bytes(keys),
                pool,
            )
        };
        let probes = keys as u64 * 32;
        assert!(exact(keys, probes, Some(&pool)));
        assert!(!exact(keys, keys as u64, Some(&pool)));
        assert!(!exact(keys / 16, probes, Some(&pool)));
        assert!(!exact(keys, probes, None));
        let mut other = MemoryReservation::new(Some(pool.clone()), "other operator");
        other.try_grow(1800 * mib).unwrap();
        assert!(!exact(keys, probes, Some(&pool)));
    }

    #[test]
    fn witness_slots_preserve_zero_extremes_and_collisions_across_growth() {
        let pool = MemoryPool::new(1 << 20);
        let mut charge = MemoryReservation::new(Some(pool.clone()), "witness fixture");
        let mut groups = WitnessGroups::<Extrema>::default();
        let keys = (0..512)
            .map(|i| i * 256 - 65536)
            .chain([0, i64::MIN, i64::MAX]);
        for k in keys.clone() {
            groups.insert(k, pool.limit_bytes(), &mut charge).unwrap();
            groups.get(&k).unwrap().observe(k, k);
        }
        for k in keys {
            let e = groups.get(&k).unwrap();
            assert_eq!((e.minimum.load(Relaxed), e.maximum.load(Relaxed)), (k, k));
        }
        assert_eq!(groups.len(), 514);
        assert_eq!(groups.keys().count(), groups.len());
        assert!(groups.get(&1).is_none());
        assert_eq!(
            charge.bytes(),
            groups.slots.capacity() * size_of::<(i64, Extrema)>()
        );
    }

    #[test]
    fn finite_pool_without_scratch_requires_a_candidate_estimate() {
        let config = ExecutionConfig::default();
        let catalog = HashMap::new();
        let ctx =
            ExecutionContext::local(&config, &catalog).with_memory_pool(MemoryPool::new(8192));
        let mut spec = Spec {
            left_key: 0,
            right_key: 0,
            left_value: 1,
            right_value: 1,
            comparison: BinaryOp::NotEq,
            witness_rows: 4096,
            candidate_rows: None,
            candidate_width: 16,
            can_filter_scan: false,
        };
        assert!(!admitted(&spec, &ctx));
        spec.candidate_rows = Some(0);
        assert!(admitted(&spec, &ctx));
        spec.candidate_rows = Some(usize::MAX);
        assert!(!admitted(&spec, &ctx));
    }

    #[test]
    fn optional_membership_refuses_low_headroom_and_unselective_domains() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]);
        let table = MemoryTableSource::new("t", schema.clone(), Vec::new());
        let scan = PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema),
        };
        let catalog = HashMap::from([("t".into(), Arc::new(table) as Arc<dyn TableSource>)]);
        let config = ExecutionConfig::default();
        let pool = MemoryPool::new(8192);
        let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
        let mut index = CandidateIndex {
            spec: Spec {
                left_key: 0,
                right_key: 0,
                left_value: 0,
                right_value: 0,
                comparison: BinaryOp::NotEq,
                witness_rows: 4096,
                candidate_rows: Some(1),
                candidate_width: 16,
                can_filter_scan: true,
            },
            groups: WitnessTable::Single(WitnessGroups::default()),
            fused: None,
            charge: MemoryReservation::new(Some(pool.clone()), "index"),
            metrics: OperatorMetrics::new_join(),
        };
        let mut index_charge = MemoryReservation::new(None, "test fixture");
        index
            .groups
            .insert(-1, usize::MAX, &mut index_charge)
            .unwrap();
        let mut charge = MemoryReservation::new(Some(pool.clone()), "filter");
        let mut occupied = MemoryReservation::new(Some(pool.clone()), "occupied");
        occupied.try_grow(8161).unwrap();
        assert!(index.scan_filter(&scan, &ctx, &mut charge).is_none());
        assert_eq!(charge.bytes(), 0);
        occupied.shrink(1);
        let filter = index.scan_filter(&scan, &ctx, &mut charge).unwrap();
        assert!(filter.is_exact());
        assert_eq!(filter.allocated_bytes(), 8);
        assert_eq!(charge.bytes(), filter.allocated_bytes());
        drop(filter);
        drop(occupied);
        drop(charge);
        assert_eq!(pool.reserved_bytes(), 0);
        let mut charge = MemoryReservation::new(Some(pool), "filter");
        index.spec.witness_rows = 1;
        assert!(index.scan_filter(&scan, &ctx, &mut charge).is_none());
        assert_eq!(charge.bytes(), 0);
    }

    #[test]
    fn stacked_witness_fuses_semi_and_anti_in_one_scan_and_preserves_nulls_and_fallback() {
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::Expr;
        use goose_vector::Vector;

        use crate::planner::BuildSide;
        use crate::planner::LeftBuild;

        // Candidate rows (k, v, tag):
        // k=1, v=10: witness has (1,10,flag=0), (1,20,flag=0) -> semi(unfiltered, !=) TRUE,
        // anti(flag=1, !=) TRUE -> KEEP k=2, v=10: witness has (2,10,flag=0), (2,20,flag=1)
        // -> semi TRUE, anti FALSE -> DROP k=3, v=10: witness has (3,10,flag=0) only
        // -> semi FALSE, anti TRUE -> DROP k=4, v=10: no witness rows
        // -> semi FALSE, anti TRUE -> DROP k=1, v=10 (duplicate)
        // -> KEEP (preserve duplicates) k=NULL, v=10
        // -> semi FALSE, anti TRUE -> DROP for Semi+Anti, KEEP for Anti+Anti k=1, v=NULL
        // -> semi FALSE, anti TRUE -> DROP for Semi+Anti, KEEP for Anti+Anti
        let cand_schema = Schema::new(vec![
            Field::new("ck", DataType::Int64, true),
            Field::new("cv", DataType::Int64, true),
            Field::new("tag", DataType::Int64, false),
        ]);
        let wit_schema = Schema::new(vec![
            Field::new("wk", DataType::Int64, true),
            Field::new("wv", DataType::Int64, true),
            Field::new("flag", DataType::Int64, false),
        ]);

        let cand_batch = RowVector::new(
            Arc::new(cand_schema.clone()),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[
                            ScalarValue::Int64(1),
                            ScalarValue::Int64(2),
                            ScalarValue::Int64(3),
                            ScalarValue::Int64(4),
                            ScalarValue::Int64(1),
                            ScalarValue::Null(DataType::Int64),
                            ScalarValue::Int64(1),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[
                            ScalarValue::Int64(10),
                            ScalarValue::Int64(10),
                            ScalarValue::Int64(10),
                            ScalarValue::Int64(10),
                            ScalarValue::Int64(10),
                            ScalarValue::Int64(10),
                            ScalarValue::Null(DataType::Int64),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(100..107).map(ScalarValue::Int64).collect::<Vec<_>>(),
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();

        let wit_batch = RowVector::new(
            Arc::new(wit_schema.clone()),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[
                            ScalarValue::Int64(1),
                            ScalarValue::Int64(1),
                            ScalarValue::Int64(2),
                            ScalarValue::Int64(2),
                            ScalarValue::Int64(3),
                            ScalarValue::Null(DataType::Int64),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[
                            ScalarValue::Int64(10),
                            ScalarValue::Int64(20),
                            ScalarValue::Int64(10),
                            ScalarValue::Int64(20),
                            ScalarValue::Int64(10),
                            ScalarValue::Int64(99),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[
                            ScalarValue::Int64(0),
                            ScalarValue::Int64(0),
                            ScalarValue::Int64(0),
                            ScalarValue::Int64(1),
                            ScalarValue::Int64(0),
                            ScalarValue::Int64(1),
                        ],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();

        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "cand".to_string(),
            Arc::new(MemoryTableSource::new(
                "cand",
                cand_schema.clone(),
                vec![cand_batch],
            )),
        );
        catalog.insert(
            "wit".to_string(),
            Arc::new(MemoryTableSource::new(
                "wit",
                wit_schema.clone(),
                vec![wit_batch],
            )),
        );

        let flag_gt_0 = Expr::BinaryExpr {
            left: Box::new(col("flag")),
            op: BinaryOp::Gt,
            right: Box::new(lit(ScalarValue::Int64(0))),
            data_type: DataType::Boolean,
        };
        let proj_schema = Schema::new(vec![
            Field::new("wk", DataType::Int64, true),
            Field::new("wv", DataType::Int64, true),
        ]);
        let make_wit_right = |filtered: bool| {
            let mut spec = TableScanSpec::new("wit", wit_schema.clone());
            if filtered {
                spec.filters.push(flag_gt_0.clone());
            }
            let scan = PhysicalPlan::Scan { spec };
            let input = if filtered {
                PhysicalPlan::Filter {
                    input: Box::new(scan),
                    predicate: flag_gt_0.clone(),
                }
            } else {
                scan
            };
            PhysicalPlan::Project {
                input: Box::new(input),
                exprs: vec![col("wk"), col("wv")],
                schema: proj_schema.clone(),
            }
        };

        let witness_spec = |witness_rows: u64| Spec {
            left_key: 0,
            right_key: 0,
            left_value: 1,
            right_value: 1,
            comparison: BinaryOp::NotEq,
            witness_rows,
            candidate_rows: Some(7),
            candidate_width: 24,
            can_filter_scan: true,
        };
        let make_stacked = |inner_jt: JoinType, outer_jt: JoinType, witness_rows: u64| {
            let inner = PhysicalPlan::HashJoin {
                left: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("cand", cand_schema.clone()),
                }),
                right: Box::new(make_wit_right(true)),
                join_type: inner_jt,
                on: vec![(col("ck"), col("wk"))],
                null_equals_null: vec![false],
                filter: Some(Expr::BinaryExpr {
                    left: Box::new(col("cv")),
                    op: BinaryOp::NotEq,
                    right: Box::new(col("wv")),
                    data_type: DataType::Boolean,
                }),
                output_projection: None,
                build_side: BuildSide::Left(LeftBuild::Witness(witness_spec(witness_rows))),
                schema: cand_schema.clone(),
            };
            let out_schema = Schema::new(vec![Field::new("tag", DataType::Int64, false)]);
            PhysicalPlan::HashJoin {
                left: Box::new(inner),
                right: Box::new(make_wit_right(false)),
                join_type: outer_jt,
                on: vec![(col("ck"), col("wk"))],
                null_equals_null: vec![false],
                filter: Some(Expr::BinaryExpr {
                    left: Box::new(col("cv")),
                    op: BinaryOp::NotEq,
                    right: Box::new(col("wv")),
                    data_type: DataType::Boolean,
                }),
                output_projection: Some((vec![2], vec![])),
                build_side: BuildSide::Left(LeftBuild::Witness(witness_spec(witness_rows))),
                schema: out_schema,
            }
        };

        let run_tags = |plan: &PhysicalPlan, pool: Option<Arc<MemoryPool>>| -> (Vec<i64>, String) {
            let cfg = ExecutionConfig::default().with_num_drivers(2);
            let mut ctx = ExecutionContext::local(&cfg, &catalog);
            if let Some(p) = pool {
                ctx = ctx.with_memory_pool(p);
            }
            let res = run_streaming_pipeline(plan, PipelineSinkKind::Collect, &ctx).unwrap();
            let GlobalSinkResult::Batches(stream) = res.sink_result else {
                panic!("expected batches");
            };
            let mut tags = Vec::new();
            while let Some(batch) = stream.next_batch().unwrap() {
                for row in batch.active_indices() {
                    let ScalarValue::Int64(t) = batch.column(0).get_scalar(row) else {
                        panic!("expected tag Int64");
                    };
                    tags.push(t);
                }
            }
            tags.sort_unstable();
            (tags, res.profile.operator)
        };

        // 1. Q21-style LeftSemi(unfiltered) over LeftAnti(flag > 0): keeps tags 100 and 104.
        let semi_anti = make_stacked(JoinType::LeftAnti, JoinType::LeftSemi, 1000);
        let (tags, op) = run_tags(&semi_anti, None);
        assert_eq!(tags, vec![100, 104]);
        assert!(op.contains("fused candidate extrema"), "op={op}");

        // 2. Anti over Anti: preserves NULL key (tag 105), NULL value (tag 106), and unmatched
        //    (102, 103).
        let anti_anti = make_stacked(JoinType::LeftAnti, JoinType::LeftAnti, 1000);
        let (tags, op) = run_tags(&anti_anti, None);
        assert_eq!(tags, vec![102, 103, 105, 106]);
        assert!(op.contains("fused candidate extrema"), "op={op}");

        // 3. Fallback path (within_ratio = false: witness_rows = 4 < 7 * 4) matches fused exactly.
        let fallback = make_stacked(JoinType::LeftAnti, JoinType::LeftSemi, 4);
        let (fb_tags, fb_op) = run_tags(&fallback, None);
        assert_eq!(fb_tags, vec![100, 104]);
        assert!(!fb_op.contains("fused candidate extrema"), "fb_op={fb_op}");
    }

    #[test]
    fn compact_not_eq_state_matches_single_slot_size_and_handles_int32_stacked_fusion() {
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::Expr;
        use goose_vector::Vector;

        use crate::planner::BuildSide;
        use crate::planner::LeftBuild;

        assert_eq!(
            size_of::<(i64, [NotEqState; 2])>(),
            size_of::<(i64, Extrema)>()
        );

        let st = NotEqState::empty();
        assert!(!st.matches(10));
        assert!(!st.matches(i64::MIN));
        assert!(!st.matches(i64::MAX));
        st.observe(10, 10);
        assert!(!st.matches(10));
        assert!(st.matches(20));
        assert!(st.matches(i64::MIN));
        assert!(st.matches(i64::MAX));
        // Duplicate value keeps single-value state.
        st.observe(10, 10);
        assert!(!st.matches(10));
        // Distinct value transitions to MULTIPLE.
        st.observe(20, 20);
        assert!(st.matches(10));
        assert!(st.matches(20));
        assert!(st.matches(i64::MIN));
        assert!(st.matches(i64::MAX));

        // Range with lo < hi transitions directly to MULTIPLE.
        let st_range = NotEqState::empty();
        st_range.observe(5, 7);
        assert!(st_range.matches(5));
        assert!(st_range.matches(7));

        // Int32 witness values automatically select compact_not_eq = true.
        let cand_schema = Schema::new(vec![
            Field::new("ck", DataType::Int32, true),
            Field::new("cv", DataType::Int32, true),
            Field::new("tag", DataType::Int32, false),
        ]);
        let wit_schema = Schema::new(vec![
            Field::new("wk", DataType::Int32, true),
            Field::new("wv", DataType::Int32, true),
            Field::new("flag", DataType::Int32, false),
        ]);
        let cand_batch = RowVector::new(
            Arc::new(cand_schema.clone()),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int32,
                        &[
                            ScalarValue::Int32(1),
                            ScalarValue::Int32(2),
                            ScalarValue::Int32(3),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int32,
                        &[
                            ScalarValue::Int32(10),
                            ScalarValue::Int32(10),
                            ScalarValue::Int32(10),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int32,
                        &[
                            ScalarValue::Int32(100),
                            ScalarValue::Int32(101),
                            ScalarValue::Int32(102),
                        ],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let wit_batch = RowVector::new(
            Arc::new(wit_schema.clone()),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int32,
                        &[
                            ScalarValue::Int32(1),
                            ScalarValue::Int32(1),
                            ScalarValue::Int32(2),
                            ScalarValue::Int32(2),
                            ScalarValue::Int32(3),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int32,
                        &[
                            ScalarValue::Int32(10),
                            ScalarValue::Int32(20),
                            ScalarValue::Int32(10),
                            ScalarValue::Int32(20),
                            ScalarValue::Int32(10),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int32,
                        &[
                            ScalarValue::Int32(0),
                            ScalarValue::Int32(0),
                            ScalarValue::Int32(0),
                            ScalarValue::Int32(1),
                            ScalarValue::Int32(0),
                        ],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();

        let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
            (
                "cand32".to_string(),
                Arc::new(MemoryTableSource::new(
                    "cand32",
                    cand_schema.clone(),
                    vec![cand_batch],
                )) as Arc<dyn TableSource>,
            ),
            (
                "wit32".to_string(),
                Arc::new(MemoryTableSource::new(
                    "wit32",
                    wit_schema.clone(),
                    vec![wit_batch],
                )) as Arc<dyn TableSource>,
            ),
        ]);
        let flag_gt_0 = Expr::BinaryExpr {
            left: Box::new(col("flag")),
            op: BinaryOp::Gt,
            right: Box::new(lit(ScalarValue::Int32(0))),
            data_type: DataType::Boolean,
        };
        let make_right = |filtered: bool| {
            let mut spec = TableScanSpec::new("wit32", wit_schema.clone());
            if filtered {
                spec.filters.push(flag_gt_0.clone());
            }
            let scan = PhysicalPlan::Scan { spec };
            if filtered {
                PhysicalPlan::Filter {
                    input: Box::new(scan),
                    predicate: flag_gt_0.clone(),
                }
            } else {
                scan
            }
        };
        let spec = Spec {
            left_key: 0,
            right_key: 0,
            left_value: 1,
            right_value: 1,
            comparison: BinaryOp::NotEq,
            witness_rows: 1000,
            candidate_rows: Some(3),
            candidate_width: 12,
            can_filter_scan: true,
        };
        let inner = PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("cand32", cand_schema.clone()),
            }),
            right: Box::new(make_right(true)),
            join_type: JoinType::LeftAnti,
            on: vec![(col("ck"), col("wk"))],
            null_equals_null: vec![false],
            filter: Some(Expr::BinaryExpr {
                left: Box::new(col("cv")),
                op: BinaryOp::NotEq,
                right: Box::new(col("wv")),
                data_type: DataType::Boolean,
            }),
            output_projection: None,
            build_side: BuildSide::Left(LeftBuild::Witness(spec)),
            schema: cand_schema.clone(),
        };
        let outer = PhysicalPlan::HashJoin {
            left: Box::new(inner),
            right: Box::new(make_right(false)),
            join_type: JoinType::LeftSemi,
            on: vec![(col("ck"), col("wk"))],
            null_equals_null: vec![false],
            filter: Some(Expr::BinaryExpr {
                left: Box::new(col("cv")),
                op: BinaryOp::NotEq,
                right: Box::new(col("wv")),
                data_type: DataType::Boolean,
            }),
            output_projection: Some((vec![2], vec![])),
            build_side: BuildSide::Left(LeftBuild::Witness(spec)),
            schema: Schema::new(vec![Field::new("tag", DataType::Int32, false)]),
        };
        let cfg = ExecutionConfig::default().with_num_drivers(2);
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let stacked = match_stacked_witness(&outer, spec, &ctx).unwrap();
        assert!(stacked.fused_observe.compact_not_eq);
        let res = run_streaming_pipeline(&outer, PipelineSinkKind::Collect, &ctx).unwrap();
        let GlobalSinkResult::Batches(stream) = res.sink_result else {
            panic!("expected batches");
        };
        let mut tags = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in batch.active_indices() {
                let ScalarValue::Int32(t) = batch.column(0).get_scalar(row) else {
                    panic!("expected tag Int32");
                };
                tags.push(t);
            }
        }
        assert_eq!(tags, vec![100]);

        // Shared residual PhysicalPlan::Filter on both stacked witnesses must be preserved
        // (MemoryTableSource does not enforce spec.filters inside read_morsel).
        // With flag > 0 on BOTH joins:
        // - k=1 has no witness rows with flag > 0 -> Semi(wv != 10) is FALSE, Anti(wv != 10) is
        //   TRUE.
        // - k=2 has (2, 20, flag=1) -> Semi(wv != 10) is TRUE.
        // Using LeftSemi(inner, flag > 0, !=) + LeftSemi(outer, flag > 0, !=) keeps ONLY k=2 (tag
        // 101), whereas dropping the shared PhysicalPlan::Filter would also leak k=1 (tag
        // 100).
        let shared_inner = PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("cand32", cand_schema.clone()),
            }),
            right: Box::new(make_right(true)),
            join_type: JoinType::LeftSemi,
            on: vec![(col("ck"), col("wk"))],
            null_equals_null: vec![false],
            filter: Some(Expr::BinaryExpr {
                left: Box::new(col("cv")),
                op: BinaryOp::NotEq,
                right: Box::new(col("wv")),
                data_type: DataType::Boolean,
            }),
            output_projection: None,
            build_side: BuildSide::Left(LeftBuild::Witness(spec)),
            schema: cand_schema,
        };
        let shared_outer = PhysicalPlan::HashJoin {
            left: Box::new(shared_inner),
            right: Box::new(make_right(true)),
            join_type: JoinType::LeftSemi,
            on: vec![(col("ck"), col("wk"))],
            null_equals_null: vec![false],
            filter: Some(Expr::BinaryExpr {
                left: Box::new(col("cv")),
                op: BinaryOp::NotEq,
                right: Box::new(col("wv")),
                data_type: DataType::Boolean,
            }),
            output_projection: Some((vec![2], vec![])),
            build_side: BuildSide::Left(LeftBuild::Witness(spec)),
            schema: Schema::new(vec![Field::new("tag", DataType::Int32, false)]),
        };
        let shared_stacked = match_stacked_witness(&shared_outer, spec, &ctx).unwrap();
        assert!(matches!(
            shared_stacked.fused_scan,
            PhysicalPlan::Filter { .. }
        ));
        let res = run_streaming_pipeline(&shared_outer, PipelineSinkKind::Collect, &ctx).unwrap();
        let GlobalSinkResult::Batches(stream) = res.sink_result else {
            panic!("expected batches");
        };
        let mut shared_tags = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in batch.active_indices() {
                let ScalarValue::Int32(t) = batch.column(0).get_scalar(row) else {
                    panic!("expected tag Int32");
                };
                shared_tags.push(t);
            }
        }
        assert_eq!(shared_tags, vec![101]);
    }
}
