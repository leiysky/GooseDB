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
    groups: WitnessGroups,
    charge: MemoryReservation,
    pub(super) metrics: Arc<OperatorMetrics>,
}

/// Keys and extrema share one probe slot. Zero has a separate slot so every
/// signed integer is representable without an occupancy flag on the hot path.
#[derive(Default)]
struct WitnessGroups {
    slots: Vec<(i64, Extrema)>,
    zero: Option<Extrema>,
    count: usize,
}

impl WitnessGroups {
    fn slots_for(entries: usize) -> Option<usize> {
        entries
            .max(4)
            .checked_mul(4)?
            .div_ceil(3)
            .checked_next_power_of_two()
    }

    fn position(slots: &[(i64, Extrema)], key: i64) -> usize {
        let mask = slots.len() - 1;
        let mut pos = goose_ir::hash::hash_u64(key as u64) as usize & mask;
        while slots[pos].0 != 0 && slots[pos].0 != key {
            pos = (pos + 1) & mask;
        }
        pos
    }

    fn get(&self, key: &i64) -> Option<&Extrema> {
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
            .and_then(|n| n.checked_mul(size_of::<(i64, Extrema)>()).map(|b| (n, b)))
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
        next.resize_with(slots, || (0, Extrema::empty()));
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
            self.zero.get_or_insert_with(Extrema::empty);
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
            p.limit_bytes() < usize::MAX
                && exact_bytes <= (p.limit_bytes() / 64).min(p.available_bytes() / 16)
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
    if pool.limit_bytes() == usize::MAX {
        return true;
    }
    let Some(rows) = spec.candidate_rows else {
        return false;
    };
    let index = WitnessGroups::slots_for(rows)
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
        batches: &BatchStream,
        ctx: &ExecutionContext<'_>,
        metrics: Arc<OperatorMetrics>,
    ) -> exn::Result<Option<Self>, ExecError> {
        let mut index = Self {
            spec,
            metrics,
            groups: WitnessGroups::default(),
            charge: MemoryReservation::new(ctx.memory_pool.clone(), "Candidate join index"),
        };
        // Leave headroom for the witness scan and any neighboring live state. A refusal
        // resumes the ordinary join before its right input is opened.
        let available = ctx
            .memory_pool
            .as_ref()
            .map_or(usize::MAX, |p| p.available_bytes());
        let budget = available / 4;
        // When candidates already occupy spill storage, their observed row count
        // bounds the final index. One allocation avoids overlapping old and new
        // hash tables and leaves at least a third of the pool free for replay.
        if batches.has_disk_segments() {
            let _ = index.groups.reserve(
                batches.num_rows(),
                available - available / 3,
                &mut index.charge,
            );
        }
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
        let keys = self.groups.keys();
        let (lo, hi) = keys
            .clone()
            .fold((i64::MAX, i64::MIN), |(lo, hi), v| (lo.min(v), hi.max(v)));
        let selectivity = count as f64 / domain as f64;
        let range = match right.schema().field(self.spec.right_key).data_type {
            DataType::Int32 => {
                RuntimeFilter::from_i32_range(name, lo as i32, hi as i32, selectivity)
            }
            DataType::Int64 => RuntimeFilter::from_i64_range(name, lo, hi, selectivity),
            _ => return None,
        };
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
            range.with_integer_bitset(keys, exact_bytes).or_else(|| {
                charge.shrink(exact_bytes);
                None
            })?
        } else {
            if bloom_bytes > budget {
                return None;
            }
            charge.try_grow(bloom_bytes).ok()?;
            range.with_integer_bloom(keys, count)?
        };
        Some(
            filter
                .with_producer_join_id(self.metrics.join_id)
                .advisory(),
        )
    }

    pub(super) fn observe(&self, batch: &RowVector) {
        let start = Instant::now();
        if let Some(sel) = &batch.selection {
            self.observe_rows(batch, sel.iter_selected());
        } else {
            self.observe_rows(batch, 0..batch.num_rows);
        }
        self.metrics.add_rows_in(batch.active_rows() as u64);
        self.metrics.add_batches_in(1);
        self.metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    }

    fn observe_rows(&self, batch: &RowVector, rows: impl Iterator<Item = usize>) {
        let keys = batch.column(self.spec.right_key);
        let values = batch.column(self.spec.right_value);
        // Merge adjacent witnesses in batch-local registers before sharing their extrema
        // with other drivers. Repeated runs of the same key still merge commutatively.
        let flush = |(key, lo, hi)| {
            if let Some(group) = self.groups.get(&key) {
                group.observe(lo, hi);
            }
        };
        let clustered = batch.num_rows >= 32
            && crate::operators::has_clustered_prefix(
                (0..batch.num_rows).map(|r| integer(keys, r)),
            );
        if !clustered {
            for row in rows {
                if let Some(group) = integer(keys, row).and_then(|k| self.groups.get(&k)) {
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
}

pub(super) struct CandidateJoin {
    index: CandidateIndex,
    semi: bool,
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
        for row in 0..batch.num_rows {
            let active = batch.selection.as_ref().is_none_or(|s| s.is_selected(row));
            let matches = active
                && integer(batch.column(spec.left_key), row)
                    .and_then(|key| self.index.groups.get(&key))
                    .zip(integer(batch.column(spec.left_value), row))
                    .is_some_and(|(group, value)| group.matches(value, spec.comparison));
            keep.push(active && matches == self.semi);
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

pub(super) fn build(
    plan: &PhysicalPlan,
    spec: Spec,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'static>, Option<StreamStep>), ExecError> {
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
    let start = Instant::now();
    let actual_rows = batches.num_rows();
    let within_ratio = actual_rows as u64 <= spec.witness_rows / 4;
    let index = if within_ratio {
        CandidateIndex::create(spec, &batches, ctx, Arc::clone(&metrics))?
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
        let mut groups = WitnessGroups::default();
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
            groups: WitnessGroups::default(),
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
}
