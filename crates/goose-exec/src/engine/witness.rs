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

use fastant::Instant;
use goose_vector::BloomFilter;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

mod groups;
mod stacked;
#[cfg(test)]
mod tests;

use self::groups::*;
use self::stacked::*;
use super::*;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_join::membership_budget;
use crate::planner::WitnessSpec as Spec;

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
            crate::planner::filter_lineage::origin(right, self.spec.right_key)?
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
