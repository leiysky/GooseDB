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

//! Bypass grouped hashing only after checking a whole local join result.
use goose_ir::DataType;
use goose_ir::JoinType;
use goose_vector::Vector;

use super::*;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::project::ProjectOp;

/// A grouped build creates an opportunity for singleton groups, never a uniqueness proof.
fn grouped_build_key(plan: &PhysicalPlan) -> Option<(&PhysicalPlan, String)> {
    fn strip(mut p: &PhysicalPlan) -> &PhysicalPlan {
        while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = p {
            p = input;
        }
        p
    }
    let mut p = strip(plan);
    while let PhysicalPlan::HashJoin {
        left,
        right,
        join_type: JoinType::Inner | JoinType::Left,
        on,
        ..
    } = p
    {
        if let [(probe, _)] = on.as_slice() {
            if matches!(strip(right), PhysicalPlan::HashAgg { group_exprs, .. } if !group_exprs.is_empty())
            {
                let slot = bare_column_index(probe, &left.schema())?;
                return crate::planner::filter_lineage::origin(left, slot);
            }
        }
        p = strip(left);
    }
    None
}

pub(super) enum Candidate {
    /// Actual key values must be checked before singleton finalization.
    Check {
        key: usize,
        project: Option<ProjectOp>,
    },
}

impl Candidate {
    pub(super) fn new(
        plan: &PhysicalPlan,
        aggregates: &[Expr],
        agg: &HashAggExec,
        schema: &Schema,
        ctx: &ExecutionContext<'_>,
    ) -> Option<Self> {
        // A speculative collect must never deprive a budgeted or partitioned aggregation of memory.
        if ctx.worker_shard.is_some() || ctx.memory_pool.as_ref().is_some_and(|p| p.is_bounded()) {
            return None;
        }
        let groups: Vec<_> = agg
            .group_exprs
            .iter()
            .map(|e| bare_column_index(e, schema))
            .collect::<Option<_>>()?;
        if groups
            .iter()
            .any(|&i| !goose_ir::properties::is_substitutable_eq_type(&schema.field(i).data_type))
        {
            return None;
        }
        let (probe_source, column) = grouped_build_key(plan)?;
        let key = groups.into_iter().find(|&i| {
            matches!(schema.field(i).data_type, DataType::Int32 | DataType::Int64)
                && crate::planner::filter_lineage::origin(plan, i).is_some_and(|(source, name)| {
                    std::ptr::eq(probe_source, source) && name == column
                })
        })?;
        let project = match agg.mode {
            HashAggMode::Final
                if agg.can_finalize_unique_partial(schema)
                    && agg.agg_specs.iter().all(|spec| {
                        goose_ir::properties::is_substitutable_eq_type(&spec.output_type)
                    }) =>
            {
                None
            }
            HashAggMode::Single => {
                let mut exprs = agg.group_exprs.clone();
                for a in aggregates {
                    exprs.push(goose_ir::properties::singleton_aggregate_expr(a, schema)?);
                }
                Some(ProjectOp::new(
                    exprs,
                    agg.output_schema.clone(),
                    OperatorMetrics::new_arc(),
                ))
            }
            _ => return None,
        };
        Some(Self::Check { key, project })
    }

    pub(super) fn proven(
        &self,
        stream: &BatchStream,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<bool, ExecError> {
        let Self::Check { key, .. } = self;
        if stream.has_disk_segments() {
            return Ok(false);
        }
        let n = stream.num_rows();
        let mut reservation =
            MemoryReservation::new(ctx.memory_pool.clone(), "Singleton group proof");
        reservation.try_grow(n.saturating_mul(size_of::<i64>()))?;
        let mut values = Vec::with_capacity(n);
        let mut nulls = 0usize;
        stream.visit_batches(ctx.memory_pool.as_ref(), |batch| {
            ctx.check_cancelled()?;
            let col = batch.column(*key);
            if batch.selection.is_none() {
                match col.as_ref() {
                    Vector::Flat(goose_vector::FlatVector::Int64 {
                        values: v,
                        nulls: None,
                    }) => {
                        values.extend_from_slice(v.as_slice());
                        return Ok(());
                    }
                    Vector::Flat(goose_vector::FlatVector::Int32 {
                        values: v,
                        nulls: None,
                    }) => {
                        values.extend(v.as_slice().iter().map(|&v| i64::from(v)));
                        return Ok(());
                    }
                    _ => {}
                }
            }
            for row in batch.active_indices() {
                match col.get_scalar(row) {
                    ScalarValue::Int64(v) => values.push(v),
                    ScalarValue::Int32(v) => values.push(i64::from(v)),
                    ScalarValue::Null(_) => nulls += 1,
                    _ => {}
                }
            }
            Ok(())
        })?;
        ctx.check_cancelled()?;
        if nulls > 1 || values.len() + nulls != n {
            return Ok(false);
        }
        let Some(&first) = values.first() else {
            return Ok(true);
        };
        let (min, max) = values
            .iter()
            .fold((first, first), |(lo, hi), &v| (lo.min(v), hi.max(v)));
        let words = min.abs_diff(max) / 64 + 1;
        // Use at most one word per observed key. Sparse key domains fall back
        // to sorting the existing fixed-width array without extra storage.
        if words <= values.len() as u64 {
            let words = words as usize;
            reservation.try_grow(words * size_of::<u64>())?;
            let mut seen = vec![0u64; words];
            for chunk in values.chunks(4096) {
                ctx.check_cancelled()?;
                for &v in chunk {
                    let bit = min.abs_diff(v);
                    let word = &mut seen[(bit / 64) as usize];
                    let mask = 1u64 << (bit % 64);
                    if *word & mask != 0 {
                        return Ok(false);
                    }
                    *word |= mask;
                }
            }
            return Ok(true);
        }
        values.sort_unstable();
        Ok(values.windows(2).all(|pair| pair[0] != pair[1]))
    }

    pub(super) fn into_project(self) -> Option<ProjectOp> {
        let Self::Check { project, .. } = self;
        project
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BuildColUniqueCheck {
    Unique,
    Duplicate,
    MultipleNulls,
    Unsupported,
}

impl BuildColUniqueCheck {
    pub(super) fn fallback_reason(self) -> &'static str {
        match self {
            Self::Unique => "proved",
            Self::Duplicate => "duplicate",
            Self::MultipleNulls => "nulls>1",
            Self::Unsupported => "unsupported",
        }
    }
}

const BUILD_UNIQUE_PREFIX_ROWS: usize = 4096;
const ABORT_NONE: u8 = 0;
const ABORT_DUP: u8 = 1;
const ABORT_NULLS: u8 = 2;
const ABORT_CANCEL: u8 = 3;

#[inline(always)]
fn mix_u64(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Verifies whether every active row in a materialized build column (`0..num_rows`) has a
/// distinct SQL value (with at most one NULL). Uses a cheap prefix check to reject
/// low-cardinality columns in microseconds, then a parallel two-phase partitioned hash check
/// bounded by `ctx.memory_pool`.
pub(super) fn verify_build_column_unique(
    col: &Vector,
    num_rows: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BuildColUniqueCheck, ExecError> {
    if !goose_ir::properties::is_substitutable_eq_type(&col.data_type()) {
        return Ok(BuildColUniqueCheck::Unsupported);
    }
    if num_rows <= 1 {
        return Ok(BuildColUniqueCheck::Unique);
    }
    match col {
        Vector::Constant(cv) => {
            if cv.value.is_null() {
                Ok(BuildColUniqueCheck::MultipleNulls)
            } else {
                Ok(BuildColUniqueCheck::Duplicate)
            }
        }
        Vector::Dictionary(dict) => verify_dictionary_unique(col, dict, num_rows, ctx),
        Vector::Flat(flat) => verify_flat_unique(flat, num_rows, ctx),
    }
}

fn verify_dictionary_unique(
    col: &Vector,
    dict: &goose_vector::DictionaryVector,
    num_rows: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BuildColUniqueCheck, ExecError> {
    let dict_len = dict.values.len();
    if dict_len == 0 {
        return Ok(BuildColUniqueCheck::MultipleNulls);
    }
    let words = dict_len.div_ceil(64);
    let mut reservation = MemoryReservation::new(ctx.memory_pool.clone(), "UniqueBuildColCheck");
    if reservation
        .try_grow(words.saturating_mul(size_of::<u64>()))
        .is_err()
    {
        return Ok(BuildColUniqueCheck::Unsupported);
    }
    let mut seen = vec![0u64; words];
    let mut nulls = 0usize;
    let indices = dict.indices.as_slice();
    for (row, &idx) in indices.iter().take(num_rows).enumerate() {
        if row & 4095 == 0 {
            ctx.check_cancelled()?;
        }
        let is_null = dict.nulls.as_ref().is_some_and(|bm| !bm.is_set(row))
            || dict.values.is_null(idx as usize);
        if is_null {
            nulls += 1;
            if nulls > 1 {
                return Ok(BuildColUniqueCheck::MultipleNulls);
            }
            continue;
        }
        let i = idx as usize;
        let mask = 1u64 << (i & 63);
        let word = &mut seen[i >> 6];
        if *word & mask != 0 {
            return Ok(BuildColUniqueCheck::Duplicate);
        }
        *word |= mask;
    }
    drop(seen);
    drop(reservation);
    // All dictionary indices are unique, but distinct dictionary entries may hold equal values.
    // Materialize flat and verify values directly.
    let flat = col.to_flat();
    verify_flat_unique(&flat, num_rows, ctx)
}

fn verify_flat_unique(
    flat: &goose_vector::FlatVector,
    num_rows: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BuildColUniqueCheck, ExecError> {
    use goose_vector::FlatVector::*;
    match flat {
        Utf8 {
            views,
            buffers,
            nulls,
        } => verify_view_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| goose_ir::hash::hash_bytes(views[r].as_bytes(buffers)),
            |a, b| views[a].eq_view(&views[b], buffers, buffers),
            ctx,
        ),
        Binary {
            views,
            buffers,
            nulls,
        } => verify_view_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| goose_ir::hash::hash_bytes(views[r].0.as_bytes(buffers)),
            |a, b| views[a].0.eq_view(&views[b].0, buffers, buffers),
            ctx,
        ),
        Int32 { values, nulls } | Date32 { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| values.as_slice()[r] as i64 as u64,
            ctx,
        ),
        Int64 { values, nulls } | TimestampMicros { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| values.as_slice()[r] as u64,
            ctx,
        ),
        UInt32 { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| u64::from(values.as_slice()[r]),
            ctx,
        ),
        UInt64 { values, nulls } => {
            verify_int_slice_unique(num_rows, nulls.as_ref(), |r| values.as_slice()[r], ctx)
        }
        Int16 { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| values.as_slice()[r] as i64 as u64,
            ctx,
        ),
        UInt16 { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| u64::from(values.as_slice()[r]),
            ctx,
        ),
        Int8 { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| values.as_slice()[r] as i64 as u64,
            ctx,
        ),
        UInt8 { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| u64::from(values.as_slice()[r]),
            ctx,
        ),
        _ => Ok(BuildColUniqueCheck::Unsupported),
    }
}

fn verify_view_slice_unique<HashRow, EqRow>(
    num_rows: usize,
    nulls: Option<&goose_vector::Bitmap>,
    hash_row: HashRow,
    eq_rows: EqRow,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BuildColUniqueCheck, ExecError>
where
    HashRow: Fn(usize) -> u64 + Sync,
    EqRow: Fn(usize, usize) -> bool + Sync,
{
    use std::sync::atomic::AtomicU8;
    use std::sync::atomic::Ordering;

    // Row IDs are stored as `u32` and `row + 1` marks an occupied slot, so every
    // row and its successor must fit without wrapping to the empty marker.
    if num_rows >= u32::MAX as usize {
        return Ok(BuildColUniqueCheck::Unsupported);
    }

    // 1. Cheap single-thread prefix check rejects non-unique columns in microseconds.
    let prefix = num_rows.min(BUILD_UNIQUE_PREFIX_ROWS);
    let prefix_cap = (prefix * 2).next_power_of_two().max(64);
    let prefix_mask = prefix_cap - 1;
    let mut prefix_table: Vec<(u64, u32)> = vec![(0, 0); prefix_cap];
    let mut prefix_nulls = 0usize;
    for r in 0..prefix {
        if nulls.is_some_and(|bm| !bm.is_set(r)) {
            prefix_nulls += 1;
            if prefix_nulls > 1 {
                return Ok(BuildColUniqueCheck::MultipleNulls);
            }
            continue;
        }
        let h = hash_row(r);
        let mut slot = (h as usize) & prefix_mask;
        loop {
            let (sh, sr) = prefix_table[slot];
            if sr == 0 {
                prefix_table[slot] = (h, (r + 1) as u32);
                break;
            }
            if sh == h && eq_rows(r, (sr - 1) as usize) {
                return Ok(BuildColUniqueCheck::Duplicate);
            }
            slot = (slot + 1) & prefix_mask;
        }
    }
    if num_rows <= BUILD_UNIQUE_PREFIX_ROWS {
        return Ok(BuildColUniqueCheck::Unique);
    }
    drop(prefix_table);

    // 2. Parallel two-phase partitioned hash check (L2-resident per partition).
    let drivers = crate::pool::MorselThreadPool::effective_workers(
        num_rows,
        64 * 1024,
        ctx.config.num_drivers,
    );
    let num_parts = (drivers * 4).next_power_of_two().clamp(16, 128);
    let part_shift = 64 - num_parts.trailing_zeros();

    let est_part_cap = ((num_rows / num_parts).saturating_add(64) * 2).next_power_of_two();
    let needed_bytes = num_rows
        .saturating_mul(size_of::<(u64, u32)>())
        .saturating_add(
            drivers
                .saturating_mul(est_part_cap)
                .saturating_mul(size_of::<(u64, u32)>()),
        );
    let mut reservation = MemoryReservation::new(ctx.memory_pool.clone(), "UniqueBuildColCheck");
    if reservation.try_grow(needed_bytes).is_err() {
        return Ok(BuildColUniqueCheck::Unsupported);
    }

    let abort = AtomicU8::new(ABORT_NONE);
    let pool = crate::pool::MorselThreadPool::global();
    let chunk = num_rows.div_ceil(drivers);
    type ViewBuckets = Vec<Vec<(u64, u32)>>;
    let phase1: Vec<(ViewBuckets, usize)> = pool.map(drivers, drivers, |w| {
        let start = w * chunk;
        let end = (start + chunk).min(num_rows);
        let per_part = (end.saturating_sub(start) / num_parts).saturating_add(8);
        let mut buckets: Vec<Vec<(u64, u32)>> = (0..num_parts)
            .map(|_| Vec::with_capacity(per_part))
            .collect();
        let mut local_nulls = 0usize;
        for r in start..end {
            if r & 4095 == 0 {
                if abort.load(Ordering::Relaxed) != ABORT_NONE {
                    break;
                }
                if ctx.check_cancelled().is_err() {
                    abort.store(ABORT_CANCEL, Ordering::Relaxed);
                    break;
                }
            }
            if nulls.is_some_and(|bm| !bm.is_set(r)) {
                local_nulls += 1;
                if local_nulls > 1 {
                    abort.store(ABORT_NULLS, Ordering::Relaxed);
                    break;
                }
                continue;
            }
            let h = hash_row(r);
            let p = (h >> part_shift) as usize;
            buckets[p].push((h, r as u32));
        }
        (buckets, local_nulls)
    });
    ctx.check_cancelled()?;
    let total_nulls: usize = phase1.iter().map(|(_, n)| *n).sum();
    if abort.load(Ordering::Relaxed) == ABORT_NULLS || total_nulls > 1 {
        return Ok(BuildColUniqueCheck::MultipleNulls);
    }

    pool.map(num_parts, drivers, |p| {
        if abort.load(Ordering::Relaxed) != ABORT_NONE {
            return;
        }
        let count: usize = phase1.iter().map(|(b, _)| b[p].len()).sum();
        if count <= 1 {
            return;
        }
        let cap = (count * 2).next_power_of_two().max(64);
        let mask = cap - 1;
        let mut table: Vec<(u64, u32)> = vec![(0, 0); cap];
        let mut checked = 0usize;
        for (buckets, _) in &phase1 {
            for &(h, r) in &buckets[p] {
                if checked & 4095 == 0 {
                    if abort.load(Ordering::Relaxed) != ABORT_NONE {
                        return;
                    }
                    if ctx.check_cancelled().is_err() {
                        abort.store(ABORT_CANCEL, Ordering::Relaxed);
                        return;
                    }
                }
                checked += 1;
                let mut slot = (h as usize) & mask;
                loop {
                    let (sh, sr) = table[slot];
                    if sr == 0 {
                        table[slot] = (h, r + 1);
                        break;
                    }
                    if sh == h && eq_rows(r as usize, (sr - 1) as usize) {
                        abort.store(ABORT_DUP, Ordering::Relaxed);
                        return;
                    }
                    slot = (slot + 1) & mask;
                }
            }
        }
    });
    ctx.check_cancelled()?;
    match abort.load(Ordering::Relaxed) {
        ABORT_DUP => Ok(BuildColUniqueCheck::Duplicate),
        ABORT_NULLS => Ok(BuildColUniqueCheck::MultipleNulls),
        _ => Ok(BuildColUniqueCheck::Unique),
    }
}

fn verify_int_slice_unique<Val>(
    num_rows: usize,
    nulls: Option<&goose_vector::Bitmap>,
    val_at: Val,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BuildColUniqueCheck, ExecError>
where
    Val: Fn(usize) -> u64 + Sync,
{
    use std::sync::atomic::AtomicU8;
    use std::sync::atomic::Ordering;

    // 1. Cheap single-thread prefix check.
    let prefix = num_rows.min(BUILD_UNIQUE_PREFIX_ROWS);
    let prefix_cap = (prefix * 2).next_power_of_two().max(64);
    let prefix_mask = prefix_cap - 1;
    let mut prefix_vals = vec![0u64; prefix_cap];
    let mut prefix_used = vec![0u8; prefix_cap];
    let mut prefix_nulls = 0usize;
    for r in 0..prefix {
        if nulls.is_some_and(|bm| !bm.is_set(r)) {
            prefix_nulls += 1;
            if prefix_nulls > 1 {
                return Ok(BuildColUniqueCheck::MultipleNulls);
            }
            continue;
        }
        let v = val_at(r);
        let mut slot = (mix_u64(v) as usize) & prefix_mask;
        loop {
            if prefix_used[slot] == 0 {
                prefix_used[slot] = 1;
                prefix_vals[slot] = v;
                break;
            }
            if prefix_vals[slot] == v {
                return Ok(BuildColUniqueCheck::Duplicate);
            }
            slot = (slot + 1) & prefix_mask;
        }
    }
    if num_rows <= BUILD_UNIQUE_PREFIX_ROWS {
        return Ok(BuildColUniqueCheck::Unique);
    }
    drop(prefix_vals);
    drop(prefix_used);

    // 2. Parallel two-phase partitioned hash check.
    let drivers = crate::pool::MorselThreadPool::effective_workers(
        num_rows,
        64 * 1024,
        ctx.config.num_drivers,
    );
    let num_parts = (drivers * 4).next_power_of_two().clamp(16, 128);
    let part_shift = 64 - num_parts.trailing_zeros();

    let est_part_cap = ((num_rows / num_parts).saturating_add(64) * 2).next_power_of_two();
    let needed_bytes = num_rows
        .saturating_mul(size_of::<u64>())
        .saturating_add(drivers.saturating_mul(est_part_cap).saturating_mul(9));
    let mut reservation = MemoryReservation::new(ctx.memory_pool.clone(), "UniqueBuildColCheck");
    if reservation.try_grow(needed_bytes).is_err() {
        return Ok(BuildColUniqueCheck::Unsupported);
    }

    let abort = AtomicU8::new(ABORT_NONE);
    let pool = crate::pool::MorselThreadPool::global();
    let chunk = num_rows.div_ceil(drivers);
    let phase1: Vec<(Vec<Vec<u64>>, usize)> = pool.map(drivers, drivers, |w| {
        let start = w * chunk;
        let end = (start + chunk).min(num_rows);
        let per_part = (end.saturating_sub(start) / num_parts).saturating_add(8);
        let mut buckets: Vec<Vec<u64>> = (0..num_parts)
            .map(|_| Vec::with_capacity(per_part))
            .collect();
        let mut local_nulls = 0usize;
        for r in start..end {
            if r & 4095 == 0 {
                if abort.load(Ordering::Relaxed) != ABORT_NONE {
                    break;
                }
                if ctx.check_cancelled().is_err() {
                    abort.store(ABORT_CANCEL, Ordering::Relaxed);
                    break;
                }
            }
            if nulls.is_some_and(|bm| !bm.is_set(r)) {
                local_nulls += 1;
                if local_nulls > 1 {
                    abort.store(ABORT_NULLS, Ordering::Relaxed);
                    break;
                }
                continue;
            }
            let v = val_at(r);
            let p = (mix_u64(v) >> part_shift) as usize;
            buckets[p].push(v);
        }
        (buckets, local_nulls)
    });
    ctx.check_cancelled()?;
    let total_nulls: usize = phase1.iter().map(|(_, n)| *n).sum();
    if abort.load(Ordering::Relaxed) == ABORT_NULLS || total_nulls > 1 {
        return Ok(BuildColUniqueCheck::MultipleNulls);
    }

    pool.map(num_parts, drivers, |p| {
        if abort.load(Ordering::Relaxed) != ABORT_NONE {
            return;
        }
        let count: usize = phase1.iter().map(|(b, _)| b[p].len()).sum();
        if count <= 1 {
            return;
        }
        let cap = (count * 2).next_power_of_two().max(64);
        let mask = cap - 1;
        let mut vals = vec![0u64; cap];
        let mut used = vec![0u8; cap];
        let mut checked = 0usize;
        for (buckets, _) in &phase1 {
            for &v in &buckets[p] {
                if checked & 4095 == 0 {
                    if abort.load(Ordering::Relaxed) != ABORT_NONE {
                        return;
                    }
                    if ctx.check_cancelled().is_err() {
                        abort.store(ABORT_CANCEL, Ordering::Relaxed);
                        return;
                    }
                }
                checked += 1;
                let mut slot = (mix_u64(v) as usize) & mask;
                loop {
                    if used[slot] == 0 {
                        used[slot] = 1;
                        vals[slot] = v;
                        break;
                    }
                    if vals[slot] == v {
                        abort.store(ABORT_DUP, Ordering::Relaxed);
                        return;
                    }
                    slot = (slot + 1) & mask;
                }
            }
        }
    });
    ctx.check_cancelled()?;
    match abort.load(Ordering::Relaxed) {
        ABORT_DUP => Ok(BuildColUniqueCheck::Duplicate),
        ABORT_NULLS => Ok(BuildColUniqueCheck::MultipleNulls),
        _ => Ok(BuildColUniqueCheck::Unique),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use goose_ir::Field;
    use goose_vector::Bitmap;
    use goose_vector::RowVector;
    use goose_vector::SelectivityVector;

    use super::*;
    use crate::ProfileHashAggMode as AggProfile;
    use crate::ProfileOperatorKind as Kind;

    #[test]
    fn uniqueness_spans_batches_and_counts_only_selected_rows_and_nulls() {
        let config = crate::ExecutionConfig::default();
        let catalog = std::collections::HashMap::new();
        let ctx = ExecutionContext::local(&config, &catalog);
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let batch = |values: &[Option<i64>]| {
            let values = values
                .iter()
                .map(|v| v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
                .collect::<Vec<_>>();
            RowVector::new(
                schema.clone(),
                vec![Arc::new(
                    Vector::from_scalars(&DataType::Int64, &values).unwrap(),
                )],
            )
            .unwrap()
        };
        let check = |batches| {
            Candidate::Check {
                key: 0,
                project: None,
            }
            .proven(&BatchStream::from_references(batches), &ctx)
            .unwrap()
        };
        let palette = batch(&[Some(i64::MAX), Some(i64::MIN)]);
        let keys = Vector::Dictionary(goose_vector::DictionaryVector {
            values: Arc::clone(palette.column(0)),
            indices: goose_vector::AlignedBuffer::from_slice(&[1, u32::MAX, 0]),
            nulls: Some(Bitmap::from_bools(&[true, false, true])),
        });
        let live = RowVector::new(schema.clone(), vec![Arc::new(keys)])
            .unwrap()
            .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                true, true, false,
            ])));
        assert!(check(vec![live.clone(), batch(&[Some(i64::MAX)])]));
        assert!(!check(vec![live.clone(), batch(&[Some(i64::MIN)])]));
        assert!(!check(vec![live.clone(), batch(&[None])]));
        let metrics = Arc::new(OperatorMetrics::default());
        let child = ExecutionProfileNode {
            kind: Kind::Project,
            rf_meta: Default::default(),
            operator: "Project".into(),
            metrics: metrics.snapshot(),
            children: vec![],
        };
        let agg = HashAggExec::new(
            vec![goose_ir::col("k")],
            &[],
            &schema,
            HashAggMode::Final,
            schema.clone(),
            1,
            metrics,
        )
        .unwrap();
        let source = PipelineSource::replay(
            BatchStream::from_references(vec![live]),
            (*schema).clone(),
            child,
        );
        let step = StreamStep::UniqueGroup {
            agg: Arc::new(agg),
            project: None,
            kind: Kind::HashAgg(AggProfile::Final),
            name: "HashAggExec (unique-passthrough)".into(),
        };
        let result =
            run_decomposed_pipeline(source, vec![step], false, PipelineSinkKind::Collect, &ctx)
                .unwrap();
        let GlobalSinkResult::Batches(out) = result.sink_result else {
            unreachable!()
        };
        assert_eq!(out.num_rows(), 2);
        assert_eq!(
            (
                result.profile.metrics.rows_in,
                result.profile.metrics.rows_out
            ),
            (2, 2)
        );
        assert!(!check(vec![
            batch(&[Some(3), Some(5)]),
            batch(&[Some(4), Some(3)])
        ]));
    }

    #[test]
    fn view_unique_check_declines_row_counts_beyond_u32_row_ids() {
        let config = crate::ExecutionConfig::default();
        let catalog = std::collections::HashMap::new();
        let ctx = ExecutionContext::local(&config, &catalog);
        // `row + 1` of the last row would wrap to the empty-slot marker, so the
        // check must decline before reading a single row.
        for num_rows in [u32::MAX as usize, u32::MAX as usize + 1, usize::MAX] {
            let result = verify_view_slice_unique(
                num_rows,
                None,
                |_| unreachable!("no row is hashed"),
                |_, _| unreachable!("no row is compared"),
                &ctx,
            )
            .unwrap();
            assert_eq!(result, BuildColUniqueCheck::Unsupported);
        }
    }

    #[test]
    fn verify_build_column_unique_handles_utf8_int_dict_nulls_and_duplicates() {
        let config = crate::ExecutionConfig::default().with_num_drivers(4);
        let catalog = std::collections::HashMap::new();
        let ctx = ExecutionContext::local(&config, &catalog);

        // 1. Parallel Utf8 (> 4096 rows) with 1 NULL -> Unique.
        let n = 6000usize;
        let mut utf8_vals: Vec<ScalarValue> = (0..n - 1)
            .map(|i| ScalarValue::Utf8(format!("CUST-{i:08}-PAYLOAD")))
            .collect();
        utf8_vals.push(ScalarValue::Null(DataType::Utf8));
        let vec_unique = Vector::from_scalars(&DataType::Utf8, &utf8_vals).unwrap();
        assert_eq!(
            verify_build_column_unique(&vec_unique, n, &ctx).unwrap(),
            BuildColUniqueCheck::Unique
        );

        // 2. Duplicate Utf8 beyond prefix boundary -> Duplicate.
        let mut utf8_dup = utf8_vals.clone();
        utf8_dup[5500] = utf8_vals[100].clone();
        let vec_dup = Vector::from_scalars(&DataType::Utf8, &utf8_dup).unwrap();
        assert_eq!(
            verify_build_column_unique(&vec_dup, n, &ctx).unwrap(),
            BuildColUniqueCheck::Duplicate
        );

        // 3. Multiple NULLs in Utf8 beyond prefix boundary -> MultipleNulls.
        let mut utf8_nulls = utf8_vals.clone();
        utf8_nulls[5000] = ScalarValue::Null(DataType::Utf8);
        let vec_nulls = Vector::from_scalars(&DataType::Utf8, &utf8_nulls).unwrap();
        assert_eq!(
            verify_build_column_unique(&vec_nulls, n, &ctx).unwrap(),
            BuildColUniqueCheck::MultipleNulls
        );

        // 4. Parallel Int64 (> 4096 rows): unique, duplicate, and >1 NULL.
        let int_vals: Vec<ScalarValue> = (0..n as i64).map(ScalarValue::Int64).collect();
        let vec_int = Vector::from_scalars(&DataType::Int64, &int_vals).unwrap();
        assert_eq!(
            verify_build_column_unique(&vec_int, n, &ctx).unwrap(),
            BuildColUniqueCheck::Unique
        );
        let mut int_dup = int_vals.clone();
        int_dup[5999] = ScalarValue::Int64(42);
        let vec_int_dup = Vector::from_scalars(&DataType::Int64, &int_dup).unwrap();
        assert_eq!(
            verify_build_column_unique(&vec_int_dup, n, &ctx).unwrap(),
            BuildColUniqueCheck::Duplicate
        );

        // 5. Dictionary with distinct codes holding equal strings -> Duplicate.
        let dict_vals = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("same".into()),
                    ScalarValue::Utf8("same".into()),
                ],
            )
            .unwrap(),
        );
        let dict_vec = Vector::Dictionary(goose_vector::DictionaryVector {
            values: dict_vals,
            indices: goose_vector::AlignedBuffer::from_slice(&[0, 1]),
            nulls: None,
        });
        assert_eq!(
            verify_build_column_unique(&dict_vec, 2, &ctx).unwrap(),
            BuildColUniqueCheck::Duplicate
        );

        // 6. Constant vector with >= 2 rows.
        assert_eq!(
            verify_build_column_unique(
                &Vector::new_constant(ScalarValue::Utf8("x".into()), 3),
                3,
                &ctx
            )
            .unwrap(),
            BuildColUniqueCheck::Duplicate
        );
        assert_eq!(
            verify_build_column_unique(
                &Vector::new_constant(ScalarValue::Null(DataType::Utf8), 2),
                2,
                &ctx
            )
            .unwrap(),
            BuildColUniqueCheck::MultipleNulls
        );
    }

    #[test]
    fn final_agg_build_col_unique_bypass_proves_and_falls_back_soundly() {
        use goose_ir::col_ref;
        use goose_ir::next_column_id;

        let make_field =
            |name: &str, dt: DataType| Field::new(name, dt, true).with_id(next_column_id());
        let collect_profile_ops = |node: &ExecutionProfileNode| -> Vec<String> {
            let mut out = Vec::new();
            fn walk(n: &ExecutionProfileNode, out: &mut Vec<String>) {
                out.push(n.operator.clone());
                for ch in &n.children {
                    walk(ch, out);
                }
            }
            walk(node, &mut out);
            out
        };
        type OutRow = (Option<String>, i32, i64);
        let collect_results = |batches: &[RowVector]| -> Vec<OutRow> {
            let mut rows = Vec::new();
            for b in batches {
                let b = b.compact();
                for r in 0..b.num_rows {
                    let id = match b.column(0).get_scalar(r) {
                        ScalarValue::Null(_) => None,
                        ScalarValue::Utf8(s) => Some(s),
                        other => panic!("unexpected id {other:?}"),
                    };
                    let yr = match b.column(1).get_scalar(r) {
                        ScalarValue::Int32(v) => v,
                        other => panic!("unexpected yr {other:?}"),
                    };
                    let sum = match b.column(2).get_scalar(r) {
                        ScalarValue::Float64(v) => v as i64,
                        other => panic!("unexpected sum {other:?}"),
                    };
                    rows.push((id, yr, sum));
                }
            }
            rows.sort();
            rows
        };

        // Helper builds: Partial HashAgg(sk, yr -> SUM(amt)) -> Join(customer) -> Project(id, yr,
        // sum) -> Final HashAgg(id, yr -> SUM(amt)).
        let run_shape = |join_type: JoinType,
                         fact_rows: Vec<(i32, i32, i64)>,
                         dim_rows: Vec<(i32, Option<String>)>|
         -> (Vec<OutRow>, Vec<String>) {
            let f_sk = make_field("ss_customer_sk", DataType::Int32);
            let f_yr = make_field("d_year", DataType::Int32);
            let f_amt = make_field("amt", DataType::Float64);
            let fact_schema = Schema::new(vec![f_sk.clone(), f_yr.clone(), f_amt.clone()]);

            let d_sk = make_field("c_customer_sk", DataType::Int32);
            let d_id = make_field("c_customer_id", DataType::Utf8);
            let dim_schema = Schema::new(vec![d_sk.clone(), d_id.clone()]);

            let p_sum = make_field("partial_sum", DataType::Float64);
            let partial_schema = Schema::new(vec![f_sk.clone(), f_yr.clone(), p_sum.clone()]);

            let join_schema = Schema::new(vec![
                f_sk.clone(),
                f_yr.clone(),
                p_sum.clone(),
                d_sk.clone(),
                d_id.clone(),
            ]);
            let proj_schema = Schema::new(vec![d_id.clone(), f_yr.clone(), p_sum.clone()]);
            let final_sum = make_field("total", DataType::Float64);
            let final_schema = Schema::new(vec![d_id.clone(), f_yr.clone(), final_sum]);

            let sum_expr = goose_ir::sum(col_ref(&f_amt));
            let partial_plan = PhysicalPlan::HashAgg {
                input: Box::new(PhysicalPlan::Values {
                    schema: fact_schema,
                    rows: fact_rows
                        .into_iter()
                        .map(|(sk, yr, amt)| {
                            vec![
                                ScalarValue::Int32(sk),
                                ScalarValue::Int32(yr),
                                ScalarValue::Float64(amt as f64),
                            ]
                        })
                        .collect(),
                }),
                group_exprs: vec![col_ref(&f_sk), col_ref(&f_yr)],
                aggr_exprs: vec![sum_expr.clone()],
                mode: HashAggMode::Partial,
                default_groups: vec![],
                default_key_positions: vec![],
                schema: partial_schema,
            };
            let dim_plan = PhysicalPlan::Values {
                schema: dim_schema,
                rows: dim_rows
                    .into_iter()
                    .map(|(sk, id)| {
                        vec![
                            ScalarValue::Int32(sk),
                            id.map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8),
                        ]
                    })
                    .collect(),
            };
            let join_plan = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(partial_plan),
                right: Box::new(dim_plan),
                join_type,
                on: vec![(col_ref(&f_sk), col_ref(&d_sk))],
                null_equals_null: vec![false],
                filter: None,
                schema: join_schema,
                output_projection: None,
            };
            let proj_plan = PhysicalPlan::Project {
                input: Box::new(join_plan),
                exprs: vec![col_ref(&d_id), col_ref(&f_yr), col_ref(&p_sum)],
                schema: proj_schema,
            };
            let final_plan = PhysicalPlan::HashAgg {
                input: Box::new(proj_plan),
                group_exprs: vec![col_ref(&d_id), col_ref(&f_yr)],
                aggr_exprs: vec![sum_expr],
                mode: HashAggMode::Final,
                default_groups: vec![],
                default_key_positions: vec![],
                schema: final_schema,
            };

            let cfg = crate::ExecutionConfig::default()
                .with_num_drivers(4)
                .with_memory_limit_bytes(Some(256 * 1024 * 1024));
            let catalog = std::collections::HashMap::new();
            let ctx = ExecutionContext::local(&cfg, &catalog);
            let (batches, profile) =
                crate::engine::execute_physical_plan(&final_plan, &ctx).unwrap();
            (
                collect_results(&batches),
                collect_profile_ops(profile.root.as_ref().unwrap()),
            )
        };

        // Case 1: Positive Inner join with > 4096 unique build rows + 1 NULL ->
        // unique_bypass=proved.
        let mut dim_large: Vec<(i32, Option<String>)> = (1..=5000)
            .map(|sk| (sk, Some(format!("C{sk:06}"))))
            .collect();
        dim_large.push((5001, None));
        let fact_pos = vec![
            (1, 2001, 10),
            (1, 2001, 15),
            (1, 2002, 7),
            (5001, 2001, 100),
            (5001, 2001, 23),
        ];
        let (rows, ops) = run_shape(JoinType::Inner, fact_pos, dim_large);
        assert_eq!(
            rows,
            vec![
                (None, 2001, 123),
                (Some("C000001".into()), 2001, 25),
                (Some("C000001".into()), 2002, 7),
            ]
        );
        assert!(
            ops.iter().any(|op| op.contains("unique_bypass=proved")),
            "expected unique_bypass=proved in profile ops: {ops:?}"
        );

        // Case 2: Counterexample — duplicate c_customer_id on build side -> fallback(duplicate) and
        // merge!
        let dim_dup_id = vec![
            (1, Some("DUP".into())),
            (2, Some("DUP".into())),
            (3, Some("UNIQ".into())),
        ];
        let fact_dup = vec![(1, 2001, 10), (2, 2001, 20), (3, 2001, 5)];
        let (rows, ops) = run_shape(JoinType::Inner, fact_dup, dim_dup_id);
        assert_eq!(
            rows,
            vec![
                (Some("DUP".into()), 2001, 30),
                (Some("UNIQ".into()), 2001, 5),
            ]
        );
        assert!(
            ops.iter()
                .any(|op| op.contains("unique_bypass=fallback(duplicate)")),
            "expected fallback(duplicate) in profile ops: {ops:?}"
        );

        // Case 3: Counterexample — >= 2 NULL c_customer_id on build side -> fallback(nulls>1) and
        // merge!
        let dim_two_nulls = vec![(1, None), (2, None), (3, Some("OK".into()))];
        let fact_nulls = vec![(1, 2001, 11), (2, 2001, 22), (3, 2001, 33)];
        let (rows, ops) = run_shape(JoinType::Inner, fact_nulls, dim_two_nulls);
        assert_eq!(rows, vec![(None, 2001, 33), (Some("OK".into()), 2001, 33)]);
        assert!(
            ops.iter()
                .any(|op| op.contains("unique_bypass=fallback(nulls>1)")),
            "expected fallback(nulls>1) in profile ops: {ops:?}"
        );

        // Case 4: Counterexample — Left join with unmatched probe rows producing multiple NULLs
        // must NEVER bypass and must merge unmatched rows into one NULL group!
        let dim_small = vec![(1, Some("C1".into()))];
        let fact_left = vec![(1, 2001, 10), (99, 2001, 40), (100, 2001, 60)];
        let (rows, ops) = run_shape(JoinType::Left, fact_left, dim_small);
        assert_eq!(rows, vec![(None, 2001, 100), (Some("C1".into()), 2001, 10)]);
        assert!(
            ops.iter().all(|op| !op.contains("unique_bypass=proved")),
            "Left join must never take unique_bypass=proved: {ops:?}"
        );

        // Case 5: Counterexample — non-unique build join key c_customer_sk must NEVER bypass!
        let dim_dup_sk = vec![(1, Some("A".into())), (1, Some("B".into()))];
        let fact_dup_sk = vec![(1, 2001, 7)];
        let (rows, ops) = run_shape(JoinType::Inner, fact_dup_sk, dim_dup_sk);
        assert_eq!(
            rows,
            vec![(Some("A".into()), 2001, 7), (Some("B".into()), 2001, 7)]
        );
        assert!(
            ops.iter().all(|op| !op.contains("unique_bypass=proved")),
            "non-unique build join key must never take unique_bypass=proved: {ops:?}"
        );

        // Case 6: Counterexample — first 4,096 build rows are all distinct (passes prefix
        // pre-check and enters the full parallel 2-phase hash scan), then a late duplicate
        // appears at row 5,000. Must abort mid-scan, fall back cleanly to normal Final
        // HashAgg (`fallback(duplicate)`), and merge both sk rows into one exact sum.
        let mut dim_late_dup: Vec<(i32, Option<String>)> = (1..=5000)
            .map(|sk| (sk, Some(format!("LATE-{sk:06}"))))
            .collect();
        dim_late_dup[4999].1 = Some("LATE-000100".into()); // duplicates sk=100 after row 4,096
        let fact_late_dup = vec![(100, 2001, 40), (5000, 2001, 60), (4999, 2001, 15)];
        let (rows, ops) = run_shape(JoinType::Inner, fact_late_dup, dim_late_dup);
        assert_eq!(
            rows,
            vec![
                (Some("LATE-000100".into()), 2001, 100),
                (Some("LATE-004999".into()), 2001, 15),
            ]
        );
        assert!(
            ops.iter()
                .any(|op| op.contains("unique_bypass=fallback(duplicate)")),
            "late duplicate past prefix must fall back cleanly: {ops:?}"
        );

        // Case 7: Counterexample — first 4,096 build rows have only 1 NULL, then a 2nd NULL
        // appears at row 5,000 (past prefix pre-check). Must fall back cleanly to normal Final
        // HashAgg (`fallback(nulls>1)`) and merge both NULL rows accurately.
        let mut dim_late_null: Vec<(i32, Option<String>)> = (1..=5000)
            .map(|sk| (sk, Some(format!("N-{sk:06}"))))
            .collect();
        dim_late_null[50].1 = None;
        dim_late_null[4999].1 = None;
        let fact_late_null = vec![(51, 2001, 13), (5000, 2001, 29), (1, 2001, 7)];
        let (rows, ops) = run_shape(JoinType::Inner, fact_late_null, dim_late_null);
        assert_eq!(
            rows,
            vec![(None, 2001, 42), (Some("N-000001".into()), 2001, 7)]
        );
        assert!(
            ops.iter()
                .any(|op| op.contains("unique_bypass=fallback(nulls>1)")),
            "late 2nd NULL past prefix must fall back cleanly: {ops:?}"
        );
    }

    #[test]
    fn speculative_unique_bypass_prunes_dead_scan_cols_and_falls_back_soundly() {
        use std::sync::Mutex;

        use goose_ir::col_ref;
        use goose_ir::next_column_id;
        use goose_ir::TableScanSpec;
        use goose_vector::IoMorsel;
        use goose_vector::MemoryTableSource;
        use goose_vector::ScanPlanStats;
        use goose_vector::TableSource;

        struct RecordingDimTable {
            inner: MemoryTableSource,
            recorded_projections: Arc<Mutex<Vec<Option<Vec<usize>>>>>,
        }

        impl TableSource for RecordingDimTable {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn name(&self) -> &str {
                self.inner.name()
            }
            fn schema(&self) -> &Schema {
                self.inner.schema()
            }
            fn estimated_size_bytes(&self) -> Option<u64> {
                self.inner.estimated_size_bytes()
            }
            fn supports_unprojected_filters(&self) -> bool {
                true
            }
            fn plan_morsels(
                &self,
                projection: Option<&[usize]>,
                filters: &[Expr],
                target_batch_size: usize,
            ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_io::IoError> {
                self.recorded_projections
                    .lock()
                    .unwrap()
                    .push(projection.map(|p| p.to_vec()));
                self.inner
                    .plan_morsels(projection, filters, target_batch_size)
            }
            fn read_morsel(
                &self,
                morsel: &IoMorsel,
                target_batch_size: usize,
            ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
                self.inner.read_morsel(morsel, target_batch_size)
            }
        }

        let make_field =
            |name: &str, dt: DataType| Field::new(name, dt, true).with_id(next_column_id());
        let collect_profile_ops = |node: &ExecutionProfileNode| -> Vec<String> {
            let mut out = Vec::new();
            fn walk(n: &ExecutionProfileNode, out: &mut Vec<String>) {
                out.push(n.operator.clone());
                for ch in &n.children {
                    walk(ch, out);
                }
            }
            walk(node, &mut out);
            out
        };
        type OutRow = (Option<String>, i32, i64);
        let collect_results = |batches: &[RowVector], include_id: bool| -> Vec<OutRow> {
            let mut rows = Vec::new();
            for b in batches {
                let b = b.compact();
                for r in 0..b.num_rows {
                    let (id, yr_col, sum_col) = if include_id {
                        let id = match b.column(0).get_scalar(r) {
                            ScalarValue::Null(_) => None,
                            ScalarValue::Utf8(s) => Some(s),
                            other => panic!("unexpected id {other:?}"),
                        };
                        (id, 1, 2)
                    } else {
                        (None, 0, 1)
                    };
                    let yr = match b.column(yr_col).get_scalar(r) {
                        ScalarValue::Int32(v) => v,
                        other => panic!("unexpected yr {other:?}"),
                    };
                    let sum = match b.column(sum_col).get_scalar(r) {
                        ScalarValue::Float64(v) => v as i64,
                        other => panic!("unexpected sum {other:?}"),
                    };
                    rows.push((id, yr, sum));
                }
            }
            rows.sort();
            rows
        };

        // Dim rows: (sk, id, first_name, email)
        let run_case = |fact_rows: Vec<(i32, i32, i64)>,
                        dim_rows: Vec<(i32, Option<&str>, &str, &str)>,
                        project_id: bool|
         -> (Vec<OutRow>, Vec<String>, Vec<Option<Vec<usize>>>) {
            let f_sk = make_field("ss_customer_sk", DataType::Int32);
            let f_yr = make_field("d_year", DataType::Int32);
            let f_amt = make_field("amt", DataType::Float64);
            let fact_schema = Schema::new(vec![f_sk.clone(), f_yr.clone(), f_amt.clone()]);

            let d_sk = make_field("c_customer_sk", DataType::Int32);
            let d_id = make_field("c_customer_id", DataType::Utf8);
            let d_first = make_field("c_first_name", DataType::Utf8);
            let d_email = make_field("c_email_address", DataType::Utf8);
            let dim_schema = Schema::new(vec![
                d_sk.clone(),
                d_id.clone(),
                d_first.clone(),
                d_email.clone(),
            ]);

            let num_dim = dim_rows.len();
            let sk_vec = Vector::from_scalars(
                &DataType::Int32,
                &dim_rows
                    .iter()
                    .map(|(sk, _, _, _)| ScalarValue::Int32(*sk))
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            let id_vec = Vector::from_scalars(
                &DataType::Utf8,
                &dim_rows
                    .iter()
                    .map(|(_, id, _, _)| {
                        id.map_or(ScalarValue::Null(DataType::Utf8), |s| {
                            ScalarValue::Utf8(s.into())
                        })
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            let first_vec = Vector::from_scalars(
                &DataType::Utf8,
                &dim_rows
                    .iter()
                    .map(|(_, _, f, _)| ScalarValue::Utf8((*f).into()))
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            let email_vec = Vector::from_scalars(
                &DataType::Utf8,
                &dim_rows
                    .iter()
                    .map(|(_, _, _, e)| ScalarValue::Utf8((*e).into()))
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            let dim_batch = RowVector::new_with_rows(
                Arc::new(dim_schema.clone()),
                vec![
                    Arc::new(sk_vec),
                    Arc::new(id_vec),
                    Arc::new(first_vec),
                    Arc::new(email_vec),
                ],
                num_dim,
            )
            .unwrap();

            let recorded = Arc::new(Mutex::new(Vec::new()));
            let table: Arc<dyn TableSource> = Arc::new(RecordingDimTable {
                inner: MemoryTableSource::new(
                    "recording_customer",
                    dim_schema.clone(),
                    vec![dim_batch],
                ),
                recorded_projections: Arc::clone(&recorded),
            });

            let p_sum = make_field("partial_sum", DataType::Float64);
            let partial_schema = Schema::new(vec![f_sk.clone(), f_yr.clone(), p_sum.clone()]);
            let join_schema = Schema::new(vec![
                f_sk.clone(),
                f_yr.clone(),
                p_sum.clone(),
                d_sk.clone(),
                d_id.clone(),
                d_first.clone(),
                d_email.clone(),
            ]);
            let inner_proj_schema = Schema::new(vec![
                d_id.clone(),
                d_first.clone(),
                d_email.clone(),
                f_yr.clone(),
                p_sum.clone(),
            ]);
            let final_sum = make_field("total", DataType::Float64);
            let final_schema = Schema::new(vec![
                d_id.clone(),
                d_first.clone(),
                d_email.clone(),
                f_yr.clone(),
                final_sum.clone(),
            ]);

            let sum_expr = goose_ir::sum(col_ref(&f_amt));
            let partial_plan = PhysicalPlan::HashAgg {
                input: Box::new(PhysicalPlan::Values {
                    schema: fact_schema,
                    rows: fact_rows
                        .into_iter()
                        .map(|(sk, yr, amt)| {
                            vec![
                                ScalarValue::Int32(sk),
                                ScalarValue::Int32(yr),
                                ScalarValue::Float64(amt as f64),
                            ]
                        })
                        .collect(),
                }),
                group_exprs: vec![col_ref(&f_sk), col_ref(&f_yr)],
                aggr_exprs: vec![sum_expr.clone()],
                mode: HashAggMode::Partial,
                default_groups: vec![],
                default_key_positions: vec![],
                schema: partial_schema,
            };
            let mut dim_spec = TableScanSpec::new("recording_customer", dim_schema);
            dim_spec.projection = Some(vec![0, 1, 2, 3]);
            let dim_scan = PhysicalPlan::Scan { spec: dim_spec };
            let join_plan = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(partial_plan),
                right: Box::new(dim_scan),
                join_type: JoinType::Inner,
                on: vec![(col_ref(&f_sk), col_ref(&d_sk))],
                null_equals_null: vec![false],
                filter: None,
                schema: join_schema,
                output_projection: None,
            };
            let inner_proj = PhysicalPlan::Project {
                input: Box::new(join_plan),
                exprs: vec![
                    col_ref(&d_id),
                    col_ref(&d_first),
                    col_ref(&d_email),
                    col_ref(&f_yr),
                    col_ref(&p_sum),
                ],
                schema: inner_proj_schema,
            };
            let final_plan = PhysicalPlan::HashAgg {
                input: Box::new(inner_proj),
                group_exprs: vec![
                    col_ref(&d_id),
                    col_ref(&d_first),
                    col_ref(&d_email),
                    col_ref(&f_yr),
                ],
                aggr_exprs: vec![sum_expr],
                mode: HashAggMode::Final,
                default_groups: vec![],
                default_key_positions: vec![],
                schema: final_schema,
            };
            // Outer Project drops dead group keys c_first_name and c_email_address (and optionally
            // c_customer_id).
            let (outer_exprs, outer_schema) = if project_id {
                (
                    vec![col_ref(&d_id), col_ref(&f_yr), col_ref(&final_sum)],
                    Schema::new(vec![d_id.clone(), f_yr.clone(), final_sum.clone()]),
                )
            } else {
                (
                    vec![col_ref(&f_yr), col_ref(&final_sum)],
                    Schema::new(vec![f_yr.clone(), final_sum.clone()]),
                )
            };
            let top_plan = PhysicalPlan::Project {
                input: Box::new(final_plan),
                exprs: outer_exprs,
                schema: outer_schema,
            };

            let cfg = crate::ExecutionConfig::default()
                .with_num_drivers(4)
                .with_memory_limit_bytes(Some(256 * 1024 * 1024));
            let catalog = std::collections::HashMap::from([("recording_customer".into(), table)]);
            let ctx = ExecutionContext::local(&cfg, &catalog);
            let (batches, profile) = crate::engine::execute_physical_plan(&top_plan, &ctx).unwrap();
            let projs = recorded.lock().unwrap().clone();
            (
                collect_results(&batches, project_id),
                collect_profile_ops(profile.root.as_ref().unwrap()),
                projs,
            )
        };

        // Case 1: Unique c_customer_id -> speculative pruning drops c_first_name (2) and
        // c_email_address (3) from the TableSource scan projection and proves unique_bypass.
        let (rows, ops, projs) = run_case(
            vec![(1, 2001, 10), (1, 2001, 15), (2, 2002, 7)],
            vec![
                (1, Some("C1"), "Alice", "a@example.com"),
                (2, Some("C2"), "Bob", "b@example.com"),
                (3, None, "NullId", "n@example.com"),
            ],
            true,
        );
        assert_eq!(
            rows,
            vec![(Some("C1".into()), 2001, 25), (Some("C2".into()), 2002, 7)]
        );
        assert!(
            ops.iter()
                .any(|op| op.contains("unique_bypass=proved") && op.contains("pruned_cols=")),
            "expected speculative pruned unique_bypass=proved: {ops:?}"
        );
        assert_eq!(
            projs,
            vec![Some(vec![0, 1])],
            "dead columns (2, 3) must never be requested from TableSource"
        );

        // Case 2: Duplicate c_customer_id with DISTINCT dead c_email_address -> speculative
        // attempt falls back cleanly to unpruned scan so distinct emails stay separate groups.
        let (rows, _ops, projs) = run_case(
            vec![(1, 2001, 10), (2, 2001, 20), (3, 2001, 5)],
            vec![
                (1, Some("DUP"), "Same", "a@example.com"),
                (2, Some("DUP"), "Same", "b@example.com"),
                (3, Some("UNIQ"), "Other", "c@example.com"),
            ],
            true,
        );
        assert_eq!(
            rows,
            vec![
                (Some("DUP".into()), 2001, 10),
                (Some("DUP".into()), 2001, 20),
                (Some("UNIQ".into()), 2001, 5),
            ]
        );
        assert_eq!(
            projs,
            vec![Some(vec![0, 1]), Some(vec![0, 1, 2, 3])],
            "expected speculative pruned scan followed by full unpruned fallback scan"
        );

        // Case 3: Duplicate c_customer_id AND duplicate dead columns -> fallback merges groups.
        let (rows, ops, _projs) = run_case(
            vec![(1, 2001, 10), (2, 2001, 20), (3, 2001, 5)],
            vec![
                (1, Some("DUP"), "Same", "same@example.com"),
                (2, Some("DUP"), "Same", "same@example.com"),
                (3, Some("UNIQ"), "Other", "c@example.com"),
            ],
            true,
        );
        assert_eq!(
            rows,
            vec![
                (Some("DUP".into()), 2001, 30),
                (Some("UNIQ".into()), 2001, 5),
            ]
        );
        assert!(
            ops.iter()
                .any(|op| op.contains("unique_bypass=fallback(duplicate)")),
            "expected fallback(duplicate) when all build keys have duplicates: {ops:?}"
        );

        // Case 4: >1 NULL in c_customer_id with distinct dead c_email_address -> fallback keeps
        // them as separate groups rather than merging them.
        let (rows, _ops, projs) = run_case(
            vec![(1, 2001, 11), (2, 2001, 22), (3, 2001, 33)],
            vec![
                (1, None, "NullA", "a@example.com"),
                (2, None, "NullB", "b@example.com"),
                (3, Some("OK"), "Ok", "c@example.com"),
            ],
            true,
        );
        assert_eq!(
            rows,
            vec![
                (None, 2001, 11),
                (None, 2001, 22),
                (Some("OK".into()), 2001, 33),
            ]
        );
        assert_eq!(projs, vec![Some(vec![0, 1]), Some(vec![0, 1, 2, 3])]);

        // Case 5: Outer Project drops ALL build columns (including c_customer_id) -> static
        // eligibility check declines speculation up front (single scan, zero wasted work).
        let (rows, _ops, projs) = run_case(
            vec![(1, 2001, 10), (2, 2001, 20)],
            vec![
                (1, Some("C1"), "Alice", "a@example.com"),
                (2, Some("C2"), "Bob", "b@example.com"),
            ],
            false,
        );
        assert_eq!(rows, vec![(None, 2001, 10), (None, 2001, 20)]);
        assert_eq!(
            projs,
            vec![Some(vec![0, 1, 2, 3])],
            "static pre-check must skip speculation when no build key survives"
        );
    }
}
