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

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::BloomFilter;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::SelectivityVector;
use goose_vector::StringView;
use goose_vector::Vector;
use goose_vector::EXACT_BITSET_MAX_SPAN;
use parking_lot::Mutex;

use super::direct_memory_budget_from_pool;
use super::exact_rf_bitset_allowed;
use super::lookup::Lookup;
use super::rf_memory_budget_from_pool;
use super::HashJoinTable;
use super::DEFAULT_RF_MEMORY_BUDGET_BYTES;
use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::memory_pool::estimate_batches_bytes;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::pool::MorselThreadPool;

type BuildKeyStats = exn::Result<Option<(Arc<Vector>, i64, i64, usize)>, ExecError>;

fn parallel_copy_slices<T: Copy + Default + Send + Sync + 'static>(
    slices: &[&[T]],
    total_rows: usize,
    drivers: usize,
) -> MutableBuffer<T> {
    let mut out = MutableBuffer::<T>::zeroed(total_rows);
    if total_rows == 0 {
        return out;
    }
    let pool = MorselThreadPool::global();
    let eff_drivers =
        MorselThreadPool::effective_workers(total_rows, std::mem::size_of::<T>().max(4), drivers);
    let workers = eff_drivers.min(slices.len()).max(1);
    if workers <= 1 {
        let dst = out.as_mut_slice();
        let mut off = 0usize;
        for s in slices {
            dst[off..off + s.len()].copy_from_slice(s);
            off += s.len();
        }
        return out;
    }

    // Partition slices into `workers` contiguous groups so each worker owns a disjoint `&mut [T]`.
    let target = total_rows.div_ceil(workers);
    let mut groups: Vec<(usize, usize, usize)> = Vec::with_capacity(workers);
    let mut g_start = 0usize;
    let mut g_rows = 0usize;
    for (i, s) in slices.iter().enumerate() {
        g_rows += s.len();
        if g_rows >= target && groups.len() + 1 < workers && i + 1 < slices.len() {
            groups.push((g_start, i + 1, g_rows));
            g_start = i + 1;
            g_rows = 0;
        }
    }
    if g_start < slices.len() {
        groups.push((g_start, slices.len(), g_rows));
    }

    let mut rem: &mut [T] = out.as_mut_slice();
    let mut dst_chunks: Vec<Mutex<&mut [T]>> = Vec::with_capacity(groups.len());
    for &(_, _, rows) in &groups {
        let (head, tail) = rem.split_at_mut(rows);
        dst_chunks.push(Mutex::new(head));
        rem = tail;
    }

    pool.scope(groups.len(), &|gid| {
        let (s_start, s_end, _) = groups[gid];
        let mut dst = dst_chunks[gid].lock();
        let mut off = 0usize;
        for s in &slices[s_start..s_end] {
            dst[off..off + s.len()].copy_from_slice(s);
            off += s.len();
        }
    });
    out
}

fn concat_column_fast(
    dt: &DataType,
    col_vecs: &[&Vector],
    total_rows: usize,
    drivers: usize,
) -> exn::Result<Vector, ExecError> {
    if col_vecs.len() >= 2 && MorselThreadPool::effective_workers(total_rows, 8, drivers) > 1 {
        if col_vecs.iter().any(|v| v.data_type() != *dt) {
            return Err(exn::Exn::new(ExecError::type_mismatch(
                "Type mismatch during hash join column concat",
            )));
        }
        macro_rules! primitive {
            ($variant:ident $(, $field:ident = $value:expr)*) => {{
                let mut slices = Vec::with_capacity(col_vecs.len());
                let mut nullable = false;
                for v in col_vecs {
                    if let Vector::Flat(FlatVector::$variant { values, nulls, .. }) = v {
                        nullable |= nulls.is_some();
                        slices.push(values.as_slice());
                    } else {
                        return Vector::concat(dt, col_vecs).map_err(ExecError::from_vector);
                    }
                }
                let nulls = nullable.then(|| {
                    let mut out = MutableBitmap::with_capacity(total_rows);
                    for v in col_vecs {
                        if let Vector::Flat(FlatVector::$variant { nulls, .. }) = v {
                            out.append_range(nulls.as_ref(), v.len());
                        }
                    }
                    out.freeze()
                });
                let values = parallel_copy_slices(&slices, total_rows, drivers).freeze();
                return Ok(Vector::Flat(FlatVector::$variant { values, nulls, $($field: $value,)* }));
            }}
        }
        match dt {
            DataType::Int32 => primitive!(Int32),
            DataType::Int64 => primitive!(Int64),
            DataType::Date32 => primitive!(Date32),
            DataType::TimestampMicros => primitive!(TimestampMicros),
            DataType::Float32 => primitive!(Float32),
            DataType::Float64 => primitive!(Float64),
            DataType::Decimal(p, s) => primitive!(Decimal128, precision = *p, scale = *s),
            DataType::Utf8 => {
                // Fast parallel copy for inline-only non-null StringView columns (strings <= 12
                // bytes).
                let mut slices: Vec<&[StringView]> = Vec::with_capacity(col_vecs.len());
                let mut all_inline = true;
                for v in col_vecs {
                    if let Vector::Flat(FlatVector::Utf8 {
                        views,
                        buffers,
                        nulls: None,
                    }) = v
                    {
                        if buffers.is_empty() {
                            slices.push(views.as_slice());
                            continue;
                        }
                    }
                    all_inline = false;
                    break;
                }
                if all_inline {
                    let views = parallel_copy_slices(&slices, total_rows, drivers).freeze();
                    return Ok(Vector::Flat(FlatVector::Utf8 {
                        views,
                        buffers: Arc::new(Vec::new()),
                        nulls: None,
                    }));
                }
            }
            _ => {}
        }
    }
    Vector::concat(dt, col_vecs).map_err(ExecError::from_vector)
}

fn compact_batches_fast(batches: Vec<RowVector>, drivers: usize) -> Vec<RowVector> {
    let total_raw: usize = batches.iter().map(|b| b.num_rows).sum();
    let needs_compact = batches.iter().any(|b| b.selection.is_some());
    if !needs_compact {
        return batches.into_iter().filter(|b| b.num_rows > 0).collect();
    }
    let workers = MorselThreadPool::effective_workers(total_raw, 8, drivers);
    if workers <= 1 || batches.len() < 4 {
        return batches
            .into_iter()
            .map(|b| b.compact())
            .filter(|b| b.num_rows > 0)
            .collect();
    }
    MorselThreadPool::global()
        .map(batches.len(), workers, |i| batches[i].compact())
        .into_iter()
        .filter(|b| b.num_rows > 0)
        .collect()
}

fn concat_projected_columns(
    compacted: &[RowVector],
    out_schema: Arc<Schema>,
    orig_cols: &[usize],
    total_rows: usize,
    drivers: usize,
) -> exn::Result<RowVector, ExecError> {
    let workers = MorselThreadPool::effective_workers(total_rows, 8, drivers).min(orig_cols.len());
    let concat = |slot: usize, drivers| {
        let dt = &out_schema.field(slot).data_type;
        let inputs: Vec<_> = compacted
            .iter()
            .map(|b| b.columns[orig_cols[slot]].as_ref())
            .collect();
        concat_column_fast(dt, &inputs, total_rows, drivers).map(Arc::new)
    };
    // Flat inputs already own their payloads. Build independent output columns
    // together without multiplying dictionary-flattening workspaces.
    let cols = if workers > 1
        && compacted.iter().all(|b| {
            orig_cols
                .iter()
                .all(|&col| matches!(b.columns[col].as_ref(), Vector::Flat(_)))
        }) {
        MorselThreadPool::global()
            .map(orig_cols.len(), workers, |slot| concat(slot, 1))
            .into_iter()
            .collect::<exn::Result<_, _>>()?
    } else {
        (0..orig_cols.len())
            .map(|slot| concat(slot, drivers))
            .collect::<exn::Result<_, _>>()?
    };
    RowVector::new_with_rows(out_schema, cols, total_rows).map_err(ExecError::from_vector)
}

fn build_pruned_right_batch(
    compacted: &[RowVector],
    build_schema: &Arc<Schema>,
    right_output_indices: Option<&[usize]>,
    drivers: usize,
) -> exn::Result<(RowVector, Option<Vec<usize>>, usize), ExecError> {
    let total_rows = compacted.iter().try_fold(0usize, |rows, batch| {
        rows.checked_add(batch.num_rows)
            .ok_or_else(|| ExecError::overflow("Hash join build row count overflow"))
    })?;
    // u32::MAX is the chain terminator and must never identify a row.
    if total_rows > super::EMPTY_BUCKET as usize {
        return Err(exn::Exn::new(ExecError::overflow(
            "Hash join build has too many rows for its row IDs",
        )));
    }
    let Some(r_idxs) = right_output_indices else {
        let build_batch = if compacted.is_empty() {
            RowVector::empty(Arc::clone(build_schema))
        } else if compacted.len() == 1 {
            compacted[0].clone()
        } else if MorselThreadPool::effective_workers(total_rows, 8, drivers) > 1 {
            let all_cols: Vec<usize> = (0..build_schema.len()).collect();
            concat_projected_columns(
                compacted,
                Arc::clone(build_schema),
                &all_cols,
                total_rows,
                drivers,
            )?
        } else {
            RowVector::concat(Arc::clone(build_schema), compacted)
                .map_err(ExecError::from_vector)?
        };
        return Ok((build_batch, None, total_rows));
    };

    let mut slot_map = vec![usize::MAX; build_schema.len()];
    let mut kept_orig = Vec::new();
    for &orig in r_idxs {
        if orig < build_schema.len() && slot_map[orig] == usize::MAX {
            slot_map[orig] = kept_orig.len();
            kept_orig.push(orig);
        }
    }
    let kept_schema = Arc::new(build_schema.project(&kept_orig).map_err(ExecError::from)?);
    let build_batch = if total_rows == 0 {
        RowVector::empty(kept_schema)
    } else if kept_orig.is_empty() {
        RowVector::new_with_rows(kept_schema, vec![], total_rows).map_err(ExecError::from_vector)?
    } else if compacted.len() == 1 {
        let cols: Vec<Arc<Vector>> = kept_orig
            .iter()
            .map(|&ci| Arc::clone(&compacted[0].columns[ci]))
            .collect();
        RowVector::new_with_rows(kept_schema, cols, total_rows).map_err(ExecError::from_vector)?
    } else {
        concat_projected_columns(compacted, kept_schema, &kept_orig, total_rows, drivers)?
    };
    Ok((build_batch, Some(slot_map), total_rows))
}

#[inline]
pub(super) fn visit_valid_int_rows(
    flat: &FlatVector,
    sel: Option<&SelectivityVector>,
    len: usize,
    probe_is_i32: bool,
    mut f: impl FnMut(i64) -> bool,
) -> Option<bool> {
    macro_rules! scan {
        ($vals:expr, $nulls:expr) => {{
            let slice = $vals.as_slice();
            let mut step = |row: usize| -> bool {
                if $nulls.as_ref().is_some_and(|bm| !bm.is_set(row)) {
                    return true;
                }
                let v = slice[row] as i64;
                if probe_is_i32 && i32::try_from(v).is_err() {
                    return true;
                }
                f(v)
            };
            if let Some(s) = sel {
                for r in s.iter_selected() {
                    if !step(r) {
                        return Some(false);
                    }
                }
            } else {
                for r in 0..len {
                    if !step(r) {
                        return Some(false);
                    }
                }
            }
            Some(true)
        }};
    }
    match flat {
        FlatVector::Int64 { values, nulls } => scan!(values, nulls),
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            scan!(values, nulls)
        }
        _ => None,
    }
}

fn try_build_typed_exact_rf(
    batches: &[RowVector],
    build_key_expr: &Expr,
    join_type: JoinType,
    probe_col: (&str, &DataType),
    estimated_selectivity: f64,
    metrics: &Arc<OperatorMetrics>,
    charge: &mut MemoryReservation,
) -> exn::Result<Option<RuntimeFilter>, ExecError> {
    let (probe_col_name, probe_col_type) = probe_col;
    let start = Instant::now();
    let rows = batches.iter().map(RowVector::active_rows).sum::<usize>();
    if BloomFilter::estimated_bytes(rows) > DEFAULT_RF_MEMORY_BUDGET_BYTES {
        return Ok(None);
    }
    let scratch = rows.saturating_mul(16);
    let max_filter = BloomFilter::estimated_bytes(rows)
        .saturating_mul(4)
        .max(8192)
        .min(((EXACT_BITSET_MAX_SPAN as usize) + 1).div_ceil(8));
    if charge
        .try_resize(scratch.saturating_add(max_filter))
        .is_err()
    {
        return Ok(None);
    }
    let vectors = batches
        .iter()
        .filter(|b| b.active_rows() > 0)
        .map(|b| eval_expr(build_key_expr, &b.compact()).map(|v| v.to_flat()))
        .collect::<Result<Vec<_>, _>>()?;
    let Some(rf) = RuntimeFilter::from_key_vectors(probe_col_name, probe_col_type, &vectors)
        .filter(RuntimeFilter::is_exact)
    else {
        return Ok(None);
    };
    if join_type == JoinType::Inner {
        let valid = vectors
            .iter()
            .map(|v| v.nulls().map_or(v.len(), Bitmap::count_ones))
            .sum::<usize>();
        let distinct = match &rf.kind {
            RuntimeFilterKind::Empty => 0,
            RuntimeFilterKind::Int64 {
                exact_bitset: Some(set),
                ..
            } => set.cardinality(),
            _ => return Ok(None),
        };
        if valid != distinct {
            return Ok(None);
        }
    }
    metrics.add_rows_in(rows as u64);
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    charge.try_resize(rf.allocated_bytes())?;
    Ok(Some(rf.with_selectivity(estimated_selectivity)))
}

fn scan_residual_bounds_range<T: Copy>(
    vals: &[T],
    nulls: Option<&Bitmap>,
    start: usize,
    end: usize,
    to_i64: impl Fn(T) -> i64,
) -> (i64, i64, usize) {
    let mut min_b = i64::MAX;
    let mut max_b = i64::MIN;
    let mut cnt = 0usize;
    for (off, &v) in vals[start..end].iter().enumerate() {
        if nulls.is_some_and(|bm| !bm.is_set(start + off)) {
            continue;
        }
        let k = to_i64(v);
        min_b = min_b.min(k);
        max_b = max_b.max(k);
        cnt += 1;
    }
    (min_b, max_b, cnt)
}

/// Borrows a collector's charge while attempting to build an index. Keeping the
/// loan reserved until success makes rollback atomic even under parallel builds.
struct BuildCharge<'a> {
    reservation: Option<MemoryReservation>,
    lender: Option<&'a mut MemoryReservation>,
    loan_bytes: usize,
}

impl<'a> BuildCharge<'a> {
    fn new(
        pool: Option<Arc<MemoryPool>>,
        mut lender: Option<&'a mut MemoryReservation>,
        input_bytes: usize,
    ) -> exn::Result<Self, ExecError> {
        let mut reservation = MemoryReservation::new(pool, "HashJoinBuild");
        let loan_bytes = if let Some(lender) = lender.as_deref_mut() {
            let loan = lender.bytes().min(input_bytes);
            reservation.take_charge(lender, input_bytes)?;
            loan
        } else {
            reservation.try_grow(input_bytes)?;
            0
        };
        Ok(Self {
            reservation: Some(reservation),
            lender,
            loan_bytes,
        })
    }

    fn bytes(&self) -> usize {
        self.reservation.as_ref().expect("build charge").bytes()
    }

    fn resize(&mut self, bytes: usize) -> exn::Result<(), ExecError> {
        self.reservation
            .as_mut()
            .expect("build charge")
            .try_resize(bytes.max(self.loan_bytes))
    }

    fn finish(mut self, bytes: usize) -> exn::Result<MemoryReservation, ExecError> {
        self.resize(bytes)?;
        self.lender = None;
        let mut reservation = self.reservation.take().expect("build charge");
        reservation.shrink(reservation.bytes().saturating_sub(bytes));
        Ok(reservation)
    }
}

impl Drop for BuildCharge<'_> {
    fn drop(&mut self) {
        if let Some(lender) = self.lender.take() {
            lender
                .take_charge(
                    self.reservation.as_mut().expect("build charge"),
                    self.loan_bytes,
                )
                .expect("restoring a held input charge cannot require new memory");
        }
    }
}

impl HashJoinTable {
    #[cfg(test)]
    pub fn build(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
    ) -> exn::Result<Self, ExecError> {
        Self::build_with_drivers(
            batches,
            build_schema,
            build_key_exprs,
            join_type,
            right_output_indices,
            metrics,
            MorselThreadPool::global().num_workers(),
        )
    }

    #[cfg(test)]
    pub(crate) fn build_with_drivers(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
        drivers: usize,
    ) -> exn::Result<Self, ExecError> {
        Self::build_with_drivers_and_pool(
            batches,
            build_schema,
            build_key_exprs,
            join_type,
            right_output_indices,
            metrics,
            drivers,
            None,
            &[],
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors HashJoinTable::build_with_drivers plus the optional query MemoryPool"
    )]
    pub(crate) fn build_with_drivers_and_pool(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
        drivers: usize,
        memory_pool: Option<Arc<MemoryPool>>,
        null_equals_null: &[bool],
    ) -> exn::Result<Self, ExecError> {
        Self::build_with_input_charge(
            batches,
            build_schema,
            build_key_exprs,
            join_type,
            right_output_indices,
            metrics,
            drivers,
            memory_pool,
            None,
            null_equals_null,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Transfer the previous build-side charge into the join table"
    )]
    pub(crate) fn build_with_input_charge(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
        drivers: usize,
        memory_pool: Option<Arc<MemoryPool>>,
        input_charge: Option<&mut MemoryReservation>,
        null_equals_null: &[bool],
    ) -> exn::Result<Self, ExecError> {
        let drivers = drivers.max(1).min(MorselThreadPool::global().num_workers());
        let t0 = Instant::now();
        if join_type.appends_subquery_value() {
            return Err(exn::Exn::new(ExecError::internal(
                "Scalar and mark joins require the subquery join executor",
            )));
        }
        let rf_memory_budget = rf_memory_budget_from_pool(memory_pool.as_ref());
        let max_direct_bytes = direct_memory_budget_from_pool(memory_pool.as_ref());
        let input_bytes = estimate_batches_bytes(&batches);
        let mut reservation = BuildCharge::new(memory_pool.clone(), input_charge, input_bytes)?;
        let compacted = {
            let _phase = goose_ir::timeline::phase("compact input");
            compact_batches_fast(batches, drivers)
        };
        let (build_batch, right_col_map, n) = {
            let _phase = goose_ir::timeline::phase("copy build columns");
            build_pruned_right_batch(&compacted, &build_schema, right_output_indices, drivers)?
        };

        let matched_bytes = if matches!(join_type, JoinType::Right | JoinType::Full) {
            n
        } else {
            0
        };
        let payload_bytes = build_batch
            .approx_memory_bytes()
            .saturating_add(matched_bytes);
        reservation.resize(payload_bytes.max(reservation.bytes()))?;

        let matched_build = if matches!(join_type, JoinType::Right | JoinType::Full) {
            (0..n).map(|_| AtomicBool::new(false)).collect()
        } else {
            Vec::new()
        };

        if n == 0 || join_type == JoinType::Cross {
            let reservation = reservation.finish(payload_bytes)?;
            metrics.add_rows_in(n as u64);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Self {
                build_batch,
                right_col_map,
                index: None,
                rf_reservation: Mutex::new(MemoryReservation::new(
                    memory_pool.clone(),
                    "RuntimeFilter",
                )),
                rf_pool: memory_pool,
                build_key_col: None,
                matched_build,
                drivers,
                rf_memory_budget,
                join_type,
                metrics,
                _reservation: reservation,
            });
        }

        let key_ordinal = |key: &Expr| {
            let expr = match key {
                Expr::Alias { expr, .. } => expr.as_ref(),
                other => other,
            };
            if let Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = expr
            {
                build_schema.resolve_column(*id, qualifier.as_deref(), name)
            } else {
                None
            }
        };
        let build_key_col = match build_key_exprs {
            [key] => key_ordinal(key),
            _ => None,
        };

        let keys_phase = goose_ir::timeline::phase("evaluate build keys");
        let mut build_keys = Vec::with_capacity(build_key_exprs.len());
        for ke in build_key_exprs {
            let slot = key_ordinal(ke).map(|i| right_col_map.as_ref().map_or(i, |map| map[i]));
            if let Some(col) = slot.and_then(|slot| build_batch.columns.get(slot)) {
                build_keys.push(Arc::clone(col));
            } else if compacted.len() == 1 {
                build_keys.push(eval_expr(ke, &compacted[0])?);
            } else {
                let pool = MorselThreadPool::global();
                let key_drivers = MorselThreadPool::effective_workers(n, 8, drivers);
                let parts = pool
                    .map(compacted.len(), key_drivers, |i| {
                        eval_expr(ke, &compacted[i])
                    })
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()?;
                let dt = parts[0].data_type();
                let refs: Vec<&Vector> = parts.iter().map(|v| v.as_ref()).collect();
                build_keys.push(Arc::new(concat_column_fast(&dt, &refs, n, drivers)?));
            }
        }
        drop(compacted);
        drop(keys_phase);
        let lookup = {
            let _phase = goose_ir::timeline::phase("construct lookup");
            Lookup::build_reserved(
                build_keys.iter().map(|v| v.to_flat()).collect(),
                n,
                drivers,
                max_direct_bytes,
                null_equals_null,
                |bytes| reservation.resize(payload_bytes.saturating_add(bytes)),
            )?
        };
        let index = (!lookup.is_all_null_single_int()).then_some(lookup);
        let total_table_bytes = build_batch
            .approx_memory_bytes()
            .saturating_add(matched_bytes)
            .saturating_add(index.as_ref().map_or(0, Lookup::approx_memory_bytes));
        let reservation = reservation.finish(total_table_bytes)?;
        metrics.add_rows_in(n as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(Self {
            build_batch,
            right_col_map,
            rf_reservation: Mutex::new(MemoryReservation::new(
                memory_pool.clone(),
                "RuntimeFilter",
            )),
            rf_pool: memory_pool,
            build_key_col,
            index,
            matched_build,
            drivers,
            rf_memory_budget,
            join_type,
            metrics,
            _reservation: reservation,
        })
    }

    /// Returns `(original_right_key_col, key_data_type)` when this table is backed by a
    /// runtime-verified unique integer key, proving every build column is
    /// functionally determined by the join key.
    pub(crate) fn unique_integer_key_col(&self) -> Option<(usize, DataType)> {
        let col = self.build_key_col?;
        let dt = self.index.as_ref()?.unique_integer_type()?;
        Some((col, dt))
    }

    /// Attempts to build ONLY an exact bitset (or empty) `RuntimeFilter` for an Inner or LeftSemi
    /// equijoin without allocating `buckets`, `next`, or concatenating `build_batch`.
    ///
    /// For `JoinType::Inner`, strictly verifies key uniqueness (returning `Ok(None)` immediately
    /// on any duplicate key so caller falls back to full hash table build).
    #[cfg(test)]
    pub(super) fn try_build_exact_rf_only(
        batches: &[RowVector],
        build_key_expr: &Expr,
        join_type: JoinType,
        probe_col_name: &str,
        probe_col_type: &DataType,
        estimated_selectivity: f64,
        metrics: &Arc<OperatorMetrics>,
    ) -> exn::Result<Option<RuntimeFilter>, ExecError> {
        let mut charge = MemoryReservation::new(None, "RuntimeFilter");
        Self::try_build_reserved_exact_rf(
            batches,
            build_key_expr,
            join_type,
            probe_col_name,
            probe_col_type,
            estimated_selectivity,
            metrics,
            &mut charge,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "The elision proof shares the join's runtime-filter reservation"
    )]
    pub(crate) fn try_build_reserved_exact_rf(
        batches: &[RowVector],
        build_key_expr: &Expr,
        join_type: JoinType,
        probe_col_name: &str,
        probe_col_type: &DataType,
        estimated_selectivity: f64,
        metrics: &Arc<OperatorMetrics>,
        charge: &mut MemoryReservation,
    ) -> exn::Result<Option<RuntimeFilter>, ExecError> {
        if matches!(join_type, JoinType::Inner | JoinType::LeftSemi)
            && matches!(
                probe_col_type,
                DataType::TimestampMicros | DataType::Decimal(..)
            )
        {
            return try_build_typed_exact_rf(
                batches,
                build_key_expr,
                join_type,
                (probe_col_name, probe_col_type),
                estimated_selectivity,
                metrics,
                charge,
            );
        }
        if !matches!(join_type, JoinType::Inner | JoinType::LeftSemi)
            || !matches!(
                probe_col_type,
                DataType::Int32 | DataType::Date32 | DataType::Int64
            )
        {
            return Ok(None);
        }

        let t0 = Instant::now();
        let total_active: usize = batches.iter().map(|b| b.active_rows()).sum();
        if total_active == 0 {
            metrics.add_rows_in(0);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Some(RuntimeFilter::empty(probe_col_name)));
        }

        let probe_is_i32 = matches!(probe_col_type, DataType::Int32 | DataType::Date32);
        let check_unique = join_type == JoinType::Inner;

        let eval_batch_minmax = |b: &RowVector| -> BuildKeyStats {
            if b.active_rows() == 0 {
                return Ok(Some((
                    Arc::new(Vector::new_null(DataType::Int64, 0)),
                    i64::MAX,
                    i64::MIN,
                    0,
                )));
            }
            let kv = eval_expr(build_key_expr, b)?;
            if (kv.data_type() == DataType::Date32) != (*probe_col_type == DataType::Date32)
                || !matches!(
                    kv.data_type(),
                    DataType::Int32 | DataType::Date32 | DataType::Int64
                )
            {
                return Ok(None);
            }
            let flat_holder;
            let flat = match kv.as_ref() {
                Vector::Flat(f) => f,
                _ => {
                    flat_holder = kv.to_flat();
                    &flat_holder
                }
            };
            let mut lo = i64::MAX;
            let mut hi = i64::MIN;
            let mut cnt = 0usize;
            let ok =
                visit_valid_int_rows(flat, b.selection.as_ref(), b.num_rows, probe_is_i32, |v| {
                    lo = lo.min(v);
                    hi = hi.max(v);
                    cnt += 1;
                    true
                });
            if ok.is_none() {
                return Ok(None);
            }
            Ok(Some((kv, lo, hi, cnt)))
        };

        let use_parallel = batches.len() >= 2
            && MorselThreadPool::effective_workers(
                total_active,
                8,
                MorselThreadPool::global().num_workers(),
            ) > 1;
        let batch_stats: Vec<BuildKeyStats> = if use_parallel {
            MorselThreadPool::global().map(
                batches.len(),
                MorselThreadPool::global().num_workers(),
                |bi| eval_batch_minmax(&batches[bi]),
            )
        } else {
            batches.iter().map(eval_batch_minmax).collect()
        };

        let mut eval_keys = Vec::with_capacity(batches.len());
        let mut min_k = i64::MAX;
        let mut max_k = i64::MIN;
        let mut valid_cnt = 0usize;
        for (bi, stat) in batch_stats.into_iter().enumerate() {
            let Some((kv, lo, hi, cnt)) = stat? else {
                return Ok(None);
            };
            if cnt > 0 {
                min_k = min_k.min(lo);
                max_k = max_k.max(hi);
                valid_cnt += cnt;
                eval_keys.push((kv, batches[bi].selection.clone()));
            }
        }

        if valid_cnt == 0 {
            metrics.add_rows_in(total_active as u64);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Some(RuntimeFilter::empty(probe_col_name)));
        }

        let span = (max_k as i128) - (min_k as i128);
        let budget = rf_memory_budget_from_pool(charge.pool());
        if !exact_rf_bitset_allowed(span, valid_cnt, budget) {
            // Elision replaces the entire lookup. Its buckets and row links alone
            // can cost more than an exact bitmap on a moderately sparse key.
            // If the bucket count overflows, no lookup savings can be credited.
            let lookup_bytes = super::hash_bucket_count(valid_cnt).ok().map_or(0, |slots| {
                slots
                    .saturating_add(valid_cnt)
                    .saturating_mul(size_of::<u32>())
            });
            if (span + 1 + 63) / 64 * 8 > budget.min(lookup_bytes) as i128 {
                return Ok(None);
            }
        }

        let num_bits = (span as usize) + 1;
        let num_words = num_bits.div_ceil(64);
        if charge.try_resize(num_words.saturating_mul(8)).is_err() {
            return Ok(None);
        }
        let bitset: Vec<u64> = if use_parallel && eval_keys.len() >= 2 {
            let mut atomics = Vec::with_capacity(num_words);
            atomics.resize_with(num_words, || AtomicU64::new(0));
            let dup_flag = AtomicBool::new(false);
            let bad_type = AtomicBool::new(false);
            MorselThreadPool::global().scope(eval_keys.len(), &|ei| {
                if dup_flag.load(Ordering::Relaxed) || bad_type.load(Ordering::Relaxed) {
                    return;
                }
                let (kv, sel_opt) = &eval_keys[ei];
                let flat_holder;
                let flat = match kv.as_ref() {
                    Vector::Flat(f) => f,
                    _ => {
                        flat_holder = kv.to_flat();
                        &flat_holder
                    }
                };
                if visit_valid_int_rows(flat, sel_opt.as_ref(), kv.len(), probe_is_i32, |v| {
                    let off = (v - min_k) as usize;
                    let w = off >> 6;
                    let bit = 1u64 << (off & 63);
                    let prev = atomics[w].fetch_or(bit, Ordering::Relaxed);
                    if (prev & bit) != 0 && check_unique {
                        dup_flag.store(true, Ordering::Relaxed);
                        return false;
                    }
                    true
                })
                .is_none()
                {
                    bad_type.store(true, Ordering::Relaxed);
                }
            });
            if dup_flag.load(Ordering::Relaxed) || bad_type.load(Ordering::Relaxed) {
                return Ok(None);
            }
            atomics.into_iter().map(AtomicU64::into_inner).collect()
        } else {
            let mut bitset = vec![0u64; num_words];
            for (kv, sel_opt) in &eval_keys {
                let flat_holder;
                let flat = match kv.as_ref() {
                    Vector::Flat(f) => f,
                    _ => {
                        flat_holder = kv.to_flat();
                        &flat_holder
                    }
                };
                let Some(ok) =
                    visit_valid_int_rows(flat, sel_opt.as_ref(), kv.len(), probe_is_i32, |v| {
                        let off = (v - min_k) as usize;
                        let w = off >> 6;
                        let bit = 1u64 << (off & 63);
                        if (bitset[w] & bit) != 0 {
                            return !check_unique;
                        }
                        bitset[w] |= bit;
                        true
                    })
                else {
                    return Ok(None);
                };
                if !ok {
                    return Ok(None);
                }
            }
            bitset
        };

        let rf = if probe_is_i32 {
            RuntimeFilter::from_exact_i32_bitset(
                probe_col_name,
                min_k as i32,
                max_k as i32,
                bitset,
                estimated_selectivity,
            )
        } else {
            RuntimeFilter::from_exact_i64_bitset(
                probe_col_name,
                min_k,
                max_k,
                bitset,
                estimated_selectivity,
            )
        };
        metrics.add_rows_in(total_active as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(Some(if *probe_col_type == DataType::Date32 {
            rf.with_date32()
        } else {
            rf
        }))
    }

    #[cfg(test)]
    pub(super) fn build_runtime_filter(
        &self,
        probe_col_name: &str,
        probe_col_type: &DataType,
        estimated_selectivity: f64,
    ) -> Option<RuntimeFilter> {
        self.build_runtime_filter_at(0, probe_col_name, probe_col_type, estimated_selectivity)
    }

    pub fn build_runtime_filter_at(
        &self,
        index: usize,
        probe_col_name: &str,
        probe_col_type: &DataType,
        estimated_selectivity: f64,
    ) -> Option<RuntimeFilter> {
        let rf =
            self.filter_for_key(index, probe_col_name, probe_col_type, estimated_selectivity)?;
        Some(match probe_col_type {
            DataType::Date32 => rf.with_date32(),
            DataType::TimestampMicros | DataType::Decimal(..) => {
                rf.with_logical_type(probe_col_type.clone())
            }
            _ => rf,
        })
    }

    /// Builds an advisory min/max range runtime filter for a probe column constrained by a
    /// normalized residual inequality `probe_col <op> build_col` (`Lt`, `LtEq`, `Gt`, `GtEq`).
    pub(crate) fn build_residual_bound_rf(
        &self,
        build_col_idx: usize,
        op: BinaryOp,
        probe_col_name: &str,
        probe_col_type: &DataType,
    ) -> Option<RuntimeFilter> {
        if !matches!(
            self.join_type,
            JoinType::Inner | JoinType::LeftSemi | JoinType::Right
        ) || !matches!(
            op,
            BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
        ) {
            return None;
        }
        let phys_idx = match &self.right_col_map {
            Some(map) => *map.get(build_col_idx)?,
            None => build_col_idx,
        };
        let col = self.build_batch.columns.get(phys_idx)?;
        let n = self.build_batch.num_rows;
        if n == 0 {
            return Some(RuntimeFilter::empty(probe_col_name));
        }

        let flat_holder;
        let flat = match col.as_ref() {
            Vector::Flat(f) => f,
            _ => {
                flat_holder = col.to_flat();
                &flat_holder
            }
        };

        enum BoundSlice<'a> {
            I32(&'a [i32]),
            I64(&'a [i64]),
        }
        let (slice, nulls, probe_is_i32) = match (probe_col_type, flat) {
            (DataType::Int32, FlatVector::Int32 { values, nulls })
            | (DataType::Date32, FlatVector::Date32 { values, nulls }) => {
                (BoundSlice::I32(values.as_slice()), nulls.as_ref(), true)
            }
            (DataType::Int32, FlatVector::Int64 { values, nulls }) => {
                (BoundSlice::I64(values.as_slice()), nulls.as_ref(), true)
            }
            (DataType::Int64, FlatVector::Int32 { values, nulls }) => {
                (BoundSlice::I32(values.as_slice()), nulls.as_ref(), false)
            }
            (DataType::Int64, FlatVector::Int64 { values, nulls })
            | (DataType::TimestampMicros, FlatVector::TimestampMicros { values, nulls }) => {
                (BoundSlice::I64(values.as_slice()), nulls.as_ref(), false)
            }
            _ => return None,
        };

        let scan_bounds = |start: usize, end: usize| -> (i64, i64, usize) {
            match slice {
                BoundSlice::I32(vals) => {
                    scan_residual_bounds_range(vals, nulls, start, end, i64::from)
                }
                BoundSlice::I64(vals) => scan_residual_bounds_range(vals, nulls, start, end, |v| v),
            }
        };

        let bound_workers = MorselThreadPool::effective_workers(n, 8, self.drivers);
        let (min_b, max_b, valid_cnt) = if bound_workers > 1 {
            let chunk = n.div_ceil(bound_workers);
            let tasks = n.div_ceil(chunk);
            let parts = MorselThreadPool::global().map(tasks, bound_workers, |tid| {
                let start = tid * chunk;
                let end = (start + chunk).min(n);
                scan_bounds(start, end)
            });
            parts.into_iter().fold(
                (i64::MAX, i64::MIN, 0usize),
                |(lo, hi, c), (plo, phi, pc)| {
                    if pc == 0 {
                        (lo, hi, c)
                    } else {
                        (lo.min(plo), hi.max(phi), c + pc)
                    }
                },
            )
        } else {
            scan_bounds(0, n)
        };

        if valid_cnt == 0 {
            return Some(RuntimeFilter::empty(probe_col_name));
        }

        let (dom_min, dom_max) = if probe_is_i32 {
            (i32::MIN as i128, i32::MAX as i128)
        } else {
            (i64::MIN as i128, i64::MAX as i128)
        };
        let (lo_128, hi_128) = match op {
            BinaryOp::Lt => (dom_min, (max_b as i128) - 1),
            BinaryOp::LtEq => (dom_min, max_b as i128),
            BinaryOp::Gt => ((min_b as i128) + 1, dom_max),
            BinaryOp::GtEq => (min_b as i128, dom_max),
            _ => return None,
        };
        let lo = lo_128.max(dom_min);
        let hi = hi_128.min(dom_max);
        if lo > hi {
            return Some(RuntimeFilter::empty(probe_col_name));
        }
        if lo == dom_min && hi == dom_max {
            return None;
        }
        let rf = if probe_is_i32 {
            let rf = RuntimeFilter::from_i32_range(probe_col_name, lo as i32, hi as i32, 0.25);
            if *probe_col_type == DataType::Date32 {
                rf.with_date32()
            } else {
                rf
            }
        } else {
            let rf = RuntimeFilter::from_i64_range(probe_col_name, lo as i64, hi as i64, 0.25);
            if *probe_col_type == DataType::TimestampMicros {
                rf.with_logical_type(DataType::TimestampMicros)
            } else {
                rf
            }
        };
        Some(rf)
    }
}
