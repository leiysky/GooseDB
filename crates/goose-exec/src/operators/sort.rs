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

mod merge;

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
pub(crate) use merge::finish_sort_states;
pub(crate) use merge::finish_sort_states_for_output;
pub(crate) use merge::finish_sort_states_with_spill_output;
pub use merge::FinishSortParams;
pub use merge::LocalSortState;
pub(crate) use merge::SortOutput;

use super::ordering::comparator;
use super::ordering::concat_batches;
use super::ordering::sql_cmp_f32;
use super::ordering::sql_cmp_f64;
use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::memory_pool::estimate_batches_bytes;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::pool::MorselThreadPool;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

#[inline]
pub fn compare_scalars_with_sort(a: &ScalarValue, b: &ScalarValue, s: &SortExpr) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if s.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if s.nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let base = match (a, b) {
                (ScalarValue::Float32(x), ScalarValue::Float32(y)) => sql_cmp_f32(*x, *y),
                (ScalarValue::Float64(x), ScalarValue::Float64(y)) => sql_cmp_f64(*x, *y),
                _ => a.sql_partial_cmp(b).unwrap_or_else(|| a.cmp(b)),
            };
            if s.asc {
                base
            } else {
                base.reverse()
            }
        }
    }
}

#[inline]
pub(super) fn compare_vector_row_to_scalar(
    vec: &Vector,
    row: usize,
    other: &ScalarValue,
    s: &SortExpr,
) -> Ordering {
    match (vec.is_null(row), other.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if s.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if s.nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let base = match (vec, other) {
                (Vector::Flat(FlatVector::Int32 { values, .. }), ScalarValue::Int32(b))
                | (Vector::Flat(FlatVector::Date32 { values, .. }), ScalarValue::Date32(b)) => {
                    values[row].cmp(b)
                }
                (Vector::Flat(FlatVector::Int64 { values, .. }), ScalarValue::Int64(b))
                | (
                    Vector::Flat(FlatVector::TimestampMicros { values, .. }),
                    ScalarValue::TimestampMicros(b),
                ) => values[row].cmp(b),
                (
                    Vector::Flat(FlatVector::Decimal128 { values, scale, .. }),
                    ScalarValue::Decimal128(b, _, b_scale),
                ) => {
                    if *scale == *b_scale {
                        values[row].cmp(b)
                    } else {
                        goose_ir::decimal::compare(values[row], *scale, *b, *b_scale)
                    }
                }
                (Vector::Flat(FlatVector::Float32 { values, .. }), ScalarValue::Float32(b)) => {
                    sql_cmp_f32(values[row], *b)
                }
                (Vector::Flat(FlatVector::Float64 { values, .. }), ScalarValue::Float64(b)) => {
                    sql_cmp_f64(values[row], *b)
                }
                (Vector::Flat(FlatVector::Boolean { values, .. }), ScalarValue::Boolean(b)) => {
                    values.is_set(row).cmp(b)
                }
                (Vector::Flat(FlatVector::Utf8 { views, buffers, .. }), ScalarValue::Utf8(b)) => {
                    views[row].as_bytes(buffers).cmp(b.as_bytes())
                }
                _ => {
                    let a = vec.get_scalar(row);
                    return compare_scalars_with_sort(&a, other, s);
                }
            };
            if s.asc {
                base
            } else {
                base.reverse()
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn sort_batches_parallel(
    batches: Vec<RowVector>,
    schema: Arc<Schema>,
    sort_exprs: &[SortExpr],
    batch_size: usize,
    drivers: usize,
    output: std::ops::Range<usize>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let mut reservation = MemoryReservation::new(None, "SortExec");
    sort_batches_parallel_with_reservation(
        &batches,
        schema,
        sort_exprs,
        batch_size,
        drivers,
        output,
        &mut reservation,
    )
}

/// Computed ordering expressions may own backing storage beyond their input.
fn additional_key_bytes(batch: &RowVector, keys: &[FlatVector]) -> usize {
    let mut seen = goose_ir::hash::TableSet::default();
    batch.visit_allocations(|id, _| {
        seen.insert(id);
    });
    let mut extra = 0usize;
    for key in keys {
        key.visit_allocations(&mut |id, bytes| {
            if seen.insert(id) {
                extra = extra.saturating_add(bytes);
            }
        });
    }
    extra
}

/// A monotone prefix narrows most comparisons to one machine word. Prefix ties still
/// use the full SQL ordering, including explicit NULL placement and stable input order.
fn sort_prefixes(key: &FlatVector, spec: &SortExpr) -> Option<Vec<u64>> {
    let valid = key.nulls();
    let normalize = |row: usize, value: u64| {
        if valid.is_some_and(|mask| !mask.is_set(row)) {
            if spec.nulls_first {
                0
            } else {
                u64::MAX
            }
        } else if spec.asc {
            value
        } else {
            !value
        }
    };
    macro_rules! prefixes {
        ($items:expr, $encode:expr) => {
            $items
                .iter()
                .enumerate()
                .map(|(i, v)| normalize(i, ($encode)(*v)))
                .collect()
        };
    }
    const SIGN: u64 = 1 << 63;
    Some(match key {
        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
            prefixes!(values.as_slice(), |v: i32| (i64::from(v) as u64) ^ SIGN)
        }
        FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
            prefixes!(values.as_slice(), |v: i64| (v as u64) ^ SIGN)
        }
        FlatVector::UInt64 { values, .. } => prefixes!(values.as_slice(), |v| v),
        FlatVector::Utf8 { views, .. } => prefixes!(
            views.as_slice(),
            |v: goose_vector::StringView| u64::from(v.prefix_u32_be())
        ),
        FlatVector::Binary { views, .. } => views
            .as_slice()
            .iter()
            .enumerate()
            .map(|(i, v)| normalize(i, u64::from(v.0.prefix_u32_be())))
            .collect(),
        _ => return None,
    })
}

fn sort_range<T: Copy + Send + Sync>(
    items: &mut [T],
    start: usize,
    end: usize,
    drivers: usize,
    cmp: impl Fn(&T, &T) -> Ordering + Sync,
) {
    if start > 0 {
        items.select_nth_unstable_by(start, &cmp);
    }
    let tail = &mut items[start..];
    if end < start + tail.len() {
        tail.select_nth_unstable_by(end - start, &cmp);
    }
    super::ordering::sort_row_indices(&mut tail[..end - start], drivers, cmp);
}

fn sort_batches_parallel_with_reservation(
    batches: &[RowVector],
    schema: Arc<Schema>,
    sort_exprs: &[SortExpr],
    batch_size: usize,
    drivers: usize,
    output: std::ops::Range<usize>,
    reservation: &mut MemoryReservation,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let total_rows: usize = batches.iter().map(|b| b.active_rows()).sum();
    // Row indices are u32. A larger run reports a memory miss before copying any
    // input, so an external sort writes it as smaller sorted runs instead.
    if total_rows > u32::MAX as usize {
        exn::bail!(ExecError::memory_limit_exceeded(format!(
            "Sort run of {total_rows} rows exceeds the u32 row index limit"
        )));
    }
    let input_bytes = estimate_batches_bytes(batches);
    let copied_bytes = batches
        .iter()
        .map(RowVector::decoded_bytes)
        .sum::<usize>()
        .max(total_rows.saturating_mul(schema.nominal_row_bytes()));
    let workspace = total_rows.saturating_mul(sort_exprs.len().saturating_mul(8).saturating_add(8));
    // Input, concat output and workspace can all be live at the same time.
    reservation.try_resize(
        input_bytes
            .saturating_add(copied_bytes)
            .saturating_add(workspace),
    )?;
    let merged = concat_batches(schema, batches, drivers)?;
    let n = merged.num_rows;
    let merged_bytes = merged.approx_memory_bytes();
    reservation.try_resize(
        input_bytes
            .saturating_add(merged_bytes)
            .saturating_add(workspace),
    )?;
    let end = output.end.min(n);
    let start = output.start.min(end);
    if n == 0 {
        return Ok(vec![]);
    }

    u32::try_from(n).map_err(|_| ExecError::internal("Sort input exceeds vector row limit"))?;
    let pool = MorselThreadPool::global();
    let drivers = MorselThreadPool::effective_workers(n, 32, drivers);
    let keys = pool
        .map(sort_exprs.len(), drivers, |i| {
            eval_expr(&sort_exprs[i].expr, &merged).map(|v| v.to_flat())
        })
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    if start == end {
        return Ok(vec![]);
    }
    let actual = input_bytes
        .saturating_add(merged_bytes)
        .saturating_add(n.saturating_mul(2 * std::mem::size_of::<u32>()))
        .saturating_add(additional_key_bytes(&merged, &keys));
    reservation.try_grow(actual.saturating_sub(reservation.bytes()))?;
    let key_order = comparator(&keys, sort_exprs);
    let cmp = |a: &u32, b: &u32| key_order(*a as usize, *b as usize).then_with(|| a.cmp(b));
    // Keep the index-only path when the pool cannot admit two 64-bit packed runs.
    let prefix_bytes = n.saturating_mul(std::mem::size_of::<u64>());
    let prefix = match (keys.first(), sort_exprs.first()) {
        (Some(key), Some(spec)) if n >= 4096 && reservation.try_grow(prefix_bytes).is_ok() => {
            sort_prefixes(key, spec)
        }
        _ => None,
    };
    let mut indices;
    let selected = if let Some(mut packed) = prefix {
        let (first, rest) = packed.split_first().expect("nonempty sort");
        let differing = rest.iter().fold(0, |bits, value| bits | (first ^ value));
        // Skip common leading bits so narrow numeric ranges retain useful low bits.
        let shift = 32u32.saturating_sub(differing.leading_zeros());
        for (row, word) in packed.iter_mut().enumerate() {
            *word = ((*word >> shift) << 32) | row as u64;
        }
        sort_range(&mut packed, start, end, drivers, |a, b| {
            (a >> 32)
                .cmp(&(b >> 32))
                .then_with(|| cmp(&(*a as u32), &(*b as u32)))
        });
        indices = packed[start..end]
            .iter()
            .map(|word| *word as u32)
            .collect::<Vec<_>>();
        &indices[..]
    } else {
        indices = (0..n as u32).collect::<Vec<_>>();
        sort_range(&mut indices, start, end, drivers, cmp);
        &indices[start..end]
    };
    drop(key_order);
    drop(keys);
    // The gathered results coexist with the source until the parallel gather completes.
    reservation.try_resize(
        input_bytes
            .saturating_add(merged_bytes.saturating_mul(2))
            .saturating_add(n.saturating_mul(2 * std::mem::size_of::<u32>())),
    )?;
    let size = batch_size.max(1);
    let output_rows = selected.len();
    let out = pool.map(output_rows.div_ceil(size), drivers, |i| {
        merged.take(&selected[i * size..((i + 1) * size).min(output_rows)])
    });
    Ok(out)
}

#[derive(Clone)]
struct HeapItem {
    keys: Vec<ScalarValue>,
    row: Vec<ScalarValue>,
    sort_exprs: Arc<Vec<SortExpr>>,
    bytes: usize,
}

/// Heap candidates own both their output row and their ordering keys as scalar values.
pub(crate) fn heap_candidate_bytes(columns: usize, keys: usize) -> usize {
    std::mem::size_of::<HeapItem>().saturating_add(
        columns
            .saturating_add(keys)
            .saturating_mul(std::mem::size_of::<ScalarValue>()),
    )
}

pub(crate) fn scalar_slice_bytes(vals: &[ScalarValue]) -> usize {
    let base = vals
        .len()
        .saturating_mul(std::mem::size_of::<ScalarValue>());
    let heap = vals.iter().fold(0usize, |acc, v| match v {
        ScalarValue::Utf8(s) => acc.saturating_add(s.capacity()),
        ScalarValue::Variant(value) => acc.saturating_add(value.as_bytes().len()),
        ScalarValue::Binary(value) => acc.saturating_add(value.capacity()),
        _ => acc,
    });
    base.saturating_add(heap)
}

impl HeapItem {
    fn new(keys: Vec<ScalarValue>, row: Vec<ScalarValue>, sort_exprs: Arc<Vec<SortExpr>>) -> Self {
        let bytes = std::mem::size_of::<Self>()
            .saturating_add(scalar_slice_bytes(&keys))
            .saturating_add(scalar_slice_bytes(&row));
        Self {
            keys,
            row,
            sort_exprs,
            bytes,
        }
    }
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapItem {}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Max-heap ordering: largest (worst) element sits at root so we can evict in O(log K).
impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        for (i, se) in self.sort_exprs.iter().enumerate() {
            let ord = compare_scalars_with_sort(&self.keys[i], &other.keys[i], se);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    }
}

/// Per-driver bounded Top-K heap merged across drivers at the end of the pipeline.
pub struct LocalTopNState {
    fetch: usize,
    sort_exprs: Arc<Vec<SortExpr>>,
    heap: BinaryHeap<HeapItem>,
    reservation: MemoryReservation,
    fallback: Option<Box<LocalSortState>>,
    sorting: bool,
}

impl LocalTopNState {
    #[cfg(test)]
    pub fn new(fetch: usize, sort_exprs: Arc<Vec<SortExpr>>) -> Self {
        Self::new_with_pool(fetch, sort_exprs, None)
    }

    pub fn new_with_pool(
        fetch: usize,
        sort_exprs: Arc<Vec<SortExpr>>,
        memory_pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        Self {
            fetch,
            sort_exprs,
            heap: BinaryHeap::new(),
            reservation: MemoryReservation::new(memory_pool, "TopNExec"),
            fallback: None,
            sorting: false,
        }
    }

    pub(crate) fn with_fallback(mut self, sort: Option<LocalSortState>) -> Self {
        self.fallback = sort.map(Box::new);
        self
    }

    fn ingest_heap(
        &mut self,
        batch: &RowVector,
        next_row: &mut usize,
    ) -> exn::Result<(), ExecError> {
        let key_vecs: Vec<Arc<Vector>> = self
            .sort_exprs
            .iter()
            .map(|s| eval_expr(&s.expr, batch))
            .collect::<Result<_, _>>()?;

        let all = goose_vector::SelectivityVector::all(batch.num_rows);
        for row in batch.selection.as_ref().unwrap_or(&all).iter_selected() {
            *next_row = row;
            let mut evicted = 0;
            if self.heap.len() == self.fetch {
                let worst = self.heap.peek().expect("full TopN heap");
                let order = self
                    .sort_exprs
                    .iter()
                    .enumerate()
                    .map(|(i, se)| {
                        compare_vector_row_to_scalar(&key_vecs[i], row, &worst.keys[i], se)
                    })
                    .find(|order| !order.is_eq())
                    .unwrap_or(Ordering::Equal);
                if !order.is_lt() {
                    continue;
                }
                evicted = worst.bytes;
            }
            let item = HeapItem::new(
                key_vecs.iter().map(|key| key.get_scalar(row)).collect(),
                batch.get_row(row),
                Arc::clone(&self.sort_exprs),
            );
            let new_bytes = self
                .reservation
                .bytes()
                .saturating_sub(evicted)
                .saturating_add(item.bytes);
            self.reservation.try_resize(new_bytes)?;
            if evicted != 0 {
                self.heap.pop();
            }
            self.heap.push(item);
        }
        Ok(())
    }

    pub fn ingest(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        if self.fetch == 0 || batch.active_rows() == 0 {
            return Ok(());
        }
        if self.sorting {
            return self
                .fallback
                .as_mut()
                .expect("TopN switched to Sort")
                .ingest_unmetered(batch.clone());
        }

        let compact;
        let batch = if batch.selection.is_some()
            && self
                .sort_exprs
                .iter()
                .any(|s| !goose_function::expr_is_infallible(&s.expr, Some(&batch.schema)))
        {
            compact = batch.compact();
            &compact
        } else {
            batch
        };
        let mut next_row = 0;
        match self.ingest_heap(batch, &mut next_row) {
            Err(error)
                if error.code == ErrorCode::MemoryLimitExceeded && self.fallback.is_some() =>
            {
                let sort = self.fallback.as_mut().expect("spill fallback");
                let candidates = std::mem::take(&mut self.heap).into_sorted_vec();
                spill_topn_candidates(sort, &batch.schema, candidates, &mut self.reservation)?;
                self.sorting = true;
                sort.ingest_unmetered(batch.slice(next_row, batch.num_rows - next_row))
            }
            result => result,
        }
    }
}

fn topn_batch(items: &[HeapItem], schema: &Arc<Schema>) -> exn::Result<RowVector, ExecError> {
    let mut cols = Vec::with_capacity(schema.len());
    for (index, field) in schema.fields.iter().enumerate() {
        let scalars: Vec<ScalarValue> = items.iter().map(|item| item.row[index].clone()).collect();
        let column =
            Vector::from_scalars(&field.data_type, &scalars).map_err(ExecError::from_vector)?;
        cols.push(Arc::new(column));
    }
    RowVector::new_with_rows(Arc::clone(schema), cols, items.len()).map_err(ExecError::from_vector)
}

fn spill_topn_candidates(
    sort: &mut LocalSortState,
    schema: &Arc<Schema>,
    sorted: Vec<HeapItem>,
    reservation: &mut MemoryReservation,
) -> exn::Result<(), ExecError> {
    sort.spill_ordered_batches(
        sorted
            .chunks(sort.spill_batch_size())
            .map(|items| topn_batch(items, schema)),
    )?;
    drop(sorted);
    reservation.clear();
    Ok(())
}

fn topn_sort_fallback(
    params: &FinishSortParams<'_>,
    runtime: Arc<dyn SpillRuntime>,
) -> LocalSortState {
    LocalSortState::new(
        params.schema.clone(),
        Arc::new(params.sort_exprs.to_vec()),
        params.batch_size,
        params.memory_pool.clone(),
        Some(runtime),
        params.metrics.clone(),
    )
}

pub(crate) fn merge_topn_states(
    states: Vec<LocalTopNState>,
    params: FinishSortParams<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let start = Instant::now();
    let fetch = params.fetch.expect("TopN always has a fetch bound");
    if fetch == 0 || states.is_empty() {
        return Ok(BatchStream::default());
    }
    if states.iter().any(|state| state.sorting) {
        let mut sort_states = Vec::with_capacity(states.len());
        for state in states {
            let LocalTopNState {
                heap,
                fallback,
                mut reservation,
                ..
            } = state;
            let mut sort = *fallback.expect("every driver shares the spill runtime");
            spill_topn_candidates(
                &mut sort,
                &params.schema,
                heap.into_sorted_vec(),
                &mut reservation,
            )?;
            sort_states.push(sort);
        }
        return finish_sort_states(sort_states, params);
    }

    let mut combined: BinaryHeap<HeapItem> = BinaryHeap::new();
    let mut charge = MemoryReservation::new(params.memory_pool.clone(), "TopNMerge");
    for state in states {
        let LocalTopNState {
            heap,
            mut reservation,
            ..
        } = state;
        for item in heap {
            let evicted = if combined.len() < fetch {
                0
            } else {
                let worst = combined.peek().expect("full TopN heap");
                if !item.cmp(worst).is_lt() {
                    reservation.shrink(item.bytes);
                    continue;
                }
                worst.bytes
            };
            if item.bytes > evicted {
                charge.take_charge(&mut reservation, item.bytes - evicted)?;
            } else {
                charge.shrink(evicted - item.bytes);
            }
            reservation.shrink(evicted.min(item.bytes));
            if evicted != 0 {
                combined.pop();
            }
            combined.push(item);
        }
    }

    let sorted = combined.into_sorted_vec();
    let chunk_rows = params.batch_size.max(1);
    let skip = params.skip.min(sorted.len());
    let workspace = sorted[skip..]
        .chunks(chunk_rows)
        .map(|items| items.iter().map(|item| item.bytes).sum::<usize>())
        .max()
        .unwrap_or_default();
    let mut workspace_reservation = MemoryReservation::new(params.memory_pool.clone(), "TopNMerge");
    if let Err(error) = workspace_reservation.try_grow(workspace) {
        if error.code != ErrorCode::MemoryLimitExceeded {
            return Err(error);
        }
        let Some(runtime) = params.spill_runtime.clone() else {
            return Err(error);
        };
        let mut sort = topn_sort_fallback(&params, runtime);
        spill_topn_candidates(&mut sort, &params.schema, sorted, &mut charge)?;
        return finish_sort_states(vec![sort], params);
    }

    let mut out = SpillableBatchBuffer::new(
        params.memory_pool,
        params.spill_runtime,
        params.metrics.clone(),
        "TopNOutput",
    );
    let mut items = sorted.into_iter();
    let skipped_bytes = items.by_ref().take(skip).map(|item| item.bytes).sum();
    charge.shrink(skipped_bytes);
    let mut batch = Vec::with_capacity(chunk_rows.min(fetch));
    loop {
        batch.extend(items.by_ref().take(chunk_rows));
        if batch.is_empty() {
            break;
        }
        let values = topn_batch(&batch, &params.schema)?;
        if crate::flow::is_active() {
            params
                .metrics
                .add_output_bytes(values.decoded_bytes() as u64);
        }
        let released = batch.iter().map(|item| item.bytes).sum();
        batch.clear();
        charge.shrink(released);
        out.push(values)?;
    }
    let out = out.finish()?;
    params.metrics.add_rows_out(out.num_rows() as u64);
    params.metrics.add_batches_out(out.num_batches() as u64);
    params
        .metrics
        .add_wall_ns(start.elapsed().as_nanos() as u64);
    Ok(out)
}

pub fn split_row_vector(batch: RowVector, batch_size: usize) -> Vec<RowVector> {
    let b_size = batch_size.max(1);
    if batch.num_rows == 0 {
        return vec![];
    }
    if batch.num_rows <= b_size {
        return vec![batch];
    }
    let mut out = Vec::new();
    let mut offset = 0usize;
    while offset < batch.num_rows {
        let len = (batch.num_rows - offset).min(b_size);
        out.push(batch.slice(offset, len));
        offset += len;
    }
    out
}

#[cfg(test)]
mod topn_budget_tests {
    use goose_io::DiskSpillRuntime;
    use goose_ir::DataType;
    use goose_ir::Field;

    use super::*;
    use crate::metrics::OperatorMetrics;

    #[test]
    fn topn_capacity_failure_spills_candidates_and_preserves_fetch_and_metrics() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let sort_exprs = Arc::new(vec![SortExpr::new(
            goose_ir::col_ref(&schema.fields[0]),
            true,
            false,
        )]);
        let metrics = OperatorMetrics::new_arc();
        let pool = MemoryPool::new(16 * 1024);
        let spill: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
        let fallback = LocalSortState::new(
            schema.clone(),
            sort_exprs.clone(),
            16,
            Some(pool.clone()),
            Some(spill.clone()),
            metrics.clone(),
        );
        let fetch = 200;
        let mut state =
            LocalTopNState::new_with_pool(fetch, sort_exprs.clone(), Some(pool.clone()))
                .with_fallback(Some(fallback));
        let mut strict = LocalTopNState::new_with_pool(
            fetch,
            sort_exprs.clone(),
            Some(MemoryPool::new(16 * 1024)),
        );
        let mut strict_failed = false;
        for start in (0..640_i32).step_by(16).rev() {
            let values: Vec<_> = (start..start + 16)
                .rev()
                .map(|value| ScalarValue::Int64(i64::from(value)))
                .collect();
            let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
            let batch =
                RowVector::new_with_rows(schema.clone(), vec![Arc::new(column)], 16).unwrap();
            metrics.add_rows_in(batch.num_rows as u64);
            metrics.add_batches_in(1);
            state.ingest(&batch).unwrap();
            if !strict_failed {
                if let Err(err) = strict.ingest(&batch) {
                    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
                    strict_failed = true;
                }
            }
        }
        assert!(strict_failed && state.sorting);
        let stream = merge_topn_states(
            vec![state],
            FinishSortParams {
                schema,
                sort_exprs: &sort_exprs,
                batch_size: 16,
                drivers: 1,
                fetch: Some(fetch),
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: Some(spill),
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            rows.extend((0..batch.num_rows).map(|r| batch.column(0).get_scalar(r)));
        }
        assert_eq!(
            rows,
            (0..fetch as i64)
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>()
        );
        let counts = metrics.snapshot();
        assert_eq!(counts.rows_in, 640);
        assert_eq!(counts.batches_in, 40);
        assert_eq!(counts.rows_out, fetch as u64);
        assert!(counts.spill_files > 0 && counts.spilled_bytes > 0);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= 16 * 1024);
    }
}
