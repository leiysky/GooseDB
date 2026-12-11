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

mod ranges;

use std::cmp::Ordering;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::ColumnBuilder;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

use super::super::ordering::comparator;
use super::super::ordering::sql_cmp_f32;
use super::super::ordering::sql_cmp_f64;
use super::compare_scalars_with_sort;
use super::sort_batches_parallel_with_reservation;
use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::memory_pool::estimate_batches_bytes;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::pool::MorselThreadPool;
use crate::spill_buffer::spill_decode_scratch;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

const MAX_SORT_MERGE_FAN_IN: usize = 128;
// The disk spill runtime caches two full-width groups per query directory.
const MERGE_READ_FD_BUDGET: usize = 2 * MAX_SORT_MERGE_FAN_IN;

fn sort_overhead_bytes(num_rows: usize, num_sort_exprs: usize) -> usize {
    num_rows.saturating_mul(num_sort_exprs.saturating_mul(8).saturating_add(8))
}

fn compare_flat_rows(
    a: &FlatVector,
    row_a: usize,
    b: &FlatVector,
    row_b: usize,
    spec: &SortExpr,
) -> Ordering {
    match (a.is_null(row_a), b.is_null(row_b)) {
        (true, true) => return Ordering::Equal,
        (true, false) => {
            return if spec.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        (false, true) => {
            return if spec.nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            };
        }
        (false, false) => {}
    }
    let base = match (a, b) {
        (FlatVector::Int8 { values: a, .. }, FlatVector::Int8 { values: b, .. }) => {
            a[row_a].cmp(&b[row_b])
        }
        (FlatVector::Int16 { values: a, .. }, FlatVector::Int16 { values: b, .. }) => {
            a[row_a].cmp(&b[row_b])
        }
        (FlatVector::UInt8 { values: a, .. }, FlatVector::UInt8 { values: b, .. }) => {
            a[row_a].cmp(&b[row_b])
        }
        (FlatVector::UInt16 { values: a, .. }, FlatVector::UInt16 { values: b, .. }) => {
            a[row_a].cmp(&b[row_b])
        }
        (FlatVector::UInt32 { values: a, .. }, FlatVector::UInt32 { values: b, .. }) => {
            a[row_a].cmp(&b[row_b])
        }
        (FlatVector::UInt64 { values: a, .. }, FlatVector::UInt64 { values: b, .. }) => {
            a[row_a].cmp(&b[row_b])
        }
        (FlatVector::Int32 { values: va, .. }, FlatVector::Int32 { values: vb, .. })
        | (FlatVector::Date32 { values: va, .. }, FlatVector::Date32 { values: vb, .. }) => {
            va[row_a].cmp(&vb[row_b])
        }
        (FlatVector::Int64 { values: va, .. }, FlatVector::Int64 { values: vb, .. })
        | (
            FlatVector::TimestampMicros { values: va, .. },
            FlatVector::TimestampMicros { values: vb, .. },
        ) => va[row_a].cmp(&vb[row_b]),
        (
            FlatVector::Decimal128 {
                values: va,
                scale: sa,
                ..
            },
            FlatVector::Decimal128 {
                values: vb,
                scale: sb,
                ..
            },
        ) => {
            if sa == sb {
                va[row_a].cmp(&vb[row_b])
            } else {
                goose_ir::decimal::compare(va[row_a], *sa, vb[row_b], *sb)
            }
        }
        (FlatVector::Float32 { values: va, .. }, FlatVector::Float32 { values: vb, .. }) => {
            sql_cmp_f32(va[row_a], vb[row_b])
        }
        (FlatVector::Float64 { values: va, .. }, FlatVector::Float64 { values: vb, .. }) => {
            sql_cmp_f64(va[row_a], vb[row_b])
        }
        (FlatVector::Boolean { values: va, .. }, FlatVector::Boolean { values: vb, .. }) => {
            va.is_set(row_a).cmp(&vb.is_set(row_b))
        }
        (
            FlatVector::Utf8 {
                views: va,
                buffers: bufs_a,
                ..
            },
            FlatVector::Utf8 {
                views: vb,
                buffers: bufs_b,
                ..
            },
        ) => va[row_a].cmp_view(&vb[row_b], bufs_a, bufs_b),
        (
            FlatVector::Binary {
                views: va,
                buffers: bufs_a,
                ..
            },
            FlatVector::Binary {
                views: vb,
                buffers: bufs_b,
                ..
            },
        ) => va[row_a].0.cmp_view(&vb[row_b].0, bufs_a, bufs_b),
        (
            FlatVector::Variant {
                slices: sa,
                arena: aa,
                ..
            },
            FlatVector::Variant {
                slices: sb,
                arena: ab,
                ..
            },
        ) => sa[row_a]
            .as_variant(aa.as_slice())
            .cmp(&sb[row_b].as_variant(ab.as_slice())),
        _ => {
            let sa = a.get_scalar(row_a);
            let sb = b.get_scalar(row_b);
            return compare_scalars_with_sort(&sa, &sb, spec);
        }
    };
    if spec.asc {
        base
    } else {
        base.reverse()
    }
}

struct BatchRowBuilder {
    schema: Arc<Schema>,
    cols: Vec<ColumnBuilder>,
    len: usize,
}

impl BatchRowBuilder {
    fn allocated_bytes(&self) -> usize {
        self.cols.iter().map(ColumnBuilder::allocated_bytes).sum()
    }

    fn with_capacity(schema: Arc<Schema>, cap: usize) -> Self {
        let cols = schema
            .fields
            .iter()
            .map(|f| ColumnBuilder::with_capacity(&f.data_type, cap))
            .collect();
        Self {
            schema,
            cols,
            len: 0,
        }
    }

    #[inline]
    fn push_range(
        &mut self,
        flat_cols: &[FlatVector],
        start: usize,
        count: usize,
    ) -> exn::Result<(), ExecError> {
        for (builder, col) in self.cols.iter_mut().zip(flat_cols) {
            builder
                .append_rows(col, start..start + count)
                .map_err(ExecError::from_vector)?;
        }
        self.len += count;
        Ok(())
    }

    fn finish(self) -> exn::Result<RowVector, ExecError> {
        let vectors = self
            .cols
            .into_iter()
            .map(|c| Arc::new(c.finish()))
            .collect();
        RowVector::new_with_rows(self.schema, vectors, self.len).map_err(ExecError::from_vector)
    }
}

struct SortRunCursor {
    reader: Box<dyn SpillFileReader>,
    next_batch_idx: usize,
    flat_cols: Vec<FlatVector>,
    key_cols: Vec<FlatVector>,
    num_rows: usize,
    row_idx: usize,
    batch_bytes: usize,
}

impl SortRunCursor {
    fn open(
        reader: Box<dyn SpillFileReader>,
        sort_exprs: &[SortExpr],
    ) -> exn::Result<Option<Self>, ExecError> {
        let mut cursor = Self {
            reader,
            next_batch_idx: 0,
            flat_cols: Vec::new(),
            key_cols: Vec::new(),
            num_rows: 0,
            row_idx: 0,
            batch_bytes: 0,
        };
        if cursor.load_next_batch(sort_exprs)? {
            Ok(Some(cursor))
        } else {
            Ok(None)
        }
    }

    fn load_next_batch(&mut self, sort_exprs: &[SortExpr]) -> exn::Result<bool, ExecError> {
        while self.next_batch_idx < self.reader.num_batches() {
            let batch = self
                .reader
                .read_batch(self.next_batch_idx)
                .map_err(ExecError::from_io)?;
            self.next_batch_idx += 1;
            let compact = batch.compact();
            if compact.num_rows == 0 {
                continue;
            }
            self.key_cols = sort_exprs
                .iter()
                .map(|se| eval_expr(&se.expr, &compact).map(|v| v.to_flat()))
                .collect::<Result<Vec<_>, _>>()?;
            self.num_rows = compact.num_rows;
            self.flat_cols = compact.columns.iter().map(|c| c.to_flat()).collect();
            let mut seen = goose_ir::hash::TableSet::default();
            self.batch_bytes = 0;
            for col in self.flat_cols.iter().chain(&self.key_cols) {
                col.visit_allocations(&mut |id, bytes| {
                    if seen.insert(id) {
                        self.batch_bytes += bytes;
                    }
                });
            }
            self.row_idx = 0;
            return Ok(true);
        }
        self.flat_cols.clear();
        self.key_cols.clear();
        self.num_rows = 0;
        self.row_idx = 0;
        self.batch_bytes = 0;
        Ok(false)
    }
}

#[inline]
fn cmp_cursor_row(
    a: &SortRunCursor,
    row: usize,
    b: &SortRunCursor,
    sort_exprs: &[SortExpr],
) -> Ordering {
    for (i, se) in sort_exprs.iter().enumerate() {
        let ord = compare_flat_rows(&a.key_cols[i], row, &b.key_cols[i], b.row_idx, se);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

struct RunMinHeap {
    items: Vec<usize>,
}

impl RunMinHeap {
    fn with_capacity(cap: usize) -> Self {
        Self {
            items: Vec::with_capacity(cap),
        }
    }

    #[inline]
    fn cmp_slots(
        &self,
        a: usize,
        b: usize,
        cursors: &[Option<SortRunCursor>],
        sort_exprs: &[SortExpr],
    ) -> Ordering {
        let ra = self.items[a];
        let rb = self.items[b];
        cmp_cursor_row(
            cursors[ra].as_ref().unwrap(),
            cursors[ra].as_ref().unwrap().row_idx,
            cursors[rb].as_ref().unwrap(),
            sort_exprs,
        )
        .then_with(|| ra.cmp(&rb))
    }

    fn push(&mut self, run_idx: usize, cursors: &[Option<SortRunCursor>], sort_exprs: &[SortExpr]) {
        self.items.push(run_idx);
        let mut idx = self.items.len() - 1;
        while idx > 0 {
            let parent = (idx - 1) / 2;
            if self.cmp_slots(idx, parent, cursors, sort_exprs) == Ordering::Less {
                self.items.swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
    }

    /// Rows from the winning run that precede the next run's smallest key.
    fn winning_range(
        &self,
        cursors: &[Option<SortRunCursor>],
        exprs: &[SortExpr],
        cap: usize,
    ) -> usize {
        let winner = self.items[0];
        let cursor = cursors[winner].as_ref().unwrap();
        let cap = cap.min(cursor.num_rows - cursor.row_idx);
        if cap <= 1 || self.items.len() == 1 {
            return cap;
        }
        let second = if self.items.len() > 2 && self.cmp_slots(2, 1, cursors, exprs).is_lt() {
            self.items[2]
        } else {
            self.items[1]
        };
        let runner = cursors[second].as_ref().unwrap();
        let precedes = |delta| {
            cmp_cursor_row(cursor, cursor.row_idx + delta, runner, exprs)
                .then_with(|| winner.cmp(&second))
                .is_le()
        };
        if !precedes(1) {
            return 1;
        }
        if precedes(cap - 1) {
            return cap;
        }
        let (mut lo, mut hi) = (2, cap - 1);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if precedes(mid) {
                lo = mid + 1
            } else {
                hi = mid
            }
        }
        lo
    }

    /// Only the winning run advances. Its replacement key can only move down.
    fn repair_root(&mut self, cursors: &[Option<SortRunCursor>], sort_exprs: &[SortExpr]) {
        let mut idx = 0;
        loop {
            let left = idx * 2 + 1;
            if left >= self.items.len() {
                break;
            }
            let right = left + 1;
            let smaller = if right < self.items.len()
                && self.cmp_slots(right, left, cursors, sort_exprs) == Ordering::Less
            {
                right
            } else {
                left
            };
            if self.cmp_slots(smaller, idx, cursors, sort_exprs) != Ordering::Less {
                break;
            }
            self.items.swap(idx, smaller);
            idx = smaller;
        }
    }
}

fn merge_layout(
    schema: &Schema,
    batch_size: usize,
    pool: Option<&Arc<MemoryPool>>,
) -> (usize, usize) {
    let bytes = pool.map_or(usize::MAX, |p| p.available_bytes());
    let width = schema
        .fields
        .iter()
        .map(|f| {
            f.data_type.nominal_byte_width()
                + if f.data_type.is_variable_width() {
                    128
                } else {
                    1
                }
        })
        .sum::<usize>()
        .max(1);
    let rows = batch_size.clamp(1, 2048).min((bytes / 12 / width).max(1));
    let cursor_bytes = rows
        .saturating_mul(width)
        .saturating_add(schema.len().saturating_mul(128))
        .max(1);
    let max_fan = if bytes < 16 << 20 {
        32
    } else {
        MAX_SORT_MERGE_FAN_IN
    };
    let fan_in = (bytes / cursor_bytes / 2).clamp(2, max_fan);
    (rows, fan_in)
}

/// Per-driver streaming sort accumulator that spills sorted LZ4 `GooseFrame` runs whenever
/// `MemoryReservation` hits `MemoryLimitExceeded` and `spill_runtime` is configured.
pub struct LocalSortState {
    schema: Arc<Schema>,
    sort_exprs: Arc<Vec<SortExpr>>,
    spill_batch_size: usize,
    buffered: Vec<RowVector>,
    seen_allocs: goose_ir::hash::TableSet<usize>,
    spilled_runs: Vec<Box<dyn SpillFileReader>>,
    deferred: Option<Box<dyn SpillFileWriter>>,
    can_defer: bool,
    reservation: MemoryReservation,
    memory_pool: Option<Arc<MemoryPool>>,
    spill_runtime: Option<Arc<dyn SpillRuntime>>,
    /// The query's cancellation flag, checked between spilled slices of one input.
    cancelled: Option<Arc<AtomicBool>>,
    pub(crate) metrics: Arc<OperatorMetrics>,
}

impl LocalSortState {
    pub fn new(
        schema: Arc<Schema>,
        sort_exprs: Arc<Vec<SortExpr>>,
        batch_size: usize,
        memory_pool: Option<Arc<MemoryPool>>,
        spill_runtime: Option<Arc<dyn SpillRuntime>>,
        metrics: Arc<OperatorMetrics>,
    ) -> Self {
        let (spill_batch_size, _) = merge_layout(&schema, batch_size, memory_pool.as_ref());
        Self {
            schema,
            sort_exprs,
            spill_batch_size,
            buffered: Vec::new(),
            seen_allocs: goose_ir::hash::TableSet::default(),
            spilled_runs: Vec::new(),
            deferred: None,
            can_defer: true,
            reservation: MemoryReservation::new(memory_pool.clone(), "SortExec"),
            memory_pool,
            spill_runtime,
            cancelled: None,
            metrics,
        }
    }

    /// Stops spilling a large input between slices once `cancelled` is set.
    pub(crate) fn with_cancellation(mut self, cancelled: Option<Arc<AtomicBool>>) -> Self {
        self.cancelled = cancelled;
        self
    }

    fn flush_buffered_to_disk_with(
        &mut self,
        cancelled: Option<&AtomicBool>,
        parent_cancelled: Option<&AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        if self.buffered.is_empty() {
            return Ok(());
        }
        let batches = std::mem::take(&mut self.buffered);
        self.seen_allocs.clear();
        let sorted = sort_batches_parallel_with_reservation(
            &batches,
            self.schema.clone(),
            &self.sort_exprs,
            self.spill_batch_size,
            1,
            0..usize::MAX,
            &mut self.reservation,
        );
        match sorted {
            Ok(sorted) => {
                drop(batches);
                self.spill_ordered_batches(sorted.into_iter().map(Ok))?;
            }
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                // Keep the entire source charged: a late slice can retain an early
                // batch's backing slab even after its own rows have been written.
                let retained = estimate_batches_bytes(&batches);
                for batch in &batches {
                    if self.deferred.is_some() {
                        self.defer_input_with(batch, cancelled, parent_cancelled)?;
                    } else {
                        self.spill_batch_slices_with(batch, retained, cancelled, parent_cancelled)?;
                    }
                }
            }
            Err(err) => return Err(err),
        }
        self.reservation.clear();
        Ok(())
    }

    /// An upstream build table can leave too little space for even one sorted
    /// row. Append the unsorted suffix to one replayable file until that stage
    /// releases its reservations. The final merge only sees sorted runs.
    fn defer_input_with(
        &mut self,
        batch: &RowVector,
        cancelled: Option<&AtomicBool>,
        parent_cancelled: Option<&AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        if self.deferred.is_none() {
            self.deferred = Some(
                self.spill_runtime
                    .as_ref()
                    .expect("spill runtime")
                    .create_spill_file("sort_input")
                    .map_err(ExecError::from_io)?,
            );
            self.metrics.add_spill_files(1);
        }
        let writer = self.deferred.as_mut().expect("initialized deferred input");
        let max_bytes = self
            .memory_pool
            .as_ref()
            .map_or(usize::MAX, |p| p.limit_bytes() / 8);
        let mut start = 0;
        let mut chunk = self.spill_batch_size;
        while start < batch.num_rows {
            check_sort_cancelled(cancelled.or(self.cancelled.as_deref()), parent_cancelled)?;
            let len = chunk.min(batch.num_rows - start);
            let slice = batch.slice(start, len);
            if len > 1 && slice.decoded_bytes() > max_bytes {
                chunk = len.div_ceil(2);
                continue;
            }
            self.metrics
                .add_spilled_bytes(writer.write_batch(&slice).map_err(ExecError::from_io)?);
            start += len;
            chunk = len.saturating_mul(2).min(self.spill_batch_size);
        }
        Ok(())
    }

    /// Sort one bounded logical slice at a time. Permuting indices avoids
    /// concatenating retained slabs merely to split an oversized input.
    fn spill_batch_slices_with(
        &mut self,
        batch: &RowVector,
        retained_bytes: usize,
        cancelled: Option<&AtomicBool>,
        parent_cancelled: Option<&AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        let mut start = 0;
        let mut next = batch.num_rows;
        while start < batch.num_rows {
            check_sort_cancelled(cancelled.or(self.cancelled.as_deref()), parent_cancelled)?;
            let len = next.min(batch.num_rows - start);
            let slice = batch.slice(start, len);
            let decoded = slice.decoded_bytes();
            let scratch = decoded
                .saturating_mul(3)
                .saturating_add(sort_overhead_bytes(len, self.sort_exprs.len()))
                .saturating_add(self.schema.len().saturating_mul(128));
            match self
                .reservation
                .try_resize(retained_bytes.saturating_add(scratch))
            {
                Ok(()) => {}
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded && len > 1 => {
                    next = len.div_ceil(2);
                    continue;
                }
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded && self.can_defer => {
                    return self.defer_input_with(
                        &batch.slice(start, batch.num_rows - start),
                        cancelled,
                        parent_cancelled,
                    );
                }
                Err(err) => return Err(err),
            }
            let keys = self
                .sort_exprs
                .iter()
                .map(|key| eval_expr(&key.expr, &slice).map(|v| v.to_flat()))
                .collect::<exn::Result<Vec<_>, _>>()?;
            let key_bytes = super::additional_key_bytes(&slice, &keys);
            if key_bytes > 0 {
                match self.reservation.try_grow(key_bytes) {
                    Ok(()) => {}
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded && len > 1 => {
                        next = len.div_ceil(2);
                        continue;
                    }
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded && self.can_defer => {
                        return self.defer_input_with(
                            &batch.slice(start, batch.num_rows - start),
                            cancelled,
                            parent_cancelled,
                        );
                    }
                    Err(err) => return Err(err),
                }
            }
            let n = u32::try_from(len)
                .map_err(|_| ExecError::internal("Sort input exceeds vector row limit"))?;
            let mut order: Vec<_> = (0..n).collect();
            let compare = comparator(&keys, &self.sort_exprs);
            order.sort_unstable_by(|a, b| compare(*a as usize, *b as usize).then_with(|| a.cmp(b)));
            drop(compare);
            drop(keys);
            let sorted = order
                .chunks(self.spill_batch_size)
                .map(|rows| slice.take(rows));
            self.spill_ordered_batches(sorted.map(Ok))?;
            start += len;
            next = len.saturating_mul(2);
        }
        Ok(())
    }

    pub fn ingest(&mut self, batch: RowVector) -> exn::Result<(), ExecError> {
        let rows = batch.active_rows();
        if rows > 0 {
            self.metrics.add_rows_in(rows as u64);
            self.metrics.add_batches_in(1);
        }
        self.ingest_unmetered(batch)
    }

    pub(super) fn spill_batch_size(&self) -> usize {
        self.spill_batch_size
    }

    pub(super) fn spill_ordered_batches(
        &mut self,
        batches: impl IntoIterator<Item = exn::Result<RowVector, ExecError>>,
    ) -> exn::Result<(), ExecError> {
        let mut batches = batches
            .into_iter()
            .filter(|batch| !batch.as_ref().is_ok_and(|batch| batch.active_rows() == 0))
            .peekable();
        if batches.peek().is_none() {
            return Ok(());
        }
        let runtime = self
            .spill_runtime
            .as_ref()
            .ok_or_else(|| ExecError::internal("Spilling ordered rows requires SpillRuntime"))?;
        let mut writer = runtime
            .create_spill_file("sort_run")
            .map_err(ExecError::from_io)?;
        for batch in batches {
            self.metrics
                .add_spilled_bytes(writer.write_batch(&batch?).map_err(ExecError::from_io)?);
        }
        self.spilled_runs
            .push(writer.finish().map_err(ExecError::from_io)?);
        self.metrics.add_spill_files(1);
        Ok(())
    }

    pub(super) fn ingest_unmetered(&mut self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.ingest_unmetered_with(batch, None, None)
    }

    fn ingest_unmetered_with(
        &mut self,
        batch: RowVector,
        cancelled: Option<&AtomicBool>,
        parent_cancelled: Option<&AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        let compact = batch.compact();
        if compact.num_rows == 0 {
            return Ok(());
        }

        if self.deferred.is_some() {
            return self.defer_input_with(&compact, cancelled, parent_cancelled);
        }

        // Deduplicate shared backing allocations (e.g. sliced batches) across buffered inputs.
        let mut new_alloc_ids = Vec::new();
        let mut unique_bytes = std::mem::size_of::<RowVector>().saturating_add(
            compact
                .columns
                .capacity()
                .saturating_mul(std::mem::size_of::<Arc<Vector>>()),
        );
        compact.visit_allocations(|id, bytes| {
            if !self.seen_allocs.contains(&id) && !new_alloc_ids.contains(&id) {
                new_alloc_ids.push(id);
                unique_bytes = unique_bytes.saturating_add(bytes);
            }
        });
        let overhead = sort_overhead_bytes(compact.num_rows, self.sort_exprs.len());
        // A buffered external run must be able to flush under concurrent pressure.
        // Input, concatenation and gather can coexist while sorting the run.
        let overhead = if self.spill_runtime.is_some() {
            let copied = compact.decoded_bytes().max(
                compact
                    .num_rows
                    .saturating_mul(self.schema.nominal_row_bytes()),
            );
            overhead.saturating_add(copied.saturating_mul(2))
        } else {
            overhead
        };
        let add_bytes = unique_bytes.saturating_add(overhead);

        match self.reservation.try_grow(add_bytes) {
            Ok(()) => {
                self.seen_allocs.extend(new_alloc_ids);
                self.buffered.push(compact);
                Ok(())
            }
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                if self.spill_runtime.is_none() {
                    return Err(err);
                }
                if !self.buffered.is_empty() {
                    self.flush_buffered_to_disk_with(cancelled, parent_cancelled)?;
                    if self.deferred.is_some() {
                        return self.defer_input_with(&compact, cancelled, parent_cancelled);
                    }
                }
                let fresh_bytes = compact.approx_memory_bytes().saturating_add(overhead);
                match self.reservation.try_grow(fresh_bytes) {
                    Ok(()) => {
                        compact.visit_allocations(|id, _| {
                            self.seen_allocs.insert(id);
                        });
                        self.buffered.push(compact);
                        Ok(())
                    }
                    Err(e2) if e2.code == ErrorCode::MemoryLimitExceeded => {
                        // Upstream may supply one indivisible slab larger than the limit.
                        // Account for the resident input and leave room to sort its slices.
                        let retained = self.memory_pool.as_ref().map_or(0, |pool| {
                            let headroom = pool.available_bytes();
                            compact
                                .approx_memory_bytes()
                                .min(headroom.saturating_sub(headroom / 4))
                        });
                        self.spill_batch_slices_with(
                            &compact,
                            retained,
                            cancelled,
                            parent_cancelled,
                        )?;
                        self.reservation.clear();
                        Ok(())
                    }
                    Err(other) => Err(other),
                }
            }
            Err(other) => Err(other),
        }
    }
}

/// Configuration for finalizing streamed [`LocalSortState`]s (in-memory parallel sort or external
/// k-way merge sort).
pub struct FinishSortParams<'a> {
    pub schema: Arc<Schema>,
    pub sort_exprs: &'a [SortExpr],
    pub batch_size: usize,
    pub drivers: usize,
    pub fetch: Option<usize>,
    /// Count of globally sorted rows to skip before materializing output. Fetch includes this
    /// prefix.
    pub skip: usize,
    pub memory_pool: Option<Arc<MemoryPool>>,
    pub spill_runtime: Option<Arc<dyn SpillRuntime>>,
    pub cancelled: Option<&'a AtomicBool>,
    pub parent_cancelled: Option<&'a AtomicBool>,
    pub metrics: &'a Arc<OperatorMetrics>,
}

fn check_sort_cancelled(
    cancelled: Option<&AtomicBool>,
    parent_cancelled: Option<&AtomicBool>,
) -> exn::Result<(), ExecError> {
    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
        || parent_cancelled.is_some_and(|f| f.load(std::sync::atomic::Ordering::Acquire))
        || cancelled.is_some_and(|f| f.load(std::sync::atomic::Ordering::Acquire))
    {
        exn::bail!(ExecError::cancelled("Sort cancelled"));
    }
    Ok(())
}

struct MergeGroupSpec<'a> {
    pool: Option<Arc<MemoryPool>>,
    schema: Arc<Schema>,
    sort_exprs: &'a [SortExpr],
    out_batch_size: usize,
    fetch: Option<usize>,
    skip: usize,
    cancelled: Option<&'a AtomicBool>,
    parent_cancelled: Option<&'a AtomicBool>,
}

/// Suspends the final merge between output batches while retaining only the current
/// input frames, heap and their reservation. A reader advances only on demand.
struct MergeCursor {
    cursors: Vec<Option<SortRunCursor>>,
    heap: RunMinHeap,
    charge: MemoryReservation,
    live: usize,
    schema: Arc<Schema>,
    keys: Vec<SortExpr>,
    batch_size: usize,
    skip: usize,
    fetch: usize,
    visited: usize,
    reload: Option<usize>,
    variable_width: bool,
    #[cfg(test)]
    copied_ranges: usize,
}

impl MergeCursor {
    fn open(
        runs: Vec<Box<dyn SpillFileReader>>,
        spec: &MergeGroupSpec<'_>,
    ) -> exn::Result<Self, ExecError> {
        let mut charge = MemoryReservation::new(spec.pool.clone(), "SortMerge");
        let mut live = 0usize;
        let mut cursors = Vec::with_capacity(runs.len());
        for reader in runs {
            check_sort_cancelled(spec.cancelled, spec.parent_cancelled)?;
            if let Some(cursor) = SortRunCursor::open(reader, spec.sort_exprs)? {
                live = live.saturating_add(cursor.batch_bytes);
                charge.try_resize(live)?;
                cursors.push(Some(cursor));
            }
        }
        let mut heap = RunMinHeap::with_capacity(cursors.len());
        for i in 0..cursors.len() {
            heap.push(i, &cursors, spec.sort_exprs);
        }
        Ok(Self {
            cursors,
            heap,
            charge,
            live,
            schema: spec.schema.clone(),
            keys: spec.sort_exprs.to_vec(),
            batch_size: spec.out_batch_size.max(1),
            skip: spec.skip,
            fetch: spec.fetch.unwrap_or(usize::MAX),
            visited: 0,
            reload: None,
            #[cfg(test)]
            copied_ranges: 0,
            variable_width: spec
                .schema
                .fields
                .iter()
                .any(|f| f.data_type.is_variable_width()),
        })
    }

    fn next(
        &mut self,
        check: crate::spill_buffer::CheckCancelled<'_>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        check()?;
        if self.heap.items.is_empty() || self.visited >= self.fetch {
            return Ok(None);
        }
        let mut builder = BatchRowBuilder::with_capacity(self.schema.clone(), self.batch_size);
        self.charge
            .try_resize(self.live.saturating_add(builder.allocated_bytes()))?;
        loop {
            if let Some(idx) = self.reload.take() {
                check()?;
                let cursor = self.cursors[idx].as_mut().expect("pending reader");
                if cursor.load_next_batch(&self.keys)? {
                    self.live = self.live.saturating_add(cursor.batch_bytes);
                    self.charge
                        .try_resize(self.live.saturating_add(builder.allocated_bytes()))?;
                } else {
                    self.cursors[idx] = None;
                    self.heap.items.swap_remove(0);
                }
                self.heap.repair_root(&self.cursors, &self.keys);
            }
            let Some(&idx) = self.heap.items.first() else {
                break;
            };
            if self.visited >= self.fetch {
                break;
            }
            let skip = self.skip.saturating_sub(self.visited);
            let capacity = if skip > 0 {
                skip
            } else {
                self.batch_size - builder.len
            };
            let cap = capacity.min(self.fetch - self.visited);
            let count = self.heap.winning_range(&self.cursors, &self.keys, cap);
            let cursor = self.cursors[idx].as_mut().unwrap();
            let direct = skip == 0 && builder.len == 0 && count == cursor.num_rows;
            let batch = if direct {
                let cols = cursor
                    .flat_cols
                    .iter()
                    .take(self.schema.len())
                    .cloned()
                    .map(|c| Arc::new(Vector::Flat(c)))
                    .collect();
                Some(
                    RowVector::new_with_rows(self.schema.clone(), cols, count)
                        .map_err(ExecError::from_vector)?,
                )
            } else {
                if skip == 0 {
                    #[cfg(test)]
                    {
                        self.copied_ranges += 1;
                    }
                    builder.push_range(&cursor.flat_cols, cursor.row_idx, count)?;
                }
                None
            };
            self.visited += count;
            cursor.row_idx += count;
            let exhausted = cursor.row_idx == cursor.num_rows || self.visited == self.fetch;
            if exhausted {
                check()?;
                self.live -= cursor.batch_bytes;
                if self.visited < self.fetch && cursor.next_batch_idx < cursor.reader.num_batches()
                {
                    cursor.flat_cols.clear();
                    cursor.key_cols.clear();
                    self.reload = Some(idx);
                } else {
                    self.cursors[idx] = None;
                    self.heap.items.swap_remove(0);
                }
            }
            if self.reload.is_none() {
                self.heap.repair_root(&self.cursors, &self.keys);
            }
            if self.variable_width || exhausted {
                self.charge
                    .try_resize(self.live.saturating_add(builder.allocated_bytes()))?;
            }
            if let Some(batch) = batch {
                self.charge.try_resize(self.live)?;
                return Ok(Some(batch));
            }
            if builder.len == self.batch_size || self.visited == self.fetch {
                break;
            }
        }
        self.charge.try_resize(self.live)?;
        if builder.len > 0 {
            Ok(Some(builder.finish()?))
        } else {
            Ok(None)
        }
    }
}

fn merge_run_group_into_sink(
    runs: Vec<Box<dyn SpillFileReader>>,
    spec: &MergeGroupSpec<'_>,
    mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<usize, ExecError> {
    let mut cursor = MergeCursor::open(runs, spec)?;
    let mut rows = 0;
    while let Some(batch) =
        cursor.next(&|| check_sort_cancelled(spec.cancelled, spec.parent_cancelled))?
    {
        rows += batch.num_rows;
        emit(batch)?;
    }
    Ok(rows)
}

/// Finalizes all per-driver [`LocalSortState`]s, using fast in-memory parallel sort when no spills
/// occurred and streaming k-way merge when runs were spilled to disk.
pub(crate) fn finish_sort_states(
    states: Vec<LocalSortState>,
    params: FinishSortParams<'_>,
) -> exn::Result<BatchStream, ExecError> {
    finish_sort_states_with_spill_output(states, params, false)
}

pub(crate) fn finish_sort_states_with_spill_output(
    states: Vec<LocalSortState>,
    params: FinishSortParams<'_>,
    spill_output: bool,
) -> exn::Result<BatchStream, ExecError> {
    finish_sort_states_for_output(
        states,
        params,
        if spill_output {
            SortOutput::Spill
        } else {
            SortOutput::Buffer
        },
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SortOutput {
    Buffer,
    Spill,
    Pull,
}

pub(crate) fn finish_sort_states_for_output(
    states: Vec<LocalSortState>,
    params: FinishSortParams<'_>,
    output: SortOutput,
) -> exn::Result<BatchStream, ExecError> {
    let t0 = Instant::now();
    let any_spilled = states
        .iter()
        .any(|s| !s.spilled_runs.is_empty() || s.deferred.is_some());
    let states = if !any_spilled {
        let mut all_batches = Vec::new();
        let mut probe_res = MemoryReservation::new(params.memory_pool.clone(), "SortExec");
        for mut state in states {
            all_batches.append(&mut state.buffered);
            let bytes = state.reservation.bytes();
            probe_res.take_charge(&mut state.reservation, bytes)?;
        }
        if all_batches.is_empty() {
            params.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(BatchStream::default());
        }
        // The input is still owned and charged if unified sorting needs to fall back.
        match sort_batches_parallel_with_reservation(
            &all_batches,
            Arc::clone(&params.schema),
            params.sort_exprs,
            params.batch_size,
            params.drivers,
            params.skip..params.fetch.unwrap_or(usize::MAX),
            &mut probe_res,
        ) {
            Ok(sorted) => {
                drop(all_batches);
                probe_res.shrink(
                    probe_res
                        .bytes()
                        .saturating_sub(estimate_batches_bytes(&sorted)),
                );
                let mut out = SpillableBatchBuffer::new(
                    params.memory_pool,
                    params.spill_runtime,
                    Arc::clone(params.metrics),
                    "SortOutput",
                )
                .spill_output(output == SortOutput::Spill);
                for batch in sorted {
                    if crate::flow::is_active() {
                        params
                            .metrics
                            .add_output_bytes(batch.decoded_bytes() as u64);
                    }
                    out.push_with_charge(batch, Some(&mut probe_res))?;
                }
                let stream = out.finish()?;
                params.metrics.add_rows_out(stream.num_rows() as u64);
                params.metrics.add_batches_out(stream.num_batches() as u64);
                params.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
                return Ok(stream);
            }
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                if params.spill_runtime.is_none() {
                    return Err(err);
                }
                let mut state = LocalSortState::new(
                    params.schema.clone(),
                    Arc::new(params.sort_exprs.to_vec()),
                    params.batch_size,
                    params.memory_pool.clone(),
                    params.spill_runtime.clone(),
                    params.metrics.clone(),
                );
                state.buffered = all_batches;
                state.reservation = probe_res;
                vec![state]
            }
            Err(other) => return Err(other),
        }
    } else {
        states
    };

    let mut inputs = Vec::with_capacity(states.len());
    for mut state in states {
        state.flush_buffered_to_disk_with(params.cancelled, params.parent_cancelled)?;
        let deferred = state
            .deferred
            .take()
            .map(|w| w.finish().map_err(ExecError::from_io))
            .transpose()?;
        inputs.push((state.spilled_runs, deferred));
    }
    let mut runs = Vec::new();
    for (sorted, deferred) in inputs {
        runs.extend(sorted);
        if let Some(reader) = deferred {
            let mut replay = LocalSortState::new(
                params.schema.clone(),
                Arc::new(params.sort_exprs.to_vec()),
                params.batch_size,
                params.memory_pool.clone(),
                params.spill_runtime.clone(),
                params.metrics.clone(),
            );
            // The producer is gone. An unrepresentable row must report its limit.
            replay.can_defer = false;
            for i in 0..reader.num_batches() {
                check_sort_cancelled(params.cancelled, params.parent_cancelled)?;
                replay.ingest_unmetered_with(
                    reader.read_batch(i).map_err(ExecError::from_io)?,
                    params.cancelled,
                    params.parent_cancelled,
                )?;
            }
            replay.flush_buffered_to_disk_with(params.cancelled, params.parent_cancelled)?;
            runs.extend(replay.spilled_runs);
        }
    }
    finish_kway_merge(runs, params, t0, output)
}

struct RankedReader {
    reader: Box<dyn SpillFileReader>,
    rank: usize,
    schema: Arc<Schema>,
}

impl SpillFileReader for RankedReader {
    fn num_batches(&self) -> usize {
        self.reader.num_batches()
    }

    fn batch_rows(&self, idx: usize) -> Option<usize> {
        self.reader.batch_rows(idx)
    }

    fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
        Some(
            self.reader
                .decoded_batch_bytes(idx)?
                .saturating_add(self.batch_rows(idx)?.saturating_mul(8)),
        )
    }

    fn read_batch(&self, idx: usize) -> exn::Result<RowVector, goose_vector::IoError> {
        let mut batch = self.reader.read_batch(idx)?;
        batch.schema = self.schema.clone();
        batch.columns.push(Arc::new(Vector::new_constant(
            ScalarValue::UInt64(self.rank as u64),
            batch.num_rows,
        )));
        Ok(batch)
    }
}

fn merge_passes(
    runs: Vec<Box<dyn SpillFileReader>>,
    fan: usize,
    drivers: usize,
    spec: &MergeGroupSpec<'_>,
    rt: &dyn SpillRuntime,
    metrics: &OperatorMetrics,
) -> exn::Result<Vec<Box<dyn SpillFileReader>>, ExecError> {
    let weight = |r: &dyn SpillFileReader| {
        (0..r.num_batches())
            .try_fold(0usize, |n, i| {
                Some(n.saturating_add(r.decoded_batch_bytes(i)?))
            })
            .unwrap_or(
                r.num_batches()
                    .saturating_mul(spec.out_batch_size)
                    .saturating_mul(spec.schema.nominal_row_bytes()),
            )
    };
    let mut pending = runs
        .into_iter()
        .map(|r| (weight(r.as_ref()), r))
        .collect::<Vec<_>>();
    while pending.len() > fan {
        pending.sort_unstable_by_key(|(weight, _)| std::cmp::Reverse(*weight));
        let mut groups = Vec::new();
        let mut lightest_output = usize::MAX;
        while pending.len() + groups.len() > fan {
            let count = (pending.len() + groups.len() - fan + 1).min(fan);
            if count > pending.len() || pending[pending.len() - count].0 > lightest_output {
                break;
            }
            let entries = pending.split_off(pending.len() - count);
            lightest_output = lightest_output.min(
                entries
                    .iter()
                    .fold(0usize, |sum, (n, _)| sum.saturating_add(*n)),
            );
            let group = entries.into_iter().map(|(_, r)| r).collect::<Vec<_>>();
            groups.push(group);
        }
        let largest = groups
            .iter()
            .map(|group| {
                group
                    .iter()
                    .try_fold(0usize, |sum, r| {
                        Some(sum.saturating_add(spill_decode_scratch(r.as_ref())?))
                    })
                    .unwrap_or(usize::MAX)
            })
            .max()
            .unwrap_or(1);
        let available = spec
            .pool
            .as_ref()
            .map_or(usize::MAX, |p| p.available_bytes());
        let widest_group = groups.iter().map(Vec::len).max().expect("pending merge");
        let workers = (available / largest.saturating_mul(2).max(1))
            .min(MERGE_READ_FD_BUDGET / widest_group)
            .clamp(1, drivers.max(1));
        let merge = |group| -> exn::Result<_, ExecError> {
            let mut writer = rt
                .create_spill_file("sort_merge")
                .map_err(ExecError::from_io)?;
            merge_run_group_into_sink(group, spec, |batch| {
                metrics.add_spilled_bytes(writer.write_batch(&batch).map_err(ExecError::from_io)?);
                Ok(())
            })?;
            let run = writer.finish().map_err(ExecError::from_io)?;
            metrics.add_spill_files(1);
            Ok((weight(run.as_ref()), run))
        };
        if workers == 1 || groups.len() == 1 {
            for group in groups {
                pending.push(merge(group)?);
            }
        } else {
            let groups: Vec<Vec<_>> = groups
                .into_iter()
                .map(|group| group.into_iter().map(ranges::RangeReader::full).collect())
                .collect();
            let attempt = |i: usize| {
                merge(
                    groups[i]
                        .iter()
                        .cloned()
                        .map(|r| Box::new(r) as Box<dyn SpillFileReader>)
                        .collect(),
                )
            };
            let results = MorselThreadPool::global().map(groups.len(), workers, attempt);
            for (i, result) in results.into_iter().enumerate() {
                pending.push(match result {
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => attempt(i)?,
                    other => other?,
                });
            }
        }
    }
    Ok(pending.into_iter().map(|(_, r)| r).collect())
}

fn finish_kway_merge(
    mut runs: Vec<Box<dyn SpillFileReader>>,
    params: FinishSortParams<'_>,
    t0: Instant,
    output: SortOutput,
) -> exn::Result<BatchStream, ExecError> {
    let FinishSortParams {
        schema,
        sort_exprs,
        batch_size,
        fetch,
        skip,
        memory_pool,
        spill_runtime,
        cancelled,
        parent_cancelled,
        metrics,
        ..
    } = params;
    let discarded = ranges::prune_run_prefixes(&mut runs, skip);
    let skip = skip.saturating_sub(discarded);
    let fetch = fetch.map(|n| n.saturating_sub(discarded));
    let (mut spill_bs, mut fan_in) = merge_layout(&schema, batch_size, memory_pool.as_ref());
    let mut merge_keys = sort_exprs.to_vec();
    if runs.len() > fan_in {
        let rt = spill_runtime.as_deref().ok_or_else(|| {
            ExecError::internal("Multi-pass external sort merge requires SpillRuntime")
        })?;
        // Size-based grouping can mix nonadjacent runs. Carry their original rank
        // as the last sort key until the final merge projects the public schema.
        let mut intermediate = schema.as_ref().clone();
        let mut name = "__sort_run".to_owned();
        while intermediate.index_of(&name).is_some() {
            name.push('_');
        }
        intermediate
            .fields
            .push(goose_ir::Field::new(&name, DataType::UInt64, false));
        merge_keys.push(SortExpr::new(goose_ir::col(&name), true, false));
        // The ordinal occupies cursor and builder space throughout every pass.
        (spill_bs, fan_in) = merge_layout(&intermediate, batch_size, memory_pool.as_ref());
        let intermediate = Arc::new(intermediate);
        runs = runs
            .into_iter()
            .enumerate()
            .map(|(rank, reader)| {
                Box::new(RankedReader {
                    reader,
                    rank,
                    schema: intermediate.clone(),
                }) as Box<dyn SpillFileReader>
            })
            .collect();
        let spec = MergeGroupSpec {
            pool: memory_pool.clone(),
            schema: intermediate,
            sort_exprs: &merge_keys,
            out_batch_size: spill_bs,
            fetch,
            skip: 0,
            cancelled,
            parent_cancelled,
        };
        runs = merge_passes(runs, fan_in, params.drivers, &spec, rt, metrics)?;
    }

    let final_spec = MergeGroupSpec {
        pool: memory_pool.clone(),
        schema,
        sort_exprs: &merge_keys,
        out_batch_size: spill_bs,
        fetch,
        skip,
        cancelled,
        parent_cancelled,
    };
    if output == SortOutput::Pull {
        let mut cursor = MergeCursor::open(runs, &final_spec)?;
        let metrics = metrics.clone();
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        return Ok(BatchStream::from_pull(Box::new(move |check| {
            let start = Instant::now();
            let batch = cursor.next(check)?;
            if let Some(b) = &batch {
                if crate::flow::is_active() {
                    metrics.add_output_bytes(b.decoded_bytes() as u64);
                }
                metrics.add_rows_out(b.num_rows as u64);
                metrics.add_batches_out(1);
            }
            metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
            Ok(batch)
        })));
    }
    let spill_output = output == SortOutput::Spill;
    if let Some(stream) = ranges::try_merge(
        &mut runs,
        &final_spec,
        params.drivers,
        spill_runtime.clone(),
        metrics,
        spill_output,
    )? {
        metrics.add_rows_out(stream.num_rows() as u64);
        metrics.add_batches_out(stream.num_batches() as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        return Ok(stream);
    }
    let mut out = SpillableBatchBuffer::new(
        memory_pool.clone(),
        spill_runtime,
        Arc::clone(metrics),
        "SortMergeOutput",
    )
    .spill_output(spill_output);
    let out_rows = merge_run_group_into_sink(runs, &final_spec, |batch| {
        if crate::flow::is_active() {
            metrics.add_output_bytes(batch.decoded_bytes() as u64);
        }
        out.push(batch)
    })?;
    let stream = out.finish()?;
    metrics.add_rows_out(out_rows as u64);
    metrics.add_batches_out(stream.num_batches() as u64);
    metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok(stream)
}

#[cfg(test)]
mod merge_budget_tests {
    use super::*;

    #[test]
    fn copies_utf8_winning_ranges_within_output_batch() {
        let pool = MemoryPool::new(64 << 10);
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "s",
            DataType::Utf8,
            false,
        )]));
        let runtime = goose_io::DiskSpillRuntime::new(std::env::temp_dir());
        let values: Vec<_> = (0..64)
            .map(|i| ScalarValue::Utf8(format!("long string key {i:03}")))
            .collect();
        let mut runs = Vec::new();
        for start in [0, 8] {
            let mut writer = runtime.create_spill_file("utf8").unwrap();
            let input: Vec<_> = values
                .chunks(16)
                .flat_map(|v| v[start..start + 8].iter().cloned())
                .collect();
            let col = Vector::from_scalars(&DataType::Utf8, &input).unwrap();
            writer
                .write_batch(&RowVector::new(schema.clone(), vec![Arc::new(col)]).unwrap())
                .unwrap();
            runs.push(writer.finish().unwrap());
        }
        let spec = MergeGroupSpec {
            pool: Some(pool.clone()),
            schema,
            sort_exprs: &[SortExpr::new(goose_ir::col("s"), true, false)],
            out_batch_size: 16,
            skip: 0,
            fetch: None,
            cancelled: None,
            parent_cancelled: None,
        };
        let mut cursor = MergeCursor::open(runs, &spec).unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = cursor.next(&|| Ok(())).unwrap() {
            actual.extend((0..batch.num_rows).map(|i| batch.column(0).get_scalar(i)));
        }
        assert_eq!(actual, values);
        assert_eq!(cursor.copied_ranges, 8);
        drop(cursor);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn thirty_three_runs_rewrite_only_the_two_smallest() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;
        struct CountReads(Box<dyn SpillFileReader>, Arc<AtomicUsize>);
        impl SpillFileReader for CountReads {
            fn num_batches(&self) -> usize {
                self.0.num_batches()
            }
            fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
                self.0.decoded_batch_bytes(idx)
            }
            fn batch_rows(&self, idx: usize) -> Option<usize> {
                self.0.batch_rows(idx)
            }
            fn read_batch(&self, idx: usize) -> exn::Result<RowVector, goose_vector::IoError> {
                self.1.fetch_add(1, Relaxed);
                self.0.read_batch(idx)
            }
        }
        let reads = Arc::new(AtomicUsize::new(0));
        let mut expected = Vec::new();
        let pool = MemoryPool::new(1 << 20);
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "k",
            DataType::UInt64,
            false,
        )]));
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let mut runs = Vec::new();
        for i in 0..33 {
            let mut writer = runtime.create_spill_file("smallest").unwrap();
            let batch = RowVector::new(
                schema.clone(),
                vec![Arc::new(Vector::new_constant(ScalarValue::UInt64(i), 1))],
            )
            .unwrap();
            for _ in 0..if i == 3 || i == 27 { 1 } else { 8 } {
                writer.write_batch(&batch).unwrap();
                expected.push(ScalarValue::UInt64(i));
            }
            runs.push(
                Box::new(CountReads(writer.finish().unwrap(), reads.clone()))
                    as Box<dyn SpillFileReader>,
            );
        }
        let stream = finish_kway_merge(
            runs,
            FinishSortParams {
                memory_pool: Some(pool.clone()),
                schema,
                sort_exprs: &[SortExpr::new(goose_ir::lit(0i64), true, false)],
                batch_size: 32,
                drivers: 4,
                fetch: None,
                skip: 0,
                cancelled: None,
                parent_cancelled: None,
                spill_runtime: Some(runtime.clone()),
                metrics: &OperatorMetrics::new_arc(),
            },
            Instant::now(),
            SortOutput::Pull,
        )
        .unwrap();
        // Only the two single-frame runs were rewritten. The other 31
        // original readers have fetched just their first frame for the heap.
        assert_eq!(runtime.files_created(), 34);
        assert_eq!(reads.load(Relaxed), 33);
        let mut actual = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            actual.extend((0..batch.num_rows).map(|i| batch.column(0).get_scalar(i)));
        }
        assert_eq!(actual, expected);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn finite_pool_reduces_cursor_rows_and_fan_in() {
        let schema = Schema::new(vec![goose_ir::Field::new("text", DataType::Utf8, false)]);
        let tight = MemoryPool::new(48 * 1024);
        let (rows, fan) = merge_layout(&schema, 2048, Some(&tight));
        assert!((1..2048).contains(&rows));
        assert!((2..32).contains(&fan));
        assert_eq!(
            merge_layout(&schema, 2048, None),
            (2048, MAX_SORT_MERGE_FAN_IN)
        );
    }

    #[test]
    fn sort_defers_input_until_the_producer_releases_its_budget() {
        let pool = MemoryPool::new(48 * 1024);
        let mut producer = MemoryReservation::new(Some(pool.clone()), "Upstream");
        producer.try_grow(pool.limit_bytes() - 100).unwrap();
        let metrics = OperatorMetrics::new_arc();
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "k",
            DataType::Int64,
            false,
        )]));
        let keys = Arc::new(vec![SortExpr::new(goose_ir::col("k"), true, false)]);
        let mut state = LocalSortState::new(
            schema.clone(),
            keys.clone(),
            64,
            Some(pool.clone()),
            Some(runtime.clone()),
            metrics.clone(),
        );
        state
            .spill_ordered_batches([Ok(RowVector::empty(schema.clone()))])
            .unwrap();
        assert_eq!(runtime.files_created(), 0);
        for n in (0..32).rev() {
            let column =
                Vector::from_scalars(&DataType::Int64, &[goose_ir::ScalarValue::Int64(n)]).unwrap();
            state
                .ingest(RowVector::new(schema.clone(), vec![Arc::new(column)]).unwrap())
                .unwrap();
        }
        assert_eq!(runtime.files_created(), 1);
        assert!(state.deferred.is_some());
        assert_eq!(pool.reserved_bytes(), producer.bytes());
        drop(producer);
        let rows = finish_sort_states(
            vec![state],
            FinishSortParams {
                schema,
                sort_exprs: &keys,
                batch_size: 64,
                drivers: 2,
                fetch: None,
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: Some(runtime),
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap()
        .into_batches()
        .unwrap();
        let actual: Vec<_> = rows
            .iter()
            .flat_map(|batch| (0..batch.num_rows).map(|i| batch.get_row(i)))
            .collect();
        let expected = (0..32)
            .map(|n| vec![goose_ir::ScalarValue::Int64(n)])
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn oversized_sort_input_rechunks_and_charges_run_workspace() {
        let pool = MemoryPool::new(96 * 1024);
        let mut peer = MemoryReservation::new(Some(pool.clone()), "ConcurrentOperator");
        peer.try_grow(32 * 1024).unwrap();
        let metrics = OperatorMetrics::new_arc();
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "k",
            DataType::Int64,
            false,
        )]));
        let keys = Arc::new(vec![SortExpr::new(goose_ir::col("k"), true, false)]);
        let values = (0..16_384)
            .rev()
            .map(goose_ir::ScalarValue::Int64)
            .collect::<Vec<_>>();
        let input = RowVector::new(
            schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &values).unwrap(),
            )],
        )
        .unwrap();
        assert!(input.approx_memory_bytes() > pool.limit_bytes());
        let mut local = LocalSortState::new(
            schema.clone(),
            keys.clone(),
            256,
            Some(pool.clone()),
            Some(runtime.clone()),
            metrics.clone(),
        );
        local.ingest(input).unwrap();
        assert!(local.spilled_runs.len() > 1);
        assert!(pool.peak_bytes() > peer.bytes());
        assert_eq!(pool.reserved_bytes(), peer.bytes());
        let stream = finish_sort_states(
            vec![local],
            FinishSortParams {
                schema,
                sort_exprs: &keys,
                batch_size: 256,
                drivers: 2,
                fetch: None,
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: Some(runtime),
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap();
        let mut expected = 0;
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in 0..batch.num_rows {
                assert_eq!(
                    batch.get_row(row),
                    vec![goose_ir::ScalarValue::Int64(expected)]
                );
                expected += 1;
            }
        }
        assert_eq!(expected, 16_384);
        assert_eq!(pool.reserved_bytes(), peer.bytes());
    }

    #[test]
    fn final_merge_reads_only_requested_batches_and_releases_on_drop() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        struct Run(Arc<Schema>, Arc<AtomicUsize>, i64);
        impl SpillFileReader for Run {
            fn num_batches(&self) -> usize {
                20
            }
            fn read_batch(&self, idx: usize) -> exn::Result<RowVector, goose_vector::IoError> {
                self.1.fetch_add(1, Relaxed);
                let key = goose_ir::ScalarValue::Int64(self.2 + 2 * idx as i64);
                Ok(
                    RowVector::new(self.0.clone(), vec![Arc::new(Vector::new_constant(key, 1))])
                        .unwrap(),
                )
            }
        }
        let pool = MemoryPool::new(64 * 1024);
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "k",
            DataType::Int64,
            false,
        )]));
        let reads = Arc::new(AtomicUsize::new(0));
        let runs = (0..2)
            .map(|i| Box::new(Run(schema.clone(), reads.clone(), i)) as Box<dyn SpillFileReader>)
            .collect();
        let metrics = OperatorMetrics::new_arc();
        let stream = finish_kway_merge(
            runs,
            FinishSortParams {
                schema,
                sort_exprs: &[SortExpr::new(goose_ir::col("k"), true, false)],
                batch_size: 1,
                drivers: 4,
                fetch: None,
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: None,
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
            Instant::now(),
            SortOutput::Pull,
        )
        .unwrap();
        assert_eq!(reads.load(Relaxed), 2);
        for i in 0..3 {
            let batch = stream.next_batch().unwrap().unwrap();
            assert_eq!(batch.get_row(0), [goose_ir::ScalarValue::Int64(i)]);
            assert_eq!(reads.load(Relaxed), i as usize + 2);
        }
        assert_eq!(metrics.snapshot().rows_out, 3);
        assert!(pool.reserved_bytes() > 0);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        assert_eq!(reads.load(Relaxed), 4);
    }

    #[test]
    fn merge_releases_exhausted_readers_before_emitting() {
        use std::sync::atomic::Ordering::Relaxed;

        struct TrackedRun(RowVector, Arc<AtomicBool>);
        impl Drop for TrackedRun {
            fn drop(&mut self) {
                self.1.store(true, Relaxed);
            }
        }
        impl SpillFileReader for TrackedRun {
            fn num_batches(&self) -> usize {
                1
            }
            fn read_batch(&self, idx: usize) -> exn::Result<RowVector, goose_vector::IoError> {
                assert_eq!(idx, 0);
                Ok(self.0.clone())
            }
        }
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "k",
            DataType::Int64,
            false,
        )]));
        let reader = |keys: &[i64], dropped: Arc<AtomicBool>| -> Box<dyn SpillFileReader> {
            let values: Vec<_> = keys
                .iter()
                .copied()
                .map(goose_ir::ScalarValue::Int64)
                .collect();
            let vector = Vector::from_scalars(&DataType::Int64, &values).unwrap();
            Box::new(TrackedRun(
                RowVector::new(schema.clone(), vec![Arc::new(vector)]).unwrap(),
                dropped,
            ))
        };
        let first = Arc::new(AtomicBool::new(false));
        let second = Arc::new(AtomicBool::new(false));
        let runs = vec![reader(&[1], first.clone()), reader(&[2, 3], second.clone())];
        let pool = MemoryPool::new(8192);
        let mut emitted = 0;
        let rows = merge_run_group_into_sink(
            runs,
            &MergeGroupSpec {
                pool: Some(pool.clone()),
                schema,
                sort_exprs: &[SortExpr::new(goose_ir::col("k"), true, false)],
                out_batch_size: 1,
                fetch: None,
                skip: 0,
                cancelled: None,
                parent_cancelled: None,
            },
            |batch| {
                emitted += 1;
                assert_eq!(
                    batch.get_row(0),
                    vec![goose_ir::ScalarValue::Int64(emitted)]
                );
                assert!(first.load(Relaxed));
                assert_eq!(second.load(Relaxed), emitted == 3);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(rows, 3);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
