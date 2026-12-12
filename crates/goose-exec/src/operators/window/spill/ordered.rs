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

//! Ordered partition spill cursors and streaming window row emission.

use super::*;

pub(super) struct SpillCursor<'a> {
    run: &'a IndexedRun,
    stage: &'a WindowStage<'a>,
    span: std::ops::Range<usize>,
    batch: Option<RowVector>,
    memory: MemoryReservation,
}

impl<'a> SpillCursor<'a> {
    pub(super) fn new(stage: &'a WindowStage<'a>, run: &'a IndexedRun) -> Self {
        Self {
            run,
            stage,
            span: 0..0,
            batch: None,
            memory: stage.charge(),
        }
    }

    pub(super) fn load(&mut self, position: usize) -> exn::Result<(usize, bool), ExecError> {
        if self.span.contains(&position) {
            return Ok((position - self.span.start, false));
        }
        let index = self.run.ends.partition_point(|&end| end <= position);
        if index == self.run.ends.len() {
            exn::bail!(ExecError::internal(
                "Window spill cursor exceeds its row count"
            ));
        }
        self.stage.check()?;
        self.batch = None;
        self.memory.clear();
        let batch = self
            .run
            .run
            .reader
            .read_batch(index)
            .map_err(ExecError::from_io)?;
        self.memory.try_grow(batch.approx_memory_bytes())?;
        self.batch = Some(batch);
        let start = index.checked_sub(1).map_or(0, |prev| self.run.ends[prev]);
        self.span = start..self.run.ends[index];
        Ok((position - start, true))
    }

    pub(super) fn batch(&self) -> &RowVector {
        self.batch.as_ref().expect("cursor positioned")
    }
}

pub(super) struct KeyCursor<'a> {
    keys: &'a [SortExpr],
    input: SpillCursor<'a>,
    values: Vec<Arc<Vector>>,
    memory: MemoryReservation,
}

impl<'a> KeyCursor<'a> {
    pub(super) fn new(
        stage: &'a WindowStage<'a>,
        run: &'a IndexedRun,
        keys: &'a [SortExpr],
    ) -> Self {
        Self {
            keys,
            input: SpillCursor::new(stage, run),
            values: Vec::new(),
            memory: stage.charge(),
        }
    }

    fn position(&mut self, row: usize) -> exn::Result<usize, ExecError> {
        if !self.input.span.contains(&row) {
            self.values.clear();
            self.memory.clear();
        }
        let (local, changed) = self.input.load(row)?;
        if changed {
            let mut allocations = input_allocations(self.input.batch());
            for key in self.keys {
                let value = eval_expr(&key.expr, self.input.batch())?;
                self.memory
                    .try_grow(vector_bytes(&value, &mut allocations))?;
                self.values.push(value);
            }
        }
        Ok(local)
    }

    fn end_of_span(&mut self, start: usize, end: usize) -> exn::Result<usize, ExecError> {
        if self.keys.is_empty() || end - start <= 1 {
            return Ok(end);
        }
        let local = self.position(start)?;
        let keys: Vec<_> = self
            .values
            .iter()
            .map(|key| key.get_scalar(local))
            .collect();
        let mut keys_memory = self.input.stage.charge();
        keys_memory.try_grow(keys.iter().map(scalar_bytes).sum())?;
        let mut row = start + 1;
        while row < end {
            let local = self.position(row)?;
            let stop = self.input.span.end.min(end);
            let equal = |i| {
                self.values
                    .iter()
                    .zip(self.keys)
                    .zip(&keys)
                    .all(|((value, spec), key)| {
                        compare_vector_row_to_scalar(value, i, key, spec).is_eq()
                    })
            };
            if !equal(local) {
                return Ok(row);
            }
            // Partitions and peer runs are contiguous in the external sort order.
            let last = local + (stop - row) - 1;
            if !equal(last) {
                let (mut lo, mut hi) = (local + 1, last);
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    if equal(mid) {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                return Ok(row + lo - local);
            }
            row = stop;
        }
        Ok(end)
    }
}

pub(super) fn scalar_bytes(value: &ScalarValue) -> usize {
    size_of::<ScalarValue>().saturating_add(match value {
        ScalarValue::Utf8(value) => value.capacity(),
        ScalarValue::Binary(value) => value.capacity(),
        ScalarValue::Variant(value) => value.as_bytes().len(),
        _ => 0,
    })
}

pub(super) fn input_allocations(batch: &RowVector) -> goose_ir::hash::TableSet<usize> {
    let mut seen = goose_ir::hash::TableSet::default();
    batch.visit_allocations(|id, _| {
        seen.insert(id);
    });
    seen
}

pub(super) fn vector_bytes(value: &Vector, seen: &mut goose_ir::hash::TableSet<usize>) -> usize {
    let mut bytes = 0usize;
    value.visit_allocations(&mut |id, size| {
        if seen.insert(id) {
            bytes = bytes.saturating_add(size);
        }
    });
    bytes
}

pub(super) struct ValueCursor<'a> {
    input: SpillCursor<'a>,
    expr: Option<&'a Expr>,
    filter: Option<&'a Expr>,
    values: Option<Arc<Vector>>,
    selected: Option<SelectivityVector>,
    memory: MemoryReservation,
}

impl<'a> ValueCursor<'a> {
    pub(super) fn new(
        stage: &'a WindowStage<'a>,
        run: &'a IndexedRun,
        expr: Option<&'a Expr>,
        filter: Option<&'a Expr>,
    ) -> Self {
        Self {
            input: SpillCursor::new(stage, run),
            expr,
            filter,
            values: None,
            selected: None,
            memory: stage.charge(),
        }
    }

    pub(super) fn get(&mut self, row: usize) -> exn::Result<ScalarValue, ExecError> {
        if !self.input.span.contains(&row) {
            self.values = None;
            self.selected = None;
            self.memory.clear();
        }
        let (local, changed) = self.input.load(row)?;
        if changed {
            let batch = self.input.batch();
            self.selected = self
                .filter
                .map(|filter| crate::expr_eval::eval_filter(filter, batch))
                .transpose()?;
            if self.selected.is_some() {
                self.memory.try_grow(batch.num_rows.div_ceil(8))?;
            }
            if let Some(expr) = self.expr {
                let values =
                    crate::expr_eval::eval_expr_with_active(expr, batch, self.selected.as_ref())?;
                self.memory
                    .try_grow(vector_bytes(&values, &mut input_allocations(batch)))?;
                self.values = Some(values);
            }
        }
        Ok(
            if self
                .selected
                .as_ref()
                .is_some_and(|mask| !mask.is_selected(local))
            {
                ScalarValue::Null(DataType::Null)
            } else {
                self.values
                    .as_ref()
                    .map_or(ScalarValue::Boolean(true), |values| {
                        values.get_scalar(local)
                    })
            },
        )
    }
}

pub(super) struct OrderedWindow<'a, 'out> {
    stage: &'a WindowStage<'a>,
    run: &'a IndexedRun,
    partition: KeyCursor<'a>,
    peers: KeyCursor<'a>,
    payload: SpillCursor<'a>,
    output: &'out mut SpillableBatchBuffer,
    chunk_rows: usize,
}

impl<'a, 'out> OrderedWindow<'a, 'out> {
    pub(super) fn new(
        stage: &'a WindowStage<'a>,
        run: &'a IndexedRun,
        partition_by: &'a [SortExpr],
        order_by: &'a [SortExpr],
        output: &'out mut SpillableBatchBuffer,
        chunk_rows: usize,
    ) -> Self {
        Self {
            stage,
            run,
            partition: KeyCursor::new(stage, run, partition_by),
            peers: KeyCursor::new(stage, run, order_by),
            payload: SpillCursor::new(stage, run),
            output,
            chunk_rows,
        }
    }

    pub(super) fn emit_all(&mut self) -> exn::Result<(), ExecError> {
        let mut start = 0;
        while start < self.run.run.rows {
            let end = self.partition.end_of_span(start, self.run.run.rows)?;
            self.emit_partition(start..end)?;
            start = end;
        }
        Ok(())
    }

    /// Ranking needs only the current partition and peer boundaries. Emit typed
    /// columns directly and share the input payload with the spill cursor.
    fn emit_ranks(&mut self, partition: std::ops::Range<usize>) -> exn::Result<(), ExecError> {
        let stage = self.stage;
        let bound = WindowExpr::prefix_function(stage.exprs).zip(stage.limit);
        let mut end = partition.end;
        if let Some((WindowFunc::RowNumber, k)) = bound {
            end = end.min(partition.start.saturating_add(k));
        }
        let needs_peers = stage.exprs.iter().any(|w| w.func != WindowFunc::RowNumber);
        let mut current = partition.start;
        let mut peer = current..current;
        let mut dense_rank = 0usize;
        while current < end {
            stage.check()?;
            let (local, _) = self.payload.load(current)?;
            let payload = self.payload.batch();
            let width = stage.exprs.len().saturating_mul(size_of::<i64>());
            let rows = (end - current)
                .min(payload.num_rows - local)
                .min(self.chunk_rows)
                .min((stage.available() / width / 2).max(1));
            let mut charge = stage.charge();
            charge.try_grow(
                rows.saturating_mul(width)
                    .saturating_add(stage.exprs.len() * 64),
            )?;
            let mut results: Vec<MutableBuffer<i64>> = stage
                .exprs
                .iter()
                .map(|_| MutableBuffer::with_capacity(rows))
                .collect();
            let start = current;
            while current < start + rows {
                if current == peer.end {
                    peer = current..if needs_peers {
                        self.peers.end_of_span(current, end)?
                    } else {
                        end
                    };
                    dense_rank += 1;
                }
                let rank = peer.start - partition.start + 1;
                if matches!(bound, Some((WindowFunc::Rank, k)) if rank > k)
                    || matches!(bound, Some((WindowFunc::DenseRank, k)) if dense_rank > k)
                {
                    end = current;
                    break;
                }
                let stop = peer.end.min(start + rows);
                for (expr, values) in stage.exprs.iter().zip(&mut results) {
                    match expr.func {
                        WindowFunc::RowNumber => {
                            for i in current..stop {
                                values.push((i - partition.start + 1) as i64);
                            }
                        }
                        WindowFunc::Rank | WindowFunc::DenseRank => {
                            let value = if expr.func == WindowFunc::Rank {
                                rank
                            } else {
                                dense_rank
                            } as i64;
                            for _ in current..stop {
                                values.push(value);
                            }
                        }
                        _ => unreachable!("ranking-only window"),
                    }
                }
                current = stop;
            }
            if start < current {
                let mut batch = payload.slice(local, current - start);
                batch.columns.extend(results.into_iter().map(|values| {
                    Arc::new(Vector::Flat(FlatVector::Int64 {
                        values: values.freeze(),
                        nulls: None,
                    }))
                }));
                batch.schema = stage.schema.clone();
                stage.metrics.add_rows_out(batch.num_rows as u64);
                stage.metrics.add_batches_out(1);
                if let Some(filter) = stage.post_filter {
                    if let Some(filtered) = filter.process(batch)? {
                        self.output.push_with_charge(filtered, Some(&mut charge))?;
                    }
                } else {
                    self.output.push_with_charge(batch, Some(&mut charge))?;
                }
            }
        }
        Ok(())
    }

    fn emit_partition(&mut self, partition: std::ops::Range<usize>) -> exn::Result<(), ExecError> {
        let stage = self.stage;
        if stage.exprs.iter().all(|expr| expr.func.is_rank()) {
            return self.emit_ranks(partition);
        }
        let bound = WindowExpr::prefix_function(stage.exprs).zip(stage.limit);
        let mut states = stage
            .exprs
            .iter()
            .map(|expr| FrameState::new(stage, self.run, expr, self.chunk_rows))
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        let mut current = partition.start;
        let mut peer = current..current;
        let mut dense_rank = 0usize;
        let mut finished = false;
        while current < partition.end && !finished {
            stage.check()?;
            let (local, _) = self.payload.load(current)?;
            let payload = self.payload.batch();
            let chunk = self
                .chunk_rows
                .min(payload.num_rows - local)
                .min(partition.end - current);
            let mut charge = stage.charge();
            let mut results: Vec<Vec<ScalarValue>> = states.iter().map(|_| Vec::new()).collect();
            let mut emitted = 0;
            let mut pending = 0;
            let mut flush = |emitted: usize,
                             pending: &mut usize,
                             results: &mut [Vec<ScalarValue>],
                             charge: &mut MemoryReservation,
                             force: bool|
             -> exn::Result<(), ExecError> {
                if emitted > *pending && (force || charge.bytes() >= stage.available() / 3) {
                    emit_window_rows(
                        stage,
                        self.output,
                        payload.slice(local + *pending, emitted - *pending),
                        results,
                        charge,
                    )?;
                    charge.clear();
                    *pending = emitted;
                }
                Ok(())
            };
            for position in current..current + chunk {
                // Preserve room for peer lookup and frame cursors before
                // evaluating the next row, even if the output itself fits.
                flush(emitted, &mut pending, &mut results, &mut charge, false)?;
                if position == peer.end {
                    peer = position..self.peers.end_of_span(position, partition.end)?;
                    dense_rank += 1;
                }
                let row_number = position - partition.start + 1;
                let rank = peer.start - partition.start + 1;
                if let Some((func, k)) = bound {
                    let value = match func {
                        WindowFunc::Rank => rank,
                        WindowFunc::DenseRank => dense_rank,
                        _ => row_number,
                    };
                    if value > k {
                        finished = true;
                        break;
                    }
                }
                let mut row = Vec::with_capacity(states.len());
                let mut row_charge = stage.charge();
                for state in &mut states {
                    flush(emitted, &mut pending, &mut results, &mut charge, false)?;
                    let value = state.compute(
                        payload,
                        local + emitted,
                        position,
                        &peer,
                        &partition,
                        dense_rank,
                    )?;
                    let bytes = scalar_bytes(&value).saturating_mul(3);
                    match row_charge.try_grow(bytes) {
                        Ok(()) => {}
                        Err(error)
                            if error.code == ErrorCode::MemoryLimitExceeded
                                && emitted > pending =>
                        {
                            // Retain this value while freeing finished rows.
                            // The frame cursor has already advanced.
                            flush(emitted, &mut pending, &mut results, &mut charge, true)?;
                            row_charge.try_grow(bytes)?;
                        }
                        Err(error) => return Err(error),
                    }
                    row.push(value);
                }
                let bytes = row_charge.bytes();
                charge.take_charge(&mut row_charge, bytes)?;
                for (value, values) in row.into_iter().zip(&mut results) {
                    values.push(value);
                }
                emitted += 1;
            }
            if emitted == 0 {
                break;
            }
            flush(emitted, &mut pending, &mut results, &mut charge, true)?;
            current += emitted;
        }
        Ok(())
    }
}

pub(super) fn emit_window_rows(
    stage: &WindowStage<'_>,
    out: &mut SpillableBatchBuffer,
    mut batch: RowVector,
    results: &mut [Vec<ScalarValue>],
    charge: &mut MemoryReservation,
) -> exn::Result<(), ExecError> {
    for (values, field) in results
        .iter_mut()
        .zip(&stage.schema.fields[stage.input_schema.len()..])
    {
        let vector = Vector::from_scalars(&field.data_type, &std::mem::take(values))
            .map_err(ExecError::from_vector)?;
        batch.columns.push(Arc::new(vector));
    }
    batch.schema = stage.schema.clone();
    stage.metrics.add_rows_out(batch.num_rows as u64);
    stage.metrics.add_batches_out(1);
    if let Some(filter) = stage.post_filter {
        if let Some(filtered) = filter.process(batch)? {
            return out.push_with_charge(filtered, Some(charge));
        }
        return Ok(());
    }
    out.push_with_charge(batch, Some(charge))
}
