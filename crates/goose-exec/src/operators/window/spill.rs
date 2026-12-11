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

//! Disk-backed window partitions. A skewed partition is externally ordered and
//! evaluated with independently advancing cursors instead of loading it in RAM.

mod extrema;
mod frames;
mod ranks;

use std::sync::atomic::AtomicBool;

use goose_ir::hash::TableSet;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::SortExpr;
use goose_vector::MutableBuffer;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use parking_lot::Mutex;

use self::frames::FrameState;
use super::*;
use crate::metrics::OperatorMetrics;
use crate::operators::sort::compare_vector_row_to_scalar;
use crate::operators::sort::finish_sort_states;
use crate::operators::sort::FinishSortParams;
use crate::operators::sort::LocalSortState;
use crate::spill_buffer::charge_batch;
use crate::spill_buffer::finish_spill_partitions;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::PartitionResult;
use crate::spill_buffer::SpillableBatchBuffer;

const MAX_SPILL_DEPTH: usize = 6;

fn batch_unique_bytes(batch: &RowVector, seen: &mut TableSet<usize>) -> usize {
    let mut total = size_of::<RowVector>().saturating_add(
        batch
            .columns
            .capacity()
            .saturating_mul(size_of::<Arc<Vector>>()),
    );
    batch.visit_allocations(|id, bytes| {
        if seen.insert(id) {
            total = total.saturating_add(bytes);
        }
    });
    total
}

struct WindowStage<'a> {
    input_schema: Arc<Schema>,
    exprs: &'a [WindowExpr],
    limit: Option<usize>,
    schema: Arc<Schema>,
    config: &'a ExecutionConfig,
    pool: Option<Arc<MemoryPool>>,
    runtime: Option<Arc<dyn SpillRuntime>>,
    metrics: Arc<OperatorMetrics>,
    post_filter: Option<&'a FilterOp>,
    cancelled: Option<&'a AtomicBool>,
    parent_cancelled: Option<&'a AtomicBool>,
    check_cancelled: &'a (dyn Fn() -> exn::Result<(), ExecError> + Sync),
}

#[cfg(test)]
#[expect(
    clippy::too_many_arguments,
    reason = "The window stage reuses the pipeline's execution resources"
)]
pub(crate) fn execute_stream(
    input: BatchStream,
    input_schema: Arc<Schema>,
    exprs: &[WindowExpr],
    limit: Option<usize>,
    schema: Arc<Schema>,
    config: &ExecutionConfig,
    pool: Option<Arc<MemoryPool>>,
    spill_runtime: Option<Arc<dyn SpillRuntime>>,
    metrics: Arc<OperatorMetrics>,
    cancelled: Option<&AtomicBool>,
    parent_cancelled: Option<&AtomicBool>,
    check_cancelled: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<BatchStream, ExecError> {
    execute_stream_filtered(
        input,
        input_schema,
        exprs,
        limit,
        schema,
        config,
        pool,
        spill_runtime,
        metrics,
        None,
        cancelled,
        parent_cancelled,
        check_cancelled,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "The window stage reuses the pipeline's execution resources"
)]
pub(crate) fn execute_stream_filtered(
    input: BatchStream,
    input_schema: Arc<Schema>,
    exprs: &[WindowExpr],
    limit: Option<usize>,
    schema: Arc<Schema>,
    config: &ExecutionConfig,
    pool: Option<Arc<MemoryPool>>,
    spill_runtime: Option<Arc<dyn SpillRuntime>>,
    metrics: Arc<OperatorMetrics>,
    post_filter: Option<&FilterOp>,
    cancelled: Option<&AtomicBool>,
    parent_cancelled: Option<&AtomicBool>,
    check_cancelled: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<BatchStream, ExecError> {
    let stage = WindowStage {
        input_schema,
        exprs,
        limit,
        schema,
        config,
        pool,
        runtime: spill_runtime,
        metrics,
        post_filter,
        cancelled,
        parent_cancelled,
        check_cancelled,
    };
    stage.execute(input)
}

impl WindowStage<'_> {
    fn check(&self) -> exn::Result<(), ExecError> {
        (self.check_cancelled)()
    }

    fn available(&self) -> usize {
        self.pool
            .as_ref()
            .map_or(usize::MAX, |pool| pool.available_bytes())
    }

    fn charge(&self) -> MemoryReservation {
        MemoryReservation::new(self.pool.clone(), "WindowExec")
    }

    fn execute(&self, input: BatchStream) -> exn::Result<BatchStream, ExecError> {
        self.check()?;
        if input.num_rows() == 0 || self.limit == Some(0) {
            return Ok(BatchStream::default());
        }
        let mut out = SpillableBatchBuffer::new(
            self.pool.clone(),
            self.runtime.clone(),
            self.metrics.clone(),
            "WindowExec",
        );
        let mut buffered = Vec::new();
        let mut input_charges: Vec<MemoryReservation> = Vec::new();
        let mut seen_slabs = TableSet::default();
        let mut buffered_bytes = 0usize;
        let compact_rank = self.compact_ranking();
        let cap = if self.runtime.is_some() {
            self.available() / if compact_rank { 2 } else { 3 }
        } else {
            usize::MAX
        };
        // The prefix of the union is contained in the union of its prefixes.
        // Input order of surviving peers is preserved by the gather.
        let prefix = self
            .limit
            .zip(WindowExpr::prefix_function(self.exprs))
            .filter(|_| {
                self.pool.as_ref().is_some_and(|pool| pool.is_bounded())
                    && self.exprs.iter().all(|expr| expr.func.is_rank())
            });
        let stride = self
            .config
            .batch_size
            .saturating_mul(self.config.num_drivers.max(1).saturating_mul(4))
            .min(self.available() / 512)
            .max(self.limit.unwrap_or(0).saturating_mul(64))
            .max(1);
        let watermark = self
            .pool
            .as_ref()
            .map_or(usize::MAX, |p| (p.limit_bytes() / 4).min(cap / 2))
            .max(1);
        let mut compact_bytes = watermark;
        let mut compact_at = stride;
        let mut rows = 0usize;
        let mut spill = false;
        while let Some((batch, existing_charge)) =
            input.next_batch_preserving_charge(&|| self.check())?
        {
            self.check()?;
            let delta = self
                .pool
                .as_ref()
                .map_or(0, |_| batch_unique_bytes(&batch, &mut seen_slabs));
            rows = rows.saturating_add(batch.active_rows());
            let same_pool_charge = existing_charge.filter(|res| {
                res.pool()
                    .zip(self.pool.as_ref())
                    .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
            });
            if self.runtime.is_some() && buffered_bytes.saturating_add(delta) > cap {
                buffered.push(batch);
                if let Some(res) = same_pool_charge {
                    input_charges.push(res);
                }
                spill = true;
                break;
            }
            let charge = if let Some(res) = same_pool_charge {
                res
            } else {
                match charge_batch(&batch, self.pool.clone(), "WindowExec", None) {
                    Ok(res) => res,
                    Err(err)
                        if err.code == ErrorCode::MemoryLimitExceeded && self.runtime.is_some() =>
                    {
                        buffered.push(batch);
                        spill = true;
                        break;
                    }
                    Err(err) => return Err(err),
                }
            };
            buffered.push(batch);
            input_charges.push(charge);
            buffered_bytes = buffered_bytes.saturating_add(delta);
            if let Some((k, func)) =
                prefix.filter(|_| rows >= compact_at || buffered_bytes >= compact_bytes)
            {
                if self.compact_prefix(
                    &mut buffered,
                    &mut input_charges,
                    &mut seen_slabs,
                    &mut buffered_bytes,
                    k,
                    func,
                )? {
                    rows = buffered.iter().map(RowVector::active_rows).sum();
                }
                compact_bytes = buffered_bytes.saturating_add(watermark.max(buffered_bytes));
                // Back off when distinct partitions or peer ties retain most rows.
                compact_at = rows.saturating_add(stride.max(rows));
            }
        }
        if !spill {
            let mut work_charge = self.charge();
            let drop_input_early = (self.runtime.is_none() && !compact_rank)
                || self.pool.as_ref().is_none_or(|p| !p.is_bounded());
            let mut result =
                self.memory_result(&mut buffered, 0, drop_input_early, &mut work_charge);
            let mut already_filtered = true;
            if result
                .as_ref()
                .is_err_and(|err| err.code == ErrorCode::MemoryLimitExceeded)
                && compact_rank
                && !buffered.is_empty()
                && rows <= u32::MAX as usize
                && buffered.iter().all(|batch| batch.selection.is_none())
            {
                work_charge.clear();
                result = self
                    .rank_in_place(&buffered, &mut work_charge, self.config.num_drivers)
                    .map(|batches| WindowOutput {
                        pre_filter_rows: batches.iter().map(|b| b.active_rows() as u64).sum(),
                        pre_filter_batches: batches.len() as u64,
                        batches,
                    });
                already_filtered = false;
            }
            match result {
                Ok(result) => {
                    drop(buffered);
                    // Both `memory_result` (e.g. `unordered::decimal_window` or dictionary/view
                    // gathers) and `rank_in_place` can reuse input `Arc` slabs in `result`. Keep
                    // `input_charges` alive until `emit` transfers shared slab leases into `out`.
                    if already_filtered {
                        self.emit_window_output(result, &mut out, &mut work_charge)?;
                    } else {
                        self.emit(result.batches, &mut out, &mut work_charge)?;
                    }
                    drop(input_charges);
                    return out.finish();
                }
                Err(err)
                    if err.code == ErrorCode::MemoryLimitExceeded && self.runtime.is_some() =>
                {
                    drop(work_charge);
                }
                Err(err) => return Err(err),
            }
        }
        let keys = &self
            .exprs
            .first()
            .ok_or_else(|| ExecError::internal("Window stage has no functions"))?
            .partition_by;
        let mut writer = keys
            .is_empty()
            .then(|| RunWriter::new(self, "window_input"))
            .transpose()?;
        let mut partitions = WindowPartitionWriters::new(self);
        let mut write = |batch: &RowVector| {
            if let Some(writer) = &mut writer {
                self.write_input(writer, batch)
            } else {
                partitions.ingest_charged(batch, keys, 0)
            }
        };
        let mut charges = input_charges.into_iter();
        for batch in buffered {
            let existing = charges.next();
            let _spill_guard = if existing.is_none() {
                Some(self.hold_spill_input_charge(batch.approx_memory_bytes())?)
            } else {
                None
            };
            write(&batch)?;
            drop(batch);
            drop(existing);
        }
        drop(charges);
        while let Some(batch) = input.next_batch()? {
            let bytes = batch.approx_memory_bytes();
            let _spill_guard = self.hold_spill_input_charge(bytes)?;
            write(&batch)?;
        }
        if let Some(writer) = writer {
            self.evaluate_partitions(vec![writer.finish()?], 0)
        } else {
            let (runs, _) = partitions.finish()?;
            self.evaluate_partitions(runs, 1)
        }
    }

    fn compact_prefix(
        &self,
        batches: &mut Vec<RowVector>,
        charges: &mut Vec<MemoryReservation>,
        seen_slabs: &mut TableSet<usize>,
        buffered_bytes: &mut usize,
        k: usize,
        func: WindowFunc,
    ) -> exn::Result<bool, ExecError> {
        if batches.is_empty() {
            return Ok(false);
        }
        let mut scratch = self.charge();
        // A failed optional compaction leaves the original batches available to spill.
        if scratch.try_grow(*buffered_bytes).is_err() {
            return Ok(false);
        }
        let compact = {
            let dense: Vec<_> = batches.iter().map(RowVector::compact).collect();
            // Prune independent input batches concurrently before combining the candidates.
            // This bounds the serial merge by the number of surviving partition prefixes.
            let local = if dense.len() > 1 {
                streaming_bounded_rank_prefilter(
                    &dense,
                    &self.exprs[0],
                    self.exprs,
                    k,
                    func,
                    self.config.num_drivers.max(1),
                    self.pool.as_ref(),
                )?
            } else {
                None
            };
            let source = local.as_deref().unwrap_or(&dense);
            let dense = if source.len() == 1 {
                source[0].clone()
            } else {
                concat_batches(
                    self.input_schema.clone(),
                    source,
                    self.config.num_drivers.max(1),
                )?
            };
            let compact = streaming_bounded_rank_prefilter(
                std::slice::from_ref(&dense),
                &self.exprs[0],
                self.exprs,
                k,
                func,
                1,
                self.pool.as_ref(),
            )?;
            compact.or(local)
        };
        let Some(mut compact) = compact else {
            return Ok(false);
        };
        let mut next_seen = TableSet::default();
        let next_bytes: usize = compact
            .iter()
            .map(|b| batch_unique_bytes(b, &mut next_seen))
            .sum();
        if next_bytes > *buffered_bytes {
            return Ok(false);
        }
        let mut next_charges = Vec::with_capacity(compact.len());
        for batch in &compact {
            let Ok(charge) =
                charge_batch(batch, self.pool.clone(), "WindowExec", Some(&mut scratch))
            else {
                return Ok(false);
            };
            next_charges.push(charge);
        }
        drop(scratch);
        std::mem::swap(batches, &mut compact);
        drop(compact);
        *charges = next_charges;
        *seen_slabs = next_seen;
        *buffered_bytes = next_bytes;
        Ok(true)
    }

    fn spill_chunk_bytes(&self, headroom: usize) -> usize {
        self.pool.as_ref().map_or(usize::MAX, |pool| {
            (pool.limit_bytes() / 8).min(headroom).max(1)
        })
    }

    fn hold_spill_input_charge(&self, bytes: usize) -> exn::Result<MemoryReservation, ExecError> {
        let mut reservation = self.charge();
        let reserved = bytes.min(self.available().saturating_mul(3) / 4);
        reservation.try_grow(reserved)?;
        Ok(reservation)
    }

    fn write_input(
        &self,
        writer: &mut RunWriter<'_>,
        batch: &RowVector,
    ) -> exn::Result<(), ExecError> {
        spill_slices(
            batch,
            self.config.batch_size,
            // Leave room to reread the resulting block with its downstream scratch.
            || self.spill_chunk_bytes(self.available() / 4),
            |slice, bytes| {
                self.check()?;
                let mut scratch = self.charge();
                scratch.try_grow(bytes)?;
                writer.write(&materialize_slice(&slice)?)
            },
        )
    }

    fn memory_result(
        &self,
        batches: &mut Vec<RowVector>,
        input_bytes: usize,
        drop_input_early: bool,
        reservation: &mut MemoryReservation,
    ) -> exn::Result<WindowOutput, ExecError> {
        execute_charged(
            batches,
            input_bytes,
            drop_input_early,
            &self.input_schema,
            self.exprs,
            self.limit,
            &self.schema,
            self.config,
            self.pool.clone(),
            reservation,
            self.post_filter,
            &|| self.check(),
        )
    }

    fn emit_window_output(
        &self,
        output: WindowOutput,
        out: &mut SpillableBatchBuffer,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        self.metrics.add_rows_out(output.pre_filter_rows);
        self.metrics.add_batches_out(output.pre_filter_batches);
        for batch in output.batches {
            out.push_with_charge(batch, Some(charge))?;
        }
        Ok(())
    }

    fn emit(
        &self,
        batches: Vec<RowVector>,
        out: &mut SpillableBatchBuffer,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        for batch in batches {
            self.metrics.add_rows_out(batch.active_rows() as u64);
            self.metrics.add_batches_out(1);
            if let Some(filter) = self.post_filter {
                if let Some(filtered) = filter.process(batch)? {
                    out.push_with_charge(filtered, Some(charge))?;
                }
            } else {
                out.push_with_charge(batch, Some(charge))?;
            }
        }
        Ok(())
    }

    fn evaluate_partitions(
        &self,
        runs: Vec<SpillRun>,
        depth: usize,
    ) -> exn::Result<BatchStream, ExecError> {
        finish_spill_partitions(
            runs,
            self.config.num_drivers,
            self.pool.as_deref(),
            |run| Some(run.working_bytes(self)),
            |run, parallel| self.evaluate_run(run, depth, parallel),
        )
    }

    fn evaluate_run(
        &self,
        run: SpillRun,
        depth: usize,
        parallel: bool,
    ) -> exn::Result<PartitionResult<SpillRun>, ExecError> {
        let first = self
            .exprs
            .first()
            .ok_or_else(|| ExecError::internal("Window stage has no functions"))?;
        let mut out = SpillableBatchBuffer::new(
            self.pool.clone(),
            self.runtime.clone(),
            self.metrics.clone(),
            "WindowExec",
        )
        .spill_output(true);
        if run.working_bytes(self) <= self.available() {
            let mut charge = self.charge();
            let attempt: exn::Result<(WindowOutput, bool), ExecError> = (|| {
                let mut batches = Vec::with_capacity(run.reader.num_batches());
                for i in 0..run.reader.num_batches() {
                    self.check()?;
                    let mut decode = self.charge();
                    if parallel {
                        decode.try_grow(
                            run.reader
                                .decoded_batch_bytes(i)
                                .unwrap_or(0)
                                .saturating_mul(2),
                        )?;
                    }
                    let batch = run.reader.read_batch(i).map_err(ExecError::from_io)?;
                    charge.take_charge(&mut decode, batch.approx_memory_bytes())?;
                    batches.push(batch);
                }
                if self.compact_ranking() && run.rows <= u32::MAX as usize {
                    let batches = self.rank_in_place(
                        &batches,
                        &mut charge,
                        if parallel { 1 } else { self.config.num_drivers },
                    )?;
                    return Ok((
                        WindowOutput {
                            pre_filter_rows: batches.iter().map(|b| b.active_rows() as u64).sum(),
                            pre_filter_batches: batches.len() as u64,
                            batches,
                        },
                        false,
                    ));
                }
                let loaded_bytes = charge.bytes();
                let out_val = if parallel {
                    let mut config = self.config.clone();
                    config.num_drivers = 1;
                    execute_charged(
                        &mut batches,
                        loaded_bytes,
                        true,
                        &self.input_schema,
                        self.exprs,
                        self.limit,
                        &self.schema,
                        &config,
                        self.pool.clone(),
                        &mut charge,
                        self.post_filter,
                        &|| self.check(),
                    )?
                } else {
                    self.memory_result(&mut batches, loaded_bytes, true, &mut charge)?
                };
                Ok((out_val, true))
            })();
            match attempt {
                Ok((output, already_filtered)) => {
                    if already_filtered {
                        self.emit_window_output(output, &mut out, &mut charge)?;
                    } else {
                        self.emit(output.batches, &mut out, &mut charge)?;
                    }
                    return Ok(PartitionResult::Complete(out.finish()?));
                }
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {}
                Err(err) => return Err(err),
            }
        }
        if parallel {
            return Ok(PartitionResult::Retry(run));
        }
        if !first.partition_by.is_empty() && depth < MAX_SPILL_DEPTH {
            let mut partitions = WindowPartitionWriters::new(self);
            for i in 0..run.reader.num_batches() {
                self.check()?;
                let batch = run.reader.read_batch(i).map_err(ExecError::from_io)?;
                partitions.ingest(batch, &first.partition_by, depth)?;
            }
            let (mut parts, mixed_hashes) = partitions.finish()?;
            drop(run);
            if parts.len() == 1 && !mixed_hashes {
                // A single hash cannot be made smaller by another partition pass.
                // The external ordering also separates distinct keys with equal hashes.
                self.evaluate_ordered(parts.pop().expect("one partition"), &mut out)?;
            } else {
                return Ok(PartitionResult::Complete(
                    self.evaluate_partitions(parts, depth + 1)?,
                ));
            }
        } else {
            self.evaluate_ordered(run, &mut out)?;
        }
        Ok(PartitionResult::Complete(out.finish()?))
    }

    fn batch_size(&self, run: &SpillRun) -> usize {
        let row_bytes = run.bytes.div_ceil(run.rows.max(1)).max(16);
        let cursors = self.exprs.len().saturating_mul(2).saturating_add(8);
        self.config.batch_size.max(1).min(
            self.available()
                .saturating_div(cursors.saturating_mul(row_bytes).saturating_mul(4))
                .max(1),
        )
    }

    fn evaluate_ordered(
        &self,
        run: SpillRun,
        out: &mut SpillableBatchBuffer,
    ) -> exn::Result<(), ExecError> {
        let first = &self.exprs[0];
        let chunk_rows = self.batch_size(&run);
        let partition_by = first
            .partition_by
            .iter()
            .map(|expr| SortExpr::new(expr.clone(), true, true))
            .collect::<Vec<_>>();
        let order = partition_by
            .iter()
            .chain(&first.order_by)
            .cloned()
            .collect::<Vec<_>>();
        let ordered = sort_spill_reader_streaming(self, run, order, chunk_rows)?;
        let mut evaluator = OrderedWindow::new(
            self,
            &ordered,
            &partition_by,
            &first.order_by,
            out,
            chunk_rows,
        );
        evaluator.emit_all()
    }
}

// A borrowed slice can retain the entire upstream slab. Bound its decoded
// volume before gathering an independent chunk for the spill file or sorter.
fn spill_slices(
    batch: &RowVector,
    max_rows: usize,
    max_bytes: impl Fn() -> usize,
    mut visit: impl FnMut(RowVector, usize) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    let max_rows = max_rows.max(1);
    let mut next_rows = max_rows;
    let mut offset = 0;
    while offset < batch.num_rows {
        let mut len = next_rows.min(batch.num_rows - offset);
        loop {
            let slice = batch.slice(offset, len);
            let bytes = slice
                .decoded_bytes()
                .saturating_mul(3)
                .saturating_add(
                    slice
                        .active_rows()
                        .saturating_mul(size_of::<ScalarValue>() + 16),
                )
                .saturating_add(slice.columns.len().saturating_mul(size_of::<Vector>() + 32));
            if bytes <= max_bytes() || len == 1 {
                if slice.active_rows() != 0 {
                    visit(slice, bytes)?;
                }
                offset += len;
                next_rows = len.saturating_mul(2).min(max_rows);
                break;
            }
            len = len.div_ceil(2);
        }
    }
    Ok(())
}

fn materialize_slice(slice: &RowVector) -> exn::Result<RowVector, ExecError> {
    let indices = slice.selection.as_ref().map_or_else(
        || (0..slice.num_rows).map(|i| i as u32).collect(),
        |selection| selection.to_indices(),
    );
    materialize_rows(slice, &indices)
}

fn materialize_rows(slice: &RowVector, indices: &[u32]) -> exn::Result<RowVector, ExecError> {
    let columns = slice
        .columns
        .iter()
        .map(|column| {
            if let Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                nulls,
            }) = column.as_ref()
            {
                let valid = |row: usize| nulls.as_ref().is_none_or(|mask| mask.is_set(row));
                // Hash collisions and NULLs can occur in the same bucket.
                // Only store one value after comparing the actual selected rows.
                if let Some((&first, rest)) = indices.split_first() {
                    let first = first as usize;
                    let first_valid = valid(first);
                    if !rest.is_empty()
                        && rest.iter().all(|&row| {
                            let row = row as usize;
                            valid(row) == first_valid
                                && (!first_valid
                                    || views[first].eq_view(&views[row], buffers, buffers))
                        })
                    {
                        let scalar = if first_valid {
                            ScalarValue::Utf8(views[first].as_str(buffers).to_owned())
                        } else {
                            ScalarValue::Null(DataType::Utf8)
                        };
                        return Ok(Arc::new(Vector::new_constant(scalar, indices.len())));
                    }
                }
                if buffers.is_empty() {
                    return Ok(Arc::new(column.take(indices)));
                }
                let mut builder = goose_vector::StringViewBuilder::with_capacity(indices.len());
                for &row in indices {
                    let row = row as usize;
                    if valid(row) {
                        builder
                            .try_append_str(views[row].as_str(buffers))
                            .map_err(ExecError::from_vector)?;
                    } else {
                        builder.append_null();
                    }
                }
                return Ok(Arc::new(Vector::Flat(builder.finish())));
            }
            let data_type = column.data_type();
            // Dictionary values and variable-width views can otherwise pull
            // inaccessible payloads into an independently stored chunk.
            let needs_pack = !matches!(column.as_ref(), Vector::Constant(_))
                && matches!(
                    data_type,
                    DataType::Utf8 | DataType::Binary | DataType::Variant
                );
            if needs_pack {
                let values = indices
                    .iter()
                    .map(|&index| column.get_scalar(index as usize))
                    .collect::<Vec<_>>();
                Vector::from_scalars(&data_type, &values)
                    .map(Arc::new)
                    .map_err(ExecError::from_vector)
            } else {
                let taken = column.take(indices);
                Ok(Arc::new(match taken {
                    Vector::Dictionary(_) => {
                        Vector::Flat(taken.try_to_flat().map_err(ExecError::from_vector)?)
                    }
                    vector => vector,
                }))
            }
        })
        .collect::<exn::Result<Vec<_>, _>>()?;
    RowVector::new_with_rows(slice.schema.clone(), columns, indices.len())
        .map_err(ExecError::from_vector)
}

struct SpillRun {
    reader: Box<dyn SpillFileReader>,
    rows: usize,
    bytes: usize,
}

impl SpillRun {
    // Scratch for grouping, evaluated arguments and output scales with both
    // the decoded input and the number of rows.
    fn working_bytes(&self, stage: &WindowStage<'_>) -> usize {
        if stage.compact_ranking() {
            return self
                .bytes
                .saturating_mul(4)
                .saturating_add(self.rows.saturating_mul((stage.exprs.len() + 1) * 8));
        }
        self.bytes
            .saturating_mul(5)
            .saturating_add(self.rows.saturating_mul(200))
    }
}

struct RunWriter<'a> {
    writer: Box<dyn SpillFileWriter>,
    stage: &'a WindowStage<'a>,
    rows: usize,
    bytes: usize,
}

impl<'a> RunWriter<'a> {
    fn new(stage: &'a WindowStage<'a>, tag: &str) -> exn::Result<Self, ExecError> {
        let runtime = stage
            .runtime
            .as_ref()
            .ok_or_else(|| ExecError::internal("Window spill runtime is not configured"))?;
        let writer = runtime.create_spill_file(tag).map_err(ExecError::from_io)?;
        stage.metrics.add_spill_files(1);
        Ok(Self {
            writer,
            stage,
            rows: 0,
            bytes: 0,
        })
    }

    fn write(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        if batch.active_rows() != 0 {
            self.stage.check()?;
            let bytes = self.writer.write_batch(batch).map_err(ExecError::from_io)?;
            self.stage.metrics.add_spilled_bytes(bytes);
            self.rows = self.rows.saturating_add(batch.active_rows());
            self.bytes = self.bytes.saturating_add(batch.approx_memory_bytes());
        }
        Ok(())
    }

    fn finish(self) -> exn::Result<SpillRun, ExecError> {
        Ok(SpillRun {
            reader: self.writer.finish().map_err(ExecError::from_io)?,
            rows: self.rows,
            bytes: self.bytes,
        })
    }
}

struct WindowPartitionWriters<'a> {
    stage: &'a WindowStage<'a>,
    writers: Vec<Mutex<Option<RunWriter<'a>>>>,
    first_hash: Option<u64>,
    mixed_hashes: bool,
}

impl<'a> WindowPartitionWriters<'a> {
    fn new(stage: &'a WindowStage<'a>) -> Self {
        Self {
            stage,
            writers: (0..stage.config.num_drivers.clamp(8, 64).next_power_of_two())
                .map(|_| Mutex::new(None))
                .collect(),
            first_hash: None,
            mixed_hashes: false,
        }
    }

    fn ingest(
        &mut self,
        batch: RowVector,
        keys: &[Expr],
        depth: usize,
    ) -> exn::Result<(), ExecError> {
        let stage = self.stage;
        let mut input_memory = stage.charge();
        input_memory.try_grow(batch.approx_memory_bytes())?;
        self.ingest_charged(&batch, keys, depth)
    }

    fn ingest_charged(
        &mut self,
        batch: &RowVector,
        keys: &[Expr],
        depth: usize,
    ) -> exn::Result<(), ExecError> {
        let stage = self.stage;
        spill_slices(
            batch,
            stage.config.batch_size,
            || stage.spill_chunk_bytes(stage.available() / 2),
            |slice, bytes| {
                stage.check()?;
                let mut scratch = stage.charge();
                scratch.try_grow(bytes)?;
                if slice.selection.is_some() {
                    self.ingest_slice(&materialize_slice(&slice)?, keys, depth)
                } else {
                    self.ingest_slice(&slice, keys, depth)
                }
            },
        )
    }

    fn ingest_slice(
        &mut self,
        batch: &RowVector,
        keys: &[Expr],
        depth: usize,
    ) -> exn::Result<(), ExecError> {
        let parts = self.writers.len();
        let shift = depth * parts.ilog2() as usize;
        let workers = batch
            .num_rows
            .div_ceil(256)
            .clamp(1, self.stage.config.num_drivers.clamp(1, 64));
        let chunk = batch.num_rows.div_ceil(workers);
        let route = |lane: usize| -> exn::Result<_, ExecError> {
            let start = lane * chunk;
            let slice = batch.slice(start, chunk.min(batch.num_rows - start));
            let mut hashes = vec![0; slice.num_rows];
            for (index, key) in keys.iter().enumerate() {
                let vector = eval_expr(key, &slice)?;
                let mut charge = self.stage.charge();
                charge.try_grow(vector_bytes(&vector, &mut input_allocations(&slice)))?;
                goose_vector::hash_key_column(&vector, &mut hashes, index, keys.len());
            }
            let first = hashes[0];
            let mut mixed = false;
            let mut buckets = vec![Vec::new(); parts];
            for (row, hash) in hashes.into_iter().enumerate() {
                mixed |= hash != first;
                buckets[((hash >> shift) as usize) & (parts - 1)].push((start + row) as u32);
            }
            Ok((first, mixed, buckets))
        };
        let lanes = if workers == 1 {
            vec![route(0)?]
        } else {
            MorselThreadPool::global()
                .map(workers, workers, route)
                .into_iter()
                .collect::<exn::Result<Vec<_>, _>>()?
        };
        for (first, mixed, _) in &lanes {
            self.mixed_hashes |= *mixed || self.first_hash.get_or_insert(*first) != first;
        }
        // Each partition consumes its lanes in input order, including ORDER BY peers.
        let write = |part: usize| -> exn::Result<(), ExecError> {
            let rows: Vec<_> = lanes
                .iter()
                .flat_map(|(_, _, buckets)| buckets[part].iter().copied())
                .collect();
            if !rows.is_empty() {
                let frame = materialize_rows(batch, &rows)?;
                let mut slot = self.writers[part].lock();
                if slot.is_none() {
                    *slot = Some(RunWriter::new(self.stage, "window_partition")?);
                }
                slot.as_mut().expect("open partition").write(&frame)?;
            }
            Ok(())
        };
        if workers == 1 {
            (0..parts).try_for_each(write)?;
        } else {
            MorselThreadPool::global()
                .map(parts, workers, write)
                .into_iter()
                .collect::<exn::Result<(), _>>()?;
        }
        Ok(())
    }

    fn finish(self) -> exn::Result<(Vec<SpillRun>, bool), ExecError> {
        let parts = self
            .writers
            .into_iter()
            .filter_map(Mutex::into_inner)
            .map(RunWriter::finish)
            .collect::<exn::Result<Vec<_>, _>>()?;
        Ok((parts, self.mixed_hashes))
    }
}

struct IndexedRun {
    run: SpillRun,
    ends: Vec<usize>,
    _memory: MemoryReservation,
}

fn sort_spill_reader_streaming(
    stage: &WindowStage<'_>,
    run: SpillRun,
    mut order: Vec<SortExpr>,
    chunk_rows: usize,
) -> exn::Result<IndexedRun, ExecError> {
    let mut writer = RunWriter::new(stage, "window_ordered")?;
    let mut ends = Vec::new();
    let mut index_memory = stage.charge();
    let mut write = |batch: RowVector| -> exn::Result<(), ExecError> {
        let mut scratch = stage.charge();
        scratch.try_grow(batch.approx_memory_bytes())?;
        let input_bytes = scratch.bytes();
        let entry_bytes = size_of::<usize>() * 2;
        spill_slices(
            &batch,
            chunk_rows,
            || stage.spill_chunk_bytes(stage.available().saturating_sub(entry_bytes)),
            |slice, bytes| {
                scratch.try_grow(bytes)?;
                let chunk = materialize_slice(&slice)?;
                validate_fallible_inputs(stage.exprs, &chunk)?;
                index_memory.try_grow(entry_bytes)?;
                writer.write(&chunk)?;
                ends.push(writer.rows);
                drop(chunk);
                scratch.try_resize(input_bytes)
            },
        )
    };
    if order.is_empty() {
        for i in 0..run.reader.num_batches() {
            write(run.reader.read_batch(i).map_err(ExecError::from_io)?)?;
        }
    } else {
        let mut schema = stage.input_schema.as_ref().clone();
        let mut name = "__window_input_ordinal".to_owned();
        while schema.index_of(&name).is_some() {
            name.push('_');
        }
        schema
            .fields
            .push(Field::new(&name, DataType::Int64, false));
        let order_expr = goose_ir::col_typed(None, name, DataType::Int64);
        order.push(SortExpr::new(order_expr, true, false));
        let schema = Arc::new(schema);
        let order = Arc::new(order);
        let metrics = OperatorMetrics::new_arc();
        let mut sort = LocalSortState::new(
            schema.clone(),
            order.clone(),
            chunk_rows,
            stage.pool.clone(),
            stage.runtime.clone(),
            metrics.clone(),
        );
        let mut ordinal = 0i64;
        // Leave room for an input block and its gathered sort chunk even
        // when the sort's own reservation is about to trigger a spill.
        let mut scratch = stage.charge();
        let headroom = stage.pool.as_ref().map_or(0, |pool| {
            if !pool.is_bounded() {
                0
            } else {
                stage.available() / 4
            }
        });
        scratch.try_grow(headroom)?;
        for i in 0..run.reader.num_batches() {
            stage.check()?;
            let batch = run.reader.read_batch(i).map_err(ExecError::from_io)?;
            let input_bytes = batch.approx_memory_bytes();
            scratch.try_resize(headroom.max(input_bytes))?;
            let max_pick = stage.spill_chunk_bytes(if headroom == 0 {
                stage.available()
            } else {
                headroom.saturating_sub(input_bytes)
            });
            spill_slices(
                &batch,
                chunk_rows,
                || max_pick,
                |slice, bytes| {
                    stage.check()?;
                    let len = slice.active_rows();
                    // The slice estimate covers the gathered indices and ordinal.
                    scratch.try_resize(headroom.max(input_bytes.saturating_add(bytes)))?;
                    let mut chunk = materialize_slice(&slice)?;
                    let mut values = MutableBuffer::with_capacity(len);
                    for _ in 0..len {
                        values.push(ordinal);
                        ordinal = ordinal
                            .checked_add(1)
                            .ok_or_else(|| ExecError::overflow("Window input ordinal overflow"))?;
                    }
                    chunk.columns.push(Arc::new(Vector::Flat(FlatVector::Int64 {
                        values: values.freeze(),
                        nulls: None,
                    })));
                    chunk.schema = schema.clone();
                    // The sorter acquires the gathered chunk's retained allocation.
                    scratch.try_resize(headroom.max(input_bytes))?;
                    sort.ingest(chunk)?;
                    Ok(())
                },
            )?;
        }
        drop(scratch);
        drop(run);
        let sorted = finish_sort_states(
            vec![sort],
            FinishSortParams {
                schema,
                sort_exprs: &order,
                batch_size: chunk_rows,
                drivers: stage.config.num_drivers,
                fetch: None,
                skip: 0,
                memory_pool: stage.pool.clone(),
                spill_runtime: stage.runtime.clone(),
                cancelled: stage.cancelled,
                parent_cancelled: stage.parent_cancelled,
                metrics: &metrics,
            },
        )?;
        while let Some(mut batch) = sorted.next_batch()? {
            batch.columns.pop();
            batch.schema = stage.input_schema.clone();
            write(batch)?;
        }
        let stats = metrics.snapshot();
        stage.metrics.add_spill_files(stats.spill_files);
        stage.metrics.add_spilled_bytes(stats.spilled_bytes);
    }
    Ok(IndexedRun {
        run: writer.finish()?,
        ends,
        _memory: index_memory,
    })
}

// Preparing a bounded frame must report the same argument errors as preparing
// the complete partition. A row outside the emitted prefix/range can still
// have a fallible argument, but a FILTER can mask that row.
fn validate_fallible_inputs(exprs: &[WindowExpr], batch: &RowVector) -> exn::Result<(), ExecError> {
    for expr in exprs {
        let argument = expr.args.first().filter(|arg| !arg.is_infallible());
        let selected = expr
            .filter
            .as_ref()
            .filter(|pred| argument.is_some() || !pred.is_infallible())
            .map(|pred| crate::expr_eval::eval_filter(pred, batch))
            .transpose()?;
        if let Some(arg) = argument {
            let _ = crate::expr_eval::eval_expr_with_active(arg, batch, selected.as_ref())?;
        }
        if let Some(offset) = expr.args.get(1).filter(|offset| !offset.is_infallible()) {
            let _ = eval_expr(offset, batch)?;
        }
    }
    Ok(())
}

struct SpillCursor<'a> {
    run: &'a IndexedRun,
    stage: &'a WindowStage<'a>,
    span: std::ops::Range<usize>,
    batch: Option<RowVector>,
    memory: MemoryReservation,
}

impl<'a> SpillCursor<'a> {
    fn new(stage: &'a WindowStage<'a>, run: &'a IndexedRun) -> Self {
        Self {
            run,
            stage,
            span: 0..0,
            batch: None,
            memory: stage.charge(),
        }
    }

    fn load(&mut self, position: usize) -> exn::Result<(usize, bool), ExecError> {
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

    fn batch(&self) -> &RowVector {
        self.batch.as_ref().expect("cursor positioned")
    }
}

struct KeyCursor<'a> {
    keys: &'a [SortExpr],
    input: SpillCursor<'a>,
    values: Vec<Arc<Vector>>,
    memory: MemoryReservation,
}

impl<'a> KeyCursor<'a> {
    fn new(stage: &'a WindowStage<'a>, run: &'a IndexedRun, keys: &'a [SortExpr]) -> Self {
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

fn scalar_bytes(value: &ScalarValue) -> usize {
    size_of::<ScalarValue>().saturating_add(match value {
        ScalarValue::Utf8(value) => value.capacity(),
        ScalarValue::Binary(value) => value.capacity(),
        ScalarValue::Variant(value) => value.as_bytes().len(),
        _ => 0,
    })
}

fn input_allocations(batch: &RowVector) -> goose_ir::hash::TableSet<usize> {
    let mut seen = goose_ir::hash::TableSet::default();
    batch.visit_allocations(|id, _| {
        seen.insert(id);
    });
    seen
}

fn vector_bytes(value: &Vector, seen: &mut goose_ir::hash::TableSet<usize>) -> usize {
    let mut bytes = 0usize;
    value.visit_allocations(&mut |id, size| {
        if seen.insert(id) {
            bytes = bytes.saturating_add(size);
        }
    });
    bytes
}

struct ValueCursor<'a> {
    input: SpillCursor<'a>,
    expr: Option<&'a Expr>,
    filter: Option<&'a Expr>,
    values: Option<Arc<Vector>>,
    selected: Option<SelectivityVector>,
    memory: MemoryReservation,
}

impl<'a> ValueCursor<'a> {
    fn new(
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

    fn get(&mut self, row: usize) -> exn::Result<ScalarValue, ExecError> {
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

struct OrderedWindow<'a, 'out> {
    stage: &'a WindowStage<'a>,
    run: &'a IndexedRun,
    partition: KeyCursor<'a>,
    peers: KeyCursor<'a>,
    payload: SpillCursor<'a>,
    output: &'out mut SpillableBatchBuffer,
    chunk_rows: usize,
}

impl<'a, 'out> OrderedWindow<'a, 'out> {
    fn new(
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

    fn emit_all(&mut self) -> exn::Result<(), ExecError> {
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

fn emit_window_rows(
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

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::WindowFrame;
    use goose_vector::IoError;

    use super::*;

    #[test]
    fn spill_gathers_mixed_and_uniform_strings_without_retaining_unselected_values() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let long = ScalarValue::Utf8("a moderately long partition key".into());
        let short = ScalarValue::Utf8("a".into());
        let same_prefix = ScalarValue::Utf8("a moderately long DIFFerent key".into());
        let null = ScalarValue::Null(DataType::Utf8);
        let values = [
            long.clone(),
            short.clone(),
            same_prefix.clone(),
            null.clone(),
            long.clone(),
            ScalarValue::Utf8("unused".repeat(65536)),
        ];
        let source = RowVector::new(
            schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &values).unwrap(),
            )],
        )
        .unwrap();
        for (ids, expected, constant) in [
            (
                vec![4, 0, 4],
                vec![long.clone(), long.clone(), long.clone()],
                true,
            ),
            (vec![3, 3], vec![null.clone(), null.clone()], true),
            (
                vec![3, 1, 2, 0],
                vec![null, short, same_prefix, long],
                false,
            ),
        ] {
            let output = materialize_rows(&source, &ids).unwrap();
            assert_eq!(
                matches!(output.column(0).as_ref(), Vector::Constant(_)),
                constant
            );
            assert_eq!(
                (0..output.num_rows)
                    .map(|i| output.column(0).get_scalar(i))
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(output.approx_memory_bytes() < source.approx_memory_bytes() / 8);
        }
    }

    fn batches() -> (Arc<Schema>, Vec<RowVector>) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("grp", DataType::Int64, false),
            Field::new("ord", DataType::Float64, true),
            Field::new("delta", DataType::Int64, false),
            Field::new("wide", DataType::Decimal(38, 0), false),
            Field::new("keep", DataType::Boolean, false),
        ]));
        let batches = (0..32)
            .map(|chunk| {
                let columns = (0..schema.len())
                    .map(|i| {
                        let values: Vec<_> = (0..96)
                            .map(|n| {
                                let id = i64::from(chunk * 96 + n);
                                match i {
                                    0 => ScalarValue::Int64(id),
                                    1 => ScalarValue::Int64(if id < 2700 { 0 } else { id % 4 + 1 }),
                                    2 => match (id / 17 % 33, id % 2) {
                                        (0, _) => ScalarValue::Null(DataType::Float64),
                                        (1, _) => ScalarValue::Float64(f64::NAN),
                                        (2, 0) => ScalarValue::Float64(-0.0),
                                        (2, _) => ScalarValue::Float64(0.0),
                                        (n, _) => ScalarValue::Float64(n as f64),
                                    },
                                    3 => ScalarValue::Int64(id % 7),
                                    4 => {
                                        let magnitude = 10i128.pow(37);
                                        ScalarValue::Decimal128(
                                            if id % 2 == 0 { magnitude } else { -magnitude },
                                            38,
                                            0,
                                        )
                                    }
                                    _ => ScalarValue::Boolean(id % 4 != 0),
                                }
                            })
                            .collect();
                        Arc::new(
                            Vector::from_scalars(&schema.fields[i].data_type, &values).unwrap(),
                        )
                    })
                    .collect();
                RowVector::new(schema.clone(), columns).unwrap()
            })
            .collect();
        (schema, batches)
    }

    fn window(
        func: WindowFunc,
        args: Vec<Expr>,
        frame: Option<WindowFrame>,
        filter: Option<Expr>,
        kind: DataType,
    ) -> WindowExpr {
        WindowExpr {
            func,
            args,
            partition_by: vec![col("grp")],
            order_by: vec![SortExpr::new(col("ord"), true, true)],
            frame,
            filter: filter.map(Box::new),
            output_name: format!("{func:?}"),
            data_type: kind,
        }
    }

    fn rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|batch| (0..batch.num_rows).map(|row| batch.get_row(row)))
            .collect();
        rows.sort_unstable_by(|a, b| a[0].cmp(&b[0]));
        rows
    }

    #[test]
    fn compact_rank_restores_each_input_row_across_batches_and_null_peers() {
        let (input, batches) = batches();
        let mut exprs = [
            WindowFunc::RowNumber,
            WindowFunc::Rank,
            WindowFunc::DenseRank,
        ]
        .map(|func| window(func, vec![], None, None, DataType::Int64));
        for expr in &mut exprs {
            expr.order_by = vec![SortExpr::new(col("ord"), false, false)];
        }
        let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
        let config = ExecutionConfig::default();
        let pool = MemoryPool::new(512 * 1024);
        let stage = WindowStage {
            input_schema: input.clone(),
            exprs: &exprs,
            limit: None,
            schema: schema.clone(),
            config: &config,
            pool: Some(pool.clone()),
            runtime: None,
            metrics: OperatorMetrics::new_arc(),
            post_filter: None,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &|| Ok(()),
        };
        let expected = execute_batches(&batches, &input, &exprs, None, &schema, &config).unwrap();
        assert!(stage.compact_ranking());
        let mut charge = stage.charge();
        let actual = stage.rank_in_place(&batches, &mut charge, 4).unwrap();
        assert_eq!(rows(&actual), rows(&expected));
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(actual);
        drop(charge);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn parallel_spill_partitions_preserve_peer_input_order() {
        let (input, chunks) = batches();
        let batch = RowVector::concat(input.clone(), &chunks).unwrap();
        let exprs = [window(
            WindowFunc::RowNumber,
            vec![],
            None,
            None,
            DataType::Int64,
        )];
        let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
        let config = ExecutionConfig {
            batch_size: batch.num_rows,
            num_drivers: 4,
            ..Default::default()
        };
        let expected = execute_batches(&chunks, &input, &exprs, None, &schema, &config).unwrap();
        let pool = MemoryPool::new(16 << 20);
        let _workers = MorselThreadPool::enter_worker(Some(Arc::new(MorselThreadPool::new(4))));
        let entries = Mutex::new(0);
        let ready = parking_lot::Condvar::new();
        // Hold the first partition writer until another driver enters a different writer.
        let check = || {
            if crate::pool::current_pipeline_driver().is_some() {
                let mut entries = entries.lock();
                *entries += 1;
                if *entries == 1 {
                    ready.wait_for(&mut entries, std::time::Duration::from_secs(5));
                    assert!(*entries > 1, "partition writers must overlap");
                } else if *entries == 2 {
                    ready.notify_one();
                }
            }
            Ok(())
        };
        let stage = WindowStage {
            input_schema: input,
            exprs: &exprs,
            limit: None,
            schema,
            config: &config,
            pool: Some(pool.clone()),
            runtime: Some(Arc::new(goose_io::DiskSpillRuntime::new(
                std::env::temp_dir(),
            ))),
            metrics: OperatorMetrics::new_arc(),
            post_filter: None,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &check,
        };
        let mut writers = WindowPartitionWriters::new(&stage);
        writers.ingest(batch, &exprs[0].partition_by, 0).unwrap();
        assert!(*entries.lock() >= 2);
        let (parts, mixed) = writers.finish().unwrap();
        assert!(mixed && parts.len() > 1);
        let actual = stage
            .evaluate_partitions(parts, 1)
            .unwrap()
            .into_batches()
            .unwrap();
        assert_eq!(rows(&actual), rows(&expected));
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn window_partition_splits_decoded_batch_under_shared_pool_pressure() {
        let schema = Arc::new(Schema::new(vec![Field::new("grp", DataType::Int64, false)]));
        let count = 1024i64;
        let values: Vec<_> = (0..count).map(ScalarValue::Int64).collect();
        let batch = RowVector::new(
            schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &values).unwrap(),
            )],
        )
        .unwrap();
        let pool = MemoryPool::new(64 * 1024);
        let mut competing = MemoryReservation::new(Some(pool.clone()), "CompetingOperator");
        competing.try_grow(52 * 1024).unwrap();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let stage = WindowStage {
            input_schema: schema.clone(),
            exprs: &[],
            limit: None,
            schema,
            config: &ExecutionConfig::default(),
            pool: Some(pool.clone()),
            runtime: Some(runtime.clone()),
            metrics: OperatorMetrics::new_arc(),
            post_filter: None,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &|| Ok(()),
        };
        assert!(batch.approx_memory_bytes() < stage.available());
        assert!(batch.approx_memory_bytes() * 2 + count as usize * 16 > stage.available());
        let mut writers = WindowPartitionWriters::new(&stage);
        writers.ingest(batch, &[col("grp")], 0).unwrap();
        let (runs, mixed_hashes) = writers.finish().unwrap();
        assert!(mixed_hashes);
        assert!(runs.iter().any(|run| run.reader.num_batches() > 1));
        let mut observed = Vec::new();
        for run in runs {
            for index in 0..run.reader.num_batches() {
                let batch = run.reader.read_batch(index).unwrap();
                observed.extend((0..batch.num_rows).map(|row| batch.column(0).get_scalar(row)));
            }
        }
        observed.sort_unstable();
        assert_eq!(observed, values);
        assert_eq!(pool.reserved_bytes(), competing.bytes());
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(competing);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(stage);
        drop(runtime);
        std::fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn spilled_window_rechunks_an_oversized_upstream_batch() {
        let input = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Int64, false),
            Field::new("ord", DataType::Int64, false),
        ]));
        let count = 32_768;
        let orders: Vec<_> = (0..count as i64).rev().map(ScalarValue::Int64).collect();
        let source = RowVector::new(
            input.clone(),
            vec![
                Arc::new(Vector::new_constant(ScalarValue::Int64(0), count)),
                Arc::new(Vector::from_scalars(&DataType::Int64, &orders).unwrap()),
            ],
        )
        .unwrap();
        let pool = MemoryPool::new(192 * 1024);
        assert!(source.approx_memory_bytes() > pool.limit_bytes());
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let metrics = OperatorMetrics::new_arc();
        let exprs = [window(
            WindowFunc::RowNumber,
            vec![],
            None,
            None,
            DataType::Int64,
        )];
        let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
        let config = ExecutionConfig {
            batch_size: 8192,
            ..Default::default()
        };
        let output = execute_stream(
            BatchStream::from_references(vec![source]),
            input,
            &exprs,
            None,
            schema,
            &config,
            Some(pool.clone()),
            Some(runtime.clone()),
            metrics.clone(),
            None,
            None,
            &|| Ok(()),
        )
        .unwrap();
        let mut seen = 0;
        while let Some(batch) = output.next_batch().unwrap() {
            for row in 0..batch.num_rows {
                assert_eq!(batch.column(1).get_scalar(row), ScalarValue::Int64(seen));
                seen += 1;
                assert_eq!(batch.column(2).get_scalar(row), ScalarValue::Int64(seen));
            }
        }
        assert_eq!(seen, count as i64);
        assert!(metrics.snapshot().spill_files > 0);
        drop(output);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(runtime);
        std::fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn spilled_window_reports_an_unrepresentable_row_as_memory_limit_exceeded() {
        let input = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            false,
        )]));
        let pool = MemoryPool::new(192 * 1024);
        let value = ScalarValue::Utf8("x".repeat(pool.limit_bytes() + 1));
        let source = RowVector::new(
            input.clone(),
            vec![Arc::new(Vector::new_constant(value, 1))],
        )
        .unwrap();
        let mut rank = window(WindowFunc::RowNumber, vec![], None, None, DataType::Int64);
        rank.partition_by.clear();
        rank.order_by.clear();
        let exprs = [rank];
        let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let result = execute_stream(
            BatchStream::from_references(vec![source]),
            input,
            &exprs,
            None,
            schema,
            &ExecutionConfig::default(),
            Some(pool.clone()),
            Some(runtime.clone()),
            OperatorMetrics::new_arc(),
            None,
            None,
            &|| Ok(()),
        );
        assert_eq!(result.err().unwrap().code, ErrorCode::MemoryLimitExceeded);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(runtime);
        std::fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn spilled_window_flushes_expanding_offset_output_and_retries_current_row() {
        let input = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let count = 289;
        let values: Vec<_> = (0..count as i64).map(ScalarValue::Int64).collect();
        let source = RowVector::new(
            input.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &values).unwrap(),
            )],
        )
        .unwrap();
        let fallback = ScalarValue::Utf8("z".repeat(8192));
        let mut lead = window(
            WindowFunc::Lead,
            vec![lit("v"), lit(1_000i64), Expr::Literal(fallback.clone())],
            None,
            None,
            DataType::Utf8,
        );
        lead.partition_by.clear();
        lead.order_by.clear();
        let mut rank = window(WindowFunc::RowNumber, vec![], None, None, DataType::Int64);
        rank.partition_by.clear();
        rank.order_by.clear();
        let exprs = [lead, rank];
        let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
        let pool = MemoryPool::new(192 * 1024);
        let mut competing = MemoryReservation::new(Some(pool.clone()), "CompetingOperator");
        competing.try_grow(72 * 1024).unwrap();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let metrics = OperatorMetrics::new_arc();
        let config = ExecutionConfig {
            batch_size: 256,
            ..Default::default()
        };
        let output = execute_stream(
            BatchStream::from_references(vec![source]),
            input,
            &exprs,
            None,
            schema,
            &config,
            Some(pool.clone()),
            Some(runtime.clone()),
            metrics.clone(),
            None,
            None,
            &|| Ok(()),
        )
        .unwrap();
        let mut seen = 0;
        while let Some(batch) = output.next_batch().unwrap() {
            assert!(batch.num_rows <= 2);
            for row in 0..batch.num_rows {
                assert_eq!(batch.column(0).get_scalar(row), ScalarValue::Int64(seen));
                assert_eq!(batch.column(1).get_scalar(row), fallback);
                seen += 1;
                assert_eq!(batch.column(2).get_scalar(row), ScalarValue::Int64(seen));
            }
        }
        assert_eq!(seen, count as i64);
        assert!(metrics.snapshot().spill_files > 0);
        drop(output);
        assert_eq!(pool.reserved_bytes(), competing.bytes());
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(competing);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(runtime);
        std::fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn spilled_skewed_window_matches_in_memory_frames_and_dynamic_offset() {
        let (input, source) = batches();
        let exprs = [
            window(WindowFunc::Rank, vec![], None, None, DataType::Int64),
            window(WindowFunc::DenseRank, vec![], None, None, DataType::Int64),
            window(
                WindowFunc::Count,
                vec![],
                None,
                Some(col("keep")),
                DataType::Int64,
            ),
            window(
                WindowFunc::Sum,
                vec![col("id")],
                Some(WindowFrame {
                    units: WindowFrameUnits::Rows,
                    start: Bound::Preceding(11),
                    end: Bound::Following(9),
                }),
                Some(col("keep")),
                DataType::Int64,
            ),
            window(
                WindowFunc::Avg,
                vec![col("wide")],
                Some(WindowFrame {
                    units: WindowFrameUnits::Rows,
                    start: Bound::UnboundedPreceding,
                    end: Bound::UnboundedFollowing,
                }),
                None,
                DataType::Float64,
            ),
            window(
                WindowFunc::Lead,
                vec![col("id"), col("delta"), lit(-1i64)],
                None,
                None,
                DataType::Int64,
            ),
            window(
                WindowFunc::Min,
                vec![col("ord")],
                Some(WindowFrame {
                    units: WindowFrameUnits::Rows,
                    start: Bound::CurrentRow,
                    end: Bound::UnboundedFollowing,
                }),
                Some(col("keep")),
                DataType::Float64,
            ),
        ];
        let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
        let config = ExecutionConfig {
            batch_size: 96,
            num_drivers: 1,
            ..Default::default()
        };
        let expected = execute_batches(&source, &input, &exprs, None, &schema, &config).unwrap();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let pool = MemoryPool::new(192 * 1024);
        let metrics = OperatorMetrics::new_arc();
        let output = execute_stream(
            BatchStream::from_references(source.clone()),
            input.clone(),
            &exprs,
            None,
            schema.clone(),
            &config,
            Some(pool.clone()),
            Some(runtime.clone()),
            metrics.clone(),
            None,
            None,
            &|| Ok(()),
        )
        .unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = output.next_batch().unwrap() {
            actual.push(batch);
        }
        assert_eq!(rows(&actual), rows(&expected));
        assert!(metrics.snapshot().spill_files > 0);
        drop(output);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        let check_no_spill = execute_stream(
            BatchStream::from_references(source),
            input,
            &exprs,
            None,
            schema,
            &config,
            Some(pool.clone()),
            None,
            OperatorMetrics::new_arc(),
            None,
            None,
            &|| Ok(()),
        );
        assert_eq!(
            check_no_spill.err().unwrap().code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(pool.reserved_bytes(), 0);
        drop(runtime);
        assert!(std::fs::read_dir(&dir).is_ok_and(|mut dir| dir.next().is_none()));
        std::fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn spilled_window_preserves_rank_peer_prefix_and_fallible_frame_inputs() {
        let (input, source) = batches();
        let mut ranking = [
            window(WindowFunc::Rank, vec![], None, None, DataType::Int64),
            window(WindowFunc::Count, vec![], None, None, DataType::Int64),
        ];
        for expr in &mut ranking {
            expr.partition_by.clear();
        }
        let config = ExecutionConfig {
            batch_size: 96,
            num_drivers: 1,
            ..Default::default()
        };
        let pool = MemoryPool::new(96 * 1024);
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let execute = |exprs: &[WindowExpr], limit| {
            let schema = Arc::new(WindowExpr::stage_schema(exprs, limit, &input).unwrap());
            execute_stream(
                BatchStream::from_references(source.clone()),
                input.clone(),
                exprs,
                limit,
                schema,
                &config,
                Some(pool.clone()),
                Some(runtime.clone()),
                OperatorMetrics::new_arc(),
                None,
                None,
                &|| Ok(()),
            )
        };
        let limit = Some(2);
        let schema = WindowExpr::stage_schema(&ranking, limit, &input).unwrap();
        let expected = execute_batches(&source, &input, &ranking, limit, &schema, &config).unwrap();
        let actual = execute(&ranking, limit).unwrap().into_batches().unwrap();
        assert_eq!(rows(&actual), rows(&expected));
        assert_eq!(pool.reserved_bytes(), 0);

        for (first, limit) in [
            (WindowFunc::RowNumber, None),
            (WindowFunc::Rank, None),
            (WindowFunc::DenseRank, Some(3)),
        ] {
            let mut expressions = vec![window(first, vec![], None, None, DataType::Int64)];
            if first == WindowFunc::Rank {
                expressions.push(window(
                    WindowFunc::DenseRank,
                    vec![],
                    None,
                    None,
                    DataType::Int64,
                ));
            }
            for expr in &mut expressions {
                expr.partition_by.clear();
            }
            let schema = WindowExpr::stage_schema(&expressions, limit, &input).unwrap();
            let expected =
                execute_batches(&source, &input, &expressions, limit, &schema, &config).unwrap();
            let actual = execute(&expressions, limit)
                .unwrap()
                .into_batches()
                .unwrap();
            assert_eq!(rows(&actual), rows(&expected));
            assert_eq!(pool.reserved_bytes(), 0);
        }
        let mut aggregate = window(
            WindowFunc::Sum,
            vec![Expr::BinaryExpr {
                left: Box::new(lit(1i64)),
                op: goose_ir::BinaryOp::IntDiv,
                right: Box::new(goose_ir::col_typed(None, "id", DataType::Int64)),
                data_type: DataType::Int64,
            }],
            Some(WindowFrame {
                units: WindowFrameUnits::Rows,
                start: Bound::Following(1),
                end: Bound::Following(1),
            }),
            None,
            DataType::Int64,
        );
        aggregate.partition_by.clear();
        aggregate.order_by = vec![SortExpr::new(col("id"), true, false)];
        let error = execute(&[aggregate.clone()], None).err().unwrap();
        assert_eq!(error.code, ErrorCode::DivisionByZero);
        assert_eq!(pool.reserved_bytes(), 0);
        aggregate.filter = Some(Box::new(col("keep")));
        let result = execute(&[aggregate], None).unwrap().into_batches().unwrap();
        assert_eq!(
            result.iter().map(RowVector::active_rows).sum::<usize>(),
            3072
        );
        assert_eq!(pool.reserved_bytes(), 0);
        drop(runtime);
        assert!(std::fs::read_dir(&dir).is_ok_and(|mut dir| dir.next().is_none()));
        std::fs::remove_dir(dir).unwrap();
    }

    // Ensure the operator does not require filesystem capabilities beyond the
    // abstract spill runtime when there is no input.
    struct EmptyRuntime;

    impl SpillRuntime for EmptyRuntime {
        fn create_spill_file(&self, _: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
            panic!("empty input cannot spill")
        }

        fn bytes_spilled(&self) -> u64 {
            0
        }

        fn files_created(&self) -> u64 {
            0
        }
    }

    #[test]
    fn empty_window_does_not_open_a_spill_file() {
        let output = execute_stream(
            BatchStream::default(),
            Arc::new(Schema::empty()),
            &[],
            None,
            Arc::new(Schema::empty()),
            &ExecutionConfig::default(),
            Some(MemoryPool::new(0)),
            Some(Arc::new(EmptyRuntime)),
            OperatorMetrics::new_arc(),
            None,
            None,
            &|| Ok(()),
        )
        .unwrap();
        assert!(output.next_batch().unwrap().is_none());
    }

    #[test]
    fn shared_dictionary_input_batches_deduplicate_label_slab_charge() {
        let label_count = 4_096usize;
        let labels = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..label_count)
                    .map(|i| {
                        ScalarValue::Utf8(format!(
                            "shared_dictionary_product_label_payload_{i:06}_padding_0123456789"
                        ))
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
            Field::new("metric", DataType::Int64, false),
        ]));
        let num_batches = 32usize;
        let rows_per_batch = 64usize;
        let pool = MemoryPool::new(2 << 20);
        let mut upstream = SpillableBatchBuffer::new(
            Some(pool.clone()),
            None,
            OperatorMetrics::new_arc(),
            "RollupOutput",
        );
        let mut source = Vec::with_capacity(num_batches);
        let mut naive_sum = 0usize;
        for b in 0..num_batches {
            let grps: Vec<_> = (0..rows_per_batch)
                .map(|r| ScalarValue::Int64(((b * rows_per_batch + r) % 4) as i64))
                .collect();
            let indices: Vec<u32> = (0..rows_per_batch)
                .map(|r| ((b * rows_per_batch + r) % label_count) as u32)
                .collect();
            let metrics: Vec<_> = (0..rows_per_batch)
                .map(|r| ScalarValue::Int64((b * rows_per_batch + r) as i64))
                .collect();
            let batch = RowVector::new(
                Arc::clone(&input_schema),
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Int64, &grps).unwrap()),
                    Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                        indices: goose_vector::AlignedBuffer::from_slice(&indices),
                        values: Arc::clone(&labels),
                        nulls: None,
                    })),
                    Arc::new(Vector::from_scalars(&DataType::Int64, &metrics).unwrap()),
                ],
            )
            .unwrap();
            naive_sum += batch.approx_memory_bytes();
            upstream.push(batch.clone()).unwrap();
            source.push(batch);
        }
        // Without shared-slab deduplication, 32 batches x ~320 KiB labels exceeds 8 MiB
        // and would spuriously trigger spilling inside a 2 MiB pool.
        assert!(naive_sum > pool.limit_bytes() * 4);
        let stream = upstream.finish().unwrap();
        let exprs = vec![WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: vec![col("grp")],
            order_by: vec![SortExpr::new(col("metric"), false, false)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            output_name: "rk".into(),
        }];
        let limit = Some(10);
        let out_schema = Arc::new(WindowExpr::stage_schema(&exprs, limit, &input_schema).unwrap());
        let config = ExecutionConfig::default().with_num_drivers(2);
        let actual = execute_stream(
            stream,
            Arc::clone(&input_schema),
            &exprs,
            limit,
            Arc::clone(&out_schema),
            &config,
            Some(pool.clone()),
            Some(Arc::new(EmptyRuntime)),
            OperatorMetrics::new_arc(),
            None,
            None,
            &|| Ok(()),
        )
        .unwrap()
        .into_batches()
        .unwrap();
        let expected =
            execute_batches(&source, &input_schema, &exprs, limit, &out_schema, &config).unwrap();
        let mut actual_rows: Vec<_> = actual
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
            .collect();
        let mut expected_rows: Vec<_> = expected
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
            .collect();
        actual_rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        expected_rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        assert_eq!(actual_rows, expected_rows);
        assert!(
            pool.peak_bytes() < pool.limit_bytes(),
            "peak={} limit={}",
            pool.peak_bytes(),
            pool.limit_bytes()
        );
        drop(actual);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn dropping_first_batch_or_compacting_prefix_keeps_shared_slab_charged() {
        let label_count = 4_096usize;
        let labels = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..label_count)
                    .map(|i| {
                        ScalarValue::Utf8(format!(
                            "shared_slab_survivor_payload_{i:06}_padding_0123456789abcdef"
                        ))
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        let mut slab_bytes = 0usize;
        labels.visit_allocations(&mut |_, bytes| slab_bytes += bytes);
        assert!(slab_bytes > 200 * 1024);

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
            Field::new("metric", DataType::Int64, false),
        ]));
        let mk_batch = |metric_base: i64| {
            let rows = 64usize;
            let grps = vec![ScalarValue::Int64(0); rows];
            let indices: Vec<u32> = (0..rows).map(|r| (r % label_count) as u32).collect();
            let metrics: Vec<_> = (0..rows)
                .map(|r| ScalarValue::Int64(metric_base + r as i64))
                .collect();
            RowVector::new(
                Arc::clone(&input_schema),
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Int64, &grps).unwrap()),
                    Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                        indices: goose_vector::AlignedBuffer::from_slice(&indices),
                        values: Arc::clone(&labels),
                        nulls: None,
                    })),
                    Arc::new(Vector::from_scalars(&DataType::Int64, &metrics).unwrap()),
                ],
            )
            .unwrap()
        };

        // 1. Dropping earlier batches and their reservations while later batches still hold the
        //    shared `Arc` slab must keep `pool.reserved_bytes() >= slab_bytes` until the very last
        //    surviving owner drops.
        let pool = MemoryPool::new(4 << 20);
        let mut batches = vec![mk_batch(0), mk_batch(1_000), mk_batch(2_000)];
        let mut charges: Vec<MemoryReservation> = batches
            .iter()
            .map(|b| charge_batch(b, Some(pool.clone()), "WindowExec", None).unwrap())
            .collect();
        let charged_all = pool.reserved_bytes();
        assert!(charged_all >= slab_bytes);
        assert!(charged_all < slab_bytes * 2);
        assert_eq!(Arc::strong_count(&labels), 4); // test local + 3 batches

        batches.remove(0);
        charges.remove(0);
        assert_eq!(Arc::strong_count(&labels), 3);
        assert!(
            pool.reserved_bytes() >= slab_bytes,
            "dropping batch 0 must not release shared slab held by surviving batches: reserved={} slab={}",
            pool.reserved_bytes(),
            slab_bytes
        );

        batches.remove(0);
        charges.remove(0);
        assert_eq!(Arc::strong_count(&labels), 2);
        assert!(
            pool.reserved_bytes() >= slab_bytes,
            "dropping batch 1 must not release shared slab held by final surviving batch: reserved={} slab={}",
            pool.reserved_bytes(),
            slab_bytes
        );

        // 2. Running `compact_prefix` on both a single batch (where `take` may retain `labels`) and
        //    multiple batches (where `RowVector::concat` materializes the surviving rows into fresh
        //    flat strings and releases `labels`): whenever any surviving batch still holds `labels`
        //    (`strong_count > 1`), both `pool.reserved_bytes()` and `buffered_bytes` must stay >=
        //    `slab_bytes`; when all references are released (`strong_count == 1`), reservation
        //    tracks the materialized survivors accurately.
        let exprs = vec![WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: vec![col("grp")],
            order_by: vec![SortExpr::new(col("metric"), false, false)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            output_name: "rk".into(),
        }];
        let out_schema =
            Arc::new(WindowExpr::stage_schema(&exprs, Some(4), &input_schema).unwrap());
        let config = ExecutionConfig::default().with_num_drivers(2);
        let check = || Ok(());
        let stage = WindowStage {
            input_schema: Arc::clone(&input_schema),
            exprs: &exprs,
            limit: Some(4),
            schema: out_schema,
            config: &config,
            pool: Some(pool.clone()),
            runtime: None,
            metrics: OperatorMetrics::new_arc(),
            post_filter: None,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &check,
        };

        let mut single_seen = TableSet::default();
        let mut single_bytes: usize = batches
            .iter()
            .map(|b| batch_unique_bytes(b, &mut single_seen))
            .sum();
        assert!(stage
            .compact_prefix(
                &mut batches,
                &mut charges,
                &mut single_seen,
                &mut single_bytes,
                4,
                WindowFunc::Rank,
            )
            .unwrap());
        assert_eq!(batches.iter().map(RowVector::active_rows).sum::<usize>(), 4);
        if Arc::strong_count(&labels) > 1 {
            assert!(
                pool.reserved_bytes() >= slab_bytes && single_bytes >= slab_bytes,
                "retained dictionary slab must remain charged: reserved={} buffered={} slab={}",
                pool.reserved_bytes(),
                single_bytes,
                slab_bytes
            );
        } else {
            assert!(pool.reserved_bytes() >= single_bytes);
        }
        drop(charges);
        drop(batches);
        assert_eq!(Arc::strong_count(&labels), 1);
        assert_eq!(pool.reserved_bytes(), 0);

        let mut multi_batches = vec![mk_batch(1_000), mk_batch(2_000)];
        let mut multi_charges: Vec<_> = multi_batches
            .iter()
            .map(|b| charge_batch(b, Some(pool.clone()), "WindowExec", None).unwrap())
            .collect();
        let mut seen = TableSet::default();
        let mut buffered_bytes: usize = multi_batches
            .iter()
            .map(|b| batch_unique_bytes(b, &mut seen))
            .sum();
        assert!(stage
            .compact_prefix(
                &mut multi_batches,
                &mut multi_charges,
                &mut seen,
                &mut buffered_bytes,
                4,
                WindowFunc::Rank,
            )
            .unwrap());
        assert_eq!(
            multi_batches
                .iter()
                .map(RowVector::active_rows)
                .sum::<usize>(),
            4
        );
        if Arc::strong_count(&labels) > 1 {
            assert!(pool.reserved_bytes() >= slab_bytes && buffered_bytes >= slab_bytes);
        } else {
            assert!(pool.reserved_bytes() >= buffered_bytes);
        }
        drop(multi_charges);
        drop(multi_batches);
        assert_eq!(Arc::strong_count(&labels), 1);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn fused_post_filter_matches_exact_rows_and_preserves_metrics_in_memory_and_spill() {
        use goose_ir::BinaryOp;
        use goose_ir::Field;

        let input = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Int64, false),
            Field::new("o", DataType::Int64, false),
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]));
        let mut exprs = vec![
            window(
                WindowFunc::Max,
                vec![col("a")],
                Some(WindowFrame {
                    units: WindowFrameUnits::Rows,
                    start: Bound::UnboundedPreceding,
                    end: Bound::CurrentRow,
                }),
                None,
                DataType::Int64,
            ),
            window(
                WindowFunc::Max,
                vec![col("b")],
                Some(WindowFrame {
                    units: WindowFrameUnits::Rows,
                    start: Bound::UnboundedPreceding,
                    end: Bound::CurrentRow,
                }),
                None,
                DataType::Int64,
            ),
        ];
        exprs[0].output_name = "max_a".to_string();
        exprs[1].output_name = "max_b".to_string();
        for e in &mut exprs {
            e.partition_by = vec![col("p")];
            e.order_by = vec![SortExpr::new(col("o"), false, false)];
        }
        let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
        let w0 = schema.field(4).name.clone();
        let w1 = schema.field(5).name.clone();
        let pred = goose_ir::binary(col(&w0), BinaryOp::Gt, col(&w1));

        let mut batches = Vec::new();
        for chunk in 0..4 {
            let mut p = Vec::new();
            let mut o = Vec::new();
            let mut a = Vec::new();
            let mut b = Vec::new();
            for i in 0..256i64 {
                let row = chunk * 256 + i;
                p.push(ScalarValue::Int64(row % 16));
                o.push(ScalarValue::Int64(row));
                // Only every 32nd row has a > b in running max.
                a.push(ScalarValue::Int64(if row % 32 == 0 { row * 2 } else { 1 }));
                b.push(ScalarValue::Int64(row));
            }
            batches.push(
                RowVector::new(
                    input.clone(),
                    vec![
                        Arc::new(Vector::from_scalars(&DataType::Int64, &p).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int64, &o).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int64, &a).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int64, &b).unwrap()),
                    ],
                )
                .unwrap(),
            );
        }

        let config = ExecutionConfig {
            batch_size: 128,
            ..ExecutionConfig::default().with_num_drivers(2)
        };
        let baseline = execute_batches(&batches, &input, &exprs, None, &schema, &config).unwrap();
        let expected_filter = FilterOp {
            predicate: pred.clone(),
            compaction_threshold: 0.5,
            metrics: OperatorMetrics::new_arc(),
        };
        assert!(expected_filter.can_filter_final_groups(&schema));
        let mut expected_batches = Vec::new();
        for b in baseline {
            if let Some(f) = expected_filter.process(b).unwrap() {
                expected_batches.push(f);
            }
        }
        let expected_rows = rows(&expected_batches);
        assert!(!expected_rows.is_empty());
        assert!(expected_rows.len() < 1024);

        // 1. In-memory fused post_filter.
        let win_metrics = OperatorMetrics::new_arc();
        let filter_op = FilterOp {
            predicate: pred.clone(),
            compaction_threshold: 0.5,
            metrics: OperatorMetrics::new_arc(),
        };
        let mut buf = SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "in");
        for b in &batches {
            buf.push(b.clone()).unwrap();
        }
        let out_stream = execute_stream_filtered(
            buf.finish().unwrap(),
            input.clone(),
            &exprs,
            None,
            schema.clone(),
            &config,
            None,
            None,
            win_metrics.clone(),
            Some(&filter_op),
            None,
            None,
            &|| Ok(()),
        )
        .unwrap();
        let mut actual_inmem = Vec::new();
        while let Some(b) = out_stream.next_batch().unwrap() {
            actual_inmem.push(b);
        }
        assert_eq!(rows(&actual_inmem), expected_rows);
        assert_eq!(win_metrics.snapshot().rows_out, 1024);
        assert_eq!(filter_op.metrics.snapshot().rows_in, 1024);
        assert_eq!(
            filter_op.metrics.snapshot().rows_out,
            expected_rows.len() as u64
        );

        // 2. Forced-spill fused post_filter (tight 64 KiB pool).
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let pool = MemoryPool::new(64 * 1024);
        let win_metrics_spill = OperatorMetrics::new_arc();
        let filter_op_spill = FilterOp {
            predicate: pred,
            compaction_threshold: 0.5,
            metrics: OperatorMetrics::new_arc(),
        };
        let mut buf = SpillableBatchBuffer::new(
            Some(pool.clone()),
            Some(runtime.clone()),
            OperatorMetrics::new_arc(),
            "in_spill",
        );
        for b in &batches {
            buf.push(b.clone()).unwrap();
        }
        let out_stream = execute_stream_filtered(
            buf.finish().unwrap(),
            input,
            &exprs,
            None,
            schema,
            &config,
            Some(pool.clone()),
            Some(runtime.clone()),
            win_metrics_spill.clone(),
            Some(&filter_op_spill),
            None,
            None,
            &|| Ok(()),
        )
        .unwrap();
        let mut actual_spill = Vec::new();
        while let Some(b) = out_stream.next_batch().unwrap() {
            actual_spill.push(b);
        }
        drop(out_stream);
        assert_eq!(rows(&actual_spill), expected_rows);
        assert_eq!(win_metrics_spill.snapshot().rows_out, 1024);
        assert_eq!(filter_op_spill.metrics.snapshot().rows_in, 1024);
        assert_eq!(
            filter_op_spill.metrics.snapshot().rows_out,
            expected_rows.len() as u64
        );
        assert_eq!(pool.reserved_bytes(), 0);
        drop(runtime);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn bounded_pool_compact_rank_never_silently_drops_input_on_oom() {
        let n = 2_048usize;
        let labels = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..4usize)
                    .map(|i| ScalarValue::Utf8(format!("p{i}_{}", "x".repeat(2_000))))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        let indices: Vec<u32> = (0..n).map(|r| (r % 4) as u32).collect();
        let ord_vals: Vec<ScalarValue> = (0..n).map(|r| ScalarValue::Int64(r as i64)).collect();
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("part", DataType::Utf8, false),
            Field::new("ord", DataType::Int64, false),
        ]));
        let batch = RowVector::new(
            Arc::clone(&input_schema),
            vec![
                Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                    indices: goose_vector::AlignedBuffer::from_slice(&indices),
                    values: Arc::clone(&labels),
                    nulls: None,
                })),
                Arc::new(Vector::from_scalars(&DataType::Int64, &ord_vals).unwrap()),
            ],
        )
        .unwrap();
        let exprs = vec![WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: vec![col("part")],
            order_by: vec![SortExpr {
                expr: col("ord"),
                asc: true,
                nulls_first: false,
            }],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            output_name: "rk".into(),
        }];
        let out_schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input_schema).unwrap());
        let config = ExecutionConfig::default().with_num_drivers(2);

        let collect_rows = |stream: BatchStream| -> Vec<(String, i64, i64)> {
            let mut out = Vec::new();
            while let Some(b) = stream.next_batch().unwrap() {
                let b = b.compact();
                for r in 0..b.num_rows {
                    let ScalarValue::Utf8(p) = b.column(0).get_scalar(r) else {
                        panic!("expected Utf8 part");
                    };
                    let ScalarValue::Int64(o) = b.column(1).get_scalar(r) else {
                        panic!("expected Int64 ord");
                    };
                    let ScalarValue::Int64(rk) = b.column(2).get_scalar(r) else {
                        panic!("expected Int64 rk");
                    };
                    out.push((p, o, rk));
                }
            }
            out.sort();
            out
        };

        // Reference result under unbounded pool.
        let mut ref_buf =
            SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "ref_in");
        ref_buf.push(batch.clone()).unwrap();
        let ref_stream = execute_stream(
            ref_buf.finish().unwrap(),
            Arc::clone(&input_schema),
            &exprs,
            None,
            Arc::clone(&out_schema),
            &config,
            None,
            None,
            OperatorMetrics::new_arc(),
            None,
            None,
            &|| Ok(()),
        )
        .unwrap();
        let expected = collect_rows(ref_stream);
        assert_eq!(expected.len(), n);

        // Sweep bounded pool budgets (no spill runtime) across the window between
        // `work_bytes` admission and post-`concat_batches` `charge_vector` OOM so that
        // any failure after `drop_input_early` would have cleared `buffered` is exercised.
        // Every budget must either produce exact `expected` rows or return
        // `MemoryLimitExceeded` — NEVER silently return 0 rows.
        let mut saw_oom_or_fallback = false;
        for kib in [128, 256, 320, 352, 368, 384, 400, 416, 448, 512] {
            let pool = MemoryPool::new(kib * 1024);
            let mut buf = SpillableBatchBuffer::new(
                Some(pool.clone()),
                None,
                OperatorMetrics::new_arc(),
                "bounded_in",
            );
            buf.push(batch.clone()).unwrap();
            let res = execute_stream(
                buf.finish().unwrap(),
                Arc::clone(&input_schema),
                &exprs,
                None,
                Arc::clone(&out_schema),
                &config,
                Some(pool.clone()),
                None,
                OperatorMetrics::new_arc(),
                None,
                None,
                &|| Ok(()),
            );
            match res {
                Ok(stream) => {
                    let got = collect_rows(stream);
                    assert_eq!(
                        got.len(),
                        expected.len(),
                        "bounded-pool ({kib} KiB) compact_rank returned wrong row count"
                    );
                    assert!(
                        got == expected,
                        "bounded-pool ({kib} KiB) compact_rank returned mismatched rows"
                    );
                }
                Err(err) => {
                    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
                    saw_oom_or_fallback = true;
                }
            }
            assert_eq!(pool.reserved_bytes(), 0);
        }
        assert!(
            saw_oom_or_fallback,
            "sweep must exercise MemoryLimitExceeded"
        );
    }
}
