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

//! Disk run partitioning, slice materialization, and streaming external sort for window spills.

use super::*;

// A borrowed slice can retain the entire upstream slab. Bound its decoded
// volume before gathering an independent chunk for the spill file or sorter.
pub(super) fn spill_slices(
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

pub(super) fn materialize_slice(slice: &RowVector) -> exn::Result<RowVector, ExecError> {
    let indices = slice.selection.as_ref().map_or_else(
        || (0..slice.num_rows).map(|i| i as u32).collect(),
        |selection| selection.to_indices(),
    );
    materialize_rows(slice, &indices)
}

pub(super) fn materialize_rows(
    slice: &RowVector,
    indices: &[u32],
) -> exn::Result<RowVector, ExecError> {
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

pub(super) struct SpillRun {
    pub(super) reader: Box<dyn SpillFileReader>,
    pub(super) rows: usize,
    pub(super) bytes: usize,
}

impl SpillRun {
    // Scratch for grouping, evaluated arguments and output scales with both
    // the decoded input and the number of rows.
    pub(super) fn working_bytes(&self, stage: &WindowStage<'_>) -> usize {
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

pub(super) struct RunWriter<'a> {
    writer: Box<dyn SpillFileWriter>,
    stage: &'a WindowStage<'a>,
    pub(super) rows: usize,
    bytes: usize,
}

impl<'a> RunWriter<'a> {
    pub(super) fn new(stage: &'a WindowStage<'a>, tag: &str) -> exn::Result<Self, ExecError> {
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

    pub(super) fn write(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        if batch.active_rows() != 0 {
            self.stage.check()?;
            let bytes = self.writer.write_batch(batch).map_err(ExecError::from_io)?;
            self.stage.metrics.add_spilled_bytes(bytes);
            self.rows = self.rows.saturating_add(batch.active_rows());
            self.bytes = self.bytes.saturating_add(batch.approx_memory_bytes());
        }
        Ok(())
    }

    pub(super) fn finish(self) -> exn::Result<SpillRun, ExecError> {
        Ok(SpillRun {
            reader: self.writer.finish().map_err(ExecError::from_io)?,
            rows: self.rows,
            bytes: self.bytes,
        })
    }
}

pub(super) struct WindowPartitionWriters<'a> {
    stage: &'a WindowStage<'a>,
    writers: Vec<Mutex<Option<RunWriter<'a>>>>,
    first_hash: Option<u64>,
    mixed_hashes: bool,
}

impl<'a> WindowPartitionWriters<'a> {
    pub(super) fn new(stage: &'a WindowStage<'a>) -> Self {
        Self {
            stage,
            writers: (0..stage.config.num_drivers.clamp(8, 64).next_power_of_two())
                .map(|_| Mutex::new(None))
                .collect(),
            first_hash: None,
            mixed_hashes: false,
        }
    }

    pub(super) fn ingest(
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

    pub(super) fn ingest_charged(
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

    pub(super) fn finish(self) -> exn::Result<(Vec<SpillRun>, bool), ExecError> {
        let parts = self
            .writers
            .into_iter()
            .filter_map(Mutex::into_inner)
            .map(RunWriter::finish)
            .collect::<exn::Result<Vec<_>, _>>()?;
        Ok((parts, self.mixed_hashes))
    }
}

pub(super) struct IndexedRun {
    pub(super) run: SpillRun,
    pub(super) ends: Vec<usize>,
    _memory: MemoryReservation,
}

pub(super) fn sort_spill_reader_streaming(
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
pub(super) fn validate_fallible_inputs(
    exprs: &[WindowExpr],
    batch: &RowVector,
) -> exn::Result<(), ExecError> {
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
