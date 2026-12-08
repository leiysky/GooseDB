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

use std::io::Write;
use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use goose_vector::RowVector;
use goose_vector::SinkEncodeTask;
use parking_lot::Condvar;
use parking_lot::Mutex;
use parquet::arrow::arrow_writer::compute_leaves;
use parquet::arrow::arrow_writer::ArrowColumnChunk;
use parquet::arrow::arrow_writer::ArrowRowGroupWriterFactory;
use parquet::file::writer::SerializedFileWriter;

use super::*;
use crate::local_io::AdmittedFile;

pub(super) enum Output {
    File(AdmittedFile),
    Memory(Vec<u8>),
}

enum GroupFile {
    File(SerializedFileWriter<AdmittedFile>),
    Memory(SerializedFileWriter<Vec<u8>>),
}

fn append<W: Write + Send>(
    file: &mut SerializedFileWriter<W>,
    columns: Vec<ArrowColumnChunk>,
) -> parquet::errors::Result<()> {
    let mut group = file.next_row_group()?;
    for column in columns {
        column.append_to_row_group(&mut group)?;
    }
    group.close()?;
    Ok(())
}

fn parquet_error(error: parquet::errors::ParquetError) -> IoError {
    crate::parquet_writer::storage_error(&error).unwrap_or_else(|| {
        IoError::data_corruption(format!("Parquet row group write failed: {error}"))
    })
}

struct OrderedOutput {
    file: GroupFile,
    next: usize,
    failed: bool,
}

struct GroupCommit {
    state: Mutex<OrderedOutput>,
    ready: Condvar,
}

struct Ticket {
    commit: Arc<GroupCommit>,
    index: usize,
    complete: bool,
}

// A failed or abandoned producer must wake later producers waiting for its ordinal.
impl Drop for Ticket {
    fn drop(&mut self) {
        if !self.complete {
            self.commit.state.lock().failed = true;
            self.commit.ready.notify_all();
        }
    }
}

impl Ticket {
    fn append(&mut self, chunks: Vec<ArrowColumnChunk>) -> exn::Result<(), IoError> {
        let mut state = self.commit.state.lock();
        self.commit
            .ready
            .wait_while(&mut state, |s| !s.failed && s.next != self.index);
        if state.failed {
            exn::bail!(IoError::data_corruption(
                "An earlier Parquet row group failed"
            ));
        }
        match &mut state.file {
            GroupFile::File(f) => append(f, chunks),
            GroupFile::Memory(f) => append(f, chunks),
        }
        .map_err(parquet_error)?;
        state.next += 1;
        self.index += 1;
        self.commit.ready.notify_all();
        Ok(())
    }
}

pub(super) struct ParallelGroups {
    schema: Arc<ArrowSchema>,
    factory: Arc<ArrowRowGroupWriterFactory>,
    commit: Arc<GroupCommit>,
    assigned: usize,
    rows_per_group: usize,
}

impl ParallelGroups {
    fn new(
        schema: Arc<ArrowSchema>,
        writer: ActiveAdaptiveArrowWriter,
        rows_per_group: usize,
    ) -> exn::Result<Self, IoError> {
        let (file, factory) = match writer {
            ActiveAdaptiveArrowWriter::File(w) => {
                let (w, f) = w.into_serialized_writer().map_err(parquet_error)?;
                (GroupFile::File(w), f)
            }
            ActiveAdaptiveArrowWriter::Memory(w) => {
                let (w, f) = w.into_serialized_writer().map_err(parquet_error)?;
                (GroupFile::Memory(w), f)
            }
        };
        Ok(Self {
            schema,
            factory: Arc::new(factory),
            commit: Arc::new(GroupCommit {
                state: Mutex::new(OrderedOutput {
                    file,
                    next: 0,
                    failed: false,
                }),
                ready: Condvar::new(),
            }),
            assigned: 0,
            rows_per_group,
        })
    }

    fn task(&mut self, batches: Vec<RowVector>, rows: usize) -> SinkEncodeTask {
        let mut ticket = Ticket {
            commit: self.commit.clone(),
            index: self.assigned,
            complete: false,
        };
        let schema = self.schema.clone();
        let factory = self.factory.clone();
        let limit = self.rows_per_group;
        self.assigned += rows.div_ceil(limit);
        Box::new(move || {
            let mut batches = batches.iter().map(|b| to_record_batch(&schema, b));
            let mut current = batches.next().transpose()?;
            let mut offset = 0;
            while current.is_some() {
                let mut writers = factory
                    .create_column_writers(ticket.index)
                    .map_err(parquet_error)?;
                let mut remaining = limit;
                while let Some(batch) = &current {
                    let count = remaining.min(batch.num_rows() - offset);
                    let part = batch.slice(offset, count);
                    let mut columns = writers.iter_mut();
                    for (field, array) in schema.fields.iter().zip(part.columns()) {
                        for leaf in compute_leaves(field, array).map_err(parquet_error)? {
                            let writer = columns
                                .next()
                                .ok_or_else(|| IoError::internal("Parquet leaf count mismatch"))?;
                            writer.write(&leaf).map_err(parquet_error)?;
                        }
                    }
                    offset += count;
                    remaining -= count;
                    if offset == batch.num_rows() {
                        current = batches.next().transpose()?;
                        offset = 0;
                    }
                    if remaining == 0 {
                        break;
                    }
                }
                let chunks = writers
                    .into_iter()
                    .map(|w| w.close())
                    .collect::<parquet::errors::Result<Vec<_>>>()
                    .map_err(parquet_error)?;
                ticket.append(chunks)?;
            }
            ticket.complete = true;
            drop(ticket);
            Ok(())
        })
    }
}

impl AdaptiveParquetWriter {
    pub(crate) fn prepare_shared_batch(
        &mut self,
        batch: &RowVector,
    ) -> exn::Result<Option<SinkEncodeTask>, IoError> {
        let bytes = estimate_batch_bytes(batch);
        self.total_rows += batch.num_rows as u64;
        self.total_uncomp_est_bytes = self.total_uncomp_est_bytes.saturating_add(bytes as u64);
        self.buffered_rows += batch.num_rows;
        self.buffered_est_bytes = self.buffered_est_bytes.saturating_add(bytes);
        self.buffered_batches.push(batch.clone());
        if self.parallel.is_none() {
            if self.config.row_group_rows_override.is_none() {
                // Expose multiple independent groups even for narrow fixed-width inputs.
                self.plan.chosen_row_group_rows = self
                    .plan
                    .chosen_row_group_rows
                    .min(65_536.max(self.config.min_row_group_rows));
                self.plan.estimated_row_group_bytes = (self.plan.chosen_row_group_rows as u64)
                    .saturating_mul(self.schema.nominal_row_bytes() as u64);
            }
            self.parallel = Some(ParallelGroups::new(
                self.arrow_schema.clone(),
                self.open_writer(self.plan.to_writer_properties()?)?,
                self.plan.chosen_row_group_rows,
            )?);
        }
        let groups = self.parallel.as_mut().expect("initialized");
        if self.buffered_rows < groups.rows_per_group
            && self.buffered_est_bytes < GROUP_BUFFER_MAX_BYTES
        {
            return Ok(None);
        }
        let mut batches = std::mem::take(&mut self.buffered_batches);
        let mut rows = std::mem::take(&mut self.buffered_rows);
        self.buffered_est_bytes = 0;
        // Keep the trailing slice for the next driver, unless byte pressure calls for
        // an early flush. Only the final input batch can cross this boundary in normal use.
        let left = rows % groups.rows_per_group;
        if left > 0 && rows >= groups.rows_per_group {
            let mut remaining = left;
            while remaining > 0 {
                let tail = batches.pop().expect("nonempty buffered group");
                let count = remaining.min(tail.num_rows);
                let split = tail.num_rows - count;
                self.buffered_batches.push(tail.slice(split, count));
                if split > 0 {
                    batches.push(tail.slice(0, split));
                }
                remaining -= count;
            }
            self.buffered_batches.reverse();
            self.buffered_est_bytes = self.buffered_batches.iter().map(estimate_batch_bytes).sum();
            self.buffered_rows = left;
            rows -= left;
        }
        Ok(Some(groups.task(batches, rows)))
    }

    pub(super) fn finish_parallel(&mut self) -> exn::Result<Output, IoError> {
        let mut groups = self.parallel.take().expect("parallel writer initialized");
        if self.buffered_rows > 0 {
            groups.task(
                std::mem::take(&mut self.buffered_batches),
                self.buffered_rows,
            )()?;
        }
        let owned = Arc::try_unwrap(groups.commit)
            .map_err(|_| IoError::internal("Parquet producers still active at finish"))?;
        let state = owned.state.into_inner();
        if state.failed || state.next != groups.assigned {
            exn::bail!(IoError::data_corruption("Incomplete Parquet row groups"));
        }
        match state.file {
            GroupFile::File(f) => f.into_inner().map(Output::File),
            GroupFile::Memory(f) => f.into_inner().map(Output::Memory),
        }
        .map_err(|e| exn::Exn::new(parquet_error(e)))
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_vector::Vector;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;

    fn setup() -> (RowVector, AdaptiveParquetWriter) {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let values = (0..9).map(ScalarValue::Int64).collect::<Vec<_>>();
        let vector = Vector::from_scalars(&DataType::Int64, &values).unwrap();
        let config = AdaptiveEncoderConfig {
            row_group_rows_override: Some(2),
            ..Default::default()
        };
        let writer = AdaptiveParquetWriter::new_in_memory(&schema, config, None).unwrap();
        (
            RowVector::new(schema, vec![Arc::new(vector)]).unwrap(),
            writer,
        )
    }

    #[test]
    fn reverse_start_keeps_row_groups_in_arrival_order() {
        let (batch, mut writer) = setup();
        let first = writer
            .prepare_shared_batch(&batch.slice(0, 5))
            .unwrap()
            .unwrap();
        let second = writer
            .prepare_shared_batch(&batch.slice(5, 4))
            .unwrap()
            .unwrap();
        std::thread::scope(|scope| {
            let later = scope.spawn(second);
            first().unwrap();
            later.join().unwrap().unwrap();
        });
        let (bytes, summary) = writer.finish_to_vec().unwrap();
        assert_eq!(summary.rows_written, 9);
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(reader.metadata().num_row_groups(), 5);
        let mut actual = Vec::new();
        for rb in reader.build().unwrap() {
            let rb = rb.unwrap();
            let col = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            actual.extend_from_slice(col.values());
        }
        assert_eq!(actual, (0..9).collect::<Vec<_>>());
    }

    #[test]
    fn abandoned_group_wakes_later_writers_and_blocks_publication() {
        let (batch, mut writer) = setup();
        let first = writer
            .prepare_shared_batch(&batch.slice(0, 2))
            .unwrap()
            .unwrap();
        let second = writer
            .prepare_shared_batch(&batch.slice(2, 2))
            .unwrap()
            .unwrap();
        std::thread::scope(|scope| {
            let later = scope.spawn(second);
            drop(first);
            assert!(later.join().unwrap().is_err());
        });
        assert!(writer.finish_to_vec().is_err());
    }
}
