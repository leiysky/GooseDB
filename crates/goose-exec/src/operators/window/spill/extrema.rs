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

//! A moving extremum in a spilled window uses two stacks. Each block can be
//! written to disk, and each entry is pushed and popped at most once per stack.

use super::*;

struct Entry {
    position: usize,
    value: ScalarValue,
    winner: ScalarValue,
}

impl Entry {
    fn bytes(&self) -> usize {
        scalar_bytes(&self.value).saturating_add(scalar_bytes(&self.winner))
    }
}

struct DecodedBlock {
    batch: RowVector,
    remaining: usize,
}

impl DecodedBlock {
    fn position(&self) -> exn::Result<usize, ExecError> {
        let ScalarValue::UInt64(position) = self.batch.columns[0].get_scalar(self.remaining - 1)
        else {
            exn::bail!(ExecError::internal(
                "Window extremum block has invalid row indices"
            ));
        };
        usize::try_from(position)
            .map_err(|_| ExecError::overflow("Window row index overflow").into())
    }
}

struct Stack<'a> {
    stage: &'a WindowStage<'a>,
    schema: Arc<Schema>,
    block_rows: usize,
    blocks: Vec<Box<dyn SpillFileReader>>,
    top_beneath: Option<ScalarValue>,
    entries: Vec<Entry>,
    decoded: Option<DecodedBlock>,
    memory: MemoryReservation,
    metadata: MemoryReservation,
    ordering: Ordering,
    earlier_on_push: bool,
}

impl<'a> Stack<'a> {
    fn new(
        stage: &'a WindowStage<'a>,
        data_type: &DataType,
        block_rows: usize,
        ordering: Ordering,
        earlier_on_push: bool,
    ) -> Self {
        let schema = Arc::new(Schema::new(vec![
            Field::new("row", DataType::UInt64, false),
            Field::new("value", data_type.clone(), false),
            Field::new("winner", data_type.clone(), true),
        ]));
        Self {
            stage,
            schema,
            block_rows,
            blocks: Vec::new(),
            top_beneath: None,
            entries: Vec::new(),
            decoded: None,
            memory: stage.charge(),
            metadata: stage.charge(),
            ordering,
            earlier_on_push,
        }
    }

    fn empty(&self) -> bool {
        self.entries.is_empty() && self.decoded.is_none() && self.blocks.is_empty()
    }

    fn winner(&self) -> Option<&ScalarValue> {
        self.entries
            .last()
            .map(|entry| &entry.winner)
            .or(self.top_beneath.as_ref())
    }

    fn push(&mut self, position: usize, value: ScalarValue) -> exn::Result<(), ExecError> {
        if self.entries.len() == self.block_rows {
            self.flush()?;
        }
        let winner = match self.winner() {
            Some(previous) => {
                let order = value.cmp(previous);
                if order == self.ordering || (self.earlier_on_push && order.is_eq()) {
                    &value
                } else {
                    previous
                }
            }
            None => &value,
        }
        .clone();
        let entry = Entry {
            position,
            value,
            winner,
        };
        // The block's scalar arrays and encoded vectors briefly coexist.
        let bytes = entry.bytes().saturating_mul(3);
        if let Err(error) = self.memory.try_grow(bytes) {
            if error.code != ErrorCode::MemoryLimitExceeded || self.entries.is_empty() {
                return Err(error);
            }
            self.flush()?;
            self.memory.try_grow(bytes)?;
        }
        self.entries.push(entry);
        Ok(())
    }

    fn flush(&mut self) -> exn::Result<(), ExecError> {
        let mut writer = RunWriter::new(self.stage, "window_extremum")?;
        let cols = [
            self.entries
                .iter()
                .map(|entry| ScalarValue::UInt64(entry.position as u64))
                .collect::<Vec<_>>(),
            self.entries
                .iter()
                .map(|entry| entry.value.clone())
                .collect(),
            self.entries
                .iter()
                .map(|entry| entry.winner.clone())
                .collect(),
        ];
        let cols = cols
            .into_iter()
            .zip(&self.schema.fields)
            .map(|(values, field)| {
                Vector::from_scalars(&field.data_type, &values)
                    .map(Arc::new)
                    .map_err(ExecError::from_vector)
            })
            .collect::<exn::Result<Vec<_>, _>>()?;
        writer
            .write(&RowVector::new(self.schema.clone(), cols).map_err(ExecError::from_vector)?)?;
        let reader = writer.finish()?.reader;
        self.top_beneath = self.entries.pop().map(|entry| entry.winner);
        self.entries = Vec::new();
        self.memory
            .try_resize(self.top_beneath.as_ref().map_or(0, scalar_bytes))?;
        self.metadata
            .try_grow(size_of::<Box<dyn SpillFileReader>>() * 4)?;
        self.blocks.push(reader);
        Ok(())
    }

    fn needs_decode(&self) -> bool {
        self.entries.is_empty() && self.decoded.is_none() && !self.blocks.is_empty()
    }

    fn decode_top(&mut self) -> exn::Result<(), ExecError> {
        if self.needs_decode() {
            let block = self.blocks.pop().expect("pending extremum block");
            self.metadata
                .shrink(size_of::<Box<dyn SpillFileReader>>() * 4);
            self.stage.check()?;
            self.top_beneath = None;
            self.memory.clear();
            let batch = block.read_batch(0).map_err(ExecError::from_io)?;
            self.memory.try_grow(batch.approx_memory_bytes())?;
            self.decoded = Some(DecodedBlock {
                remaining: batch.num_rows,
                batch,
            });
        }
        Ok(())
    }

    fn top_position(&mut self) -> exn::Result<Option<usize>, ExecError> {
        self.decode_top()?;
        if let Some(block) = &self.decoded {
            return block.position().map(Some);
        }
        Ok(self.entries.last().map(|entry| entry.position))
    }

    fn top_result(&mut self) -> exn::Result<Option<ScalarValue>, ExecError> {
        self.decode_top()?;
        if let Some(block) = &self.decoded {
            let row = block.remaining - 1;
            return Ok(Some(block.batch.columns[2].get_scalar(row)));
        }
        Ok(self.entries.last().map(|entry| entry.winner.clone()))
    }

    fn pop(&mut self) -> exn::Result<Option<(usize, ScalarValue)>, ExecError> {
        self.decode_top()?;
        if let Some(block) = &mut self.decoded {
            let position = block.position()?;
            block.remaining -= 1;
            let value = block.batch.columns[1].get_scalar(block.remaining);
            if block.remaining == 0 {
                self.decoded = None;
                self.memory.clear();
            }
            return Ok(Some((position, value)));
        }
        Ok(self.entries.pop().map(|entry| {
            self.memory.shrink(entry.bytes().saturating_mul(3));
            (entry.position, entry.value)
        }))
    }
}

/// Amortized constant accumulation for a sliding minimum or maximum. FIFO
/// traversal preserves the first occurrence of equal keys.
pub(super) struct ExtremaQueue<'a> {
    front: Stack<'a>,
    back: Stack<'a>,
    ordering: Ordering,
}

impl<'a> ExtremaQueue<'a> {
    pub(super) fn new(
        stage: &'a WindowStage<'a>,
        data_type: &DataType,
        block_rows: usize,
        ordering: Ordering,
    ) -> Self {
        Self {
            front: Stack::new(stage, data_type, block_rows, ordering, true),
            back: Stack::new(stage, data_type, block_rows, ordering, false),
            ordering,
        }
    }

    fn refill_front(&mut self) -> exn::Result<(), ExecError> {
        if self.front.empty() {
            while !self.back.empty() {
                if self.back.needs_decode() && !self.front.entries.is_empty() {
                    // Reserve room for the next back block before decoding it.
                    self.front.flush()?;
                }
                let (position, value) = self.back.pop()?.expect("nonempty back stack");
                self.front.push(position, value)?;
            }
        }
        Ok(())
    }

    pub(super) fn discard_before(&mut self, position: usize) -> exn::Result<(), ExecError> {
        loop {
            self.refill_front()?;
            if self.front.top_position()?.is_none_or(|row| row >= position) {
                return Ok(());
            }
            self.front.pop()?;
        }
    }

    pub(super) fn push(
        &mut self,
        position: usize,
        value: ScalarValue,
    ) -> exn::Result<(), ExecError> {
        if !value.is_null() {
            self.back.push(position, value)?;
        }
        Ok(())
    }

    pub(super) fn result(&mut self) -> exn::Result<Option<ScalarValue>, ExecError> {
        self.refill_front()?;
        let Some(winner) = self.front.top_result()? else {
            return Ok(None);
        };
        if let Some(other) = self
            .back
            .winner()
            .filter(|other| (*other).cmp(&winner) == self.ordering)
        {
            return Ok(Some(other.clone()));
        }
        Ok(Some(winner))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extremum_stack_releases_entries_before_metadata_and_rotates_one_decoded_block() {
        let pool = MemoryPool::new(32 * 1024);
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let metrics = OperatorMetrics::new_arc();
        let stage = WindowStage {
            input_schema: Arc::new(Schema::new(Vec::new())),
            exprs: &[],
            limit: None,
            post_filter: None,
            schema: Arc::new(Schema::new(Vec::new())),
            config: &ExecutionConfig::default(),
            pool: Some(pool.clone()),
            runtime: Some(runtime.clone()),
            metrics: metrics.clone(),
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &|| Ok(()),
        };
        let mut queue = ExtremaQueue::new(&stage, &DataType::Utf8, 16, Ordering::Less);
        let value = |row: usize| ScalarValue::Utf8(format!("{row:03}{}", "z".repeat(700)));
        for row in 0..6 {
            queue.push(row, value(row)).unwrap();
        }
        let mut saturate = stage.charge();
        saturate.try_grow(stage.available()).unwrap();
        assert_eq!(stage.available(), 0);
        queue.back.flush().unwrap();
        drop(saturate);
        for row in 6..71 {
            queue.push(row, value(row)).unwrap();
        }
        for row in 0..71 {
            queue.discard_before(row).unwrap();
            assert_eq!(queue.result().unwrap(), Some(value(row)));
        }
        queue.discard_before(71).unwrap();
        assert_eq!(queue.result().unwrap(), None);
        assert!(metrics.snapshot().spill_files > 2);
        drop(queue);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(stage);
        drop(runtime);
        std::fs::remove_dir(dir).unwrap();
    }
}
