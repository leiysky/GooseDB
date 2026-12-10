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

//! Charged batch queues for execution breakers and their downstream drivers.

use std::collections::VecDeque;
use std::mem::size_of;
use std::sync::Arc;

use goose_ir::hash::TableSet;
use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
use parking_lot::Mutex;
use parking_lot::RwLock;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::metrics::OperatorMetrics;

struct BufferedBatch {
    batch: RowVector,
    reservation: Option<MemoryReservation>,
}

pub(crate) type CheckCancelled<'a> = &'a dyn Fn() -> exn::Result<(), ExecError>;
type PullBatch =
    Box<dyn FnMut(CheckCancelled<'_>) -> exn::Result<Option<RowVector>, ExecError> + Send>;
type SharedPullBatch =
    Arc<dyn Fn(CheckCancelled<'_>) -> exn::Result<Option<RowVector>, ExecError> + Send + Sync>;

enum Segment {
    Memory(VecDeque<BufferedBatch>),
    Pull(Mutex<PullBatch>),
    SharedPull(SharedPullBatch),
    Indexed(BatchCursor),
}

#[derive(Clone)]
enum BatchBacking {
    Resident(Arc<VecDeque<BufferedBatch>>),
    Disk(Arc<dyn SpillFileReader>),
}

#[derive(Clone)]
struct BatchCursor {
    backing: BatchBacking,
    // A shared reader owns its decoded frame even when the consumer only borrows input.
    replay_pool: Option<Arc<MemoryPool>>,
    next: usize,
}

impl BatchCursor {
    fn end(&self) -> usize {
        match &self.backing {
            BatchBacking::Resident(batches) => batches.len(),
            BatchBacking::Disk(input) => input.num_batches(),
        }
    }

    fn read(
        &self,
        index: usize,
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
    ) -> exn::Result<BufferedBatch, ExecError> {
        let pool = pool.or_else(|| self.replay_pool.clone());
        let mut decode = MemoryReservation::new(pool.clone(), label);
        let batch = match &self.backing {
            BatchBacking::Resident(batches) => batches[index].batch.clone(),
            BatchBacking::Disk(reader) => {
                if let Some(bytes) = pool.as_ref().and_then(|_| reader.read_working_bytes(index)) {
                    decode.try_grow(bytes)?;
                }
                reader.read_batch(index).map_err(ExecError::from_io)?
            }
        };
        let reservation = charge_batch(&batch, pool, label, Some(&mut decode))?;
        Ok(BufferedBatch {
            batch,
            reservation: Some(reservation),
        })
    }
}

/// Immutable CTE output. Each reference owns only its cursors and schema.
/// Resident slots retain their original pool reservations and disk extents are shared.
pub(crate) struct ReplayableBatches {
    parts: Vec<BatchCursor>,
    rows: usize,
    batches: usize,
}

impl ReplayableBatches {
    pub(crate) fn num_rows(&self) -> usize {
        self.rows
    }

    pub(crate) fn reader(&self, schema: Arc<Schema>) -> BatchStream {
        BatchStream {
            segments: RwLock::new(
                self.parts
                    .iter()
                    .cloned()
                    .map(|c| (Segment::Indexed(c), None))
                    .collect(),
            ),
            batches: self.batches,
            rows: self.rows,
            schema: Some(schema),
        }
    }
}

/// Driver-safe queue. Reservations are owned by occupied memory slots and remain live
/// when streams are concatenated. The lock covers claiming an index, never reading it.
#[derive(Default)]
pub(crate) struct BatchStream {
    segments: RwLock<VecDeque<(Segment, Option<Arc<Schema>>)>>,
    batches: usize,
    rows: usize,
    schema: Option<Arc<Schema>>,
}

impl BatchStream {
    pub(crate) fn concat(streams: impl IntoIterator<Item = Self>) -> Self {
        let mut segments = VecDeque::new();
        let mut batches = 0usize;
        let mut rows = 0usize;
        for stream in streams {
            segments.extend(
                stream
                    .segments
                    .into_inner()
                    .into_iter()
                    .map(|(segment, schema)| (segment, stream.schema.clone().or(schema))),
            );
            batches = batches.saturating_add(stream.batches);
            rows = rows.saturating_add(stream.rows);
        }
        Self {
            segments: RwLock::new(segments),
            batches,
            rows,
            schema: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn from_references(batches: Vec<RowVector>) -> Self {
        let rows = batches.iter().map(RowVector::active_rows).sum();
        let count = batches.len();
        let memory = batches
            .into_iter()
            .map(|batch| BufferedBatch {
                batch,
                reservation: None,
            })
            .collect();
        Self {
            segments: RwLock::new(VecDeque::from([(Segment::Memory(memory), None)])),
            batches: count,
            rows,
            schema: None,
        }
    }

    pub(crate) fn into_buffer(
        self,
        mut buffer: SpillableBatchBuffer,
        check: CheckCancelled<'_>,
    ) -> exn::Result<Self, ExecError> {
        while let Some((batch, mut charge)) =
            self.next_charged_batch_checking(buffer.pool.clone(), buffer.label, check)?
        {
            buffer.push_with_charge(batch, Some(&mut charge))?;
        }
        buffer.finish()
    }

    pub(crate) fn into_replayable(
        self,
        buffer: SpillableBatchBuffer,
        check: CheckCancelled<'_>,
    ) -> exn::Result<ReplayableBatches, ExecError> {
        check()?;
        let replay_pool = buffer.pool.clone();
        let has_pull = self
            .segments
            .read()
            .iter()
            .any(|(s, _)| matches!(s, Segment::Pull(_) | Segment::SharedPull(_)));
        // Blocking operators already expose charged resident slots and immutable spill
        // files. Only a one-shot pull source needs copying into a spillable buffer.
        let stream = if has_pull {
            self.into_buffer(buffer, check)?
        } else {
            self
        };
        let mut parts = Vec::new();
        for (segment, _) in stream.segments.into_inner() {
            check()?;
            parts.push(match segment {
                Segment::Memory(slots) => BatchCursor {
                    backing: BatchBacking::Resident(Arc::new(slots)),
                    replay_pool: replay_pool.clone(),
                    next: 0,
                },
                Segment::Indexed(cursor) => BatchCursor {
                    replay_pool: replay_pool.clone(),
                    ..cursor
                },
                Segment::Pull(_) | Segment::SharedPull(_) => {
                    unreachable!("pull source was materialized")
                }
            });
        }
        Ok(ReplayableBatches {
            parts,
            batches: stream.batches,
            rows: stream.rows,
        })
    }

    /// Divide resident input into contiguous ranges. Moving the occupied slots
    /// transfers their reservations; concatenating driver outputs restores order.
    pub(crate) fn into_ordered_ranges(self, drivers: usize) -> Vec<Self> {
        if drivers <= 1
            || self.batches <= 1
            || self
                .segments
                .read()
                .iter()
                .any(|(part, _)| !matches!(part, Segment::Memory(_)))
        {
            return vec![self];
        }
        let width = self.batches.div_ceil(drivers);
        let mut ranges = Vec::new();
        let mut slots = VecDeque::new();
        let mut rows = 0;
        let finish = |slots: &mut VecDeque<BufferedBatch>, rows: &mut usize| Self {
            batches: slots.len(),
            rows: std::mem::take(rows),
            segments: RwLock::new(VecDeque::from([(
                Segment::Memory(std::mem::take(slots)),
                None,
            )])),
            schema: None,
        };
        for (segment, schema) in self.segments.into_inner() {
            let Segment::Memory(batches) = segment else {
                unreachable!()
            };
            for mut slot in batches {
                if let Some(schema) = self.schema.as_ref().or(schema.as_ref()) {
                    slot.batch.schema = schema.clone();
                }
                rows += slot.batch.active_rows();
                slots.push_back(slot);
                if slots.len() == width {
                    ranges.push(finish(&mut slots, &mut rows));
                }
            }
        }
        if !slots.is_empty() || ranges.is_empty() {
            ranges.push(finish(&mut slots, &mut rows));
        }
        ranges
    }

    pub(crate) fn from_pull(next: PullBatch) -> Self {
        Self {
            segments: RwLock::new(VecDeque::from([(Segment::Pull(Mutex::new(next)), None)])),
            // A pull stream is consumed by one driver and has unknown result cardinality.
            batches: 1,
            rows: 0,
            schema: None,
        }
    }

    /// Creates a pull stream whose producer callback is `Sync` and can be polled
    /// concurrently by multiple drivers with known batch/row counts.
    pub(crate) fn from_shared_pull(next: SharedPullBatch, batches: usize, rows: usize) -> Self {
        Self {
            segments: RwLock::new(VecDeque::from([(Segment::SharedPull(next), None)])),
            batches,
            rows,
            schema: None,
        }
    }

    pub(crate) fn num_batches(&self) -> usize {
        self.batches
    }

    pub(crate) fn num_rows(&self) -> usize {
        self.rows
    }

    pub(crate) fn has_disk_segments(&self) -> bool {
        self.segments.read().iter().any(|(segment, _)| {
            matches!(
                segment,
                Segment::Indexed(BatchCursor {
                    backing: BatchBacking::Disk(_),
                    ..
                })
            )
        })
    }

    pub(crate) fn with_schema(mut self, schema: Arc<Schema>) -> Self {
        self.schema = Some(schema);
        self
    }

    pub(crate) fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        Ok(self
            .next_charged_batch(None, "BatchStream")?
            .map(|(batch, _)| batch))
    }

    pub(crate) fn next_charged_batch(
        &self,
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
    ) -> exn::Result<Option<(RowVector, MemoryReservation)>, ExecError> {
        self.next_charged_batch_checking(pool, label, &|| Ok(()))
    }

    pub(crate) fn next_charged_batch_checking(
        &self,
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
        check_cancelled: CheckCancelled<'_>,
    ) -> exn::Result<Option<(RowVector, MemoryReservation)>, ExecError> {
        check_cancelled()?;
        let Some(BufferedBatch {
            mut batch,
            reservation,
        }) = self.pop_owned(pool.clone(), label, check_cancelled)?
        else {
            return Ok(None);
        };
        if let Some(schema) = &self.schema {
            batch.schema = Arc::clone(schema);
        }
        let reservation = match reservation {
            Some(reservation) => reservation,
            None => charge_batch(&batch, pool, label, None)?,
        };
        Ok(Some((batch, reservation)))
    }

    /// Pops the next batch without failing on destination-pool admission,
    /// returning its existing memory reservation when the batch came from a
    /// resident memory segment.
    pub(crate) fn next_batch_preserving_charge(
        &self,
        check_cancelled: CheckCancelled<'_>,
    ) -> exn::Result<Option<(RowVector, Option<MemoryReservation>)>, ExecError> {
        check_cancelled()?;
        let Some(BufferedBatch {
            mut batch,
            reservation,
        }) = self.pop_owned(None, "BatchStream", check_cancelled)?
        else {
            return Ok(None);
        };
        if let Some(schema) = &self.schema {
            batch.schema = Arc::clone(schema);
        }
        Ok(Some((batch, reservation)))
    }

    /// Borrow the backing vector allocations for parallel replay, leaving the live
    /// reservations with the stream. Disk and pull segments use sequential replay.
    pub(crate) fn memory_batches(&self) -> Option<Vec<RowVector>> {
        let segments = self.segments.read();
        let mut result = Vec::new();
        for (segment, schema) in segments.iter() {
            let (slots, start) = match segment {
                Segment::Memory(slots) => (slots, 0),
                Segment::Indexed(BatchCursor {
                    backing: BatchBacking::Resident(slots),
                    next,
                    ..
                }) => (slots.as_ref(), *next),
                _ => return None,
            };
            for slot in slots.range(start..) {
                let mut batch = slot.batch.clone();
                if let Some(schema) = self.schema.as_ref().or(schema.as_ref()) {
                    batch.schema = schema.clone();
                }
                result.push(batch);
            }
        }
        Some(result)
    }

    /// Replays share a read guard so concurrent visitors can pread independently.
    /// Destructive consumers wait until every visitor releases the live reservations.
    pub(crate) fn visit_batches(
        &self,
        pool: Option<&Arc<MemoryPool>>,
        mut visit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        for (segment, segment_schema) in self.segments.read().iter() {
            let schema = self.schema.as_ref().or(segment_schema.as_ref());
            let mut visit = |mut batch: RowVector| {
                if let Some(schema) = schema {
                    batch.schema = Arc::clone(schema);
                }
                visit(batch)
            };
            match segment {
                Segment::Memory(batches) => {
                    for batch in batches {
                        visit(batch.batch.clone())?;
                    }
                }
                Segment::Pull(_) | Segment::SharedPull(_) => {
                    exn::bail!(ExecError::internal("Cannot replay a pull stream"))
                }
                Segment::Indexed(cursor) => {
                    for index in cursor.next..cursor.end() {
                        let slot = cursor.read(index, pool.cloned(), "BatchStream replay")?;
                        visit(slot.batch)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn pop_owned(
        &self,
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
        check_cancelled: CheckCancelled<'_>,
    ) -> exn::Result<Option<BufferedBatch>, ExecError> {
        enum PopAction {
            Indexed(BatchCursor, Option<Arc<Schema>>),
            SharedPull(SharedPullBatch, Option<Arc<Schema>>),
        }

        loop {
            let action = loop {
                let mut segments = self.segments.write();
                match segments.front_mut() {
                    None => return Ok(None),
                    Some((Segment::Memory(batches), schema)) => {
                        if let Some(mut buffered) = batches.pop_front() {
                            if let Some(schema) = schema {
                                buffered.batch.schema = Arc::clone(schema);
                            }
                            return Ok(Some(buffered));
                        }
                    }
                    Some((Segment::Pull(next), schema)) => {
                        if let Some(mut batch) = next.get_mut()(check_cancelled)? {
                            if let Some(schema) = schema {
                                batch.schema = Arc::clone(schema);
                            }
                            return Ok(Some(BufferedBatch {
                                batch,
                                reservation: None,
                            }));
                        }
                    }
                    Some((Segment::SharedPull(next), schema)) => {
                        break PopAction::SharedPull(Arc::clone(next), schema.clone());
                    }
                    Some((Segment::Indexed(cursor), schema)) if cursor.next < cursor.end() => {
                        let claimed = cursor.clone();
                        cursor.next += 1;
                        let schema = schema.clone();
                        if cursor.next == cursor.end() {
                            segments.pop_front();
                        }
                        break PopAction::Indexed(claimed, schema);
                    }
                    Some((Segment::Indexed(_), _)) => {}
                }
                segments.pop_front();
            };

            match action {
                PopAction::SharedPull(next, schema) => {
                    if let Some(mut batch) = next(check_cancelled)? {
                        if let Some(schema) = schema {
                            batch.schema = schema;
                        }
                        return Ok(Some(BufferedBatch {
                            batch,
                            reservation: None,
                        }));
                    }
                    let mut segments = self.segments.write();
                    if matches!(
                        segments.front(),
                        Some((Segment::SharedPull(front), _)) if Arc::ptr_eq(front, &next)
                    ) {
                        segments.pop_front();
                    }
                }
                PopAction::Indexed(cursor, schema) => {
                    // The shared cursor already points past this frame. Keep the claimed index
                    // until decoding succeeds, so reclaiming memory cannot duplicate or skip rows.
                    let read = || cursor.read(cursor.next, pool.clone(), label);
                    let mut slot = match (
                        &cursor.backing,
                        pool.as_ref().or(cursor.replay_pool.as_ref()),
                    ) {
                        (BatchBacking::Disk(_), Some(owner)) => {
                            owner.spill_arbiter.retry(read, check_cancelled)?
                        }
                        _ => read()?,
                    };
                    if let Some(schema) = schema {
                        slot.batch.schema = schema;
                    }
                    return Ok(Some(slot));
                }
            }
        }
    }

    pub(crate) fn into_batches(self) -> exn::Result<Vec<RowVector>, ExecError> {
        let mut out = Vec::with_capacity(self.num_batches());
        while let Some(batch) = self.next_batch()? {
            out.push(batch);
        }
        Ok(out)
    }
}

/// Upper-bound concurrent decoders using the on-disk index. A frame may need
/// both a compressed scratch buffer and its decoded allocation at the same time.
pub(crate) fn spill_decode_scratch(reader: &dyn SpillFileReader) -> Option<usize> {
    (0..reader.num_batches()).try_fold(0, |max_bytes: usize, index| {
        Some(max_bytes.max(reader.decoded_batch_bytes(index)?.saturating_mul(2)))
    })
}

/// Tables and materialized columns scale with the decoded volume; the decoder
/// itself additionally needs room for the largest frame and compressed scratch.
pub(crate) fn spill_working_bytes(reader: &dyn SpillFileReader, copies: usize) -> Option<usize> {
    let mut total = 0usize;
    let mut largest = 0usize;
    for i in 0..reader.num_batches() {
        let bytes = reader.decoded_batch_bytes(i)?;
        total = total.saturating_add(bytes);
        largest = largest.max(bytes);
    }
    Some(
        total
            .saturating_mul(copies)
            .saturating_add(largest.saturating_mul(2)),
    )
}

pub(crate) enum PartitionResult<T> {
    Complete(BatchStream),
    Retry(T),
}

/// Schedule independent partitions by their estimated working sets. Drivers claim
/// the next partition as they finish. Oversized partitions and unknown reader
/// sizes use the serial path, as do retries that need the full remaining budget.
/// A retry must return its input before committing any output.
pub(crate) fn finish_spill_partitions<T: Send + Sync>(
    partitions: Vec<T>,
    drivers: usize,
    pool: Option<&MemoryPool>,
    working_bytes: impl Fn(&T) -> Option<usize>,
    finish: impl Fn(T, bool) -> exn::Result<PartitionResult<T>, ExecError> + Sync,
) -> exn::Result<BatchStream, ExecError> {
    let n = partitions.len();
    let serial = |partition| match finish(partition, false)? {
        PartitionResult::Complete(out) => Ok(out),
        PartitionResult::Retry(_) => Err(exn::Exn::new(ExecError::internal(
            "Serial spill partition requested a retry",
        ))),
    };
    if drivers <= 1 || n <= 1 {
        return Ok(BatchStream::concat(
            partitions
                .into_iter()
                .map(serial)
                .collect::<exn::Result<Vec<_>, _>>()?,
        ));
    }
    let available = || pool.map_or(usize::MAX, |p| p.available_bytes());
    let capacity = |headroom: usize, bytes: usize| (headroom / bytes.max(1)).clamp(1, drivers);
    let headroom = available();
    let mut groups = std::collections::BTreeMap::<usize, Vec<_>>::new();
    for (idx, partition) in partitions.into_iter().enumerate() {
        let bytes = working_bytes(&partition).unwrap_or(usize::MAX);
        // Group similar working sets so small estimate differences do not split
        // otherwise parallel partitions into several singleton groups.
        let workers = capacity(headroom, bytes);
        let workers = 1usize << workers.ilog2();
        groups
            .entry(workers)
            .or_default()
            .push((idx, bytes, Mutex::new(Some(partition))));
    }
    let mut streams: Vec<_> = (0..n).map(|_| None).collect();
    for group in groups.into_values().rev() {
        let largest = group.iter().map(|(_, bytes, _)| *bytes).max().unwrap_or(1);
        let workers = capacity(available(), largest).min(group.len());
        if workers == 1 {
            for (idx, _, partition) in group {
                streams[idx] = Some(serial(
                    partition.into_inner().expect("unclaimed partition"),
                )?);
            }
            continue;
        }
        let results = crate::pool::MorselThreadPool::global().map(group.len(), workers, |i| {
            let part = group[i].2.lock().take().expect("partition claimed once");
            finish(part, true)
        });
        for ((idx, _, _), result) in group.into_iter().zip(results) {
            streams[idx] = Some(match result? {
                PartitionResult::Complete(out) => out,
                PartitionResult::Retry(part) => serial(part)?,
            });
        }
    }
    Ok(BatchStream::concat(streams.into_iter().flatten()))
}

pub(crate) fn charge_batch(
    batch: &RowVector,
    pool: Option<Arc<MemoryPool>>,
    label: &'static str,
    donor: Option<&mut MemoryReservation>,
) -> exn::Result<MemoryReservation, ExecError> {
    let track = pool.is_some();
    let mut reservation = MemoryReservation::new(pool, label);
    if track {
        let mut slabs = SharedSlabs::default();
        batch.visit_allocations(|id, size| {
            slabs.insert((id, size), size);
        });
        reservation.charge_batch(batch_private_bytes(batch), slabs, donor)?;
    }
    Ok(reservation)
}

pub(crate) fn try_precharge_batch(
    batch: &RowVector,
    pool: Option<Arc<MemoryPool>>,
    label: &'static str,
    allow_spill: bool,
    wave_budget: Option<&std::sync::atomic::AtomicUsize>,
) -> exn::Result<Option<(usize, MemoryReservation)>, ExecError> {
    let private = batch_private_bytes(batch);
    let track = pool.is_some();
    let mut reservation = MemoryReservation::new(pool, label);
    if track {
        let mut slabs = SharedSlabs::default();
        batch.visit_allocations(|id, size| {
            slabs.insert((id, size), size);
        });
        if let Some(budget) = wave_budget {
            let est = slabs
                .values()
                .fold(private, |sum, &size| sum.saturating_add(size));
            let mut rem = budget.load(std::sync::atomic::Ordering::Relaxed);
            loop {
                let Some(next) = rem.checked_sub(est) else {
                    return Ok(None);
                };
                match budget.compare_exchange_weak(
                    rem,
                    next,
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(cur) => rem = cur,
                }
            }
        }
        match reservation.charge_batch(private, slabs, None) {
            Ok(()) => {}
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded && allow_spill => {
                return Ok(None);
            }
            Err(err) => return Err(err),
        }
    }
    Ok(Some((private, reservation)))
}

fn batch_private_bytes(batch: &RowVector) -> usize {
    size_of::<BufferedBatch>().saturating_add(
        batch
            .columns
            .capacity()
            .saturating_mul(size_of::<Arc<Vector>>()),
    )
}

pub(crate) struct SpillableBatchBuffer {
    pool: Option<Arc<MemoryPool>>,
    runtime: Option<Arc<dyn SpillRuntime>>,
    metrics: Arc<OperatorMetrics>,
    label: &'static str,
    in_memory: VecDeque<BufferedBatch>,
    slabs: TableSet<(usize, usize)>,
    memory_bytes: usize,
    soft_limit: Option<usize>,
    writer: Option<Box<dyn SpillFileWriter>>,
    batches: usize,
    rows: usize,
}

impl SpillableBatchBuffer {
    pub(crate) fn new(
        pool: Option<Arc<MemoryPool>>,
        runtime: Option<Arc<dyn SpillRuntime>>,
        metrics: Arc<OperatorMetrics>,
        label: &'static str,
    ) -> Self {
        let soft_limit = runtime.as_ref().and(pool.as_ref()).and_then(|pool| {
            let limit = pool.limit_bytes();
            (limit != usize::MAX).then_some((limit / 4).max(1))
        });
        Self {
            pool,
            runtime,
            metrics,
            label,
            in_memory: VecDeque::new(),
            slabs: TableSet::default(),
            memory_bytes: 0,
            soft_limit,
            writer: None,
            batches: 0,
            rows: 0,
        }
    }

    pub(crate) fn spill_output(mut self, force: bool) -> Self {
        if force && self.soft_limit.is_some() {
            self.soft_limit = Some(0);
        }
        self
    }

    pub(crate) fn split_budget(mut self, drivers: usize) -> Self {
        self.soft_limit = self.soft_limit.map(|limit| (limit / drivers.max(1)).max(1));
        self
    }

    pub(crate) fn is_spilling(&self) -> bool {
        self.writer.is_some()
    }

    pub(crate) fn soft_limit_headroom(&self) -> usize {
        if self.writer.is_some() {
            return 0;
        }
        self.soft_limit
            .map_or(usize::MAX, |cap| cap.saturating_sub(self.memory_bytes))
    }

    pub(crate) fn has_spill_runtime(&self) -> bool {
        self.runtime.is_some()
    }

    pub(crate) fn pool(&self) -> Option<Arc<MemoryPool>> {
        self.pool.clone()
    }

    pub(crate) fn label(&self) -> &'static str {
        self.label
    }

    pub(crate) fn push(&mut self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.push_with_charge(batch, None)
    }

    /// Appends a batch whose `MemoryReservation` was pre-charged off-lock via
    /// [`try_precharge_batch`], preserving identical soft-limit and spill semantics.
    pub(crate) fn push_precharged(
        &mut self,
        batch: RowVector,
        precharged: Option<(usize, MemoryReservation)>,
    ) -> exn::Result<(), ExecError> {
        let rows = batch.active_rows();
        if rows == 0 {
            return Ok(());
        }
        let Some((private, reservation)) = precharged else {
            return self.push(batch);
        };
        if self.writer.is_some() {
            drop(reservation);
            return self.push(batch);
        }
        let live_bytes = self.soft_limit.map(|_| {
            reservation
                .slab_keys()
                .filter(|key| !self.slabs.contains(key))
                .fold(
                    self.memory_bytes.saturating_add(private),
                    |sum, (_, size)| sum.saturating_add(size),
                )
        });
        let fits_soft_limit = live_bytes
            .zip(self.soft_limit)
            .is_none_or(|(live, cap)| live <= cap);
        if !fits_soft_limit {
            drop(reservation);
            let runtime = self.runtime.as_ref().expect("spill requires a runtime");
            let mut writer = runtime
                .create_spill_file(self.label)
                .map_err(ExecError::from_io)?;
            let bytes = writer.write_batch(&batch).map_err(ExecError::from_io)?;
            self.metrics.add_spill_files(1);
            self.metrics.add_spilled_bytes(bytes);
            self.writer = Some(writer);
        } else {
            if let Some(live_bytes) = live_bytes {
                self.memory_bytes = live_bytes;
                self.slabs.extend(reservation.slab_keys());
            }
            self.in_memory.push_back(BufferedBatch {
                batch,
                reservation: Some(reservation),
            });
        }
        self.batches += 1;
        self.rows += rows;
        Ok(())
    }

    pub(crate) fn push_with_charge(
        &mut self,
        batch: RowVector,
        donor: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        let rows = batch.active_rows();
        if rows == 0 {
            return Ok(());
        }
        if let Some(writer) = &mut self.writer {
            let bytes = writer.write_batch(&batch).map_err(ExecError::from_io)?;
            self.metrics.add_spilled_bytes(bytes);
        } else {
            let private = batch_private_bytes(&batch);
            let mut slabs = SharedSlabs::default();
            if self.pool.is_some() {
                batch.visit_allocations(|id, size| {
                    slabs.insert((id, size), size);
                });
            }
            let live_bytes = self.soft_limit.map(|_| {
                slabs
                    .iter()
                    .filter(|(key, _)| !self.slabs.contains(key))
                    .fold(
                        self.memory_bytes.saturating_add(private),
                        |sum, (_, size)| sum.saturating_add(*size),
                    )
            });
            let mut reservation = MemoryReservation::new(self.pool.clone(), self.label);
            let fits_soft_limit = live_bytes
                .zip(self.soft_limit)
                .is_none_or(|(live, cap)| live <= cap);
            let spill = if fits_soft_limit {
                match reservation.charge_batch(private, slabs, donor) {
                    Ok(()) => false,
                    Err(err)
                        if err.code == ErrorCode::MemoryLimitExceeded && self.runtime.is_some() =>
                    {
                        true
                    }
                    Err(err) => return Err(err),
                }
            } else {
                true
            };
            if spill {
                let runtime = self.runtime.as_ref().expect("spill requires a runtime");
                let mut writer = runtime
                    .create_spill_file(self.label)
                    .map_err(ExecError::from_io)?;
                let bytes = writer.write_batch(&batch).map_err(ExecError::from_io)?;
                self.metrics.add_spill_files(1);
                self.metrics.add_spilled_bytes(bytes);
                self.writer = Some(writer);
            } else {
                if let Some(live_bytes) = live_bytes {
                    self.memory_bytes = live_bytes;
                    self.slabs.extend(reservation.slab_keys());
                }
                self.in_memory.push_back(BufferedBatch {
                    batch,
                    reservation: Some(reservation),
                });
            }
        }
        self.batches += 1;
        self.rows += rows;
        Ok(())
    }

    pub(crate) fn extend(
        &mut self,
        batches: impl IntoIterator<Item = RowVector>,
    ) -> exn::Result<(), ExecError> {
        for batch in batches {
            self.push(batch)?;
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> exn::Result<BatchStream, ExecError> {
        let mut segments = VecDeque::new();
        if !self.in_memory.is_empty() {
            segments.push_back((Segment::Memory(self.in_memory), None));
        }
        if let Some(writer) = self.writer {
            let reader = writer.finish().map_err(ExecError::from_io)?;
            segments.push_back((
                Segment::Indexed(BatchCursor {
                    backing: BatchBacking::Disk(Arc::from(reader)),
                    // Single-pass consumers supply their own destination pool. Shared
                    // CTE cursors also carry a pool for borrowing consumers.
                    replay_pool: None,
                    next: 0,
                }),
                None,
            ));
        }
        Ok(BatchStream {
            segments: RwLock::new(segments),
            batches: self.batches,
            rows: self.rows,
            schema: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use goose_io::DiskSpillRuntime;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use parking_lot::Mutex;

    use super::*;
    use crate::spill_arbiter::SpillConsumer;

    impl SpillConsumer for Mutex<MemoryReservation> {
        fn reclaimable_bytes(&self) -> usize {
            self.lock().releasable_charge()
        }

        fn spill(
            &self,
            _work: &mut crate::spill_arbiter::SpillWork,
        ) -> exn::Result<usize, ExecError> {
            let mut reservation = self.lock();
            let freed = reservation.releasable_charge();
            reservation.clear();
            Ok(freed)
        }
    }

    fn batch(start: i64, rows: usize) -> RowVector {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let values: Vec<_> = (start..start + rows as i64)
            .map(ScalarValue::Int64)
            .collect();
        let column = Arc::new(Vector::from_scalars(&DataType::Int64, &values).unwrap());
        RowVector::new_with_rows(schema, vec![column], rows).unwrap()
    }

    #[test]
    fn concurrent_visitors_share_resident_reservations_without_advancing_stream() {
        use std::sync::mpsc;
        use std::time::Duration;
        let stream = BatchStream::from_references(vec![batch(42, 1)]);
        std::thread::scope(|scope| {
            let (entered, visiting) = mpsc::channel();
            let mut waiters = Vec::new();
            for _ in 0..2 {
                let (release, wait) = mpsc::channel();
                waiters.push(release);
                let entered = entered.clone();
                let stream = &stream;
                scope.spawn(move || {
                    stream
                        .visit_batches(None, |row| {
                            assert_eq!(row.get_row(0), [ScalarValue::Int64(42)]);
                            entered.send(()).unwrap();
                            wait.recv().unwrap();
                            Ok(())
                        })
                        .unwrap();
                });
            }
            let both = (0..2).all(|_| visiting.recv_timeout(Duration::from_secs(5)).is_ok());
            for release in waiters {
                release.send(()).unwrap();
            }
            assert!(both);
        });
        assert_eq!(
            stream.next_batch().unwrap().unwrap().get_row(0),
            [ScalarValue::Int64(42)]
        );
    }

    #[test]
    fn replay_cursors_share_reservations_and_cancel_before_claiming_a_frame() {
        let pool = MemoryPool::new(16 * 1024);
        let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
        let metrics = OperatorMetrics::new_arc();
        let buffer = || {
            SpillableBatchBuffer::new(
                Some(pool.clone()),
                Some(runtime.clone()),
                metrics.clone(),
                "Cte",
            )
        };
        let source = BatchStream::from_pull(Box::new({
            let mut i = 0;
            move |_| {
                i += 1;
                Ok((i <= 64).then(|| batch(i, 64)))
            }
        }));
        let stored = source.into_replayable(buffer(), &|| Ok(())).unwrap();
        let held = pool.reserved_bytes();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "alias",
            DataType::Int64,
            false,
        )]));
        let readers = [stored.reader(schema.clone()), stored.reader(schema.clone())];
        assert_eq!(pool.reserved_bytes(), held);
        assert_eq!(metrics.snapshot().spill_files, 1);
        assert!(readers[0].memory_batches().is_none());
        drop(stored);
        for i in 1..=64 {
            for reader in &readers {
                if i == 60 {
                    let err = reader
                        .next_charged_batch_checking(Some(pool.clone()), "Cte", &|| {
                            Err(ExecError::cancelled("cancel replay").into())
                        })
                        .err()
                        .unwrap();
                    assert_eq!(err.code, ErrorCode::Cancelled);
                }
                let (row, _charge) = reader
                    .next_charged_batch(Some(pool.clone()), "Cte")
                    .unwrap()
                    .unwrap();
                assert_eq!(row.schema, schema);
                assert_eq!(row.get_row(0), [ScalarValue::Int64(i)]);
            }
        }
        assert_eq!(pool.reserved_bytes(), 0);
        assert_eq!(metrics.snapshot().spill_files, 1);
    }

    #[test]
    fn disk_replay_spills_largest_consumer_and_delivers_each_claimed_frame_once() {
        let pool = MemoryPool::new(16 * 1024);
        let child = pool.child(12 * 1024);
        let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
        let buffer = || {
            SpillableBatchBuffer::new(
                Some(pool.clone()),
                Some(runtime.clone()),
                OperatorMetrics::new_arc(),
                "Cte",
            )
        };
        let mut output = buffer().spill_output(true);
        output.push(batch(17, 1)).unwrap();
        output.push(batch(42, 1)).unwrap();
        let stored = output
            .finish()
            .unwrap()
            .into_replayable(buffer(), &|| Ok(()))
            .unwrap();
        let reader = stored.reader(batch(0, 1).schema);
        assert!(reader.has_disk_segments());

        let small = Arc::new(Mutex::new(MemoryReservation::new(
            Some(pool.clone()),
            "small",
        )));
        let large = Arc::new(Mutex::new(MemoryReservation::new(
            Some(child.clone()),
            "large",
        )));
        small.lock().try_grow(4 * 1024).unwrap();
        large.lock().try_grow(12 * 1024).unwrap();
        let small_registration = pool.spill_arbiter.register(&small);
        let large_registration = child.spill_arbiter.register(&large);
        for expected in [17, 42] {
            let (row, _charge) = reader.next_charged_batch(None, "Replay").unwrap().unwrap();
            assert_eq!(row.get_row(0), [ScalarValue::Int64(expected)]);
        }
        assert!(reader.next_batch().unwrap().is_none());
        assert_eq!(large.lock().bytes(), 0);
        assert_eq!(small.lock().bytes(), 4 * 1024);
        assert_eq!(pool.reserved_bytes(), 4 * 1024);

        // Two drivers claim different frames from the same stream under pressure.
        large.lock().try_grow(12 * 1024).unwrap();
        let reader = stored.reader(batch(0, 1).schema);
        let start = std::sync::Barrier::new(2);
        let mut values = std::thread::scope(|scope| {
            let read_one = || {
                start.wait();
                let batch = reader.next_batch().unwrap().unwrap();
                match batch.column(0).get_scalar(0) {
                    ScalarValue::Int64(value) => value,
                    value => panic!("unexpected replay value {value:?}"),
                }
            };
            let first = scope.spawn(read_one);
            let second = scope.spawn(read_one);
            [first.join().unwrap(), second.join().unwrap()]
        });
        values.sort_unstable();
        assert_eq!(values, [17, 42]);
        assert!(reader.next_batch().unwrap().is_none());
        assert_eq!(pool.reserved_bytes(), 4 * 1024);

        drop((large_registration, small_registration));
        large.lock().try_grow(12 * 1024).unwrap();
        let reader = stored.reader(batch(0, 1).schema);
        let error = reader.next_batch().unwrap_err();
        assert_eq!(error.code, ErrorCode::MemoryLimitExceeded);
        assert_eq!(pool.reserved_bytes(), pool.limit_bytes());
    }

    #[test]
    fn disk_backed_operator_output_arbitrates_without_a_cte() {
        let parent = MemoryPool::new(32 * 1024);
        let first = MemoryPool::for_execution(Some(&parent), None);
        let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
        let mut buffer = SpillableBatchBuffer::new(
            Some(first.clone()),
            Some(runtime),
            OperatorMetrics::new_arc(),
            "Rollup output",
        )
        .spill_output(true);
        buffer.push(batch(42, 1)).unwrap();
        let stream = buffer.finish().unwrap();
        let victim = Arc::new(Mutex::new(MemoryReservation::new(
            Some(first.clone()),
            "victim",
        )));
        victim.lock().try_grow(parent.limit_bytes()).unwrap();
        let _registration = first.spill_arbiter.register(&victim);
        assert_eq!(
            stream
                .next_charged_batch(Some(first.clone()), "Rollup")
                .unwrap()
                .unwrap()
                .0
                .get_row(0),
            [ScalarValue::Int64(42)]
        );
        assert_eq!(victim.lock().bytes(), 0);
        assert_eq!(parent.reserved_bytes(), 0);
    }

    #[test]
    fn resident_replay_exposes_only_remaining_batches_with_reader_schema() {
        let schema = batch(0, 1).schema;
        let source = BatchStream::from_references(vec![batch(0, 1), batch(1, 1)]);
        let buffer = SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "Cte");
        let stored = source.into_replayable(buffer, &|| Ok(())).unwrap();
        let alias = Arc::new(Schema::new(vec![Field::new(
            "alias",
            DataType::Int64,
            false,
        )]));
        let reader = stored.reader(alias.clone());
        reader.next_batch().unwrap().unwrap();
        let remaining = reader.memory_batches().unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].schema, alias);
        assert_eq!(remaining[0].get_row(0), [ScalarValue::Int64(1)]);
        assert_eq!(stored.reader(schema).memory_batches().unwrap().len(), 2);
    }

    #[test]
    fn cancelled_pull_materialization_releases_cached_memory_and_scratch() {
        let pool = MemoryPool::new(16 * 1024);
        let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
        let dir = runtime.query_dir().to_path_buf();
        let metrics = OperatorMetrics::new_arc();
        let buffer = SpillableBatchBuffer::new(
            Some(pool.clone()),
            Some(runtime),
            metrics.clone(),
            "CancelledCte",
        );
        let source = BatchStream::from_pull(Box::new(|_| Ok(Some(batch(0, 128)))));
        let checks = std::cell::Cell::new(0);
        let err = source
            .into_replayable(buffer, &|| {
                checks.set(checks.get() + 1);
                if checks.get() == 24 {
                    return Err(ExecError::cancelled("cancel materialization").into());
                }
                Ok(())
            })
            .err()
            .unwrap();
        assert_eq!(err.code, ErrorCode::Cancelled);
        assert_eq!(metrics.snapshot().spill_files, 1);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(!dir.exists());
    }

    #[test]
    fn ordered_ranges_preserve_batch_order_and_transfer_live_reservations() {
        let pool = MemoryPool::new(8192);
        let mut buffer = SpillableBatchBuffer::new(
            Some(pool.clone()),
            None,
            OperatorMetrics::new_arc(),
            "OrderedInput",
        );
        for i in 0..7 {
            buffer.push(batch(i, 1)).unwrap();
        }
        let stream = buffer.finish().unwrap();
        let held = pool.reserved_bytes();
        let ranges = stream.into_ordered_ranges(3);
        assert_eq!(
            ranges.iter().map(BatchStream::num_rows).collect::<Vec<_>>(),
            [3, 3, 1]
        );
        assert_eq!(pool.reserved_bytes(), held);
        let values = BatchStream::concat(ranges)
            .into_batches()
            .unwrap()
            .into_iter()
            .map(|b| b.column(0).get_scalar(0))
            .collect::<Vec<_>>();
        assert_eq!(values, (0..7).map(ScalarValue::Int64).collect::<Vec<_>>());
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn spill_partitions_preserve_order_and_retry_only_after_releasing_scratch() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        let pool = MemoryPool::new(128);
        let attempts = (0..6).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>();
        let seen = finish_spill_partitions(
            (0..6).collect(),
            4,
            Some(&pool),
            |i| match i {
                0 => None,
                4 => Some(128),
                _ => Some(32),
            },
            |i, parallel| {
                let previous = attempts[i].fetch_add(1, Ordering::Relaxed);
                if parallel {
                    assert!(matches!(i, 1 | 2 | 3 | 5));
                    let mut scratch = MemoryReservation::new(Some(pool.clone()), "partition");
                    scratch.try_grow(32)?;
                    if i == 2 {
                        return Ok(PartitionResult::Retry(i));
                    }
                } else {
                    assert!(matches!(i, 0 | 4) || (i == 2 && previous == 1));
                    assert_eq!(pool.reserved_bytes(), 0);
                }
                Ok(PartitionResult::Complete(BatchStream::from_references(
                    vec![batch(i as i64, 1)],
                )))
            },
        )
        .unwrap()
        .into_batches()
        .unwrap();
        assert_eq!(attempts[2].load(Ordering::Relaxed), 2);
        for (i, row) in seen.iter().enumerate() {
            assert_eq!(row.get_row(0), vec![ScalarValue::Int64(i as i64)]);
        }
        assert_eq!(seen.len(), 6);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn concatenation_and_forwarding_keep_shared_slabs_reserved_until_last_owner() {
        let data = batch(0, 128);
        let pool = MemoryPool::new(16 * 1024);
        let metrics = OperatorMetrics::new_arc();
        let make = || {
            let mut buffer = SpillableBatchBuffer::new(
                Some(Arc::clone(&pool)),
                None,
                Arc::clone(&metrics),
                "TestBuffer",
            );
            buffer.push(data.clone()).unwrap();
            buffer.finish().unwrap()
        };
        let first = make();
        let single_charge = pool.reserved_bytes();
        let second = make();
        let both_charged = pool.reserved_bytes();
        assert!(both_charged < single_charge * 2);
        let concatenated = BatchStream::concat([first, second]);
        assert_eq!(pool.reserved_bytes(), both_charged);

        let (_, charge) = concatenated
            .next_charged_batch(Some(Arc::clone(&pool)), "TestConsumer")
            .unwrap()
            .unwrap();
        assert_eq!(pool.reserved_bytes(), both_charged);
        drop(charge);
        assert_eq!(pool.reserved_bytes(), single_charge);
        assert!(concatenated.next_batch().unwrap().is_some());
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn collecting_drivers_share_the_spillable_memory_budget() {
        let pool = MemoryPool::new(32 * 1024);
        let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
        let metrics = OperatorMetrics::new_arc();
        let mut streams = Vec::new();
        for driver in 0..4 {
            let mut buffer = SpillableBatchBuffer::new(
                Some(pool.clone()),
                Some(runtime.clone()),
                metrics.clone(),
                "ParallelCollect",
            )
            .split_budget(4);
            buffer.push(batch(driver, 128)).unwrap();
            buffer.push(batch(driver, 128)).unwrap();
            streams.push(buffer.finish().unwrap());
        }
        let stream = BatchStream::concat(streams);
        assert_eq!(stream.num_rows(), 1024);
        assert_eq!(metrics.snapshot().spill_files, 4);
        assert!(pool.reserved_bytes() <= pool.limit_bytes() / 4);
        let total: usize = stream
            .into_batches()
            .unwrap()
            .iter()
            .map(RowVector::active_rows)
            .sum();
        assert_eq!(total, 1024);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn auto_spill_keeps_queue_order_and_cleans_files() {
        let pool = MemoryPool::new(4 * 1024);
        let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
        let dir = runtime.query_dir().to_path_buf();
        let metrics = OperatorMetrics::new_arc();
        let mut buffer = SpillableBatchBuffer::new(
            Some(Arc::clone(&pool)),
            Some(runtime.clone()),
            Arc::clone(&metrics),
            "Timeline",
        );
        buffer.push(batch(1, 1)).unwrap();
        buffer.push(batch(2, 512)).unwrap();
        buffer.push(batch(514, 1)).unwrap();
        let stream = buffer.finish().unwrap();
        assert_eq!(stream.num_rows(), 514);
        assert_eq!(stream.num_batches(), 3);
        assert_eq!(metrics.snapshot().spill_files, 1);
        assert!(metrics.snapshot().spilled_bytes > 0);
        assert!(pool.reserved_bytes() > 0);
        for expected in [1, 2, 514] {
            let batch = stream.next_batch().unwrap().unwrap();
            assert_eq!(batch.column(0).get_scalar(0), ScalarValue::Int64(expected));
        }
        assert!(stream.next_batch().unwrap().is_none());
        assert_eq!(pool.reserved_bytes(), 0);
        drop(stream);
        drop(runtime);
        assert!(!dir.exists());
    }

    #[test]
    fn precharged_push_preserves_soft_limit_spill_order_and_zeroes_pool() {
        let pool = MemoryPool::new(4 * 1024);
        let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
        let dir = runtime.query_dir().to_path_buf();
        let metrics = OperatorMetrics::new_arc();
        let mut buffer = SpillableBatchBuffer::new(
            Some(Arc::clone(&pool)),
            Some(runtime.clone()),
            Arc::clone(&metrics),
            "Precharged",
        );

        let b1 = batch(10, 1);
        let p1 =
            try_precharge_batch(&b1, Some(Arc::clone(&pool)), "Precharged", true, None).unwrap();
        assert!(p1.is_some());
        let b2 = batch(20, 512);
        // Large batch either fails hard limit (returns None) or exceeds soft_limit (1 KiB) on push.
        let p2 =
            try_precharge_batch(&b2, Some(Arc::clone(&pool)), "Precharged", true, None).unwrap();
        let b3 = batch(30, 1);
        // Precharged BEFORE buffer transitioned to spilling; push_precharged must drop p3 and
        // spill b3 to preserve exact FIFO order without leaking its reservation.
        let p3 =
            try_precharge_batch(&b3, Some(Arc::clone(&pool)), "Precharged", true, None).unwrap();

        buffer.push_precharged(b1, p1).unwrap();
        assert!(!buffer.is_spilling());
        buffer.push_precharged(b2, p2).unwrap();
        assert!(buffer.is_spilling());
        buffer.push_precharged(b3, p3).unwrap();

        let stream = buffer.finish().unwrap();
        assert_eq!(stream.num_rows(), 514);
        assert_eq!(stream.num_batches(), 3);
        assert_eq!(metrics.snapshot().spill_files, 1);
        for expected in [10, 20, 30] {
            let out = stream.next_batch().unwrap().unwrap();
            assert_eq!(out.column(0).get_scalar(0), ScalarValue::Int64(expected));
        }
        assert!(stream.next_batch().unwrap().is_none());
        assert_eq!(pool.reserved_bytes(), 0);
        drop(stream);
        drop(runtime);
        assert!(!dir.exists());
    }

    #[test]
    fn precharged_wave_budget_respects_soft_limit_and_avoids_premature_spill() {
        let pool = MemoryPool::new(32 * 1024);
        let soft_limit = pool.limit_bytes() / 4; // 8 KiB
        let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
        let dir = runtime.query_dir().to_path_buf();
        let metrics = OperatorMetrics::new_arc();
        let mut buffer = SpillableBatchBuffer::new(
            Some(Arc::clone(&pool)),
            Some(runtime.clone()),
            Arc::clone(&metrics),
            "WaveBudget",
        );

        let wave_budget = std::sync::atomic::AtomicUsize::new(buffer.soft_limit_headroom());
        assert_eq!(
            wave_budget.load(std::sync::atomic::Ordering::Relaxed),
            soft_limit
        );

        // Precharge 16 batches (~2 KiB each = 32 KiB total = 4x soft_limit) concurrently before
        // pushing any of them. The wave budget must cap live reservations strictly at soft_limit.
        let mut prepared = Vec::new();
        for i in 0..16i64 {
            let b = batch(i * 1000, 256);
            let p = try_precharge_batch(
                &b,
                Some(Arc::clone(&pool)),
                "WaveBudget",
                true,
                Some(&wave_budget),
            )
            .unwrap();
            prepared.push((b, p));
        }
        assert!(
            pool.peak_bytes() <= soft_limit,
            "wave precharge peak {} exceeded soft_limit {}",
            pool.peak_bytes(),
            soft_limit
        );
        assert!(
            prepared.iter().any(|(_, p)| p.is_some()),
            "at least one batch must fit within soft_limit"
        );
        assert!(
            prepared.iter().any(|(_, p)| p.is_none()),
            "batches beyond soft_limit must skip precharge instead of spiking pool"
        );

        for (b, p) in prepared {
            buffer.push_precharged(b, p).unwrap();
        }
        assert!(buffer.is_spilling());
        assert!(
            pool.peak_bytes() <= soft_limit,
            "post-push peak {} exceeded soft_limit {}",
            pool.peak_bytes(),
            soft_limit
        );

        let stream = buffer.finish().unwrap();
        assert_eq!(stream.num_batches(), 16);
        assert_eq!(stream.num_rows(), 16 * 256);
        for i in 0..16i64 {
            let out = stream.next_batch().unwrap().unwrap();
            assert_eq!(out.column(0).get_scalar(0), ScalarValue::Int64(i * 1000));
        }
        assert!(stream.next_batch().unwrap().is_none());
        assert_eq!(pool.reserved_bytes(), 0);
        drop(stream);
        drop(runtime);
        assert!(!dir.exists());
    }

    #[test]
    fn shared_pull_preserves_counts_and_streams_concurrently_without_duplicates() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        let total_batches = 64usize;
        let rows_per_batch = 16usize;
        let next_idx = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&next_idx);
        let stream = Arc::new(BatchStream::from_shared_pull(
            Arc::new(move |check| {
                check()?;
                let i = counter.fetch_add(1, Ordering::Relaxed);
                if i >= total_batches {
                    return Ok(None);
                }
                Ok(Some(batch((i * rows_per_batch) as i64, rows_per_batch)))
            }),
            total_batches,
            total_batches * rows_per_batch,
        ));
        assert_eq!(stream.num_batches(), total_batches);
        assert_eq!(stream.num_rows(), total_batches * rows_per_batch);

        let seen = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    let s = Arc::clone(&stream);
                    scope.spawn(move || {
                        let mut vals = Vec::new();
                        while let Some(b) = s.next_batch().unwrap() {
                            for r in 0..b.num_rows {
                                let ScalarValue::Int64(v) = b.column(0).get_scalar(r) else {
                                    panic!("expected Int64");
                                };
                                vals.push(v);
                            }
                        }
                        vals
                    })
                })
                .collect();
            let mut all = Vec::new();
            for h in handles {
                all.extend(h.join().unwrap());
            }
            all
        });
        let mut sorted = seen;
        sorted.sort_unstable();
        let expected: Vec<i64> = (0..(total_batches * rows_per_batch) as i64).collect();
        assert_eq!(sorted, expected);
    }

    #[test]
    fn sixteen_drivers_pop_and_churn_reservations_within_the_pool_limit() {
        use std::sync::atomic::AtomicI64;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        const DRIVERS: usize = 16;
        const BATCHES: usize = 128;
        const ROWS: usize = 64;
        const LIMIT: usize = 1 << 20;
        let pool = MemoryPool::new(LIMIT);
        let mut buffer = SpillableBatchBuffer::new(
            Some(pool.clone()),
            None,
            OperatorMetrics::new_arc(),
            "ContendedStream",
        );
        for b in 0..BATCHES {
            buffer.push(batch((b * ROWS) as i64, ROWS)).unwrap();
        }
        let stream = buffer.finish().unwrap();
        assert!(pool.reserved_bytes() > 0);

        let rows = AtomicUsize::new(0);
        let total = AtomicI64::new(0);
        let workers = crate::pool::MorselThreadPool::new(DRIVERS);
        workers.scope(DRIVERS, &|driver| {
            let mut churn = MemoryReservation::new(Some(pool.clone()), "Churn");
            while let Some(popped) = stream.next_batch().unwrap() {
                rows.fetch_add(popped.num_rows, Relaxed);
                for row in 0..popped.num_rows {
                    let ScalarValue::Int64(v) = popped.column(0).get_scalar(row) else {
                        panic!("expected an Int64 row");
                    };
                    total.fetch_add(v, Relaxed);
                }
                // Sixteen drivers together request more than the remaining headroom.
                for step in 1..=8 {
                    let bytes = step * 1024 * (driver + 1);
                    if churn.try_grow(bytes).is_ok() {
                        churn.shrink(bytes);
                    }
                }
            }
            assert_eq!(churn.bytes(), 0);
        });

        let n = BATCHES * ROWS;
        assert_eq!(rows.into_inner(), n);
        assert_eq!(total.into_inner(), (n * (n - 1) / 2) as i64);
        assert!(stream.next_batch().unwrap().is_none());
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= LIMIT);
    }
}
