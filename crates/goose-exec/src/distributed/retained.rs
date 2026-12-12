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

//! Immutable, replayable producer frames. Dropping a job releases its memory and spill handles.
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use parking_lot::Condvar;
use parking_lot::Mutex;
use parking_lot::MutexGuard;

use super::DistributedError;
use crate::distributed::protocol::ChunkPayload;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::spill_arbiter::SpillArbiter;

/// Maximum number of coalesced spill files per producer attempt: one per downstream consumer
/// up to 256 consumers, so replay reads one consumer's frames without interleaved neighbours.
/// Shard files open lazily on their first spilled frame.
pub(super) const MAX_SPILL_SHARDS: usize = 256;

type FrameKey = (u64, u16, u64);
type JobFrames = HashMap<FrameKey, Arc<Frame>>;

pub(super) struct SpillWriteOutcome {
    pub(super) spilled_bytes: u64,
    pub(super) created_file: bool,
}

#[derive(Default)]
struct ShardSpill {
    writer: Option<Box<dyn SpillFileWriter>>,
    staged: Vec<(FrameKey, usize, usize)>,
}

/// Coalesces spilled frames for a single producer stage attempt into at most `MAX_SPILL_SHARDS`
/// sequential append-only spill files (one per target consumer partition shard) and seals them
/// atomically before the stage commits its output.
pub(super) struct AttemptSpillWriter<'a> {
    retained: &'a RetainedFrames,
    job: u64,
    attempt: u64,
    spill: Option<Arc<dyn SpillRuntime>>,
    cancelled: &'a AtomicBool,
    shards: Vec<Mutex<ShardSpill>>,
}

impl<'a> AttemptSpillWriter<'a> {
    pub(super) fn write(
        &self,
        bucket: u16,
        shard: usize,
        seq: u64,
        bytes: Arc<Vec<u8>>,
    ) -> Result<SpillWriteOutcome, DistributedError> {
        RetainedFrames::check_open(self.cancelled)?;
        let key = (self.attempt, bucket, seq);
        let len = bytes.len();
        let force_spill = self.retained.force_spill && self.spill.is_some();
        let mut reserved_err = None;
        if !force_spill {
            let mut reservation =
                MemoryReservation::new(Some(self.retained.pool.clone()), "RetainedExchange");
            match reservation.try_grow(bytes.capacity()) {
                Ok(())
                    if self.spill.is_none()
                        || self.retained.pool.reserved_bytes()
                            <= self.retained.pool.limit_bytes() / 2 =>
                {
                    let frame = Frame::Hot(ChunkPayload::from_owner(ChargedPayload {
                        bytes,
                        _reservation: reservation,
                    }));
                    self.retained
                        .publish(self.job, key, frame, self.cancelled)?;
                    return Ok(SpillWriteOutcome {
                        spilled_bytes: 0,
                        created_file: false,
                    });
                }
                Ok(()) => drop(reservation),
                Err(err) => {
                    drop(reservation);
                    reserved_err = Some(err);
                }
            }
        }
        let Some(spill) = self.spill.as_ref() else {
            return Err(DistributedError::from_exec_value(
                reserved_err
                    .as_ref()
                    .expect("hot reservation must fail when no spill runtime is present"),
            ));
        };
        let shard_idx = shard % self.shards.len();
        let mut state = self.shards[shard_idx].lock();
        RetainedFrames::check_open(self.cancelled)?;
        let mut created_file = false;
        if state.writer.is_none() {
            state.writer = Some(
                spill
                    .create_spill_file("exchange")
                    .map_err(|e| DistributedError::from_io_value(&e))?,
            );
            created_file = true;
        }
        let writer = state.writer.as_mut().expect("opened shard spill writer");
        let spilled_bytes = writer
            .write_wire_chunk(&bytes)
            .map_err(|e| DistributedError::from_io_value(&e))?;
        let chunk_idx = state.staged.len();
        state.staged.push((key, chunk_idx, len));
        Ok(SpillWriteOutcome {
            spilled_bytes,
            created_file,
        })
    }

    pub(super) fn seal(self) -> Result<(), DistributedError> {
        let mut sealed = Vec::new();
        for shard in self.shards {
            let state = shard.into_inner();
            let Some(writer) = state.writer else {
                continue;
            };
            RetainedFrames::check_open(self.cancelled)?;
            let reader: Arc<dyn SpillFileReader> = Arc::from(
                writer
                    .finish()
                    .map_err(|e| DistributedError::from_io_value(&e))?,
            );
            sealed.push((reader, state.staged));
        }
        if sealed.is_empty() {
            return Ok(());
        }
        let mut jobs = self.retained.jobs.lock();
        RetainedFrames::check_open(self.cancelled)?;
        let job_frames = jobs.entry(self.job).or_default();
        for (reader, staged) in sealed {
            for (key, chunk_idx, len) in staged {
                match job_frames.entry(key) {
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        entry.insert(Arc::new(Frame::Spilled {
                            reader: Arc::clone(&reader),
                            chunk_idx,
                            len,
                        }));
                    }
                    std::collections::hash_map::Entry::Occupied(_) => {
                        return Err(DistributedError::data_corruption(
                            "Duplicate producer attempt chunk",
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}

enum Frame {
    Hot(ChunkPayload),
    Rows {
        batch: RowVector,
        _charge: MemoryReservation,
        // A local reader can take the immutable vectors directly. Reserve the first
        // remote encode in advance; concurrent remote readers share its frozen bytes.
        wire_charge: Arc<Mutex<MemoryReservation>>,
        wire: Mutex<Option<Arc<Vec<u8>>>>,
    },
    Spilled {
        reader: Arc<dyn SpillFileReader>,
        chunk_idx: usize,
        len: usize,
    },
}

struct ChargedPayload<G> {
    bytes: Arc<Vec<u8>>,
    _reservation: G,
}

impl<G> AsRef<[u8]> for ChargedPayload<G> {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

struct OwnedSpan {
    bytes: Vec<u8>,
    _reservation: MemoryReservation,
}

struct SpanSlice {
    span: Arc<OwnedSpan>,
    range: std::ops::Range<usize>,
}

impl AsRef<[u8]> for SpanSlice {
    fn as_ref(&self) -> &[u8] {
        &self.span.bytes[self.range.clone()]
    }
}

#[derive(Default)]
struct Replays {
    users: Mutex<usize>,
    changed: Condvar,
}

struct ReplayLease {
    memory: MemoryReservation,
    replays: Arc<Replays>,
}

impl Drop for ReplayLease {
    fn drop(&mut self) {
        self.memory.shrink(self.memory.bytes());
        *self.replays.users.lock() -= 1;
        self.replays.changed.notify_all();
    }
}

pub(crate) struct RetainedFrames {
    pool: Arc<MemoryPool>,
    force_spill: bool,
    jobs: Mutex<HashMap<u64, JobFrames>>,
    job_arbiters: Mutex<HashMap<u64, Arc<SpillArbiter>>>,
    replays: Arc<Replays>,
}

impl RetainedFrames {
    pub(super) fn limit_bytes(&self) -> usize {
        self.pool.limit_bytes()
    }

    /// Bytes reserved in the shuffle pool, which the worker inbox shares with these frames.
    pub(super) fn pool_reserved_bytes(&self) -> usize {
        self.pool.reserved_bytes()
    }

    /// Returns the total in-memory bytes currently pinned by hot retained frames for `job`.
    #[cfg(test)]
    pub(super) fn job_hot_bytes(&self, job: u64) -> usize {
        let jobs = self.jobs.lock();
        let Some(map) = jobs.get(&job) else {
            return 0;
        };
        map.values()
            .map(|frame| match frame.as_ref() {
                Frame::Hot(bytes) => bytes.len(),
                Frame::Rows {
                    _charge,
                    wire_charge,
                    ..
                } => _charge.bytes().saturating_add(wire_charge.lock().bytes()),
                Frame::Spilled { .. } => 0,
            })
            .fold(0usize, usize::saturating_add)
    }

    pub(super) fn force_spill(&self) -> bool {
        self.force_spill
    }

    #[cfg(test)]
    pub(super) fn new(pool: Arc<MemoryPool>) -> Self {
        Self::new_with_force_spill(pool, false)
    }

    pub(super) fn new_with_force_spill(pool: Arc<MemoryPool>, force_spill: bool) -> Self {
        Self {
            pool,
            force_spill,
            jobs: Mutex::default(),
            job_arbiters: Mutex::default(),
            replays: Arc::default(),
        }
    }

    /// Registers a job's spill arbiter so cold replay and lazy wire encoding can spill
    /// stateful operators of that job when the worker's root memory pool is tight.
    pub(super) fn set_job_arbiter(&self, job: u64, arbiter: Arc<SpillArbiter>) {
        self.job_arbiters.lock().insert(job, arbiter);
    }

    fn job_arbiter(&self, job: u64) -> Option<Arc<SpillArbiter>> {
        self.job_arbiters.lock().get(&job).cloned()
    }

    pub(super) fn begin_attempt<'a>(
        &'a self,
        job: u64,
        attempt: u64,
        num_shards: usize,
        spill: Option<Arc<dyn SpillRuntime>>,
        cancelled: &'a AtomicBool,
    ) -> AttemptSpillWriter<'a> {
        let count = num_shards.clamp(1, MAX_SPILL_SHARDS);
        AttemptSpillWriter {
            retained: self,
            job,
            attempt,
            spill,
            cancelled,
            shards: (0..count).map(|_| Mutex::default()).collect(),
        }
    }

    pub(super) fn clear(&self, job: u64) {
        self.jobs.lock().remove(&job);
        self.job_arbiters.lock().remove(&job);
    }

    /// Releases every frame of a producer attempt that never published its completion record.
    /// No consumer can select such an attempt, so its hot bytes and spill files would otherwise
    /// stay pinned until the whole job is cleared.
    pub(super) fn discard_attempt(&self, job: u64, attempt: u64) {
        self.release_attempts(job, &[attempt]);
    }

    /// Remove just these runs. Existing reads own their frames independently.
    pub(super) fn release_attempts(&self, job: u64, attempts: &[u64]) {
        let attempts: std::collections::HashSet<_> = attempts.iter().copied().collect();
        let discarded: Vec<Arc<Frame>> = {
            let mut jobs = self.jobs.lock();
            let Some(frames) = jobs.get_mut(&job) else {
                return;
            };
            let discarded = frames
                .extract_if(|key, _| attempts.contains(&key.0))
                .map(|(_, frame)| frame)
                .collect();
            if frames.is_empty() {
                jobs.remove(&job);
            }
            discarded
        };
        // Release reservations and spill readers outside the lock.
        drop(discarded);
    }

    pub(super) fn write(
        &self,
        job: u64,
        key: FrameKey,
        bytes: Arc<Vec<u8>>,
        spill: Option<&Arc<dyn SpillRuntime>>,
        cancelled: &AtomicBool,
    ) -> Result<u64, DistributedError> {
        Self::check_open(cancelled)?;
        let len = bytes.len();
        let mut spilled = 0;
        let force_spill = self.force_spill && spill.is_some();
        let mut reservation = MemoryReservation::new(Some(self.pool.clone()), "RetainedExchange");
        let reserved = if force_spill {
            Ok(())
        } else {
            reservation.try_grow(bytes.capacity())
        };
        // With scratch enabled, use at most half the shared worker pool for hot
        // retention. Leave room to read cold frames before this job is cleared.
        let keep_hot = !force_spill
            && reserved.is_ok()
            && (spill.is_none() || self.pool.reserved_bytes() <= self.pool.limit_bytes() / 2);
        let frame = if keep_hot {
            Frame::Hot(ChunkPayload::from_owner(ChargedPayload {
                bytes,
                _reservation: reservation,
            }))
        } else {
            let Some(spill) = spill else {
                return Err(DistributedError::from_exec_value(&reserved.unwrap_err()));
            };
            drop(reservation);
            let mut f = spill
                .create_spill_file("exchange")
                .map_err(|e| DistributedError::from_io_value(&e))?;
            spilled = f
                .write_wire_chunk(&bytes)
                .map_err(|e| DistributedError::from_io_value(&e))?;
            Frame::Spilled {
                reader: Arc::from(
                    f.finish()
                        .map_err(|e| DistributedError::from_io_value(&e))?,
                ),
                chunk_idx: 0,
                len,
            }
        };
        self.publish(job, key, frame, cancelled)?;
        Ok(spilled)
    }

    fn check_open(cancelled: &AtomicBool) -> Result<(), DistributedError> {
        if cancelled.load(Ordering::Acquire) {
            return Err(DistributedError::cancelled("Retained exchange job closed"));
        }
        Ok(())
    }

    fn publish(
        &self,
        job: u64,
        key: FrameKey,
        frame: Frame,
        cancelled: &AtomicBool,
    ) -> Result<(), DistributedError> {
        let mut jobs = self.jobs.lock();
        // ClearJob marks this generation cancelled before removing its frames.
        Self::check_open(cancelled)?;
        match jobs.entry(job).or_default().entry(key) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(Arc::new(frame));
                Ok(())
            }
            std::collections::hash_map::Entry::Occupied(_) => Err(
                DistributedError::data_corruption("Duplicate producer attempt chunk"),
            ),
        }
    }

    pub(super) fn try_write_local(
        &self,
        job: u64,
        attempt: u64,
        bucket: u16,
        seq: &AtomicU64,
        batch: &RowVector,
        cancelled: &AtomicBool,
    ) -> Result<bool, DistributedError> {
        let cap = self.pool.limit_bytes() / 4;
        if self.pool.reserved_bytes() >= cap {
            return Ok(false);
        }
        let mut wire_charge =
            MemoryReservation::new(Some(self.pool.clone()), "Retained local encoding");
        let bound = goose_vector::GooseFrame::encode_workspace_bound(batch).saturating_add(8);
        if wire_charge.try_grow(bound).is_err() || self.pool.reserved_bytes() > cap {
            return Ok(false);
        }
        // The reserved encoding workspace also covers repacking before publication.
        // A dense hash scatter can still hold its parent variable-width arena.
        let batch = batch.compact();
        let Ok(charge) = crate::spill_buffer::charge_batch(
            &batch,
            Some(self.pool.clone()),
            "Retained local rows",
            None,
        ) else {
            return Ok(false);
        };
        if self.pool.reserved_bytes() > cap {
            return Ok(false);
        }
        let key = (attempt, bucket, seq.fetch_add(1, Ordering::Relaxed));
        self.publish(
            job,
            key,
            Frame::Rows {
                batch,
                _charge: charge,
                wire_charge: Arc::new(Mutex::new(wire_charge)),
                wire: Mutex::default(),
            },
            cancelled,
        )?;
        Ok(true)
    }

    pub(super) fn local_batch(&self, job: u64, key: FrameKey) -> Option<RowVector> {
        let jobs = self.jobs.lock();
        match jobs.get(&job)?.get(&key)?.as_ref() {
            Frame::Rows { batch, .. } => Some(batch.clone()),
            _ => None,
        }
    }

    pub(super) fn has_spilled_frame(&self, job: u64, key: FrameKey) -> bool {
        let jobs = self.jobs.lock();
        matches!(
            jobs.get(&job).and_then(|m| m.get(&key)).map(Arc::as_ref),
            Some(Frame::Spilled { .. })
        )
    }

    fn is_frame_cancelled(&self, job: u64, key: FrameKey, frame: &Arc<Frame>) -> bool {
        self.jobs
            .lock()
            .get(&job)
            .and_then(|frames| frames.get(&key))
            .is_none_or(|current| !Arc::ptr_eq(current, frame))
            || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
    }

    fn retry_job_reservation<T>(
        &self,
        job: u64,
        key: FrameKey,
        frame: &Arc<Frame>,
        mut op: impl FnMut() -> exn::Result<T, ExecError>,
    ) -> Result<T, DistributedError> {
        let Some(arbiter) = self.job_arbiter(job) else {
            return op().map_err(|e| DistributedError::from_exec_value(&e));
        };
        let check_cancelled = || {
            if self.is_frame_cancelled(job, key, frame) {
                exn::bail!(ExecError::cancelled("Retained replay cancelled"));
            }
            Ok(())
        };
        arbiter
            .retry(op, check_cancelled)
            .map_err(|e| DistributedError::from_exec_value(&e))
    }

    fn reserve_replay(
        &self,
        job: u64,
        key: FrameKey,
        frame: &Arc<Frame>,
        peak: usize,
    ) -> Result<ReplayLease, DistributedError> {
        let mut users = self.replays.users.lock();
        let mut memory = MemoryReservation::new(Some(self.pool.clone()), "RetainedReplay");
        loop {
            if self.is_frame_cancelled(job, key, frame) {
                return Err(DistributedError::cancelled("Retained replay cancelled"));
            }
            match memory.try_grow(peak) {
                Ok(()) => {
                    *users += 1;
                    return Ok(ReplayLease {
                        memory,
                        replays: self.replays.clone(),
                    });
                }
                Err(e) if *users == 0 && peak <= self.pool.limit_bytes() => {
                    let Some(arbiter) = self.job_arbiter(job) else {
                        return Err(DistributedError::from_exec_value(&e));
                    };
                    let check_cancelled = || {
                        if self.is_frame_cancelled(job, key, frame) {
                            exn::bail!(ExecError::cancelled("Retained replay cancelled"));
                        }
                        Ok(())
                    };
                    // Release `users` before arbitrating spills so concurrent replays are never
                    // blocked behind spill I/O and no lock is held across consumer spill callbacks.
                    let retry_res = MutexGuard::unlocked(&mut users, || {
                        arbiter.retry(|| memory.try_grow(peak), check_cancelled)
                    });
                    retry_res.map_err(|err| DistributedError::from_exec_value(&err))?;
                    if self.is_frame_cancelled(job, key, frame) {
                        return Err(DistributedError::cancelled("Retained replay cancelled"));
                    }
                    *users += 1;
                    return Ok(ReplayLease {
                        memory,
                        replays: self.replays.clone(),
                    });
                }
                Err(e) if *users == 0 || peak > self.pool.limit_bytes() => {
                    return Err(DistributedError::from_exec_value(&e));
                }
                Err(_) => {
                    self.replays
                        .changed
                        .wait_for(&mut users, std::time::Duration::from_millis(10));
                }
            }
        }
    }

    pub(super) fn read(
        &self,
        job: u64,
        key: FrameKey,
    ) -> Result<Option<ChunkPayload>, DistributedError> {
        self.read_profiled(job, key, None)
    }

    pub(super) fn read_profiled(
        &self,
        job: u64,
        key: FrameKey,
        peer: Option<&crate::metrics::shuffle::PeerCounters>,
    ) -> Result<Option<ChunkPayload>, DistributedError> {
        use crate::metrics::shuffle::ShuffleMetric as M;
        use crate::metrics::shuffle::{self};
        let Some(frame) = self
            .jobs
            .lock()
            .get(&job)
            .and_then(|m| m.get(&key))
            .cloned()
        else {
            return Ok(None);
        };
        match frame.as_ref() {
            Frame::Hot(bytes) => Ok(Some(bytes.clone())),
            Frame::Rows {
                batch,
                wire_charge,
                wire,
                ..
            } => {
                let mut cached = wire.lock();
                let bytes = if let Some(bytes) = cached.as_ref() {
                    bytes.clone()
                } else {
                    let started = peer.and_then(|_| shuffle::cpu_now());
                    let mut encoder = goose_vector::RowVectorChunkEncoder::default();
                    encoder
                        .try_push(batch)
                        .map_err(|e| DistributedError::from_vector_value(&e))?;
                    let bytes = Arc::new(encoder.finish_maybe_compressed(false));
                    if let Some(peer) = peer {
                        shuffle::record(
                            peer,
                            &[
                                (M::EncodedFrames, 1),
                                (M::RawBytes, bytes.len() as u64),
                                (M::EncodedBytes, bytes.len() as u64),
                                shuffle::cpu_delta(M::EncodeCpuNs, started),
                            ],
                        );
                    }
                    let capacity = bytes.capacity();
                    let resized = wire_charge.lock().try_resize(capacity);
                    if let Err(err) = resized {
                        if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                            MutexGuard::unlocked(&mut cached, || {
                                self.retry_job_reservation(job, key, &frame, || {
                                    wire_charge.lock().try_resize(capacity)
                                })
                            })?;
                            if let Some(existing) = cached.as_ref() {
                                return Ok(Some(ChunkPayload::from_owner(ChargedPayload {
                                    bytes: existing.clone(),
                                    _reservation: wire_charge.clone(),
                                })));
                            }
                        } else {
                            return Err(DistributedError::from_exec_value(&err));
                        }
                    }
                    *cached = Some(bytes.clone());
                    bytes
                };
                Ok(Some(ChunkPayload::from_owner(ChargedPayload {
                    bytes,
                    _reservation: wire_charge.clone(),
                })))
            }
            Frame::Spilled {
                reader: f,
                chunk_idx,
                len,
            } => {
                // Row-only spill providers can materialize a returned binary value
                // alongside their read workspace. Keep that copy inside the lease.
                let peak = f
                    .read_working_bytes(*chunk_idx)
                    .unwrap_or(len.saturating_mul(2))
                    .saturating_add(*len);
                let mut reservation = self.reserve_replay(job, key, &frame, peak)?;
                let bytes = f
                    .read_wire_chunk(*chunk_idx)
                    .map_err(|e| DistributedError::from_io_value(&e))?;
                if bytes.len() != *len {
                    return Err(DistributedError::data_corruption(
                        "Invalid retained shuffle frame length",
                    ));
                }
                let capacity = bytes.capacity();
                self.retry_job_reservation(job, key, &frame, || {
                    reservation.memory.try_resize(capacity)
                })?;
                Ok(Some(ChunkPayload::from_owner(ChargedPayload {
                    bytes: Arc::new(bytes),
                    _reservation: reservation,
                })))
            }
        }
    }

    /// Reads multiple frames for the same job, coalescing consecutive cold frames that share one
    /// spill file into a single sequential positional read.
    pub(super) fn read_batch(
        &self,
        job: u64,
        keys: &[FrameKey],
    ) -> Result<Vec<Option<ChunkPayload>>, DistributedError> {
        self.read_batch_profiled(job, keys, None)
    }

    /// Reads a non-empty prefix of `keys` whose estimated payload stays within `max_bytes`
    /// (always reading at least `keys[0]` if present), coalescing consecutive cold frames that
    /// share one spill file into a single sequential positional read.
    pub(super) fn read_batch_bounded(
        &self,
        job: u64,
        keys: &[FrameKey],
        max_bytes: usize,
        peer: Option<&crate::metrics::shuffle::PeerCounters>,
    ) -> Result<Vec<ChunkPayload>, DistributedError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let take = {
            let jobs = self.jobs.lock();
            let Some(map) = jobs.get(&job) else {
                return Ok(Vec::new());
            };
            let mut acc = 0usize;
            let mut count = 0usize;
            for key in keys {
                let Some(frame) = map.get(key) else {
                    break;
                };
                let est = match frame.as_ref() {
                    Frame::Hot(bytes) => bytes.len(),
                    Frame::Spilled { len, .. } => *len,
                    Frame::Rows { batch, .. } => batch.approx_memory_bytes().max(1),
                };
                if count > 0 && acc.saturating_add(est) > max_bytes {
                    break;
                }
                acc = acc.saturating_add(est);
                count += 1;
            }
            count
        };
        if take == 0 {
            return Ok(Vec::new());
        }
        let items = self.read_batch_profiled(job, &keys[..take], peer)?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let Some(chunk) = item else {
                break;
            };
            out.push(chunk);
        }
        Ok(out)
    }

    fn read_batch_profiled(
        &self,
        job: u64,
        keys: &[FrameKey],
        peer: Option<&crate::metrics::shuffle::PeerCounters>,
    ) -> Result<Vec<Option<ChunkPayload>>, DistributedError> {
        if keys.len() <= 1 {
            return keys
                .iter()
                .map(|&k| self.read_profiled(job, k, peer))
                .collect();
        }
        let frames: Vec<Option<Arc<Frame>>> = {
            let jobs = self.jobs.lock();
            match jobs.get(&job) {
                Some(map) => keys.iter().map(|k| map.get(k).cloned()).collect(),
                None => return Ok(vec![None; keys.len()]),
            }
        };
        let mut out = Vec::with_capacity(keys.len());
        let mut i = 0;
        while i < frames.len() {
            let Some(first_frame) = frames[i].as_ref() else {
                out.push(None);
                i += 1;
                continue;
            };
            let Frame::Spilled {
                reader: first_reader,
                chunk_idx: first_idx,
                len: first_len,
            } = first_frame.as_ref()
            else {
                out.push(self.read_profiled(job, keys[i], peer)?);
                i += 1;
                continue;
            };
            // Gather consecutive spilled frames backed by the exact same spill file.
            let mut end = i + 1;
            let mut indices = vec![*first_idx];
            let mut expected_lens = vec![*first_len];
            let mut total_bytes = *first_len;
            while end < frames.len() {
                if let Some(next_frame) = frames[end].as_ref()
                    && let Frame::Spilled {
                        reader: next_reader,
                        chunk_idx: next_idx,
                        len: next_len,
                    } = next_frame.as_ref()
                    && Arc::ptr_eq(first_reader, next_reader)
                    && total_bytes.saturating_add(*next_len) <= 2 * 1024 * 1024
                {
                    indices.push(*next_idx);
                    expected_lens.push(*next_len);
                    total_bytes = total_bytes.saturating_add(*next_len);
                    end += 1;
                    continue;
                }
                break;
            }
            if indices.len() == 1 {
                out.push(self.read_profiled(job, keys[i], peer)?);
                i += 1;
                continue;
            }
            // Reserve workspace for the coalesced zero-copy span inside the shuffle pool,
            // covering up to `indices.len() - 1` inter-chunk gaps of <= 64 KiB plus allocator
            // headroom. Fall back to single-frame reads if the pool is too tight for the batch.
            let peak = total_bytes.saturating_add(indices.len().saturating_mul(64 * 1024));
            if peak > self.pool.limit_bytes() / 4 {
                for &k in &keys[i..end] {
                    out.push(self.read_profiled(job, k, peer)?);
                }
                i = end;
                continue;
            }
            let mut lease = match self.reserve_replay(job, keys[i], first_frame, peak) {
                Ok(lease) => lease,
                Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                    for &k in &keys[i..end] {
                        out.push(self.read_profiled(job, k, peer)?);
                    }
                    i = end;
                    continue;
                }
                Err(err) => return Err(err),
            };
            let spans = first_reader
                .read_wire_chunks(&indices)
                .map_err(|e| DistributedError::from_io_value(&e))?;
            let total_ranges: usize = spans.iter().map(|s| s.ranges.len()).sum();
            if total_ranges != expected_lens.len() {
                return Err(DistributedError::data_corruption(
                    "Invalid coalesced shuffle frame count",
                ));
            }
            let mut len_iter = expected_lens.into_iter();
            for span in spans {
                let mut res = MemoryReservation::new(Some(self.pool.clone()), "RetainedReplay");
                let cap = span.bytes.capacity();
                self.retry_job_reservation(job, keys[i], first_frame, || {
                    res.take_charge(&mut lease.memory, cap)
                })?;
                let owned = Arc::new(OwnedSpan {
                    bytes: span.bytes,
                    _reservation: res,
                });
                for range in span.ranges {
                    let expected_len = len_iter.next().expect("verified range count");
                    if range.len() != expected_len {
                        return Err(DistributedError::data_corruption(
                            "Invalid retained shuffle frame length",
                        ));
                    }
                    out.push(Some(ChunkPayload::from_owner(SpanSlice {
                        span: Arc::clone(&owned),
                        range,
                    })));
                }
            }
            drop(lease);
            i = end;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::Vector;

    use super::*;
    #[cfg(target_os = "linux")]
    #[test]
    fn cold_producer_frames_bound_descriptors_and_survive_inflight_cleanup() {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(&root));
        let spill: Arc<dyn SpillRuntime> = disk.clone();
        let store = RetainedFrames::new(MemoryPool::new(256));
        let cancelled = AtomicBool::new(false);
        for seq in 0..1024u64 {
            let mut bytes = Vec::with_capacity(512);
            bytes.extend_from_slice(&seq.to_le_bytes());
            store
                .write(1, (7, 1, seq), Arc::new(bytes), Some(&spill), &cancelled)
                .unwrap();
        }
        assert_eq!(spill.files_created(), 1024);
        for seq in (0..1024u64).rev() {
            assert_eq!(
                store.read(1, (7, 1, seq)).unwrap().as_deref(),
                Some(seq.to_le_bytes().as_slice())
            );
        }
        let open = std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
            .filter(|path| {
                path.starts_with(disk.query_dir())
                    && path.extension().is_some_and(|ext| ext == "gsf")
            })
            .count();
        assert!(open <= 16, "{open} open retained spill files");
        let key = (7, 1, 431);
        let inflight = store.jobs.lock()[&1][&key].clone();
        store.clear(1);
        assert!(store.read(1, key).unwrap().is_none());
        let Frame::Spilled { reader, .. } = inflight.as_ref() else {
            panic!("expected cold frame")
        };
        assert_eq!(reader.read_wire_chunk(0).unwrap(), 431u64.to_le_bytes());
        drop(inflight);
        assert_eq!(std::fs::read_dir(disk.query_dir()).unwrap().count(), 0);
        drop(spill);
        drop(disk);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn committed_local_rows_share_vectors_and_encode_once_for_remote_readers() {
        let pool = MemoryPool::new(1 << 20);
        let store = RetainedFrames::new(pool.clone());
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(7), 16))],
        )
        .unwrap();
        let cancelled = AtomicBool::new(false);
        let seq = AtomicU64::new(0);
        assert!(
            store
                .try_write_local(1, 17, 2, &seq, &batch, &cancelled)
                .unwrap()
        );
        let key = (17, 2, 0);
        let local = store.local_batch(1, key).unwrap();
        assert!(Arc::ptr_eq(&local.columns[0], &batch.columns[0]));
        let first = store.read(1, key).unwrap().unwrap();
        let second = store.read(1, key).unwrap().unwrap();
        assert_eq!(first.as_ptr(), second.as_ptr());
        let decoded = goose_vector::decode_row_vector_chunk(&first).unwrap();
        assert_eq!(decoded[0].num_rows, 16);
        assert_eq!(decoded[0].get_row(0), batch.get_row(0));
        drop(local);
        store.clear(1);
        assert!(store.local_batch(1, key).is_none());
        assert!(pool.reserved_bytes() >= first.len());
        drop((first, second));
        assert_eq!(pool.reserved_bytes(), 0);
        let tight = RetainedFrames::new(MemoryPool::new(1));
        assert!(
            !tight
                .try_write_local(1, 18, 2, &seq, &batch, &cancelled)
                .unwrap()
        );
        assert_eq!(seq.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn retained_scatter_releases_sparse_parent_text_slab() {
        let pool = MemoryPool::new(128 << 10);
        let store = RetainedFrames::new(pool.clone());
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
        let values = (0..4096)
            .map(|n| ScalarValue::Utf8(format!("{n:064}")))
            .collect::<Vec<_>>();
        let parent = RowVector::new(
            schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &values).unwrap(),
            )],
        )
        .unwrap();
        let shard = parent.take_shared(&[17, 3030]);
        assert!(shard.selection.is_none());
        assert!(shard.approx_memory_bytes() >= 256 << 10);
        let cancelled = AtomicBool::new(false);
        let seq = AtomicU64::new(0);
        assert!(
            store
                .try_write_local(1, 17, 2, &seq, &shard, &cancelled)
                .unwrap()
        );
        let local = store.local_batch(1, (17, 2, 0)).unwrap();
        assert!(local.approx_memory_bytes() < 4096);
        assert_eq!(local.get_row(0), parent.get_row(17));
        assert_eq!(local.get_row(1), parent.get_row(3030));
        assert!(pool.peak_bytes() <= 32 << 10);
        store.clear(1);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn inbox_and_retained_exchange_share_the_worker_limit() {
        let pool = MemoryPool::new(100);
        let inbox = crate::distributed::inbox::WorkerInbox::with_pool(pool.clone());
        let frames = RetainedFrames::new(pool.clone());
        let cancelled = AtomicBool::new(false);
        inbox.open(1);
        frames
            .write(2, (1, 0, 0), Arc::new(vec![7; 65]), None, &cancelled)
            .unwrap();
        let error = inbox.push_wire(1, 1, 0, vec![1; 32], 100).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert!(error.message.contains("backing reservation refused"));
        assert!(error.message.contains("currently reserved 65 bytes"));
        assert_eq!(pool.reserved_bytes(), 65);
        frames.clear(2);
        assert!(inbox.push_wire(1, 1, 0, vec![1; 32], 100).unwrap());
        assert!(
            frames
                .write(2, (1, 0, 0), Arc::new(vec![7; 65]), None, &cancelled)
                .is_err()
        );
        inbox.clear(1).unwrap();
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn hot_replays_and_rpc_body_share_one_charge_through_clear() {
        use crate::distributed::protocol::WireMessage;
        let pool = MemoryPool::new(4096);
        let store = RetainedFrames::new(pool.clone());
        let bytes = Arc::new(vec![42; 4096]);
        let original = bytes.as_ptr();
        let key = (1, 0, 0);
        store
            .write(1, key, bytes, None, &AtomicBool::new(false))
            .unwrap();
        let local = store.read(1, key).unwrap().unwrap();
        let message = WireMessage::CommittedChunk {
            bytes: store.read(1, key).unwrap().unwrap(),
        };
        let (prefix, body) = message.payload_parts();
        assert_eq!(body.as_ptr(), original);
        assert_eq!(local.as_ptr(), original);
        assert_eq!(prefix.len(), 5);
        store.clear(1);
        drop(local);
        assert_eq!(pool.reserved_bytes(), 4096);
        drop(message);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn cold_fanout_shares_bounded_workspace_and_releases_on_clear() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let spill: Arc<dyn SpillRuntime> = Arc::new(goose_io::DiskSpillRuntime::new(&root));
        let pool = MemoryPool::new(22_000);
        let store = RetainedFrames::new(pool.clone());
        let key = (2, 0, 0);
        let flag = AtomicBool::new(false);
        let mut other = MemoryReservation::new(Some(pool.clone()), "fixture");
        other.try_grow(15_000).unwrap();
        store
            .write(1, key, Arc::new(vec![9; 8192]), Some(&spill), &flag)
            .unwrap();
        drop(other);
        let first = store.read(1, key).unwrap().unwrap();
        assert_eq!(pool.reserved_bytes(), first.len());
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let later = scope.spawn(|| store.read(1, key));
            // Holding the returned payload across a send can block another cold mount.
            let signal = scope.spawn(move || tx.send(later.join().unwrap()).unwrap());
            assert!(matches!(
                rx.recv_timeout(Duration::from_millis(30)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ));
            drop(first);
            let second = rx
                .recv_timeout(Duration::from_secs(3))
                .unwrap()
                .unwrap()
                .unwrap();
            signal.join().unwrap();
            assert_eq!(second.as_ref(), vec![9; 8192]);
            store.clear(1);
            assert_eq!(pool.reserved_bytes(), second.len());
            drop(second);
        });
        assert_eq!(pool.reserved_bytes(), 0);
        drop(spill);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cancelled_spill_cannot_publish_into_reopened_job() {
        use std::sync::mpsc;
        use std::time::Duration;

        use goose_io::DiskSpillRuntime;
        use goose_vector::IoError;
        use goose_vector::SpillFileWriter;

        struct PausedSpill {
            disk: DiskSpillRuntime,
            opened: mpsc::SyncSender<()>,
            resume: Mutex<mpsc::Receiver<()>>,
        }
        impl SpillRuntime for PausedSpill {
            fn create_spill_file(
                &self,
                tag: &str,
            ) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
                let writer = self.disk.create_spill_file(tag)?;
                self.opened.send(()).unwrap();
                self.resume
                    .lock()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
                Ok(writer)
            }

            fn bytes_spilled(&self) -> u64 {
                self.disk.bytes_spilled()
            }
            fn files_created(&self) -> u64 {
                self.disk.files_created()
            }
        }

        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let (opened, ready) = mpsc::sync_channel(1);
        let (resume, proceed) = mpsc::sync_channel(1);
        let disk = Arc::new(PausedSpill {
            disk: DiskSpillRuntime::new(&root),
            opened,
            resume: Mutex::new(proceed),
        });
        let spill: Arc<dyn SpillRuntime> = disk.clone();
        let pool = MemoryPool::new(64);
        let retained = RetainedFrames::new(pool.clone());
        let inbox = crate::distributed::inbox::WorkerInbox::with_pool(pool.clone());
        let key = (4, 1, 2);
        inbox.open(1);
        let old_job = inbox.flag(1).unwrap();
        std::thread::scope(|scope| {
            let late = scope
                .spawn(|| retained.write(1, key, Arc::new(vec![7; 128]), Some(&spill), &old_job));
            ready.recv_timeout(Duration::from_secs(5)).unwrap();
            // The producer already owns its file. Clear and reuse this numeric ID
            // before allowing it to finish writing and try to publish the reader.
            inbox.clear(1).unwrap();
            retained.clear(1);
            inbox.open(1);
            let new_job = inbox.flag(1).unwrap();
            retained
                .write(1, key, Arc::new(vec![8]), None, &new_job)
                .unwrap();
            resume.send(()).unwrap();
            assert_eq!(
                late.join().unwrap().unwrap_err().code,
                goose_ir::ErrorCode::Cancelled
            );
        });
        assert_eq!(
            retained.read(1, key).unwrap().as_deref(),
            Some([8].as_slice())
        );
        assert_eq!(pool.reserved_bytes(), 1);
        assert_eq!(spill.files_created(), 1);
        assert!(spill.bytes_spilled() > 0);
        assert!(!std::fs::read_dir(disk.disk.query_dir()).unwrap().any(|f| {
            f.unwrap()
                .path()
                .extension()
                .is_some_and(|ext| ext == "gsf")
        }));
        inbox.clear(1).unwrap();
        retained.clear(1);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(spill);
        drop(disk);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn retained_output_is_immutable_and_replayable_until_job_cleanup() {
        let store = RetainedFrames::new(MemoryPool::new(10));
        let cancelled = AtomicBool::new(false);
        let key = (3, 0, 1);
        store
            .write(1, key, Arc::new(vec![2, 4, 6]), None, &cancelled)
            .unwrap();
        assert!(
            store
                .write(1, key, Arc::new(vec![9]), None, &cancelled)
                .is_err()
        );
        assert_eq!(
            store.read(1, key).unwrap().as_deref(),
            Some([2, 4, 6].as_slice())
        );
        assert_eq!(
            store.read(1, key).unwrap().as_deref(),
            Some([2, 4, 6].as_slice())
        );
        assert!(
            store
                .write(1, (4, 0, 1), Arc::new(vec![0; 8]), None, &cancelled)
                .is_err()
        );
        assert!(store.read(2, key).unwrap().is_none());
        store.clear(1);
        assert_eq!(store.pool.reserved_bytes(), 0);
        assert!(store.read(1, key).unwrap().is_none());
    }

    #[test]
    fn failed_attempt_frames_release_without_clearing_the_job() {
        let store = RetainedFrames::new(MemoryPool::new(1 << 20));
        let cancelled = AtomicBool::new(false);
        for seq in 0..4 {
            store
                .write(1, (7, 0, seq), Arc::new(vec![1; 64]), None, &cancelled)
                .unwrap();
        }
        store
            .write(1, (8, 0, 0), Arc::new(vec![2; 64]), None, &cancelled)
            .unwrap();
        let committed = store.pool.reserved_bytes();
        store.discard_attempt(1, 7);
        assert!(store.pool.reserved_bytes() < committed);
        assert!(store.read(1, (7, 0, 0)).unwrap().is_none());
        assert_eq!(
            store.read(1, (8, 0, 0)).unwrap().as_deref(),
            Some([2; 64].as_slice())
        );
        store.discard_attempt(1, 8);
        store.discard_attempt(2, 8);
        assert_eq!(store.pool.reserved_bytes(), 0);
        assert_eq!(store.job_hot_bytes(1), 0);
    }

    #[test]
    fn attempt_spill_writer_coalesces_shards_batch_reads_and_cleans_up_on_cancel() {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(&root));
        let spill: Arc<dyn SpillRuntime> = disk.clone();
        // Force spill even with a generous shuffle pool (64 MiB).
        let pool = MemoryPool::new(64 << 20);
        let store = RetainedFrames::new_with_force_spill(pool.clone(), true);
        let cancelled = AtomicBool::new(false);

        let writer = store.begin_attempt(1, 9, 8, Some(spill.clone()), &cancelled);
        let mut created_files = 0usize;
        for seq in 0..128u64 {
            for shard in 0..8usize {
                let bucket = (shard * 8 + (seq as usize % 8)) as u16;
                let mut payload = vec![(shard as u8) ^ (seq as u8); 4096];
                payload[..8].copy_from_slice(&seq.to_le_bytes());
                let outcome = writer.write(bucket, shard, seq, Arc::new(payload)).unwrap();
                assert!(outcome.spilled_bytes == 4096);
                if outcome.created_file {
                    created_files += 1;
                }
            }
        }
        // 1,024 spilled frames across 64 virtual buckets coalesce into exactly 8 shard files.
        assert_eq!(created_files, 8);
        assert_eq!(spill.files_created(), 8);
        assert_eq!(pool.reserved_bytes(), 0);
        writer.seal().unwrap();

        // Coalesced batch read returns exact payloads and releases memory on drop.
        let batch_keys: Vec<FrameKey> = (0..8u64).map(|s| (9, 0, s * 8)).collect();
        let batch = store.read_batch(1, &batch_keys).unwrap();
        assert_eq!(batch.len(), 8);
        for (i, item) in batch.iter().enumerate() {
            let bytes = item.as_ref().expect("spilled frame present");
            let expected_seq = (i as u64) * 8;
            assert_eq!(&bytes[..8], &expected_seq.to_le_bytes());
            assert_eq!(bytes.len(), 4096);
        }
        drop(batch);
        assert_eq!(pool.reserved_bytes(), 0);

        // Cancelled attempt drops partial spill files without publishing.
        let cancel_flag = AtomicBool::new(false);
        let aborted = store.begin_attempt(2, 10, 4, Some(spill.clone()), &cancel_flag);
        aborted.write(0, 0, 0, Arc::new(vec![1; 512])).unwrap();
        cancel_flag.store(true, Ordering::Release);
        assert!(aborted.seal().is_err());
        assert!(store.read(2, (10, 0, 0)).unwrap().is_none());

        store.clear(1);
        assert_eq!(std::fs::read_dir(disk.query_dir()).unwrap().count(), 0);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(spill);
        drop(disk);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn attempt_spill_writer_keeps_each_of_32_consumers_in_its_own_file() {
        const CONSUMERS: usize = 32;
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(&root));
        let spill: Arc<dyn SpillRuntime> = disk.clone();
        let pool = MemoryPool::new(64 << 20);
        let store = RetainedFrames::new_with_force_spill(pool.clone(), true);
        let cancelled = AtomicBool::new(false);
        let writer = store.begin_attempt(1, 12, CONSUMERS, Some(spill.clone()), &cancelled);
        assert_eq!(writer.shards.len(), CONSUMERS);
        let mut created_files = 0usize;
        for seq in 0..4u64 {
            for shard in 0..CONSUMERS {
                let outcome = writer
                    .write(shard as u16, shard, seq, Arc::new(vec![shard as u8; 256]))
                    .unwrap();
                created_files += usize::from(outcome.created_file);
            }
        }
        assert_eq!(created_files, CONSUMERS);
        assert_eq!(spill.files_created(), CONSUMERS as u64);
        for (shard, state) in writer.shards.iter().enumerate() {
            let state = state.lock();
            assert!(
                state
                    .staged
                    .iter()
                    .all(|((_, bucket, _), _, _)| { usize::from(*bucket) == shard })
            );
            assert_eq!(state.staged.len(), 4);
        }
        writer.seal().unwrap();
        for shard in 0..CONSUMERS as u16 {
            let keys: Vec<FrameKey> = (0..4).map(|seq| (12, shard, seq)).collect();
            for item in store.read_batch(1, &keys).unwrap() {
                assert_eq!(&*item.unwrap(), &vec![shard as u8; 256][..]);
            }
        }
        store.clear(1);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(spill);
        drop(disk);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn read_batch_reserves_multi_gap_coalesced_span_headroom() {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(&root));
        let spill: Arc<dyn SpillRuntime> = disk.clone();
        // Pool sized so `peak <= pool / 4` holds for 4x 32 KiB chunks + 3x 48 KiB interleaved
        // bucket gaps (272 KiB span vs 384 KiB peak), verifying `take_charge` needs no surprise
        // extra growth beyond the reserved lease.
        let pool = MemoryPool::new(2 << 20);
        let store = RetainedFrames::new_with_force_spill(pool.clone(), true);
        let cancelled = AtomicBool::new(false);

        let writer = store.begin_attempt(1, 11, 1, Some(spill.clone()), &cancelled);
        for seq in 0..4u64 {
            // Target bucket 0 chunk (32 KiB)
            let mut target = vec![0xAA; 32 * 1024];
            target[..8].copy_from_slice(&seq.to_le_bytes());
            writer.write(0, 0, seq, Arc::new(target)).unwrap();
            // Interleaved bucket 1 chunk (48 KiB <= 64 KiB COALESCE_MAX_GAP_BYTES)
            writer
                .write(1, 0, seq, Arc::new(vec![0x55; 48 * 1024]))
                .unwrap();
        }
        writer.seal().unwrap();

        // Pin memory so only `peak` (128 KiB + 4 * 64 KiB = 384 KiB) remains in the pool.
        let mut pinned = MemoryReservation::new(Some(pool.clone()), "Pin");
        pinned.try_grow((2 << 20) - (384 * 1024)).unwrap();

        let keys: Vec<FrameKey> = (0..4u64).map(|s| (11, 0, s)).collect();
        let batch = store.read_batch(1, &keys).unwrap();
        assert_eq!(batch.len(), 4);
        for (i, item) in batch.iter().enumerate() {
            let bytes = item.as_ref().expect("spilled frame present");
            assert_eq!(&bytes[..8], &(i as u64).to_le_bytes());
            assert_eq!(bytes.len(), 32 * 1024);
        }
        drop(batch);
        drop(pinned);
        store.clear(1);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(spill);
        drop(disk);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn retained_replay_spills_registered_job_operator_instead_of_failing() {
        use goose_ir::Field;
        use goose_ir::ScalarValue;
        use goose_vector::Vector;

        use crate::metrics::OperatorMetrics;
        use crate::operators::hash_join::spill::GraceBuildCollector;
        use crate::spill_arbiter::SpillConsumer;

        const LIMIT: usize = 512 << 10;
        let root_dir = std::env::temp_dir().join(goose_io::new_run_id());
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(&root_dir));
        let spill: Arc<dyn SpillRuntime> = disk.clone();
        let root_pool = MemoryPool::new(LIMIT);
        let shuffle_pool = root_pool.child(LIMIT);
        let store = RetainedFrames::new_with_force_spill(shuffle_pool, true);
        let cancelled = AtomicBool::new(false);

        let writer = store.begin_attempt(1, 7, 1, Some(spill.clone()), &cancelled);
        for seq in 0..3u64 {
            let mut payload = vec![0xCD; 24 * 1024];
            payload[..8].copy_from_slice(&seq.to_le_bytes());
            writer.write(0, 0, seq, Arc::new(payload)).unwrap();
        }
        writer.seal().unwrap();

        let arbiter = Arc::new(SpillArbiter::new(LIMIT));
        store.set_job_arbiter(1, arbiter.clone());
        let exec_pool = MemoryPool::for_execution(
            Some(&root_pool.child_with_arbiter(LIMIT, arbiter.clone())),
            None,
        );
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let collector = Arc::new(GraceBuildCollector::new(
            vec![goose_ir::col("x")],
            spill.clone(),
            OperatorMetrics::new_arc(),
            Some(exec_pool.clone()),
            1,
            1,
        ));
        let registration = exec_pool.spill_arbiter.register(&collector);
        let mut next = 1i64;
        while root_pool.available_bytes() >= 32 * 1024 {
            let vals: Vec<_> = (next..next + 512).map(ScalarValue::Int64).collect();
            let batch = RowVector::new(
                schema.clone(),
                vec![Arc::new(
                    Vector::from_scalars(&DataType::Int64, &vals).unwrap(),
                )],
            )
            .unwrap();
            collector.ingest_batch(batch).unwrap();
            next += 512;
        }
        assert!(collector.reclaimable_bytes() > LIMIT / 2);
        let spilled_before = disk.bytes_spilled();

        let keys: Vec<FrameKey> = (0..3u64).map(|s| (7, 0, s)).collect();
        let batch = store.read_batch(1, &keys).unwrap();
        assert_eq!(batch.len(), 3);
        for (i, item) in batch.iter().enumerate() {
            let bytes = item.as_ref().expect("replayed frame");
            assert_eq!(&bytes[..8], &(i as u64).to_le_bytes());
            assert_eq!(bytes.len(), 24 * 1024);
        }
        assert!(disk.bytes_spilled() > spilled_before);
        drop((batch, registration, collector));
        store.clear(1);
        assert_eq!(root_pool.reserved_bytes(), 0);
        drop(spill);
        drop(disk);
        std::fs::remove_dir_all(root_dir).unwrap();
    }
}
