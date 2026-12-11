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

//! Bounded-memory, bucket-indexed, lazy-mounted, and optionally spillable shuffle inbox.
//!
//! Incoming remote chunks stay as raw [`HotChunk::WireBytes`] buffers on the RPC thread so worker
//! RPC listeners never block mounting [`goose_vector::GooseFrame`]s; local-shortcut morsels stay
//! zero-copy as [`HotChunk::LocalBatch`] with shared-slab allocation deduplication. When a job has
//! a [`SpillRuntime`] configured (`--scratch-dir`), exceeding the soft hot-memory threshold spills
//! queued or incoming chunks into per-bucket runs. Remote frames retain their wire encoding,
//! and local batches use LZ4. This permits spilling instead of failing with
//! `MemoryLimitExceeded`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_vector::decode_row_vector_chunk;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::DistributedError;
use crate::engine::ExchangeBatchStream;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::shuffle::PeerCounters;
use crate::metrics::shuffle::ShuffleMetric as M;
use crate::metrics::shuffle::{self};
use crate::spill_arbiter::SpillArbiter;
use crate::spill_buffer::CheckCancelled;

const MAX_SOFT_HOT_LIMIT_BYTES: usize = 256 * 1024 * 1024;
pub(super) mod credit;
mod spill;
use spill::BucketSpill;
use spill::Record;

#[derive(Clone)]
enum HotChunk {
    LocalBatch(RowVector),
    WireBytes(ReceivedChunk),
}

/// A raw one-frame chunk can be read directly into its final aligned storage.
#[derive(Clone)]
pub(in crate::distributed) enum ReceivedChunk {
    Bytes(Vec<u8>),
    Frame(goose_vector::AlignedSlab),
}

impl ReceivedChunk {
    fn stored(&self) -> &[u8] {
        match self {
            Self::Bytes(bytes) => bytes,
            Self::Frame(slab) => slab.as_slice(),
        }
    }

    pub(in crate::distributed) fn wire_len(&self) -> usize {
        self.stored().len() + if matches!(self, Self::Frame(_)) { 8 } else { 0 }
    }

    fn capacity(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.capacity(),
            Self::Frame(_) => self.wire_len(),
        }
    }

    fn into_wire(self) -> Vec<u8> {
        match self {
            Self::Bytes(bytes) => bytes,
            Self::Frame(slab) => {
                let mut wire = Vec::with_capacity(slab.len() + 8);
                wire.extend(1u32.to_le_bytes());
                wire.extend((slab.len() as u32).to_le_bytes());
                wire.extend_from_slice(slab.as_slice());
                wire
            }
        }
    }

    fn workspace(&self) -> exn::Result<usize, ExecError> {
        match self {
            Self::Bytes(bytes) => Ok(goose_vector::row_vector_chunk_decode_reservation(bytes)
                .map_err(ExecError::from_vector)?
                - bytes.len()),
            // The mounted views can share the ingress slab. Reserve their worst-case
            // normalization/metadata and then transfer the retained charge to ready rows.
            Self::Frame(slab) => Ok(slab
                .len()
                .saturating_mul(2)
                .saturating_add(size_of::<RowVector>())),
        }
    }

    fn mount(&self) -> exn::Result<Vec<RowVector>, ExecError> {
        match self {
            Self::Bytes(bytes) => decode_row_vector_chunk(bytes).map_err(ExecError::from_vector),
            Self::Frame(slab) => goose_vector::GooseFrame::mount_slab(slab.clone())
                .map(|batch| vec![batch])
                .map_err(ExecError::from_vector),
        }
    }
}

// Snapshots and in-flight eviction keep the original charge until their last
// reference drops, even when ClearJob has already removed the bucket.
struct HotCharge {
    profile: Option<PeerCounters>,
    chunk: Arc<HotChunk>,
    ledger: Arc<Mutex<Ledger>>,
    credit: usize,
    exchange_bytes: Arc<AtomicUsize>,
    wake_credit: Arc<InboxWake>,
    _remote: Option<credit::CreditReturn>,
}
impl Drop for HotCharge {
    fn drop(&mut self) {
        self.ledger.lock().charge_hot(&self.chunk, false);
        // A dequeued frame can still be decoding, spilling, or shared by AQE.
        // Release its window only after the backing pool lease has been returned.
        self.exchange_bytes
            .fetch_sub(self.credit, Ordering::Release);
        self.wake_credit.notify_all();
    }
}

type SpillSlot = Arc<OnceLock<Record>>;

#[derive(Clone)]
enum Entry {
    Hot(Arc<HotCharge>),
    Cold(SpillSlot),
}

// A hot input's ledger lease follows the physical payload through decoding
// or AQE handoff. Cold inputs have no inbox lease.
enum LoadedChunk {
    Hot(Arc<HotCharge>),
    Owned(HotChunk),
}

impl LoadedChunk {
    fn chunk(&self) -> &HotChunk {
        match self {
            Self::Hot(hot) => &hot.chunk,
            Self::Owned(chunk) => chunk,
        }
    }

    fn into_chunk(self) -> HotChunk {
        match self {
            Self::Hot(hot) => {
                let chunk = hot.chunk.clone();
                drop(hot);
                Arc::unwrap_or_clone(chunk)
            }
            Self::Owned(chunk) => chunk,
        }
    }
}

enum ReadyBatch {
    HotLocal(Arc<HotCharge>),
    Stage {
        batch: RowVector,
        _charge: MemoryReservation,
    },
}

impl ReadyBatch {
    fn into_batch(self) -> RowVector {
        match self {
            Self::HotLocal(hot) => match hot.chunk.as_ref() {
                HotChunk::LocalBatch(batch) => batch.clone(),
                HotChunk::WireBytes(_) => unreachable!("local batch"),
            },
            Self::Stage { batch, .. } => batch,
        }
    }
}

impl Entry {
    fn ready(&self) -> bool {
        !matches!(self, Self::Cold(slot) if slot.get().is_none())
    }

    fn read(
        self,
        charge: Option<(&mut MemoryReservation, CheckCancelled<'_>)>,
    ) -> Result<LoadedChunk, DistributedError> {
        match self {
            Self::Hot(hot) => Ok(LoadedChunk::Hot(hot)),
            Self::Cold(slot) => slot
                .get()
                .expect("published spill")
                .read(charge)
                .map(LoadedChunk::Owned),
        }
    }

    /// Every reservation that can grow the pool goes through the stage's spill arbiter,
    /// which may spill a stateful operator of this job instead of failing the query.
    /// The caller must not hold a stream or inbox lock.
    fn decode(
        self,
        pool: &Arc<MemoryPool>,
        cancelled: &AtomicBool,
    ) -> exn::Result<VecDeque<ReadyBatch>, ExecError> {
        let check_cancelled = || {
            if cancelled.load(Ordering::Acquire)
                || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            {
                exn::bail!(ExecError::cancelled(
                    "Worker job cancelled while reserving shuffle decode memory"
                ));
            }
            Ok(())
        };
        let arbiter = &pool.spill_arbiter;
        let mut workspace = MemoryReservation::new(Some(pool.clone()), "ShuffleDecode");
        let peer = match &self {
            Self::Hot(hot) => hot.profile.clone(),
            Self::Cold(slot) => slot.get().and_then(|record| record.profile.clone()),
        };
        let input = self
            .read(Some((&mut workspace, &check_cancelled)))
            .map_err(ExecError::from)?;
        let mut ready = VecDeque::new();
        match input.chunk() {
            HotChunk::LocalBatch(batch) => {
                if batch.num_rows != 0 {
                    ready.push_back(match input {
                        LoadedChunk::Hot(hot) => ReadyBatch::HotLocal(hot),
                        LoadedChunk::Owned(HotChunk::LocalBatch(batch)) => {
                            let bytes = batch.approx_memory_bytes();
                            arbiter.retry(|| workspace.try_resize(bytes), check_cancelled)?;
                            ReadyBatch::Stage {
                                batch,
                                _charge: workspace,
                            }
                        }
                        LoadedChunk::Owned(HotChunk::WireBytes(_)) => unreachable!("local batch"),
                    });
                }
            }
            HotChunk::WireBytes(bytes) => {
                // The decoder's estimate includes its input length. Hot wire
                // capacity is already in the inbox ledger; cold capacity is
                // owned by this same stage workspace from the initial read.
                let decode = bytes.workspace()?;
                let wire = if matches!(input, LoadedChunk::Owned(_)) {
                    bytes.capacity()
                } else {
                    0
                };
                let reserve = decode.saturating_add(wire);
                arbiter.retry(|| workspace.try_resize(reserve), check_cancelled)?;
                let start = peer.as_ref().and_then(|_| shuffle::cpu_now());
                let batches = bytes.mount()?;
                if let Some(peer) = &peer {
                    shuffle::record(peer, &[shuffle::cpu_delta(M::DecodeCpuNs, start)]);
                }
                drop(input);
                for batch in batches.into_iter().filter(|b| b.num_rows != 0) {
                    let mut held = MemoryReservation::new(Some(pool.clone()), "ShuffleReady");
                    // The transfer grows the pool when the batch outsizes the remaining workspace.
                    let charge = batch.approx_memory_bytes();
                    arbiter.retry(|| held.take_charge(&mut workspace, charge), check_cancelled)?;
                    ready.push_back(ReadyBatch::Stage {
                        batch,
                        _charge: held,
                    });
                }
            }
        }
        Ok(ready)
    }
}

fn wire_chunk_cost(capacity: usize) -> usize {
    std::mem::size_of::<Vec<u8>>() + capacity
}

#[derive(Default)]
struct BucketQueue {
    entries: VecDeque<Entry>,
    spool: Arc<BucketSpill>,
    // Wire retries arrive as separate RPCs for the same destination.
    capacity_wait: Option<CapacityWait>,
    pending_writes: usize,
    spilled_bytes: u64,
    spill_files: u64,
}

/// An admission retry has made progress only when more memory is available
/// for the frame. Unrelated wakeups must not restart the frame timeout.
struct CapacityWait {
    available: usize,
    deadline: fastant::Instant,
}

impl BucketQueue {
    fn stalled(&mut self, available: usize, now: fastant::Instant) -> bool {
        let wait = self.capacity_wait.get_or_insert_with(|| CapacityWait {
            available,
            deadline: now + super::transport::FRAME_TIMEOUT,
        });
        if available > wait.available {
            wait.available = available;
            wait.deadline = now + super::transport::FRAME_TIMEOUT;
        }
        now >= wait.deadline
    }

    fn take_spill_stats(&mut self) -> (u64, u64) {
        let stats = (self.spilled_bytes, self.spill_files);
        self.spilled_bytes = 0;
        self.spill_files = 0;
        stats
    }
}

#[derive(Default)]
struct ExchangeQueue {
    // Union of periods when a consumer wants input and no eligible bucket is ready.
    input_peer: Option<PeerCounters>,
    waiting_input: Option<(fastant::Instant, Option<Vec<u16>>)>,
    buckets: BTreeMap<u16, BucketQueue>,
    hot_bytes: Arc<AtomicUsize>,
    streaming_open: bool,
    expected_producers: u16,
    finished_producers: BTreeSet<u16>,
    credit_window_bytes: usize,
    consumer_closed: bool,
}

impl ExchangeQueue {
    fn available(&mut self, bucket: Option<u16>) {
        if let Some((start, filter)) = &self.waiting_input {
            if bucket.is_none_or(|bucket| filter.as_ref().is_none_or(|ids| ids.contains(&bucket))) {
                if let Some(peer) = &self.input_peer {
                    shuffle::record(peer, &[(M::InputWaitNs, start.elapsed().as_nanos() as u64)]);
                }
                self.waiting_input = None;
            }
        }
    }

    fn exceeds_credit_window(&self, cost: usize) -> bool {
        let hot_bytes = self.hot_bytes.load(Ordering::Acquire);
        self.streaming_open
            && hot_bytes > 0
            && hot_bytes.saturating_add(cost) > self.credit_window_bytes
    }

    fn candidate_buckets(&self, filter: Option<&[u16]>) -> Vec<u16> {
        match filter {
            Some(ids) => ids.to_vec(),
            None => self.buckets.keys().copied().collect(),
        }
    }
}

struct PipelineSeat {
    expires: fastant::Instant,
    ticket: Option<super::slots::SlotTicket>,
}

struct Job {
    shuffle_profile: Option<Arc<crate::metrics::shuffle::ShuffleRecorder>>,
    mux_producers: HashMap<u64, BTreeMap<u16, std::sync::Weak<credit::ReceiveWindow>>>,
    pipeline_tickets: HashMap<u64, PipelineSeat>,
    static_progress: goose_vector::ScanByteBudget,
    scan_charge: Option<goose_vector::RemoteScanCharge>,
    active_stages: usize,
    cancelled: Arc<AtomicBool>,
    spill_runtime: Option<Arc<dyn SpillRuntime>>,
    // Shared by every stage of this job on the worker, including overlapped ones.
    spill_arbiter: Option<Arc<SpillArbiter>>,
    stage_pools: Vec<std::sync::Weak<crate::memory_pool::MemoryPool>>,
    stage_spills: Vec<std::sync::Weak<dyn SpillRuntime>>,
    exchanges: HashMap<u64, ExchangeQueue>,
}

impl Job {
    fn new(spill_runtime: Option<Arc<dyn SpillRuntime>>) -> Self {
        let cancelled = Arc::<AtomicBool>::default();
        Self {
            shuffle_profile: None,
            mux_producers: HashMap::new(),
            pipeline_tickets: HashMap::new(),
            active_stages: 0,
            static_progress: goose_vector::ScanByteBudget::tracked_with_cancellation(
                None,
                Some(cancelled.clone()),
            ),
            scan_charge: None,
            cancelled,
            spill_runtime,
            spill_arbiter: None,
            stage_pools: Vec::new(),
            stage_spills: Vec::new(),
            exchanges: HashMap::new(),
        }
    }
}

enum AdmissionRefusal {
    InboxLimit {
        attempted: usize,
    },
    Backing {
        attempted: usize,
        error: exn::Exn<ExecError>,
    },
}

impl AdmissionRefusal {
    fn into_error(self, limit: usize) -> DistributedError {
        match self {
            Self::InboxLimit { attempted } => DistributedError::memory_limit(format!(
                "Worker shuffle inbox memory limit exceeded: {attempted} bytes, limit {limit}; pass --scratch-dir <DIR> to enable external disk spill"
            )),
            Self::Backing { attempted, error } => DistributedError::new(error.code, format!(
                "Worker shuffle inbox backing reservation refused (inbox {attempted} bytes, limit {limit}): {}",
                error.message
            )),
        }
    }
}

#[derive(Default)]
struct Ledger {
    pool: Option<Arc<crate::memory_pool::MemoryPool>>,
    reservation: Option<crate::memory_pool::MemoryReservation>,
    allocations: goose_ir::hash::TableMap<usize, usize>,
    bytes: usize,
}

impl Ledger {
    /// Commit the payload and its physical reservation together or roll back both.
    fn try_charge(
        &mut self,
        chunk: &HotChunk,
        limit: usize,
        donor: Option<&mut MemoryReservation>,
    ) -> Result<usize, AdmissionRefusal> {
        let added = self.charge_hot(chunk, true);
        let attempted = self.bytes;
        let failure = if attempted > limit {
            AdmissionRefusal::InboxLimit { attempted }
        } else {
            let result = match (&mut self.reservation, donor) {
                (Some(r), Some(donor)) => r.try_adopt(donor, attempted),
                (Some(r), None) => r.try_resize(attempted),
                (None, _) => Ok(()),
            };
            match result {
                Ok(()) => return Ok(added),
                Err(error) => AdmissionRefusal::Backing { attempted, error },
            }
        };
        self.charge_hot(chunk, false);
        Err(failure)
    }

    fn release(&mut self) {
        if let Some(r) = &mut self.reservation {
            r.shrink(r.bytes().saturating_sub(self.bytes));
        }
    }

    fn batch_cost_delta(&mut self, b: &RowVector, add: bool) -> usize {
        let before = self.bytes;
        let header =
            std::mem::size_of::<RowVector>() + b.columns.capacity() * std::mem::size_of::<usize>();
        if add {
            self.bytes += header;
        } else {
            self.bytes -= header;
        }
        b.visit_allocations(|id, size| {
            if add {
                let count = self.allocations.entry(id).or_default();
                if *count == 0 {
                    self.bytes += size;
                }
                *count += 1;
            } else {
                let count = self
                    .allocations
                    .get_mut(&id)
                    .expect("untracked shuffle allocation");
                *count -= 1;
                if *count == 0 {
                    self.allocations.remove(&id);
                    self.bytes -= size;
                }
            }
        });
        if add {
            self.bytes - before
        } else {
            self.release();
            before - self.bytes
        }
    }

    fn charge_hot(&mut self, chunk: &HotChunk, add: bool) -> usize {
        match chunk {
            HotChunk::LocalBatch(b) => self.batch_cost_delta(b, add),
            HotChunk::WireBytes(buf) => {
                let cost = wire_chunk_cost(buf.capacity());
                if add {
                    self.bytes += cost;
                } else {
                    self.bytes -= cost;
                    self.release();
                }
                cost
            }
        }
    }
}

#[derive(Default)]
struct InboxInner {
    reaping_pipeline: bool,
    jobs: HashMap<u64, Job>,
    ledger: Arc<Mutex<Ledger>>,
}

impl InboxInner {
    fn flag(&self, job_id: u64) -> Result<Arc<AtomicBool>, DistributedError> {
        let job = self
            .jobs
            .get(&job_id)
            .ok_or_else(|| DistributedError::cancelled("Worker job is closed"))?;
        if job.cancelled.load(Ordering::Acquire) {
            return Err(DistributedError::cancelled("Worker job cancelled"));
        }
        Ok(Arc::clone(&job.cancelled))
    }

    fn pipeline_flag(&self, job_id: u64) -> Result<Arc<AtomicBool>, DistributedError> {
        if !self.jobs.contains_key(&job_id) {
            return Err(DistributedError::transport(
                "Prepared job missing on worker",
            ));
        }
        self.flag(job_id)
    }

    /// Grants awaiting delivery, ingress frames and queued live inputs can all be
    /// released by another producer or consumer without clearing the job.
    fn live_holders(&self) -> impl Iterator<Item = (u64, u64, usize, usize, usize)> + '_ {
        self.jobs.iter().flat_map(|(&job_id, job)| {
            job.exchanges.iter().filter_map(move |(&id, ex)| {
                if !ex.streaming_open {
                    return None;
                }
                let inbox = ex.hot_bytes.load(Ordering::Acquire);
                let (grants, remote) = job
                    .mux_producers
                    .get(&id)
                    .into_iter()
                    .flat_map(|streams| streams.values())
                    .filter_map(std::sync::Weak::upgrade)
                    .map(|window| window.funded_bytes())
                    .fold((0, 0), |(g, r), (grant, hot)| (g + grant, r + hot));
                (inbox != 0 || grants != 0 || remote != 0)
                    .then_some((job_id, id, inbox, grants, remote))
            })
        })
    }

    fn stalled_error(&self, refusal: AdmissionRefusal, limit: usize) -> DistributedError {
        use std::fmt::Write;
        let mut error = refusal.into_error(limit);
        let mut holders: Vec<_> = self.live_holders().collect();
        holders.sort_unstable();
        let _ = write!(
            error.message,
            ". No additional capacity for {:?}. Live holders (bytes):",
            super::transport::FRAME_TIMEOUT
        );
        for (job, exchange, inbox, grants, remote) in holders {
            // Published remote frames also appear in the inbox count.
            let _ = write!(
                error.message,
                " [job={job} exchange={exchange} inbox={inbox} grant={grants} remote={remote}]"
            );
        }
        error
    }

    fn soft_limit(limit: usize) -> usize {
        (limit / 2).min(MAX_SOFT_HOT_LIMIT_BYTES)
    }

    fn evict(&mut self, job_id: u64, target: usize) -> Option<SpillWork> {
        if self.ledger.lock().bytes <= target {
            return None;
        }
        for (&exchange, ex) in &mut self.jobs.get_mut(&job_id)?.exchanges {
            for (&bucket, queue) in &mut ex.buckets {
                if queue.pending_writes != 0 {
                    continue;
                }
                if let Some(entry) = queue
                    .entries
                    .iter_mut()
                    .find(|entry| matches!(entry, Entry::Hot(_)))
                {
                    let slot = SpillSlot::default();
                    let Entry::Hot(hot) = std::mem::replace(entry, Entry::Cold(slot.clone()))
                    else {
                        unreachable!()
                    };
                    queue.pending_writes += 1;
                    return Some(SpillWork {
                        profile: hot.profile.clone(),
                        exchange,
                        bucket,
                        chunk: hot.chunk.clone(),
                        slot,
                        spool: queue.spool.clone(),
                        evicted: Some(hot),
                    });
                }
            }
        }
        None
    }

    fn clear(&mut self, job_id: u64) -> Option<Job> {
        let job = self.jobs.remove(&job_id)?;
        job.cancelled.store(true, Ordering::Release);
        Some(job)
    }
}

struct SpillWork {
    profile: Option<PeerCounters>,
    exchange: u64,
    bucket: u16,
    chunk: Arc<HotChunk>,
    slot: SpillSlot,
    spool: Arc<BucketSpill>,
    evicted: Option<Arc<HotCharge>>,
}

#[derive(Default)]
struct InboxWake {
    cv: Condvar,
    drivers: Arc<crate::pool::DriverSignal>,
}
impl InboxWake {
    fn notify_all(&self) {
        self.cv.notify_all();
        self.drivers.notify();
    }
}
impl std::ops::Deref for InboxWake {
    type Target = Condvar;
    fn deref(&self) -> &Condvar {
        &self.cv
    }
}

/// Thread-safe worker shuffle inbox with shared-allocation accounting, lazy wire frame mounting,
/// and opt-in `SpillRuntime` disk spilling.
#[derive(Default)]
pub(super) struct WorkerInbox {
    pipeline_changed: Condvar,
    inner: Mutex<InboxInner>,
    cv: Arc<InboxWake>,
}

pub(super) struct WorkerStageGuard<'a> {
    inbox: &'a WorkerInbox,
    job_id: u64,
}

impl Drop for WorkerStageGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self.inbox.inner.lock();
        let job = inner.jobs.get_mut(&self.job_id).expect("active job");
        job.active_stages -= 1;
        if job.active_stages == 0 {
            if job.cancelled.load(Ordering::Acquire) {
                let removed = inner.clear(self.job_id);
                drop(inner);
                drop(removed);
            }
            self.inbox.cv.notify_all();
        }
    }
}

impl WorkerInbox {
    pub(super) fn with_pool(pool: Arc<crate::memory_pool::MemoryPool>) -> Self {
        let mut inbox = Self::default();
        let mut ledger = inbox.inner.get_mut().ledger.lock();
        ledger.reservation = Some(crate::memory_pool::MemoryReservation::new(
            Some(pool.clone()),
            "ShuffleInbox",
        ));
        ledger.pool = Some(pool);
        drop(ledger);
        inbox
    }

    pub(super) fn set_pipeline_ticket(
        self: &Arc<Self>,
        job: u64,
        stage: u64,
        generation: &Arc<AtomicBool>,
        ticket: super::slots::SlotTicket,
        deadline: goose_vector::QueryDeadline,
    ) -> Result<(), DistributedError> {
        let mut inner = self.inner.lock();
        let current = inner.pipeline_flag(job)?;
        if !Arc::ptr_eq(&current, generation) {
            return Err(DistributedError::transport(
                "Pipeline reservation job generation changed",
            ));
        }
        let tickets = &mut inner
            .jobs
            .get_mut(&job)
            .expect("active job")
            .pipeline_tickets;
        let std::collections::hash_map::Entry::Vacant(entry) = tickets.entry(stage) else {
            return Err(DistributedError::new(
                goose_ir::ErrorCode::CasConflict,
                "Stage already reserved",
            ));
        };
        // An admitted pair must start within one RPC window, even for unlimited queries.
        let expires = fastant::Instant::now() + deadline.cap(super::transport::FRAME_TIMEOUT);
        entry.insert(PipelineSeat {
            expires,
            ticket: Some(ticket),
        });
        if !inner.reaping_pipeline {
            let inbox = self.clone();
            if let Err(err) = std::thread::Builder::new()
                .name("goose-pipeline-leases".into())
                .spawn(move || inbox.expire_pipeline_tickets())
            {
                inner
                    .jobs
                    .get_mut(&job)
                    .expect("active job")
                    .pipeline_tickets
                    .remove(&stage);
                return Err(DistributedError::internal(format!(
                    "Cannot start pipeline lease timer: {err}"
                )));
            }
            inner.reaping_pipeline = true;
        }
        self.pipeline_changed.notify_one();
        Ok(())
    }

    fn expire_pipeline_tickets(&self) {
        let mut inner = self.inner.lock();
        loop {
            let now = fastant::Instant::now();
            let mut next = None;
            for seat in inner
                .jobs
                .values_mut()
                .flat_map(|job| job.pipeline_tickets.values_mut())
            {
                if seat.expires <= now {
                    seat.ticket = None;
                } else if seat.ticket.is_some() {
                    next = Some(
                        next.map_or(seat.expires, |old: fastant::Instant| old.min(seat.expires)),
                    );
                }
            }
            let Some(next) = next else {
                inner.reaping_pipeline = false;
                return;
            };
            self.pipeline_changed
                .wait_for(&mut inner, next.duration_since(now));
        }
    }

    pub(super) fn take_pipeline_ticket(
        &self,
        job: u64,
        stage: u64,
    ) -> Result<Option<super::slots::SlotTicket>, DistributedError> {
        let mut inner = self.inner.lock();
        let Some(seat) = inner
            .jobs
            .get_mut(&job)
            .and_then(|j| j.pipeline_tickets.remove(&stage))
        else {
            return Ok(None);
        };
        self.pipeline_changed.notify_one();
        seat.ticket
            .filter(|_| fastant::Instant::now() < seat.expires)
            .map(Some)
            .ok_or_else(|| DistributedError::transport("Pipeline stage reservation expired"))
    }

    pub fn scan_charge(&self, id: u64) -> Option<goose_vector::RemoteScanCharge> {
        self.inner
            .lock()
            .jobs
            .get(&id)
            .and_then(|j| j.scan_charge.clone())
    }

    pub(super) fn profile_consumer(&self, job: u64, exchange: u64, receiver: u32) {
        let mut inner = self.inner.lock();
        if let Some(job) = inner.jobs.get_mut(&job) {
            if let Some(recorder) = &job.shuffle_profile {
                job.exchanges.entry(exchange).or_default().input_peer =
                    Some(recorder.peer(shuffle::ShuffleEdge {
                        exchange,
                        sender: None,
                        receiver: Some(receiver),
                    }));
            }
        }
    }

    pub(super) fn shuffle_profile(
        &self,
        id: u64,
    ) -> Option<Arc<crate::metrics::shuffle::ShuffleRecorder>> {
        self.inner.lock().jobs.get(&id)?.shuffle_profile.clone()
    }

    pub fn static_progress(&self, id: u64) -> Option<goose_vector::ScanByteBudget> {
        self.inner
            .lock()
            .jobs
            .get(&id)
            .map(|j| j.static_progress.clone())
    }

    pub(crate) fn register_stage_resources(
        &self,
        job_id: u64,
        pool: &Arc<crate::memory_pool::MemoryPool>,
        spill: Option<&Arc<dyn SpillRuntime>>,
    ) {
        let mut inner = self.inner.lock();
        let Some(job) = inner.jobs.get_mut(&job_id) else {
            return;
        };
        job.stage_pools.retain(|p| p.strong_count() > 0);
        if !job.stage_pools.iter().any(|p| {
            p.upgrade()
                .is_some_and(|existing| Arc::ptr_eq(&existing, pool))
        }) {
            job.stage_pools.push(Arc::downgrade(pool));
        }
        job.stage_spills.retain(|s| s.strong_count() > 0);
        if let Some(spill) = spill {
            if !job.stage_spills.iter().any(|s| {
                s.upgrade()
                    .is_some_and(|existing| Arc::ptr_eq(&existing, spill))
            }) {
                job.stage_spills.push(Arc::downgrade(spill));
            }
        }
    }

    /// Returns `(live_mem_bytes, live_disk_bytes)` across all active stage pools, inbox
    /// exchange buffers, and open spill files belonging to `job_id`.
    pub(crate) fn job_resource_bytes(&self, job_id: u64) -> (u64, u64) {
        let inner = self.inner.lock();
        let Some(job) = inner.jobs.get(&job_id) else {
            return (0, 0);
        };
        let mut mem_bytes = 0u64;
        for weak in &job.stage_pools {
            if let Some(pool) = weak.upgrade() {
                mem_bytes = mem_bytes.saturating_add(pool.reserved_bytes() as u64);
            }
        }
        for exchange in job.exchanges.values() {
            mem_bytes = mem_bytes.saturating_add(exchange.hot_bytes.load(Ordering::Relaxed) as u64);
        }
        let mut live_disk_bytes = job
            .spill_runtime
            .as_ref()
            .map_or(0, |spill| spill.live_bytes());
        for weak in &job.stage_spills {
            if let Some(spill) = weak.upgrade() {
                if job
                    .spill_runtime
                    .as_ref()
                    .is_none_or(|inbox_spill| !Arc::ptr_eq(inbox_spill, &spill))
                {
                    live_disk_bytes = live_disk_bytes.saturating_add(spill.live_bytes());
                }
            }
        }
        (mem_bytes, live_disk_bytes)
    }

    pub fn enter_stage(
        &self,
        job_id: u64,
        live_inputs: Option<&[super::protocol::IncomingExchangeSpec]>,
    ) -> Result<WorkerStageGuard<'_>, DistributedError> {
        let mut inner = self.inner.lock();
        if let Some(inputs) = live_inputs {
            let job = inner
                .jobs
                .get(&job_id)
                .ok_or_else(|| DistributedError::transport("Prepared job missing on worker"))?;
            if !inputs.iter().all(|spec| {
                job.exchanges
                    .get(&spec.exchange_id)
                    .is_some_and(|exchange| exchange.streaming_open)
            }) {
                return Err(DistributedError::transport(
                    "Prepared input stream missing on worker",
                ));
            }
        }
        inner.flag(job_id)?;
        inner.jobs.get_mut(&job_id).expect("open job").active_stages += 1;
        Ok(WorkerStageGuard {
            inbox: self,
            job_id,
        })
    }

    #[cfg(test)]
    pub fn open(&self, job_id: u64) {
        self.open_with_spill(job_id, None);
    }

    #[cfg(test)]
    pub fn open_with_spill(&self, job_id: u64, spill_runtime: Option<Arc<dyn SpillRuntime>>) {
        self.open_with_read_limits(job_id, spill_runtime, None, Default::default(), false)
            .unwrap();
    }

    pub fn open_with_read_limits(
        &self,
        job_id: u64,
        spill_runtime: Option<Arc<dyn SpillRuntime>>,
        scan_charge: Option<goose_vector::RemoteScanCharge>,
        limits: goose_vector::ReadLimits,
        profile_shuffle: bool,
    ) -> exn::Result<(), goose_vector::IoError> {
        let mut guard = self.inner.lock();
        let job = guard
            .jobs
            .entry(job_id)
            .or_insert_with(|| Job::new(spill_runtime));
        job.static_progress.set_read_limits(limits)?;
        if profile_shuffle {
            job.shuffle_profile.get_or_insert_with(Default::default);
        }
        if scan_charge.is_some() {
            job.scan_charge = scan_charge;
        }
        Ok(())
    }

    pub fn flag(&self, job_id: u64) -> Result<Arc<AtomicBool>, DistributedError> {
        self.inner.lock().flag(job_id)
    }

    /// Returns the arbiter shared by all stages of an open job, so a shuffle decoder
    /// can spill aggregation or join state held by a sibling or overlapped stage. The
    /// first caller sets the forced-spill budget; a job opened after clearing starts afresh.
    pub(super) fn job_spill_arbiter(
        &self,
        job_id: u64,
        budget: usize,
    ) -> Option<Arc<SpillArbiter>> {
        let mut inner = self.inner.lock();
        let job = inner.jobs.get_mut(&job_id)?;
        Some(
            job.spill_arbiter
                .get_or_insert_with(|| Arc::new(SpillArbiter::new(budget)))
                .clone(),
        )
    }

    pub fn pipeline_flag(&self, job_id: u64) -> Result<Arc<AtomicBool>, DistributedError> {
        self.inner.lock().pipeline_flag(job_id)
    }

    pub fn open_stream_exchange(
        &self,
        job_id: u64,
        exchange_id: u64,
        expected_producers: u16,
        credit_window_bytes: usize,
    ) -> Result<(), DistributedError> {
        let mut guard = self.inner.lock();
        guard.pipeline_flag(job_id)?;
        let ex = guard
            .jobs
            .get_mut(&job_id)
            .expect("job open")
            .exchanges
            .entry(exchange_id)
            .or_default();
        ex.streaming_open = true;
        ex.expected_producers = expected_producers;
        ex.credit_window_bytes = credit_window_bytes.max(1);
        self.cv.notify_all();
        Ok(())
    }

    pub fn finish_stream_producer(
        &self,
        job_id: u64,
        exchange_id: u64,
        producer_id: u16,
    ) -> Result<(), DistributedError> {
        self.finish_producer(job_id, exchange_id, producer_id, None)
    }

    pub(in crate::distributed) fn finish_producer(
        &self,
        job_id: u64,
        exchange_id: u64,
        producer_id: u16,
        generation: Option<&Arc<AtomicBool>>,
    ) -> Result<(), DistributedError> {
        let mut guard = self.inner.lock();
        let current = guard.pipeline_flag(job_id)?;
        if generation.is_some_and(|g| !Arc::ptr_eq(g, &current)) {
            return Err(DistributedError::transport(
                "Shuffle producer generation changed",
            ));
        }
        let ex = guard
            .jobs
            .get_mut(&job_id)
            .expect("job open")
            .exchanges
            .entry(exchange_id)
            .or_default();
        ex.finished_producers.insert(producer_id);
        if ex.finished_producers.len() == usize::from(ex.expected_producers) {
            ex.available(None);
        }
        self.cv.notify_all();
        Ok(())
    }

    pub fn push_local(
        &self,
        job_id: u64,
        exchange_id: u64,
        bucket_id: u16,
        batches: Vec<RowVector>,
        limit: usize,
    ) -> Result<(), DistributedError> {
        let flag = self.flag(job_id)?;
        for batch in batches {
            if batch.num_rows > 0 {
                self.push_chunk(
                    job_id,
                    exchange_id,
                    bucket_id,
                    HotChunk::LocalBatch(batch),
                    limit,
                    &flag,
                )?;
            }
        }
        Ok(())
    }

    pub fn push_wire(
        &self,
        job_id: u64,
        exchange_id: u64,
        bucket_id: u16,
        bytes: Vec<u8>,
        limit: usize,
    ) -> Result<bool, DistributedError> {
        if bytes.len() < 4 {
            return Err(DistributedError::data_corruption(
                "Truncated wire shuffle chunk header",
            ));
        }
        let flag = self.pipeline_flag(job_id)?;
        if bytes == [0, 0, 0, 0] {
            return Ok(true);
        }
        self.push_chunk(
            job_id,
            exchange_id,
            bucket_id,
            HotChunk::WireBytes(ReceivedChunk::Bytes(bytes)),
            limit,
            &flag,
        )
    }

    fn push_chunk(
        &self,
        job_id: u64,
        exchange_id: u64,
        bucket_id: u16,
        chunk: HotChunk,
        limit: usize,
        flag: &AtomicBool,
    ) -> Result<bool, DistributedError> {
        self.admit(job_id, exchange_id, bucket_id, chunk, limit, flag, None)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Prepaid frames already own an exchange window grant"
    )]
    fn admit(
        &self,
        job_id: u64,
        exchange_id: u64,
        bucket_id: u16,
        chunk: HotChunk,
        limit: usize,
        flag: &AtomicBool,
        mut remote: Option<credit::CreditReturn>,
    ) -> Result<bool, DistributedError> {
        let peer = remote.as_ref().and_then(|c| c.profile.clone());
        let cost = match &chunk {
            HotChunk::LocalBatch(batch) => batch.approx_memory_bytes(),
            HotChunk::WireBytes(buf) => wire_chunk_cost(buf.capacity()),
        };
        let wire = matches!(chunk, HotChunk::WireBytes(_));
        let chunk = Arc::new(chunk);
        let mut inner = self.inner.lock();
        let mut confirming_exhaustion = false;
        loop {
            if flag.load(Ordering::Acquire)
                || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            {
                return Err(DistributedError::cancelled("Shuffle admission cancelled"));
            }
            let InboxInner { jobs, ledger, .. } = &mut *inner;
            let job = jobs
                .get_mut(&job_id)
                .filter(|j| std::ptr::eq(j.cancelled.as_ref(), flag))
                .ok_or_else(|| DistributedError::cancelled("Worker job generation changed"))?;
            let runtime = job.spill_runtime.clone();
            let ex = job.exchanges.entry(exchange_id).or_default();
            if ex.consumer_closed {
                return Ok(true);
            }
            // HotCharge can return credit without holding the inbox lock.
            let observed = self.cv.drivers.generation();
            let streaming = ex.streaming_open;
            let throttled = remote.is_none() && runtime.is_none() && ex.exceeds_credit_window(cost);
            let queue = ex.buckets.entry(bucket_id).or_default();
            let target = if runtime.is_some() {
                InboxInner::soft_limit(limit)
            } else {
                limit
            };
            let mut stalled = false;
            // Legacy wire pushes can retry via backpressure. A mux reader already
            // owns its frame and must be able to publish behind a pending slot.
            if queue.pending_writes != 0 && wire && remote.is_none() {
                return Ok(false);
            }
            let refusal = if throttled {
                None
            } else {
                let mut accounts = ledger.lock();
                let admission = accounts.try_charge(
                    &chunk,
                    target,
                    remote.as_mut().and_then(|r| r.ingress.as_mut()),
                );
                match admission {
                    Ok(added) => {
                        drop(accounts);
                        queue.capacity_wait = None;
                        if let Some(c) = remote.as_mut() {
                            c.ingress.take();
                        }
                        ex.hot_bytes.fetch_add(added, Ordering::Relaxed);
                        queue.entries.push_back(Entry::Hot(Arc::new(HotCharge {
                            chunk,
                            ledger: ledger.clone(),
                            credit: added,
                            exchange_bytes: ex.hot_bytes.clone(),
                            wake_credit: self.cv.clone(),
                            profile: peer,
                            _remote: if streaming { remote.take() } else { None },
                        })));
                        ex.available(Some(bucket_id));
                        self.cv.notify_all();
                        return Ok(true);
                    }
                    Err(refusal) => {
                        if streaming && runtime.is_none() && remote.is_none() {
                            let logical = target.saturating_sub(accounts.bytes);
                            let available = accounts
                                .pool
                                .as_ref()
                                .map_or(logical, |pool| logical.min(pool.available_bytes()));
                            stalled = queue.stalled(available, fastant::Instant::now());
                        }
                        Some(refusal)
                    }
                }
            };
            if let Some(refusal) = refusal {
                if let Some(runtime) = runtime {
                    let work = if let Some(work) = inner.evict(job_id, target) {
                        work
                    } else {
                        let job = inner.jobs.get_mut(&job_id).expect("job open");
                        let queue = job
                            .exchanges
                            .entry(exchange_id)
                            .or_default()
                            .buckets
                            .entry(bucket_id)
                            .or_default();
                        let slot = SpillSlot::default();
                        let spool = if queue.pending_writes == 0 {
                            queue.spool.clone()
                        } else {
                            Arc::default()
                        };
                        queue.pending_writes += 1;
                        queue.entries.push_back(Entry::Cold(slot.clone()));
                        SpillWork {
                            profile: peer.clone(),
                            exchange: exchange_id,
                            bucket: bucket_id,
                            chunk: chunk.clone(),
                            slot,
                            spool,
                            evicted: None,
                        }
                    };
                    drop(inner);
                    let incoming = work.evicted.is_none();
                    self.write_spill(job_id, flag, runtime.as_ref(), work)?;
                    if incoming {
                        return Ok(true);
                    }
                    inner = self.inner.lock();
                    continue;
                }
                // Remote grants and local producers contend for the same backing pool.
                // A live consumer can release a queued frame or a funded transfer.
                let frame_limit = inner
                    .ledger
                    .lock()
                    .pool
                    .as_ref()
                    .map_or(limit, |pool| limit.min(pool.limit_bytes()));
                if remote.is_some() || !streaming || cost > frame_limit {
                    return Err(refusal.into_error(limit));
                }
                if stalled {
                    return Err(inner.stalled_error(refusal, limit));
                }
                if inner.live_holders().next().is_none() && observed == self.cv.drivers.generation()
                {
                    // The last holder may have released its lease between the failed
                    // reservation and this inspection. Retry the actual reservation
                    // once with no holder observed before reporting a permanent limit.
                    if confirming_exhaustion {
                        return Err(refusal.into_error(limit));
                    }
                    confirming_exhaustion = true;
                    continue;
                }
            }
            confirming_exhaustion = false;
            if wire && remote.is_none() {
                return Ok(false);
            }
            drop(inner);
            let ticket = crate::pool::DriverTicket::new(&self.cv.drivers, observed);
            let resumed = crate::pool::credit::wait_for_credit(Some(ticket))?;
            inner = self.inner.lock();
            if !resumed {
                self.cv
                    .wait_for(&mut inner, std::time::Duration::from_millis(2));
            }
        }
    }

    fn write_spill(
        &self,
        job_id: u64,
        flag: &AtomicBool,
        runtime: &dyn SpillRuntime,
        work: SpillWork,
    ) -> Result<(), DistributedError> {
        let tag = format!("inbox_j{job_id}_e{}_b{}", work.exchange, work.bucket);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            work.spool.append(runtime, &tag, &work.chunk)
        }))
        .unwrap_or_else(|_| Err(DistributedError::internal("Shuffle spill writer panicked")));
        let mut inner = self.inner.lock();
        if flag.load(Ordering::Acquire) {
            drop(inner);
            return Err(DistributedError::cancelled(
                "Worker job cancelled during shuffle spill",
            ));
        }
        let ex = inner
            .jobs
            .get_mut(&job_id)
            .and_then(|j| j.exchanges.get_mut(&work.exchange))
            .expect("pending exchange");
        let queue = ex.buckets.get_mut(&work.bucket).expect("pending bucket");
        queue.pending_writes -= 1;
        let status =
            match result {
                Ok((mut record, bytes, files)) => {
                    record.profile = work.profile;
                    if let Some(peer) = &record.profile {
                        shuffle::record(peer, &[(M::InboxSpillBytes, bytes)]);
                    }
                    queue.spilled_bytes += bytes;
                    queue.spill_files += files;
                    assert!(work.slot.set(record).is_ok(), "single spill writer");
                    Ok(())
                }
                Err(error) => {
                    // Readers cannot pass the pending entry. Restore the old hot
                    // chunk or discard the failed incoming admission in its place.
                    if let Some(i) = queue.entries.iter().position(
                        |entry| matches!(entry, Entry::Cold(s) if Arc::ptr_eq(s, &work.slot)),
                    ) {
                        if let Some(hot) = &work.evicted {
                            queue.entries[i] = Entry::Hot(hot.clone());
                        } else {
                            queue.entries.remove(i);
                        }
                    }
                    Err(error)
                }
            };
        let closed = if ex.consumer_closed && queue.pending_writes == 0 {
            ex.buckets.remove(&work.bucket)
        } else {
            None
        };
        if status.is_ok() {
            ex.available(Some(work.bucket));
        }
        self.cv.notify_all();
        drop(inner);
        drop(closed);
        status
    }

    pub fn clear(&self, job_id: u64) -> Result<(), DistributedError> {
        self.clear_with_timeout(job_id, std::time::Duration::from_secs(5))
    }

    fn clear_with_timeout(
        &self,
        job_id: u64,
        timeout: std::time::Duration,
    ) -> Result<(), DistributedError> {
        let mut inner = self.inner.lock();
        let Some(job) = inner.jobs.get(&job_id) else {
            return Ok(());
        };
        let cancelled = Arc::clone(&job.cancelled);
        cancelled.store(true, Ordering::Release);
        self.cv.notify_all();
        let started = fastant::Instant::now();
        while let Some(job) = inner.jobs.get(&job_id) {
            if !Arc::ptr_eq(&cancelled, &job.cancelled) {
                return Ok(());
            }
            if job.active_stages == 0 {
                break;
            }
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(DistributedError::transport(
                    "Timed out draining worker stages",
                ));
            }
            self.cv.wait_for(&mut inner, remaining);
        }
        let removed = inner.clear(job_id);
        drop(inner);
        drop(removed);
        Ok(())
    }

    /// Drains all queued `(bucket_id, wire_chunk_bytes)` for `exchange_id` on `job_id`, releasing
    /// their memory charges from the inbox. Used by Coordinator AQE to broadcast tiny build outputs
    /// or rebalance virtual buckets onto fewer workers.
    pub fn drain_exchange_wire_chunks(
        &self,
        job_id: u64,
        exchange_id: u64,
    ) -> Result<Vec<(u16, Vec<u8>)>, DistributedError> {
        let mut guard = self.ready_exchange(job_id, exchange_id, None)?;
        let cancelled = guard.flag(job_id)?;
        let Some(ex) = guard
            .jobs
            .get_mut(&job_id)
            .expect("job open")
            .exchanges
            .remove(&exchange_id)
        else {
            return Ok(Vec::new());
        };
        let pool = guard.ledger.lock().pool.clone();
        drop(guard);
        self.cv.notify_all();
        // Spilled entries are read back from disk and local batches are repacked. Charge both to
        // the worker pool so draining a large spilled exchange fails with a memory error instead
        // of materializing outside the limit.
        let mut charge = MemoryReservation::new(pool, "ShuffleDrain");
        let mut out = Vec::new();
        for (bid, queue) in ex.buckets {
            let mut encoder = goose_vector::RowVectorChunkEncoder::default();
            let flush = |encoder: &mut goose_vector::RowVectorChunkEncoder, out: &mut Vec<_>| {
                if encoder.batch_count() != 0 {
                    let bytes = std::mem::take(encoder).finish_maybe_compressed(true);
                    out.push((
                        bid,
                        LoadedChunk::Owned(HotChunk::WireBytes(ReceivedChunk::Bytes(bytes))),
                    ));
                }
            };
            for entry in queue.entries {
                if cancelled.load(Ordering::Acquire) {
                    return Err(DistributedError::cancelled("Worker job cancelled"));
                }
                let check = || {
                    if cancelled.load(Ordering::Acquire) {
                        exn::bail!(ExecError::cancelled("Worker job cancelled"));
                    }
                    Ok(())
                };
                let input = entry.read(Some((&mut charge, &check)))?;
                match input.chunk() {
                    HotChunk::LocalBatch(batch) => {
                        let before = encoder.capacity_bytes();
                        encoder
                            .try_push(batch)
                            .map_err(|e| DistributedError::from_vector_value(&e))?;
                        charge
                            .try_grow(encoder.capacity_bytes().saturating_sub(before))
                            .map_err(|e| DistributedError::from_exec_value(&e))?;
                    }
                    HotChunk::WireBytes(_) => {
                        flush(&mut encoder, &mut out);
                        out.push((bid, input));
                    }
                }
            }
            flush(&mut encoder, &mut out);
        }
        // AQE takes ownership of the complete wire response. Keep every raw
        // input charged while later buckets are still being read or encoded.
        let out = out
            .into_iter()
            .map(|(bucket, input)| {
                let HotChunk::WireBytes(bytes) = input.into_chunk() else {
                    unreachable!("wire response")
                };
                (bucket, bytes.into_wire())
            })
            .collect();
        Ok(out)
    }

    fn ready_exchange(
        &self,
        job_id: u64,
        exchange_id: u64,
        filter: Option<&[u16]>,
    ) -> Result<parking_lot::MutexGuard<'_, InboxInner>, DistributedError> {
        let mut inner = self.inner.lock();
        let flag = inner.pipeline_flag(job_id)?;
        loop {
            if flag.load(Ordering::Acquire)
                || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            {
                return Err(DistributedError::cancelled("Shuffle snapshot cancelled"));
            }
            if !inner.jobs[&job_id]
                .exchanges
                .get(&exchange_id)
                .is_some_and(|ex| {
                    ex.buckets.iter().any(|(id, bq)| {
                        bq.pending_writes != 0 && filter.is_none_or(|ids| ids.contains(id))
                    })
                })
            {
                return Ok(inner);
            }
            self.cv
                .wait_for(&mut inner, std::time::Duration::from_millis(10));
        }
    }

    #[cfg(test)]
    fn tracked_bytes(&self) -> usize {
        self.inner.lock().ledger.lock().bytes
    }

    #[cfg(test)]
    fn tracked_allocations_len(&self) -> usize {
        self.inner.lock().ledger.lock().allocations.len()
    }

    /// Opens an incremental [`ExchangeBatchStream`] over `bucket_ids` (`None` = all buckets
    /// currently queued for `exchange_id`).
    pub fn open_stream(
        self: &Arc<Self>,
        job_id: u64,
        exchange_id: u64,
        bucket_ids: Option<Vec<u16>>,
        shared: bool,
        pool: Arc<MemoryPool>,
    ) -> Result<Arc<dyn ExchangeBatchStream>, DistributedError> {
        if shared {
            return self.open_shared_stream(job_id, exchange_id, bucket_ids, pool);
        }
        let cancelled = self.flag(job_id)?;
        Ok(Arc::new(ConsumingInboxStream {
            inbox: Arc::clone(self),
            pool,
            cancelled,
            job_id,
            exchange_id,
            bucket_ids,
            ready: Mutex::new(VecDeque::new()),
            in_flight_decodes: AtomicUsize::new(0),
            finished_eof: AtomicBool::new(false),
            spilled_bytes: AtomicU64::new(0),
            spill_files: AtomicU64::new(0),
        }))
    }

    fn open_shared_stream(
        &self,
        job_id: u64,
        exchange_id: u64,
        bucket_ids: Option<Vec<u16>>,
        pool: Arc<MemoryPool>,
    ) -> Result<Arc<dyn ExchangeBatchStream>, DistributedError> {
        let mut inner = self.ready_exchange(job_id, exchange_id, bucket_ids.as_deref())?;
        let cancelled = inner.flag(job_id)?;
        let mut entries = VecDeque::new();
        let mut bytes = 0;
        let mut files = 0;
        if let Some(ex) = inner
            .jobs
            .get_mut(&job_id)
            .expect("job open")
            .exchanges
            .get_mut(&exchange_id)
        {
            for bid in ex.candidate_buckets(bucket_ids.as_deref()) {
                if let Some(queue) = ex.buckets.get_mut(&bid) {
                    let (b, f) = queue.take_spill_stats();
                    bytes += b;
                    files += f;
                    entries.extend(queue.entries.iter().cloned());
                }
            }
        }
        Ok(Arc::new(SharedInboxStream {
            pool,
            cancelled,
            state: Mutex::new(SharedCursor {
                entries,
                ready: VecDeque::new(),
                claimed: 0,
                published: 0,
                decoded: BTreeMap::new(),
            }),
            advanced: Condvar::new(),
            spilled_bytes: AtomicU64::new(bytes),
            spill_files: AtomicU64::new(files),
        }))
    }
}

enum NextAction {
    Pending,
    Chunk(Entry),
    Ready(ReadyBatch),
    Eof,
}

struct ConsumingInboxStream {
    pool: Arc<MemoryPool>,
    cancelled: Arc<AtomicBool>,
    inbox: Arc<WorkerInbox>,
    job_id: u64,
    exchange_id: u64,
    bucket_ids: Option<Vec<u16>>,
    ready: Mutex<VecDeque<ReadyBatch>>,
    in_flight_decodes: AtomicUsize,
    finished_eof: AtomicBool,
    spilled_bytes: AtomicU64,
    spill_files: AtomicU64,
}

struct InFlightDecodeGuard<'a>(&'a ConsumingInboxStream);

impl Drop for InFlightDecodeGuard<'_> {
    fn drop(&mut self) {
        let _guard = self.0.inbox.inner.lock();
        self.0.in_flight_decodes.fetch_sub(1, Ordering::AcqRel);
        self.0.inbox.cv.notify_all();
    }
}

impl Drop for ConsumingInboxStream {
    fn drop(&mut self) {
        if self.finished_eof.load(Ordering::Acquire) {
            return;
        }
        let mut removed = Vec::new();
        let mut buckets = Vec::new();
        let mut guard = self.inbox.inner.lock();
        if self.cancelled.load(Ordering::Acquire) {
            return;
        }
        let jobs = &mut guard.jobs;
        if let Some(ex) = jobs
            .get_mut(&self.job_id)
            .and_then(|j| j.exchanges.get_mut(&self.exchange_id))
        {
            if ex.streaming_open {
                ex.available(None);
                ex.consumer_closed = true;
                for bid in ex.candidate_buckets(self.bucket_ids.as_deref()) {
                    if let Some(queue) = ex.buckets.get_mut(&bid) {
                        removed.extend(queue.entries.drain(..));
                        // Keep the pending write's bucket until publication.
                        if queue.pending_writes == 0 {
                            buckets.push(ex.buckets.remove(&bid));
                        }
                    }
                }
                self.inbox.cv.notify_all();
            }
        }
        drop(guard);
        drop(buckets);
        drop(removed);
    }
}

impl ConsumingInboxStream {
    fn flush_bucket_spill_stats(&self, bq: &mut BucketQueue) {
        if bq.spilled_bytes > 0 || bq.spill_files > 0 {
            let (sb, sf) = bq.take_spill_stats();
            self.spilled_bytes.fetch_add(sb, Ordering::Relaxed);
            self.spill_files.fetch_add(sf, Ordering::Relaxed);
        }
    }

    fn poll_next_action(&self) -> exn::Result<NextAction, ExecError> {
        let mut guard = self.inbox.inner.lock();
        {
            if self.cancelled.load(Ordering::Acquire) {
                exn::bail!(ExecError::cancelled("Worker job cancelled"));
            }
            // Recheck under the same lock used to claim an entry and finish a
            // decode. Drain its ready batches before sharing the window again.
            if let Some(batch) = self.ready.lock().pop_front() {
                return Ok(NextAction::Ready(batch));
            }
            if self.in_flight_decodes.load(Ordering::Acquire)
                >= super::shuffle::decode_windows(self.pool.limit_bytes())
            {
                if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                    exn::bail!(ExecError::cancelled(
                        "Query deadline expired while waiting for shuffle"
                    ));
                }
                return Ok(NextAction::Pending);
            }
            let jobs = &mut guard.jobs;
            let mut chosen = NextAction::Eof;
            let mut should_wait = false;

            if let Some(ex) = jobs
                .get_mut(&self.job_id)
                .and_then(|job| job.exchanges.get_mut(&self.exchange_id))
            {
                for bid in ex.candidate_buckets(self.bucket_ids.as_deref()) {
                    let Some(bq) = ex.buckets.get_mut(&bid) else {
                        continue;
                    };
                    self.flush_bucket_spill_stats(bq);
                    if let Some(first) = bq.entries.front() {
                        if !first.ready() {
                            should_wait = true;
                            continue;
                        }
                        let entry = bq.entries.pop_front().expect("front checked");
                        self.in_flight_decodes.fetch_add(1, Ordering::AcqRel);
                        chosen = NextAction::Chunk(entry);
                        should_wait = false;
                        break;
                    }
                }
                if matches!(chosen, NextAction::Eof)
                    && ex.streaming_open
                    && !ex.consumer_closed
                    && ex.finished_producers.len() < usize::from(ex.expected_producers)
                {
                    if self.in_flight_decodes.load(Ordering::Acquire) == 0
                        && ex.input_peer.is_some()
                        && ex.waiting_input.is_none()
                    {
                        ex.waiting_input = Some((fastant::Instant::now(), self.bucket_ids.clone()));
                    }
                    should_wait = true;
                }
            }

            if matches!(chosen, NextAction::Eof) {
                if let Some(batch) = self.ready.lock().pop_front() {
                    chosen = NextAction::Ready(batch);
                    should_wait = false;
                } else if self.in_flight_decodes.load(Ordering::Acquire) > 0 {
                    should_wait = true;
                }
            }
            if !should_wait {
                return Ok(chosen);
            }
            if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                exn::bail!(ExecError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Query deadline expired while waiting for shuffle"
                ));
            }
            Ok(NextAction::Pending)
        }
    }
}

impl ExchangeBatchStream for ConsumingInboxStream {
    fn input_signal(&self) -> Option<&Arc<crate::pool::DriverSignal>> {
        Some(&self.inbox.cv.drivers)
    }

    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        loop {
            if let std::task::Poll::Ready(next) = self.poll_batch()? {
                return Ok(next);
            }
            let _upstream = goose_ir::task_path::wait(goose_ir::task_path::Wait::Input);
            self.inbox.cv.wait_for(
                &mut self.inbox.inner.lock(),
                std::time::Duration::from_millis(2),
            );
        }
    }

    fn poll_batch(&self) -> exn::Result<std::task::Poll<Option<RowVector>>, ExecError> {
        loop {
            if self.cancelled.load(Ordering::Acquire) {
                exn::bail!(ExecError::cancelled("Worker job cancelled"));
            }
            if let Some(batch) = self.ready.lock().pop_front() {
                return Ok(std::task::Poll::Ready(Some(batch.into_batch())));
            }
            if self.finished_eof.load(Ordering::Acquire)
                && self.in_flight_decodes.load(Ordering::Acquire) == 0
                && self.ready.lock().is_empty()
            {
                return Ok(std::task::Poll::Ready(None));
            }
            match self.poll_next_action()? {
                NextAction::Pending => return Ok(std::task::Poll::Pending),
                NextAction::Eof => {
                    self.finished_eof.store(true, Ordering::Release);
                    return Ok(std::task::Poll::Ready(None));
                }
                NextAction::Ready(batch) => {
                    return Ok(std::task::Poll::Ready(Some(batch.into_batch())))
                }
                NextAction::Chunk(entry) => {
                    let decode_guard = InFlightDecodeGuard(self);
                    let mut decoded = entry.decode(&self.pool, &self.cancelled)?;
                    if self.cancelled.load(Ordering::Acquire) {
                        exn::bail!(ExecError::cancelled("Worker job cancelled"));
                    }
                    if let Some(first) = decoded.pop_front() {
                        if !decoded.is_empty() {
                            self.ready.lock().extend(decoded);
                        }
                        drop(decode_guard);
                        return Ok(std::task::Poll::Ready(Some(first.into_batch())));
                    }
                }
            }
        }
    }

    fn take_spill_stats(&self) -> (u64, u64) {
        (
            self.spilled_bytes.swap(0, Ordering::Relaxed),
            self.spill_files.swap(0, Ordering::Relaxed),
        )
    }
}

struct SharedCursor {
    entries: VecDeque<Entry>,
    ready: VecDeque<ReadyBatch>,
    // Entries are decoded outside the cursor lock, possibly by several callers at once.
    // Their batches join `ready` in entry order, so concurrent decoding never reorders input.
    claimed: u64,
    published: u64,
    decoded: BTreeMap<u64, VecDeque<ReadyBatch>>,
}

struct SharedInboxStream {
    pool: Arc<MemoryPool>,
    cancelled: Arc<AtomicBool>,
    state: Mutex<SharedCursor>,
    advanced: Condvar,
    spilled_bytes: AtomicU64,
    spill_files: AtomicU64,
}

impl ExchangeBatchStream for SharedInboxStream {
    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        let mut cur = self.state.lock();
        loop {
            if self.cancelled.load(Ordering::Acquire) {
                return Err(exn::Exn::new(ExecError::cancelled("Worker job cancelled")));
            }
            if let Some(batch) = cur.ready.pop_front() {
                return Ok(Some(batch.into_batch()));
            }
            let Some(entry) = cur.entries.pop_front() else {
                if cur.published == cur.claimed {
                    return Ok(None);
                }
                // An earlier entry is still decoding on another caller; its rows precede EOF.
                if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                    exn::bail!(ExecError::cancelled(
                        "Query deadline expired while waiting for shuffle"
                    ));
                }
                let _upstream = goose_ir::task_path::wait(goose_ir::task_path::Wait::Input);
                self.advanced
                    .wait_for(&mut cur, std::time::Duration::from_millis(2));
                continue;
            };
            let seq = cur.claimed;
            cur.claimed += 1;
            // Memory arbitration may spill another driver's state, so never hold the cursor.
            let decoded = parking_lot::MutexGuard::unlocked(&mut cur, || {
                entry.decode(&self.pool, &self.cancelled)
            });
            // A failed entry publishes nothing so later entries and waiters still advance;
            // the error fails the query.
            let (batches, result) = match decoded {
                Ok(batches) => (batches, Ok(())),
                Err(error) => (VecDeque::new(), Err(error)),
            };
            let SharedCursor {
                ready,
                published,
                decoded,
                ..
            } = &mut *cur;
            decoded.insert(seq, batches);
            while let Some(batches) = decoded.remove(published) {
                ready.extend(batches);
                *published += 1;
            }
            self.advanced.notify_all();
            result?;
        }
    }

    fn take_spill_stats(&self) -> (u64, u64) {
        (
            self.spilled_bytes.swap(0, Ordering::Relaxed),
            self.spill_files.swap(0, Ordering::Relaxed),
        )
    }
}

#[cfg(test)]
mod spill_tests;

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::encode_row_vector_chunk;
    use goose_vector::IoError;
    use goose_vector::Vector;

    use super::*;

    #[test]
    fn aligned_ingress_keeps_the_validated_frame_and_original_wire_bytes() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let column = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(42)]).unwrap();
        let batch = RowVector::new(schema, vec![Arc::new(column)]).unwrap();
        let bytes = encode_row_vector_chunk(&[batch]);
        let slab = goose_vector::AlignedSlab::from_slice(&bytes[8..]);
        let id = slab.as_ptr() as usize;
        let received = ReceivedChunk::Frame(slab);
        let rows = received.mount().unwrap();
        assert_eq!(rows[0].get_row(0), [ScalarValue::Int64(42)]);
        let mut shared = false;
        rows[0].visit_allocations(|ptr, _| shared |= ptr == id);
        assert!(shared);
        assert_eq!(received.into_wire(), bytes);
        let invalid = ReceivedChunk::Frame(goose_vector::AlignedSlab::from_slice(&[0; 64]));
        assert!(invalid.mount().is_err());
    }

    #[derive(Default)]
    struct MemSpillRuntime {
        files: AtomicU64,
        bytes: Arc<AtomicU64>,
    }

    struct MemSpillWriter {
        bytes: Arc<AtomicU64>,
        batches: Vec<RowVector>,
    }

    struct MemSpillReader {
        batches: Vec<RowVector>,
    }

    impl SpillFileWriter for MemSpillWriter {
        fn retained_bytes(&self) -> usize {
            crate::memory_pool::estimate_batches_bytes(&self.batches)
        }
        fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
            let sz = batch.approx_memory_bytes() as u64;
            self.bytes.fetch_add(sz, Ordering::Relaxed);
            self.batches.push(batch.compact());
            Ok(sz)
        }

        fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
            Ok(Box::new(MemSpillReader {
                batches: self.batches,
            }))
        }
    }

    impl SpillFileReader for MemSpillReader {
        fn num_batches(&self) -> usize {
            self.batches.len()
        }

        fn read_batch(&self, idx: usize) -> exn::Result<RowVector, IoError> {
            self.batches
                .get(idx)
                .cloned()
                .ok_or_else(|| exn::Exn::new(IoError::data_corruption("oob")))
        }
    }

    impl SpillRuntime for MemSpillRuntime {
        fn create_spill_file(&self, _tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
            self.files.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(MemSpillWriter {
                bytes: Arc::clone(&self.bytes),
                batches: Vec::new(),
            }))
        }

        fn bytes_spilled(&self) -> u64 {
            self.bytes.load(Ordering::Relaxed)
        }

        fn files_created(&self) -> u64 {
            self.files.load(Ordering::Relaxed)
        }
    }

    fn drain_all(stream: &Arc<dyn ExchangeBatchStream>) -> exn::Result<Vec<RowVector>, ExecError> {
        let mut out = Vec::new();
        while let Some(b) = stream.next_batch()? {
            out.push(b);
        }
        Ok(out)
    }

    #[test]
    fn mux_admits_hot_and_spilled_frames_behind_pending_eviction() {
        let deadline = goose_vector::QueryDeadline::after_ms(Some(3000));
        let _scope = deadline.enter();
        let pool = MemoryPool::new(1 << 20);
        let inbox = WorkerInbox::with_pool(pool.clone());
        let disk = Arc::new(MemSpillRuntime::default());
        inbox.open_with_spill(1, Some(disk.clone()));
        inbox.open_stream_exchange(1, 2, 1, 4096).unwrap();
        let remote = inbox
            .mux_open(
                super::super::protocol::ShuffleStreamId {
                    job: 1,
                    exchange: 2,
                    producer: 0,
                },
                1,
                4096,
                |_| {},
            )
            .unwrap();
        let first = vec![1; 8];
        inbox.push_wire(1, 2, 0, first.clone(), 4096).unwrap();
        let pending = inbox.inner.lock().evict(1, 0).unwrap();
        let push = |bytes: Vec<u8>, limit| {
            let ingress = remote.ingress(&inbox, bytes.len()).unwrap();
            inbox
                .mux_push(&remote, 0, ReceivedChunk::Bytes(bytes), limit, ingress)
                .unwrap();
        };
        push(vec![2; 8], 4096);
        push(vec![3; 8], 1);
        inbox
            .write_spill(1, &remote.cancelled, disk.as_ref(), pending)
            .unwrap();
        assert_eq!(disk.files_created(), 2);
        assert_eq!(
            inbox.drain_exchange_wire_chunks(1, 2).unwrap(),
            [(0, first), (0, vec![2; 8]), (0, vec![3; 8])]
        );
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn orphaned_pipeline_reservation_expires_without_coordinator_cleanup() {
        use std::time::Duration;

        use crate::distributed::slots::WorkerSlots;
        let slots = Arc::new(WorkerSlots::new(1));
        let inbox = Arc::new(WorkerInbox::default());
        inbox.open(7);
        let demand = slots
            .demand(
                Default::default(),
                (7, 3),
                inbox.flag(7).unwrap(),
                Default::default(),
            )
            .unwrap();
        let ticket = demand.request().unwrap();
        assert!(ticket.granted());
        inbox
            .set_pipeline_ticket(
                7,
                3,
                &inbox.flag(7).unwrap(),
                ticket,
                goose_vector::QueryDeadline::after_ms(Some(35)),
            )
            .unwrap();
        let start = fastant::Instant::now();
        while slots.snapshot(u64::MAX).occupied > 0 {
            assert!(
                start.elapsed() < Duration::from_secs(3),
                "abandoned seat was never released"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(inbox.take_pipeline_ticket(7, 3).is_err());
    }

    #[cfg(any(
        target_os = "macos",
        all(target_os = "linux", target_pointer_width = "64")
    ))]
    #[test]
    fn finished_stage_cpu_remains_observable_while_the_other_worker_runs() {
        let workers = [WorkerInbox::default(), WorkerInbox::default()];
        let query = goose_vector::ScanByteBudget::tracked(None);
        let addresses = ["first".to_string(), "last".to_string()];
        query.set_cpu_workers(&addresses);
        for worker in &workers {
            worker.open(7);
            worker.static_progress(7).unwrap().set_cpu_capacity(2);
        }
        let stage = workers[0].enter_stage(7, None).unwrap();
        let running = workers[0]
            .static_progress(7)
            .unwrap()
            .with_stage_limit(None)
            .with_scan_shard(7, 1, 0, 2)
            .with_remote_charge(workers[0].scan_charge(7));
        {
            let _cpu = running.enter_query_cpu();
            let clock = goose_ir::GlobalContext::current()
                .executor_thread_clock()
                .unwrap();
            let start = clock.nanos().unwrap();
            while clock.nanos().unwrap() - start < 1_000_000 {
                std::hint::spin_loop();
            }
        }
        drop(stage);
        let _tail = workers[1].enter_stage(7, None).unwrap();
        for (addr, worker) in addresses.iter().zip(&workers) {
            query.observe_worker_cpu(
                addr,
                worker.static_progress(7).unwrap().worker_snapshot().cpu,
            );
        }
        let (ns, cores) = query.query_cpu().unwrap();
        assert!(ns >= 1_000_000);
        assert_eq!(cores, 4);
    }

    #[test]
    fn clearing_waits_for_this_jobs_stages_to_release_their_resources() {
        let inbox = WorkerInbox::default();
        inbox.open(1);
        inbox.open(2);
        let stage = inbox.enter_stage(1, None).unwrap();
        let other = inbox.enter_stage(2, None).unwrap();
        let cancelled = inbox.flag(1).unwrap();
        std::thread::scope(|scope| {
            let clear = scope.spawn(|| inbox.clear(1));
            while !cancelled.load(Ordering::Acquire) {
                std::thread::yield_now()
            }
            assert!(inbox.enter_stage(1, None).is_err());
            assert!(!clear.is_finished());
            drop(stage);
            clear.join().unwrap().unwrap();
        });
        assert!(inbox.enter_stage(1, None).is_err());
        // A timed-out caller can leave before the stage finishes. The guard still reclaims the job.
        assert!(inbox
            .clear_with_timeout(2, std::time::Duration::ZERO)
            .is_err());
        drop(other);
        assert!(!inbox.inner.lock().jobs.contains_key(&2));
        inbox.open(2);
        assert!(inbox.enter_stage(2, None).is_ok());
    }

    #[test]
    fn shuffle_credit_returns_the_only_worker_to_a_consumer() {
        let host = goose_ir::GlobalContext::isolated().build();
        host.set_extension(Arc::new(crate::ExecGlobalContext::with_morsel_threads(1)));
        let _host = host.enter();
        let inbox = Arc::new(WorkerInbox::default());
        inbox.open(1);
        inbox.open_stream_exchange(1, 1, 1, 1).unwrap();
        let stream = inbox
            .open_stream(1, 1, None, false, MemoryPool::unbounded())
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int32(42), 64))],
        )
        .unwrap();
        let (tx, first) = std::sync::mpsc::channel();
        let (registered, ready) = std::sync::mpsc::channel();
        let (release, hold) = std::sync::mpsc::channel();
        let hold = Mutex::new(hold);
        std::thread::scope(|scope| {
            // This inline caller keeps the scheduler contended so the producer
            // and consumer both require a grant on the same persistent worker.
            scope.spawn(|| {
                let _host = host.enter();
                let _tenant = goose_ir::TenantTag::new("gate", 100).unwrap().enter();
                crate::pool::MorselThreadPool::global().scope(1, &|_| {
                    registered.send(()).unwrap();
                    hold.lock()
                        .recv_timeout(std::time::Duration::from_secs(8))
                        .unwrap();
                });
            });
            ready
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap();
            let producer = scope.spawn(|| {
                let _host = host.enter();
                let _tag = goose_ir::TenantTag::new("producer", 100).unwrap().enter();
                let _limit = goose_vector::QueryDeadline::after_ms(Some(5000)).enter();
                crate::pool::credit::run(1, |_| {
                    inbox
                        .push_local(1, 1, 0, vec![batch.clone()], usize::MAX)
                        .map_err(ExecError::from)?;
                    tx.send(()).unwrap();
                    inbox
                        .push_local(1, 1, 0, vec![batch.clone()], usize::MAX)
                        .map_err(ExecError::from)?;
                    Ok(())
                })
                .unwrap();
                inbox.finish_stream_producer(1, 1, 0).unwrap();
            });
            first
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap();
            let _tag = goose_ir::TenantTag::new("reader", 300).unwrap().enter();
            crate::pool::MorselThreadPool::global().scope(1, &|_| {
                assert_eq!(stream.next_batch().unwrap().unwrap().num_rows, 64);
            });
            producer.join().unwrap();
            assert_eq!(drain_all(&stream).unwrap().len(), 1);
            release.send(()).unwrap();
        });
        assert_eq!(inbox.tracked_bytes(), 0);
    }

    #[test]
    fn shared_and_consumed_exchanges_charge_live_allocations_once() {
        let inbox = Arc::new(WorkerInbox::default());
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let v = Arc::new(
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("x".repeat(65536))]).unwrap(),
        );
        let batch = RowVector::new(schema, vec![v]).unwrap();
        let limit = batch.approx_memory_bytes() + 1024;
        inbox.open(4);
        inbox.open(5);
        inbox
            .push_local(4, 2, 0, vec![batch.clone()], limit)
            .unwrap();
        inbox
            .push_local(5, 3, 0, vec![batch.clone()], limit)
            .unwrap();
        let s1 = inbox
            .open_stream(4, 2, None, true, MemoryPool::unbounded())
            .unwrap();
        let s2 = inbox
            .open_stream(4, 2, None, true, MemoryPool::unbounded())
            .unwrap();
        assert_eq!(drain_all(&s1).unwrap().len(), 1);
        assert_eq!(drain_all(&s2).unwrap().len(), 1);
        let before = inbox.tracked_bytes();
        let err = inbox.push_local(4, 2, 0, vec![batch], 1).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert!(err.message.contains("limit exceeded"));
        assert!(err.message.contains("--scratch-dir"));
        assert_eq!(inbox.tracked_bytes(), before);
        let flag = inbox.flag(4).unwrap();
        inbox.clear(4).unwrap();
        assert!(flag.load(Ordering::Acquire));
        assert!(inbox.push_local(4, 2, 0, vec![], limit).is_err());
        let s5 = inbox
            .open_stream(5, 3, None, false, MemoryPool::unbounded())
            .unwrap();
        assert_eq!(drain_all(&s5).unwrap().len(), 1);
        assert_eq!(inbox.tracked_bytes(), 0);
        assert_eq!(inbox.tracked_allocations_len(), 0);
    }

    #[test]
    fn receiver_distinguishes_lost_jobs_from_cancelled_ones() {
        let inbox = WorkerInbox::default();
        let check = |code| {
            assert_eq!(inbox.ready_exchange(7, 1, None).err().unwrap().code, code);
            assert_eq!(
                inbox.push_wire(7, 1, 0, vec![0; 4], 4096).unwrap_err().code,
                code
            );
        };
        check(goose_ir::ErrorCode::Transport);
        inbox.open(7);
        inbox.flag(7).unwrap().store(true, Ordering::Release);
        check(goose_ir::ErrorCode::Cancelled);
    }

    #[test]
    fn lazy_wire_mount_defers_decode_until_pull_and_spills_when_configured() {
        let inbox = Arc::new(WorkerInbox::default());
        inbox.open(10);
        // Corrupt 8-byte wire payload is accepted as raw bytes by RPC thread without mounting,
        // then rejected with DataCorruption when consumer pulls `next_batch()`.
        inbox
            .push_wire(10, 1, 0, vec![1, 0, 0, 0, 99, 0, 0, 0], 4096)
            .unwrap();
        let corrupt_stream = inbox
            .open_stream(10, 1, None, false, MemoryPool::unbounded())
            .unwrap();
        let err = corrupt_stream.next_batch().unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
        inbox.clear(10).unwrap();
        assert_eq!(inbox.tracked_bytes(), 0);

        // With SpillRuntime attached, tight 128-byte inbox limit spills smoothly without OOM.
        let spill_rt: Arc<dyn SpillRuntime> = Arc::new(MemSpillRuntime::default());
        inbox.open_with_spill(11, Some(Arc::clone(&spill_rt)));
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let mut expected = Vec::new();
        for i in 0..8i64 {
            let b = RowVector::new(
                Arc::clone(&schema),
                vec![Arc::new(
                    Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(i)]).unwrap(),
                )],
            )
            .unwrap();
            expected.push(i);
            let wire = encode_row_vector_chunk(&[b]);
            inbox.push_wire(11, 7, (i % 2) as u16, wire, 128).unwrap();
        }
        assert!(spill_rt.files_created() > 0);
        let stream = inbox
            .open_stream(11, 7, Some(vec![0, 1]), false, MemoryPool::unbounded())
            .unwrap();
        let batches = drain_all(&stream).unwrap();
        let mut got: Vec<i64> = batches
            .iter()
            .map(|b| match b.column(0).get_scalar(0) {
                ScalarValue::Int64(v) => v,
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        got.sort_unstable();
        assert_eq!(got, expected);
        let (_, sp_files) = stream.take_spill_stats();
        assert!(sp_files > 0);
        inbox.clear(11).unwrap();
        assert_eq!(inbox.tracked_bytes(), 0);
    }

    #[test]
    fn streaming_exchange_enforces_credit_window_and_waits_for_producers() {
        let inbox = Arc::new(WorkerInbox::default());
        inbox.open(20);
        inbox.open_stream_exchange(20, 3, 2, 10).unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let b1 = RowVector::new(
            Arc::clone(&schema),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
            )],
        )
        .unwrap();
        let b2 = RowVector::new(
            Arc::clone(&schema),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(2)]).unwrap(),
            )],
        )
        .unwrap();
        let w1 = encode_row_vector_chunk(&[b1]);
        let w2 = encode_row_vector_chunk(&[b2]);
        let limit = w1.len() + w2.len() + 1024;

        // First chunk admitted even when it exceeds tiny credit window (hot_bytes was 0).
        assert!(inbox.push_wire(20, 3, 0, w1, limit).unwrap());
        // Second chunk hits credit window (hot_bytes >= 10) and yields immediate backpressure
        // (`Ok(false)`).
        assert!(!inbox.push_wire(20, 3, 1, w2.clone(), limit).unwrap());

        // A second reader may still own the first encoded frame after dequeue.
        let snapshot = inbox.inner.lock().jobs[&20].exchanges[&3].buckets[&0].entries[0].clone();
        let stream = inbox
            .open_stream(20, 3, Some(vec![0, 1]), false, MemoryPool::unbounded())
            .unwrap();
        let first = stream.next_batch().unwrap().unwrap();
        assert_eq!(first.column(0).get_scalar(0), ScalarValue::Int64(1));

        assert!(!inbox.push_wire(20, 3, 1, w2.clone(), limit).unwrap());
        drop(snapshot);
        // Now hot_bytes is 0 again, so second chunk admits cleanly; producer 0 & 1 finish
        // asynchronously.
        assert!(inbox.push_wire(20, 3, 1, w2, limit).unwrap());
        let inbox_bg = Arc::clone(&inbox);
        let prod = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(20));
            inbox_bg.finish_stream_producer(20, 3, 0).unwrap();
            inbox_bg.finish_stream_producer(20, 3, 1).unwrap();
        });
        let rest = drain_all(&stream).unwrap();
        prod.join().unwrap();
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].column(0).get_scalar(0), ScalarValue::Int64(2));
        inbox.clear(20).unwrap();
        assert_eq!(inbox.tracked_bytes(), 0);
    }
}
