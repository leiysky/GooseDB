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

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use goose_ir::Partitioning;
use goose_vector::RowVector;
use goose_vector::RowVectorChunkEncoder;
use parking_lot::Mutex;
use parking_lot::RwLock;
use parking_lot::RwLockWriteGuard;

use super::protocol::BucketStat;
use super::protocol::KeyRange;
use super::protocol::OutgoingExchange;
use super::transport::push_chunk_vectored;
use super::DistributedError;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::metrics::shuffle::ShuffleMetric as M;
use crate::metrics::shuffle::{self};

mod outbox;
use outbox::Outbox;

const COMMITTED_CHUNK_TARGET_BYTES: usize = 512 * 1024;
/// A membership above 128 KiB is one Bloom shared by every driver of a producer.
/// Smaller ones stay per-driver exact rings that can still prune range gaps.
pub(crate) const DIRECT_BLOOM_MIN_WORDS: usize = 16_384;
/// A shared Bloom whose producer observed at most this many key values (apart
/// from consecutive repeats) is rebuilt as an exact ring when their span fits,
/// so a build that turns out tiny stays exact.
pub(crate) const EXACT_REPLAY_KEYS: usize = 1_024;
// Wire input, inflated frames and mounted rows coexist during decoding.
const DECODE_WINDOW_BYTES: usize = 5 * COMMITTED_CHUNK_TARGET_BYTES;

pub(super) fn decode_headroom(limit: usize, drivers: usize) -> usize {
    (limit / 4).min(DECODE_WINDOW_BYTES.saturating_mul(drivers.max(1)))
}

pub(super) fn encode_headroom(limit: usize, drivers: usize) -> usize {
    (limit / 6).min(COMMITTED_CHUNK_TARGET_BYTES.saturating_mul(drivers.max(1).saturating_mul(2)))
}

pub(super) fn decode_windows(limit: usize) -> usize {
    (limit / 4 / DECODE_WINDOW_BYTES).max(1)
}

#[derive(Default)]
struct Chunk {
    encoder: RowVectorChunkEncoder,
    rows: usize,
}

#[derive(Clone)]
pub(super) struct Frame {
    pub(super) bucket: u16,
    sequence: u64,
    pub(super) bytes: Arc<Vec<u8>>,
    _charge: Arc<MemoryReservation>,
}

#[cfg(test)]
impl Frame {
    pub(in crate::distributed) fn for_test(
        bucket: u16,
        bytes: Vec<u8>,
        pool: &Arc<MemoryPool>,
    ) -> Self {
        let mut charge = MemoryReservation::new(Some(pool.clone()), "Test shuffle frame");
        charge.try_grow(bytes.capacity()).unwrap();
        Self {
            bucket,
            sequence: 0,
            bytes: Arc::new(bytes),
            _charge: Arc::new(charge),
        }
    }
}

pub(crate) struct StreamingShuffle<'a> {
    encoding: Vec<shuffle::PeerCounters>,
    codec_workspace: Option<RwLock<()>>,
    retain_local: Option<&'a RetainLocal<'a>>,
    inline_retained: Option<&'a RetainFrame<'a>>,
    peer_compress: Option<&'a PeerCompress<'a>>,
    chunk_seq: &'a [AtomicU64],
    key_ranges: Mutex<Vec<(u32, KeyRange)>>,
    membership_words: Vec<usize>,
    /// One Bloom per large filter key, written concurrently by every driver.
    shared_blooms: Vec<&'a [AtomicU64]>,
    /// Keys observed for each shared Bloom until they exceed `EXACT_REPLAY_KEYS`.
    observed_keys: Mutex<Vec<Option<Vec<i64>>>>,
    exchange: &'a OutgoingExchange,
    producer_worker_id: usize,
    num_buckets: usize,
    decode_budget: Option<usize>,
    chunk_max_rows: usize,
    chunk_max_bytes: usize,
    has_shuffle_store: bool,
    scatter_pool: Arc<MemoryPool>,
    mux: &'a [Option<super::transport::mux_client::MuxStream>],
    outbox: &'a Outbox,
    pool: &'a Arc<MemoryPool>,
    remote: Vec<usize>,
    round_robin: AtomicUsize,
    bucket_digest: Vec<AtomicU64>,
    bucket_rows: Vec<AtomicU64>,
    bucket_bytes: Vec<AtomicU64>,
    cancelled: &'a AtomicBool,
    failed: &'a AtomicBool,
    error: &'a Mutex<Option<DistributedError>>,
    deposit: &'a (dyn Fn(u16, RowVector) -> Result<(), DistributedError> + Sync),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ScatterColSharing {
    None,
    SharedDict,
    SharedConst,
}

pub(crate) struct DriverShuffleWriter<'a> {
    pending: Vec<RowVector>,
    pending_rows: usize,
    scatter_charge: MemoryReservation,
    scatter_slabs: SharedSlabs,
    scatter_private: usize,
    scatter_col_decoded: Vec<usize>,
    scatter_col_sharing: Vec<ScatterColSharing>,
    key_ranges: Vec<KeyRange>,
    observed_keys: Vec<Option<Vec<i64>>>,
    _key_charge: MemoryReservation,
    shuffle: &'a StreamingShuffle<'a>,
    chunks: Vec<Chunk>,
    hash_scratch: Option<Box<[u64; 2048]>>,
    charge: MemoryReservation,
}

type RetainLocal<'a> =
    dyn Fn(u16, &AtomicU64, &RowVector) -> Result<bool, DistributedError> + Sync + 'a;

type RetainFrame<'a> = dyn Fn(u16, u64, Arc<Vec<u8>>) -> Result<(), DistributedError> + Sync + 'a;

type PeerCompress<'a> = dyn Fn(&str) -> bool + Sync + 'a;

pub(super) struct ShuffleTransport<'a> {
    pub(super) profile: Option<&'a shuffle::ShuffleRecorder>,
    pub(super) memory_only: bool,
    pub(super) mux_producers: Option<u16>,
    pub(super) retain_local: Option<&'a RetainLocal<'a>>,
    pub(super) stage_limit: usize,
    pub(super) pool: &'a Arc<MemoryPool>,
    pub(super) retain: Option<&'a RetainFrame<'a>>,
    pub(super) peer_compress: Option<&'a PeerCompress<'a>>,
    pub(super) producer_worker_id: usize,
    pub(super) shuffle_store: Option<&'a Arc<dyn goose_vector::ShuffleStore>>,
}

impl ShuffleTransport<'_> {
    fn send(
        &self,
        exchange: &OutgoingExchange,
        job: u64,
        target: usize,
        frame: Frame,
        segment: Option<&Mutex<super::packed::Publisher<'_>>>,
    ) -> Result<Option<(Frame, Duration)>, DistributedError> {
        let exchange_id = exchange.exchange_id;
        let bucket = frame.bucket;
        Ok(if let Some(segment) = segment {
            segment
                .lock()
                .append(bucket, frame.sequence, Arc::unwrap_or_clone(frame.bytes))?;
            None
        } else if let (Some(_), Some(retain)) = (exchange.attempt, self.retain) {
            retain(bucket, frame.sequence, frame.bytes)?;
            None
        } else {
            let addr = &exchange.target_addrs[target];
            let outcome = push_chunk_vectored(addr, job, exchange_id, bucket, &frame.bytes)
                .map_err(|e| (*e).clone())?;
            outcome.retry_delay().map(|delay| (frame, delay))
        })
    }
}

#[cfg(test)]
pub(super) fn with_streaming_shuffle<T>(
    exchange: &OutgoingExchange,
    job: u64,
    cancelled: &AtomicBool,
    deposit: impl Fn(u16, RowVector) -> Result<(), DistributedError> + Sync,
    produce: impl FnOnce(&StreamingShuffle<'_>) -> exn::Result<T, ExecError>,
) -> Result<(T, Vec<BucketStat>), DistributedError> {
    with_streaming_shuffle_with_transport(
        exchange,
        job,
        cancelled,
        ShuffleTransport {
            profile: None,
            memory_only: false,
            mux_producers: None,
            stage_limit: usize::MAX,
            pool: &MemoryPool::unbounded(),
            retain_local: None,
            retain: None,
            peer_compress: None,
            producer_worker_id: 0,
            shuffle_store: None,
        },
        deposit,
        produce,
    )
    .map(|(value, stats, _)| (value, stats))
}

pub(super) fn with_streaming_shuffle_with_transport<T>(
    exchange: &OutgoingExchange,
    job: u64,
    cancelled: &AtomicBool,
    transport: ShuffleTransport<'_>,
    deposit: impl Fn(u16, RowVector) -> Result<(), DistributedError> + Sync,
    produce: impl FnOnce(&StreamingShuffle<'_>) -> exn::Result<T, ExecError>,
) -> Result<(T, Vec<BucketStat>, Option<super::packed::SealedSegment>), DistributedError> {
    let stage_limit = transport.stage_limit;
    let producer_worker_id = transport.producer_worker_id;
    let n = exchange.target_addrs.len();
    if n == 0 {
        return Err(DistributedError::internal("Shuffle needs a destination"));
    }
    let num_buckets = if matches!(exchange.partitioning, Partitioning::Broadcast) {
        1usize
    } else {
        usize::from(exchange.num_buckets.max(1))
    };
    if !matches!(exchange.partitioning, Partitioning::Broadcast)
        && exchange.bucket_owners.len() != num_buckets
    {
        return Err(DistributedError::internal(
            "OutgoingExchange bucket_owners length does not match num_buckets",
        ));
    }

    let segment = if let Some(store) = transport.shuffle_store {
        let attempt = exchange
            .attempt
            .ok_or_else(|| DistributedError::internal("Missing object shuffle attempt"))?;
        // Every target reads the single broadcast bucket, so one owner groups it.
        let bucket_owners: &[u16] = if matches!(exchange.partitioning, Partitioning::Broadcast) {
            &[0]
        } else {
            &exchange.bucket_owners
        };
        Some(Mutex::new(super::packed::Publisher::open_with_owners(
            store,
            job,
            attempt,
            producer_worker_id,
            bucket_owners,
            transport.pool,
        )?))
    } else {
        None
    };
    let has_shuffle_store = transport.shuffle_store.is_some() || exchange.attempt.is_some();
    let remote: Vec<_> = if has_shuffle_store {
        (0..num_buckets).collect()
    } else {
        (0..n)
            .filter(|i| Some(*i) != exchange.local_target_idx)
            .collect()
    };
    let mut mux = Vec::new();
    if let Some(producers) = transport.mux_producers.filter(|_| !has_shuffle_store) {
        let stream = super::protocol::ShuffleStreamId {
            job,
            exchange: exchange.exchange_id,
            producer: u16::try_from(producer_worker_id)
                .map_err(|_| DistributedError::internal("Shuffle producer ID overflow"))?,
        };
        for (idx, addr) in exchange.target_addrs.iter().enumerate() {
            let endpoint = (Some(idx) != exchange.local_target_idx)
                .then(|| {
                    super::transport::mux_client::MuxStream::open_profiled(
                        addr,
                        stream,
                        producers,
                        idx as u32,
                        transport.profile.map(|profile| {
                            profile.peer(shuffle::ShuffleEdge {
                                exchange: exchange.exchange_id,
                                sender: Some(producer_worker_id as u32),
                                receiver: Some(idx as u32),
                            })
                        }),
                        (transport.pool.limit_bytes() / n.max(1) / 8).clamp(64 << 10, 4 << 20),
                    )
                })
                .transpose()?;
            mux.push(endpoint);
        }
    }
    // Memory publication is a bounded map insert. Only storage-backed writes
    // need a sender to perform blocking I/O independently of the compute driver.
    let inline_retained = transport.retain.filter(|_| {
        transport.memory_only && exchange.attempt.is_some() && transport.shuffle_store.is_none()
    });
    let count = if mux.is_empty() && inline_retained.is_none() {
        remote.len().clamp(usize::from(has_shuffle_store), 8)
    } else {
        0
    };
    let failed = AtomicBool::new(false);
    let error: Mutex<Option<DistributedError>> = Mutex::new(None);
    let chunk_seq: Vec<AtomicU64> = (0..num_buckets).map(|_| AtomicU64::new(0)).collect();
    let (chunk_max_rows, mut chunk_max_bytes) = if has_shuffle_store {
        (16_384, COMMITTED_CHUNK_TARGET_BYTES)
    } else if exchange.stream_overlap {
        (4_096, 64 * 1024)
    } else if num_buckets > 8 {
        (16_384, 256 * 1024)
    } else {
        (16_384, 512 * 1024)
    };
    if transport.pool.is_bounded() {
        chunk_max_bytes = chunk_max_bytes
            .min((transport.pool.limit_bytes() / num_buckets.max(1) / 2).max(4 * 1024));
    }
    let bucket_rows: Vec<AtomicU64> = (0..num_buckets).map(|_| AtomicU64::new(0)).collect();
    let bucket_bytes: Vec<AtomicU64> = (0..num_buckets).map(|_| AtomicU64::new(0)).collect();

    let outbox = Outbox::new(
        if has_shuffle_store { num_buckets } else { n },
        num_buckets,
        transport.pool.limit_bytes(),
    );
    // Charged once per key: the merged ring, or the Bloom all drivers share. A
    // declined key still reports its range and residue mask without words.
    let mut summary_charge =
        MemoryReservation::new(Some(transport.pool.clone()), "Shuffle key summary");
    let granted: Vec<usize> = exchange
        .filter_keys
        .iter()
        .map(|&(_, words)| {
            let w = words as usize;
            if w > 0 && summary_charge.try_grow(w * 8).is_ok() {
                w
            } else {
                0
            }
        })
        .collect();
    let mut shared_words: Vec<Vec<u64>> = granted
        .iter()
        .map(|&w| {
            if w > DIRECT_BLOOM_MIN_WORDS {
                vec![0; w]
            } else {
                Vec::new()
            }
        })
        .collect();
    let membership_words: Vec<usize> = granted
        .iter()
        .map(|&w| if w > DIRECT_BLOOM_MIN_WORDS { 0 } else { w })
        .collect();
    let observed_keys: Vec<Option<Vec<i64>>> = shared_words
        .iter()
        .map(|words| {
            (!words.is_empty() && summary_charge.try_grow(EXACT_REPLAY_KEYS * 8).is_ok())
                .then(Vec::new)
        })
        .collect();
    let initial_ranges: Vec<(u32, KeyRange)> = exchange
        .filter_keys
        .iter()
        .map(|&(slot, _)| (slot, KeyRange::default()))
        .collect();
    let mut _finish_wait = None;
    let result = std::thread::scope(|scope| {
        let failed = &failed;
        let error = &error;
        let shuffle = StreamingShuffle {
            encoding: transport
                .profile
                .map(|profile| {
                    (0..num_buckets)
                        .map(|bucket| {
                            profile.peer(shuffle::ShuffleEdge {
                                exchange: exchange.exchange_id,
                                sender: Some(producer_worker_id as u32),
                                receiver: exchange.profile_receiver(bucket),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default(),
            codec_workspace: transport.pool.is_bounded().then(RwLock::default),
            retain_local: transport.retain_local,
            inline_retained,
            peer_compress: transport.peer_compress,
            chunk_seq: &chunk_seq,
            key_ranges: Mutex::new(initial_ranges),
            membership_words,
            shared_blooms: shared_words
                .iter_mut()
                .map(|words| AtomicU64::from_mut_slice(words) as &[AtomicU64])
                .collect(),
            observed_keys: Mutex::new(observed_keys),
            exchange,
            producer_worker_id,
            num_buckets,
            decode_budget: (stage_limit / 4 <= DECODE_WINDOW_BYTES).then_some(stage_limit / 4),
            chunk_max_rows,
            chunk_max_bytes,
            has_shuffle_store,
            // All drivers share the staging allowance, leaving room for encoders and inboxes.
            scatter_pool: transport.pool.child(transport.pool.available_bytes() / 8),
            remote,
            mux: &mux,
            outbox: &outbox,
            pool: transport.pool,
            cancelled,
            failed,
            error,
            round_robin: 0.into(),
            bucket_digest: (0..num_buckets).map(|_| AtomicU64::new(0)).collect(),
            bucket_rows,
            bucket_bytes,
            deposit: &deposit,
        };
        for _ in 0..count {
            super::transport::spawn_rpc(scope, || {
                let run = || -> Result<(), DistributedError> {
                    while let Some((target, frame)) =
                        outbox.next(|| check_shuffle(cancelled, failed))?
                    {
                        let retry =
                            transport.send(exchange, job, target, frame, segment.as_ref())?;
                        outbox.complete(target, retry);
                    }
                    Ok(())
                };
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => record_shuffle_error(error, failed, err),
                    Err(panic) => {
                        record_shuffle_error(
                            error,
                            failed,
                            DistributedError::internal("Shuffle sender panicked"),
                        );
                        std::panic::resume_unwind(panic);
                    }
                }
            });
        }
        let r = produce(&shuffle);
        _finish_wait = Some(goose_ir::task_path::wait(
            goose_ir::task_path::Wait::ExchangeFinish,
        ));
        if let Err(e) = &r {
            record_shuffle_error(error, failed, DistributedError::from_exec_value(e));
        }
        let mut stats: Vec<BucketStat> = (0..num_buckets)
            .filter_map(|b| {
                let rows = shuffle.bucket_rows[b].load(Ordering::Relaxed);
                let bytes = shuffle.bucket_bytes[b].load(Ordering::Relaxed);
                (rows > 0 || bytes > 0).then_some(BucketStat {
                    bucket_id: b as u16,
                    output: None,
                    key_ranges: Vec::new(),
                    digest: shuffle.bucket_digest[b].load(Ordering::Relaxed),
                    rows,
                    bytes,
                })
            })
            .collect();
        if let Some(stat) = stats
            .first_mut()
            .filter(|_| !exchange.filter_keys.is_empty())
        {
            stat.key_ranges = std::mem::take(&mut *shuffle.key_ranges.lock());
        }
        let observed = std::mem::take(&mut *shuffle.observed_keys.lock());
        r.map(|val| (val, stats, observed))
    });
    if let Some(e) = error.into_inner() {
        return Err(e);
    }
    if cancelled.load(Ordering::Acquire) {
        return Err(DistributedError::cancelled("Worker job cancelled"));
    }
    let (value, mut stats, observed) = result.map_err(|e| DistributedError::from_exec_value(&e))?;
    if let Some(stat) = stats.iter_mut().find(|stat| !stat.key_ranges.is_empty()) {
        for (((_, range), words), keys) in
            stat.key_ranges.iter_mut().zip(shared_words).zip(observed)
        {
            if !words.is_empty() && range.mask != 0 {
                *range = KeyRange::from_shared(range.min, range.max, range.mask, words, keys);
            }
        }
    }
    let sealed = segment
        .map(|segment| segment.into_inner().finish())
        .transpose()?;
    for stream in mux.iter().flatten() {
        stream.finish()?;
    }
    for stream in mux.iter().flatten() {
        stream.wait_finished(cancelled)?;
    }
    if let Some(attempt) = exchange.attempt {
        for stat in &mut stats {
            stat.output = Some(super::protocol::ChunkRun {
                attempt,
                fragment: producer_worker_id as u32,
                bucket: stat.bucket_id,
                count: chunk_seq[usize::from(stat.bucket_id)].load(Ordering::Relaxed),
            });
        }
    }
    Ok((value, stats, sealed))
}

fn record_shuffle_error(
    slot: &Mutex<Option<DistributedError>>,
    failed: &AtomicBool,
    err: DistributedError,
) {
    slot.lock().get_or_insert(err);
    failed.store(true, Ordering::Release);
}

impl StreamingShuffle<'_> {
    pub(crate) fn needs_reproducible_output(&self) -> bool {
        self.exchange.attempt.is_some() && self.exchange.object_store.is_none()
    }

    fn should_compress_bucket(&self, bucket: usize) -> bool {
        match self.exchange.wire_compression {
            crate::ShuffleWireCompression::Always => true,
            crate::ShuffleWireCompression::Never => false,
            crate::ShuffleWireCompression::Auto => {
                let Some(peer_compress) = self.peer_compress else {
                    return false;
                };
                if matches!(self.exchange.partitioning, Partitioning::Broadcast) {
                    self.exchange
                        .target_addrs
                        .iter()
                        .enumerate()
                        .any(|(idx, addr)| {
                            Some(idx) != self.exchange.local_target_idx && peer_compress(addr)
                        })
                } else {
                    let owner = self.exchange.bucket_owners[bucket] as usize;
                    Some(owner) != self.exchange.local_target_idx
                        && self
                            .exchange
                            .target_addrs
                            .get(owner)
                            .is_some_and(|addr| peer_compress(addr))
                }
            }
        }
    }

    pub(crate) fn writer(&self) -> DriverShuffleWriter<'_> {
        let mut key_charge =
            MemoryReservation::new(Some(self.pool.clone()), "Shuffle key membership");
        let key_ranges: Vec<KeyRange> = self
            .membership_words
            .iter()
            .map(|&words| {
                let mut range = KeyRange::default();
                if words > 0 && key_charge.try_grow(words * 8).is_ok() {
                    range.words = vec![0; words];
                }
                range
            })
            .collect();
        let observed_keys = self
            .shared_blooms
            .iter()
            .map(|words| {
                (!words.is_empty() && key_charge.try_grow(EXACT_REPLAY_KEYS * 8).is_ok())
                    .then(Vec::new)
            })
            .collect();
        DriverShuffleWriter {
            pending: Vec::new(),
            pending_rows: 0,
            scatter_charge: MemoryReservation::new(
                Some(self.scatter_pool.clone()),
                "Shuffle scatter",
            ),
            scatter_slabs: SharedSlabs::default(),
            scatter_private: 0,
            scatter_col_decoded: Vec::new(),
            scatter_col_sharing: Vec::new(),
            key_ranges,
            observed_keys,
            _key_charge: key_charge,
            shuffle: self,
            hash_scratch: None,
            chunks: (0..self.num_buckets).map(|_| Chunk::default()).collect(),
            charge: MemoryReservation::new(Some(self.pool.clone()), "Shuffle writer"),
        }
    }

    fn credit_signal(&self, target: usize) -> &Arc<crate::pool::DriverSignal> {
        self.mux
            .get(target)
            .and_then(Option::as_ref)
            .map_or(&self.outbox.credit, |stream| stream.credit_signal())
    }

    fn offer(&self, target: usize, frame: &Frame) -> Result<bool, DistributedError> {
        if let Some(Some(stream)) = self.mux.get(target) {
            stream.offer(frame)
        } else {
            Ok(self.outbox.offer(target, frame.clone()).is_ok())
        }
    }

    fn send_frame(&self, target: usize, frame: Frame) -> Result<(), DistributedError> {
        loop {
            check_shuffle(self.cancelled, self.failed)?;
            let signal = self.credit_signal(target);
            let observed = signal.generation();
            if self.offer(target, &frame)? {
                return Ok(());
            }
            wait_for_shuffle_credit(Some(crate::pool::DriverTicket::new(signal, observed)))?;
        }
    }
}

impl Drop for StreamingShuffle<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.failed.store(true, Ordering::Release);
        }
        self.outbox.close();
    }
}

fn check_shuffle(cancelled: &AtomicBool, failed: &AtomicBool) -> Result<(), DistributedError> {
    if cancelled.load(Ordering::Acquire)
        || failed.load(Ordering::Acquire)
        || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
    {
        return Err(DistributedError::cancelled(
            "Shuffle cancelled while waiting for credit",
        ));
    }
    Ok(())
}

fn wait_for_shuffle_credit(
    ticket: Option<crate::pool::DriverTicket>,
) -> Result<(), DistributedError> {
    let _wait = goose_ir::task_path::wait(goose_ir::task_path::Wait::Credit);
    if !crate::pool::credit::wait_for_credit(ticket.clone())? {
        crate::pool::DriverBlock::OutputCredit(ticket).wait_local();
    }
    Ok(())
}

impl DriverShuffleWriter<'_> {
    fn record_rows(&mut self, bucket: usize, batch: &RowVector) {
        let s = self.shuffle;
        debug_assert!(batch.selection.is_none());
        s.bucket_rows[bucket].fetch_add(batch.num_rows as u64, Ordering::Relaxed);
        s.bucket_bytes[bucket].fetch_add(batch.logical_byte_size() as u64, Ordering::Relaxed);
        if s.needs_reproducible_output() && !batch.columns.is_empty() {
            // Hash bounded windows up to 2048 rows so dictionary columns with <= 2048
            // entries hash their dictionary values once per batch rather than every 256 rows.
            let scratch = self.hash_scratch.get_or_insert_with(|| Box::new([0; 2048]));
            for start in (0..batch.num_rows).step_by(scratch.len()) {
                let rows = (batch.num_rows - start).min(scratch.len());
                let hashes = &mut scratch[..rows];
                for (index, column) in batch.columns.iter().enumerate() {
                    if rows == batch.num_rows {
                        goose_vector::hash_key_column(column, hashes, index, batch.columns.len());
                    } else {
                        goose_vector::hash_key_column(
                            &column.slice(start, rows),
                            hashes,
                            index,
                            batch.columns.len(),
                        );
                    }
                }
                let sum = hashes.iter().copied().fold(0u64, u64::wrapping_add);
                s.bucket_digest[bucket].fetch_add(sum, Ordering::Relaxed);
            }
        }
    }

    fn map_shuffle_err(&self, err: DistributedError) -> exn::Exn<ExecError> {
        let exec_err = ExecError::from(err.clone());
        record_shuffle_error(self.shuffle.error, self.shuffle.failed, err);
        exn::Exn::new(exec_err)
    }

    pub(crate) fn push(&mut self, b: RowVector) -> exn::Result<(), ExecError> {
        let s = self.shuffle;
        if s.cancelled.load(Ordering::Acquire) || s.failed.load(Ordering::Acquire) {
            return Err(exn::Exn::new(ExecError::cancelled("Shuffle cancelled")));
        }
        self.stage_scatter(b).map_err(|e| self.map_shuffle_err(e))
    }

    fn stage_scatter(&mut self, batch: RowVector) -> Result<(), DistributedError> {
        let s = self.shuffle;
        // Scatter one dense input rather than encoding a short vector per bucket
        // per input batch. Live consumers still receive their first batch immediately.
        let (target, byte_target) = if s.has_shuffle_store {
            (
                s.num_buckets.saturating_mul(s.chunk_max_rows / 4),
                s.num_buckets
                    .saturating_mul(s.chunk_max_bytes)
                    .min(32 << 20),
            )
        } else {
            (
                s.num_buckets.saturating_mul(256).min(s.chunk_max_rows * 4),
                4 * COMMITTED_CHUNK_TARGET_BYTES,
            )
        };
        if s.exchange.stream_overlap
            || s.num_buckets <= 8
            || !matches!(s.exchange.partitioning, Partitioning::Hash(_, _))
            || batch.active_rows() >= target
        {
            self.flush_scatter()?;
            return self.push_inner(batch);
        }
        // Charge retained slabs (deduplicated across staged batches) plus dense
        // concatenation, permutation and gather workspace before staging. Under
        // pressure fall back to the original batch.
        let rows = batch.active_rows();
        let limit = (s.scatter_pool.limit_bytes() / 2).min(byte_target);
        let mut batch = batch;

        let batch_priv_bytes = |b: &RowVector| {
            std::mem::size_of::<RowVector>()
                + b.columns.capacity() * std::mem::size_of::<Arc<goose_vector::Vector>>()
        };

        // A sparse view can pin a large parent arena. On a materialized exchange,
        // pack it before deciding whether its rows fit the scatter buffer.
        if s.exchange.attempt.is_some()
            && batch.columns.iter().all(|column| {
                !matches!(column.as_ref(), goose_vector::Vector::Dictionary(dict) if dict.values.len() > rows)
            })
        {
            let approx_mem = batch.approx_memory_bytes();
            let standalone_decoded = batch.decoded_bytes();
            let standalone_workspace = standalone_decoded
                .saturating_mul(3)
                .saturating_add(rows.saturating_mul(16));
            let standalone_bytes = approx_mem.saturating_add(standalone_workspace);
            if standalone_bytes > limit.min(4 * COMMITTED_CHUNK_TARGET_BYTES)
                && standalone_workspace < limit
            {
                let packing = goose_vector::GooseFrame::encode_workspace_bound(&batch);
                if packing <= limit {
                    let held = self.scatter_charge.bytes().saturating_add(
                        self.scatter_slabs
                            .values()
                            .copied()
                            .fold(0usize, usize::saturating_add),
                    );
                    if held.saturating_add(packing) > limit {
                        self.flush_scatter()?;
                    }
                    if self.scatter_charge.try_grow(packing).is_ok() {
                        batch = batch.into_compact();
                        self.scatter_charge.shrink(packing);
                    }
                }
            }
        }

        let batch_priv = batch_priv_bytes(&batch);

        let compute_plan = |pending: &[RowVector],
                            pending_rows: usize,
                            scatter_private: usize,
                            scatter_slabs: &SharedSlabs,
                            scatter_col_decoded: &[usize],
                            scatter_col_sharing: &[ScatterColSharing],
                            batch: &RowVector| {
            let next_rows = pending_rows.saturating_add(rows);
            let mut next_sharing = Vec::with_capacity(batch.columns.len());
            let mut next_col_decoded = Vec::with_capacity(batch.columns.len());
            let mut effective_decoded = 0usize;
            for (i, col) in batch.columns.iter().enumerate() {
                let prev_sharing = scatter_col_sharing
                    .get(i)
                    .copied()
                    .unwrap_or(ScatterColSharing::None);
                let sharing = match pending.first() {
                    None => match col.as_ref() {
                        goose_vector::Vector::Dictionary(_) => ScatterColSharing::SharedDict,
                        goose_vector::Vector::Constant(_) => ScatterColSharing::SharedConst,
                        goose_vector::Vector::Flat(_) => ScatterColSharing::None,
                    },
                    Some(first) => match (
                        prev_sharing,
                        first.columns.get(i).map(Arc::as_ref),
                        col.as_ref(),
                    ) {
                        (
                            ScatterColSharing::SharedDict,
                            Some(goose_vector::Vector::Dictionary(a)),
                            goose_vector::Vector::Dictionary(b),
                        ) if Arc::ptr_eq(&a.values, &b.values) => ScatterColSharing::SharedDict,
                        (
                            ScatterColSharing::SharedConst,
                            Some(goose_vector::Vector::Constant(a)),
                            goose_vector::Vector::Constant(b),
                        ) if a.same_value(b) => ScatterColSharing::SharedConst,
                        _ => ScatterColSharing::None,
                    },
                };
                // Preserved constants stay O(1) across concat and scatter gather; preserved
                // shared dictionaries only allocate u32 indices + optional null bitmap.
                // Defer per-row `decoded_bytes_for` scans on shared columns unless sharing breaks.
                let (dec, col_work) = match sharing {
                    ScatterColSharing::SharedConst => (0, 0),
                    ScatterColSharing::SharedDict => (0, next_rows.saturating_mul(5)),
                    ScatterColSharing::None => {
                        let prev_dec = if prev_sharing != ScatterColSharing::None {
                            pending.iter().fold(0usize, |acc, pb| {
                                let p_active = pb.active_rows();
                                acc.saturating_add(pb.columns[i].decoded_bytes_for(
                                    0..pb.num_rows,
                                    pb.selection.as_ref(),
                                    p_active,
                                ))
                            })
                        } else {
                            scatter_col_decoded.get(i).copied().unwrap_or(0)
                        };
                        let cur_dec = col.decoded_bytes_for(
                            0..batch.num_rows,
                            batch.selection.as_ref(),
                            rows,
                        );
                        let dec = prev_dec.saturating_add(cur_dec);
                        (dec, dec)
                    }
                };
                next_sharing.push(sharing);
                next_col_decoded.push(dec);
                effective_decoded = effective_decoded.saturating_add(col_work);
            }
            let next_workspace = effective_decoded
                .saturating_mul(3)
                .saturating_add(next_rows.saturating_mul(16));
            let next_private = scatter_private.saturating_add(batch_priv);
            let next_charge_private = next_private.saturating_add(next_workspace);
            let mut next_slabs = scatter_slabs.clone();
            batch.visit_allocations(|id, size| {
                next_slabs.insert((id, size), size);
            });
            let slab_bytes = next_slabs
                .values()
                .copied()
                .fold(0usize, usize::saturating_add);
            let total_bytes = next_charge_private.saturating_add(slab_bytes);
            (
                total_bytes,
                next_private,
                next_charge_private,
                next_slabs,
                next_col_decoded,
                next_sharing,
            )
        };

        let mut plan = compute_plan(
            &self.pending,
            self.pending_rows,
            self.scatter_private,
            &self.scatter_slabs,
            &self.scatter_col_decoded,
            &self.scatter_col_sharing,
            &batch,
        );
        if !self.pending.is_empty() && plan.0 > limit {
            self.flush_scatter()?;
            plan = compute_plan(
                &self.pending,
                self.pending_rows,
                self.scatter_private,
                &self.scatter_slabs,
                &self.scatter_col_decoded,
                &self.scatter_col_sharing,
                &batch,
            );
        }
        let (
            total_bytes,
            next_private,
            next_charge_private,
            next_slabs,
            next_col_decoded,
            next_sharing,
        ) = plan;
        if total_bytes > limit
            || self
                .scatter_charge
                .resize_state(next_charge_private, next_slabs.clone())
                .is_err()
        {
            self.flush_scatter()?;
            return self.push_inner(batch);
        }
        self.scatter_private = next_private;
        self.scatter_slabs = next_slabs;
        self.scatter_col_decoded = next_col_decoded;
        self.scatter_col_sharing = next_sharing;
        self.pending.push(batch);
        self.pending_rows += rows;
        if self.pending_rows >= target {
            self.flush_scatter()?;
        }
        Ok(())
    }

    fn flush_scatter(&mut self) -> Result<(), DistributedError> {
        if let Some(first) = self.pending.first() {
            let batch = if self.pending.len() == 1 {
                self.pending.pop().expect("one pending input")
            } else {
                RowVector::concat(first.schema.clone(), &self.pending)
                    .map_err(|e| DistributedError::from_vector_value(&e))?
            };
            self.pending.clear();
            self.pending_rows = 0;
            self.scatter_private = 0;
            self.scatter_slabs.clear();
            self.scatter_col_decoded.clear();
            self.scatter_col_sharing.clear();
            let res = self.push_inner(batch);
            self.scatter_charge.clear();
            res?;
        }
        Ok(())
    }

    fn push_inner(&mut self, b: RowVector) -> Result<(), DistributedError> {
        let s = self.shuffle;
        for (((&(index, _), key_range), &shared), observed) in s
            .exchange
            .filter_keys
            .iter()
            .zip(&mut self.key_ranges)
            .zip(&s.shared_blooms)
            .zip(&mut self.observed_keys)
        {
            let column = b
                .columns
                .get(index as usize)
                .ok_or_else(|| DistributedError::data_corruption("Invalid build key index"))?;
            let mut add = |value| {
                key_range.insert(value, Some(s.pool));
                if !shared.is_empty() {
                    KeyRange::insert_shared(shared, value);
                    if observed
                        .as_ref()
                        .is_some_and(|keys| keys.len() >= EXACT_REPLAY_KEYS)
                    {
                        *observed = None;
                    } else if let Some(keys) = observed.as_mut() {
                        if keys.last() != Some(&value) {
                            keys.push(value);
                        }
                    }
                }
            };
            match (column.as_ref(), &b.selection) {
                (
                    goose_vector::Vector::Flat(
                        goose_vector::FlatVector::Int64 {
                            values,
                            nulls: None,
                        }
                        | goose_vector::FlatVector::TimestampMicros {
                            values,
                            nulls: None,
                        },
                    ),
                    None,
                ) => values.as_slice().iter().copied().for_each(&mut add),
                (
                    goose_vector::Vector::Flat(
                        goose_vector::FlatVector::Int32 {
                            values,
                            nulls: None,
                        }
                        | goose_vector::FlatVector::Date32 {
                            values,
                            nulls: None,
                        },
                    ),
                    None,
                ) => values
                    .as_slice()
                    .iter()
                    .map(|&v| i64::from(v))
                    .for_each(&mut add),
                _ => {
                    if !matches!(
                        column.data_type(),
                        goose_ir::DataType::Int32
                            | goose_ir::DataType::Int64
                            | goose_ir::DataType::Date32
                            | goose_ir::DataType::TimestampMicros
                    ) {
                        return Err(DistributedError::data_corruption("Invalid build key type"));
                    }
                    let observe = |row| match column.get_scalar(row) {
                        goose_ir::ScalarValue::Int32(v) | goose_ir::ScalarValue::Date32(v) => {
                            add(i64::from(v))
                        }
                        goose_ir::ScalarValue::Int64(v)
                        | goose_ir::ScalarValue::TimestampMicros(v) => add(v),
                        _ => {}
                    };
                    match &b.selection {
                        Some(sel) => sel.iter_selected().for_each(observe),
                        None => (0..b.num_rows).for_each(observe),
                    }
                }
            }
        }
        if matches!(s.exchange.partitioning, Partitioning::Broadcast) {
            let b = b.into_compact();
            if b.num_rows == 0 {
                return Ok(());
            }
            self.record_rows(0, &b);
            if !s.has_shuffle_store && s.exchange.local_target_idx.is_some() {
                (s.deposit)(0, b.clone())?;
            }
            if s.has_shuffle_store || !s.remote.is_empty() {
                self.append(0, b)?;
            }
        } else if s.exchange.exchange_id & super::cluster::SHARED_EXCHANGE != 0 {
            // A shared CTE preserves its producer partition across every reference.
            self.push_bucket(s.producer_worker_id % s.num_buckets, b.into_compact())?;
        } else {
            crate::operators::exchange::scatter_batch(
                b,
                &s.exchange.partitioning,
                s.num_buckets,
                &s.round_robin,
                |bucket, rows| {
                    self.push_bucket(bucket, rows)
                        .map_err(|e| ExecError::from(e).into())
                },
            )
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        }
        Ok(())
    }

    fn push_bucket(&mut self, b_idx: usize, pb: RowVector) -> Result<(), DistributedError> {
        let s = self.shuffle;
        if pb.num_rows > 0 {
            self.record_rows(b_idx, &pb);
            let owner = usize::from(s.exchange.bucket_owners[b_idx]);
            if let Some(retain) = s.retain_local.filter(|_| {
                s.exchange.attempt.is_some()
                    && s.exchange.object_store.is_none()
                    && Some(owner) == s.exchange.local_target_idx
                    // A raw frame must not overtake this driver's pending encoded rows.
                    && self.chunks[b_idx].rows == 0
            }) {
                // A remote reader of this raw frame must fit the same decode window as
                // a normally encoded chunk. Oversized rows take the normal split path.
                let bound = goose_vector::GooseFrame::encoded_size_bound(&pb).saturating_add(8);
                // The first shard can be handed off without copying. Repeated small
                // shards in the same hash bucket share an encoded replay chunk.
                let coalesce = s.num_buckets > 1
                    && matches!(s.exchange.partitioning, Partitioning::Hash(..))
                    && s.chunk_seq[b_idx].load(Ordering::Relaxed) != 0
                    && pb.num_rows < s.chunk_max_rows / 2
                    && bound < s.chunk_max_bytes / 8;
                if !coalesce
                    && bound <= COMMITTED_CHUNK_TARGET_BYTES
                    && s.decode_budget.is_none_or(|limit| {
                        // Lazy remote replay always writes one uncompressed frame.
                        bound
                            .saturating_mul(4)
                            .saturating_add(size_of::<RowVector>())
                            <= limit
                    })
                    && retain(b_idx as u16, &s.chunk_seq[b_idx], &pb)?
                {
                    return Ok(());
                }
            }
            if !s.has_shuffle_store && Some(owner) == s.exchange.local_target_idx {
                // Short-lived remote scatters can share the input payload. An inbox may
                // retain its shard past this driver; repack sparse string slabs first.
                (s.deposit)(b_idx as u16, pb.into_compact())?;
            } else {
                self.append(b_idx, pb)?;
            }
        }
        Ok(())
    }

    fn append(&mut self, bucket: usize, batch: RowVector) -> Result<(), DistributedError> {
        let s = self.shuffle;
        let mut offset = 0;
        let mut take = batch.num_rows.min(s.chunk_max_rows);
        while offset < batch.num_rows {
            check_shuffle(s.cancelled, s.failed)?;
            let piece = if take == batch.num_rows {
                batch.clone()
            } else {
                batch.slice(offset, take)
            };
            let previous = self.chunks[bucket].encoder.capacity_bytes();
            let held = self.charge.bytes();
            // A growing Vec may temporarily own a second copy of its old allocation.
            let workspace = goose_vector::GooseFrame::encode_workspace_bound(&piece)
                .saturating_add(previous)
                .saturating_add(8);
            let mut encoding = s.codec_workspace.as_ref().map(RwLock::read);
            if let Err(error) = self.charge.try_grow(workspace) {
                drop(encoding);
                if let Some(largest) = self
                    .chunks
                    .iter()
                    .enumerate()
                    .filter(|(_, chunk)| chunk.rows != 0)
                    .max_by_key(|(_, chunk)| chunk.encoder.capacity_bytes())
                    .map(|(i, _)| i)
                {
                    self.flush(largest)?;
                    continue;
                }
                if take > 1 {
                    take = take.div_ceil(2);
                    continue;
                }
                // At one row there is nothing left to flush or split. Other drivers
                // may be growing an encoder or compressing its frame. Retry once
                // after those temporary reservations settle to retained capacity.
                let Some(lock) = &s.codec_workspace else {
                    return Err(DistributedError::from_exec_value(&error));
                };
                // Sample pending deliveries before the last reservation attempt. An ACK
                // can free its frame and clear the outgoing queue between these checks.
                let mut outstanding = s.outbox.has_outstanding();
                for stream in s.mux.iter().flatten() {
                    outstanding |= stream.outstanding()?;
                }
                let exclusive = lock.write();
                if let Err(err) = self.charge.try_grow(workspace) {
                    drop(exclusive);
                    if workspace <= s.pool.limit_bytes() && outstanding {
                        wait_for_shuffle_credit(None)?;
                        continue;
                    }
                    return Err(DistributedError::from_exec_value(&err));
                }
                encoding = Some(RwLockWriteGuard::downgrade(exclusive));
            }
            let chunk = &mut self.chunks[bucket];
            let peer = s.encoding.get(bucket);
            let started = peer.and_then(|_| shuffle::cpu_now());
            let accepted = if let Some(budget) = s.decode_budget {
                if take == 1 && chunk.rows == 0 {
                    // A row is indivisible. The reader checks its actual decode charge.
                    chunk.encoder.try_push(&piece).map(|()| true)
                } else {
                    chunk.encoder.try_push_bounded(&piece, budget)
                }
            } else {
                chunk.encoder.try_push(&piece).map(|()| true)
            }
            .map_err(|e| DistributedError::from_vector_value(&e))?;
            if let Some(peer) = peer {
                shuffle::record(peer, &[shuffle::cpu_delta(M::EncodeCpuNs, started)]);
            }
            if !accepted && chunk.rows == 0 {
                // The failed trial may have grown the empty encoder.
                chunk.encoder = RowVectorChunkEncoder::default();
            }
            self.charge
                .try_resize(held - previous + chunk.encoder.capacity_bytes())
                .map_err(|e| DistributedError::from_exec_value(&e))?;
            drop(encoding);
            if accepted {
                chunk.rows += take;
                offset += take;
                take = take.min(batch.num_rows - offset);
                if chunk.rows >= s.chunk_max_rows
                    || chunk.encoder.encoded_bytes() >= s.chunk_max_bytes
                {
                    self.flush(bucket)?;
                }
            } else if chunk.rows != 0 {
                self.flush(bucket)?;
            } else {
                take = take.div_ceil(2);
            }
        }
        Ok(())
    }

    fn flush(&mut self, bucket: usize) -> Result<(), DistributedError> {
        let s = self.shuffle;
        if self.chunks[bucket].rows == 0 {
            return Ok(());
        }
        let encoder = std::mem::take(&mut self.chunks[bucket]).encoder;
        let capacity = encoder.capacity_bytes();
        let mut charge = MemoryReservation::new(Some(s.pool.clone()), "Shuffle frame");
        charge
            .take_charge(&mut self.charge, capacity)
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        let encoding = s.codec_workspace.as_ref().map(RwLock::read);
        let compress = s.should_compress_bucket(bucket)
            && charge
                .try_grow(encoder.encoded_bytes().saturating_mul(3))
                .is_ok();
        let raw_bytes = encoder.encoded_bytes();
        let peer = s.encoding.get(bucket);
        let started = peer.and_then(|_| shuffle::cpu_now());
        let bytes = encoder.finish_maybe_compressed(compress);
        if let Some(peer) = peer {
            shuffle::record(
                peer,
                &[
                    (M::EncodedFrames, 1),
                    (M::RawBytes, raw_bytes as u64),
                    (M::EncodedBytes, bytes.len() as u64),
                    shuffle::cpu_delta(
                        if compress {
                            M::CompressCpuNs
                        } else {
                            M::EncodeCpuNs
                        },
                        started,
                    ),
                ],
            );
        }
        charge
            .try_resize(bytes.capacity())
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        drop(encoding);
        check_shuffle(s.cancelled, s.failed)?;
        let frame = Frame {
            bucket: bucket as u16,
            // Number before enqueue: the writer can publish a later local frame
            // while a remote sender is still picking up this encoded frame.
            sequence: if s.has_shuffle_store {
                s.chunk_seq[bucket].fetch_add(1, Ordering::Relaxed)
            } else {
                0
            },
            bytes: Arc::new(bytes),
            _charge: Arc::new(charge),
        };
        if let Some(retain) = s.inline_retained {
            retain(frame.bucket, frame.sequence, frame.bytes)?;
        } else if s.has_shuffle_store {
            s.send_frame(bucket, frame)?;
        } else if matches!(s.exchange.partitioning, Partitioning::Broadcast) {
            // Offer to every writable destination before waiting on a slow peer.
            let mut pending = s.remote.clone();
            while !pending.is_empty() {
                let mut blocked = None;
                let mut i = 0;
                while i < pending.len() {
                    let signal = s.credit_signal(pending[i]);
                    let observed = signal.generation();
                    if s.offer(pending[i], &frame)? {
                        pending.swap_remove(i);
                    } else {
                        blocked.get_or_insert((signal, observed));
                        i += 1;
                    }
                }
                if pending.is_empty() {
                    break;
                }
                check_shuffle(s.cancelled, s.failed)?;
                wait_for_shuffle_credit(
                    blocked.map(|(s, n)| crate::pool::DriverTicket::new(s, n)),
                )?;
            }
        } else {
            let owner = usize::from(s.exchange.bucket_owners[bucket]);
            s.send_frame(owner, frame)?;
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> exn::Result<(), ExecError> {
        self.flush_scatter().map_err(|e| self.map_shuffle_err(e))?;
        if !self.key_ranges.is_empty() {
            let mut shared = self.shuffle.key_ranges.lock();
            for ((_, dst), src) in shared.iter_mut().zip(std::mem::take(&mut self.key_ranges)) {
                dst.merge(src, Some(self.shuffle.pool));
            }
            drop(shared);
            let mut observed = self.shuffle.observed_keys.lock();
            for (dst, src) in observed
                .iter_mut()
                .zip(std::mem::take(&mut self.observed_keys))
            {
                match (dst.as_mut(), src) {
                    (Some(dst), Some(src)) if dst.len() + src.len() <= EXACT_REPLAY_KEYS => {
                        dst.extend(src);
                    }
                    _ => *dst = None,
                }
            }
        }
        for i in 0..self.chunks.len() {
            if let Err(e) = self.flush(i) {
                return Err(self.map_shuffle_err(e));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod outbox_tests;

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::decode_row_vector_chunk;
    use goose_vector::Vector;

    use super::super::protocol::WireMessage;
    use super::super::transport::start_listener;
    use super::*;

    struct GatedSource {
        inner: goose_vector::MemoryTableSource,
        next: Mutex<std::sync::mpsc::Receiver<()>>,
        reads: AtomicUsize,
    }

    impl goose_vector::TableSource for GatedSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn plan_morsels(
            &self,
            p: Option<&[usize]>,
            f: &[goose_ir::Expr],
            size: usize,
        ) -> exn::Result<
            (Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats),
            goose_vector::IoError,
        > {
            self.inner.plan_morsels(p, f, size)
        }
        fn read_morsel(
            &self,
            m: &goose_vector::IoMorsel,
            size: usize,
        ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
            if self.reads.fetch_add(1, Ordering::Relaxed) == 1 {
                self.next
                    .lock()
                    .recv_timeout(std::time::Duration::from_secs(3))
                    .map_err(|_| {
                        goose_vector::IoError::transport(
                            "Second morsel reached before first shuffle chunk arrived",
                        )
                    })?;
            }
            self.inner.read_morsel(m, size)
        }
    }

    #[test]
    fn blocking_sort_preserves_profile_and_streams_its_ordered_output() {
        use goose_ir::col;
        use goose_ir::SortExpr;

        use crate::ExecutionConfig;
        use crate::ExecutionContext;
        use crate::PhysicalPlan;
        let schema = Schema::new(vec![Field::new("x", DataType::Int32, false)]);
        let plan = PhysicalPlan::Sort {
            input: Box::new(PhysicalPlan::Values {
                schema,
                rows: [5, 1, 2].map(|v| vec![ScalarValue::Int32(v)]).to_vec(),
            }),
            exprs: vec![SortExpr::new(col("x"), true, false)],
        };
        let cfg = ExecutionConfig::default();
        let catalog = Default::default();
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let mut ex = OutgoingExchange::for_targets(
            2,
            Partitioning::Single,
            vec!["local".into()],
            1,
            None,
            crate::ShuffleWireCompression::Always,
        );
        ex.local_target_idx = Some(0);
        let rows = Mutex::new(Vec::new());
        let (profile, stats) = with_streaming_shuffle(
            &ex,
            1,
            &AtomicBool::new(false),
            |_, b| {
                rows.lock().extend((0..b.num_rows).map(|i| b.get_row(i)));
                Ok(())
            },
            |s| crate::engine::execute_streaming_stage(&plan, &ctx, s),
        )
        .unwrap();
        assert!(profile.operator.contains("Sort"));
        assert_eq!(profile.metrics.rows_out, 3);
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].rows, 3);
        assert_eq!(
            rows.into_inner(),
            [1, 2, 5].map(|x| vec![ScalarValue::Int32(x)])
        );
    }

    #[test]
    fn cancellation_after_a_local_deposit_stops_the_next_batch() {
        let mut ex = OutgoingExchange::for_targets(
            2,
            Partitioning::Single,
            vec!["local".into()],
            1,
            None,
            crate::ShuffleWireCompression::Always,
        );
        ex.local_target_idx = Some(0);
        let cancel = AtomicBool::new(false);
        let b = RowVector::new_with_rows(Arc::new(Schema::empty()), vec![], 1).unwrap();
        let deposits = AtomicUsize::new(0);
        let error = with_streaming_shuffle(
            &ex,
            1,
            &cancel,
            |_, _| {
                deposits.fetch_add(1, Ordering::Relaxed);
                cancel.store(true, Ordering::Release);
                Ok(())
            },
            |s| {
                let mut w = s.writer();
                w.push(b.clone())?;
                w.push(b)?;
                w.finish()
            },
        )
        .unwrap_err();
        assert!(error.message.contains("cancelled"));
        assert_eq!(deposits.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn a_scan_pushes_before_reading_its_next_morsel() {
        use goose_ir::TableScanSpec;
        use goose_vector::MemoryTableSource;
        use goose_vector::TableSource;

        use crate::ExecutionConfig;
        use crate::ExecutionContext;
        use crate::PhysicalPlan;
        let schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]);
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(Vector::new_constant(
                ScalarValue::Int32(1),
                16_384,
            ))],
        )
        .unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stop = Arc::new(AtomicBool::new(false));
        let handle = start_listener(listener, stop.clone(), false, move |msg| {
            if let WireMessage::PushShuffleChunk { .. } = msg {
                let _ = tx.send(());
                WireMessage::PushShuffleAck
            } else {
                WireMessage::error(goose_ir::ErrorCode::Internal, "unexpected frame")
            }
        })
        .unwrap();
        let source = Arc::new(GatedSource {
            inner: MemoryTableSource::new("t", schema.clone(), vec![batch.clone(), batch]),
            next: Mutex::new(rx),
            reads: 0.into(),
        });
        let catalog = std::collections::HashMap::from([(
            "t".to_owned(),
            source.clone() as Arc<dyn TableSource>,
        )]);
        let cfg = ExecutionConfig {
            num_drivers: 1,
            morsel_size: 16_384,
            ..Default::default()
        };
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let plan = PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema),
        };
        let ex = OutgoingExchange::for_targets(
            1,
            Partitioning::Single,
            vec![addr],
            1,
            None,
            crate::ShuffleWireCompression::Always,
        );
        let (profile, _) = with_streaming_shuffle(
            &ex,
            1,
            &AtomicBool::new(false),
            |_, _| unreachable!(),
            |stream| crate::engine::execute_streaming_stage(&plan, &ctx, stream),
        )
        .unwrap();
        assert_eq!(source.reads.load(Ordering::Relaxed), 2);
        assert_eq!(profile.metrics.rows_out, 32_768);
        stop.store(true, Ordering::Release);
        handle.thread().unpark();
        handle.join().unwrap();
    }

    #[test]
    fn streaming_partial_hashagg_pushes_before_reading_the_next_morsel() {
        use goose_ir::col;
        use goose_ir::count_star;
        use goose_ir::TableScanSpec;
        use goose_vector::MemoryTableSource;
        use goose_vector::TableSource;

        use crate::ExecutionConfig;
        use crate::ExecutionContext;
        use crate::HashAggMode;
        use crate::MemoryPool;
        use crate::PhysicalPlan;

        const ROWS: usize = 16_384;
        const LIMIT: usize = 256 * 1024;
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
        let values = (0..ROWS as i64).map(ScalarValue::Int64).collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &values).unwrap(),
            )],
        )
        .unwrap();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let source = Arc::new(GatedSource {
            inner: MemoryTableSource::new("t", schema.clone(), vec![batch.clone(), batch]),
            next: Mutex::new(rx),
            reads: 0.into(),
        });
        let catalog = std::collections::HashMap::from([(
            "t".to_owned(),
            source.clone() as Arc<dyn TableSource>,
        )]);
        let cfg = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(256)
            .with_morsel_size(ROWS);
        let pool = MemoryPool::new(LIMIT);
        let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(Arc::clone(&pool));
        let plan = PhysicalPlan::HashAgg {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t", schema.clone()),
            }),
            group_exprs: vec![col("k")],
            aggr_exprs: vec![count_star().alias("cnt")],
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Partial,
            schema: Schema::new(vec![
                schema.field(0).clone(),
                Field::new("cnt", DataType::Int64, false),
            ]),
        };
        let mut ex = OutgoingExchange::for_targets(
            1,
            Partitioning::Single,
            vec!["local".into()],
            1,
            None,
            crate::ShuffleWireCompression::Always,
        );
        ex.local_target_idx = Some(0);
        let sums = Mutex::new(vec![0i64; ROWS]);
        let deposits = AtomicUsize::new(0);
        let (profile, stats) = with_streaming_shuffle(
            &ex,
            1,
            &AtomicBool::new(false),
            |_, b| {
                if deposits.fetch_add(1, Ordering::Relaxed) == 0 {
                    assert_eq!(source.reads.load(Ordering::Relaxed), 1);
                    tx.send(()).unwrap();
                }
                let mut sums = sums.lock();
                for row in 0..b.num_rows {
                    let [ScalarValue::Int64(key), ScalarValue::Int64(count)] = b.get_row(row)[..]
                    else {
                        panic!("unexpected aggregate output")
                    };
                    sums[key as usize] += count;
                }
                Ok(())
            },
            |stream| crate::engine::execute_streaming_stage(&plan, &ctx, stream),
        )
        .unwrap();
        assert!(profile.operator.contains("StreamingPartial"));
        assert_eq!(profile.metrics.rows_in, (2 * ROWS) as u64);
        assert_eq!(stats[0].rows, profile.metrics.rows_out);
        assert!(sums.into_inner().iter().all(|&v| v == 2));
        assert_eq!(source.reads.load(Ordering::Relaxed), 2);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn partial_passthrough_shuffle_preserves_reproducible_bucket_digests_across_attempts() {
        use std::collections::HashMap;

        use goose_ir::AggFunc;
        use goose_ir::Expr;
        use goose_ir::TableScanSpec;
        use goose_vector::MemoryTableSource;
        use goose_vector::TableSource;

        use crate::config::ExecutionConfig;
        use crate::engine::ExecutionContext;
        use crate::operators::hash_agg::HashAggMode;
        use crate::planner::PhysicalPlan;

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Decimal(10, 2), false),
        ]));
        // 300k distinct rows across 6 chunks (> 256k min threshold).
        let chunk_rows = 50_000usize;
        let batches: Vec<RowVector> = (0..6usize)
            .map(|c| {
                let base = (c * chunk_rows) as i64;
                let ks: Vec<ScalarValue> = (0..chunk_rows)
                    .map(|i| ScalarValue::Int64(base + i as i64))
                    .collect();
                let vs: Vec<ScalarValue> = (0..chunk_rows)
                    .map(|i| ScalarValue::Decimal128((i as i128) * 100 + 5, 10, 2))
                    .collect();
                RowVector::new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Vector::from_scalars(&DataType::Int64, &ks).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Decimal(10, 2), &vs).unwrap()),
                    ],
                )
                .unwrap()
            })
            .collect();
        let table: Arc<dyn TableSource> =
            Arc::new(MemoryTableSource::new("t", (*schema).clone(), batches));
        let catalog: HashMap<String, Arc<dyn TableSource>> =
            HashMap::from([("t".to_string(), table)]);
        let aggr_expr = Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![goose_ir::col("v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Decimal(38, 2),
        };
        let spec = crate::operators::hash_agg::AggSpec::from_expr(&aggr_expr, &schema).unwrap();
        let mut partial_fields = vec![Field::new("k", DataType::Int64, false)];
        partial_fields.extend(spec.partial_fields(0));
        let partial_schema = Schema::new(partial_fields);
        let plan = PhysicalPlan::HashAgg {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t", (*schema).clone()),
            }),
            group_exprs: vec![goose_ir::col("k")],
            aggr_exprs: vec![aggr_expr],
            mode: HashAggMode::Partial,
            schema: partial_schema,
            default_groups: vec![],
            default_key_positions: vec![],
        };

        let run_attempt = |attempt: u64, drivers: usize| {
            let mut out = OutgoingExchange::for_targets(
                1,
                Partitioning::Hash(vec![goose_ir::col("k")], 4),
                vec!["127.0.0.1:9001".into(), "127.0.0.1:9002".into()],
                4,
                None,
                crate::ShuffleWireCompression::Never,
            );
            out.attempt = Some(attempt);
            let cfg = ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_morsel_size(chunk_rows);
            let ctx = ExecutionContext::local(&cfg, &catalog);
            let cancelled = AtomicBool::new(false);
            let pool = MemoryPool::unbounded();
            let (profile, stats, _) = with_streaming_shuffle_with_transport(
                &out,
                77,
                &cancelled,
                ShuffleTransport {
                    profile: None,
                    memory_only: true,
                    mux_producers: None,
                    stage_limit: usize::MAX,
                    pool: &pool,
                    retain_local: None,
                    retain: Some(&|_, _, _| Ok(())),
                    peer_compress: None,
                    producer_worker_id: 0,
                    shuffle_store: None,
                },
                |_, _| Ok(()),
                |stream| crate::engine::execute_streaming_stage(&plan, &ctx, stream),
            )
            .unwrap();
            (profile, stats)
        };

        let (p1, s1) = run_attempt(1, 1);
        let (p2, s2) = run_attempt(2, 4);
        assert!(
            p1.operator.contains("PartialPassthrough"),
            "expected PartialPassthrough, got {}",
            p1.operator
        );
        assert!(
            p2.operator.contains("PartialPassthrough"),
            "expected PartialPassthrough, got {}",
            p2.operator
        );
        let summary = |stats: &[BucketStat]| -> Vec<(u16, u64, u64)> {
            stats
                .iter()
                .map(|s| (s.bucket_id, s.rows, s.digest))
                .collect()
        };
        assert_eq!(summary(&s1), summary(&s2));
        assert_eq!(s1.iter().map(|s| s.rows).sum::<u64>(), 300_000);
    }

    #[test]
    fn local_inbox_failure_stops_other_writers_and_preserves_cause() {
        let mut ex = OutgoingExchange::for_targets(
            1,
            Partitioning::Single,
            vec!["local".into()],
            1,
            None,
            crate::ShuffleWireCompression::Always,
        );
        ex.local_target_idx = Some(0);
        let b = RowVector::new_with_rows(Arc::new(Schema::empty()), vec![], 1).unwrap();
        let deposits = AtomicUsize::new(0);
        let error = with_streaming_shuffle(
            &ex,
            1,
            &AtomicBool::new(false),
            |_, _| {
                deposits.fetch_add(1, Ordering::Relaxed);
                Err(DistributedError::memory_limit("inbox full"))
            },
            |s| {
                assert_eq!(
                    s.writer().push(b.clone()).unwrap_err().message,
                    "inbox full"
                );
                s.writer().push(b)
            },
        )
        .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert_eq!(error.message, "inbox full");
        assert_eq!(deposits.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn sparse_string_views_flush_on_wire_bytes() {
        let data = [
            ScalarValue::Utf8("y".repeat(600_000)),
            ScalarValue::Utf8("tiny".into()),
        ];
        let strings = Vector::from_scalars(&DataType::Utf8, &data).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let all = RowVector::new(schema, vec![Arc::new(strings)]).unwrap();
        let small = all.slice(1, 1);
        assert!(small.approx_memory_bytes() > 512 * 1024);
        let mut ex = OutgoingExchange::for_targets(
            1,
            Partitioning::Single,
            vec!["retained".into()],
            1,
            None,
            crate::ShuffleWireCompression::Never,
        );
        ex.attempt = Some(1);
        with_streaming_shuffle_with_transport(
            &ex,
            1,
            &AtomicBool::new(false),
            ShuffleTransport {
                profile: None,
                memory_only: false,
                mux_producers: None,
                stage_limit: usize::MAX,
                pool: &MemoryPool::unbounded(),
                retain_local: None,
                retain: Some(&|_, _, _| Ok(())),
                peer_compress: None,
                producer_worker_id: 0,
                shuffle_store: None,
            },
            |_, _| unreachable!(),
            |s| {
                let mut writer = s.writer();
                writer.push(small.clone())?;
                writer.push(small)?;
                assert_eq!(writer.chunks[0].rows, 2);
                assert!(writer.charge.bytes() < 1024);
                writer.push(all)?;
                assert_eq!(writer.chunks[0].rows, 0);
                writer.finish()
            },
        )
        .unwrap();
    }

    #[test]
    fn sparse_hash_inputs_batch_within_budget_and_live_push_is_immediate() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let parent = RowVector::new(
            schema,
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("x".repeat(3 << 20)),
                        ScalarValue::Utf8("a small string outside inline storage".into()),
                    ],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let small = parent.slice(1, 1);
        assert!(small.approx_memory_bytes() > 2 << 20);
        for (overlap, attempt) in [(false, Some(0)), (false, None), (true, None)] {
            let staged = attempt.is_some();
            let mut exchange = OutgoingExchange::for_targets(
                1,
                Partitioning::Hash(vec![goose_ir::col("s")], 1),
                vec!["local".into()],
                64,
                None,
                crate::ShuffleWireCompression::Never,
            );
            exchange.local_target_idx = Some(0);
            exchange.stream_overlap = overlap;
            exchange.attempt = attempt;
            let count = AtomicUsize::new(0);
            with_streaming_shuffle_with_transport(
                &exchange,
                1,
                &AtomicBool::new(false),
                ShuffleTransport {
                    profile: None,
                    memory_only: false,
                    mux_producers: None,
                    stage_limit: usize::MAX,
                    pool: &MemoryPool::unbounded(),
                    retain_local: Some(&|_, _, batch| {
                        count.fetch_add(batch.num_rows, Ordering::Relaxed);
                        Ok(true)
                    }),
                    retain: None,
                    peer_compress: None,
                    producer_worker_id: 0,
                    shuffle_store: None,
                },
                |_, batch| {
                    count.fetch_add(batch.num_rows, Ordering::Relaxed);
                    Ok(())
                },
                |s| {
                    let mut w = s.writer();
                    w.push(small.clone())?;
                    assert_eq!(count.load(Ordering::Relaxed), usize::from(!staged));
                    assert_eq!(w.pending_rows, usize::from(staged));
                    assert!(w.scatter_charge.bytes() < 16 * 1024);
                    w.finish()
                },
            )
            .unwrap();
            assert_eq!(count.load(Ordering::Relaxed), 1);
        }
    }

    #[test]
    fn committed_scatter_forms_dense_decoded_batches_with_replayable_buckets() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        let values: Vec<_> = (0..1024).map(ScalarValue::Int32).collect();
        let batch = RowVector::new(
            schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int32, &values).unwrap(),
            )],
        )
        .unwrap();
        let mut exchange = OutgoingExchange::for_targets(
            1,
            Partitioning::Hash(vec![goose_ir::col("v")], 1),
            vec!["retained".into()],
            64,
            None,
            crate::ShuffleWireCompression::Never,
        );
        exchange.attempt = Some(1);
        let run = |limit, memory_only| {
            let driver = std::thread::current().id();
            let pool = MemoryPool::new(limit);
            let decoded = AtomicUsize::new(0);
            let rows = AtomicUsize::new(0);
            let sum = AtomicU64::new(0);
            let (_, stats, _) = with_streaming_shuffle_with_transport(
                &exchange,
                1,
                &AtomicBool::new(false),
                ShuffleTransport {
                    profile: None,
                    memory_only,
                    mux_producers: None,
                    stage_limit: limit,
                    pool: &pool,
                    retain_local: None,
                    retain: Some(&|_, _, frame| {
                        assert_eq!(std::thread::current().id() == driver, memory_only);
                        for b in decode_row_vector_chunk(&frame).unwrap() {
                            decoded.fetch_add(1, Ordering::Relaxed);
                            rows.fetch_add(b.num_rows, Ordering::Relaxed);
                            let mut subtotal = 0;
                            for row in 0..b.num_rows {
                                let ScalarValue::Int32(value) = b.columns[0].get_scalar(row) else {
                                    panic!("expected an integer");
                                };
                                subtotal += value as u64;
                            }
                            sum.fetch_add(subtotal, Ordering::Relaxed);
                        }
                        Ok(())
                    }),
                    peer_compress: None,
                    producer_worker_id: 0,
                    shuffle_store: None,
                },
                |_, _| unreachable!(),
                |s| {
                    let mut writer = s.writer();
                    for _ in 0..128 {
                        writer.push(batch.clone())?;
                    }
                    writer.finish()
                },
            )
            .unwrap();
            assert_eq!(rows.into_inner(), 128 * 1024);
            assert_eq!(sum.into_inner(), 128 * 1023 * 1024 / 2);
            assert_eq!(pool.reserved_bytes(), 0);
            (
                decoded.into_inner(),
                stats
                    .iter()
                    .map(|s| (s.bucket_id, s.rows, s.digest))
                    .collect::<Vec<_>>(),
            )
        };
        let (dense, expected) = run(128 << 20, true);
        let (narrow, replayed) = run(1 << 20, false);
        assert_eq!(expected.len(), 64);
        assert_eq!(dense, 64);
        assert!(narrow > dense);
        assert_eq!(expected, replayed);
    }

    #[test]
    fn self_shard_uses_serialized_size_to_admit_zero_copy_replay() {
        let values: Vec<_> = (0..16_384).map(ScalarValue::Int64).collect();
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &values).unwrap(),
            )],
        )
        .unwrap();
        assert!(
            goose_vector::GooseFrame::encode_workspace_bound(&batch) > COMMITTED_CHUNK_TARGET_BYTES
        );
        let mut out = OutgoingExchange::for_targets(
            1,
            Partitioning::Single,
            vec!["self".into()],
            1,
            None,
            crate::ShuffleWireCompression::Never,
        );
        out.local_target_idx = Some(0);
        out.attempt = Some(3);
        let cancelled = AtomicBool::new(false);
        let pool = MemoryPool::new(16 << 20);
        let retained = crate::distributed::retained::RetainedFrames::new(pool.clone());
        with_streaming_shuffle_with_transport(
            &out,
            1,
            &cancelled,
            ShuffleTransport {
                profile: None,
                memory_only: true,
                mux_producers: None,
                stage_limit: 4 << 20,
                pool: &pool,
                retain_local: Some(&|bucket, seq, batch| {
                    retained.try_write_local(1, 3, bucket, seq, batch, &cancelled)
                }),
                retain: Some(&|_, _, _| unreachable!("self shard fits the decode window")),
                peer_compress: None,
                producer_worker_id: 0,
                shuffle_store: None,
            },
            |_, _| unreachable!(),
            |s| {
                let mut writer = s.writer();
                writer.push(batch.clone())?;
                writer.finish()
            },
        )
        .unwrap();
        let local = retained.local_batch(1, (3, 0, 0)).unwrap();
        assert!(Arc::ptr_eq(&local.columns[0], &batch.columns[0]));
        let remote = retained.read(1, (3, 0, 0)).unwrap().unwrap();
        assert!(goose_vector::row_vector_chunk_decode_reservation(&remote).unwrap() <= 1 << 20);
        assert_eq!(
            decode_row_vector_chunk(&remote).unwrap()[0].get_row(16_383),
            batch.get_row(16_383)
        );
    }

    #[test]
    fn repeated_small_local_hash_shards_share_a_replay_chunk() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int32(7), 64))],
        )
        .unwrap();
        let mut exchange = OutgoingExchange::for_targets(
            1,
            Partitioning::Hash(vec![goose_ir::col("v")], 1),
            vec!["local".into()],
            2,
            None,
            crate::ShuffleWireCompression::Never,
        );
        exchange.local_target_idx = Some(0);
        exchange.attempt = Some(1);
        let raw_rows = AtomicUsize::new(0);
        let wire_rows = AtomicUsize::new(0);
        let (_, stats, _) = with_streaming_shuffle_with_transport(
            &exchange,
            1,
            &AtomicBool::new(false),
            ShuffleTransport {
                profile: None,
                memory_only: false,
                mux_producers: None,
                stage_limit: usize::MAX,
                pool: &MemoryPool::unbounded(),
                retain_local: Some(&|_, seq, b| {
                    assert_eq!(seq.fetch_add(1, Ordering::Relaxed), 0);
                    raw_rows.fetch_add(b.num_rows, Ordering::Relaxed);
                    Ok(true)
                }),
                retain: Some(&|_, seq, frame| {
                    assert_eq!(seq, 1);
                    let batches = decode_row_vector_chunk(&frame).unwrap();
                    for b in batches {
                        assert_eq!(b.get_row(0), vec![ScalarValue::Int32(7)]);
                        wire_rows.fetch_add(b.num_rows, Ordering::Relaxed);
                    }
                    Ok(())
                }),
                peer_compress: None,
                producer_worker_id: 0,
                shuffle_store: None,
            },
            |_, _| unreachable!(),
            |s| {
                let mut writer = s.writer();
                for _ in 0..64 {
                    writer.push(batch.clone())?;
                }
                writer.finish()
            },
        )
        .unwrap();
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].output.as_ref().unwrap().count, 2);
        assert_eq!(raw_rows.load(Ordering::Relaxed), 64);
        assert_eq!(wire_rows.load(Ordering::Relaxed), 63 * 64);
    }

    #[test]
    fn broadcast_preserves_local_arcs_and_sends_one_shared_chunk_per_remote() {
        let mut addrs = vec!["local-no-socket".to_owned()];
        let mut servers = Vec::new();
        let received = Arc::new(Mutex::new(Vec::new()));
        for _ in 0..2 {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            addrs.push(listener.local_addr().unwrap().to_string());
            let stop = Arc::new(AtomicBool::new(false));
            let out = Arc::clone(&received);
            let handle = start_listener(listener, Arc::clone(&stop), false, move |msg| match msg {
                WireMessage::PushShuffleChunk { chunk_bytes, .. } => {
                    out.lock().push(chunk_bytes);
                    WireMessage::PushShuffleAck
                }
                _ => WireMessage::error(goose_ir::ErrorCode::Internal, "expected a chunk"),
            })
            .unwrap();
            servers.push((stop, handle));
        }
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let col = Arc::new(Vector::new_constant(ScalarValue::Int32(3), 10));
        let b = RowVector::new(schema, vec![col.clone()]).unwrap();
        let mut exchange = OutgoingExchange::for_targets(
            2,
            Partitioning::Broadcast,
            addrs,
            1,
            None,
            crate::ShuffleWireCompression::Never,
        );
        exchange.local_target_idx = Some(0);
        let locals = AtomicUsize::new(0);
        with_streaming_shuffle(
            &exchange,
            4,
            &AtomicBool::new(false),
            |_, local| {
                locals.fetch_add(1, Ordering::Relaxed);
                assert!(Arc::ptr_eq(&local.columns[0], &col));
                Ok(())
            },
            |stream| {
                let mut writer = stream.writer();
                writer.push(b.clone())?;
                writer.push(b)?;
                writer.finish()
            },
        )
        .unwrap();
        let bytes = received.lock();
        assert_eq!(locals.load(Ordering::Relaxed), 2);
        assert_eq!(bytes.len(), 2);
        assert_eq!(bytes[0], bytes[1]);
        assert_eq!(decode_row_vector_chunk(&bytes[0]).unwrap().len(), 2);
        for (stop, h) in servers {
            stop.store(true, Ordering::Release);
            h.thread().unpark();
            h.join().unwrap();
        }
    }

    #[test]
    fn auto_wire_compression_decides_per_peer_bucket_and_skips_local() {
        goose_io::ensure_wire_chunk_compression();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let n = 4_096usize;
        let ks: Vec<_> = (0..n as i64).map(ScalarValue::Int64).collect();
        let ss: Vec<_> = (0..n)
            .map(|i| {
                ScalarValue::Utf8(format!(
                    "highly_compressible_payload_{:02}_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    i % 4
                ))
            })
            .collect();
        let batch = RowVector::new(
            schema,
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &ks).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Utf8, &ss).unwrap()),
            ],
        )
        .unwrap();

        let addrs = vec![
            "10.0.0.1:9001".to_string(),
            "10.0.0.2:9001".to_string(),
            "10.0.1.3:9001".to_string(),
        ];
        let mut ex = OutgoingExchange::for_targets(
            11,
            Partitioning::Hash(vec![goose_ir::col("k")], 3),
            addrs.clone(),
            3,
            None,
            crate::ShuffleWireCompression::Auto,
        );
        ex.local_target_idx = Some(0);
        ex.attempt = Some(1);

        let frames = Mutex::new(std::collections::HashMap::<u16, Vec<Arc<Vec<u8>>>>::new());
        let peer_compress = |addr: &str| addr == "10.0.1.3:9001";
        with_streaming_shuffle_with_transport(
            &ex,
            1,
            &AtomicBool::new(false),
            ShuffleTransport {
                profile: None,
                memory_only: true,
                mux_producers: None,
                stage_limit: usize::MAX,
                pool: &MemoryPool::unbounded(),
                retain_local: None,
                retain: Some(&|bucket, _, bytes| {
                    frames.lock().entry(bucket).or_default().push(bytes);
                    Ok(())
                }),
                peer_compress: Some(&peer_compress),
                producer_worker_id: 0,
                shuffle_store: None,
            },
            |_, _| unreachable!(),
            |s| {
                let mut w = s.writer();
                w.push(batch.clone())?;
                w.finish()
            },
        )
        .unwrap();

        let frames = frames.into_inner();
        let is_compressed =
            |frame: &[u8]| (u32::from_le_bytes(frame[..4].try_into().unwrap()) & 0x8000_0000) != 0;
        // Bucket 0 (local) and bucket 1 (fast peer 10.0.0.2) stay uncompressed.
        assert!(frames[&0].iter().all(|f| !is_compressed(f)));
        assert!(frames[&1].iter().all(|f| !is_compressed(f)));
        // Bucket 2 (slow peer 10.0.1.3) is compressed via LZ4 and strictly smaller.
        assert!(frames[&2].iter().all(|f| is_compressed(f)));
        let fast_bytes: usize = frames[&1].iter().map(|f| f.len()).sum();
        let slow_bytes: usize = frames[&2].iter().map(|f| f.len()).sum();
        assert!(
            slow_bytes * 2 < fast_bytes,
            "slow={slow_bytes} fast={fast_bytes}"
        );

        // Broadcast under Auto compresses when any remote peer is slow, and skips when all are
        // fast.
        for (slow_remote, expect_compressed) in [(true, true), (false, false)] {
            let mut bcast = OutgoingExchange::for_targets(
                12,
                Partitioning::Broadcast,
                addrs.clone(),
                1,
                None,
                crate::ShuffleWireCompression::Auto,
            );
            bcast.local_target_idx = Some(0);
            bcast.attempt = Some(2);
            let out = Mutex::new(Vec::<Arc<Vec<u8>>>::new());
            let pred = |addr: &str| slow_remote && addr == "10.0.1.3:9001";
            with_streaming_shuffle_with_transport(
                &bcast,
                1,
                &AtomicBool::new(false),
                ShuffleTransport {
                    profile: None,
                    memory_only: true,
                    mux_producers: None,
                    stage_limit: usize::MAX,
                    pool: &MemoryPool::unbounded(),
                    retain_local: None,
                    retain: Some(&|_, _, bytes| {
                        out.lock().push(bytes);
                        Ok(())
                    }),
                    peer_compress: Some(&pred),
                    producer_worker_id: 0,
                    shuffle_store: None,
                },
                |_, _| unreachable!(),
                |s| {
                    let mut w = s.writer();
                    w.push(batch.clone())?;
                    w.finish()
                },
            )
            .unwrap();
            let out = out.into_inner();
            assert!(!out.is_empty());
            assert!(out.iter().all(|f| is_compressed(f) == expect_compressed));
        }
    }

    #[test]
    fn scatter_deduplicates_shared_dictionary_slabs_and_compacts_remote_frames() {
        // 8,000 long strings (~500 KiB shared dictionary slab) referenced across 16 small batches
        // hashed into 16 buckets. Without shared-slab deduplication, charging the 500 KiB slab per
        // batch would overflow a tight scatter pool and flush every batch individually; with
        // deduplication + dictionary-preserving concat + compacted GooseFrame encoding, all 16
        // batches stage together and encode compactly as dictionaries.
        let dict_vals: Vec<ScalarValue> = (0..8_000)
            .map(|i| ScalarValue::Utf8(format!("shared_product_dictionary_label_{i:05}_payload")))
            .collect();
        let shared_dict = Arc::new(Vector::from_scalars(&DataType::Utf8, &dict_vals).unwrap());
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int32, false),
        ]));
        let mut batches = Vec::new();
        for b in 0..16u32 {
            // Only 32 distinct keys across all 16 batches so every bucket has high repetition.
            let indices: Vec<u32> = (0..256).map(|r| ((r + b) % 32) * 200).collect();
            let vals: Vec<i32> = (0..256).map(|r| (b * 256 + r) as i32).collect();
            let k_col = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                indices: goose_vector::AlignedBuffer::from_slice(&indices),
                values: Arc::clone(&shared_dict),
                nulls: None,
            }));
            let v_col = Arc::new(Vector::Flat(goose_vector::FlatVector::Int32 {
                values: goose_vector::AlignedBuffer::from_slice(&vals),
                nulls: None,
            }));
            batches.push(RowVector::new(Arc::clone(&schema), vec![k_col, v_col]).unwrap());
        }

        let mut exchange = OutgoingExchange::for_targets(
            9,
            Partitioning::Hash(vec![goose_ir::col("k")], 16),
            vec!["worker-0".into(), "worker-1".into()],
            16,
            None,
            crate::ShuffleWireCompression::Never,
        );
        exchange.attempt = Some(1);
        exchange.local_target_idx = Some(0);
        let retained_frames: Mutex<Vec<Arc<Vec<u8>>>> = Mutex::new(Vec::new());
        let retain = |_: u16, _: u64, bytes: Arc<Vec<u8>>| {
            retained_frames.lock().push(bytes);
            Ok(())
        };
        // Pool sized so scatter_pool (limit/8 = 8 MiB, scatter limit = 4 MiB) easily fits the
        // 500 KiB shared dict ONCE plus 16 batches of indices, whereas 16× naive dict charging
        // (~8 MiB + flattened workspace) would have flushed prematurely.
        let pool = MemoryPool::new(64 << 20);
        with_streaming_shuffle_with_transport(
            &exchange,
            10,
            &AtomicBool::new(false),
            ShuffleTransport {
                profile: None,
                memory_only: true,
                mux_producers: None,
                stage_limit: 64 << 20,
                pool: &pool,
                retain_local: None,
                retain: Some(&retain),
                peer_compress: None,
                producer_worker_id: 0,
                shuffle_store: None,
            },
            |_, _| Ok(()),
            |stream| {
                let mut writer = stream.writer();
                for batch in batches {
                    writer.push(batch)?;
                }
                // All 16 batches (4096 rows < target 65536) must stay staged together before
                // finish.
                assert_eq!(writer.pending.len(), 16);
                writer.finish()
            },
        )
        .unwrap();

        let frames = retained_frames.into_inner();
        assert!(!frames.is_empty());
        let mut total_rows = 0usize;
        let mut saw_dict = false;
        for frame in &frames {
            for decoded in decode_row_vector_chunk(frame).unwrap() {
                total_rows += decoded.num_rows;
                if let Vector::Dictionary(d) = decoded.column(0).as_ref() {
                    saw_dict = true;
                    assert!(
                        d.values.len() <= 32,
                        "expected compacted per-bucket dictionary <= 32 entries, got {}",
                        d.values.len()
                    );
                }
            }
        }
        assert_eq!(total_rows, 16 * 256);
        assert!(
            saw_dict,
            "expected remote shuffle frames to preserve compacted dictionary encoding"
        );
    }

    #[test]
    fn large_filter_keys_share_one_bloom_across_concurrent_drivers() {
        const DRIVERS: i64 = 4;
        const PER_DRIVER: i64 = 20_000;
        const LARGE: usize = DIRECT_BLOOM_MIN_WORDS * 2;
        const SMALL: usize = 64;
        let mut ex = OutgoingExchange::for_targets(
            3,
            Partitioning::Single,
            vec!["local".into()],
            1,
            None,
            crate::ShuffleWireCompression::Never,
        );
        ex.local_target_idx = Some(0);
        ex.filter_keys = vec![(0, LARGE as u32), (1, SMALL as u32), (2, LARGE as u32)];
        let schema = Arc::new(Schema::new(vec![
            Field::new("wide", DataType::Int64, false),
            Field::new("narrow", DataType::Int64, false),
            Field::new("few", DataType::Int64, false),
        ]));
        let wide = |d: i64, i: i64| (d * PER_DRIVER + i) * 7_919 - 3_000_000;
        let narrow = |d: i64, i: i64| 1_000 + d * 100 + i % 5;
        let few = |d: i64| 5_000 + d * 1_000;
        let pool = MemoryPool::unbounded();
        let ((), stats, _) = with_streaming_shuffle_with_transport(
            &ex,
            1,
            &AtomicBool::new(false),
            ShuffleTransport {
                profile: None,
                memory_only: false,
                mux_producers: None,
                stage_limit: usize::MAX,
                pool: &pool,
                retain_local: None,
                retain: None,
                peer_compress: None,
                producer_worker_id: 0,
                shuffle_store: None,
            },
            |_, _| Ok(()),
            |s| {
                // Shared Blooms and the merged small ring are charged once.
                let summary = pool.reserved_bytes();
                assert!(summary >= (2 * LARGE + SMALL + 2 * EXACT_REPLAY_KEYS) * 8);
                let barrier = std::sync::Barrier::new(DRIVERS as usize);
                std::thread::scope(|scope| {
                    for d in 0..DRIVERS {
                        let (barrier, pool) = (&barrier, &pool);
                        let schema = schema.clone();
                        scope.spawn(move || {
                            let mut writer = s.writer();
                            barrier.wait();
                            // Each driver holds its small exact ring and observed keys only.
                            assert_eq!(
                                pool.reserved_bytes() - summary,
                                DRIVERS as usize * (SMALL + 2 * EXACT_REPLAY_KEYS) * 8
                            );
                            barrier.wait();
                            let column = |values: Vec<i64>| {
                                Arc::new(
                                    Vector::from_scalars(
                                        &DataType::Int64,
                                        &values
                                            .into_iter()
                                            .map(ScalarValue::Int64)
                                            .collect::<Vec<_>>(),
                                    )
                                    .unwrap(),
                                )
                            };
                            for chunk in (0..PER_DRIVER).collect::<Vec<_>>().chunks(4_096) {
                                let batch = RowVector::new(
                                    schema.clone(),
                                    vec![
                                        column(chunk.iter().map(|&i| wide(d, i)).collect()),
                                        column(chunk.iter().map(|&i| narrow(d, i)).collect()),
                                        column(chunk.iter().map(|_| few(d)).collect()),
                                    ],
                                )
                                .unwrap();
                                writer.push(batch).unwrap();
                            }
                            writer.finish().unwrap();
                        });
                    }
                });
                Ok(())
            },
        )
        .unwrap();
        let ranges = &stats[0].key_ranges;
        assert_eq!(ranges.len(), 3);
        // A shared Bloom that observed few keys replays them into an exact ring.
        let (slot, tiny) = &ranges[2];
        assert_eq!(*slot, 2);
        assert!(!tiny.is_bloom);
        let set = tiny.clone().into_scan_set(2).unwrap();
        assert!(!set.is_bloom);
        assert_eq!(set.words.len(), 48);
        let decoded: Vec<i64> = (set.base..=set.max)
            .filter(|&n| {
                let offset = (n - set.base) as usize;
                set.words[offset / 64] & (1 << (offset % 64)) != 0
            })
            .collect();
        assert_eq!(decoded, (0..DRIVERS).map(few).collect::<Vec<_>>());
        let (slot, large) = &ranges[0];
        assert_eq!(*slot, 0);
        assert!(large.is_bloom);
        assert_eq!(large.words.len(), LARGE);
        assert_eq!(large.min, wide(0, 0));
        assert_eq!(large.max, wide(DRIVERS - 1, PER_DRIVER - 1));
        let mut mask = 0u64;
        let bloom = goose_vector::BloomFilter::from_blocks(Arc::new(large.words.clone()));
        for d in 0..DRIVERS {
            for i in 0..PER_DRIVER {
                let key = wide(d, i);
                mask |= 1 << (key as u64 & 63);
                assert!(bloom.might_contain_hash(goose_ir::hash::hash_u64(key as u64)));
            }
        }
        assert_eq!(large.mask, mask);
        let (slot, small) = &ranges[1];
        assert_eq!(*slot, 1);
        assert!(!small.is_bloom);
        assert_eq!((small.min, small.max), (1_000, narrow(DRIVERS - 1, 4)));
        let set = small.clone().into_scan_set(1).unwrap();
        assert!(!set.is_bloom);
        let decoded: Vec<i64> = (set.base..=set.max)
            .filter(|&n| {
                let offset = (n - set.base) as usize;
                set.words[offset / 64] & (1 << (offset % 64)) != 0
            })
            .collect();
        let expected: Vec<i64> = (0..DRIVERS)
            .flat_map(|d| (0..5).map(move |i| narrow(d, i)))
            .collect();
        assert_eq!(decoded, expected);
    }
}
