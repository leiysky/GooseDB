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

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use goose_ir::Partitioning;
use goose_vector::decode_row_vector_chunk;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::WorkerStorageProvider;
use parking_lot::Mutex;

use super::open_worker_shuffle_store;
use super::SHARED_EXCHANGE;
use crate::distributed::inbox::WorkerInbox;
use crate::distributed::packed;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::protocol::ChunkRun;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::ObjectStoreShuffleSpec;
use crate::distributed::protocol::OutgoingExchange;
use crate::distributed::protocol::PeerLinkFeedback;
use crate::distributed::transport::RpcTiming;
use crate::distributed::DistributedError;
use crate::engine::ExchangeBatchStream;
use crate::engine::ExchangeStreamOverride;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::shuffle::ShuffleMetric as M;
use crate::metrics::shuffle::{self};
use crate::metrics::ExecutionProfileNode;
use crate::metrics::StageExecutionSummary;
use crate::planner::PhysicalPlan;

pub(super) type StageInboxes = Arc<Mutex<HashMap<(usize, u64), Vec<RowVector>>>>;

const PREFETCH_MIN_POOL_BYTES: usize = 64 << 20;
const PREFETCH_MIN_CHUNKS: u64 = 8;
const PREFETCH_WORKERS: usize = 2;
const STORE_PREFETCH_WORKERS: usize = 8;
const PREFETCH_MAX_CHUNKS: usize = 24;
const STORE_PREFETCH_MAX_CHUNKS: usize = 2048;
const STORE_PREFETCH_MAX_BYTES: usize = 32 << 20;
const SEGMENT_OPEN_CONCURRENCY: usize = 16;
const LOCAL_COALESCE_CHUNKS: usize = 4;
const REMOTE_COALESCE_CHUNKS: usize = 16;

struct CommittedCursor {
    chunks: std::iter::Peekable<Box<dyn Iterator<Item = (ChunkRun, u64)> + Send>>,
    encoded: std::collections::VecDeque<(u32, ChunkPayload)>,
    encoded_bytes: usize,
    ready: std::collections::VecDeque<(RowVector, MemoryReservation)>,
    in_flight: usize,
    prefetch_in_flight: usize,
    prefetch_in_flight_bytes: usize,
    delivered: usize,
    prefetch_started: bool,
    prefetch_error: Option<ExecError>,
}

impl CommittedCursor {
    fn new(chunks: Box<dyn Iterator<Item = (ChunkRun, u64)> + Send>) -> Self {
        Self {
            chunks: chunks.peekable(),
            encoded: Default::default(),
            encoded_bytes: 0,
            ready: Default::default(),
            in_flight: 0,
            prefetch_in_flight: 0,
            prefetch_in_flight_bytes: 0,
            delivered: 0,
            prefetch_started: false,
            prefetch_error: None,
        }
    }

    fn push_encoded(&mut self, fragment: u32, chunk: ChunkPayload) {
        self.encoded_bytes = self.encoded_bytes.saturating_add(chunk.len());
        self.encoded.push_back((fragment, chunk));
    }

    fn pop_encoded(&mut self) -> Option<(u32, ChunkPayload)> {
        let (fragment, chunk) = self.encoded.pop_front()?;
        self.encoded_bytes = self.encoded_bytes.saturating_sub(chunk.len());
        Some((fragment, chunk))
    }

    fn take_encoded(&mut self) -> std::collections::VecDeque<(u32, ChunkPayload)> {
        self.encoded_bytes = 0;
        std::mem::take(&mut self.encoded)
    }
}

/// AQE stripes an entire logical bucket. Continue its ordinal across producer runs.
#[cfg(test)]
fn committed_chunks(
    spec: &IncomingExchangeSpec,
) -> Box<dyn Iterator<Item = (ChunkRun, u64)> + Send> {
    committed_chunks_rotated(spec, 0)
}

/// Computes exact AQE skew slice offsets in canonical `spec.committed` order, then rotates
/// producer fragments by `worker_id` so each consumer reads its local producer first and spreads
/// remote fetches across distinct producers instead of causing N-to-1 incast on producer 0.
fn committed_chunks_rotated(
    spec: &IncomingExchangeSpec,
    worker_id: u32,
) -> Box<dyn Iterator<Item = (ChunkRun, u64)> + Send> {
    let mut offsets = HashMap::<u16, u64>::new();
    let mut ranges = Vec::with_capacity(spec.committed.len());
    for &run in &spec.committed {
        let start = offsets.entry(run.bucket).or_default();
        let (first, stride) =
            if let Some(slice) = spec.skew_slices.iter().find(|s| s.bucket_id == run.bucket) {
                let stride = u64::from(slice.chunk_stride);
                (
                    (u64::from(slice.chunk_offset) + stride - *start % stride) % stride,
                    stride as usize,
                )
            } else {
                (0, 1)
            };
        *start = start.saturating_add(run.count);
        ranges.push((run, first, stride));
    }
    let producers = spec.producer_addrs.len() as u32;
    if producers > 1 {
        let shift = worker_id % producers;
        ranges
            .sort_by_key(|(run, _, _)| (run.fragment % producers + producers - shift) % producers);
    }
    Box::new(ranges.into_iter().flat_map(|(run, first, stride)| {
        (first..run.count)
            .step_by(stride)
            .map(move |seq| (run, seq))
    }))
}

/// For unordered multi-producer object-store exchanges, sorts each inline segment's chunks by
/// physical file offset so contiguous consumer buckets coalesce into single range GETs.
fn committed_chunks_for_store(
    spec: &IncomingExchangeSpec,
    worker_id: u32,
    segments: &HashMap<(u64, u32), crate::distributed::packed::Segment>,
) -> Box<dyn Iterator<Item = (ChunkRun, u64)> + Send> {
    if spec.producer_addrs.len() <= 1 {
        return committed_chunks_rotated(spec, worker_id);
    }
    let mut items: Vec<(ChunkRun, u64)> = committed_chunks_rotated(spec, worker_id).collect();
    let mut i = 0;
    while i < items.len() {
        let key = (items[i].0.attempt, items[i].0.fragment);
        let mut end = i + 1;
        while end < items.len() && (items[end].0.attempt, items[end].0.fragment) == key {
            end += 1;
        }
        if end - i > 1 {
            if let Some(seg) = segments.get(&key).filter(|s| s.inline()) {
                let mut keyed: Option<Vec<(u64, (ChunkRun, u64))>> =
                    Some(Vec::with_capacity(end - i));
                for &item in &items[i..end] {
                    match seg.extent(item.0, item.1) {
                        Ok(ext) => {
                            if let Some(v) = &mut keyed {
                                v.push((ext.start, item));
                            }
                        }
                        Err(_) => {
                            keyed = None;
                            break;
                        }
                    }
                }
                if let Some(mut v) = keyed {
                    v.sort_unstable_by_key(|(start, _)| *start);
                    for (dst, (_, item)) in items[i..end].iter_mut().zip(v) {
                        *dst = item;
                    }
                }
            }
        }
        i = end;
    }
    Box::new(items.into_iter())
}

/// Minimum wire bytes for a committed-chunk pull RPC to update per-peer link throughput.
/// At 256 KiB, even a 10 Gbps link with 0.5 ms RTT without a prior RTT sample still measures
/// >360 MB/s (above the 320 MB/s fast-link cutoff), avoiding RTT-induced false positives.
const LINK_SAMPLE_MIN_WIRE_BYTES: u64 = 256 * 1024;
/// Maximum wire bytes for a small committed-chunk RPC used by the portable fallback to track
/// baseline per-peer RTT when kernel `TCP_INFO` is unavailable.
const LINK_RTT_MAX_WIRE_BYTES: u64 = 16 * 1024;
/// Baseline per-peer RTT above which cold-start compression seeds ON before any bulk sample
/// completes (1.5 ms: cleanly above 0.5 ms same-AZ LAN once TCP handshake is excluded, and
/// below >= 2 ms cross-AZ WAN links).
const LINK_RTT_SEED_COMPRESS_NS: u64 = 1_500_000;
/// Minimum established keep-alive small RPCs required before the portable fallback confirms a
/// cold-start RTT seed (minimum across all samples filters user-space scheduling jitter).
const MIN_ESTABLISHED_RTT_SAMPLES: u32 = 3;
/// Effective wire throughput below which LZ4 wire compression turns on for a 2-core baseline
/// worker (~1.92 Gbps, or 120 MB/s per worker CPU core).
const LZ4_ENABLE_BELOW_BPS: u64 = 240_000_000;
/// Effective wire throughput at or above which LZ4 wire compression turns off for a 2-core
/// baseline worker (~2.56 Gbps, or 160 MB/s per worker CPU core).
const LZ4_DISABLE_ABOVE_BPS: u64 = 320_000_000;
/// Upper bound on distinct peer addresses tracked per worker process.
const MAX_TRACKED_PEERS: usize = 1024;
/// Upper bound on active `(job, exchange) -> target_addrs` route tables retained per worker.
const MAX_TRACKED_EXCHANGES: usize = 4096;
/// Bounded ring of recent bulk transfers used to detect multi-peer NIC incast without
/// counting idle compute gaps or kernel `SO_SNDBUF` bursts.
const MAX_BULK_INTERVALS: usize = 128;
/// Small interval overlap tolerance (2 ms) to absorb inter-RPC feedback/dispatch jitter.
const OVERLAP_SLACK_NS: i128 = 2_000_000;
/// Maximum age (5 s) for piggybacked bulk feedback to participate in live incast detection.
const MAX_FEEDBACK_AGE_NS: u64 = 5_000_000_000;

struct BulkInterval {
    peer: Arc<str>,
    start_ns: i128,
    end_ns: i128,
    wire_bytes: u64,
    rx_bps: u64,
    credited: bool,
}

struct IncastOutcome {
    effective_bps: u64,
    retroactive_peers: Vec<(Arc<str>, u64)>,
}

#[derive(Default)]
struct BulkIntervalRing {
    entries: VecDeque<BulkInterval>,
}

impl BulkIntervalRing {
    fn record(&mut self, entry: BulkInterval, incast_agg_min_bps: u64) -> IncastOutcome {
        if self.entries.len() >= MAX_BULK_INTERVALS {
            self.entries.pop_front();
        }
        let win_start = entry.start_ns.saturating_sub(OVERLAP_SLACK_NS);
        let win_end = entry.end_ns.saturating_add(OVERLAP_SLACK_NS);
        let rx_bps = entry.rx_bps;
        self.entries.push_back(entry);

        let mut overlap_indices = Vec::new();
        let mut peers: Vec<&str> = Vec::new();
        let mut max_peer_bps = 0u64;
        let mut sum_bytes = 0u64;
        let mut spans = Vec::new();
        for (idx, iv) in self.entries.iter().enumerate() {
            if iv.end_ns >= win_start && iv.start_ns <= win_end {
                overlap_indices.push(idx);
                if !peers.iter().any(|&p| p == iv.peer.as_ref()) {
                    peers.push(iv.peer.as_ref());
                }
                max_peer_bps = max_peer_bps.max(iv.rx_bps);
                sum_bytes = sum_bytes.saturating_add(iv.wire_bytes);
                spans.push((iv.start_ns, iv.end_ns));
            }
        }
        let distinct_peers = peers.len();
        if distinct_peers <= 1 {
            return IncastOutcome {
                effective_bps: rx_bps,
                retroactive_peers: Vec::new(),
            };
        }
        spans.sort_unstable_by_key(|&(s, _)| s);
        let mut union_ns: i128 = 0;
        let mut cur_start = spans[0].0;
        let mut cur_end = spans[0].1;
        for &(s, e) in &spans[1..] {
            if s <= cur_end {
                cur_end = cur_end.max(e);
            } else {
                union_ns = union_ns.saturating_add((cur_end - cur_start).max(0));
                cur_start = s;
                cur_end = e;
            }
        }
        union_ns = union_ns
            .saturating_add((cur_end - cur_start).max(0))
            .max(1_000);
        let agg_bps = ((sum_bytes as u128).saturating_mul(1_000_000_000) / (union_ns as u128))
            .min(u64::MAX as u128) as u64;
        if agg_bps < incast_agg_min_bps {
            return IncastOutcome {
                effective_bps: rx_bps,
                retroactive_peers: Vec::new(),
            };
        }

        let last_idx = self.entries.len() - 1;
        let mut effective_bps = rx_bps;
        let mut retroactive_peers = Vec::new();
        for idx in overlap_indices {
            let iv = &mut self.entries[idx];
            if iv.rx_bps.saturating_mul(2) < max_peer_bps {
                continue;
            }
            let fair_bps = iv
                .rx_bps
                .saturating_mul(distinct_peers as u64)
                .min(agg_bps)
                .max(iv.rx_bps);
            if idx == last_idx {
                iv.credited = true;
                effective_bps = fair_bps;
            } else if !iv.credited {
                iv.credited = true;
                retroactive_peers.push((Arc::clone(&iv.peer), fair_bps));
            }
        }
        IncastOutcome {
            effective_bps,
            retroactive_peers,
        }
    }
}

struct PendingFeedback {
    min_rtt_ns: u64,
    wire_bytes: u64,
    xfer_ns: u64,
    completed_at_ns: i128,
    consumer_incast_bps: u64,
}

#[derive(Default)]
struct InboundPeerState {
    min_rtt_ns: Option<u64>,
    established_rtt_samples: u32,
    rtt_seed_confirmed: bool,
    pending_feedback: Option<PendingFeedback>,
    last_seen: u64,
}

#[derive(Default)]
struct OutboundPeerState {
    min_rtt_ns: Option<u64>,
    established_rtt_samples: u32,
    rtt_seed_confirmed: bool,
    /// `true` when `min_rtt_ns` was measured directly from Linux kernel `TCP_INFO`, which is
    /// immune to handshake/user-space scheduling jitter and eligible to drive cold-start
    /// `fallback_compress` for unseen peers before bulk throughput samples arrive.
    kernel_rtt_confirmed: bool,
    wire_bps_ewma: Option<u64>,
    bulk_samples: u64,
    compress: bool,
    last_seen: u64,
}

fn update_min_rtt(slot: &mut Option<u64>, rtt_ns: u64) {
    if rtt_ns == 0 {
        return;
    }
    *slot = Some(match *slot {
        None => rtt_ns,
        Some(prev) if rtt_ns <= prev => rtt_ns,
        Some(prev) => prev.saturating_add((rtt_ns - prev) / 32),
    });
}

fn record_rtt_sample(
    min_rtt: &mut Option<u64>,
    samples: &mut u32,
    confirmed: &mut bool,
    rtt_ns: u64,
    kernel: bool,
) {
    if rtt_ns == 0 {
        return;
    }
    if kernel {
        update_min_rtt(min_rtt, rtt_ns);
        *confirmed = true;
        return;
    }
    *samples = samples.saturating_add(1);
    if !*confirmed {
        // Exact minimum over the initial keep-alive window so transient scheduling jitter
        // cannot drift the baseline upward before the seed confirms.
        *min_rtt = Some(min_rtt.map_or(rtt_ns, |prev| prev.min(rtt_ns)));
        if *samples >= MIN_ESTABLISHED_RTT_SAMPLES {
            *confirmed = true;
        }
    } else {
        update_min_rtt(min_rtt, rtt_ns);
    }
}

fn evict_oldest<V>(map: &mut HashMap<Arc<str>, V>, last_seen: impl Fn(&V) -> u64) {
    if map.len() < MAX_TRACKED_PEERS {
        return;
    }
    if let Some(oldest) = map
        .iter()
        .min_by_key(|(_, st)| last_seen(st))
        .map(|(k, _)| Arc::clone(k))
    {
        map.remove(&oldest);
    }
}

/// Union of remote committed-chunk fetch intervals and directional per-peer link bandwidth
/// estimates on one worker across all drivers.
pub(super) struct RemoteReads(Mutex<ReadState>);

impl Default for RemoteReads {
    fn default() -> Self {
        Self(Mutex::new(ReadState::default()))
    }
}

impl RemoteReads {
    /// Scales the 2-core baseline LZ4 break-even thresholds linearly with the worker's persistent
    /// CPU core pool (up to 16 cores) so multi-core workers capped by mid-tier host network limits
    /// compress once aggregate NIC throughput falls below their parallel LZ4 encode capacity,
    /// while high-bandwidth links remain uncompressed.
    pub(super) fn for_cores(cores: usize) -> Self {
        let scale = cores.clamp(2, 16) as u64;
        let state = ReadState {
            enable_below_bps: (LZ4_ENABLE_BELOW_BPS / 2).saturating_mul(scale),
            disable_above_bps: (LZ4_DISABLE_ABOVE_BPS / 2).saturating_mul(scale),
            ..ReadState::default()
        };
        Self(Mutex::new(state))
    }
}

struct ReadState {
    epoch: fastant::Instant,
    payload: u64,
    active_ns: u64,
    readers: usize,
    since: Option<fastant::Instant>,
    inbound_peers: HashMap<Arc<str>, InboundPeerState>,
    outbound_peers: HashMap<Arc<str>, OutboundPeerState>,
    inbound_bulk: BulkIntervalRing,
    outbound_bulk: BulkIntervalRing,
    exchange_targets: HashMap<(u64, u64), Arc<[Arc<str>]>>,
    peer_clock: u64,
    fallback_compress: bool,
    enable_below_bps: u64,
    disable_above_bps: u64,
}

impl Default for ReadState {
    fn default() -> Self {
        Self {
            epoch: fastant::Instant::now(),
            payload: 0,
            active_ns: 0,
            readers: 0,
            since: None,
            inbound_peers: HashMap::new(),
            outbound_peers: HashMap::new(),
            inbound_bulk: BulkIntervalRing::default(),
            outbound_bulk: BulkIntervalRing::default(),
            exchange_targets: HashMap::new(),
            peer_clock: 0,
            fallback_compress: false,
            enable_below_bps: LZ4_ENABLE_BELOW_BPS,
            disable_above_bps: LZ4_DISABLE_ABOVE_BPS,
        }
    }
}

impl ReadState {
    fn now_ns(&self) -> i128 {
        self.epoch.elapsed().as_nanos().min(i128::MAX as u128) as i128
    }

    fn incast_agg_min_bps(&self) -> u64 {
        self.disable_above_bps.saturating_mul(7) / 4
    }

    fn next_clock(&mut self) -> u64 {
        self.peer_clock = self.peer_clock.saturating_add(1);
        self.peer_clock
    }

    fn outbound_peer_mut(&mut self, addr: &str) -> &mut OutboundPeerState {
        let clock = self.next_clock();
        if !self.outbound_peers.contains_key(addr) {
            evict_oldest(&mut self.outbound_peers, |st| st.last_seen);
            self.outbound_peers
                .insert(Arc::from(addr), OutboundPeerState::default());
        }
        let peer = self
            .outbound_peers
            .get_mut(addr)
            .expect("outbound peer inserted above");
        peer.last_seen = clock;
        peer
    }

    fn apply_outbound_bps(&mut self, addr: &str, effective_bps: u64, retroactive: bool) {
        let enable_below = self.enable_below_bps;
        let disable_above = self.disable_above_bps;
        let peer = self.outbound_peer_mut(addr);
        let ewma = match peer.wire_bps_ewma {
            None => effective_bps,
            Some(_) if retroactive && peer.bulk_samples <= 1 => effective_bps,
            Some(prev) => ((prev as u128 * 3 + effective_bps as u128) / 4) as u64,
        };
        if !retroactive {
            peer.bulk_samples = peer.bulk_samples.saturating_add(1);
        }
        peer.wire_bps_ewma = Some(ewma);
        if ewma < enable_below {
            peer.compress = true;
        } else if ewma >= disable_above {
            peer.compress = false;
        }
    }

    fn recompute_fallback(&mut self) {
        // Fallback for unseen peers prefers measured bulk throughput samples. Before any bulk
        // sample exists, a strict majority (> 50%) of Linux kernel `TCP_INFO`-confirmed peers
        // with RTT > 1.5 ms may seed unseen peers on fresh high-RTT clusters; non-Linux
        // keep-alive RTT seeds stay strictly per-peer and never drive fallback.
        let (mut bulk_sampled, mut bulk_slow) = (0usize, 0usize);
        let (mut kernel_rtt_sampled, mut kernel_rtt_slow) = (0usize, 0usize);
        for st in self.outbound_peers.values() {
            if st.wire_bps_ewma.is_some() {
                bulk_sampled += 1;
                if st.compress {
                    bulk_slow += 1;
                }
            } else if st.kernel_rtt_confirmed {
                if let Some(rtt_ns) = st.min_rtt_ns {
                    kernel_rtt_sampled += 1;
                    if rtt_ns > LINK_RTT_SEED_COMPRESS_NS {
                        kernel_rtt_slow += 1;
                    }
                }
            }
        }
        self.fallback_compress = if bulk_sampled > 0 {
            bulk_slow.saturating_mul(2) >= bulk_sampled
        } else if kernel_rtt_sampled > 0 {
            kernel_rtt_slow.saturating_mul(2) > kernel_rtt_sampled
        } else {
            false
        };
    }
}

struct RemoteRead<'a>(&'a RemoteReads);
impl RemoteReads {
    fn begin(&self) -> RemoteRead<'_> {
        let mut s = self.0.lock();
        if s.readers == 0 {
            s.since = Some(fastant::Instant::now());
        }
        s.readers += 1;
        RemoteRead(self)
    }

    pub(super) fn snapshot(&self) -> (u64, u64) {
        let s = self.0.lock();
        (
            s.payload,
            s.active_ns + s.since.map_or(0, |t| t.elapsed().as_nanos() as u64),
        )
    }

    /// Registers the downstream `target_addrs` for `(job_id, exchange_id)` so incoming
    /// `ReadCommittedChunk(s)` feedback carrying `route = (exchange_id, sender, receiver)`
    /// resolves to the consumer's advertised address.
    pub(super) fn register_exchange_targets(
        &self,
        job_id: u64,
        exchange_id: u64,
        target_addrs: &[String],
    ) {
        if target_addrs.is_empty() {
            return;
        }
        let mut s = self.0.lock();
        if !s.exchange_targets.contains_key(&(job_id, exchange_id))
            && s.exchange_targets.len() >= MAX_TRACKED_EXCHANGES
        {
            if let Some(&oldest_key) = s.exchange_targets.keys().min() {
                s.exchange_targets.remove(&oldest_key);
            }
        }
        let addrs: Arc<[Arc<str>]> = target_addrs.iter().map(|a| Arc::from(a.as_str())).collect();
        s.exchange_targets.insert((job_id, exchange_id), addrs);
    }

    /// Drops exchange target mappings associated with a completed or cancelled job.
    pub(super) fn clear_job_targets(&self, job_id: u64) {
        self.0
            .lock()
            .exchange_targets
            .retain(|&(job, _), _| job != job_id);
    }

    /// Records one completed remote committed-chunk pull from `addr` on the consumer side.
    ///
    /// Updates symmetric per-peer baseline RTT (from Linux `TCP_INFO` when available, or from
    /// the minimum of at least 3 small RPCs on established keep-alive connections otherwise) and
    /// queues directional link feedback to piggyback on the consumer's next `ReadCommittedChunk(s)`
    /// request back to `addr`. Inbound pull throughput never directly sets outbound compression so
    /// asymmetric egress-capped links cannot invert decisions.
    pub(super) fn record_peer_transfer(
        &self,
        addr: &str,
        payload_bytes: u64,
        wire_bytes: u64,
        timing: RpcTiming,
    ) {
        let mut s = self.0.lock();
        let now_ns = s.now_ns();
        self.record_peer_transfer_locked(&mut s, addr, payload_bytes, wire_bytes, timing, now_ns);
    }

    fn record_peer_transfer_locked(
        &self,
        s: &mut ReadState,
        addr: &str,
        payload_bytes: u64,
        wire_bytes: u64,
        timing: RpcTiming,
        now_ns: i128,
    ) {
        s.payload += payload_bytes;
        let kernel_rtt = timing.kernel_rtt_ns.filter(|&ns| ns > 0);
        let rtt_sample = if let Some(ns) = kernel_rtt {
            Some((ns, true))
        } else if timing.reused && timing.rpc_ns > 0 && wire_bytes <= LINK_RTT_MAX_WIRE_BYTES {
            Some((timing.rpc_ns, false))
        } else {
            None
        };
        let is_bulk_sample = wire_bytes >= LINK_SAMPLE_MIN_WIRE_BYTES && timing.rpc_ns > 0;
        if rtt_sample.is_none() && !is_bulk_sample {
            return;
        }
        let clock = s.next_clock();
        let peer_key: Arc<str> = if let Some((k, _)) = s.inbound_peers.get_key_value(addr) {
            Arc::clone(k)
        } else {
            evict_oldest(&mut s.inbound_peers, |st| st.last_seen);
            let k: Arc<str> = Arc::from(addr);
            s.inbound_peers
                .insert(Arc::clone(&k), InboundPeerState::default());
            k
        };
        let confirmed_rtt_ns = {
            let peer = s
                .inbound_peers
                .get_mut(peer_key.as_ref())
                .expect("inbound peer inserted above");
            peer.last_seen = clock;
            if let Some((rtt_ns, is_kernel)) = rtt_sample {
                record_rtt_sample(
                    &mut peer.min_rtt_ns,
                    &mut peer.established_rtt_samples,
                    &mut peer.rtt_seed_confirmed,
                    rtt_ns,
                    is_kernel,
                );
            }
            if peer.rtt_seed_confirmed {
                peer.min_rtt_ns.unwrap_or(0)
            } else {
                0
            }
        };
        if let Some((rtt_ns, is_kernel)) = rtt_sample {
            // RTT is symmetric across `self <-> addr`; record it on the outbound peer table
            // so high-RTT peers (> 1.5 ms) seed per-peer compression once confirmed. Only Linux
            // kernel `TCP_INFO` RTT samples may also update `fallback_compress` for unseen peers.
            let out = s.outbound_peer_mut(addr);
            record_rtt_sample(
                &mut out.min_rtt_ns,
                &mut out.established_rtt_samples,
                &mut out.rtt_seed_confirmed,
                rtt_ns,
                is_kernel,
            );
            if is_kernel {
                out.kernel_rtt_confirmed = true;
                s.recompute_fallback();
            }
            if confirmed_rtt_ns > 0 {
                if let Some(peer) = s.inbound_peers.get_mut(peer_key.as_ref()) {
                    match &mut peer.pending_feedback {
                        Some(pf) => pf.min_rtt_ns = confirmed_rtt_ns,
                        None => {
                            peer.pending_feedback = Some(PendingFeedback {
                                min_rtt_ns: confirmed_rtt_ns,
                                wire_bytes: 0,
                                xfer_ns: 0,
                                completed_at_ns: now_ns,
                                consumer_incast_bps: 0,
                            });
                        }
                    }
                }
            }
        }
        if is_bulk_sample {
            let elapsed_ns = timing.rpc_ns;
            let rtt_ns = confirmed_rtt_ns.min(elapsed_ns / 2);
            let xfer_ns = elapsed_ns.saturating_sub(rtt_ns).max(1_000);
            let rx_bps = ((wire_bytes as u128).saturating_mul(1_000_000_000) / (xfer_ns as u128))
                .min(u64::MAX as u128) as u64;
            let incast_min = s.incast_agg_min_bps();
            let outcome = s.inbound_bulk.record(
                BulkInterval {
                    peer: Arc::clone(&peer_key),
                    start_ns: now_ns.saturating_sub(xfer_ns as i128),
                    end_ns: now_ns,
                    wire_bytes,
                    rx_bps,
                    credited: false,
                },
                incast_min,
            );
            let consumer_incast_bps = if outcome.effective_bps > rx_bps {
                outcome.effective_bps
            } else {
                0
            };
            if let Some(peer) = s.inbound_peers.get_mut(peer_key.as_ref()) {
                peer.pending_feedback = Some(PendingFeedback {
                    min_rtt_ns: confirmed_rtt_ns,
                    wire_bytes,
                    xfer_ns,
                    completed_at_ns: now_ns,
                    consumer_incast_bps,
                });
            }
        }
    }

    /// Takes pending consumer-observed feedback for `addr` to piggyback on the next
    /// `ReadCommittedChunk(s)` request to that producer.
    pub(super) fn take_feedback(&self, addr: &str) -> Option<PeerLinkFeedback> {
        let mut s = self.0.lock();
        let now_ns = s.now_ns();
        let pf = s.inbound_peers.get_mut(addr)?.pending_feedback.take()?;
        let age_ns = now_ns
            .saturating_sub(pf.completed_at_ns)
            .max(0)
            .min(u64::MAX as i128) as u64;
        Some(PeerLinkFeedback {
            min_rtt_ns: pf.min_rtt_ns,
            wire_bytes: pf.wire_bytes,
            xfer_ns: pf.xfer_ns,
            age_ns,
            consumer_incast_bps: pf.consumer_incast_bps,
        })
    }

    /// Records consumer-reported outbound delivery feedback on the producer side using the
    /// registered `(job_id, exchange_id, receiver_id)` target address.
    pub(super) fn record_outbound_feedback_for_route(
        &self,
        job_id: u64,
        exchange_id: u64,
        receiver_id: u32,
        fb: PeerLinkFeedback,
    ) {
        let mut s = self.0.lock();
        let Some(addr) = s
            .exchange_targets
            .get(&(job_id, exchange_id))
            .and_then(|targets| targets.get(receiver_id as usize))
            .cloned()
        else {
            return;
        };
        let now_ns = s.now_ns();
        self.record_outbound_feedback_locked(&mut s, &addr, fb, now_ns);
    }

    #[cfg(test)]
    pub(super) fn record_outbound_feedback_at(
        &self,
        addr: &str,
        fb: PeerLinkFeedback,
        now_ns: i128,
    ) {
        let mut s = self.0.lock();
        self.record_outbound_feedback_locked(&mut s, addr, fb, now_ns);
    }

    fn record_outbound_feedback_locked(
        &self,
        s: &mut ReadState,
        addr: &str,
        fb: PeerLinkFeedback,
        now_ns: i128,
    ) {
        if fb.min_rtt_ns > 0 {
            let peer = s.outbound_peer_mut(addr);
            update_min_rtt(&mut peer.min_rtt_ns, fb.min_rtt_ns);
            peer.rtt_seed_confirmed = true;
        }
        if fb.wire_bytes >= LINK_SAMPLE_MIN_WIRE_BYTES && fb.xfer_ns > 0 {
            let rx_bps = ((fb.wire_bytes as u128).saturating_mul(1_000_000_000)
                / (fb.xfer_ns as u128))
                .min(u64::MAX as u128) as u64;
            if fb.age_ns <= MAX_FEEDBACK_AGE_NS {
                let rtt_half = (fb.min_rtt_ns / 2) as i128;
                let end_ns = now_ns
                    .saturating_sub(fb.age_ns as i128)
                    .saturating_sub(rtt_half);
                let start_ns = end_ns.saturating_sub(fb.xfer_ns as i128);
                let peer_key: Arc<str> = if let Some((k, _)) = s.outbound_peers.get_key_value(addr)
                {
                    Arc::clone(k)
                } else {
                    Arc::from(addr)
                };
                let incast_min = s.incast_agg_min_bps();
                let outcome = s.outbound_bulk.record(
                    BulkInterval {
                        peer: peer_key,
                        start_ns,
                        end_ns,
                        wire_bytes: fb.wire_bytes,
                        rx_bps,
                        credited: false,
                    },
                    incast_min,
                );
                let effective_bps = outcome
                    .effective_bps
                    .max(fb.consumer_incast_bps)
                    .max(rx_bps);
                s.apply_outbound_bps(addr, effective_bps, false);
                for (other_peer, other_bps) in outcome.retroactive_peers {
                    s.apply_outbound_bps(&other_peer, other_bps, true);
                }
            } else if s
                .outbound_peers
                .get(addr)
                .is_none_or(|p| p.wire_bps_ewma.is_none())
            {
                let effective_bps = rx_bps.max(fb.consumer_incast_bps);
                s.apply_outbound_bps(addr, effective_bps, false);
            }
        }
        s.recompute_fallback();
    }

    /// Returns whether adaptive wire compression should be enabled when sending to `addr`.
    ///
    /// Precedence:
    /// 1. Measured outbound delivery throughput (`self -> addr`, incast-adjusted).
    /// 2. Confirmed per-peer cold-start RTT seed (`min_rtt_ns > 1.5 ms` seeds ON; `<= 1.5 ms` stays
    ///    OFF).
    /// 3. Fallback across bulk-sampled peers, or before any bulk sample arrives, strict majority of
    ///    Linux kernel `TCP_INFO`-confirmed peers with RTT > 1.5 ms (defaults to `false`).
    pub(super) fn should_compress_peer(&self, addr: &str) -> bool {
        let s = self.0.lock();
        if let Some(peer) = s.outbound_peers.get(addr) {
            if peer.wire_bps_ewma.is_some() {
                return peer.compress;
            }
            if peer.rtt_seed_confirmed {
                if let Some(rtt_ns) = peer.min_rtt_ns {
                    return rtt_ns > LINK_RTT_SEED_COMPRESS_NS;
                }
            }
        }
        s.fallback_compress
    }

    #[cfg(test)]
    pub(super) fn peer_wire_bps(&self, addr: &str) -> Option<u64> {
        self.0
            .lock()
            .outbound_peers
            .get(addr)
            .and_then(|p| p.wire_bps_ewma)
    }

    #[cfg(test)]
    pub(super) fn set_thresholds_for_test(&self, enable_below_bps: u64, disable_above_bps: u64) {
        let mut s = self.0.lock();
        s.enable_below_bps = enable_below_bps;
        s.disable_above_bps = disable_above_bps;
    }
}
impl Drop for RemoteRead<'_> {
    fn drop(&mut self) {
        let mut s = self.0 .0.lock();
        s.readers -= 1;
        if s.readers == 0 {
            s.active_ns += s
                .since
                .take()
                .expect("active remote read")
                .elapsed()
                .as_nanos() as u64;
        }
    }
}
enum ChunkSource {
    Store {
        segments: HashMap<(u64, u32), crate::distributed::packed::Segment>,
    },
    Worker {
        reads: Arc<RemoteReads>,
        addrs: Vec<String>,
        retained: Arc<crate::distributed::retained::RetainedFrames>,
        auth: Option<crate::distributed::transport::RpcAuthToken>,
    },
}

impl ChunkSource {
    fn read(
        &self,
        job: u64,
        route: Option<(u64, u32, u32)>,
        peer: Option<&shuffle::PeerCounters>,
        run: ChunkRun,
        seq: u64,
        pool: &Arc<MemoryPool>,
    ) -> exn::Result<ChunkPayload, ExecError> {
        use crate::distributed::protocol::WireMessage;
        use crate::distributed::transport;
        match self {
            Self::Store { segments } => {
                let segment = &segments[&(run.attempt, run.fragment)];
                let extent = segment.extent(run, seq)?;
                Ok(segment.read(&[extent], pool)?.pop().expect("one frame"))
            }
            Self::Worker {
                reads,
                addrs,
                retained,
                auth,
            } => {
                if let Some(bytes) = retained
                    .read(job, (run.attempt, run.bucket, seq))
                    .map_err(ExecError::from)?
                {
                    return Ok(bytes);
                }
                let addr = addrs
                    .get(run.fragment as usize)
                    .ok_or_else(|| ExecError::internal("Missing committed fragment location"))?;
                let _auth = transport::RpcAuthScope::enter(auth.as_ref());
                let msg = WireMessage::ReadCommittedChunk {
                    route,
                    job,
                    attempt: run.attempt,
                    bucket: run.bucket,
                    seq,
                    feedback: reads.take_feedback(addr),
                };
                let _read = reads.begin();
                let clock = peer.and_then(|_| shuffle::cpu_now());
                let since = fastant::Instant::now();
                let (response, timing) = {
                    let _upstream = goose_ir::task_path::wait(goose_ir::task_path::Wait::Input);
                    transport::send_rpc_typed_timed(addr, &msg)
                        .map_err(ExecError::from_distributed)?
                };
                let elapsed_ns = since.elapsed().as_nanos() as u64;
                match response {
                    WireMessage::CommittedChunk { bytes } => {
                        let payload_bytes = bytes.len() as u64;
                        let wire_bytes = payload_bytes + 9;
                        if let Some(peer) = peer {
                            shuffle::record(
                                peer,
                                &[
                                    (M::ReceivedFrames, 1),
                                    (M::ReceivedBytes, payload_bytes),
                                    (M::ReceivedWireBytes, wire_bytes),
                                    (M::PullReadNs, elapsed_ns),
                                    shuffle::cpu_delta(M::PullReceiveCpuNs, clock),
                                ],
                            );
                        }
                        reads.record_peer_transfer(addr, payload_bytes, wire_bytes, timing);
                        Ok(bytes)
                    }
                    _ => Err(ExecError::internal(format!(
                        "Worker {addr}: unexpected committed shuffle response"
                    ))
                    .into()),
                }
            }
        }
    }

    fn read_remote_batch(
        &self,
        job: u64,
        route: Option<(u64, u32, u32)>,
        peer: Option<&shuffle::PeerCounters>,
        fragment: u32,
        keys: &[(u64, u16, u64)],
    ) -> exn::Result<Vec<ChunkPayload>, ExecError> {
        use crate::distributed::protocol::WireMessage;
        use crate::distributed::transport;
        let Self::Worker {
            reads, addrs, auth, ..
        } = self
        else {
            unreachable!()
        };
        let addr = addrs
            .get(fragment as usize)
            .ok_or_else(|| ExecError::internal("Missing committed fragment location"))?;
        let _auth = transport::RpcAuthScope::enter(auth.as_ref());
        let mut out = Vec::with_capacity(keys.len());
        let mut offset = 0usize;
        while offset < keys.len() {
            let remaining = &keys[offset..];
            let msg = if remaining.len() == 1 {
                let (attempt, bucket, seq) = remaining[0];
                WireMessage::ReadCommittedChunk {
                    route,
                    job,
                    attempt,
                    bucket,
                    seq,
                    feedback: reads.take_feedback(addr),
                }
            } else {
                WireMessage::ReadCommittedChunks {
                    route,
                    job,
                    keys: remaining.to_vec(),
                    feedback: reads.take_feedback(addr),
                }
            };
            let _read = reads.begin();
            let clock = peer.and_then(|_| shuffle::cpu_now());
            let since = fastant::Instant::now();
            let (response, timing) = {
                let _upstream = goose_ir::task_path::wait(goose_ir::task_path::Wait::Input);
                transport::send_rpc_typed_timed(addr, &msg).map_err(ExecError::from_distributed)?
            };
            let elapsed_ns = since.elapsed().as_nanos() as u64;
            match response {
                WireMessage::CommittedChunk { bytes } => {
                    let payload_bytes = bytes.len() as u64;
                    let wire_bytes = payload_bytes + 9;
                    if let Some(peer) = peer {
                        shuffle::record(
                            peer,
                            &[
                                (M::ReceivedFrames, 1),
                                (M::ReceivedBytes, payload_bytes),
                                (M::ReceivedWireBytes, wire_bytes),
                                (M::PullReadNs, elapsed_ns),
                                shuffle::cpu_delta(M::PullReceiveCpuNs, clock),
                            ],
                        );
                    }
                    reads.record_peer_transfer(addr, payload_bytes, wire_bytes, timing);
                    out.push(bytes);
                    offset += 1;
                }
                WireMessage::CommittedChunks { chunks, .. } => {
                    if chunks.is_empty() || chunks.len() > remaining.len() {
                        return Err(ExecError::internal(format!(
                            "Worker {addr}: invalid committed chunks batch size"
                        ))
                        .into());
                    }
                    let count = chunks.len();
                    let payload_bytes: u64 = chunks.iter().map(|c| c.len() as u64).sum();
                    let wire_bytes = 9 + (count as u64) * 4 + payload_bytes;
                    if let Some(peer) = peer {
                        shuffle::record(
                            peer,
                            &[
                                (M::ReceivedFrames, count as u64),
                                (M::ReceivedBytes, payload_bytes),
                                (M::ReceivedWireBytes, wire_bytes),
                                (M::PullReadNs, elapsed_ns),
                                shuffle::cpu_delta(M::PullReceiveCpuNs, clock),
                            ],
                        );
                    }
                    reads.record_peer_transfer(addr, payload_bytes, wire_bytes, timing);
                    out.extend(chunks);
                    offset += count;
                }
                _ => {
                    return Err(ExecError::internal(format!(
                        "Worker {addr}: unexpected committed shuffle response"
                    ))
                    .into());
                }
            }
        }
        Ok(out)
    }
}

enum ReadRequest {
    Buffered(u32, ChunkPayload),
    Single(ChunkRun, u64),
    LocalBatch(u32, Vec<(u64, u16, u64)>),
    RemoteBatch(u32, Vec<(u64, u16, u64)>),
    Packed(ChunkRun, Vec<std::ops::Range<u64>>, MemoryReservation),
}

impl ChunkSource {
    fn claim(
        &self,
        cursor: &mut CommittedCursor,
        pool: &Arc<MemoryPool>,
        job: u64,
        local_worker_id: u32,
    ) -> exn::Result<Option<ReadRequest>, ExecError> {
        if let Some((fragment, chunk)) = cursor.pop_encoded() {
            return Ok(Some(ReadRequest::Buffered(fragment, chunk)));
        }
        let Some(&(run, seq)) = cursor.chunks.peek() else {
            return Ok(None);
        };
        let Self::Store { .. } = self else {
            cursor.chunks.next();
            if let Self::Worker {
                retained, addrs, ..
            } = self
            {
                if run.fragment == local_worker_id
                    && retained.limit_bytes() >= PREFETCH_MIN_POOL_BYTES
                    && retained.has_spilled_frame(job, (run.attempt, run.bucket, seq))
                {
                    let mut keys = vec![(run.attempt, run.bucket, seq)];
                    while keys.len() < LOCAL_COALESCE_CHUNKS {
                        let Some(&(next_run, next_seq)) = cursor.chunks.peek() else {
                            break;
                        };
                        if next_run.attempt != run.attempt
                            || next_run.fragment != local_worker_id
                            || !retained.has_spilled_frame(
                                job,
                                (next_run.attempt, next_run.bucket, next_seq),
                            )
                        {
                            break;
                        }
                        keys.push((next_run.attempt, next_run.bucket, next_seq));
                        cursor.chunks.next();
                    }
                    if keys.len() > 1 {
                        return Ok(Some(ReadRequest::LocalBatch(run.fragment, keys)));
                    }
                } else if run.fragment != local_worker_id
                    && pool.limit_bytes() >= PREFETCH_MIN_POOL_BYTES
                    && (run.fragment as usize) < addrs.len()
                {
                    let mut keys = vec![(run.attempt, run.bucket, seq)];
                    while keys.len() < REMOTE_COALESCE_CHUNKS {
                        let Some(&(next_run, next_seq)) = cursor.chunks.peek() else {
                            break;
                        };
                        if next_run.fragment != run.fragment {
                            break;
                        }
                        keys.push((next_run.attempt, next_run.bucket, next_seq));
                        cursor.chunks.next();
                    }
                    if keys.len() > 1 {
                        return Ok(Some(ReadRequest::RemoteBatch(run.fragment, keys)));
                    }
                }
            }
            return Ok(Some(ReadRequest::Single(run, seq)));
        };
        self.claim_packed(cursor, pool)
    }

    fn claim_packed(
        &self,
        cursor: &mut CommittedCursor,
        pool: &Arc<MemoryPool>,
    ) -> exn::Result<Option<ReadRequest>, ExecError> {
        let Self::Store { segments } = self else {
            return Ok(None);
        };
        let Some(&(run, seq)) = cursor.chunks.peek() else {
            return Ok(None);
        };
        let segment = &segments[&(run.attempt, run.fragment)];
        let has_buffered_or_in_flight = cursor.in_flight > 0
            || cursor.prefetch_in_flight > 0
            || !cursor.encoded.is_empty()
            || !cursor.ready.is_empty();
        if !segment.inline() && (cursor.in_flight > 0 || cursor.prefetch_in_flight > 0) {
            return Ok(None);
        }
        let first = segment.extent(run, seq)?;
        let start = first.start;
        let mut end = first.end;
        let mut fetched = end - start;
        let mut ranges = vec![first];
        let mut charge = MemoryReservation::new(Some(pool.clone()), "Shuffle segment read");
        if let Err(error) = charge.try_grow(packed::read_workspace(fetched as usize)) {
            if has_buffered_or_in_flight {
                // Another driver or prefetch worker retries once buffered/in-flight chunks drain.
                return Ok(None);
            }
            return Err(error);
        }
        cursor.chunks.next();
        let budget = crate::distributed::packed::WINDOW.min(pool.available_bytes() / 8) as u64;
        let max_gap = segment.coalesce_gap_bytes();
        let amp_pct = segment.coalesce_max_amplification_pct();
        while let Some(&(next, seq)) = cursor.chunks.peek() {
            if (next.attempt, next.fragment) != (run.attempt, run.fragment)
                || ranges.len() >= 1024
                || !segment.inline()
            {
                break;
            }
            let range = segment.extent(next, seq)?;
            let useful = fetched + (range.end - range.start);
            let max_span = useful.saturating_mul(amp_pct) / 100;
            if range.start < end
                || range.start - end > max_gap
                || range.end - start > budget.min(max_span)
                || charge
                    .try_resize(packed::read_workspace((range.end - start) as usize))
                    .is_err()
            {
                break;
            }
            fetched = useful;
            end = range.end;
            ranges.push(range);
            cursor.chunks.next();
        }
        Ok(Some(ReadRequest::Packed(run, ranges, charge)))
    }
}

struct CommittedInner {
    peers: HashMap<u32, shuffle::PeerCounters>,
    route: (u64, u32),
    pool: Arc<MemoryPool>,
    job: u64,
    source: ChunkSource,
    cancelled: Arc<AtomicBool>,
    cursor: Arc<Mutex<CommittedCursor>>,
    cv: Arc<parking_lot::Condvar>,
    enable_prefetch: bool,
    prefetch_stopped: AtomicBool,
}

struct PendingStoreRange {
    run: ChunkRun,
    ranges: Vec<std::ops::Range<u64>>,
    charge: MemoryReservation,
    count: usize,
    bytes: usize,
}

struct AsyncStorePrefetch {
    prefetcher: Box<dyn goose_vector::ShuffleRangePrefetcher>,
    pending: Mutex<(u64, HashMap<u64, PendingStoreRange>)>,
}

#[derive(Default)]
enum PrefetchRuntime {
    #[default]
    None,
    Threads(Vec<std::thread::JoinHandle<()>>),
    AsyncStore(Arc<AsyncStorePrefetch>),
}

struct CommittedStream {
    inner: Arc<CommittedInner>,
    prefetch_handles: Mutex<PrefetchRuntime>,
}

impl Drop for CommittedStream {
    fn drop(&mut self) {
        self.inner.prefetch_stopped.store(true, Ordering::Release);
        let runtime = std::mem::take(&mut *self.prefetch_handles.lock());
        let async_pending = match &runtime {
            PrefetchRuntime::AsyncStore(s) => std::mem::take(&mut s.pending.lock().1),
            _ => HashMap::new(),
        };
        let (encoded, ready) = {
            let mut cur = self.inner.cursor.lock();
            if matches!(runtime, PrefetchRuntime::AsyncStore(_)) {
                cur.prefetch_in_flight = 0;
                cur.prefetch_in_flight_bytes = 0;
            }
            (cur.take_encoded(), std::mem::take(&mut cur.ready))
        };
        // Release buffered ReplayLease / ShuffleReady reservations before tearing down prefetch
        // workers so an early-stopped stream (e.g. LIMIT) immediately returns pool memory.
        drop((encoded, ready, async_pending));
        self.inner.cv.notify_all();
        match runtime {
            PrefetchRuntime::None => {}
            PrefetchRuntime::AsyncStore(s) => drop(s),
            PrefetchRuntime::Threads(handles) => {
                for handle in handles {
                    let _ = handle.join();
                }
            }
        }
    }
}

struct DecodeGuard<'a>(&'a CommittedInner);

impl Drop for DecodeGuard<'_> {
    fn drop(&mut self) {
        let mut cur = self.0.cursor.lock();
        cur.in_flight = cur.in_flight.saturating_sub(1);
        self.0.cv.notify_all();
    }
}

struct PrefetchGuard<'a> {
    inner: &'a CommittedInner,
    count: usize,
    bytes: usize,
}

impl Drop for PrefetchGuard<'_> {
    fn drop(&mut self) {
        let mut cur = self.inner.cursor.lock();
        cur.prefetch_in_flight = cur.prefetch_in_flight.saturating_sub(self.count);
        cur.prefetch_in_flight_bytes = cur.prefetch_in_flight_bytes.saturating_sub(self.bytes);
        self.inner.cv.notify_all();
    }
}

fn run_prefetch_worker(inner: Arc<CommittedInner>) {
    let is_store = matches!(&inner.source, ChunkSource::Store { .. });
    let store_max_bytes = if inner.pool.is_bounded() {
        STORE_PREFETCH_MAX_BYTES.min(inner.pool.limit_bytes() / 8)
    } else {
        STORE_PREFETCH_MAX_BYTES
    };
    loop {
        let claimed = {
            let mut cur = inner.cursor.lock();
            loop {
                if inner.cancelled.load(Ordering::Acquire)
                    || inner.prefetch_stopped.load(Ordering::Acquire)
                    || cur.prefetch_error.is_some()
                {
                    return;
                }
                let saturated = if is_store {
                    let queued_bytes = cur
                        .encoded_bytes
                        .saturating_add(cur.prefetch_in_flight_bytes);
                    let low_headroom = queued_bytes > 0
                        && inner.pool.is_bounded()
                        && inner.pool.available_bytes() < inner.pool.limit_bytes() / 4;
                    queued_bytes >= store_max_bytes
                        || cur.encoded.len() >= STORE_PREFETCH_MAX_CHUNKS
                        || low_headroom
                } else {
                    // Like store prefetch, stop speculating while decoders and stateful
                    // operators need the remaining pool; on-demand reads still progress.
                    let low_headroom = (!cur.encoded.is_empty() || cur.prefetch_in_flight > 0)
                        && inner.pool.is_bounded()
                        && inner.pool.available_bytes() < inner.pool.limit_bytes() / 4;
                    cur.encoded.len() + cur.prefetch_in_flight >= PREFETCH_MAX_CHUNKS
                        || low_headroom
                };
                if saturated {
                    inner
                        .cv
                        .wait_for(&mut cur, std::time::Duration::from_millis(5));
                    continue;
                }
                if is_store {
                    if cur.chunks.peek().is_none() {
                        return;
                    }
                    match inner.source.claim_packed(&mut cur, &inner.pool) {
                        Ok(Some(ReadRequest::Packed(run, ranges, charge))) => {
                            let count = ranges.len();
                            let bytes = usize::try_from(
                                ranges.last().unwrap().end.saturating_sub(ranges[0].start),
                            )
                            .unwrap_or(usize::MAX);
                            cur.prefetch_in_flight += count;
                            cur.prefetch_in_flight_bytes =
                                cur.prefetch_in_flight_bytes.saturating_add(bytes);
                            break (count, bytes, ReadRequest::Packed(run, ranges, charge));
                        }
                        Ok(None) => {
                            if cur.in_flight > 0
                                || cur.prefetch_in_flight > 0
                                || !cur.encoded.is_empty()
                                || !cur.ready.is_empty()
                            {
                                inner
                                    .cv
                                    .wait_for(&mut cur, std::time::Duration::from_millis(5));
                                continue;
                            }
                            return;
                        }
                        Ok(Some(_)) => unreachable!(),
                        Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                            // Speculative prefetch must never fail a query when downstream
                            // operators temporarily hold the memory pool; exit quietly and let
                            // the consumer drive on-demand reads once memory frees up.
                            return;
                        }
                        Err(err) => {
                            cur.prefetch_error.get_or_insert_with(|| (*err).clone());
                            inner.cv.notify_all();
                            return;
                        }
                    }
                }
                let Some(&(run, seq)) = cur.chunks.peek() else {
                    return;
                };
                cur.chunks.next();
                if let ChunkSource::Worker {
                    retained, addrs, ..
                } = &inner.source
                {
                    if run.fragment == inner.route.1
                        && retained.has_spilled_frame(inner.job, (run.attempt, run.bucket, seq))
                    {
                        let mut keys = vec![(run.attempt, run.bucket, seq)];
                        while keys.len() < LOCAL_COALESCE_CHUNKS {
                            let Some(&(next_run, next_seq)) = cur.chunks.peek() else {
                                break;
                            };
                            if next_run.attempt != run.attempt
                                || next_run.fragment != inner.route.1
                                || !retained.has_spilled_frame(
                                    inner.job,
                                    (next_run.attempt, next_run.bucket, next_seq),
                                )
                            {
                                break;
                            }
                            keys.push((next_run.attempt, next_run.bucket, next_seq));
                            cur.chunks.next();
                        }
                        let count = keys.len();
                        cur.prefetch_in_flight += count;
                        break (count, 0, ReadRequest::LocalBatch(run.fragment, keys));
                    } else if run.fragment != inner.route.1 && (run.fragment as usize) < addrs.len()
                    {
                        let mut keys = vec![(run.attempt, run.bucket, seq)];
                        while keys.len() < REMOTE_COALESCE_CHUNKS {
                            let Some(&(next_run, next_seq)) = cur.chunks.peek() else {
                                break;
                            };
                            if next_run.fragment != run.fragment {
                                break;
                            }
                            keys.push((next_run.attempt, next_run.bucket, next_seq));
                            cur.chunks.next();
                        }
                        if keys.len() > 1 {
                            let count = keys.len();
                            cur.prefetch_in_flight += count;
                            break (count, 0, ReadRequest::RemoteBatch(run.fragment, keys));
                        }
                    }
                }
                cur.prefetch_in_flight += 1;
                break (1, 0, ReadRequest::Single(run, seq));
            }
        };
        let (count, bytes, request) = claimed;
        let _guard = PrefetchGuard {
            inner: &inner,
            count,
            bytes,
        };
        match request {
            ReadRequest::LocalBatch(fragment, keys) => {
                let ChunkSource::Worker { retained, .. } = &inner.source else {
                    unreachable!()
                };
                match retained
                    .read_batch(inner.job, &keys)
                    .map_err(ExecError::from)
                {
                    Ok(items) => {
                        let mut cur = inner.cursor.lock();
                        if inner.prefetch_stopped.load(Ordering::Acquire) {
                            drop(cur);
                            return;
                        }
                        for (idx, item) in items.into_iter().enumerate() {
                            if let Some(chunk) = item {
                                cur.push_encoded(fragment, chunk);
                            } else {
                                // Missing local chunk falls back to error on consumer.
                                let _ = idx;
                                cur.prefetch_error.get_or_insert_with(|| {
                                    ExecError::new(
                                        goose_ir::ErrorCode::Transport,
                                        "Committed local producer output is unavailable",
                                    )
                                });
                                break;
                            }
                        }
                    }
                    Err(err) => {
                        inner.cursor.lock().prefetch_error.get_or_insert(err);
                        return;
                    }
                }
            }
            ReadRequest::RemoteBatch(fragment, keys) => {
                let peer = inner.peers.get(&fragment);
                match inner.source.read_remote_batch(
                    inner.job,
                    Some((inner.route.0, fragment, inner.route.1)),
                    peer,
                    fragment,
                    &keys,
                ) {
                    Ok(chunks) => {
                        let mut cur = inner.cursor.lock();
                        if inner.prefetch_stopped.load(Ordering::Acquire) {
                            drop(cur);
                            return;
                        }
                        for chunk in chunks {
                            cur.push_encoded(fragment, chunk);
                        }
                    }
                    Err(err) => {
                        inner
                            .cursor
                            .lock()
                            .prefetch_error
                            .get_or_insert_with(|| (*err).clone());
                        return;
                    }
                }
            }
            ReadRequest::Single(run, seq) => {
                if let ChunkSource::Worker { retained, .. } = &inner.source {
                    if let Some(batch) =
                        retained.local_batch(inner.job, (run.attempt, run.bucket, seq))
                    {
                        let mut cur = inner.cursor.lock();
                        if inner.prefetch_stopped.load(Ordering::Acquire) {
                            drop(cur);
                            return;
                        }
                        cur.ready
                            .push_back((batch, MemoryReservation::new(None, "LocalRetained")));
                        continue;
                    }
                }
                let peer = inner.peers.get(&run.fragment);
                match inner.source.read(
                    inner.job,
                    Some((inner.route.0, run.fragment, inner.route.1)),
                    peer,
                    run,
                    seq,
                    &inner.pool,
                ) {
                    Ok(chunk) => {
                        let mut cur = inner.cursor.lock();
                        if inner.prefetch_stopped.load(Ordering::Acquire) {
                            drop(cur);
                            return;
                        }
                        cur.push_encoded(run.fragment, chunk);
                    }
                    Err(err) => {
                        inner
                            .cursor
                            .lock()
                            .prefetch_error
                            .get_or_insert_with(|| (*err).clone());
                        return;
                    }
                }
            }
            ReadRequest::Packed(run, ranges, charge) => {
                let ChunkSource::Store { segments } = &inner.source else {
                    unreachable!()
                };
                let peer = inner.peers.get(&run.fragment);
                let start = peer.map(|_| fastant::Instant::now());
                let res = segments[&(run.attempt, run.fragment)].read_charged(&ranges, charge);
                if let (Some(peer), Some(start)) = (peer, start) {
                    shuffle::record(
                        peer,
                        &[(M::ObjectReadWaitNs, start.elapsed().as_nanos() as u64)],
                    );
                }
                match res {
                    Ok(chunks) => {
                        let mut cur = inner.cursor.lock();
                        if inner.prefetch_stopped.load(Ordering::Acquire) {
                            drop(cur);
                            return;
                        }
                        for chunk in chunks {
                            cur.push_encoded(run.fragment, chunk);
                        }
                    }
                    Err(err) => {
                        inner
                            .cursor
                            .lock()
                            .prefetch_error
                            .get_or_insert_with(|| (*err).clone());
                        return;
                    }
                }
            }
            ReadRequest::Buffered(..) => unreachable!(),
        }
    }
}

impl CommittedStream {
    fn async_store_prefetch(&self) -> Option<Arc<AsyncStorePrefetch>> {
        match &*self.prefetch_handles.lock() {
            PrefetchRuntime::AsyncStore(s) => Some(Arc::clone(s)),
            _ => None,
        }
    }

    fn drive_async_store_prefetch(
        inner: &CommittedInner,
        cur: &mut CommittedCursor,
        async_store: &AsyncStorePrefetch,
    ) {
        let ChunkSource::Store { segments } = &inner.source else {
            return;
        };
        while let Some(res) = async_store.prefetcher.try_recv() {
            let Some(pending) = async_store.pending.lock().1.remove(&res.tag) else {
                continue;
            };
            cur.prefetch_in_flight = cur.prefetch_in_flight.saturating_sub(pending.count);
            cur.prefetch_in_flight_bytes =
                cur.prefetch_in_flight_bytes.saturating_sub(pending.bytes);
            if let Some(peer) = inner.peers.get(&pending.run.fragment) {
                shuffle::record(peer, &[(M::ObjectReadWaitNs, res.elapsed_ns)]);
            }
            if inner.prefetch_stopped.load(Ordering::Acquire) {
                continue;
            }
            match res.bytes.map_err(ExecError::from_io).and_then(|bytes| {
                segments[&(pending.run.attempt, pending.run.fragment)].finish_prefetched_read(
                    &pending.ranges,
                    bytes,
                    pending.charge,
                )
            }) {
                Ok(chunks) => {
                    for chunk in chunks {
                        cur.push_encoded(pending.run.fragment, chunk);
                    }
                }
                Err(err) => {
                    cur.prefetch_error.get_or_insert_with(|| (*err).clone());
                }
            }
        }
        if cur.prefetch_in_flight > 0 && async_store.prefetcher.is_disconnected() {
            async_store.pending.lock().1.clear();
            cur.prefetch_in_flight = 0;
            cur.prefetch_in_flight_bytes = 0;
            if !inner.prefetch_stopped.load(Ordering::Acquire) {
                cur.prefetch_error.get_or_insert_with(|| {
                    ExecError::internal("Async shuffle range prefetcher terminated unexpectedly")
                });
            }
        }

        if inner.cancelled.load(Ordering::Acquire)
            || inner.prefetch_stopped.load(Ordering::Acquire)
            || cur.prefetch_error.is_some()
        {
            return;
        }

        let store_max_bytes = if inner.pool.is_bounded() {
            STORE_PREFETCH_MAX_BYTES.min(inner.pool.limit_bytes() / 8)
        } else {
            STORE_PREFETCH_MAX_BYTES
        };

        loop {
            if async_store.pending.lock().1.len() >= STORE_PREFETCH_WORKERS {
                break;
            }
            let queued_bytes = cur
                .encoded_bytes
                .saturating_add(cur.prefetch_in_flight_bytes);
            let low_headroom = queued_bytes > 0
                && inner.pool.is_bounded()
                && inner.pool.available_bytes() < inner.pool.limit_bytes() / 4;
            if queued_bytes >= store_max_bytes
                || cur.encoded.len() >= STORE_PREFETCH_MAX_CHUNKS
                || low_headroom
            {
                break;
            }
            let Some(&(peek_run, _)) = cur.chunks.peek() else {
                break;
            };
            let peek_seg = &segments[&(peek_run.attempt, peek_run.fragment)];
            if !peek_seg.inline() {
                break;
            }
            match inner.source.claim_packed(cur, &inner.pool) {
                Ok(Some(ReadRequest::Packed(run, ranges, charge))) => {
                    let seg = &segments[&(run.attempt, run.fragment)];
                    let start = ranges[0].start;
                    let end = ranges.last().unwrap().end;
                    let len = usize::try_from(end.saturating_sub(start)).unwrap_or(usize::MAX);
                    let count = ranges.len();
                    let tag = {
                        let mut guard = async_store.pending.lock();
                        let t = guard.0;
                        guard.0 = guard.0.wrapping_add(1);
                        guard.1.insert(
                            t,
                            PendingStoreRange {
                                run,
                                ranges,
                                charge,
                                count,
                                bytes: len,
                            },
                        );
                        t
                    };
                    if async_store
                        .prefetcher
                        .submit(goose_vector::ShuffleRangeRequest {
                            tag,
                            id: seg.id(),
                            start,
                            len,
                            coalesced_extra: count.saturating_sub(1),
                            observer: seg.request_observer(),
                        })
                    {
                        cur.prefetch_in_flight += count;
                        cur.prefetch_in_flight_bytes =
                            cur.prefetch_in_flight_bytes.saturating_add(len);
                    } else {
                        async_store.pending.lock().1.remove(&tag);
                        if !inner.prefetch_stopped.load(Ordering::Acquire) {
                            cur.prefetch_error.get_or_insert_with(|| {
                                ExecError::internal(
                                    "Async shuffle range prefetcher terminated unexpectedly",
                                )
                            });
                        }
                        break;
                    }
                }
                Ok(None) => break,
                Ok(Some(_)) => unreachable!(),
                Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => break,
                Err(err) => {
                    cur.prefetch_error.get_or_insert_with(|| (*err).clone());
                    break;
                }
            }
        }
    }

    fn maybe_start_prefetch(&self) {
        if !self.inner.enable_prefetch {
            return;
        }
        let is_store = matches!(&self.inner.source, ChunkSource::Store { .. });
        let should_start = {
            let mut cur = self.inner.cursor.lock();
            if (is_store || cur.delivered >= 2)
                && !cur.prefetch_started
                && cur.chunks.peek().is_some()
            {
                cur.prefetch_started = true;
                true
            } else {
                false
            }
        };
        if !should_start {
            return;
        }
        let mut runtime = self.prefetch_handles.lock();
        if !matches!(*runtime, PrefetchRuntime::None)
            || self.inner.prefetch_stopped.load(Ordering::Acquire)
        {
            return;
        }
        if let ChunkSource::Store { segments } = &self.inner.source {
            if let Some(first_seg) = segments.values().next() {
                // Hold Weak refs only to cursor/cv so a late notify callback on goose-io
                // never extends CommittedInner (or its Segment pool reservations) past Drop.
                let weak_cursor = Arc::downgrade(&self.inner.cursor);
                let weak_cv = Arc::downgrade(&self.inner.cv);
                let notify: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                    if let (Some(cursor), Some(cv)) = (weak_cursor.upgrade(), weak_cv.upgrade()) {
                        let _guard = cursor.lock();
                        cv.notify_all();
                    }
                });
                if let Some(prefetcher) = first_seg
                    .store()
                    .open_range_prefetcher(STORE_PREFETCH_WORKERS, notify)
                {
                    *runtime = PrefetchRuntime::AsyncStore(Arc::new(AsyncStorePrefetch {
                        prefetcher,
                        pending: Mutex::new((0, HashMap::new())),
                    }));
                    return;
                }
            }
        }
        let num_workers = if is_store {
            STORE_PREFETCH_WORKERS
        } else {
            PREFETCH_WORKERS
        };
        let host = goose_ir::GlobalContext::current();
        let deadline = goose_vector::QueryDeadline::current();
        let mut handles = Vec::with_capacity(num_workers);
        for _ in 0..num_workers {
            let inner = Arc::clone(&self.inner);
            let host = host.clone();
            if let Ok(handle) = std::thread::Builder::new()
                .name("goose-shuffle-prefetch".into())
                .spawn(move || {
                    let _host = host.enter();
                    let _deadline = deadline.enter();
                    run_prefetch_worker(inner);
                })
            {
                handles.push(handle);
            }
        }
        *runtime = PrefetchRuntime::Threads(handles);
    }
}

impl ExchangeBatchStream for CommittedStream {
    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        let inner = &self.inner;
        loop {
            if inner.cancelled.load(Ordering::Acquire) {
                return Err(exn::Exn::new(ExecError::cancelled("Worker job cancelled")));
            }
            self.maybe_start_prefetch();
            let async_store = self.async_store_prefetch();
            let request = {
                let mut cur = inner.cursor.lock();
                loop {
                    if inner.cancelled.load(Ordering::Acquire) {
                        return Err(exn::Exn::new(ExecError::cancelled("Worker job cancelled")));
                    }
                    if let Some(ref async_store) = async_store {
                        Self::drive_async_store_prefetch(inner, &mut cur, async_store);
                    }
                    if let Some((b, _queued)) = cur.ready.pop_front() {
                        cur.delivered += 1;
                        return Ok(Some(b));
                    }
                    if let Some(err) = cur.prefetch_error.clone() {
                        if cur.encoded.is_empty() {
                            return Err(exn::Exn::new(err));
                        }
                    }
                    // A driver must drain ready frames before starting another decode.
                    // Small query pools share one decode window across consumer drivers.
                    // When async store range fetches are already in flight and `encoded` is
                    // temporarily empty, wait for the in-flight async fetch to notify `cv`
                    // rather than issuing an extra synchronous demand read.
                    let windows =
                        crate::distributed::shuffle::decode_windows(inner.pool.limit_bytes());
                    let wait_for_async_store = async_store.is_some()
                        && cur.encoded.is_empty()
                        && cur.prefetch_in_flight > 0;
                    if cur.in_flight < windows && !wait_for_async_store {
                        match inner
                            .source
                            .claim(&mut cur, &inner.pool, inner.job, inner.route.1)
                        {
                            Ok(Some(uri)) => {
                                cur.in_flight += 1;
                                if matches!(uri, ReadRequest::Buffered(..)) {
                                    inner.cv.notify_all();
                                }
                                break uri;
                            }
                            Ok(None) => {}
                            Err(err) => {
                                cur.prefetch_error.get_or_insert_with(|| (*err).clone());
                                inner.cv.notify_all();
                                return Err(err);
                            }
                        }
                    }
                    if cur.in_flight > 0 || cur.prefetch_in_flight > 0 {
                        let _upstream = goose_ir::task_path::wait(goose_ir::task_path::Wait::Input);
                        inner
                            .cv
                            .wait_for(&mut cur, std::time::Duration::from_millis(5));
                        continue;
                    }
                    if let Some(err) = cur.prefetch_error.clone() {
                        return Err(exn::Exn::new(err));
                    }
                    return Ok(None);
                }
            };
            let decode_guard = DecodeGuard(inner);
            match execute_claimed_request(inner, request) {
                Ok(Some(first)) => {
                    drop(decode_guard);
                    return Ok(Some(first));
                }
                Ok(None) => {}
                Err(err) => {
                    // Latch fatal consumer read/decode failure so sibling drivers sharing this
                    // committed stream cannot observe a silent Ok(None) EOF.
                    let mut cur = inner.cursor.lock();
                    cur.prefetch_error.get_or_insert_with(|| (*err).clone());
                    inner.cv.notify_all();
                    drop(cur);
                    drop(decode_guard);
                    return Err(err);
                }
            }
        }
    }
}

fn execute_claimed_request(
    inner: &CommittedInner,
    request: ReadRequest,
) -> exn::Result<Option<RowVector>, ExecError> {
    let fragment = match &request {
        ReadRequest::Buffered(fragment, _)
        | ReadRequest::LocalBatch(fragment, _)
        | ReadRequest::RemoteBatch(fragment, _) => *fragment,
        ReadRequest::Single(run, _) | ReadRequest::Packed(run, ..) => run.fragment,
    };
    let peer = inner.peers.get(&fragment);
    let chunk = match request {
        ReadRequest::Buffered(_, chunk) => chunk,
        ReadRequest::LocalBatch(fragment, keys) => {
            let ChunkSource::Worker { retained, .. } = &inner.source else {
                unreachable!()
            };
            let mut items = retained
                .read_batch(inner.job, &keys)
                .map_err(ExecError::from)?
                .into_iter();
            let first = items.next().flatten().ok_or_else(|| {
                ExecError::new(
                    goose_ir::ErrorCode::Transport,
                    "Committed local producer output is unavailable",
                )
            })?;
            let mut cur = inner.cursor.lock();
            for item in items {
                let chunk = item.ok_or_else(|| {
                    ExecError::new(
                        goose_ir::ErrorCode::Transport,
                        "Committed local producer output is unavailable",
                    )
                })?;
                cur.push_encoded(fragment, chunk);
            }
            first
        }
        ReadRequest::RemoteBatch(fragment, keys) => {
            let mut items = inner
                .source
                .read_remote_batch(
                    inner.job,
                    Some((inner.route.0, fragment, inner.route.1)),
                    peer,
                    fragment,
                    &keys,
                )?
                .into_iter();
            let first = items.next().ok_or_else(|| {
                ExecError::new(
                    goose_ir::ErrorCode::Transport,
                    "Committed remote producer output is unavailable",
                )
            })?;
            let mut cur = inner.cursor.lock();
            for chunk in items {
                cur.push_encoded(fragment, chunk);
            }
            first
        }
        ReadRequest::Single(run, seq) => {
            if let ChunkSource::Worker { retained, .. } = &inner.source {
                if let Some(batch) = retained.local_batch(inner.job, (run.attempt, run.bucket, seq))
                {
                    inner.cursor.lock().delivered += 1;
                    return Ok(Some(batch));
                }
            }
            inner.source.read(
                inner.job,
                Some((inner.route.0, fragment, inner.route.1)),
                peer,
                run,
                seq,
                &inner.pool,
            )?
        }
        ReadRequest::Packed(run, ranges, charge) => {
            let ChunkSource::Store { segments, .. } = &inner.source else {
                unreachable!()
            };
            let start = peer.map(|_| fastant::Instant::now());
            let chunks = {
                let _upstream = goose_ir::task_path::wait(goose_ir::task_path::Wait::Input);
                segments[&(run.attempt, run.fragment)].read_charged(&ranges, charge)
            };
            if let (Some(peer), Some(start)) = (peer, start) {
                shuffle::record(
                    peer,
                    &[(M::ObjectReadWaitNs, start.elapsed().as_nanos() as u64)],
                );
            }
            let mut chunks = chunks?.into_iter();
            let first = chunks.next().expect("nonempty extent window");
            let mut cur = inner.cursor.lock();
            for chunk in chunks {
                cur.push_encoded(fragment, chunk);
            }
            first
        }
    };
    // No cursor lock is held here, so a refused reservation can spill stateful
    // operators of this job through the stage pool's arbiter instead of failing.
    let check_cancelled = || {
        if inner.cancelled.load(Ordering::Acquire)
            || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
        {
            exn::bail!(ExecError::cancelled(
                "Worker job cancelled while reserving shuffle decode memory"
            ));
        }
        Ok(())
    };
    let arbiter = &inner.pool.spill_arbiter;
    let mut charge = MemoryReservation::new(Some(inner.pool.clone()), "ShuffleDecode");
    let decode_bytes = goose_vector::row_vector_chunk_decode_reservation(&chunk)
        .map_err(ExecError::from_vector)?;
    arbiter.retry(|| charge.try_grow(decode_bytes), check_cancelled)?;
    let clock = peer.and_then(|_| shuffle::cpu_now());
    let mut decoded = decode_row_vector_chunk(&chunk).map_err(ExecError::from_vector)?;
    if let Some(peer) = peer {
        shuffle::record(peer, &[shuffle::cpu_delta(M::DecodeCpuNs, clock)]);
    }
    drop(chunk);
    decoded.retain(|b| b.num_rows > 0);
    let mut iter = decoded.into_iter();
    if let Some(first) = iter.next() {
        if iter.len() > 0 {
            let mut pending = Vec::with_capacity(iter.len());
            for batch in iter {
                let mut retained = MemoryReservation::new(Some(inner.pool.clone()), "ShuffleReady");
                // The transfer grows the pool when the batch outsizes the remaining workspace.
                let bytes = batch.approx_memory_bytes();
                arbiter.retry(|| retained.take_charge(&mut charge, bytes), check_cancelled)?;
                pending.push((batch, retained));
            }
            let mut cur = inner.cursor.lock();
            cur.ready.extend(pending);
            cur.delivered += 1;
        } else {
            inner.cursor.lock().delivered += 1;
        }
        // Release workspace before waking the next decoder on this cursor.
        drop(charge);
        return Ok(Some(first));
    }
    Ok(None)
}

struct TtffExchangeStream {
    inner: Arc<dyn crate::engine::ExchangeBatchStream>,
    stage_ttff_ns: Arc<AtomicU64>,
    first_poll: std::sync::OnceLock<fastant::Instant>,
    recorded: AtomicBool,
}

impl TtffExchangeStream {
    fn wrap(
        inner: Arc<dyn crate::engine::ExchangeBatchStream>,
        stage_ttff_ns: Option<&Arc<AtomicU64>>,
    ) -> Arc<dyn crate::engine::ExchangeBatchStream> {
        let Some(slot) = stage_ttff_ns else {
            return inner;
        };
        Arc::new(Self {
            inner,
            stage_ttff_ns: Arc::clone(slot),
            first_poll: std::sync::OnceLock::new(),
            recorded: AtomicBool::new(false),
        })
    }

    #[inline]
    fn finish_ttff(&self, start: &fastant::Instant) {
        if self
            .recorded
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
        {
            let elapsed = start.elapsed().as_nanos().min(u128::from(u64::MAX - 1)) as u64;
            self.stage_ttff_ns
                .fetch_max(elapsed.saturating_add(1), Ordering::Relaxed);
        }
    }
}

impl crate::engine::ExchangeBatchStream for TtffExchangeStream {
    fn input_signal(&self) -> Option<&Arc<crate::pool::DriverSignal>> {
        self.inner.input_signal()
    }

    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        let start = (!self.recorded.load(Ordering::Acquire))
            .then(|| self.first_poll.get_or_init(fastant::Instant::now));
        let res = self.inner.next_batch();
        if let (Some(start), Ok(_)) = (start, &res) {
            self.finish_ttff(start);
        }
        res
    }

    fn poll_batch(&self) -> exn::Result<std::task::Poll<Option<RowVector>>, ExecError> {
        let start = (!self.recorded.load(Ordering::Acquire))
            .then(|| self.first_poll.get_or_init(fastant::Instant::now));
        let res = self.inner.poll_batch();
        if let (Some(start), Ok(std::task::Poll::Ready(_))) = (start, &res) {
            self.finish_ttff(start);
        }
        res
    }

    fn take_spill_stats(&self) -> (u64, u64) {
        self.inner.take_spill_stats()
    }
}

pub(super) struct StageStreamParams<'a> {
    pub(super) worker_id: u32,
    pub(super) pool: Arc<MemoryPool>,
    pub(super) reads: Arc<RemoteReads>,
    pub(super) storage: Option<&'a Arc<dyn WorkerStorageProvider>>,
    pub(super) inbox: &'a Arc<WorkerInbox>,
    pub(super) job_id: u64,
    pub(super) retained: Arc<crate::distributed::retained::RetainedFrames>,
    pub(super) auth: Option<crate::distributed::transport::RpcAuthToken>,
    pub(super) needs_exchange: bool,
    pub(super) cancelled: &'a Arc<AtomicBool>,
    pub(super) incoming_shuffle: Option<&'a ObjectStoreShuffleSpec>,
    pub(super) incoming_exchanges: &'a [IncomingExchangeSpec],
    pub(super) stage_ttff_ns: Option<Arc<AtomicU64>>,
}

pub(super) fn build_stage_exchange_stream_override(
    params: StageStreamParams<'_>,
) -> Result<ExchangeStreamOverride, DistributedError> {
    let StageStreamParams {
        worker_id,
        pool,
        reads,
        storage,
        inbox,
        job_id,
        retained,
        auth,
        needs_exchange,
        cancelled,
        incoming_shuffle,
        incoming_exchanges,
        stage_ttff_ns,
    } = params;
    let spec_map: HashMap<u64, IncomingExchangeSpec> = incoming_exchanges
        .iter()
        .cloned()
        .map(|s| (s.exchange_id, s))
        .collect();
    let shuffle_store = incoming_shuffle
        .filter(|_| needs_exchange)
        .map(|spec| open_worker_shuffle_store(storage, spec, cancelled.clone()))
        .transpose()?;
    // All exchanges and consumers of this stage share one cap for resident indexes.
    let directories = pool.child(packed::directory_budget(pool.limit_bytes()));
    let inbox = Arc::clone(inbox);
    let cancelled_arc = Arc::clone(cancelled);
    let spec_map_arc = Arc::new(spec_map);
    Ok(Arc::new(move |node| {
        let PhysicalPlan::ExchangeSource { exchange_id, .. } = node else {
            return Ok(None);
        };
        let shared = *exchange_id & SHARED_EXCHANGE != 0;
        let bucket_filter = spec_map_arc
            .get(exchange_id)
            .map(|s| s.assigned_buckets.clone());
        if let Some(spec) = spec_map_arc
            .get(exchange_id)
            .filter(|s| !s.producer_addrs.is_empty())
        {
            let source = match &shuffle_store {
                Some(store) => {
                    let mut seen = HashSet::new();
                    let unique_runs: Vec<ChunkRun> = spec
                        .committed
                        .iter()
                        .copied()
                        .filter(|run| seen.insert((run.attempt, run.fragment)))
                        .collect();
                    // Each segment keeps only the index entries of the buckets read here.
                    let mut read_buckets: HashMap<(u64, u32), Vec<u16>> = HashMap::new();
                    for run in &spec.committed {
                        read_buckets
                            .entry((run.attempt, run.fragment))
                            .or_default()
                            .push(run.bucket);
                    }
                    for buckets in read_buckets.values_mut() {
                        buckets.sort_unstable();
                        buckets.dedup();
                    }
                    let mut segments = HashMap::with_capacity(unique_runs.len());
                    if !unique_runs.is_empty() {
                        if cancelled_arc.load(Ordering::Acquire) {
                            return Err(exn::Exn::new(ExecError::cancelled(
                                "Worker job cancelled",
                            )));
                        }
                        let prefix_bytes =
                            crate::distributed::packed::index_prefix_budget(&directories);
                        let mut observed_stores = Vec::with_capacity(unique_runs.len());
                        let mut prefix_reqs = Vec::with_capacity(unique_runs.len());
                        for &run in &unique_runs {
                            let peer = inbox.shuffle_profile(job_id).map(|p| {
                                p.peer(crate::metrics::shuffle::ShuffleEdge {
                                    exchange: *exchange_id,
                                    sender: Some(run.fragment),
                                    receiver: Some(worker_id),
                                })
                            });
                            let observed = crate::metrics::shuffle::observe_store(store, peer);
                            prefix_reqs.push((
                                crate::distributed::packed::segment_id(job_id, run),
                                prefix_bytes,
                                observed.request_observer(),
                            ));
                            observed_stores.push(observed);
                        }
                        let prefixes = store
                            .segment_index_prefixes(
                                &prefix_reqs,
                                unique_runs.len().clamp(1, SEGMENT_OPEN_CONCURRENCY),
                            )
                            .map_err(ExecError::from_io)?;
                        for ((run, observed), prefetched) in
                            unique_runs.into_iter().zip(observed_stores).zip(prefixes)
                        {
                            if cancelled_arc.load(Ordering::Acquire) {
                                return Err(exn::Exn::new(ExecError::cancelled(
                                    "Worker job cancelled",
                                )));
                            }
                            segments.insert(
                                (run.attempt, run.fragment),
                                crate::distributed::packed::Segment::open_with_prefix_for_buckets(
                                    &observed,
                                    job_id,
                                    run,
                                    &directories,
                                    prefetched,
                                    read_buckets
                                        .get(&(run.attempt, run.fragment))
                                        .map(Vec::as_slice),
                                )?,
                            );
                        }
                    }
                    ChunkSource::Store { segments }
                }
                None => ChunkSource::Worker {
                    reads: reads.clone(),
                    addrs: spec.producer_addrs.clone(),
                    retained: retained.clone(),
                    auth: auth.clone(),
                },
            };
            let mut peers = HashMap::new();
            if let Some(recorder) = inbox.shuffle_profile(job_id) {
                for run in &spec.committed {
                    peers.entry(run.fragment).or_insert_with(|| {
                        recorder.peer(shuffle::ShuffleEdge {
                            exchange: *exchange_id,
                            sender: Some(run.fragment),
                            receiver: Some(worker_id),
                        })
                    });
                }
            }
            let total_chunks: u64 = spec.committed.iter().map(|r| r.count).sum();
            // Single-producer streams may carry `OrderedProducer` (e.g. ASOF join tie-breaks)
            // that require strict `seq = 0, 1, 2, ...` delivery, so only prefetch multi-producer
            // unordered exchanges.
            let enable_prefetch = spec.producer_addrs.len() > 1
                && match &source {
                    ChunkSource::Worker { retained, .. } => {
                        retained.limit_bytes() >= PREFETCH_MIN_POOL_BYTES
                    }
                    ChunkSource::Store { segments } => segments
                        .values()
                        .any(crate::distributed::packed::Segment::inline),
                }
                && pool.limit_bytes() >= PREFETCH_MIN_POOL_BYTES
                && total_chunks >= PREFETCH_MIN_CHUNKS;
            let chunks = match &source {
                ChunkSource::Store { segments } => {
                    committed_chunks_for_store(spec, worker_id, segments)
                }
                ChunkSource::Worker { .. } => committed_chunks_rotated(spec, worker_id),
            };
            let stream: Arc<dyn crate::engine::ExchangeBatchStream> = Arc::new(CommittedStream {
                inner: Arc::new(CommittedInner {
                    peers,
                    route: (*exchange_id, worker_id),
                    pool: pool.clone(),
                    job: job_id,
                    source,
                    cancelled: cancelled_arc.clone(),
                    cursor: Arc::new(Mutex::new(CommittedCursor::new(chunks))),
                    cv: Default::default(),
                    enable_prefetch,
                    prefetch_stopped: AtomicBool::new(false),
                }),
                prefetch_handles: Mutex::default(),
            });
            return Ok(Some(TtffExchangeStream::wrap(
                stream,
                stage_ttff_ns.as_ref(),
            )));
        }
        inbox.profile_consumer(job_id, *exchange_id, worker_id);
        let stream = inbox
            .open_stream(job_id, *exchange_id, bucket_filter, shared, pool.clone())
            .map_err(|e| ExecError::new(e.code, e.message))?;
        Ok(Some(TtffExchangeStream::wrap(
            stream,
            stage_ttff_ns.as_ref(),
        )))
    }))
}

pub(super) fn virtual_bucket_assignment_for_stage(
    incoming_exchanges: &[IncomingExchangeSpec],
) -> Option<(usize, Arc<Vec<u16>>)> {
    incoming_exchanges
        .iter()
        .find(|spec| !spec.is_broadcast && spec.total_buckets > 0)
        .map(|spec| {
            (
                usize::from(spec.total_buckets),
                Arc::new(spec.assigned_buckets.clone()),
            )
        })
}

#[derive(Debug, Clone)]
pub(super) struct CompletedExchange {
    pub(super) retain_next: bool,
    pub(super) replayable: bool,
    pub(super) committed: Vec<crate::distributed::protocol::ChunkRun>,
    pub(super) is_single: bool,
    pub(super) is_broadcast: bool,
    pub(super) is_hash: bool,
    pub(super) num_buckets: u16,
    pub(super) total_rows: u64,
    pub(super) total_bytes: u64,
    pub(super) per_bucket_rows: Vec<u64>,
    pub(super) per_bucket_bytes: Vec<u64>,
    pub(super) bucket_owners: Vec<u16>,
    pub(super) broadcast_buckets: Vec<u16>,
}

impl CompletedExchange {
    /// Actual destination volume determines whether later producers can also
    /// dispense with replay. The already completed inbox remains consumable.
    pub(super) fn check_direct_volume(
        &mut self,
        estimate: (u64, u64),
        workers: usize,
        budget: u64,
    ) {
        let (rows, bytes) = estimate;
        let count = workers.max(1);
        let mut loads = vec![(0u64, 0u64); count];
        for ((&r, &b), &owner) in self
            .per_bucket_rows
            .iter()
            .zip(&self.per_bucket_bytes)
            .zip(&self.bucket_owners)
        {
            let load = &mut loads[usize::from(owner)];
            load.0 = load.0.saturating_add(r);
            load.1 = load.1.saturating_add(b);
        }
        let rows = rows.max(1).saturating_mul(4);
        let bytes = bytes.max(1).saturating_mul(4);
        self.replayable = false;
        self.retain_next = self.total_bytes > budget
            || self.total_rows >= rows
            || self.total_bytes >= bytes
            || loads.iter().any(|&(r, b)| {
                r >= rows.div_ceil(count as u64).max(65_536)
                    || b >= bytes.div_ceil(count as u64).max(16 << 20)
            });
    }

    pub(super) fn from_stage_result(
        part: &Partitioning,
        out: &OutgoingExchange,
        stats: &[BucketStat],
    ) -> Self {
        let num_buckets = out.num_buckets.max(1);
        let mut per_bucket_rows = vec![0u64; usize::from(num_buckets)];
        let mut per_bucket_bytes = vec![0u64; usize::from(num_buckets)];
        let mut total_rows = 0u64;
        let mut total_bytes = 0u64;
        for st in stats {
            let idx = usize::from(st.bucket_id);
            if idx < per_bucket_rows.len() {
                per_bucket_rows[idx] = per_bucket_rows[idx].saturating_add(st.rows);
                per_bucket_bytes[idx] = per_bucket_bytes[idx].saturating_add(st.bytes);
            }
            total_rows = total_rows.saturating_add(st.rows);
            total_bytes = total_bytes.saturating_add(st.bytes);
        }
        let mut committed: Vec<_> = stats.iter().filter_map(|s| s.output).collect();
        committed.sort_by_key(|run| (run.bucket, run.fragment));
        let is_single = matches!(part, Partitioning::Single);
        let is_broadcast = matches!(part, Partitioning::Broadcast);
        let is_hash = matches!(part, Partitioning::Hash(_, _));
        let broadcast_buckets = if is_broadcast { vec![0] } else { Vec::new() };
        Self {
            retain_next: false,
            replayable: !out.stream_overlap && stats.iter().all(|st| st.output.is_some()),
            committed,
            is_single,
            is_broadcast,
            is_hash,
            num_buckets,
            total_rows,
            total_bytes,
            per_bucket_rows,
            per_bucket_bytes,
            bucket_owners: out.bucket_owners.clone(),
            broadcast_buckets,
        }
    }
}

pub(super) struct StageExchanges<'a> {
    pub(super) coordinator_pool: Arc<MemoryPool>,
    pub(super) filter_state: Mutex<MemoryReservation>,
    pub(super) static_progress: Mutex<HashMap<String, [u64; 5]>>,
    pub(super) catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    pub(super) next_exchange: AtomicU64,
    pub(super) next_stage: AtomicU64,
    pub(super) task_origin: fastant::Instant,
    pub(super) task_tails: Option<Mutex<crate::metrics::tails::TaskTails>>,
    pub(super) task_details: bool,
    pub(super) single: Mutex<HashSet<u64>>,
    pub(super) replicated: Mutex<HashSet<u64>>,
    pub(super) single_reader_outputs: Mutex<HashSet<u64>>,
    pub(super) failure: Mutex<Option<DistributedError>>,
    pub(super) cancelled: Arc<AtomicBool>,
    pub(super) parent_cancelled: Option<&'a AtomicBool>,
    pub(super) peak_memory_bytes: AtomicU64,
    pub(super) final_stage_ns: AtomicU64,
    pub(super) result_collect_ns: AtomicU64,
    pub(super) stage_telemetry: Mutex<Vec<StageExecutionSummary>>,
    pub(super) exchange_profiles: Mutex<HashMap<u64, ExecutionProfileNode>>,
    pub(super) completed_exchanges: Mutex<HashMap<u64, CompletedExchange>>,
    pub(super) aqe: Mutex<crate::metrics::AqeCounters>,
}

impl<'a> StageExchanges<'a> {
    #[cfg(test)]
    pub(super) fn new(
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
        limit: Option<usize>,
    ) -> Self {
        Self::with_workers(catalog, limit, 1)
    }

    pub(super) fn with_workers(
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
        limit: Option<usize>,
        workers: usize,
    ) -> Self {
        let coordinator_pool = MemoryPool::new(limit.unwrap_or(usize::MAX));
        // Optional scan filters share a bounded fraction of the coordinator budget.
        // Scale headroom with worker width so transient per-worker RPC responses do
        // not force filter word counts to halve as clusters widen.
        let max_filter_bytes =
            crate::distributed::protocol::KeyRange::MAX_WORDS * std::mem::size_of::<u64>();
        let desired = max_filter_bytes
            .saturating_mul(workers.max(1).saturating_mul(2).saturating_add(4))
            .saturating_mul(2)
            .max(32 << 20);
        let filter_pool = coordinator_pool.child((coordinator_pool.limit_bytes() / 4).min(desired));
        Self {
            filter_state: Mutex::new(MemoryReservation::new(
                Some(filter_pool),
                "Exchange filters",
            )),
            coordinator_pool,
            catalog,
            static_progress: Mutex::default(),
            next_exchange: 1.into(),
            next_stage: 1.into(),
            task_origin: fastant::Instant::now(),
            task_tails: shuffle::enabled().then(Mutex::default),
            task_details: goose_ir::GlobalContext::current()
                .env_var("GOOSE_PROFILE_TASK_DETAILS")
                .as_deref()
                == Some("1"),
            single: Mutex::default(),
            replicated: Mutex::default(),
            single_reader_outputs: Mutex::default(),
            failure: Mutex::default(),
            cancelled: Arc::new(AtomicBool::new(false)),
            parent_cancelled: None,
            peak_memory_bytes: AtomicU64::new(0),
            final_stage_ns: AtomicU64::new(0),
            result_collect_ns: AtomicU64::new(0),
            stage_telemetry: Mutex::default(),
            exchange_profiles: Mutex::default(),
            completed_exchanges: Mutex::default(),
            aqe: Mutex::default(),
        }
    }

    pub(super) fn check_aborted(&self) -> Result<(), DistributedError> {
        if self
            .parent_cancelled
            .is_some_and(|f| f.load(Ordering::Acquire))
        {
            return Err(DistributedError::cancelled("Job cancelled"));
        }
        if let Some(e) = self.failure.lock().as_ref() {
            return Err(e.clone());
        }
        Ok(())
    }

    pub(super) fn record_stage_peak(&self, stage_peak: u64) {
        self.peak_memory_bytes
            .fetch_max(stage_peak, Ordering::Relaxed);
    }

    pub(super) fn record_stage_summary(&self, summary: StageExecutionSummary) {
        self.stage_telemetry.lock().push(summary);
    }

    pub(super) fn record_exchange_profile(&self, exchange_id: u64, profile: ExecutionProfileNode) {
        self.exchange_profiles.lock().insert(exchange_id, profile);
    }

    pub(super) fn retain_after_input(&self, plan: &PhysicalPlan, budget: u64) -> bool {
        let completed = self.completed_exchanges.lock();
        let mut retain = false;
        plan.visit(&mut |node| {
            if let PhysicalPlan::ExchangeSource {
                exchange_id,
                schema,
                estimated_base_rows,
                ..
            } = node
            {
                let width = schema.nominal_row_bytes().max(1) as u64;
                retain |= completed.get(exchange_id).is_some_and(|edge| {
                    edge.retain_next
                        || edge.total_bytes.max(edge.total_rows.saturating_mul(width)) > budget
                        || estimated_base_rows.is_some_and(|rows| {
                            let limit = rows.max(1).saturating_mul(4);
                            edge.total_rows >= limit
                                || edge.total_bytes >= limit.saturating_mul(width)
                        })
                });
            }
        });
        retain
    }

    pub(super) fn record_completed_exchange(&self, exchange_id: u64, info: CompletedExchange) {
        self.completed_exchanges.lock().insert(exchange_id, info);
    }

    pub(super) fn source(&self, id: u64, input: &PhysicalPlan) -> PhysicalPlan {
        PhysicalPlan::ExchangeSource {
            exchange_id: id,
            schema: input.schema(),
            has_filter_or_reduction: crate::engine::plan_has_filter_or_reduction(input),
            estimated_base_rows: crate::engine::plan_base_rows(input, self.catalog),
        }
    }

    pub(super) fn resolve(
        &self,
        plan: &mut PhysicalPlan,
        workers: usize,
        layouts: &super::stage_layout::Layouts,
        run: &(impl Fn(&PhysicalPlan, u64, Partitioning) -> Result<(), DistributedError> + Sync),
    ) -> Result<(), DistributedError> {
        super::stage_dag::StageDag::resolve(plan, workers, self, layouts, run)
    }

    pub(super) fn record_failure(&self, error: DistributedError) -> DistributedError {
        self.record_first_failure(error).0
    }

    /// Records `error` unless an earlier failure is already recorded. Returns the recorded
    /// failure and whether this call recorded it, so exactly one caller cancels the workers.
    pub(super) fn record_first_failure(&self, error: DistributedError) -> (DistributedError, bool) {
        let mut failure = self.failure.lock();
        let first = failure.is_none();
        let recorded = failure.get_or_insert(error).clone();
        drop(failure);
        self.cancelled.store(true, Ordering::Release);
        (recorded, first)
    }
}

pub(super) fn read_exchange<K: std::hash::Hash + Eq>(
    inbox: &mut HashMap<K, Vec<RowVector>>,
    key: K,
    exchange_id: u64,
) -> Vec<RowVector> {
    if exchange_id & SHARED_EXCHANGE != 0 {
        inbox.get(&key).cloned().unwrap_or_default()
    } else {
        inbox.remove(&key).unwrap_or_default()
    }
}

#[cfg(test)]
mod manifest_tests {
    use super::*;
    #[test]
    fn skew_slices_continue_across_selected_attempts_and_reopen_identically() {
        let mut spec = IncomingExchangeSpec {
            exchange_id: 6,
            total_buckets: 3,
            is_broadcast: false,
            assigned_buckets: vec![],
            skew_slices: vec![crate::distributed::protocol::SkewChunkSlice {
                bucket_id: 2,
                chunk_offset: 1,
                chunk_stride: 3,
            }],
            producer_addrs: vec![],
            committed: vec![
                ChunkRun {
                    attempt: 20,
                    fragment: 0,
                    bucket: 2,
                    count: 2,
                },
                ChunkRun {
                    attempt: 27,
                    fragment: 1,
                    bucket: 2,
                    count: 6,
                },
            ],
        };
        for _ in 0..2 {
            assert_eq!(
                committed_chunks(&spec)
                    .map(|(r, n)| (r.attempt, n))
                    .collect::<Vec<_>>(),
                vec![(20, 1), (27, 2), (27, 5)]
            );
        }
        spec.committed.clear();
        assert_eq!(committed_chunks(&spec).count(), 0);
    }

    #[test]
    fn rotated_committed_chunks_preserve_skew_slices_and_spread_producers() {
        let spec = IncomingExchangeSpec {
            exchange_id: 9,
            total_buckets: 4,
            is_broadcast: false,
            assigned_buckets: vec![],
            skew_slices: vec![crate::distributed::protocol::SkewChunkSlice {
                bucket_id: 2,
                chunk_offset: 1,
                chunk_stride: 3,
            }],
            producer_addrs: vec![
                "127.0.0.1:1".into(),
                "127.0.0.1:2".into(),
                "127.0.0.1:3".into(),
                "127.0.0.1:4".into(),
            ],
            committed: (0..4u32)
                .map(|fragment| ChunkRun {
                    attempt: 10 + u64::from(fragment),
                    fragment,
                    bucket: 2,
                    count: 3,
                })
                .collect(),
        };
        let canonical: std::collections::BTreeSet<_> = committed_chunks_rotated(&spec, 0)
            .map(|(r, seq)| (r.fragment, seq))
            .collect();
        for worker_id in 0..4u32 {
            let items: Vec<_> = committed_chunks_rotated(&spec, worker_id)
                .map(|(r, seq)| (r.fragment, seq))
                .collect();
            assert_eq!(items[0].0, worker_id);
            let set: std::collections::BTreeSet<_> = items.into_iter().collect();
            assert_eq!(set, canonical);
        }
    }
}

#[cfg(test)]
mod replay_tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::Vector;

    use super::*;
    use crate::distributed::retained::RetainedFrames;

    #[test]
    fn committed_object_replay_reads_near_frames_once() {
        use goose_vector::ShuffleStore;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = Arc::new(goose_io::IoGlobalContext::default());
        host.set_extension(io.clone());
        let _host = host.enter();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::new(32 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let frame = |rows| {
            let batch = RowVector::new(
                schema.clone(),
                vec![Arc::new(Vector::new_constant(ScalarValue::Int64(1), rows))],
            )
            .unwrap();
            goose_vector::encode_row_vector_chunk(&[batch])
        };
        let run = ChunkRun {
            attempt: 10,
            fragment: 0,
            bucket: 0,
            count: 3,
        };
        let mut writer = Publisher::open(&store, 7, 10, 0, 2, &pool).unwrap();
        for seq in 0..3 {
            writer.append(0, seq, frame(1 + seq as usize)).unwrap();
        }
        writer.finish().unwrap().publish(vec![42]).unwrap();
        let segment = Segment::open(&store, 7, run, &pool).unwrap();
        let chunks = (0u64..3).map(move |seq| (run, seq));
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (0, 0),
                pool: pool.clone(),
                job: 7,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Store {
                    segments: HashMap::from([((10, 0), segment)]),
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };
        // An earlier read retains the remaining window. Failing to acquire the
        // next frame's charge must leave that frame available for the retry.
        let mut occupied = MemoryReservation::new(Some(pool.clone()), "Earlier read");
        occupied.try_grow(pool.available_bytes()).unwrap();
        {
            let mut cursor = stream.inner.cursor.lock();
            cursor.in_flight = 1;
            assert!(stream
                .inner
                .source
                .claim(&mut cursor, &pool, 7, 0)
                .unwrap()
                .is_none());
            assert_eq!(cursor.chunks.peek().unwrap().1, 0);
            cursor.in_flight = 0;
        }
        drop(occupied);
        let before = io.shuffle_metrics.snapshot();
        for count in 1..=3 {
            assert_eq!(stream.next_batch().unwrap().unwrap().num_rows, count);
        }
        assert!(stream.next_batch().unwrap().is_none());
        let after = io.shuffle_metrics.snapshot();
        assert_eq!(after.coalesced_ranges - before.coalesced_ranges, 2);
        assert_eq!(after.get_requests - before.get_requests, 1);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(7).unwrap();
        let _ = std::fs::remove_dir(dir);
    }

    #[test]
    fn committed_object_store_offset_ordering_and_prefetch_coalesces_contiguous_buckets() {
        use goose_vector::ShuffleStore;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = Arc::new(goose_io::IoGlobalContext::default());
        host.set_extension(io.clone());
        let _host = host.enter();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::new(128 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let frame = |val, rows| {
            let batch = RowVector::new(
                schema.clone(),
                vec![Arc::new(Vector::new_constant(
                    ScalarValue::Int64(val),
                    rows,
                ))],
            )
            .unwrap();
            goose_vector::encode_row_vector_chunk(&[batch])
        };

        // Two producers each flush 4 buckets in order (0, 1, 2, 3) across 4 flushes.
        // Worker 0 owns contiguous buckets 0 and 1, separated from the next flush by
        // large (>64 KiB) payloads in buckets 2 and 3.
        let mut committed = Vec::new();
        let mut segments = HashMap::new();
        for frag in 0u32..2 {
            let attempt = 20 + u64::from(frag);
            let mut writer = Publisher::open(&store, 8, attempt, frag as usize, 4, &pool).unwrap();
            for seq in 0u64..4 {
                writer
                    .append(0, seq, frame((frag * 100 + seq as u32) as i64, 2))
                    .unwrap();
                writer
                    .append(1, seq, frame((frag * 100 + 50 + seq as u32) as i64, 3))
                    .unwrap();
                writer.append(2, seq, vec![0u8; 40 << 10]).unwrap();
                writer.append(3, seq, vec![0u8; 40 << 10]).unwrap();
            }
            writer.finish().unwrap().publish(vec![1]).unwrap();
            for b in 0u16..2 {
                committed.push(ChunkRun {
                    attempt,
                    fragment: frag,
                    bucket: b,
                    count: 4,
                });
            }
            let seg = Segment::open(&store, 8, committed[committed.len() - 1], &pool).unwrap();
            segments.insert((attempt, frag), seg);
        }

        let spec = IncomingExchangeSpec {
            exchange_id: 1,
            is_broadcast: false,
            total_buckets: 4,
            assigned_buckets: vec![0, 1],
            skew_slices: vec![],
            committed,
            producer_addrs: vec!["w0".into(), "w1".into()],
        };
        let chunks = committed_chunks_for_store(&spec, 0, &segments);
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (1, 0),
                pool: pool.clone(),
                job: 8,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: true,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Store { segments },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: chunks.peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };

        let before = io.shuffle_metrics.snapshot();
        let mut total_rows = 0usize;
        let mut batch_count = 0usize;
        while let Some(batch) = stream.next_batch().unwrap() {
            total_rows += batch.num_rows;
            batch_count += 1;
        }
        let after = io.shuffle_metrics.snapshot();
        assert_eq!(batch_count, 16);
        assert_eq!(total_rows, 2 * 4 * (2 + 3));
        // Each flush's bucket 0 and bucket 1 are contiguous (0-byte gap) -> 8 coalesced ranges!
        assert_eq!(after.coalesced_ranges - before.coalesced_ranges, 8);
        assert_eq!(after.get_requests - before.get_requests, 8);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(8).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn store_prefetch_memory_pressure_does_not_fail_stream() {
        use std::sync::Arc;

        use goose_ir::DataType;
        use goose_ir::Field;
        use goose_ir::ScalarValue;
        use goose_ir::Schema;
        use goose_vector::RowVector;
        use goose_vector::ShuffleStore;
        use goose_vector::Vector;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let write_pool = MemoryPool::unbounded();
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let frame = |val| {
            let batch = RowVector::new(
                schema.clone(),
                vec![Arc::new(Vector::new_constant(ScalarValue::Int64(val), 4))],
            )
            .unwrap();
            goose_vector::encode_row_vector_chunk(&[batch])
        };

        let mut writer = Publisher::open(&store, 9, 30, 0, 1, &write_pool).unwrap();
        for seq in 0u64..4 {
            writer.append(0, seq, frame(seq as i64)).unwrap();
        }
        writer.finish().unwrap().publish(vec![1]).unwrap();

        let run = ChunkRun {
            attempt: 30,
            fragment: 0,
            bucket: 0,
            count: 4,
        };
        let pool = MemoryPool::new(4 << 20);
        let seg = Segment::open(&store, 9, run, &pool).unwrap();
        let mut segments = HashMap::new();
        segments.insert((30, 0), seg);

        // Hold almost the entire pool to simulate a downstream operator retaining memory while
        // the speculative store prefetch worker runs.
        let mut downstream = crate::MemoryReservation::new(Some(pool.clone()), "downstream");
        let hold = pool.available_bytes().saturating_sub(16);
        downstream.try_grow(hold).unwrap();

        let chunks: Box<dyn Iterator<Item = (ChunkRun, u64)> + Send> =
            Box::new((0u64..4).map(move |seq| (run, seq)));
        let inner = Arc::new(CommittedInner {
            peers: HashMap::new(),
            route: (1, 0),
            pool: pool.clone(),
            job: 9,
            cancelled: Default::default(),
            cv: Default::default(),
            enable_prefetch: true,
            prefetch_stopped: AtomicBool::new(false),
            source: ChunkSource::Store { segments },
            cursor: Arc::new(Mutex::new(CommittedCursor {
                chunks: chunks.peekable(),
                encoded: Default::default(),
                encoded_bytes: 0,
                ready: Default::default(),
                in_flight: 0,
                prefetch_in_flight: 0,
                prefetch_in_flight_bytes: 0,
                delivered: 0,
                prefetch_started: true,
                prefetch_error: None,
            })),
        });

        // Running the prefetch worker under full memory pressure must back off quietly without
        // recording a fatal `prefetch_error`.
        run_prefetch_worker(Arc::clone(&inner));
        assert!(inner.cursor.lock().prefetch_error.is_none());

        // Once downstream frees memory, the consumer must drain every chunk cleanly.
        drop(downstream);
        let stream = CommittedStream {
            inner,
            prefetch_handles: Mutex::default(),
        };
        let mut rows = 0usize;
        while let Some(batch) = stream.next_batch().unwrap() {
            rows += batch.num_rows;
        }
        assert_eq!(rows, 16);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(9).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn store_prefetch_allows_parallel_coalesced_reads_above_64_chunks() {
        use std::sync::atomic::AtomicUsize;

        use goose_vector::ShuffleSegmentId;
        use goose_vector::ShuffleSegmentWriter;
        use goose_vector::ShuffleStore;
        use parking_lot::Condvar;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        struct BarrierReadStore {
            inner: Arc<dyn ShuffleStore>,
            in_flight: AtomicUsize,
            max_in_flight: AtomicUsize,
            barrier: (Mutex<usize>, Condvar),
        }

        impl ShuffleStore for BarrierReadStore {
            fn segment_block_bytes(&self) -> usize {
                self.inner.segment_block_bytes()
            }
            fn segment_writer(
                &self,
                id: ShuffleSegmentId,
            ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, goose_io::IoError> {
                self.inner.segment_writer(id)
            }
            fn publish(
                &self,
                id: ShuffleSegmentId,
                index: Vec<u8>,
                completion: Vec<u8>,
            ) -> exn::Result<(), goose_io::IoError> {
                self.inner.publish(id, index, completion)
            }
            fn completion(
                &self,
                id: ShuffleSegmentId,
                max_bytes: usize,
            ) -> exn::Result<Vec<u8>, goose_io::IoError> {
                self.inner.completion(id, max_bytes)
            }
            fn segment_index_len(
                &self,
                id: ShuffleSegmentId,
            ) -> exn::Result<u64, goose_io::IoError> {
                self.inner.segment_index_len(id)
            }
            fn segment_range(
                &self,
                id: ShuffleSegmentId,
                index: bool,
                start: u64,
                len: usize,
            ) -> exn::Result<Vec<u8>, goose_io::IoError> {
                if !index {
                    let cur = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
                    self.max_in_flight.fetch_max(cur, Ordering::AcqRel);
                    let (lock, cv) = &self.barrier;
                    let mut seen = lock.lock();
                    *seen = (*seen).max(cur);
                    if *seen >= 2 {
                        cv.notify_all();
                    } else {
                        let deadline = fastant::Instant::now() + std::time::Duration::from_secs(15);
                        while *seen < 2 {
                            let rem = deadline.saturating_duration_since(fastant::Instant::now());
                            if rem.is_zero() {
                                break;
                            }
                            cv.wait_for(&mut seen, rem);
                        }
                    }
                    drop(seen);
                    let res = self.inner.segment_range(id, index, start, len);
                    self.in_flight.fetch_sub(1, Ordering::AcqRel);
                    return res;
                }
                self.inner.segment_range(id, index, start, len)
            }
            fn cleanup_job(&self, job: u64) -> exn::Result<(), goose_io::IoError> {
                self.inner.cleanup_job(job)
            }
        }

        let dir = std::env::temp_dir().join(format!(
            "goose-store-prefetch-par-{}",
            goose_io::new_run_id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let inner_store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let barrier_store = Arc::new(BarrierReadStore {
            inner: inner_store,
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            barrier: (Mutex::new(0), Condvar::new()),
        });
        let store: Arc<dyn ShuffleStore> = barrier_store.clone();

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(1), 2))],
        )
        .unwrap();
        let encoded = goose_vector::encode_row_vector_chunk(&[batch]);

        let write_pool = MemoryPool::unbounded();
        let mut segments = HashMap::new();
        let mut all_chunks = Vec::new();
        // Two producer segments each holding 100 (> 64) small contiguous chunks so each coalesces
        // into a single Range GET; byte-bounded prefetch must let both run concurrently.
        for fragment in 0..2u32 {
            let mut pub_w =
                Publisher::open(&store, 11, 40, fragment as usize, 1, &write_pool).unwrap();
            for seq in 0..100u64 {
                pub_w.append(0, seq, encoded.clone()).unwrap();
            }
            pub_w.finish().unwrap().publish(vec![1]).unwrap();
            let run = ChunkRun {
                attempt: 40,
                fragment,
                bucket: 0,
                count: 100,
            };
            segments.insert(
                (40, fragment),
                Segment::open(&store, 11, run, &write_pool).unwrap(),
            );
            for seq in 0..100u64 {
                all_chunks.push((run, seq));
            }
        }

        let pool = MemoryPool::new(64 << 20);
        let chunks: Box<dyn Iterator<Item = (ChunkRun, u64)> + Send> =
            Box::new(all_chunks.into_iter());
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (1, 0),
                pool: pool.clone(),
                job: 11,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: true,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Store { segments },
                cursor: Arc::new(Mutex::new(CommittedCursor::new(chunks))),
            }),
            prefetch_handles: Mutex::default(),
        };

        let mut rows = 0usize;
        while let Some(b) = stream.next_batch().unwrap() {
            rows += b.num_rows;
        }
        assert_eq!(rows, 400);
        assert!(
            barrier_store.max_in_flight.load(Ordering::Acquire) >= 2,
            "expected >= 2 concurrent store Range GETs above 64 chunks, observed {}",
            barrier_store.max_in_flight.load(Ordering::Acquire)
        );
        {
            let cur = stream.inner.cursor.lock();
            assert_eq!(cur.encoded_bytes, 0);
            assert_eq!(cur.prefetch_in_flight_bytes, 0);
        }
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(11).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn paused_committed_cursors_leave_transfer_workers_free() {
        use crate::distributed::protocol::WireMessage;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stopped = Arc::new(AtomicBool::default());
        let resume = Arc::new(AtomicBool::default());
        let count = Arc::new(std::sync::atomic::AtomicUsize::default());
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(17), 1))],
        )
        .unwrap();
        let payload = ChunkPayload::from(goose_vector::encode_row_vector_chunk(&[batch]));
        let worker =
            crate::distributed::transport::start_listener(listener, stopped.clone(), false, {
                let count = count.clone();
                let resume = resume.clone();
                move |request| match request {
                    WireMessage::ReadCommittedChunk { seq, .. }
                        if seq == 0 || resume.load(Ordering::Acquire) =>
                    {
                        count.fetch_add(1, Ordering::Relaxed);
                        WireMessage::CommittedChunk {
                            bytes: payload.clone(),
                        }
                    }
                    _ => WireMessage::Error {
                        code: goose_ir::ErrorCode::Internal,
                        message: "frame requested before cursor resumed".into(),
                        report: None,
                    },
                }
            })
            .unwrap();
        let stream = |attempt| CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (0, 0),
                pool: MemoryPool::new(1 << 20),
                job: 1,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Worker {
                    reads: Default::default(),
                    addrs: vec![addr.clone()],
                    retained: Arc::new(RetainedFrames::new(MemoryPool::unbounded())),
                    auth: None,
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new((0u64..2).map(move |seq| {
                        (
                            ChunkRun {
                                attempt,
                                fragment: 0,
                                bucket: 0,
                                count: 2,
                            },
                            seq,
                        )
                    })) as Box<dyn Iterator<Item = _> + Send>)
                        .peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };
        // Park more cursors than the largest transfer pool. Another source must
        // still finish its read; each pending sequence belongs to its next pull.
        let readers = (0..24).map(stream).collect::<Vec<_>>();
        for reader in &readers {
            assert_eq!(reader.next_batch().unwrap().unwrap().num_rows, 1);
        }
        assert_eq!(stream(25).next_batch().unwrap().unwrap().num_rows, 1);
        assert_eq!(count.load(Ordering::Relaxed), 25);
        resume.store(true, Ordering::Release);
        for reader in &readers {
            assert_eq!(reader.next_batch().unwrap().unwrap().num_rows, 1);
            assert!(reader.next_batch().unwrap().is_none());
        }
        assert_eq!(count.load(Ordering::Relaxed), 49);
        stopped.store(true, Ordering::Release);
        worker.thread().unpark();
        worker.join().unwrap();
    }

    #[test]
    fn committed_chunk_admission_covers_decode_and_queued_batches_until_release() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(7), 3))],
        )
        .unwrap();
        let payload = goose_vector::encode_row_vector_chunk(&[batch.clone(), batch.clone(), batch]);
        let retained = Arc::new(RetainedFrames::new(MemoryPool::unbounded()));
        let key = (1, 0, 0);
        let cancelled = Arc::new(AtomicBool::new(false));
        retained
            .write(1, key, Arc::new(payload), None, &cancelled)
            .unwrap();
        let stream = |pool| CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (0, 0),
                pool,
                job: 1,
                cancelled: cancelled.clone(),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Worker {
                    reads: Default::default(),
                    addrs: vec![],
                    retained: retained.clone(),
                    auth: None,
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(std::iter::once((
                        ChunkRun {
                            attempt: 1,
                            fragment: 0,
                            bucket: 0,
                            count: 1,
                        },
                        0u64,
                    ))) as Box<dyn Iterator<Item = _> + Send>)
                        .peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };
        let small = MemoryPool::new(32);
        assert_eq!(
            stream(small.clone()).next_batch().unwrap_err().code,
            goose_ir::ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(small.reserved_bytes(), 0);
        let regular = MemoryPool::new(1 << 20);
        let reader = stream(regular.clone());
        assert_eq!(reader.next_batch().unwrap().unwrap().num_rows, 3);
        let waiting = regular.reserved_bytes();
        assert!(waiting > 0);
        assert_eq!(reader.next_batch().unwrap().unwrap().num_rows, 3);
        assert!(regular.reserved_bytes() > 0 && regular.reserved_bytes() < waiting);
        cancelled.store(true, Ordering::Release);
        assert_eq!(
            reader.next_batch().unwrap_err().code,
            goose_ir::ErrorCode::Cancelled
        );
        drop(reader);
        assert_eq!(regular.reserved_bytes(), 0);
    }

    #[test]
    fn single_producer_committed_stream_disables_prefetch_and_preserves_order() {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(&root));
        let spill: Arc<dyn goose_vector::SpillRuntime> = disk.clone();
        let schema = Arc::new(Schema::new(vec![Field::new("seq", DataType::Int64, false)]));
        let shuffle_pool = MemoryPool::new(128 << 20);
        let retained = Arc::new(RetainedFrames::new_with_force_spill(
            shuffle_pool.clone(),
            true,
        ));
        let cancelled = Arc::new(AtomicBool::new(false));
        let writer = retained.begin_attempt(1, 7, 1, Some(spill), &cancelled);
        for seq in 0..16u64 {
            let batch = RowVector::new(
                schema.clone(),
                vec![Arc::new(Vector::new_constant(
                    ScalarValue::Int64(seq as i64),
                    1,
                ))],
            )
            .unwrap();
            let payload = goose_vector::encode_row_vector_chunk(&[batch]);
            writer.write(0, 0, seq, Arc::new(payload)).unwrap();
        }
        writer.seal().unwrap();

        let spec = IncomingExchangeSpec {
            exchange_id: 1,
            assigned_buckets: vec![0],
            total_buckets: 1,
            is_broadcast: false,
            producer_addrs: vec!["127.0.0.1:1".into()],
            committed: vec![ChunkRun {
                attempt: 7,
                fragment: 0,
                bucket: 0,
                count: 16,
            }],
            skew_slices: vec![],
        };
        let stage_pool = MemoryPool::new(128 << 20);
        let inbox = Arc::new(WorkerInbox::with_pool(shuffle_pool.clone()));
        let override_fn = build_stage_exchange_stream_override(StageStreamParams {
            worker_id: 0,
            pool: stage_pool.clone(),
            reads: Arc::new(RemoteReads::default()),
            storage: None,
            inbox: &inbox,
            job_id: 1,
            retained: retained.clone(),
            auth: None,
            needs_exchange: true,
            cancelled: &cancelled,
            incoming_shuffle: None,
            incoming_exchanges: &[spec],
            stage_ttff_ns: None,
        })
        .unwrap();
        let node = PhysicalPlan::ExchangeSource {
            exchange_id: 1,
            schema: (*schema).clone(),
            has_filter_or_reduction: false,
            estimated_base_rows: None,
        };
        let stream = override_fn(&node).unwrap().expect("committed stream");
        let mut seen = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            seen.push(match batch.get_row(0)[0] {
                ScalarValue::Int64(v) => v,
                ref other => panic!("unexpected value {other:?}"),
            });
        }
        assert_eq!(seen, (0..16i64).collect::<Vec<_>>());
        drop(stream);
        retained.clear(1);
        assert_eq!(stage_pool.reserved_bytes(), 0);
        assert_eq!(shuffle_pool.reserved_bytes(), 0);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn early_drop_with_active_prefetch_releases_reservations_without_deadlock() {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(&root));
        let spill: Arc<dyn goose_vector::SpillRuntime> = disk.clone();
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        // Tight shuffle pool: fits a few prefetched chunks so prefetch threads contend on
        // `reserve_replay` when the consumer drops early (simulating LIMIT).
        let shuffle_pool = MemoryPool::new(256 << 10);
        let retained = Arc::new(RetainedFrames::new_with_force_spill(
            shuffle_pool.clone(),
            true,
        ));
        let cancelled = Arc::new(AtomicBool::new(false));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(42), 2048))],
        )
        .unwrap();
        let payload = Arc::new(goose_vector::encode_row_vector_chunk(&[batch]));
        for seq in 0..32u64 {
            retained
                .write(1, (9, 0, seq), payload.clone(), Some(&spill), &cancelled)
                .unwrap();
        }
        let stage_pool = MemoryPool::new(128 << 20);
        let chunks = (0..32u64).map(|seq| {
            (
                ChunkRun {
                    attempt: 9,
                    fragment: 0,
                    bucket: 0,
                    count: 32,
                },
                seq,
            )
        });
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (1, 0),
                pool: stage_pool.clone(),
                job: 1,
                cancelled: cancelled.clone(),
                cv: Default::default(),
                enable_prefetch: true,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Worker {
                    reads: Default::default(),
                    addrs: vec!["127.0.0.1:1".into(), "127.0.0.1:2".into()],
                    retained: retained.clone(),
                    auth: None,
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };
        // Deliver 3 batches so lazy prefetch starts and fills `encoded` + contends on replay pool.
        for _ in 0..3 {
            assert_eq!(stream.next_batch().unwrap().unwrap().num_rows, 2048);
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        // Early drop (non-cancelled, like LIMIT) must clear reservations and join cleanly.
        drop(stream);
        assert_eq!(stage_pool.reserved_bytes(), 0);
        assert_eq!(shuffle_pool.reserved_bytes(), 0);
        retained.clear(1);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn remote_batch_pull_coalesces_rpcs_handles_prefix_cap_and_preserves_order() {
        use crate::distributed::protocol::WireMessage;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stopped = Arc::new(AtomicBool::default());
        let rpc_count = Arc::new(std::sync::atomic::AtomicUsize::default());
        let schema = Arc::new(Schema::new(vec![Field::new("seq", DataType::Int64, false)]));
        let payloads: Arc<Vec<ChunkPayload>> = Arc::new(
            (0..16i64)
                .map(|seq| {
                    let batch = RowVector::new(
                        schema.clone(),
                        vec![Arc::new(Vector::new_constant(ScalarValue::Int64(seq), 1))],
                    )
                    .unwrap();
                    ChunkPayload::from(goose_vector::encode_row_vector_chunk(&[batch]))
                })
                .collect(),
        );
        let worker =
            crate::distributed::transport::start_listener(listener, stopped.clone(), false, {
                let rpc_count = rpc_count.clone();
                let payloads = payloads.clone();
                move |request| {
                    rpc_count.fetch_add(1, Ordering::Relaxed);
                    match request {
                        WireMessage::ReadCommittedChunk { seq, .. } => {
                            WireMessage::CommittedChunk {
                                bytes: payloads[seq as usize].clone(),
                            }
                        }
                        WireMessage::ReadCommittedChunks { keys, .. } => {
                            // Cap each response at 3 chunks to test partial-prefix continuation.
                            let chunks = keys
                                .iter()
                                .take(3)
                                .map(|&(_, _, seq)| payloads[seq as usize].clone())
                                .collect();
                            WireMessage::CommittedChunks {
                                chunks,
                                send_profile: None,
                            }
                        }
                        _ => WireMessage::error(goose_ir::ErrorCode::Internal, "unexpected"),
                    }
                }
            })
            .unwrap();
        let stage_pool = MemoryPool::new(128 << 20);
        let retained = Arc::new(RetainedFrames::new(MemoryPool::new(128 << 20)));
        let chunks = (0..16u64).map(|seq| {
            (
                ChunkRun {
                    attempt: 3,
                    fragment: 1,
                    bucket: 0,
                    count: 16,
                },
                seq,
            )
        });
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (1, 0),
                pool: stage_pool.clone(),
                job: 1,
                cancelled: Arc::new(AtomicBool::new(false)),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Worker {
                    reads: Default::default(),
                    addrs: vec!["127.0.0.1:1".into(), addr],
                    retained,
                    auth: None,
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };
        let mut seen = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            seen.push(match batch.get_row(0)[0] {
                ScalarValue::Int64(v) => v,
                ref other => panic!("unexpected value {other:?}"),
            });
        }
        assert_eq!(seen, (0..16i64).collect::<Vec<_>>());
        // One 16-chunk batch capped to 3 chunks per reply => 3+3+3+3+3+1 = 6 RPCs vs 16 unbatched.
        assert_eq!(rpc_count.load(Ordering::Relaxed), 6);
        drop(stream);
        assert_eq!(stage_pool.reserved_bytes(), 0);
        stopped.store(true, Ordering::Release);
        worker.thread().unpark();
        worker.join().unwrap();
    }

    #[test]
    fn remote_reads_adaptive_lz4_tracks_directional_outbound_rtt_seed_and_hysteresis() {
        let reads = RemoteReads::default();
        let fast_peer = "10.0.1.10:9001";
        let slow_peer = "10.0.2.20:9001";
        let unseen_peer = "10.0.3.30:9001";
        let reused_rpc = |rpc_ns| RpcTiming {
            rpc_ns,
            reused: true,
            kernel_rtt_ns: None,
        };
        let fresh_rpc = |rpc_ns| RpcTiming {
            rpc_ns,
            reused: false,
            kernel_rtt_ns: None,
        };

        // Cold start defaults to uncompressed so fast links pay no initial penalty.
        assert!(!reads.should_compress_peer(fast_peer));
        assert!(!reads.should_compress_peer(slow_peer));
        assert!(!reads.should_compress_peer(unseen_peer));

        // Portable fallback (no kernel RTT): first RPC on a newly connected socket (`!reused`)
        // is dropped for RTT seeding even if scheduling/handshake makes it > 1.5 ms.
        reads.record_peer_transfer(fast_peer, 1_024, 1_033, fresh_rpc(2_800_000));
        assert!(!reads.should_compress_peer(fast_peer));
        assert!(reads.take_feedback(fast_peer).is_none());

        // Fast peer with transient scheduling jitter on 2 of 3 established keep-alive RPCs stays
        // OFF because the minimum over the 3-RPC window is 0.54 ms <= 1.5 ms.
        reads.record_peer_transfer(fast_peer, 1_024, 1_033, reused_rpc(2_200_000));
        assert!(!reads.should_compress_peer(fast_peer));
        reads.record_peer_transfer(fast_peer, 1_024, 1_033, reused_rpc(2_100_000));
        assert!(!reads.should_compress_peer(fast_peer));
        reads.record_peer_transfer(fast_peer, 1_024, 1_033, reused_rpc(540_000));
        assert!(!reads.should_compress_peer(fast_peer));

        // Slow peer requires at least 3 established keep-alive RPCs before confirming the > 1.5 ms
        // RTT seed; samples 1 and 2 must NOT trigger compression or queue RTT feedback.
        reads.record_peer_transfer(slow_peer, 1_024, 1_033, fresh_rpc(3_500_000));
        reads.record_peer_transfer(slow_peer, 1_024, 1_033, reused_rpc(2_200_000));
        assert!(!reads.should_compress_peer(slow_peer));
        assert!(reads.take_feedback(slow_peer).is_none());
        reads.record_peer_transfer(slow_peer, 1_024, 1_033, reused_rpc(2_150_000));
        assert!(!reads.should_compress_peer(slow_peer));
        assert!(reads.take_feedback(slow_peer).is_none());
        reads.record_peer_transfer(slow_peer, 1_024, 1_033, reused_rpc(2_110_000));
        assert!(reads.should_compress_peer(slow_peer));
        // An RTT seed must NEVER flip `fallback_compress` for unseen peers before bulk samples.
        assert!(!reads.should_compress_peer(unseen_peer));
        let rtt_fb = reads
            .take_feedback(slow_peer)
            .expect("confirmed RTT seed queues feedback");
        assert_eq!(rtt_fb.min_rtt_ns, 2_110_000);
        assert_eq!(rtt_fb.wire_bytes, 0);

        // Reverse-direction inbound bulk pulls NEVER override outbound compression decisions:
        // pulling fast from `slow_peer` (asymmetric egress-capped peer) must not flip our
        // outbound decision for `slow_peer` OFF.
        reads.record_peer_transfer(
            slow_peer,
            1024 * 1024,
            1024 * 1024 + 9,
            reused_rpc(1_500_000),
        );
        assert!(reads.should_compress_peer(slow_peer));
        assert!(reads.peer_wire_bps(slow_peer).is_none());
        // The consumer queues bulk feedback to piggyback on the next pull to `slow_peer`.
        let fb = reads
            .take_feedback(slow_peer)
            .expect("bulk feedback queued for producer");
        assert_eq!(fb.wire_bytes, 1024 * 1024 + 9);
        assert!(reads.take_feedback(slow_peer).is_none());

        // Producer receives directional outbound feedback for `self -> fast_peer` (~1.16 GB/s)
        // and `self -> slow_peer` (~125 MB/s).
        reads.record_outbound_feedback_at(
            fast_peer,
            PeerLinkFeedback {
                min_rtt_ns: 540_000,
                wire_bytes: 512 * 1024,
                xfer_ns: 450_000,
                age_ns: 0,
                consumer_incast_bps: 0,
            },
            10_000_000,
        );
        assert!(!reads.should_compress_peer(fast_peer));

        reads.record_outbound_feedback_at(
            slow_peer,
            PeerLinkFeedback {
                min_rtt_ns: 2_110_000,
                wire_bytes: 1024 * 1024,
                xfer_ns: 8_400_000,
                age_ns: 0,
                consumer_incast_bps: 0,
            },
            30_000_000,
        );
        assert!(reads.should_compress_peer(slow_peer));
        // Mixed topology: fast peer remains uncompressed independently of slow peer.
        assert!(!reads.should_compress_peer(fast_peer));

        // No feedback loop once LZ4 shrinks chunks on the slow peer: 300 KiB in 2.4 ms =>
        // ~128 MB/s => stays ON.
        for i in 0..8i128 {
            reads.record_outbound_feedback_at(
                slow_peer,
                PeerLinkFeedback {
                    min_rtt_ns: 2_110_000,
                    wire_bytes: 300 * 1024,
                    xfer_ns: 2_400_000,
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                50_000_000 + i * 20_000_000,
            );
        }
        assert!(reads.should_compress_peer(slow_peer));

        // Hysteresis band [240 MB/s, 320 MB/s] preserves prior state on slow peer (~280 MB/s).
        for i in 0..16i128 {
            reads.record_outbound_feedback_at(
                slow_peer,
                PeerLinkFeedback {
                    min_rtt_ns: 2_110_000,
                    wire_bytes: 1024 * 1024,
                    xfer_ns: 3_750_000,
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                300_000_000 + i * 20_000_000,
            );
        }
        assert!(reads.should_compress_peer(slow_peer));

        // Recovery: if outbound speed rises to ~600 MB/s, EWMA crosses >= 320 MB/s -> OFF,
        // overriding the earlier > 1.5 ms RTT seed.
        for i in 0..8i128 {
            reads.record_outbound_feedback_at(
                slow_peer,
                PeerLinkFeedback {
                    min_rtt_ns: 2_110_000,
                    wire_bytes: 2 * 1024 * 1024,
                    xfer_ns: 3_500_000,
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                700_000_000 + i * 20_000_000,
            );
        }
        assert!(!reads.should_compress_peer(slow_peer));
        assert!(!reads.should_compress_peer(unseen_peer));

        // Bounded peer maps and exchange target cleanup.
        reads.register_exchange_targets(99, 1, &[fast_peer.into(), slow_peer.into()]);
        assert_eq!(reads.0.lock().exchange_targets.len(), 1);
        reads.clear_job_targets(99);
        assert!(reads.0.lock().exchange_targets.is_empty());

        for i in 0..(MAX_TRACKED_PEERS + 32) {
            reads.record_peer_transfer(
                &format!("10.9.{}.{}:9001", i / 256, i % 256),
                512,
                521,
                reused_rpc(500_000),
            );
        }
        assert!(reads.0.lock().inbound_peers.len() <= MAX_TRACKED_PEERS);
        assert!(reads.0.lock().outbound_peers.len() <= MAX_TRACKED_PEERS);
    }

    #[test]
    fn remote_reads_kernel_rtt_drives_fallback_on_slow_links_and_never_on_lan() {
        let lan_peer_1 = "10.0.1.1:9001";
        let lan_peer_2 = "10.0.1.2:9001";
        let wan_peer_1 = "10.0.2.1:9001";
        let wan_peer_2 = "10.0.2.2:9001";
        let unseen_peer = "10.0.3.1:9001";

        // 1. Pure LAN (kernel RTT < 1.5 ms): even when user-space RPC elapsed time spikes to 4 ms
        //    on cold connections, kernel TCP_INFO RTT (0.54 ms) keeps every seen peer AND unseen
        //    peer fallback permanently OFF.
        let lan = RemoteReads::default();
        for peer in [lan_peer_1, lan_peer_2] {
            lan.record_peer_transfer(
                peer,
                1_024,
                1_033,
                RpcTiming {
                    rpc_ns: 4_000_000,
                    reused: false,
                    kernel_rtt_ns: Some(540_000),
                },
            );
            assert!(!lan.should_compress_peer(peer));
            assert!(!lan.should_compress_peer(unseen_peer));
        }

        // 2. Fresh cross-AZ 1G cluster (kernel RTT > 1.5 ms): the very first kernel TCP_INFO sample
        //    seeds both the contacted peer AND `fallback_compress` for unseen peers so Stage 4
        //    compresses immediately even when Stage 1-3 only pulled from 1-2 producers.
        let wan = RemoteReads::default();
        wan.record_peer_transfer(
            wan_peer_1,
            52 * 1024,
            52 * 1024 + 9,
            RpcTiming {
                rpc_ns: 6_000_000,
                reused: false,
                kernel_rtt_ns: Some(2_110_000),
            },
        );
        assert!(wan.should_compress_peer(wan_peer_1));
        assert!(wan.should_compress_peer(unseen_peer));

        // Confirmed RTT feedback piggybacks to the producer and seeds that peer per-peer without
        // flipping unseen peers on the producer (wire feedback is platform-neutral).
        let producer = RemoteReads::default();
        let fb = wan
            .take_feedback(wan_peer_1)
            .expect("kernel-confirmed RTT feedback queued");
        assert_eq!(fb.min_rtt_ns, 2_110_000);
        producer.record_outbound_feedback_at(wan_peer_1, fb, 1_000_000);
        assert!(producer.should_compress_peer(wan_peer_1));
        assert!(!producer.should_compress_peer(unseen_peer));

        // 3. Mixed topology protection: a 50/50 split of 1 LAN peer (0.54 ms) + 1 WAN peer (2.11
        //    ms) does NOT satisfy strict majority (`1 * 2 > 2` is false), so unseen peers stay
        //    uncompressed while `wan_peer_1` compresses per-peer and `lan_peer_1` stays OFF.
        let mixed = RemoteReads::default();
        mixed.record_peer_transfer(
            lan_peer_1,
            1_024,
            1_033,
            RpcTiming {
                rpc_ns: 600_000,
                reused: false,
                kernel_rtt_ns: Some(540_000),
            },
        );
        mixed.record_peer_transfer(
            wan_peer_1,
            1_024,
            1_033,
            RpcTiming {
                rpc_ns: 2_200_000,
                reused: false,
                kernel_rtt_ns: Some(2_110_000),
            },
        );
        assert!(!mixed.should_compress_peer(lan_peer_1));
        assert!(mixed.should_compress_peer(wan_peer_1));
        assert!(!mixed.should_compress_peer(unseen_peer));

        // Adding a second WAN peer creates a strict majority (2/3) before bulk samples arrive,
        // and a fast bulk outbound sample immediately overrides kernel RTT fallback back to OFF.
        mixed.record_peer_transfer(
            wan_peer_2,
            1_024,
            1_033,
            RpcTiming {
                rpc_ns: 2_200_000,
                reused: false,
                kernel_rtt_ns: Some(2_110_000),
            },
        );
        assert!(mixed.should_compress_peer(unseen_peer));
        mixed.record_outbound_feedback_at(
            lan_peer_1,
            PeerLinkFeedback {
                min_rtt_ns: 540_000,
                wire_bytes: 512 * 1024,
                xfer_ns: 450_000,
                age_ns: 0,
                consumer_incast_bps: 0,
            },
            10_000_000,
        );
        assert!(!mixed.should_compress_peer(unseen_peer));
        assert!(mixed.should_compress_peer(wan_peer_1));
    }

    #[test]
    fn remote_reads_incast_distinguishes_10g_all_to_all_from_1g_and_mixed_slow_peers() {
        // 1. 7-way all-to-all incast on a 10 Gbps (1,164 MB/s) LAN: Each of 7 peers receives 2 MiB
        //    over ~12.6 ms (~166 MB/s < 240 MB/s per peer), reported with staggered arrivals and a
        //    400 ms consumer compute pause (`age_ns`). Aggregate producer egress is ~1,164 MB/s >=
        //    560 MB/s => all 7 peers MUST stay OFF.
        let lan10g = RemoteReads::default();
        let peers: Vec<String> = (1..=7).map(|i| format!("10.0.1.{i}:9001")).collect();
        for (i, p) in peers.iter().enumerate() {
            lan10g.record_outbound_feedback_at(
                p,
                PeerLinkFeedback {
                    min_rtt_ns: 540_000,
                    wire_bytes: 2 * 1024 * 1024,
                    xfer_ns: 12_600_000,
                    age_ns: 400_000_000,
                    consumer_incast_bps: 0,
                },
                500_000_000 + (i as i128) * 500_000,
            );
        }
        for p in &peers {
            assert!(
                !lan10g.should_compress_peer(p),
                "10G LAN 7-way incast must keep {p} uncompressed (ewma={:?})",
                lan10g.peer_wire_bps(p)
            );
        }

        // 2. 7-way all-to-all incast on a 1 Gbps (118 MB/s) host: Each peer receives 2 MiB over 120
        //    ms (~17.5 MB/s), aggregate = 122 MB/s < 560 MB/s. All 7 peers MUST compress.
        let wan1g = RemoteReads::default();
        for (i, p) in peers.iter().enumerate() {
            wan1g.record_outbound_feedback_at(
                p,
                PeerLinkFeedback {
                    min_rtt_ns: 2_110_000,
                    wire_bytes: 2 * 1024 * 1024,
                    xfer_ns: 120_000_000,
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                200_000_000 + (i as i128) * 1_000_000,
            );
        }
        for p in &peers {
            assert!(
                wan1g.should_compress_peer(p),
                "1G 7-way incast must compress {p}"
            );
        }

        // 3. Adversarial sequential 1G pulls: 7 peers pull 2 MiB sequentially (non-overlapping, 17
        //    ms each, 118 MB/s each) within 119 ms. Interval union grows with sequential spans, so
        //    aggregate stays 118 MB/s < 560 MB/s => all 7 peers MUST compress.
        let seq1g = RemoteReads::default();
        for (i, p) in peers.iter().enumerate() {
            seq1g.record_outbound_feedback_at(
                p,
                PeerLinkFeedback {
                    min_rtt_ns: 500_000,
                    wire_bytes: 2 * 1024 * 1024,
                    xfer_ns: 17_700_000,
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                100_000_000 + ((i + 1) as i128) * 17_700_000,
            );
        }
        for p in &peers {
            assert!(
                seq1g.should_compress_peer(p),
                "1G sequential pulls must not fake incast on {p}"
            );
        }

        // 4. Mixed 10G producer serving 3 fast 10G peers (~340 MB/s each) + 1 slow 1G receiver
        //    (~118 MB/s) concurrently: aggregate is ~1,138 MB/s, but the slow peer's share is <
        //    max_peer_bps / 2 (118 * 2 < 340) => fast peers stay OFF, slow peer MUST compress.
        let mixed = RemoteReads::default();
        for i in 1..=3 {
            mixed.record_outbound_feedback_at(
                &format!("10.0.1.{i}:9001"),
                PeerLinkFeedback {
                    min_rtt_ns: 540_000,
                    wire_bytes: 4 * 1024 * 1024,
                    xfer_ns: 12_300_000, // ~341 MB/s
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                100_000_000,
            );
        }
        mixed.record_outbound_feedback_at(
            "10.0.2.5:9001",
            PeerLinkFeedback {
                min_rtt_ns: 1_320_000,
                wire_bytes: 1_400_000,
                xfer_ns: 12_300_000, // ~114 MB/s
                age_ns: 0,
                consumer_incast_bps: 0,
            },
            100_000_000,
        );
        for i in 1..=3 {
            assert!(!mixed.should_compress_peer(&format!("10.0.1.{i}:9001")));
        }
        assert!(mixed.should_compress_peer("10.0.2.5:9001"));

        // 5. 10G producer serving ONLY 4 slow 1G receivers concurrently (118 MB/s each, aggregate =
        //    472 MB/s < 560 MB/s): NIC is not saturated => all 4 slow peers compress.
        let four_slow = RemoteReads::default();
        for i in 5..=8 {
            four_slow.record_outbound_feedback_at(
                &format!("10.0.2.{i}:9001"),
                PeerLinkFeedback {
                    min_rtt_ns: 1_320_000,
                    wire_bytes: 2 * 1024 * 1024,
                    xfer_ns: 17_700_000, // ~118 MB/s
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                100_000_000,
            );
        }
        for i in 5..=8 {
            assert!(four_slow.should_compress_peer(&format!("10.0.2.{i}:9001")));
        }
    }

    #[test]
    fn remote_reads_core_scaled_thresholds_compress_8c_nic_cap_but_skip_high_bw_nic() {
        // 1. 8-core worker in a 16-node all-to-all (15 remote peers) capped at ~780 MB/s (6.25 Gbps
        //    baseline host NIC): each peer observes ~52 MB/s (2 MiB over 40.3 ms). With 2-core
        //    thresholds (incast min 560 MB/s, disable 320 MB/s), 780 MB/s would falsely keep LZ4
        //    OFF; with 8-core scaling (enable 960 MB/s, incast min 2,240 MB/s), all 15 peers turn
        //    LZ4 ON.
        let capped_8c = RemoteReads::for_cores(8);
        let peers: Vec<String> = (1..=15).map(|i| format!("10.77.4.{i}:9001")).collect();
        for (i, p) in peers.iter().enumerate() {
            capped_8c.record_outbound_feedback_at(
                p,
                PeerLinkFeedback {
                    min_rtt_ns: 450_000,
                    wire_bytes: 2 * 1024 * 1024,
                    xfer_ns: 40_300_000,
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                500_000_000 + (i as i128) * 200_000,
            );
        }
        for p in &peers {
            assert!(
                capped_8c.should_compress_peer(p),
                "8-core node throttled at ~780 MB/s aggregate NIC bandwidth must enable LZ4 for {p}"
            );
        }

        // 2. 8-core high-bandwidth node (~4.5 GB/s / 36 Gbps): 2 MiB over 460 us (~4.55 GB/s >=
        //    1,280 MB/s) stays uncompressed.
        let high_bw_8c = RemoteReads::for_cores(8);
        let fast_peer = "10.77.8.2:9001";
        high_bw_8c.record_outbound_feedback_at(
            fast_peer,
            PeerLinkFeedback {
                min_rtt_ns: 350_000,
                wire_bytes: 2 * 1024 * 1024,
                xfer_ns: 460_000,
                age_ns: 0,
                consumer_incast_bps: 0,
            },
            100_000_000,
        );
        assert!(!high_bw_8c.should_compress_peer(fast_peer));
    }

    #[test]
    fn ttff_exchange_stream_tracks_pull_and_push_paths() {
        struct DelayedStream {
            polls: AtomicU64,
        }
        impl crate::engine::ExchangeBatchStream for DelayedStream {
            fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
                std::thread::sleep(std::time::Duration::from_millis(5));
                Ok(None)
            }
            fn poll_batch(&self) -> exn::Result<std::task::Poll<Option<RowVector>>, ExecError> {
                if self.polls.fetch_add(1, Ordering::Relaxed) == 0 {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    Ok(std::task::Poll::Pending)
                } else {
                    Ok(std::task::Poll::Ready(None))
                }
            }
        }

        // Pull path (`next_batch`): records non-zero TTFF once.
        let pull_slot = Arc::new(AtomicU64::new(0));
        let pull = TtffExchangeStream::wrap(
            Arc::new(DelayedStream {
                polls: AtomicU64::new(0),
            }),
            Some(&pull_slot),
        );
        assert!(pull.next_batch().unwrap().is_none());
        let first = pull_slot.load(Ordering::Relaxed);
        assert!(first > 1, "expected pull TTFF > 0, got {first}");

        // Push path (`poll_batch`: Pending -> Ready): records TTFF from first poll to Ready.
        let push_slot = Arc::new(AtomicU64::new(0));
        let push = TtffExchangeStream::wrap(
            Arc::new(DelayedStream {
                polls: AtomicU64::new(0),
            }),
            Some(&push_slot),
        );
        assert!(matches!(
            push.poll_batch().unwrap(),
            std::task::Poll::Pending
        ));
        assert_eq!(push_slot.load(Ordering::Relaxed), 0);
        assert!(matches!(
            push.poll_batch().unwrap(),
            std::task::Poll::Ready(None)
        ));
        assert!(push_slot.load(Ordering::Relaxed) > 1);
    }

    #[test]
    fn committed_stream_latches_consumer_decode_error_for_sibling_drivers() {
        let pool = MemoryPool::new(16 << 20);
        let retained = Arc::new(crate::distributed::retained::RetainedFrames::new(
            pool.clone(),
        ));
        let run = ChunkRun {
            attempt: 1,
            fragment: 0,
            bucket: 0,
            count: 1,
        };
        let chunks = vec![(run, 0u64)].into_iter();
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (0, 0),
                pool: pool.clone(),
                job: 99,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Worker {
                    reads: Arc::new(RemoteReads::default()),
                    addrs: vec!["127.0.0.1:1".to_string()],
                    retained,
                    auth: None,
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: VecDeque::from([(
                        0u32,
                        ChunkPayload::from_owner(vec![0xFF, 0x00, 0xAB, 0xCD]),
                    )]),
                    encoded_bytes: 4,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };

        // First driver decodes the corrupted buffered frame and fails.
        let first_err = stream
            .next_batch()
            .expect_err("corrupted buffered frame must fail first driver");
        // Second driver calling next_batch must observe the latched sticky error, NOT Ok(None) EOF.
        let second_err = stream
            .next_batch()
            .expect_err("sibling driver must observe latched error instead of silent EOF");
        assert_eq!(second_err.code, first_err.code);
        assert_eq!(second_err.message, first_err.message);
    }

    #[test]
    fn async_store_prefetch_submit_failure_surfaces_error_instead_of_silent_eof() {
        use goose_vector::ShuffleRangePrefetcher;
        use goose_vector::ShuffleRangeRequest;
        use goose_vector::ShuffleRangeResult;
        use goose_vector::ShuffleStore;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        struct ClosedPrefetcher;
        impl ShuffleRangePrefetcher for ClosedPrefetcher {
            fn submit(&self, _req: ShuffleRangeRequest) -> bool {
                false
            }
            fn try_recv(&self) -> Option<ShuffleRangeResult> {
                None
            }
            fn is_disconnected(&self) -> bool {
                true
            }
        }

        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = Arc::new(goose_io::IoGlobalContext::default());
        host.set_extension(io);
        let _host = host.enter();

        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::new(32 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema.clone(),
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(7), 8))],
        )
        .unwrap();
        let encoded = goose_vector::encode_row_vector_chunk(&[batch]);

        let mut writer = Publisher::open(&store, 77, 1, 0, 1, &pool).unwrap();
        writer.append(0, 0, encoded).unwrap();
        writer.finish().unwrap().publish(vec![8]).unwrap();

        let run = ChunkRun {
            attempt: 1,
            fragment: 0,
            bucket: 0,
            count: 1,
        };
        let seg = Segment::open(&store, 77, run, &pool).unwrap();
        let chunks = std::iter::once((run, 0u64));
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (0, 0),
                pool,
                job: 77,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: true,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Store {
                    segments: HashMap::from([((1, 0), seg)]),
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: true,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::new(PrefetchRuntime::AsyncStore(Arc::new(
                AsyncStorePrefetch {
                    prefetcher: Box::new(ClosedPrefetcher),
                    pending: Mutex::new((0, HashMap::new())),
                },
            ))),
        };

        let err = stream
            .next_batch()
            .expect_err("closed async range prefetcher must error instead of silent EOF");
        assert!(
            err.message.contains("terminated unexpectedly"),
            "unexpected error: {err}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A stateful operator of the same job holds almost all of the worker budget. Decoding
    /// retained committed frames must spill it through the stage arbiter instead of
    /// failing or latching a `prefetch_error`.
    #[test]
    fn committed_worker_decode_spills_a_job_operator_instead_of_failing() {
        use goose_vector::SpillRuntime;

        use crate::metrics::OperatorMetrics;
        use crate::operators::hash_join::spill::GraceBuildCollector;
        use crate::spill_arbiter::SpillArbiter;
        use crate::spill_arbiter::SpillConsumer;

        const LIMIT: usize = 256 << 10;
        const ROWS: i64 = 1000;
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let ints = |start: i64, rows: i64| {
            let values: Vec<_> = (start..start + rows).map(ScalarValue::Int64).collect();
            RowVector::new(
                schema.clone(),
                vec![Arc::new(
                    Vector::from_scalars(&DataType::Int64, &values).unwrap(),
                )],
            )
            .unwrap()
        };
        let retained = Arc::new(RetainedFrames::new(MemoryPool::unbounded()));
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut decode = 0;
        for seq in 0..4u64 {
            let start = seq as i64 * 2 * ROWS;
            // Two batches per frame, so the second one is handed over as a queued batch.
            let payload = goose_vector::encode_row_vector_chunk(&[
                ints(start, ROWS),
                ints(start + ROWS, ROWS),
            ]);
            decode =
                decode.max(goose_vector::row_vector_chunk_decode_reservation(&payload).unwrap());
            retained
                .write(1, (1, 0, seq), Arc::new(payload), None, &cancelled)
                .unwrap();
        }

        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let scratch = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let root = MemoryPool::new(LIMIT);
        let stage = root.child_with_arbiter(LIMIT, Arc::new(SpillArbiter::new(LIMIT)));
        let execution = MemoryPool::for_execution(Some(&stage.child(LIMIT)), None);
        let collector = Arc::new(GraceBuildCollector::new(
            vec![goose_ir::col("x")],
            scratch.clone(),
            OperatorMetrics::new_arc(),
            Some(execution.clone()),
            1,
            1,
        ));
        let registration = execution.spill_arbiter.register(&collector);
        let mut next = 1 << 40;
        while root.available_bytes() >= decode {
            assert_eq!(scratch.bytes_spilled(), 0, "the victim must stay resident");
            collector.ingest_batch(ints(next, 128)).unwrap();
            next += 128;
        }
        assert!(collector.reclaimable_bytes() > LIMIT / 2);

        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (0, 0),
                pool: stage.clone(),
                job: 1,
                cancelled: cancelled.clone(),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Worker {
                    reads: Default::default(),
                    addrs: vec![],
                    retained: retained.clone(),
                    auth: None,
                },
                cursor: Arc::new(Mutex::new(CommittedCursor::new(Box::new((0u64..4).map(
                    |seq| {
                        (
                            ChunkRun {
                                attempt: 1,
                                fragment: 0,
                                bucket: 0,
                                count: 4,
                            },
                            seq,
                        )
                    },
                ))))),
            }),
            prefetch_handles: Mutex::default(),
        };
        let mut values = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in 0..batch.active_rows() {
                let ScalarValue::Int64(value) = batch.column(0).get_scalar(row) else {
                    panic!("expected an integer")
                };
                values.push(value);
            }
        }
        assert_eq!(values, (0..8 * ROWS).collect::<Vec<_>>());
        assert!(stream.inner.cursor.lock().prefetch_error.is_none());
        assert!(scratch.bytes_spilled() > 0);
        assert_eq!(collector.reclaimable_bytes(), 0);
        drop((stream, registration, collector));
        assert_eq!(root.reserved_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Worker prefetch stops queueing frames while the pool is nearly full, but the
    /// consumer still reads on demand.
    #[test]
    fn worker_prefetch_pauses_under_low_pool_headroom() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let retained = Arc::new(RetainedFrames::new(MemoryPool::unbounded()));
        let cancelled = Arc::new(AtomicBool::new(false));
        for seq in 0..8u64 {
            let batch = RowVector::new(
                schema.clone(),
                vec![Arc::new(Vector::new_constant(
                    ScalarValue::Int64(seq as i64),
                    2,
                ))],
            )
            .unwrap();
            retained
                .write(
                    1,
                    (1, 0, seq),
                    Arc::new(goose_vector::encode_row_vector_chunk(&[batch])),
                    None,
                    &cancelled,
                )
                .unwrap();
        }
        let pool = MemoryPool::new(1 << 20);
        let inner = Arc::new(CommittedInner {
            peers: HashMap::new(),
            route: (0, 0),
            pool: pool.clone(),
            job: 1,
            cancelled: cancelled.clone(),
            cv: Default::default(),
            enable_prefetch: true,
            prefetch_stopped: AtomicBool::new(false),
            source: ChunkSource::Worker {
                reads: Default::default(),
                addrs: vec![],
                retained,
                auth: None,
            },
            cursor: Arc::new(Mutex::new(CommittedCursor::new(Box::new((0u64..8).map(
                |seq| {
                    (
                        ChunkRun {
                            attempt: 1,
                            fragment: 0,
                            bucket: 0,
                            count: 8,
                        },
                        seq,
                    )
                },
            ))))),
        });
        let mut downstream = crate::MemoryReservation::new(Some(pool.clone()), "downstream");
        downstream.try_grow((1 << 20) - (1 << 17)).unwrap();
        // One frame is queued while nothing is buffered; then low headroom pauses the worker.
        let worker = std::thread::spawn({
            let inner = inner.clone();
            move || run_prefetch_worker(inner)
        });
        let deadline = fastant::Instant::now() + std::time::Duration::from_secs(5);
        while inner.cursor.lock().encoded.is_empty() {
            assert!(fastant::Instant::now() < deadline);
            std::thread::yield_now();
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert_eq!(inner.cursor.lock().encoded.len(), 1);
        assert_eq!(
            inner.cursor.lock().chunks.peek().map(|(_, seq)| *seq),
            Some(1)
        );
        drop(downstream);
        let stream = CommittedStream {
            inner: inner.clone(),
            prefetch_handles: Mutex::default(),
        };
        let mut seen = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            let ScalarValue::Int64(value) = batch.column(0).get_scalar(0) else {
                panic!("expected an integer")
            };
            seen.push(value);
        }
        seen.sort_unstable();
        assert_eq!(seen, (0..8).collect::<Vec<_>>());
        inner.prefetch_stopped.store(true, Ordering::Release);
        worker.join().unwrap();
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
