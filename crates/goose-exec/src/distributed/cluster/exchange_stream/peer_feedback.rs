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

//! Per-peer wire bandwidth, incast detection, and adaptive LZ4 compression feedback.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::distributed::protocol::PeerLinkFeedback;
use crate::distributed::transport::RpcTiming;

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
pub(super) const MAX_TRACKED_PEERS: usize = 1024;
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
pub(super) struct InboundPeerState {
    min_rtt_ns: Option<u64>,
    established_rtt_samples: u32,
    rtt_seed_confirmed: bool,
    pending_feedback: Option<PendingFeedback>,
    last_seen: u64,
}

#[derive(Default)]
pub(super) struct OutboundPeerState {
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
pub(in super::super) struct RemoteReads(pub(super) Mutex<ReadState>);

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
    pub(in super::super) fn for_cores(cores: usize) -> Self {
        let scale = cores.clamp(2, 16) as u64;
        let state = ReadState {
            enable_below_bps: (LZ4_ENABLE_BELOW_BPS / 2).saturating_mul(scale),
            disable_above_bps: (LZ4_DISABLE_ABOVE_BPS / 2).saturating_mul(scale),
            ..ReadState::default()
        };
        Self(Mutex::new(state))
    }
}

pub(super) struct ReadState {
    epoch: fastant::Instant,
    payload: u64,
    active_ns: u64,
    readers: usize,
    since: Option<fastant::Instant>,
    pub(super) inbound_peers: HashMap<Arc<str>, InboundPeerState>,
    pub(super) outbound_peers: HashMap<Arc<str>, OutboundPeerState>,
    inbound_bulk: BulkIntervalRing,
    outbound_bulk: BulkIntervalRing,
    pub(super) exchange_targets: HashMap<(u64, u64), Arc<[Arc<str>]>>,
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

pub(super) struct RemoteRead<'a>(&'a RemoteReads);
impl RemoteReads {
    pub(super) fn begin(&self) -> RemoteRead<'_> {
        let mut s = self.0.lock();
        if s.readers == 0 {
            s.since = Some(fastant::Instant::now());
        }
        s.readers += 1;
        RemoteRead(self)
    }

    pub(in super::super) fn snapshot(&self) -> (u64, u64) {
        let s = self.0.lock();
        (
            s.payload,
            s.active_ns + s.since.map_or(0, |t| t.elapsed().as_nanos() as u64),
        )
    }

    /// Registers the downstream `target_addrs` for `(job_id, exchange_id)` so incoming
    /// `ReadCommittedChunk(s)` feedback carrying `route = (exchange_id, sender, receiver)`
    /// resolves to the consumer's advertised address.
    pub(in super::super) fn register_exchange_targets(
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
    pub(in super::super) fn clear_job_targets(&self, job_id: u64) {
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
    pub(in super::super) fn record_peer_transfer(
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
    pub(in super::super) fn take_feedback(&self, addr: &str) -> Option<PeerLinkFeedback> {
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
    pub(in super::super) fn record_outbound_feedback_for_route(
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
    pub(in super::super) fn record_outbound_feedback_at(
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
    pub(in super::super) fn should_compress_peer(&self, addr: &str) -> bool {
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
    pub(in super::super) fn peer_wire_bps(&self, addr: &str) -> Option<u64> {
        self.0
            .lock()
            .outbound_peers
            .get(addr)
            .and_then(|p| p.wire_bps_ewma)
    }

    #[cfg(test)]
    pub(in super::super) fn set_thresholds_for_test(
        &self,
        enable_below_bps: u64,
        disable_above_bps: u64,
    ) {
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
