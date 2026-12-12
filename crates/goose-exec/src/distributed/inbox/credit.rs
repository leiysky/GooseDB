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

//! Exchange-specific grants return after the owning inbox or spill handoff.
use super::*;
use crate::distributed::protocol::ShuffleStreamId;
use crate::metrics::shuffle;

pub(in crate::distributed) struct ReceiveWindow {
    pub(in crate::distributed) profile: Option<shuffle::PeerCounters>,
    pub(in crate::distributed) id: ShuffleStreamId,
    pub(in crate::distributed) window: usize,
    pub(in crate::distributed) cancelled: Arc<AtomicBool>,
    backing: Option<Mutex<Backing>>,
    remaining: std::sync::atomic::AtomicI64,
    consumed: Box<dyn Fn(usize) + Send + Sync>,
}

// Nonspill grants are reserved on the receiver before the sender may put bytes on the socket.
struct Backing {
    pool: Arc<MemoryPool>,
    grant: MemoryReservation,
    hot: usize,
    pending: Option<Demand>,
    streaming: bool,
    wake: Arc<InboxWake>,
}
impl Drop for Backing {
    fn drop(&mut self) {
        if self.streaming && self.grant.bytes() > 0 {
            // A producer can disconnect before sending its funded frame.
            self.grant.clear();
            self.wake.notify_all();
        }
    }
}
struct Demand {
    first: usize,
    queued: usize,
    deadline: fastant::Instant,
    generation: Option<u64>,
}
impl ReceiveWindow {
    pub(super) fn funded_bytes(&self) -> (usize, usize) {
        self.backing.as_ref().map_or((0, 0), |backing| {
            let backing = backing.lock();
            (backing.grant.bytes(), backing.hot)
        })
    }

    pub(in crate::distributed) fn initial(&self) -> usize {
        if self.backing.is_some() {
            0
        } else {
            self.window
        }
    }
    pub(in crate::distributed) fn request(
        &self,
        first: u64,
        queued: u64,
    ) -> Result<(), DistributedError> {
        let Some(b) = &self.backing else {
            return Err(DistributedError::data_corruption(
                "Unexpected shuffle credit request",
            ));
        };
        let mut b = b.lock();
        let first = usize::try_from(first).unwrap_or(usize::MAX);
        let queued = usize::try_from(queued).unwrap_or(usize::MAX);
        if first == 0
            || first > queued
            || queued > super::super::transport::MAX_FRAME_BYTES
            || b.pending.is_some()
            || b.grant.bytes() != 0
        {
            return Err(DistributedError::data_corruption(
                "Invalid shuffle credit request",
            ));
        }
        if first > b.pool.limit_bytes() {
            return Err(DistributedError::memory_limit(
                "Indivisible shuffle frame exceeds worker inbox limit",
            ));
        }
        b.pending = Some(Demand {
            first,
            queued,
            deadline: fastant::Instant::now() + super::super::transport::FRAME_TIMEOUT,
            generation: None,
        });
        Ok(())
    }
    pub(in crate::distributed) fn fund(
        &self,
        inbox: &WorkerInbox,
    ) -> Result<bool, DistributedError> {
        let Some(b) = &self.backing else {
            return Ok(false);
        };
        let mut b = b.lock();
        let Some(&Demand {
            first,
            queued,
            deadline,
            generation,
        }) = b.pending.as_ref()
        else {
            return Ok(false);
        };
        if self.cancelled.load(Ordering::Acquire) {
            return Err(DistributedError::cancelled(
                "Shuffle job cancelled while awaiting credit",
            ));
        }
        // Each grant ends at a known frame boundary. A partly funded frame cannot drain
        // and would strand capacity needed by another producer's indivisible frame.
        let nominal = self
            .window
            .min((b.pool.limit_bytes() / 8).clamp(1, 4 << 20));
        let ceiling = if b.hot == 0 {
            nominal.max(first)
        } else {
            nominal.saturating_sub(b.hot)
        };
        let available = ceiling.min(b.pool.available_bytes());
        let grow = if queued <= available { queued } else { first };
        if grow <= available && b.grant.try_grow(grow).is_ok() {
            b.pending = None;
            drop(b);
            (self.consumed)(grow);
            return Ok(false);
        }
        if b.streaming {
            // Restart the idle interval whenever another stream publishes or
            // releases a frame. A single empty snapshot cannot prove a stall.
            let current = inbox.cv.drivers.generation();
            if generation != Some(current) {
                let demand = b.pending.as_mut().expect("pending demand");
                demand.generation = Some(current);
                demand.deadline = fastant::Instant::now() + super::super::transport::FRAME_TIMEOUT;
                return Ok(true);
            }
        }
        if fastant::Instant::now() >= deadline {
            if b.streaming {
                // A slow consumer may keep a frame alive arbitrarily long. A
                // sealed replay run, however, cannot free space by draining a
                // live inbox. Observe all local streams, including other peers.
                let has_ingress = b.hot != 0;
                b.pending.as_mut().expect("pending demand").deadline =
                    fastant::Instant::now() + super::super::transport::FRAME_TIMEOUT;
                drop(b);
                if has_ingress || inbox.has_live_frames() {
                    return Ok(true);
                }
            }
            return Err(DistributedError::memory_limit(
                "Shuffle frame cannot be funded from available memory; configure a scratch directory",
            ));
        }
        Ok(true)
    }
    pub(in crate::distributed) fn ingress(
        &self,
        inbox: &WorkerInbox,
        size: usize,
    ) -> Result<MemoryReservation, DistributedError> {
        let cost = wire_chunk_cost(size);
        if let Some(b) = &self.backing {
            let mut b = b.lock();
            if b.grant.bytes() < cost {
                return Err(DistributedError::data_corruption(
                    "Shuffle producer exceeded funded credit",
                ));
            }
            let mut charge = MemoryReservation::new(Some(b.pool.clone()), "Shuffle wire ingress");
            charge
                .take_charge(&mut b.grant, cost)
                .map_err(|e| DistributedError::from_exec_value(&e))?;
            b.hot += cost;
            return Ok(charge);
        }
        let n = self.remaining.load(Ordering::Relaxed);
        if n < cost as i64 && n != self.window as i64 {
            return Err(DistributedError::data_corruption(
                "Shuffle producer exceeded its grant",
            ));
        }
        inbox.ingress(cost)
    }
}

pub(super) struct CreditReturn {
    pub(super) profile: Option<shuffle::PeerCounters>,
    window: std::sync::Weak<ReceiveWindow>,
    bytes: usize,
    pub(super) ingress: Option<MemoryReservation>,
}
impl Drop for CreditReturn {
    fn drop(&mut self) {
        let unpublished = self.ingress.take().is_some();
        let Some(window) = self.window.upgrade() else {
            return;
        };
        if let Some(b) = &window.backing {
            let mut b = b.lock();
            b.hot -= self.bytes;
            if unpublished && b.streaming {
                // An empty or rejected frame released ingress without queuing a HotCharge.
                b.wake.notify_all();
            }
            return;
        }
        window
            .remaining
            .fetch_add(self.bytes as i64, Ordering::Relaxed);
        (window.consumed)(self.bytes);
    }
}

impl WorkerInbox {
    fn has_live_frames(&self) -> bool {
        self.inner.lock().jobs.values().any(|job| {
            job.exchanges.values().any(|exchange| {
                exchange.streaming_open && exchange.hot_bytes.load(Ordering::Acquire) != 0
            })
        })
    }

    #[cfg(test)]
    pub(in crate::distributed) fn mux_open(
        &self,
        id: ShuffleStreamId,
        producers: u16,
        configured: usize,
        consumed: impl Fn(usize) + Send + Sync + 'static,
    ) -> Result<Arc<ReceiveWindow>, DistributedError> {
        self.mux_open_profiled(id, producers, 0, configured, consumed)
    }

    pub(in crate::distributed) fn mux_open_profiled(
        &self,
        id: ShuffleStreamId,
        producers: u16,
        receiver_id: u32,
        configured: usize,
        consumed: impl Fn(usize) + Send + Sync + 'static,
    ) -> Result<Arc<ReceiveWindow>, DistributedError> {
        if producers == 0 {
            return Err(DistributedError::data_corruption("No shuffle producers"));
        }
        let mut inner = self.inner.lock();
        let cancelled = inner.pipeline_flag(id.job)?;
        let pool = inner.ledger.lock().pool.clone();
        let job = inner.jobs.get_mut(&id.job).expect("open job");
        let seen = job.mux_producers.entry(id.exchange).or_default();
        let ex = job.exchanges.entry(id.exchange).or_default();
        let owners = if ex.streaming_open {
            ex.expected_producers
        } else {
            producers
        };
        if seen.len() >= usize::from(owners) || seen.contains_key(&id.producer) {
            return Err(DistributedError::data_corruption(
                "Duplicate or excessive shuffle producers",
            ));
        }
        let total = if ex.streaming_open {
            ex.credit_window_bytes
        } else {
            configured
        };
        // Leave room for two target-sized frames including their wire charges.
        // Small configured windows and the aggregate backing pool still bound grants.
        let owners = usize::from(owners.max(1));
        let pipeline = (2 * wire_chunk_cost(512 << 10)).min(total);
        // Nonspill streams reserve on demand, so an active producer can use
        // an idle peer's share. Spill streams advertise their grants up front.
        let limit = pool.as_ref().map_or(usize::MAX, |p| {
            if job.spill_runtime.is_some() {
                p.limit_bytes() / owners
            } else {
                p.limit_bytes()
            }
        });
        let window = (total / owners)
            .max(pipeline)
            .min(limit)
            .clamp(1, super::super::transport::MAX_FRAME_BYTES);
        let receiver = Arc::new(ReceiveWindow {
            profile: job.shuffle_profile.as_ref().map(|profile| {
                profile.peer(shuffle::ShuffleEdge {
                    exchange: id.exchange,
                    sender: Some(u32::from(id.producer)),
                    receiver: Some(receiver_id),
                })
            }),
            id,
            window,
            cancelled,
            backing: pool.filter(|_| job.spill_runtime.is_none()).map(|pool| {
                Mutex::new(Backing {
                    grant: MemoryReservation::new(Some(pool.clone()), "Advertised shuffle credit"),
                    pool,
                    hot: 0,
                    pending: None,
                    streaming: ex.streaming_open,
                    wake: self.cv.clone(),
                })
            }),
            remaining: std::sync::atomic::AtomicI64::new(window as i64),
            consumed: Box::new(consumed),
        });
        seen.insert(id.producer, Arc::downgrade(&receiver));
        Ok(receiver)
    }

    pub(in crate::distributed) fn mux_push(
        &self,
        window: &Arc<ReceiveWindow>,
        bucket: u16,
        bytes: super::ReceivedChunk,
        limit: usize,
        ingress: MemoryReservation,
    ) -> Result<(), DistributedError> {
        if bytes.wire_len() < 4 {
            return Err(DistributedError::data_corruption("Truncated shuffle chunk"));
        }
        let cost = wire_chunk_cost(bytes.wire_len());
        if window.backing.is_none() {
            let remaining =
                window
                    .remaining
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                        (n >= cost as i64 || n == window.window as i64).then_some(n - cost as i64)
                    });
            if remaining.is_err() {
                return Err(DistributedError::data_corruption(
                    "Shuffle producer exceeded its grant",
                ));
            }
        }
        let credit = CreditReturn {
            profile: window.profile.clone(),
            window: Arc::downgrade(window),
            bytes: cost,
            ingress: Some(ingress),
        };
        if bytes.stored() != [0, 0, 0, 0] || matches!(bytes, super::ReceivedChunk::Frame(_)) {
            self.admit(
                window.id.job,
                window.id.exchange,
                bucket,
                HotChunk::WireBytes(bytes),
                limit,
                &window.cancelled,
                Some(credit),
            )?;
        }
        Ok(())
    }

    pub(in crate::distributed) fn ingress(
        &self,
        bytes: usize,
    ) -> Result<MemoryReservation, DistributedError> {
        let pool = self.inner.lock().ledger.lock().pool.clone();
        let mut charge = MemoryReservation::new(pool, "Shuffle wire ingress");
        if charge.try_grow(bytes).is_err() {
            charge = MemoryReservation::new(
                Some(crate::ExecGlobalContext::current().receive_pool()),
                "Shuffle spill ingress",
            );
            charge
                .try_grow(bytes)
                .map_err(|e| DistributedError::from_exec_value(&e))?;
        }
        Ok(charge)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::distributed::retained::RetainedFrames;

    #[test]
    fn wide_exchange_funds_two_frames_per_producer() {
        let frame = wire_chunk_cost(512 << 10);
        let pool = MemoryPool::new(64 * 2 * frame);
        let inbox = WorkerInbox::with_pool(pool.clone());
        inbox.open(1);
        inbox.open_stream_exchange(1, 2, 64, 32 << 20).unwrap();
        let mut streams = Vec::new();
        for producer in 0..64 {
            let stream = inbox
                .mux_open(
                    ShuffleStreamId {
                        job: 1,
                        exchange: 2,
                        producer,
                    },
                    64,
                    32 << 20,
                    |_| {},
                )
                .unwrap();
            stream.request(frame as u64, (2 * frame) as u64).unwrap();
            assert!(!stream.fund(&inbox).unwrap());
            assert_eq!(stream.funded_bytes().0, 2 * frame);
            streams.push(stream);
        }
        assert_eq!(pool.reserved_bytes(), pool.limit_bytes());
        drop(streams);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn unfunded_frame_waits_for_another_streams_prepaid_frame() {
        let limit = 512;
        let pool = MemoryPool::new(limit);
        let inbox = WorkerInbox::with_pool(pool.clone());
        inbox.open(1);
        inbox.open_stream_exchange(1, 2, 2, limit).unwrap();
        inbox.open_stream_exchange(1, 3, 1, limit).unwrap();
        let open_peer = |producer| {
            inbox
                .mux_open(
                    ShuffleStreamId {
                        job: 1,
                        exchange: 2,
                        producer,
                    },
                    2,
                    limit,
                    |_| {},
                )
                .unwrap()
        };
        let offer = || inbox.push_wire(1, 3, 0, vec![2; 256], limit);
        let frame = vec![3; 256];
        let cost = wire_chunk_cost(frame.len());

        // A disconnect returns an unused grant and wakes any producer waiting for it.
        let disconnected = open_peer(0);
        disconnected.request(cost as u64, cost as u64).unwrap();
        assert!(!disconnected.fund(&inbox).unwrap());
        assert!(!offer().unwrap());
        let observed = inbox.cv.drivers.generation();
        drop(disconnected);
        assert_ne!(inbox.cv.drivers.generation(), observed);
        assert_eq!(pool.reserved_bytes(), 0);

        // The second peer is funded, holds ingress, then publishes. All three
        // states occupy the same physical bytes in the worker.
        let remote = open_peer(1);
        remote.request(cost as u64, cost as u64).unwrap();
        assert!(!remote.fund(&inbox).unwrap());
        assert!(!offer().unwrap());
        // Even after this grant drains, the larger frame cannot fit the worker pool.
        let oversized = inbox.push_wire(1, 3, 0, vec![2; limit], 2 * limit);
        assert_eq!(
            oversized.unwrap_err().code,
            goose_ir::ErrorCode::MemoryLimitExceeded
        );
        let ingress = remote.ingress(&inbox, frame.len()).unwrap();
        assert!(!offer().unwrap());
        inbox
            .mux_push(
                &remote,
                0,
                ReceivedChunk::Bytes(frame.clone()),
                limit,
                ingress,
            )
            .unwrap();
        assert!(!offer().unwrap());
        assert_eq!(pool.reserved_bytes(), cost);
        assert_eq!(
            inbox.drain_exchange_wire_chunks(1, 2).unwrap(),
            vec![(0, frame)]
        );
        assert!(offer().unwrap());
        inbox.clear(1).unwrap();
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= limit);
    }

    #[test]
    fn unfunded_frame_reports_a_stalled_consumer() {
        let limit = 512;
        let pool = MemoryPool::new(limit);
        let inbox = WorkerInbox::with_pool(pool);
        inbox.open(1);
        for exchange in [2, 3] {
            inbox.open_stream_exchange(1, exchange, 1, limit).unwrap();
        }
        let push = |exchange| inbox.push_wire(1, exchange, 0, vec![1; 256], limit * 2);
        assert!(push(2).unwrap());
        assert!(!push(3).unwrap());

        // No consumer runs for exchange 2. Advance the observed deadline and
        // send a wake with no memory release, as another pipeline might do.
        inbox
            .inner
            .lock()
            .jobs
            .get_mut(&1)
            .unwrap()
            .exchanges
            .get_mut(&3)
            .unwrap()
            .buckets
            .get_mut(&0)
            .unwrap()
            .capacity_wait
            .as_mut()
            .unwrap()
            .deadline = fastant::Instant::now();
        inbox.cv.notify_all();
        let error = push(3).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert!(
            error
                .message
                .contains("shuffle inbox backing reservation refused")
        );
        assert!(
            error
                .message
                .contains(&format!("exchange=2 inbox={}", wire_chunk_cost(256)))
        );

        inbox.drain_exchange_wire_chunks(1, 2).unwrap();
        assert!(push(3).unwrap());
    }

    #[test]
    fn credit_wait_distinguishes_live_consumers_from_sealed_frames() {
        let pool = MemoryPool::new(1024);
        let inbox = WorkerInbox::with_pool(pool.clone());
        inbox.open(1);
        inbox.open_stream_exchange(1, 2, 1, 1024).unwrap();
        let stream = inbox
            .mux_open(
                ShuffleStreamId {
                    job: 1,
                    exchange: 2,
                    producer: 0,
                },
                1,
                1024,
                |_| {},
            )
            .unwrap();
        let frames = RetainedFrames::new(pool.clone());
        frames
            .write(
                1,
                (1, 0, 0),
                Arc::new(vec![1; 800]),
                None,
                &inbox.flag(1).unwrap(),
            )
            .unwrap();
        stream.request(256, 256).unwrap();
        let expire = || {
            stream
                .backing
                .as_ref()
                .unwrap()
                .lock()
                .pending
                .as_mut()
                .unwrap()
                .deadline = fastant::Instant::now();
        };
        assert!(stream.fund(&inbox).unwrap());
        inbox.open(9);
        inbox.open_stream_exchange(9, 3, 1, 1024).unwrap();
        inbox.push_wire(9, 3, 0, vec![1; 16], 1024).unwrap();
        expire();
        assert!(stream.fund(&inbox).unwrap());
        expire();
        assert!(stream.fund(&inbox).unwrap());
        inbox.clear(9).unwrap();
        assert!(stream.fund(&inbox).unwrap());
        expire();
        assert_eq!(
            stream.fund(&inbox).unwrap_err().code,
            goose_ir::ErrorCode::MemoryLimitExceeded
        );
        frames.clear(1);
        assert!(!stream.fund(&inbox).unwrap());
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
