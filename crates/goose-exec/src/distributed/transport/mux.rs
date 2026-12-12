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

//! Dedicated full-duplex sockets; regular job and stage RPCs stay on the control listener.
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::net::Shutdown;
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::thread::{self};

use fastant::Instant;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::framing::with_scheduled_transfer;
use super::*;
use crate::distributed::inbox::credit::ReceiveWindow;
use crate::distributed::inbox::WorkerInbox;
use crate::distributed::protocol::ShuffleStreamId;
use crate::distributed::protocol::WireMessage;
use crate::distributed::DistributedError;
use crate::metrics::shuffle::ShuffleMetric as M;
use crate::metrics::shuffle::{self};

const MAX_PEERS: usize = 256;
const MAX_STREAMS: usize = 4096;

#[derive(Default)]
struct Replies {
    inner: Mutex<ReplyState>,
    wake: Condvar,
}
#[derive(Default)]
struct ReplyState {
    grants: HashMap<ShuffleStreamId, (u64, u64)>,
    control: VecDeque<WireMessage>,
    closed: bool,
}
impl Replies {
    fn grant(&self, id: ShuffleStreamId, bytes: usize, acked: u64) {
        let mut state = self.inner.lock();
        if let Some((credit, seq)) = state.grants.get_mut(&id) {
            *credit += bytes as u64;
            *seq = (*seq).max(acked);
            self.wake.notify_one();
        }
    }
    fn control(&self, msg: WireMessage) {
        let mut state = self.inner.lock();
        if state.control.len() >= MAX_STREAMS {
            state.closed = true;
        } else {
            state.control.push_back(msg);
        }
        self.wake.notify_one();
    }
    fn write(
        &self,
        stream: &mut TcpStream,
        shutdown: &AtomicBool,
    ) -> exn::Result<(), DistributedError> {
        let mut sent = HashMap::new();
        let mut timeouts = TimeoutCache::default();
        loop {
            let mut state = self.inner.lock();
            if state.closed {
                return Ok(());
            }
            sent.retain(|id, _| state.grants.contains_key(id));
            let grants: Vec<_> = state
                .grants
                .iter_mut()
                .filter_map(|(&id, (bytes, seq))| {
                    if *bytes == 0 && sent.get(&id) == Some(seq) {
                        return None;
                    }
                    sent.insert(id, *seq);
                    Some(WireMessage::MuxGrantCredit {
                        stream: id,
                        credit_bytes: std::mem::take(bytes),
                        acked_seq: *seq,
                    })
                })
                .collect();
            let control = std::mem::take(&mut state.control);
            if control.is_empty() && grants.is_empty() {
                if state.closed || shutdown.load(Ordering::Acquire) {
                    return Ok(());
                }
                self.wake.wait_for(&mut state, Duration::from_millis(100));
                continue;
            }
            drop(state);
            for msg in grants.into_iter().chain(control) {
                timeouts.write_frame(stream, &msg)?;
            }
        }
    }
}

/// Streams awaiting receiver credit, served round-robin. A stream occupies at
/// most one slot, so repeated grant requests coalesce instead of growing the
/// queue and taking extra funding turns.
#[derive(Default)]
struct CreditQueue {
    order: VecDeque<ShuffleStreamId>,
    queued: HashSet<ShuffleStreamId>,
}
impl CreditQueue {
    fn push(&mut self, id: ShuffleStreamId) {
        if self.queued.insert(id) {
            self.order.push_back(id);
        }
    }
    fn pop(&mut self) -> Option<ShuffleStreamId> {
        let id = self.order.pop_front()?;
        self.queued.remove(&id);
        Some(id)
    }
    fn len(&self) -> usize {
        self.order.len()
    }
    fn is_empty(&self) -> bool {
        self.order.is_empty()
    }
}

/// A peer's receive thread and a handle to its socket, so shutdown can
/// unblock a pending read and then join the thread.
struct PeerThread {
    socket: TcpStream,
    handle: JoinHandle<()>,
}

pub(crate) struct MuxServer {
    inbox: Arc<WorkerInbox>,
    limit: usize,
    window: usize,
    peers: AtomicUsize,
    threads: Mutex<Vec<PeerThread>>,
}
struct PeerPermit(Arc<MuxServer>);
impl Drop for PeerPermit {
    fn drop(&mut self) {
        self.0.peers.fetch_sub(1, Ordering::Release);
    }
}
impl MuxServer {
    pub(in crate::distributed) fn new(
        inbox: Arc<WorkerInbox>,
        limit: usize,
        window: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            inbox,
            limit,
            window,
            peers: AtomicUsize::new(0),
            threads: Mutex::new(Vec::new()),
        })
    }
    pub(super) fn accept(self: &Arc<Self>, mut socket: TcpStream, shutdown: Arc<AtomicBool>) {
        if shutdown.load(Ordering::Acquire) {
            return;
        }
        let Ok(control) = socket.try_clone() else {
            return;
        };
        if self
            .peers
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < MAX_PEERS).then_some(n + 1)
            })
            .is_err()
        {
            return;
        }
        let server = self.clone();
        let permit = PeerPermit(self.clone());
        let spawned = thread::Builder::new()
            .name("goose-shuffle-mux-rx".into())
            .spawn(crate::global::with_current(move || {
                let _permit = permit;
                let mut run = || -> exn::Result<(), DistributedError> {
                    let mut tx = socket
                        .try_clone()
                        .map_err(|e| frame_error("Shuffle socket clone", e))?;
                    write_frame(&mut socket, &WireMessage::OpenShuffleMuxAck)?;
                    let replies = Arc::new(Replies::default());
                    thread::scope(|scope| {
                        scope.spawn(|| {
                            let _ = replies.write(&mut tx, &shutdown);
                            let _ = tx.shutdown(Shutdown::Both);
                        });
                        let read = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            server.read(&mut socket, &shutdown, &replies)
                        }))
                        .unwrap_or_else(|_| {
                            Err(DistributedError::internal("Shuffle receiver panicked").into())
                        });
                        replies.inner.lock().closed = true;
                        replies.wake.notify_all();
                        read
                    })
                };
                let _ = run();
            }));
        if let Ok(handle) = spawned {
            let mut threads = self.threads.lock();
            // Reap peers that already disconnected so the list tracks live sockets only.
            let (done, live): (Vec<_>, Vec<_>) = std::mem::take(&mut *threads)
                .into_iter()
                .partition(|peer| peer.handle.is_finished());
            *threads = live;
            threads.push(PeerThread {
                socket: control,
                handle,
            });
            drop(threads);
            for peer in done {
                let _ = peer.handle.join();
            }
        }
    }

    /// Closes every peer socket and joins its receive thread. The listener calls this
    /// after its own workers stop, so no new peer can be accepted concurrently.
    pub(super) fn close(&self) {
        let peers = std::mem::take(&mut *self.threads.lock());
        for peer in &peers {
            let _ = peer.socket.shutdown(Shutdown::Both);
        }
        for peer in peers {
            let _ = peer.handle.join();
        }
    }

    fn read(
        &self,
        socket: &mut TcpStream,
        shutdown: &AtomicBool,
        replies: &Arc<Replies>,
    ) -> exn::Result<(), DistributedError> {
        let mut streams: HashMap<ShuffleStreamId, (Arc<ReceiveWindow>, u64)> = HashMap::new();
        let mut pending = CreditQueue::default();
        let mut last_reap = Instant::now();
        let mut timeouts = TimeoutCache::default();
        while !shutdown.load(Ordering::Acquire) {
            if last_reap.elapsed() >= Duration::from_millis(100) {
                streams.retain(|id, (w, _)| {
                    if !w.cancelled.load(Ordering::Acquire) {
                        return true;
                    }
                    replies.inner.lock().grants.remove(id);
                    replies.control(WireMessage::MuxStreamReset {
                        stream: *id,
                        code: goose_ir::ErrorCode::Cancelled,
                    });
                    false
                });
                last_reap = Instant::now();
            }
            // A new request always enters at the back; a blocked sender yields its turn.
            for _ in 0..pending.len() {
                let key = pending.pop().expect("pending credit");
                let Some((window, _)) = streams.get(&key) else {
                    continue;
                };
                match window.fund(&self.inbox) {
                    Ok(true) => pending.push(key),
                    Ok(false) => {}
                    Err(error) => {
                        streams.remove(&key);
                        replies.inner.lock().grants.remove(&key);
                        replies.control(WireMessage::MuxStreamReset {
                            stream: key,
                            code: error.code,
                        });
                    }
                }
            }
            let poll_timeout = Duration::from_millis(if pending.is_empty() { 100 } else { 1 });
            let header = match timeouts.read_header_with_poll(
                socket,
                poll_timeout,
                MAX_FRAME_BYTES,
                FRAME_TIMEOUT,
            )? {
                PollHeader::Eof => break,
                PollHeader::Idle => continue,
                PollHeader::Frame(h) => h,
            };
            let (id, result) = if header.tag == WireMessage::CREDITED_CHUNK_TAG {
                let mut h = [0u8; 32];
                if header.len < 1 + h.len() {
                    exn::bail!(DistributedError::data_corruption(
                        "Truncated shuffle envelope"
                    ));
                }
                timeouts
                    .read_exact_before(socket, &mut h, header.deadline)
                    .map_err(|e| frame_error("Mux envelope", e))?;
                let key = ShuffleStreamId {
                    job: u64::from_le_bytes(h[0..8].try_into().unwrap()),
                    exchange: u64::from_le_bytes(h[8..16].try_into().unwrap()),
                    producer: u16::from_le_bytes(h[16..18].try_into().unwrap()),
                };
                let sequence = u64::from_le_bytes(h[18..26].try_into().unwrap());
                let bucket = u16::from_le_bytes(h[26..28].try_into().unwrap());
                let size = u32::from_le_bytes(h[28..32].try_into().unwrap()) as usize;
                if size != header.len - 33 {
                    exn::bail!(DistributedError::data_corruption(
                        "Invalid mux payload length"
                    ));
                }
                let slot = streams
                    .get_mut(&key)
                    .filter(|(w, seq)| !w.cancelled.load(Ordering::Acquire) && *seq == sequence);
                let grant = slot
                    .ok_or_else(|| {
                        DistributedError::cancelled("Closed or out-of-order shuffle stream")
                    })
                    .and_then(|slot| {
                        slot.0
                            .ingress(&self.inbox, size)
                            .map(|charge| (slot, charge))
                    });
                let answer = match grant {
                    Ok(((window, seq), charge)) => {
                        let started = window.profile.as_ref().and_then(|_| shuffle::cpu_now());
                        let bytes = with_scheduled_transfer(
                            Some(header.tag),
                            size,
                            Some(header.deadline),
                            || {
                                use crate::distributed::inbox::ReceivedChunk;
                                let mut prefix = [0u8; 8];
                                let n = size.min(prefix.len());
                                let mut read = |buf: &mut [u8]| {
                                    timeouts
                                        .read_exact_before(socket, buf, header.deadline)
                                        .map_err(|e| frame_error("Shuffle ingress", e))
                                };
                                read(&mut prefix[..n])?;
                                if n == 8
                                    && prefix[..4] == 1u32.to_le_bytes()
                                    && prefix[4..] == ((size - 8) as u32).to_le_bytes()
                                {
                                    let mut slab =
                                        goose_vector::MutableAlignedSlab::zeroed(size - 8);
                                    read(slab.as_mut_slice())?;
                                    Ok(ReceivedChunk::Frame(slab.freeze()))
                                } else {
                                    let mut bytes = vec![0; size];
                                    bytes[..n].copy_from_slice(&prefix[..n]);
                                    read(&mut bytes[n..])?;
                                    Ok(ReceivedChunk::Bytes(bytes))
                                }
                            },
                        )?;
                        if let Some(peer) = &window.profile {
                            shuffle::record(
                                peer,
                                &[
                                    (M::ReceivedFrames, 1),
                                    (M::ReceivedBytes, size as u64),
                                    (M::ReceivedWireBytes, (header.len + 4) as u64),
                                    shuffle::cpu_delta(M::ReceiveCpuNs, started),
                                ],
                            );
                        }
                        self.inbox
                            .mux_push(window, bucket, bytes, self.limit, charge)
                            .map(|()| {
                                *seq += 1;
                                replies.grant(key, 0, *seq);
                            })
                    }
                    Err(e) => {
                        timeouts
                            .discard_frame_body(
                                socket,
                                FrameHeader {
                                    len: size + 1,
                                    ..header
                                },
                            )
                            .map_err(|e| frame_error("Discard shuffle ingress", e))?;
                        Err(e)
                    }
                };
                (key, answer)
            } else {
                if header.len > 256 {
                    exn::bail!(DistributedError::data_corruption(
                        "Invalid mux control length"
                    ));
                }
                match timeouts.read_body(socket, header)? {
                    WireMessage::MuxStreamOpen {
                        stream,
                        producers,
                        receiver,
                    } => {
                        let weak = Arc::downgrade(replies);
                        let result = if streams.len() >= MAX_STREAMS {
                            Err(DistributedError::memory_limit("Too many shuffle streams"))
                        } else {
                            self.inbox
                                .mux_open_profiled(
                                    stream,
                                    producers,
                                    receiver,
                                    self.window,
                                    move |bytes| {
                                        if let Some(r) = weak.upgrade() {
                                            r.grant(stream, bytes, 0)
                                        }
                                    },
                                )
                                .map(|w| {
                                    replies
                                        .inner
                                        .lock()
                                        .grants
                                        .insert(stream, (w.initial() as u64, 0));
                                    replies.wake.notify_one();
                                    streams.insert(stream, (w, 0));
                                })
                        };
                        (stream, result)
                    }
                    WireMessage::MuxGrantCredit {
                        stream,
                        credit_bytes,
                        acked_seq: first_frame_bytes,
                    } => {
                        let r = streams
                            .get(&stream)
                            .ok_or_else(|| {
                                DistributedError::data_corruption("Unknown shuffle credit request")
                            })
                            .and_then(|(w, _)| w.request(first_frame_bytes, credit_bytes));
                        if r.is_ok() {
                            pending.push(stream);
                        }
                        (stream, r)
                    }
                    WireMessage::MuxStreamFinish { stream, sequence } => {
                        let r = streams
                            .remove(&stream)
                            .filter(|(_, n)| *n == sequence)
                            .ok_or_else(|| {
                                DistributedError::data_corruption("Incomplete shuffle stream")
                            })
                            .and_then(|(w, _)| {
                                self.inbox.finish_producer(
                                    stream.job,
                                    stream.exchange,
                                    stream.producer,
                                    Some(&w.cancelled),
                                )?;
                                replies.inner.lock().grants.remove(&stream);
                                replies.control(WireMessage::MuxStreamFinishAck { stream });
                                Ok(())
                            });
                        (stream, r)
                    }
                    WireMessage::MuxStreamAbort { stream } => {
                        streams.remove(&stream);
                        replies.inner.lock().grants.remove(&stream);
                        continue;
                    }
                    WireMessage::MuxPing => {
                        replies.control(WireMessage::MuxPong);
                        continue;
                    }
                    _ => exn::bail!(DistributedError::data_corruption(
                        "Unexpected mux control frame"
                    )),
                }
            };
            if let Err(error) = result {
                streams.remove(&id);
                replies.inner.lock().grants.remove(&id);
                replies.control(WireMessage::MuxStreamReset {
                    stream: id,
                    code: error.code,
                });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::net::TcpListener;

    use super::*;
    use crate::memory_pool::MemoryPool;

    fn id(producer: u16) -> ShuffleStreamId {
        ShuffleStreamId {
            job: 7,
            exchange: 3,
            producer,
        }
    }

    #[test]
    fn repeated_credit_requests_occupy_one_queue_slot() {
        let mut queue = CreditQueue::default();
        for _ in 0..1000 {
            queue.push(id(1));
        }
        queue.push(id(2));
        queue.push(id(1));
        assert_eq!(queue.len(), 2);
        assert_eq!(queue.pop(), Some(id(1)));
        // A served stream may queue again behind the others.
        queue.push(id(1));
        assert_eq!(queue.pop(), Some(id(2)));
        assert_eq!(queue.pop(), Some(id(1)));
        assert_eq!(queue.pop(), None);
        assert!(queue.is_empty());
    }

    #[test]
    fn close_unblocks_and_joins_peer_threads() {
        let inbox = Arc::new(WorkerInbox::with_pool(MemoryPool::new(1 << 20)));
        let server = MuxServer::new(inbox, 1 << 20, 1 << 16);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let mut clients = Vec::new();
        for _ in 0..3 {
            let mut client = TcpStream::connect(addr).unwrap();
            let (socket, _) = listener.accept().unwrap();
            server.accept(socket, shutdown.clone());
            assert!(matches!(
                super::super::read_frame(&mut client).unwrap(),
                WireMessage::OpenShuffleMuxAck
            ));
            clients.push(client);
        }
        assert_eq!(server.peers.load(Ordering::Acquire), 3);
        // The shutdown flag is never raised: closing the sockets alone must end each peer.
        server.close();
        assert_eq!(server.peers.load(Ordering::Acquire), 0);
        assert!(server.threads.lock().is_empty());
        for mut client in clients {
            client
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            assert!(matches!(client.read(&mut [0]), Ok(0) | Err(_)));
        }
        // A late peer after shutdown is refused without spawning a thread.
        shutdown.store(true, Ordering::Release);
        let _client = TcpStream::connect(addr).unwrap();
        let (socket, _) = listener.accept().unwrap();
        server.accept(socket, shutdown);
        assert_eq!(server.peers.load(Ordering::Acquire), 0);
        assert!(server.threads.lock().is_empty());
    }
}
