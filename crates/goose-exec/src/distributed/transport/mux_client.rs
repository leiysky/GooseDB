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

//! Per-peer duplex TX/RX owners, shared by concurrent jobs and stages.
use std::collections::HashMap;
use std::collections::VecDeque;
use std::net::Shutdown;
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;

use fastant::Instant;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::client::ConnectionScope;
use super::*;
use crate::distributed::protocol::ShuffleStreamId;
use crate::distributed::protocol::WireMessage;
use crate::distributed::shuffle::Frame;
use crate::distributed::DistributedError;
use crate::metrics::shuffle::ShuffleMetric as M;
use crate::metrics::shuffle::{self};

#[derive(Clone)]
struct Owner {
    profile: Option<shuffle::PeerCounters>,
    receiver: u32,
    host: Arc<goose_ir::GlobalContext>,
    tenant: goose_ir::TenantTag,
}
struct Flow {
    credit_blocked: Option<Instant>,
    producers: u16,
    owner: Owner,
    queue: VecDeque<Frame>,
    flight: VecDeque<Frame>,
    bytes: usize,
    limit: usize,
    window: i64,
    credit: i64,
    sent: u64,
    acked: u64,
    managed: Option<bool>,
    requested: bool,
    opened: bool,
    closing: bool,
    finish_sent: bool,
    waiting_since: Option<Instant>,
    done: bool,
    error: Option<DistributedError>,
}
impl Flow {
    fn reset(&mut self, error: DistributedError) {
        self.error.get_or_insert(error);
        self.queue.clear();
        self.flight.clear();
        self.bytes = 0;
        self.waiting_since = None;
    }
}
#[derive(Default)]
struct State {
    streams: HashMap<ShuffleStreamId, Flow>,
    ready: VecDeque<ShuffleStreamId>,
    abort: VecDeque<ShuffleStreamId>,
    heartbeat: Option<Instant>,
    failed: Option<DistributedError>,
}
#[derive(Default)]
pub(super) struct Peer {
    state: Mutex<State>,
    wake: Condvar,
    completed: Condvar,
    credit: Arc<crate::pool::DriverSignal>,
}

pub(in crate::distributed) struct MuxStream {
    peer: Arc<Peer>,
    id: ShuffleStreamId,
}
impl MuxStream {
    pub(in crate::distributed) fn credit_signal(&self) -> &Arc<crate::pool::DriverSignal> {
        &self.peer.credit
    }

    #[cfg(test)]
    pub(in crate::distributed) fn open(
        addr: &str,
        id: ShuffleStreamId,
        producers: u16,
        limit: usize,
    ) -> Result<Self, DistributedError> {
        Self::open_profiled(addr, id, producers, 0, None, limit)
    }

    pub(in crate::distributed) fn open_profiled(
        addr: &str,
        id: ShuffleStreamId,
        producers: u16,
        receiver: u32,
        profile: Option<shuffle::PeerCounters>,
        limit: usize,
    ) -> Result<Self, DistributedError> {
        let pool = crate::ExecGlobalContext::current().rpc_pool();
        let owner = ConnectionScope::current(None);
        let mut peers = pool.mux.lock();
        peers.retain(|(_, _, p)| p.state.lock().failed.is_none());
        let peer = if let Some((_, _, p)) = peers
            .iter()
            .find(|(a, s, _)| a == addr && s.matches(&owner))
        {
            p.clone()
        } else {
            if peers.len() >= 256 {
                return Err(DistributedError::memory_limit(
                    "Too many active shuffle peers",
                ));
            }
            let peer = Arc::new(Peer::default());
            let p = peer.clone();
            let address = addr.to_owned();
            let auth = owner.clone();
            thread::Builder::new()
                .name("goose-shuffle-mux-tx".into())
                .spawn(crate::global::with_current(move || {
                    let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        p.run(&address, &auth)
                    }))
                    .unwrap_or_else(|_| {
                        Err(DistributedError::internal("Shuffle peer panicked").into())
                    });
                    p.fail(run.err().map_or_else(
                        || DistributedError::transport("Shuffle peer closed"),
                        |e| (*e).clone(),
                    ));
                }))
                .map_err(|e| frame_error("Start shuffle channel", e))?;
            peers.push((addr.to_owned(), owner, peer.clone()));
            peer
        };
        let mut state = peer.state.lock();
        if let Some(error) = &state.failed {
            return Err(error.clone());
        }
        if state.streams.len() >= 4096 || state.streams.contains_key(&id) {
            return Err(DistributedError::internal(
                "Duplicate or excessive shuffle streams",
            ));
        }
        state.streams.insert(
            id,
            Flow {
                producers,
                credit_blocked: None,
                owner: Owner {
                    receiver,
                    profile,
                    host: goose_ir::GlobalContext::current(),
                    tenant: goose_ir::TenantTag::current(),
                },
                queue: VecDeque::new(),
                flight: VecDeque::new(),
                bytes: 0,
                limit,
                window: 0,
                credit: 0,
                sent: 0,
                acked: 0,
                managed: None,
                requested: false,
                opened: false,
                closing: false,
                finish_sent: false,
                waiting_since: None,
                done: false,
                error: None,
            },
        );
        state.ready.push_back(id);
        peer.wake.notify_one();
        drop(state);
        Ok(Self { peer, id })
    }
    pub(in crate::distributed) fn offer(&self, frame: &Frame) -> Result<bool, DistributedError> {
        let mut state = self.peer.state.lock();
        let peer_error = state.failed.clone();
        let flow = state.streams.get_mut(&self.id).expect("live stream");
        if let Some(error) = flow.error.as_ref().or(peer_error.as_ref()) {
            return Err(error.clone());
        }
        if frame.bytes.len() > MAX_FRAME_BYTES - 33 {
            return Err(DistributedError::transport(
                "Shuffle frame exceeds maximum size",
            ));
        }
        let bytes = flow.bytes.saturating_add(frame.bytes.capacity());
        if (!flow.queue.is_empty() || !flow.flight.is_empty())
            && (bytes > flow.limit || flow.queue.len() + flow.flight.len() >= 128)
        {
            return Ok(false);
        }
        flow.bytes = bytes;
        flow.queue.push_back(frame.clone());
        self.peer.wake.notify_one();
        Ok(true)
    }
    pub(in crate::distributed) fn outstanding(&self) -> Result<bool, DistributedError> {
        let state = self.peer.state.lock();
        let f = state.streams.get(&self.id).expect("live stream");
        if let Some(error) = f.error.as_ref().or(state.failed.as_ref()) {
            return Err(error.clone());
        }
        Ok(f.bytes > 0)
    }
    pub(in crate::distributed) fn finish(&self) -> Result<bool, DistributedError> {
        let mut state = self.peer.state.lock();
        let peer_error = state.failed.clone();
        let f = state.streams.get_mut(&self.id).expect("live stream");
        if let Some(error) = f.error.as_ref().or(peer_error.as_ref()) {
            return Err(error.clone());
        }
        f.closing = true;
        self.peer.wake.notify_one();
        Ok(f.done)
    }
    pub(in crate::distributed) fn wait_finished(
        &self,
        cancelled: &AtomicBool,
    ) -> Result<(), DistributedError> {
        let mut state = self.peer.state.lock();
        loop {
            let flow = state.streams.get(&self.id).expect("live stream");
            if let Some(error) = flow.error.as_ref().or(state.failed.as_ref()) {
                return Err(error.clone());
            }
            if flow.done {
                return Ok(());
            }
            if cancelled.load(Ordering::Acquire)
                || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            {
                return Err(DistributedError::cancelled(
                    "Shuffle cancelled while waiting for completion",
                ));
            }
            self.peer
                .completed
                .wait_for(&mut state, Duration::from_millis(5));
        }
    }
}
impl Drop for MuxStream {
    fn drop(&mut self) {
        let mut state = self.peer.state.lock();
        if state
            .streams
            .remove(&self.id)
            .is_some_and(|f| f.opened && !f.done && f.error.is_none())
        {
            state.abort.push_back(self.id);
        }
        state.ready.retain(|k| *k != self.id);
        self.peer.wake.notify_all();
    }
}
enum Send {
    Control(Box<WireMessage>),
    Chunk(Owner, ShuffleStreamId, u64, Frame),
}
impl State {
    fn next(&mut self) -> Option<Send> {
        if let Some(stream) = self.abort.pop_front() {
            return Some(Send::Control(Box::new(WireMessage::MuxStreamAbort {
                stream,
            })));
        }
        for _ in 0..self.ready.len() {
            let id = self.ready.pop_front()?;
            let f = self.streams.get_mut(&id)?;
            self.ready.push_back(id);
            if f.error.is_some() || f.finish_sent {
                continue;
            }
            if !f.opened {
                f.opened = true;
                f.waiting_since = Some(Instant::now());
                return Some(Send::Control(Box::new(WireMessage::MuxStreamOpen {
                    stream: id,
                    producers: f.producers,
                    receiver: f.owner.receiver,
                })));
            }
            if let Some(frame) = f.queue.front() {
                let cost = (size_of::<Vec<u8>>() + frame.bytes.len()) as i64;
                if f.credit >= cost
                    || (f.managed == Some(false)
                        && f.credit > 0
                        && f.credit == f.window
                        && f.flight.is_empty())
                {
                    let frame = f.queue.pop_front().expect("front");
                    f.waiting_since.get_or_insert_with(Instant::now);
                    f.credit -= cost;
                    let seq = f.sent;
                    f.sent += 1;
                    f.flight.push_back(frame.clone());
                    return Some(Send::Chunk(f.owner.clone(), id, seq, frame));
                }
                if f.owner.profile.is_some() {
                    f.credit_blocked.get_or_insert_with(Instant::now);
                }
                if f.managed == Some(true) && !f.requested {
                    f.requested = true;
                    let mut queued = 0usize;
                    for frame in &f.queue {
                        let next = queued + size_of::<Vec<u8>>() + frame.bytes.len();
                        if next > MAX_FRAME_BYTES {
                            break;
                        }
                        queued = next;
                    }
                    return Some(Send::Control(Box::new(WireMessage::MuxGrantCredit {
                        stream: id,
                        credit_bytes: queued as u64,
                        acked_seq: cost as u64,
                    })));
                }
            } else if f.closing && f.managed.is_some() {
                f.finish_sent = true;
                f.waiting_since.get_or_insert_with(Instant::now);
                return Some(Send::Control(Box::new(WireMessage::MuxStreamFinish {
                    stream: id,
                    sequence: f.sent,
                })));
            }
        }
        None
    }
}
impl Peer {
    fn fail(&self, err: DistributedError) {
        let mut state = self.state.lock();
        for f in state.streams.values_mut() {
            f.reset(err.clone());
        }
        state.failed.get_or_insert(err);
        drop(state);
        self.credit.notify();
        self.completed.notify_all();
        self.wake.notify_all();
    }
    fn run(
        self: &Arc<Self>,
        addr: &str,
        owner: &ConnectionScope,
    ) -> exn::Result<(), DistributedError> {
        let pool = crate::ExecGlobalContext::current().rpc_pool();
        let mut socket = pool.checkout(addr, owner)?;
        write_frame(&mut socket, &WireMessage::OpenShuffleMux)?;
        if !matches!(read_frame(&mut socket)?, WireMessage::OpenShuffleMuxAck) {
            exn::bail!(DistributedError::transport("Shuffle mux handshake failed"));
        }
        let mut rx = socket
            .try_clone()
            .map_err(|e| frame_error("Shuffle socket clone", e))?;
        thread::scope(|scope| {
            scope.spawn(crate::global::with_current(|| {
                let read =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.read(&mut rx)))
                        .unwrap_or_else(|_| {
                            Err(DistributedError::internal("Shuffle receiver panicked").into())
                        });
                if let Err(e) = read {
                    self.fail((*e).clone());
                }
                let _ = rx.shutdown(Shutdown::Both);
            }));
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.write(&mut socket)))
                    .unwrap_or_else(|_| {
                        Err(DistributedError::internal("Shuffle writer panicked").into())
                    });
            let _ = socket.shutdown(Shutdown::Both);
            result
        })
    }
    fn write(&self, socket: &mut TcpStream) -> exn::Result<(), DistributedError> {
        let mut state = self.state.lock();
        let mut last = Instant::now();
        let mut last_probe = Instant::now();
        let mut timeouts = TimeoutCache::default();
        loop {
            if let Some(e) = &state.failed {
                exn::bail!(e.clone());
            }
            let now = Instant::now();
            if state
                .heartbeat
                .is_some_and(|sent| now.saturating_duration_since(sent) >= FRAME_TIMEOUT)
            {
                exn::bail!(DistributedError::transport(
                    "Shuffle peer heartbeat timed out"
                ));
            }
            let probe = state.heartbeat.is_none()
                && last_probe.elapsed() >= Duration::from_secs(2)
                && state
                    .streams
                    .values()
                    .any(|f| !f.queue.is_empty() && f.error.is_none());
            let send = if probe {
                last_probe = now;
                state.heartbeat = Some(now);
                Some(Send::Control(Box::new(WireMessage::MuxPing)))
            } else {
                state.next()
            };
            let Some(send) = send else {
                if state.streams.is_empty() && last.elapsed() >= Duration::from_secs(5) {
                    state.failed = Some(DistributedError::transport("Idle shuffle peer closed"));
                    return Ok(());
                }
                self.wake.wait_for(&mut state, Duration::from_secs(1));
                continue;
            };
            drop(state);
            last = Instant::now();
            match send {
                Send::Control(msg) => timeouts.write_frame(socket, &msg)?,
                Send::Chunk(owner, id, seq, frame) => {
                    let _host = owner.host.enter();
                    let _tenant = owner.tenant.enter();
                    let started = owner.profile.as_ref().and_then(|_| shuffle::cpu_now());
                    let len = 33 + frame.bytes.len();
                    let mut h = [0u8; 37];
                    h[..4].copy_from_slice(&(len as u32).to_le_bytes());
                    h[4] = WireMessage::CREDITED_CHUNK_TAG;
                    h[5..13].copy_from_slice(&id.job.to_le_bytes());
                    h[13..21].copy_from_slice(&id.exchange.to_le_bytes());
                    h[21..23].copy_from_slice(&id.producer.to_le_bytes());
                    h[23..31].copy_from_slice(&seq.to_le_bytes());
                    h[31..33].copy_from_slice(&frame.bucket.to_le_bytes());
                    h[33..].copy_from_slice(&(frame.bytes.len() as u32).to_le_bytes());
                    let write = with_scheduled_write(Some(h[4]), len, || {
                        Ok(timeouts.write_vectored_before(
                            socket,
                            &h,
                            &frame.bytes,
                            Instant::now() + FRAME_TIMEOUT,
                        ))
                    });
                    match write {
                        Ok(result) => {
                            result.map_err(|e| frame_error("Mux shuffle write", e))?;
                            if let Some(peer) = &owner.profile {
                                shuffle::record(
                                    peer,
                                    &[
                                        (M::SentFrames, 1),
                                        (M::SentBytes, frame.bytes.len() as u64),
                                        (M::SentWireBytes, (len + 4) as u64),
                                        shuffle::cpu_delta(M::SendCpuNs, started),
                                    ],
                                );
                            }
                        }
                        Err(error) => {
                            let mut state = self.state.lock();
                            if let Some(f) = state.streams.get_mut(&id) {
                                f.reset((*error).clone());
                                state.abort.push_back(id);
                            }
                            drop(state);
                            self.credit.notify();
                            self.completed.notify_all();
                        }
                    }
                }
            }
            state = self.state.lock();
        }
    }
    fn read(&self, socket: &mut TcpStream) -> exn::Result<(), DistributedError> {
        let mut timeouts = TimeoutCache::default();
        loop {
            let header = match timeouts.read_header_with_poll(
                socket,
                Duration::from_millis(250),
                256,
                FRAME_TIMEOUT,
            )? {
                PollHeader::Eof => {
                    exn::bail!(DistributedError::transport("Shuffle peer disconnected"))
                }
                PollHeader::Idle => {
                    let mut state = self.state.lock();
                    let State { streams, abort, .. } = &mut *state;
                    let mut reset = false;
                    for (id, f) in streams.iter_mut() {
                        if f.waiting_since
                            .is_some_and(|t| t.elapsed() >= FRAME_TIMEOUT)
                            && f.error.is_none()
                        {
                            f.reset(DistributedError::transport(
                                "Shuffle peer did not acknowledge a frame",
                            ));
                            abort.push_back(*id);
                            reset = true;
                        }
                    }
                    drop(state);
                    if reset {
                        self.credit.notify();
                        self.wake.notify_one();
                    }
                    continue;
                }
                PollHeader::Frame(h) => h,
            };
            let msg = timeouts.read_body(socket, header)?;
            let progress = !matches!(msg, WireMessage::MuxPong);
            let mut state = self.state.lock();
            match msg {
                WireMessage::MuxGrantCredit {
                    stream,
                    credit_bytes,
                    acked_seq,
                } => {
                    if let Some(f) = state.streams.get_mut(&stream).filter(|f| f.error.is_none()) {
                        if acked_seq < f.acked
                            || acked_seq > f.sent
                            || credit_bytes > i64::MAX as u64
                        {
                            exn::bail!(DistributedError::data_corruption(
                                "Invalid shuffle acknowledgement"
                            ));
                        }
                        let managed = *f.managed.get_or_insert_with(|| {
                            f.window = credit_bytes as i64;
                            credit_bytes == 0
                        });
                        if managed && credit_bytes > 0 {
                            f.requested = false;
                        }
                        let bound = if managed {
                            MAX_FRAME_BYTES as i64
                        } else {
                            f.window
                        };
                        f.credit = f
                            .credit
                            .checked_add(credit_bytes as i64)
                            .filter(|c| *c <= bound)
                            .ok_or_else(|| {
                                DistributedError::data_corruption("Excess shuffle credit")
                            })?;
                        let ready = f.queue.front().is_some_and(|frame| {
                            let cost = (size_of::<Vec<u8>>() + frame.bytes.len()) as i64;
                            f.credit >= cost
                                || (!managed
                                    && f.credit > 0
                                    && f.credit == f.window
                                    && acked_seq == f.sent)
                        });
                        if let (true, Some(peer), Some(_)) =
                            (ready, &f.owner.profile, f.credit_blocked)
                        {
                            let start = f.credit_blocked.take().expect("credit timer");
                            shuffle::record(
                                peer,
                                &[(M::CreditWaitNs, start.elapsed().as_nanos() as u64)],
                            );
                        }
                        if f.acked < acked_seq || f.sent == 0 {
                            f.waiting_since =
                                (f.finish_sent || f.sent > acked_seq).then(Instant::now);
                        }
                        while f.acked < acked_seq {
                            let frame = f.flight.pop_front().expect("validated sequence");
                            f.bytes -= frame.bytes.capacity();
                            f.acked += 1;
                        }
                    }
                }
                WireMessage::MuxStreamFinishAck { stream } => {
                    if let Some(f) = state.streams.get_mut(&stream) {
                        if !f.finish_sent {
                            exn::bail!(DistributedError::data_corruption(
                                "Unexpected shuffle finish"
                            ));
                        }
                        f.flight.clear();
                        f.bytes = 0;
                        f.acked = f.sent;
                        f.done = true;
                        f.waiting_since = None;
                        self.completed.notify_all();
                    }
                }
                WireMessage::MuxStreamReset { stream, code } => {
                    if let Some(f) = state.streams.get_mut(&stream) {
                        f.reset(DistributedError::new(code, "Remote shuffle stream reset"));
                        self.completed.notify_all();
                    }
                }
                WireMessage::MuxPong => {
                    state.heartbeat = None;
                }
                _ => exn::bail!(DistributedError::data_corruption(
                    "Unexpected shuffle response"
                )),
            }
            drop(state);
            if progress {
                self.credit.notify();
            }
            self.wake.notify_one();
        }
    }
}
