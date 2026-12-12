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

//! Worker TCP listener loops, bounded request queues, and stage/control lane dispatching.

use std::collections::VecDeque;
use std::io::{self};
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::thread::{self};
use std::time::Duration;

use fastant::Instant;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::client::RpcAuthToken;
use super::framing::*;
use super::mux;
use super::reactor::IdleReturn;
use super::reactor::QueuedConn;
use super::reactor::ReadyQueue;
use super::FRAME_TIMEOUT;
use super::INITIAL_FRAME_MAX_WAIT;
use super::MAX_FRAME_BYTES;
use super::MAX_QUEUED_CONNECTIONS;
use super::MAX_QUEUED_STAGES;
use super::MAX_SPLIT_FRAME_BYTES;
use crate::distributed::protocol::WireMessage;
use crate::distributed::stage_sessions;

pub(in super::super) struct BoundedQueue<T> {
    pending: Mutex<VecDeque<T>>,
    available: Condvar,
    closed: AtomicBool,
    max_len: usize,
}

impl<T> BoundedQueue<T> {
    pub(in super::super) fn new(max_len: usize) -> Self {
        Self {
            pending: Mutex::new(VecDeque::new()),
            available: Condvar::new(),
            closed: AtomicBool::new(false),
            max_len,
        }
    }

    pub(in super::super) fn push(&self, item: T) -> Result<(), T> {
        let mut q = self.pending.lock();
        if q.len() >= self.max_len || self.closed.load(Ordering::Acquire) {
            return Err(item);
        }
        q.push_back(item);
        self.available.notify_one();
        Ok(())
    }

    pub(in super::super) fn pop(&self, shutdown: &AtomicBool) -> Option<T> {
        let mut q = self.pending.lock();
        loop {
            if let Some(item) = q.pop_front() {
                return Some(item);
            }
            if shutdown.load(Ordering::Acquire) || self.closed.load(Ordering::Acquire) {
                return None;
            }
            self.available.wait(&mut q);
        }
    }

    pub(in super::super) fn close(&self) {
        let mut q = self.pending.lock();
        self.closed.store(true, Ordering::Release);
        q.clear();
        self.available.notify_all();
    }
}

type StageSessions = stage_sessions::StageSessions<(TcpStream, TimeoutCache, WireMessage)>;
enum IncomingRequest {
    Decoded(Box<WireMessage>),
    Body(FrameHeader),
}
type StageQueue = BoundedQueue<(TcpStream, TimeoutCache, IncomingRequest)>;

#[derive(Clone)]
struct ListenerQueues {
    stages: Arc<StageSessions>,
    drains: Arc<StageQueue>,
    transfers: Arc<StageQueue>,
}

/// Fresh and idle keep-alive sockets wait in the readiness reactor rather than occupying RPC
/// worker threads. Unserved sockets are capped at `timeout.min(INITIAL_FRAME_MAX_WAIT)` so silent
/// connections cannot stay open for the full 60s keep-alive window.
/// Blocking stage/compaction requests are handed off to a separate bounded stage-execution pool
/// so inbound `PushShuffleChunk` / `CancelJob` / `Ping` leaf RPCs can never deadlock behind them.
struct ListenerPolicy {
    mux: Option<Arc<mux::MuxServer>>,
    max_frame: usize,
    timeout: Duration,
    auth: Option<RpcAuthToken>,
}

fn authenticate_connection(
    stream: &mut TcpStream,
    timeouts: &mut TimeoutCache,
    expected: &RpcAuthToken,
    initial_timeout: Duration,
) -> bool {
    let authenticated = matches!(
        timeouts.read_frame_bounded(stream, 4096, initial_timeout),
        Ok(WireMessage::Authenticate { token }) if token == *expected
    );
    let response = if authenticated {
        WireMessage::Ack
    } else {
        WireMessage::error(
            goose_ir::ErrorCode::AuthRequired,
            "Worker RPC authentication required",
        )
    };
    timeouts.write_frame(stream, &response).is_ok() && authenticated
}

fn serve_connection(
    conn: QueuedConn,
    shutdown: &Arc<AtomicBool>,
    idle_return: &IdleReturn,
    work_queues: Option<&ListenerQueues>,
    policy: &ListenerPolicy,
    respond: &impl Fn(WireMessage, Option<TcpStream>) -> WireMessage,
) {
    let QueuedConn {
        mut stream,
        served_any,
        mut timeouts,
        ..
    } = conn;
    if shutdown.load(Ordering::Acquire) {
        return;
    }
    let initial_timeout = policy.timeout.min(INITIAL_FRAME_MAX_WAIT);
    if !served_any {
        if let Some(expected) = policy.auth.as_ref() {
            // Treat an immediate clean EOF before any auth byte as a normal close.
            if timeouts
                .ensure_read_timeout(&stream, initial_timeout)
                .is_err()
            {
                return;
            }
            match stream.peek(&mut [0]) {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
            if !authenticate_connection(&mut stream, &mut timeouts, expected, initial_timeout) {
                return;
            }
            if !shutdown.load(Ordering::Acquire) {
                let _ = idle_return.return_idle(QueuedConn {
                    stream,
                    last_activity: Instant::now(),
                    served_any: true,
                    timeouts,
                });
            }
            return;
        }
    }
    let Ok(header) = timeouts.read_header(&mut stream, policy.max_frame, policy.timeout) else {
        return;
    };
    if let Some(queues) = work_queues.filter(|_| is_bulk_tag(header.tag)) {
        if let Err((mut s, mut tc, _)) =
            queues
                .transfers
                .push((stream, timeouts, IncomingRequest::Body(header)))
        {
            let _ = tc.write_frame(
                &mut s,
                &WireMessage::error(
                    goose_ir::ErrorCode::QuotaExceeded,
                    "Worker transfer queue is saturated",
                ),
            );
        }
        return;
    }
    let msg = match timeouts.read_body(&mut stream, header) {
        Ok(msg) => msg,
        Err(e) if e.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
            let _ =
                timeouts.write_frame(&mut stream, &WireMessage::error(e.code, e.message.clone()));
            return;
        }
        Err(_) => return,
    };
    if matches!(msg, WireMessage::OpenShuffleMux) {
        if let Some(mux) = &policy.mux {
            mux.accept(stream, shutdown.clone());
        }
        return;
    }
    if let Some(queues) = work_queues {
        if msg.is_blocking_stage_message() || msg.drains_job() || msg.transfers_shuffle() {
            let accepted = if msg.drains_job() {
                queues
                    .drains
                    .push((stream, timeouts, IncomingRequest::Decoded(Box::new(msg))))
                    .map_err(|(s, tc, _)| (s, tc))
            } else if msg.transfers_shuffle() {
                queues
                    .transfers
                    .push((stream, timeouts, IncomingRequest::Decoded(Box::new(msg))))
                    .map_err(|(s, tc, _)| (s, tc))
            } else {
                queues
                    .stages
                    .push((stream, timeouts, msg))
                    .map_err(|(s, tc, _)| (s, tc))
            };
            if let Err((mut s, mut tc)) = accepted {
                let _ = tc.write_frame(
                    &mut s,
                    &WireMessage::error(
                        goose_ir::ErrorCode::QuotaExceeded,
                        "Worker request queue is saturated",
                    ),
                );
            }
            return;
        }
    }
    if timeouts
        .write_frame(&mut stream, &respond(msg, None))
        .is_err()
    {
        return;
    }
    if !shutdown.load(Ordering::Acquire) {
        let _ = idle_return.return_idle(QueuedConn {
            stream,
            last_activity: Instant::now(),
            served_any: true,
            timeouts,
        });
    }
}

#[cfg(test)]
pub(crate) fn start_listener(
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    credit_server: bool,
    respond: impl Fn(WireMessage) -> WireMessage + Send + Sync + 'static,
) -> io::Result<JoinHandle<()>> {
    start_listener_with_auth(listener, shutdown, credit_server, None, respond)
}

pub(crate) fn start_listener_with_auth(
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    credit_server: bool,
    auth: Option<RpcAuthToken>,
    respond: impl Fn(WireMessage) -> WireMessage + Send + Sync + 'static,
) -> io::Result<JoinHandle<()>> {
    start_stage_listener(
        listener,
        shutdown,
        credit_server,
        auth,
        None,
        move |msg, _| respond(msg),
    )
}

pub(crate) fn start_stage_listener(
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    credit_server: bool,
    auth: Option<RpcAuthToken>,
    mux: Option<Arc<mux::MuxServer>>,
    respond: impl Fn(WireMessage, Option<TcpStream>) -> WireMessage + Send + Sync + 'static,
) -> io::Result<JoinHandle<()>> {
    listener.set_nonblocking(true)?;
    let (idle_return, mut idle_rx) = IdleReturn::channel(MAX_QUEUED_CONNECTIONS)?;
    let respond = Arc::new(respond);
    let (stage_threads, split_threads) = pool_sizes(host_cpus());
    let pool_size = if credit_server {
        split_threads
    } else {
        stage_threads
    };
    let (limit, timeout) = if credit_server {
        (MAX_SPLIT_FRAME_BYTES, Duration::from_secs(2))
    } else {
        (MAX_FRAME_BYTES, FRAME_TIMEOUT)
    };
    let policy = Arc::new(ListenerPolicy {
        mux,
        max_frame: limit,
        timeout,
        auth,
    });
    let initial_timeout = policy.timeout.min(INITIAL_FRAME_MAX_WAIT);
    let listener_name = if credit_server {
        "goose-credit-listener"
    } else {
        "goose-worker-listener"
    };
    let context = goose_ir::GlobalContext::current();
    thread::Builder::new()
        .name(listener_name.into())
        .spawn(move || {
            let _context = context.enter();
            let ready_queue = Arc::new(ReadyQueue::new(MAX_QUEUED_CONNECTIONS));
            let work_queues = (!credit_server).then(|| {
                let idle = Arc::clone(&idle_return);
                let respond = respond.clone();
                let sh = shutdown.clone();
                let stage = StageSessions::new(
                    MAX_QUEUED_STAGES,
                    stage_threads,
                    move |(mut stream, mut timeouts, msg)| {
                        let output = match msg {
                            WireMessage::RunStage {
                                stream_results: true,
                                ..
                            } => match stream.try_clone() {
                                Ok(socket) => Some(socket),
                                Err(_) => return,
                            },
                            _ => None,
                        };
                        let streaming = output.is_some();
                        let reply = respond(msg, output);
                        let reusable =
                            !streaming || matches!(&reply, WireMessage::StageResult { .. });
                        if timeouts.write_frame(&mut stream, &reply).is_ok()
                            && reusable
                            && !sh.load(Ordering::Acquire)
                        {
                            let _ = idle.return_idle(QueuedConn {
                                stream,
                                last_activity: Instant::now(),
                                served_any: true,
                                timeouts,
                            });
                        }
                    },
                );
                ListenerQueues {
                    stages: stage,
                    drains: Arc::new(StageQueue::new(MAX_QUEUED_STAGES)),
                    transfers: Arc::new(StageQueue::new(MAX_QUEUED_STAGES)),
                }
            });
            let mut workers =
                Vec::with_capacity(pool_size + usize::from(!credit_server) * stage_threads);
            for idx in 0..pool_size {
                let rq = Arc::clone(&ready_queue);
                let idle = Arc::clone(&idle_return);
                let queues = work_queues.clone();
                let sh = Arc::clone(&shutdown);
                let policy = Arc::clone(&policy);
                let resp = Arc::clone(&respond);
                let name = if credit_server {
                    format!("goose-credit-rpc-{idx}")
                } else {
                    format!("goose-worker-rpc-{idx}")
                };
                let context = context.clone();
                if let Ok(handle) = thread::Builder::new().name(name).spawn(move || {
                    let _context = context.enter();
                    while let Some(conn) = rq.pop(&sh) {
                        serve_connection(conn, &sh, &idle, queues.as_ref(), &policy, resp.as_ref());
                    }
                }) {
                    workers.push(handle);
                }
            }
            if let Some(queues) = &work_queues {
                for (name, sq, count) in [
                    ("drain", &queues.drains, 2),
                    ("shuffle", &queues.transfers, split_threads),
                ] {
                    for idx in 0..count {
                        let sq = Arc::clone(sq);
                        let idle = Arc::clone(&idle_return);
                        let sh = Arc::clone(&shutdown);
                        let resp = Arc::clone(&respond);
                        let context = context.clone();
                        if let Ok(handle) = thread::Builder::new()
                            .name(format!("goose-worker-{name}-{idx}"))
                            .spawn(move || {
                                let _context = context.enter();
                                while let Some((mut stream, mut timeouts, request)) = sq.pop(&sh) {
                                    let reply = match request {
                                        IncomingRequest::Decoded(msg) => resp(*msg, None),
                                        IncomingRequest::Body(header) => {
                                            match read_transfer_request(
                                                &mut stream,
                                                &mut timeouts,
                                                header,
                                            ) {
                                                Ok(Some(msg)) => resp(msg, None),
                                                Ok(None) => {
                                                    WireMessage::RestoredPrefix { count: 0 }
                                                }
                                                Err(e) => {
                                                    let _ = timeouts.write_frame(
                                                        &mut stream,
                                                        &WireMessage::error(
                                                            e.code,
                                                            e.message.clone(),
                                                        ),
                                                    );
                                                    continue;
                                                }
                                            }
                                        }
                                    };
                                    if timeouts.write_frame(&mut stream, &reply).is_ok()
                                        && !sh.load(Ordering::Acquire)
                                    {
                                        let _ = idle.return_idle(QueuedConn {
                                            stream,
                                            last_activity: Instant::now(),
                                            served_any: true,
                                            timeouts,
                                        });
                                    }
                                }
                            })
                        {
                            workers.push(handle);
                        }
                    }
                }
            }
            super::reactor::run_reactor(
                listener,
                &shutdown,
                &mut idle_rx,
                &ready_queue,
                MAX_QUEUED_CONNECTIONS,
                initial_timeout,
            );
            idle_return.close();
            ready_queue.close();
            if let Some(queues) = &work_queues {
                queues.stages.close();
                queues.drains.close();
                queues.transfers.close();
            }
            for handle in workers {
                let _ = handle.join();
            }
            if let Some(mux) = &policy.mux {
                mux.close();
            }
        })
}
