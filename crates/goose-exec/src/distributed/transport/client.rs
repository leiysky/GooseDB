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

//! Worker RPC authentication context, connection pooling, and outbound RPC / shuffle push clients.

use std::hash::BuildHasher;
use std::io::{self};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use exn::Exn;
use fastant::Instant;
use parking_lot::Mutex;

use super::CONNECT_TIMEOUT;
use super::FRAME_TIMEOUT;
use super::MAX_FRAME_BYTES;
use super::PUSH_SHUFFLE_HEADER_BYTES;
use super::STAGE_TIMEOUT;
use super::framing::*;
use super::mux_client;
use crate::distributed::DistributedError;
use crate::distributed::protocol::ScanCreditEndpoint;
use crate::distributed::protocol::WireMessage;
use crate::distributed::result_stream;

/// Shared bearer token used to authenticate each fresh direct worker connection.
#[derive(Clone)]
pub struct RpcAuthToken {
    value: Arc<str>,
    fingerprint: u64,
}

impl std::fmt::Debug for RpcAuthToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RpcAuthToken([redacted])")
    }
}

impl PartialEq for RpcAuthToken {
    fn eq(&self, other: &Self) -> bool {
        let a = self.value.as_bytes();
        let b = other.value.as_bytes();
        if Arc::ptr_eq(&self.value, &other.value) {
            return true;
        }
        // In a handshake self is the presented value. Visit every supplied byte,
        // regardless of the expected length or first mismatching position.
        let mut diff = a.len() ^ b.len();
        for (i, &byte) in a.iter().enumerate() {
            diff |= usize::from(std::hint::black_box(byte ^ b.get(i).copied().unwrap_or(0)));
        }
        std::hint::black_box(diff) == 0
    }
}

impl Eq for RpcAuthToken {}

impl RpcAuthToken {
    pub fn new(value: impl Into<Arc<str>>) -> Self {
        let value = value.into();
        let fingerprint = goose_ir::hash::TableHashBuilder.hash_one(&value);
        Self { value, fingerprint }
    }

    pub(in super::super) fn value(&self) -> &str {
        &self.value
    }
}

thread_local! {
    static RPC_AUTH: std::cell::RefCell<Option<RpcAuthToken>> = const { std::cell::RefCell::new(None) };
}

pub struct RpcAuthScope(Option<RpcAuthToken>, std::marker::PhantomData<*mut ()>);

impl RpcAuthScope {
    pub fn enter(token: Option<&RpcAuthToken>) -> Self {
        Self(RPC_AUTH.replace(token.cloned()), std::marker::PhantomData)
    }
}

impl Drop for RpcAuthScope {
    fn drop(&mut self) {
        RPC_AUTH.replace(self.0.take());
    }
}

pub fn spawn_rpc<'scope, 'env, T: Send + 'scope>(
    scope: &'scope std::thread::Scope<'scope, 'env>,
    run: impl FnOnce() -> T + Send + 'scope,
) -> std::thread::ScopedJoinHandle<'scope, T> {
    let token = RPC_AUTH.with(|auth| auth.borrow().clone());
    let deadline = goose_vector::QueryDeadline::current();
    let budget = goose_vector::ScanByteBudget::current();
    scope.spawn(crate::global::with_current(move || {
        let _auth = RpcAuthScope::enter(token.as_ref());
        let _deadline = deadline.enter();
        let _budget = budget.enter();
        run()
    }))
}

fn authenticate_stream(
    stream: &mut TcpStream,
    timeouts: &mut TimeoutCache,
    token: &RpcAuthToken,
) -> exn::Result<(), DistributedError> {
    timeouts.write_frame(
        stream,
        &WireMessage::Authenticate {
            token: token.clone(),
        },
    )?;
    match timeouts.read_frame_bounded(stream, 4096, CONNECT_TIMEOUT)? {
        WireMessage::Ack => Ok(()),
        _ => exn::bail!(DistributedError::new(
            goose_ir::ErrorCode::AuthRequired,
            "Worker RPC authentication rejected"
        )),
    }
}

#[derive(Clone, Default)]
pub(super) struct ConnectionScope {
    credit: Option<u64>,
    auth: Option<RpcAuthToken>,
}

impl ConnectionScope {
    pub(super) fn current(credit: Option<u64>) -> Self {
        Self {
            credit,
            auth: RPC_AUTH.with(|auth| auth.borrow().clone()),
        }
    }

    pub(super) fn matches(&self, other: &Self) -> bool {
        self.credit == other.credit
            && self.auth.as_ref().map(|auth| auth.fingerprint)
                == other.auth.as_ref().map(|auth| auth.fingerprint)
            && self.auth == other.auth
    }
}

pub(super) struct PooledStream {
    pub(super) stream: TcpStream,
    pub(super) timeouts: TimeoutCache,
}

impl std::ops::Deref for PooledStream {
    type Target = TcpStream;

    fn deref(&self) -> &Self::Target {
        &self.stream
    }
}

impl std::ops::DerefMut for PooledStream {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.stream
    }
}

pub(super) type IdleEntry<T> = (String, ConnectionScope, Instant, T);
type IdleConnection = IdleEntry<PooledStream>;

/// Idle keep-alive sockets retained for one peer in a small cluster.
pub(super) const MAX_IDLE_PER_PEER: usize = 8;
/// Total idle budget across peers and authentication scopes.
pub(super) const MAX_IDLE_CONNECTIONS: usize = 256;
/// An idle socket older than this is closed rather than reused.
pub(super) const IDLE_CONNECTION_TTL: Duration = Duration::from_secs(30);

pub(super) fn retain_idle<T>(
    idle: &mut Vec<IdleEntry<T>>,
    addr: &str,
    scope: ConnectionScope,
    now: Instant,
    conn: T,
) -> bool {
    idle.retain(|(_, _, since, _)| now.saturating_duration_since(*since) < IDLE_CONNECTION_TTL);
    let same_peer = idle.iter().filter(|entry| entry.0 == addr).count();
    // A return below either cap needs no census of the other endpoints.
    let wide = same_peer >= 4
        && idle.len() >= 32
        && idle
            .iter()
            .map(|entry| entry.0.as_str())
            .collect::<goose_ir::hash::TableSet<_>>()
            .len()
            > 32;
    let cap = if wide { 4 } else { MAX_IDLE_PER_PEER };
    if same_peer >= cap {
        // Retire excess sockets as a formerly small cluster grows. Keep a
        // socket for a new scope even if the peer was full of another scope.
        let mut excess = same_peer - cap;
        idle.retain(|entry| {
            if entry.0 == addr && excess != 0 {
                excess -= 1;
                false
            } else {
                true
            }
        });
        if let Some(i) = idle
            .iter()
            .position(|entry| entry.0 == addr && !entry.1.matches(&scope))
        {
            idle.remove(i);
        } else {
            return false;
        }
    } else if idle.len() >= MAX_IDLE_CONNECTIONS {
        idle.remove(0);
    }
    idle.push((addr.to_owned(), scope, now, conn));
    true
}

// Bound idle connections across worker and coordinator endpoints.
#[derive(Default)]
pub(crate) struct ConnectionPool {
    idle: Mutex<Vec<IdleConnection>>,
    pub(super) mux: Mutex<Vec<(String, ConnectionScope, Arc<mux_client::Peer>)>>,
}

impl ConnectionPool {
    pub(super) fn checkout(
        &self,
        addr: &str,
        scope: &ConnectionScope,
    ) -> exn::Result<PooledStream, DistributedError> {
        self.checkout_with_status(addr, scope)
            .map(|(pooled, _)| pooled)
    }

    fn checkout_with_status(
        &self,
        addr: &str,
        scope: &ConnectionScope,
    ) -> exn::Result<(PooledStream, bool), DistributedError> {
        rpc_timeout(CONNECT_TIMEOUT)?;
        loop {
            let cached = {
                let mut idle = self.idle.lock();
                idle.iter()
                    .rposition(|(peer, job, _, _)| peer == addr && job.matches(scope))
                    .map(|i| idle.swap_remove(i))
            };
            let Some((_, _, since, pooled)) = cached else {
                return Self::connect_fresh(addr, scope).map(|conn| (conn, false));
            };
            if since.elapsed() < IDLE_CONNECTION_TTL && pooled.stream.set_nonblocking(true).is_ok()
            {
                let healthy = matches!(pooled.stream.peek(&mut [0]), Err(e) if e.kind() == io::ErrorKind::WouldBlock);
                if healthy && pooled.stream.set_nonblocking(false).is_ok() {
                    return Ok((pooled, true));
                }
            }
        }
    }

    fn connect_fresh(
        addr: &str,
        scope: &ConnectionScope,
    ) -> exn::Result<PooledStream, DistributedError> {
        let context = format!("Failed to connect to worker {addr}");
        let mut stream = connect(addr).map_err(|error| frame_error(&context, error))?;
        let mut timeouts = TimeoutCache::default();
        if let Some(token) = &scope.auth {
            authenticate_stream(&mut stream, &mut timeouts, token)?;
        }
        Ok(PooledStream { stream, timeouts })
    }

    pub(super) fn send_request(
        &self,
        addr: &str,
        scope: &ConnectionScope,
        prefix: &[u8],
        body: &[u8],
    ) -> exn::Result<(PooledStream, bool, Instant), DistributedError> {
        let (mut conn, mut reused) = self.checkout_with_status(addr, scope)?;
        loop {
            let started = Instant::now();
            let mut disconnected = false;
            match conn.timeouts.write_payload_parts(
                &mut conn.stream,
                prefix,
                body,
                &mut disconnected,
            ) {
                Ok(()) => return Ok((conn, reused, started)),
                Err(_) if reused && disconnected => {
                    drop(conn);
                    conn = Self::connect_fresh(addr, scope)?;
                    reused = false;
                }
                Err(err) => return Err(prefix_worker_error(addr, err)),
            }
        }
    }

    pub(super) fn release(&self, addr: &str, scope: ConnectionScope, stream: PooledStream) {
        let now = Instant::now();
        retain_idle(&mut self.idle.lock(), addr, scope, now, stream);
    }
}

// A scan credit listener belongs to one job. Its port can be rebound before the
// previous accepted socket has observed shutdown.
pub(in super::super) fn clear_credit_connections(job: u64) {
    crate::ExecGlobalContext::current()
        .rpc_pool()
        .idle
        .lock()
        .retain(|(_, owner, _, _)| owner.credit != Some(job));
}

fn prefix_worker_error(addr: &str, err: Exn<DistributedError>) -> Exn<DistributedError> {
    let code = err.code;
    let msg = format!("Worker {addr}: {}", err.message);
    err.raise(DistributedError::new(code, msg))
}

pub(in super::super) fn unwrap_rpc_response(
    addr: &str,
    resp: WireMessage,
) -> exn::Result<WireMessage, DistributedError> {
    match resp {
        WireMessage::Error {
            code,
            message,
            report,
        } => {
            let mut err =
                DistributedError::new(code, format!("Remote worker {addr} error: {message}"));
            if let Some(mut rep) = report {
                rep.context.merge_missing(&goose_ir::ErrorContext {
                    worker_id: Some(addr.to_owned()),
                    ..Default::default()
                });
                rep.enforce_bounds();
                err = err.with_report(*rep);
            } else {
                err = err.with_context(goose_ir::ErrorContext {
                    worker_id: Some(addr.to_owned()),
                    ..Default::default()
                });
            }
            exn::bail!(err);
        }
        resp => Ok(resp),
    }
}

pub(in super::super) fn decode_push_outcome(
    resp: WireMessage,
    on_error: impl FnOnce(String) -> String,
    on_unexpected: impl FnOnce(WireMessage) -> String,
) -> exn::Result<PushOutcome, DistributedError> {
    match resp {
        WireMessage::PushShuffleAck => Ok(PushOutcome::Accepted),
        WireMessage::PushShuffleBackpressure { retry_micros } => {
            Ok(PushOutcome::Backpressure(retry_micros))
        }
        WireMessage::Error {
            code,
            message,
            report,
        } => {
            let mut err = DistributedError::new(code, on_error(message));
            if let Some(rep) = report {
                err = err.with_report(*rep);
            }
            exn::bail!(err)
        }
        other => exn::bail!(DistributedError::transport(on_unexpected(other))),
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(in super::super) struct RpcTiming {
    /// Post-connect RPC duration (`write_payload` + `read_frame`), excluding TCP connect
    /// and optional authentication handshake.
    pub(in super::super) rpc_ns: u64,
    /// `true` when executed on an already-established pooled keep-alive connection.
    pub(in super::super) reused: bool,
    /// Kernel-measured TCP RTT in nanoseconds (`TCP_INFO` `tcpi_min_rtt`, falling back to
    /// `tcpi_rtt`) on Linux when available.
    pub(in super::super) kernel_rtt_ns: Option<u64>,
}

#[cfg(target_os = "linux")]
fn tcp_info_rtt_ns(stream: &TcpStream) -> Option<u64> {
    use std::ffi::c_int;
    use std::ffi::c_void;
    use std::os::fd::AsRawFd;

    // Linux UAPI `struct tcp_info` prefix through `tcpi_min_rtt` (`<linux/tcp.h>`).
    // Up to offset 104 every field is `u8` or `u32` (8 + 24 * 4 = 104, 8-byte aligned),
    // so byte offsets are identical on x86_64, aarch64, and 32-bit Linux targets.
    #[repr(C)]
    struct LinuxTcpInfoPrefix {
        state: u8,
        _byte_fields: [u8; 7],
        _pre_rtt: [u32; 15],
        rtt: u32,
        rttvar: u32,
        _post_rtt: [u32; 7],
        _u64_fields: [u64; 4],
        _segs: [u32; 3],
        min_rtt: u32,
    }

    const _: () = {
        assert!(std::mem::offset_of!(LinuxTcpInfoPrefix, rtt) == 68);
        assert!(std::mem::offset_of!(LinuxTcpInfoPrefix, min_rtt) == 148);
        assert!(std::mem::size_of::<LinuxTcpInfoPrefix>() == 152);
    };

    const IPPROTO_TCP: c_int = 6;
    const TCP_INFO: c_int = 11;
    const TCP_ESTABLISHED: u8 = 1;
    const RTT_END_OFFSET: u32 = 72;
    const MIN_RTT_END_OFFSET: u32 = 152;

    unsafe extern "C" {
        fn getsockopt(
            sockfd: c_int,
            level: c_int,
            optname: c_int,
            optval: *mut c_void,
            optlen: *mut u32,
        ) -> c_int;
    }

    let mut info = std::mem::MaybeUninit::<LinuxTcpInfoPrefix>::zeroed();
    let mut len = std::mem::size_of::<LinuxTcpInfoPrefix>() as u32;
    // SAFETY: `stream` owns a live TCP socket fd; `info` points to `len` writable bytes and
    // Linux `getsockopt(TCP_INFO)` writes at most `len` bytes into it, updating `len`.
    let rc = unsafe {
        getsockopt(
            stream.as_raw_fd(),
            IPPROTO_TCP,
            TCP_INFO,
            info.as_mut_ptr().cast::<c_void>(),
            &mut len,
        )
    };
    if rc != 0 || len < RTT_END_OFFSET {
        return None;
    }
    // SAFETY: `info` was zero-initialized before `getsockopt` and consists solely of primitive
    // integer fields.
    let info = unsafe { info.assume_init() };
    if info.state != TCP_ESTABLISHED {
        return None;
    }
    let rtt_us = if len >= MIN_RTT_END_OFFSET && info.min_rtt > 0 && info.min_rtt != u32::MAX {
        info.min_rtt
    } else if info.rtt > 0 {
        info.rtt
    } else {
        return None;
    };
    Some(u64::from(rtt_us).saturating_mul(1_000))
}

#[cfg(not(target_os = "linux"))]
fn tcp_info_rtt_ns(_stream: &TcpStream) -> Option<u64> {
    None
}

struct ResultReceiver<'a> {
    sink: &'a crate::engine::RootOutput,
    pool: Arc<crate::MemoryPool>,
    on_failure: &'a mut dyn FnMut(&DistributedError),
}

fn exchange_payload_typed_timed(
    addr: &str,
    payload: &[u8],
    timeout: Duration,
    credit_scope: Option<u64>,
    mut output: Option<ResultReceiver<'_>>,
    receive_pool: Option<&Arc<crate::MemoryPool>>,
) -> exn::Result<(WireMessage, RpcTiming), DistributedError> {
    // Never replay a partially written request. A checkout error precedes every byte.
    let scope = ConnectionScope::current(credit_scope);
    let pool = crate::ExecGlobalContext::current().rpc_pool();
    let (mut pooled, reused, since) = pool.send_request(addr, &scope, payload, &[])?;
    let result = (|| loop {
        let reply = pooled
            .timeouts
            .read_frame_bounded_in(
                &mut pooled.stream,
                MAX_FRAME_BYTES,
                goose_vector::QueryDeadline::current().cap(timeout),
                receive_pool.or_else(|| output.as_ref().map(|receiver| &receiver.pool)),
            )
            .map_err(|e| prefix_worker_error(addr, e))?;
        let WireMessage::StageResultBatch { bytes } = reply else {
            return Ok(reply);
        };
        let Some(receiver) = output.as_mut() else {
            exn::bail!(DistributedError::data_corruption(
                "Unrequested result stream"
            ));
        };
        if let Err(err) = result_stream::deliver(receiver.sink, receiver.pool.clone(), bytes) {
            // Stopping this stream can immediately cancel an overlapping producer.
            // Preserve the delivery error before the producer can report cancellation.
            (receiver.on_failure)(&err);
            let _ = pooled
                .timeouts
                .write_frame(&mut pooled.stream, &WireMessage::StopResultStream);
            return Err(err);
        }
        pooled
            .timeouts
            .write_frame(&mut pooled.stream, &WireMessage::ResultCredit)?;
    })();
    let rpc_ns = since.elapsed().as_nanos().min(u64::MAX as u128) as u64;
    let kernel_rtt_ns = if result.is_ok() {
        tcp_info_rtt_ns(&pooled.stream)
    } else {
        None
    };
    // A failed worker can have a credit frame in flight. Only the successful
    // terminal stage frame proves that both ends finished this conversation.
    if matches!(&result, Ok(WireMessage::StageResult { .. }))
        || (output.is_none() && result.is_ok())
    {
        pool.release(addr, scope, pooled);
    }
    result.map(|reply| {
        (
            reply,
            RpcTiming {
                rpc_ns,
                reused,
                kernel_rtt_ns,
            },
        )
    })
}

/// Outcome of a non-blocking `PushShuffleChunk` RPC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PushOutcome {
    Accepted,
    Backpressure(u32),
}

impl PushOutcome {
    pub(in super::super) fn retry_delay(self) -> Option<Duration> {
        match self {
            Self::Accepted => None,
            Self::Backpressure(micros) => {
                Some(Duration::from_micros(u64::from(micros).clamp(100, 5_000)))
            }
        }
    }
}

/// Blocking wrapper around [`push_chunk_vectored`] that yields and retries on
/// [`PushOutcome::Backpressure`].
pub(crate) fn push_chunk_blocking(
    addr: &str,
    job_id: u64,
    exchange_id: u64,
    bucket_id: u16,
    chunk_bytes: &[u8],
    cancelled: Option<&AtomicBool>,
) -> exn::Result<(), DistributedError> {
    loop {
        if cancelled.is_some_and(|c| c.load(Ordering::Acquire))
            || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
        {
            exn::bail!(DistributedError::cancelled("Worker job cancelled"));
        }
        let outcome = push_chunk_vectored(addr, job_id, exchange_id, bucket_id, chunk_bytes)?;
        let Some(delay) = outcome.retry_delay() else {
            return Ok(());
        };
        thread::sleep(delay);
    }
}

/// Restore drained buckets with one acknowledgement per bounded batch. After a
/// partial admission only the unaccepted suffix goes through the blocking path.
pub(in super::super) fn restore_exchange_chunks(
    addr: &str,
    job_id: u64,
    exchange_id: u64,
    chunks: Vec<(u16, Vec<u8>)>,
    cancelled: &AtomicBool,
) -> exn::Result<(), DistributedError> {
    let mut iter = chunks.into_iter().peekable();
    while let Some(first) = iter.next() {
        if cancelled.load(Ordering::Acquire)
            || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
        {
            exn::bail!(DistributedError::cancelled("Worker job cancelled"));
        }
        // Tag, job, exchange and count precede the (bucket, length, bytes) entries.
        let mut size = 1 + 8 + 8 + 4 + 2 + 4 + first.1.len();
        let mut batch = vec![first];
        while batch.len() < WireMessage::MAX_RESTORE_CHUNKS {
            let Some(next) =
                iter.next_if(|(_, bytes)| size + 6 + bytes.len() <= WireMessage::MAX_RESTORE_BYTES)
            else {
                break;
            };
            size += 6 + next.1.len();
            batch.push(next);
        }
        if batch.len() > 1 {
            let request = WireMessage::RestoreExchangeChunks {
                job_id,
                exchange_id,
                chunks: batch,
            };
            let reply = send_rpc_typed(addr, &request)?;
            let WireMessage::RestoreExchangeChunks { chunks, .. } = request else {
                unreachable!()
            };
            batch = chunks;
            match reply {
                WireMessage::PushShuffleAck => continue,
                WireMessage::RestoredPrefix { count } if (count as usize) < batch.len() => {
                    batch.drain(..count as usize);
                }
                _ => exn::bail!(DistributedError::data_corruption(
                    "Invalid restore acknowledgement"
                )),
            }
        }
        for (bucket, bytes) in batch {
            push_chunk_blocking(addr, job_id, exchange_id, bucket, &bytes, Some(cancelled))?;
        }
    }
    Ok(())
}

/// Sends a `WireMessage::PushShuffleChunk` without allocating a second buffer by streaming the
/// 27-byte frame/message header and `chunk_bytes` directly with `write_vectored`.
pub(crate) fn push_chunk_vectored(
    addr: &str,
    job_id: u64,
    exchange_id: u64,
    bucket_id: u16,
    chunk_bytes: &[u8],
) -> exn::Result<PushOutcome, DistributedError> {
    let payload_len = PUSH_SHUFFLE_HEADER_BYTES
        .checked_add(chunk_bytes.len())
        .ok_or_else(|| DistributedError::transport("TCP shuffle frame length overflow"))?;
    if payload_len > MAX_FRAME_BYTES {
        exn::bail!(DistributedError::transport(format!(
            "TCP frame exceeds {MAX_FRAME_BYTES} bytes"
        )));
    }
    let mut header = [0u8; PUSH_SHUFFLE_HEADER_BYTES];
    header[0] = WireMessage::PUSH_SHUFFLE_CHUNK_TAG;
    header[1..9].copy_from_slice(&job_id.to_le_bytes());
    header[9..17].copy_from_slice(&exchange_id.to_le_bytes());
    header[17..19].copy_from_slice(&bucket_id.to_le_bytes());
    header[19..23].copy_from_slice(&(chunk_bytes.len() as u32).to_le_bytes());

    let scope = ConnectionScope::current(None);
    let pool = crate::ExecGlobalContext::current().rpc_pool();
    let (mut pooled, _, _) = pool.send_request(addr, &scope, &header, chunk_bytes)?;
    let resp = pooled
        .timeouts
        .read_frame_bounded(&mut pooled.stream, MAX_FRAME_BYTES, FRAME_TIMEOUT)
        .map_err(|e| prefix_worker_error(addr, e))?;
    pool.release(addr, scope, pooled);
    decode_push_outcome(
        resp,
        |msg| format!("Remote worker {addr} error: {msg}"),
        |_| format!("Unexpected shuffle acknowledgement from {addr}"),
    )
}

/// A fresh, idempotent health check independent of any stale pooled socket.
pub fn probe_worker(addr: &str) -> exn::Result<(), DistributedError> {
    let mut stream = connect(addr).map_err(|e| DistributedError::transport(e.to_string()))?;
    let mut timeouts = TimeoutCache::default();
    if let Some(token) = RPC_AUTH.with(|auth| auth.borrow().clone()) {
        authenticate_stream(&mut stream, &mut timeouts, &token)?;
    }
    timeouts.write_frame(&mut stream, &WireMessage::ping())?;
    match timeouts.read_frame_bounded(&mut stream, 4096, CONNECT_TIMEOUT)? {
        WireMessage::Pong { .. } => Ok(()),
        WireMessage::Error {
            code,
            message,
            report,
        } => {
            let mut err = DistributedError::new(code, message);
            if let Some(rep) = report {
                err = err.with_report(*rep);
            }
            Err(err.into())
        }
        _ => exn::bail!(DistributedError::transport(
            "Unexpected health check response"
        )),
    }
}

pub fn send_rpc_typed(addr: &str, msg: &WireMessage) -> exn::Result<WireMessage, DistributedError> {
    send_rpc_typed_timed(addr, msg).map(|(reply, _)| reply)
}

pub(in super::super) fn send_rpc_typed_in_pool(
    addr: &str,
    msg: &WireMessage,
    receive_pool: &Arc<crate::MemoryPool>,
) -> exn::Result<WireMessage, DistributedError> {
    send_rpc_typed_timed_in_pool(addr, msg, Some(receive_pool)).map(|(reply, _)| reply)
}

pub(in super::super) fn send_rpc_typed_timed(
    addr: &str,
    msg: &WireMessage,
) -> exn::Result<(WireMessage, RpcTiming), DistributedError> {
    send_rpc_typed_timed_in_pool(addr, msg, None)
}

fn send_rpc_typed_timed_in_pool(
    addr: &str,
    msg: &WireMessage,
    receive_pool: Option<&Arc<crate::MemoryPool>>,
) -> exn::Result<(WireMessage, RpcTiming), DistributedError> {
    let cleanup = matches!(
        msg,
        WireMessage::CancelJob { .. } | WireMessage::ClearJob { .. }
    );
    let _cleanup = cleanup.then(|| goose_vector::QueryDeadline::default().replace());
    let deadline = msg.stage_deadline();
    let _scope = deadline.enter();
    let timeout = if matches!(
        msg,
        WireMessage::RunStage { .. } | WireMessage::RunSinkStage { .. }
    ) {
        msg.stage_deadline()
            .remaining_ms()
            .map(Duration::from_millis)
            .unwrap_or(STAGE_TIMEOUT)
    } else {
        FRAME_TIMEOUT
    };
    let credit_scope = match msg {
        WireMessage::ChargeScanBytes { job_id, .. } => Some(*job_id),
        _ => None,
    };
    let result = send_scoped_rpc_typed_timed(addr, msg, timeout, credit_scope, receive_pool);
    if result.is_err() && goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
        exn::bail!(DistributedError::new(
            goose_ir::ErrorCode::Cancelled,
            "Query deadline expired"
        ));
    }
    result
}

pub fn send_rpc(addr: &str, msg: &WireMessage) -> exn::Result<WireMessage, DistributedError> {
    send_rpc_typed(addr, msg)
}

pub(in super::super) fn send_scan_charge(
    endpoint: &ScanCreditEndpoint,
    msg: &WireMessage,
) -> exn::Result<WireMessage, DistributedError> {
    send_scoped_rpc_typed(&endpoint.addr, msg, FRAME_TIMEOUT, Some(endpoint.instance))
}

/// Cleanup is optional. A lost reply or a peer without this message can
/// at worst leave frames resident until the normal end-of-job cleanup.
pub(in super::super) fn release_attempts(
    addr: &str,
    job_id: u64,
    instance_id: u64,
    attempts: Vec<u64>,
) {
    // Name resolution is synchronous and can outlive the cleanup budget.
    // Leave hostname-based workers to the normal end-of-job cleanup.
    if addr.parse::<std::net::SocketAddr>().is_err() {
        return;
    }
    // Bound connection checkout, authentication and writes as well as
    // the response. Entering a deadline preserves a shorter query deadline.
    const LIMIT_MS: u64 = 100;
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(LIMIT_MS)).enter();
    let _ = send_scoped_rpc_typed(
        addr,
        &WireMessage::ReleaseAttempts {
            job_id,
            instance_id,
            attempts,
        },
        Duration::from_millis(LIMIT_MS),
        None,
    );
}

pub(in super::super) fn read_static_progress(
    addr: &str,
    job_id: u64,
) -> exn::Result<WireMessage, DistributedError> {
    send_scoped_rpc_typed(
        addr,
        &WireMessage::ReadStaticProgress { job_id },
        Duration::from_millis(100),
        None,
    )
}

pub(in super::super) fn send_result_stage(
    addr: &str,
    msg: &WireMessage,
    output: &crate::engine::RootOutput,
    pool: Arc<crate::MemoryPool>,
    mut on_failure: impl FnMut(&DistributedError),
) -> exn::Result<WireMessage, DistributedError> {
    let _deadline = msg.stage_deadline().enter();
    let (reply, _) = exchange_payload_typed_timed(
        addr,
        &msg.encode(),
        STAGE_TIMEOUT,
        None,
        Some(ResultReceiver {
            sink: output,
            pool,
            on_failure: &mut on_failure,
        }),
        None,
    )?;
    unwrap_rpc_response(addr, reply)
}

fn send_scoped_rpc_typed(
    addr: &str,
    msg: &WireMessage,
    timeout: Duration,
    credit_scope: Option<u64>,
) -> exn::Result<WireMessage, DistributedError> {
    send_scoped_rpc_typed_timed(addr, msg, timeout, credit_scope, None).map(|(resp, _)| resp)
}

fn send_scoped_rpc_typed_timed(
    addr: &str,
    msg: &WireMessage,
    timeout: Duration,
    credit_scope: Option<u64>,
    receive_pool: Option<&Arc<crate::MemoryPool>>,
) -> exn::Result<(WireMessage, RpcTiming), DistributedError> {
    let timeout = goose_vector::QueryDeadline::current().cap(timeout);
    if timeout.is_zero() {
        exn::bail!(DistributedError::new(
            goose_ir::ErrorCode::Cancelled,
            "Query deadline expired"
        ));
    }
    let (resp, timing) = exchange_payload_typed_timed(
        addr,
        &msg.encode(),
        timeout,
        credit_scope,
        None,
        receive_pool,
    )?;
    Ok((unwrap_rpc_response(addr, resp)?, timing))
}
