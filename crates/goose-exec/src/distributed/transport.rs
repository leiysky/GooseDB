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

use std::collections::VecDeque;
use std::hash::BuildHasher;
use std::io::IoSlice;
use std::io::Read;
use std::io::Write;
use std::io::{self};
use std::net::TcpListener;
use std::net::TcpStream;
use std::net::ToSocketAddrs;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::thread::{self};
use std::time::Duration;

use exn::Exn;
use fastant::Instant;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::distributed::protocol::WireMessage;
use crate::distributed::DistributedError;

pub(crate) const MAX_FRAME_BYTES: usize = 256 * 1024 * 1024;
const MAX_SPLIT_FRAME_BYTES: usize = 16 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const FRAME_TIMEOUT: Duration = Duration::from_secs(15);
const STAGE_TIMEOUT: Duration = Duration::from_secs(600);
const MAX_QUEUED_CONNECTIONS: usize = 2048;
const MAX_QUEUED_STAGES: usize = 1024;
const INITIAL_FRAME_MAX_WAIT: Duration = Duration::from_secs(5);
pub(crate) mod mux;
pub(super) mod mux_client;
mod reactor;
const PUSH_SHUFFLE_HEADER_BYTES: usize = 1 + 8 + 8 + 2 + 4;

pub(super) fn pool_sizes(cpus: usize) -> (usize, usize) {
    (cpus.saturating_mul(2).clamp(4, 32), cpus.clamp(4, 16))
}

pub(super) fn host_cpus() -> usize {
    goose_ir::GlobalContext::current().available_parallelism()
}

pub(super) fn rpc_timeout(max: Duration) -> exn::Result<Duration, DistributedError> {
    let timeout = goose_vector::QueryDeadline::current().cap(max);
    if timeout.is_zero() {
        exn::bail!(DistributedError::cancelled("Query deadline expired"));
    }
    Ok(timeout)
}

pub(super) fn frame_error(context: &str, error: io::Error) -> DistributedError {
    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
        DistributedError::cancelled("Query deadline expired")
    } else {
        DistributedError::transport(format!("{context}: {error}"))
    }
}

pub(super) fn time_remaining(deadline: Instant) -> io::Result<Duration> {
    let remaining = goose_vector::QueryDeadline::current()
        .cap(deadline.saturating_duration_since(Instant::now()));
    if remaining.is_zero() {
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "TCP frame deadline expired",
        ))
    } else {
        Ok(remaining)
    }
}

/// Hysteresis applied when caching `SO_RCVTIMEO` / `SO_SNDTIMEO` for long deadlines so
/// consecutive RPCs with the same nominal timeout (`FRAME_TIMEOUT`) reuse the cached
/// kernel timeout with zero `setsockopt` syscalls, while still guaranteeing reads/writes
/// never block past the caller's deadline.
const TIMEOUT_CACHE_SLACK: Duration = Duration::from_millis(50);
const TIMEOUT_CACHE_SLACK_MIN: Duration = Duration::from_millis(100);

/// Per-socket cache of `SO_RCVTIMEO` / `SO_SNDTIMEO` to avoid redundant `setsockopt`
/// syscalls on hot TCP loops while strictly preserving deadline and poll-interval semantics.
#[derive(Default, Clone, Copy, Debug)]
pub(super) struct TimeoutCache {
    read: Option<Duration>,
    write: Option<Duration>,
    #[cfg(test)]
    read_sets: usize,
    #[cfg(test)]
    write_sets: usize,
}

pub(super) enum PollHeader {
    Eof,
    Idle,
    Frame(FrameHeader),
}

impl TimeoutCache {
    #[inline]
    fn cached_target(remaining: Duration) -> Duration {
        if remaining > TIMEOUT_CACHE_SLACK_MIN {
            remaining - TIMEOUT_CACHE_SLACK
        } else {
            remaining
        }
    }

    #[inline]
    fn set_read(&mut self, stream: &TcpStream, timeout: Duration) -> io::Result<()> {
        stream.set_read_timeout(Some(timeout))?;
        self.read = Some(timeout);
        #[cfg(test)]
        {
            self.read_sets += 1;
        }
        Ok(())
    }

    #[inline]
    fn set_write(&mut self, stream: &TcpStream, timeout: Duration) -> io::Result<()> {
        stream.set_write_timeout(Some(timeout))?;
        self.write = Some(timeout);
        #[cfg(test)]
        {
            self.write_sets += 1;
        }
        Ok(())
    }

    pub(super) fn ensure_read_timeout(
        &mut self,
        stream: &TcpStream,
        desired: Duration,
    ) -> io::Result<()> {
        if self.read != Some(desired) {
            self.set_read(stream, desired)?;
        }
        Ok(())
    }

    #[inline]
    fn ensure_read_within(&mut self, stream: &TcpStream, remaining: Duration) -> io::Result<()> {
        if self.read.is_none_or(|cached| cached > remaining) {
            self.set_read(stream, Self::cached_target(remaining))?;
        }
        Ok(())
    }

    #[inline]
    fn ensure_write_within(&mut self, stream: &TcpStream, remaining: Duration) -> io::Result<()> {
        if self.write.is_none_or(|cached| cached > remaining) {
            self.set_write(stream, Self::cached_target(remaining))?;
        }
        Ok(())
    }

    pub(super) fn read_exact_before(
        &mut self,
        stream: &mut TcpStream,
        mut buf: &mut [u8],
        deadline: Instant,
    ) -> io::Result<()> {
        while !buf.is_empty() {
            let remaining = time_remaining(deadline)?;
            self.ensure_read_within(stream, remaining)?;
            match stream.read(buf) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "Incomplete TCP frame",
                    ));
                }
                Ok(n) => buf = &mut buf[n..],
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    // If the socket woke early on a shorter cached timeout (e.g. a poll timeout
                    // or hysteresis slack), widen to the remaining deadline and retry.
                    if self.read.is_some_and(|cached| cached < remaining) {
                        let next_rem = time_remaining(deadline)?;
                        self.set_read(stream, Self::cached_target(next_rem))?;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn write_slices_before(
        &mut self,
        stream: &mut TcpStream,
        slices: &mut [&[u8]],
        deadline: Instant,
    ) -> io::Result<()> {
        let mut idx = 0usize;
        while idx < slices.len() {
            if slices[idx].is_empty() {
                idx += 1;
                continue;
            }
            let remaining = time_remaining(deadline)?;
            self.ensure_write_within(stream, remaining)?;
            let mut io_slices = [IoSlice::new(&[]); 160];
            let count = (slices.len() - idx).min(io_slices.len());
            for (dst, src) in io_slices.iter_mut().zip(&slices[idx..idx + count]) {
                *dst = IoSlice::new(src);
            }
            match stream.write_vectored(&io_slices[..count]) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero)),
                Ok(mut n) => {
                    while n > 0 && idx < slices.len() {
                        if n >= slices[idx].len() {
                            n -= slices[idx].len();
                            slices[idx] = &[];
                            idx += 1;
                        } else {
                            slices[idx] = &slices[idx][n..];
                            n = 0;
                        }
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    if self.write.is_some_and(|cached| cached < remaining) {
                        let next_rem = time_remaining(deadline)?;
                        self.set_write(stream, Self::cached_target(next_rem))?;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    pub(super) fn write_vectored_before(
        &mut self,
        stream: &mut TcpStream,
        mut a: &[u8],
        mut b: &[u8],
        deadline: Instant,
    ) -> io::Result<()> {
        while !a.is_empty() || !b.is_empty() {
            let remaining = time_remaining(deadline)?;
            self.ensure_write_within(stream, remaining)?;
            let written = if a.is_empty() {
                stream.write(b)
            } else if b.is_empty() {
                stream.write(a)
            } else {
                stream.write_vectored(&[IoSlice::new(a), IoSlice::new(b)])
            };
            match written {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero)),
                Ok(n) => {
                    if n >= a.len() {
                        let rem = n - a.len();
                        a = &[];
                        b = &b[rem..];
                    } else {
                        a = &a[n..];
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    if self.write.is_some_and(|cached| cached < remaining) {
                        let next_rem = time_remaining(deadline)?;
                        self.set_write(stream, Self::cached_target(next_rem))?;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Reads the 4-byte length and 1-byte tag in a single `read()` fast path while preserving
    /// exact length validation before requesting the tag byte when a truncated 4-byte header
    /// arrives.
    fn finish_header(
        &mut self,
        stream: &mut TcpStream,
        mut hdr: [u8; 5],
        have: usize,
        max_bytes: usize,
        deadline: Instant,
    ) -> exn::Result<FrameHeader, DistributedError> {
        if have < 4 {
            self.read_exact_before(stream, &mut hdr[have..4], deadline)
                .map_err(|e| frame_error("TCP read frame length error", e))?;
        }
        let len = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
        if len == 0 || len > max_bytes {
            exn::bail!(DistributedError::data_corruption(format!(
                "TCP frame length {len} is outside the 1..={max_bytes} byte limit"
            )));
        }
        if have < 5 {
            self.read_exact_before(stream, &mut hdr[4..5], deadline)
                .map_err(|e| frame_error("TCP read message tag", e))?;
        }
        Ok(FrameHeader {
            len,
            tag: hdr[4],
            deadline,
        })
    }

    pub(super) fn read_header(
        &mut self,
        stream: &mut TcpStream,
        max_bytes: usize,
        timeout: Duration,
    ) -> exn::Result<FrameHeader, DistributedError> {
        let deadline = Instant::now() + rpc_timeout(timeout)?;
        let mut hdr = [0u8; 5];
        let have = loop {
            let remaining = time_remaining(deadline)
                .map_err(|e| frame_error("TCP read frame length error", e))?;
            self.ensure_read_within(stream, remaining)
                .map_err(|e| frame_error("TCP read frame length error", e))?;
            match stream.read(&mut hdr) {
                Ok(0) => {
                    exn::bail!(frame_error(
                        "TCP read frame length error",
                        io::Error::new(io::ErrorKind::UnexpectedEof, "Incomplete TCP frame"),
                    ));
                }
                Ok(n) => break n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    if self.read.is_some_and(|cached| cached < remaining) {
                        let next_rem = time_remaining(deadline)
                            .map_err(|err| frame_error("TCP read frame length error", err))?;
                        self.set_read(stream, Self::cached_target(next_rem))
                            .map_err(|err| frame_error("TCP read frame length error", err))?;
                        continue;
                    }
                    exn::bail!(frame_error("TCP read frame length error", e));
                }
                Err(e) => exn::bail!(frame_error("TCP read frame length error", e)),
            }
        };
        self.finish_header(stream, hdr, have, max_bytes, deadline)
    }

    /// Polls for the next frame using `poll_timeout` without a separate `MSG_PEEK` syscall,
    /// reading the 5-byte `(len, tag)` prefix directly when data is ready.
    pub(super) fn read_header_with_poll(
        &mut self,
        stream: &mut TcpStream,
        poll_timeout: Duration,
        max_bytes: usize,
        frame_timeout: Duration,
    ) -> exn::Result<PollHeader, DistributedError> {
        self.ensure_read_timeout(stream, poll_timeout)
            .map_err(|e| frame_error("Mux poll", e))?;
        let mut hdr = [0u8; 5];
        match stream.read(&mut hdr) {
            Ok(0) => Ok(PollHeader::Eof),
            Ok(n) => {
                let deadline = Instant::now() + rpc_timeout(frame_timeout)?;
                self.finish_header(stream, hdr, n, max_bytes, deadline)
                    .map(PollHeader::Frame)
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                Ok(PollHeader::Idle)
            }
            Err(e) => exn::bail!(frame_error("Mux read", e)),
        }
    }

    pub(super) fn discard_frame_body(
        &mut self,
        stream: &mut TcpStream,
        header: FrameHeader,
    ) -> io::Result<()> {
        let mut scratch = [0; MAX_SPLIT_FRAME_BYTES];
        let mut left = header.len - 1;
        while left > 0 {
            let n = left.min(scratch.len());
            self.read_exact_before(stream, &mut scratch[..n], header.deadline)?;
            left -= n;
        }
        Ok(())
    }

    pub(super) fn read_body(
        &mut self,
        stream: &mut TcpStream,
        header: FrameHeader,
    ) -> exn::Result<WireMessage, DistributedError> {
        self.read_body_in(stream, header, None)
    }

    pub(super) fn read_body_in(
        &mut self,
        stream: &mut TcpStream,
        header: FrameHeader,
        receive_pool: Option<&Arc<crate::MemoryPool>>,
    ) -> exn::Result<WireMessage, DistributedError> {
        let FrameHeader { len, tag, deadline } = header;
        let pool = receive_pool
            .cloned()
            .unwrap_or_else(|| crate::ExecGlobalContext::current().receive_pool());
        let mut charge = crate::MemoryReservation::new(Some(pool), "TCP receive");
        if let Err(error) = charge.try_resize(len) {
            // Small control messages must still run when data has filled the pool.
            if len <= MAX_SPLIT_FRAME_BYTES && !is_bulk_tag(tag) {
                let mut scratch = [0; MAX_SPLIT_FRAME_BYTES];
                scratch[0] = tag;
                self.read_exact_before(stream, &mut scratch[1..len], deadline)
                    .map_err(|e| frame_error("TCP read payload error", e))?;
                return WireMessage::decode(&scratch[..len]);
            }
            self.discard_frame_body(stream, header)
                .map_err(|e| frame_error("TCP read payload error", e))?;
            return Err(DistributedError::from_exec(error));
        }
        self.read_admitted_body(stream, header, charge)
    }

    fn read_admitted_body(
        &mut self,
        stream: &mut TcpStream,
        header: FrameHeader,
        charge: crate::MemoryReservation,
    ) -> exn::Result<WireMessage, DistributedError> {
        let FrameHeader { len, tag, deadline } = header;
        let receive = || {
            let mut bytes = vec![0; len];
            bytes[0] = tag;
            self.read_exact_before(stream, &mut bytes[1..], deadline)
                .map_err(|e| frame_error("TCP read payload error", e))?;
            Ok(bytes)
        };
        let bytes = with_scheduled_transfer(Some(tag), len, Some(deadline), receive)?;
        WireMessage::decode_owned(ReceivedFrame {
            bytes,
            _charge: charge,
        })
    }

    pub(super) fn read_frame_bounded(
        &mut self,
        stream: &mut TcpStream,
        max_bytes: usize,
        timeout: Duration,
    ) -> exn::Result<WireMessage, DistributedError> {
        self.read_frame_bounded_in(stream, max_bytes, timeout, None)
    }

    pub(super) fn read_frame_bounded_in(
        &mut self,
        stream: &mut TcpStream,
        max_bytes: usize,
        timeout: Duration,
        receive_pool: Option<&Arc<crate::MemoryPool>>,
    ) -> exn::Result<WireMessage, DistributedError> {
        let frame = self.read_header(stream, max_bytes, timeout)?;
        self.read_body_in(stream, frame, receive_pool)
    }

    fn write_committed_chunks_vectored(
        &mut self,
        stream: &mut TcpStream,
        chunks: &[super::protocol::ChunkPayload],
    ) -> exn::Result<(usize, usize), DistributedError> {
        let mut payload_bytes = 0usize;
        let mut frame_len = 1usize + 4usize; // tag + count
        let mut chunk_lens = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            let len = chunk.len();
            payload_bytes = payload_bytes.saturating_add(len);
            frame_len = frame_len.saturating_add(4).saturating_add(len);
            chunk_lens.push((len as u32).to_le_bytes());
        }
        if frame_len > MAX_FRAME_BYTES {
            exn::bail!(DistributedError::transport(format!(
                "TCP frame exceeds {MAX_FRAME_BYTES} bytes"
            )));
        }
        let mut header = [0u8; 9];
        header[0..4].copy_from_slice(&(frame_len as u32).to_le_bytes());
        header[4] = WireMessage::COMMITTED_CHUNKS_TAG;
        header[5..9].copy_from_slice(&(chunks.len() as u32).to_le_bytes());
        let mut slices: Vec<&[u8]> = Vec::with_capacity(1 + chunks.len() * 2);
        slices.push(&header);
        for (len_bytes, chunk) in chunk_lens.iter().zip(chunks.iter()) {
            slices.push(len_bytes);
            if !chunk.is_empty() {
                slices.push(chunk);
            }
        }
        with_scheduled_write(Some(WireMessage::COMMITTED_CHUNKS_TAG), frame_len, || {
            let deadline = Instant::now() + rpc_timeout(FRAME_TIMEOUT)?;
            self.write_slices_before(stream, &mut slices, deadline)
                .map_err(|e| Exn::new(frame_error("TCP write payload error", e)))
        })?;
        Ok((payload_bytes, 4 + frame_len))
    }

    fn write_payload_parts(
        &mut self,
        stream: &mut TcpStream,
        prefix: &[u8],
        body: &[u8],
        disconnected_before_write: &mut bool,
    ) -> exn::Result<(), DistributedError> {
        let length = prefix.len().saturating_add(body.len());
        if length > MAX_FRAME_BYTES {
            exn::bail!(DistributedError::transport(format!(
                "TCP frame exceeds {MAX_FRAME_BYTES} bytes"
            )));
        }
        with_scheduled_write(prefix.first().copied(), length, || {
            let deadline = Instant::now() + rpc_timeout(FRAME_TIMEOUT)?;
            let len = (length as u32).to_le_bytes();
            let mut slices: [&[u8]; 3] = [&len, prefix, body];
            self.write_slices_before(stream, &mut slices, deadline)
                .map_err(|e| {
                    *disconnected_before_write = slices[0].len() == len.len()
                        && matches!(
                            e.kind(),
                            io::ErrorKind::BrokenPipe
                                | io::ErrorKind::ConnectionReset
                                | io::ErrorKind::ConnectionAborted
                                | io::ErrorKind::NotConnected
                                | io::ErrorKind::WriteZero
                        );
                    Exn::new(frame_error("TCP write payload error", e))
                })
        })
    }

    pub(super) fn write_frame(
        &mut self,
        stream: &mut TcpStream,
        msg: &WireMessage,
    ) -> exn::Result<(), DistributedError> {
        use crate::metrics::shuffle::ShuffleMetric as M;
        use crate::metrics::shuffle::{self};
        if let WireMessage::CommittedChunks {
            chunks,
            send_profile,
        } = msg
        {
            let peer = send_profile.as_ref();
            let start = peer.and_then(|_| shuffle::cpu_now());
            let (payload_bytes, wire_bytes) =
                self.write_committed_chunks_vectored(stream, chunks)?;
            if let Some(peer) = peer {
                shuffle::record(
                    peer,
                    &[
                        (M::SentFrames, chunks.len() as u64),
                        (M::SentBytes, payload_bytes as u64),
                        (M::SentWireBytes, wire_bytes as u64),
                        shuffle::cpu_delta(M::PullSendCpuNs, start),
                    ],
                );
            }
            return Ok(());
        }
        let peer = match msg {
            WireMessage::CommittedChunk { bytes } => bytes.send_profile.as_ref(),
            _ => None,
        };
        let start = peer.and_then(|_| shuffle::cpu_now());
        let (prefix, body) = msg.payload_parts();
        self.write_payload_parts(stream, &prefix, body, &mut false)?;
        if let Some(peer) = peer {
            shuffle::record(
                peer,
                &[
                    (M::SentFrames, 1),
                    (M::SentBytes, body.len() as u64),
                    (M::SentWireBytes, (4 + prefix.len() + body.len()) as u64),
                    shuffle::cpu_delta(M::PullSendCpuNs, start),
                ],
            );
        }
        Ok(())
    }
}

pub fn write_frame(stream: &mut TcpStream, msg: &WireMessage) -> exn::Result<(), DistributedError> {
    TimeoutCache::default().write_frame(stream, msg)
}

pub(super) fn with_scheduled_write<T>(
    tag: Option<u8>,
    bytes: usize,
    write: impl FnOnce() -> exn::Result<T, DistributedError>,
) -> exn::Result<T, DistributedError> {
    with_scheduled_transfer(tag, bytes, None, write)
}

fn is_bulk_tag(tag: u8) -> bool {
    matches!(
        tag,
        WireMessage::PUSH_SHUFFLE_CHUNK_TAG
            | WireMessage::RESTORE_EXCHANGE_CHUNKS_TAG
            | WireMessage::CREDITED_CHUNK_TAG
            | WireMessage::COMMITTED_CHUNK_TAG
            | WireMessage::COMMITTED_CHUNKS_TAG
            | WireMessage::RESULT_BATCH_TAG
    )
}

/// Receive admission uses the frame's absolute deadline and an independent direction.
/// A worker can drain incoming data while every outbound transfer is busy.
fn with_scheduled_transfer<T>(
    tag: Option<u8>,
    bytes: usize,
    read_deadline: Option<Instant>,
    transfer: impl FnOnce() -> exn::Result<T, DistributedError>,
) -> exn::Result<T, DistributedError> {
    if !tag.is_some_and(is_bulk_tag) {
        return transfer();
    }
    let host = goose_vector::io_scheduler::HostIoScheduler::current();
    let (queue, timeout) = match read_deadline {
        Some(end) => (
            &host.network_receive,
            end.saturating_duration_since(Instant::now()),
        ),
        None => (&host.network, FRAME_TIMEOUT),
    };
    let timeout = rpc_timeout(timeout)?;
    let millis = u64::try_from(timeout.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX);
    let deadline = goose_vector::QueryDeadline::after_ms(Some(millis));
    let _transfer = queue
        .acquire_blocking(&goose_ir::TenantTag::current(), bytes as u64, deadline)
        .map_err(|_| {
            frame_error(
                "TCP transfer admission timed out",
                io::Error::from(io::ErrorKind::TimedOut),
            )
        })?;
    transfer()
}

pub fn read_frame(stream: &mut TcpStream) -> exn::Result<WireMessage, DistributedError> {
    read_frame_bounded(stream, MAX_FRAME_BYTES, FRAME_TIMEOUT)
}

pub(crate) fn read_frame_bounded(
    stream: &mut TcpStream,
    max_bytes: usize,
    timeout: Duration,
) -> exn::Result<WireMessage, DistributedError> {
    TimeoutCache::default().read_frame_bounded(stream, max_bytes, timeout)
}

#[derive(Clone, Copy)]
pub(super) struct FrameHeader {
    pub(super) len: usize,
    pub(super) tag: u8,
    pub(super) deadline: Instant,
}

struct ReceivedFrame {
    bytes: Vec<u8>,
    _charge: crate::MemoryReservation,
}

impl AsRef<[u8]> for ReceivedFrame {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

// A combined restore may exceed the receive pool even when its individual
// chunks fit. Consume the entire frame before reporting zero accepted chunks.
fn read_transfer_request(
    stream: &mut TcpStream,
    timeouts: &mut TimeoutCache,
    header: FrameHeader,
) -> exn::Result<Option<WireMessage>, DistributedError> {
    if header.tag != WireMessage::RESTORE_EXCHANGE_CHUNKS_TAG {
        return timeouts.read_body(stream, header).map(Some);
    }
    let pool = crate::ExecGlobalContext::current().receive_pool();
    let mut charge = crate::MemoryReservation::new(Some(pool), "TCP receive");
    if charge.try_resize(header.len).is_err() {
        timeouts
            .discard_frame_body(stream, header)
            .map_err(|e| frame_error("TCP read payload error", e))?;
        return Ok(None);
    }
    timeouts
        .read_admitted_body(stream, header, charge)
        .map(Some)
}

pub(super) fn connect(addr: &str) -> io::Result<TcpStream> {
    let mut last_error = None;
    let addresses = addr.to_socket_addrs()?;
    let deadline = Instant::now() + goose_vector::QueryDeadline::current().cap(CONNECT_TIMEOUT);
    for address in addresses {
        match TcpStream::connect_timeout(&address, time_remaining(deadline)?) {
            Ok(stream) => {
                let _ = stream.set_nodelay(true);
                return Ok(stream);
            }
            Err(e) => last_error = Some(e),
        }
    }
    Err(last_error
        .unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no resolved address")))
}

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

    pub(super) fn value(&self) -> &str {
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
struct ConnectionScope {
    credit: Option<u64>,
    auth: Option<RpcAuthToken>,
}

impl ConnectionScope {
    fn current(credit: Option<u64>) -> Self {
        Self {
            credit,
            auth: RPC_AUTH.with(|auth| auth.borrow().clone()),
        }
    }

    fn matches(&self, other: &Self) -> bool {
        self.credit == other.credit
            && self.auth.as_ref().map(|auth| auth.fingerprint)
                == other.auth.as_ref().map(|auth| auth.fingerprint)
            && self.auth == other.auth
    }
}

struct PooledStream {
    stream: TcpStream,
    timeouts: TimeoutCache,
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

type IdleEntry<T> = (String, ConnectionScope, Instant, T);
type IdleConnection = IdleEntry<PooledStream>;

/// Idle keep-alive sockets retained for one peer in a small cluster.
const MAX_IDLE_PER_PEER: usize = 8;
/// Total idle budget across peers and authentication scopes.
const MAX_IDLE_CONNECTIONS: usize = 256;
/// An idle socket older than this is closed rather than reused.
const IDLE_CONNECTION_TTL: Duration = Duration::from_secs(30);

fn retain_idle<T>(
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
    mux: Mutex<Vec<(String, ConnectionScope, Arc<mux_client::Peer>)>>,
}

impl ConnectionPool {
    fn checkout(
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

    fn send_request(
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

    fn release(&self, addr: &str, scope: ConnectionScope, stream: PooledStream) {
        let now = Instant::now();
        retain_idle(&mut self.idle.lock(), addr, scope, now, stream);
    }
}

// A scan credit listener belongs to one job. Its port can be rebound before the
// previous accepted socket has observed shutdown.
pub(super) fn clear_credit_connections(job: u64) {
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

pub(super) fn unwrap_rpc_response(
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

pub(super) fn decode_push_outcome(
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
pub(super) struct RpcTiming {
    /// Post-connect RPC duration (`write_payload` + `read_frame`), excluding TCP connect
    /// and optional authentication handshake.
    pub(super) rpc_ns: u64,
    /// `true` when executed on an already-established pooled keep-alive connection.
    pub(super) reused: bool,
    /// Kernel-measured TCP RTT in nanoseconds (`TCP_INFO` `tcpi_min_rtt`, falling back to
    /// `tcpi_rtt`) on Linux when available.
    pub(super) kernel_rtt_ns: Option<u64>,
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

fn exchange_payload_typed(
    addr: &str,
    payload: &[u8],
    timeout: Duration,
    credit_scope: Option<u64>,
    output: Option<(&crate::engine::RootOutput, Arc<crate::MemoryPool>)>,
    receive_pool: Option<&Arc<crate::MemoryPool>>,
) -> exn::Result<WireMessage, DistributedError> {
    exchange_payload_typed_timed(addr, payload, timeout, credit_scope, output, receive_pool)
        .map(|(msg, _)| msg)
}

fn exchange_payload_typed_timed(
    addr: &str,
    payload: &[u8],
    timeout: Duration,
    credit_scope: Option<u64>,
    output: Option<(&crate::engine::RootOutput, Arc<crate::MemoryPool>)>,
    receive_pool: Option<&Arc<crate::MemoryPool>>,
) -> exn::Result<(WireMessage, RpcTiming), DistributedError> {
    // Never replay a partially written request. A checkout error precedes every byte.
    let scope = ConnectionScope::current(credit_scope);
    let pool = crate::ExecGlobalContext::current().rpc_pool();
    let reply_pool = receive_pool.or_else(|| output.as_ref().map(|(_, pool)| pool));
    let (mut pooled, reused, since) = pool.send_request(addr, &scope, payload, &[])?;
    let result = (|| loop {
        let reply = pooled
            .timeouts
            .read_frame_bounded_in(
                &mut pooled.stream,
                MAX_FRAME_BYTES,
                goose_vector::QueryDeadline::current().cap(timeout),
                reply_pool,
            )
            .map_err(|e| prefix_worker_error(addr, e))?;
        let WireMessage::StageResultBatch { bytes } = reply else {
            return Ok(reply);
        };
        let Some((sink, pool)) = output.as_ref() else {
            exn::bail!(DistributedError::data_corruption(
                "Unrequested result stream"
            ));
        };
        if let Err(err) = super::result_stream::deliver(sink, pool.clone(), bytes) {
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
    pub(super) fn retry_delay(self) -> Option<Duration> {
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
pub(super) fn restore_exchange_chunks(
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

pub(super) fn send_rpc_typed_in_pool(
    addr: &str,
    msg: &WireMessage,
    receive_pool: &Arc<crate::MemoryPool>,
) -> exn::Result<WireMessage, DistributedError> {
    send_rpc_typed_timed_in_pool(addr, msg, Some(receive_pool)).map(|(reply, _)| reply)
}

pub(super) fn send_rpc_typed_timed(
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

pub(super) fn send_scan_charge(
    endpoint: &super::protocol::ScanCreditEndpoint,
    msg: &WireMessage,
) -> exn::Result<WireMessage, DistributedError> {
    send_scoped_rpc_typed(&endpoint.addr, msg, FRAME_TIMEOUT, Some(endpoint.instance))
}

pub(super) fn read_static_progress(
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

pub(super) fn send_result_stage(
    addr: &str,
    msg: &WireMessage,
    output: &crate::engine::RootOutput,
    pool: Arc<crate::MemoryPool>,
) -> exn::Result<WireMessage, DistributedError> {
    let _deadline = msg.stage_deadline().enter();
    let reply = exchange_payload_typed(
        addr,
        &msg.encode(),
        STAGE_TIMEOUT,
        None,
        Some((output, pool)),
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

use reactor::IdleReturn;
use reactor::QueuedConn;
use reactor::ReadyQueue;

pub(super) struct BoundedQueue<T> {
    pending: Mutex<VecDeque<T>>,
    available: Condvar,
    closed: AtomicBool,
    max_len: usize,
}

impl<T> BoundedQueue<T> {
    pub(super) fn new(max_len: usize) -> Self {
        Self {
            pending: Mutex::new(VecDeque::new()),
            available: Condvar::new(),
            closed: AtomicBool::new(false),
            max_len,
        }
    }

    pub(super) fn push(&self, item: T) -> Result<(), T> {
        let mut q = self.pending.lock();
        if q.len() >= self.max_len || self.closed.load(Ordering::Acquire) {
            return Err(item);
        }
        q.push_back(item);
        self.available.notify_one();
        Ok(())
    }

    pub(super) fn pop(&self, shutdown: &AtomicBool) -> Option<T> {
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

    pub(super) fn close(&self) {
        let mut q = self.pending.lock();
        self.closed.store(true, Ordering::Release);
        q.clear();
        self.available.notify_all();
    }
}

type StageSessions = super::stage_sessions::StageSessions<(TcpStream, TimeoutCache, WireMessage)>;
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
            reactor::run_reactor(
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_root_reply_cannot_be_checked_out_for_the_next_rpc() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut failed, _) = listener.accept().unwrap();
            read_frame(&mut failed).unwrap();
            write_frame(
                &mut failed,
                &WireMessage::error(goose_ir::ErrorCode::Cancelled, "root closed"),
            )
            .unwrap();
            failed
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            assert_eq!(failed.read(&mut [0]).unwrap(), 0);
            let (mut fresh, _) = listener.accept().unwrap();
            assert!(matches!(
                read_frame(&mut fresh).unwrap(),
                WireMessage::Ping { .. }
            ));
            write_frame(&mut fresh, &WireMessage::Ack).unwrap();
        });
        let sink: crate::engine::RootOutput = Arc::new(|_| Ok(()));
        let error = send_result_stage(
            &addr,
            &WireMessage::ping(),
            &sink,
            crate::MemoryPool::unbounded(),
        )
        .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        assert!(matches!(
            send_rpc(&addr, &WireMessage::ping()).unwrap(),
            WireMessage::Ack
        ));
        server.join().unwrap();
    }

    #[test]
    fn credit_listener_accepts_charges_and_rejects_frames_over_16_kib() {
        use std::sync::atomic::AtomicUsize;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let seen = Arc::new(AtomicUsize::new(0));
        let received = seen.clone();
        let server = start_listener(listener, shutdown.clone(), true, move |message| {
            assert!(matches!(
                message,
                WireMessage::ChargeScanBytes { bytes: 1024, .. }
            ));
            received.fetch_add(1, Ordering::Relaxed);
            WireMessage::Ack
        })
        .unwrap();
        let mut socket = TcpStream::connect(addr).unwrap();
        let report = WireMessage::ChargeScanBytes {
            job_id: 1,
            worker: "reader".into(),
            bytes: 1024,
        };
        let valid = write_frame(&mut socket, &report).and_then(|()| read_frame(&mut socket));

        let mut oversized = TcpStream::connect(addr).unwrap();
        oversized
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        oversized
            .write_all(&(16 * 1024u32 + 1).to_le_bytes())
            .unwrap();
        let capped = match oversized.read(&mut [0]) {
            Ok(0) => true,
            Err(error) => error.kind() == io::ErrorKind::ConnectionReset,
            Ok(_) => false,
        };
        shutdown.store(true, Ordering::Release);
        server.thread().unpark();
        server.join().unwrap();
        assert!(matches!(valid, Ok(WireMessage::Ack)));
        assert!(
            capped,
            "oversized frame length should close the connection without reading its body"
        );
        assert_eq!(seen.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn cleanup_rpcs_survive_an_expired_query_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            for _ in 0..2 {
                let request = read_frame(&mut socket).unwrap();
                assert!(matches!(
                    request,
                    WireMessage::CancelJob { job_id: 42 } | WireMessage::ClearJob { job_id: 42 }
                ));
                write_frame(&mut socket, &WireMessage::Ack).unwrap();
            }
        });
        let _scope = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
        for message in [
            WireMessage::CancelJob { job_id: 42 },
            WireMessage::ClearJob { job_id: 42 },
        ] {
            assert!(matches!(
                send_rpc_typed(&addr.to_string(), &message).unwrap(),
                WireMessage::Ack
            ));
        }
        let error = send_rpc_typed(&addr.to_string(), &WireMessage::ping()).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        peer.join().unwrap();
    }

    #[test]
    fn direct_rpc_auth_precedes_requests_and_limits_pool_reuse() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let shutdown = Arc::new(AtomicBool::new(false));
        let token = RpcAuthToken::new("fixture-worker-token");
        let server = start_listener_with_auth(
            listener,
            shutdown.clone(),
            false,
            Some(token.clone()),
            |_| WireMessage::Ack,
        )
        .unwrap();
        let send = || send_rpc(&addr, &WireMessage::ping());
        let assert_denied =
            || assert_eq!(send().unwrap_err().code, goose_ir::ErrorCode::AuthRequired);
        assert_denied();
        {
            let _scope = RpcAuthScope::enter(Some(&token));
            for _ in 0..2 {
                assert!(matches!(send().unwrap(), WireMessage::Ack));
            }
        }
        assert_denied();
        {
            let wrong = RpcAuthToken::new("different-fixture-token");
            let _scope = RpcAuthScope::enter(Some(&wrong));
            assert_denied();
        }
        shutdown.store(true, Ordering::Release);
        server.thread().unpark();
        server.join().unwrap();
    }

    #[test]
    fn stage_rpc_stops_waiting_for_a_silent_worker_at_the_query_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let msg = WireMessage::RunStage {
            stream_results: false,
            job_id: 1,
            stage_id: 1,
            worker_id: 0,
            num_workers: 1,
            plan: crate::PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: goose_ir::Schema::empty(),
            },
            stage_scans: vec![],
            outgoing: None,
            incoming_shuffle: None,
            incoming_exchanges: vec![],
            split_policy: None,
            memory_limit_bytes: None,
            deadline: goose_vector::QueryDeadline::after_ms(Some(40)),
            tenant: goose_ir::TenantTag::current(),
            max_scan_bytes: None,
        };
        // The listener accepts connections in its backlog but sends no response.
        let t = Instant::now();
        let error = send_rpc_typed(&addr, &msg).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        assert!(t.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn transport_pools_scale_with_cpu() {
        assert_eq!(pool_sizes(1), (4, 4));
        assert_eq!(pool_sizes(8), (16, 8));
        assert_eq!(pool_sizes(96), (32, 16));
    }

    #[test]
    fn split_listener_addresses_are_scoped_to_the_job() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let pool = ConnectionPool::default();
        let first = pool
            .checkout(&addr, &ConnectionScope::current(Some(1)))
            .unwrap();
        let local = first.local_addr().unwrap();
        let (_old, _) = listener.accept().unwrap();
        pool.release(&addr, ConnectionScope::current(Some(1)), first);
        assert_ne!(
            pool.checkout(&addr, &ConnectionScope::current(Some(2)))
                .unwrap()
                .local_addr()
                .unwrap(),
            local
        );
        assert_eq!(
            pool.checkout(&addr, &ConnectionScope::current(Some(1)))
                .unwrap()
                .local_addr()
                .unwrap(),
            local
        );
    }

    #[test]
    fn reused_socket_closed_for_writing_retries_on_a_fresh_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let scope = ConnectionScope::default();
        let pool = ConnectionPool::default();
        let old = pool.checkout(&addr, &scope).unwrap();
        let (mut peer, _) = listener.accept().unwrap();
        old.shutdown(std::net::Shutdown::Write).unwrap();
        pool.release(&addr, scope.clone(), old);
        let ping = WireMessage::ping();
        let (prefix, body) = ping.payload_parts();
        let (_fresh, reused, _) = pool.send_request(&addr, &scope, &prefix, body).unwrap();
        assert!(!reused);
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        let (mut peer, _) = listener.accept().unwrap();
        assert!(matches!(
            read_frame(&mut peer).unwrap(),
            WireMessage::Ping { .. }
        ));
    }

    #[test]
    fn checkout_reuses_live_socket_and_discards_clean_eof() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let pool = ConnectionPool::default();
        let stream = pool
            .checkout(&addr, &ConnectionScope::current(None))
            .unwrap();
        let local = stream.local_addr().unwrap();
        let (peer, _) = listener.accept().unwrap();
        pool.release(&addr, ConnectionScope::current(None), stream);
        let stream = pool
            .checkout(&addr, &ConnectionScope::current(None))
            .unwrap();
        assert_eq!(stream.local_addr().unwrap(), local);
        drop(peer);
        stream
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        assert_eq!(stream.peek(&mut [0]).unwrap(), 0);
        pool.release(&addr, ConnectionScope::current(None), stream);
        assert_ne!(
            pool.checkout(&addr, &ConnectionScope::current(None))
                .unwrap()
                .local_addr()
                .unwrap(),
            local
        );
    }

    #[test]
    fn shuffle_saturation_preserves_control_frames_and_recovers_on_the_same_socket() {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
        host.set_extension(scheduler.clone());
        let _host = host.enter();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut peer, _) = listener.accept().unwrap();
        let bulk = WireMessage::PushShuffleChunk {
            job_id: 1,
            exchange_id: 2,
            bucket_id: 0,
            chunk_bytes: vec![42; 8192],
        };
        {
            let _slot = scheduler
                .network
                .try_acquire(&goose_ir::TenantTag::default(), 1)
                .unwrap();
            {
                let _deadline = goose_vector::QueryDeadline::after_ms(Some(50)).enter();
                assert_eq!(
                    write_frame(&mut client, &bulk).unwrap_err().code,
                    goose_ir::ErrorCode::Cancelled
                );
            }
            write_frame(&mut client, &WireMessage::ping()).unwrap();
            assert!(matches!(
                read_frame(&mut peer).unwrap(),
                WireMessage::Ping { .. }
            ));
            write_frame(&mut client, &WireMessage::CancelJob { job_id: 1 }).unwrap();
            assert!(matches!(
                read_frame(&mut peer).unwrap(),
                WireMessage::CancelJob { job_id: 1 }
            ));
        }
        write_frame(&mut client, &bulk).unwrap();
        assert!(
            matches!(read_frame(&mut peer).unwrap(), WireMessage::PushShuffleChunk {chunk_bytes,..} if chunk_bytes.len()==8192)
        );
        assert_eq!(scheduler.network.available(), 1);
    }

    #[test]
    fn worker_serves_control_requests_while_bulk_replies_wait_for_network_admission() {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
        host.set_extension(scheduler.clone());
        let _host = host.enter();
        let tag = goose_ir::TenantTag::default();
        let slot = scheduler.network.try_acquire(&tag, 1).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let node = start_listener(listener, shutdown.clone(), false, |msg| match msg {
            WireMessage::ReadCommittedChunk { .. } => WireMessage::CommittedChunk {
                bytes: vec![9; 4096].into(),
            },
            _ => WireMessage::Ack,
        })
        .unwrap();
        let request = WireMessage::ReadCommittedChunk {
            route: None,
            job: 1,
            attempt: 0,
            bucket: 0,
            seq: 0,
            feedback: None,
        };
        let mut clients = Vec::new();
        for _ in 0..pool_sizes(host_cpus()).0 + 2 {
            let mut stream = TcpStream::connect(addr).unwrap();
            write_frame(&mut stream, &request).unwrap();
            clients.push(stream);
        }
        let until = Instant::now() + Duration::from_secs(5);
        while scheduler.network.statistics().queued < pool_sizes(host_cpus()).1 {
            assert!(Instant::now() < until, "bulk handlers did not saturate");
            thread::yield_now();
        }
        let mut control = TcpStream::connect(addr).unwrap();
        for msg in [WireMessage::ping(), WireMessage::CancelJob { job_id: 1 }] {
            write_frame(&mut control, &msg).unwrap();
            assert!(matches!(
                read_frame_bounded(&mut control, MAX_FRAME_BYTES, Duration::from_secs(2)).unwrap(),
                WireMessage::Ack
            ));
        }
        drop(slot);
        for mut stream in clients {
            assert!(
                matches!(read_frame(&mut stream).unwrap(), WireMessage::CommittedChunk { bytes } if bytes.len()==4096)
            );
        }
        shutdown.store(true, Ordering::Release);
        node.join().unwrap();
        assert_eq!(scheduler.network.available(), 1);
        assert_eq!(scheduler.network_receive.available(), 1);
    }

    #[test]
    fn incoming_shuffle_waits_off_the_control_rpc_pool() {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
        host.set_extension(scheduler.clone());
        let _host = host.enter();
        let slot = scheduler
            .network_receive
            .try_acquire(&goose_ir::TenantTag::default(), 1)
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let node = start_listener(listener, shutdown.clone(), false, |_| WireMessage::Ack).unwrap();
        let mut clients = Vec::new();
        for _ in 0..pool_sizes(host_cpus()).0 + 2 {
            let mut s = TcpStream::connect(addr).unwrap();
            write_frame(
                &mut s,
                &WireMessage::PushShuffleChunk {
                    job_id: 1,
                    exchange_id: 0,
                    bucket_id: 0,
                    chunk_bytes: vec![1; 1024],
                },
            )
            .unwrap();
            clients.push(s);
        }
        let mut control = TcpStream::connect(addr).unwrap();
        for msg in [WireMessage::ping(), WireMessage::CancelJob { job_id: 1 }] {
            write_frame(&mut control, &msg).unwrap();
            assert!(matches!(
                read_frame_bounded(&mut control, 4096, Duration::from_secs(2)).unwrap(),
                WireMessage::Ack
            ));
        }
        drop(slot);
        for mut stream in clients {
            assert!(matches!(read_frame(&mut stream).unwrap(), WireMessage::Ack));
        }
        shutdown.store(true, Ordering::Release);
        node.join().unwrap();
    }

    #[test]
    fn refused_restore_frame_leaves_next_chunk_readable() {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let _host = host.enter();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut peer, _) = listener.accept().unwrap();
        let pool = crate::ExecGlobalContext::current().receive_pool();
        let limit = pool.limit_bytes();
        let mut charge = crate::MemoryReservation::new(Some(pool), "test restore admission");
        charge.try_resize(limit - 128).unwrap();
        write_frame(
            &mut client,
            &WireMessage::RestoreExchangeChunks {
                job_id: 1,
                exchange_id: 2,
                chunks: vec![(1, vec![42; 80]), (2, vec![43; 80])],
            },
        )
        .unwrap();
        let mut tc = TimeoutCache::default();
        let header = tc
            .read_header(&mut peer, MAX_FRAME_BYTES, FRAME_TIMEOUT)
            .unwrap();
        assert!(read_transfer_request(&mut peer, &mut tc, header)
            .unwrap()
            .is_none());
        write_frame(
            &mut client,
            &WireMessage::PushShuffleChunk {
                job_id: 1,
                exchange_id: 2,
                bucket_id: 1,
                chunk_bytes: vec![42; 80],
            },
        )
        .unwrap();
        assert!(matches!(
            read_frame(&mut peer).unwrap(),
            WireMessage::PushShuffleChunk { bucket_id: 1, .. }
        ));
    }

    #[test]
    fn restore_exchange_chunks_batches_and_retries_only_unaccepted_suffix() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let shutdown = Arc::new(AtomicBool::new(false));
        let accepted = Arc::new(Mutex::new(Vec::new()));
        let seen = accepted.clone();
        let handle = start_listener(listener, shutdown.clone(), false, move |msg| {
            let mut seen = seen.lock();
            match msg {
                WireMessage::RestoreExchangeChunks {
                    job_id: 1,
                    exchange_id: 2,
                    chunks,
                } => {
                    // The first 256 chunks fit the count limit. Reject its last two.
                    if seen.is_empty() {
                        assert_eq!(chunks.len(), 256);
                        seen.extend(chunks.into_iter().take(254));
                        WireMessage::RestoredPrefix { count: 254 }
                    } else {
                        assert_eq!(chunks.len(), 2);
                        seen.extend(chunks);
                        WireMessage::PushShuffleAck
                    }
                }
                WireMessage::PushShuffleChunk {
                    job_id: 1,
                    exchange_id: 2,
                    bucket_id,
                    chunk_bytes,
                } => {
                    seen.push((bucket_id, chunk_bytes));
                    WireMessage::PushShuffleAck
                }
                _ => {
                    WireMessage::error(goose_ir::ErrorCode::Internal, "Unexpected restore request")
                }
            }
        })
        .unwrap();
        let mut chunks: Vec<_> = (0..258u16)
            .map(|i| (i % 16, i.to_le_bytes().to_vec()))
            .collect();
        // An oversized singleton keeps the original vectored transport.
        chunks.push((3, vec![1; 1024 * 1024]));
        restore_exchange_chunks(&addr, 1, 2, chunks.clone(), &shutdown).unwrap();
        assert_eq!(*accepted.lock(), chunks);
        shutdown.store(true, Ordering::Release);
        handle.thread().unpark();
        handle.join().unwrap();
    }

    #[test]
    fn push_chunk_vectored_round_trips_wire_message_push_shuffle_chunk() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let shutdown = Arc::new(AtomicBool::new(false));
        type ReceivedChunk = (u64, u64, u16, Vec<u8>);
        let received: Arc<Mutex<Option<ReceivedChunk>>> = Arc::new(Mutex::new(None));
        let rx = Arc::clone(&received);
        let handle = start_listener(
            listener,
            Arc::clone(&shutdown),
            false,
            move |msg| match msg {
                WireMessage::PushShuffleChunk {
                    job_id,
                    exchange_id,
                    bucket_id,
                    chunk_bytes,
                } => {
                    *rx.lock() = Some((job_id, exchange_id, bucket_id, chunk_bytes));
                    WireMessage::PushShuffleAck
                }
                other => WireMessage::error(
                    goose_ir::ErrorCode::Internal,
                    format!("unexpected message: {other:?}"),
                ),
            },
        )
        .unwrap();

        let payload: Vec<u8> = (0..(1024 * 1024 + 37)).map(|i| (i % 251) as u8).collect();
        push_chunk_vectored(&addr, 0x0123_4567_89ab_cdef, 42, 19, &payload).unwrap();
        let (job_id, exchange_id, bucket_id, got) = received.lock().take().expect("missing chunk");
        assert_eq!(job_id, 0x0123_4567_89ab_cdef);
        assert_eq!(exchange_id, 42);
        assert_eq!(bucket_id, 19);
        assert_eq!(got, payload);

        shutdown.store(true, Ordering::Release);
        handle.thread().unpark();
        handle.join().unwrap();
    }

    #[test]
    fn bounded_worker_rpc_pool_handles_burst_above_pool_size_and_joins_cleanly() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let shutdown = Arc::new(AtomicBool::new(false));
        let handle = start_listener(listener, Arc::clone(&shutdown), false, |msg| match msg {
            WireMessage::Ping { .. } => WireMessage::Pong {
                instance_id: 1,
                cpu_cores: 4,
                slot_capacity: 8,
                active_tasks: 0,
            },
            other => WireMessage::error(
                goose_ir::ErrorCode::Internal,
                format!("unexpected message: {other:?}"),
            ),
        })
        .unwrap();

        // Fire more concurrent TCP connections than RPC threads to verify
        // burst queueing without deadlocking or spawning unbounded threads.
        let burst = pool_sizes(host_cpus()).0 + 56;
        let ok_count = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|s| {
            for _ in 0..burst {
                let addr = &addr;
                let ok_count = &ok_count;
                s.spawn(move || {
                    let mut stream = connect(addr).unwrap();
                    write_frame(&mut stream, &WireMessage::ping()).unwrap();
                    let resp = read_frame(&mut stream).unwrap();
                    assert!(matches!(resp, WireMessage::Pong { cpu_cores: 4, .. }));
                    ok_count.fetch_add(1, Ordering::Relaxed);
                });
            }
        });
        assert_eq!(ok_count.load(Ordering::Relaxed), burst);

        let t0 = Instant::now();
        shutdown.store(true, Ordering::Release);
        handle.thread().unpark();
        handle.join().unwrap();
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "bounded RPC pool listener must join cleanly on shutdown"
        );
    }

    #[test]
    fn stage_pool_prevents_shuffle_deadlock_above_rpc_pool_size() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let addr_for_handler = addr.clone();
        let shutdown = Arc::new(AtomicBool::new(false));
        let pushed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let pushed_handler = Arc::clone(&pushed);
        let handle = start_listener(
            listener,
            Arc::clone(&shutdown),
            false,
            move |msg| match msg {
                WireMessage::RunStage { job_id, .. } => {
                    // Blocking stage pushes shuffle data back into the SAME worker listener.
                    // Because RunStage runs on the separate stage-execution pool, fast leaf
                    // PushShuffleChunk RPCs never deadlock behind 64+ active stages.
                    if let Err(e) = push_chunk_vectored(&addr_for_handler, job_id, 1, 0, b"chunk") {
                        return WireMessage::error(e.code, e.message.clone());
                    }
                    WireMessage::Ack
                }
                WireMessage::PushShuffleChunk { .. } => {
                    pushed_handler.fetch_add(1, Ordering::Relaxed);
                    WireMessage::PushShuffleAck
                }
                other => WireMessage::error(
                    goose_ir::ErrorCode::Internal,
                    format!("unexpected message: {other:?}"),
                ),
            },
        )
        .unwrap();

        let burst = pool_sizes(host_cpus()).0 + 24;
        let ok_count = std::sync::atomic::AtomicUsize::new(0);
        let empty_plan = crate::planner::PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: goose_ir::Schema::empty(),
        };
        std::thread::scope(|s| {
            for i in 0..burst {
                let addr = &addr;
                let ok_count = &ok_count;
                let plan = empty_plan.clone();
                s.spawn(move || {
                    let mut stream = connect(addr).unwrap();
                    write_frame(
                        &mut stream,
                        &WireMessage::RunStage {
                            stream_results: false,
                            job_id: i as u64 + 1,
                            stage_id: 1,
                            worker_id: 0,
                            num_workers: 1,
                            plan,
                            stage_scans: Vec::new(),
                            outgoing: None,
                            incoming_shuffle: None,
                            incoming_exchanges: Vec::new(),
                            deadline: Default::default(),
                            tenant: goose_ir::TenantTag::current(),
                            max_scan_bytes: None,
                            split_policy: None,
                            memory_limit_bytes: None,
                        },
                    )
                    .unwrap();
                    let resp = read_frame(&mut stream).unwrap();
                    assert!(matches!(resp, WireMessage::Ack), "unexpected: {resp:?}");
                    ok_count.fetch_add(1, Ordering::Relaxed);
                });
            }
        });
        assert_eq!(ok_count.load(Ordering::Relaxed), burst);
        assert_eq!(pushed.load(Ordering::Relaxed), burst);

        let t0 = Instant::now();
        shutdown.store(true, Ordering::Release);
        handle.thread().unpark();
        handle.join().unwrap();
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "worker listener with stage pool must join cleanly on shutdown"
        );
    }

    #[test]
    fn unserved_silent_connection_times_out_within_initial_window() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let shutdown = Arc::new(AtomicBool::new(false));
        let handle =
            start_listener(listener, Arc::clone(&shutdown), true, |_| WireMessage::Ack).unwrap();

        let mut silent = connect(&addr).unwrap();
        silent
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let t0 = Instant::now();
        let mut buf = [0u8; 1];
        let n = silent.read(&mut buf).unwrap();
        assert_eq!(n, 0, "silent unserved socket should be closed with EOF");
        assert!(
            t0.elapsed() < Duration::from_secs(4),
            "unserved split connection must not hold thread for 60s (took {:?})",
            t0.elapsed()
        );

        shutdown.store(true, Ordering::Release);
        handle.thread().unpark();
        handle.join().unwrap();
    }

    #[test]
    fn reused_keepalive_connection_is_not_delayed_by_silent_idle_peers() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let shutdown = Arc::new(AtomicBool::new(false));
        let handle = start_listener(listener, Arc::clone(&shutdown), false, |msg| match msg {
            WireMessage::Ping { .. } => WireMessage::Ack,
            WireMessage::PushShuffleChunk { .. } => WireMessage::PushShuffleAck,
            other => WireMessage::error(
                goose_ir::ErrorCode::Internal,
                format!("unexpected message: {other:?}"),
            ),
        })
        .unwrap();

        // Keep more silent keep-alive sockets open than RPC worker threads so any timed peek
        // loop on idle connections would stall every subsequent round-trip on the active socket.
        let silent_count = pool_sizes(host_cpus()).0 + 16;
        let mut silent_peers = Vec::with_capacity(silent_count);
        for _ in 0..silent_count {
            let mut stream = connect(&addr).unwrap();
            stream.set_nodelay(true).unwrap();
            write_frame(&mut stream, &WireMessage::ping()).unwrap();
            assert!(matches!(read_frame(&mut stream).unwrap(), WireMessage::Ack));
            silent_peers.push(stream);
        }

        let mut active = connect(&addr).unwrap();
        active.set_nodelay(true).unwrap();
        let chunk = WireMessage::PushShuffleChunk {
            job_id: 7,
            exchange_id: 2,
            bucket_id: 3,
            chunk_bytes: vec![11; 640],
        };
        let t0 = Instant::now();
        for _ in 0..200 {
            write_frame(&mut active, &chunk).unwrap();
            assert!(matches!(
                read_frame(&mut active).unwrap(),
                WireMessage::PushShuffleAck
            ));
        }
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_millis(500),
            "200 sequential reused-socket shuffle pushes took {elapsed:?} with {silent_count} silent peers"
        );

        let t_stop = Instant::now();
        shutdown.store(true, Ordering::Release);
        handle.join().unwrap();
        assert!(
            t_stop.elapsed() < Duration::from_secs(1),
            "listener with silent keep-alive peers must shut down promptly without unpark"
        );
        drop(active);
        drop(silent_peers);
    }

    #[test]
    fn pull_committed_chunks_set_nodelay_and_complete_without_nagle_stalls() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let shutdown = Arc::new(AtomicBool::new(false));
        let single_chunk = crate::distributed::protocol::ChunkPayload::from(vec![0x5Au8; 256]);
        let batch_chunk = crate::distributed::protocol::ChunkPayload::from(vec![0xA5u8; 64]);
        let single_srv = single_chunk.clone();
        let batch_srv = batch_chunk.clone();
        let handle = start_listener(
            listener,
            Arc::clone(&shutdown),
            false,
            move |msg| match msg {
                WireMessage::ReadCommittedChunk { .. } => WireMessage::CommittedChunk {
                    bytes: single_srv.clone(),
                },
                WireMessage::ReadCommittedChunks { keys, .. } => WireMessage::CommittedChunks {
                    chunks: vec![batch_srv.clone(); keys.len()],
                    send_profile: None,
                },
                other => WireMessage::error(
                    goose_ir::ErrorCode::Internal,
                    format!("unexpected message: {other:?}"),
                ),
            },
        )
        .unwrap();

        let mut client = connect(&addr).unwrap();
        assert!(
            client.nodelay().unwrap(),
            "connect() must enable TCP_NODELAY"
        );

        let t0 = Instant::now();
        for seq in 0..50u64 {
            write_frame(
                &mut client,
                &WireMessage::ReadCommittedChunk {
                    route: None,
                    job: 1,
                    attempt: 1,
                    bucket: 0,
                    seq,
                    feedback: None,
                },
            )
            .unwrap();
            match read_frame(&mut client).unwrap() {
                WireMessage::CommittedChunk { bytes } => assert_eq!(bytes.len(), 256),
                other => panic!("unexpected response: {other:?}"),
            }
        }
        for batch_len in [16usize, 64usize] {
            let keys: Vec<(u64, u16, u64)> = (0..batch_len as u64).map(|s| (1, 0, s)).collect();
            for _ in 0..25 {
                write_frame(
                    &mut client,
                    &WireMessage::ReadCommittedChunks {
                        route: None,
                        job: 1,
                        keys: keys.clone(),
                        feedback: None,
                    },
                )
                .unwrap();
                match read_frame(&mut client).unwrap() {
                    WireMessage::CommittedChunks { chunks, .. } => {
                        assert_eq!(chunks.len(), batch_len);
                        assert_eq!(chunks[0].len(), 64);
                    }
                    other => panic!("unexpected response: {other:?}"),
                }
            }
        }
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_millis(500),
            "100 sequential single/batch committed chunk pulls took {elapsed:?} (possible Nagle/Delayed-ACK stall)"
        );

        shutdown.store(true, Ordering::Release);
        drop(client);
        handle.join().unwrap();
    }

    #[test]
    fn timeout_cache_elides_redundant_setsockopt_and_preserves_deadlines_and_stalls() {
        // 1. 64 consecutive framed write + poll-read cycles on one TCP pair must set SO_SNDTIMEO
        //    once on the writer and SO_RCVTIMEO once on the reader.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let writer_handle = thread::spawn(move || {
            let mut client = TcpStream::connect(addr).unwrap();
            let _ = client.set_nodelay(true);
            let mut tx = TimeoutCache::default();
            for i in 0..64u64 {
                tx.write_frame(
                    &mut client,
                    &WireMessage::MuxGrantCredit {
                        stream: crate::distributed::protocol::ShuffleStreamId {
                            job: 1,
                            exchange: 2,
                            producer: 3,
                        },
                        credit_bytes: 1024,
                        acked_seq: i,
                    },
                )
                .unwrap();
            }
            tx.write_sets
        });

        let (mut server, _) = listener.accept().unwrap();
        let mut rx = TimeoutCache::default();
        for i in 0..64u64 {
            let header = match rx
                .read_header_with_poll(&mut server, Duration::from_millis(250), 256, FRAME_TIMEOUT)
                .unwrap()
            {
                PollHeader::Frame(h) => h,
                _ => panic!("expected frame {i}"),
            };
            let msg = rx.read_body(&mut server, header).unwrap();
            assert!(matches!(
                msg,
                WireMessage::MuxGrantCredit { acked_seq, .. } if acked_seq == i
            ));
        }
        let write_sets = writer_handle.join().unwrap();
        assert_eq!(write_sets, 1, "expected 1 SO_SNDTIMEO across 64 writes");
        assert_eq!(
            rx.read_sets, 1,
            "expected 1 SO_RCVTIMEO across 64 poll+reads"
        );

        // 2. Mid-frame stall longer than poll_timeout (15ms poll, 60ms pause, 2s frame timeout)
        //    must widen the cached socket timeout cleanly and deliver the full frame.
        let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let stall_writer = thread::spawn(move || {
            let mut client = TcpStream::connect(addr2).unwrap();
            let _ = client.set_nodelay(true);
            let payload = WireMessage::MuxPing.encode();
            let len = (payload.len() as u32).to_le_bytes();
            // Send only 2 bytes of the length header, pause past poll_timeout, then send the rest.
            client.write_all(&len[..2]).unwrap();
            thread::sleep(Duration::from_millis(60));
            client.write_all(&len[2..]).unwrap();
            client.write_all(&payload).unwrap();
        });
        let (mut server2, _) = listener2.accept().unwrap();
        let mut rx2 = TimeoutCache::default();
        let header = match rx2
            .read_header_with_poll(
                &mut server2,
                Duration::from_millis(15),
                256,
                Duration::from_secs(2),
            )
            .unwrap()
        {
            PollHeader::Frame(h) => h,
            _ => panic!("expected frame after mid-frame stall"),
        };
        assert!(matches!(
            rx2.read_body(&mut server2, header).unwrap(),
            WireMessage::MuxPing
        ));
        stall_writer.join().unwrap();

        // 3. Short deadline (< cached poll timeout) must still time out promptly without blocking
        //    for the cached longer timeout, and a truncated 4-byte zero-length header must still
        //    report DataCorruption rather than UnexpectedEof.
        let listener3 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr3 = listener3.local_addr().unwrap();
        let mut client3 = TcpStream::connect(addr3).unwrap();
        let (mut server3, _) = listener3.accept().unwrap();
        let mut rx3 = TimeoutCache::default();
        rx3.ensure_read_timeout(&server3, Duration::from_secs(5))
            .unwrap();
        let t0 = Instant::now();
        let err = rx3
            .read_header(&mut server3, 256, Duration::from_millis(30))
            .err()
            .expect("short deadline must time out");
        assert!(
            t0.elapsed() < Duration::from_millis(500),
            "short deadline blocked too long: {:?}",
            t0.elapsed()
        );
        assert_eq!(err.code, goose_ir::ErrorCode::Transport);

        client3.write_all(&0u32.to_le_bytes()).unwrap();
        drop(client3);
        let corrupt = rx3
            .read_header(&mut server3, 256, Duration::from_secs(1))
            .err()
            .expect("zero-length frame must fail");
        assert_eq!(corrupt.code, goose_ir::ErrorCode::DataCorruption);
    }

    #[test]
    fn send_rpc_typed_timed_reports_connection_reuse_and_linux_kernel_rtt() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stopped = Arc::new(AtomicBool::new(false));
        let worker = start_listener(listener, stopped.clone(), false, |req| match req {
            WireMessage::Ping { .. } => WireMessage::Pong {
                instance_id: 1,
                cpu_cores: 1,
                slot_capacity: 1,
                active_tasks: 0,
            },
            other => WireMessage::error(
                goose_ir::ErrorCode::Internal,
                format!("unexpected {other:?}"),
            ),
        })
        .unwrap();

        let (resp1, t1) = send_rpc_typed_timed(&addr, &WireMessage::ping()).unwrap();
        assert!(matches!(resp1, WireMessage::Pong { .. }));
        assert!(
            !t1.reused,
            "first RPC on a fresh endpoint must not be reused"
        );
        assert!(t1.rpc_ns > 0);

        let (resp2, t2) = send_rpc_typed_timed(&addr, &WireMessage::ping()).unwrap();
        assert!(matches!(resp2, WireMessage::Pong { .. }));
        assert!(t2.reused, "second RPC should reuse the pooled connection");
        assert!(t2.rpc_ns > 0);

        #[cfg(target_os = "linux")]
        {
            let rtt1 = t1
                .kernel_rtt_ns
                .expect("Linux TCP_INFO should report kernel RTT on first RPC");
            let rtt2 = t2
                .kernel_rtt_ns
                .expect("Linux TCP_INFO should report kernel RTT on reused RPC");
            assert!(
                rtt1 > 0 && rtt1 < 1_500_000,
                "loopback kernel RTT should be well under 1.5 ms, got {rtt1} ns"
            );
            assert!(
                rtt2 > 0 && rtt2 < 1_500_000,
                "loopback kernel RTT should be well under 1.5 ms, got {rtt2} ns"
            );
        }

        stopped.store(true, Ordering::Release);
        worker.thread().unpark();
        worker.join().unwrap();
    }

    #[test]
    fn idle_pool_retains_four_sockets_per_peer_across_64_peers() {
        const PEERS: usize = 64;
        let now = Instant::now();
        let scope = ConnectionScope::default;
        let mut idle: Vec<IdleEntry<usize>> = Vec::new();
        for round in 0..4 {
            for peer in 0..PEERS {
                let id = round * PEERS + peer;
                assert!(retain_idle(
                    &mut idle,
                    &format!("w{peer}:7000"),
                    scope(),
                    now,
                    id
                ));
            }
        }
        // Rotating through every peer keeps all 256 sockets without FIFO eviction.
        assert_eq!(idle.len(), MAX_IDLE_CONNECTIONS);
        assert!(idle.iter().enumerate().all(|(i, entry)| entry.3 == i));
        for peer in 0..PEERS {
            let addr = format!("w{peer}:7000");
            assert_eq!(idle.iter().filter(|entry| entry.0 == addr).count(), 4);
        }
        // A new endpoint evicts the oldest socket at the global cap.
        assert!(retain_idle(&mut idle, "new:7000", scope(), now, usize::MAX));
        assert_eq!(idle.len(), MAX_IDLE_CONNECTIONS);
        assert_eq!(idle[0].3, 1);
        assert_eq!(idle.last().map(|entry| entry.3), Some(usize::MAX));
    }

    #[test]
    fn idle_pool_caps_one_peer_and_expires_stale_sockets() {
        let start = Instant::now();
        let mut idle: Vec<IdleEntry<usize>> = Vec::new();
        for id in 0..MAX_IDLE_PER_PEER {
            assert!(retain_idle(
                &mut idle,
                "hot:1",
                ConnectionScope::default(),
                start,
                id
            ));
        }
        assert!(!retain_idle(
            &mut idle,
            "hot:1",
            ConnectionScope::default(),
            start,
            99
        ));
        assert!(retain_idle(
            &mut idle,
            "hot:1",
            ConnectionScope::current(Some(7)),
            start,
            100
        ));
        assert_eq!(idle.len(), MAX_IDLE_PER_PEER);
        let later = start + IDLE_CONNECTION_TTL + Duration::from_millis(1);
        assert!(retain_idle(
            &mut idle,
            "cold:1",
            ConnectionScope::default(),
            later,
            101
        ));
        assert_eq!(idle.len(), 1);
        assert_eq!(idle[0].3, 101);
    }

    #[test]
    fn rpc_reply_in_query_pool_succeeds_when_process_receive_pool_is_full() {
        let host = goose_ir::GlobalContext::isolated()
            .cgroup_memory_limit_bytes(Some(1 << 30))
            .build();
        let _host = host.enter();
        let process_pool = crate::ExecGlobalContext::current().receive_pool();
        assert_eq!(process_pool.limit_bytes(), MAX_FRAME_BYTES);
        let mut pinned = crate::MemoryReservation::new(Some(process_pool.clone()), "fill process");
        pinned.try_resize(process_pool.limit_bytes()).unwrap();

        let payload = vec![7u8; MAX_SPLIT_FRAME_BYTES + 1024];
        let serve_once = |payload: Vec<u8>| {
            let reply_msg = WireMessage::CommittedChunk {
                bytes: super::super::protocol::ChunkPayload::from(payload),
            };
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let handle = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut tc = TimeoutCache::default();
                let req = tc
                    .read_frame_bounded(&mut stream, MAX_FRAME_BYTES, FRAME_TIMEOUT)
                    .unwrap();
                assert!(matches!(req, WireMessage::Ping { .. }));
                tc.write_frame(&mut stream, &reply_msg).unwrap();
            });
            (addr, handle)
        };

        let (addr1, server1) = serve_once(payload.clone());
        let query_pool = crate::MemoryPool::new(4 * MAX_FRAME_BYTES);
        let got = send_rpc_typed_in_pool(&addr1, &WireMessage::ping(), &query_pool).unwrap();
        assert!(
            matches!(got, WireMessage::CommittedChunk { bytes } if bytes.len() == payload.len())
        );
        assert_eq!(query_pool.reserved_bytes(), 0);
        server1.join().unwrap();

        // Use a fresh endpoint so the pooled keep-alive socket from `addr1` cannot race
        // server-side close (`ErrorCode::Transport`) before reading the oversized reply.
        let (addr2, server2) = serve_once(payload);
        let err = send_rpc_typed(&addr2, &WireMessage::ping()).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        drop(pinned);
        server2.join().unwrap();
    }

    #[test]
    fn process_receive_pool_scales_with_host_memory_up_to_four_frames() {
        let host = goose_ir::GlobalContext::isolated()
            .cgroup_memory_limit_bytes(Some(16 << 30))
            .build();
        let _host = host.enter();
        assert_eq!(
            crate::ExecGlobalContext::current()
                .receive_pool()
                .limit_bytes(),
            4 * MAX_FRAME_BYTES
        );
    }
}
