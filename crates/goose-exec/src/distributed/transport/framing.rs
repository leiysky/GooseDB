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

//! Wire frame I/O, deadline-aware socket timeout caching, and vectored reads/writes.

use std::io::IoSlice;
use std::io::Read;
use std::io::Write;
use std::io::{self};
use std::net::TcpStream;
use std::net::ToSocketAddrs;
use std::sync::Arc;
use std::time::Duration;

use exn::Exn;
use fastant::Instant;

use super::CONNECT_TIMEOUT;
use super::FRAME_TIMEOUT;
use super::MAX_FRAME_BYTES;
use super::MAX_SPLIT_FRAME_BYTES;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::protocol::WireMessage;
use crate::distributed::DistributedError;

pub(in super::super) fn pool_sizes(cpus: usize) -> (usize, usize) {
    (cpus.saturating_mul(2).clamp(4, 32), cpus.clamp(4, 16))
}

pub(in super::super) fn host_cpus() -> usize {
    goose_ir::GlobalContext::current().available_parallelism()
}

pub(in super::super) fn rpc_timeout(max: Duration) -> exn::Result<Duration, DistributedError> {
    let timeout = goose_vector::QueryDeadline::current().cap(max);
    if timeout.is_zero() {
        exn::bail!(DistributedError::cancelled("Query deadline expired"));
    }
    Ok(timeout)
}

pub(in super::super) fn frame_error(context: &str, error: io::Error) -> DistributedError {
    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
        DistributedError::cancelled("Query deadline expired")
    } else {
        DistributedError::transport(format!("{context}: {error}"))
    }
}

pub(in super::super) fn time_remaining(deadline: Instant) -> io::Result<Duration> {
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
pub(in super::super) struct TimeoutCache {
    read: Option<Duration>,
    write: Option<Duration>,
    #[cfg(test)]
    pub(super) read_sets: usize,
    #[cfg(test)]
    pub(super) write_sets: usize,
}

pub(in super::super) enum PollHeader {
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

    pub(in super::super) fn ensure_read_timeout(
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

    pub(in super::super) fn read_exact_before(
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

    pub(in super::super) fn write_vectored_before(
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

    pub(in super::super) fn read_header(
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
    pub(in super::super) fn read_header_with_poll(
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

    pub(in super::super) fn discard_frame_body(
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

    pub(in super::super) fn read_body(
        &mut self,
        stream: &mut TcpStream,
        header: FrameHeader,
    ) -> exn::Result<WireMessage, DistributedError> {
        self.read_body_in(stream, header, None)
    }

    pub(in super::super) fn read_body_in(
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

    pub(super) fn read_admitted_body(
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

    pub(in super::super) fn read_frame_bounded(
        &mut self,
        stream: &mut TcpStream,
        max_bytes: usize,
        timeout: Duration,
    ) -> exn::Result<WireMessage, DistributedError> {
        self.read_frame_bounded_in(stream, max_bytes, timeout, None)
    }

    pub(in super::super) fn read_frame_bounded_in(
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
        chunks: &[ChunkPayload],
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

    pub(super) fn write_payload_parts(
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

    pub(in super::super) fn write_frame(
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

pub(in super::super) fn with_scheduled_write<T>(
    tag: Option<u8>,
    bytes: usize,
    write: impl FnOnce() -> exn::Result<T, DistributedError>,
) -> exn::Result<T, DistributedError> {
    with_scheduled_transfer(tag, bytes, None, write)
}

pub(super) fn is_bulk_tag(tag: u8) -> bool {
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
pub(super) fn with_scheduled_transfer<T>(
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
pub(in super::super) struct FrameHeader {
    pub(in super::super) len: usize,
    pub(in super::super) tag: u8,
    pub(in super::super) deadline: Instant,
}

pub(super) struct ReceivedFrame {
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
pub(super) fn read_transfer_request(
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

pub(in super::super) fn connect(addr: &str) -> io::Result<TcpStream> {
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
