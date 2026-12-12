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

use std::io::Write;
use std::io::{self};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::event::ManualResetEvent;
use asyncband::mpsc::BoundedReceiver;
use asyncband::mpsc::BoundedSender;
use asyncband::mpsc::TrySendError;
use goose_ir::Schema;
use goose_vector::RowVector;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::format::Encoder;
use super::format::Format;
use crate::ControlError;

pub(crate) enum ResultChunk {
    Data(Vec<u8>),
    Final(Vec<u8>),
}

pub(crate) type Packet = io::Result<ResultChunk>;
pub(crate) type Body = BoundedReceiver<Packet>;

pub(crate) fn blocking_send_packet(
    runtime: &tokio::runtime::Handle,
    send: &BoundedSender<Packet>,
    packet: Packet,
) -> io::Result<()> {
    let packet = match send.try_send(packet) {
        Ok(()) => return Ok(()),
        Err(TrySendError::Disconnected(_)) => return Err(io::ErrorKind::BrokenPipe.into()),
        Err(TrySendError::Full(packet)) => packet,
    };
    let (tx, rx) = goose_io::io_oneshot();
    let send = send.clone();
    runtime.spawn(async move {
        let res = send
            .send(packet)
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe));
        tx.send(res);
    });
    rx.recv_blocking()
        .unwrap_or_else(|| Err(io::Error::from(io::ErrorKind::BrokenPipe)))
}

struct Writer {
    send: std::sync::Weak<BoundedSender<Packet>>,
    cancel: Arc<AtomicBool>,
    runtime: tokio::runtime::Handle,
    finalizing: Arc<AtomicBool>,
}
impl Write for Writer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let len = data.len().min(64 << 10);
        if len == 0 {
            return Ok(0);
        }
        if self.cancel.load(Ordering::Acquire) {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let send = self.send.upgrade().ok_or(io::ErrorKind::BrokenPipe)?;
        let bytes = data[..len].to_vec();
        let chunk = if self.finalizing.load(Ordering::Acquire) {
            ResultChunk::Final(bytes)
        } else {
            ResultChunk::Data(bytes)
        };
        match send.try_reserve() {
            Ok(permit) => {
                let _ = permit.send(Ok(chunk));
                return Ok(len);
            }
            Err(TrySendError::Disconnected(())) => {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            Err(TrySendError::Full(())) => {}
        }
        let weak = self.send.clone();
        drop(send);
        let cancel = self.cancel.clone();
        let (tx, rx) = goose_io::io_oneshot();
        self.runtime.spawn(async move {
            let res = loop {
                if cancel.load(Ordering::Acquire) {
                    break Err(io::Error::from(io::ErrorKind::BrokenPipe));
                }
                let Some(send) = weak.upgrade() else {
                    break Err(io::Error::from(io::ErrorKind::BrokenPipe));
                };
                match tokio::time::timeout(Duration::from_millis(50), send.reserve()).await {
                    Ok(Ok(permit)) => {
                        break permit
                            .send(Ok(chunk))
                            .map(|()| len)
                            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe));
                    }
                    Ok(Err(_)) => break Err(io::Error::from(io::ErrorKind::BrokenPipe)),
                    Err(_) => {}
                };
            };
            tx.send(res);
        });
        rx.recv_blocking()
            .unwrap_or_else(|| Err(io::Error::from(io::ErrorKind::BrokenPipe)))
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

enum Cursor {
    Pending(Body),
    Ready(Body),
    Attached(Format),
    Closed,
}

pub(crate) enum Attachment {
    Pending,
    AlreadyAttached,
    Closed,
    Attached(Body, LiveBody),
}

pub(crate) struct LiveArrow {
    writer: Mutex<Option<Encoder<Writer>>>,
    sender: Mutex<Option<Arc<BoundedSender<Packet>>>>,
    cursor: Mutex<Cursor>,
    attached: Condvar,
    ready: ManualResetEvent,
    pub published: AtomicBool,
    pub disconnected: AtomicBool,
    pub succeeded: AtomicBool,
    finalizing: Arc<AtomicBool>,
    pub rows: AtomicUsize,
    pub bytes: AtomicUsize,
    cancel: Arc<AtomicBool>,
}
impl LiveArrow {
    pub fn new(cancel: Arc<AtomicBool>) -> Self {
        let (send, recv) = asyncband::mpsc::bounded(2);
        Self {
            writer: Default::default(),
            sender: Mutex::new(Some(Arc::new(send))),
            cursor: Mutex::new(Cursor::Pending(recv)),
            attached: Default::default(),
            ready: Default::default(),
            published: Default::default(),
            disconnected: Default::default(),
            succeeded: Default::default(),
            finalizing: Default::default(),
            rows: Default::default(),
            bytes: Default::default(),
            cancel,
        }
    }
    pub async fn wait(&self, timeout: Duration) {
        let _ = tokio::time::timeout(timeout, self.ready.wait()).await;
    }
    pub fn may_retry(&self) -> bool {
        !self.published.load(Ordering::Acquire) && matches!(*self.cursor.lock(), Cursor::Pending(_))
    }
    pub fn attach(self: &Arc<Self>, format: Format) -> Attachment {
        let mut cursor = self.cursor.lock();
        if self.cancel.load(Ordering::Acquire) {
            return Attachment::Closed;
        }
        match &*cursor {
            Cursor::Pending(_) => Attachment::Pending,
            Cursor::Closed => Attachment::Closed,
            Cursor::Attached(_) => Attachment::AlreadyAttached,
            Cursor::Ready(_) => {
                let Cursor::Ready(body) = std::mem::replace(&mut *cursor, Cursor::Attached(format))
                else {
                    unreachable!()
                };
                self.published.store(true, Ordering::Release);
                self.attached.notify_all();
                Attachment::Attached(body, LiveBody(self.clone()))
            }
        }
    }
    fn encode(&self, schema: &Schema, batch: Option<&RowVector>) -> exn::Result<(), ControlError> {
        let mut writer = self.writer.lock();
        if writer.is_none() {
            let mut cursor = self.cursor.lock();
            if matches!(*cursor, Cursor::Pending(_)) {
                let Cursor::Pending(body) = std::mem::replace(&mut *cursor, Cursor::Closed) else {
                    unreachable!()
                };
                *cursor = Cursor::Ready(body);
                self.ready.set();
            }
            let started = fastant::Instant::now();
            let format = loop {
                if self.cancel.load(Ordering::Acquire)
                    || matches!(*cursor, Cursor::Closed)
                    || (matches!(*cursor, Cursor::Ready(_))
                        && started.elapsed() >= Duration::from_secs(30))
                {
                    *cursor = Cursor::Closed;
                    self.ready.set();
                    exn::bail!(ControlError::cancelled("Result stream was not attached"));
                }
                if let Cursor::Attached(format) = *cursor {
                    break format;
                }
                self.attached
                    .wait_for(&mut cursor, Duration::from_millis(50));
            };
            drop(cursor);
            let send = self
                .sender
                .lock()
                .as_ref()
                .map(Arc::downgrade)
                .ok_or_else(|| ControlError::cancelled("Result stream closed"))?;
            let output = Writer {
                send,
                cancel: self.cancel.clone(),
                runtime: super::runtime(),
                finalizing: self.finalizing.clone(),
            };
            *writer = Some(
                Encoder::new(output, schema, format, None)
                    .map_err(|e| ControlError::internal(e.to_string()))?,
            );
        }
        if let Some(batch) = batch {
            let ipc = writer.as_mut().expect("initialized IPC writer");
            ipc.push(batch)
                .map_err(|e| ControlError::internal(e.to_string()))?;
            self.rows.fetch_add(batch.active_rows(), Ordering::Relaxed);
            self.bytes
                .fetch_add(batch.logical_byte_size(), Ordering::Relaxed);
        }
        Ok(())
    }
    pub fn push(&self, batch: &RowVector) -> exn::Result<(), ControlError> {
        self.encode(&batch.schema, Some(batch))
    }
    pub fn start_empty(&self, schema: &Schema) -> exn::Result<(), ControlError> {
        self.encode(schema, None)
    }
    /// Complete Arrow EOS or the text writer while quota, cancellation and the
    /// reader are still active. The HTTP terminator waits for job-store success.
    pub fn finish_encoder(&self) -> exn::Result<(), ControlError> {
        let writer = self
            .writer
            .lock()
            .take()
            .ok_or_else(|| ControlError::internal("Missing live result encoder"))?;
        self.finalizing.store(true, Ordering::Release);
        writer
            .finish()
            .map_err(|e| ControlError::internal(e.to_string()).into())
    }

    pub fn publish(&self, ok: bool) {
        *self.cursor.lock() = Cursor::Closed;
        self.succeeded.store(ok, Ordering::Release);
        self.ready.set();
        self.attached.notify_all();
        self.sender.lock().take();
    }
}

pub(crate) struct LiveBody(Arc<LiveArrow>);
impl LiveBody {
    pub fn complete(&self) -> bool {
        self.0.succeeded.load(Ordering::Acquire)
    }
}
impl Drop for LiveBody {
    fn drop(&mut self) {
        if !self.complete() {
            self.0.disconnected.store(true, Ordering::Release);
            self.0.cancel.store(true, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn encoder_failure_precedes_terminal_publication() {
        let stream = Arc::new(LiveArrow::new(Arc::default()));
        assert!(matches!(stream.attach(Format::Arrow), Attachment::Pending));
        assert!(stream.may_retry());
        let encoder = stream.clone();
        let encoded = Arc::new(ManualResetEvent::default());
        let ready = encoded.clone();
        let run = std::thread::spawn(move || {
            encoder
                .start_empty(&Schema::new(vec![goose_ir::Field::new(
                    "n",
                    goose_ir::DataType::Int64,
                    false,
                )]))
                .unwrap();
            ready.set();
        });
        stream.wait(Duration::from_secs(2)).await;
        assert!(!stream.may_retry());
        let Attachment::Attached(mut reader, guard) = stream.attach(Format::Arrow) else {
            panic!("schema should be ready")
        };
        loop {
            tokio::select! {
                ()=encoded.wait()=>break,
                chunk=reader.recv()=>{chunk.unwrap().unwrap();}
            }
        }
        run.join().unwrap();
        // Disconnect only the byte receiver. This forces the EOS write itself
        // to report failure independently of a cancellation flag.
        drop(reader);
        let encoder = stream.clone();
        assert!(
            std::thread::spawn(move || encoder.finish_encoder())
                .join()
                .unwrap()
                .is_err()
        );
        stream.publish(false);
        assert!(!guard.complete());
        assert!(matches!(stream.attach(Format::Arrow), Attachment::Closed));
    }

    #[test]
    fn blocking_send_packet_returns_broken_pipe_when_runtime_shuts_down() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let handle = rt.handle().clone();
        let (send, _recv) = asyncband::mpsc::bounded(1);
        // Fill capacity=1 so the next send must park on the runtime.
        send.try_send(Ok(ResultChunk::Data(vec![1]))).unwrap();
        drop(rt);
        let err = blocking_send_packet(&handle, &send, Ok(ResultChunk::Data(vec![2])))
            .expect_err("shut-down runtime must immediately drop oneshot sender and fail");
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    }
}
