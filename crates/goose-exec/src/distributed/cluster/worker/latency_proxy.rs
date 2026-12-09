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

//! Loopback link with independent full-duplex propagation delays.
use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::thread::{self};
use std::time::Duration;

use fastant::Instant;
use parking_lot::Mutex;

pub(super) struct LatencyProxy {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    sockets: Arc<Mutex<Vec<TcpStream>>>,
    listener: Option<JoinHandle<()>>,
}
impl LatencyProxy {
    pub(super) fn new(worker: String, rtt: Duration) -> Self {
        Self::with_rate(worker, rtt, None)
    }

    pub(super) fn with_rate(worker: String, rtt: Duration, bytes_per_sec: Option<u64>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let sockets = Arc::new(Mutex::new(Vec::new()));
        let gone = stop.clone();
        let live = sockets.clone();
        let listener = thread::spawn(move || {
            thread::scope(|scope| {
                for front in listener.incoming() {
                    let Ok(front) = front else { break };
                    let mut save = live.lock();
                    if gone.load(Ordering::Acquire) {
                        break;
                    }
                    let back = TcpStream::connect(&worker).unwrap();
                    front.set_nodelay(true).unwrap();
                    back.set_nodelay(true).unwrap();
                    save.push(front.try_clone().unwrap());
                    save.push(back.try_clone().unwrap());
                    drop(save);
                    let rev_input = back.try_clone().unwrap();
                    let rev_output = front.try_clone().unwrap();
                    scope.spawn(move || forward(front, back, rtt / 2, bytes_per_sec));
                    scope.spawn(move || forward(rev_input, rev_output, rtt / 2, bytes_per_sec));
                }
            })
        });
        Self {
            addr,
            stop,
            sockets,
            listener: Some(listener),
        }
    }
    pub(super) fn addr(&self) -> String {
        self.addr.to_string()
    }
}
impl Drop for LatencyProxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        for s in self.sockets.lock().drain(..) {
            let _ = s.shutdown(Shutdown::Both);
        }
        let _ = TcpStream::connect(self.addr);
        self.listener.take().unwrap().join().unwrap();
    }
}
fn forward(mut src: TcpStream, mut dst: TcpStream, delay: Duration, bytes_per_sec: Option<u64>) {
    let cancel = src.try_clone().unwrap();
    let (tx, rx) = mpsc::sync_channel(64);
    thread::scope(|scope| {
        scope.spawn(|| {
            loop {
                let mut bytes = vec![0; 64 << 10];
                let Ok(count) = src.read(&mut bytes) else {
                    break;
                };
                if count == 0 {
                    break;
                }
                bytes.truncate(count);
                if tx.send((Instant::now() + delay, bytes)).is_err() {
                    break;
                }
            }
            drop(tx);
        });
        let mut pacing_cursor: Option<Instant> = None;
        for (arrival, bytes) in rx {
            let mut ready = arrival;
            if let Some(bps) = bytes_per_sec.filter(|&b| b > 0) {
                let base = pacing_cursor.map_or(arrival, |prev| prev.max(arrival));
                let xfer_ns = (bytes.len() as u128)
                    .saturating_mul(1_000_000_000)
                    .div_ceil(bps as u128) as u64;
                ready = base + Duration::from_nanos(xfer_ns);
                pacing_cursor = Some(ready);
            }
            let wait = ready.saturating_duration_since(Instant::now());
            if !wait.is_zero() {
                thread::sleep(wait);
            }
            if dst.write_all(&bytes).is_err() {
                break;
            }
        }
        let _ = cancel.shutdown(Shutdown::Read);
        let _ = dst.shutdown(Shutdown::Write);
    });
}
