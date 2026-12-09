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

use std::net::TcpStream;
use std::time::Duration;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::latency_proxy::LatencyProxy;
use super::*;
use crate::distributed::protocol::ShuffleStreamId;
use crate::distributed::shuffle::Frame;
use crate::distributed::transport::mux_client::MuxStream;
use crate::distributed::transport::push_chunk_vectored;
use crate::distributed::transport::read_frame;
use crate::distributed::transport::write_frame;

fn key(job: u64) -> ShuffleStreamId {
    ShuffleStreamId {
        job,
        exchange: 19,
        producer: 0,
    }
}

fn until(mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !f() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for shuffle credit"
        );
        std::thread::sleep(Duration::from_micros(100));
    }
}

fn payload() -> (Vec<u8>, ScalarValue) {
    let value = ScalarValue::Utf8("abcd".repeat(16384));
    let batch = RowVector::new(
        Arc::new(goose_ir::Schema::new(vec![Field::new(
            "value",
            DataType::Utf8,
            false,
        )])),
        vec![Arc::new(Vector::new_constant(value.clone(), 1))],
    )
    .unwrap();
    (goose_vector::encode_row_vector_chunk(&[batch]), value)
}

#[test]
fn a_stalled_mux_stream_leaves_other_jobs_and_control_requests_runnable() {
    let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let addr = worker.addr();
    let inbox = &worker.state.inbox;
    let (bytes, _) = payload();
    let pool = MemoryPool::new(64 << 20);
    let frame = Frame::for_test(0, bytes, &pool);
    for job in [41, 42] {
        inbox.open(job);
    }
    inbox.open_stream_exchange(41, 19, 1, 1).unwrap();
    let blocked = MuxStream::open(&addr, key(41), 1, 1 << 20).unwrap();
    for _ in 0..3 {
        assert!(blocked.offer(&frame).unwrap());
    }
    until(|| worker.state.memory.reserved_bytes() >= frame.bytes.len());
    let fast = MuxStream::open(&addr, key(42), 1, 1 << 20).unwrap();
    for _ in 0..4 {
        assert!(fast.offer(&frame).unwrap());
    }
    until(|| fast.finish().unwrap());
    let rows = inbox.drain_exchange_wire_chunks(42, 19).unwrap();
    assert_eq!(rows.len(), 4);
    assert!(rows
        .iter()
        .all(|(b, v)| *b == 0 && v == frame.bytes.as_ref()));
    assert!(blocked.outstanding().unwrap());
    assert!(matches!(
        send_rpc_typed(&addr, &WireMessage::ping()).unwrap(),
        WireMessage::Pong { .. }
    ));
    assert!(matches!(
        send_rpc_typed(&addr, &WireMessage::CancelJob { job_id: 41 }).unwrap(),
        WireMessage::Ack
    ));
    drop((blocked, fast, frame));
    inbox.clear(41).unwrap();
    inbox.clear(42).unwrap();
    until(|| pool.reserved_bytes() == 0 && worker.state.memory.reserved_bytes() == 0);
}

#[test]
fn duplicate_mux_frames_reset_only_the_offending_stream() {
    let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let mut socket = TcpStream::connect(worker.addr()).unwrap();
    let inbox = &worker.state.inbox;
    inbox.open(99);
    let stream = key(99);
    write_frame(&mut socket, &WireMessage::OpenShuffleMux).unwrap();
    assert!(matches!(
        read_frame(&mut socket).unwrap(),
        WireMessage::OpenShuffleMuxAck
    ));
    write_frame(
        &mut socket,
        &WireMessage::MuxStreamOpen {
            receiver: 0,
            stream,
            producers: 1,
        },
    )
    .unwrap();
    assert!(matches!(
        read_frame(&mut socket).unwrap(),
        WireMessage::MuxGrantCredit {
            credit_bytes: 0,
            ..
        }
    ));
    let (bytes, _) = payload();
    write_frame(
        &mut socket,
        &WireMessage::MuxGrantCredit {
            stream,
            credit_bytes: (bytes.len() + size_of::<Vec<u8>>()) as u64,
            acked_seq: (bytes.len() + size_of::<Vec<u8>>()) as u64,
        },
    )
    .unwrap();
    assert!(matches!(
        read_frame(&mut socket).unwrap(),
        WireMessage::MuxGrantCredit {
            credit_bytes: 1..,
            ..
        }
    ));
    let msg = WireMessage::MuxShuffleChunk {
        stream,
        sequence: 0,
        bucket: 5,
        bytes: bytes.clone(),
    };
    write_frame(&mut socket, &msg).unwrap();
    write_frame(&mut socket, &msg).unwrap();
    loop {
        match read_frame(&mut socket).unwrap() {
            WireMessage::MuxGrantCredit { .. } => continue,
            WireMessage::MuxStreamReset { stream: s, .. } if s == stream => break,
            m => panic!("unexpected mux response {m:?}"),
        }
    }
    write_frame(&mut socket, &WireMessage::MuxPing).unwrap();
    assert!(matches!(
        read_frame(&mut socket).unwrap(),
        WireMessage::MuxPong
    ));
    assert_eq!(
        inbox.drain_exchange_wire_chunks(99, 19).unwrap(),
        vec![(5, bytes)]
    );
    write_frame(
        &mut socket,
        &WireMessage::MuxStreamOpen {
            receiver: 0,
            stream,
            producers: 1,
        },
    )
    .unwrap();
    assert!(matches!(
        read_frame(&mut socket).unwrap(),
        WireMessage::MuxStreamReset {
            code: ErrorCode::DataCorruption,
            ..
        }
    ));
}

#[test]
fn delayed_loopback_delivers_identical_batches_and_releases_all_charges() {
    for rtt in [Duration::from_micros(500), Duration::from_millis(2)] {
        let worker = WorkerNode::start(
            "127.0.0.1:0",
            ExecutionConfig {
                worker_inbox_limit_bytes: 64 << 20,
                ..ExecutionConfig::default()
            },
        )
        .unwrap();
        let proxy = LatencyProxy::new(worker.addr(), rtt);
        for mux in [false, true] {
            run_delayed(&worker, &proxy.addr(), mux, 16);
        }
    }
}
fn run_delayed(worker: &WorkerNode, addr: &str, mux: bool, frames: usize) {
    let inbox = &worker.state.inbox;
    let job = if mux { 1001 } else { 1000 };
    inbox.open(job);
    inbox.open_stream_exchange(job, 19, 1, 4 << 20).unwrap();
    let (bytes, value) = payload();
    let pool = MemoryPool::new(64 << 20);
    let frame = Frame::for_test(0, bytes, &pool);
    let stream = inbox
        .open_stream(job, 19, None, false, worker.state.memory.clone())
        .unwrap();
    let stopped = AtomicBool::new(false);
    let seen = std::thread::scope(|scope| {
        let consume = scope.spawn(move || {
            let mut seen = 0;
            while let Some(batch) = stream.next_batch().unwrap() {
                assert_eq!(batch.num_rows, 1);
                assert_eq!(batch.columns[0].get_scalar(0), value);
                seen += 1;
            }
            seen
        });
        let monitor = scope.spawn(|| loop {
            inbox.open(2000);
            assert!(matches!(
                send_rpc_typed(addr, &WireMessage::ping()).unwrap(),
                WireMessage::Pong { .. }
            ));
            assert!(matches!(
                send_rpc_typed(addr, &WireMessage::CancelJob { job_id: 2000 }).unwrap(),
                WireMessage::Ack
            ));
            if stopped.load(Ordering::Acquire) {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        });
        if mux {
            let writer = MuxStream::open(addr, key(job), 1, 4 << 20).unwrap();
            for _ in 0..frames {
                let owned = Frame::for_test(0, frame.bytes.as_ref().clone(), &pool);
                until(|| writer.offer(&owned).unwrap());
            }
            until(|| writer.finish().unwrap());
        } else {
            for _ in 0..frames {
                until(|| {
                    push_chunk_vectored(addr, job, 19, 0, &frame.bytes)
                        .unwrap()
                        .retry_delay()
                        .is_none()
                });
            }
            assert!(matches!(
                send_rpc_typed(
                    addr,
                    &WireMessage::FinishShuffleStream {
                        job_id: job,
                        exchange_id: 19,
                        producer_id: 0
                    }
                )
                .unwrap(),
                WireMessage::Ack
            ));
        }
        let count = consume.join().unwrap();
        stopped.store(true, Ordering::Release);
        monitor.join().unwrap();
        count
    });
    assert_eq!(seen, frames);
    inbox.clear(job).unwrap();
    drop(frame);
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(worker.state.memory.reserved_bytes(), 0);
}

#[test]
fn a_disconnected_mux_retains_the_sent_frame_until_failure_reaches_its_owner() {
    use std::sync::mpsc::channel;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (accepted, rx) = channel();
    let (disconnect, close) = channel();
    let pool = MemoryPool::new(64 << 20);
    let frame = Frame::for_test(0, payload().0, &pool);
    let charged = pool.reserved_bytes();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let (mut peer, _) = listener.accept().unwrap();
            assert!(matches!(
                read_frame(&mut peer).unwrap(),
                WireMessage::OpenShuffleMux
            ));
            write_frame(&mut peer, &WireMessage::OpenShuffleMuxAck).unwrap();
            let WireMessage::MuxStreamOpen { stream, .. } = read_frame(&mut peer).unwrap() else {
                panic!("expected stream open");
            };
            write_frame(
                &mut peer,
                &WireMessage::MuxGrantCredit {
                    stream,
                    credit_bytes: 1 << 20,
                    acked_seq: 0,
                },
            )
            .unwrap();
            assert!(matches!(
                read_frame(&mut peer).unwrap(),
                WireMessage::MuxShuffleChunk { sequence: 0, .. }
            ));
            accepted.send(()).unwrap();
            close.recv_timeout(Duration::from_secs(5)).unwrap();
        });
        let out = MuxStream::open(&addr, key(77), 1, 1 << 20).unwrap();
        assert!(out.offer(&frame).unwrap());
        drop(frame);
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(pool.reserved_bytes(), charged);
        disconnect.send(()).unwrap();
        until(|| out.finish().is_err());
        assert!(out.outstanding().is_err());
        assert_eq!(pool.reserved_bytes(), 0);
    });
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn sixty_four_mib_materialized_mux_spills_and_reads_each_frame_once() {
    use goose_vector::SpillRuntime;
    const LIMIT: usize = 64 << 20;
    let worker = WorkerNode::start(
        "127.0.0.1:0",
        ExecutionConfig {
            worker_inbox_limit_bytes: LIMIT,
            ..ExecutionConfig::default()
        },
    )
    .unwrap();
    let path = std::env::temp_dir().join(goose_io::new_run_id());
    let disk = Arc::new(goose_io::DiskSpillRuntime::new(&path));
    let inbox = &worker.state.inbox;
    inbox.open_with_spill(57, Some(disk.clone()));
    let (bytes, value) = payload();
    let pool = MemoryPool::new(LIMIT);
    let frame = Frame::for_test(0, bytes, &pool);
    let count = LIMIT.div_ceil(frame.bytes.len());
    let out = MuxStream::open(&worker.addr(), key(57), 1, 4 << 20).unwrap();
    for _ in 0..count {
        until(|| out.offer(&frame).unwrap());
    }
    until(|| out.finish().unwrap());
    let stream = inbox
        .open_stream(57, 19, None, false, worker.state.memory.clone())
        .unwrap();
    for _ in 0..count {
        let batch = stream.next_batch().unwrap().unwrap();
        assert_eq!(batch.num_rows, 1);
        assert_eq!(batch.columns[0].get_scalar(0), value);
    }
    assert!(stream.next_batch().unwrap().is_none());
    drop((out, stream, frame));
    inbox.clear(57).unwrap();
    assert!(disk.bytes_spilled() > 0);
    assert!(worker.state.memory.peak_bytes() <= LIMIT);
    assert_eq!(worker.state.memory.reserved_bytes(), 0);
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(std::fs::read_dir(disk.query_dir()).unwrap().count(), 0);
    drop(disk);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn competing_nonspill_jobs_wait_for_each_others_funded_bytes() {
    let (bytes, value) = payload();
    let cost = bytes.len() + size_of::<Vec<u8>>();
    let limit = cost + 24;
    let worker = WorkerNode::start(
        "127.0.0.1:0",
        ExecutionConfig {
            worker_inbox_limit_bytes: limit,
            ..ExecutionConfig::default()
        },
    )
    .unwrap();
    let pool = MemoryPool::new(1 << 20);
    let frame = Frame::for_test(0, bytes, &pool);
    let inbox = &worker.state.inbox;
    for id in [21, 22] {
        inbox.open(id);
        inbox.open_stream_exchange(id, 19, 1, limit * 4).unwrap();
    }
    let a = MuxStream::open(&worker.addr(), key(21), 1, 1 << 20).unwrap();
    assert!(a.offer(&frame).unwrap());
    until(|| !a.outstanding().unwrap());
    let b = MuxStream::open(&worker.addr(), key(22), 1, 1 << 20).unwrap();
    assert!(b.offer(&frame).unwrap());
    assert!(!b.finish().unwrap());
    let receiver = inbox
        .open_stream(21, 19, None, false, MemoryPool::new(1 << 20))
        .unwrap();
    until(|| a.finish().unwrap());
    assert_eq!(
        receiver.next_batch().unwrap().unwrap().columns[0].get_scalar(0),
        value
    );
    assert!(receiver.next_batch().unwrap().is_none());
    until(|| b.finish().unwrap());
    assert_eq!(inbox.drain_exchange_wire_chunks(22, 19).unwrap().len(), 1);
    assert!(worker.state.memory.peak_bytes() <= limit);
    assert_eq!(worker.state.memory.reserved_bytes(), 0);
}

#[test]
fn acknowledged_but_starved_stream_probes_the_peer_and_preserves_first_reset() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let pool = MemoryPool::new(1 << 20);
    let frame = Frame::for_test(0, payload().0, &pool);
    let cost = frame.bytes.len() + size_of::<Vec<u8>>();
    let (sent, done) = std::sync::mpsc::channel();
    let (stage, stages) = std::sync::mpsc::channel();
    let (resume, gate) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let (mut p, _) = listener.accept().unwrap();
            assert!(matches!(
                read_frame(&mut p).unwrap(),
                WireMessage::OpenShuffleMux
            ));
            write_frame(&mut p, &WireMessage::OpenShuffleMuxAck).unwrap();
            let WireMessage::MuxStreamOpen { stream, .. } = read_frame(&mut p).unwrap() else {
                panic!("expected MuxStreamOpen")
            };
            write_frame(
                &mut p,
                &WireMessage::MuxGrantCredit {
                    stream,
                    credit_bytes: cost as u64,
                    acked_seq: 0,
                },
            )
            .unwrap();
            assert!(matches!(
                read_frame(&mut p).unwrap(),
                WireMessage::MuxShuffleChunk { sequence: 0, .. }
            ));
            stage.send(()).unwrap();
            gate.recv_timeout(Duration::from_secs(5)).unwrap();
            write_frame(
                &mut p,
                &WireMessage::MuxGrantCredit {
                    stream,
                    credit_bytes: 0,
                    acked_seq: 1,
                },
            )
            .unwrap();
            assert!(matches!(read_frame(&mut p).unwrap(), WireMessage::MuxPing));
            write_frame(&mut p, &WireMessage::MuxPong).unwrap();
            stage.send(()).unwrap();
            gate.recv_timeout(Duration::from_secs(5)).unwrap();
            for code in [ErrorCode::MemoryLimitExceeded, ErrorCode::Cancelled] {
                write_frame(&mut p, &WireMessage::MuxStreamReset { stream, code }).unwrap();
            }
            sent.send(()).unwrap();
            gate.recv_timeout(Duration::from_secs(5)).unwrap();
        });
        let out = MuxStream::open(&addr, key(99), 1, 1 << 20).unwrap();
        assert!(out.offer(&frame).unwrap());
        assert!(out.offer(&frame).unwrap());
        drop(frame);
        stages.recv_timeout(Duration::from_secs(5)).unwrap();
        let signal = out.credit_signal();
        let before_credit = signal.generation();
        resume.send(()).unwrap();
        until(|| signal.generation() != before_credit);
        stages.recv_timeout(Duration::from_secs(5)).unwrap();
        let before_reset = signal.generation();
        resume.send(()).unwrap();
        done.recv_timeout(Duration::from_secs(6)).unwrap();
        until(|| signal.generation() != before_reset);
        until(|| out.finish().is_err());
        assert_eq!(
            out.outstanding().unwrap_err().code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(pool.reserved_bytes(), 0);
        resume.send(()).unwrap();
    });
}

fn small_exchange_frame(pool: &Arc<MemoryPool>, bytes: usize) -> Frame {
    let batch = RowVector::new(
        Arc::new(goose_ir::Schema::new(vec![Field::new(
            "s",
            DataType::Utf8,
            false,
        )])),
        vec![Arc::new(Vector::new_constant(
            ScalarValue::Utf8("A".repeat(bytes)),
            1,
        ))],
    )
    .unwrap();
    Frame::for_test(0, goose_vector::encode_row_vector_chunk(&[batch]), pool)
}

#[test]
fn idle_nonspill_flows_hold_no_unrequested_credit() {
    for (limit, count, small, large) in [
        (16 << 20, 8, 4 << 10, 64 << 10),
        (100 << 10, 2, 1 << 10, 92 << 10),
    ] {
        let worker = WorkerNode::start(
            "127.0.0.1:0",
            ExecutionConfig {
                worker_inbox_limit_bytes: limit,
                ..ExecutionConfig::default()
            },
        )
        .unwrap();
        let pool = MemoryPool::new(4 << 20);
        let first = small_exchange_frame(&pool, small);
        let next = small_exchange_frame(&pool, large);
        let inbox = &worker.state.inbox;
        let mut streams = Vec::new();
        for id in 0..=count {
            inbox.open(id);
            inbox.open_stream_exchange(id, 19, 1, limit).unwrap();
            let out = MuxStream::open(&worker.addr(), key(id), 1, limit).unwrap();
            let read = inbox
                .open_stream(id, 19, None, false, MemoryPool::new(1 << 20))
                .unwrap();
            if id < count {
                assert!(out.offer(&first).unwrap());
                until(|| !out.outstanding().unwrap());
                assert_eq!(read.next_batch().unwrap().unwrap().num_rows, 1);
            }
            streams.push((out, read));
        }
        assert_eq!(worker.state.memory.reserved_bytes(), 0);
        // Both leases must cover a complete row. Whichever wins releases its funded
        // frame when consumed, so the other can proceed even in the 100 KiB case.
        let outputs = if count == 2 {
            &streams[..2]
        } else {
            &streams[count as usize..]
        };
        std::thread::scope(|scope| {
            for (out, read) in outputs {
                assert!(out.offer(&next).unwrap());
                scope.spawn(move || {
                    until(|| !out.outstanding().unwrap());
                    assert_eq!(read.next_batch().unwrap().unwrap().num_rows, 1);
                });
            }
        });
        for (out, _) in &streams {
            until(|| out.finish().unwrap());
        }
        assert_eq!(worker.state.memory.reserved_bytes(), 0);
    }
}

#[test]
fn adaptive_lz4_distinguishes_throttled_peer_from_fast_cpu_heavy_peer_over_tcp() {
    goose_io::ensure_wire_chunk_compression();
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let fast_worker = WorkerNode::start("127.0.0.1:0", cfg.clone()).unwrap();
    let slow_worker = WorkerNode::start("127.0.0.1:0", cfg.clone()).unwrap();
    let consumer = WorkerNode::start("127.0.0.1:0", cfg).unwrap();

    // Fast peer: direct loopback TCP (unthrottled).
    let fast_addr = fast_worker.addr();
    // Slow peer: 2 ms RTT, throttled to 1.5 MB/s so even under heavy parallel debug-test CPU
    // load on CI runners it remains well below unthrottled loopback.
    let slow_proxy = LatencyProxy::with_rate(
        slow_worker.addr(),
        Duration::from_millis(2),
        Some(1_500_000),
    );
    let slow_addr = slow_proxy.addr();
    // Use debug-CI-safe thresholds between the 1.5 MB/s throttled link and unthrottled loopback
    // (production 240/320 MB/s thresholds are verified deterministically in exchange_stream tests).
    consumer
        .state
        .reads
        .set_thresholds_for_test(4_000_000, 6_000_000);

    let schema = Arc::new(goose_ir::Schema::new(vec![Field::new(
        "s",
        DataType::Utf8,
        false,
    )]));
    let n = 4_096usize;
    let vals: Vec<_> = (0..n)
        .map(|i| {
            ScalarValue::Utf8(format!(
                "compressible_chunk_payload_{:02}_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                i % 8
            ))
        })
        .collect();
    let big_batch = RowVector::new(
        schema.clone(),
        vec![Arc::new(
            Vector::from_scalars(&DataType::Utf8, &vals).unwrap(),
        )],
    )
    .unwrap();
    let raw_frame = Arc::new(goose_vector::encode_row_vector_chunk(std::slice::from_ref(
        &big_batch,
    )));
    assert!(raw_frame.len() >= 256 * 1024);
    let tiny_batch = RowVector::new(
        schema.clone(),
        vec![Arc::new(Vector::new_constant(
            ScalarValue::Utf8("hi".into()),
            1,
        ))],
    )
    .unwrap();
    let tiny_frame = Arc::new(goose_vector::encode_row_vector_chunk(&[tiny_batch]));

    let job_id = 42u64;
    let cancel = AtomicBool::new(false);
    // Stage tiny (RTT) + bulk committed frames on both workers.
    for (w, attempt) in [(&fast_worker, 1u64), (&slow_worker, 2u64)] {
        w.state
            .retained
            .write(
                job_id,
                (attempt, 0, 0),
                Arc::clone(&tiny_frame),
                None,
                &cancel,
            )
            .unwrap();
        w.state
            .retained
            .write(
                job_id,
                (attempt, 0, 1),
                Arc::clone(&raw_frame),
                None,
                &cancel,
            )
            .unwrap();
    }

    // Pull committed chunks through the real ExchangeStreamOverride path on `consumer`,
    // injecting a CPU-heavy pause between pulls on the fast peer to verify slow compute
    // does not trigger false LZ4 compression.
    let stage_pool = MemoryPool::new(64 << 20);
    let spec = crate::distributed::protocol::IncomingExchangeSpec {
        exchange_id: 7,
        total_buckets: 1,
        is_broadcast: false,
        assigned_buckets: vec![0],
        skew_slices: vec![],
        committed: vec![
            crate::distributed::protocol::ChunkRun {
                fragment: 0,
                attempt: 1,
                bucket: 0,
                count: 2,
            },
            crate::distributed::protocol::ChunkRun {
                fragment: 1,
                attempt: 2,
                bucket: 0,
                count: 2,
            },
        ],
        producer_addrs: vec![fast_addr.clone(), slow_addr.clone()],
    };
    let cancelled = Arc::new(AtomicBool::new(false));
    let incoming = [spec];
    let stream_override = super::super::exchange_stream::build_stage_exchange_stream_override(
        super::super::exchange_stream::StageStreamParams {
            worker_id: 2,
            pool: stage_pool,
            reads: Arc::clone(&consumer.state.reads),
            storage: None,
            inbox: &consumer.state.inbox,
            job_id,
            retained: Arc::clone(&consumer.state.retained),
            auth: None,
            needs_exchange: true,
            cancelled: &cancelled,
            incoming_shuffle: None,
            incoming_exchanges: &incoming,
        },
    )
    .unwrap();
    let plan = crate::planner::PhysicalPlan::ExchangeSource {
        exchange_id: 7,
        schema: (*schema).clone(),
        has_filter_or_reduction: false,
        estimated_base_rows: None,
    };
    let stream = stream_override(&plan).unwrap().expect("exchange stream");
    let mut pulled_rows = 0usize;
    while let Some(batch) = stream.next_batch().unwrap() {
        pulled_rows += batch.num_rows;
        // Simulate CPU-heavy consumer work between pulls; must not poison wire rate.
        std::thread::sleep(Duration::from_millis(15));
    }
    assert_eq!(pulled_rows, 2 * (1 + n));

    // Per-peer adaptive decision: fast peer stays OFF even under CPU-heavy consumer work,
    // while throttled slow peer flips ON independently.
    let fast_bps = consumer
        .state
        .reads
        .peer_wire_bps(&fast_addr)
        .expect("fast peer measured");
    let slow_bps = consumer
        .state
        .reads
        .peer_wire_bps(&slow_addr)
        .expect("slow peer measured");
    assert!(
        fast_bps > slow_bps * 2,
        "expected fast peer ({fast_bps} B/s) >> slow peer ({slow_bps} B/s)"
    );
    assert!(!consumer.state.reads.should_compress_peer(&fast_addr));
    assert!(consumer.state.reads.should_compress_peer(&slow_addr));

    // Verify end-to-end Auto shuffle emission: buckets for fast_addr stay uncompressed while
    // buckets for slow_addr are LZ4-compressed.
    let mut out_ex = crate::distributed::protocol::OutgoingExchange::for_targets(
        8,
        goose_ir::Partitioning::Hash(vec![goose_ir::col("s")], 2),
        vec![fast_addr.clone(), slow_addr.clone()],
        2,
        None,
        crate::ShuffleWireCompression::Auto,
    );
    out_ex.attempt = Some(3);
    let emitted = Mutex::new(std::collections::HashMap::<u16, Vec<Arc<Vec<u8>>>>::new());
    let peer_compress = |addr: &str| consumer.state.reads.should_compress_peer(addr);
    crate::distributed::shuffle::with_streaming_shuffle_with_transport(
        &out_ex,
        job_id,
        &AtomicBool::new(false),
        crate::distributed::shuffle::ShuffleTransport {
            profile: None,
            memory_only: true,
            mux_producers: None,
            stage_limit: usize::MAX,
            pool: &MemoryPool::unbounded(),
            retain_local: None,
            retain: Some(&|bucket, _, bytes| {
                emitted.lock().entry(bucket).or_default().push(bytes);
                Ok(())
            }),
            peer_compress: Some(&peer_compress),
            producer_worker_id: 2,
            shuffle_store: None,
        },
        |_, _| unreachable!(),
        |s| {
            let mut w = s.writer();
            w.push(big_batch.clone())?;
            w.finish()
        },
    )
    .unwrap();
    let emitted = emitted.into_inner();
    let is_compressed =
        |frame: &[u8]| (u32::from_le_bytes(frame[..4].try_into().unwrap()) & 0x8000_0000) != 0;
    assert!(emitted[&0].iter().all(|f| !is_compressed(f)));
    assert!(emitted[&1].iter().all(|f| is_compressed(f)));
}
