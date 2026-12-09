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

use std::net::TcpListener;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::Vector;

use super::super::protocol::WireMessage;
use super::super::transport::start_listener;
use super::*;

#[test]
fn eight_backpressured_destinations_leave_the_ninth_free_to_drain_broadcasts() {
    let slow = TcpListener::bind("127.0.0.1:0").unwrap();
    let fast = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut targets = vec![slow.local_addr().unwrap().to_string(); 8];
    targets.push(fast.local_addr().unwrap().to_string());
    let healthy_count = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let count = healthy_count.clone();
    let slow_listener = start_listener(slow, stop.clone(), false, move |_| {
        if count.load(Ordering::Acquire) < 3 {
            WireMessage::PushShuffleBackpressure {
                retry_micros: 5_000,
            }
        } else {
            WireMessage::PushShuffleAck
        }
    })
    .unwrap();
    let count = healthy_count.clone();
    let fast_listener = start_listener(fast, stop.clone(), false, move |_| {
        count.fetch_add(1, Ordering::Release);
        WireMessage::PushShuffleAck
    })
    .unwrap();
    let ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Broadcast,
        targets,
        1,
        None,
        crate::ShuffleWireCompression::Never,
    );
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(5_000)).enter();
    let result = with_streaming_shuffle(
        &ex,
        1,
        &AtomicBool::new(false),
        |_, _| unreachable!(),
        |s| {
            let mut writer = s.writer();
            let batch =
                RowVector::new_with_rows(Arc::new(Schema::empty()), vec![], 16_384).unwrap();
            writer.push(batch.clone())?;
            writer.push(batch.clone())?;
            writer.push(batch)?;
            writer.finish()
        },
    );
    stop.store(true, Ordering::Release);
    for listener in [slow_listener, fast_listener] {
        listener.thread().unpark();
        listener.join().unwrap();
    }
    result.unwrap();
    assert_eq!(healthy_count.load(Ordering::Acquire), 3);
}

#[test]
fn flushes_largest_buffer_on_pressure_and_holds_frame_charge_through_delivery() {
    let limit = 128 * 1024;
    let pool = MemoryPool::new(limit);
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Hash(vec![], 3),
        vec![socket.local_addr().unwrap().to_string()],
        3,
        None,
        crate::ShuffleWireCompression::Never,
    );
    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = std::sync::mpsc::channel();
    let budget = pool.clone();
    let listener = start_listener(socket, stop.clone(), false, move |msg| {
        let WireMessage::PushShuffleChunk {
            bucket_id,
            chunk_bytes,
            ..
        } = msg
        else {
            panic!("expected shuffle frame")
        };
        assert!(budget.reserved_bytes() >= chunk_bytes.len());
        tx.send(bucket_id).unwrap();
        WireMessage::PushShuffleAck
    })
    .unwrap();
    let big = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
        vec![Arc::new(Vector::new_constant(
            ScalarValue::Utf8("b".repeat(1_024)),
            1,
        ))],
    )
    .unwrap();
    let small = RowVector::new_with_rows(Arc::new(Schema::empty()), vec![], 1).unwrap();
    with_streaming_shuffle_with_transport(
        &ex,
        1,
        &AtomicBool::new(false),
        ShuffleTransport {
            profile: None,
            memory_only: false,
            mux_producers: None,
            stage_limit: usize::MAX,
            pool: &pool,
            retain_local: None,
            retain: None,
            peer_compress: None,
            producer_worker_id: 0,
            shuffle_store: None,
        },
        |_, _| unreachable!(),
        |s| {
            let mut w = s.writer();
            w.append(0, small.clone()).unwrap();
            w.append(1, big).unwrap();
            let room = goose_vector::GooseFrame::encode_workspace_bound(&small) + 7;
            let mut other = MemoryReservation::new(Some(pool.clone()), "other state");
            other.try_grow(limit - pool.reserved_bytes() - room)?;
            w.append(2, small).unwrap();
            assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), 1);
            drop(other);
            w.finish()
        },
    )
    .unwrap();
    stop.store(true, Ordering::Release);
    listener.thread().unpark();
    listener.join().unwrap();
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(pool.peak_bytes() <= limit);
}

#[test]
fn cancellation_during_retry_releases_queued_frame_charge() {
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = server.local_addr().unwrap().to_string();
    let cancelled = Arc::new(AtomicBool::new(false));
    let cancel = cancelled.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let listener = start_listener(server, stop.clone(), false, move |_| {
        cancel.store(true, Ordering::Release);
        WireMessage::PushShuffleBackpressure {
            retry_micros: 5_000,
        }
    })
    .unwrap();
    let pool = MemoryPool::new(64 * 1024);
    let ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec![target],
        1,
        None,
        crate::ShuffleWireCompression::Never,
    );
    let error = with_streaming_shuffle_with_transport(
        &ex,
        1,
        &cancelled,
        ShuffleTransport {
            profile: None,
            memory_only: false,
            mux_producers: None,
            stage_limit: pool.limit_bytes(),
            pool: &pool,
            retain_local: None,
            retain: None,
            peer_compress: None,
            producer_worker_id: 0,
            shuffle_store: None,
        },
        |_, _| unreachable!(),
        |s| {
            let mut writer = s.writer();
            writer.push(RowVector::new_with_rows(Arc::new(Schema::empty()), vec![], 1).unwrap())?;
            writer.finish()
        },
    )
    .err()
    .expect("tight codec budget fails");
    stop.store(true, Ordering::Release);
    listener.thread().unpark();
    listener.join().unwrap();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    assert!(pool.peak_bytes() > 0);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn mixed_retained_frames_keep_bucket_order_while_sender_is_busy() {
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
    let row = |n| {
        RowVector::new(
            schema.clone(),
            vec![Arc::new(Vector::new_constant(ScalarValue::Int32(n), 1))],
        )
        .unwrap()
    };
    let mut ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec!["w".into()],
        1,
        None,
        crate::ShuffleWireCompression::Never,
    );
    ex.attempt = Some(1);
    ex.local_target_idx = Some(0);
    let rows = Mutex::new(std::collections::BTreeMap::new());
    let (resume, wait) = std::sync::mpsc::channel();
    let wait = Mutex::new(wait);
    with_streaming_shuffle_with_transport(
        &ex,
        1,
        &AtomicBool::new(false),
        ShuffleTransport {
            profile: None,
            memory_only: false,
            mux_producers: None,
            retain_local: Some(&|_, sequence, batch| {
                let value = batch.get_row(0);
                if value[0] == ScalarValue::Int32(1) || value[0] == ScalarValue::Int32(3) {
                    return Ok(false);
                }
                rows.lock()
                    .insert(sequence.fetch_add(1, Ordering::Relaxed), vec![value]);
                Ok(true)
            }),
            retain: Some(&|_, sequence, frame| {
                if sequence == 0 {
                    wait.lock().recv_timeout(Duration::from_secs(3)).unwrap();
                }
                let batches = goose_vector::decode_row_vector_chunk(&frame).unwrap();
                rows.lock().insert(
                    sequence,
                    batches
                        .iter()
                        .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
                        .collect(),
                );
                Ok(())
            }),
            stage_limit: usize::MAX,
            pool: &MemoryPool::unbounded(),
            peer_compress: None,
            producer_worker_id: 0,
            shuffle_store: None,
        },
        |_, _| unreachable!(),
        |stream| {
            let mut writer = stream.writer();
            writer.push(row(1))?;
            writer.push(row(2))?;
            writer.flush(0).unwrap();
            writer.push(row(3))?;
            writer.flush(0).unwrap();
            writer.push(row(4))?;
            resume.send(()).unwrap();
            writer.finish()
        },
    )
    .unwrap();
    let actual: Vec<_> = rows.into_inner().into_values().flatten().collect();
    assert_eq!(
        actual,
        (1..=4).map(|i| row(i).get_row(0)).collect::<Vec<_>>()
    );
}

#[test]
fn one_row_encoder_waits_for_a_competing_driver_to_settle_its_workspace() {
    let pool = MemoryPool::new(32 << 10);
    let batch = RowVector::new_with_rows(Arc::new(Schema::empty()), vec![], 1).unwrap();
    let mut ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec!["w".into()],
        1,
        None,
        crate::ShuffleWireCompression::Never,
    );
    ex.attempt = Some(1);
    with_streaming_shuffle_with_transport(
        &ex,
        1,
        &AtomicBool::new(false),
        ShuffleTransport {
            profile: None,
            memory_only: false,
            mux_producers: None,
            retain_local: None,
            retain: Some(&|_, _, _| Ok(())),
            stage_limit: pool.limit_bytes(),
            pool: &pool,
            peer_compress: None,
            producer_worker_id: 0,
            shuffle_store: None,
        },
        |_, _| unreachable!(),
        |stream| {
            let codec = stream.codec_workspace.as_ref().unwrap();
            let active = codec.read();
            let mut competing = MemoryReservation::new(Some(pool.clone()), "Competing encoder");
            let workspace = goose_vector::GooseFrame::encode_workspace_bound(&batch) + 8;
            competing.try_grow(pool.limit_bytes() - (workspace - 1))?;
            std::thread::scope(|scope| {
                let writer = scope.spawn(|| {
                    let mut writer = stream.writer();
                    writer.push(batch)?;
                    writer.finish()
                });
                let start = fastant::Instant::now();
                // A queued exclusive retry prevents later readers from overtaking it.
                let waiting = loop {
                    if codec.try_read().is_none() {
                        break true;
                    }
                    if writer.is_finished() || start.elapsed() > Duration::from_secs(3) {
                        break false;
                    }
                    std::thread::yield_now();
                };
                drop(competing);
                drop(active);
                writer.join().unwrap()?;
                assert!(waiting);
                Ok(())
            })
        },
    )
    .unwrap();
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(pool.peak_bytes() <= pool.limit_bytes());
}
