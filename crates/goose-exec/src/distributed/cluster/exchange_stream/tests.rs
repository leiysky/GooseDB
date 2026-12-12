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

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_vector::RowVector;
use parking_lot::Mutex;

use super::committed::*;
use super::peer_feedback::*;
use super::*;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::protocol::ChunkRun;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::PeerLinkFeedback;
use crate::distributed::transport::RpcTiming;
use crate::engine::ExchangeBatchStream;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;

#[cfg(test)]
mod manifest_tests {
    use super::*;
    #[test]
    fn skew_slices_continue_across_selected_attempts_and_reopen_identically() {
        let mut spec = IncomingExchangeSpec {
            exchange_id: 6,
            total_buckets: 3,
            is_broadcast: false,
            assigned_buckets: vec![],
            skew_slices: vec![crate::distributed::protocol::SkewChunkSlice {
                bucket_id: 2,
                chunk_offset: 1,
                chunk_stride: 3,
            }],
            producer_addrs: vec![],
            committed: vec![
                ChunkRun {
                    attempt: 20,
                    fragment: 0,
                    bucket: 2,
                    count: 2,
                },
                ChunkRun {
                    attempt: 27,
                    fragment: 1,
                    bucket: 2,
                    count: 6,
                },
            ],
        };
        for _ in 0..2 {
            assert_eq!(
                committed_chunks(&spec)
                    .map(|(r, n)| (r.attempt, n))
                    .collect::<Vec<_>>(),
                vec![(20, 1), (27, 2), (27, 5)]
            );
        }
        spec.committed.clear();
        assert_eq!(committed_chunks(&spec).count(), 0);
    }

    #[test]
    fn rotated_committed_chunks_preserve_skew_slices_and_spread_producers() {
        let spec = IncomingExchangeSpec {
            exchange_id: 9,
            total_buckets: 4,
            is_broadcast: false,
            assigned_buckets: vec![],
            skew_slices: vec![crate::distributed::protocol::SkewChunkSlice {
                bucket_id: 2,
                chunk_offset: 1,
                chunk_stride: 3,
            }],
            producer_addrs: vec![
                "127.0.0.1:1".into(),
                "127.0.0.1:2".into(),
                "127.0.0.1:3".into(),
                "127.0.0.1:4".into(),
            ],
            committed: (0..4u32)
                .map(|fragment| ChunkRun {
                    attempt: 10 + u64::from(fragment),
                    fragment,
                    bucket: 2,
                    count: 3,
                })
                .collect(),
        };
        let canonical: std::collections::BTreeSet<_> = committed_chunks_rotated(&spec, 0)
            .map(|(r, seq)| (r.fragment, seq))
            .collect();
        for worker_id in 0..4u32 {
            let items: Vec<_> = committed_chunks_rotated(&spec, worker_id)
                .map(|(r, seq)| (r.fragment, seq))
                .collect();
            assert_eq!(items[0].0, worker_id);
            let set: std::collections::BTreeSet<_> = items.into_iter().collect();
            assert_eq!(set, canonical);
        }
    }
}

#[cfg(test)]
mod replay_tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::Vector;

    use super::*;
    use crate::distributed::retained::RetainedFrames;

    #[test]
    fn committed_object_replay_reads_near_frames_once() {
        use goose_vector::ShuffleStore;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = Arc::new(goose_io::IoGlobalContext::default());
        host.set_extension(io.clone());
        let _host = host.enter();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::new(32 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let frame = |rows| {
            let batch = RowVector::new(
                schema.clone(),
                vec![Arc::new(Vector::new_constant(ScalarValue::Int64(1), rows))],
            )
            .unwrap();
            goose_vector::encode_row_vector_chunk(&[batch])
        };
        let run = ChunkRun {
            attempt: 10,
            fragment: 0,
            bucket: 0,
            count: 3,
        };
        let mut writer = Publisher::open(&store, 7, 10, 0, 2, &pool).unwrap();
        for seq in 0..3 {
            writer.append(0, seq, frame(1 + seq as usize)).unwrap();
        }
        writer.finish().unwrap().publish(vec![42]).unwrap();
        let segment = Segment::open(&store, 7, run, &pool).unwrap();
        let chunks = (0u64..3).map(move |seq| (run, seq));
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (0, 0),
                pool: pool.clone(),
                job: 7,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Store {
                    segments: HashMap::from([((10, 0), segment)]),
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };
        // An earlier read retains the remaining window. Failing to acquire the
        // next frame's charge must leave that frame available for the retry.
        let mut occupied = MemoryReservation::new(Some(pool.clone()), "Earlier read");
        occupied.try_grow(pool.available_bytes()).unwrap();
        {
            let mut cursor = stream.inner.cursor.lock();
            cursor.in_flight = 1;
            assert!(
                stream
                    .inner
                    .source
                    .claim(&mut cursor, &pool, 7, 0)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(cursor.chunks.peek().unwrap().1, 0);
            cursor.in_flight = 0;
        }
        drop(occupied);
        let before = io.shuffle_metrics.snapshot();
        for count in 1..=3 {
            assert_eq!(stream.next_batch().unwrap().unwrap().num_rows, count);
        }
        assert!(stream.next_batch().unwrap().is_none());
        let after = io.shuffle_metrics.snapshot();
        assert_eq!(after.coalesced_ranges - before.coalesced_ranges, 2);
        assert_eq!(after.get_requests - before.get_requests, 1);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(7).unwrap();
        let _ = std::fs::remove_dir(dir);
    }

    #[test]
    fn committed_object_store_offset_ordering_and_prefetch_coalesces_contiguous_buckets() {
        use goose_vector::ShuffleStore;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = Arc::new(goose_io::IoGlobalContext::default());
        host.set_extension(io.clone());
        let _host = host.enter();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::new(128 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let frame = |val, rows| {
            let batch = RowVector::new(
                schema.clone(),
                vec![Arc::new(Vector::new_constant(
                    ScalarValue::Int64(val),
                    rows,
                ))],
            )
            .unwrap();
            goose_vector::encode_row_vector_chunk(&[batch])
        };

        // Two producers each flush 4 buckets in order (0, 1, 2, 3) across 4 flushes.
        // Worker 0 owns contiguous buckets 0 and 1, separated from the next flush by
        // large (>64 KiB) payloads in buckets 2 and 3.
        let mut committed = Vec::new();
        let mut segments = HashMap::new();
        for frag in 0u32..2 {
            let attempt = 20 + u64::from(frag);
            let mut writer = Publisher::open(&store, 8, attempt, frag as usize, 4, &pool).unwrap();
            for seq in 0u64..4 {
                writer
                    .append(0, seq, frame((frag * 100 + seq as u32) as i64, 2))
                    .unwrap();
                writer
                    .append(1, seq, frame((frag * 100 + 50 + seq as u32) as i64, 3))
                    .unwrap();
                writer.append(2, seq, vec![0u8; 40 << 10]).unwrap();
                writer.append(3, seq, vec![0u8; 40 << 10]).unwrap();
            }
            writer.finish().unwrap().publish(vec![1]).unwrap();
            for b in 0u16..2 {
                committed.push(ChunkRun {
                    attempt,
                    fragment: frag,
                    bucket: b,
                    count: 4,
                });
            }
            let seg = Segment::open(&store, 8, committed[committed.len() - 1], &pool).unwrap();
            segments.insert((attempt, frag), seg);
        }

        let spec = IncomingExchangeSpec {
            exchange_id: 1,
            is_broadcast: false,
            total_buckets: 4,
            assigned_buckets: vec![0, 1],
            skew_slices: vec![],
            committed,
            producer_addrs: vec!["w0".into(), "w1".into()],
        };
        let chunks = committed_chunks_for_store(&spec, 0, &segments);
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (1, 0),
                pool: pool.clone(),
                job: 8,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: true,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Store { segments },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: chunks.peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };

        let before = io.shuffle_metrics.snapshot();
        let mut total_rows = 0usize;
        let mut batch_count = 0usize;
        while let Some(batch) = stream.next_batch().unwrap() {
            total_rows += batch.num_rows;
            batch_count += 1;
        }
        let after = io.shuffle_metrics.snapshot();
        assert_eq!(batch_count, 16);
        assert_eq!(total_rows, 2 * 4 * (2 + 3));
        // Each flush's bucket 0 and bucket 1 are contiguous (0-byte gap) -> 8 coalesced ranges!
        assert_eq!(after.coalesced_ranges - before.coalesced_ranges, 8);
        assert_eq!(after.get_requests - before.get_requests, 8);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(8).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn store_prefetch_memory_pressure_does_not_fail_stream() {
        use std::sync::Arc;

        use goose_ir::DataType;
        use goose_ir::Field;
        use goose_ir::ScalarValue;
        use goose_ir::Schema;
        use goose_vector::RowVector;
        use goose_vector::ShuffleStore;
        use goose_vector::Vector;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let write_pool = MemoryPool::unbounded();
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let frame = |val| {
            let batch = RowVector::new(
                schema.clone(),
                vec![Arc::new(Vector::new_constant(ScalarValue::Int64(val), 4))],
            )
            .unwrap();
            goose_vector::encode_row_vector_chunk(&[batch])
        };

        let mut writer = Publisher::open(&store, 9, 30, 0, 1, &write_pool).unwrap();
        for seq in 0u64..4 {
            writer.append(0, seq, frame(seq as i64)).unwrap();
        }
        writer.finish().unwrap().publish(vec![1]).unwrap();

        let run = ChunkRun {
            attempt: 30,
            fragment: 0,
            bucket: 0,
            count: 4,
        };
        let pool = MemoryPool::new(4 << 20);
        let seg = Segment::open(&store, 9, run, &pool).unwrap();
        let mut segments = HashMap::new();
        segments.insert((30, 0), seg);

        // Hold almost the entire pool to simulate a downstream operator retaining memory while
        // the speculative store prefetch worker runs.
        let mut downstream = crate::MemoryReservation::new(Some(pool.clone()), "downstream");
        let hold = pool.available_bytes().saturating_sub(16);
        downstream.try_grow(hold).unwrap();

        let chunks: Box<dyn Iterator<Item = (ChunkRun, u64)> + Send> =
            Box::new((0u64..4).map(move |seq| (run, seq)));
        let inner = Arc::new(CommittedInner {
            peers: HashMap::new(),
            route: (1, 0),
            pool: pool.clone(),
            job: 9,
            cancelled: Default::default(),
            cv: Default::default(),
            enable_prefetch: true,
            prefetch_stopped: AtomicBool::new(false),
            source: ChunkSource::Store { segments },
            cursor: Arc::new(Mutex::new(CommittedCursor {
                chunks: chunks.peekable(),
                encoded: Default::default(),
                encoded_bytes: 0,
                ready: Default::default(),
                in_flight: 0,
                prefetch_in_flight: 0,
                prefetch_in_flight_bytes: 0,
                delivered: 0,
                prefetch_started: true,
                prefetch_error: None,
            })),
        });

        // Running the prefetch worker under full memory pressure must back off quietly without
        // recording a fatal `prefetch_error`.
        run_prefetch_worker(Arc::clone(&inner));
        assert!(inner.cursor.lock().prefetch_error.is_none());

        // Once downstream frees memory, the consumer must drain every chunk cleanly.
        drop(downstream);
        let stream = CommittedStream {
            inner,
            prefetch_handles: Mutex::default(),
        };
        let mut rows = 0usize;
        while let Some(batch) = stream.next_batch().unwrap() {
            rows += batch.num_rows;
        }
        assert_eq!(rows, 16);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(9).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn store_prefetch_allows_parallel_coalesced_reads_above_64_chunks() {
        use std::sync::atomic::AtomicUsize;

        use goose_vector::ShuffleSegmentId;
        use goose_vector::ShuffleSegmentWriter;
        use goose_vector::ShuffleStore;
        use parking_lot::Condvar;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        struct BarrierReadStore {
            inner: Arc<dyn ShuffleStore>,
            in_flight: AtomicUsize,
            max_in_flight: AtomicUsize,
            barrier: (Mutex<usize>, Condvar),
        }

        impl ShuffleStore for BarrierReadStore {
            fn segment_block_bytes(&self) -> usize {
                self.inner.segment_block_bytes()
            }
            fn segment_writer(
                &self,
                id: ShuffleSegmentId,
            ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, goose_io::IoError> {
                self.inner.segment_writer(id)
            }
            fn publish(
                &self,
                id: ShuffleSegmentId,
                index: Vec<u8>,
                completion: Vec<u8>,
            ) -> exn::Result<(), goose_io::IoError> {
                self.inner.publish(id, index, completion)
            }
            fn completion(
                &self,
                id: ShuffleSegmentId,
                max_bytes: usize,
            ) -> exn::Result<Vec<u8>, goose_io::IoError> {
                self.inner.completion(id, max_bytes)
            }
            fn segment_index_len(
                &self,
                id: ShuffleSegmentId,
            ) -> exn::Result<u64, goose_io::IoError> {
                self.inner.segment_index_len(id)
            }
            fn segment_range(
                &self,
                id: ShuffleSegmentId,
                index: bool,
                start: u64,
                len: usize,
            ) -> exn::Result<Vec<u8>, goose_io::IoError> {
                if !index {
                    let cur = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
                    self.max_in_flight.fetch_max(cur, Ordering::AcqRel);
                    let (lock, cv) = &self.barrier;
                    let mut seen = lock.lock();
                    *seen = (*seen).max(cur);
                    if *seen >= 2 {
                        cv.notify_all();
                    } else {
                        let deadline = fastant::Instant::now() + std::time::Duration::from_secs(15);
                        while *seen < 2 {
                            let rem = deadline.saturating_duration_since(fastant::Instant::now());
                            if rem.is_zero() {
                                break;
                            }
                            cv.wait_for(&mut seen, rem);
                        }
                    }
                    drop(seen);
                    let res = self.inner.segment_range(id, index, start, len);
                    self.in_flight.fetch_sub(1, Ordering::AcqRel);
                    return res;
                }
                self.inner.segment_range(id, index, start, len)
            }
            fn cleanup_job(&self, job: u64) -> exn::Result<(), goose_io::IoError> {
                self.inner.cleanup_job(job)
            }
        }

        let dir = std::env::temp_dir().join(format!(
            "goose-store-prefetch-par-{}",
            goose_io::new_run_id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let inner_store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let barrier_store = Arc::new(BarrierReadStore {
            inner: inner_store,
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            barrier: (Mutex::new(0), Condvar::new()),
        });
        let store: Arc<dyn ShuffleStore> = barrier_store.clone();

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(1), 2))],
        )
        .unwrap();
        let encoded = goose_vector::encode_row_vector_chunk(&[batch]);

        let write_pool = MemoryPool::unbounded();
        let mut segments = HashMap::new();
        let mut all_chunks = Vec::new();
        // Two producer segments each holding 100 (> 64) small contiguous chunks so each coalesces
        // into a single Range GET; byte-bounded prefetch must let both run concurrently.
        for fragment in 0..2u32 {
            let mut pub_w =
                Publisher::open(&store, 11, 40, fragment as usize, 1, &write_pool).unwrap();
            for seq in 0..100u64 {
                pub_w.append(0, seq, encoded.clone()).unwrap();
            }
            pub_w.finish().unwrap().publish(vec![1]).unwrap();
            let run = ChunkRun {
                attempt: 40,
                fragment,
                bucket: 0,
                count: 100,
            };
            segments.insert(
                (40, fragment),
                Segment::open(&store, 11, run, &write_pool).unwrap(),
            );
            for seq in 0..100u64 {
                all_chunks.push((run, seq));
            }
        }

        let pool = MemoryPool::new(64 << 20);
        let chunks: Box<dyn Iterator<Item = (ChunkRun, u64)> + Send> =
            Box::new(all_chunks.into_iter());
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (1, 0),
                pool: pool.clone(),
                job: 11,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: true,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Store { segments },
                cursor: Arc::new(Mutex::new(CommittedCursor::new(chunks))),
            }),
            prefetch_handles: Mutex::default(),
        };

        let mut rows = 0usize;
        while let Some(b) = stream.next_batch().unwrap() {
            rows += b.num_rows;
        }
        assert_eq!(rows, 400);
        assert!(
            barrier_store.max_in_flight.load(Ordering::Acquire) >= 2,
            "expected >= 2 concurrent store Range GETs above 64 chunks, observed {}",
            barrier_store.max_in_flight.load(Ordering::Acquire)
        );
        {
            let cur = stream.inner.cursor.lock();
            assert_eq!(cur.encoded_bytes, 0);
            assert_eq!(cur.prefetch_in_flight_bytes, 0);
        }
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(11).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn paused_committed_cursors_leave_transfer_workers_free() {
        use crate::distributed::protocol::WireMessage;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stopped = Arc::new(AtomicBool::default());
        let resume = Arc::new(AtomicBool::default());
        let count = Arc::new(std::sync::atomic::AtomicUsize::default());
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(17), 1))],
        )
        .unwrap();
        let payload = ChunkPayload::from(goose_vector::encode_row_vector_chunk(&[batch]));
        let worker =
            crate::distributed::transport::start_listener(listener, stopped.clone(), false, {
                let count = count.clone();
                let resume = resume.clone();
                move |request| match request {
                    WireMessage::ReadCommittedChunk { seq, .. }
                        if seq == 0 || resume.load(Ordering::Acquire) =>
                    {
                        count.fetch_add(1, Ordering::Relaxed);
                        WireMessage::CommittedChunk {
                            bytes: payload.clone(),
                        }
                    }
                    _ => WireMessage::Error {
                        code: goose_ir::ErrorCode::Internal,
                        message: "frame requested before cursor resumed".into(),
                        report: None,
                    },
                }
            })
            .unwrap();
        let stream = |attempt| CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (0, 0),
                pool: MemoryPool::new(1 << 20),
                job: 1,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Worker {
                    reads: Default::default(),
                    addrs: vec![addr.clone()],
                    retained: Arc::new(RetainedFrames::new(MemoryPool::unbounded())),
                    auth: None,
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new((0u64..2).map(move |seq| {
                        (
                            ChunkRun {
                                attempt,
                                fragment: 0,
                                bucket: 0,
                                count: 2,
                            },
                            seq,
                        )
                    })) as Box<dyn Iterator<Item = _> + Send>)
                        .peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };
        // Park more cursors than the largest transfer pool. Another source must
        // still finish its read; each pending sequence belongs to its next pull.
        let readers = (0..24).map(stream).collect::<Vec<_>>();
        for reader in &readers {
            assert_eq!(reader.next_batch().unwrap().unwrap().num_rows, 1);
        }
        assert_eq!(stream(25).next_batch().unwrap().unwrap().num_rows, 1);
        assert_eq!(count.load(Ordering::Relaxed), 25);
        resume.store(true, Ordering::Release);
        for reader in &readers {
            assert_eq!(reader.next_batch().unwrap().unwrap().num_rows, 1);
            assert!(reader.next_batch().unwrap().is_none());
        }
        assert_eq!(count.load(Ordering::Relaxed), 49);
        stopped.store(true, Ordering::Release);
        worker.thread().unpark();
        worker.join().unwrap();
    }

    #[test]
    fn committed_chunk_admission_covers_decode_and_queued_batches_until_release() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(7), 3))],
        )
        .unwrap();
        let payload = goose_vector::encode_row_vector_chunk(&[batch.clone(), batch.clone(), batch]);
        let retained = Arc::new(RetainedFrames::new(MemoryPool::unbounded()));
        let key = (1, 0, 0);
        let cancelled = Arc::new(AtomicBool::new(false));
        retained
            .write(1, key, Arc::new(payload), None, &cancelled)
            .unwrap();
        let stream = |pool| CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (0, 0),
                pool,
                job: 1,
                cancelled: cancelled.clone(),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Worker {
                    reads: Default::default(),
                    addrs: vec![],
                    retained: retained.clone(),
                    auth: None,
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(std::iter::once((
                        ChunkRun {
                            attempt: 1,
                            fragment: 0,
                            bucket: 0,
                            count: 1,
                        },
                        0u64,
                    ))) as Box<dyn Iterator<Item = _> + Send>)
                        .peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };
        let small = MemoryPool::new(32);
        assert_eq!(
            stream(small.clone()).next_batch().unwrap_err().code,
            goose_ir::ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(small.reserved_bytes(), 0);
        let regular = MemoryPool::new(1 << 20);
        let reader = stream(regular.clone());
        assert_eq!(reader.next_batch().unwrap().unwrap().num_rows, 3);
        let waiting = regular.reserved_bytes();
        assert!(waiting > 0);
        assert_eq!(reader.next_batch().unwrap().unwrap().num_rows, 3);
        assert!(regular.reserved_bytes() > 0 && regular.reserved_bytes() < waiting);
        cancelled.store(true, Ordering::Release);
        assert_eq!(
            reader.next_batch().unwrap_err().code,
            goose_ir::ErrorCode::Cancelled
        );
        drop(reader);
        assert_eq!(regular.reserved_bytes(), 0);
    }

    #[test]
    fn single_producer_committed_stream_disables_prefetch_and_preserves_order() {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(&root));
        let spill: Arc<dyn goose_vector::SpillRuntime> = disk.clone();
        let schema = Arc::new(Schema::new(vec![Field::new("seq", DataType::Int64, false)]));
        let shuffle_pool = MemoryPool::new(128 << 20);
        let retained = Arc::new(RetainedFrames::new_with_force_spill(
            shuffle_pool.clone(),
            true,
        ));
        let cancelled = Arc::new(AtomicBool::new(false));
        let writer = retained.begin_attempt(1, 7, 1, Some(spill), &cancelled);
        for seq in 0..16u64 {
            let batch = RowVector::new(
                schema.clone(),
                vec![Arc::new(Vector::new_constant(
                    ScalarValue::Int64(seq as i64),
                    1,
                ))],
            )
            .unwrap();
            let payload = goose_vector::encode_row_vector_chunk(&[batch]);
            writer.write(0, 0, seq, Arc::new(payload)).unwrap();
        }
        writer.seal().unwrap();

        let spec = IncomingExchangeSpec {
            exchange_id: 1,
            assigned_buckets: vec![0],
            total_buckets: 1,
            is_broadcast: false,
            producer_addrs: vec!["127.0.0.1:1".into()],
            committed: vec![ChunkRun {
                attempt: 7,
                fragment: 0,
                bucket: 0,
                count: 16,
            }],
            skew_slices: vec![],
        };
        let stage_pool = MemoryPool::new(128 << 20);
        let inbox = Arc::new(WorkerInbox::with_pool(shuffle_pool.clone()));
        let override_fn = build_stage_exchange_stream_override(StageStreamParams {
            worker_id: 0,
            pool: stage_pool.clone(),
            reads: Arc::new(RemoteReads::default()),
            storage: None,
            inbox: &inbox,
            job_id: 1,
            retained: retained.clone(),
            auth: None,
            needs_exchange: true,
            cancelled: &cancelled,
            incoming_shuffle: None,
            incoming_exchanges: &[spec],
            stage_ttff_ns: None,
        })
        .unwrap();
        let node = PhysicalPlan::ExchangeSource {
            exchange_id: 1,
            schema: (*schema).clone(),
            has_filter_or_reduction: false,
            estimated_base_rows: None,
        };
        let stream = override_fn(&node).unwrap().expect("committed stream");
        let mut seen = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            seen.push(match batch.get_row(0)[0] {
                ScalarValue::Int64(v) => v,
                ref other => panic!("unexpected value {other:?}"),
            });
        }
        assert_eq!(seen, (0..16i64).collect::<Vec<_>>());
        drop(stream);
        retained.clear(1);
        assert_eq!(stage_pool.reserved_bytes(), 0);
        assert_eq!(shuffle_pool.reserved_bytes(), 0);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn early_drop_with_active_prefetch_releases_reservations_without_deadlock() {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(&root));
        let spill: Arc<dyn goose_vector::SpillRuntime> = disk.clone();
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        // Tight shuffle pool: fits a few prefetched chunks so prefetch threads contend on
        // `reserve_replay` when the consumer drops early (simulating LIMIT).
        let shuffle_pool = MemoryPool::new(256 << 10);
        let retained = Arc::new(RetainedFrames::new_with_force_spill(
            shuffle_pool.clone(),
            true,
        ));
        let cancelled = Arc::new(AtomicBool::new(false));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(42), 2048))],
        )
        .unwrap();
        let payload = Arc::new(goose_vector::encode_row_vector_chunk(&[batch]));
        for seq in 0..32u64 {
            retained
                .write(1, (9, 0, seq), payload.clone(), Some(&spill), &cancelled)
                .unwrap();
        }
        let stage_pool = MemoryPool::new(128 << 20);
        let chunks = (0..32u64).map(|seq| {
            (
                ChunkRun {
                    attempt: 9,
                    fragment: 0,
                    bucket: 0,
                    count: 32,
                },
                seq,
            )
        });
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (1, 0),
                pool: stage_pool.clone(),
                job: 1,
                cancelled: cancelled.clone(),
                cv: Default::default(),
                enable_prefetch: true,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Worker {
                    reads: Default::default(),
                    addrs: vec!["127.0.0.1:1".into(), "127.0.0.1:2".into()],
                    retained: retained.clone(),
                    auth: None,
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };
        // Deliver 3 batches so lazy prefetch starts and fills `encoded` + contends on replay pool.
        for _ in 0..3 {
            assert_eq!(stream.next_batch().unwrap().unwrap().num_rows, 2048);
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        // Early drop (non-cancelled, like LIMIT) must clear reservations and join cleanly.
        drop(stream);
        assert_eq!(stage_pool.reserved_bytes(), 0);
        assert_eq!(shuffle_pool.reserved_bytes(), 0);
        retained.clear(1);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn remote_batch_pull_coalesces_rpcs_handles_prefix_cap_and_preserves_order() {
        use crate::distributed::protocol::WireMessage;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stopped = Arc::new(AtomicBool::default());
        let rpc_count = Arc::new(std::sync::atomic::AtomicUsize::default());
        let schema = Arc::new(Schema::new(vec![Field::new("seq", DataType::Int64, false)]));
        let payloads: Arc<Vec<ChunkPayload>> = Arc::new(
            (0..16i64)
                .map(|seq| {
                    let batch = RowVector::new(
                        schema.clone(),
                        vec![Arc::new(Vector::new_constant(ScalarValue::Int64(seq), 1))],
                    )
                    .unwrap();
                    ChunkPayload::from(goose_vector::encode_row_vector_chunk(&[batch]))
                })
                .collect(),
        );
        let worker =
            crate::distributed::transport::start_listener(listener, stopped.clone(), false, {
                let rpc_count = rpc_count.clone();
                let payloads = payloads.clone();
                move |request| {
                    rpc_count.fetch_add(1, Ordering::Relaxed);
                    match request {
                        WireMessage::ReadCommittedChunk { seq, .. } => {
                            WireMessage::CommittedChunk {
                                bytes: payloads[seq as usize].clone(),
                            }
                        }
                        WireMessage::ReadCommittedChunks { keys, .. } => {
                            // Cap each response at 3 chunks to test partial-prefix continuation.
                            let chunks = keys
                                .iter()
                                .take(3)
                                .map(|&(_, _, seq)| payloads[seq as usize].clone())
                                .collect();
                            WireMessage::CommittedChunks {
                                chunks,
                                send_profile: None,
                            }
                        }
                        _ => WireMessage::error(goose_ir::ErrorCode::Internal, "unexpected"),
                    }
                }
            })
            .unwrap();
        let stage_pool = MemoryPool::new(128 << 20);
        let retained = Arc::new(RetainedFrames::new(MemoryPool::new(128 << 20)));
        let chunks = (0..16u64).map(|seq| {
            (
                ChunkRun {
                    attempt: 3,
                    fragment: 1,
                    bucket: 0,
                    count: 16,
                },
                seq,
            )
        });
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (1, 0),
                pool: stage_pool.clone(),
                job: 1,
                cancelled: Arc::new(AtomicBool::new(false)),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Worker {
                    reads: Default::default(),
                    addrs: vec!["127.0.0.1:1".into(), addr],
                    retained,
                    auth: None,
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };
        let mut seen = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            seen.push(match batch.get_row(0)[0] {
                ScalarValue::Int64(v) => v,
                ref other => panic!("unexpected value {other:?}"),
            });
        }
        assert_eq!(seen, (0..16i64).collect::<Vec<_>>());
        // One 16-chunk batch capped to 3 chunks per reply => 3+3+3+3+3+1 = 6 RPCs vs 16 unbatched.
        assert_eq!(rpc_count.load(Ordering::Relaxed), 6);
        drop(stream);
        assert_eq!(stage_pool.reserved_bytes(), 0);
        stopped.store(true, Ordering::Release);
        worker.thread().unpark();
        worker.join().unwrap();
    }

    #[test]
    fn remote_reads_adaptive_lz4_tracks_directional_outbound_rtt_seed_and_hysteresis() {
        let reads = RemoteReads::default();
        let fast_peer = "10.0.1.10:9001";
        let slow_peer = "10.0.2.20:9001";
        let unseen_peer = "10.0.3.30:9001";
        let reused_rpc = |rpc_ns| RpcTiming {
            rpc_ns,
            reused: true,
            kernel_rtt_ns: None,
        };
        let fresh_rpc = |rpc_ns| RpcTiming {
            rpc_ns,
            reused: false,
            kernel_rtt_ns: None,
        };

        // Cold start defaults to uncompressed so fast links pay no initial penalty.
        assert!(!reads.should_compress_peer(fast_peer));
        assert!(!reads.should_compress_peer(slow_peer));
        assert!(!reads.should_compress_peer(unseen_peer));

        // Portable fallback (no kernel RTT): first RPC on a newly connected socket (`!reused`)
        // is dropped for RTT seeding even if scheduling/handshake makes it > 1.5 ms.
        reads.record_peer_transfer(fast_peer, 1_024, 1_033, fresh_rpc(2_800_000));
        assert!(!reads.should_compress_peer(fast_peer));
        assert!(reads.take_feedback(fast_peer).is_none());

        // Fast peer with transient scheduling jitter on 2 of 3 established keep-alive RPCs stays
        // OFF because the minimum over the 3-RPC window is 0.54 ms <= 1.5 ms.
        reads.record_peer_transfer(fast_peer, 1_024, 1_033, reused_rpc(2_200_000));
        assert!(!reads.should_compress_peer(fast_peer));
        reads.record_peer_transfer(fast_peer, 1_024, 1_033, reused_rpc(2_100_000));
        assert!(!reads.should_compress_peer(fast_peer));
        reads.record_peer_transfer(fast_peer, 1_024, 1_033, reused_rpc(540_000));
        assert!(!reads.should_compress_peer(fast_peer));

        // Slow peer requires at least 3 established keep-alive RPCs before confirming the > 1.5 ms
        // RTT seed; samples 1 and 2 must NOT trigger compression or queue RTT feedback.
        reads.record_peer_transfer(slow_peer, 1_024, 1_033, fresh_rpc(3_500_000));
        reads.record_peer_transfer(slow_peer, 1_024, 1_033, reused_rpc(2_200_000));
        assert!(!reads.should_compress_peer(slow_peer));
        assert!(reads.take_feedback(slow_peer).is_none());
        reads.record_peer_transfer(slow_peer, 1_024, 1_033, reused_rpc(2_150_000));
        assert!(!reads.should_compress_peer(slow_peer));
        assert!(reads.take_feedback(slow_peer).is_none());
        reads.record_peer_transfer(slow_peer, 1_024, 1_033, reused_rpc(2_110_000));
        assert!(reads.should_compress_peer(slow_peer));
        // An RTT seed must NEVER flip `fallback_compress` for unseen peers before bulk samples.
        assert!(!reads.should_compress_peer(unseen_peer));
        let rtt_fb = reads
            .take_feedback(slow_peer)
            .expect("confirmed RTT seed queues feedback");
        assert_eq!(rtt_fb.min_rtt_ns, 2_110_000);
        assert_eq!(rtt_fb.wire_bytes, 0);

        // Reverse-direction inbound bulk pulls NEVER override outbound compression decisions:
        // pulling fast from `slow_peer` (asymmetric egress-capped peer) must not flip our
        // outbound decision for `slow_peer` OFF.
        reads.record_peer_transfer(
            slow_peer,
            1024 * 1024,
            1024 * 1024 + 9,
            reused_rpc(1_500_000),
        );
        assert!(reads.should_compress_peer(slow_peer));
        assert!(reads.peer_wire_bps(slow_peer).is_none());
        // The consumer queues bulk feedback to piggyback on the next pull to `slow_peer`.
        let fb = reads
            .take_feedback(slow_peer)
            .expect("bulk feedback queued for producer");
        assert_eq!(fb.wire_bytes, 1024 * 1024 + 9);
        assert!(reads.take_feedback(slow_peer).is_none());

        // Producer receives directional outbound feedback for `self -> fast_peer` (~1.16 GB/s)
        // and `self -> slow_peer` (~125 MB/s).
        reads.record_outbound_feedback_at(
            fast_peer,
            PeerLinkFeedback {
                min_rtt_ns: 540_000,
                wire_bytes: 512 * 1024,
                xfer_ns: 450_000,
                age_ns: 0,
                consumer_incast_bps: 0,
            },
            10_000_000,
        );
        assert!(!reads.should_compress_peer(fast_peer));

        reads.record_outbound_feedback_at(
            slow_peer,
            PeerLinkFeedback {
                min_rtt_ns: 2_110_000,
                wire_bytes: 1024 * 1024,
                xfer_ns: 8_400_000,
                age_ns: 0,
                consumer_incast_bps: 0,
            },
            30_000_000,
        );
        assert!(reads.should_compress_peer(slow_peer));
        // Mixed topology: fast peer remains uncompressed independently of slow peer.
        assert!(!reads.should_compress_peer(fast_peer));

        // No feedback loop once LZ4 shrinks chunks on the slow peer: 300 KiB in 2.4 ms =>
        // ~128 MB/s => stays ON.
        for i in 0..8i128 {
            reads.record_outbound_feedback_at(
                slow_peer,
                PeerLinkFeedback {
                    min_rtt_ns: 2_110_000,
                    wire_bytes: 300 * 1024,
                    xfer_ns: 2_400_000,
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                50_000_000 + i * 20_000_000,
            );
        }
        assert!(reads.should_compress_peer(slow_peer));

        // Hysteresis band [240 MB/s, 320 MB/s] preserves prior state on slow peer (~280 MB/s).
        for i in 0..16i128 {
            reads.record_outbound_feedback_at(
                slow_peer,
                PeerLinkFeedback {
                    min_rtt_ns: 2_110_000,
                    wire_bytes: 1024 * 1024,
                    xfer_ns: 3_750_000,
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                300_000_000 + i * 20_000_000,
            );
        }
        assert!(reads.should_compress_peer(slow_peer));

        // Recovery: if outbound speed rises to ~600 MB/s, EWMA crosses >= 320 MB/s -> OFF,
        // overriding the earlier > 1.5 ms RTT seed.
        for i in 0..8i128 {
            reads.record_outbound_feedback_at(
                slow_peer,
                PeerLinkFeedback {
                    min_rtt_ns: 2_110_000,
                    wire_bytes: 2 * 1024 * 1024,
                    xfer_ns: 3_500_000,
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                700_000_000 + i * 20_000_000,
            );
        }
        assert!(!reads.should_compress_peer(slow_peer));
        assert!(!reads.should_compress_peer(unseen_peer));

        // Bounded peer maps and exchange target cleanup.
        reads.register_exchange_targets(99, 1, &[fast_peer.into(), slow_peer.into()]);
        assert_eq!(reads.0.lock().exchange_targets.len(), 1);
        reads.clear_job_targets(99);
        assert!(reads.0.lock().exchange_targets.is_empty());

        for i in 0..(MAX_TRACKED_PEERS + 32) {
            reads.record_peer_transfer(
                &format!("10.9.{}.{}:9001", i / 256, i % 256),
                512,
                521,
                reused_rpc(500_000),
            );
        }
        assert!(reads.0.lock().inbound_peers.len() <= MAX_TRACKED_PEERS);
        assert!(reads.0.lock().outbound_peers.len() <= MAX_TRACKED_PEERS);
    }

    #[test]
    fn remote_reads_kernel_rtt_drives_fallback_on_slow_links_and_never_on_lan() {
        let lan_peer_1 = "10.0.1.1:9001";
        let lan_peer_2 = "10.0.1.2:9001";
        let wan_peer_1 = "10.0.2.1:9001";
        let wan_peer_2 = "10.0.2.2:9001";
        let unseen_peer = "10.0.3.1:9001";

        // 1. Pure LAN (kernel RTT < 1.5 ms): even when user-space RPC elapsed time spikes to 4 ms
        //    on cold connections, kernel TCP_INFO RTT (0.54 ms) keeps every seen peer AND unseen
        //    peer fallback permanently OFF.
        let lan = RemoteReads::default();
        for peer in [lan_peer_1, lan_peer_2] {
            lan.record_peer_transfer(
                peer,
                1_024,
                1_033,
                RpcTiming {
                    rpc_ns: 4_000_000,
                    reused: false,
                    kernel_rtt_ns: Some(540_000),
                },
            );
            assert!(!lan.should_compress_peer(peer));
            assert!(!lan.should_compress_peer(unseen_peer));
        }

        // 2. Fresh cross-AZ 1G cluster (kernel RTT > 1.5 ms): the very first kernel TCP_INFO sample
        //    seeds both the contacted peer AND `fallback_compress` for unseen peers so Stage 4
        //    compresses immediately even when Stage 1-3 only pulled from 1-2 producers.
        let wan = RemoteReads::default();
        wan.record_peer_transfer(
            wan_peer_1,
            52 * 1024,
            52 * 1024 + 9,
            RpcTiming {
                rpc_ns: 6_000_000,
                reused: false,
                kernel_rtt_ns: Some(2_110_000),
            },
        );
        assert!(wan.should_compress_peer(wan_peer_1));
        assert!(wan.should_compress_peer(unseen_peer));

        // Confirmed RTT feedback piggybacks to the producer and seeds that peer per-peer without
        // flipping unseen peers on the producer (wire feedback is platform-neutral).
        let producer = RemoteReads::default();
        let fb = wan
            .take_feedback(wan_peer_1)
            .expect("kernel-confirmed RTT feedback queued");
        assert_eq!(fb.min_rtt_ns, 2_110_000);
        producer.record_outbound_feedback_at(wan_peer_1, fb, 1_000_000);
        assert!(producer.should_compress_peer(wan_peer_1));
        assert!(!producer.should_compress_peer(unseen_peer));

        // 3. Mixed topology protection: a 50/50 split of 1 LAN peer (0.54 ms) + 1 WAN peer (2.11
        //    ms) does NOT satisfy strict majority (`1 * 2 > 2` is false), so unseen peers stay
        //    uncompressed while `wan_peer_1` compresses per-peer and `lan_peer_1` stays OFF.
        let mixed = RemoteReads::default();
        mixed.record_peer_transfer(
            lan_peer_1,
            1_024,
            1_033,
            RpcTiming {
                rpc_ns: 600_000,
                reused: false,
                kernel_rtt_ns: Some(540_000),
            },
        );
        mixed.record_peer_transfer(
            wan_peer_1,
            1_024,
            1_033,
            RpcTiming {
                rpc_ns: 2_200_000,
                reused: false,
                kernel_rtt_ns: Some(2_110_000),
            },
        );
        assert!(!mixed.should_compress_peer(lan_peer_1));
        assert!(mixed.should_compress_peer(wan_peer_1));
        assert!(!mixed.should_compress_peer(unseen_peer));

        // Adding a second WAN peer creates a strict majority (2/3) before bulk samples arrive,
        // and a fast bulk outbound sample immediately overrides kernel RTT fallback back to OFF.
        mixed.record_peer_transfer(
            wan_peer_2,
            1_024,
            1_033,
            RpcTiming {
                rpc_ns: 2_200_000,
                reused: false,
                kernel_rtt_ns: Some(2_110_000),
            },
        );
        assert!(mixed.should_compress_peer(unseen_peer));
        mixed.record_outbound_feedback_at(
            lan_peer_1,
            PeerLinkFeedback {
                min_rtt_ns: 540_000,
                wire_bytes: 512 * 1024,
                xfer_ns: 450_000,
                age_ns: 0,
                consumer_incast_bps: 0,
            },
            10_000_000,
        );
        assert!(!mixed.should_compress_peer(unseen_peer));
        assert!(mixed.should_compress_peer(wan_peer_1));
    }

    #[test]
    fn remote_reads_incast_distinguishes_10g_all_to_all_from_1g_and_mixed_slow_peers() {
        // 1. 7-way all-to-all incast on a 10 Gbps (1,164 MB/s) LAN: Each of 7 peers receives 2 MiB
        //    over ~12.6 ms (~166 MB/s < 240 MB/s per peer), reported with staggered arrivals and a
        //    400 ms consumer compute pause (`age_ns`). Aggregate producer egress is ~1,164 MB/s >=
        //    560 MB/s => all 7 peers MUST stay OFF.
        let lan10g = RemoteReads::default();
        let peers: Vec<String> = (1..=7).map(|i| format!("10.0.1.{i}:9001")).collect();
        for (i, p) in peers.iter().enumerate() {
            lan10g.record_outbound_feedback_at(
                p,
                PeerLinkFeedback {
                    min_rtt_ns: 540_000,
                    wire_bytes: 2 * 1024 * 1024,
                    xfer_ns: 12_600_000,
                    age_ns: 400_000_000,
                    consumer_incast_bps: 0,
                },
                500_000_000 + (i as i128) * 500_000,
            );
        }
        for p in &peers {
            assert!(
                !lan10g.should_compress_peer(p),
                "10G LAN 7-way incast must keep {p} uncompressed (ewma={:?})",
                lan10g.peer_wire_bps(p)
            );
        }

        // 2. 7-way all-to-all incast on a 1 Gbps (118 MB/s) host: Each peer receives 2 MiB over 120
        //    ms (~17.5 MB/s), aggregate = 122 MB/s < 560 MB/s. All 7 peers MUST compress.
        let wan1g = RemoteReads::default();
        for (i, p) in peers.iter().enumerate() {
            wan1g.record_outbound_feedback_at(
                p,
                PeerLinkFeedback {
                    min_rtt_ns: 2_110_000,
                    wire_bytes: 2 * 1024 * 1024,
                    xfer_ns: 120_000_000,
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                200_000_000 + (i as i128) * 1_000_000,
            );
        }
        for p in &peers {
            assert!(
                wan1g.should_compress_peer(p),
                "1G 7-way incast must compress {p}"
            );
        }

        // 3. Adversarial sequential 1G pulls: 7 peers pull 2 MiB sequentially (non-overlapping, 17
        //    ms each, 118 MB/s each) within 119 ms. Interval union grows with sequential spans, so
        //    aggregate stays 118 MB/s < 560 MB/s => all 7 peers MUST compress.
        let seq1g = RemoteReads::default();
        for (i, p) in peers.iter().enumerate() {
            seq1g.record_outbound_feedback_at(
                p,
                PeerLinkFeedback {
                    min_rtt_ns: 500_000,
                    wire_bytes: 2 * 1024 * 1024,
                    xfer_ns: 17_700_000,
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                100_000_000 + ((i + 1) as i128) * 17_700_000,
            );
        }
        for p in &peers {
            assert!(
                seq1g.should_compress_peer(p),
                "1G sequential pulls must not fake incast on {p}"
            );
        }

        // 4. Mixed 10G producer serving 3 fast 10G peers (~340 MB/s each) + 1 slow 1G receiver
        //    (~118 MB/s) concurrently: aggregate is ~1,138 MB/s, but the slow peer's share is <
        //    max_peer_bps / 2 (118 * 2 < 340) => fast peers stay OFF, slow peer MUST compress.
        let mixed = RemoteReads::default();
        for i in 1..=3 {
            mixed.record_outbound_feedback_at(
                &format!("10.0.1.{i}:9001"),
                PeerLinkFeedback {
                    min_rtt_ns: 540_000,
                    wire_bytes: 4 * 1024 * 1024,
                    xfer_ns: 12_300_000, // ~341 MB/s
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                100_000_000,
            );
        }
        mixed.record_outbound_feedback_at(
            "10.0.2.5:9001",
            PeerLinkFeedback {
                min_rtt_ns: 1_320_000,
                wire_bytes: 1_400_000,
                xfer_ns: 12_300_000, // ~114 MB/s
                age_ns: 0,
                consumer_incast_bps: 0,
            },
            100_000_000,
        );
        for i in 1..=3 {
            assert!(!mixed.should_compress_peer(&format!("10.0.1.{i}:9001")));
        }
        assert!(mixed.should_compress_peer("10.0.2.5:9001"));

        // 5. 10G producer serving ONLY 4 slow 1G receivers concurrently (118 MB/s each, aggregate =
        //    472 MB/s < 560 MB/s): NIC is not saturated => all 4 slow peers compress.
        let four_slow = RemoteReads::default();
        for i in 5..=8 {
            four_slow.record_outbound_feedback_at(
                &format!("10.0.2.{i}:9001"),
                PeerLinkFeedback {
                    min_rtt_ns: 1_320_000,
                    wire_bytes: 2 * 1024 * 1024,
                    xfer_ns: 17_700_000, // ~118 MB/s
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                100_000_000,
            );
        }
        for i in 5..=8 {
            assert!(four_slow.should_compress_peer(&format!("10.0.2.{i}:9001")));
        }
    }

    #[test]
    fn remote_reads_core_scaled_thresholds_compress_8c_nic_cap_but_skip_high_bw_nic() {
        // 1. 8-core worker in a 16-node all-to-all (15 remote peers) capped at ~780 MB/s (6.25 Gbps
        //    baseline host NIC): each peer observes ~52 MB/s (2 MiB over 40.3 ms). With 2-core
        //    thresholds (incast min 560 MB/s, disable 320 MB/s), 780 MB/s would falsely keep LZ4
        //    OFF; with 8-core scaling (enable 960 MB/s, incast min 2,240 MB/s), all 15 peers turn
        //    LZ4 ON.
        let capped_8c = RemoteReads::for_cores(8);
        let peers: Vec<String> = (1..=15).map(|i| format!("10.77.4.{i}:9001")).collect();
        for (i, p) in peers.iter().enumerate() {
            capped_8c.record_outbound_feedback_at(
                p,
                PeerLinkFeedback {
                    min_rtt_ns: 450_000,
                    wire_bytes: 2 * 1024 * 1024,
                    xfer_ns: 40_300_000,
                    age_ns: 0,
                    consumer_incast_bps: 0,
                },
                500_000_000 + (i as i128) * 200_000,
            );
        }
        for p in &peers {
            assert!(
                capped_8c.should_compress_peer(p),
                "8-core node throttled at ~780 MB/s aggregate NIC bandwidth must enable LZ4 for {p}"
            );
        }

        // 2. 8-core high-bandwidth node (~4.5 GB/s / 36 Gbps): 2 MiB over 460 us (~4.55 GB/s >=
        //    1,280 MB/s) stays uncompressed.
        let high_bw_8c = RemoteReads::for_cores(8);
        let fast_peer = "10.77.8.2:9001";
        high_bw_8c.record_outbound_feedback_at(
            fast_peer,
            PeerLinkFeedback {
                min_rtt_ns: 350_000,
                wire_bytes: 2 * 1024 * 1024,
                xfer_ns: 460_000,
                age_ns: 0,
                consumer_incast_bps: 0,
            },
            100_000_000,
        );
        assert!(!high_bw_8c.should_compress_peer(fast_peer));
    }

    #[test]
    fn ttff_exchange_stream_tracks_pull_and_push_paths() {
        struct DelayedStream {
            polls: AtomicU64,
        }
        impl crate::engine::ExchangeBatchStream for DelayedStream {
            fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
                std::thread::sleep(std::time::Duration::from_millis(5));
                Ok(None)
            }
            fn poll_batch(&self) -> exn::Result<std::task::Poll<Option<RowVector>>, ExecError> {
                if self.polls.fetch_add(1, Ordering::Relaxed) == 0 {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    Ok(std::task::Poll::Pending)
                } else {
                    Ok(std::task::Poll::Ready(None))
                }
            }
        }

        // Pull path (`next_batch`): records non-zero TTFF once.
        let pull_slot = Arc::new(AtomicU64::new(0));
        let pull = TtffExchangeStream::wrap(
            Arc::new(DelayedStream {
                polls: AtomicU64::new(0),
            }),
            Some(&pull_slot),
        );
        assert!(pull.next_batch().unwrap().is_none());
        let first = pull_slot.load(Ordering::Relaxed);
        assert!(first > 1, "expected pull TTFF > 0, got {first}");

        // Push path (`poll_batch`: Pending -> Ready): records TTFF from first poll to Ready.
        let push_slot = Arc::new(AtomicU64::new(0));
        let push = TtffExchangeStream::wrap(
            Arc::new(DelayedStream {
                polls: AtomicU64::new(0),
            }),
            Some(&push_slot),
        );
        assert!(matches!(
            push.poll_batch().unwrap(),
            std::task::Poll::Pending
        ));
        assert_eq!(push_slot.load(Ordering::Relaxed), 0);
        assert!(matches!(
            push.poll_batch().unwrap(),
            std::task::Poll::Ready(None)
        ));
        assert!(push_slot.load(Ordering::Relaxed) > 1);
    }

    #[test]
    fn committed_stream_latches_consumer_decode_error_for_sibling_drivers() {
        let pool = MemoryPool::new(16 << 20);
        let retained = Arc::new(crate::distributed::retained::RetainedFrames::new(
            pool.clone(),
        ));
        let run = ChunkRun {
            attempt: 1,
            fragment: 0,
            bucket: 0,
            count: 1,
        };
        let chunks = vec![(run, 0u64)].into_iter();
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (0, 0),
                pool: pool.clone(),
                job: 99,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Worker {
                    reads: Arc::new(RemoteReads::default()),
                    addrs: vec!["127.0.0.1:1".to_string()],
                    retained,
                    auth: None,
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: VecDeque::from([(
                        0u32,
                        ChunkPayload::from_owner(vec![0xFF, 0x00, 0xAB, 0xCD]),
                    )]),
                    encoded_bytes: 4,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };

        // First driver decodes the corrupted buffered frame and fails.
        let first_err = stream
            .next_batch()
            .expect_err("corrupted buffered frame must fail first driver");
        // Second driver calling next_batch must observe the latched sticky error, NOT Ok(None) EOF.
        let second_err = stream
            .next_batch()
            .expect_err("sibling driver must observe latched error instead of silent EOF");
        assert_eq!(second_err.code, first_err.code);
        assert_eq!(second_err.message, first_err.message);
    }

    #[test]
    fn async_store_prefetch_submit_failure_surfaces_error_instead_of_silent_eof() {
        use goose_vector::ShuffleRangePrefetcher;
        use goose_vector::ShuffleRangeRequest;
        use goose_vector::ShuffleRangeResult;
        use goose_vector::ShuffleStore;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        struct ClosedPrefetcher;
        impl ShuffleRangePrefetcher for ClosedPrefetcher {
            fn submit(&self, _req: ShuffleRangeRequest) -> bool {
                false
            }
            fn try_recv(&self) -> Option<ShuffleRangeResult> {
                None
            }
            fn is_disconnected(&self) -> bool {
                true
            }
        }

        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = Arc::new(goose_io::IoGlobalContext::default());
        host.set_extension(io);
        let _host = host.enter();

        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::new(32 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema.clone(),
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(7), 8))],
        )
        .unwrap();
        let encoded = goose_vector::encode_row_vector_chunk(&[batch]);

        let mut writer = Publisher::open(&store, 77, 1, 0, 1, &pool).unwrap();
        writer.append(0, 0, encoded).unwrap();
        writer.finish().unwrap().publish(vec![8]).unwrap();

        let run = ChunkRun {
            attempt: 1,
            fragment: 0,
            bucket: 0,
            count: 1,
        };
        let seg = Segment::open(&store, 77, run, &pool).unwrap();
        let chunks = std::iter::once((run, 0u64));
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (0, 0),
                pool,
                job: 77,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: true,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Store {
                    segments: HashMap::from([((1, 0), seg)]),
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: true,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::new(PrefetchRuntime::AsyncStore(Arc::new(
                AsyncStorePrefetch {
                    prefetcher: Box::new(ClosedPrefetcher),
                    pending: Mutex::new((0, HashMap::new())),
                },
            ))),
        };

        let err = stream
            .next_batch()
            .expect_err("closed async range prefetcher must error instead of silent EOF");
        assert!(
            err.message.contains("terminated unexpectedly"),
            "unexpected error: {err}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A stateful operator of the same job holds almost all of the worker budget. Decoding
    /// retained committed frames must spill it through the stage arbiter instead of
    /// failing or latching a `prefetch_error`.
    #[test]
    fn committed_worker_decode_spills_a_job_operator_instead_of_failing() {
        use goose_vector::SpillRuntime;

        use crate::metrics::OperatorMetrics;
        use crate::operators::hash_join::spill::GraceBuildCollector;
        use crate::spill_arbiter::SpillArbiter;
        use crate::spill_arbiter::SpillConsumer;

        const LIMIT: usize = 256 << 10;
        const ROWS: i64 = 1000;
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let ints = |start: i64, rows: i64| {
            let values: Vec<_> = (start..start + rows).map(ScalarValue::Int64).collect();
            RowVector::new(
                schema.clone(),
                vec![Arc::new(
                    Vector::from_scalars(&DataType::Int64, &values).unwrap(),
                )],
            )
            .unwrap()
        };
        let retained = Arc::new(RetainedFrames::new(MemoryPool::unbounded()));
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut decode = 0;
        for seq in 0..4u64 {
            let start = seq as i64 * 2 * ROWS;
            // Two batches per frame, so the second one is handed over as a queued batch.
            let payload = goose_vector::encode_row_vector_chunk(&[
                ints(start, ROWS),
                ints(start + ROWS, ROWS),
            ]);
            decode =
                decode.max(goose_vector::row_vector_chunk_decode_reservation(&payload).unwrap());
            retained
                .write(1, (1, 0, seq), Arc::new(payload), None, &cancelled)
                .unwrap();
        }

        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let scratch = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let root = MemoryPool::new(LIMIT);
        let stage = root.child_with_arbiter(LIMIT, Arc::new(SpillArbiter::new(LIMIT)));
        let execution = MemoryPool::for_execution(Some(&stage.child(LIMIT)), None);
        let collector = Arc::new(GraceBuildCollector::new(
            vec![goose_ir::col("x")],
            scratch.clone(),
            OperatorMetrics::new_arc(),
            Some(execution.clone()),
            1,
            1,
        ));
        let registration = execution.spill_arbiter.register(&collector);
        let mut next = 1 << 40;
        while root.available_bytes() >= decode {
            assert_eq!(scratch.bytes_spilled(), 0, "the victim must stay resident");
            collector.ingest_batch(ints(next, 128)).unwrap();
            next += 128;
        }
        assert!(collector.reclaimable_bytes() > LIMIT / 2);

        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                peers: HashMap::new(),
                route: (0, 0),
                pool: stage.clone(),
                job: 1,
                cancelled: cancelled.clone(),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource::Worker {
                    reads: Default::default(),
                    addrs: vec![],
                    retained: retained.clone(),
                    auth: None,
                },
                cursor: Arc::new(Mutex::new(CommittedCursor::new(Box::new((0u64..4).map(
                    |seq| {
                        (
                            ChunkRun {
                                attempt: 1,
                                fragment: 0,
                                bucket: 0,
                                count: 4,
                            },
                            seq,
                        )
                    },
                ))))),
            }),
            prefetch_handles: Mutex::default(),
        };
        let mut values = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in 0..batch.active_rows() {
                let ScalarValue::Int64(value) = batch.column(0).get_scalar(row) else {
                    panic!("expected an integer")
                };
                values.push(value);
            }
        }
        assert_eq!(values, (0..8 * ROWS).collect::<Vec<_>>());
        assert!(stream.inner.cursor.lock().prefetch_error.is_none());
        assert!(scratch.bytes_spilled() > 0);
        assert_eq!(collector.reclaimable_bytes(), 0);
        drop((stream, registration, collector));
        assert_eq!(root.reserved_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Worker prefetch stops queueing frames while the pool is nearly full, but the
    /// consumer still reads on demand.
    #[test]
    fn worker_prefetch_pauses_under_low_pool_headroom() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let retained = Arc::new(RetainedFrames::new(MemoryPool::unbounded()));
        let cancelled = Arc::new(AtomicBool::new(false));
        for seq in 0..8u64 {
            let batch = RowVector::new(
                schema.clone(),
                vec![Arc::new(Vector::new_constant(
                    ScalarValue::Int64(seq as i64),
                    2,
                ))],
            )
            .unwrap();
            retained
                .write(
                    1,
                    (1, 0, seq),
                    Arc::new(goose_vector::encode_row_vector_chunk(&[batch])),
                    None,
                    &cancelled,
                )
                .unwrap();
        }
        let pool = MemoryPool::new(1 << 20);
        let inner = Arc::new(CommittedInner {
            peers: HashMap::new(),
            route: (0, 0),
            pool: pool.clone(),
            job: 1,
            cancelled: cancelled.clone(),
            cv: Default::default(),
            enable_prefetch: true,
            prefetch_stopped: AtomicBool::new(false),
            source: ChunkSource::Worker {
                reads: Default::default(),
                addrs: vec![],
                retained,
                auth: None,
            },
            cursor: Arc::new(Mutex::new(CommittedCursor::new(Box::new((0u64..8).map(
                |seq| {
                    (
                        ChunkRun {
                            attempt: 1,
                            fragment: 0,
                            bucket: 0,
                            count: 8,
                        },
                        seq,
                    )
                },
            ))))),
        });
        let mut downstream = crate::MemoryReservation::new(Some(pool.clone()), "downstream");
        downstream.try_grow((1 << 20) - (1 << 17)).unwrap();
        // One frame is queued while nothing is buffered; then low headroom pauses the worker.
        let worker = std::thread::spawn({
            let inner = inner.clone();
            move || run_prefetch_worker(inner)
        });
        let deadline = fastant::Instant::now() + std::time::Duration::from_secs(5);
        while inner.cursor.lock().encoded.is_empty() {
            assert!(fastant::Instant::now() < deadline);
            std::thread::yield_now();
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert_eq!(inner.cursor.lock().encoded.len(), 1);
        assert_eq!(
            inner.cursor.lock().chunks.peek().map(|(_, seq)| *seq),
            Some(1)
        );
        drop(downstream);
        let stream = CommittedStream {
            inner: inner.clone(),
            prefetch_handles: Mutex::default(),
        };
        let mut seen = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            let ScalarValue::Int64(value) = batch.column(0).get_scalar(0) else {
                panic!("expected an integer")
            };
            seen.push(value);
        }
        seen.sort_unstable();
        assert_eq!(seen, (0..8).collect::<Vec<_>>());
        inner.prefetch_stopped.store(true, Ordering::Release);
        worker.join().unwrap();
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
