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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::IoError;
use goose_vector::Vector;
use goose_vector::encode_row_vector_chunk;

use super::*;

#[test]
fn aligned_ingress_keeps_the_validated_frame_and_original_wire_bytes() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let column = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(42)]).unwrap();
    let batch = RowVector::new(schema, vec![Arc::new(column)]).unwrap();
    let bytes = encode_row_vector_chunk(&[batch]);
    let slab = goose_vector::AlignedSlab::from_slice(&bytes[8..]);
    let id = slab.as_ptr() as usize;
    let received = ReceivedChunk::Frame(slab);
    let rows = received.mount().unwrap();
    assert_eq!(rows[0].get_row(0), [ScalarValue::Int64(42)]);
    let mut shared = false;
    rows[0].visit_allocations(|ptr, _| shared |= ptr == id);
    assert!(shared);
    assert_eq!(received.into_wire(), bytes);
    let invalid = ReceivedChunk::Frame(goose_vector::AlignedSlab::from_slice(&[0; 64]));
    assert!(invalid.mount().is_err());
}

#[derive(Default)]
struct MemSpillRuntime {
    files: AtomicU64,
    bytes: Arc<AtomicU64>,
}

struct MemSpillWriter {
    bytes: Arc<AtomicU64>,
    batches: Vec<RowVector>,
}

struct MemSpillReader {
    batches: Vec<RowVector>,
}

impl SpillFileWriter for MemSpillWriter {
    fn retained_bytes(&self) -> usize {
        crate::memory_pool::estimate_batches_bytes(&self.batches)
    }
    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        let sz = batch.approx_memory_bytes() as u64;
        self.bytes.fetch_add(sz, Ordering::Relaxed);
        self.batches.push(batch.compact());
        Ok(sz)
    }

    fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
        Ok(Box::new(MemSpillReader {
            batches: self.batches,
        }))
    }
}

impl SpillFileReader for MemSpillReader {
    fn num_batches(&self) -> usize {
        self.batches.len()
    }

    fn read_batch(&self, idx: usize) -> exn::Result<RowVector, IoError> {
        self.batches
            .get(idx)
            .cloned()
            .ok_or_else(|| exn::Exn::new(IoError::data_corruption("oob")))
    }
}

impl SpillRuntime for MemSpillRuntime {
    fn create_spill_file(&self, _tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
        self.files.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(MemSpillWriter {
            bytes: Arc::clone(&self.bytes),
            batches: Vec::new(),
        }))
    }

    fn bytes_spilled(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    fn files_created(&self) -> u64 {
        self.files.load(Ordering::Relaxed)
    }
}

fn drain_all(stream: &Arc<dyn ExchangeBatchStream>) -> exn::Result<Vec<RowVector>, ExecError> {
    let mut out = Vec::new();
    while let Some(b) = stream.next_batch()? {
        out.push(b);
    }
    Ok(out)
}

#[test]
fn mux_admits_hot_and_spilled_frames_behind_pending_eviction() {
    let deadline = goose_vector::QueryDeadline::after_ms(Some(3000));
    let _scope = deadline.enter();
    let pool = MemoryPool::new(1 << 20);
    let inbox = WorkerInbox::with_pool(pool.clone());
    let disk = Arc::new(MemSpillRuntime::default());
    inbox.open_with_spill(1, Some(disk.clone()));
    inbox.open_stream_exchange(1, 2, 1, 4096).unwrap();
    let remote = inbox
        .mux_open(
            super::super::protocol::ShuffleStreamId {
                job: 1,
                exchange: 2,
                producer: 0,
            },
            1,
            4096,
            |_| {},
        )
        .unwrap();
    let first = vec![1; 8];
    inbox.push_wire(1, 2, 0, first.clone(), 4096).unwrap();
    let pending = inbox.inner.lock().evict(1, 0).unwrap();
    let push = |bytes: Vec<u8>, limit| {
        let ingress = remote.ingress(&inbox, bytes.len()).unwrap();
        inbox
            .mux_push(&remote, 0, ReceivedChunk::Bytes(bytes), limit, ingress)
            .unwrap();
    };
    push(vec![2; 8], 4096);
    push(vec![3; 8], 1);
    inbox
        .write_spill(1, &remote.cancelled, disk.as_ref(), pending)
        .unwrap();
    assert_eq!(disk.files_created(), 2);
    assert_eq!(
        inbox.drain_exchange_wire_chunks(1, 2).unwrap(),
        [(0, first), (0, vec![2; 8]), (0, vec![3; 8])]
    );
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn orphaned_pipeline_reservation_expires_without_coordinator_cleanup() {
    use std::time::Duration;

    use crate::distributed::slots::WorkerSlots;
    let slots = Arc::new(WorkerSlots::new(1));
    let inbox = Arc::new(WorkerInbox::default());
    inbox.open(7);
    let demand = slots
        .demand(
            Default::default(),
            (7, 3),
            inbox.flag(7).unwrap(),
            Default::default(),
        )
        .unwrap();
    let ticket = demand.request().unwrap();
    assert!(ticket.granted());
    inbox
        .set_pipeline_ticket(
            7,
            3,
            &inbox.flag(7).unwrap(),
            ticket,
            goose_vector::QueryDeadline::after_ms(Some(35)),
        )
        .unwrap();
    let start = fastant::Instant::now();
    while slots.snapshot(u64::MAX).occupied > 0 {
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "abandoned seat was never released"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(inbox.take_pipeline_ticket(7, 3).is_err());
}

#[cfg(any(
    target_os = "macos",
    all(target_os = "linux", target_pointer_width = "64")
))]
#[test]
fn finished_stage_cpu_remains_observable_while_the_other_worker_runs() {
    let workers = [WorkerInbox::default(), WorkerInbox::default()];
    let query = goose_vector::ScanByteBudget::tracked(None);
    let addresses = ["first".to_string(), "last".to_string()];
    query.set_cpu_workers(&addresses);
    for worker in &workers {
        worker.open(7);
        worker.static_progress(7).unwrap().set_cpu_capacity(2);
    }
    let stage = workers[0].enter_stage(7, None).unwrap();
    let running = workers[0]
        .static_progress(7)
        .unwrap()
        .with_stage_limit(None)
        .with_scan_shard(7, 1, 0, 2)
        .with_remote_charge(workers[0].scan_charge(7));
    {
        let _cpu = running.enter_query_cpu();
        let clock = goose_ir::GlobalContext::current()
            .executor_thread_clock()
            .unwrap();
        let start = clock.nanos().unwrap();
        while clock.nanos().unwrap() - start < 1_000_000 {
            std::hint::spin_loop();
        }
    }
    drop(stage);
    let _tail = workers[1].enter_stage(7, None).unwrap();
    for (addr, worker) in addresses.iter().zip(&workers) {
        query.observe_worker_cpu(
            addr,
            worker.static_progress(7).unwrap().worker_snapshot().cpu,
        );
    }
    let (ns, cores) = query.query_cpu().unwrap();
    assert!(ns >= 1_000_000);
    assert_eq!(cores, 4);
}

#[test]
fn clearing_waits_for_this_jobs_stages_to_release_their_resources() {
    let inbox = WorkerInbox::default();
    inbox.open(1);
    inbox.open(2);
    let stage = inbox.enter_stage(1, None).unwrap();
    let other = inbox.enter_stage(2, None).unwrap();
    let cancelled = inbox.flag(1).unwrap();
    std::thread::scope(|scope| {
        let clear = scope.spawn(|| inbox.clear(1));
        while !cancelled.load(Ordering::Acquire) {
            std::thread::yield_now()
        }
        assert!(inbox.enter_stage(1, None).is_err());
        assert!(!clear.is_finished());
        drop(stage);
        clear.join().unwrap().unwrap();
    });
    assert!(inbox.enter_stage(1, None).is_err());
    // A timed-out caller can leave before the stage finishes. The guard still reclaims the job.
    assert!(
        inbox
            .clear_with_timeout(2, std::time::Duration::ZERO)
            .is_err()
    );
    drop(other);
    assert!(!inbox.inner.lock().jobs.contains_key(&2));
    inbox.open(2);
    assert!(inbox.enter_stage(2, None).is_ok());
}

#[test]
fn shuffle_credit_returns_the_only_worker_to_a_consumer() {
    let host = goose_ir::GlobalContext::isolated().build();
    host.set_extension(Arc::new(crate::ExecGlobalContext::with_morsel_threads(1)));
    let _host = host.enter();
    let inbox = Arc::new(WorkerInbox::default());
    inbox.open(1);
    inbox.open_stream_exchange(1, 1, 1, 1).unwrap();
    let stream = inbox
        .open_stream(1, 1, None, false, MemoryPool::unbounded())
        .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
    let batch = RowVector::new(
        schema,
        vec![Arc::new(Vector::new_constant(ScalarValue::Int32(42), 64))],
    )
    .unwrap();
    let (tx, first) = std::sync::mpsc::channel();
    let (registered, ready) = std::sync::mpsc::channel();
    let (release, hold) = std::sync::mpsc::channel();
    let hold = Mutex::new(hold);
    std::thread::scope(|scope| {
        // This inline caller keeps the scheduler contended so the producer
        // and consumer both require a grant on the same persistent worker.
        scope.spawn(|| {
            let _host = host.enter();
            let _tenant = goose_ir::TenantTag::new("gate", 100).unwrap().enter();
            crate::pool::MorselThreadPool::global().scope(1, &|_| {
                registered.send(()).unwrap();
                hold.lock()
                    .recv_timeout(std::time::Duration::from_secs(8))
                    .unwrap();
            });
        });
        ready
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        let producer = scope.spawn(|| {
            let _host = host.enter();
            let _tag = goose_ir::TenantTag::new("producer", 100).unwrap().enter();
            let _limit = goose_vector::QueryDeadline::after_ms(Some(5000)).enter();
            crate::pool::credit::run(1, |_| {
                inbox
                    .push_local(1, 1, 0, vec![batch.clone()], usize::MAX)
                    .map_err(ExecError::from)?;
                tx.send(()).unwrap();
                inbox
                    .push_local(1, 1, 0, vec![batch.clone()], usize::MAX)
                    .map_err(ExecError::from)?;
                Ok(())
            })
            .unwrap();
            inbox.finish_stream_producer(1, 1, 0).unwrap();
        });
        first
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        let _tag = goose_ir::TenantTag::new("reader", 300).unwrap().enter();
        crate::pool::MorselThreadPool::global().scope(1, &|_| {
            assert_eq!(stream.next_batch().unwrap().unwrap().num_rows, 64);
        });
        producer.join().unwrap();
        assert_eq!(drain_all(&stream).unwrap().len(), 1);
        release.send(()).unwrap();
    });
    assert_eq!(inbox.tracked_bytes(), 0);
}

#[test]
fn shared_and_consumed_exchanges_charge_live_allocations_once() {
    let inbox = Arc::new(WorkerInbox::default());
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let v = Arc::new(
        Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("x".repeat(65536))]).unwrap(),
    );
    let batch = RowVector::new(schema, vec![v]).unwrap();
    let limit = batch.approx_memory_bytes() + 1024;
    inbox.open(4);
    inbox.open(5);
    inbox
        .push_local(4, 2, 0, vec![batch.clone()], limit)
        .unwrap();
    inbox
        .push_local(5, 3, 0, vec![batch.clone()], limit)
        .unwrap();
    let s1 = inbox
        .open_stream(4, 2, None, true, MemoryPool::unbounded())
        .unwrap();
    let s2 = inbox
        .open_stream(4, 2, None, true, MemoryPool::unbounded())
        .unwrap();
    assert_eq!(drain_all(&s1).unwrap().len(), 1);
    assert_eq!(drain_all(&s2).unwrap().len(), 1);
    let before = inbox.tracked_bytes();
    let err = inbox.push_local(4, 2, 0, vec![batch], 1).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert!(err.message.contains("limit exceeded"));
    assert!(err.message.contains("--scratch-dir"));
    assert_eq!(inbox.tracked_bytes(), before);
    let flag = inbox.flag(4).unwrap();
    inbox.clear(4).unwrap();
    assert!(flag.load(Ordering::Acquire));
    assert!(inbox.push_local(4, 2, 0, vec![], limit).is_err());
    let s5 = inbox
        .open_stream(5, 3, None, false, MemoryPool::unbounded())
        .unwrap();
    assert_eq!(drain_all(&s5).unwrap().len(), 1);
    assert_eq!(inbox.tracked_bytes(), 0);
    assert_eq!(inbox.tracked_allocations_len(), 0);
}

#[test]
fn receiver_distinguishes_lost_jobs_from_cancelled_ones() {
    let inbox = WorkerInbox::default();
    let check = |code| {
        assert_eq!(inbox.ready_exchange(7, 1, None).err().unwrap().code, code);
        assert_eq!(
            inbox.push_wire(7, 1, 0, vec![0; 4], 4096).unwrap_err().code,
            code
        );
    };
    check(goose_ir::ErrorCode::Transport);
    inbox.open(7);
    inbox.flag(7).unwrap().store(true, Ordering::Release);
    check(goose_ir::ErrorCode::Cancelled);
}

#[test]
fn lazy_wire_mount_defers_decode_until_pull_and_spills_when_configured() {
    let inbox = Arc::new(WorkerInbox::default());
    inbox.open(10);
    // Corrupt 8-byte wire payload is accepted as raw bytes by RPC thread without mounting,
    // then rejected with DataCorruption when consumer pulls `next_batch()`.
    inbox
        .push_wire(10, 1, 0, vec![1, 0, 0, 0, 99, 0, 0, 0], 4096)
        .unwrap();
    let corrupt_stream = inbox
        .open_stream(10, 1, None, false, MemoryPool::unbounded())
        .unwrap();
    let err = corrupt_stream.next_batch().unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
    inbox.clear(10).unwrap();
    assert_eq!(inbox.tracked_bytes(), 0);

    // With SpillRuntime attached, tight 128-byte inbox limit spills smoothly without OOM.
    let spill_rt: Arc<dyn SpillRuntime> = Arc::new(MemSpillRuntime::default());
    inbox.open_with_spill(11, Some(Arc::clone(&spill_rt)));
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let mut expected = Vec::new();
    for i in 0..8i64 {
        let b = RowVector::new(
            Arc::clone(&schema),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(i)]).unwrap(),
            )],
        )
        .unwrap();
        expected.push(i);
        let wire = encode_row_vector_chunk(&[b]);
        inbox.push_wire(11, 7, (i % 2) as u16, wire, 128).unwrap();
    }
    assert!(spill_rt.files_created() > 0);
    let stream = inbox
        .open_stream(11, 7, Some(vec![0, 1]), false, MemoryPool::unbounded())
        .unwrap();
    let batches = drain_all(&stream).unwrap();
    let mut got: Vec<i64> = batches
        .iter()
        .map(|b| match b.column(0).get_scalar(0) {
            ScalarValue::Int64(v) => v,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    got.sort_unstable();
    assert_eq!(got, expected);
    let (_, sp_files) = stream.take_spill_stats();
    assert!(sp_files > 0);
    inbox.clear(11).unwrap();
    assert_eq!(inbox.tracked_bytes(), 0);
}

#[test]
fn streaming_exchange_enforces_credit_window_and_waits_for_producers() {
    let inbox = Arc::new(WorkerInbox::default());
    inbox.open(20);
    inbox.open_stream_exchange(20, 3, 2, 10).unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let b1 = RowVector::new(
        Arc::clone(&schema),
        vec![Arc::new(
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
        )],
    )
    .unwrap();
    let b2 = RowVector::new(
        Arc::clone(&schema),
        vec![Arc::new(
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(2)]).unwrap(),
        )],
    )
    .unwrap();
    let w1 = encode_row_vector_chunk(&[b1]);
    let w2 = encode_row_vector_chunk(&[b2]);
    let limit = w1.len() + w2.len() + 1024;

    // First chunk admitted even when it exceeds tiny credit window (hot_bytes was 0).
    assert!(inbox.push_wire(20, 3, 0, w1, limit).unwrap());
    // Second chunk hits credit window (hot_bytes >= 10) and yields immediate backpressure
    // (`Ok(false)`).
    assert!(!inbox.push_wire(20, 3, 1, w2.clone(), limit).unwrap());

    // A second reader may still own the first encoded frame after dequeue.
    let snapshot = inbox.inner.lock().jobs[&20].exchanges[&3].buckets[&0].entries[0].clone();
    let stream = inbox
        .open_stream(20, 3, Some(vec![0, 1]), false, MemoryPool::unbounded())
        .unwrap();
    let first = stream.next_batch().unwrap().unwrap();
    assert_eq!(first.column(0).get_scalar(0), ScalarValue::Int64(1));

    assert!(!inbox.push_wire(20, 3, 1, w2.clone(), limit).unwrap());
    drop(snapshot);
    // Now hot_bytes is 0 again, so second chunk admits cleanly; producer 0 & 1 finish
    // asynchronously.
    assert!(inbox.push_wire(20, 3, 1, w2, limit).unwrap());
    let inbox_bg = Arc::clone(&inbox);
    let prod = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(20));
        inbox_bg.finish_stream_producer(20, 3, 0).unwrap();
        inbox_bg.finish_stream_producer(20, 3, 1).unwrap();
    });
    let rest = drain_all(&stream).unwrap();
    prod.join().unwrap();
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].column(0).get_scalar(0), ScalarValue::Int64(2));
    inbox.clear(20).unwrap();
    assert_eq!(inbox.tracked_bytes(), 0);
}
