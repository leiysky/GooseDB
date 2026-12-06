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

//! Immutable, replayable producer frames. Dropping a job releases its memory and spill handles.
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillRuntime;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::DistributedError;
use crate::distributed::protocol::ChunkPayload;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

type FrameKey = (u64, u16, u64);
type JobFrames = HashMap<FrameKey, Arc<Frame>>;

enum Frame {
    Hot(ChunkPayload),
    Rows {
        batch: RowVector,
        _charge: MemoryReservation,
        // A local reader can take the immutable vectors directly. Reserve the first
        // remote encode in advance; concurrent remote readers share its frozen bytes.
        wire_charge: Arc<Mutex<MemoryReservation>>,
        wire: Mutex<Option<Arc<Vec<u8>>>>,
    },
    Spilled {
        reader: Box<dyn SpillFileReader>,
        len: usize,
    },
}

struct ChargedPayload<G> {
    bytes: Arc<Vec<u8>>,
    _reservation: G,
}

impl<G> AsRef<[u8]> for ChargedPayload<G> {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

#[derive(Default)]
struct Replays {
    users: Mutex<usize>,
    changed: Condvar,
}

struct ReplayLease {
    memory: MemoryReservation,
    replays: Arc<Replays>,
}

impl Drop for ReplayLease {
    fn drop(&mut self) {
        self.memory.shrink(self.memory.bytes());
        *self.replays.users.lock() -= 1;
        self.replays.changed.notify_all();
    }
}

pub(crate) struct RetainedFrames {
    pool: Arc<MemoryPool>,
    jobs: Mutex<HashMap<u64, JobFrames>>,
    replays: Arc<Replays>,
}

impl RetainedFrames {
    pub(super) fn limit_bytes(&self) -> usize {
        self.pool.limit_bytes()
    }

    pub(super) fn new(pool: Arc<MemoryPool>) -> Self {
        Self {
            pool,
            jobs: Mutex::default(),
            replays: Arc::default(),
        }
    }

    pub(super) fn clear(&self, job: u64) {
        self.jobs.lock().remove(&job);
    }

    pub(super) fn write(
        &self,
        job: u64,
        key: FrameKey,
        bytes: Arc<Vec<u8>>,
        spill: Option<&Arc<dyn SpillRuntime>>,
        cancelled: &AtomicBool,
    ) -> Result<u64, DistributedError> {
        Self::check_open(cancelled)?;
        let len = bytes.len();
        let mut spilled = 0;
        let mut reservation = MemoryReservation::new(Some(self.pool.clone()), "RetainedExchange");
        let reserved = reservation.try_grow(bytes.capacity());
        // With scratch enabled, use at most half the shared worker pool for hot
        // retention. Leave room to read cold frames before this job is cleared.
        let keep_hot = reserved.is_ok()
            && (spill.is_none() || self.pool.reserved_bytes() <= self.pool.limit_bytes() / 2);
        let frame = if keep_hot {
            Frame::Hot(ChunkPayload::from_owner(ChargedPayload {
                bytes,
                _reservation: reservation,
            }))
        } else {
            let Some(spill) = spill else {
                return Err(DistributedError::from_exec_value(&reserved.unwrap_err()));
            };
            drop(reservation);
            let mut f = spill
                .create_spill_file("exchange")
                .map_err(|e| DistributedError::from_io_value(&e))?;
            spilled = f
                .write_wire_chunk(&bytes)
                .map_err(|e| DistributedError::from_io_value(&e))?;
            Frame::Spilled {
                reader: f
                    .finish()
                    .map_err(|e| DistributedError::from_io_value(&e))?,
                len,
            }
        };
        self.publish(job, key, frame, cancelled)?;
        Ok(spilled)
    }

    fn check_open(cancelled: &AtomicBool) -> Result<(), DistributedError> {
        if cancelled.load(Ordering::Acquire) {
            return Err(DistributedError::cancelled("Retained exchange job closed"));
        }
        Ok(())
    }

    fn publish(
        &self,
        job: u64,
        key: FrameKey,
        frame: Frame,
        cancelled: &AtomicBool,
    ) -> Result<(), DistributedError> {
        let mut jobs = self.jobs.lock();
        // ClearJob marks this generation cancelled before removing its frames.
        Self::check_open(cancelled)?;
        match jobs.entry(job).or_default().entry(key) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(Arc::new(frame));
                Ok(())
            }
            std::collections::hash_map::Entry::Occupied(_) => Err(
                DistributedError::data_corruption("Duplicate producer attempt chunk"),
            ),
        }
    }

    pub(super) fn try_write_local(
        &self,
        job: u64,
        attempt: u64,
        bucket: u16,
        seq: &AtomicU64,
        batch: &RowVector,
        cancelled: &AtomicBool,
    ) -> Result<bool, DistributedError> {
        let cap = self.pool.limit_bytes() / 4;
        if self.pool.reserved_bytes() >= cap {
            return Ok(false);
        }
        let mut wire_charge =
            MemoryReservation::new(Some(self.pool.clone()), "Retained local encoding");
        let bound = goose_vector::GooseFrame::encode_workspace_bound(batch).saturating_add(8);
        if wire_charge.try_grow(bound).is_err() || self.pool.reserved_bytes() > cap {
            return Ok(false);
        }
        // The reserved encoding workspace also covers repacking before publication.
        // A dense hash scatter can still hold its parent variable-width arena.
        let batch = batch.compact();
        let Ok(charge) = crate::spill_buffer::charge_batch(
            &batch,
            Some(self.pool.clone()),
            "Retained local rows",
            None,
        ) else {
            return Ok(false);
        };
        if self.pool.reserved_bytes() > cap {
            return Ok(false);
        }
        let key = (attempt, bucket, seq.fetch_add(1, Ordering::Relaxed));
        self.publish(
            job,
            key,
            Frame::Rows {
                batch,
                _charge: charge,
                wire_charge: Arc::new(Mutex::new(wire_charge)),
                wire: Mutex::default(),
            },
            cancelled,
        )?;
        Ok(true)
    }

    pub(super) fn local_batch(&self, job: u64, key: FrameKey) -> Option<RowVector> {
        let jobs = self.jobs.lock();
        match jobs.get(&job)?.get(&key)?.as_ref() {
            Frame::Rows { batch, .. } => Some(batch.clone()),
            _ => None,
        }
    }

    fn reserve_replay(
        &self,
        job: u64,
        key: FrameKey,
        frame: &Arc<Frame>,
        peak: usize,
    ) -> Result<ReplayLease, DistributedError> {
        let mut users = self.replays.users.lock();
        let mut memory = MemoryReservation::new(Some(self.pool.clone()), "RetainedReplay");
        loop {
            if self
                .jobs
                .lock()
                .get(&job)
                .and_then(|frames| frames.get(&key))
                .is_none_or(|current| !Arc::ptr_eq(current, frame))
                || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            {
                return Err(DistributedError::cancelled("Retained replay cancelled"));
            }
            match memory.try_grow(peak) {
                Ok(()) => {
                    *users += 1;
                    return Ok(ReplayLease {
                        memory,
                        replays: self.replays.clone(),
                    });
                }
                Err(e) if *users == 0 || peak > self.pool.limit_bytes() => {
                    return Err(DistributedError::from_exec_value(&e))
                }
                Err(_) => {
                    self.replays
                        .changed
                        .wait_for(&mut users, std::time::Duration::from_millis(10));
                }
            }
        }
    }

    pub(super) fn read(
        &self,
        job: u64,
        key: FrameKey,
    ) -> Result<Option<ChunkPayload>, DistributedError> {
        self.read_profiled(job, key, None)
    }

    pub(super) fn read_profiled(
        &self,
        job: u64,
        key: FrameKey,
        peer: Option<&crate::metrics::shuffle::PeerCounters>,
    ) -> Result<Option<ChunkPayload>, DistributedError> {
        use crate::metrics::shuffle::ShuffleMetric as M;
        use crate::metrics::shuffle::{self};
        let Some(frame) = self
            .jobs
            .lock()
            .get(&job)
            .and_then(|m| m.get(&key))
            .cloned()
        else {
            return Ok(None);
        };
        match frame.as_ref() {
            Frame::Hot(bytes) => Ok(Some(bytes.clone())),
            Frame::Rows {
                batch,
                wire_charge,
                wire,
                ..
            } => {
                let mut cached = wire.lock();
                let bytes = if let Some(bytes) = cached.as_ref() {
                    bytes.clone()
                } else {
                    let started = peer.and_then(|_| shuffle::cpu_now());
                    let mut encoder = goose_vector::RowVectorChunkEncoder::default();
                    encoder
                        .try_push(batch)
                        .map_err(|e| DistributedError::from_vector_value(&e))?;
                    let bytes = Arc::new(encoder.finish_maybe_compressed(false));
                    if let Some(peer) = peer {
                        shuffle::record(
                            peer,
                            &[
                                (M::EncodedFrames, 1),
                                (M::RawBytes, bytes.len() as u64),
                                (M::EncodedBytes, bytes.len() as u64),
                                shuffle::cpu_delta(M::EncodeCpuNs, started),
                            ],
                        );
                    }
                    wire_charge
                        .lock()
                        .try_resize(bytes.capacity())
                        .map_err(|e| DistributedError::from_exec_value(&e))?;
                    *cached = Some(bytes.clone());
                    bytes
                };
                Ok(Some(ChunkPayload::from_owner(ChargedPayload {
                    bytes,
                    _reservation: wire_charge.clone(),
                })))
            }
            Frame::Spilled { reader: f, len } => {
                // Row-only spill providers can materialize a returned binary value
                // alongside their read workspace. Keep that copy inside the lease.
                let peak = f
                    .read_working_bytes(0)
                    .unwrap_or(len.saturating_mul(2))
                    .saturating_add(*len);
                let mut reservation = self.reserve_replay(job, key, &frame, peak)?;
                let bytes = f
                    .read_wire_chunk(0)
                    .map_err(|e| DistributedError::from_io_value(&e))?;
                if bytes.len() != *len {
                    return Err(DistributedError::data_corruption(
                        "Invalid retained shuffle frame length",
                    ));
                }
                reservation
                    .memory
                    .try_resize(bytes.capacity())
                    .map_err(|e| DistributedError::from_exec_value(&e))?;
                Ok(Some(ChunkPayload::from_owner(ChargedPayload {
                    bytes: Arc::new(bytes),
                    _reservation: reservation,
                })))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::Vector;

    use super::*;
    #[cfg(target_os = "linux")]
    #[test]
    fn cold_producer_frames_bound_descriptors_and_survive_inflight_cleanup() {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(&root));
        let spill: Arc<dyn SpillRuntime> = disk.clone();
        let store = RetainedFrames::new(MemoryPool::new(256));
        let cancelled = AtomicBool::new(false);
        for seq in 0..1024u64 {
            let mut bytes = Vec::with_capacity(512);
            bytes.extend_from_slice(&seq.to_le_bytes());
            store
                .write(1, (7, 1, seq), Arc::new(bytes), Some(&spill), &cancelled)
                .unwrap();
        }
        assert_eq!(spill.files_created(), 1024);
        for seq in (0..1024u64).rev() {
            assert_eq!(
                store.read(1, (7, 1, seq)).unwrap().as_deref(),
                Some(seq.to_le_bytes().as_slice())
            );
        }
        let open = std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
            .filter(|path| {
                path.starts_with(disk.query_dir())
                    && path.extension().is_some_and(|ext| ext == "gsf")
            })
            .count();
        assert!(open <= 1, "{open} open retained spill files");
        let key = (7, 1, 431);
        let inflight = store.jobs.lock()[&1][&key].clone();
        store.clear(1);
        assert!(store.read(1, key).unwrap().is_none());
        let Frame::Spilled { reader, .. } = inflight.as_ref() else {
            panic!("expected cold frame")
        };
        assert_eq!(reader.read_wire_chunk(0).unwrap(), 431u64.to_le_bytes());
        drop(inflight);
        assert_eq!(std::fs::read_dir(disk.query_dir()).unwrap().count(), 0);
        drop(spill);
        drop(disk);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn committed_local_rows_share_vectors_and_encode_once_for_remote_readers() {
        let pool = MemoryPool::new(1 << 20);
        let store = RetainedFrames::new(pool.clone());
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(7), 16))],
        )
        .unwrap();
        let cancelled = AtomicBool::new(false);
        let seq = AtomicU64::new(0);
        assert!(store
            .try_write_local(1, 17, 2, &seq, &batch, &cancelled)
            .unwrap());
        let key = (17, 2, 0);
        let local = store.local_batch(1, key).unwrap();
        assert!(Arc::ptr_eq(&local.columns[0], &batch.columns[0]));
        let first = store.read(1, key).unwrap().unwrap();
        let second = store.read(1, key).unwrap().unwrap();
        assert_eq!(first.as_ptr(), second.as_ptr());
        let decoded = goose_vector::decode_row_vector_chunk(&first).unwrap();
        assert_eq!(decoded[0].num_rows, 16);
        assert_eq!(decoded[0].get_row(0), batch.get_row(0));
        drop(local);
        store.clear(1);
        assert!(store.local_batch(1, key).is_none());
        assert!(pool.reserved_bytes() >= first.len());
        drop((first, second));
        assert_eq!(pool.reserved_bytes(), 0);
        let tight = RetainedFrames::new(MemoryPool::new(1));
        assert!(!tight
            .try_write_local(1, 18, 2, &seq, &batch, &cancelled)
            .unwrap());
        assert_eq!(seq.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn retained_scatter_releases_sparse_parent_text_slab() {
        let pool = MemoryPool::new(128 << 10);
        let store = RetainedFrames::new(pool.clone());
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
        let values = (0..4096)
            .map(|n| ScalarValue::Utf8(format!("{n:064}")))
            .collect::<Vec<_>>();
        let parent = RowVector::new(
            schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &values).unwrap(),
            )],
        )
        .unwrap();
        let shard = parent.take_shared(&[17, 3030]);
        assert!(shard.selection.is_none());
        assert!(shard.approx_memory_bytes() >= 256 << 10);
        let cancelled = AtomicBool::new(false);
        let seq = AtomicU64::new(0);
        assert!(store
            .try_write_local(1, 17, 2, &seq, &shard, &cancelled)
            .unwrap());
        let local = store.local_batch(1, (17, 2, 0)).unwrap();
        assert!(local.approx_memory_bytes() < 4096);
        assert_eq!(local.get_row(0), parent.get_row(17));
        assert_eq!(local.get_row(1), parent.get_row(3030));
        assert!(pool.peak_bytes() <= 32 << 10);
        store.clear(1);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn inbox_and_retained_exchange_share_the_worker_limit() {
        let pool = MemoryPool::new(100);
        let inbox = crate::distributed::inbox::WorkerInbox::with_pool(pool.clone());
        let frames = RetainedFrames::new(pool.clone());
        let cancelled = AtomicBool::new(false);
        inbox.open(1);
        frames
            .write(2, (1, 0, 0), Arc::new(vec![7; 65]), None, &cancelled)
            .unwrap();
        let error = inbox.push_wire(1, 1, 0, vec![1; 32], 100).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert!(error.message.contains("backing reservation refused"));
        assert!(error.message.contains("currently reserved 65 bytes"));
        assert_eq!(pool.reserved_bytes(), 65);
        frames.clear(2);
        assert!(inbox.push_wire(1, 1, 0, vec![1; 32], 100).unwrap());
        assert!(frames
            .write(2, (1, 0, 0), Arc::new(vec![7; 65]), None, &cancelled)
            .is_err());
        inbox.clear(1).unwrap();
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn hot_replays_and_rpc_body_share_one_charge_through_clear() {
        use crate::distributed::protocol::WireMessage;
        let pool = MemoryPool::new(4096);
        let store = RetainedFrames::new(pool.clone());
        let bytes = Arc::new(vec![42; 4096]);
        let original = bytes.as_ptr();
        let key = (1, 0, 0);
        store
            .write(1, key, bytes, None, &AtomicBool::new(false))
            .unwrap();
        let local = store.read(1, key).unwrap().unwrap();
        let message = WireMessage::CommittedChunk {
            bytes: store.read(1, key).unwrap().unwrap(),
        };
        let (prefix, body) = message.payload_parts();
        assert_eq!(body.as_ptr(), original);
        assert_eq!(local.as_ptr(), original);
        assert_eq!(prefix.len(), 5);
        store.clear(1);
        drop(local);
        assert_eq!(pool.reserved_bytes(), 4096);
        drop(message);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn cold_fanout_shares_bounded_workspace_and_releases_on_clear() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let spill: Arc<dyn SpillRuntime> = Arc::new(goose_io::DiskSpillRuntime::new(&root));
        let pool = MemoryPool::new(22_000);
        let store = RetainedFrames::new(pool.clone());
        let key = (2, 0, 0);
        let flag = AtomicBool::new(false);
        let mut other = MemoryReservation::new(Some(pool.clone()), "fixture");
        other.try_grow(15_000).unwrap();
        store
            .write(1, key, Arc::new(vec![9; 8192]), Some(&spill), &flag)
            .unwrap();
        drop(other);
        let first = store.read(1, key).unwrap().unwrap();
        assert_eq!(pool.reserved_bytes(), first.len());
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let later = scope.spawn(|| store.read(1, key));
            // Holding the returned payload across a send can block another cold mount.
            let signal = scope.spawn(move || tx.send(later.join().unwrap()).unwrap());
            assert!(matches!(
                rx.recv_timeout(Duration::from_millis(30)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ));
            drop(first);
            let second = rx
                .recv_timeout(Duration::from_secs(3))
                .unwrap()
                .unwrap()
                .unwrap();
            signal.join().unwrap();
            assert_eq!(second.as_ref(), vec![9; 8192]);
            store.clear(1);
            assert_eq!(pool.reserved_bytes(), second.len());
            drop(second);
        });
        assert_eq!(pool.reserved_bytes(), 0);
        drop(spill);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cancelled_spill_cannot_publish_into_reopened_job() {
        use std::sync::mpsc;
        use std::time::Duration;

        use goose_io::DiskSpillRuntime;
        use goose_vector::IoError;
        use goose_vector::SpillFileWriter;

        struct PausedSpill {
            disk: DiskSpillRuntime,
            opened: mpsc::SyncSender<()>,
            resume: Mutex<mpsc::Receiver<()>>,
        }
        impl SpillRuntime for PausedSpill {
            fn create_spill_file(
                &self,
                tag: &str,
            ) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
                let writer = self.disk.create_spill_file(tag)?;
                self.opened.send(()).unwrap();
                self.resume
                    .lock()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
                Ok(writer)
            }

            fn bytes_spilled(&self) -> u64 {
                self.disk.bytes_spilled()
            }
            fn files_created(&self) -> u64 {
                self.disk.files_created()
            }
        }

        let root = std::env::temp_dir().join(goose_io::new_run_id());
        let (opened, ready) = mpsc::sync_channel(1);
        let (resume, proceed) = mpsc::sync_channel(1);
        let disk = Arc::new(PausedSpill {
            disk: DiskSpillRuntime::new(&root),
            opened,
            resume: Mutex::new(proceed),
        });
        let spill: Arc<dyn SpillRuntime> = disk.clone();
        let pool = MemoryPool::new(64);
        let retained = RetainedFrames::new(pool.clone());
        let inbox = crate::distributed::inbox::WorkerInbox::with_pool(pool.clone());
        let key = (4, 1, 2);
        inbox.open(1);
        let old_job = inbox.flag(1).unwrap();
        std::thread::scope(|scope| {
            let late = scope
                .spawn(|| retained.write(1, key, Arc::new(vec![7; 128]), Some(&spill), &old_job));
            ready.recv_timeout(Duration::from_secs(5)).unwrap();
            // The producer already owns its file. Clear and reuse this numeric ID
            // before allowing it to finish writing and try to publish the reader.
            inbox.clear(1).unwrap();
            retained.clear(1);
            inbox.open(1);
            let new_job = inbox.flag(1).unwrap();
            retained
                .write(1, key, Arc::new(vec![8]), None, &new_job)
                .unwrap();
            resume.send(()).unwrap();
            assert_eq!(
                late.join().unwrap().unwrap_err().code,
                goose_ir::ErrorCode::Cancelled
            );
        });
        assert_eq!(
            retained.read(1, key).unwrap().as_deref(),
            Some([8].as_slice())
        );
        assert_eq!(pool.reserved_bytes(), 1);
        assert_eq!(spill.files_created(), 1);
        assert!(spill.bytes_spilled() > 0);
        assert!(!std::fs::read_dir(disk.disk.query_dir()).unwrap().any(|f| f
            .unwrap()
            .path()
            .extension()
            .is_some_and(|ext| ext == "gsf")));
        inbox.clear(1).unwrap();
        retained.clear(1);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(spill);
        drop(disk);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn retained_output_is_immutable_and_replayable_until_job_cleanup() {
        let store = RetainedFrames::new(MemoryPool::new(10));
        let cancelled = AtomicBool::new(false);
        let key = (3, 0, 1);
        store
            .write(1, key, Arc::new(vec![2, 4, 6]), None, &cancelled)
            .unwrap();
        assert!(store
            .write(1, key, Arc::new(vec![9]), None, &cancelled)
            .is_err());
        assert_eq!(
            store.read(1, key).unwrap().as_deref(),
            Some([2, 4, 6].as_slice())
        );
        assert_eq!(
            store.read(1, key).unwrap().as_deref(),
            Some([2, 4, 6].as_slice())
        );
        assert!(store
            .write(1, (4, 0, 1), Arc::new(vec![0; 8]), None, &cancelled)
            .is_err());
        assert!(store.read(2, key).unwrap().is_none());
        store.clear(1);
        assert_eq!(store.pool.reserved_bytes(), 0);
        assert!(store.read(1, key).unwrap().is_none());
    }
}
