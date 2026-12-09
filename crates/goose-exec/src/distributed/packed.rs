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

//! Immutable attempt segments. A little-endian bucket directory points to
// consecutive
//! offset/length pairs in the index; data frames retain their existing wire encoding.

use std::ops::Range;
use std::sync::Arc;

use goose_vector::ShuffleSegmentId;
use goose_vector::ShuffleSegmentWriter;
use goose_vector::ShuffleStore;

use super::protocol::ChunkPayload;
use super::protocol::ChunkRun;
use super::DistributedError;
use crate::ExecError;
use crate::MemoryPool;
use crate::MemoryReservation;

const MAGIC: &[u8; 8] = b"GOOSSEG1";
const HEADER: usize = 24;
const ENTRY: usize = 12;
const INDEX_PREFIX_BYTES: usize = 64 << 10;
pub(super) const WINDOW: usize = 8 << 20;

/// Multipart backends may hold `concurrency` in-flight parts plus the current block while an
/// encoder copies a slice from a larger frame into the next owned write.
pub(super) fn writer_workspace(block: usize) -> usize {
    writer_workspace_for(block, 1)
}

pub(super) fn writer_workspace_for(block: usize, concurrency: usize) -> usize {
    block.saturating_mul(concurrency.max(1).saturating_add(2))
}

pub(super) fn directory_budget(limit: usize) -> usize {
    (limit / 16).min(2 * WINDOW)
}

pub(super) fn read_workspace(len: usize) -> usize {
    // The primary, a possible hedge and conversion to contiguous bytes can
    // overlap. Oversized frames also own their destination across window reads.
    let request = len.min(WINDOW).saturating_mul(3);
    if len > WINDOW {
        len.saturating_add(request)
    } else {
        request
    }
}

fn id(job: u64, run: ChunkRun) -> ShuffleSegmentId {
    ShuffleSegmentId {
        job,
        attempt: run.attempt,
        fragment: run.fragment,
    }
}

pub(super) struct SealedSegment {
    store: Arc<dyn ShuffleStore>,
    id: ShuffleSegmentId,
    index: Vec<u8>,
    _reservation: MemoryReservation,
}

impl SealedSegment {
    pub(super) fn publish(self, completion: Vec<u8>) -> Result<(), DistributedError> {
        self.store
            .publish(self.id, self.index, completion)
            .map_err(|e| DistributedError::from_io_value(&e))
    }
}

pub(super) struct Publisher<'a> {
    store: &'a Arc<dyn ShuffleStore>,
    id: ShuffleSegmentId,
    writer: Option<Box<dyn ShuffleSegmentWriter + 'a>>,
    block: usize,
    concurrency: usize,
    reserved_block: usize,
    records: Vec<(u16, u64, u64, u32)>,
    buckets: usize,
    bytes: u64,
    reservation: MemoryReservation,
}

impl<'a> Publisher<'a> {
    pub(super) fn open(
        store: &'a Arc<dyn ShuffleStore>,
        job: u64,
        attempt: u64,
        fragment: usize,
        buckets: usize,
        pool: &Arc<MemoryPool>,
    ) -> Result<Self, DistributedError> {
        let mut reservation = MemoryReservation::new(Some(pool.clone()), "Packed shuffle writer");
        reservation
            .try_grow((buckets + 1) * 8 + HEADER)
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        let block = store.segment_block_bytes().max(1);
        let max_concurrency = store.segment_upload_concurrency().max(1);
        // Acquire the multipart window before producers can fill the same pool with queued
        // frames, scaling down concurrency when memory is tight so sub-part writes stay viable.
        let mut concurrency = 1usize;
        let mut reserved_block = 0usize;
        if pool.is_bounded() {
            let budget = pool.limit_bytes() / 2;
            let live_budget = pool.available_bytes() / 2;
            for cand in (1..=max_concurrency).rev() {
                let ws = writer_workspace_for(block, cand);
                let fits = if cand > 1 {
                    ws <= budget && ws <= live_budget
                } else {
                    ws <= budget
                };
                if fits {
                    match reservation.try_grow(ws) {
                        Ok(()) => {
                            concurrency = cand;
                            reserved_block = block;
                            break;
                        }
                        Err(e) if cand == 1 => {
                            return Err(DistributedError::from_exec_value(&e));
                        }
                        Err(_) => {}
                    }
                }
            }
        } else {
            concurrency = max_concurrency;
        }
        let fragment = u32::try_from(fragment)
            .map_err(|_| DistributedError::internal("Invalid shuffle fragment"))?;
        Ok(Self {
            store,
            id: ShuffleSegmentId {
                job,
                attempt,
                fragment,
            },
            writer: None,
            block,
            concurrency,
            reserved_block,
            records: Vec::new(),
            buckets,
            bytes: 0,
            reservation,
        })
    }
    pub(super) fn append(
        &mut self,
        bucket: u16,
        seq: u64,
        bytes: Vec<u8>,
    ) -> Result<(), DistributedError> {
        let len = u32::try_from(bytes.len())
            .ok()
            .filter(|&n| n != 0)
            .ok_or_else(|| DistributedError::internal("Invalid shuffle frame length"))?;
        if self.records.len() == self.records.capacity() {
            let additional = self.records.len().max(8);
            self.reservation
                .try_grow(additional * (size_of::<(u16, u64, u64, u32)>() + ENTRY))
                .map_err(|e| DistributedError::from_exec_value(&e))?;
            self.records.reserve_exact(additional);
        }
        self.records.push((bucket, seq, self.bytes, len));
        self.bytes = self
            .bytes
            .checked_add(u64::from(len))
            .ok_or_else(|| DistributedError::internal("Shuffle segment exceeds address space"))?;
        let required = self.bytes.min(self.block as u64) as usize;
        if required > self.reserved_block {
            self.reservation
                .try_grow(writer_workspace_for(
                    required - self.reserved_block,
                    self.concurrency,
                ))
                .map_err(|e| DistributedError::from_exec_value(&e))?;
            self.reserved_block = required;
        }
        if self.writer.is_none() {
            self.writer = Some(
                self.store
                    .segment_writer_concurrent(self.id, self.concurrency)
                    .map_err(|e| DistributedError::from_io_value(&e))?,
            );
        }
        let writer = self.writer.as_mut().expect("open segment");
        if bytes.len() <= self.block {
            // A short payload may have come from a much larger encoder allocation.
            writer
                .append(bytes.into_boxed_slice().into_vec())
                .map_err(|e| DistributedError::from_io_value(&e))?;
        } else {
            // A backend must not pin an entire large frame in its final partial block.
            for part in bytes.chunks(self.block) {
                writer
                    .append(part.to_vec())
                    .map_err(|e| DistributedError::from_io_value(&e))?;
            }
        }
        Ok(())
    }
    pub(super) fn finish(mut self) -> Result<SealedSegment, DistributedError> {
        self.records.sort_unstable_by_key(|&(b, s, _, _)| (b, s));
        let directory = (self.buckets + 1) * 8;
        let mut index = Vec::with_capacity(HEADER + directory + self.records.len() * ENTRY);
        index.extend_from_slice(MAGIC);
        index.extend_from_slice(&self.bytes.to_le_bytes());
        index.extend_from_slice(&(self.buckets as u64).to_le_bytes());
        let mut start = 0;
        for bucket in 0..=self.buckets {
            index.extend_from_slice(&(start as u64).to_le_bytes());
            let count = self.records[start..].partition_point(|r| usize::from(r.0) == bucket);
            if self.records[start..start + count]
                .iter()
                .enumerate()
                .any(|(i, r)| r.1 != i as u64)
            {
                return Err(DistributedError::internal(
                    "Incomplete shuffle frame sequence",
                ));
            }
            start += count;
        }
        for (_, _, offset, len) in self.records {
            index.extend_from_slice(&offset.to_le_bytes());
            index.extend_from_slice(&len.to_le_bytes());
        }
        if let Some(mut writer) = self.writer {
            writer
                .finish()
                .map_err(|e| DistributedError::from_io_value(&e))?;
        }
        self.reservation
            .try_resize(index.capacity())
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        Ok(SealedSegment {
            store: self.store.clone(),
            id: self.id,
            index,
            _reservation: self.reservation,
        })
    }
}
fn corrupt() -> exn::Exn<ExecError> {
    ExecError::data_corruption("Invalid packed shuffle index").into()
}
fn word(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().expect("8-byte field"))
}
struct OwnedBytes {
    bytes: Vec<u8>,
    _reservation: MemoryReservation,
}
struct FrameSlice {
    data: Arc<OwnedBytes>,
    range: Range<usize>,
}
impl AsRef<[u8]> for FrameSlice {
    fn as_ref(&self) -> &[u8] {
        &self.data.bytes[self.range.clone()]
    }
}

pub(super) struct Segment {
    id: ShuffleSegmentId,
    store: Arc<dyn ShuffleStore>,
    data_bytes: u64,
    buckets: usize,
    index_bytes: u64,
    index: Option<OwnedBytes>,
}

impl Segment {
    pub(super) fn open(
        store: &Arc<dyn ShuffleStore>,
        job: u64,
        run: ChunkRun,
        pool: &Arc<MemoryPool>,
    ) -> exn::Result<Self, ExecError> {
        let id = id(job, run);
        let prefix_bytes = INDEX_PREFIX_BYTES.min(pool.available_bytes().max(HEADER));
        let (index_bytes, mut prefix) = store
            .segment_index_prefix(id, prefix_bytes)
            .map_err(ExecError::from_io)?;
        let size = usize::try_from(index_bytes).map_err(|_| corrupt())?;
        if size < HEADER {
            return Err(corrupt());
        }
        let mut reservation =
            MemoryReservation::new(Some(pool.clone()), "Shuffle segment directory");
        let inline = size <= WINDOW
            && size <= pool.available_bytes() / 8
            && reservation.try_grow(read_workspace(size)).is_ok();
        let bytes = if inline {
            if prefix.len() < size {
                let tail = store
                    .segment_range(id, true, prefix.len() as u64, size - prefix.len())
                    .map_err(ExecError::from_io)?;
                prefix.extend_from_slice(&tail);
            }
            prefix
        } else if prefix.len() >= HEADER {
            prefix
        } else {
            store
                .segment_range(id, true, 0, HEADER)
                .map_err(ExecError::from_io)?
        };
        let min_len = if inline { size } else { HEADER };
        if bytes.len() < min_len || (inline && bytes.len() != size) || &bytes[..8] != MAGIC {
            return Err(corrupt());
        }
        let data_bytes = word(&bytes[8..]);
        let buckets = usize::try_from(word(&bytes[16..])).map_err(|_| corrupt())?;
        if !(1..=65536).contains(&buckets)
            || size < HEADER + (buckets + 1) * 8
            || !(size - HEADER - (buckets + 1) * 8).is_multiple_of(ENTRY)
        {
            return Err(corrupt());
        }
        let index = inline.then(|| {
            reservation.shrink(read_workspace(size) - size);
            OwnedBytes {
                bytes,
                _reservation: reservation,
            }
        });
        Ok(Self {
            id,
            store: store.clone(),
            data_bytes,
            buckets,
            index_bytes,
            index,
        })
    }
    pub(super) fn coalesce_gap_bytes(&self) -> u64 {
        self.store.segment_coalesce_gap_bytes() as u64
    }
    pub(super) fn coalesce_max_amplification_pct(&self) -> u64 {
        self.store.segment_coalesce_max_amplification_pct().max(100)
    }
    fn index_part<T>(
        &self,
        at: u64,
        len: usize,
        f: impl FnOnce(&[u8]) -> T,
    ) -> exn::Result<T, ExecError> {
        let end = at
            .checked_add(len as u64)
            .filter(|e| *e <= self.index_bytes)
            .ok_or_else(corrupt)?;
        if let Some(index) = &self.index {
            return Ok(f(&index.bytes[at as usize..end as usize]));
        }
        let bytes = self
            .store
            .segment_range(self.id, true, at, len)
            .map_err(ExecError::from_io)?;
        if bytes.len() != len {
            return Err(corrupt());
        }
        Ok(f(&bytes))
    }
    pub(super) fn inline(&self) -> bool {
        self.index.is_some()
    }
    pub(super) fn extent(&self, run: ChunkRun, seq: u64) -> exn::Result<Range<u64>, ExecError> {
        let bucket = usize::from(run.bucket);
        if bucket >= self.buckets || seq >= run.count {
            return Err(corrupt());
        }
        let (first, end) = self.index_part((HEADER + 8 * bucket) as u64, 16, |b| {
            (word(b), word(&b[8..]))
        })?;
        if end.checked_sub(first) != Some(run.count) {
            return Err(corrupt());
        }
        let base = (HEADER + (self.buckets + 1) * 8) as u64;
        let at = (first + seq)
            .checked_mul(ENTRY as u64)
            .and_then(|r| base.checked_add(r))
            .ok_or_else(corrupt)?;
        let (start, len) = self.index_part(at, ENTRY, |b| {
            (
                word(b),
                u32::from_le_bytes(b[8..].try_into().expect("length")),
            )
        })?;
        let end = start
            .checked_add(u64::from(len))
            .filter(|n| *n <= self.data_bytes && len > 0)
            .ok_or_else(corrupt)?;
        Ok(start..end)
    }
    pub(super) fn read(
        &self,
        ranges: &[Range<u64>],
        pool: &Arc<MemoryPool>,
    ) -> exn::Result<Vec<ChunkPayload>, ExecError> {
        let start = ranges[0].start;
        let len = usize::try_from(ranges.last().unwrap().end - start).map_err(|_| corrupt())?;
        let mut reservation = MemoryReservation::new(Some(pool.clone()), "Shuffle segment read");
        reservation.try_grow(read_workspace(len))?;
        self.read_charged(ranges, reservation)
    }
    pub(super) fn read_charged(
        &self,
        ranges: &[Range<u64>],
        mut reservation: MemoryReservation,
    ) -> exn::Result<Vec<ChunkPayload>, ExecError> {
        let start = ranges[0].start;
        let len = usize::try_from(ranges.last().unwrap().end - start).map_err(|_| corrupt())?;
        let fetch = |offset, count| {
            self.store
                .segment_range(self.id, false, offset, count)
                .map_err(ExecError::from_io)
        };
        let bytes = if len <= WINDOW {
            fetch(start, len)?
        } else {
            // One indivisible encoded frame can exceed the range window.
            let mut bytes = Vec::with_capacity(len);
            for offset in (0..len).step_by(WINDOW) {
                bytes.extend(fetch(start + offset as u64, (len - offset).min(WINDOW))?);
            }
            bytes
        };
        if bytes.len() != len {
            return Err(corrupt());
        }
        self.store.record_coalesced_ranges(ranges.len() - 1);
        reservation.shrink(read_workspace(len) - len);
        let data = Arc::new(OwnedBytes {
            bytes,
            _reservation: reservation,
        });
        Ok(ranges
            .iter()
            .map(|r| {
                ChunkPayload::from_owner(FrameSlice {
                    data: data.clone(),
                    range: (r.start - start) as usize..(r.end - start) as usize,
                })
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn committed_packed_runs_select_attempt_and_keep_bucket_sequence() {
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::unbounded();
        let run = ChunkRun {
            attempt: 12,
            fragment: 1,
            bucket: 1,
            count: 2,
        };
        assert_eq!(
            Segment::open(&store, 50, run, &pool).err().unwrap().code,
            goose_ir::ErrorCode::TableNotFound
        );
        for attempt in [11, 12] {
            let small_writer = MemoryPool::new(1 << 20);
            let mut writer = Publisher::open(&store, 50, attempt, 1, 3, &small_writer).unwrap();
            writer.append(1, 1, vec![attempt as u8; 6]).unwrap();
            writer.append(0, 0, vec![0; 4096]).unwrap();
            writer.append(1, 0, vec![0xab; 64]).unwrap();
            writer
                .finish()
                .unwrap()
                .publish(vec![attempt as u8])
                .unwrap();
        }
        let segment = Segment::open(&store, 50, run, &pool).unwrap();
        for (seq, want) in [(0, vec![0xab; 64]), (1, vec![12; 6])] {
            let extent = segment.extent(run, seq).unwrap();
            let got = segment.read(&[extent], &pool).unwrap();
            assert_eq!(&*got[0], want);
        }
        assert!(segment.extent(ChunkRun { count: 3, ..run }, 0).is_err());
        assert!(segment.extent(run, 2).is_err());
        let small = MemoryPool::new(128);
        let paged = Segment::open(&store, 50, run, &small).unwrap();
        assert!(!paged.inline());
        assert_eq!(
            paged.extent(run, 0).unwrap(),
            segment.extent(run, 0).unwrap()
        );
        let mut abandoned = Publisher::open(&store, 50, 15, 1, 3, &pool).unwrap();
        abandoned.append(0, 0, vec![3; 32]).unwrap();
        drop(abandoned.finish().unwrap());
        assert_eq!(
            Segment::open(&store, 50, ChunkRun { attempt: 15, ..run }, &pool)
                .err()
                .unwrap()
                .code,
            goose_ir::ErrorCode::TableNotFound
        );
        let large = vec![0xaf; WINDOW + 321];
        let small_writer = MemoryPool::new(1 << 20);
        let mut writer = Publisher::open(&store, 50, 16, 1, 3, &small_writer).unwrap();
        writer.append(1, 0, large.clone()).unwrap();
        writer.finish().unwrap().publish(vec![1]).unwrap();
        assert!(small_writer.peak_bytes() < 1 << 20);
        let run = ChunkRun {
            attempt: 16,
            count: 1,
            ..run
        };
        let read_pool = MemoryPool::new(64 << 20);
        let big_segment = Segment::open(&store, 50, run, &read_pool).unwrap();
        let frame = big_segment
            .read(&[big_segment.extent(run, 0).unwrap()], &read_pool)
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(&*frame, large);
        drop(segment);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(50).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn segment_open_handles_large_index_beyond_prefix_and_contiguous_bucket_owners() {
        let dir =
            std::env::temp_dir().join(format!("goose-packed-large-idx-{}", goose_io::new_run_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::unbounded();
        // > 6,000 entries -> index > 72 KiB > INDEX_PREFIX_BYTES (64 KiB) to exercise tail fetch.
        let mut writer = Publisher::open(&store, 51, 1, 0, 8, &pool).unwrap();
        for seq in 0..760u64 {
            for b in 0..8u16 {
                writer.append(b, seq, vec![b as u8; 8]).unwrap();
            }
        }
        writer.finish().unwrap().publish(vec![1]).unwrap();
        let run = ChunkRun {
            attempt: 1,
            fragment: 0,
            bucket: 5,
            count: 760,
        };
        let seg = Segment::open(&store, 51, run, &pool).unwrap();
        assert!(seg.inline());
        let ext = seg.extent(run, 759).unwrap();
        let got = seg.read(&[ext], &pool).unwrap();
        assert_eq!(&*got[0], &[5u8; 8]);

        // Verify OutgoingExchange assigns contiguous bucket owners when object_store is set.
        let obj = crate::distributed::protocol::ObjectStoreShuffleSpec {
            shuffle_uri: "s3://bucket/shuffle".into(),
            credentials: vec![],
        };
        let ex = crate::distributed::protocol::OutgoingExchange::for_targets(
            1,
            goose_ir::Partitioning::Hash(vec![], 16),
            vec!["w0".into(), "w1".into(), "w2".into(), "w3".into()],
            16,
            Some(obj),
            crate::ShuffleWireCompression::Always,
        );
        assert_eq!(
            ex.bucket_owners,
            vec![0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3]
        );
        drop(got);
        drop(seg);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(51).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
