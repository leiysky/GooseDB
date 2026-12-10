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

use std::sync::Arc;
use std::sync::OnceLock;

use parking_lot::Mutex;

use super::DistributedError;
use super::HotChunk;
use super::SpillFileReader;
use super::SpillFileWriter;
use super::SpillRuntime;

type Reader = Arc<dyn SpillFileReader>;
type Sealed = Arc<OnceLock<Result<Reader, DistributedError>>>;

// The active run is private to one bucket. Only producers appending to it and
// readers sealing it contend on this mutex. No caller holds the inbox map lock.
#[derive(Default)]
pub(super) struct BucketSpill {
    active: Mutex<Option<Run>>,
}
struct Run {
    writer: Box<dyn SpillFileWriter>,
    count: usize,
    sealed: Sealed,
}
impl Run {
    fn seal(self) -> Result<(), DistributedError> {
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.writer.finish()))
                .map_err(|_| DistributedError::internal("Shuffle spill seal panicked"))
                .and_then(|result| {
                    result
                        .map(Arc::from)
                        .map_err(|e| DistributedError::from_io_value(&e))
                });
        let status = result.as_ref().map(|_| ()).map_err(Clone::clone);
        self.sealed.set(result).ok().expect("sealed once");
        status
    }
}
pub(super) struct Record {
    pub(super) profile: Option<crate::metrics::shuffle::PeerCounters>,
    bucket: Arc<BucketSpill>,
    sealed: Sealed,
    index: usize,
    wire_len: Option<(usize, bool)>,
}

impl BucketSpill {
    pub(super) fn append(
        self: &Arc<Self>,
        runtime: &dyn SpillRuntime,
        tag: &str,
        chunk: &HotChunk,
    ) -> Result<(Record, u64, u64), DistributedError> {
        let mut active = self.active.lock();
        let new_file = active.is_none();
        if new_file {
            let writer = runtime
                .create_spill_file(tag)
                .map_err(|e| DistributedError::from_io_value(&e))?;
            *active = Some(Run {
                writer,
                count: 0,
                sealed: Arc::default(),
            });
        }
        let run = active.as_mut().expect("active run");
        let written = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match chunk {
            HotChunk::WireBytes(bytes) => run.writer.write_wire_chunk(bytes.stored()),
            HotChunk::LocalBatch(batch) => run.writer.write_batch(batch),
        }))
        .map_err(|_| DistributedError::internal("Shuffle spill writer panicked"))
        .and_then(|r| r.map_err(|e| DistributedError::from_io_value(&e)));
        let bytes = match written {
            Ok(bytes) => bytes,
            Err(error) => {
                // Completed records have already been acknowledged. Seal their
                // prefix before returning the write error for this admission.
                let run = active.take().expect("active run");
                if run.count != 0 {
                    run.seal()?;
                }
                return Err(error);
            }
        };
        let record = Record {
            profile: None,
            bucket: self.clone(),
            sealed: run.sealed.clone(),
            index: run.count,
            wire_len: match chunk {
                HotChunk::WireBytes(bytes) => Some((
                    bytes.stored().len(),
                    matches!(bytes, super::ReceivedChunk::Frame(_)),
                )),
                _ => None,
            },
        };
        run.count += 1;
        if run.count == 32 {
            active.take().expect("active run").seal()?;
        }
        Ok((record, bytes, u64::from(new_file)))
    }
}
impl Record {
    /// Charges the read to `workspace` before loading it. A refused charge lets the
    /// workspace pool's arbiter spill other state before failing.
    pub(super) fn read(
        &self,
        workspace: Option<(
            &mut crate::memory_pool::MemoryReservation,
            crate::spill_buffer::CheckCancelled<'_>,
        )>,
    ) -> Result<HotChunk, DistributedError> {
        if self.sealed.get().is_none() {
            let mut active = self.bucket.active.lock();
            if self.sealed.get().is_none() {
                active.take().expect("unsealed run is active").seal()?;
            }
        }
        let reader = self
            .sealed
            .get()
            .expect("sealed")
            .as_ref()
            .map_err(Clone::clone)?;
        if let Some((workspace, check_cancelled)) = workspace {
            let bytes =
                reader
                    .read_working_bytes(self.index)
                    .unwrap_or(0)
                    .max(self.wire_len.map_or(
                        0,
                        |(len, frame)| if frame { len.saturating_mul(2) } else { len },
                    ));
            match workspace.pool().cloned() {
                Some(pool) => pool
                    .spill_arbiter
                    .retry(|| workspace.try_grow(bytes), check_cancelled),
                None => workspace.try_grow(bytes),
            }
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        }
        if let Some((len, frame)) = self.wire_len {
            let bytes = reader
                .read_wire_chunk(self.index)
                .map_err(|e| DistributedError::from_io_value(&e))?;
            if bytes.len() != len {
                return Err(DistributedError::data_corruption(
                    "Spill chunk length mismatch",
                ));
            }
            return Ok(HotChunk::WireBytes(if frame {
                super::ReceivedChunk::Frame(goose_vector::AlignedSlab::from_slice(&bytes))
            } else {
                super::ReceivedChunk::Bytes(bytes)
            }));
        }
        reader
            .read_batch(self.index)
            .map(HotChunk::LocalBatch)
            .map_err(|e| DistributedError::from_io_value(&e))
    }
}
