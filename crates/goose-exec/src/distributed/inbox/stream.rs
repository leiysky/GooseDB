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

//! Consumer pull streams (`ConsumingInboxStream` and `SharedInboxStream`) over a `WorkerInbox`.

use super::*;

pub(super) enum NextAction {
    Pending,
    Chunk(Entry),
    Ready(ReadyBatch),
    Eof,
}

pub(super) struct ConsumingInboxStream {
    pub(super) pool: Arc<MemoryPool>,
    pub(super) cancelled: Arc<AtomicBool>,
    pub(super) inbox: Arc<WorkerInbox>,
    pub(super) job_id: u64,
    pub(super) exchange_id: u64,
    pub(super) bucket_ids: Option<Vec<u16>>,
    pub(super) ready: Mutex<VecDeque<ReadyBatch>>,
    pub(super) in_flight_decodes: AtomicUsize,
    pub(super) finished_eof: AtomicBool,
    pub(super) spilled_bytes: AtomicU64,
    pub(super) spill_files: AtomicU64,
}

pub(super) struct InFlightDecodeGuard<'a>(&'a ConsumingInboxStream);

impl Drop for InFlightDecodeGuard<'_> {
    fn drop(&mut self) {
        let _guard = self.0.inbox.inner.lock();
        self.0.in_flight_decodes.fetch_sub(1, Ordering::AcqRel);
        self.0.inbox.cv.notify_all();
    }
}

impl Drop for ConsumingInboxStream {
    fn drop(&mut self) {
        if self.finished_eof.load(Ordering::Acquire) {
            return;
        }
        let mut removed = Vec::new();
        let mut buckets = Vec::new();
        let mut guard = self.inbox.inner.lock();
        if self.cancelled.load(Ordering::Acquire) {
            return;
        }
        let jobs = &mut guard.jobs;
        if let Some(ex) = jobs
            .get_mut(&self.job_id)
            .and_then(|j| j.exchanges.get_mut(&self.exchange_id))
        {
            if ex.streaming_open {
                ex.available(None);
                ex.consumer_closed = true;
                for bid in ex.candidate_buckets(self.bucket_ids.as_deref()) {
                    if let Some(queue) = ex.buckets.get_mut(&bid) {
                        removed.extend(queue.entries.drain(..));
                        // Keep the pending write's bucket until publication.
                        if queue.pending_writes == 0 {
                            buckets.push(ex.buckets.remove(&bid));
                        }
                    }
                }
                self.inbox.cv.notify_all();
            }
        }
        drop(guard);
        drop(buckets);
        drop(removed);
    }
}

impl ConsumingInboxStream {
    fn flush_bucket_spill_stats(&self, bq: &mut BucketQueue) {
        if bq.spilled_bytes > 0 || bq.spill_files > 0 {
            let (sb, sf) = bq.take_spill_stats();
            self.spilled_bytes.fetch_add(sb, Ordering::Relaxed);
            self.spill_files.fetch_add(sf, Ordering::Relaxed);
        }
    }

    fn poll_next_action(&self) -> exn::Result<NextAction, ExecError> {
        let mut guard = self.inbox.inner.lock();
        {
            if self.cancelled.load(Ordering::Acquire) {
                exn::bail!(ExecError::cancelled("Worker job cancelled"));
            }
            // Recheck under the same lock used to claim an entry and finish a
            // decode. Drain its ready batches before sharing the window again.
            if let Some(batch) = self.ready.lock().pop_front() {
                return Ok(NextAction::Ready(batch));
            }
            if self.in_flight_decodes.load(Ordering::Acquire)
                >= crate::distributed::shuffle::decode_windows(self.pool.limit_bytes())
            {
                if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                    exn::bail!(ExecError::cancelled(
                        "Query deadline expired while waiting for shuffle"
                    ));
                }
                return Ok(NextAction::Pending);
            }
            let jobs = &mut guard.jobs;
            let mut chosen = NextAction::Eof;
            let mut should_wait = false;

            if let Some(ex) = jobs
                .get_mut(&self.job_id)
                .and_then(|job| job.exchanges.get_mut(&self.exchange_id))
            {
                for bid in ex.candidate_buckets(self.bucket_ids.as_deref()) {
                    let Some(bq) = ex.buckets.get_mut(&bid) else {
                        continue;
                    };
                    self.flush_bucket_spill_stats(bq);
                    if let Some(first) = bq.entries.front() {
                        if !first.ready() {
                            should_wait = true;
                            continue;
                        }
                        let entry = bq.entries.pop_front().expect("front checked");
                        self.in_flight_decodes.fetch_add(1, Ordering::AcqRel);
                        chosen = NextAction::Chunk(entry);
                        should_wait = false;
                        break;
                    }
                }
                if matches!(chosen, NextAction::Eof)
                    && ex.streaming_open
                    && !ex.consumer_closed
                    && ex.finished_producers.len() < usize::from(ex.expected_producers)
                {
                    if self.in_flight_decodes.load(Ordering::Acquire) == 0
                        && ex.input_peer.is_some()
                        && ex.waiting_input.is_none()
                    {
                        ex.waiting_input = Some((fastant::Instant::now(), self.bucket_ids.clone()));
                    }
                    should_wait = true;
                }
            }

            if matches!(chosen, NextAction::Eof) {
                if let Some(batch) = self.ready.lock().pop_front() {
                    chosen = NextAction::Ready(batch);
                    should_wait = false;
                } else if self.in_flight_decodes.load(Ordering::Acquire) > 0 {
                    should_wait = true;
                }
            }
            if !should_wait {
                return Ok(chosen);
            }
            if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                exn::bail!(ExecError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Query deadline expired while waiting for shuffle"
                ));
            }
            Ok(NextAction::Pending)
        }
    }
}

impl ExchangeBatchStream for ConsumingInboxStream {
    fn input_signal(&self) -> Option<&Arc<crate::pool::DriverSignal>> {
        Some(&self.inbox.cv.drivers)
    }

    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        loop {
            if let std::task::Poll::Ready(next) = self.poll_batch()? {
                return Ok(next);
            }
            let _upstream = goose_ir::task_path::wait(goose_ir::task_path::Wait::Input);
            self.inbox.cv.wait_for(
                &mut self.inbox.inner.lock(),
                std::time::Duration::from_millis(2),
            );
        }
    }

    fn poll_batch(&self) -> exn::Result<std::task::Poll<Option<RowVector>>, ExecError> {
        loop {
            if self.cancelled.load(Ordering::Acquire) {
                exn::bail!(ExecError::cancelled("Worker job cancelled"));
            }
            if let Some(batch) = self.ready.lock().pop_front() {
                return Ok(std::task::Poll::Ready(Some(batch.into_batch())));
            }
            if self.finished_eof.load(Ordering::Acquire)
                && self.in_flight_decodes.load(Ordering::Acquire) == 0
                && self.ready.lock().is_empty()
            {
                return Ok(std::task::Poll::Ready(None));
            }
            match self.poll_next_action()? {
                NextAction::Pending => return Ok(std::task::Poll::Pending),
                NextAction::Eof => {
                    self.finished_eof.store(true, Ordering::Release);
                    return Ok(std::task::Poll::Ready(None));
                }
                NextAction::Ready(batch) => {
                    return Ok(std::task::Poll::Ready(Some(batch.into_batch())));
                }
                NextAction::Chunk(entry) => {
                    let decode_guard = InFlightDecodeGuard(self);
                    let mut decoded = entry.decode(&self.pool, &self.cancelled)?;
                    if self.cancelled.load(Ordering::Acquire) {
                        exn::bail!(ExecError::cancelled("Worker job cancelled"));
                    }
                    if let Some(first) = decoded.pop_front() {
                        if !decoded.is_empty() {
                            self.ready.lock().extend(decoded);
                        }
                        drop(decode_guard);
                        return Ok(std::task::Poll::Ready(Some(first.into_batch())));
                    }
                }
            }
        }
    }

    fn take_spill_stats(&self) -> (u64, u64) {
        (
            self.spilled_bytes.swap(0, Ordering::Relaxed),
            self.spill_files.swap(0, Ordering::Relaxed),
        )
    }
}

pub(super) struct SharedCursor {
    pub(super) entries: VecDeque<Entry>,
    pub(super) ready: VecDeque<ReadyBatch>,
    // Entries are decoded outside the cursor lock, possibly by several callers at once.
    // Their batches join `ready` in entry order, so concurrent decoding never reorders input.
    pub(super) claimed: u64,
    pub(super) published: u64,
    pub(super) decoded: BTreeMap<u64, VecDeque<ReadyBatch>>,
}

pub(super) struct SharedInboxStream {
    pub(super) pool: Arc<MemoryPool>,
    pub(super) cancelled: Arc<AtomicBool>,
    pub(super) state: Mutex<SharedCursor>,
    pub(super) advanced: Condvar,
    pub(super) spilled_bytes: AtomicU64,
    pub(super) spill_files: AtomicU64,
}

impl ExchangeBatchStream for SharedInboxStream {
    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        let mut cur = self.state.lock();
        loop {
            if self.cancelled.load(Ordering::Acquire) {
                return Err(exn::Exn::new(ExecError::cancelled("Worker job cancelled")));
            }
            if let Some(batch) = cur.ready.pop_front() {
                return Ok(Some(batch.into_batch()));
            }
            let Some(entry) = cur.entries.pop_front() else {
                if cur.published == cur.claimed {
                    return Ok(None);
                }
                // An earlier entry is still decoding on another caller; its rows precede EOF.
                if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                    exn::bail!(ExecError::cancelled(
                        "Query deadline expired while waiting for shuffle"
                    ));
                }
                let _upstream = goose_ir::task_path::wait(goose_ir::task_path::Wait::Input);
                self.advanced
                    .wait_for(&mut cur, std::time::Duration::from_millis(2));
                continue;
            };
            let seq = cur.claimed;
            cur.claimed += 1;
            // Memory arbitration may spill another driver's state, so never hold the cursor.
            let decoded = parking_lot::MutexGuard::unlocked(&mut cur, || {
                entry.decode(&self.pool, &self.cancelled)
            });
            // A failed entry publishes nothing so later entries and waiters still advance;
            // the error fails the query.
            let (batches, result) = match decoded {
                Ok(batches) => (batches, Ok(())),
                Err(error) => (VecDeque::new(), Err(error)),
            };
            let SharedCursor {
                ready,
                published,
                decoded,
                ..
            } = &mut *cur;
            decoded.insert(seq, batches);
            while let Some(batches) = decoded.remove(published) {
                ready.extend(batches);
                *published += 1;
            }
            self.advanced.notify_all();
            result?;
        }
    }

    fn take_spill_stats(&self) -> (u64, u64) {
        (
            self.spilled_bytes.swap(0, Ordering::Relaxed),
            self.spill_files.swap(0, Ordering::Relaxed),
        )
    }
}
