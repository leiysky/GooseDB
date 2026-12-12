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

use std::cell::RefCell;
use std::collections::VecDeque;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

mod cpu;
pub use cpu::NO_FLOW_OP;
pub use cpu::QueryCpuScope;
pub use cpu::ThreadCpuSnapshot;
pub use cpu::ThreadFlowOpGuard;
pub use cpu::current_thread_flow_op;
pub use cpu::enter_thread_flow_op;
mod read_limits;
mod work;
use read_limits::ReadAdmission;
pub use read_limits::ReadLimits;
pub use work::FooterReads;
pub use work::FragmentReads;
pub use work::ScanInventory;
pub use work::ScanOccurrences;
pub use work::ScanPass;
pub use work::ShardSnapshot;
pub use work::WorkerScanSnapshot;

use crate::IoError;

/// Shared charge for decompressed bytes produced by all drivers in one query.
#[derive(Clone, Default)]
pub struct ScanByteBudget(
    Option<Arc<ScanBudgetState>>,
    Option<Arc<ScanProgress>>,
    Option<RemoteScanCharge>,
    Option<Arc<work::ShardAttempt>>,
);

/// Debits the coordinator's ledger before a distributed reader accepts bytes.
pub type RemoteScanCharge = Arc<dyn Fn(usize) -> Result<(), IoError> + Send + Sync>;

impl std::fmt::Debug for ScanByteBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanByteBudget")
            .field("remaining", &self.remaining())
            .field("remote", &self.2.is_some())
            .finish_non_exhaustive()
    }
}

/// A completed RPC for one fixed logical fragment. Shard i of n owns scan indices i, i+n, ...
#[derive(Debug, Clone)]
pub struct FragmentAttempt {
    pub stage: u64,
    pub shard: usize,
    pub width: usize,
    pub attempt: u64,
    pub worker: String,
    pub replay: bool,
    pub committed: bool,
    pub scanned_splits: u64,
    pub output_chunks: u64,
}

#[derive(Debug, Default)]
struct ScanProgress {
    cpu: Arc<Mutex<cpu::CpuState>>,
    cancelled: Option<Arc<AtomicBool>>,
    read_admission: std::sync::OnceLock<ReadAdmission>,
    attempts: Mutex<VecDeque<FragmentAttempt>>,
    work: Mutex<work::ScanWork>,
    completed_scan_bytes: AtomicU64,
    distributed_execution_id: AtomicU64,
    stages: AtomicU64,
    finished_stages: AtomicU64,
    spilled: AtomicU64,
    planned: AtomicU64,
    completed: AtomicU64,
    rows: AtomicU64,
    bytes: AtomicU64,
    prefetch_resident_bytes: AtomicU64,
    s3_bytes_read: AtomicU64,
    coordinator_footers: work::FooterCounters,
}

impl ScanProgress {
    fn counters(&self) -> [&AtomicU64; 9] {
        [
            &self.distributed_execution_id,
            &self.stages,
            &self.finished_stages,
            &self.spilled,
            &self.planned,
            &self.completed,
            &self.rows,
            &self.bytes,
            &self.completed_scan_bytes,
        ]
    }
}

/// Accounting at a statement boundary within a possibly multi-statement job.
pub struct ScanCheckpoint {
    charged: u64,
    work: work::ScanWork,
    counters: [u64; 9],
    attempts: Vec<FragmentAttempt>,
}

#[derive(Debug)]
struct ScanBudgetState {
    used: AtomicU64,
    limit: u64,
}

thread_local! {
    static CURRENT: RefCell<Option<ScanByteBudget>> = const { RefCell::new(None) };
}

pub struct ScanBudgetScope(Option<ScanByteBudget>, PhantomData<*mut ()>);

impl Drop for ScanBudgetScope {
    fn drop(&mut self) {
        CURRENT.replace(self.0.take());
    }
}

/// Marks a scheduled execution stage finished when its handler unwinds.
pub struct ExecutionStage(Option<Arc<ScanProgress>>);
impl Drop for ExecutionStage {
    fn drop(&mut self) {
        if let Some(p) = &self.0 {
            p.finished_stages.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl ScanByteBudget {
    /// Correlates coordinator job progress with grants and attempts on remote workers.
    pub fn set_distributed_execution_id(&self, id: u64) {
        if let Some(progress) = &self.1 {
            progress
                .distributed_execution_id
                .store(id, Ordering::Relaxed);
        }
    }

    pub fn distributed_execution_id(&self) -> Option<u64> {
        self.1
            .as_ref()
            .map(|p| p.distributed_execution_id.load(Ordering::Relaxed))
            .filter(|&id| id != 0)
    }

    pub fn record_fragment(&self, attempt: FragmentAttempt) {
        if let Some(progress) = &self.1 {
            let mut entries = progress.attempts.lock().expect("fragment accounting lock");
            if entries.len() == 1024 {
                entries.pop_front();
            }
            entries.push_back(attempt);
        }
    }

    pub fn fragment_attempts(&self) -> Vec<FragmentAttempt> {
        self.1.as_ref().map_or_else(Vec::new, |p| {
            p.attempts
                .lock()
                .expect("fragment accounting lock")
                .iter()
                .cloned()
                .collect()
        })
    }

    pub fn enter_stage(&self) -> ExecutionStage {
        if let Some(p) = &self.1 {
            p.stages.fetch_add(1, Ordering::Relaxed);
        }
        ExecutionStage(self.1.clone())
    }

    /// Current one-based stage, stages discovered so far, and physical spill bytes written.
    pub fn stage_progress(&self) -> (u64, u64, u64) {
        self.1.as_ref().map_or((0, 0, 0), |p| {
            let completed = p.finished_stages.load(Ordering::Relaxed);
            let total = p.stages.load(Ordering::Relaxed);
            (
                completed.saturating_add(1).min(total),
                total,
                p.spilled.load(Ordering::Relaxed),
            )
        })
    }

    pub fn observe_spill(&self, bytes: u64) {
        if let Some(p) = &self.1 {
            p.spilled.update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                v.saturating_add(bytes)
            });
        }
    }

    #[inline]
    pub fn is_tracked(&self) -> bool {
        self.1.is_some()
    }

    #[inline]
    pub fn add_prefetch_bytes(&self, bytes: u64) {
        if bytes != 0
            && let Some(p) = &self.1
        {
            p.prefetch_resident_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn sub_prefetch_bytes(&self, bytes: u64) {
        if bytes != 0
            && let Some(p) = &self.1
        {
            p.prefetch_resident_bytes
                .update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_sub(bytes)
                });
        }
    }

    #[inline]
    pub fn prefetch_resident_bytes(&self) -> u64 {
        self.1
            .as_ref()
            .map_or(0, |p| p.prefetch_resident_bytes.load(Ordering::Relaxed))
    }

    #[inline]
    pub fn observe_s3_read(&self, bytes: u64) {
        if bytes != 0
            && let Some(p) = &self.1
        {
            p.s3_bytes_read.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn s3_bytes_read(&self) -> u64 {
        self.1
            .as_ref()
            .map_or(0, |p| p.s3_bytes_read.load(Ordering::Relaxed))
    }

    /// Cumulative split, row, byte and spill counters reported by one remote stage attempt.
    pub fn worker_progress(&self) -> [u64; 4] {
        let (_, done, rows, bytes) = self.progress().unwrap_or_default();
        [done, rows, bytes, self.stage_progress().2]
    }

    pub fn merge_worker_progress(&self, previous: &mut [u64; 4], sample: [u64; 4]) {
        if let Some(p) = &self.1 {
            for ((counter, last), value) in [&p.completed, &p.rows, &p.bytes, &p.spilled]
                .into_iter()
                .zip(previous)
                .zip(sample)
            {
                let delta = value.saturating_sub(*last);
                counter.update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_add(delta)
                });
                *last = (*last).max(value);
            }
        }
    }

    /// Remove an abandoned stage attempt before its claimed splits are reassigned.
    pub fn discard_worker_progress(&self, sample: [u64; 4]) {
        if let Some(p) = &self.1 {
            for (counter, value) in [&p.completed, &p.rows, &p.bytes, &p.spilled]
                .into_iter()
                .zip(sample)
            {
                counter.update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_sub(value)
                });
            }
        }
    }

    pub fn merge_static_snapshot(
        &self,
        prior: &mut [u64; 5],
        execution: u64,
        snapshot: &WorkerScanSnapshot,
    ) {
        let mut sample = snapshot.counters;
        self.merge_shards(execution, &snapshot.shards);
        let Some(p) = &self.1 else {
            return;
        };
        sample[0] = sample[0].min(sample[4]);
        p.planned.update(Ordering::Relaxed, Ordering::Relaxed, |v| {
            v.saturating_add(sample[4].saturating_sub(prior[4]))
        });
        prior[4] = prior[4].max(sample[4]);
        self.merge_worker_progress(
            (&mut prior[..4]).try_into().expect("four counters"),
            sample[..4].try_into().expect("four counters"),
        );
    }

    pub fn with_stage_limit(&self, limit: Option<u64>) -> Self {
        Self(
            Self::new(limit).0,
            self.1.clone(),
            self.2.clone(),
            self.3.clone(),
        )
    }

    pub fn new(limit: Option<u64>) -> Self {
        Self(
            limit.map(|limit| {
                Arc::new(ScanBudgetState {
                    used: AtomicU64::new(0),
                    limit,
                })
            }),
            None,
            None,
            None,
        )
    }

    pub fn tracked(limit: Option<u64>) -> Self {
        Self::tracked_with_cancellation(limit, None)
    }

    /// Share the execution flag with storage reads on asynchronous I/O threads.
    pub fn tracked_with_cancellation(
        limit: Option<u64>,
        cancelled: Option<Arc<AtomicBool>>,
    ) -> Self {
        let mut budget = Self::new(limit);
        budget.1 = Some(Arc::new(ScanProgress {
            cancelled,
            ..ScanProgress::default()
        }));
        budget
    }

    pub fn set_read_limits(&self, limits: ReadLimits) -> exn::Result<(), IoError> {
        if limits.is_empty() {
            return Ok(());
        }
        let progress = self
            .1
            .as_ref()
            .ok_or_else(|| IoError::invalid_sql("Read limits require a tracked query"))?;
        // A repeated OpenJob must reuse active permits, including during stage recovery.
        let current = progress
            .read_admission
            .get_or_init(|| ReadAdmission::new(limits.clone()));
        if current.limits != limits {
            exn::bail!(IoError::invalid_sql(
                "Conflicting limits for an active query"
            ));
        }
        Ok(())
    }

    pub fn read_limits(&self) -> Option<&ReadLimits> {
        Some(&self.1.as_ref()?.read_admission.get()?.limits)
    }

    pub fn read_limiters(
        &self,
        store: &str,
    ) -> [Option<Arc<crate::io_scheduler::WeightedIoLimiter>>; 2] {
        self.1
            .as_ref()
            .and_then(|p| p.read_admission.get())
            .map_or_else(Default::default, |a| a.for_store(store))
    }

    pub fn read_cancellation(&self) -> Option<&AtomicBool> {
        self.1.as_ref()?.cancelled.as_deref()
    }

    /// Uses this observer with the entered caller's shared byte limit.
    pub fn with_ambient_limit(&self) -> Self {
        let ambient = Self::current();
        Self(
            ambient.0.or_else(|| self.0.clone()),
            self.1.clone(),
            ambient.2.or_else(|| self.2.clone()),
            self.3.clone(),
        )
    }

    /// Capture the completed statements in this query before starting another one.
    pub fn checkpoint(&self) -> ScanCheckpoint {
        ScanCheckpoint {
            work: self.1.as_ref().map_or_else(Default::default, |p| {
                p.work.lock().expect("query scan work").checkpoint()
            }),
            charged: self.charged_bytes().unwrap_or_default(),
            counters: self
                .1
                .as_ref()
                .map_or([0; 9], |p| p.counters().map(|c| c.load(Ordering::Relaxed))),
            attempts: self.fragment_attempts(),
        }
    }

    /// Restore the statement boundary after the failed attempt and its workers have stopped.
    pub fn restore_checkpoint(&self, checkpoint: &ScanCheckpoint) {
        if let Some(state) = &self.0 {
            state.used.store(checkpoint.charged, Ordering::Relaxed);
        }
        if let Some(progress) = &self.1 {
            *progress.work.lock().expect("query scan work") = checkpoint.work.checkpoint();
            *progress.attempts.lock().expect("fragment accounting lock") =
                checkpoint.attempts.iter().cloned().collect();
            for (counter, value) in progress.counters().into_iter().zip(checkpoint.counters) {
                counter.store(value, Ordering::Relaxed);
            }
        }
    }

    /// Starts a new progress interval, preserving the caller's query-wide scan charge.
    pub fn reset_progress(&self) {
        if let Some(progress) = &self.1 {
            *progress.work.lock().expect("query scan work") = Default::default();
            progress
                .attempts
                .lock()
                .expect("fragment accounting lock")
                .clear();
            for counter in progress.counters() {
                counter.store(0, Ordering::Relaxed);
            }
        }
    }

    pub fn plan_splits(&self, count: usize) {
        if let Some(progress) = &self.1 {
            progress
                .planned
                .update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_add(count as u64)
                });
        }
    }

    pub fn finish_split(&self) {
        if let Some(progress) = &self.1 {
            progress
                .completed
                .update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_add(1)
                });
        }
    }

    pub fn observe_scan(&self, rows: usize, bytes: usize) {
        if let Some(progress) = &self.1 {
            progress
                .rows
                .update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_add(rows as u64)
                });
            progress
                .bytes
                .update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_add(bytes as u64)
                });
        }
    }

    pub fn progress(&self) -> Option<(u64, u64, u64, u64)> {
        self.1.as_ref().map(|p| {
            (
                p.planned.load(Ordering::Relaxed),
                p.completed.load(Ordering::Relaxed),
                p.rows.load(Ordering::Relaxed),
                p.bytes.load(Ordering::Relaxed),
            )
        })
    }

    pub fn enter(&self) -> ScanBudgetScope {
        ScanBudgetScope(CURRENT.replace(Some(self.clone())), PhantomData)
    }

    pub fn current() -> Self {
        Self::current_entered().unwrap_or_default()
    }

    /// Returns the entered budget, including an explicitly unlimited query scope.
    pub fn current_entered() -> Option<Self> {
        CURRENT.with_borrow(Clone::clone)
    }

    /// Reader charges accepted by the finite byte ledger, including partially completed scans.
    pub fn charged_bytes(&self) -> Option<u64> {
        self.0
            .as_ref()
            .map(|state| state.used.load(Ordering::Relaxed))
    }

    pub fn remaining(&self) -> Option<u64> {
        self.0
            .as_ref()
            .map(|state| state.limit - state.used.load(Ordering::Relaxed))
    }

    pub fn with_remote_charge(mut self, charge: Option<RemoteScanCharge>) -> Self {
        self.2 = charge;
        self
    }

    pub fn charge(&self, bytes: usize) -> Result<(), IoError> {
        if bytes > 0
            && let Some(remote) = &self.2
        {
            remote(bytes)?;
        }
        let Some(state) = &self.0 else {
            return Ok(());
        };
        state
            .used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes as u64)
                    .filter(|total| *total <= state.limit)
            })
            .map_err(|_| {
                IoError::invalid_sql(format!(
                    "Decompressed scan exceeds max_scan_bytes {}",
                    state.limit
                ))
            })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn physical_reads_are_scoped_to_one_fragment_attempt() {
        let job = ScanByteBudget::tracked(None);
        let first = job.clone().with_scan_shard(1, 3, 0, 2);
        let other = job.clone().with_scan_shard(1, 3, 1, 2);
        let replay = job.clone().with_scan_shard(1, 3, 0, 2);
        first.clone().observe_remote_get(256, 10);
        first.observe_remote_get(128, 4);
        first.observe_parquet_footer(100, 64);
        let before = job.coordinator_footers();
        job.with_stage_limit(None).observe_parquet_footer(20, 64);
        assert_eq!(
            job.coordinator_footers().since(before),
            FooterReads {
                opens: 1,
                ranges: 1,
                bytes: 64
            }
        );
        assert_eq!(
            job.coordinator_footers().since(job.coordinator_footers()),
            FooterReads::default()
        );
        other.observe_remote_stat(82);
        assert_eq!(
            first.fragment_reads(),
            FragmentReads {
                get_requests: 2,
                get_bytes: 384,
                get_ns: 14,
                parquet_footers: FooterReads {
                    opens: 1,
                    ranges: 2,
                    bytes: 100
                },
                ..Default::default()
            }
        );
        assert_eq!(other.fragment_reads().stat_requests, 1);
        assert_eq!(other.fragment_reads().stat_ns, 82);
        assert_eq!(other.fragment_reads().get_bytes, 0);
        assert_eq!(replay.fragment_reads(), FragmentReads::default());
        assert_eq!(job.fragment_reads(), FragmentReads::default());
    }

    #[test]
    fn replay_on_another_worker_and_out_of_order_polls_do_not_repeat_scan_work() {
        let coordinator = ScanByteBudget::tracked(None);
        let checkpoint = coordinator.checkpoint();
        let worker = ScanByteBudget::tracked(None);
        let original = worker.clone().with_scan_shard(43, 3, 1, 2);
        original.complete_scan_range(60);
        original.register_scan_ranges(|| Some(100));
        let old_sample = worker.worker_snapshot();
        let mut first_poll = [0; 5];
        let mut second_poll = [0; 5];
        coordinator.register_scan_plan(|| Some(1));
        coordinator.merge_static_snapshot(&mut first_poll, 43, &old_sample);
        let second_worker = ScanByteBudget::tracked(None);
        let replay = second_worker.clone().with_scan_shard(43, 3, 1, 2);
        replay.register_scan_ranges(|| Some(100));
        replay.complete_scan_range(45);
        let another = second_worker.clone().with_scan_shard(43, 3, 0, 2);
        another.register_scan_ranges(|| Some(15));
        another.complete_scan_range(10);
        coordinator.merge_static_snapshot(&mut second_poll, 43, &second_worker.worker_snapshot());
        assert_eq!(coordinator.scan_bytes(), (70, Some(115)));
        replay.complete_scan_range(55);
        coordinator.merge_static_snapshot(&mut second_poll, 43, &second_worker.worker_snapshot());
        coordinator.merge_static_snapshot(&mut first_poll, 43, &old_sample);
        assert_eq!(coordinator.scan_bytes().0, 110);
        coordinator.restore_checkpoint(&checkpoint);
        assert_eq!(coordinator.scan_bytes().0, 0);
    }

    #[test]
    fn whole_plan_size_survives_late_scans_replayed_builds_and_checkpoint_restore() {
        let budget = ScanByteBudget::tracked(None);
        budget.register_scan_inventory(|| Some((3, Some(600))));
        let checkpoint = budget.checkpoint();
        let scans = ScanOccurrences::default();
        // The first input is reopened before the third input even starts.
        for (id, size, expected) in [(0, 100, 100), (1, 200, 300), (0, 100, 300), (2, 300, 600)] {
            let pass = scans.open(id, &budget, || Some(size));
            pass.complete(&budget, size);
            assert_eq!(budget.scan_bytes(), (expected, Some(600)));
        }
        budget.restore_checkpoint(&checkpoint);
        assert_eq!(budget.scan_bytes(), (0, Some(600)));
        budget.register_scan_plan(|| None);
        assert_eq!(budget.scan_bytes().1, None);
    }

    #[test]
    fn retry_preserves_prior_statements_and_reclaims_failed_attempt_charges() {
        let budget = ScanByteBudget::tracked(Some(100));
        budget.charge(25).unwrap();
        budget.observe_scan(1, 25);
        drop(budget.enter_stage());
        let completed = budget.checkpoint();
        budget.charge(70).unwrap();
        budget.observe_scan(4, 70);
        drop(budget.enter_stage());
        budget.restore_checkpoint(&completed);
        assert_eq!(budget.progress(), Some((0, 0, 1, 25)));
        assert_eq!(budget.stage_progress().1, 1);
        assert_eq!(budget.remaining(), Some(75));
        budget.charge(75).unwrap();
        assert!(budget.charge(1).is_err());
    }
}
