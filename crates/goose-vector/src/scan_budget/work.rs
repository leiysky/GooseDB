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

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use super::ScanByteBudget;

/// A scan contributes once even when pruning leaves no ranges for this shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanInventory {
    pub scans: u64,
    pub bytes: Option<u64>,
}

impl Default for ScanInventory {
    fn default() -> Self {
        Self {
            scans: 0,
            bytes: Some(0),
        }
    }
}

impl ScanInventory {
    fn add(&mut self, bytes: Option<u64>) {
        self.scans += 1;
        self.bytes = self.bytes.zip(bytes).and_then(|(a, b)| a.checked_add(b));
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ShardSnapshot {
    pub stage: u64,
    pub shard: u64,
    pub width: u64,
    pub plan: ScanInventory,
    pub completed: u64,
}

#[derive(Debug, Clone, Default)]
pub struct WorkerScanSnapshot {
    pub cpu: Option<(u64, u64)>,
    pub counters: [u64; 5],
    pub shards: Vec<ShardSnapshot>,
    pub mem_bytes: u64,
    pub live_disk_bytes: u64,
    pub s3_bytes_read: u64,
    pub prefetch_bytes: u64,
}

#[derive(Debug)]
struct Shard {
    width: u64,
    plan: Mutex<ScanInventory>,
    completed: AtomicU64,
}

impl Shard {
    fn merge_plan(&self, source: ScanInventory) {
        let mut plan = self.plan.lock().expect("scan inventory");
        if source.scans > plan.scans {
            *plan = source;
        }
    }

    fn snapshot(&self, stage: u64, shard: u64) -> ShardSnapshot {
        ShardSnapshot {
            stage,
            shard,
            width: self.width,
            plan: *self.plan.lock().expect("scan inventory"),
            completed: self.completed.load(Ordering::Relaxed),
        }
    }
}

/// Completed object-store footer fetches, including cache hits. A second
/// range supplies only the prefix missing from the initial tail.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FooterReads {
    pub opens: u64,
    pub ranges: u64,
    pub bytes: u64,
}

impl FooterReads {
    pub fn since(self, start: Self) -> Self {
        Self {
            opens: self.opens.saturating_sub(start.opens),
            ranges: self.ranges.saturating_sub(start.ranges),
            bytes: self.bytes.saturating_sub(start.bytes),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct FooterCounters {
    opens: AtomicU64,
    ranges: AtomicU64,
    bytes: AtomicU64,
}

impl FooterCounters {
    fn snapshot(&self) -> FooterReads {
        FooterReads {
            opens: self.opens.load(Ordering::Relaxed),
            ranges: self.ranges.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
        }
    }
}

/// Successful storage operations observed in a worker fragment. Durations are
/// cumulative and can overlap. A retried fragment receives fresh counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FragmentReads {
    pub get_requests: u64,
    pub get_bytes: u64,
    pub get_ns: u64,
    pub stat_requests: u64,
    pub stat_ns: u64,
    pub parquet_footers: FooterReads,
}

impl FragmentReads {
    pub fn recorded(&self) -> bool {
        self.get_requests != 0 || self.stat_requests != 0 || self.parquet_footers.opens != 0
    }

    pub fn merge(&mut self, other: &Self) {
        self.get_requests = self.get_requests.saturating_add(other.get_requests);
        self.get_bytes = self.get_bytes.saturating_add(other.get_bytes);
        self.get_ns = self.get_ns.saturating_add(other.get_ns);
        self.stat_requests = self.stat_requests.saturating_add(other.stat_requests);
        self.stat_ns = self.stat_ns.saturating_add(other.stat_ns);
        let dst = &mut self.parquet_footers;
        let src = other.parquet_footers;
        dst.opens = dst.opens.saturating_add(src.opens);
        dst.ranges = dst.ranges.saturating_add(src.ranges);
        dst.bytes = dst.bytes.saturating_add(src.bytes);
    }
}

#[derive(Debug, Default)]
struct ReadCounters {
    get_requests: AtomicU64,
    get_bytes: AtomicU64,
    get_ns: AtomicU64,
    stat_requests: AtomicU64,
    stat_ns: AtomicU64,
    parquet_footers: FooterCounters,
}

#[derive(Debug)]
pub(super) struct ShardAttempt {
    current: AtomicU64,
    plan: Mutex<ScanInventory>,
    shared: Arc<Shard>,
    reads: ReadCounters,
}

/// Tracks scan occurrences within the lifetime of one physical plan on one shard.
#[derive(Debug, Default)]
pub struct ScanOccurrences(Mutex<BTreeMap<usize, Arc<AtomicU64>>>);

impl ScanOccurrences {
    pub fn open(
        &self,
        occurrence: usize,
        budget: &ScanByteBudget,
        bytes: impl FnOnce() -> Option<u64>,
    ) -> ScanPass {
        let mut scans = self.0.lock().expect("physical scan occurrences");
        let high = scans.entry(occurrence).or_insert_with(|| {
            budget.register_scan_ranges(bytes);
            Arc::default()
        });
        ScanPass {
            completed: Arc::default(),
            high: high.clone(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ScanPass {
    completed: Arc<AtomicU64>,
    high: Arc<AtomicU64>,
}

impl ScanPass {
    /// An alternative execution of the same scan, such as speculative grouping.
    pub fn replay(&self) -> Self {
        Self {
            completed: Arc::default(),
            high: self.high.clone(),
        }
    }

    pub fn complete(&self, budget: &ScanByteBudget, bytes: u64) {
        let end = self
            .completed
            .fetch_add(bytes, Ordering::Relaxed)
            .saturating_add(bytes);
        let prior = self.high.fetch_max(end, Ordering::Relaxed);
        if end > prior {
            budget.complete_scan_range(end - prior);
        }
    }
}

// A new physical execution gets a distinct ID, including fallback from pipelined to batch.
// Equivalent retries within that execution keep their stage and logical shard identifiers.
#[derive(Debug, Default)]
pub(super) struct ScanWork {
    expected: Option<Option<usize>>,
    planned_bytes: Option<u64>,
    local: ScanInventory,
    stages: BTreeMap<(u64, u64), BTreeMap<u64, Arc<Shard>>>,
}

impl ScanWork {
    fn shard(&mut self, execution: u64, stage: u64, shard: u64, width: u64) -> &Arc<Shard> {
        self.stages
            .entry((execution, stage))
            .or_default()
            .entry(shard)
            .or_insert_with(|| {
                Arc::new(Shard {
                    width,
                    plan: Mutex::default(),
                    completed: AtomicU64::default(),
                })
            })
    }

    fn merge(&mut self, execution: u64, snapshot: ShardSnapshot) {
        let shard = self.shard(execution, snapshot.stage, snapshot.shard, snapshot.width);
        shard.merge_plan(snapshot.plan);
        shard
            .completed
            .fetch_max(snapshot.completed, Ordering::Relaxed);
    }

    pub(super) fn checkpoint(&self) -> Self {
        let mut copy = Self {
            expected: self.expected,
            planned_bytes: self.planned_bytes,
            local: self.local,
            ..Self::default()
        };
        for (&(execution, stage), shards) in &self.stages {
            for (&id, shard) in shards {
                copy.merge(execution, shard.snapshot(stage, id));
            }
        }
        copy
    }

    fn totals(&self, local_done: u64) -> (u64, Option<u64>) {
        let mut done = local_done;
        let mut scans = self.local.scans;
        let mut total = self.local.bytes;
        for (&(_, stage), shards) in &self.stages {
            let mut stage_scans = None;
            let mut complete = true;
            for (&id, shard) in shards {
                let sample = shard.snapshot(stage, id);
                done = done.saturating_add(sample.completed);
                // A missing shard or a shard still planning another scan leaves the total unknown.
                if sample.width != shards.len() as u64
                    || stage_scans.is_some_and(|n| n != sample.plan.scans)
                {
                    complete = false;
                }
                stage_scans = Some(stage_scans.unwrap_or(0).max(sample.plan.scans));
                total = total
                    .zip(sample.plan.bytes)
                    .and_then(|(a, b)| a.checked_add(b));
            }
            if !complete && stage_scans.unwrap_or(0) > 0 {
                total = None;
            }
            scans = scans.saturating_add(stage_scans.unwrap_or(0));
        }
        (
            done,
            self.planned_bytes.or_else(|| {
                total.filter(|_| self.expected.flatten().is_some_and(|n| n as u64 == scans))
            }),
        )
    }
}

impl ScanByteBudget {
    pub fn tracks_progress(&self) -> bool {
        self.1.is_some()
    }

    pub fn with_scan_shard(
        mut self,
        execution: u64,
        stage: u64,
        shard: usize,
        width: usize,
    ) -> Self {
        if let Some(p) = &self.1 {
            let shared = p
                .work
                .lock()
                .expect("query scan work")
                .shard(execution, stage, shard as u64, width as u64)
                .clone();
            self.3 = Some(Arc::new(ShardAttempt {
                current: AtomicU64::default(),
                plan: Mutex::default(),
                shared,
                reads: ReadCounters::default(),
            }));
        }
        self
    }

    /// Record a completed origin read in the current physical attempt only.
    pub fn observe_remote_get(&self, bytes: u64, ns: u64) {
        if let Some(attempt) = &self.3 {
            let reads = &attempt.reads;
            reads.get_requests.fetch_add(1, Ordering::Relaxed);
            reads.get_bytes.fetch_add(bytes, Ordering::Relaxed);
            reads.get_ns.fetch_add(ns, Ordering::Relaxed);
        }
    }

    pub fn observe_remote_stat(&self, ns: u64) {
        if let Some(attempt) = &self.3 {
            attempt.reads.stat_requests.fetch_add(1, Ordering::Relaxed);
            attempt.reads.stat_ns.fetch_add(ns, Ordering::Relaxed);
        }
    }

    /// The footer includes the trailer. Bytes common to it and the tail count once.
    pub fn observe_parquet_footer(&self, footer: usize, tail: usize) {
        let counters = if let Some(attempt) = &self.3 {
            &attempt.reads.parquet_footers
        } else if let Some(progress) = &self.1 {
            &progress.coordinator_footers
        } else {
            return;
        };
        counters.opens.fetch_add(1, Ordering::Relaxed);
        counters
            .ranges
            .fetch_add(1 + u64::from(footer > tail), Ordering::Relaxed);
        counters
            .bytes
            .fetch_add(footer.max(tail) as u64, Ordering::Relaxed);
    }

    /// Unsharded reads on this server. Keep work from previous attempts,
    /// since a retry cannot undo a completed I/O operation.
    pub fn coordinator_footers(&self) -> FooterReads {
        self.1
            .as_ref()
            .map(|p| p.coordinator_footers.snapshot())
            .unwrap_or_default()
    }

    pub fn fragment_reads(&self) -> FragmentReads {
        let Some(attempt) = &self.3 else {
            return FragmentReads::default();
        };
        let reads = &attempt.reads;
        FragmentReads {
            get_requests: reads.get_requests.load(Ordering::Relaxed),
            get_bytes: reads.get_bytes.load(Ordering::Relaxed),
            get_ns: reads.get_ns.load(Ordering::Relaxed),
            stat_requests: reads.stat_requests.load(Ordering::Relaxed),
            stat_ns: reads.stat_ns.load(Ordering::Relaxed),
            parquet_footers: reads.parquet_footers.snapshot(),
        }
    }

    pub fn register_scan_plan(&self, scans: impl FnOnce() -> Option<usize>) {
        self.register_scan_inventory(|| scans().map(|count| (count, None)));
    }

    pub fn register_scan_inventory(
        &self,
        inventory: impl FnOnce() -> Option<(usize, Option<u64>)>,
    ) {
        if let Some(p) = &self.1 {
            let mut work = p.work.lock().expect("query scan work");
            // Additional statement or independently planned root: no single whole-query total.
            let plan = work.expected.is_none().then(inventory).flatten();
            work.expected = Some(plan.map(|(count, _)| count));
            work.planned_bytes = plan.and_then(|(_, bytes)| bytes);
        }
    }

    pub fn register_scan_ranges(&self, bytes: impl FnOnce() -> Option<u64>) {
        if let Some(attempt) = &self.3 {
            let mut plan = attempt.plan.lock().expect("attempt inventory");
            plan.add(bytes());
            attempt.shared.merge_plan(*plan);
        } else if let Some(p) = &self.1 {
            p.work.lock().expect("query scan work").local.add(bytes());
        }
    }

    pub fn complete_scan_range(&self, bytes: u64) {
        if let Some(attempt) = &self.3 {
            let old = attempt.current.fetch_add(bytes, Ordering::Relaxed);
            attempt
                .shared
                .completed
                .fetch_max(old.saturating_add(bytes), Ordering::Relaxed);
        } else if let Some(p) = &self.1 {
            p.completed_scan_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub fn scan_bytes(&self) -> (u64, Option<u64>) {
        self.1.as_ref().map_or((0, None), |p| {
            p.work
                .lock()
                .expect("query scan work")
                .totals(p.completed_scan_bytes.load(Ordering::Relaxed))
        })
    }

    pub fn worker_snapshot(&self) -> WorkerScanSnapshot {
        let [done, rows, bytes, spilled] = self.worker_progress();
        let shards = self.1.as_ref().map_or_else(Vec::new, |p| {
            let work = p.work.lock().expect("query scan work");
            work.stages
                .iter()
                .flat_map(|(&(_, stage), shards)| {
                    shards
                        .iter()
                        .map(move |(&id, shard)| shard.snapshot(stage, id))
                })
                .filter(|s| s.plan.scans != 0 || s.completed != 0)
                .collect()
        });
        WorkerScanSnapshot {
            cpu: self.query_cpu(),
            counters: [
                done,
                rows,
                bytes,
                spilled,
                self.progress().unwrap_or_default().0,
            ],
            shards,
            mem_bytes: 0,
            live_disk_bytes: 0,
            s3_bytes_read: self.s3_bytes_read(),
            prefetch_bytes: self.prefetch_resident_bytes(),
        }
    }

    pub(super) fn merge_shards(&self, execution: u64, shards: &[ShardSnapshot]) {
        if let Some(p) = &self.1 {
            let mut work = p.work.lock().expect("query scan work");
            for &shard in shards {
                work.merge(execution, shard);
            }
        }
    }
}
