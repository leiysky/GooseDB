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

//! CPU time charged to a query, including drivers still executing at poll time.
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;

use goose_ir::ThreadCpuClock;

use super::ScanByteBudget;

/// Sentinel value indicating no active flow-plan operator on the current thread.
pub const NO_FLOW_OP: u32 = 0;

/// Cache-line-padded per-thread active flow operator slot.
///
/// Written exclusively by its owning OS thread via relaxed atomics when flow sampling is active,
/// and read periodically by the background flow-sampling thread.
#[repr(align(64))]
#[derive(Debug, Default)]
struct ThreadFlowSlot {
    active_op: AtomicU32,
    last_op: AtomicU32,
}

/// Per-thread CPU and active-operator snapshot captured from a query's live CPU ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadCpuSnapshot {
    pub id: String,
    pub cpu_ns: u64,
    pub active: bool,
    /// 0-based flow plan node index currently executing on this thread, if any.
    pub active_op: Option<u32>,
    /// Most recent 0-based flow plan node index observed on this thread in this query, if any.
    pub last_op: Option<u32>,
}

#[derive(Debug)]
struct ThreadCpuEntry {
    retired_ns: u64,
    active_count: usize,
    slot: Arc<ThreadFlowSlot>,
}

#[derive(Default, Debug)]
pub(super) struct CpuState {
    retired_ns: u64,
    supported: bool,
    capacity: u64,
    active: BTreeMap<u64, (ThreadCpuClock, u64, Arc<str>)>,
    threads: BTreeMap<Arc<str>, ThreadCpuEntry>,
    next: u64,
    workers: Option<BTreeMap<String, WorkerCpu>>,
}

#[derive(Debug, Default)]
struct WorkerCpu {
    last: Option<(u64, u64)>,
    available: bool,
}

type Ledger = Arc<Mutex<CpuState>>;
thread_local! {
    static ACTIVE: RefCell<Option<(Ledger, u64)>> = const { RefCell::new(None) };
    static THREAD_INFO: (Arc<str>, Arc<ThreadFlowSlot>) = {
        let label = std::thread::current()
            .name()
            .filter(|name| !name.is_empty())
            .unwrap_or("main")
            .to_owned();
        (Arc::from(label), Arc::new(ThreadFlowSlot::default()))
    };
}

fn current_thread_info() -> (Arc<str>, Arc<ThreadFlowSlot>) {
    THREAD_INFO.with(|(label, slot)| (Arc::clone(label), Arc::clone(slot)))
}

/// RAII guard restoring the previous active flow operator on the current thread.
pub struct ThreadFlowOpGuard {
    prev: u32,
    active: bool,
    _nosend: std::marker::PhantomData<*mut ()>,
}

impl Drop for ThreadFlowOpGuard {
    #[inline]
    fn drop(&mut self) {
        if self.active {
            THREAD_INFO.with(|(_, slot)| {
                slot.active_op.store(self.prev, Ordering::Relaxed);
            });
        }
    }
}

/// Set the current thread's active flow operator encoding (`0` = none, `idx + 1` = node `idx`).
#[inline]
pub fn enter_thread_flow_op(encoded_op: u32) -> ThreadFlowOpGuard {
    if encoded_op == NO_FLOW_OP {
        return ThreadFlowOpGuard {
            prev: NO_FLOW_OP,
            active: false,
            _nosend: std::marker::PhantomData,
        };
    }
    let prev = THREAD_INFO.with(|(_, slot)| {
        let prev = slot.active_op.load(Ordering::Relaxed);
        slot.active_op.store(encoded_op, Ordering::Relaxed);
        slot.last_op.store(encoded_op, Ordering::Relaxed);
        prev
    });
    ThreadFlowOpGuard {
        prev,
        active: true,
        _nosend: std::marker::PhantomData,
    }
}

/// Read the current thread's active flow operator encoding (`0` = none, `idx + 1` = node `idx`).
#[inline]
pub fn current_thread_flow_op() -> u32 {
    THREAD_INFO.with(|(_, slot)| slot.active_op.load(Ordering::Relaxed))
}

fn decode_flow_op(encoded: u32) -> Option<u32> {
    encoded.checked_sub(1)
}

fn begin(ledger: Ledger) -> Option<(Ledger, u64)> {
    let clock = goose_ir::GlobalContext::current().executor_thread_clock()?;
    let start = clock.nanos()?;
    let (label, slot) = current_thread_info();
    if slot.active_op.load(Ordering::Relaxed) == NO_FLOW_OP {
        slot.last_op.store(NO_FLOW_OP, Ordering::Relaxed);
    }
    let mut state = ledger.lock().expect("CPU ledger");
    let id = state.next;
    state.next += 1;
    state.supported = true;
    state.active.insert(id, (clock, start, Arc::clone(&label)));
    let entry = state
        .threads
        .entry(label)
        .or_insert_with(|| ThreadCpuEntry {
            retired_ns: 0,
            active_count: 0,
            slot,
        });
    entry.active_count += 1;
    drop(state);
    Some((ledger, id))
}

fn finish((ledger, id): (Ledger, u64)) -> Ledger {
    let mut state = ledger.lock().expect("CPU ledger");
    if let Some((clock, start, label)) = state.active.remove(&id) {
        let delta = clock.nanos().map(|end| end.saturating_sub(start));
        if let Some(delta) = delta {
            state.retired_ns = state.retired_ns.saturating_add(delta);
        }
        if let Some(entry) = state.threads.get_mut(&label) {
            entry.active_count = entry.active_count.saturating_sub(1);
            if let Some(delta) = delta {
                entry.retired_ns = entry.retired_ns.saturating_add(delta);
            }
        }
    }
    drop(state);
    ledger
}

/// Restores the previous query when the pool executes a nested driver on this thread.
pub struct QueryCpuScope(Option<Option<Ledger>>, std::marker::PhantomData<*mut ()>);
impl Drop for QueryCpuScope {
    fn drop(&mut self) {
        if let Some(previous) = self.0.take() {
            if let Some(current) = ACTIVE.take() {
                finish(current);
            }
            ACTIVE.set(previous.and_then(begin));
        }
    }
}

impl ScanByteBudget {
    pub fn enter_query_cpu(&self) -> QueryCpuScope {
        let ledger = self.1.as_ref().map(|s| &s.cpu);
        let same = ACTIVE.with_borrow(|active| match (active, ledger) {
            (None, None) => true,
            (Some((old, _)), Some(new)) => Arc::ptr_eq(old, new),
            _ => false,
        });
        if same {
            return QueryCpuScope(None, std::marker::PhantomData);
        }
        let previous = ACTIVE.take().map(finish);
        ACTIVE.set(ledger.cloned().and_then(begin));
        QueryCpuScope(Some(previous), std::marker::PhantomData)
    }

    pub fn set_cpu_capacity(&self, capacity: usize) {
        if let Some(s) = &self.1 {
            let mut state = s.cpu.lock().expect("CPU ledger");
            state.capacity = capacity as u64;
            state.supported = goose_ir::GlobalContext::current()
                .executor_thread_clock()
                .is_some();
        }
    }

    pub fn set_cpu_workers(&self, workers: &[String]) {
        if let Some(s) = &self.1 {
            s.cpu.lock().expect("CPU ledger").workers = Some(
                workers
                    .iter()
                    .map(|k| (k.clone(), WorkerCpu::default()))
                    .collect(),
            );
        }
    }

    pub fn observe_worker_cpu(&self, addr: &str, usage: Option<(u64, u64)>) {
        let Some(s) = &self.1 else { return };
        let mut state = s.cpu.lock().expect("CPU ledger");
        if let Some(workers) = &mut state.workers {
            let sample = workers.entry(addr.to_owned()).or_default();
            sample.available = usage.is_some();
            if let Some((ns, cores)) = usage {
                sample.last = Some((sample.last.map_or(ns, |(last, _)| last.max(ns)), cores));
            }
        }
    }

    pub fn query_cpu(&self) -> Option<(u64, u64)> {
        let state = self.1.as_ref()?.cpu.lock().expect("CPU ledger");
        if let Some(workers) = &state.workers {
            if workers.is_empty() {
                return None;
            }
            return workers
                .values()
                .try_fold((0u64, 0u64), |(cpu, cap), sample| {
                    if !sample.available {
                        return None;
                    }
                    let (ns, cores) = sample.last?;
                    Some((cpu.saturating_add(ns), cap.saturating_add(cores)))
                });
        }
        if !state.supported || state.capacity == 0 {
            return None;
        }
        let cpu = state
            .active
            .values()
            .try_fold(state.retired_ns, |sum, (clock, start, _)| {
                Some(sum + clock.nanos()?.saturating_sub(*start))
            })?;
        Some((cpu, state.capacity))
    }

    pub fn query_thread_cpus(&self) -> Option<Vec<ThreadCpuSnapshot>> {
        let state = self.1.as_ref()?.cpu.lock().expect("CPU ledger");
        if state.workers.is_some() || !state.supported || state.capacity == 0 {
            return None;
        }
        let mut live_by_thread: BTreeMap<&str, u64> = BTreeMap::new();
        for (clock, start, label) in state.active.values() {
            let delta = clock.nanos()?.saturating_sub(*start);
            *live_by_thread.entry(label.as_ref()).or_insert(0) += delta;
        }
        let mut out = Vec::with_capacity(state.threads.len());
        for (label, entry) in &state.threads {
            let live = live_by_thread.get(label.as_ref()).copied().unwrap_or(0);
            let active = entry.active_count > 0;
            let active_op = active
                .then(|| decode_flow_op(entry.slot.active_op.load(Ordering::Relaxed)))
                .flatten();
            let last_op = decode_flow_op(entry.slot.last_op.load(Ordering::Relaxed));
            out.push(ThreadCpuSnapshot {
                id: label.to_string(),
                cpu_ns: entry.retired_ns.saturating_add(live),
                active,
                active_op,
                last_op,
            });
        }
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cumulative_worker_cpu_requires_all_allocated_workers() {
        let query = ScanByteBudget::tracked(None);
        query.set_cpu_workers(&["worker-a".into(), "worker-b".into()]);
        query.observe_worker_cpu("worker-a", Some((20, 4)));
        assert_eq!(query.query_cpu(), None);
        query.observe_worker_cpu("worker-b", Some((7, 2)));
        query.observe_worker_cpu("worker-a", Some((10, 4)));
        assert_eq!(query.query_cpu(), Some((27, 6)));
        query.observe_worker_cpu("worker-a", None);
        assert_eq!(query.query_cpu(), None);
        query.observe_worker_cpu("worker-a", Some((15, 4)));
        query.observe_worker_cpu("worker-b", Some((30, 2)));
        assert_eq!(query.query_cpu(), Some((50, 6)));
    }

    #[cfg(any(
        target_os = "macos",
        all(target_os = "linux", target_pointer_width = "64")
    ))]
    #[test]
    fn long_running_executor_is_visible_and_isolated_before_it_returns() {
        let query = ScanByteBudget::tracked(None);
        let other = ScanByteBudget::tracked(None);
        query.set_cpu_capacity(1);
        other.set_cpu_capacity(1);
        let (ready, sample) = std::sync::mpsc::sync_channel(0);
        let (advance, next) = std::sync::mpsc::sync_channel(0);
        std::thread::scope(|scope| {
            let task_query = &query;
            scope.spawn(move || {
                let _running = task_query.enter_query_cpu();
                let clock = goose_ir::GlobalContext::current()
                    .executor_thread_clock()
                    .unwrap();
                for _ in 0..3 {
                    let start = clock.nanos().unwrap();
                    while clock.nanos().unwrap() - start < 1_000_000 {
                        std::hint::spin_loop();
                    }
                    ready.send(()).unwrap();
                    next.recv().unwrap();
                }
            });
            let mut prior = 0;
            for _ in 0..3 {
                sample.recv().unwrap();
                let (now, capacity) = query.query_cpu().unwrap();
                assert!(now > prior);
                assert_eq!(capacity, 1);
                assert_eq!(other.query_cpu(), Some((0, 1)));
                prior = now;
                advance.send(()).unwrap();
            }
        });
    }

    #[cfg(any(
        target_os = "macos",
        all(target_os = "linux", target_pointer_width = "64")
    ))]
    #[test]
    fn per_thread_cpu_snapshots_track_active_op_and_reconcile_with_query_total() {
        let query = ScanByteBudget::tracked(None);
        query.set_cpu_capacity(2);
        let (ready, sample) = std::sync::mpsc::sync_channel(0);
        let (advance, next) = std::sync::mpsc::sync_channel(0);
        std::thread::scope(|scope| {
            let task_query = &query;
            std::thread::Builder::new()
                .name("goose-worker-0".into())
                .spawn_scoped(scope, move || {
                    let _running = task_query.enter_query_cpu();
                    let _op = enter_thread_flow_op(13); // 0-based node idx 12 ("n12")
                    let clock = goose_ir::GlobalContext::current()
                        .executor_thread_clock()
                        .unwrap();
                    let start = clock.nanos().unwrap();
                    while clock.nanos().unwrap() - start < 2_000_000 {
                        std::hint::spin_loop();
                    }
                    ready.send(()).unwrap();
                    next.recv().unwrap();
                })
                .unwrap();

            sample.recv().unwrap();
            let threads = query.query_thread_cpus().unwrap();
            let (total_ns, cap) = query.query_cpu().unwrap();
            assert_eq!(cap, 2);
            let worker = threads.iter().find(|t| t.id == "goose-worker-0").unwrap();
            assert!(worker.active);
            assert_eq!(worker.active_op, Some(12));
            assert_eq!(worker.last_op, Some(12));
            assert!(worker.cpu_ns >= 1_500_000);
            let sum_ns: u64 = threads.iter().map(|t| t.cpu_ns).sum();
            assert!(sum_ns >= worker.cpu_ns && total_ns.abs_diff(sum_ns) < 5_000_000);
            advance.send(()).unwrap();
        });

        let after = query.query_thread_cpus().unwrap();
        let worker = after.iter().find(|t| t.id == "goose-worker-0").unwrap();
        assert!(!worker.active);
        assert_eq!(worker.active_op, None);
        assert!(worker.cpu_ns >= 1_500_000);
        let (total_ns, _) = query.query_cpu().unwrap();
        let sum_ns: u64 = after.iter().map(|t| t.cpu_ns).sum();
        assert_eq!(sum_ns, total_ns);
    }
}
