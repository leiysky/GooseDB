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

use goose_ir::ThreadCpuClock;

use super::ScanByteBudget;

#[derive(Default, Debug)]
pub(super) struct CpuState {
    retired_ns: u64,
    supported: bool,
    capacity: u64,
    active: BTreeMap<u64, (ThreadCpuClock, u64)>,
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
}

fn begin(ledger: Ledger) -> Option<(Ledger, u64)> {
    let clock = goose_ir::GlobalContext::current().executor_thread_clock()?;
    let start = clock.nanos()?;
    let mut state = ledger.lock().expect("CPU ledger");
    let id = state.next;
    state.next += 1;
    state.supported = true;
    state.active.insert(id, (clock, start));
    drop(state);
    Some((ledger, id))
}

fn finish((ledger, id): (Ledger, u64)) -> Ledger {
    let mut state = ledger.lock().expect("CPU ledger");
    if let Some(delta) = state
        .active
        .remove(&id)
        .and_then(|(clock, start)| clock.nanos().map(|end| end.saturating_sub(start)))
    {
        state.retired_ns = state.retired_ns.saturating_add(delta);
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
            .try_fold(state.retired_ns, |sum, (clock, start)| {
                Some(sum + clock.nanos()?.saturating_sub(*start))
            })?;
        Some((cpu, state.capacity))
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
}
