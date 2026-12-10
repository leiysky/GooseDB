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

use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crossbeam_deque::Injector;
use crossbeam_deque::Steal;
use crossbeam_deque::Stealer;
use crossbeam_deque::Worker;
use goose_vector::IoWakeSignal;
use parking_lot::Mutex;

use crate::pool::DriverTicket;

pub enum ReadyPop<T> {
    Ready(T),
    Blocked(Option<DriverTicket>),
    Empty,
}

/// Composite [`IoWakeSignal`] waking a blocked driver as soon as **any** distinct underlying
/// signal advances past its observed generation (for example when deferred morsels belong to
/// different prefetch hubs or per-morsel async slots).
struct AnyIoWakeSignal {
    signals: Vec<(Arc<dyn IoWakeSignal>, u64)>,
}

impl IoWakeSignal for AnyIoWakeSignal {
    fn generation(&self) -> u64 {
        u64::from(
            self.signals
                .iter()
                .any(|(sig, obs)| sig.generation() != *obs),
        )
    }

    fn subscribe(&self, waker: Arc<dyn goose_vector::IoSignalWaker>, observed: u64) -> bool {
        if self.generation() != observed {
            return false;
        }
        for (sig, obs) in &self.signals {
            if !sig.subscribe(Arc::clone(&waker), *obs) {
                return false;
            }
        }
        true
    }
}

/// Work-stealing morsel dispatcher backed by `crossbeam_deque`.
/// Splits the initial morsels into balanced, contiguous runs, one per driver-local queue,
/// so each driver reads neighboring morsels (such as consecutive row groups of one file),
/// and enables Ready-First out-of-order stealing across drivers when remote I/O stragglers
/// are still in flight.
pub struct MorselDispatcher<T: Send> {
    injector: Injector<T>,
    workers: Vec<Mutex<Option<Worker<T>>>>,
    stealers: Vec<Stealer<T>>,
    deferred: Mutex<VecDeque<T>>,
    has_deferred: AtomicBool,
}

impl<T: Send> MorselDispatcher<T> {
    pub fn new(items: impl IntoIterator<Item = T>, num_drivers: usize) -> Self {
        let n = num_drivers.max(1);
        let injector = Injector::new();
        let mut raw_workers = Vec::with_capacity(n);
        let mut stealers = Vec::with_capacity(n);
        for _ in 0..n {
            let w = Worker::new_fifo();
            stealers.push(w.stealer());
            raw_workers.push(w);
        }
        // The first `rem` drivers take one extra morsel. Local queues avoid global contention.
        let items: Vec<T> = items.into_iter().collect();
        let (base, rem) = (items.len() / n, items.len() % n);
        let mut items = items.into_iter();
        for (idx, worker) in raw_workers.iter().enumerate() {
            for item in items.by_ref().take(base + usize::from(idx < rem)) {
                worker.push(item);
            }
        }
        let workers = raw_workers
            .into_iter()
            .map(|w| Mutex::new(Some(w)))
            .collect();
        Self {
            injector,
            workers,
            stealers,
            deferred: Mutex::new(VecDeque::new()),
            has_deferred: AtomicBool::new(false),
        }
    }

    pub fn take_worker(&self, driver_id: usize) -> Worker<T> {
        self.workers[driver_id]
            .lock()
            .take()
            .expect("Driver worker already taken")
    }

    #[cfg(test)]
    pub fn pop(&self, local: &Worker<T>, driver_id: usize) -> Option<T> {
        if self.has_deferred.load(Ordering::Acquire) {
            let mut deferred = self.deferred.lock();
            if let Some(item) = deferred.pop_front() {
                if deferred.is_empty() {
                    self.has_deferred.store(false, Ordering::Release);
                }
                return Some(item);
            }
        }
        if let Some(task) = local.pop() {
            return Some(task);
        }
        loop {
            match self.injector.steal_batch_and_pop(local) {
                Steal::Success(t) => return Some(t),
                Steal::Empty => break,
                Steal::Retry => continue,
            }
        }
        let n = self.stealers.len();
        for offset in 1..n {
            let peer = (driver_id + offset) % n;
            loop {
                match self.stealers[peer].steal_batch_and_pop(local) {
                    Steal::Success(t) => return Some(t),
                    Steal::Empty => break,
                    Steal::Retry => continue,
                }
            }
        }
        None
    }

    /// Pops the next ready morsel (`pending_signal(&item).is_none()`), bypassing any head-of-line
    /// in-flight morsels to steal already-resident morsels from `deferred`, `local`, `injector`,
    /// or peer queues. When every remaining morsel is still in flight, parks them unpinned in
    /// `deferred` and returns [`ReadyPop::Blocked`] with an event-driven [`DriverTicket`].
    pub fn pop_ready(
        &self,
        local: &Worker<T>,
        driver_id: usize,
        mut pending_signal: impl FnMut(&T) -> Option<(Arc<dyn IoWakeSignal>, u64)>,
    ) -> ReadyPop<T> {
        if self.has_deferred.load(Ordering::Acquire) {
            let mut deferred = self.deferred.lock();
            if let Some(idx) = deferred
                .iter()
                .position(|item| pending_signal(item).is_none())
            {
                let ready = deferred.remove(idx).expect("checked index");
                if deferred.is_empty() {
                    self.has_deferred.store(false, Ordering::Release);
                }
                return ReadyPop::Ready(ready);
            }
        }

        let mut still_inflight: Vec<T> = Vec::new();
        let mut saw_inflight = false;

        while let Some(item) = local.pop() {
            if pending_signal(&item).is_none() {
                self.stash_deferred(still_inflight);
                return ReadyPop::Ready(item);
            }
            saw_inflight = true;
            still_inflight.push(item);
        }

        if !saw_inflight {
            // Normal steal-on-empty fast path: batch-steal half of a peer run to preserve
            // contiguous locality on local NVMe, falling back to Ready-First scan only if
            // the stolen head happens to be in flight.
            loop {
                match self.injector.steal_batch_and_pop(local) {
                    Steal::Success(item) => {
                        if pending_signal(&item).is_none() {
                            return ReadyPop::Ready(item);
                        }
                        still_inflight.push(item);
                        break;
                    }
                    Steal::Empty => break,
                    Steal::Retry => continue,
                }
            }
            if still_inflight.is_empty() {
                let n = self.stealers.len();
                for offset in 1..n {
                    let peer = (driver_id + offset) % n;
                    let mut stole = None;
                    loop {
                        match self.stealers[peer].steal_batch_and_pop(local) {
                            Steal::Success(item) => {
                                stole = Some(item);
                                break;
                            }
                            Steal::Empty => break,
                            Steal::Retry => continue,
                        }
                    }
                    if let Some(item) = stole {
                        if pending_signal(&item).is_none() {
                            return ReadyPop::Ready(item);
                        }
                        still_inflight.push(item);
                        break;
                    }
                }
            }
            while let Some(item) = local.pop() {
                if pending_signal(&item).is_none() {
                    self.stash_deferred(still_inflight);
                    return ReadyPop::Ready(item);
                }
                still_inflight.push(item);
            }
        }

        // Slow path: head-of-line morsels are in flight; probe injector and peers one item at
        // a time for any already-completed morsel before yielding.
        loop {
            match self.injector.steal() {
                Steal::Success(item) => {
                    if pending_signal(&item).is_none() {
                        self.stash_deferred(still_inflight);
                        return ReadyPop::Ready(item);
                    }
                    still_inflight.push(item);
                }
                Steal::Empty => break,
                Steal::Retry => continue,
            }
        }
        let n = self.stealers.len();
        for offset in 1..n {
            let peer = (driver_id + offset) % n;
            loop {
                match self.stealers[peer].steal() {
                    Steal::Success(item) => {
                        if pending_signal(&item).is_none() {
                            self.stash_deferred(still_inflight);
                            return ReadyPop::Ready(item);
                        }
                        still_inflight.push(item);
                    }
                    Steal::Empty => break,
                    Steal::Retry => continue,
                }
            }
        }

        if still_inflight.is_empty() && !self.has_deferred.load(Ordering::Acquire) {
            return ReadyPop::Empty;
        }

        let mut deferred = self.deferred.lock();
        deferred.extend(still_inflight);
        if deferred.is_empty() {
            self.has_deferred.store(false, Ordering::Release);
            return ReadyPop::Empty;
        }
        self.has_deferred.store(true, Ordering::Release);
        // Re-check under the lock in case an in-flight slot completed during peer probing.
        if let Some(idx) = deferred
            .iter()
            .position(|item| pending_signal(item).is_none())
        {
            let ready = deferred.remove(idx).expect("checked index");
            if deferred.is_empty() {
                self.has_deferred.store(false, Ordering::Release);
            }
            return ReadyPop::Ready(ready);
        }
        let mut unique_signals: Vec<(Arc<dyn IoWakeSignal>, u64)> = Vec::new();
        for (sig, obs) in deferred.iter().filter_map(pending_signal) {
            let addr = Arc::as_ptr(&sig) as *const () as usize;
            if !unique_signals
                .iter()
                .any(|(existing, _)| Arc::as_ptr(existing) as *const () as usize == addr)
            {
                unique_signals.push((sig, obs));
            }
        }
        let ticket = match unique_signals.len() {
            0 => None,
            1 => {
                let (sig, obs) = unique_signals.pop().expect("single signal");
                Some(DriverTicket::from_io(sig, obs))
            }
            _ => Some(DriverTicket::from_io(
                Arc::new(AnyIoWakeSignal {
                    signals: unique_signals,
                }),
                0,
            )),
        };
        ReadyPop::Blocked(ticket)
    }

    fn stash_deferred(&self, items: Vec<T>) {
        if items.is_empty() {
            return;
        }
        let mut deferred = self.deferred.lock();
        deferred.extend(items);
        self.has_deferred
            .store(!deferred.is_empty(), Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drain_local(dispatcher: &MorselDispatcher<u32>, drivers: usize) -> Vec<Vec<u32>> {
        (0..drivers)
            .map(|d| {
                let local = dispatcher.take_worker(d);
                std::iter::from_fn(|| local.pop()).collect()
            })
            .collect()
    }

    #[test]
    fn drivers_start_with_balanced_contiguous_runs_and_every_morsel_is_delivered_once() {
        let runs = drain_local(&MorselDispatcher::new(0..10, 4), 4);
        assert_eq!(runs, [vec![0, 1, 2], vec![3, 4, 5], vec![6, 7], vec![8, 9]]);
        let runs = drain_local(&MorselDispatcher::new(0..3, 5), 5);
        assert_eq!(runs, [vec![0], vec![1], vec![2], vec![], vec![]]);
        let runs = drain_local(&MorselDispatcher::new(0..4, 0), 1);
        assert_eq!(runs, [vec![0, 1, 2, 3]]);

        // One driver drains its own run in order, then steals every other run.
        let dispatcher = MorselDispatcher::new(0..103_u32, 8);
        let local = dispatcher.take_worker(0);
        let delivered: Vec<_> = std::iter::from_fn(|| dispatcher.pop(&local, 0)).collect();
        assert_eq!(delivered[..13], (0..13).collect::<Vec<u32>>());
        let mut sorted = delivered;
        sorted.sort_unstable();
        assert_eq!(sorted, (0..103).collect::<Vec<u32>>());
    }

    #[derive(Default)]
    struct TestWakeSignal {
        generation: std::sync::atomic::AtomicU64,
        wakers: Mutex<Vec<Arc<dyn goose_vector::IoSignalWaker>>>,
    }

    impl TestWakeSignal {
        fn bump(&self) {
            let wakers = {
                let mut guard = self.wakers.lock();
                self.generation.fetch_add(1, Ordering::Release);
                std::mem::take(&mut *guard)
            };
            for w in wakers {
                w.wake();
            }
        }
    }

    impl IoWakeSignal for TestWakeSignal {
        fn generation(&self) -> u64 {
            self.generation.load(Ordering::Acquire)
        }

        fn subscribe(&self, waker: Arc<dyn goose_vector::IoSignalWaker>, observed: u64) -> bool {
            let mut guard = self.wakers.lock();
            if self.generation() != observed {
                return false;
            }
            guard.push(waker);
            true
        }
    }

    #[test]
    fn pop_ready_bypasses_inflight_stragglers_across_drivers_and_returns_wake_ticket() {
        let signal = Arc::new(TestWakeSignal::default());
        let inflight = Mutex::new(std::collections::HashSet::from([0_u32, 1, 3]));
        let dispatcher = MorselDispatcher::new(0..6_u32, 2);
        let w0 = dispatcher.take_worker(0);
        let w1 = dispatcher.take_worker(1);

        let check = |item: &u32| {
            inflight.lock().contains(item).then(|| {
                (
                    Arc::clone(&signal) as Arc<dyn IoWakeSignal>,
                    signal.generation(),
                )
            })
        };

        // Driver 0 owns [0, 1, 2]; Driver 1 owns [3, 4, 5].
        // Items 0, 1, 3 are in-flight, so Driver 0 must bypass 0 & 1 to claim 2, then steal 4 & 5
        // from Driver 1 past in-flight item 3.
        let mut ready_first = Vec::new();
        while let ReadyPop::Ready(v) = dispatcher.pop_ready(&w0, 0, check) {
            ready_first.push(v);
        }
        assert_eq!(ready_first, vec![2, 4, 5]);
        assert!(matches!(
            dispatcher.pop_ready(&w0, 0, check),
            ReadyPop::Blocked(Some(_))
        ));
        assert!(matches!(
            dispatcher.pop_ready(&w1, 1, check),
            ReadyPop::Blocked(Some(_))
        ));

        // Item 3 completes first -> Driver 1 steals it from deferred without waiting for 0 or 1.
        inflight.lock().remove(&3);
        signal.bump();
        match dispatcher.pop_ready(&w1, 1, check) {
            ReadyPop::Ready(v) => assert_eq!(v, 3),
            _ => panic!("expected item 3 to become ready"),
        }
        assert!(matches!(
            dispatcher.pop_ready(&w1, 1, check),
            ReadyPop::Blocked(Some(_))
        ));

        // Remaining items 0 & 1 complete -> delivered exactly once, followed by Empty.
        inflight.lock().clear();
        signal.bump();
        let mut tail = Vec::new();
        while let ReadyPop::Ready(v) = dispatcher.pop_ready(&w0, 0, check) {
            tail.push(v);
        }
        tail.sort_unstable();
        assert_eq!(tail, vec![0, 1]);
        assert!(matches!(
            dispatcher.pop_ready(&w0, 0, check),
            ReadyPop::Empty
        ));
        assert!(matches!(
            dispatcher.pop_ready(&w1, 1, check),
            ReadyPop::Empty
        ));
    }

    #[test]
    fn pop_ready_wakes_when_any_distinct_deferred_signal_fires() {
        use std::time::Duration;

        use crate::pool::DriverBlock;
        use crate::pool::MorselThreadPool;
        use crate::pool::QuantumStep;

        let sig_slow = Arc::new(TestWakeSignal::default());
        let sig_fast = Arc::new(TestWakeSignal::default());
        let fast_ready = AtomicBool::new(false);
        let dispatcher = MorselDispatcher::new(0..2_u32, 1);

        let check = |item: &u32| match *item {
            0 => Some((
                Arc::clone(&sig_slow) as Arc<dyn IoWakeSignal>,
                sig_slow.generation(),
            )),
            1 if !fast_ready.load(Ordering::Acquire) => Some((
                Arc::clone(&sig_fast) as Arc<dyn IoWakeSignal>,
                sig_fast.generation(),
            )),
            _ => None,
        };

        let pool = MorselThreadPool::for_worker(1);
        let claimed = Mutex::new(Vec::new());
        let parked_once = AtomicBool::new(false);

        std::thread::scope(|s| {
            let sig_fast_bg = Arc::clone(&sig_fast);
            let fast_ready_ref = &fast_ready;
            let parked_ref = &parked_once;
            s.spawn(move || {
                while !parked_ref.load(Ordering::Acquire) {
                    std::thread::yield_now();
                }
                std::thread::sleep(Duration::from_millis(3));
                fast_ready_ref.store(true, Ordering::Release);
                sig_fast_bg.bump();
            });

            let t0 = fastant::Instant::now();
            pool.scope_quanta(
                1,
                &|d| dispatcher.take_worker(d),
                &|d, local, _| match dispatcher.pop_ready(&local, d, check) {
                    ReadyPop::Ready(v) => {
                        claimed.lock().push(v);
                        QuantumStep::Done
                    }
                    ReadyPop::Blocked(ticket) => {
                        parked_once.store(true, Ordering::Release);
                        QuantumStep::Blocked(local, DriverBlock::ScanIo(ticket))
                    }
                    ReadyPop::Empty => QuantumStep::Done,
                },
            );
            let elapsed = t0.elapsed();
            assert_eq!(*claimed.lock(), vec![1]);
            // Must wake immediately on sig_fast (~3ms) rather than waiting for the 50ms
            // CANCELLATION_RECHECK fallback timer because item 0's sig_slow never fired.
            assert!(
                elapsed < Duration::from_millis(35),
                "expected event-driven wakeup from second deferred signal, took {elapsed:?}"
            );
        });
    }
}
