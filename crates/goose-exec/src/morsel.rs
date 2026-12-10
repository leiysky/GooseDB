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

use crossbeam_deque::Injector;
use crossbeam_deque::Steal;
use crossbeam_deque::Stealer;
use crossbeam_deque::Worker;
use parking_lot::Mutex;

/// Work-stealing morsel dispatcher backed by `crossbeam_deque`.
/// Splits the initial morsels into balanced, contiguous runs, one per driver-local queue,
/// so each driver reads neighboring morsels (such as consecutive row groups of one file),
/// and enables steal-on-empty load balancing across all driver threads.
pub struct MorselDispatcher<T: Send> {
    injector: Injector<T>,
    workers: Vec<Mutex<Option<Worker<T>>>>,
    stealers: Vec<Stealer<T>>,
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
        }
    }

    pub fn take_worker(&self, driver_id: usize) -> Worker<T> {
        self.workers[driver_id]
            .lock()
            .take()
            .expect("Driver worker already taken")
    }

    pub fn pop(&self, local: &Worker<T>, driver_id: usize) -> Option<T> {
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
}
