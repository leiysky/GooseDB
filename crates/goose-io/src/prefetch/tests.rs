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

use std::pin::pin;
use std::sync::mpsc::Sender;
use std::sync::mpsc::channel;
use std::task::Context;
use std::task::Waker;
use std::time::Duration;

use bytes::Bytes;

use super::*;
use crate::object_store::BoxFuture;

struct ObservedStore {
    started: Sender<u64>,
    finished: Sender<u64>,
    first_gate: Semaphore,
    panic_first: bool,
}

struct ObserveDrop<'a>(&'a Sender<u64>, u64);

impl Drop for ObserveDrop<'_> {
    fn drop(&mut self) {
        let _ = self.0.send(self.1);
    }
}

impl ObjectStore for ObservedStore {
    fn file_len<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async { Ok(1024 * 1024) })
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let _done = ObserveDrop(&self.finished, start);
            let _ = self.started.send(start);
            if start == 0 {
                self.first_gate.acquire(1).await.forget();
                assert!(!self.panic_first, "test fetch panic");
            }
            Ok(Bytes::from(vec![start as u8; len]))
        })
    }
}

fn plans() -> Vec<RgPrefetchPlan> {
    (0..3)
        .map(|start| RgPrefetchPlan {
            file_key: "store-only.parquet".to_owned(),
            file_len: 3,
            cols: vec![(0, start, 1)],
            morsel_count: 1,
            ..Default::default()
        })
        .collect()
}

#[test]
fn deferred_lookahead_fetches_and_prices_only_owned_row_groups() {
    let (started_tx, started) = channel();
    let (finished_tx, _finished) = channel();
    let store = Arc::new(ObservedStore {
        started: started_tx,
        finished: finished_tx,
        first_gate: Semaphore::new(1),
        panic_first: false,
    });
    let hub = MorselPrefetchHub::new_deferred(store, ObjectStoreScanOptions::default(), plans());
    let owned = hub.new_ticket(1);
    drop(hub.new_ticket(0));
    drop(hub.new_ticket(2));
    assert!(hub.inner.driver_handle.get().is_none());
    owned.arm();
    assert_eq!(owned.planned_bytes(), 1);
    assert_eq!(started.recv_timeout(Duration::from_secs(2)).unwrap(), 1);
    assert!(owned.get_chunks().unwrap().contains_key(&0));
    assert!(started.try_recv().is_err());
}

#[test]
fn demand_uses_the_io_cap_and_does_not_wait_for_the_window() {
    let (started_tx, started) = channel();
    let (finished_tx, _finished) = channel();
    let store = Arc::new(ObservedStore {
        started: started_tx,
        finished: finished_tx,
        first_gate: Semaphore::new(0),
        panic_first: false,
    });
    let hub = MorselPrefetchHub::start(
        store.clone(),
        ObjectStoreScanOptions {
            io_concurrency: 1,
            prefetch_morsels: 1,
            ..Default::default()
        },
        plans(),
    );
    let wait = Duration::from_secs(2);
    let first = hub.new_ticket(0);
    let _middle = hub.new_ticket(1);
    assert_eq!(started.recv_timeout(wait).unwrap(), 0);
    let last = hub.new_ticket(2);
    assert!(first.waiting_for_io());
    assert!(!last.waiting_for_io());
    assert_eq!(hub.inner.io_sem.available_permits(), 0);
    assert_eq!(hub.inner.window_sem.available_permits(), 0);

    // Poll the demand path ourselves while slot 0 owns the only I/O permit.
    // A free permit would let the in-memory store complete in the same poll.
    {
        let mut read = pin!(hub.inner.fetch(2, &hub.inner.plans[2].cols, None));
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(started.try_recv().is_err());
    }
    assert!(matches!(
        last.poll_chunks().unwrap(),
        crate::io_channel::PollAsyncSlot::Pending { .. }
    ));
    store.first_gate.release(1);
    // The first ticket still holds the only window slot. A demand for slot 2 can finish.
    assert_eq!(started.recv_timeout(wait).unwrap(), 2);
    assert!(last.get_chunks().unwrap().contains_key(&0));
    assert_eq!(hub.inner.window_sem.available_permits(), 0);
    first.release();
}

#[test]
fn fetch_panic_wakes_waiters_and_releases_the_io_permit() {
    let (started_tx, started) = channel();
    let (finished_tx, _finished) = channel();
    let store = Arc::new(ObservedStore {
        started: started_tx,
        finished: finished_tx,
        first_gate: Semaphore::new(0),
        panic_first: true,
    });
    let hub = MorselPrefetchHub::start(
        store.clone(),
        ObjectStoreScanOptions {
            io_concurrency: 1,
            prefetch_morsels: 1,
            ..Default::default()
        },
        plans(),
    );
    let first = hub.new_ticket(0);
    let next = hub.new_ticket(1);
    let (send, receive) = channel();
    let wait = Duration::from_secs(2);
    assert_eq!(started.recv_timeout(wait).unwrap(), 0);
    let waiter = std::thread::spawn(move || {
        send.send(first.get_chunks().err()).unwrap();
    });
    store.first_gate.release(1);
    assert!(
        receive
            .recv_timeout(wait)
            .unwrap()
            .unwrap()
            .message
            .contains("panicked")
    );
    waiter.join().unwrap();
    assert_eq!(started.recv_timeout(wait).unwrap(), 1);
    assert!(next.get_chunks().unwrap().contains_key(&0));
}

#[test]
fn retiring_the_last_ticket_aborts_only_that_slot() {
    let (started_tx, started) = channel();
    let (finished_tx, finished) = channel();
    let hub = MorselPrefetchHub::start(
        Arc::new(ObservedStore {
            started: started_tx,
            finished: finished_tx,
            first_gate: Semaphore::new(0),
            panic_first: false,
        }),
        ObjectStoreScanOptions {
            io_concurrency: 1,
            prefetch_morsels: 1,
            ..Default::default()
        },
        plans(),
    );
    let wait = Duration::from_secs(2);
    let cancelled = hub.new_ticket(0);
    let next = hub.new_ticket(1);
    let _last = hub.new_ticket(2);
    assert_eq!(started.recv_timeout(wait).unwrap(), 0);
    cancelled.release();
    assert_eq!(finished.recv_timeout(wait).unwrap(), 0);
    assert!(cancelled.try_get_chunks().unwrap().is_none());
    assert_eq!(started.recv_timeout(wait).unwrap(), 1);
    assert_eq!(finished.recv_timeout(wait).unwrap(), 1);
    assert!(next.get_chunks().unwrap().contains_key(&0));
}

#[test]
fn byte_budget_caps_wide_row_groups_without_deadlocking_oversized_slot() {
    let (started_tx, started) = channel();
    let (finished_tx, _finished) = channel();
    let store = Arc::new(ObservedStore {
        started: started_tx,
        finished: finished_tx,
        first_gate: Semaphore::new(1), // do not block slot 0
        panic_first: false,
    });
    // 3 slots of 10 KiB each, window allows 16 morsels, but byte budget only fits 10 KiB.
    // Slot 2 is 20 KiB (> max_prefetch_bytes) and must still make forward progress once
    // prior slots are released.
    let wide_plans = vec![
        RgPrefetchPlan {
            file_key: "wide.parquet".to_owned(),
            file_len: 1024 * 1024,
            cols: vec![(0, 0, 10_000)],
            morsel_count: 1,
            ..Default::default()
        },
        RgPrefetchPlan {
            file_key: "wide.parquet".to_owned(),
            file_len: 1024 * 1024,
            cols: vec![(0, 10_000, 10_000)],
            morsel_count: 1,
            ..Default::default()
        },
        RgPrefetchPlan {
            file_key: "wide.parquet".to_owned(),
            file_len: 1024 * 1024,
            cols: vec![(0, 20_000, 20_000)],
            morsel_count: 1,
            ..Default::default()
        },
    ];
    let hub = MorselPrefetchHub::start(
        store,
        ObjectStoreScanOptions {
            io_concurrency: 16,
            prefetch_morsels: 16,
            max_prefetch_bytes: 12_000,
            ..Default::default()
        },
        wide_plans,
    );
    let wait = Duration::from_secs(2);
    let t0 = hub.new_ticket(0);
    let t1 = hub.new_ticket(1);
    let t2 = hub.new_ticket(2);

    // Slot 0 starts and consumes 10_000 of 12_000 bytes; slot 1 (10_000 bytes) must wait.
    assert_eq!(started.recv_timeout(wait).unwrap(), 0);
    hub.inner.pump_ready_window();
    assert_eq!(*hub.inner.next_speculative_slot.lock(), 1);

    // Releasing slot 0 frees its byte budget and immediately allows slot 1 to prefetch.
    assert_eq!(t0.get_chunks().unwrap()[&0].data().len(), 10_000);
    t0.release();
    assert_eq!(started.recv_timeout(wait).unwrap(), 10_000);
    hub.inner.pump_ready_window();
    assert_eq!(*hub.inner.next_speculative_slot.lock(), 2);

    // Releasing slot 1 allows oversized slot 2 (20_000 > 12_000) to proceed without deadlock.
    assert_eq!(t1.get_chunks().unwrap()[&0].data().len(), 10_000);
    t1.release();
    assert_eq!(started.recv_timeout(wait).unwrap(), 20_000);
    assert_eq!(t2.get_chunks().unwrap()[&0].data().len(), 20_000);
    t2.release();
}

#[tokio::test]
async fn shared_global_io_semaphore_bounds_concurrent_scans() {
    let shared_sem = Arc::new(Semaphore::new(1));
    let (started1_tx, started1) = channel();
    let (finished1_tx, _finished1) = channel();
    let store1 = Arc::new(ObservedStore {
        started: started1_tx,
        finished: finished1_tx,
        first_gate: Semaphore::new(0),
        panic_first: false,
    });
    let (started2_tx, started2) = channel();
    let (finished2_tx, _finished2) = channel();
    let store2 = Arc::new(ObservedStore {
        started: started2_tx,
        finished: finished2_tx,
        first_gate: Semaphore::new(1),
        panic_first: false,
    });

    let wait = Duration::from_secs(2);
    let hub1 = MorselPrefetchHub::with_global_io_sem(
        store1.clone(),
        ObjectStoreScanOptions {
            io_concurrency: 8,
            prefetch_morsels: 1,
            ..Default::default()
        },
        vec![plans()[0].clone()],
        Arc::clone(&shared_sem),
    );
    hub1.arm();
    assert_eq!(started1.recv_timeout(wait).unwrap(), 0);

    let hub2 = MorselPrefetchHub::with_global_io_sem(
        store2,
        ObjectStoreScanOptions {
            io_concurrency: 8,
            prefetch_morsels: 1,
            ..Default::default()
        },
        vec![plans()[0].clone()],
        Arc::clone(&shared_sem),
    );
    // Drive the second scan to its first suspension while the first holds the group permit.
    let mut read = pin!(hub2.inner.fetch(0, &hub2.inner.plans[0].cols, None));
    assert!(
        read.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(hub2.inner.io_sem.available_permits(), 7);
    assert!(started2.try_recv().is_err());

    store1.first_gate.release(1);
    let chunks = tokio::time::timeout(wait, read).await.unwrap().unwrap();
    assert_eq!(started2.try_recv().unwrap(), 0);
    assert!(chunks.contains_key(&0));
    assert!(hub1.new_ticket(0).get_chunks().unwrap().contains_key(&0));
}

#[test]
fn prefetch_resident_bytes_tracks_buffered_chunks_and_clears_on_drop() {
    let budget = goose_vector::ScanByteBudget::tracked(None);
    let _guard = budget.enter();
    assert_eq!(budget.prefetch_resident_bytes(), 0);

    let (started_tx, started) = channel();
    let (finished_tx, finished) = channel();
    let store = Arc::new(ObservedStore {
        started: started_tx,
        finished: finished_tx,
        first_gate: Semaphore::new(1),
        panic_first: false,
    });
    let hub = MorselPrefetchHub::start(
        store,
        ObjectStoreScanOptions {
            io_concurrency: 2,
            prefetch_morsels: 1,
            ..Default::default()
        },
        vec![RgPrefetchPlan {
            file_key: "resident.parquet".to_owned(),
            file_len: 1024 * 1024,
            cols: vec![(0, 0, 4096), (1, 4096, 2048)],
            morsel_count: 1,
            ..Default::default()
        }],
    );
    let wait = Duration::from_secs(2);
    assert_eq!(started.recv_timeout(wait).unwrap(), 0);
    assert_eq!(finished.recv_timeout(wait).unwrap(), 0);

    let ticket = hub.new_ticket(0);
    let chunks = ticket.get_chunks().unwrap();
    assert_eq!(budget.prefetch_resident_bytes(), 4096 + 2048);

    ticket.release();
    // `chunks` still holds ColumnChunkSlice references to the buffered Bytes.
    assert_eq!(budget.prefetch_resident_bytes(), 4096 + 2048);
    drop(chunks);
    drop(hub);
    assert_eq!(budget.prefetch_resident_bytes(), 0);
}

#[test]
fn forward_drop_of_untouched_tickets_cancels_lookahead_immediately() {
    let (started_tx, started) = channel();
    let (finished_tx, _finished) = channel();
    let store = Arc::new(ObservedStore {
        started: started_tx,
        finished: finished_tx,
        first_gate: Semaphore::new(1),
        panic_first: false,
    });
    let ten_plans: Vec<RgPrefetchPlan> = (0..10)
        .map(|start| RgPrefetchPlan {
            file_key: "limit.parquet".to_owned(),
            file_len: 1024,
            cols: vec![(0, start, 1)],
            morsel_count: 1,
            ..Default::default()
        })
        .collect();
    let hub = MorselPrefetchHub::new_deferred(
        store,
        ObjectStoreScanOptions {
            io_concurrency: 2,
            prefetch_morsels: 2,
            ..Default::default()
        },
        ten_plans,
    );
    let tickets: Vec<_> = (0..10).map(|i| hub.new_ticket(i)).collect();
    let inner = Arc::clone(&hub.inner);
    drop(hub);

    // Consume and explicitly release ticket 0 (allowing lookahead up to slots 0, 1, 2).
    let wait = Duration::from_secs(2);
    assert!(tickets[0].get_chunks().unwrap().contains_key(&0));
    tickets[0].release();
    let mut initial: Vec<u64> = (0..3)
        .map(|_| started.recv_timeout(wait).unwrap())
        .collect();
    initial.sort_unstable();
    assert_eq!(initial, vec![0, 1, 2]);

    // Dropping the first untouched ticket stops lookahead before it frees a slot.
    let mut iter = tickets.into_iter();
    drop(iter.next()); // ticket 0, already released
    drop(iter.next()); // ticket 1, untouched
    assert!(inner.speculative_stopped.load(Ordering::Acquire));
    inner.pump_ready_window();
    assert_eq!(*inner.next_speculative_slot.lock(), 3);
    drop(iter);
    assert!(started.try_recv().is_err());
}

#[test]
fn planned_bytes_expands_to_full_scan_when_deferred_columns_promote() {
    let (started_tx, started) = channel();
    let (finished_tx, finished) = channel();
    let store = Arc::new(ObservedStore {
        started: started_tx,
        finished: finished_tx,
        first_gate: Semaphore::new(1),
        panic_first: false,
    });
    let fb = AdaptiveFilterFeedback::new(2);
    let plan = |start: u64| RgPrefetchPlan {
        file_key: "promote.parquet".to_owned(),
        file_len: 1024 * 1024,
        cols: vec![(0, start, 100)],
        deferred_cols: vec![(1, start + 100, 10_000)],
        stage_static_sels: vec![(0, 1e-6)],
        rg_rows: 100_000,
        filter_feedback: Some(Arc::clone(&fb)),
        morsel_count: 1,
        ..Default::default()
    };
    let hub = MorselPrefetchHub::start(
        store,
        ObjectStoreScanOptions {
            io_concurrency: 1,
            prefetch_morsels: 1,
            ..Default::default()
        },
        vec![plan(10), plan(20_000)],
    );
    let t0 = hub.new_ticket(0);
    let t1 = hub.new_ticket(1);
    drop(hub);

    // Slot 0 holds the single window permit before warmup: planned_bytes stays at
    // initial cols sum (2 * 100 = 200) while slot 1 waits for the window permit.
    let wait = Duration::from_secs(2);
    assert_eq!(started.recv_timeout(wait).unwrap(), 10);
    assert_eq!(finished.recv_timeout(wait).unwrap(), 10);
    let chunks0 = t0.get_chunks().unwrap();
    assert!(chunks0.contains_key(&0));
    assert!(!chunks0.contains_key(&1));
    assert_eq!(t1.hub.inner.planned_bytes.load(Ordering::Acquire), 200);
    assert_eq!(
        t1.hub.inner.full_planned_bytes.load(Ordering::Acquire),
        20_200
    );

    // Record warmup feedback predicting > 1 surviving row, then release slot 0 so slot 1
    // acquires the window permit, resolves with deferred_cols promoted, and lifts
    // planned_bytes to full_planned_bytes.
    fb.record(
        0,
        AdaptiveFilterFeedback::REORDER_WARMUP_ROWS,
        100,
        0,
        false,
    );
    t0.release();
    let chunks1 = t1.get_chunks().unwrap();
    assert_eq!(started.recv_timeout(wait).unwrap(), 20_000);
    assert_eq!(finished.recv_timeout(wait).unwrap(), 20_000);
    assert!(chunks1.contains_key(&0));
    assert!(chunks1.contains_key(&1));
    assert_eq!(t1.hub.inner.planned_bytes.load(Ordering::Acquire), 20_200);
    t1.release();
}
