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

//! Bounded async-producer -> sync-consumer (and sync-producer -> async-consumer) channels
//! decoupling the resident `goose-io` async Tokio runtime from synchronous CPU executor threads.
//!
//! Dropping the last [`IoReceiver`] atomically closes the channel, drains buffered items so any
//! attached memory reservations are freed immediately, wakes parked async producers, and aborts
//! every registered producer task on `goose-io`.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use parking_lot::Condvar;
use parking_lot::Mutex;
use tokio::task::AbortHandle;

#[derive(Default)]
pub(crate) struct AsyncIoSignal {
    generation: AtomicU64,
    wakers: Mutex<Vec<Arc<dyn goose_vector::IoSignalWaker>>>,
}

impl AsyncIoSignal {
    pub(crate) fn notify(&self) {
        let drained = {
            let mut wakers = self.wakers.lock();
            self.generation.fetch_add(1, Ordering::Release);
            std::mem::take(&mut *wakers)
        };
        for waker in drained {
            waker.wake();
        }
    }
}

impl goose_vector::IoWakeSignal for AsyncIoSignal {
    fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn subscribe(&self, waker: Arc<dyn goose_vector::IoSignalWaker>, observed: u64) -> bool {
        let mut wakers = self.wakers.lock();
        if self.generation() != observed {
            return false;
        }
        if !wakers.iter().any(|existing| Arc::ptr_eq(existing, &waker)) {
            wakers.push(waker);
        }
        true
    }
}

pub(crate) enum PollAsyncSlot<T> {
    Ready(T),
    Pending {
        signal: Arc<dyn goose_vector::IoWakeSignal>,
        observed: u64,
    },
}

struct CatchUnwindSlotFuture<F>(Pin<Box<F>>);

impl<F: Future> Future for CatchUnwindSlotFuture<F> {
    type Output = std::thread::Result<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.0.as_mut().poll(cx))) {
            Ok(Poll::Ready(out)) => Poll::Ready(Ok(out)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

pub(crate) struct AsyncIoFutureSlot<T> {
    result: Arc<Mutex<Option<std::thread::Result<T>>>>,
    signal: Arc<AsyncIoSignal>,
    abort: AbortHandle,
}

impl<T: Send + 'static> AsyncIoFutureSlot<T> {
    pub(crate) fn spawn(fut: impl Future<Output = T> + Send + 'static) -> Self {
        let result = Arc::new(Mutex::new(None));
        let signal = Arc::new(AsyncIoSignal::default());
        let res_bg = Arc::clone(&result);
        let sig_bg = Arc::clone(&signal);
        let handle = crate::object_store::spawn_io(async move {
            let out = CatchUnwindSlotFuture(Box::pin(fut)).await;
            *res_bg.lock() = Some(out);
            sig_bg.notify();
        });
        Self {
            result,
            signal,
            abort: handle.abort_handle(),
        }
    }

    pub(crate) fn poll(&self) -> PollAsyncSlot<T> {
        let observed = goose_vector::IoWakeSignal::generation(self.signal.as_ref());
        if let Some(outcome) = self.result.lock().take() {
            match outcome {
                Ok(val) => PollAsyncSlot::Ready(val),
                Err(payload) => std::panic::resume_unwind(payload),
            }
        } else {
            PollAsyncSlot::Pending {
                signal: Arc::clone(&self.signal) as Arc<dyn goose_vector::IoWakeSignal>,
                observed,
            }
        }
    }
}

impl<T> Drop for AsyncIoFutureSlot<T> {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IoChannelClosed;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IoTryRecvError {
    Empty,
    Disconnected,
}

struct OneshotState<T> {
    value: Option<T>,
    closed: bool,
}

pub struct IoOneshotSender<T> {
    shared: Arc<(Mutex<OneshotState<T>>, Condvar)>,
    sent: bool,
}

impl<T> IoOneshotSender<T> {
    pub fn send(mut self, value: T) {
        self.sent = true;
        let mut state = self.shared.0.lock();
        if !state.closed {
            state.value = Some(value);
            state.closed = true;
            drop(state);
            self.shared.1.notify_one();
        }
    }
}

impl<T> Drop for IoOneshotSender<T> {
    fn drop(&mut self) {
        if !self.sent {
            let mut state = self.shared.0.lock();
            state.closed = true;
            drop(state);
            self.shared.1.notify_one();
        }
    }
}

pub struct IoOneshotReceiver<T> {
    shared: Arc<(Mutex<OneshotState<T>>, Condvar)>,
}

impl<T> IoOneshotReceiver<T> {
    pub fn recv_blocking(self) -> Option<T> {
        let mut state = self.shared.0.lock();
        loop {
            if let Some(value) = state.value.take() {
                return Some(value);
            }
            if state.closed {
                return None;
            }
            self.shared.1.wait(&mut state);
        }
    }
}

impl<T> Drop for IoOneshotReceiver<T> {
    fn drop(&mut self) {
        self.shared.0.lock().closed = true;
    }
}

pub fn io_oneshot<T>() -> (IoOneshotSender<T>, IoOneshotReceiver<T>) {
    let shared = Arc::new((
        Mutex::new(OneshotState {
            value: None,
            closed: false,
        }),
        Condvar::new(),
    ));
    (
        IoOneshotSender {
            shared: Arc::clone(&shared),
            sent: false,
        },
        IoOneshotReceiver { shared },
    )
}

struct ProducerWaiter {
    id: u64,
    waker: Waker,
}

struct State<T> {
    items: VecDeque<T>,
    capacity: usize,
    senders: usize,
    receivers: usize,
    closed: bool,
    next_waiter_id: u64,
    producer_waiters: VecDeque<ProducerWaiter>,
    aborts: Vec<AbortHandle>,
}

struct Shared<T> {
    state: Mutex<State<T>>,
    ready: Condvar,
}

impl<T> Shared<T> {
    fn abort_all(aborts: Vec<AbortHandle>, waiters: VecDeque<ProducerWaiter>) {
        for abort in aborts {
            abort.abort();
        }
        for waiter in waiters {
            waiter.waker.wake();
        }
    }

    fn close_and_abort(&self, clear_items: bool) {
        let (dropped_items, aborts, waiters) = {
            let mut state = self.state.lock();
            state.closed = true;
            let items = if clear_items {
                std::mem::take(&mut state.items)
            } else {
                VecDeque::new()
            };
            let aborts = std::mem::take(&mut state.aborts);
            let waiters = std::mem::take(&mut state.producer_waiters);
            (items, aborts, waiters)
        };
        drop(dropped_items);
        Self::abort_all(aborts, waiters);
        self.ready.notify_all();
    }
}

pub(crate) struct IoSender<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for IoSender<T> {
    fn clone(&self) -> Self {
        self.shared.state.lock().senders += 1;
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T> Drop for IoSender<T> {
    fn drop(&mut self) {
        let last = {
            let mut state = self.shared.state.lock();
            state.senders = state.senders.saturating_sub(1);
            state.senders == 0
        };
        if last {
            self.shared.ready.notify_all();
        }
    }
}

impl<T> IoSender<T> {
    pub(crate) fn is_closed(&self) -> bool {
        let state = self.shared.state.lock();
        state.closed || state.receivers == 0
    }

    pub(crate) fn send(&self, item: T) -> IoSendFuture<'_, T> {
        IoSendFuture {
            shared: &self.shared,
            item: Some(item),
            waiter_id: None,
        }
    }
}

pub(crate) struct IoSendFuture<'a, T> {
    shared: &'a Shared<T>,
    item: Option<T>,
    waiter_id: Option<u64>,
}

impl<T> Unpin for IoSendFuture<'_, T> {}

impl<T> Future for IoSendFuture<'_, T> {
    type Output = Result<(), IoChannelClosed>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let mut state = this.shared.state.lock();
        if state.closed || state.receivers == 0 {
            if let Some(id) = this.waiter_id.take() {
                state.producer_waiters.retain(|w| w.id != id);
            }
            this.item = None;
            return Poll::Ready(Err(IoChannelClosed));
        }
        if state.items.len() < state.capacity {
            if let Some(id) = this.waiter_id.take() {
                state.producer_waiters.retain(|w| w.id != id);
            }
            let item = this
                .item
                .take()
                .expect("IoSendFuture polled after completion");
            state.items.push_back(item);
            drop(state);
            this.shared.ready.notify_one();
            return Poll::Ready(Ok(()));
        }
        if let Some(id) = this.waiter_id {
            if let Some(existing) = state.producer_waiters.iter_mut().find(|w| w.id == id) {
                if !existing.waker.will_wake(cx.waker()) {
                    existing.waker.clone_from(cx.waker());
                }
                return Poll::Pending;
            }
        }
        let id = state.next_waiter_id;
        state.next_waiter_id = state.next_waiter_id.wrapping_add(1);
        state.producer_waiters.push_back(ProducerWaiter {
            id,
            waker: cx.waker().clone(),
        });
        this.waiter_id = Some(id);
        Poll::Pending
    }
}

impl<T> Drop for IoSendFuture<'_, T> {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            let next_waker = {
                let mut state = self.shared.state.lock();
                state.producer_waiters.retain(|w| w.id != id);
                if !state.closed && state.items.len() < state.capacity {
                    state.producer_waiters.pop_front().map(|w| w.waker)
                } else {
                    None
                }
            };
            if let Some(waker) = next_waker {
                waker.wake();
            }
        }
    }
}

pub(crate) struct IoReceiver<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for IoReceiver<T> {
    fn clone(&self) -> Self {
        self.shared.state.lock().receivers += 1;
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T> Drop for IoReceiver<T> {
    fn drop(&mut self) {
        let last = {
            let mut state = self.shared.state.lock();
            state.receivers = state.receivers.saturating_sub(1);
            state.receivers == 0
        };
        if last {
            self.shared.close_and_abort(true);
        }
    }
}

impl<T> IoReceiver<T> {
    pub(crate) fn attach_abort(&self, abort: AbortHandle) {
        let abort_now = {
            let mut state = self.shared.state.lock();
            if state.closed || state.receivers == 0 {
                Some(abort)
            } else {
                state.aborts.push(abort);
                None
            }
        };
        if let Some(abort) = abort_now {
            abort.abort();
        }
    }

    pub(crate) fn close_and_abort(&self) {
        self.shared.close_and_abort(true);
    }

    fn pop_locked(state: &mut State<T>) -> Option<(T, Option<Waker>)> {
        let item = state.items.pop_front()?;
        let wake = (!state.closed && state.items.len() < state.capacity)
            .then(|| state.producer_waiters.pop_front().map(|w| w.waker))
            .flatten();
        Some((item, wake))
    }

    pub(crate) fn is_disconnected(&self) -> bool {
        let state = self.shared.state.lock();
        state.items.is_empty() && (state.closed || state.senders == 0)
    }

    pub(crate) fn try_recv(&self) -> Result<T, IoTryRecvError> {
        let mut state = self.shared.state.lock();
        if let Some((item, wake)) = Self::pop_locked(&mut state) {
            drop(state);
            if let Some(waker) = wake {
                waker.wake();
            }
            return Ok(item);
        }
        if state.closed || state.senders == 0 {
            Err(IoTryRecvError::Disconnected)
        } else {
            Err(IoTryRecvError::Empty)
        }
    }

    pub(crate) fn recv_blocking(&self) -> Option<T> {
        let mut state = self.shared.state.lock();
        loop {
            if let Some((item, wake)) = Self::pop_locked(&mut state) {
                drop(state);
                if let Some(waker) = wake {
                    waker.wake();
                }
                return Some(item);
            }
            if state.closed || state.senders == 0 {
                return None;
            }
            self.shared.ready.wait(&mut state);
        }
    }
}

pub(crate) fn bounded_io_channel<T>(capacity: usize) -> (IoSender<T>, IoReceiver<T>) {
    let shared = Arc::new(Shared {
        state: Mutex::new(State {
            items: VecDeque::with_capacity(capacity.clamp(1, 256)),
            capacity: capacity.max(1),
            senders: 1,
            receivers: 1,
            closed: false,
            next_waiter_id: 0,
            producer_waiters: VecDeque::new(),
            aborts: Vec::new(),
        }),
        ready: Condvar::new(),
    });
    (
        IoSender {
            shared: Arc::clone(&shared),
        },
        IoReceiver { shared },
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use super::*;
    use crate::object_store::spawn_io;

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[test]
    fn bounded_backpressure_and_drop_auto_abort() {
        let (tx, rx) = bounded_io_channel::<(usize, DropFlag)>(2);
        let produced = Arc::new(AtomicUsize::new(0));
        let task_dropped = Arc::new(AtomicBool::new(false));
        let item_dropped = Arc::new(AtomicBool::new(false));

        let produced_c = Arc::clone(&produced);
        let task_dropped_c = Arc::clone(&task_dropped);
        let item_dropped_c = Arc::clone(&item_dropped);

        let handle = spawn_io(async move {
            let _task_guard = DropFlag(task_dropped_c);
            for i in 0..100 {
                if tx
                    .send((i, DropFlag(Arc::clone(&item_dropped_c))))
                    .await
                    .is_err()
                {
                    break;
                }
                produced_c.fetch_add(1, Ordering::AcqRel);
            }
        });
        rx.attach_abort(handle.abort_handle());

        // Consume item 0, then give the async producer time to fill capacity=2 and park on item 3.
        let (first, _) = rx.recv_blocking().expect("first item");
        assert_eq!(first, 0);
        std::thread::sleep(Duration::from_millis(30));
        let count_while_full = produced.load(Ordering::Acquire);
        assert!(
            count_while_full <= 3,
            "bounded channel (cap=2) must backpressure async producer, got {count_while_full}"
        );

        // Dropping rx must drain buffered items AND abort the parked producer task immediately.
        item_dropped.store(false, Ordering::Release);
        drop(rx);

        let deadline = fastant::Instant::now() + Duration::from_secs(2);
        while !task_dropped.load(Ordering::Acquire) {
            assert!(
                fastant::Instant::now() < deadline,
                "producer task was not aborted on IoReceiver drop"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            item_dropped.load(Ordering::Acquire),
            "buffered items must be dropped immediately when IoReceiver drops"
        );
    }

    struct FlagWake(AtomicBool);
    impl std::task::Wake for FlagWake {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[test]
    fn cancelled_woken_producer_relays_wakeup_to_next_waiter() {
        let (tx, rx) = bounded_io_channel::<usize>(1);
        let wake_init = Arc::new(FlagWake(AtomicBool::new(false)));
        let waker_init = Waker::from(Arc::clone(&wake_init));
        let mut cx_init = Context::from_waker(&waker_init);

        let mut f0 = tx.send(10);
        assert_eq!(Pin::new(&mut f0).poll(&mut cx_init), Poll::Ready(Ok(())));
        drop(f0);

        let wake_a = Arc::new(FlagWake(AtomicBool::new(false)));
        let waker_a = Waker::from(Arc::clone(&wake_a));
        let mut cx_a = Context::from_waker(&waker_a);
        let mut fut_a = tx.send(20);
        assert_eq!(Pin::new(&mut fut_a).poll(&mut cx_a), Poll::Pending);

        let wake_b = Arc::new(FlagWake(AtomicBool::new(false)));
        let waker_b = Waker::from(Arc::clone(&wake_b));
        let mut cx_b = Context::from_waker(&waker_b);
        let mut fut_b = tx.send(30);
        assert_eq!(Pin::new(&mut fut_b).poll(&mut cx_b), Poll::Pending);

        // Consuming item 10 pops producer A from producer_waiters and wakes A (leaving [B]).
        assert_eq!(rx.try_recv(), Ok(10));
        assert!(wake_a.0.load(Ordering::Acquire));
        assert!(!wake_b.0.load(Ordering::Acquire));

        // Cancel/drop A before it is polled again: A must relay the freed-slot wakeup to B.
        drop(fut_a);
        assert!(
            wake_b.0.load(Ordering::Acquire),
            "dropping woken-but-unpolled producer A must relay wakeup to queued producer B"
        );
        assert_eq!(Pin::new(&mut fut_b).poll(&mut cx_b), Poll::Ready(Ok(())));
        assert_eq!(rx.try_recv(), Ok(30));
    }
}
