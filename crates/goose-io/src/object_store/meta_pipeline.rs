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

//! Staged async I/O + parallel CPU metadata decoding pipelines.
//!
//! Decouples non-blocking object-store fetches (on Tokio's I/O runtime) from
//! CPU-bound Avro/Thrift/statistics decoding (on scoped OS worker threads) so
//! heavy metadata parsing never stalls in-flight HTTP/S3 reads, and allows
//! multi-stage pipelines (e.g. Iceberg manifests -> Parquet footers) to start
//! Stage 2 fetches as soon as the first Stage 1 item finishes decoding.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use asyncband::event::ManualResetEvent;
use asyncband::semaphore::OwnedSemaphorePermit;
use asyncband::semaphore::Semaphore;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::block_on_io;
use super::io_deadline;
use super::query_read;
use super::query_scan;
use super::BoxFuture;
use super::JoinAllResults;
use crate::error::IoError;

const MAX_DECODE_WORKERS: usize = 8;

pub(crate) fn metadata_decode_threads(work_hint: usize) -> usize {
    goose_ir::GlobalContext::current()
        .available_parallelism()
        .clamp(1, MAX_DECODE_WORKERS)
        .min(work_hint.max(1))
}

struct DecodeQueueState<T> {
    items: VecDeque<T>,
    closed: bool,
}

struct DecodeQueue<T> {
    state: Mutex<DecodeQueueState<T>>,
    ready: Condvar,
}

impl<T> DecodeQueue<T> {
    fn new() -> Self {
        Self {
            state: Mutex::new(DecodeQueueState {
                items: VecDeque::new(),
                closed: false,
            }),
            ready: Condvar::new(),
        }
    }

    fn push(&self, item: T) {
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        state.items.push_back(item);
        drop(state);
        self.ready.notify_one();
    }

    fn pop(&self) -> Option<T> {
        let mut state = self.state.lock();
        loop {
            if let Some(item) = state.items.pop_front() {
                return Some(item);
            }
            if state.closed {
                return None;
            }
            self.ready.wait(&mut state);
        }
    }

    fn close(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        drop(state);
        self.ready.notify_all();
    }

    fn abort(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        state.items.clear();
        drop(state);
        self.ready.notify_all();
    }
}

struct SharedError {
    failed: AtomicBool,
    first: Mutex<Option<exn::Exn<IoError>>>,
    cancel: ManualResetEvent,
}

impl SharedError {
    fn new() -> Self {
        Self {
            failed: AtomicBool::new(false),
            first: Mutex::new(None),
            cancel: ManualResetEvent::new(),
        }
    }

    fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    fn record(&self, err: exn::Exn<IoError>) {
        let mut slot = self.first.lock();
        if slot.is_none() {
            *slot = Some(err);
        }
        drop(slot);
        self.failed.store(true, Ordering::Release);
        self.cancel.set();
    }

    fn take(&self) -> Option<exn::Exn<IoError>> {
        self.first.lock().take()
    }
}

/// Runs `fetch` concurrently on the async I/O runtime (up to `io_concurrency`
/// in flight) and interleaves CPU-bound `decode` on scoped worker threads.
/// Results are returned in the exact input order of `items`.
pub(crate) fn run_interleaved_fetch_decode<Ctx, Item, Raw, Out, FetchFn, DecodeFn>(
    ctx: &Ctx,
    items: Vec<Item>,
    io_concurrency: usize,
    fetch: FetchFn,
    decode: DecodeFn,
) -> exn::Result<Vec<Out>, IoError>
where
    Ctx: Sync,
    Item: Send + Sync,
    Raw: Send,
    Out: Send,
    FetchFn: for<'a> Fn(&'a Ctx, &'a Item) -> BoxFuture<'a, exn::Result<Raw, IoError>> + Sync,
    DecodeFn: Fn(&Item, Raw) -> exn::Result<Out, IoError> + Sync,
{
    if items.is_empty() {
        return Ok(Vec::new());
    }
    let scan_budget = query_scan();
    let deadline = io_deadline();
    if items.len() == 1 || io_concurrency <= 1 {
        return block_on_io(query_read(&scan_budget, deadline, async {
            let mut out = Vec::with_capacity(items.len());
            for item in &items {
                let raw = fetch(ctx, item).await?;
                out.push(decode(item, raw)?);
            }
            Ok(out)
        }));
    }

    let io_workers = io_concurrency.min(items.len());
    let cpu_workers = metadata_decode_threads(items.len());
    let max_buffered = (io_workers.saturating_mul(2)).clamp(16, 128);
    let inflight = Arc::new(Semaphore::new(max_buffered));
    let decode_queue: DecodeQueue<(usize, Raw, OwnedSemaphorePermit)> = DecodeQueue::new();
    let shared_err = SharedError::new();
    let results: Mutex<Vec<Option<Out>>> = Mutex::new((0..items.len()).map(|_| None).collect());
    let next_idx = AtomicUsize::new(0);

    let host = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();

    let io_result = std::thread::scope(|scope| {
        for _ in 0..cpu_workers {
            let items = &items;
            let decode = &decode;
            let decode_queue = &decode_queue;
            let shared_err = &shared_err;
            let results = &results;
            let host = host.clone();
            let tenant = tenant.clone();
            scope.spawn(move || {
                let _host = host.enter();
                let _tenant = tenant.enter();
                let _deadline = deadline.replace();
                while let Some((idx, raw, permit)) = decode_queue.pop() {
                    if shared_err.is_failed() {
                        drop(permit);
                        break;
                    }
                    match decode(&items[idx], raw) {
                        Ok(decoded) => {
                            drop(permit);
                            results.lock()[idx] = Some(decoded);
                        }
                        Err(err) => {
                            drop(permit);
                            shared_err.record(err);
                            decode_queue.abort();
                            break;
                        }
                    }
                }
            });
        }

        struct CloseDecodeOnDrop<'a, T>(&'a DecodeQueue<T>, &'a SharedError);
        impl<T> Drop for CloseDecodeOnDrop<'_, T> {
            fn drop(&mut self) {
                if self.1.is_failed() {
                    self.0.abort();
                } else {
                    self.0.close();
                }
            }
        }
        let close_guard = CloseDecodeOnDrop(&decode_queue, &shared_err);

        let res = block_on_io(query_read(&scan_budget, deadline, async {
            let worker = || async {
                loop {
                    if shared_err.is_failed() {
                        return Ok(());
                    }
                    let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                    if idx >= items.len() {
                        return Ok(());
                    }
                    let permit = tokio::select! {
                        biased;
                        () = shared_err.cancel.wait() => return Ok(()),
                        permit = Arc::clone(&inflight).acquire_owned(1) => permit,
                    };
                    let fetched = tokio::select! {
                        biased;
                        () = shared_err.cancel.wait() => {
                            drop(permit);
                            return Ok(());
                        }
                        res = fetch(ctx, &items[idx]) => res,
                    };
                    match fetched {
                        Ok(raw) => decode_queue.push((idx, raw, permit)),
                        Err(err) => {
                            drop(permit);
                            shared_err.record(err);
                            decode_queue.abort();
                            return Ok(());
                        }
                    }
                }
            };
            let workers: Vec<BoxFuture<'_, exn::Result<(), IoError>>> = (0..io_workers)
                .map(|_| Box::pin(worker()) as BoxFuture<'_, _>)
                .collect();
            JoinAllResults::new(workers).await?;
            Ok(())
        }));

        if let Err(err) = res {
            shared_err.record(err);
        }
        drop(close_guard);
        Ok::<(), exn::Exn<IoError>>(())
    });

    io_result?;
    if let Some(err) = shared_err.take() {
        return Err(err);
    }
    Ok(results
        .into_inner()
        .into_iter()
        .map(|slot| slot.expect("interleaved metadata decode slot"))
        .collect())
}

struct StagedQueueState<Job> {
    high: VecDeque<Job>,
    low: VecDeque<Job>,
    waiters: Vec<Waker>,
    closed: bool,
}

struct StagedIoQueue<Job> {
    state: Mutex<StagedQueueState<Job>>,
    pending: AtomicUsize,
}

impl<Job> StagedIoQueue<Job> {
    fn new(high: Vec<Job>, low: Vec<Job>) -> Self {
        let pending = high.len() + low.len();
        Self {
            state: Mutex::new(StagedQueueState {
                high: high.into(),
                low: low.into(),
                waiters: Vec::new(),
                closed: pending == 0,
            }),
            pending: AtomicUsize::new(pending),
        }
    }

    fn push_low(&self, job: Job) {
        self.pending.fetch_add(1, Ordering::AcqRel);
        let waker = {
            let mut state = self.state.lock();
            if state.closed {
                self.pending.fetch_sub(1, Ordering::AcqRel);
                return;
            }
            state.low.push_back(job);
            state.waiters.pop()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn finish_one(&self) -> bool {
        if self.pending.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.close();
            true
        } else {
            false
        }
    }

    fn close(&self) {
        let waiters = {
            let mut state = self.state.lock();
            state.closed = true;
            state.high.clear();
            state.low.clear();
            std::mem::take(&mut state.waiters)
        };
        for waker in waiters {
            waker.wake();
        }
    }

    fn pop_async(&self) -> StagedPopFuture<'_, Job> {
        StagedPopFuture { queue: self }
    }
}

struct StagedPopFuture<'a, Job> {
    queue: &'a StagedIoQueue<Job>,
}

impl<Job> Future for StagedPopFuture<'_, Job> {
    type Output = Option<Job>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.queue.state.lock();
        if let Some(job) = state.high.pop_front().or_else(|| state.low.pop_front()) {
            return Poll::Ready(Some(job));
        }
        if state.closed {
            return Poll::Ready(None);
        }
        if !state.waiters.iter().any(|w| w.will_wake(cx.waker())) {
            state.waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

/// Runs a zero-barrier two-stage async-fetch + parallel-CPU-decode pipeline.
///
/// High-priority jobs (e.g. Stage 1 Iceberg manifests) are dispatched before
/// low-priority jobs (e.g. Stage 2 Parquet footers). As soon as any CPU worker
/// finishes decoding a job, any newly discovered child jobs passed to
/// `enqueue_low` are immediately woken and fetched by async I/O workers while
/// remaining Stage 1 jobs are still in flight.
pub(crate) fn run_staged_interleaved_pipeline<Ctx, Job, Raw, FetchFn, DecodeFn>(
    ctx: &Ctx,
    initial_high: Vec<Job>,
    initial_low: Vec<Job>,
    io_concurrency: usize,
    fetch: FetchFn,
    decode: DecodeFn,
) -> exn::Result<(), IoError>
where
    Ctx: Sync,
    Job: Send,
    Raw: Send,
    FetchFn: for<'a> Fn(&'a Ctx, &'a Job) -> BoxFuture<'a, exn::Result<Raw, IoError>> + Sync,
    DecodeFn: Fn(Job, Raw, &mut dyn FnMut(Job)) -> exn::Result<(), IoError> + Sync,
{
    let total_initial = initial_high.len() + initial_low.len();
    if total_initial == 0 {
        return Ok(());
    }
    let scan_budget = query_scan();
    let deadline = io_deadline();
    if io_concurrency <= 1 {
        let mut high: VecDeque<Job> = initial_high.into();
        let mut low: VecDeque<Job> = initial_low.into();
        return block_on_io(query_read(&scan_budget, deadline, async {
            while let Some(job) = high.pop_front().or_else(|| low.pop_front()) {
                let raw = fetch(ctx, &job).await?;
                decode(job, raw, &mut |child| low.push_back(child))?;
            }
            Ok(())
        }));
    }

    let io_workers = io_concurrency.max(1);
    let cpu_workers = metadata_decode_threads(total_initial.max(4));
    let max_buffered = (io_workers.saturating_mul(2)).clamp(16, 128);
    let inflight = Arc::new(Semaphore::new(max_buffered));
    let staged_queue = StagedIoQueue::new(initial_high, initial_low);
    let decode_queue: DecodeQueue<(Job, Raw, OwnedSemaphorePermit)> = DecodeQueue::new();
    let shared_err = SharedError::new();

    let host = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();

    std::thread::scope(|scope| {
        for _ in 0..cpu_workers {
            let decode = &decode;
            let staged_queue = &staged_queue;
            let decode_queue = &decode_queue;
            let shared_err = &shared_err;
            let host = host.clone();
            let tenant = tenant.clone();
            scope.spawn(move || {
                let _host = host.enter();
                let _tenant = tenant.enter();
                let _deadline = deadline.replace();
                while let Some((job, raw, permit)) = decode_queue.pop() {
                    if shared_err.is_failed() {
                        drop(permit);
                        break;
                    }
                    let res = decode(job, raw, &mut |child| {
                        if !shared_err.is_failed() {
                            staged_queue.push_low(child);
                        }
                    });
                    drop(permit);
                    match res {
                        Ok(()) => {
                            if staged_queue.finish_one() {
                                decode_queue.close();
                            }
                        }
                        Err(err) => {
                            shared_err.record(err);
                            staged_queue.close();
                            decode_queue.abort();
                            break;
                        }
                    }
                }
            });
        }

        struct ShutdownGuard<'a, J, R>(&'a StagedIoQueue<J>, &'a DecodeQueue<R>, &'a SharedError);
        impl<J, R> Drop for ShutdownGuard<'_, J, R> {
            fn drop(&mut self) {
                self.0.close();
                if self.2.is_failed() {
                    self.1.abort();
                } else {
                    self.1.close();
                }
            }
        }
        let guard = ShutdownGuard(&staged_queue, &decode_queue, &shared_err);

        let res = block_on_io(query_read(&scan_budget, deadline, async {
            let worker = || async {
                loop {
                    if shared_err.is_failed() {
                        return Ok(());
                    }
                    let job = tokio::select! {
                        biased;
                        () = shared_err.cancel.wait() => return Ok(()),
                        job = staged_queue.pop_async() => match job {
                            Some(job) => job,
                            None => return Ok(()),
                        },
                    };
                    let permit = tokio::select! {
                        biased;
                        () = shared_err.cancel.wait() => return Ok(()),
                        permit = Arc::clone(&inflight).acquire_owned(1) => permit,
                    };
                    let fetched = tokio::select! {
                        biased;
                        () = shared_err.cancel.wait() => {
                            drop(permit);
                            return Ok(());
                        }
                        res = fetch(ctx, &job) => res,
                    };
                    match fetched {
                        Ok(raw) => decode_queue.push((job, raw, permit)),
                        Err(err) => {
                            drop(permit);
                            shared_err.record(err);
                            staged_queue.close();
                            decode_queue.abort();
                            return Ok(());
                        }
                    }
                }
            };
            let workers: Vec<BoxFuture<'_, exn::Result<(), IoError>>> = (0..io_workers)
                .map(|_| Box::pin(worker()) as BoxFuture<'_, _>)
                .collect();
            JoinAllResults::new(workers).await?;
            Ok(())
        }));

        if let Err(err) = res {
            shared_err.record(err);
        }
        drop(guard);
    });

    if let Some(err) = shared_err.take() {
        return Err(err);
    }
    Ok(())
}
