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
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::Weak;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use goose_ir::GlobalContext;
use goose_ir::TenantTag;
use goose_ir::TenantWfqSnapshot;
use goose_ir::WfqClock;

use crate::IoError;
use crate::QueryDeadline;

/// A granted notification reserves its slot until the future takes it or is dropped.
pub struct WeightedIoLimiter(Mutex<State>);
/// A point-in-time host resource snapshot. Tenant costs count admitted service in bytes.
pub struct IoQueueSnapshot {
    pub capacity: usize,
    pub in_flight: usize,
    pub peak_in_flight: usize,
    pub queued: usize,
    pub wait_micros: u64,
    pub tenants: Vec<TenantWfqSnapshot>,
}

struct State {
    capacity: usize,
    peak: usize,
    wait_micros: u64,
    available: usize,
    waiting: BTreeMap<String, VecDeque<Request>>,
    in_flight: BTreeMap<String, u128>,
    clock: WfqClock,
}
struct Request {
    signal: Arc<Signal>,
    bytes: u64,
}
impl State {
    fn reserve(&mut self, id: &str, bytes: u64) {
        self.peak = self.peak.max(self.capacity - self.available);
        if let Some(cost) = self.in_flight.get_mut(id) {
            *cost += u128::from(bytes);
        } else {
            self.in_flight.insert(id.to_owned(), u128::from(bytes));
        }
    }
    fn retire(&mut self, id: &str, bytes: u64) {
        if let Some(cost) = self.in_flight.get_mut(id) {
            *cost = cost.saturating_sub(u128::from(bytes));
            if *cost == 0 {
                self.in_flight.remove(id);
            }
        }
    }

    fn release_slot(&mut self) -> Option<Arc<Signal>> {
        let Some((id, queue)) = self.waiting.iter_mut().min_by_key(|(id, _)| {
            let reserved = self.in_flight.get(id.as_str()).copied().unwrap_or(0);
            self.clock
                .vruntime(id)
                .saturating_add(reserved * 102400 / u128::from(self.clock.weight(id)))
        }) else {
            self.available += 1;
            return None;
        };
        let next = queue.pop_front()?;
        let id = id.clone();
        if queue.is_empty() {
            self.waiting.remove(&id);
        }
        self.reserve(&id, next.bytes);
        Some(next.signal)
    }
}

#[must_use]
pub struct WeightedIoPermit<'a> {
    limiter: LimiterRef<'a>,
    tenant: TenantTag,
    bytes: u64,
    service: Option<u64>,
}

enum LimiterRef<'a> {
    Borrowed(&'a WeightedIoLimiter),
    Owned(Arc<WeightedIoLimiter>),
}

struct Waiting<'a> {
    limiter: &'a WeightedIoLimiter,
    tenant: &'a TenantTag,
    notification: Arc<Signal>,
    queued_micros: i64,
    accepted: bool,
    bytes: u64,
}
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let elapsed = GlobalContext::current()
            .now_unix_micros()
            .saturating_sub(self.queued_micros)
            .max(0) as u64;
        let mut state = self.limiter.0.lock().unwrap_or_else(|e| e.into_inner());
        state.wait_micros = state.wait_micros.saturating_add(elapsed);
        if self.accepted {
            return;
        }
        state.clock.deactivate(self.tenant);
        // Queued cancellation removes only the request. A notification already
        // popped by the releaser owns capacity and must hand it to the next waiter.
        if let Some(queue) = state.waiting.get_mut(self.tenant.id()) {
            if let Some(idx) = queue
                .iter()
                .position(|w| Arc::ptr_eq(&w.signal, &self.notification))
            {
                queue.remove(idx);
                if queue.is_empty() {
                    state.waiting.remove(self.tenant.id());
                }
                return;
            }
        }
        state.retire(self.tenant.id(), self.bytes);
        let next = state.release_slot();
        drop(state);
        if let Some(w) = next {
            w.notify();
        }
    }
}
impl WeightedIoLimiter {
    pub fn available(&self) -> usize {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).available
    }
    pub fn new(capacity: usize) -> Self {
        Self(Mutex::new(State {
            capacity: capacity.max(1),
            peak: 0,
            wait_micros: 0,
            available: capacity.max(1),
            waiting: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            clock: WfqClock::new(1 << 20),
        }))
    }

    pub fn try_acquire(&self, tenant: &TenantTag, bytes: u64) -> Option<WeightedIoPermit<'_>> {
        let bytes = bytes.max(4096);
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.available == 0 {
            return None;
        }
        state.clock.activate(tenant);
        state.available -= 1;
        state.reserve(tenant.id(), bytes);
        Some(WeightedIoPermit {
            limiter: LimiterRef::Borrowed(self),
            tenant: tenant.clone(),
            bytes,
            service: Some(bytes),
        })
    }

    fn enqueue<'a>(&'a self, tenant: &'a TenantTag, bytes: u64) -> Option<Waiting<'a>> {
        let bytes = bytes.max(4096);
        {
            let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
            state.clock.activate(tenant);
            if state.available > 0 {
                state.available -= 1;
                state.reserve(tenant.id(), bytes);
                None
            } else {
                let notification = Arc::new(Signal::default());
                state
                    .waiting
                    .entry(tenant.id().into())
                    .or_default()
                    .push_back(Request {
                        signal: notification.clone(),
                        bytes,
                    });
                Some(Waiting {
                    limiter: self,
                    tenant,
                    notification,
                    queued_micros: GlobalContext::current().now_unix_micros(),
                    accepted: false,
                    bytes,
                })
            }
        }
    }

    pub async fn acquire(&self, tenant: &TenantTag, bytes: u64) -> WeightedIoPermit<'_> {
        self.wait_for_slot(tenant, bytes).await;
        self.permit(tenant, bytes)
    }

    /// An HTTP response body can outlive the future that admitted its request.
    pub async fn acquire_owned(
        self: &Arc<Self>,
        tenant: &TenantTag,
        bytes: u64,
    ) -> WeightedIoPermit<'static> {
        self.wait_for_slot(tenant, bytes).await;
        let bytes = bytes.max(4096);
        WeightedIoPermit {
            limiter: LimiterRef::Owned(self.clone()),
            tenant: tenant.clone(),
            bytes,
            service: Some(bytes),
        }
    }

    async fn wait_for_slot(&self, tenant: &TenantTag, bytes: u64) {
        if let Some(mut waiter) = self.enqueue(tenant, bytes) {
            waiter.notification.wait().await;
            waiter.accepted = true;
        }
    }

    /// Non-blocking owned admission for speculative prefetch. Yields to any queued demand waiter
    /// and always reserves at least one slot (`available > 1`) so synchronous demand reads outside
    /// the ring (e.g. `PreadFile`, spill writers) can always make forward progress without cycles.
    pub fn try_acquire_speculative_owned(
        self: &Arc<Self>,
        tenant: &TenantTag,
        bytes: u64,
    ) -> Option<WeightedIoPermit<'static>> {
        let bytes = bytes.max(4096);
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.available <= 1 || !state.waiting.is_empty() {
            return None;
        }
        state.clock.activate(tenant);
        state.available -= 1;
        state.reserve(tenant.id(), bytes);
        Some(WeightedIoPermit {
            limiter: LimiterRef::Owned(Arc::clone(self)),
            tenant: tenant.clone(),
            bytes,
            service: Some(bytes),
        })
    }

    /// Non-blocking owned admission for demand batches that can retry or drain before blocking.
    pub fn try_acquire_owned(
        self: &Arc<Self>,
        tenant: &TenantTag,
        bytes: u64,
    ) -> Option<WeightedIoPermit<'static>> {
        let bytes = bytes.max(4096);
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.available == 0 || !state.waiting.is_empty() {
            return None;
        }
        state.clock.activate(tenant);
        state.available -= 1;
        state.reserve(tenant.id(), bytes);
        Some(WeightedIoPermit {
            limiter: LimiterRef::Owned(Arc::clone(self)),
            tenant: tenant.clone(),
            bytes,
            service: Some(bytes),
        })
    }

    /// Synchronous owned admission for kernel-asynchronous reads (e.g. `io_uring`) whose
    /// completion is reaped after submission while the permit stays pinned to the in-flight slot.
    pub fn acquire_blocking_owned(
        self: &Arc<Self>,
        tenant: &TenantTag,
        bytes: u64,
        deadline: QueryDeadline,
    ) -> exn::Result<WeightedIoPermit<'static>, IoError> {
        if deadline.remaining_ms() == Some(0) {
            return Err(expired().into());
        }
        let bytes = bytes.max(4096);
        if let Some(mut waiter) = self.enqueue(tenant, bytes) {
            waiter.notification.wait_blocking(deadline)?;
            if deadline.remaining_ms() == Some(0) {
                return Err(expired().into());
            }
            waiter.accepted = true;
        }
        Ok(WeightedIoPermit {
            limiter: LimiterRef::Owned(Arc::clone(self)),
            tenant: tenant.clone(),
            bytes,
            service: Some(bytes),
        })
    }

    /// Synchronous callers sleep only when the resource is busy.
    pub fn acquire_blocking(
        &self,
        tenant: &TenantTag,
        bytes: u64,
        deadline: QueryDeadline,
    ) -> exn::Result<WeightedIoPermit<'_>, IoError> {
        if deadline.remaining_ms() == Some(0) {
            return Err(expired().into());
        }
        if let Some(mut waiter) = self.enqueue(tenant, bytes) {
            waiter.notification.wait_blocking(deadline)?;
            if deadline.remaining_ms() == Some(0) {
                return Err(expired().into());
            }
            waiter.accepted = true;
        }
        Ok(self.permit(tenant, bytes))
    }

    fn permit(&self, tenant: &TenantTag, bytes: u64) -> WeightedIoPermit<'_> {
        let bytes = bytes.max(4096);
        WeightedIoPermit {
            limiter: LimiterRef::Borrowed(self),
            tenant: tenant.clone(),
            bytes,
            service: Some(bytes),
        }
    }

    /// Number of granted I/O permits and cumulative charged bytes, by tenant.
    pub fn snapshot(&self) -> Vec<TenantWfqSnapshot> {
        self.statistics().tenants
    }
    pub fn statistics(&self) -> IoQueueSnapshot {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let mut entries = state.clock.snapshot();
        for row in &mut entries {
            // A popped waiter owns its grant even before its next poll.
            row.active_refs -= state.waiting.get(&row.tenant_id).map_or(0, VecDeque::len);
        }
        let weight: u64 = entries
            .iter()
            .filter(|r| r.active_refs > 0)
            .map(|r| u64::from(r.weight))
            .sum();
        for row in &mut entries {
            row.effective_share_pct = if row.active_refs > 0 && weight != 0 {
                100.0 * f64::from(row.weight) / weight as f64
            } else {
                0.0
            };
        }
        IoQueueSnapshot {
            capacity: state.capacity,
            in_flight: state.capacity - state.available,
            peak_in_flight: state.peak,
            queued: state.waiting.values().map(VecDeque::len).sum(),
            wait_micros: state.wait_micros,
            tenants: entries,
        }
    }
}
impl Drop for WeightedIoPermit<'_> {
    fn drop(&mut self) {
        let limiter = match &self.limiter {
            LimiterRef::Owned(queue) => queue.as_ref(),
            LimiterRef::Borrowed(queue) => *queue,
        };
        let mut state = limiter.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(service) = self.service {
            state.clock.charge(&self.tenant, service);
        }
        state.clock.deactivate(&self.tenant);
        state.retire(self.tenant.id(), self.bytes);
        let next = state.release_slot();
        drop(state);
        if let Some(w) = next {
            w.notify();
        }
    }
}

fn expired() -> IoError {
    IoError::new(
        goose_ir::ErrorCode::Cancelled,
        "I/O admission deadline expired",
    )
}

#[derive(Default)]
struct Signal {
    state: Mutex<(bool, Option<Waker>)>,
    changed: Condvar,
}
impl Signal {
    fn notify(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.0 = true;
        let waker = state.1.take();
        drop(state);
        self.changed.notify_one();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
    async fn wait(&self) {
        std::future::poll_fn(|cx| {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.0 {
                return Poll::Ready(());
            }
            state.1 = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
    fn wait_blocking(&self, deadline: QueryDeadline) -> exn::Result<(), IoError> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ms) = deadline.remaining_ms() {
            let (observed, _) = self
                .changed
                .wait_timeout_while(state, Duration::from_millis(ms), |s| !s.0)
                .unwrap_or_else(|e| e.into_inner());
            if !observed.0 {
                return Err(expired().into());
            }
        } else {
            drop(
                self.changed
                    .wait_while(state, |s| !s.0)
                    .unwrap_or_else(|e| e.into_inner()),
            );
        }
        Ok(())
    }
}

impl WeightedIoPermit<'_> {
    pub fn set_service(&mut self, transferred: Option<u64>) {
        self.service = transferred.map(|n| n.max(4096));
    }
}

/// Independent physical resource queues sharing the same tenant arbitration.
pub struct HostIoScheduler {
    object_capacity: usize,
    pub catalog: WeightedIoLimiter,
    pub objects: Arc<WeightedIoLimiter>,
    pub network: WeightedIoLimiter,
    pub network_receive: WeightedIoLimiter,
    pub devices: Arc<DeviceQueues>,
}
pub struct DeviceQueues {
    disk_capacity: usize,
    disks: Mutex<HashMap<u64, Weak<WeightedIoLimiter>>>,
}

impl HostIoScheduler {
    pub const DEFAULT_CAPACITY: usize = 128;
    pub fn new(objects: usize, disk: usize, network: usize) -> Self {
        Self {
            object_capacity: objects.max(1),
            catalog: WeightedIoLimiter::new(network),
            objects: Arc::new(WeightedIoLimiter::new(objects)),
            network: WeightedIoLimiter::new(network),
            network_receive: WeightedIoLimiter::new(network),
            devices: Arc::new(DeviceQueues::new(disk)),
        }
    }
    pub fn object_capacity(&self) -> usize {
        self.object_capacity
    }
    pub fn current() -> Arc<Self> {
        GlobalContext::current().extension_or_init(|_| Self::default())
    }
}
impl DeviceQueues {
    pub fn new(capacity: usize) -> Self {
        Self {
            disk_capacity: capacity,
            disks: Default::default(),
        }
    }
    pub fn active_devices(&self) -> Vec<(u64, Arc<WeightedIoLimiter>)> {
        let disks = self.disks.lock().unwrap_or_else(|e| e.into_inner());
        let mut active = disks
            .iter()
            .filter_map(|(&id, queue)| queue.upgrade().map(|q| (id, q)))
            .collect::<Vec<_>>();
        active.sort_unstable_by_key(|(id, _)| *id);
        active
    }
    pub fn disk(&self, id: u64) -> Arc<WeightedIoLimiter> {
        let mut disks = self.disks.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(queue) = disks.get(&id).and_then(Weak::upgrade) {
            return queue;
        }
        disks.retain(|_, queue| queue.strong_count() != 0);
        let queue = Arc::new(WeightedIoLimiter::new(self.disk_capacity));
        disks.insert(id, Arc::downgrade(&queue));
        queue
    }
}
impl Default for HostIoScheduler {
    fn default() -> Self {
        Self::new(
            Self::DEFAULT_CAPACITY,
            Self::DEFAULT_CAPACITY,
            Self::DEFAULT_CAPACITY,
        )
    }
}
