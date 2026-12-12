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
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fastant::Instant;
use goose_ir::ErrorCode;
use goose_ir::TenantTag;
use goose_ir::WfqClock;
use goose_vector::QueryDeadline;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::error::ExecError;

/// Stage admission is bounded by the handler pool and the worker's execution memory budget.
pub fn worker_capacity(drivers: usize, stage_memory_bytes: Option<usize>) -> usize {
    let transport = super::transport::pool_sizes(drivers.min(super::transport::host_cpus())).0;
    match (worker_memory_budget(), stage_memory_bytes) {
        (Some(bytes), Some(per_stage)) => transport.min((bytes / per_stage.max(1)).max(1)),
        _ => transport,
    }
}

pub(super) fn worker_memory_budget() -> Option<usize> {
    goose_ir::GlobalContext::current()
        .memory_capacity_bytes()
        .map(|n| n / 2)
}

pub(crate) const EVENT_HISTORY: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum SlotAction {
    Requested = 1,
    Granted = 2,
    Released = 3,
    Withdrawn = 4,
    Started = 5,
    StagePublished = 6,
    StageRetired = 7,
}

impl SlotAction {
    pub(super) fn decode(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Requested),
            2 => Some(Self::Granted),
            3 => Some(Self::Released),
            4 => Some(Self::Withdrawn),
            5 => Some(Self::Started),
            6 => Some(Self::StagePublished),
            7 => Some(Self::StageRetired),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct SlotEvent {
    pub sequence: u64,
    pub elapsed_ns: u64,
    pub ticket: u64,
    pub job: u64,
    pub stage: u64,
    pub tenant: String,
    pub action: SlotAction,
    pub occupied: usize,
    pub pending: usize,
}

pub use crate::pool::DriverUsage;

#[derive(Clone, Debug)]
pub struct SlotSnapshot {
    pub occupied: usize,
    pub pending: usize,
    pub elapsed_ns: u64,
    pub capacity: usize,
    pub peak: usize,
    pub conflicts: u64,
    pub events: Vec<SlotEvent>,
    pub drivers: Vec<DriverUsage>,
    pub remote_payload_bytes: u64,
    pub remote_read_ns: u64,
    pub thread_cpu_clock: bool,
}

struct Ticket {
    demand_order: u64,
    work: (u64, u64),
    started: bool,
    tenant: TenantTag,
    granted: bool,
}

struct Tenant {
    demand: usize,
    running: usize,
    tag: TenantTag,
}

struct State {
    clock: WfqClock,
    start: Instant,
    accounted: Instant,
    tenants: BTreeMap<String, Tenant>,
    tickets: BTreeMap<u64, Ticket>,
    next_demand: u64,
    next_ticket: u64,
    occupied: usize,
    peak: usize,
    conflicts: u64,
    sequence: u64,
    events: VecDeque<SlotEvent>,
}

impl State {
    fn account(&mut self, now: Instant) {
        let dt = now
            .duration_since(self.accounted)
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        self.accounted = now;
        for tenant in self.tenants.values().filter(|t| t.running != 0) {
            self.clock
                .charge(&tenant.tag, dt.saturating_mul(tenant.running as u64));
        }
    }

    fn event(
        &mut self,
        now: Instant,
        ticket: u64,
        work: (u64, u64),
        tenant: &TenantTag,
        action: SlotAction,
    ) {
        self.sequence += 1;
        if self.events.len() == EVENT_HISTORY {
            self.events.pop_front();
        }
        self.events.push_back(SlotEvent {
            sequence: self.sequence,
            elapsed_ns: now.duration_since(self.start).as_nanos() as u64,
            ticket,
            job: work.0,
            stage: work.1,
            tenant: tenant.id().to_owned(),
            action,
            occupied: self.occupied,
            pending: self.tickets.len() - self.occupied,
        });
    }

    fn grant(&mut self, capacity: usize, now: Instant) {
        while self.occupied < capacity {
            let candidate = self
                .tickets
                .iter()
                .filter(|(_, t)| !t.granted)
                .min_by_key(|(id, t)| {
                    (
                        self.tenants[t.tenant.id()].running > 0,
                        self.clock.vruntime(t.tenant.id()),
                        self.tenants[t.tenant.id()].running,
                        t.demand_order,
                        **id,
                    )
                })
                .map(|(&id, t)| (id, t.tenant.clone()));
            let Some((id, tenant)) = candidate else { break };
            self.tickets.get_mut(&id).expect("selected ticket").granted = true;
            self.tenants
                .get_mut(tenant.id())
                .expect("active tenant")
                .running += 1;
            self.occupied += 1;
            self.peak = self.peak.max(self.occupied);
            self.event(
                now,
                id,
                self.tickets[&id].work,
                &tenant,
                SlotAction::Granted,
            );
        }
    }
}

/// A single allocator is shared by all incoming coordinator connections to this worker.
pub(crate) struct WorkerSlots {
    capacity: usize,
    state: Mutex<State>,
    changed: Condvar,
}

impl WorkerSlots {
    pub(crate) fn new(capacity: usize) -> Self {
        let now = Instant::now();
        Self {
            capacity: capacity.max(1),
            state: Mutex::new(State {
                clock: WfqClock::new(0),
                start: now,
                accounted: now,
                tenants: BTreeMap::new(),
                tickets: BTreeMap::new(),
                next_demand: 0,
                next_ticket: 0,
                occupied: 0,
                peak: 0,
                conflicts: 0,
                sequence: 0,
                events: VecDeque::new(),
            }),
            changed: Condvar::new(),
        }
    }

    pub(super) fn has_demand(&self) -> bool {
        !self.state.lock().tenants.is_empty()
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(crate) fn snapshot(&self, after: u64) -> SlotSnapshot {
        let mut state = self.state.lock();
        state.account(Instant::now());
        SlotSnapshot {
            occupied: state.occupied,
            pending: state.tickets.len() - state.occupied,
            elapsed_ns: state.accounted.duration_since(state.start).as_nanos() as u64,
            capacity: self.capacity,
            peak: state.peak,
            conflicts: state.conflicts,
            drivers: Vec::new(),
            remote_payload_bytes: 0,
            remote_read_ns: 0,
            thread_cpu_clock: goose_ir::GlobalContext::current()
                .thread_cpu_time_ns()
                .is_some(),
            events: state
                .events
                .iter()
                .filter(|e| e.sequence > after)
                .cloned()
                .collect(),
        }
    }

    pub(crate) fn demand(
        self: &Arc<Self>,
        tag: TenantTag,
        work: (u64, u64),
        cancelled: Arc<AtomicBool>,
        deadline: QueryDeadline,
    ) -> Result<Arc<SlotDemand>, ExecError> {
        let mut state = self.state.lock();
        state.account(Instant::now());
        if state
            .tenants
            .get(tag.id())
            .is_some_and(|t| t.tag.weight() != tag.weight())
        {
            state.conflicts += 1;
            return Err(ExecError::new(
                ErrorCode::CasConflict,
                "Tenant has a different active worker slot weight",
            ));
        }
        state.clock.activate(&tag);
        state
            .tenants
            .entry(tag.id().to_owned())
            .or_insert_with(|| Tenant {
                demand: 0,
                running: 0,
                tag: tag.clone(),
            })
            .demand += 1;
        let order = state.next_demand;
        state.event(
            Instant::now(),
            order,
            work,
            &tag,
            SlotAction::StagePublished,
        );
        state.next_demand += 1;
        Ok(Arc::new(SlotDemand {
            order,
            work,
            slots: self.clone(),
            tag,
            cancelled,
            deadline,
        }))
    }
}

pub(crate) struct SlotDemand {
    order: u64,
    work: (u64, u64),
    slots: Arc<WorkerSlots>,
    tag: TenantTag,
    cancelled: Arc<AtomicBool>,
    deadline: QueryDeadline,
}

impl Drop for SlotDemand {
    fn drop(&mut self) {
        let mut state = self.slots.state.lock();
        state.account(Instant::now());
        let tenant = state.tenants.get_mut(self.tag.id()).expect("active demand");
        tenant.demand -= 1;
        if tenant.demand == 0 {
            state.tenants.remove(self.tag.id());
        }
        state.clock.deactivate(&self.tag);
        state.event(
            Instant::now(),
            self.order,
            self.work,
            &self.tag,
            SlotAction::StageRetired,
        );
    }
}

impl SlotDemand {
    fn check(&self) -> Result<(), ExecError> {
        if self.cancelled.load(Ordering::Acquire) || self.deadline.remaining_ms() == Some(0) {
            return Err(ExecError::new(
                ErrorCode::Cancelled,
                "Worker slot request cancelled",
            ));
        }
        Ok(())
    }

    pub(crate) fn request(self: &Arc<Self>) -> Result<SlotTicket, ExecError> {
        self.check()?;
        let mut state = self.slots.state.lock();
        let now = Instant::now();
        state.account(now);
        let id = state.next_ticket;
        state.next_ticket += 1;
        state.tickets.insert(
            id,
            Ticket {
                demand_order: self.order,
                work: self.work,
                started: false,
                tenant: self.tag.clone(),
                granted: false,
            },
        );
        state.event(now, id, self.work, &self.tag, SlotAction::Requested);
        state.grant(self.slots.capacity, now);
        self.slots.changed.notify_all();
        Ok(SlotTicket {
            id,
            demand: self.clone(),
        })
    }

    pub(crate) fn acquire(self: &Arc<Self>) -> Result<SlotTicket, ExecError> {
        let ticket = self.request()?;
        let mut state = self.slots.state.lock();
        while !state.tickets[&ticket.id].granted {
            self.check()?;
            self.slots
                .changed
                .wait_for(&mut state, self.deadline.cap(Duration::from_millis(50)));
        }
        self.check()?;
        ticket.start(&mut state);
        Ok(ticket)
    }
}

pub(crate) struct SlotTicket {
    demand: Arc<SlotDemand>,
    id: u64,
}

impl SlotTicket {
    pub(super) fn granted(&self) -> bool {
        self.start(&mut self.demand.slots.state.lock())
    }

    fn start(&self, state: &mut State) -> bool {
        let entry = state.tickets.get_mut(&self.id).expect("live slot ticket");
        if !entry.granted {
            return false;
        }
        if !entry.started {
            entry.started = true;
            state.event(
                Instant::now(),
                self.id,
                self.demand.work,
                &self.demand.tag,
                SlotAction::Started,
            );
        }
        true
    }
}

impl Drop for SlotTicket {
    fn drop(&mut self) {
        let slots = &self.demand.slots;
        let mut state = slots.state.lock();
        let now = Instant::now();
        state.account(now);
        let ticket = state.tickets.remove(&self.id).expect("live slot ticket");
        if ticket.granted {
            state.occupied -= 1;
            state
                .tenants
                .get_mut(ticket.tenant.id())
                .expect("active tenant")
                .running -= 1;
        }
        state.event(
            now,
            self.id,
            ticket.work,
            &ticket.tenant,
            if ticket.granted {
                SlotAction::Released
            } else {
                SlotAction::Withdrawn
            },
        );
        state.grant(slots.capacity, now);
        slots.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_accounts_for_memory_independently_of_driver_count() {
        let host = goose_ir::GlobalContext::isolated()
            .parallelism(8)
            .cgroup_memory_limit_bytes(Some(1 << 30))
            .build();
        let _host = host.enter();
        assert_eq!(worker_capacity(8, Some(256 << 20)), 2);
        assert_eq!(worker_memory_budget(), Some(512 << 20));
        assert_eq!(worker_capacity(8, Some(1 << 30)), 1);
        assert!(worker_capacity(8, None) > 2);
    }

    #[test]
    fn grants_across_connections_charge_running_slots_and_reject_weight_drift() {
        let worker = Arc::new(WorkerSlots::new(2));
        let open = |id: &str, weight| {
            worker.demand(
                TenantTag::new(id, weight).unwrap(),
                (1, 1),
                Arc::new(AtomicBool::new(false)),
                QueryDeadline::default(),
            )
        };
        let first = open("shared", 4).unwrap();
        let second = open("shared", 4).unwrap();
        let a = first.acquire().unwrap();
        let b = second.acquire().unwrap();
        let other = open("other", 1).unwrap();
        let waiting = other.request().unwrap();
        assert!(!waiting.granted());
        assert!(matches!(
            open("shared", 1),
            Err(ExecError {
                code: ErrorCode::CasConflict,
                ..
            })
        ));
        let withdrawn = second.request().unwrap();
        assert!(!withdrawn.granted());
        drop(withdrawn);
        let snapshot = worker.snapshot(0);
        assert_eq!(
            (snapshot.capacity, snapshot.peak, snapshot.conflicts),
            (2, 2, 1)
        );
        drop(a);
        assert!(waiting.granted());
        assert_eq!(worker.state.lock().occupied, 2);
        drop((b, first, second));
        assert!(open("shared", 1).is_ok());
        drop(waiting);
        let state = worker.state.lock();
        assert_eq!(state.occupied, 0);
        assert!(
            state
                .clock
                .snapshot()
                .iter()
                .find(|t| t.tenant_id == "shared")
                .unwrap()
                .total_cost
                > 0
        );
    }

    #[test]
    fn runnable_quanta_of_an_earlier_stage_go_first_within_a_tenant() {
        let slots = Arc::new(WorkerSlots::new(1));
        let open = |job| {
            slots
                .demand(
                    TenantTag::default(),
                    (job, 1),
                    Arc::new(AtomicBool::new(false)),
                    QueryDeadline::default(),
                )
                .unwrap()
        };
        let first = open(1);
        let second = open(2);
        let occupied = first.acquire().unwrap();
        let later = second.request().unwrap();
        let next = first.request().unwrap();
        drop(occupied);
        assert!(next.granted());
        assert!(!later.granted());
        drop(next);
        assert!(later.granted());
    }

    #[test]
    fn cancelling_queued_demand_leaves_the_running_attempt_in_its_slot() {
        let worker = Arc::new(WorkerSlots::new(1));
        let cancelled = Arc::new(AtomicBool::new(false));
        let demand = worker
            .demand(
                TenantTag::default(),
                (1, 1),
                cancelled.clone(),
                QueryDeadline::default(),
            )
            .unwrap();
        let first = demand.acquire().unwrap();
        cancelled.store(true, Ordering::Release);
        assert!(matches!(
            demand.acquire(),
            Err(ExecError {
                code: ErrorCode::Cancelled,
                ..
            })
        ));
        assert_eq!(worker.state.lock().occupied, 1);
        drop(first);
        assert_eq!(worker.state.lock().occupied, 0);
    }
}
