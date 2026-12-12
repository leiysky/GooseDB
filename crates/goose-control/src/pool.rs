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
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;
use std::time::Duration;

use fastant::Instant;
use goose_io::TableSource;
use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use parking_lot::Condvar;
use parking_lot::Mutex;
use serde::Deserialize;
use serde::Serialize;

use crate::ClusterState;
use crate::ControlError;
use crate::JobState;
use crate::WorkerEntry;
use crate::WorkerLifecycleState;
use crate::provisioner::DesiredPoolState;
use crate::provisioner::WorkerProvisioner;
use crate::routing::WorkerDemand;

pub const DEFAULT_COLD_SCALE_OUT_THRESHOLD_BYTES: u64 = 1024 * 1024 * 1024;
/// Provisioning demand estimate for workers that have not registered yet.
pub const DEFAULT_SLOTS_PER_WORKER: usize = 4;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PoolConfig {
    pub min_workers: usize,
    pub max_workers: usize,
    pub idle_ttl_secs: u64,
    pub scale_out_threshold_bytes: u64,
    pub cold_scale_out_threshold_bytes: u64,
    pub target_bytes_per_worker: u64,
    pub slots_per_worker: usize,
    pub provision_grace_secs: u64,
    pub provision_timeout_secs: u64,
    pub oom_retry_enabled: bool,
    pub local_fallback_on_timeout: bool,
}
impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            min_workers: 0,
            max_workers: 16,
            idle_ttl_secs: 120,
            scale_out_threshold_bytes: crate::DEFAULT_SCALE_OUT_THRESHOLD_BYTES,
            cold_scale_out_threshold_bytes: DEFAULT_COLD_SCALE_OUT_THRESHOLD_BYTES,
            target_bytes_per_worker: 256 << 20,
            slots_per_worker: DEFAULT_SLOTS_PER_WORKER,
            provision_grace_secs: 3,
            provision_timeout_secs: 60,
            oom_retry_enabled: true,
            local_fallback_on_timeout: true,
        }
    }
}
impl PoolConfig {
    pub fn validate(&self) -> exn::Result<(), ControlError> {
        if self.min_workers > self.max_workers
            || self.target_bytes_per_worker == 0
            || self.slots_per_worker == 0
        {
            return Err(exn::Exn::new(ControlError::invalid_sql(
                "Invalid pool worker limits, slots_per_worker, or target bytes",
            )));
        }
        Ok(())
    }
    pub fn effective_cold_threshold_bytes(&self) -> u64 {
        self.cold_scale_out_threshold_bytes
            .max(self.scale_out_threshold_bytes)
    }
    pub fn needed(&self, distributed: bool, bytes: u64, splits: Option<usize>) -> usize {
        if !distributed || bytes < self.scale_out_threshold_bytes || self.max_workers == 0 {
            return 0;
        }
        usize::try_from(bytes.div_ceil(self.target_bytes_per_worker))
            .unwrap_or(usize::MAX)
            .max(1)
            .min(self.max_workers)
            .min(splits.unwrap_or(usize::MAX).max(1))
    }
    pub(crate) fn retry(&self, read_only: bool, used: usize, code: ErrorCode) -> Option<usize> {
        let retryable = code == ErrorCode::MemoryLimitExceeded;
        (read_only && self.oom_retry_enabled && used > 0 && used < self.max_workers && retryable)
            .then(|| used.saturating_mul(2).min(self.max_workers))
    }
}
pub(crate) fn split_count(
    plan: &LogicalPlan,
    catalog: &std::collections::HashMap<String, Arc<dyn TableSource>>,
    size: usize,
) -> Option<usize> {
    let mut total = 0usize;
    plan.try_visit(&mut |node| -> Result<(), ()> {
        if let LogicalPlan::TableScan(scan) = node {
            let count = catalog
                .get(&scan.table_name)
                .ok_or(())?
                .estimated_split_count(scan.projection.as_deref(), &scan.filters, size)
                .map_err(|_| ())?;
            total = total.saturating_add(count);
        }
        Ok(())
    })
    .ok()?;
    Some(total)
}
struct Waiting {
    tenant: goose_ir::TenantTag,
    need: usize,
    bytes: u64,
    since: Instant,
}
impl Waiting {
    fn priority_at(&self, id: u64, now: Instant) -> (bool, u64, u64) {
        let old = now.saturating_duration_since(self.since) >= Duration::from_secs(30);
        (!old, if old { id } else { self.bytes }, id)
    }
}
struct PrewarmHint {
    workers: usize,
    expires_at: Instant,
}
struct ActiveLease {
    tenant: goose_ir::TenantTag,
    width: usize,
    provisioning_target: usize,
}
struct State {
    clock: goose_ir::WfqClock,
    pending: BTreeMap<u64, Waiting>,
    active_leases: BTreeMap<u64, ActiveLease>,
    leased_slots: BTreeMap<String, usize>,
    prewarm: Option<PrewarmHint>,
    stopped: bool,
    epoch: u64,
    provisioning: BTreeSet<u64>,
}
impl Default for State {
    fn default() -> Self {
        Self {
            clock: goose_ir::WfqClock::new(1000),
            pending: Default::default(),
            active_leases: Default::default(),
            leased_slots: Default::default(),
            prewarm: None,
            stopped: false,
            epoch: 0,
            provisioning: Default::default(),
        }
    }
}
impl State {
    fn head(&self) -> Option<u64> {
        self.head_at(Instant::now())
    }

    fn head_at(&self, now: Instant) -> Option<u64> {
        self.pending
            .iter()
            .min_by_key(|(id, waiting)| {
                let (young, bytes, id) = waiting.priority_at(**id, now);
                (
                    young,
                    if young {
                        self.clock.vruntime(waiting.tenant.id())
                    } else {
                        0
                    },
                    if young { waiting.tenant.id() } else { "" },
                    bytes,
                    id,
                )
            })
            .map(|(&id, _)| id)
    }

    fn slots_on(&self, worker_id: &str) -> usize {
        self.leased_slots.get(worker_id).copied().unwrap_or(0)
    }

    fn total_leased_slots(&self) -> usize {
        self.leased_slots
            .values()
            .copied()
            .fold(0, usize::saturating_add)
    }

    fn active_prewarm_workers(&self) -> usize {
        self.prewarm
            .as_ref()
            .filter(|hint| Instant::now() < hint.expires_at)
            .map_or(0, |hint| hint.workers)
    }

    fn demand(&self, limits: &PoolConfig) -> usize {
        let max_single_job_need = self
            .active_leases
            .values()
            .map(|lease| lease.provisioning_target)
            .chain(self.pending.values().map(|job| job.need))
            .max()
            .unwrap_or(0);
        let pending_slots = self
            .pending
            .values()
            .map(|job| job.need)
            .fold(0usize, usize::saturating_add);
        let active_demand = self
            .active_leases
            .values()
            .map(|lease| lease.provisioning_target)
            .fold(0usize, usize::saturating_add);
        let total_slot_demand = active_demand.saturating_add(pending_slots);
        let slot_workers = total_slot_demand.div_ceil(limits.slots_per_worker.max(1));
        let prewarm_workers = self.active_prewarm_workers();
        max_single_job_need
            .max(slot_workers)
            .max(prewarm_workers)
            .clamp(limits.min_workers, limits.max_workers)
    }

    fn release_worker_slots(&mut self, ids: &[String]) -> Vec<String> {
        let mut now_idle = Vec::new();
        for id in ids {
            if let Some(count) = self.leased_slots.get_mut(id) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.leased_slots.remove(id);
                    now_idle.push(id.clone());
                }
            }
        }
        now_idle
    }
}
pub(crate) struct Pool {
    pub cfg: PoolConfig,
    name: &'static str,
    url: String,
    state: Mutex<State>,
    changed: Condvar,
}
pub struct PoolGuard {
    pool: Arc<Pool>,
    thread: Option<JoinHandle<()>>,
}
impl Drop for PoolGuard {
    fn drop(&mut self) {
        {
            let mut state = self.pool.state.lock();
            state.stopped = true;
            self.pool.notify(&mut state);
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}
/// Armed before invoking user status callbacks or inspecting workers. Declared
/// before the state lock, so unwinding unlocks the pool before rollback.
struct Registration<'a> {
    pool: &'a Pool,
    tenant: &'a goose_ir::TenantTag,
    job_id: u64,
    armed: bool,
}
impl Drop for Registration<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut s = self.pool.state.lock();
        s.pending.remove(&self.job_id);
        s.provisioning.remove(&self.job_id);
        s.clock.deactivate(self.tenant);
        self.pool.notify(&mut s);
    }
}

pub(crate) struct Lease<'a> {
    tenant: goose_ir::TenantTag,
    granted: Instant,
    pool: &'a Pool,
    cluster: &'a ClusterState,
    job_id: u64,
    ids: Vec<String>,
    pub addrs: Vec<String>,
}
impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut state = self.pool.state.lock();
        state.active_leases.remove(&self.job_id);
        state.clock.charge(
            &self.tenant,
            (self.ids.len() as u64).saturating_mul(self.granted.elapsed().as_millis() as u64),
        );
        state.clock.deactivate(&self.tenant);
        let now_idle = state.release_worker_slots(&self.ids);
        if !now_idle.is_empty() {
            self.cluster.release_idle(&now_idle);
        }
        self.pool.notify(&mut state);
    }
}
pub(crate) enum AcquireOutcome<'a> {
    Leased(Lease<'a>),
    TimedOut,
}
pub(super) enum WarmAdmission<'a> {
    Unavailable,
    Local,
    Published(Lease<'a>),
}
impl Pool {
    // Rank the same worker snapshot used to grant capacity. A local publication
    // covers the gap before worker heartbeat activity becomes visible.
    fn ranked_workers(
        &self,
        state: &State,
        mut workers: Vec<WorkerEntry>,
    ) -> (Vec<WorkerEntry>, usize) {
        let busy = |w: &WorkerEntry| state.slots_on(&w.worker_id) > 0 || !w.idle_for_extra_work();
        workers.sort_by_cached_key(|w| {
            (
                busy(w),
                state.slots_on(&w.worker_id),
                w.active_tasks,
                std::cmp::Reverse(w.cpu_cores),
                w.registered_at_ms,
                w.worker_id.clone(),
            )
        });
        let unfilled = !state.pending.is_empty();
        let idle = if unfilled {
            0
        } else {
            workers.iter().take_while(|w| !busy(w)).count()
        };
        (workers, idle)
    }

    pub(super) fn preview_width(&self, cluster: &ClusterState, demand: &WorkerDemand) -> usize {
        if demand.cold == 0 {
            return 0;
        }
        let state = self.state.lock();
        let (workers, idle) = self.ranked_workers(&state, cluster.healthy_workers());
        if workers.is_empty() {
            demand.cold
        } else {
            demand.warm_width(&self.cfg, &workers, idle, demand.cold)
        }
    }

    pub(super) fn try_publish_warm<'a>(
        &'a self,
        cluster: &'a ClusterState,
        id: u64,
        demand: &WorkerDemand,
        required: usize,
        retry: bool,
    ) -> WarmAdmission<'a> {
        let mut state = self.state.lock();
        let snapshot = cluster.list_workers();
        let limit = self.cfg.slots_per_worker.max(1);
        let reason = |w: &WorkerEntry| match w.state {
            crate::cluster::WorkerLifecycleState::Offline => w.offline_reason.or(Some("offline")),
            crate::cluster::WorkerLifecycleState::Joining => Some("joining"),
            crate::cluster::WorkerLifecycleState::Draining => Some("draining"),
            _ if state.slots_on(&w.worker_id) >= limit => Some("slots_leased"),
            _ if limit == 1 && w.active_tasks > 0 => Some("active_tasks"),
            _ => None,
        };
        goose_io::execution_log::event("admission_candidates", || {
            serde_json::json!({
                "job_id":id,"requested_workers":required,"retry":retry,"candidates":snapshot.iter().map(|w| {
                    serde_json::json!({"worker_id":w.worker_id,"state":w.state,"excluded_reason":reason(w),
                        "rpc_addr":w.rpc_addr,"instance_id":w.instance_id,
                        "leased_slots":state.slots_on(&w.worker_id),"active_tasks":w.active_tasks,"slot_limit":limit})
                }).collect::<Vec<_>>()
            })
        });
        let healthy = snapshot
            .into_iter()
            .filter(|w| w.state == crate::cluster::WorkerLifecycleState::Healthy)
            .collect();
        let (workers, idle) = self.ranked_workers(&state, healthy);
        // Cold provisioning can continue while a smaller, already-warm cluster runs
        // its first attempt. Busy workers and retries still require the full grant.
        let minimum = if retry {
            required
        } else {
            required.min(workers.len())
        };
        let workers: Vec<_> = workers
            .into_iter()
            .filter(|w| state.slots_on(&w.worker_id) < limit && (limit > 1 || w.active_tasks == 0))
            .collect();
        if state.stopped || !state.pending.is_empty() || minimum == 0 || workers.len() < minimum {
            return WarmAdmission::Unavailable;
        }
        let room = self
            .cfg
            .max_workers
            .saturating_mul(limit)
            .saturating_sub(state.total_leased_slots());
        if room < minimum {
            return WarmAdmission::Unavailable;
        }
        let width = demand.warm_width(&self.cfg, &workers, idle.min(room), required);
        if width == 0 {
            return WarmAdmission::Local;
        }
        if width < required {
            goose_io::execution_log::warning("reduced_worker_count", || {
                serde_json::json!({
                    "job_id":id,"requested_workers":required,"needed_workers":width,
                    "available_workers":workers.len(),"reason":"partial_warm_grant"
                })
            });
        }
        let tenant = goose_ir::TenantTag::current();
        state.clock.activate(&tenant);
        let lease = self.grant(
            &mut state,
            cluster,
            id,
            tenant,
            required,
            workers.into_iter().take(width),
        );
        self.notify(&mut state);
        WarmAdmission::Published(lease)
    }

    fn grant<'a>(
        &'a self,
        state: &mut State,
        cluster: &'a ClusterState,
        id: u64,
        tenant: goose_ir::TenantTag,
        target: usize,
        workers: impl Iterator<Item = WorkerEntry>,
    ) -> Lease<'a> {
        let (ids, addrs): (Vec<_>, Vec<_>) = workers.map(|w| (w.worker_id, w.rpc_addr)).unzip();
        for wid in &ids {
            *state.leased_slots.entry(wid.clone()).or_insert(0) += 1;
        }
        state
            .clock
            .charge(&tenant, (ids.len() as u64).saturating_mul(1000));
        state.active_leases.insert(
            id,
            ActiveLease {
                tenant: tenant.clone(),
                width: ids.len(),
                provisioning_target: target,
            },
        );
        Lease {
            tenant,
            granted: Instant::now(),
            pool: self,
            cluster,
            job_id: id,
            ids,
            addrs,
        }
    }
}
pub(crate) struct PoolMetrics {
    pub desired: DesiredPoolState,
    pub provisioner: &'static str,
    pub provisioning: usize,
    pub queued: usize,
}
impl Pool {
    pub fn start(
        cluster: &Arc<ClusterState>,
        cfg: PoolConfig,
        url: String,
        provisioner: Box<dyn WorkerProvisioner>,
    ) -> exn::Result<PoolGuard, ControlError> {
        cfg.validate()?;
        let pool = Arc::new(Self {
            cfg,
            name: provisioner.name(),
            url,
            state: Mutex::default(),
            changed: Condvar::new(),
        });
        cluster
            .pool
            .set(pool.clone())
            .map_err(|_| ControlError::cas_conflict("Pool already enabled"))?;
        cluster.set_scale_out_threshold_bytes(pool.cfg.scale_out_threshold_bytes);
        let weak = Arc::downgrade(cluster);
        let background = pool.clone();
        let host = goose_ir::GlobalContext::current();
        let thread = std::thread::spawn(move || {
            let _context = host.enter();
            background.reconciler(weak, provisioner)
        });
        Ok(PoolGuard {
            pool,
            thread: Some(thread),
        })
    }
    fn notify(&self, state: &mut State) {
        state.epoch = state.epoch.wrapping_add(1);
        self.changed.notify_all();
    }
    pub fn wake(&self) {
        self.notify(&mut self.state.lock())
    }
    pub fn record_prewarm(&self, workers: usize) {
        let target = workers.min(self.cfg.max_workers);
        if target == 0 {
            return;
        }
        let ttl = Duration::from_secs(self.cfg.provision_timeout_secs.max(1));
        let now = Instant::now();
        let mut state = self.state.lock();
        let prev = state
            .prewarm
            .as_ref()
            .filter(|h| now < h.expires_at)
            .map_or(0, |h| h.workers);
        state.prewarm = Some(PrewarmHint {
            workers: prev.max(target),
            expires_at: now + ttl,
        });
        self.notify(&mut state);
    }
    fn metrics_locked(
        &self,
        state: &State,
        workers: &[WorkerEntry],
        shuffle_uri: Option<String>,
    ) -> PoolMetrics {
        let demand = state.demand(&self.cfg);
        let mut draining: Vec<_> = workers
            .iter()
            .filter(|w| w.state == WorkerLifecycleState::Draining)
            .collect();
        draining.sort_by_key(|w| std::cmp::Reverse((w.registered_at_ms, w.generation)));
        let live = workers
            .iter()
            .filter(|w| {
                matches!(
                    w.state,
                    WorkerLifecycleState::Joining | WorkerLifecycleState::Healthy
                )
            })
            .count();
        PoolMetrics {
            desired: DesiredPoolState {
                desired_workers: demand.max(live).min(self.cfg.max_workers),
                min_workers: self.cfg.min_workers,
                max_workers: self.cfg.max_workers,
                drain_worker_ids: draining.iter().map(|w| w.worker_id.clone()).collect(),
                coordinator_http_url: self.url.clone(),
                shuffle_uri,
            },
            provisioner: self.name,
            provisioning: state.provisioning.len(),
            queued: state.pending.len() - state.provisioning.len(),
        }
    }
    pub fn metrics_for(&self, workers: &[WorkerEntry]) -> PoolMetrics {
        let state = self.state.lock();
        self.metrics_locked(&state, workers, None)
    }

    /// Pending jobs and held worker slots for each tenant in the pool clock.
    pub(crate) fn tenant_slots(&self) -> Vec<(goose_ir::TenantWfqSnapshot, usize, usize)> {
        let state = self.state.lock();
        let mut counts = BTreeMap::<&str, (usize, usize)>::new();
        for w in state.pending.values() {
            counts.entry(w.tenant.id()).or_default().0 += 1;
        }
        for lease in state.active_leases.values() {
            counts.entry(lease.tenant.id()).or_default().1 += lease.width;
        }
        state
            .clock
            .snapshot()
            .into_iter()
            .map(|row| {
                let (queued, leased) = counts
                    .get(row.tenant_id.as_str())
                    .copied()
                    .unwrap_or_default();
                (row, queued, leased)
            })
            .collect()
    }
    fn reconciler(&self, cluster: Weak<ClusterState>, provisioner: Box<dyn WorkerProvisioner>) {
        let provisioner: Arc<dyn WorkerProvisioner> = Arc::from(provisioner);
        let mut excess_since = BTreeMap::new();
        let mut sent = None;
        let mut retry = Instant::now();
        let mut next_poll: Option<Instant> = None;
        let poll_interval = provisioner.poll_interval();
        loop {
            let (desired, epoch, can_reconcile) = {
                let mut state = self.state.lock();
                if state.stopped {
                    break;
                }
                let Some(cluster) = cluster.upgrade() else {
                    break;
                };
                if !cluster.reconcile_enabled() {
                    excess_since.clear();
                    (None, state.epoch, false)
                } else {
                    let mut healthy = cluster.healthy_workers();
                    if let Some(hint) = &state.prewarm
                        && (healthy.len() >= hint.workers || Instant::now() >= hint.expires_at)
                    {
                        state.prewarm = None;
                    }
                    let demand = state.demand(&self.cfg);
                    healthy.sort_by_key(|w| (w.registered_at_ms, w.generation));
                    let excess = healthy.len().saturating_sub(demand);
                    let mut excess_now = BTreeSet::new();
                    let ttl = Duration::from_secs(self.cfg.idle_ttl_secs);
                    for w in healthy
                        .iter()
                        .skip(self.cfg.min_workers)
                        .rev()
                        .filter(|w| state.slots_on(&w.worker_id) == 0 && w.active_tasks == 0)
                        .take(excess)
                    {
                        let key = (w.worker_id.clone(), w.generation);
                        let since = excess_since.entry(key.clone()).or_insert_with(Instant::now);
                        excess_now.insert(key);
                        if since.elapsed() >= ttl {
                            cluster.drain_if_idle(w, ttl);
                        }
                    }
                    excess_since.retain(|k, _| excess_now.contains(k));
                    (
                        Some(
                            self.metrics_locked(
                                &state,
                                &cluster.list_workers(),
                                cluster.shuffle_uri(),
                            )
                            .desired,
                        ),
                        state.epoch,
                        true,
                    )
                }
            };
            if !can_reconcile {
                // Reset cached reconcile state so promoting to Leader immediately reconciles.
                sent = None;
                next_poll = None;
            } else if let Some(desired) = desired {
                let now = Instant::now();
                let poll_due = next_poll.is_some_and(|at| now >= at);
                if (sent.as_ref() != Some(&desired) || poll_due) && retry <= now {
                    let prov = Arc::clone(&provisioner);
                    let desired_clone = desired.clone();
                    match goose_io::run_io(async move { prov.reconcile(&desired_clone).await }) {
                        Ok(()) => {
                            sent = Some(desired);
                            next_poll = poll_interval.map(|interval| Instant::now() + interval);
                        }
                        Err(e) => {
                            log::warn!("Pool reconcile failed: {e}");
                            retry = Instant::now() + Duration::from_secs(1);
                            sent = None;
                            next_poll = None;
                        }
                    }
                }
            }
            let mut state = self.state.lock();
            if !state.stopped && state.epoch == epoch {
                self.changed
                    .wait_for(&mut state, Duration::from_millis(200));
            }
        }
    }
    #[cfg(test)]
    pub fn acquire<'a>(
        &'a self,
        cluster: &'a ClusterState,
        id: u64,
        need: usize,
        bytes: u64,
        cancel: Option<&AtomicBool>,
        status: impl FnMut(JobState) -> exn::Result<(), ControlError>,
    ) -> exn::Result<Lease<'a>, ControlError> {
        match self.acquire_outcome(cluster, id, need, bytes, cancel, status)? {
            AcquireOutcome::Leased(lease) => Ok(lease),
            AcquireOutcome::TimedOut => Err(exn::Exn::new(ControlError::transport(
                "Worker provisioning timed out",
            ))),
        }
    }

    pub fn acquire_outcome<'a>(
        &'a self,
        cluster: &'a ClusterState,
        id: u64,
        need: usize,
        bytes: u64,
        cancel: Option<&AtomicBool>,
        mut status: impl FnMut(JobState) -> exn::Result<(), ControlError>,
    ) -> exn::Result<AcquireOutcome<'a>, ControlError> {
        let tenant = goose_ir::TenantTag::current();
        let mut registration = Registration {
            pool: self,
            tenant: &tenant,
            job_id: id,
            armed: false,
        };
        let mut state = self.state.lock();
        state.clock.activate(&tenant);
        registration.armed = true;
        state.pending.insert(
            id,
            Waiting {
                tenant: tenant.clone(),
                need,
                bytes,
                since: Instant::now(),
            },
        );
        self.notify(&mut state);
        let mut previous_status = None;
        let mut provision_started = None;
        let mut first_available = None;
        let slots_limit = self.cfg.slots_per_worker.max(1);
        let max_slots = self.cfg.max_workers.saturating_mul(slots_limit);
        let result = loop {
            if state.stopped || cancel.is_some_and(|f| f.load(Ordering::Acquire)) {
                break Err(exn::Exn::new(ControlError::cancelled("Job cancelled")));
            }
            let head = state.head();
            let room = max_slots.saturating_sub(state.total_leased_slots());
            let job_state = if head != Some(id) || room < need || need > self.cfg.max_workers {
                provision_started = None;
                first_available = None;
                JobState::Queued
            } else {
                let elapsed = provision_started.get_or_insert_with(Instant::now).elapsed();
                let mut free = cluster.healthy_workers();
                free.retain(|w| {
                    state.slots_on(&w.worker_id) < slots_limit
                        && (slots_limit > 1 || w.active_tasks == 0)
                });
                free.sort_by_key(|w| {
                    (
                        state.slots_on(&w.worker_id),
                        w.active_tasks,
                        w.registered_at_ms,
                        w.generation,
                    )
                });
                if free.is_empty() {
                    first_available = None
                }
                if free.len() >= need
                    || (!free.is_empty()
                        && first_available.get_or_insert_with(Instant::now).elapsed()
                            >= Duration::from_secs(self.cfg.provision_grace_secs))
                {
                    free.truncate(need);
                    break Ok(AcquireOutcome::Leased(self.grant(
                        &mut state,
                        cluster,
                        id,
                        tenant.clone(),
                        free.len(),
                        free.into_iter(),
                    )));
                }
                if elapsed >= Duration::from_secs(self.cfg.provision_timeout_secs) {
                    break Ok(AcquireOutcome::TimedOut);
                }
                JobState::Provisioning
            };
            if previous_status != Some(job_state) {
                if job_state == JobState::Provisioning {
                    state.provisioning.insert(id);
                } else {
                    state.provisioning.remove(&id);
                }
                if let Err(e) = status(job_state) {
                    break Err(e);
                }
                previous_status = Some(job_state);
            }
            self.changed
                .wait_for(&mut state, Duration::from_millis(100));
        };
        if !matches!(result, Ok(AcquireOutcome::Leased(_))) {
            state.clock.deactivate(&tenant);
        }
        state.pending.remove(&id);
        state.provisioning.remove(&id);
        self.notify(&mut state);
        registration.armed = false;
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ManualProvisioner;
    #[test]
    fn capacity_bounds_and_retry_guardrails() {
        let c = PoolConfig::default();
        assert_eq!(c.needed(true, (64 << 20) - 1, None), 0);
        assert_eq!(c.needed(true, 64 << 20, None), 1);
        assert_eq!(c.needed(false, u64::MAX, None), 0);
        assert_eq!(c.needed(true, (256 << 20) + 1, None), 2);
        assert_eq!(c.needed(true, u64::MAX, None), 16);
        assert_eq!(c.needed(true, u64::MAX, Some(3)), 3);
        {
            let code = ErrorCode::MemoryLimitExceeded;
            assert_eq!(c.retry(true, 3, code), Some(6));
            assert_eq!(c.retry(true, 15, code), Some(16));
            assert_eq!(c.retry(false, 3, code), None);
            assert_eq!(c.retry(true, 16, code), None);
            assert_eq!(c.retry(true, 0, code), None);
        }
        for code in [
            ErrorCode::Transport,
            ErrorCode::InvalidSql,
            ErrorCode::DataCorruption,
            ErrorCode::Cancelled,
            ErrorCode::Internal,
        ] {
            assert_eq!(c.retry(true, 1, code), None);
        }
        assert_eq!(
            PoolConfig {
                oom_retry_enabled: false,
                ..c
            }
            .retry(true, 1, ErrorCode::MemoryLimitExceeded),
            None
        );
    }
    fn register(c: &ClusterState, id: &str, addr: &str) {
        let w = c
            .start_worker_registration(
                id.into(),
                addr.into(),
                None,
                (1, 1),
                1,
                c.registration_snapshot(id).map(|entry| entry.generation),
            )
            .unwrap();
        c.finish_worker_registration(&w).unwrap();
    }
    #[test]
    fn saturated_queue_admits_shortest_first_and_aged_jobs_take_priority() {
        let c = Arc::new(ClusterState::new(0));
        register(&c, "worker", "addr");
        let cfg = PoolConfig {
            max_workers: 1,
            slots_per_worker: 1,
            ..Default::default()
        };
        let guard = c
            .start_pool(cfg, "http://localhost".into(), Box::new(ManualProvisioner))
            .unwrap();
        let p = &guard.pool;
        let held = p.acquire(&c, 1, 1, 1, None, |_| Ok(())).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            for (id, bytes) in [(2, 900), (3, 10)] {
                let tx = tx.clone();
                let cluster = &*c;
                scope.spawn(move || {
                    let _lease = p.acquire(cluster, id, 1, bytes, None, |_| Ok(())).unwrap();
                    tx.send(id).unwrap();
                });
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            while p.metrics_for(&c.list_workers()).queued != 2 {
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
            drop(held);
            assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), 3);
            assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), 2);
        });
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(31);
        let aged = Waiting {
            tenant: Default::default(),
            need: 1,
            bytes: 900,
            since: t0,
        };
        let fresh = Waiting {
            tenant: Default::default(),
            need: 1,
            bytes: 10,
            since: t1,
        };
        assert!(aged.priority_at(2, t1) < fresh.priority_at(3, t1));
    }
    #[test]
    fn pending_requests_age_across_tenant_weights() {
        let cluster = Arc::new(ClusterState::new(0));
        let guard = cluster
            .start_pool(
                PoolConfig::default(),
                "local".into(),
                Box::new(ManualProvisioner),
            )
            .unwrap();
        let pool = &guard.pool;
        let a = goose_ir::TenantTag::new("bulk", 100).unwrap();
        let b = goose_ir::TenantTag::new("priority", 300).unwrap();
        let mut state = pool.state.lock();
        let now = Instant::now();
        for (id, tag, bytes) in [
            (21, a.clone(), 1),
            (22, b.clone(), 500),
            (23, b.clone(), 50),
        ] {
            state.clock.activate(&tag);
            state.pending.insert(
                id,
                Waiting {
                    tenant: tag,
                    need: 1,
                    bytes,
                    since: now,
                },
            );
        }
        state.clock.charge(&a, 1000);
        let later = now + Duration::from_secs(31);
        assert_eq!(state.head_at(now), Some(23));
        for id in [22, 23] {
            state.pending.get_mut(&id).unwrap().since = later;
        }
        assert_eq!(state.head_at(later), Some(21));
        for id in [21, 22, 23] {
            let w = state.pending.remove(&id).unwrap();
            state.clock.deactivate(&w.tenant);
        }
        drop(state);
    }

    #[test]
    fn panicking_admission_callback_releases_queue_and_tenant_reference() {
        let cluster = Arc::new(ClusterState::new(0));
        let guard = cluster
            .start_pool(
                PoolConfig::default(),
                "local".into(),
                Box::new(ManualProvisioner),
            )
            .unwrap();
        let pool = &guard.pool;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = pool.acquire(&cluster, 101, 1, 20, None, |_| panic!("status failed"));
        }));
        assert!(result.is_err());
        let s = pool.state.lock();
        assert!(s.pending.is_empty() && s.provisioning.is_empty());
        assert_eq!(s.clock.active_tenants(), 0);
        drop(s);
        register(&cluster, "w1", "addr");
        assert_eq!(
            pool.acquire(&cluster, 102, 1, 20, None, |_| Ok(()))
                .unwrap()
                .addrs,
            ["addr"]
        );
    }

    #[test]
    fn warm_publication_uses_idle_splits_without_raising_provisioning_demand() {
        let cluster = Arc::new(ClusterState::new(0));
        let cfg = PoolConfig {
            max_workers: 4,
            scale_out_threshold_bytes: 0,
            ..Default::default()
        };
        let guard = cluster
            .start_pool(cfg, "local".into(), Box::new(ManualProvisioner))
            .unwrap();
        let pool = &guard.pool;
        for i in 0..4 {
            register(&cluster, &format!("w{i}"), &format!("addr{i}"));
        }
        let demand = WorkerDemand::new(1, 40 << 20, Some(3), 1, 1);
        let WarmAdmission::Published(first) = pool.try_publish_warm(&cluster, 1, &demand, 1, false)
        else {
            panic!("expected warm workers");
        };
        assert_eq!(first.addrs.len(), 3);
        assert_eq!(pool.state.lock().demand(&pool.cfg), 1);
        let WarmAdmission::Published(second) =
            pool.try_publish_warm(&cluster, 2, &demand, 1, false)
        else {
            panic!("expected remaining worker");
        };
        assert_eq!(second.addrs.len(), 1);
        assert!(!first.addrs.contains(&second.addrs[0]));
        drop((first, second));
        assert!(
            pool.tenant_slots()
                .iter()
                .all(|(row, queued, leased)| row.active_refs == 0 && *queued == 0 && *leased == 0)
        );
        assert_eq!(pool.state.lock().demand(&pool.cfg), 0);
        assert_eq!(
            pool.preview_width(&cluster, &WorkerDemand::new(1, 40 << 20, None, 1, 1)),
            1
        );
        assert_eq!(
            pool.preview_width(&cluster, &WorkerDemand::new(1, 15 << 20, Some(10), 1, 1)),
            1
        );
    }

    #[test]
    fn warm_first_attempt_can_start_while_the_provisioner_fills_the_pool() {
        let cluster = Arc::new(ClusterState::new(0));
        let cfg = PoolConfig {
            max_workers: 4,
            scale_out_threshold_bytes: 0,
            ..Default::default()
        };
        let guard = cluster
            .start_pool(cfg, "local".into(), Box::new(ManualProvisioner))
            .unwrap();
        let pool = &guard.pool;
        register(&cluster, "w1", "addr1");
        let demand = WorkerDemand::new(3, 160 << 20, Some(8), 8, 1);
        assert_eq!(pool.preview_width(&cluster, &demand), 1);
        let WarmAdmission::Published(lease) = pool.try_publish_warm(&cluster, 1, &demand, 3, false)
        else {
            panic!("one warm worker should start the first attempt");
        };
        assert_eq!(lease.addrs, ["addr1"]);
        assert_eq!(pool.state.lock().demand(&pool.cfg), 3);
        drop(lease);
        assert!(matches!(
            pool.try_publish_warm(&cluster, 2, &demand, 3, true),
            WarmAdmission::Unavailable
        ));
    }

    #[test]
    fn auto_warm_routing_prices_barriers_at_the_admitted_capacity() {
        let cluster = Arc::new(ClusterState::new(0));
        let mut cfg = PoolConfig::default();
        for i in 0..4 {
            register(&cluster, &format!("w{i}"), &format!("addr{i}"));
        }
        let mut workers = cluster.healthy_workers();
        for w in &mut workers {
            w.cpu_cores = 2;
        }
        for local in [4, 8] {
            let width = |bytes, barriers| {
                WorkerDemand::new(1, bytes, Some(8), local, barriers)
                    .warm_width(&cfg, &workers, 4, 1)
            };
            assert_eq!(width(96 << 20, 1), 4);
            assert_eq!(width(96 << 20, 4), 0);
            assert_eq!(width(8 << 20, 0), 0);
        }
        // At a forced threshold, an order requiring the whole scan to be
        // gathered still pays inter-worker transfer. A plain scan does not.
        struct ScanStats;
        impl goose_ir::StatisticsProvider for ScanStats {
            fn table_stats(&self, _: &str) -> Option<goose_ir::TableStatistics> {
                Some(goose_ir::TableStatistics {
                    num_rows: Some(goose_ir::stats::Estimate::Exact {
                        value: 8 << 20,
                        source: goose_ir::stats::Provenance::Catalog,
                    }),
                    total_byte_size: None,
                })
            }
            fn column_stats(&self, _: &str, _: &str) -> Option<goose_ir::ColumnStatistics> {
                None
            }
        }
        let field = goose_ir::Field::new("v", goose_ir::DataType::Int64, false);
        let scan = LogicalPlan::TableScan(goose_ir::TableScanSpec::new(
            "t",
            goose_ir::Schema::new(vec![field.clone()]),
        ));
        let sorted = LogicalPlan::Sort {
            input: Box::new(scan.clone()),
            exprs: vec![goose_ir::SortExpr::new(
                goose_ir::col_ref(&field),
                true,
                false,
            )],
        };
        cfg.scale_out_threshold_bytes = 0;
        for (plan, width) in [(&scan, 4), (&sorted, 1)] {
            let mut demand = WorkerDemand::new(1, 64 << 20, Some(8), 4, 1);
            demand.fanout = goose_exec::planner::FanoutEstimate::new(
                plan,
                &Default::default(),
                Some(&ScanStats),
                &goose_exec::ExecutionConfig::default(),
            );
            assert_eq!(demand.warm_width(&cfg, &workers, 4, 1), width);
        }
        // The pool's forced threshold is inclusive, also for a weaker warm worker.
        cfg.scale_out_threshold_bytes = 1;
        assert_eq!(cfg.needed(true, 1, Some(1)), 1);
        assert_eq!(
            WorkerDemand::new(1, 1, Some(1), 8, 4).warm_width(&cfg, &workers, 1, 1),
            1
        );
    }

    #[test]
    fn optional_fanout_prices_sql_join_spellings_equally() {
        struct Rows;
        impl goose_ir::StatisticsProvider for Rows {
            fn table_stats(&self, name: &str) -> Option<goose_ir::TableStatistics> {
                let n = match name {
                    "a" => 1000,
                    "b" => 100,
                    "f" => 1_000_000,
                    _ => return None,
                };
                Some(goose_ir::TableStatistics {
                    num_rows: Some(goose_ir::stats::Estimate::Exact {
                        value: n,
                        source: goose_ir::stats::Provenance::Catalog,
                    }),
                    total_byte_size: None,
                })
            }
        }
        let mut ctx = goose_dataframe::SessionContext::new();
        for (name, cols) in [
            ("a", vec!["ak"]),
            ("b", vec!["bk"]),
            ("f", vec!["af", "bf"]),
        ] {
            ctx.register_memory(
                name,
                goose_ir::Schema::new(
                    cols.iter()
                        .map(|k| goose_ir::Field::new(*k, goose_ir::DataType::Int64, false))
                        .collect(),
                ),
                vec![],
            );
        }
        let normalized = |sql| {
            let bound = ctx.query_logical_plan(sql).unwrap();
            ctx.optimizer()
                .optimize_pre_routing(bound, Some(&Rows), false)
                .unwrap()
                .plan
        };
        let price = |plan: &LogicalPlan| {
            goose_exec::planner::FanoutEstimate::new(
                plan,
                &Default::default(),
                Some(&Rows),
                ctx.config(),
            )
        };
        let movement = |sql| {
            let plan = normalized(sql);
            let witness = goose_optimizer::rules::JoinReorder::admission_shape(&plan, &Rows);
            price(witness.as_ref().unwrap_or(&plan))
        };
        let crossed = "SELECT af FROM a, b, f WHERE af = ak AND bf = bk";
        let connected = "SELECT af FROM f JOIN b ON bf = bk JOIN a ON af = ak";
        for workers in [2, 4] {
            let cost =
                |f: goose_exec::planner::FanoutEstimate| f.transfer_cost(workers, 2, 2 * workers);
            assert_eq!(cost(movement(crossed)), cost(movement(connected)));
            assert!(cost(movement(crossed)) < cost(price(&normalized(crossed))));
        }
        let outer = normalized("SELECT af FROM f LEFT JOIN b ON bf = bk JOIN a ON af = ak");
        assert!(goose_optimizer::rules::JoinReorder::admission_shape(&outer, &Rows).is_none());
    }

    #[test]
    fn spare_slot_is_available_when_lower_runtime_lease_already_holds_worker() {
        let cluster = Arc::new(ClusterState::new(0));
        let cfg = PoolConfig {
            max_workers: 2,
            slots_per_worker: 2,
            ..Default::default()
        };
        let guard = cluster
            .start_pool(cfg, "local".into(), Box::new(ManualProvisioner))
            .unwrap();
        register(&cluster, "w1", "addr1");
        let heavy = goose_ir::TenantTag::new("heavy", 300).unwrap();
        let light = goose_ir::TenantTag::new("light", 100).unwrap();
        {
            let _tag = light.enter();
            // Historical service puts light ahead of heavy on the fair clock.
            drop(
                guard
                    .pool
                    .acquire(&cluster, 1, 1, 1, None, |_| Ok(()))
                    .unwrap(),
            );
        }
        let lease_heavy = {
            let _tag = heavy.enter();
            guard
                .pool
                .acquire(&cluster, 2, 1, 1, None, |_| Ok(()))
                .unwrap()
        };
        let _tag = light.enter();
        let lease_light = guard
            .pool
            .acquire(&cluster, 3, 1, 1, None, |_| Ok(()))
            .unwrap();
        assert_eq!(lease_heavy.addrs, ["addr1"]);
        assert_eq!(lease_light.addrs, ["addr1"]);
    }

    #[test]
    fn grace_allows_partial_capacity_and_timeout_cleans_up_demand() {
        let cluster = Arc::new(ClusterState::new(0));
        let cfg = PoolConfig {
            max_workers: 2,
            provision_grace_secs: 0,
            provision_timeout_secs: 0,
            ..Default::default()
        };
        let guard = cluster
            .start_pool(cfg, "http://localhost".into(), Box::new(ManualProvisioner))
            .unwrap();
        assert_eq!(
            guard
                .pool
                .acquire(&cluster, 1, 2, 10, None, |_| Ok(()))
                .err()
                .unwrap()
                .message,
            "Worker provisioning timed out"
        );
        assert_eq!(cluster.autoscaler_metrics().desired_workers, 0);
        register(&cluster, "only", "addr");
        let lease = guard
            .pool
            .acquire(&cluster, 2, 2, 10, None, |_| Ok(()))
            .unwrap();
        assert_eq!(lease.addrs, vec!["addr"]);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn webhook_retries_and_sends_exact_lifo_ids_and_warm_minimum() {
        use tokio::io::AsyncBufReadExt;
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;
        use tokio::io::BufReader;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/pool", listener.local_addr().unwrap());
        let c = Arc::new(ClusterState::new(0));
        for (id, addr) in [("old", "a"), ("middle", "b"), ("new", "c")] {
            register(&c, id, addr);
        }
        let cfg = PoolConfig {
            min_workers: 1,
            max_workers: 3,
            idle_ttl_secs: 0,
            ..Default::default()
        };
        let _guard = c
            .start_pool(
                cfg,
                "http://coordinator".into(),
                Box::new(crate::WebhookProvisioner::new(url)),
            )
            .unwrap();
        for code in [503, 200] {
            let (mut sock, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let mut r = BufReader::new(&mut sock);
            let mut line = String::new();
            r.read_line(&mut line).await.unwrap();
            assert_eq!(line, "POST /pool HTTP/1.1\r\n");
            let mut len = 0;
            loop {
                line.clear();
                r.read_line(&mut line).await.unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some((_, v)) = line.to_ascii_lowercase().split_once("content-length:") {
                    len = v.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; len];
            r.read_exact(&mut body).await.unwrap();
            let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                payload,
                serde_json::json!({"desired_workers":1,"min_workers":1,"max_workers":3,"coordinator_http_url":"http://coordinator","drain_worker_ids":["new","middle"]})
            );
            sock.write_all(
                format!(
                    "HTTP/1.1 {code} Response\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        }
        // Converged idle pool must not spam repeated webhook POSTs.
        assert!(
            tokio::time::timeout(Duration::from_millis(1200), listener.accept())
                .await
                .is_err()
        );
        assert_eq!(c.healthy_workers()[0].worker_id, "old");
        let metrics = c.prometheus_metrics();
        assert!(metrics.contains("goose_drain_worker{worker_id=\"new\"} 1"));
    }

    #[test]
    fn slot_multiplexed_demand_and_prewarm_behavior() {
        let cluster = Arc::new(ClusterState::new(0));
        register(&cluster, "w1", "127.0.0.1:9001");
        let cfg = PoolConfig {
            max_workers: 4,
            slots_per_worker: 4,
            provision_timeout_secs: 5,
            ..Default::default()
        };
        let guard = cluster
            .start_pool(cfg, "http://localhost".into(), Box::new(ManualProvisioner))
            .unwrap();
        let p = &guard.pool;

        // 4 concurrent queries needing 1 worker share 1 warm worker (desired_workers == 1).
        let l1 = p.acquire(&cluster, 1, 1, 10, None, |_| Ok(())).unwrap();
        let l2 = p.acquire(&cluster, 2, 1, 10, None, |_| Ok(())).unwrap();
        let l3 = p.acquire(&cluster, 3, 1, 10, None, |_| Ok(())).unwrap();
        let l4 = p.acquire(&cluster, 4, 1, 10, None, |_| Ok(())).unwrap();
        assert_eq!(l1.addrs, vec!["127.0.0.1:9001"]);
        assert_eq!(l4.addrs, vec!["127.0.0.1:9001"]);
        assert_eq!(cluster.autoscaler_metrics().desired_workers, 1);

        // 5th concurrent query bumps desired_workers to 2 (`ceil(5 / 4) = 2`) and returns TimedOut
        // when no second worker joins.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let c_ref = &*cluster;
            scope.spawn(move || {
                let outcome = p
                    .acquire_outcome(c_ref, 5, 1, 10, None, |_| Ok(()))
                    .unwrap();
                tx.send(matches!(outcome, AcquireOutcome::TimedOut))
                    .unwrap();
            });
            let deadline = Instant::now() + Duration::from_secs(2);
            while cluster.autoscaler_metrics().desired_workers != 2 {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(5));
            }
            drop(l4);
            // Releasing l4 allows query 5 to acquire the freed slot rather than timing out!
            assert!(!rx.recv_timeout(Duration::from_secs(2)).unwrap());
        });
        drop((l1, l2, l3));

        // Async pre-warm bumps desired_workers immediately.
        p.record_prewarm(3);
        assert_eq!(cluster.autoscaler_metrics().desired_workers, 3);
    }
}
