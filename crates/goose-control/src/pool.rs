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
use crate::provisioner::PoolWorker;
use crate::provisioner::ProvisioningPlan;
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
    /// Above this estimated scan size, a worker lease is required even on a cold pool.
    pub max_local_scan_bytes: Option<u64>,
    /// Ask for speculative capacity while a cold query runs on the coordinator.
    pub prewarm_enabled: bool,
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
            max_local_scan_bytes: None,
            prewarm_enabled: true,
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
    pub(super) fn runs_locally_when_cold(&self, bytes: u64) -> bool {
        bytes < self.effective_cold_threshold_bytes() && !self.requires_workers(bytes)
    }
    pub(super) fn requires_workers(&self, bytes: u64) -> bool {
        self.max_local_scan_bytes.is_some_and(|limit| bytes > limit)
    }

    pub fn needed(&self, distributed: bool, bytes: u64, splits: Option<usize>) -> usize {
        if !distributed
            || self.max_workers == 0
            || (bytes < self.scale_out_threshold_bytes && !self.requires_workers(bytes))
        {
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
    pub(super) name: &'static str,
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

    pub(crate) fn provisioning_plan<'a>(
        &self,
        cluster: &ClusterState,
        coordinator_id: &'a str,
    ) -> Option<ProvisioningPlan<'a>> {
        // Take the same lock order as admission. A last heartbeat with zero
        // active tasks can fall between two stages of a leased query.
        let state = self.state.lock();
        if state.stopped || !cluster.reconcile_enabled() {
            return None;
        }
        let workers = cluster.list_workers();
        let desired = self.metrics_locked(&state, &workers, None).desired;
        let workers = workers
            .into_iter()
            .filter(|w| w.state != WorkerLifecycleState::Offline)
            .map(|w| PoolWorker {
                releasable: w.state == WorkerLifecycleState::Draining
                    && w.idle_for_extra_work()
                    && state.slots_on(&w.worker_id) == 0,
                worker_id: w.worker_id,
                generation: w.generation,
                state: w.state,
            })
            .collect();
        Some(ProvisioningPlan {
            coordinator_id,
            desired_workers: desired.desired_workers,
            min_workers: desired.min_workers,
            max_workers: desired.max_workers,
            workers,
        })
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
mod tests;
