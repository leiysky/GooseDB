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
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_exec::PhysicalPlan;
use goose_io::TableSource;
use goose_ir::LogicalPlan;
use parking_lot::RwLock;
use serde::Deserialize;
use serde::Serialize;

use crate::ControlError;
use crate::history::RoutingMode;
use crate::history::now_epoch_ms;
use crate::metrics::escape_prometheus_label;
use crate::metrics::metric;
use crate::metrics::metric_header;

/// Projected scan work, including filter-only columns and pushed predicate selectivity.
pub const DEFAULT_SCALE_OUT_THRESHOLD_BYTES: u64 = 64 * 1024 * 1024;
pub const DEFAULT_STALE_TIMEOUT_MS: u64 = 30_000;
pub const DEFAULT_MAX_WORKERS: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerLifecycleState {
    Joining,
    Healthy,
    Draining,
    Offline,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerEntry {
    #[serde(default)]
    pub slot_capacity: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<goose_io::caching::CacheStats>,
    pub worker_id: String,
    pub rpc_addr: String,
    pub http_addr: Option<String>,
    pub cpu_cores: usize,
    pub active_tasks: usize,
    pub last_heartbeat_ms: u64,
    pub registered_at_ms: u64,
    pub state: WorkerLifecycleState,
    #[serde(with = "generation_json")]
    pub generation: u64,
    #[serde(default)]
    pub instance_id: u64,
    #[serde(skip)]
    pub(crate) offline_reason: Option<&'static str>,
    #[serde(skip, default = "Instant::now")]
    last_seen: Instant,
    #[serde(skip)]
    drain_sample: Option<Instant>,
    #[serde(skip)]
    idle_since: Option<Instant>,
    #[serde(skip)]
    maintenance_leases: usize,
}
impl WorkerEntry {
    fn mark_offline(&mut self, reason: &'static str) {
        self.state = WorkerLifecycleState::Offline;
        self.offline_reason = Some(reason);
        goose_io::execution_log::warning("worker_offline", || {
            serde_json::json!({
                "worker_id": self.worker_id, "reason": reason, "generation": self.generation,
                "last_heartbeat_ms": self.last_heartbeat_ms
            })
        });
    }

    pub(super) fn idle_for_extra_work(&self) -> bool {
        self.active_tasks == 0 && self.maintenance_leases == 0
    }
}

impl WorkerEntry {
    fn stale_at(&self, now: Instant, timeout: std::time::Duration) -> bool {
        matches!(
            self.state,
            WorkerLifecycleState::Healthy | WorkerLifecycleState::Draining
        ) && now.saturating_duration_since(self.last_seen) > timeout
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutoscalerMetrics {
    pub queued_queries: usize,
    pub active_queries: usize,
    pub healthy_workers: usize,
    pub draining_workers: usize,
    pub desired_workers: usize,
    pub idle_seconds: u64,
    pub scale_to_zero_ready: bool,
    pub scale_out_threshold_bytes: u64,
    pub total_cluster_cores: usize,
    pub provisioning_jobs: usize,
    pub queued_jobs: usize,
    pub min_workers: usize,
    pub max_workers: usize,
    pub provisioner: String,
    pub drain_worker_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterSnapshot {
    pub mode: String,
    pub scale_out_threshold_bytes: u64,
    pub workers: Vec<WorkerEntry>,
    pub autoscaler: AutoscalerMetrics,
}

/// Registration IDs are opaque decimal strings on the HTTP API so every u64 survives JSON.
pub(crate) mod generation_json {
    use serde::Deserialize;
    use serde::Deserializer;
    use serde::Serializer;
    use serde::de::Error;

    pub fn serialize<S: Serializer>(generation: &u64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(generation)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<u64, D::Error> {
        let value = String::deserialize(input)?;
        value.parse().map_err(D::Error::custom)
    }

    pub fn optional<'de, D: Deserializer<'de>>(input: D) -> Result<Option<u64>, D::Error> {
        Option::<String>::deserialize(input)?
            .map(|value| value.parse().map_err(D::Error::custom))
            .transpose()
    }
}

/// Manages registered workers, heartbeats, graceful drain, stale eviction,
/// adaptive scale-up-first routing, and Kubernetes autoscaling metrics.
pub struct ClusterState {
    pub(crate) pool: std::sync::OnceLock<Arc<crate::pool::Pool>>,
    rpc_auth: RwLock<Option<goose_exec::distributed::transport::RpcAuthToken>>,
    workers: RwLock<BTreeMap<String, WorkerEntry>>,
    shuffle_uri: RwLock<Option<String>>,
    scale_out_threshold_bytes: AtomicU64,
    stale_timeout_ms: AtomicU64,
    worker_generation: AtomicU64,
    active_queries: AtomicUsize,
    pub(crate) tenant_queries: parking_lot::Mutex<goose_ir::WfqClock>,
    last_activity_ms: AtomicU64,
    reconcile_enabled: AtomicBool,
}

impl goose_exec::distributed::cluster::WorkerActivityObserver for ClusterState {
    fn observe(&self, addr: &str, instance: u64, sampled_after: Instant, active: usize) {
        let mut workers = self.workers.write();
        if let Some(entry) = workers.values_mut().find(|e| {
            e.rpc_addr == addr
                && e.instance_id == instance
                && instance != 0
                && e.state == WorkerLifecycleState::Healthy
                && e.last_seen <= sampled_after
                && e.drain_sample.is_none_or(|t| t <= sampled_after)
        }) {
            // Updates load only. Registration, generation and liveness still belong to heartbeats.
            entry.active_tasks = active;
            entry.drain_sample = Some(Instant::now());
        }
    }
}

pub(crate) struct WarmWorkerLease<'a> {
    cluster: &'a ClusterState,
    entries: Vec<(String, u64, String)>,
}

impl WarmWorkerLease<'_> {
    pub(crate) fn addrs(&self) -> Vec<String> {
        self.entries
            .iter()
            .map(|(_, _, addr)| addr.clone())
            .collect()
    }
}

impl Drop for WarmWorkerLease<'_> {
    fn drop(&mut self) {
        let mut workers = self.cluster.workers.write();
        for (id, generation, _) in &self.entries {
            if let Some(entry) = workers
                .get_mut(id)
                .filter(|entry| entry.generation == *generation)
            {
                entry.maintenance_leases = entry.maintenance_leases.saturating_sub(1);
                if entry.maintenance_leases == 0 && entry.active_tasks == 0 {
                    entry.idle_since = Some(Instant::now());
                }
            }
        }
    }
}

impl ClusterState {
    pub fn new(scale_out_threshold_bytes: u64) -> Self {
        Self {
            pool: Default::default(),
            rpc_auth: RwLock::new(None),
            workers: RwLock::new(BTreeMap::new()),
            shuffle_uri: RwLock::new(None),
            scale_out_threshold_bytes: AtomicU64::new(scale_out_threshold_bytes),
            stale_timeout_ms: AtomicU64::new(DEFAULT_STALE_TIMEOUT_MS),
            worker_generation: AtomicU64::new(RandomState::new().hash_one(0_u8)),
            active_queries: AtomicUsize::new(0),
            tenant_queries: parking_lot::Mutex::new(goose_ir::WfqClock::new(0)),
            last_activity_ms: AtomicU64::new(now_epoch_ms()),
            reconcile_enabled: AtomicBool::new(true),
        }
    }

    pub fn reconcile_enabled(&self) -> bool {
        self.reconcile_enabled.load(Ordering::Acquire)
    }

    pub fn set_reconcile_enabled(&self, enabled: bool) {
        let prev = self.reconcile_enabled.swap(enabled, Ordering::Release);
        if prev != enabled {
            self.wake_pool();
        }
    }

    pub fn touch_activity(&self) {
        self.last_activity_ms
            .store(now_epoch_ms(), Ordering::Relaxed);
    }

    pub fn idle_elapsed_ms(&self) -> u64 {
        now_epoch_ms().saturating_sub(self.last_activity_ms.load(Ordering::Relaxed))
    }

    pub fn set_shuffle_uri(&self, uri: Option<String>) {
        *self.shuffle_uri.write() = uri;
        self.wake_pool();
    }

    pub fn shuffle_uri(&self) -> Option<String> {
        self.shuffle_uri.read().clone()
    }

    pub fn start_pool(
        self: &Arc<Self>,
        cfg: crate::PoolConfig,
        url: String,
        p: Box<dyn crate::WorkerProvisioner>,
    ) -> exn::Result<crate::PoolGuard, ControlError> {
        crate::pool::Pool::start(self, cfg, url, p)
    }
    pub(crate) fn wake_pool(&self) {
        if let Some(p) = self.pool.get() {
            p.wake();
        }
    }
    pub(crate) fn release_idle(&self, ids: &[String]) {
        let mut w = self.workers.write();
        for id in ids {
            if let Some(e) = w.get_mut(id)
                && e.active_tasks == 0
            {
                e.idle_since = Some(Instant::now());
            }
        }
    }
    pub(crate) fn drain_if_idle(&self, w: &WorkerEntry, ttl: std::time::Duration) {
        if let Some(e) = self.workers.write().get_mut(&w.worker_id)
            && e.generation == w.generation
            && e.state == WorkerLifecycleState::Healthy
            && e.active_tasks == 0
            && e.maintenance_leases == 0
            && e.idle_since.is_some_and(|t| t.elapsed() >= ttl)
        {
            e.state = WorkerLifecycleState::Draining;
        }
    }

    pub fn scale_out_threshold_bytes(&self) -> u64 {
        self.scale_out_threshold_bytes.load(Ordering::Relaxed)
    }

    pub fn set_scale_out_threshold_bytes(&self, bytes: u64) {
        self.scale_out_threshold_bytes
            .store(bytes, Ordering::Relaxed);
    }

    pub fn set_stale_timeout_ms(&self, timeout_ms: u64) {
        self.stale_timeout_ms
            .store(timeout_ms.max(100), Ordering::Relaxed);
    }

    pub(crate) fn valid_worker_id(id: &str) -> bool {
        !id.is_empty()
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    }

    pub(crate) fn validate_worker_endpoint(
        worker_id: &str,
        rpc_addr: &str,
    ) -> exn::Result<(), ControlError> {
        if !Self::valid_worker_id(worker_id) {
            exn::bail!(ControlError::invalid_sql(
                "Worker ID must contain only letters, digits, hyphens, underscores or dots"
            ));
        }
        if rpc_addr.trim().is_empty() {
            return Err(exn::Exn::new(ControlError::invalid_sql(
                "Worker RPC address is required",
            )));
        }
        Ok(())
    }

    pub(crate) fn registration_snapshot(&self, worker_id: &str) -> Option<WorkerEntry> {
        self.workers.read().get(worker_id).cloned()
    }

    pub(crate) fn start_worker_registration(
        &self,
        worker_id: String,
        rpc_addr: String,
        http_addr: Option<String>,
        (cpu_cores, slot_capacity): (usize, usize),
        instance_id: u64,
        observed_generation: Option<u64>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        Self::validate_worker_endpoint(&worker_id, &rpc_addr)?;
        if slot_capacity == 0 {
            exn::bail!(ControlError::invalid_sql(
                "Worker advertised zero physical slots"
            ));
        }
        self.evict_stale_workers();
        let now = now_epoch_ms();
        let mut live = self.workers.write();
        let current = live.get(&worker_id);
        if current.map(|entry| entry.generation) != observed_generation {
            exn::bail!(ControlError::cas_conflict(
                "Worker registration changed during join"
            ));
        }
        if current.is_some_and(|worker| match worker.state {
            WorkerLifecycleState::Draining => worker.instance_id == instance_id,
            WorkerLifecycleState::Offline => false,
            _ => worker.rpc_addr != rpc_addr,
        }) {
            return Err(exn::Exn::new(ControlError::cas_conflict(
                "Worker ID is already assigned to a different or draining worker",
            )));
        }
        if live.values().any(|worker| {
            worker.worker_id != worker_id
                && worker.rpc_addr == rpc_addr
                && worker.state != WorkerLifecycleState::Offline
        }) {
            return Err(exn::Exn::new(ControlError::cas_conflict(
                "RPC address is already assigned to another worker",
            )));
        }
        let entry = WorkerEntry {
            slot_capacity,
            cache: None,
            instance_id,
            worker_id: worker_id.clone(),
            rpc_addr,
            http_addr,
            cpu_cores: cpu_cores.max(1),
            active_tasks: 0,
            last_heartbeat_ms: now,
            registered_at_ms: now,
            state: WorkerLifecycleState::Joining,
            generation: self.worker_generation.fetch_add(1, Ordering::Relaxed),
            offline_reason: None,
            last_seen: Instant::now(),
            drain_sample: None,
            idle_since: None,
            maintenance_leases: 0,
        };
        live.insert(worker_id, entry.clone());
        Ok(entry)
    }

    pub(crate) fn finish_worker_registration(
        &self,
        worker: &WorkerEntry,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let mut live = self.workers.write();
        let entry = live
            .get_mut(&worker.worker_id)
            .ok_or_else(|| ControlError::internal("Worker registration disappeared"))?;
        if entry.generation != worker.generation || entry.state != WorkerLifecycleState::Joining {
            return Err(exn::Exn::new(ControlError::internal(
                "Worker registration was superseded or drained",
            )));
        }
        entry.state = WorkerLifecycleState::Healthy;
        entry.offline_reason = None;
        entry.idle_since = Some(Instant::now());
        entry.last_seen = Instant::now();
        entry.last_heartbeat_ms = now_epoch_ms();
        let snapshot = entry.clone();
        drop(live);
        goose_io::execution_log::event("worker_registered", || {
            serde_json::json!({
                "worker_id":snapshot.worker_id, "generation":snapshot.generation,"instance_id":snapshot.instance_id
            })
        });
        self.wake_pool();
        Ok(snapshot)
    }

    pub(crate) fn invalidate_worker(&self, worker: &WorkerEntry) -> bool {
        let mut live = self.workers.write();
        if let Some(entry) = live.get_mut(&worker.worker_id)
            && entry.generation == worker.generation
            && !matches!(
                entry.state,
                WorkerLifecycleState::Draining | WorkerLifecycleState::Offline
            )
        {
            entry.mark_offline("probe_failed");
            drop(live);
            self.wake_pool();
            return true;
        }
        false
    }

    pub(crate) fn lease_warm_workers(&self) -> WarmWorkerLease<'_> {
        let timeout = self.stale_timeout();
        let mut workers = self.workers.write();
        let entries = workers
            .values_mut()
            .filter_map(|entry| {
                if entry.state != WorkerLifecycleState::Healthy
                    || entry.last_seen.elapsed() > timeout
                {
                    return None;
                }
                entry.maintenance_leases += 1;
                Some((
                    entry.worker_id.clone(),
                    entry.generation,
                    entry.rpc_addr.clone(),
                ))
            })
            .collect();
        WarmWorkerLease {
            cluster: self,
            entries,
        }
    }

    pub(crate) fn set_rpc_auth(
        &self,
        auth: Option<goose_exec::distributed::transport::RpcAuthToken>,
    ) {
        *self.rpc_auth.write() = auth;
    }

    pub(crate) fn rpc_auth(&self) -> Option<goose_exec::distributed::transport::RpcAuthToken> {
        self.rpc_auth.read().clone()
    }

    /// Verify transport independently of the SQL error. A worker which replied
    /// with an application error (including a draining worker) is reachable.
    fn check_transport(&self, addr: &str) -> exn::Result<(), goose_exec::DistributedError> {
        let auth = self.rpc_auth();
        let _scope = goose_exec::distributed::transport::RpcAuthScope::enter(auth.as_ref());
        goose_exec::distributed::transport::probe_worker(addr)
    }

    pub(crate) fn evict_unreachable_workers(&self, addrs: &[String]) -> usize {
        let roster = self.healthy_workers();
        std::thread::scope(|scope| {
            for entry in roster
                .iter()
                .filter(|worker| addrs.contains(&worker.rpc_addr))
            {
                goose_exec::distributed::transport::spawn_rpc(scope, move || {
                    if let Err(e) = self.check_transport(&entry.rpc_addr) {
                        goose_io::execution_log::warning("worker_probe_failed", || {
                            serde_json::json!({
                                "worker_id":entry.worker_id,"file_category":"socket","errno":goose_io::execution_log::os_errno(&e.message),
                                "error_code":e.code.as_str()
                            })
                        });
                        self.invalidate_worker(entry);
                    }
                });
            }
        });
        let healthy = self.healthy_workers();
        addrs
            .iter()
            .map(String::as_str)
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .filter(|addr| !healthy.iter().any(|worker| worker.rpc_addr == *addr))
            .count()
    }

    pub fn heartbeat(
        &self,
        worker_id: &str,
        active_tasks: usize,
        cpu_cores: Option<usize>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.heartbeat_generation(worker_id, None, active_tasks, cpu_cores)
    }

    pub(crate) fn heartbeat_generation(
        &self,
        worker_id: &str,
        generation: Option<u64>,
        active_tasks: usize,
        cpu_cores: Option<usize>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.heartbeat_with_cache(worker_id, generation, active_tasks, cpu_cores, None)
    }
    pub(crate) fn heartbeat_with_cache(
        &self,
        worker_id: &str,
        generation: Option<u64>,
        active_tasks: usize,
        cpu_cores: Option<usize>,
        cache: Option<goose_io::caching::CacheStats>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.heartbeat_with_cache_at(
            worker_id,
            generation,
            active_tasks,
            cpu_cores,
            cache,
            Instant::now(),
        )
    }

    fn heartbeat_with_cache_at(
        &self,
        worker_id: &str,
        generation: Option<u64>,
        active_tasks: usize,
        cpu_cores: Option<usize>,
        cache: Option<goose_io::caching::CacheStats>,
        now: Instant,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let mut guard = self.workers.write();
        let entry = guard.get_mut(worker_id).ok_or_else(|| {
            ControlError::not_found(format!("Worker '{worker_id}' is not registered"))
        })?;
        if generation.is_some_and(|generation| generation != entry.generation) {
            return Err(ControlError::not_found(format!(
                "Worker '{worker_id}' registration is stale and must re-register"
            ))
            .into());
        }
        if entry.stale_at(now, self.stale_timeout()) {
            entry.mark_offline("heartbeat_timeout");
        }
        if entry.state == WorkerLifecycleState::Offline {
            return Err(ControlError::not_found(format!(
                "Worker '{worker_id}' registration is stale and must re-register"
            ))
            .into());
        }
        entry.last_seen = now;
        entry.last_heartbeat_ms = now_epoch_ms();
        if active_tasks != 0 {
            entry.idle_since = None;
        } else if entry.idle_since.is_none() {
            entry.idle_since = Some(now);
        }
        entry.cache = cache;
        entry.active_tasks = active_tasks;
        if let Some(cores) = cpu_cores {
            entry.cpu_cores = cores.max(1);
        }
        let snapshot = entry.clone();
        drop(guard);
        self.wake_pool();
        Ok(snapshot)
    }

    pub fn drain_worker(&self, worker_id: &str) -> exn::Result<WorkerEntry, ControlError> {
        self.drain_worker_generation(worker_id, None)
    }

    pub(crate) fn drain_worker_generation(
        &self,
        worker_id: &str,
        generation: Option<u64>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let mut guard = self.workers.write();
        let entry = guard.get_mut(worker_id).ok_or_else(|| {
            ControlError::not_found(format!("Worker '{worker_id}' is not registered"))
        })?;
        if generation.is_some_and(|generation| generation != entry.generation) {
            return Err(exn::Exn::new(ControlError::not_found(format!(
                "Worker '{worker_id}' registration changed"
            ))));
        }
        entry.state = WorkerLifecycleState::Draining;
        let snapshot = entry.clone();
        drop(guard);
        self.wake_pool();
        Ok(snapshot)
    }

    pub fn evict_stale_workers(&self) -> usize {
        self.evict_stale_workers_at(Instant::now())
    }

    fn evict_stale_workers_at(&self, now: Instant) -> usize {
        let timeout = self.stale_timeout();
        let mut evicted = 0usize;
        let mut guard = self.workers.write();
        for entry in guard.values_mut() {
            if entry.stale_at(now, timeout) {
                entry.mark_offline("heartbeat_timeout");
                evicted += 1;
            }
        }
        evicted
    }

    fn stale_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.stale_timeout_ms.load(Ordering::Relaxed))
    }

    fn effective_worker(mut entry: WorkerEntry, timeout: std::time::Duration) -> WorkerEntry {
        if entry.stale_at(Instant::now(), timeout) {
            entry.state = WorkerLifecycleState::Offline;
            entry.offline_reason = Some("heartbeat_timeout");
        }
        entry
    }

    pub fn list_workers(&self) -> Vec<WorkerEntry> {
        let timeout = self.stale_timeout();
        self.workers
            .read()
            .values()
            .cloned()
            .map(|entry| Self::effective_worker(entry, timeout))
            .collect()
    }

    pub fn healthy_workers(&self) -> Vec<WorkerEntry> {
        let timeout = self.stale_timeout();
        self.workers
            .read()
            .values()
            .filter(|w| {
                w.state == WorkerLifecycleState::Healthy && w.last_seen.elapsed() <= timeout
            })
            .cloned()
            .collect()
    }

    pub fn active_queries(&self) -> usize {
        self.active_queries.load(Ordering::Relaxed)
    }

    pub fn begin_query(self: &Arc<Self>) -> ActiveQueryGuard {
        self.active_queries.fetch_add(1, Ordering::Relaxed);
        self.last_activity_ms
            .store(now_epoch_ms(), Ordering::Relaxed);
        let tenant = goose_ir::TenantTag::current();
        self.tenant_queries.lock().activate(&tenant);
        ActiveQueryGuard {
            tenant,
            cluster: Arc::clone(self),
        }
    }

    /// Adaptive Scale-Up First Routing:
    /// - If estimated scan bytes `<= scale_out_threshold_bytes` OR no healthy remote workers exist,
    ///   execute locally in-process (`RoutingMode::LocalScaleUp`, zero network tax).
    /// - Otherwise dispatch distributed across all healthy workers
    ///   (`RoutingMode::DistributedCluster`).
    pub fn choose_routing(&self, estimated_scan_bytes: u64) -> (RoutingMode, Vec<String>) {
        let threshold = self.scale_out_threshold_bytes();
        let healthy = self.healthy_workers();
        if (threshold > 0 && estimated_scan_bytes <= threshold) || healthy.is_empty() {
            (RoutingMode::LocalScaleUp, vec![])
        } else {
            let addrs = healthy.into_iter().map(|w| w.rpc_addr).collect();
            (RoutingMode::DistributedCluster, addrs)
        }
    }

    pub fn autoscaler_metrics(&self) -> AutoscalerMetrics {
        let workers = self.list_workers();
        self.autoscaler_metrics_for(&workers)
    }

    fn autoscaler_metrics_for(&self, workers: &[WorkerEntry]) -> AutoscalerMetrics {
        let healthy_workers = workers
            .iter()
            .filter(|w| w.state == WorkerLifecycleState::Healthy)
            .count();
        let draining_workers = workers
            .iter()
            .filter(|w| w.state == WorkerLifecycleState::Draining)
            .count();
        let total_cluster_cores: usize = workers
            .iter()
            .filter(|w| w.state == WorkerLifecycleState::Healthy)
            .map(|w| w.cpu_cores)
            .fold(0, usize::saturating_add);

        let active_queries = self.active_queries.load(Ordering::Relaxed);
        let pool = self.pool.get().map(|p| p.metrics_for(workers));
        let queued_queries = pool.as_ref().map_or(0, |p| p.queued);
        let now = now_epoch_ms();
        let last = self.last_activity_ms.load(Ordering::Relaxed);
        let idle_seconds = if active_queries > 0 || queued_queries > 0 {
            0
        } else {
            now.saturating_sub(last) / 1000
        };

        let load = active_queries.saturating_add(queued_queries);
        let desired_workers = if load == 0 {
            0
        } else {
            load.max(healthy_workers.max(1)).min(DEFAULT_MAX_WORKERS)
        };
        let scale_to_zero_ready = active_queries == 0 && queued_queries == 0;

        AutoscalerMetrics {
            provisioning_jobs: pool.as_ref().map_or(0, |p| p.provisioning),
            queued_jobs: pool.as_ref().map_or(queued_queries, |p| p.queued),
            min_workers: pool.as_ref().map_or(0, |p| p.desired.min_workers),
            max_workers: pool
                .as_ref()
                .map_or(DEFAULT_MAX_WORKERS, |p| p.desired.max_workers),
            provisioner: pool.as_ref().map_or("manual", |p| p.provisioner).into(),
            drain_worker_ids: pool
                .as_ref()
                .map(|p| p.desired.drain_worker_ids.clone())
                .unwrap_or_default(),
            queued_queries,
            active_queries,
            healthy_workers,
            draining_workers,
            desired_workers: pool
                .as_ref()
                .map_or(desired_workers, |p| p.desired.desired_workers),
            idle_seconds,
            scale_to_zero_ready: scale_to_zero_ready
                && pool.as_ref().is_none_or(|p| p.desired.desired_workers == 0),
            scale_out_threshold_bytes: self.scale_out_threshold_bytes(),
            total_cluster_cores,
        }
    }

    pub fn snapshot(&self, mode: &str) -> ClusterSnapshot {
        let workers = self.list_workers();
        let autoscaler = self.autoscaler_metrics_for(&workers);
        ClusterSnapshot {
            mode: mode.to_string(),
            scale_out_threshold_bytes: self.scale_out_threshold_bytes(),
            workers,
            autoscaler,
        }
    }

    pub fn prometheus_metrics(&self) -> String {
        let m = self.autoscaler_metrics();
        let mut out = format!(
            "# HELP goose_desired_workers Desired stateless worker replicas for KEDA/HPA.\n\
             # TYPE goose_desired_workers gauge\n\
             goose_desired_workers {}\n\
             # HELP goose_healthy_workers Currently healthy registered workers.\n\
             # TYPE goose_healthy_workers gauge\n\
             goose_healthy_workers {}\n\
             # HELP goose_draining_workers Workers currently draining.\n\
             # TYPE goose_draining_workers gauge\n\
             goose_draining_workers {}\n\
             # HELP goose_active_queries Queries currently executing.\n\
             # TYPE goose_active_queries gauge\n\
             goose_active_queries {}\n\
             # HELP goose_queued_queries Queries waiting in queue.\n\
             # TYPE goose_queued_queries gauge\n\
             goose_queued_queries {}\n\
             # HELP goose_idle_seconds Seconds since last query activity.\n\
             # TYPE goose_idle_seconds gauge\n\
             goose_idle_seconds {}\n\
             # HELP goose_scale_to_zero_ready Whether cluster is idle and safe to scale to zero (1=yes, 0=no).\n\
             # TYPE goose_scale_to_zero_ready gauge\n\
             goose_scale_to_zero_ready {}\n",
            m.desired_workers,
            m.healthy_workers,
            m.draining_workers,
            m.active_queries,
            m.queued_queries,
            m.idle_seconds,
            usize::from(m.scale_to_zero_ready),
        );
        use std::fmt::Write;
        for (name, help, value) in [
            (
                "goose_provisioning_jobs",
                "Jobs waiting for workers to start.",
                m.provisioning_jobs,
            ),
            (
                "goose_queued_jobs",
                "Jobs waiting for admission.",
                m.queued_jobs,
            ),
            (
                "goose_min_workers",
                "Configured minimum worker replicas.",
                m.min_workers,
            ),
            (
                "goose_max_workers",
                "Configured maximum worker replicas.",
                m.max_workers,
            ),
        ] {
            metric(&mut out, name, "gauge", help, value);
        }
        metric_header(
            &mut out,
            "goose_provisioner",
            "gauge",
            "Active worker provisioner.",
        );
        writeln!(
            out,
            "goose_provisioner{{name=\"{}\"}} 1",
            escape_prometheus_label(&m.provisioner)
        )
        .unwrap();
        metric_header(
            &mut out,
            "goose_drain_worker",
            "gauge",
            "Worker selected to drain.",
        );
        for id in m.drain_worker_ids {
            let id = escape_prometheus_label(&id);
            writeln!(out, "goose_drain_worker{{worker_id=\"{id}\"}} 1").unwrap();
        }
        out
    }
}

pub struct ActiveQueryGuard {
    tenant: goose_ir::TenantTag,
    cluster: Arc<ClusterState>,
}

impl Drop for ActiveQueryGuard {
    fn drop(&mut self) {
        {
            let mut queries = self.cluster.tenant_queries.lock();
            queries.charge(&self.tenant, 1);
            queries.deactivate(&self.tenant);
        }
        self.cluster.active_queries.fetch_sub(1, Ordering::Relaxed);
        self.cluster
            .last_activity_ms
            .store(now_epoch_ms(), Ordering::Relaxed);
    }
}

pub fn estimate_logical_scan_bytes(
    plan: &LogicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> u64 {
    estimate_logical_scan_bytes_with_stats(plan, catalog, None)
}

pub(crate) fn estimate_logical_scan_bytes_with_stats(
    plan: &LogicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> u64 {
    let mut bytes = 0u64;
    let Ok(()) = plan.try_visit(&mut |node| {
        if let LogicalPlan::TableScan(scan) = node {
            bytes = bytes.saturating_add(goose_exec::planner::estimate_scan_work_with_stats(
                scan, catalog, stats,
            ));
        }
        Ok::<_, std::convert::Infallible>(())
    });
    bytes
}

pub fn estimate_physical_scan_bytes(
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> u64 {
    let mut bytes = 0u64;
    plan.visit(&mut |node| {
        if let PhysicalPlan::Scan { spec } = node {
            bytes = bytes.saturating_add(goose_exec::planner::estimate_scan_work(spec, catalog));
        }
    });
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routing_estimate_charges_projected_and_filter_columns_once_per_cte() {
        use goose_ir::DataType;
        use goose_ir::Field;
        use goose_ir::ScalarValue;
        use goose_ir::Schema;
        use goose_ir::TableScanSpec;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_vector::RowVector;
        use goose_vector::Vector;
        let schema = Schema::new(
            ["k", "v", "unused"]
                .map(|n| Field::new(n, DataType::Int64, false))
                .to_vec(),
        );
        let col_vec = Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &(0..500).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        let batch = RowVector::new(Arc::new(schema.clone()), vec![col_vec; 3]).unwrap();
        let source = goose_io::MemoryTableSource::new("t", schema.clone(), vec![batch]);
        let catalog = HashMap::from([("t".to_owned(), Arc::new(source) as Arc<dyn TableSource>)]);
        // Repeated aggregates become one materialized scan before admission.
        let control = crate::ControlPlane::new(Default::default());
        control
            .catalog
            .register_custom_table("t", Arc::clone(&catalog["t"]));
        let aggregate = "SELECT k, SUM(v) FROM t GROUP BY k";
        let cap = control.explain_sql(aggregate).unwrap().estimated_scan_bytes;
        assert!(cap > 0);
        let repeated = format!("{aggregate} UNION ALL {aggregate}");
        let (admitted, _) = control
            .admission_plan(&repeated, &Default::default(), Some(cap), None)
            .unwrap();
        assert_eq!(admitted.prepared.bytes(), cap);
        assert!(
            control
                .admission_plan(&repeated, &Default::default(), Some(cap - 1), None)
                .is_err()
        );
        let mut spec = TableScanSpec::new("t", schema.clone());
        let size = |spec: &TableScanSpec| {
            estimate_logical_scan_bytes(&LogicalPlan::TableScan(spec.clone()), &catalog)
        };
        let full = size(&spec);
        spec.projection = Some(vec![1]);
        let projected = size(&spec);
        assert!(projected < full);
        spec.filters = vec![col("k").eq(lit(5i64))];
        let pruned = size(&spec);
        assert!(0 < pruned && pruned < projected);
        spec.projection = Some(vec![0, 1]);
        assert_eq!(size(&spec), pruned);
        let cte_ref = LogicalPlan::CteRef {
            id: 1,
            schema: spec.projected_schema(),
        };
        let dup = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                materialized: false,
                id: 1,
                plan: LogicalPlan::TableScan(spec.clone()),
            }],
            body: Box::new(LogicalPlan::Union {
                inputs: vec![cte_ref.clone(), cte_ref],
                all: true,
                schema: schema.clone(),
            }),
        };
        assert_eq!(estimate_logical_scan_bytes(&dup, &catalog), pruned);
        let independent_scopes = LogicalPlan::Union {
            inputs: vec![dup.clone(), dup],
            all: true,
            schema: schema.clone(),
        };
        assert_eq!(
            estimate_logical_scan_bytes(&independent_scopes, &catalog),
            2 * pruned
        );
        assert_eq!(
            crate::pool::split_count(&independent_scopes, &catalog, 1024),
            Some(2)
        );
        let phys_ref = PhysicalPlan::CteRef {
            id: 1,
            schema: spec.projected_schema(),
            partitioning: None,
        };
        assert_eq!(
            estimate_physical_scan_bytes(
                &PhysicalPlan::WithCtes {
                    ctes: vec![goose_exec::planner::PhysicalCteDef {
                        id: 1,
                        plan: PhysicalPlan::Scan { spec },
                    }],
                    body: Box::new(PhysicalPlan::Union {
                        inputs: vec![phys_ref.clone(), phys_ref],
                        schema,
                    }),
                },
                &catalog
            ),
            pruned
        );
    }

    #[test]
    fn failover_counts_missing_and_previously_evicted_workers() {
        let state = ClusterState::new(1);
        let worker = goose_exec::distributed::WorkerNode::start(
            "127.0.0.1:0",
            goose_exec::ExecutionConfig::default(),
        )
        .unwrap();
        let healthy = worker.addr();
        let offline = "127.0.0.1:9000".to_owned();
        for (name, addr) in [("healthy", &healthy), ("offline", &offline)] {
            let entry = state
                .start_worker_registration(name.into(), addr.clone(), None, (1, 1), 1, None)
                .unwrap();
            let entry = state.finish_worker_registration(&entry).unwrap();
            if name == "offline" {
                assert!(state.invalidate_worker(&entry));
            }
        }

        assert_eq!(
            state.evict_unreachable_workers(std::slice::from_ref(&healthy)),
            0
        );
        assert_eq!(
            state.evict_unreachable_workers(&[
                healthy,
                "127.0.0.1:0".into(),
                offline.clone(),
                offline,
            ]),
            2
        );
        assert_eq!(state.healthy_workers()[0].worker_id, "healthy");
    }

    #[test]
    fn heartbeats_use_the_same_liveness_rule_as_worker_listing() {
        let state = ClusterState::new(1);
        let entry = state
            .start_worker_registration(
                "worker".into(),
                "127.0.0.1:9001".into(),
                None,
                (1, 1),
                1,
                None,
            )
            .unwrap();
        state.finish_worker_registration(&entry).unwrap();
        state.drain_worker("worker").unwrap();
        let expired = Instant::now() + state.stale_timeout() + std::time::Duration::from_secs(1);
        assert!(
            state
                .heartbeat_with_cache_at("worker", Some(entry.generation), 0, None, None, expired)
                .is_err()
        );
    }

    #[test]
    fn replacement_of_a_draining_instance_fences_delayed_messages() {
        let state = ClusterState::new(1);
        // Two adjacent registrations share the same JavaScript Number at this magnitude.
        state.worker_generation.store(1 << 53, Ordering::Relaxed);
        let join = |instance_id, generation| {
            state.start_worker_registration(
                "reused".into(),
                "127.0.0.1:9000".into(),
                None,
                (4, 4),
                instance_id,
                generation,
            )
        };
        let first = state
            .finish_worker_registration(&join(81, None).unwrap())
            .unwrap();
        state
            .drain_worker_generation("reused", Some(first.generation))
            .unwrap();
        assert!(join(81, Some(first.generation)).is_err());
        let next = state
            .finish_worker_registration(&join(82, Some(first.generation)).unwrap())
            .unwrap();
        assert!(join(81, Some(first.generation)).is_err());
        assert!(
            state
                .heartbeat_generation("reused", Some(first.generation), 1, None)
                .is_err()
        );
        assert!(
            state
                .drain_worker_generation("reused", Some(first.generation))
                .is_err()
        );
        assert!(!state.invalidate_worker(&first));
        assert_eq!(state.healthy_workers()[0].generation, next.generation);
        let response = serde_json::to_value(state.snapshot("coordinator")).unwrap();
        let current = &response["workers"][0];
        assert_eq!(current["generation"], "9007199254740993");
        let decoded: ClusterSnapshot = serde_json::from_value(response).unwrap();
        assert_eq!(decoded.workers[0].generation, next.generation);
    }

    #[test]
    fn drain_activity_cannot_replace_a_newer_heartbeat_or_another_instance() {
        use goose_exec::distributed::cluster::WorkerActivityObserver;
        let state = ClusterState::new(0);
        let worker = state
            .start_worker_registration("w".into(), "addr".into(), None, (2, 2), 7, None)
            .unwrap();
        state.finish_worker_registration(&worker).unwrap();
        let old = Instant::now();
        let hb_at = old + std::time::Duration::from_secs(1);
        let after_hb = hb_at + std::time::Duration::from_millis(10);
        state
            .heartbeat_with_cache_at("w", Some(worker.generation), 2, None, None, hb_at)
            .unwrap();
        let load = || state.healthy_workers()[0].active_tasks;
        state.observe("addr", 7, old, 0);
        state.observe("addr", 8, after_hb, 0);
        assert_eq!(load(), 2);
        state.observe("addr", 7, after_hb, 1);
        assert_eq!(load(), 1);
        let after_drain = Instant::now() + std::time::Duration::from_secs(2);
        state.observe("addr", 7, after_drain, 0);
        assert_eq!(load(), 0);
    }

    #[test]
    fn a_worker_must_finish_sync_and_heartbeat_its_current_registration() {
        let state = ClusterState::new(1);
        let start = || {
            state
                .start_worker_registration(
                    "w1".into(),
                    "127.0.0.1:9000".into(),
                    None,
                    (4, 4),
                    1,
                    state
                        .registration_snapshot("w1")
                        .map(|entry| entry.generation),
                )
                .unwrap()
        };
        let first = start();
        assert!(state.healthy_workers().is_empty());
        state
            .heartbeat_generation("w1", Some(first.generation), 0, None)
            .unwrap();
        assert!(state.healthy_workers().is_empty());
        assert!(
            state
                .start_worker_registration(
                    "w2".into(),
                    first.rpc_addr.clone(),
                    None,
                    (1, 1),
                    2,
                    None
                )
                .is_err()
        );

        let first = state.finish_worker_registration(&first).unwrap();
        assert_eq!(state.healthy_workers().len(), 1);
        state.invalidate_worker(&first);
        assert!(
            state
                .heartbeat_generation("w1", Some(first.generation), 0, None)
                .is_err()
        );
        assert!(state.healthy_workers().is_empty());

        let second = start();
        assert_ne!(first.generation, second.generation);
        assert!(state.finish_worker_registration(&first).is_err());
        assert!(
            state
                .drain_worker_generation("w1", Some(first.generation))
                .is_err()
        );
        assert!(
            state
                .heartbeat_generation("w1", Some(first.generation), 0, None)
                .is_err()
        );
        state.finish_worker_registration(&second).unwrap();

        state
            .drain_worker_generation("w1", Some(second.generation))
            .unwrap();
        assert!(
            state
                .start_worker_registration(
                    "w1".into(),
                    second.rpc_addr.clone(),
                    None,
                    (1, 1),
                    1,
                    Some(second.generation)
                )
                .is_err()
        );
        let entry = state
            .heartbeat_generation("w1", Some(second.generation), 2, None)
            .unwrap();
        assert_eq!(entry.state, WorkerLifecycleState::Draining);
        assert_eq!(entry.active_tasks, 2);
        assert!(state.healthy_workers().is_empty());

        assert_eq!(
            state.evict_stale_workers_at(Instant::now() + std::time::Duration::from_secs(60)),
            1
        );
        assert!(
            state
                .heartbeat_generation("w1", Some(second.generation), 0, None)
                .is_err()
        );
        assert_eq!(state.list_workers()[0].state, WorkerLifecycleState::Offline);
    }
}
