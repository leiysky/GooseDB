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

use std::cell::Cell;
use std::collections::VecDeque;
use std::ops::Deref;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

use asyncband::semaphore::Semaphore;
use fastant::Instant;
use goose_ir::GlobalContext;
use parking_lot::Mutex;
use parking_lot::RwLock;
use reqwest::Client;
use tokio::runtime::Handle;
use tokio::runtime::Runtime;

use crate::caching::CachingObjectStore;
use crate::storage_provider::IoStorageProvider;
use crate::HttpUrlPolicy;

thread_local! {
    static IS_IO_RUNTIME_THREAD: Cell<bool> = const { Cell::new(false) };
}

pub(crate) fn is_io_runtime_thread() -> bool {
    IS_IO_RUNTIME_THREAD.get()
}

/// Shared I/O executor. A custom executor can be installed on an I/O context.
pub struct IoRuntime(Option<Runtime>);

impl IoRuntime {
    pub fn new(runtime: Runtime) -> Self {
        Self(Some(runtime))
    }
}

impl Deref for IoRuntime {
    type Target = Runtime;

    fn deref(&self) -> &Runtime {
        self.0
            .as_ref()
            .expect("I/O runtime is available while borrowed")
    }
}

impl Drop for IoRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            if Handle::try_current().is_ok() {
                std::thread::spawn(move || drop(runtime));
            } else {
                drop(runtime);
            }
        }
    }
}

const MAX_UNCERTAIN_PUBLISHES: usize = 256;
const UNCERTAIN_PUBLISH_HANDOFF_TTL: Duration = Duration::from_secs(60 * 60);

#[derive(Default)]
struct UncertainPublishes {
    prefixes: VecDeque<(String, Instant)>,
    saturated_at: Option<Instant>,
}

impl UncertainPublishes {
    fn expire(&mut self, now: Instant) {
        let expired = |retained_at: Instant| {
            retained_at
                .checked_add(UNCERTAIN_PUBLISH_HANDOFF_TTL)
                .is_some_and(|deadline| deadline <= now)
        };
        self.prefixes.retain(|(_, time)| !expired(*time));
        if self.saturated_at.is_some_and(expired) {
            self.saturated_at = None;
        }
    }
}

/// I/O services attached to a host context. Custom contexts share the default
/// executor and own their cache, HTTP connection pools, and prefetch budget.
pub struct IoGlobalContext {
    io_runtime: OnceLock<Arc<IoRuntime>>,
    pub shuffle_metrics: Arc<crate::ObjectStoreMetrics>,
    pub wire_reads: Arc<crate::object_store::WireReads>,
    pub(crate) shuffle_hedge: Arc<Semaphore>,
    pub weighted_io: Arc<crate::io_scheduler::WeightedIoLimiter>,
    pub(crate) devices: Arc<goose_vector::io_scheduler::DeviceQueues>,
    pub(crate) io_semaphore: Arc<Semaphore>,
    pub(crate) delegation_cache: crate::delegation::GrantCache,
    shared_http: OnceLock<Client>,
    confined_http: OnceLock<Client>,
    object_http: OnceLock<Client>,
    confined_object_http: OnceLock<Client>,
    pub(crate) parquet_snapshots: crate::parquet_reader::Snapshots,
    pub(crate) object_cache: RwLock<Option<Arc<CachingObjectStore>>>,
    format_registry: Arc<crate::FormatRegistry>,
    pub(crate) shared_provider: Arc<IoStorageProvider>,
    run_counter: AtomicU64,
    uncertain_publishes: Mutex<UncertainPublishes>,
}

impl Default for IoGlobalContext {
    fn default() -> Self {
        Self::from_scheduler(&goose_vector::io_scheduler::HostIoScheduler::default())
    }
}
impl IoGlobalContext {
    fn for_host(host: &GlobalContext) -> Self {
        Self::from_scheduler(
            &host.extension_or_init(|_| goose_vector::io_scheduler::HostIoScheduler::default()),
        )
    }
    fn from_scheduler(scheduler: &goose_vector::io_scheduler::HostIoScheduler) -> Self {
        Self {
            io_runtime: OnceLock::new(),
            shuffle_metrics: Default::default(),
            wire_reads: Default::default(),
            shuffle_hedge: Arc::new(Semaphore::new(1)),
            weighted_io: scheduler.objects.clone(),
            io_semaphore: Arc::new(Semaphore::new(scheduler.object_capacity())),
            devices: scheduler.devices.clone(),
            delegation_cache: Default::default(),
            shared_http: OnceLock::new(),
            confined_http: OnceLock::new(),
            object_http: OnceLock::new(),
            confined_object_http: OnceLock::new(),
            parquet_snapshots: Default::default(),
            object_cache: RwLock::new(None),
            format_registry: Arc::default(),
            shared_provider: Arc::new(IoStorageProvider::default()),
            run_counter: AtomicU64::new(1),
            uncertain_publishes: Mutex::default(),
        }
    }
}

impl IoGlobalContext {
    pub fn current() -> Arc<Self> {
        GlobalContext::current().extension_or_init(Self::for_host)
    }

    /// Live queues for this host, including devices kept alive by open readers or writers.
    pub fn queue_snapshots() -> Vec<(String, goose_vector::io_scheduler::IoQueueSnapshot)> {
        let io = Self::current();
        let host = goose_vector::io_scheduler::HostIoScheduler::current();
        let mut rows = vec![
            ("object".into(), io.weighted_io.statistics()),
            ("catalog".into(), host.catalog.statistics()),
            ("shuffle_send".into(), host.network.statistics()),
            ("shuffle_receive".into(), host.network_receive.statistics()),
        ];
        rows.extend(
            io.devices
                .active_devices()
                .into_iter()
                .map(|(id, queue)| (format!("device/{id}"), queue.statistics())),
        );
        rows
    }
    pub fn format_registry(&self) -> &Arc<crate::FormatRegistry> {
        &self.format_registry
    }

    pub(crate) async fn admit_read(
        &self,
        store: &dyn crate::ObjectStore,
        bytes: u64,
    ) -> exn::Result<Option<crate::io_scheduler::ObjectIoPermit>, crate::IoError> {
        if store.schedules_reads() || crate::io_scheduler::owns_read_credit(&self.weighted_io) {
            return Ok(None);
        }
        self.admit_object(bytes).await.map(Some)
    }
    pub(crate) async fn read<T>(
        &self,
        store: &dyn crate::ObjectStore,
        bytes: u64,
        read: impl std::future::Future<Output = exn::Result<T, crate::IoError>>,
    ) -> exn::Result<T, crate::IoError> {
        let mut permit = self.admit_read(store, bytes).await?;
        crate::io_scheduler::scope_read(permit.as_mut(), &self.weighted_io, read).await
    }
    pub(crate) async fn admit_object(
        &self,
        bytes: u64,
    ) -> exn::Result<crate::io_scheduler::ObjectIoPermit, crate::IoError> {
        crate::io_scheduler::acquire_transfer(
            &self.weighted_io,
            &self.io_semaphore,
            &goose_ir::TenantTag::current(),
            bytes,
            crate::object_store::io_deadline(),
        )
        .await
    }

    /// Limits simultaneous admitted object transfers across scans and shuffles sharing this host.
    pub fn with_io_concurrency(mut self, capacity: usize) -> Self {
        let capacity = capacity.max(1);
        self.weighted_io = Arc::new(crate::io_scheduler::WeightedIoLimiter::new(capacity));
        self.io_semaphore = Arc::new(Semaphore::new(capacity));
        self
    }

    /// Limits concurrent positional reads and spill transfers per local filesystem device.
    pub fn with_local_io_concurrency(mut self, capacity: usize) -> Self {
        self.devices = Arc::new(goose_vector::io_scheduler::DeviceQueues::new(capacity));
        self
    }

    pub fn with_runtime(runtime: Runtime) -> Self {
        Self {
            io_runtime: OnceLock::from(Arc::new(IoRuntime::new(runtime))),
            ..Self::default()
        }
    }

    pub(crate) fn next_run_sequence() -> u64 {
        GlobalContext::global()
            .extension_or_init(Self::for_host)
            .run_counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn retain_uncertain_uploads<'a>(&self, keys: impl IntoIterator<Item = &'a str>) {
        let mut pending = self.uncertain_publishes.lock();
        let now = Instant::now();
        pending.expire(now);
        for key in keys {
            // Extract the cleanup directory before any partition subdirectories.
            for (at, _) in key.match_indices("/data/") {
                let start = at + "/data/".len();
                let Some((run, _)) = key[start..].split_once('/') else {
                    continue;
                };
                if !run.starts_with("staged-") && !run.starts_with("compact-") {
                    continue;
                }
                let prefix = &key[..start + run.len()];
                let prefix =
                    crate::canonicalize_remote_uri(prefix).unwrap_or_else(|_| prefix.to_owned());
                if let Some((_, retained_at)) = pending
                    .prefixes
                    .iter_mut()
                    .find(|(candidate, _)| candidate == &prefix)
                {
                    *retained_at = now;
                    continue;
                }
                if pending.prefixes.len() == MAX_UNCERTAIN_PUBLISHES {
                    // Until the outstanding guards have had time to run, suppress cleanup of
                    // untracked prefixes as well. Keep the fallback finite.
                    pending.saturated_at = Some(now);
                    return;
                }
                pending.prefixes.push_back((prefix, now));
            }
        }
    }

    pub(crate) fn take_uncertain_uploads(&self, prefix: &str) -> bool {
        let prefix = prefix.trim_end_matches('/');
        let prefix = crate::canonicalize_remote_uri(prefix).unwrap_or_else(|_| prefix.to_owned());
        let mut pending = self.uncertain_publishes.lock();
        pending.expire(Instant::now());
        if let Some(index) = pending
            .prefixes
            .iter()
            .position(|(candidate, _)| *candidate == prefix)
        {
            pending.prefixes.remove(index);
            true
        } else {
            pending.saturated_at.is_some()
        }
    }

    pub(crate) fn runtime(&self) -> Arc<IoRuntime> {
        self.io_runtime
            .get_or_init(|| {
                let global = GlobalContext::global();
                let process = global.extension_or_init(Self::for_host);
                if !std::ptr::eq(self, process.as_ref()) {
                    return process.runtime();
                }
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(global.available_parallelism().clamp(2, 8))
                    .thread_name("goose-io")
                    .on_thread_start(|| IS_IO_RUNTIME_THREAD.set(true))
                    .on_thread_stop(|| IS_IO_RUNTIME_THREAD.set(false))
                    .enable_all()
                    .build()
                    .expect("Failed to initialize Goose async I/O runtime");
                Arc::new(IoRuntime::new(runtime))
            })
            .clone()
    }

    pub(crate) fn http_client(&self, policy: HttpUrlPolicy, follow_redirects: bool) -> Client {
        let pool = match (policy, follow_redirects) {
            (HttpUrlPolicy::BlockMetadataAndLinkLocal, true) => &self.shared_http,
            (HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback, true) => &self.confined_http,
            (HttpUrlPolicy::BlockMetadataAndLinkLocal, false) => &self.object_http,
            (HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback, false) => &self.confined_object_http,
        };
        pool.get_or_init(|| {
            let builder = policy.configure_client(Client::builder());
            let builder = if follow_redirects {
                builder
            } else {
                builder.redirect(reqwest::redirect::Policy::none())
            };
            builder
                .connect_timeout(Duration::from_secs(10))
                .user_agent(concat!("goose-io/", env!("CARGO_PKG_VERSION")))
                .build()
                .expect("Failed to initialize shared HTTP client")
        })
        .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uncertain_upload_cleanup_handoff_uses_run_prefixes() {
        let io = IoGlobalContext::default();
        io.retain_uncertain_uploads([
            "s3://bucket/table/data/staged-run/partition=one/a.parquet",
            "s3://bucket/table/data/staged-run/partition=two/b.parquet",
            "s3://bucket/table/data/compact-7-run/c.parquet",
            "s3://bucket/table/data/commit-compact-7-run/d.parquet",
            "s3://bucket/table/metadata/attempt.avro",
        ]);
        assert!(!io.take_uncertain_uploads("s3://bucket/table/data/staged-run2"));
        assert!(io.take_uncertain_uploads("s3://bucket/table/data/staged-run"));
        assert!(!io.take_uncertain_uploads("s3://bucket/table/data/staged-run"));
        assert!(io.take_uncertain_uploads("s3://bucket/table/data/compact-7-run/"));
        assert!(!io.take_uncertain_uploads("s3://bucket/table/data/commit-compact-7-run"));
        assert!(!io.take_uncertain_uploads("s3://bucket/table/metadata"));
    }

    #[test]
    fn saturated_cleanup_handoff_recovers_after_the_retention_window() {
        let io = IoGlobalContext::default();
        let ids = (0..=MAX_UNCERTAIN_PUBLISHES)
            .map(|index| format!("s3://bucket/table/data/staged-{index}/part.parquet"))
            .collect::<Vec<_>>();
        io.retain_uncertain_uploads(ids.iter().map(String::as_str));
        let unknown = "s3://bucket/another/data/staged-normal";
        assert!(io.take_uncertain_uploads(unknown));

        {
            let mut pending = io.uncertain_publishes.lock();
            assert_eq!(pending.prefixes.len(), MAX_UNCERTAIN_PUBLISHES);
            let saturated_at = pending.saturated_at.unwrap();
            pending.expire(saturated_at + UNCERTAIN_PUBLISH_HANDOFF_TTL);
            assert!(pending.prefixes.is_empty());
        }
        assert!(!io.take_uncertain_uploads(unknown));
    }

    #[test]
    fn io_bridge_keeps_the_environment_on_every_poll() {
        let ambient = GlobalContext::current();
        let isolated = GlobalContext::isolated()
            .env("IO_FIXTURE", "override")
            .build();
        let task = {
            let _context = isolated.enter();
            assert_eq!(
                crate::run_io(async { GlobalContext::current().env_var("IO_FIXTURE") }).as_deref(),
                Some("override")
            );
            crate::object_store::spawn_io(async {
                tokio::task::yield_now().await;
                GlobalContext::current().env_var("IO_FIXTURE")
            })
        };
        assert!(Arc::ptr_eq(&GlobalContext::current(), &ambient));
        assert_eq!(
            crate::run_io(async move { task.await.unwrap() }).as_deref(),
            Some("override")
        );
    }

    #[test]
    fn io_bridge_restores_tenant_after_each_poll() {
        use goose_ir::TenantTag;
        let tag = TenantTag::new("io/scope", 750).unwrap();
        let outer = TenantTag::current();
        let future = {
            let _scope = tag.enter();
            assert_eq!(crate::run_io(async { TenantTag::current() }), tag);
            crate::object_store::spawn_io(async {
                let before = TenantTag::current();
                tokio::task::yield_now().await;
                (before, TenantTag::current())
            })
        };
        assert_eq!(TenantTag::current(), outer);
        assert_eq!(
            crate::run_io(async move { future.await.unwrap() }),
            (tag.clone(), tag)
        );
        assert_eq!(TenantTag::current(), outer);
    }

    #[test]
    fn io_bridge_rejects_calls_from_async_runtime_threads() {
        let join = crate::object_store::spawn_io(async { crate::run_io(async { 42_usize }) });
        let err = crate::run_io(join);
        assert!(
            err.is_err(),
            "calling run_io from an async goose-io task must panic"
        );
    }

    #[test]
    fn forked_hosts_share_the_executor_but_not_prefetch_state() {
        let process = IoGlobalContext::current();
        let first = GlobalContext::isolated().build();
        let other = GlobalContext::isolated().build();
        let first_services = {
            let _context = first.enter();
            IoGlobalContext::current()
        };
        let other_services = {
            let _context = other.enter();
            IoGlobalContext::current()
        };
        assert!(Arc::ptr_eq(&process.runtime(), &first_services.runtime()));
        assert!(Arc::ptr_eq(
            &first_services.runtime(),
            &other_services.runtime()
        ));
        assert!(!Arc::ptr_eq(
            &first_services.io_semaphore,
            &other_services.io_semaphore
        ));
    }
}
