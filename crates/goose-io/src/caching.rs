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
use std::fs::File;
use std::future::Future;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::event::ManualResetEvent;
use bytes::Bytes;
use cache2::Cache;
use cache2::CacheConfig;
use cache2::Error as CacheError;
use cache2::ErrorKind as CacheErrorKind;
use cache2::FillControlOptions;
use cache2::FillLimits;
use cache2::L1EvictionPolicy;
use cache2::ReadAdmission;
use cache2::RuntimeOptions;
use cache2::StorageOptions;
use fastant::Instant;
use goose_ir::ErrorCode;
use parking_lot::Mutex;
use refill::ScanRefill;
use serde::Deserialize;
use serde::Serialize;

use crate::BoxFuture;
use crate::ByteRange;
use crate::CoalesceOptions;
use crate::ObjectStore;
use crate::ObjectStoreMetrics;
use crate::error::IoError;
use crate::io_runtime;
use crate::object_store::JoinAllResults;
use crate::object_store::ObjectReadMetadata;
use crate::object_store::prepare_coalesced_requests;
use crate::object_store::reassemble_span_into_outputs;
use crate::object_store::verify_pinned_metadata;
use crate::object_store::verify_pinned_ranges;

mod origins;
mod refill;
mod suffix;

fn is_transient_cache_error(kind: CacheErrorKind) -> bool {
    matches!(
        kind,
        CacheErrorKind::Overloaded | CacheErrorKind::Busy | CacheErrorKind::ResourceExhausted
    )
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CacheHint {
    HotMetadata,
    ScanColumn,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CacheSettings {
    pub cache_dir: Option<PathBuf>,
    pub cache_disk_bytes: u64,
    pub cache_memory_bytes: usize,
    pub cache_l1_bytes: usize,
    pub cache_block_bytes: usize,
}
impl Default for CacheSettings {
    fn default() -> Self {
        Self::for_container(goose_ir::GlobalContext::current().cgroup_memory_limit_bytes())
    }
}
impl CacheSettings {
    fn for_container(limit: Option<usize>) -> Self {
        let memory = limit.map_or(256 << 20, |n| (256 << 20).min(n / 4));
        let mut settings = Self {
            cache_dir: None,
            cache_disk_bytes: limit.map_or(1 << 30, |n| (1 << 30).min(n as u64 / 8)),
            cache_memory_bytes: memory,
            cache_l1_bytes: memory / 8,
            cache_block_bytes: 256 << 10,
        };
        // In a tiny container even one worker per cache I/O queue may not fit.
        // Keep ordinary scans available without installing the optional object cache.
        if limit.is_some() && settings.configs().is_err() {
            settings.set_memory_budget(0);
        }
        settings
    }
}
impl CacheSettings {
    /// Derives the optional cache path for a scratch directory. A RAM-backed
    /// scratch volume already shares capacity with query memory and spill files.
    pub fn implicit_cache_dir(scratch: &Path) -> Option<PathBuf> {
        #[cfg(target_os = "linux")]
        for parent in scratch.ancestors() {
            let parent = if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            };
            match File::open(parent) {
                Ok(file) => {
                    return (!crate::memory::memory_backed(&file).ok()?)
                        .then(|| scratch.join("cache"));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return None,
            }
        }
        Some(scratch.join("cache"))
    }

    /// Size the metadata L1 within the requested total cache budget.
    pub fn set_memory_budget(&mut self, bytes: usize) {
        self.cache_memory_bytes = bytes;
        self.cache_l1_bytes = bytes / 8;
    }

    pub fn validate(&self) -> exn::Result<(), IoError> {
        if self.cache_memory_bytes == 0 && self.cache_l1_bytes == 0 {
            return Ok(());
        }
        self.configs().map(drop)
    }

    fn configs(&self) -> exn::Result<(CacheConfig, CacheConfig), IoError> {
        // cache2 promotes successful L2 reads. Isolate scan pages in a zero-L1 cache
        // so even reused small blocks and EOF tails cannot evict hot metadata.
        let overhead = self
            .cache_memory_bytes
            .checked_sub(self.cache_l1_bytes)
            .ok_or_else(|| IoError::transport("L1 exceeds memory budget"))?;
        let hot_disk = (self.cache_disk_bytes / 8).max(3 << 20);
        let hot_page = self.cache_block_bytes.min(128 << 10);
        let hot = Self {
            cache_block_bytes: hot_page,
            cache_disk_bytes: hot_disk,
            cache_memory_bytes: self.cache_l1_bytes + overhead / 2,
            ..self.clone()
        };
        let scan = Self {
            cache_disk_bytes: self
                .cache_disk_bytes
                .checked_sub(hot_disk)
                .ok_or_else(|| IoError::transport("Disk budget too small for cache regions"))?,
            cache_memory_bytes: overhead - overhead / 2,
            cache_l1_bytes: 0,
            ..self.clone()
        };
        Ok((
            hot.config(Duration::from_millis(200))?,
            scan.config(Duration::from_secs(1))?,
        ))
    }
    fn config(&self, read_wait: Duration) -> exn::Result<CacheConfig, IoError> {
        let block = self.cache_block_bytes;
        if !block.is_power_of_two() || !(4096..=(16 << 20)).contains(&block) {
            return Err(exn::Exn::new(IoError::transport(
                "Cache block size must be a power of two between 4 KiB and 16 MiB",
            )));
        }
        let region = (block as u64 * 2).max(1 << 20);
        let regions = self.cache_disk_bytes / region;
        if regions < 3 {
            return Err(exn::Exn::new(IoError::transport(
                "Disk budget cannot hold two cache regions and a recovery image",
            )));
        }
        // The recovery index grows with entry count. Reserve its actual peak
        // instead of assuming a constant amount of free space on large volumes.
        let mut count = regions - 1;
        let layout = loop {
            let mut storage = StorageOptions::new(count * region);
            storage.region_size_bytes = region;
            storage.expected_entries = Some(
                usize::try_from(storage.capacity_bytes / block as u64)
                    .map_err(|_| IoError::transport("Cache disk budget too large"))?,
            );
            let layout = storage
                .build()
                .map_err(|e| IoError::transport(e.to_string()))?;
            if layout.peak_disk_bytes() <= self.cache_disk_bytes {
                break layout;
            }
            let excess = layout.peak_disk_bytes() - self.cache_disk_bytes;
            count = count.saturating_sub(excess.div_ceil(region));
            if count < 2 {
                return Err(exn::Exn::new(IoError::transport(
                    "Disk budget cannot fit the cache recovery index",
                )));
            }
        };
        let mut runtime = RuntimeOptions::default();
        runtime.managed_memory_limit_bytes = self.cache_memory_bytes;
        runtime.l1_capacity_bytes = self.cache_l1_bytes;
        runtime.append_shards = 1;
        // Each shard must be able to admit a whole metadata block plus its key.
        runtime.l1_shards = (self.cache_l1_bytes / (2 * block)).clamp(1, 32);
        // Wait for a resident L2 page when concurrent readers occupy the device.
        runtime.read_admission = ReadAdmission::Wait {
            timeout: read_wait,
            max_waiters: Some(1024),
        };
        runtime.l1_eviction_policy = L1EvictionPolicy::S3Fifo;
        runtime.fill_control = FillControlOptions::Adaptive(FillLimits::new(1 << 30, 100000));
        runtime.stats.activity_counters = true;
        // Reduce the number of cache worker stacks when the default topology
        // would consume the tier's budget. Keep the full topology when it fits.
        loop {
            match CacheConfig::new(layout.clone(), runtime.clone()) {
                Ok(config) => return Ok(config),
                Err(error) => {
                    if let cache2::IoEngineOptions::Posix(ref mut io) = runtime.io_engine
                        && (io.read_workers > 1 || io.write_workers > 1)
                    {
                        io.read_workers = io.read_workers.div_ceil(2);
                        io.write_workers = io.write_workers.div_ceil(2);
                        continue;
                    }
                    exn::bail!(IoError::transport(format!("Cache configuration: {error}")));
                }
            }
        }
    }
}
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CacheStats {
    pub l1_hits: u64,
    pub l2_hits: u64,
    pub l2_misses: u64,
    pub l2_read_overloads: u64,
    /// Logical backing-store reads started after a metadata L2 admission rejection.
    pub metadata_read_admission_fallbacks: u64,
    /// Logical backing-store reads started after a scan L2 admission rejection.
    pub scan_read_admission_fallbacks: u64,
    pub l2_read_busy_misses: u64,
    pub l2_read_memory_misses: u64,
    pub write_rejections: u64,
    pub bypasses: u64,
    pub managed_memory_bytes: usize,
    pub managed_memory_limit_bytes: usize,
    pub peak_disk_bytes: u64,
    pub startup_mode: String,
    pub inner_get_requests: u64,
    pub inner_bytes_transferred: u64,
}

#[derive(Default)]
pub struct LocalFileStore {
    metrics: ObjectStoreMetrics,
    local_policy: crate::LocalPathPolicy,
    handles: Mutex<HashMap<PathBuf, (u64, crate::PreadFile)>>,
}

impl LocalFileStore {
    pub fn with_policy(local_policy: crate::LocalPathPolicy) -> Self {
        Self {
            local_policy,
            ..Self::default()
        }
    }

    fn checked_path(&self, key: &str) -> exn::Result<PathBuf, IoError> {
        let path = crate::local_path_from_location(key)?;
        self.local_policy.check_path(&path)?;
        Ok(path)
    }

    fn open_pread(&self, path: &Path) -> exn::Result<crate::PreadFile, IoError> {
        let (_, ver) = file_version(path)?;
        {
            let guard = self.handles.lock();
            if let Some((cached_ver, pread)) = guard.get(path)
                && *cached_ver == ver
            {
                return Ok(pread.clone());
            }
        }
        let pread = crate::PreadFile::open(path)?;
        let mut guard = self.handles.lock();
        if guard.len() >= 256 && !guard.contains_key(path) {
            guard.clear();
        }
        guard.insert(path.to_owned(), (ver, pread.clone()));
        Ok(pread)
    }
}
pub fn file_version(path: &Path) -> exn::Result<(u64, u64), IoError> {
    let m = std::fs::metadata(path).map_err(|e| crate::local_access_error(path, e))?;
    metadata_version(&m)
}
pub(crate) fn metadata_version(m: &std::fs::Metadata) -> exn::Result<(u64, u64), IoError> {
    let mut hash = goose_ir::hash::Xxh3_64::new();
    hash.update(&m.len().to_le_bytes());
    let modified = m
        .modified()
        .map_err(|e| IoError::transport(e.to_string()))?;
    let ns = modified
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| IoError::transport("Unsupported file modification timestamp"))?
        .as_nanos();
    hash.update(&ns.to_le_bytes());
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        hash.update(&m.dev().to_le_bytes());
        hash.update(&m.ino().to_le_bytes());
        hash.update(&m.ctime().to_le_bytes());
        hash.update(&m.ctime_nsec().to_le_bytes());
    }
    Ok((m.len(), hash.digest()))
}
impl ObjectStore for LocalFileStore {
    fn schedules_reads(&self) -> bool {
        true
    }

    fn supports_local_replay(&self) -> bool {
        true
    }

    fn authorize_read(&self, key: &str) -> exn::Result<(), IoError> {
        self.checked_path(key).map(|_| ())
    }

    fn version<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            file_version(&path).map(Some)
        })
    }
    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            Ok(file_version(&path)?.0)
        })
    }
    fn file_metadata<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<ObjectReadMetadata, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            let (length, version) = file_version(&path)?;
            Ok(ObjectReadMetadata {
                length,
                version: Some(version),
            })
        })
    }
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            let pread = self.open_pread(&path)?;
            let t0 = fastant::Instant::now();
            let data = crate::object_store::spawn_blocking_io(move || {
                pread
                    .read_column_chunk(start, len)
                    .map(|slice| slice.data().clone())
            })
            .await
            .map_err(|e| IoError::transport(e.to_string()))??;
            self.metrics
                .bytes_requested
                .fetch_add(len as u64, Ordering::Relaxed);
            self.metrics.record_timed_get(len, t0);
            Ok(data)
        })
    }

    fn get_ranges_pinned_with_hint<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        _hint: CacheHint,
        expected: ObjectReadMetadata,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            verify_pinned_ranges(ranges, expected)?;
            let as_metadata = |(length, version)| ObjectReadMetadata {
                length,
                version: Some(version),
            };
            verify_pinned_metadata(file_version(&path).map(as_metadata), expected)?;
            let pread = match self.open_pread(&path) {
                Err(error) if error.code == ErrorCode::TableNotFound => {
                    exn::bail!(IoError::cas_conflict(
                        "Object disappeared during a pinned read"
                    ));
                }
                result => result?,
            };
            let fd_metadata = || {
                let metadata = pread
                    .metadata()
                    .map_err(|error| crate::local_access_error(&path, error))?;
                metadata_version(&metadata).map(as_metadata)
            };
            verify_pinned_metadata(fd_metadata(), expected)?;
            let Some(plan) = prepare_coalesced_requests(ranges, opts, Some(&self.metrics), true)?
            else {
                return Ok(vec![Bytes::new(); ranges.len()]);
            };
            let reader = pread.clone();
            let count = ranges.len();
            let t0 = fastant::Instant::now();
            let result =
                crate::object_store::spawn_blocking_io(move || -> exn::Result<_, IoError> {
                    let mut stripes = vec![Vec::new(); plan.spans.len()];
                    let mut transferred = 0;
                    let requests = plan.requests.len();
                    for (span, _, start, len) in plan.requests {
                        let bytes = reader.read_column_chunk(start, len)?.data().clone();
                        stripes[span].push((start, bytes));
                        transferred += len as u64;
                    }
                    let mut outputs = vec![Bytes::new(); count];
                    for (span, stripes) in plan.spans.iter().zip(&stripes) {
                        reassemble_span_into_outputs(span, stripes, &mut outputs)?;
                    }
                    Ok((outputs, transferred, requests))
                })
                .await
                .map_err(|e| IoError::transport(e.to_string()))?;
            let elapsed_ns = t0.elapsed().as_nanos() as u64;
            verify_pinned_metadata(fd_metadata(), expected)?;
            verify_pinned_metadata(file_version(&path).map(as_metadata), expected)?;
            let (outputs, transferred, requests) = result?;
            self.metrics
                .get_requests
                .fetch_add(requests as u64, Ordering::Relaxed);
            self.metrics
                .bytes_transferred
                .fetch_add(transferred, Ordering::Relaxed);
            self.metrics
                .io_wait_ns
                .fetch_add(elapsed_ns, Ordering::Relaxed);
            Ok(outputs)
        })
    }
    fn metrics(&self) -> Option<&ObjectStoreMetrics> {
        Some(&self.metrics)
    }
}
struct Flight {
    ready: ManualResetEvent,
    // Byte offset within the block. A non-admitting scan can return a partial block.
    result: OnceLock<Result<(usize, Bytes), IoError>>,
}
type Flights = Mutex<HashMap<Vec<u8>, Arc<Flight>>>;
struct Leader {
    key: Vec<u8>,
    flight: Arc<Flight>,
    table: Arc<Flights>,
}
impl Leader {
    fn finish(&self, result: Result<Bytes, IoError>) {
        self.finish_at(0, result);
    }
    fn finish_at(&self, offset: usize, result: Result<Bytes, IoError>) {
        let _ = self.flight.result.set(result.map(|bytes| (offset, bytes)));
        self.flight.ready.set();
    }
}
impl Drop for Leader {
    fn drop(&mut self) {
        if self.flight.result.get().is_none() {
            self.finish(Err(IoError::new(
                ErrorCode::Cancelled,
                "Concurrent object-cache fill was cancelled",
            )));
        }
        self.table.lock().remove(&self.key);
    }
}
/// Upper bound on cached version leases. Each lease costs roughly a path plus 64 bytes, so the
/// cap keeps the map near a few MiB while covering tables with tens of thousands of files.
const MAX_VERSION_LEASES: usize = 32_768;
const MAX_LEASE_PATH_BYTES: usize = 4096;

#[derive(Hash, PartialEq, Eq)]
struct LeaseKey {
    // Keep the location for prefix invalidation without retaining signed query strings.
    location: String,
    identity: [u8; 32],
}

struct VersionLease {
    published: Instant,
    ttl: Duration,
    metadata: ObjectReadMetadata,
}

struct LeaseProbe {
    key: LeaseKey,
    ttl: Duration,
    sampled: Instant,
    generation: u64,
}

/// Drops the older half of live leases so a working set larger than the cap keeps reusing its
/// newer half instead of losing every lease at once.
fn evict_oldest_half(entries: &mut HashMap<LeaseKey, VersionLease>) {
    let mut published: Vec<Instant> = entries.values().map(|lease| lease.published).collect();
    let evict = published.len() / 2;
    if evict == 0 {
        return;
    }
    let cutoff = *published.select_nth_unstable(evict - 1).1;
    let older = published.iter().filter(|at| **at < cutoff).count();
    // Leases published at the cutoff fill the remainder so exactly `evict` entries go.
    let mut ties = evict - older;
    entries.retain(|_, lease| {
        if lease.published < cutoff {
            return false;
        }
        if lease.published == cutoff && ties > 0 {
            ties -= 1;
            return false;
        }
        true
    });
}

#[derive(Default)]
struct VersionLeases {
    entries: HashMap<LeaseKey, VersionLease>,
    generation: u64,
}

fn invalidation_location(key: &str) -> String {
    if crate::is_remote_uri(key) {
        let uri = crate::canonicalize_remote_uri(key).unwrap_or_else(|_| key.to_owned());
        crate::redact_uri(&uri)
    } else {
        key.to_owned()
    }
}

struct LazyTier {
    read_admission_fallbacks: AtomicU64,
    path: PathBuf,
    config: CacheConfig,
    persisted: asyncband::once::OnceCell<bool>,
    device: OnceLock<crate::local_io::Device>,
    opened: OnceLock<(Cache, crate::memory::IoMemoryCharge)>,
    opening: Arc<asyncband::mutex::Mutex<()>>,
    closed: AtomicBool,
}

impl LazyTier {
    fn new(path: PathBuf, config: CacheConfig) -> Self {
        Self {
            read_admission_fallbacks: AtomicU64::new(0),
            path,
            config,
            persisted: Default::default(),
            device: OnceLock::new(),
            opened: OnceLock::new(),
            opening: Arc::default(),
            closed: AtomicBool::new(false),
        }
    }

    async fn open(self: &Arc<Self>) -> exn::Result<&Cache, IoError> {
        if self.closed.load(Ordering::Acquire) {
            exn::bail!(IoError::transport("Object cache tier is closed"));
        }
        if let Some((cache, _)) = self.opened.get() {
            return Ok(cache);
        }
        let opening = self.opening.clone().lock_owned().await;
        if self.closed.load(Ordering::Acquire) {
            exn::bail!(IoError::transport("Object cache tier is closed"));
        }
        if let Some((cache, _)) = self.opened.get() {
            return Ok(cache);
        }

        let mut dirs = std::fs::DirBuilder::new();
        dirs.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dirs.mode(0o700);
        }
        let parent = self
            .path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        dirs.create(parent)
            .map_err(|error| crate::local_access_error(parent, error))?;
        let metadata =
            std::fs::metadata(parent).map_err(|e| crate::local_access_error(parent, e))?;
        let device = self
            .device
            .get_or_init(|| crate::local_io::Device::for_file(&metadata))
            .clone();
        let budget = goose_vector::ContainerMemory::current();
        let mut bytes = self.config.runtime().managed_memory_limit_bytes;
        if budget.is_some() {
            let dir = File::open(parent).map_err(|e| crate::local_access_error(parent, e))?;
            if crate::memory::memory_backed(&dir)
                .map_err(|e| crate::local_access_error(parent, e))?
            {
                bytes = bytes.saturating_add(
                    usize::try_from(self.config.storage().peak_disk_bytes()).unwrap_or(usize::MAX),
                );
            }
        }
        let mut charge = crate::memory::IoMemoryCharge::new(budget);
        charge.grow_to(bytes, "Object cache")?;
        // A cancelled read may drop its waiter while cache recovery is doing blocking I/O.
        // The task owns the lock through publication so a retry cannot race that recovery.
        let tier = Arc::clone(self);
        crate::object_store::spawn_io(async move {
            let _opening = opening;
            let _permit = device.acquire_async(0).await?;
            let cache = open_cache(tier.path.clone(), tier.config.clone()).await?;
            tier.opened.get_or_init(|| (cache, charge));
            Ok::<_, exn::Exn<IoError>>(())
        })
        .await
        .map_err(|error| IoError::transport(error.to_string()))??;
        Ok(&self.opened.get().expect("completed cache open").0)
    }

    async fn close_warm(&self) -> exn::Result<(), IoError> {
        let _opening = self.opening.lock().await;
        self.closed.store(true, Ordering::Release);
        if let Some((cache, _)) = self.opened.get() {
            let _permit = self
                .device
                .get()
                .expect("open cache device")
                .acquire_async(0)
                .await?;
            cache
                .close_warm()
                .await
                .map_err(|error| IoError::transport(error.to_string()))?;
        }
        Ok(())
    }
}

// Scope only the synchronous construction of the scan. Its bound cache view
// travels with the source into demand, lookahead and late column reads.
tokio::task_local! { pub(crate) static REPLAY_SOURCE: (); }

pub struct CachingObjectStore {
    allow_scan_fill: bool,
    inner: Arc<dyn ObjectStore>,
    origins: Arc<origins::CacheOrigins>,
    hot: Arc<LazyTier>,
    scan: Arc<LazyTier>,
    block: usize,
    flights: Arc<Flights>,
    leases: Arc<Mutex<VersionLeases>>,
    refill: Arc<ScanRefill>,
    bypasses: Arc<AtomicU64>,
}
impl Drop for CachingObjectStore {
    fn drop(&mut self) {
        self.origins.detach(&self.inner);
    }
}

async fn open_cache(path: PathBuf, config: CacheConfig) -> exn::Result<Cache, IoError> {
    let handle = io_runtime().handle().clone();
    let result = match Cache::open_with_handle(&path, config.clone(), handle.clone()).await {
        Err(error) if error.kind() == CacheErrorKind::CorruptData => {
            log::warn!("Discarding corrupt cache at '{}'", path.display());
            for suffix in ["", ".state", ".image", ".image.next"] {
                let mut name = path.as_os_str().to_owned();
                name.push(suffix);
                match std::fs::remove_file(&name) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => {
                        return Err(crate::local_access_error(Path::new(&name), error).into());
                    }
                }
            }
            Cache::open_with_handle(&path, config, handle).await
        }
        result => result,
    };
    result.map_err(|error| exn::Exn::new(IoError::transport(error.to_string())))
}

#[derive(Clone, Copy)]
enum RefillMode {
    Bypass,
    Optional,
    WorkingSet,
}

impl CachingObjectStore {
    pub async fn open(
        dir: &Path,
        settings: &CacheSettings,
        inner: Arc<dyn ObjectStore>,
    ) -> exn::Result<Self, IoError> {
        let (meta_config, data_config) = settings.configs()?;
        let refill_bytes = (data_config.runtime().managed_memory_limit_bytes / 4)
            .min(16 << 20)
            .max(settings.cache_block_bytes);
        let origins = Arc::new(origins::CacheOrigins::default());
        origins.attach(&inner);
        Ok(Self {
            origins,
            allow_scan_fill: true,
            inner,
            hot: Arc::new(LazyTier::new(dir.join("metadata.cache"), meta_config)),
            scan: Arc::new(LazyTier::new(dir.join("blocks.cache"), data_config)),
            block: settings.cache_block_bytes,
            flights: Arc::new(Mutex::default()),
            leases: Arc::new(Mutex::default()),
            refill: Arc::new(ScanRefill::new(refill_bytes)),
            bypasses: Arc::new(0.into()),
        })
    }

    /// Returns a view sharing the cache tiers and version leases over another backing store.
    pub fn with_inner(&self, inner: Arc<dyn ObjectStore>) -> Arc<Self> {
        self.view(inner, self.allow_scan_fill)
    }

    fn view(&self, inner: Arc<dyn ObjectStore>, allow_scan_fill: bool) -> Arc<Self> {
        self.origins.attach(&inner);
        Arc::new(Self {
            origins: self.origins.clone(),
            allow_scan_fill,
            inner,
            hot: Arc::clone(&self.hot),
            scan: Arc::clone(&self.scan),
            block: self.block,
            flights: Arc::clone(&self.flights),
            leases: Arc::clone(&self.leases),
            refill: Arc::clone(&self.refill),
            bypasses: Arc::clone(&self.bypasses),
        })
    }

    pub async fn close_warm(&self) -> exn::Result<(), IoError> {
        self.refill.close().await;
        let (hot, scan) = tokio::join!(self.hot.close_warm(), self.scan.close_warm());
        hot.and(scan)
    }

    pub fn stats(&self) -> Option<CacheStats> {
        let (inner_get_requests, inner_bytes_transferred) = self.origins.totals();
        let mut stats = CacheStats {
            bypasses: self.bypasses.load(Ordering::Relaxed),
            metadata_read_admission_fallbacks: self
                .hot
                .read_admission_fallbacks
                .load(Ordering::Relaxed),
            scan_read_admission_fallbacks: self
                .scan
                .read_admission_fallbacks
                .load(Ordering::Relaxed),
            startup_mode: "Unopened".into(),
            inner_get_requests,
            inner_bytes_transferred,
            ..Default::default()
        };
        let mut mode = None;
        for tier in [&self.hot, &self.scan] {
            stats.managed_memory_limit_bytes += tier.config.runtime().managed_memory_limit_bytes;
            if let Some((cache, _)) = tier.opened.get() {
                let snapshot = cache.snapshot().ok()?;
                stats.l1_hits += snapshot.l1_hits;
                stats.l2_hits += snapshot.l2_hits;
                stats.l2_misses += snapshot.l2_misses;
                stats.l2_read_overloads += snapshot.l2_read_overloads;
                stats.l2_read_busy_misses += snapshot.l2_read_busy_misses;
                stats.l2_read_memory_misses += snapshot.l2_read_memory_misses;
                stats.write_rejections += snapshot.write_rejections;
                stats.managed_memory_bytes += snapshot.managed_memory_bytes;
                stats.peak_disk_bytes += snapshot.logical_disk_peak_bytes;
                let startup = cache.startup_mode();
                stats.startup_mode = if mode.is_some_and(|previous| previous != startup) {
                    "Mixed".into()
                } else {
                    format!("{startup:?}")
                };
                mode = Some(startup);
            }
        }
        Some(stats)
    }

    fn lease_identity(key: &str, namespace: Option<&str>) -> [u8; 32] {
        let mut hash = blake3::Hasher::new();
        if let Some(namespace) = namespace {
            hash.update(&[1]);
            hash.update(&(namespace.len() as u64).to_le_bytes());
            hash.update(namespace.as_bytes());
        } else {
            hash.update(&[0]);
        }
        hash.update(key.as_bytes());
        *hash.finalize().as_bytes()
    }

    fn lease_key(key: &str, namespace: Option<&str>) -> LeaseKey {
        LeaseKey {
            location: invalidation_location(key),
            identity: Self::lease_identity(key, namespace),
        }
    }

    async fn read_origin<T>(
        &self,
        bytes: u64,
        read: impl Future<Output = exn::Result<T, IoError>>,
    ) -> exn::Result<T, IoError> {
        let io = crate::IoGlobalContext::current();
        crate::object_store::before_deadline(
            crate::object_store::io_deadline(),
            io.read(self.inner.as_ref(), bytes, read),
        )
        .await
    }

    async fn read_after_lookup<T>(
        &self,
        tier: &LazyTier,
        admission_rejected: bool,
        bytes: u64,
        read: impl Future<Output = exn::Result<T, IoError>>,
    ) -> exn::Result<T, IoError> {
        self.read_origin(bytes, async {
            if admission_rejected {
                tier.read_admission_fallbacks
                    .fetch_add(1, Ordering::Relaxed);
            }
            read.await
        })
        .await
    }

    async fn metadata_after_authorization(
        &self,
        key: &str,
        namespace: Option<&str>,
        reuse_lease: bool,
        origin: impl Future<Output = exn::Result<Option<ObjectReadMetadata>, IoError>>,
    ) -> exn::Result<(Option<ObjectReadMetadata>, bool), IoError> {
        let (hit, probe) = self.observation_probe(key, namespace);
        if let Some(metadata) = hit.filter(|_| reuse_lease) {
            return Ok((Some(metadata), true));
        }
        let metadata = self.read_origin(0, origin).await?;
        if let (Some(probe), Some(metadata)) = (probe, metadata) {
            self.publish_lease(probe, metadata);
        }
        Ok((metadata, false))
    }

    fn lease_probe(
        &self,
        key: &str,
        namespace: Option<&str>,
    ) -> (Option<ObjectReadMetadata>, Option<LeaseProbe>) {
        let (hit, probe) = self.observation_probe(key, namespace);
        (hit, probe.filter(|probe| !probe.ttl.is_zero()))
    }

    /// Like [`Self::lease_probe`], but also returns a probe with a zero TTL for an object
    /// whose store grants no lease. Publishing it records the observed version, which never
    /// satisfies a metadata lookup but lets a later cached read look up its blocks under that
    /// version and confirm it with one request after its reads.
    fn observation_probe(
        &self,
        key: &str,
        namespace: Option<&str>,
    ) -> (Option<ObjectReadMetadata>, Option<LeaseProbe>) {
        if key.len() > MAX_LEASE_PATH_BYTES {
            return (None, None);
        }
        let ttl = self.version_lease_ttl(key).unwrap_or(Duration::ZERO);
        let key = Self::lease_key(key, namespace);
        let leases = self.leases.lock();
        let hit = leases
            .entries
            .get(&key)
            // An unversioned observation only fences older probes. Never use it
            // to satisfy a metadata lookup or to read cached bytes.
            .filter(|lease| {
                lease.metadata.version.is_some() && lease.published.elapsed() < lease.ttl.min(ttl)
            })
            .map(|lease| lease.metadata);
        (
            hit,
            Some(LeaseProbe {
                key,
                ttl,
                sampled: Instant::now(),
                generation: leases.generation,
            }),
        )
    }

    fn publish_lease(&self, probe: LeaseProbe, metadata: ObjectReadMetadata) {
        let LeaseProbe {
            key: lease_key,
            ttl,
            sampled,
            generation,
        } = probe;
        let mut leases = self.leases.lock();
        // A mutation or newer probe must not be overwritten by an older answer.
        if leases.generation == generation
            && (ttl.is_zero() || sampled.elapsed() < ttl)
            && leases
                .entries
                .get(&lease_key)
                .is_none_or(|lease| lease.published < sampled)
        {
            if leases.entries.len() >= MAX_VERSION_LEASES {
                leases
                    .entries
                    .retain(|_, lease| lease.published.elapsed() < lease.ttl);
                if leases.entries.len() >= MAX_VERSION_LEASES {
                    evict_oldest_half(&mut leases.entries);
                }
            }
            leases.entries.insert(
                lease_key,
                VersionLease {
                    published: sampled,
                    ttl,
                    metadata,
                },
            );
        }
    }

    async fn version_after_authorization(
        &self,
        key: &str,
        namespace: Option<&str>,
        reuse_lease: bool,
    ) -> exn::Result<(Option<ObjectReadMetadata>, bool), IoError> {
        let origin = async {
            self.inner.version(key).await.map(|version| {
                version.map(|(length, version)| ObjectReadMetadata {
                    length,
                    version: Some(version),
                })
            })
        };
        self.metadata_after_authorization(key, namespace, reuse_lease, origin)
            .await
    }

    /// The last versioned observation of `key` when it is not a live lease. A cached read
    /// may look up its blocks under it, but must confirm the version before it returns.
    fn version_guess(&self, key: &str, namespace: Option<&str>) -> Option<ObjectReadMetadata> {
        if key.len() > MAX_LEASE_PATH_BYTES {
            return None;
        }
        let ttl = self.version_lease_ttl(key).unwrap_or(Duration::ZERO);
        let key = Self::lease_key(key, namespace);
        let leases = self.leases.lock();
        leases
            .entries
            .get(&key)
            .filter(|lease| {
                lease.metadata.version.is_some() && lease.published.elapsed() >= lease.ttl.min(ttl)
            })
            .map(|lease| lease.metadata)
    }

    /// Probes the origin after a cached read's block reads and reports whether the object
    /// still has the version the blocks were keyed by. Because a version names one content,
    /// observing it before and after a range read proves the bytes belong to it.
    async fn confirm_version(
        &self,
        key: &str,
        namespace: Option<&str>,
        length: u64,
        version: u64,
    ) -> exn::Result<bool, IoError> {
        let (current, _) = self
            .version_after_authorization(key, namespace, false)
            .await?;
        Ok(current
            == Some(ObjectReadMetadata {
                length,
                version: Some(version),
            }))
    }

    pub fn invalidate_version(&self, key: &str) {
        let location = invalidation_location(key);
        let mut leases = self.leases.lock();
        leases.generation = leases.generation.wrapping_add(1);
        leases
            .entries
            .retain(|candidate, _| candidate.location != location);
    }

    pub fn invalidate_version_prefix(&self, key: &str) {
        let location = invalidation_location(key);
        let prefix = location.trim_end_matches('/');
        let mut leases = self.leases.lock();
        leases.generation = leases.generation.wrapping_add(1);
        leases.entries.retain(|candidate, _| {
            candidate.location != prefix
                && !candidate
                    .location
                    .strip_prefix(prefix)
                    .is_some_and(|tail| tail.starts_with('/'))
        });
    }

    fn record_cache_error(&self, op: &str, err: &CacheError) {
        Self::count_cache_error(&self.bypasses, op, err);
    }

    fn count_cache_error(bypasses: &AtomicU64, op: &str, err: &CacheError) {
        bypasses.fetch_add(1, Ordering::Relaxed);
        if !is_transient_cache_error(err.kind()) {
            log::warn!(
                "cache2 {op} failed with non-transient error ({:?}): {err}",
                err.kind()
            );
        }
    }
    fn block_keys(
        &self,
        obj_key: &str,
        namespace: Option<&str>,
        version: u64,
        hint: CacheHint,
    ) -> impl Fn(u32) -> Vec<u8> {
        let mut prefix = blake3::Hasher::new();
        if let Some(namespace) = namespace {
            prefix.update(b"ns:");
            prefix.update(namespace.as_bytes());
            prefix.update(&[0]);
        }
        prefix.update(obj_key.as_bytes());
        prefix.update(&(self.block as u64).to_le_bytes());
        let scan_hash = (hint == CacheHint::ScanColumn).then(|| prefix.finalize());
        move |index| {
            let mut key = Vec::with_capacity(29);
            let digest = if let Some(digest) = scan_hash {
                key.push(b'D');
                digest
            } else {
                key.push(b'F');
                prefix.clone().update(&index.to_le_bytes()).finalize()
            };
            key.extend_from_slice(&digest.as_bytes()[..16]);
            key.extend_from_slice(&version.to_le_bytes());
            if hint == CacheHint::ScanColumn {
                key.extend_from_slice(&index.to_le_bytes());
            }
            key
        }
    }

    async fn read(
        &self,
        obj_key: &str,
        ranges: &[ByteRange],
        opts: CoalesceOptions,
        hint: CacheHint,
        pinned: Option<ObjectReadMetadata>,
    ) -> exn::Result<Vec<Bytes>, IoError> {
        crate::object_store::before_deadline(
            crate::object_store::io_deadline(),
            self.read_cached(obj_key, ranges, opts, hint, pinned, RefillMode::Optional),
        )
        .await
    }

    async fn read_cached(
        &self,
        obj_key: &str,
        ranges: &[ByteRange],
        mut opts: CoalesceOptions,
        hint: CacheHint,
        pinned: Option<ObjectReadMetadata>,
        refill: RefillMode,
    ) -> exn::Result<Vec<Bytes>, IoError> {
        let refill = if !self.allow_scan_fill && hint == CacheHint::ScanColumn {
            RefillMode::Bypass
        } else {
            refill
        };
        let namespace = self.inner.authorized_cache_namespace_async(obj_key).await?;
        let namespace = namespace.as_deref();
        let read_at = |opts, snapshot| {
            let bytes = ranges
                .iter()
                .fold(0u64, |n, r| n.saturating_add(r.len as u64));
            let read = match snapshot {
                Some(expected) => self
                    .inner
                    .get_ranges_pinned_with_hint(obj_key, ranges, opts, hint, expected),
                None => self
                    .inner
                    .get_ranges_coalesced_with_hint(obj_key, ranges, opts, hint),
            };
            self.read_origin(bytes, read)
        };
        let read_origin = |opts| read_at(opts, pinned);
        if let Some(expected) = pinned {
            verify_pinned_ranges(ranges, expected)?;
            if expected.version.is_none() {
                return read_origin(opts).await;
            }
        }
        let required_end = ranges
            .iter()
            .try_fold(0_u64, |end, range| {
                range.end().map(|range_end| end.max(range_end))
            })
            .ok_or_else(|| IoError::transport("Object range outside file"))?;
        let probe = async {
            let (version, leased) = self
                .version_after_authorization(obj_key, namespace, true)
                .await?;
            if leased
                && (pinned.is_some_and(|expected| version != Some(expected))
                    || version.is_some_and(|metadata| required_end > metadata.length))
            {
                self.invalidate_version(obj_key);
                return self
                    .version_after_authorization(obj_key, namespace, false)
                    .await
                    .map(|(version, _)| version);
            }
            Ok(version)
        };
        // An unpinned read of an object observed before looks its blocks up under that
        // version and confirms it with one origin request after its reads, so a miss costs
        // one range read and one version probe instead of a probe on each side of the read.
        let guess = pinned
            .is_none()
            .then(|| self.version_guess(obj_key, namespace))
            .flatten()
            .filter(|metadata| {
                required_end <= metadata.length && ranges.iter().any(|range| range.len > 0)
            });
        let guessed = guess.is_some();
        let observed = match guess {
            Some(metadata) => Ok(Some(metadata)),
            None => probe.await,
        };
        let (length, version) = match observed {
            Ok(actual) if pinned.is_some_and(|expected| actual != Some(expected)) => {
                exn::bail!(IoError::cas_conflict("Object changed during a pinned read"));
            }
            Ok(Some(ObjectReadMetadata {
                length,
                version: Some(version),
            })) => (length, version),
            Ok(_) => return read_origin(opts).await,
            Err(error) if error.code == ErrorCode::Transport => {
                self.bypasses.fetch_add(1, Ordering::Relaxed);
                return read_origin(opts).await;
            }
            Err(error) if pinned.is_some() && error.code == ErrorCode::TableNotFound => {
                exn::bail!(IoError::cas_conflict(
                    "Object disappeared during a pinned read"
                ));
            }
            Err(error) => return Err(error),
        };
        let block_keys = self.block_keys(obj_key, namespace, version, hint);
        let mut blocks = BTreeMap::new();
        // cache2 caps a charged L1 entry at 256 KiB, including its key.
        let size = match hint {
            CacheHint::HotMetadata => self.block.min(128 << 10),
            CacheHint::ScanColumn => self.block,
        } as u64;
        for r in ranges {
            let end = r
                .end()
                .filter(|n| *n <= length)
                .ok_or_else(|| IoError::transport("Object range outside file"))?;
            if r.len == 0 {
                continue;
            }
            for n in r.start / size..=(end - 1) / size {
                let Ok(index) = u32::try_from(n) else {
                    return read_origin(opts).await;
                };
                // Several columns can overlap the same block. Retain their
                // enclosing span so a bypass miss need not read its unused edges.
                let start = n * size;
                let lo = r.start.max(start);
                let hi = end.min(start.saturating_add(size));
                let (_, span) = blocks
                    .entry(index)
                    .or_insert_with(|| (block_keys(index), lo..hi));
                span.start = span.start.min(lo);
                span.end = span.end.max(hi);
            }
        }
        if blocks.is_empty() {
            return Ok(vec![Bytes::new(); ranges.len()]);
        }
        let tier = if hint == CacheHint::HotMetadata {
            &self.hot
        } else {
            &self.scan
        };
        let cache = match tier.open().await {
            Ok(cache) => cache,
            Err(error) if error.code == ErrorCode::MemoryLimitExceeded => {
                self.bypasses.fetch_add(1, Ordering::Relaxed);
                return read_origin(opts).await;
            }
            Err(error) => return Err(error),
        };
        let mut leaders = Vec::new();
        let mut waiting = BTreeMap::new();
        {
            let mut flights = self.flights.lock();
            for (index, (key, span)) in blocks {
                let f = flights.entry(key.clone()).or_insert_with(|| {
                    let flight = Arc::new(Flight {
                        ready: Default::default(),
                        result: OnceLock::new(),
                    });
                    leaders.push((
                        index,
                        Leader {
                            key,
                            flight: flight.clone(),
                            table: self.flights.clone(),
                        },
                    ));
                    flight
                });
                waiting.insert(index, (f.clone(), span));
            }
        }
        // Enroll all keys before yielding. Complete owned fills before awaiting
        // followers, even when two overlapping requests own different blocks.
        let mut missing = Vec::new();
        let mut admission_rejected = false;
        let mut leaders = leaders.into_iter();
        while leaders.len() > 0 {
            let lookups = leaders
                .by_ref()
                .take(64)
                .map(
                    |(index, leader)| -> BoxFuture<'_, exn::Result<_, IoError>> {
                        Box::pin(async move {
                            let _permit = tier
                                .device
                                .get()
                                .expect("open cache device")
                                .acquire_async(size)
                                .await?;
                            let start = u64::from(index) * size;
                            let expected_len = (length - start).min(size) as usize;
                            let hit = cache.get(&leader.key).await.map(|value| {
                                value.and_then(|v| {
                                    if v.as_ref().len() == expected_len {
                                        // Return cache2's managed read buffer with this
                                        // lookup, before waiting for its 63 siblings.
                                        Some(Bytes::copy_from_slice(v.as_ref()))
                                    } else {
                                        self.bypasses.fetch_add(1, Ordering::Relaxed);
                                        log::warn!(
                                            "Cache block length did not match the object version"
                                        );
                                        None
                                    }
                                })
                            });
                            Ok((index, leader, hit))
                        })
                    },
                )
                .collect();
            for (index, leader, hit) in JoinAllResults::new(lookups).await? {
                let start = u64::from(index) * size;
                let expected_len = (length - start).min(size) as usize;
                match hit {
                    Ok(Some(value)) => {
                        leader.finish(Ok(value));
                        continue;
                    }
                    Ok(None) => {}
                    Err(err) => {
                        admission_rejected |= err.kind() == CacheErrorKind::Overloaded;
                        self.record_cache_error("get", &err);
                    }
                }
                let range = if matches!(refill, RefillMode::Bypass) {
                    let (_, span) = &waiting[&index];
                    ByteRange::new(span.start, (span.end - span.start) as usize)
                } else {
                    ByteRange::new(start, expected_len)
                };
                missing.push((leader, range));
            }
        }
        if !missing.is_empty() {
            opts.max_gap_bytes = opts.max_gap_bytes.min(size as usize - 1);
            let holes = missing.iter().map(|(_, r)| *r).collect::<Vec<_>>();
            let fill = async {
                let bytes = holes
                    .iter()
                    .fold(0u64, |n, r| n.saturating_add(r.len as u64));
                let read = match pinned {
                    Some(expected) => self
                        .inner
                        .get_ranges_pinned_with_hint(obj_key, &holes, opts, hint, expected),
                    None => self
                        .inner
                        .get_ranges_coalesced_with_hint(obj_key, &holes, opts, hint),
                };
                let data = self
                    .read_after_lookup(tier, admission_rejected, bytes, read)
                    .await?;
                // A pinned origin read checks its own version. Otherwise a probe after the
                // read must match the version the blocks are keyed by.
                if pinned.is_none()
                    && !self
                        .confirm_version(obj_key, namespace, length, version)
                        .await?
                {
                    if guessed {
                        return Ok(None);
                    }
                    exn::bail!(IoError::cas_conflict("Object changed during cache fill"));
                }
                crate::object_store::validate_range_batch(&holes, &data)?;
                Ok::<_, exn::Exn<IoError>>(Some(data))
            };
            let data = match fill.await {
                Ok(Some(data)) => data,
                Ok(None) => {
                    // The object changed since it was last observed. Readers waiting on these
                    // blocks read the origin directly, as this one does; the confirming probe
                    // recorded the current version for the next read.
                    for (leader, _) in missing {
                        leader.finish(Err(IoError::new(
                            ErrorCode::Cancelled,
                            "Object changed since its cached version was observed",
                        )));
                    }
                    self.bypasses.fetch_add(1, Ordering::Relaxed);
                    return read_origin(opts).await;
                }
                Err(error) => {
                    self.invalidate_version(obj_key);
                    for (leader, _) in missing {
                        leader.finish(Err((*error).clone()));
                    }
                    if error.code == ErrorCode::Transport {
                        self.bypasses.fetch_add(1, Ordering::Relaxed);
                        return read_origin(opts).await;
                    }
                    return Err(error);
                }
            };
            let fills = missing.into_iter().map(|(leader, _)| leader).zip(data);
            if matches!(refill, RefillMode::Bypass) {
                self.bypasses.fetch_add(1, Ordering::Relaxed);
                for ((leader, bytes), hole) in fills.zip(&holes) {
                    leader.finish_at((hole.start % size) as usize, Ok(bytes));
                }
            } else if hint == CacheHint::ScanColumn {
                self.publish_scan(fills, refill).await;
            } else {
                let bytes = holes.iter().map(|range| range.len as u64).sum();
                let _disk = tier
                    .device
                    .get()
                    .expect("open cache device")
                    .acquire_async(bytes)
                    .await?;
                for (leader, bytes) in fills {
                    if let Err(err) = cache.put(&leader.key, &bytes) {
                        self.record_cache_error("put", &err);
                    }
                    leader.finish(Ok(bytes));
                }
            }
        } else if guessed {
            // Every block this read leads was cached under the observed version. Blocks under
            // a version always hold its bytes, so one probe proves they are still current.
            match self
                .confirm_version(obj_key, namespace, length, version)
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    self.bypasses.fetch_add(1, Ordering::Relaxed);
                    return read_origin(opts).await;
                }
                Err(error) if error.code == ErrorCode::Transport => {
                    self.bypasses.fetch_add(1, Ordering::Relaxed);
                    return read_origin(opts).await;
                }
                Err(error) => return Err(error),
            }
        }
        let mut data = BTreeMap::new();
        for (index, (flight, span)) in waiting {
            flight.ready.wait().await;
            match flight.result.get().expect("finished flight").clone() {
                Ok((offset, bytes)) => {
                    // A concurrent leader may have requested a different span.
                    // Never return partial data or mix it with another version.
                    let start = u64::from(index) * size + offset as u64;
                    if start > span.start || start + (bytes.len() as u64) < span.end {
                        self.bypasses.fetch_add(1, Ordering::Relaxed);
                        // This fallback can issue multiple GETs even for an unpinned
                        // caller. Bind the entire batch to the observed version.
                        let snapshot = ObjectReadMetadata {
                            length,
                            version: Some(version),
                        };
                        return read_at(opts, Some(snapshot)).await;
                    }
                    data.insert(index, (offset, bytes));
                }
                Err(error) if error.code == ErrorCode::Transport => {
                    self.bypasses.fetch_add(1, Ordering::Relaxed);
                    return read_origin(opts).await;
                }
                Err(error)
                    if error.code == ErrorCode::Cancelled
                        && crate::object_store::io_deadline().remaining_ms() != Some(0) =>
                {
                    return read_origin(opts).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
        let mut outputs = Vec::with_capacity(ranges.len());
        for r in ranges {
            let mut pos = r.start;
            let end = r.end().unwrap();
            let mut buffer = Vec::new();
            while pos < end {
                let (base, block) = &data[&((pos / size) as u32)];
                let offset = (pos % size) as usize - *base;
                let n = block.len().saturating_sub(offset).min((end - pos) as usize);
                if n == 0 {
                    exn::bail!(IoError::data_corruption(
                        "Cache block does not cover the requested range"
                    ));
                }
                if n == r.len {
                    outputs.push(block.slice(offset..offset + n));
                    break;
                }
                if buffer.is_empty() {
                    buffer.reserve(r.len)
                }
                buffer.extend_from_slice(&block[offset..offset + n]);
                pos += n as u64;
            }
            if r.len == 0 || !buffer.is_empty() {
                outputs.push(Bytes::from(buffer))
            }
        }
        Ok(outputs)
    }
}
impl ObjectStore for CachingObjectStore {
    fn schedules_reads(&self) -> bool {
        true
    }

    fn supports_local_replay(&self) -> bool {
        self.inner.supports_local_replay()
    }

    fn authorize_read(&self, key: &str) -> exn::Result<(), IoError> {
        self.inner.authorize_read(key)
    }

    fn authorize_read_async<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<(), IoError>> {
        self.inner.authorize_read_async(key)
    }

    fn authorized_cache_namespace(&self, key: &str) -> exn::Result<Option<String>, IoError> {
        self.inner.authorized_cache_namespace(key)
    }

    fn authorized_cache_namespace_async<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<String>, IoError>> {
        self.inner.authorized_cache_namespace_async(key)
    }

    fn version_lease_ttl(&self, key: &str) -> Option<Duration> {
        let path = key
            .split(['?', '#'])
            .next()
            .unwrap_or(key)
            .trim_end_matches('/');
        if crate::goose_db::is_goose_location(path) {
            return None;
        }
        self.inner.version_lease_ttl(key)
    }

    fn version<'a>(
        &'a self,
        k: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async move {
            let namespace = self.inner.authorized_cache_namespace_async(k).await?;
            self.version_after_authorization(k, namespace.as_deref(), true)
                .await
                .map(|(metadata, _)| {
                    metadata.and_then(|meta| meta.version.map(|version| (meta.length, version)))
                })
        })
    }

    fn try_read_suffix<'a>(
        &'a self,
        key: &'a str,
        max_bytes: usize,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, Bytes)>, IoError>> {
        Box::pin(async move {
            Ok(self
                .try_read_suffix_with_metadata(key, max_bytes)
                .await?
                .map(|(meta, bytes)| (meta.length, bytes)))
        })
    }

    fn try_read_suffix_with_metadata<'a>(
        &'a self,
        key: &'a str,
        max_bytes: usize,
    ) -> BoxFuture<'a, exn::Result<Option<(ObjectReadMetadata, Bytes)>, IoError>> {
        Box::pin(crate::object_store::before_deadline(
            crate::object_store::io_deadline(),
            self.read_suffix(key, max_bytes),
        ))
    }

    fn file_len<'a>(&'a self, k: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move { self.file_metadata(k).await.map(|metadata| metadata.length) })
    }

    fn file_metadata<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<ObjectReadMetadata, IoError>> {
        Box::pin(async move {
            let namespace = self.inner.authorized_cache_namespace_async(key).await?;
            let origin = async { self.inner.file_metadata(key).await.map(Some) };
            let (metadata, _) = self
                .metadata_after_authorization(key, namespace.as_deref(), true, origin)
                .await?;
            Ok(metadata.expect("file metadata always has a length"))
        })
    }

    fn get_range<'a>(
        &'a self,
        k: &'a str,
        s: u64,
        n: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        self.get_with_hint(k, s, n, CacheHint::ScanColumn)
    }
    fn get_with_hint<'a>(
        &'a self,
        k: &'a str,
        s: u64,
        n: usize,
        h: CacheHint,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            self.read(k, &[ByteRange::new(s, n)], Default::default(), h, None)
                .await?
                .into_iter()
                .next()
                .ok_or_else(|| exn::Exn::new(IoError::transport("Object store returned no range")))
        })
    }
    fn get_prefetch_ranges<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        planned_bytes: u64,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        if !self.allow_scan_fill {
            return self.get_ranges_coalesced(key, ranges, opts);
        }
        if planned_bytes <= self.scan.config.storage().capacity_bytes()
            && !self.inner.supports_local_replay()
        {
            return Box::pin(crate::object_store::before_deadline(
                crate::object_store::io_deadline(),
                self.read_cached(
                    key,
                    ranges,
                    opts,
                    CacheHint::ScanColumn,
                    None,
                    RefillMode::WorkingSet,
                ),
            ));
        }
        if planned_bytes <= self.scan.config.storage().capacity_bytes() || ranges.is_empty() {
            return self.get_ranges_coalesced(key, ranges, opts);
        }
        if !self.inner.supports_local_replay() {
            return Box::pin(crate::object_store::before_deadline(
                crate::object_store::io_deadline(),
                self.read_cached(
                    key,
                    ranges,
                    opts,
                    CacheHint::ScanColumn,
                    None,
                    RefillMode::Bypass,
                ),
            ));
        }
        // A local bulk scan larger than the data tier cycles it on every pass.
        // Use the OS page cache and keep the same authorized, version-pinned reads.
        Box::pin(async move {
            let expected = self.file_metadata(key).await?;
            self.bypasses.fetch_add(1, Ordering::Relaxed);
            let requested = ranges
                .iter()
                .fold(0u64, |n, r| n.saturating_add(r.len as u64));
            self.read_origin(
                requested,
                self.inner.get_ranges_pinned_with_hint(
                    key,
                    ranges,
                    opts,
                    CacheHint::ScanColumn,
                    expected,
                ),
            )
            .await
        })
    }

    fn get_ranges_coalesced<'a>(
        &'a self,
        k: &'a str,
        r: &'a [ByteRange],
        opts: CoalesceOptions,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        self.get_ranges_coalesced_with_hint(k, r, opts, CacheHint::ScanColumn)
    }
    fn get_ranges_coalesced_with_hint<'a>(
        &'a self,
        k: &'a str,
        r: &'a [ByteRange],
        opts: CoalesceOptions,
        hint: CacheHint,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        Box::pin(self.read(k, r, opts, hint, None))
    }

    fn get_ranges_pinned_with_hint<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        hint: CacheHint,
        expected: ObjectReadMetadata,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        Box::pin(self.read(key, ranges, opts, hint, Some(expected)))
    }
    fn metrics(&self) -> Option<&ObjectStoreMetrics> {
        self.inner.metrics()
    }
    fn cache_namespace(&self, key: &str) -> Option<String> {
        self.inner.cache_namespace(key)
    }
    fn cache_stats(&self) -> Option<CacheStats> {
        self.stats()
    }
}
pub fn worker_cache_scope(id: &str) -> String {
    let digest = blake3::hash(id.as_bytes()).to_hex();
    format!("workers/{}", &digest[..32])
}
pub fn process_stats() -> Option<CacheStats> {
    let cache = process_cache()?;
    ObjectStoreMetrics::snapshot_for(cache.as_ref()).1
}
pub fn process_cache() -> Option<Arc<CachingObjectStore>> {
    let cache = crate::IoGlobalContext::current()
        .object_cache
        .read()
        .clone()?;
    Some(if REPLAY_SOURCE.try_with(|_| ()).is_ok() {
        cache.view(cache.inner.clone(), false)
    } else {
        cache
    })
}
pub(crate) fn invalidate_process_cache_version(key: &str) {
    if let Some(cache) = process_cache() {
        cache.invalidate_version(key);
    }
}

pub(crate) fn invalidate_process_cache_version_prefix(key: &str) {
    if let Some(cache) = process_cache() {
        cache.invalidate_version_prefix(key);
    }
}

/// Wraps `inner` with the process-wide `cache2` [`CachingObjectStore`] when installed,
/// sharing its L1/L2 tiers across local and remote storage backends.
pub fn wrap_with_process_cache(inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    match process_cache() {
        Some(cache) => cache.with_inner(inner),
        None => inner,
    }
}
pub fn install_process_cache(cache: Arc<CachingObjectStore>) -> exn::Result<(), IoError> {
    let context = crate::IoGlobalContext::current();
    let mut slot = context.object_cache.write();
    if slot.is_some() {
        return Err(exn::Exn::new(IoError::transport(
            "Process cache already open",
        )));
    }
    context.parquet_snapshots.invalidate(None);
    *slot = Some(cache);
    Ok(())
}
pub async fn close_process_cache() -> exn::Result<(), IoError> {
    let cache = crate::IoGlobalContext::current()
        .object_cache
        .write()
        .take();
    if let Some(c) = cache {
        c.close_warm().await?
    }
    Ok(())
}
pub fn hot_reader(path: &Path) -> exn::Result<Box<dyn Read>, IoError> {
    let Some(cache) = process_cache() else {
        return crate::local_io::AdmittedFile::open(path)
            .map(|f| Box::new(f) as Box<dyn Read>)
            .map_err(|e| exn::Exn::new(crate::local_access_error(path, e)));
    };
    let store: Arc<dyn ObjectStore> = cache;
    hot_reader_from_store(&store, &path.to_string_lossy())
}
/// Opens a streaming reader backed by `store` using [`CacheHint::HotMetadata`].
pub fn hot_reader_from_store(
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> exn::Result<Box<dyn Read>, IoError> {
    let length = crate::object_store::admitted_file_len(store, key)?;
    Ok(Box::new(MetadataReader {
        store: Arc::clone(store),
        key: key.to_owned(),
        block: 128 << 10,
        length,
        pos: 0,
        bytes: Bytes::new(),
    }))
}
/// Reads an entire metadata object via `store` with [`CacheHint::HotMetadata`].
pub fn hot_bytes_from_store(
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> exn::Result<Bytes, IoError> {
    let store = Arc::clone(store);
    let key = key.to_owned();
    let deadline = crate::object_store::io_deadline();
    crate::run_io(crate::object_store::before_deadline(deadline, async move {
        let io = crate::IoGlobalContext::current();
        let mut lease = io.admit_read(store.as_ref(), 0).await?;
        let data = crate::io_scheduler::scope_read(
            lease.as_mut(),
            &io.weighted_io,
            store.read_all_with_hint(&key, CacheHint::HotMetadata),
        )
        .await?;
        if let Some(lease) = &mut lease {
            lease.transferred(data.len() as u64);
        }
        Ok(data)
    }))
}
struct MetadataReader {
    store: Arc<dyn ObjectStore>,
    key: String,
    block: usize,
    length: u64,
    pos: u64,
    bytes: Bytes,
}
impl Read for MetadataReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.pos == self.length || out.is_empty() {
            return Ok(0);
        }
        if self.bytes.is_empty() {
            let n = (self.length - self.pos).min(self.block as u64) as usize;
            let store = Arc::clone(&self.store);
            let key = self.key.clone();
            let pos = self.pos;
            let deadline = crate::object_store::io_deadline();
            self.bytes =
                crate::run_io(crate::object_store::before_deadline(deadline, async move {
                    let io = crate::IoGlobalContext::current();
                    io.read(
                        store.as_ref(),
                        n as u64,
                        store.get_with_hint(&key, pos, n, CacheHint::HotMetadata),
                    )
                    .await
                }))
                .map_err(|error| std::io::Error::other((*error).clone()))?;
        }
        let n = out.len().min(self.bytes.len());
        out[..n].copy_from_slice(&self.bytes.split_to(n));
        self.pos += n as u64;
        Ok(n)
    }
}

#[cfg(test)]
mod tests;
