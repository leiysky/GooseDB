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

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use asyncband::semaphore::OwnedSemaphorePermit;
use asyncband::semaphore::Semaphore;
use parking_lot::Condvar;
use parking_lot::Mutex;
use tokio::task::AbortHandle;
use tokio::task::JoinHandle;

use crate::error::IoError;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::object_store::ObjectStore;
use crate::object_store::spawn_io;
use crate::object_store::validate_range_batch;
use crate::pread::ColumnChunkSlice;
use crate::table_source::AdaptiveFilterFeedback;

const MAX_SEMAPHORE_PERMITS: usize = 1_048_576;

/// Default maximum in-flight / buffered prefetched bytes per scan (`256 MiB`).
pub const DEFAULT_MAX_PREFETCH_BYTES: usize = 256 * 1024 * 1024;

/// Default shared process-wide async I/O concurrency cap across all concurrent scans.
pub const DEFAULT_GLOBAL_IO_CONCURRENCY: usize =
    goose_vector::io_scheduler::HostIoScheduler::DEFAULT_CAPACITY;

/// Process-wide shared async I/O concurrency semaphore preventing concurrent scans from
/// multiplying in-flight object-store requests unboundedly.
pub fn global_io_semaphore() -> Arc<Semaphore> {
    crate::IoGlobalContext::current().io_semaphore.clone()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectStoreScanMode {
    /// Baseline: each worker synchronously fetches one column chunk at a time via `get_range`.
    NaiveSerial,
    /// Cloud-native engine: decoupled async lookahead prefetcher + range coalescing + multi-stream
    /// striping.
    AsyncPrefetchCoalesced,
}

#[derive(Debug, Clone)]
pub struct ObjectStoreScanOptions {
    /// Maximum number of concurrent row-group prefetch tasks dispatched for this scan
    /// (also bounded by [`global_io_semaphore`]).
    pub io_concurrency: usize,
    /// Bounded lookahead window (maximum prefetched / in-flight row-group slots ahead of compute).
    pub prefetch_morsels: usize,
    /// Hard byte budget on prefetched / in-flight row-group buffers per scan so wide row groups
    /// cannot pin unbounded RAM.
    pub max_prefetch_bytes: usize,
    /// Range coalescing & multi-stream striping options.
    pub coalesce: CoalesceOptions,
    /// Execution mode (`NaiveSerial` vs `AsyncPrefetchCoalesced`).
    pub mode: ObjectStoreScanMode,
}

impl Default for ObjectStoreScanOptions {
    fn default() -> Self {
        Self {
            io_concurrency: DEFAULT_GLOBAL_IO_CONCURRENCY,
            prefetch_morsels: 128,
            max_prefetch_bytes: goose_vector::ContainerMemory::current()
                .map_or(DEFAULT_MAX_PREFETCH_BYTES, |budget| {
                    DEFAULT_MAX_PREFETCH_BYTES.min((budget.limit() / 16).max(1))
                }),
            coalesce: CoalesceOptions::default(),
            mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
        }
    }
}

/// Prefetch plan for one unique `(file, row_group)` unit shared by 1 or more sub-RG morsels.
///
/// Planning estimates selectivity from static statistics. Columns it withholds are kept in
/// `deferred_cols` and `dict_first_cols` and join the coalesced request once the scan's
/// observed filter feedback shows that they will be read anyway.
#[derive(Debug, Clone, Default)]
pub struct RgPrefetchPlan {
    pub file_key: String,
    pub file_len: u64,
    /// Deduplicated `(col_idx, byte_start, byte_len)` column chunks to prefetch in one coalesced
    /// batch.
    pub cols: Vec<(usize, u64, usize)>,
    /// Number of `ParquetMorsel`s referencing this RG slot.
    pub morsel_count: usize,
    /// Filter and payload chunks withheld because static estimates expect no surviving row.
    /// They are fetched once observed pass rates predict at least one surviving row.
    pub deferred_cols: Vec<(usize, u64, usize)>,
    /// Filter chunks whose dictionary is probed with a separate read. Each is fetched once
    /// `filter_feedback` reports that its dictionary probes stopped rejecting morsels.
    pub dict_first_cols: Vec<(usize, u64, usize)>,
    /// `(col_idx, static_selectivity)` of each filter stage in the row group.
    pub stage_static_sels: Vec<(usize, f64)>,
    pub rg_rows: usize,
    /// Scan feedback that decides whether withheld chunks are fetched.
    pub filter_feedback: Option<Arc<AdaptiveFilterFeedback>>,
}

impl RgPrefetchPlan {
    pub(crate) fn from_column_indices(
        file_key: String,
        file_len: u64,
        rg_meta: &parquet::file::metadata::RowGroupMetaData,
        col_indices: impl IntoIterator<Item = usize>,
        morsel_count: usize,
    ) -> exn::Result<Self, IoError> {
        Ok(Self {
            file_key,
            file_len,
            cols: Self::column_ranges(rg_meta, col_indices)?,
            morsel_count,
            ..Self::default()
        })
    }

    pub(crate) fn column_ranges(
        rg_meta: &parquet::file::metadata::RowGroupMetaData,
        col_indices: impl IntoIterator<Item = usize>,
    ) -> exn::Result<Vec<(usize, u64, usize)>, IoError> {
        col_indices
            .into_iter()
            .map(|ci| {
                let (start, len) = rg_meta.column(ci).byte_range();
                let len = usize::try_from(len).map_err(|_| {
                    IoError::data_corruption("Parquet column chunk exceeds addressable size")
                })?;
                Ok((ci, start, len))
            })
            .collect()
    }

    fn may_fetch(&self) -> bool {
        !(self.cols.is_empty() && self.deferred_cols.is_empty() && self.dict_first_cols.is_empty())
    }

    fn full_bytes(&self) -> usize {
        let mut seen = Vec::with_capacity(
            self.cols.len() + self.deferred_cols.len() + self.dict_first_cols.len(),
        );
        let mut sum = 0usize;
        for &(col, _, len) in self
            .cols
            .iter()
            .chain(&self.deferred_cols)
            .chain(&self.dict_first_cols)
        {
            if !seen.contains(&col) {
                seen.push(col);
                sum = sum.saturating_add(len);
            }
        }
        sum
    }

    /// Column chunks to fetch when the slot starts, given the feedback observed so far.
    fn resolve_columns(&self) -> Vec<(usize, u64, usize)> {
        let mut cols = self.cols.clone();
        let Some(fb) = self.filter_feedback.as_deref() else {
            return cols;
        };
        let mut include = |chunk: &(usize, u64, usize)| {
            if !cols.iter().any(|&(col, ..)| col == chunk.0) {
                cols.push(*chunk);
            }
        };
        self.dict_first_cols
            .iter()
            .filter(|&&(col, ..)| fb.should_skip_dict_first(col))
            .for_each(&mut include);
        if !self.deferred_cols.is_empty() {
            let mut observed = false;
            let sel = self
                .stage_static_sels
                .iter()
                .map(|&(col, est)| {
                    let rate = fb.observed_pass_rate(col);
                    observed |= rate.is_some();
                    rate.unwrap_or(est)
                })
                .product::<f64>();
            let sel = if sel.is_nan() {
                0.0
            } else {
                sel.clamp(0.0, 1.0)
            };
            if observed && sel * self.rg_rows as f64 >= 1.0 {
                self.deferred_cols.iter().for_each(&mut include);
            }
        }
        cols
    }
}

fn total_bytes(cols: &[(usize, u64, usize)]) -> usize {
    cols.iter()
        .fold(0usize, |acc, &(_, _, len)| acc.saturating_add(len))
}

type Chunks = HashMap<usize, ColumnChunkSlice>;

struct PrefetchResidentGuard {
    budget: goose_vector::ScanByteBudget,
    bytes: u64,
}

impl PrefetchResidentGuard {
    fn new(budget: goose_vector::ScanByteBudget, bytes: u64) -> Self {
        budget.add_prefetch_bytes(bytes);
        Self { budget, bytes }
    }
}

impl Drop for PrefetchResidentGuard {
    fn drop(&mut self) {
        self.budget.sub_prefetch_bytes(self.bytes);
    }
}

struct PrefetchedBytes {
    data: bytes::Bytes,
    _charge: Option<Arc<crate::memory::IoMemoryCharge>>,
    _resident: Option<Arc<PrefetchResidentGuard>>,
}

impl AsRef<[u8]> for PrefetchedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

struct SlotPermits {
    _window: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

enum SlotState {
    Pending,
    InFlight {
        abort: AbortHandle,
    },
    Complete {
        result: Result<Arc<Chunks>, IoError>,
        _permits: Option<SlotPermits>,
    },
    Released,
}

struct RgSlot {
    state: Mutex<SlotState>,
    cvar: Condvar,
    remaining_morsels: AtomicUsize,
}

impl RgSlot {
    fn new(morsel_count: usize) -> Self {
        Self {
            state: Mutex::new(SlotState::Pending),
            cvar: Condvar::new(),
            remaining_morsels: AtomicUsize::new(morsel_count),
        }
    }

    fn retire(&self) {
        let previous = {
            let mut guard = self.state.lock();
            let previous = std::mem::replace(&mut *guard, SlotState::Released);
            self.cvar.notify_all();
            previous
        };
        if let SlotState::InFlight { abort, .. } = &previous {
            abort.abort();
        }
        drop(previous);
    }
}

struct MorselPrefetchHubInner {
    scan_budget: goose_vector::ScanByteBudget,
    tenant: goose_ir::TenantTag,
    memory: Option<goose_vector::ContainerMemory>,
    io: Arc<crate::IoGlobalContext>,
    deadline: goose_vector::QueryDeadline,
    store: Arc<dyn ObjectStore>,
    opts: ObjectStoreScanOptions,
    plans: Vec<RgPrefetchPlan>,
    planned_bytes: AtomicU64,
    full_planned_bytes: AtomicU64,
    slots: Vec<RgSlot>,
    cancelled: AtomicBool,
    speculative_stopped: AtomicBool,
    window_sem: Arc<Semaphore>,
    byte_sem: Arc<Semaphore>,
    byte_unit: usize,
    byte_cap: usize,
    io_sem: Arc<Semaphore>,
    global_io_sem: Arc<Semaphore>,
    next_speculative_slot: Mutex<usize>,
    wake_signal: Arc<crate::io_channel::AsyncIoSignal>,
    driver_handle: OnceLock<JoinHandle<()>>,
}

struct FetchGuard {
    inner: Arc<MorselPrefetchHubInner>,
    slot: usize,
    permits: Option<SlotPermits>,
    finished: bool,
}

impl Drop for FetchGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.inner.finish_slot(
                self.slot,
                Err(exn::Exn::new(IoError::data_corruption(
                    "Parquet prefetch cancelled or panicked",
                ))),
                None,
            );
        }
    }
}

impl MorselPrefetchHubInner {
    fn byte_permits_for(&self, cols: &[(usize, u64, usize)]) -> usize {
        total_bytes(cols)
            .div_ceil(self.byte_unit)
            .clamp(1, self.byte_cap)
    }

    fn is_armed(&self) -> bool {
        self.driver_handle.get().is_some()
    }

    fn pump_ready_window(self: &Arc<Self>) {
        let Some(mut next_guard) = self.next_speculative_slot.try_lock() else {
            return;
        };
        while *next_guard < self.slots.len() {
            if self.cancelled.load(Ordering::Acquire)
                || self.speculative_stopped.load(Ordering::Acquire)
            {
                break;
            }
            let slot_id = *next_guard;
            let slot = &self.slots[slot_id];
            if slot.remaining_morsels.load(Ordering::Acquire) == 0 {
                *next_guard += 1;
                continue;
            }
            let Some(window) = Arc::clone(&self.window_sem).try_acquire_owned(1) else {
                break;
            };
            let cols = self.plans[slot_id].resolve_columns();
            let byte_permits = self.byte_permits_for(&cols);
            let Some(bytes) = Arc::clone(&self.byte_sem).try_acquire_owned(byte_permits) else {
                drop(window);
                break;
            };
            let mut state = slot.state.lock();
            self.start_slot(
                slot_id,
                &mut state,
                Some(SlotPermits {
                    _window: window,
                    _bytes: bytes,
                }),
                cols,
            );
            *next_guard += 1;
        }
    }

    fn stop_speculative(&self) {
        if !self.speculative_stopped.swap(true, Ordering::AcqRel)
            && let Some(h) = self.driver_handle.get()
        {
            h.abort();
        }
    }

    /// Starts fetching `cols`, the slot's columns resolved before its byte permits were
    /// sized, so the permits and the memory charge cover the same bytes.
    fn start_slot(
        self: &Arc<Self>,
        slot_id: usize,
        state: &mut SlotState,
        permits: Option<SlotPermits>,
        cols: Vec<(usize, u64, usize)>,
    ) {
        if !matches!(state, SlotState::Pending)
            || self.cancelled.load(Ordering::Acquire)
            || (permits.is_some() && self.speculative_stopped.load(Ordering::Acquire))
        {
            return;
        }
        if cols.len() > self.plans[slot_id].cols.len() {
            let full = self.full_planned_bytes.load(Ordering::Acquire);
            if full > 0 {
                self.planned_bytes.fetch_max(full, Ordering::AcqRel);
            }
        }

        let mut charge = None;
        if let Some(budget) = &self.memory {
            let mut memory = crate::memory::IoMemoryCharge::new(Some(budget.clone()));
            if let Err(error) = memory.grow_to(total_bytes(&cols), "Parquet column prefetch") {
                // Skip speculative work under pressure. Demand can retry once earlier
                // slots retire and only then report a genuine reservation failure.
                if permits.is_none() {
                    *state = SlotState::Complete {
                        result: Err((*error).clone()),
                        _permits: None,
                    };
                    self.slots[slot_id].cvar.notify_all();
                    self.wake_signal.notify();
                }
                return;
            }
            charge = Some(Arc::new(memory));
        }
        // Construct before spawning so cancellation before the first poll is also covered.
        // Hold window and byte permits inside the task guard so an aborted slot only
        // returns its lookahead permits once its in-flight task actually unwinds.
        let safety = FetchGuard {
            inner: Arc::clone(self),
            slot: slot_id,
            permits,
            finished: false,
        };
        let _tenant = self.tenant.enter();
        let task = spawn_io(async move {
            let mut safety = safety;
            let result = crate::object_store::query_read(
                &safety.inner.scan_budget,
                safety.inner.deadline,
                safety.inner.fetch(slot_id, &cols, charge),
            )
            .await;
            let permits = safety.permits.take();
            safety.inner.finish_slot(slot_id, result, permits);
            safety.finished = true;
        });
        *state = SlotState::InFlight {
            abort: task.abort_handle(),
        };
    }

    fn finish_slot(
        &self,
        slot_id: usize,
        result: exn::Result<Chunks, IoError>,
        permits: Option<SlotPermits>,
    ) {
        let slot = &self.slots[slot_id];
        let notified = {
            let mut state = slot.state.lock();
            if matches!(*state, SlotState::InFlight { .. }) {
                *state = SlotState::Complete {
                    result: result.map(Arc::new).map_err(|e| (*e).clone()),
                    _permits: permits,
                };
                slot.cvar.notify_all();
                true
            } else {
                false
            }
        };
        if notified {
            self.wake_signal.notify();
        }
    }

    async fn scheduled_read<T>(
        &self,
        bytes: u64,
        read: impl Future<Output = exn::Result<T, IoError>>,
    ) -> exn::Result<T, IoError> {
        // An explicitly supplied scan-group limit supplements the host limit.
        let _group = if Arc::ptr_eq(&self.global_io_sem, &self.io.io_semaphore) {
            None
        } else {
            Some(self.global_io_sem.acquire(1).await)
        };
        self.tenant
            .clone()
            .scope(self.io.read(self.store.as_ref(), bytes, read))
            .await
    }

    async fn fetch(
        &self,
        slot_id: usize,
        cols: &[(usize, u64, usize)],
        charge: Option<Arc<crate::memory::IoMemoryCharge>>,
    ) -> exn::Result<Chunks, IoError> {
        let plan = &self.plans[slot_id];
        if cols.is_empty() {
            return Ok(HashMap::new());
        }
        // Demand reads use the same per-scan & global I/O caps without waiting for the lookahead
        // window.
        let _scan_permit = self.io_sem.acquire(1).await;
        let ranges: Vec<_> = cols
            .iter()
            .map(|&(_, start, len)| ByteRange::new(start, len))
            .collect();
        if ranges
            .iter()
            .any(|range| range.end().is_none_or(|end| end > plan.file_len))
        {
            return Err(exn::Exn::new(IoError::transport(
                "Prefetch column chunk exceeds the object size",
            )));
        }
        let buffers = self
            .scheduled_read(
                total_bytes(cols) as u64,
                self.store.get_prefetch_ranges(
                    &plan.file_key,
                    &ranges,
                    self.opts.coalesce,
                    self.planned_bytes.load(Ordering::Acquire),
                ),
            )
            .await?;
        validate_range_batch(&ranges, &buffers)?;
        let resident_bytes: u64 = buffers.iter().map(|b| b.len() as u64).sum();
        let resident = (resident_bytes != 0 && self.scan_budget.is_tracked()).then(|| {
            Arc::new(PrefetchResidentGuard::new(
                self.scan_budget.clone(),
                resident_bytes,
            ))
        });
        Ok(cols
            .iter()
            .zip(buffers)
            .map(|(&(col, start, _), bytes)| {
                let bytes = if charge.is_some() || resident.is_some() {
                    bytes::Bytes::from_owner(PrefetchedBytes {
                        data: bytes,
                        _charge: charge.clone(),
                        _resident: resident.clone(),
                    })
                } else {
                    bytes
                };
                (
                    col,
                    ColumnChunkSlice::from_bytes(bytes, start, plan.file_len),
                )
            })
            .collect())
    }

    fn get_slot_blocking(
        self: &Arc<Self>,
        slot_id: usize,
    ) -> exn::Result<Option<Arc<Chunks>>, IoError> {
        let slot = self
            .slots
            .get(slot_id)
            .ok_or_else(|| IoError::transport(format!("Unknown prefetch slot {slot_id}")))?;
        let mut state = slot.state.lock();
        loop {
            match &*state {
                SlotState::Complete { result, .. } => {
                    return result.clone().map(Some).map_err(exn::Exn::new);
                }
                SlotState::Released => return Ok(None),
                SlotState::Pending => {
                    let cols = self.plans[slot_id].resolve_columns();
                    self.start_slot(slot_id, &mut state, None, cols);
                    if matches!(*state, SlotState::Pending) {
                        return Ok(None);
                    }
                }
                SlotState::InFlight { .. } => match self.deadline.remaining_ms() {
                    Some(0) => exn::bail!(IoError::new(
                        goose_ir::ErrorCode::Cancelled,
                        "Prefetch deadline expired"
                    )),
                    Some(ms) => {
                        slot.cvar
                            .wait_for(&mut state, std::time::Duration::from_millis(ms));
                    }
                    None => slot.cvar.wait(&mut state),
                },
            }
        }
    }

    fn release_slot(&self, slot_id: usize) {
        let Some(slot) = self.slots.get(slot_id) else {
            return;
        };
        let mut remaining = slot.remaining_morsels.load(Ordering::Acquire);
        while remaining != 0 {
            match slot.remaining_morsels.compare_exchange_weak(
                remaining,
                remaining - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(1) => {
                    slot.retire();
                    return;
                }
                Ok(_) => return,
                Err(actual) => remaining = actual,
            }
        }
    }
}

/// Decoupled async lookahead prefetcher hub for a single Parquet scan.
/// Dropping the last `Arc<MorselPrefetchHub>` immediately cancels the background tokio
/// driver and aborts all in-flight prefetch futures (e.g. on `LIMIT` early termination).
pub struct MorselPrefetchHub {
    inner: Arc<MorselPrefetchHubInner>,
}

impl fmt::Debug for MorselPrefetchHub {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MorselPrefetchHub")
            .field("num_slots", &self.inner.slots.len())
            .field("io_concurrency", &self.inner.opts.io_concurrency)
            .field("prefetch_morsels", &self.inner.opts.prefetch_morsels)
            .field("max_prefetch_bytes", &self.inner.opts.max_prefetch_bytes)
            .finish()
    }
}

impl MorselPrefetchHub {
    pub fn start(
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
        plans: Vec<RgPrefetchPlan>,
    ) -> Arc<Self> {
        let hub = Self::new_deferred(store, opts, plans);
        hub.arm();
        hub
    }

    pub(crate) fn new_deferred(
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
        plans: Vec<RgPrefetchPlan>,
    ) -> Arc<Self> {
        Self::with_global_io_sem(store, opts, plans, global_io_semaphore())
    }

    fn with_global_io_sem(
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
        plans: Vec<RgPrefetchPlan>,
        global_io_sem: Arc<Semaphore>,
    ) -> Arc<Self> {
        let slots: Vec<RgSlot> = plans.iter().map(|p| RgSlot::new(p.morsel_count)).collect();
        let window_cap = opts.prefetch_morsels.clamp(1, MAX_SEMAPHORE_PERMITS);
        let io_cap = opts.io_concurrency.clamp(1, MAX_SEMAPHORE_PERMITS);
        let max_bytes = opts.max_prefetch_bytes.max(1);
        let byte_unit = max_bytes.div_ceil(MAX_SEMAPHORE_PERMITS).max(1);
        let byte_cap = max_bytes
            .div_ceil(byte_unit)
            .clamp(1, MAX_SEMAPHORE_PERMITS);

        let inner = Arc::new(MorselPrefetchHubInner {
            scan_budget: goose_vector::ScanByteBudget::current(),
            tenant: goose_ir::TenantTag::current(),
            memory: goose_vector::ContainerMemory::current(),
            io: crate::IoGlobalContext::current(),
            deadline: crate::object_store::io_deadline(),
            store,
            opts,
            planned_bytes: AtomicU64::new(0),
            full_planned_bytes: AtomicU64::new(0),
            plans,
            slots,
            cancelled: AtomicBool::new(false),
            speculative_stopped: AtomicBool::new(false),
            window_sem: Arc::new(Semaphore::new(window_cap)),
            byte_sem: Arc::new(Semaphore::new(byte_cap)),
            byte_unit,
            byte_cap,
            io_sem: Arc::new(Semaphore::new(io_cap)),
            global_io_sem,
            next_speculative_slot: Mutex::new(0),
            wake_signal: Arc::new(crate::io_channel::AsyncIoSignal::default()),
            driver_handle: OnceLock::new(),
        });
        Arc::new(Self { inner })
    }

    fn arm(&self) {
        self.inner.driver_handle.get_or_init(|| {
            let inner = &self.inner;
            let (planned_bytes, full_planned_bytes) = inner
                .plans
                .iter()
                .zip(&inner.slots)
                .filter(|(_, slot)| slot.remaining_morsels.load(Ordering::Acquire) != 0)
                .fold((0u64, 0u64), |(base, full), (plan, _)| {
                    (
                        base.saturating_add(total_bytes(&plan.cols) as u64),
                        full.saturating_add(plan.full_bytes() as u64),
                    )
                });
            inner.planned_bytes.store(planned_bytes, Ordering::Release);
            inner
                .full_planned_bytes
                .store(full_planned_bytes, Ordering::Release);
            inner.pump_ready_window();
            let driver_inner = Arc::clone(inner);
            spawn_io(async move {
                loop {
                    driver_inner.pump_ready_window();
                    let slot_id = *driver_inner.next_speculative_slot.lock();
                    if slot_id >= driver_inner.slots.len()
                        || driver_inner.cancelled.load(Ordering::Acquire)
                        || driver_inner.speculative_stopped.load(Ordering::Acquire)
                    {
                        break;
                    }
                    let slot = &driver_inner.slots[slot_id];
                    if slot.remaining_morsels.load(Ordering::Acquire) == 0 {
                        let mut g = driver_inner.next_speculative_slot.lock();
                        if *g == slot_id {
                            *g += 1;
                        }
                        continue;
                    }
                    let window = Arc::clone(&driver_inner.window_sem).acquire_owned(1).await;
                    // Resolve once the slot enters the window so it uses the latest feedback.
                    let cols = driver_inner.plans[slot_id].resolve_columns();
                    let byte_permits = driver_inner.byte_permits_for(&cols);
                    let bytes = Arc::clone(&driver_inner.byte_sem)
                        .acquire_owned(byte_permits)
                        .await;
                    if driver_inner.cancelled.load(Ordering::Acquire)
                        || driver_inner.speculative_stopped.load(Ordering::Acquire)
                    {
                        break;
                    }
                    let mut g = driver_inner.next_speculative_slot.lock();
                    if *g != slot_id {
                        drop(g);
                        drop(bytes);
                        drop(window);
                        continue;
                    }
                    let mut state = slot.state.lock();
                    driver_inner.start_slot(
                        slot_id,
                        &mut state,
                        Some(SlotPermits {
                            _window: window,
                            _bytes: bytes,
                        }),
                        cols,
                    );
                    *g += 1;
                }
            })
        });
    }

    pub fn new_ticket(self: &Arc<Self>, slot_id: usize) -> Arc<PrefetchMorselTicket> {
        Arc::new(PrefetchMorselTicket {
            hub: Arc::clone(self),
            slot_id,
            touched: AtomicBool::new(false),
            released: AtomicBool::new(false),
        })
    }

    pub fn get_slot_chunks(
        &self,
        slot_id: usize,
    ) -> exn::Result<Arc<HashMap<usize, ColumnChunkSlice>>, IoError> {
        self.arm();
        self.inner.get_slot_blocking(slot_id)?.ok_or_else(|| {
            exn::Exn::new(IoError::transport(format!(
                "Prefetch slot {slot_id} was released"
            )))
        })
    }

    pub fn release_slot(&self, slot_id: usize) {
        self.inner.release_slot(slot_id);
    }
}

impl Drop for MorselPrefetchHub {
    fn drop(&mut self) {
        self.inner.cancelled.store(true, Ordering::Release);
        self.inner.stop_speculative();
        for slot in &self.inner.slots {
            slot.retire();
        }
        self.inner.wake_signal.notify();
    }
}

/// Per-morsel RAII ticket tying a `ParquetMorsel` to its `MorselPrefetchHub` RG slot.
/// Guarantees slot memory & backpressure permits are released whether the morsel is read
/// normally, fails partway, or is dropped unread (e.g. `LIMIT` early exit or shard filtering).
pub struct PrefetchMorselTicket {
    hub: Arc<MorselPrefetchHub>,
    slot_id: usize,
    touched: AtomicBool,
    released: AtomicBool,
}

impl fmt::Debug for PrefetchMorselTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrefetchMorselTicket")
            .field("slot_id", &self.slot_id)
            .field("released", &self.released.load(Ordering::Relaxed))
            .finish()
    }
}

impl PrefetchMorselTicket {
    /// Late column reads belong to the same scan as the prefetched predicate ranges.
    pub(crate) fn planned_bytes(&self) -> u64 {
        self.touched.store(true, Ordering::Release);
        self.arm();
        self.hub.inner.planned_bytes.load(Ordering::Acquire)
    }

    pub(crate) fn arm(&self) {
        self.touched.store(true, Ordering::Release);
        self.hub.arm();
    }

    pub(crate) fn pending_io_signal(&self) -> Option<(Arc<dyn goose_vector::IoWakeSignal>, u64)> {
        self.hub.arm();
        let inner = &self.hub.inner;
        if !inner.speculative_stopped.load(Ordering::Acquire) {
            inner.pump_ready_window();
        }
        let slot = inner.slots.get(self.slot_id)?;
        if !inner.plans[self.slot_id].may_fetch() {
            return None;
        }
        let observed = goose_vector::IoWakeSignal::generation(inner.wake_signal.as_ref());
        // Only park for admitted work. Demand outside the lookahead window stays
        // on the reading driver so parked drivers cannot accumulate uncharged permits.
        let state = slot.state.lock();
        matches!(*state, SlotState::InFlight { .. }).then(|| {
            (
                Arc::clone(&inner.wake_signal) as Arc<dyn goose_vector::IoWakeSignal>,
                observed,
            )
        })
    }

    pub(crate) fn waiting_for_io(&self) -> bool {
        self.pending_io_signal().is_some()
    }

    pub(crate) fn poll_chunks(
        &self,
    ) -> exn::Result<crate::io_channel::PollAsyncSlot<Option<Arc<Chunks>>>, IoError> {
        self.touched.store(true, Ordering::Release);
        self.arm();
        let inner = &self.hub.inner;
        let slot = inner
            .slots
            .get(self.slot_id)
            .ok_or_else(|| IoError::transport(format!("Unknown prefetch slot {}", self.slot_id)))?;
        let observed = goose_vector::IoWakeSignal::generation(inner.wake_signal.as_ref());
        let mut state = slot.state.lock();
        match &*state {
            SlotState::Complete { result, .. } => result
                .clone()
                .map(|chunks| crate::io_channel::PollAsyncSlot::Ready(Some(chunks)))
                .map_err(exn::Exn::new),
            SlotState::Released => Ok(crate::io_channel::PollAsyncSlot::Ready(None)),
            SlotState::Pending => {
                let cols = inner.plans[self.slot_id].resolve_columns();
                inner.start_slot(self.slot_id, &mut state, None, cols);
                match &*state {
                    SlotState::Pending | SlotState::Released => {
                        Ok(crate::io_channel::PollAsyncSlot::Ready(None))
                    }
                    SlotState::Complete { result, .. } => result
                        .clone()
                        .map(|chunks| crate::io_channel::PollAsyncSlot::Ready(Some(chunks)))
                        .map_err(exn::Exn::new),
                    SlotState::InFlight { .. } => Ok(crate::io_channel::PollAsyncSlot::Pending {
                        signal: Arc::clone(&inner.wake_signal)
                            as Arc<dyn goose_vector::IoWakeSignal>,
                        observed,
                    }),
                }
            }
            SlotState::InFlight { .. } => {
                if inner.deadline.remaining_ms() == Some(0) {
                    exn::bail!(IoError::new(
                        goose_ir::ErrorCode::Cancelled,
                        "Prefetch deadline expired"
                    ));
                }
                Ok(crate::io_channel::PollAsyncSlot::Pending {
                    signal: Arc::clone(&inner.wake_signal) as Arc<dyn goose_vector::IoWakeSignal>,
                    observed,
                })
            }
        }
    }

    pub fn get_chunks(&self) -> exn::Result<Arc<HashMap<usize, ColumnChunkSlice>>, IoError> {
        self.touched.store(true, Ordering::Release);
        self.hub.get_slot_chunks(self.slot_id)
    }

    pub(crate) fn try_get_chunks(&self) -> exn::Result<Option<Arc<Chunks>>, IoError> {
        self.touched.store(true, Ordering::Release);
        self.arm();
        self.hub.inner.get_slot_blocking(self.slot_id)
    }

    pub(crate) async fn with_io_permit<T>(
        &self,
        bytes: u64,
        read: impl Future<Output = exn::Result<T, IoError>>,
    ) -> exn::Result<T, IoError> {
        self.touched.store(true, Ordering::Release);
        let inner = &self.hub.inner;
        crate::object_store::before_deadline(inner.deadline, async {
            let _scan_permit = inner.io_sem.acquire(1).await;
            inner.scheduled_read(bytes, read).await
        })
        .await
    }

    pub fn release(&self) {
        self.touched.store(true, Ordering::Release);
        if !self.released.swap(true, Ordering::AcqRel) {
            self.hub.release_slot(self.slot_id);
        }
    }
}

impl Drop for PrefetchMorselTicket {
    fn drop(&mut self) {
        if !self.released.swap(true, Ordering::AcqRel) {
            // If an untouched ticket drops after the scan has already armed lookahead
            // (e.g. `Vec<IoMorsel>::drop` in forward order on `LIMIT` early exit),
            // stop speculative lookahead *before* retiring this slot's window permit
            // so the background driver cannot race to launch later row-group GETs.
            if !self.touched.load(Ordering::Acquire) && self.hub.inner.is_armed() {
                self.hub.inner.stop_speculative();
            }
            self.hub.release_slot(self.slot_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::Sender;
    use std::sync::mpsc::channel;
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
        let hub =
            MorselPrefetchHub::new_deferred(store, ObjectStoreScanOptions::default(), plans());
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
        let (result_tx, result) = channel();
        let demand = std::thread::spawn(move || {
            result_tx.send(last.get_chunks()).unwrap();
        });
        let deadline = fastant::Instant::now() + wait;
        while !matches!(*hub.inner.slots[2].state.lock(), SlotState::InFlight { .. }) {
            assert!(fastant::Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert_eq!(hub.inner.io_sem.available_permits(), 0);
        assert_eq!(hub.inner.window_sem.available_permits(), 0);
        assert!(started.recv_timeout(Duration::from_millis(20)).is_err());

        store.first_gate.release(1);
        // The first ticket still holds the only window slot. A demand for slot 2 can finish.
        assert_eq!(started.recv_timeout(wait).unwrap(), 2);
        assert!(result.recv_timeout(wait).unwrap().unwrap().contains_key(&0));
        assert_eq!(hub.inner.window_sem.available_permits(), 0);
        first.release();
        demand.join().unwrap();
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
        assert!(started.recv_timeout(Duration::from_millis(40)).is_err());

        // Releasing slot 0 frees its byte budget and immediately allows slot 1 to prefetch.
        assert_eq!(t0.get_chunks().unwrap()[&0].data().len(), 10_000);
        t0.release();
        assert_eq!(started.recv_timeout(wait).unwrap(), 10_000);
        assert!(started.recv_timeout(Duration::from_millis(40)).is_err());

        // Releasing slot 1 allows oversized slot 2 (20_000 > 12_000) to proceed without deadlock.
        assert_eq!(t1.get_chunks().unwrap()[&0].data().len(), 10_000);
        t1.release();
        assert_eq!(started.recv_timeout(wait).unwrap(), 20_000);
        assert_eq!(t2.get_chunks().unwrap()[&0].data().len(), 20_000);
        t2.release();
    }

    #[test]
    fn shared_global_io_semaphore_bounds_concurrent_scans() {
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
        hub2.arm();
        // Hub 2 must block behind hub 1 because the shared global semaphore only has 1 permit.
        assert!(started2.recv_timeout(Duration::from_millis(40)).is_err());

        store1.first_gate.release(1);
        assert_eq!(started2.recv_timeout(wait).unwrap(), 0);
        let t1 = hub1.new_ticket(0);
        let t2 = hub2.new_ticket(0);
        assert!(t1.get_chunks().unwrap().contains_key(&0));
        assert!(t2.get_chunks().unwrap().contains_key(&0));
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

        // Simulate slow forward `Vec::drop` where the thread pauses between dropping
        // `tickets[1]` and `tickets[9]`: zero additional slots (>= 3) may start.
        let mut iter = tickets.into_iter();
        drop(iter.next()); // ticket 0 (already released)
        drop(iter.next()); // ticket 1 (untouched -> stops speculative lookahead before retiring!)
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            started.try_recv().is_err(),
            "dropping untouched ticket 1 must not release window permits to spawn slot >= 3"
        );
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
}
