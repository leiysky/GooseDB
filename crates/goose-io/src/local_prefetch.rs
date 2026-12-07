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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::OnceLock;

use asyncband::semaphore::OwnedSemaphorePermit;
use asyncband::semaphore::Semaphore;
use bytes::Bytes;
use tokio::task::JoinHandle;

use crate::error::IoError;
use crate::object_store::io_runtime;
use crate::object_store::plan_coalesced_spans;
use crate::object_store::reassemble_span_into_outputs;
use crate::object_store::spawn_io;
use crate::object_store::validate_range_batch;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;

/// Environment variable overriding local Parquet lookahead prefetch depth (`0` disables
/// background lookahead while keeping adjacent range coalescing).
pub const LOCAL_PREFETCH_DEPTH_ENV: &str = "GOOSE_LOCAL_PREFETCH_DEPTH";

/// Optional diagnostic env var (`=1` to log via `log::warn!`, or `<path>` to append one line per
/// hub drop) reporting `slots`, `bg`, `demand`, `fallback`, and `warm_exit` counts.
pub const LOCAL_PREFETCH_STATS_ENV: &str = "GOOSE_LOCAL_PREFETCH_STATS";

/// Default bounded lookahead / concurrent background read depth for local Parquet scans.
pub const DEFAULT_LOCAL_PREFETCH_DEPTH: usize = 4;

/// Maximum configurable local prefetch depth.
const MAX_LOCAL_PREFETCH_DEPTH: usize = 64;

/// Maximum buffered + in-flight local prefetch bytes per scan (`32 MiB`).
pub const DEFAULT_LOCAL_PREFETCH_MAX_BYTES: usize = 32 * 1024 * 1024;

/// Minimum number of row groups required before spawning a background local prefetch hub.
/// Tiny dimension tables (1–3 row groups) stay on direct synchronous coalesced reads.
pub const MIN_LOCAL_PREFETCH_ROW_GROUPS: usize = 4;

/// Number of background prefetch samples before evaluating the adaptive cold/warm I/O gate.
const ADAPTIVE_IO_WARMUP_SAMPLES: usize = 8;

/// Minimum blocking I/O wait share (`(wall - cpu) / wall`, in percent) to keep background
/// prefetching active. Below this threshold the file is resident in the OS page cache and
/// direct synchronous reads avoid cross-thread overhead.
const ADAPTIVE_MIN_IO_WAIT_PCT: u64 = 15;

const MAX_SEMAPHORE_PERMITS: usize = 1_048_576;
const MAX_POOLED_BUF_BYTES: usize = 16 * 1024 * 1024;

/// Local NVMe coalescing options: merge strictly adjacent column chunks (`max_gap_bytes = 0`)
/// up to `4 MiB` per `pread`, guaranteeing zero read amplification from unprojected gaps
/// (e.g. `*_sold_time_sk` or `l_linenumber`) while eliminating redundant adjacent syscalls.
pub const fn local_prefetch_coalesce_options() -> CoalesceOptions {
    CoalesceOptions {
        max_gap_bytes: 0,
        max_coalesced_bytes: 4 * 1024 * 1024,
        stripe_size_bytes: 0,
    }
}

/// Resolves the effective local prefetch depth from `GOOSE_LOCAL_PREFETCH_DEPTH`
/// (via [`goose_ir::GlobalContext`]) or [`DEFAULT_LOCAL_PREFETCH_DEPTH`].
pub fn effective_local_prefetch_depth() -> usize {
    goose_ir::GlobalContext::current()
        .env_var(LOCAL_PREFETCH_DEPTH_ENV)
        .and_then(|v| v.trim().parse::<usize>().ok())
        .map_or(DEFAULT_LOCAL_PREFETCH_DEPTH, |d| {
            d.min(MAX_LOCAL_PREFETCH_DEPTH)
        })
}

/// Prefetch plan for one local `(file, row_group)` unit shared by 1 or more sub-RG morsels.
#[derive(Clone, Debug)]
pub struct LocalRgPrefetchPlan {
    pub file: PreadFile,
    /// Deduplicated `(col_idx, byte_start, byte_len)` column chunks to prefetch together.
    pub cols: Vec<(usize, u64, usize)>,
    /// Number of `ParquetMorsel`s referencing this RG slot.
    pub morsel_count: usize,
    /// True when at least two non-empty column chunks are strictly adjacent on disk and can
    /// be merged into fewer `pread` syscalls.
    pub has_adjacent_spans: bool,
}

fn has_adjacent_column_spans(cols: &[(usize, u64, usize)]) -> bool {
    if cols.len() < 2 {
        return false;
    }
    let mut intervals: Vec<(u64, u64)> = cols
        .iter()
        .filter(|&&(_, _, len)| len > 0)
        .filter_map(|&(_, start, len)| start.checked_add(len as u64).map(|end| (start, end)))
        .collect();
    if intervals.len() < 2 {
        return false;
    }
    intervals.sort_unstable_by_key(|&(start, _)| start);
    intervals.windows(2).any(|w| w[0].1 == w[1].0)
}

impl LocalRgPrefetchPlan {
    pub(crate) fn from_column_indices(
        file: PreadFile,
        rg_meta: &parquet::file::metadata::RowGroupMetaData,
        col_indices: impl IntoIterator<Item = usize>,
        morsel_count: usize,
    ) -> exn::Result<Self, IoError> {
        let cols = col_indices
            .into_iter()
            .map(|ci| {
                let (start, len) = rg_meta.column(ci).byte_range();
                let len = usize::try_from(len).map_err(|_| {
                    IoError::data_corruption("Parquet column chunk exceeds addressable size")
                })?;
                Ok((ci, start, len))
            })
            .collect::<exn::Result<Vec<_>, IoError>>()?;
        let has_adjacent_spans = has_adjacent_column_spans(&cols);
        Ok(Self {
            file,
            cols,
            morsel_count,
            has_adjacent_spans,
        })
    }

    #[cfg(test)]
    fn for_test(file: PreadFile, cols: Vec<(usize, u64, usize)>, morsel_count: usize) -> Self {
        let has_adjacent_spans = has_adjacent_column_spans(&cols);
        Self {
            file,
            cols,
            morsel_count,
            has_adjacent_spans,
        }
    }

    fn total_bytes(&self) -> usize {
        self.cols
            .iter()
            .fold(0usize, |acc, &(_, _, len)| acc.saturating_add(len))
    }
}

type Chunks = HashMap<usize, ColumnChunkSlice>;

type RetainedIdleBuf = (Vec<u8>, Option<goose_vector::RetainedBuffer>);

/// Hub-scoped cross-thread buffer pool. Background prefetch threads allocate buffers here
/// and compute worker threads return them on drop, avoiding cross-thread TLS misses and
/// repeated zero-fill (`memset`) / `mmap` churn. Dropping the hub frees all retained buffers.
pub(crate) struct HubBufPool {
    idle: Mutex<Vec<RetainedIdleBuf>>,
    max_buffers: usize,
    memory: Option<goose_vector::ContainerMemory>,
}

impl HubBufPool {
    fn new(max_buffers: usize, memory: Option<goose_vector::ContainerMemory>) -> Arc<Self> {
        Arc::new(Self {
            idle: Mutex::new(Vec::new()),
            max_buffers,
            memory,
        })
    }

    fn acquire(
        self: &Arc<Self>,
        len: usize,
        charge: Option<Arc<crate::memory::IoMemoryCharge>>,
    ) -> HubPooledBuf {
        let mut buf = {
            let mut idle = self.idle.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((idx, _)) = idle
                .iter()
                .enumerate()
                .filter(|(_, (v, _))| v.capacity() >= len)
                .min_by_key(|(_, (v, _))| v.capacity())
            {
                idle.swap_remove(idx).0
            } else if let Some((idx, _)) = idle
                .iter()
                .enumerate()
                .max_by_key(|(_, (v, _))| v.capacity())
            {
                idle.swap_remove(idx).0
            } else {
                Vec::new()
            }
        };
        if buf.len() < len {
            buf.resize(len, 0);
        }
        HubPooledBuf {
            buf,
            len,
            pool: Arc::clone(self),
            _charge: charge,
        }
    }
}

struct HubPooledBuf {
    buf: Vec<u8>,
    len: usize,
    pool: Arc<HubBufPool>,
    _charge: Option<Arc<crate::memory::IoMemoryCharge>>,
}

impl HubPooledBuf {
    #[inline]
    fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.buf[..self.len]
    }
}

impl AsRef<[u8]> for HubPooledBuf {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

impl Drop for HubPooledBuf {
    fn drop(&mut self) {
        let buf = std::mem::take(&mut self.buf);
        if buf.capacity() > 0 && buf.capacity() <= MAX_POOLED_BUF_BYTES {
            let mut idle = self.pool.idle.lock().unwrap_or_else(|e| e.into_inner());
            if idle.len() < self.pool.max_buffers {
                match &self.pool.memory {
                    Some(budget) => {
                        if let Some(retained) = goose_vector::ContainerMemory::try_retain_buffer(
                            Some(budget.clone()),
                            buf.capacity(),
                        ) {
                            idle.push((buf, Some(retained)));
                        }
                    }
                    None => idle.push((buf, None)),
                }
            }
        }
    }
}

/// Reads arbitrary byte ranges from a local [`PreadFile`] by merging adjacent ranges into
/// contiguous positional `pread`s and zero-copy slicing each output range.
///
/// When `pool` is provided, all coalesced spans for a row group are packed into a **single**
/// pooled buffer (1 lock acquire/release and 1 `Bytes` allocation per row group) to eliminate
/// cross-thread buffer-pool churn and `memset` zero-fill overhead.
pub(crate) fn read_local_ranges_coalesced(
    file: &PreadFile,
    ranges: &[ByteRange],
    opts: CoalesceOptions,
    pool: Option<&Arc<HubBufPool>>,
    charge: Option<&Arc<crate::memory::IoMemoryCharge>>,
    cancelled: Option<&AtomicBool>,
) -> exn::Result<Vec<Bytes>, IoError> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let file_len = parquet::file::reader::Length::len(file);
    if ranges.len() == 1 {
        let range = ranges[0];
        if range.end().is_none_or(|end| end > file_len) {
            exn::bail!(IoError::data_corruption(format!(
                "Local Parquet column chunk {range:?} exceeds file length {file_len}"
            )));
        }
        if range.len == 0 {
            return Ok(vec![Bytes::new()]);
        }
        if cancelled.is_some_and(|flag| flag.load(Ordering::Acquire)) {
            exn::bail!(IoError::new(
                goose_ir::ErrorCode::Cancelled,
                "Local Parquet prefetch cancelled",
            ));
        }
        let bytes = if let Some(pool) = pool {
            let mut pooled = pool.acquire(range.len, charge.cloned());
            file.read_exact_at(range.start, pooled.as_mut_slice())?;
            Bytes::from_owner(pooled)
        } else {
            file.read_bytes_at(range.start, range.len)?
        };
        return Ok(vec![bytes]);
    }
    for range in ranges {
        if range.end().is_none_or(|end| end > file_len) {
            exn::bail!(IoError::data_corruption(format!(
                "Local Parquet column chunk {range:?} exceeds file length {file_len}"
            )));
        }
    }
    let (spans, _, _) = plan_coalesced_spans(ranges, opts)?;
    if spans.is_empty() {
        return Ok(vec![Bytes::new(); ranges.len()]);
    }
    let mut output = vec![Bytes::new(); ranges.len()];
    if let Some(pool) = pool {
        let mut total_span_bytes = 0usize;
        for span in &spans {
            let span_len = usize::try_from(span.end - span.start)
                .map_err(|_| IoError::overflow("Coalesced local span exceeds address space"))?;
            total_span_bytes = total_span_bytes
                .checked_add(span_len)
                .ok_or_else(|| IoError::overflow("Coalesced local RG exceeds address space"))?;
        }
        let mut pooled = pool.acquire(total_span_bytes, charge.cloned());
        let mut offsets = Vec::with_capacity(spans.len());
        let mut cursor = 0usize;
        for span in &spans {
            if cancelled.is_some_and(|flag| flag.load(Ordering::Acquire)) {
                exn::bail!(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Local Parquet prefetch cancelled",
                ));
            }
            let span_len = (span.end - span.start) as usize;
            file.read_exact_at(
                span.start,
                &mut pooled.as_mut_slice()[cursor..cursor + span_len],
            )?;
            offsets.push((cursor, span_len));
            cursor += span_len;
        }
        let rg_bytes = Bytes::from_owner(pooled);
        for (span, (off, len)) in spans.iter().zip(offsets) {
            let span_bytes = rg_bytes.slice(off..off + len);
            reassemble_span_into_outputs(span, &[(span.start, span_bytes)], &mut output)?;
        }
    } else {
        for span in &spans {
            if cancelled.is_some_and(|flag| flag.load(Ordering::Acquire)) {
                exn::bail!(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Local Parquet prefetch cancelled",
                ));
            }
            let span_len = usize::try_from(span.end - span.start)
                .map_err(|_| IoError::overflow("Coalesced local span exceeds address space"))?;
            let bytes = file.read_bytes_at(span.start, span_len)?;
            reassemble_span_into_outputs(span, &[(span.start, bytes)], &mut output)?;
        }
    }
    validate_range_batch(ranges, &output)?;
    Ok(output)
}

/// Coalesces **only** strictly merged adjacent payload spans (`span.members.len() >= 2`) for
/// local on-demand payload fetches. Non-adjacent singleton columns are left for lazy
/// column-by-column streaming in `NativeColumns::load` so compute threads never burst-stall or
/// overflow their thread-local chunk buffer pool.
pub(crate) fn read_local_adjacent_payload_spans(
    file: &PreadFile,
    missing_cols: &[(usize, u64, usize)],
    opts: CoalesceOptions,
) -> exn::Result<Vec<(usize, u64, Bytes)>, IoError> {
    if missing_cols.len() < 2 {
        return Ok(Vec::new());
    }
    let ranges: Vec<ByteRange> = missing_cols
        .iter()
        .map(|&(_, s, l)| ByteRange::new(s, l))
        .collect();
    let file_len = parquet::file::reader::Length::len(file);
    for range in &ranges {
        if range.end().is_none_or(|end| end > file_len) {
            exn::bail!(IoError::data_corruption(format!(
                "Local Parquet column chunk {range:?} exceeds file length {file_len}"
            )));
        }
    }
    let (spans, _, _) = plan_coalesced_spans(&ranges, opts)?;
    let mut fetched = Vec::new();
    for span in &spans {
        if span.members.len() < 2 {
            continue;
        }
        let span_len = usize::try_from(span.end - span.start)
            .map_err(|_| IoError::overflow("Coalesced local span exceeds address space"))?;
        let bytes = file.read_bytes_at(span.start, span_len)?;
        for &(idx, start, end) in &span.members {
            let rel_start = (start - span.start) as usize;
            let rel_end = (end - span.start) as usize;
            let (col_idx, c_start, _) = missing_cols[idx];
            fetched.push((col_idx, c_start, bytes.slice(rel_start..rel_end)));
        }
    }
    Ok(fetched)
}

fn fetch_plan_chunks(
    plan: &LocalRgPrefetchPlan,
    coalesce: CoalesceOptions,
    pool: Option<&Arc<HubBufPool>>,
    charge: Option<&Arc<crate::memory::IoMemoryCharge>>,
    cancelled: Option<&AtomicBool>,
) -> exn::Result<Chunks, IoError> {
    if plan.cols.is_empty() {
        return Ok(HashMap::new());
    }
    let ranges: Vec<ByteRange> = plan
        .cols
        .iter()
        .map(|&(_, start, len)| ByteRange::new(start, len))
        .collect();
    let buffers =
        read_local_ranges_coalesced(&plan.file, &ranges, coalesce, pool, charge, cancelled)?;
    let file_len = parquet::file::reader::Length::len(&plan.file);
    Ok(plan
        .cols
        .iter()
        .zip(buffers)
        .map(|(&(col, start, _), bytes)| {
            (col, ColumnChunkSlice::from_bytes(bytes, start, file_len))
        })
        .collect())
}

struct SlotPermits {
    /// Held while the slot is unclaimed in background flight or waiting in the lookahead buffer.
    /// Released immediately when a compute worker claims the slot so the driver keeps `depth`
    /// unclaimed slots pipelined ahead of active workers.
    _lookahead: OwnedSemaphorePermit,
    /// Held while the slot is unclaimed so speculative buffered bytes stay bounded without
    /// stalling lookahead while compute workers decode active row groups.
    _bytes: OwnedSemaphorePermit,
}

enum SlotState {
    Pending,
    InFlight {
        permits: Option<SlotPermits>,
    },
    Complete {
        result: Result<Arc<Chunks>, IoError>,
        permits: Option<SlotPermits>,
    },
    Released,
}

struct RgSlot {
    /// Set once the slot is started by background prefetch, claimed by a demand worker, or
    /// retired, letting the prefetch driver skip already-handled slots without locking.
    claimed: AtomicBool,
    state: Mutex<SlotState>,
    cvar: Condvar,
    remaining_morsels: AtomicUsize,
}

impl RgSlot {
    fn new(morsel_count: usize) -> Self {
        Self {
            claimed: AtomicBool::new(false),
            state: Mutex::new(SlotState::Pending),
            cvar: Condvar::new(),
            remaining_morsels: AtomicUsize::new(morsel_count),
        }
    }

    fn retire(&self) {
        self.claimed.store(true, Ordering::Release);
        let previous = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let previous = std::mem::replace(&mut *guard, SlotState::Released);
            self.cvar.notify_all();
            previous
        };
        drop(previous);
    }
}

struct LocalPrefetchHubInner {
    host: Arc<goose_ir::GlobalContext>,
    tenant: goose_ir::TenantTag,
    scan_budget: goose_vector::ScanByteBudget,
    memory: Option<goose_vector::ContainerMemory>,
    deadline: goose_vector::QueryDeadline,
    depth: usize,
    max_prefetch_bytes: usize,
    coalesce: CoalesceOptions,
    plans: Vec<LocalRgPrefetchPlan>,
    slots: Vec<RgSlot>,
    cancelled: AtomicBool,
    lookahead_sem: Arc<Semaphore>,
    global_bg_sem: Arc<Semaphore>,
    byte_sem: Arc<Semaphore>,
    byte_unit: usize,
    byte_cap: usize,
    io_wall_ns: AtomicU64,
    io_wait_ns: AtomicU64,
    io_samples: AtomicUsize,
    bg_slots: AtomicUsize,
    demand_slots: AtomicUsize,
    fallback_slots: AtomicUsize,
    warm_gate_exited: AtomicBool,
    stats_out: Option<String>,
    buf_pool: Arc<HubBufPool>,
    driver_handle: OnceLock<JoinHandle<()>>,
}

struct BlockingFetchGuard {
    inner: Arc<LocalPrefetchHubInner>,
    slot_id: usize,
    finished: bool,
}

impl Drop for BlockingFetchGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.inner.finish_slot(
                self.slot_id,
                Err(exn::Exn::new(IoError::data_corruption(
                    "Local Parquet prefetch task cancelled or panicked",
                ))),
            );
        }
    }
}

impl LocalPrefetchHubInner {
    fn byte_permits_for(&self, slot_id: usize) -> usize {
        let bytes = self.plans[slot_id].total_bytes();
        bytes.div_ceil(self.byte_unit).clamp(1, self.byte_cap)
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
            || self
                .scan_budget
                .read_cancellation()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
    }

    fn is_warm_page_cache(&self) -> bool {
        if self.io_samples.load(Ordering::Relaxed) < ADAPTIVE_IO_WARMUP_SAMPLES {
            return false;
        }
        let wall = self.io_wall_ns.load(Ordering::Relaxed);
        if wall == 0 {
            return false;
        }
        let wait = self.io_wait_ns.load(Ordering::Relaxed);
        wait.saturating_mul(100) / wall < ADAPTIVE_MIN_IO_WAIT_PCT
    }

    fn start_background_slot(
        self: &Arc<Self>,
        slot_id: usize,
        state: &mut SlotState,
        permits: SlotPermits,
        bg_permit: OwnedSemaphorePermit,
    ) -> Result<(), (SlotPermits, OwnedSemaphorePermit)> {
        if !matches!(state, SlotState::Pending) || self.is_cancelled() {
            return Err((permits, bg_permit));
        }
        let mut charge = None;
        if let Some(budget) = &self.memory {
            let plan = &self.plans[slot_id];
            let mut memory = crate::memory::IoMemoryCharge::new(Some(budget.clone()));
            if memory
                .grow_to(plan.total_bytes(), "Local Parquet column prefetch")
                .is_err()
            {
                // Skip speculative work under memory pressure; demand reads retry cleanly.
                return Err((permits, bg_permit));
            }
            charge = Some(Arc::new(memory));
        }

        self.slots[slot_id].claimed.store(true, Ordering::Release);
        self.bg_slots.fetch_add(1, Ordering::Relaxed);
        *state = SlotState::InFlight {
            permits: Some(permits),
        };
        let safety = BlockingFetchGuard {
            inner: Arc::clone(self),
            slot_id,
            finished: false,
        };
        let host = Arc::clone(&self.host);
        let tenant = self.tenant.clone();
        let deadline = self.deadline;
        let handle = io_runtime().spawn_blocking(move || {
            let _bg_permit = bg_permit;
            let mut safety = safety;
            let _host = host.enter();
            let _tenant = tenant.enter();
            let _deadline = deadline.replace();
            let result = if safety.inner.is_cancelled() {
                Err(exn::Exn::new(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Local Parquet prefetch cancelled",
                )))
            } else {
                let read_cancel = safety.inner.scan_budget.read_cancellation();
                let cancel_ref = read_cancel.unwrap_or(&safety.inner.cancelled);
                let wall_start = fastant::Instant::now();
                let cpu_before = host.thread_cpu_time_ns();
                let res = fetch_plan_chunks(
                    &safety.inner.plans[slot_id],
                    safety.inner.coalesce,
                    Some(&safety.inner.buf_pool),
                    charge.as_ref(),
                    Some(cancel_ref),
                );
                let wall_ns = wall_start.elapsed().as_nanos() as u64;
                if let Some(cpu_delta) = cpu_before
                    .zip(host.thread_cpu_time_ns())
                    .and_then(|(b, a)| a.checked_sub(b))
                {
                    let wait_ns = wall_ns.saturating_sub(cpu_delta);
                    safety
                        .inner
                        .io_wall_ns
                        .fetch_add(wall_ns, Ordering::Relaxed);
                    safety
                        .inner
                        .io_wait_ns
                        .fetch_add(wait_ns, Ordering::Relaxed);
                    safety.inner.io_samples.fetch_add(1, Ordering::Relaxed);
                }
                res
            };
            safety.inner.finish_slot(slot_id, result);
            safety.finished = true;
        });
        drop(handle);
        Ok(())
    }

    fn finish_slot(&self, slot_id: usize, result: exn::Result<Chunks, IoError>) {
        let slot = &self.slots[slot_id];
        let mut dropped_permits = None;
        {
            let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            if let SlotState::InFlight { permits } = &mut *state {
                let carried = permits.take();
                let complete_result = result.map(Arc::new).map_err(|e| (*e).clone());
                let kept_permits = if complete_result.is_ok() {
                    carried
                } else {
                    dropped_permits = carried;
                    None
                };
                *state = SlotState::Complete {
                    result: complete_result,
                    permits: kept_permits,
                };
                slot.cvar.notify_all();
            }
        }
        drop(dropped_permits);
    }

    fn get_slot_blocking(
        self: &Arc<Self>,
        slot_id: usize,
    ) -> exn::Result<Option<Arc<Chunks>>, IoError> {
        let slot = self
            .slots
            .get(slot_id)
            .ok_or_else(|| IoError::transport(format!("Unknown local prefetch slot {slot_id}")))?;
        let plan = &self.plans[slot_id];
        let mut run_demand = false;
        let mut released_permits = None;
        let immediate = {
            let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                match &mut *state {
                    SlotState::Complete { result, permits } => {
                        released_permits = permits.take();
                        break Some(result.clone().map(Some).map_err(exn::Exn::new));
                    }
                    SlotState::Released => break Some(Ok(None)),
                    SlotState::Pending => {
                        slot.claimed.store(true, Ordering::Release);
                        // Demand reads never wait on background prefetch semaphores. When a
                        // single-morsel RG has no adjacent column spans to coalesce, release
                        // immediately so the worker streams directly through `PreadFile` with
                        // zero buffer-pool/map overhead and full stage-by-stage early exit.
                        if plan.morsel_count <= 1 && !plan.has_adjacent_spans {
                            self.fallback_slots.fetch_add(1, Ordering::Relaxed);
                            *state = SlotState::Released;
                            break Some(Ok(None));
                        }
                        self.demand_slots.fetch_add(1, Ordering::Relaxed);
                        *state = SlotState::InFlight { permits: None };
                        run_demand = true;
                        break None;
                    }
                    SlotState::InFlight { .. } => {
                        state = match self.deadline.remaining_ms() {
                            Some(0) => exn::bail!(IoError::new(
                                goose_ir::ErrorCode::Cancelled,
                                "Local prefetch deadline expired",
                            )),
                            Some(ms) => {
                                slot.cvar
                                    .wait_timeout(state, std::time::Duration::from_millis(ms))
                                    .unwrap_or_else(|e| e.into_inner())
                                    .0
                            }
                            None => slot.cvar.wait(state).unwrap_or_else(|e| e.into_inner()),
                        };
                    }
                }
            }
        };
        drop(released_permits);
        if let Some(res) = immediate {
            return res;
        }
        debug_assert!(run_demand);
        let mut demand_guard = BlockingFetchGuard {
            inner: Arc::clone(self),
            slot_id,
            finished: false,
        };
        let charge = match &self.memory {
            Some(budget) => {
                let mut memory = crate::memory::IoMemoryCharge::new(Some(budget.clone()));
                if memory
                    .grow_to(plan.total_bytes(), "Local Parquet coalesced read")
                    .is_err()
                {
                    // Under tight memory limits, fall back to column-by-column streaming reads
                    // rather than failing the scan on a full-RG reservation.
                    demand_guard.finished = true;
                    slot.retire();
                    return Ok(None);
                }
                Some(Arc::new(memory))
            }
            None => None,
        };
        let result = fetch_plan_chunks(
            plan,
            self.coalesce,
            Some(&self.buf_pool),
            charge.as_ref(),
            Some(&self.cancelled),
        );
        let out = match result {
            Ok(chunks) => {
                let arc = Arc::new(chunks);
                let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                if matches!(*state, SlotState::InFlight { .. }) {
                    *state = SlotState::Complete {
                        result: Ok(Arc::clone(&arc)),
                        permits: None,
                    };
                    slot.cvar.notify_all();
                }
                Ok(Some(arc))
            }
            Err(err) => {
                let err_val = (*err).clone();
                let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                if matches!(*state, SlotState::InFlight { .. }) {
                    *state = SlotState::Complete {
                        result: Err(err_val),
                        permits: None,
                    };
                    slot.cvar.notify_all();
                }
                Err(err)
            }
        };
        demand_guard.finished = true;
        out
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

/// Decoupled concurrent lookahead prefetcher hub for local Parquet scans (`ColumnInput::Local`).
/// Coalesces adjacent/small-gap column chunks per row group and pipelines background positional
/// `pread`s ahead of compute worker decompression and decoding.
pub struct LocalPrefetchHub {
    inner: Arc<LocalPrefetchHubInner>,
}

impl fmt::Debug for LocalPrefetchHub {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalPrefetchHub")
            .field("num_slots", &self.inner.slots.len())
            .field("depth", &self.inner.depth)
            .field("max_prefetch_bytes", &self.inner.max_prefetch_bytes)
            .finish()
    }
}

impl LocalPrefetchHub {
    pub(crate) fn new_deferred(plans: Vec<LocalRgPrefetchPlan>, depth: usize) -> Arc<Self> {
        let max_bytes = goose_vector::ContainerMemory::current()
            .map_or(DEFAULT_LOCAL_PREFETCH_MAX_BYTES, |budget| {
                DEFAULT_LOCAL_PREFETCH_MAX_BYTES.min((budget.limit() / 16).max(1))
            });
        Self::with_options(plans, depth, max_bytes, local_prefetch_coalesce_options())
    }

    pub(crate) fn with_options(
        plans: Vec<LocalRgPrefetchPlan>,
        depth: usize,
        max_prefetch_bytes: usize,
        coalesce: CoalesceOptions,
    ) -> Arc<Self> {
        let depth = depth.clamp(1, MAX_LOCAL_PREFETCH_DEPTH);
        let slots: Vec<RgSlot> = plans.iter().map(|p| RgSlot::new(p.morsel_count)).collect();
        let max_bytes = max_prefetch_bytes.max(1);
        let byte_unit = max_bytes.div_ceil(MAX_SEMAPHORE_PERMITS).max(1);
        let byte_cap = max_bytes
            .div_ceil(byte_unit)
            .clamp(1, MAX_SEMAPHORE_PERMITS);
        let host = goose_ir::GlobalContext::current();
        let io = crate::IoGlobalContext::current();
        let memory = goose_vector::ContainerMemory::current();
        // 1 buffer per RG: cover both unclaimed lookahead slots and active worker wave.
        let pool_cap = depth
            .saturating_add(host.available_parallelism())
            .clamp(8, 32);
        let buf_pool = HubBufPool::new(pool_cap, memory.clone());
        let stats_out = host
            .env_var(LOCAL_PREFETCH_STATS_ENV)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty() && v != "0");
        let inner = Arc::new(LocalPrefetchHubInner {
            host,
            tenant: goose_ir::TenantTag::current(),
            scan_budget: goose_vector::ScanByteBudget::current(),
            memory,
            deadline: crate::object_store::io_deadline(),
            depth,
            max_prefetch_bytes: max_bytes,
            coalesce,
            plans,
            slots,
            cancelled: AtomicBool::new(false),
            lookahead_sem: Arc::new(Semaphore::new(depth)),
            global_bg_sem: Arc::clone(&io.local_prefetch_semaphore),
            byte_sem: Arc::new(Semaphore::new(byte_cap)),
            byte_unit,
            byte_cap,
            io_wall_ns: AtomicU64::new(0),
            io_wait_ns: AtomicU64::new(0),
            io_samples: AtomicUsize::new(0),
            bg_slots: AtomicUsize::new(0),
            demand_slots: AtomicUsize::new(0),
            fallback_slots: AtomicUsize::new(0),
            warm_gate_exited: AtomicBool::new(false),
            stats_out,
            buf_pool,
            driver_handle: OnceLock::new(),
        });
        Arc::new(Self { inner })
    }

    pub(crate) fn arm(&self) {
        self.inner.driver_handle.get_or_init(|| {
            let driver_inner = Arc::clone(&self.inner);
            spawn_io(async move {
                let mut next_slot = 0usize;
                let total = driver_inner.slots.len();
                while next_slot < total {
                    if driver_inner.is_cancelled() {
                        break;
                    }
                    if driver_inner.is_warm_page_cache() {
                        driver_inner.warm_gate_exited.store(true, Ordering::Relaxed);
                        break;
                    }
                    let lookahead = Arc::clone(&driver_inner.lookahead_sem)
                        .acquire_owned(1)
                        .await;
                    if driver_inner.is_cancelled() {
                        drop(lookahead);
                        break;
                    }
                    if driver_inner.is_warm_page_cache() {
                        driver_inner.warm_gate_exited.store(true, Ordering::Relaxed);
                        drop(lookahead);
                        break;
                    }
                    // Advance monotonically in strict disk order, skipping slots already
                    // claimed by demand workers or retired so worker skew never causes
                    // out-of-order jumps that stall lookahead permits on distant row groups.
                    let mut chosen = None;
                    while next_slot < total {
                        let sid = next_slot;
                        next_slot += 1;
                        let slot = &driver_inner.slots[sid];
                        if slot.claimed.load(Ordering::Acquire)
                            || slot.remaining_morsels.load(Ordering::Acquire) == 0
                            || driver_inner.plans[sid].cols.is_empty()
                        {
                            continue;
                        }
                        chosen = Some(sid);
                        break;
                    }
                    let Some(slot_id) = chosen else {
                        drop(lookahead);
                        break;
                    };
                    let byte_permits = driver_inner.byte_permits_for(slot_id);
                    let bytes = Arc::clone(&driver_inner.byte_sem)
                        .acquire_owned(byte_permits)
                        .await;
                    if driver_inner.is_cancelled() || driver_inner.is_warm_page_cache() {
                        drop(bytes);
                        drop(lookahead);
                        break;
                    }
                    // Host-wide background concurrency cap bounds speculative prefetch threads
                    // across concurrent queries while never blocking direct demand reads.
                    let bg_permit = Arc::clone(&driver_inner.global_bg_sem)
                        .acquire_owned(1)
                        .await;
                    if driver_inner.is_cancelled() || driver_inner.is_warm_page_cache() {
                        drop(bg_permit);
                        drop(bytes);
                        drop(lookahead);
                        break;
                    }
                    let slot = &driver_inner.slots[slot_id];
                    let unused = {
                        let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                        driver_inner
                            .start_background_slot(
                                slot_id,
                                &mut state,
                                SlotPermits {
                                    _lookahead: lookahead,
                                    _bytes: bytes,
                                },
                                bg_permit,
                            )
                            .err()
                    };
                    drop(unused);
                }
            })
        });
    }

    pub(crate) fn new_ticket(self: &Arc<Self>, slot_id: usize) -> Arc<LocalPrefetchTicket> {
        Arc::new(LocalPrefetchTicket {
            hub: Arc::clone(self),
            slot_id,
            released: AtomicBool::new(false),
        })
    }

    pub(crate) fn get_slot_chunks(
        &self,
        slot_id: usize,
    ) -> exn::Result<Option<Arc<Chunks>>, IoError> {
        self.arm();
        self.inner.get_slot_blocking(slot_id)
    }

    pub(crate) fn release_slot(&self, slot_id: usize) {
        self.inner.release_slot(slot_id);
    }
}

impl Drop for LocalPrefetchHub {
    fn drop(&mut self) {
        self.inner.cancelled.store(true, Ordering::Release);
        if let Some(h) = self.inner.driver_handle.get() {
            h.abort();
        }
        for slot in &self.inner.slots {
            slot.retire();
        }
        if let Some(target) = &self.inner.stats_out {
            let line = format!(
                "local_prefetch_stats depth={} slots={} bg={} demand={} fallback={} warm_exit={}\n",
                self.inner.depth,
                self.inner.slots.len(),
                self.inner.bg_slots.load(Ordering::Relaxed),
                self.inner.demand_slots.load(Ordering::Relaxed),
                self.inner.fallback_slots.load(Ordering::Relaxed),
                self.inner.warm_gate_exited.load(Ordering::Relaxed),
            );
            if target == "1" {
                log::warn!("{}", line.trim_end());
            } else if let Ok(mut f) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(target)
            {
                let _ = std::io::Write::write_all(&mut f, line.as_bytes());
            }
        }
    }
}

/// Per-morsel RAII ticket tying a local `ParquetMorsel` to its [`LocalPrefetchHub`] RG slot.
pub struct LocalPrefetchTicket {
    hub: Arc<LocalPrefetchHub>,
    slot_id: usize,
    released: AtomicBool,
}

impl fmt::Debug for LocalPrefetchTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalPrefetchTicket")
            .field("slot_id", &self.slot_id)
            .field("released", &self.released.load(Ordering::Relaxed))
            .finish()
    }
}

impl LocalPrefetchTicket {
    pub(crate) fn arm(&self) {
        self.hub.arm();
    }

    pub(crate) fn try_get_chunks(&self) -> exn::Result<Option<Arc<Chunks>>, IoError> {
        if self.released.load(Ordering::Acquire) {
            return Ok(None);
        }
        self.hub.get_slot_chunks(self.slot_id)
    }

    pub(crate) fn release(&self) {
        if !self.released.swap(true, Ordering::AcqRel) {
            self.hub.release_slot(self.slot_id);
        }
    }
}

impl Drop for LocalPrefetchTicket {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::time::Duration;

    use super::*;

    fn write_temp_file(bytes: &[u8]) -> (tempfile::NamedTempFile, PreadFile) {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        tmp.write_all(bytes).unwrap();
        tmp.flush().unwrap();
        let pread = PreadFile::open(tmp.path()).unwrap();
        (tmp, pread)
    }

    #[test]
    fn coalesced_local_reads_merge_only_adjacent_ranges_with_zero_gap_waste() {
        let payload: Vec<u8> = (0..200_000usize).map(|i| (i % 251) as u8).collect();
        let (_tmp, pread) = write_temp_file(&payload);
        let ranges = vec![
            ByteRange::new(100, 1000),  // adjacent to next (gap = 0 -> merged)
            ByteRange::new(1100, 2000), // non-zero gap = 500 to next (NOT merged)
            ByteRange::new(3600, 1500), // non-zero gap to next (NOT merged)
            ByteRange::new(100_000, 4000),
            ByteRange::new(500, 0), // empty range
        ];
        let opts = local_prefetch_coalesce_options();
        let (spans, total_requested, savings) = plan_coalesced_spans(&ranges, opts).unwrap();
        assert_eq!(spans.len(), 3);
        assert_eq!(savings, 1);
        let span_bytes: u64 = spans.iter().map(|s| s.end - s.start).sum();
        assert_eq!(span_bytes, total_requested); // 0 bytes wasted on gaps!

        let pool = HubBufPool::new(4, None);
        let out =
            read_local_ranges_coalesced(&pread, &ranges, opts, Some(&pool), None, None).unwrap();
        assert_eq!(out.len(), ranges.len());
        for (range, got) in ranges.iter().zip(&out) {
            let start = range.start as usize;
            let end = start + range.len;
            assert_eq!(got.as_ref(), &payload[start..end]);
        }
        drop(out);
        // Single packed RG buffer returned once to pool.
        assert_eq!(pool.idle.lock().unwrap().len(), 1);

        // On-demand local payload coalescing fetches ONLY merged adjacent pairs, skipping
        // singletons.
        let missing = vec![(0, 100, 1000), (1, 1100, 2000), (3, 100_000, 4000)];
        let adj = read_local_adjacent_payload_spans(&pread, &missing, opts).unwrap();
        assert_eq!(adj.len(), 2);
        assert_eq!(adj[0].0, 0);
        assert_eq!(adj[0].2.as_ref(), &payload[100..1100]);
        assert_eq!(adj[1].0, 1);
        assert_eq!(adj[1].2.as_ref(), &payload[1100..3100]);
    }

    #[test]
    fn local_prefetch_hub_pipelines_and_serves_multi_morsel_slots() {
        let payload: Vec<u8> = (0..65_536usize)
            .map(|i| ((i * 7 + 3) % 256) as u8)
            .collect();
        let (_tmp, pread) = write_temp_file(&payload);

        let mut plans = Vec::new();
        for rg in 0..8usize {
            let base = (rg * 4096) as u64;
            plans.push(LocalRgPrefetchPlan::for_test(
                pread.clone(),
                vec![(0, base, 512), (2, base + 512, 1024), (5, base + 2048, 256)],
                if rg == 0 { 2 } else { 1 },
            ));
        }

        let hub = LocalPrefetchHub::with_options(
            plans,
            4,
            1024 * 1024,
            local_prefetch_coalesce_options(),
        );
        let tickets: Vec<_> = (0..8).map(|sid| hub.new_ticket(sid)).collect();
        let rg0_second = hub.new_ticket(0);
        tickets[0].arm();

        // Let background lookahead warm the first wave.
        std::thread::sleep(Duration::from_millis(20));

        // Slot 0 has 2 morsels: releasing the first must keep slot 0 alive for the second.
        let c0a = tickets[0].try_get_chunks().unwrap().unwrap();
        assert_eq!(c0a[&0].data().as_ref(), &payload[0..512]);
        assert_eq!(c0a[&2].data().as_ref(), &payload[512..1536]);
        assert_eq!(c0a[&5].data().as_ref(), &payload[2048..2304]);
        tickets[0].release();

        let c0b = rg0_second.try_get_chunks().unwrap().unwrap();
        assert_eq!(c0b[&2].data().as_ref(), &payload[512..1536]);
        rg0_second.release();
        // After both morsels retire, slot 0 is Released.
        assert!(hub.get_slot_chunks(0).unwrap().is_none());

        for (rg, ticket) in tickets.iter().enumerate().skip(1) {
            let chunks = ticket.try_get_chunks().unwrap().unwrap();
            let base = rg * 4096;
            assert_eq!(chunks[&0].data().as_ref(), &payload[base..base + 512]);
            assert_eq!(
                chunks[&2].data().as_ref(),
                &payload[base + 512..base + 1536]
            );
            assert_eq!(
                chunks[&5].data().as_ref(),
                &payload[base + 2048..base + 2304]
            );
            ticket.release();
        }
    }

    #[test]
    fn demand_read_never_deadlocks_under_tiny_byte_budget_or_saturated_bg_semaphore() {
        let ctx = goose_ir::GlobalContext::isolated().build();
        let _guard = ctx.enter();
        let io = crate::IoGlobalContext::current();
        // Saturate every background prefetch permit on this isolated host context to verify
        // demand reads never block behind speculative background prefetching.
        let cap = io.local_prefetch_semaphore.available_permits();
        let _held_bg =
            crate::block_on_io(Arc::clone(&io.local_prefetch_semaphore).acquire_owned(cap));

        let payload: Vec<u8> = (0..32_768usize).map(|i| (i % 199) as u8).collect();
        let (_tmp, pread) = write_temp_file(&payload);

        // Adjacent multi-column plans: demand reads must coalesce directly without waiting on
        // the saturated background semaphore or tiny byte cap.
        let adjacent_plans: Vec<_> = (0..6)
            .map(|rg| {
                let base = (rg * 4096) as u64;
                LocalRgPrefetchPlan::for_test(
                    pread.clone(),
                    vec![(0, base, 2048), (1, base + 2048, 2048)],
                    1,
                )
            })
            .collect();
        let hub = LocalPrefetchHub::with_options(
            adjacent_plans,
            2,
            1024,
            local_prefetch_coalesce_options(),
        );
        let tickets: Vec<_> = (0..6).map(|sid| hub.new_ticket(sid)).collect();
        tickets[0].arm();
        for (rg, ticket) in tickets.iter().enumerate() {
            let chunks = ticket.try_get_chunks().unwrap().unwrap();
            let base = rg * 4096;
            assert_eq!(chunks[&0].data().as_ref(), &payload[base..base + 2048]);
            assert_eq!(
                chunks[&1].data().as_ref(),
                &payload[base + 2048..base + 4096]
            );
            ticket.release();
        }

        // Single-column non-adjacent Pending slot: demand read returns Ok(None) immediately
        // for zero-overhead direct streaming in `morsel.rs`.
        let single_plans = vec![LocalRgPrefetchPlan::for_test(
            pread.clone(),
            vec![(0, 0, 4096)],
            1,
        )];
        let single_hub = LocalPrefetchHub::with_options(
            single_plans,
            2,
            1024,
            local_prefetch_coalesce_options(),
        );
        let single_ticket = single_hub.new_ticket(0);
        assert!(single_ticket.try_get_chunks().unwrap().is_none());
        single_ticket.release();
    }

    #[test]
    fn env_depth_parsing_and_clamping() {
        assert_eq!(
            effective_local_prefetch_depth(),
            DEFAULT_LOCAL_PREFETCH_DEPTH
        );
        for (val, expected) in [
            ("0", 0),
            ("2", 2),
            ("4", 4),
            ("8", 8),
            ("16", 16),
            ("999", MAX_LOCAL_PREFETCH_DEPTH),
            ("invalid", DEFAULT_LOCAL_PREFETCH_DEPTH),
        ] {
            let ctx = goose_ir::GlobalContext::isolated()
                .env(LOCAL_PREFETCH_DEPTH_ENV, val)
                .build();
            let _guard = ctx.enter();
            assert_eq!(effective_local_prefetch_depth(), expected);
        }
    }

    #[test]
    fn parquet_table_source_local_prefetch_matches_across_depths_and_filters() {
        use parquet::basic::Compression;
        use parquet::column::writer::ColumnWriter;
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        use crate::parquet_reader::ParquetTableSource;
        use crate::table_source::TableSource;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("multi_rg.parquet");
        let schema = Arc::new(
            parse_message_type(
                "message schema {
                    REQUIRED INT32 k;
                    REQUIRED INT32 v1;
                    REQUIRED INT64 v2;
                    REQUIRED INT32 v3;
                    REQUIRED INT64 v4;
                }",
            )
            .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .build(),
        );
        let mut writer =
            SerializedFileWriter::new(std::fs::File::create(&path).unwrap(), schema, props)
                .unwrap();
        const NUM_RGS: usize = 8;
        const ROWS_PER_RG: usize = 256;
        for rg in 0..NUM_RGS {
            let mut rg_w = writer.next_row_group().unwrap();
            let base = (rg * ROWS_PER_RG) as i32;
            let ks: Vec<i32> = (0..ROWS_PER_RG as i32).map(|i| (base + i) % 100).collect();
            let v1s: Vec<i32> = (0..ROWS_PER_RG as i32).map(|i| base + i).collect();
            let v2s: Vec<i64> = (0..ROWS_PER_RG as i64)
                .map(|i| (base as i64 + i) * 3)
                .collect();
            let v3s: Vec<i32> = (0..ROWS_PER_RG as i32).map(|i| (base + i) ^ 0x55).collect();
            let v4s: Vec<i64> = (0..ROWS_PER_RG as i64)
                .map(|i| (base as i64 + i) * 7)
                .collect();
            for col_idx in 0..5 {
                let mut col_w = rg_w.next_column().unwrap().unwrap();
                match col_w.untyped() {
                    ColumnWriter::Int32ColumnWriter(w) => {
                        let data = match col_idx {
                            0 => &ks,
                            1 => &v1s,
                            _ => &v3s,
                        };
                        w.write_batch(data, None, None).unwrap();
                    }
                    ColumnWriter::Int64ColumnWriter(w) => {
                        let data = if col_idx == 2 { &v2s } else { &v4s };
                        w.write_batch(data, None, None).unwrap();
                    }
                    _ => unreachable!(),
                }
                col_w.close().unwrap();
            }
            rg_w.close().unwrap();
        }
        writer.close().unwrap();

        let src = ParquetTableSource::open("multi_rg", vec![path.clone()]).unwrap();
        let proj = [0usize, 1, 2, 4];
        let filter = vec![goose_ir::col("k").lt(goose_ir::lit(25i32))];

        let scan_rows = |depth: &str,
                         filters: &[goose_ir::Expr],
                         early_stop: bool|
         -> Vec<(i32, i32, i64, i64)> {
            let ctx = goose_ir::GlobalContext::isolated()
                .env(LOCAL_PREFETCH_DEPTH_ENV, depth)
                .build();
            let _guard = ctx.enter();
            let (morsels, _) = src.plan_morsels(Some(&proj), filters, ROWS_PER_RG).unwrap();
            assert_eq!(morsels.len(), NUM_RGS);
            src.arm_morsels(&morsels);
            let mut out = Vec::new();
            let take_n = if early_stop { 2 } else { morsels.len() };
            for morsel in morsels.into_iter().take(take_n) {
                src.read_morsel_streaming(&morsel, 128, usize::MAX, &mut |batch| {
                    let compact = batch.compact();
                    let k = compact.columns[0].to_flat();
                    let v1 = compact.columns[1].to_flat();
                    let v2 = compact.columns[2].to_flat();
                    let v4 = compact.columns[3].to_flat();
                    for row in 0..compact.num_rows {
                        out.push((
                            match k.get_scalar(row) {
                                goose_ir::ScalarValue::Int32(x) => x,
                                _ => panic!("expected i32"),
                            },
                            match v1.get_scalar(row) {
                                goose_ir::ScalarValue::Int32(x) => x,
                                _ => panic!("expected i32"),
                            },
                            match v2.get_scalar(row) {
                                goose_ir::ScalarValue::Int64(x) => x,
                                _ => panic!("expected i64"),
                            },
                            match v4.get_scalar(row) {
                                goose_ir::ScalarValue::Int64(x) => x,
                                _ => panic!("expected i64"),
                            },
                        ));
                    }
                    Ok(true)
                })
                .unwrap();
            }
            out
        };

        let expected_full = scan_rows("0", &[], false);
        assert_eq!(expected_full.len(), NUM_RGS * ROWS_PER_RG);
        let expected_filtered = scan_rows("0", &filter, false);
        assert!(!expected_filtered.is_empty() && expected_filtered.len() < expected_full.len());

        for depth in ["2", "4", "8", "16"] {
            assert_eq!(scan_rows(depth, &[], false), expected_full);
            assert_eq!(scan_rows(depth, &filter, false), expected_filtered);
            // Early exit drops unread morsels cleanly without hanging.
            let partial = scan_rows(depth, &[], true);
            assert_eq!(partial.len(), 2 * ROWS_PER_RG);
        }
    }

    #[test]
    fn monotonic_driver_does_not_skip_earlier_pending_slots_on_out_of_order_claim() {
        let payload: Vec<u8> = (0..32_768usize).map(|i| (i % 233) as u8).collect();
        let (_tmp, pread) = write_temp_file(&payload);
        let plans: Vec<_> = (0..6)
            .map(|rg| {
                let base = (rg * 4096) as u64;
                LocalRgPrefetchPlan::for_test(
                    pread.clone(),
                    vec![(0, base, 1024), (1, base + 1024, 1024)],
                    1,
                )
            })
            .collect();
        let hub = LocalPrefetchHub::with_options(
            plans,
            4,
            1024 * 1024,
            local_prefetch_coalesce_options(),
        );
        // Simulate a fast worker claiming slot 4 out of order before arming/draining slots 0..3.
        let t4 = hub.new_ticket(4);
        let c4 = t4.try_get_chunks().unwrap().unwrap();
        assert_eq!(c4[&0].data().as_ref(), &payload[16_384..17_408]);
        t4.release();

        // Allow driver to advance monotonically through slots 0..3 (skipping already-claimed 4).
        std::thread::sleep(Duration::from_millis(25));
        for rg in [0usize, 1, 2, 3, 5] {
            let t = hub.new_ticket(rg);
            let chunks = t.try_get_chunks().unwrap().unwrap();
            let base = rg * 4096;
            assert_eq!(chunks[&0].data().as_ref(), &payload[base..base + 1024]);
            assert_eq!(
                chunks[&1].data().as_ref(),
                &payload[base + 1024..base + 2048]
            );
            t.release();
        }
    }
}
