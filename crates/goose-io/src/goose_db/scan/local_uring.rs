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

//! Driver-local `io_uring + O_DIRECT` scan prefetcher for local `.goose` files.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use exn::Result;
use goose_vector::IoMorsel;
use goose_vector::LocalScanPrefetcher;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::TableSource;

use super::cursor::open_goose_morsel_cursor;
use super::prefetch::check_coalesce_whole_col;
use super::GooseMorsel;
use super::GooseTableSource;
use crate::goose_db::root::LocationReader;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;
use crate::uring::ColumnRangeReq;
use crate::uring::LocalIoMode;
use crate::uring::PooledUring;
use crate::uring::ScanStrategyCache;
use crate::uring::UringBatchHandle;
use crate::uring::DIRECT_MIN_FILE_BYTES;
use crate::IoError;

pub(super) struct GooseLocalPrefetcher {
    ring: Arc<parking_lot::Mutex<PooledUring>>,
}

pub(super) fn create_goose_local_prefetchers(
    reader: &LocationReader,
    num_drivers: usize,
) -> Vec<Box<dyn LocalScanPrefetcher>> {
    create_local_prefetchers_for(
        reader.as_local().map(|file| file.as_ref()).into_iter(),
        num_drivers,
    )
}

/// Number of large files a scan probes for cold pages before choosing `io_uring` reads.
const PROBED_FILES: usize = 4;

impl GooseTableSource {
    /// Driver-local `io_uring` prefetchers that read the splits of any local `.goose` file, for
    /// a scan that spans several files. In automatic mode the scan probes up to
    /// [`PROBED_FILES`] large files once, and every driver shares that decision.
    pub(crate) fn create_shared_local_prefetchers<'a>(
        files: impl IntoIterator<Item = &'a GooseTableSource>,
        num_drivers: usize,
    ) -> Vec<Box<dyn LocalScanPrefetcher>> {
        create_local_prefetchers_for(
            files
                .into_iter()
                .filter_map(|source| source.reader.as_local())
                .map(|file| file.as_ref()),
            num_drivers,
        )
    }
}

fn create_local_prefetchers_for<'a>(
    files: impl Iterator<Item = &'a PreadFile>,
    num_drivers: usize,
) -> Vec<Box<dyn LocalScanPrefetcher>> {
    let mut files = files.peekable();
    if num_drivers == 0 || files.peek().is_none() {
        return Vec::new();
    }
    let mode = LocalIoMode::from_env();
    if mode == LocalIoMode::Pread {
        return Vec::new();
    }
    let shared_cache = if mode == LocalIoMode::Auto {
        let cache = ScanStrategyCache::new();
        let has_cold_large_file = files
            .filter(|file| parquet::file::reader::Length::len(*file) >= DIRECT_MIN_FILE_BYTES)
            .take(PROBED_FILES)
            .any(|file| cache.probe_file_is_uring(file));
        if !has_cold_large_file {
            return Vec::new();
        }
        Some(cache)
    } else {
        None
    };

    let mut out: Vec<Box<dyn LocalScanPrefetcher>> = Vec::with_capacity(num_drivers);
    for _ in 0..num_drivers {
        let Some(ring) = PooledUring::acquire_with_mode_and_cache(mode, shared_cache.clone())
        else {
            break;
        };
        out.push(Box::new(GooseLocalPrefetcher {
            ring: Arc::new(parking_lot::Mutex::new(ring)),
        }));
    }
    out
}

fn plan_local_morsel_prefetch(gm: &GooseMorsel) -> Option<(&PreadFile, Vec<ColumnRangeReq>)> {
    if gm.is_instant_count_star() || gm.page_range.is_some() {
        return None;
    }
    let pread = gm.source_ctx.reader.as_local()?;
    let sv = gm
        .catalog
        .stripe_by_loc(gm.stripe_run, gm.stripe_local_idx)
        .ok()?;
    let active_local = gm.active_output_local_cols();
    if active_local.is_empty() && gm.stages.is_empty() {
        return None;
    }

    let fb = gm.filter_feedback.as_deref();
    let stage_sel = |s: &super::GooseFilterStage| {
        fb.and_then(|f| f.observed_pass_rate(s.orig_col))
            .unwrap_or(s.est_selectivity)
    };
    let expected_surviving = if gm.stages.is_empty() {
        gm.num_rows as f64
    } else {
        let prod: f64 = gm.stages.iter().map(stage_sel).product();
        prod * (gm.num_rows as f64)
    };

    let mut target_local_cols: Vec<usize> = Vec::new();
    let mut push_unique = |lc: usize| {
        if !target_local_cols.contains(&lc) {
            target_local_cols.push(lc);
        }
    };
    if gm.stages.is_empty() || expected_surviving >= 1.0 {
        for stage in &gm.stages {
            push_unique(stage.local_col);
        }
        for lc in active_local {
            push_unique(lc);
        }
    } else {
        let mut running = gm.num_rows as f64;
        for stage in &gm.stages {
            push_unique(stage.local_col);
            running *= stage_sel(stage);
            if running < 1.0 {
                break;
            }
        }
    }

    let mut reqs = Vec::with_capacity(target_local_cols.len());
    for lc in target_local_cols {
        let orig_col = *gm.needed_cols.get(lc)?;
        let p = sv.column(orig_col).and_then(|c| c.paged_meta()).ok()?;
        if let Some(contiguous_len) = check_coalesce_whole_col(&p) {
            reqs.push(ColumnRangeReq {
                col_idx: orig_col,
                start: p.data_offset,
                len: contiguous_len,
            });
        }
    }
    (!reqs.is_empty()).then_some((pread.as_ref(), reqs))
}

impl GooseLocalPrefetcher {
    fn reap_prefetched_handle(
        &self,
        handle: Option<Box<dyn Any + Send>>,
    ) -> Result<Option<HashMap<usize, ColumnChunkSlice>>, IoError> {
        let Some(boxed) = handle else {
            return Ok(None);
        };
        let Ok(batch_handle) = boxed.downcast::<UringBatchHandle>() else {
            return Ok(None);
        };
        let mut ring = self.ring.lock();
        match ring.reap_batch(*batch_handle, false) {
            Ok(map) => Ok(Some(map)),
            Err(err) if err.code == goose_ir::ErrorCode::Cancelled => Err(err),
            Err(err) => {
                log::debug!(
                    "Speculative local Goose io_uring prefetch failed ({err}); falling back to on-demand read"
                );
                Ok(None)
            }
        }
    }
}

impl LocalScanPrefetcher for GooseLocalPrefetcher {
    fn prefetch(&mut self, morsel: &IoMorsel, budget_bytes: usize) -> Option<Box<dyn Any + Send>> {
        let gm = morsel.downcast_custom::<GooseMorsel>()?;
        let (pread, reqs) = plan_local_morsel_prefetch(gm)?;
        let first_offset = reqs.iter().map(|r| r.start).min().unwrap_or(0);
        let mut ring = self.ring.lock();
        if !ring.should_use_uring(pread, first_offset) {
            return None;
        }
        let handle = ring.submit_batch(pread, reqs, true, budget_bytes).ok()?;
        Some(Box::new(handle))
    }

    fn open_morsel_cursor(
        &mut self,
        _source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: &mut Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        let prefetched = self.reap_prefetched_handle(handle.take())?;
        open_goose_morsel_cursor(
            morsel,
            prefetched,
            Some(Arc::clone(&self.ring)),
            batch_size,
            max_window_bytes,
        )
    }

    fn read_morsel_streaming(
        &mut self,
        source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
    ) -> Result<(), IoError> {
        let mut handle = handle;
        let Some(mut cursor) =
            self.open_morsel_cursor(source, morsel, &mut handle, batch_size, max_window_bytes)?
        else {
            return source.read_morsel_streaming(morsel, batch_size, max_window_bytes, on_batch);
        };
        while let MorselPoll::Batch(batch) = cursor.poll_next_batch()? {
            if !on_batch(batch)? {
                break;
            }
        }
        Ok(())
    }

    fn discard(&mut self, handle: Box<dyn Any + Send>) {
        if let Ok(batch_handle) = handle.downcast::<UringBatchHandle>() {
            self.ring.lock().discard_batch(*batch_handle);
        }
    }
}
