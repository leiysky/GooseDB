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

mod prefetch;
mod read;
mod stats;
mod table_source;

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;

use bytes::Bytes;
use exn::Result;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::CustomMorsel;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use serde::Deserialize;
use serde::Serialize;

#[cfg(test)]
pub(super) use self::prefetch::check_coalesce_whole_col;
#[cfg(test)]
pub(super) use self::prefetch::slice_coalesced_paged_col;
use super::catalog;
use super::catalog::CatalogView;
use super::catalog::MergedColumnSummary;
use super::catalog::StripeRun;
use super::catalog::VerifiedSegment;
use super::fsst::FsstTable;
use super::paged::PageDecodeScratch;
use super::paged::PageIndex;
use super::paged::V2StripeDecomp;
use super::root::LocationReader;
use super::schema;
use super::stripe::ColumnChunkMeta;
use super::stripe::READ_BATCH_ROWS;
use super::write::GooseWriteOptions;
use crate::credentials::StorageCredentials;
use crate::parquet_decoder::EarlyPredicate;
use crate::prefetch::ObjectStoreScanOptions;
use crate::prefetch::PrefetchMorselTicket;
use crate::stats::can_prune_with_filters;
use crate::IoError;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct GooseStageScan {
    location: String,
    table_name: String,
    data_end: u64,
    pre_pruned: usize,
    catalog_fb: Vec<u8>,
}

/// Observed runtime page-pruning and I/O counters for a `GooseTableSource`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GooseScanMetrics {
    pub total_pages: u64,
    pub pruned_pages: u64,
    pub bytes_read: u64,
}

#[derive(Default)]
pub(super) struct GooseScanCounters {
    total_pages: AtomicU64,
    pruned_pages: AtomicU64,
    bytes_read: AtomicU64,
}

impl GooseScanCounters {
    fn snapshot(&self) -> GooseScanMetrics {
        GooseScanMetrics {
            total_pages: self.total_pages.load(Ordering::Relaxed),
            pruned_pages: self.pruned_pages.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct CachedNdv {
    including_null: goose_ir::stats::Estimate<u64>,
    non_null: goose_ir::stats::Estimate<u64>,
}

/// Cached per-column monotonic stripe bounds for O(log S) binary-search stripe pruning on
/// ordered integer, date, timestamp, and decimal columns.
pub(super) struct SortedStripeBounds {
    mins: Vec<i128>,
    maxs: Vec<i128>,
    prefix_pages: Vec<u64>,
}

#[inline]
fn scalar_to_ordered_i128(v: &goose_ir::ScalarValue) -> Option<i128> {
    use goose_ir::ScalarValue;
    match v {
        ScalarValue::Int8(n) => Some(i128::from(*n)),
        ScalarValue::Int16(n) => Some(i128::from(*n)),
        ScalarValue::Int32(n) | ScalarValue::Date32(n) => Some(i128::from(*n)),
        ScalarValue::Int64(n) | ScalarValue::TimestampMicros(n) => Some(i128::from(*n)),
        ScalarValue::UInt8(n) => Some(i128::from(*n)),
        ScalarValue::UInt16(n) => Some(i128::from(*n)),
        ScalarValue::UInt32(n) => Some(i128::from(*n)),
        ScalarValue::UInt64(n) => Some(i128::from(*n)),
        ScalarValue::Decimal128(n, _, _) => Some(*n),
        _ => None,
    }
}

/// Extracts a sound conjunctive `[lo, hi]` `i128` range from `EarlyPredicate`s matching `col_type`.
/// Returns `Some((Some(lo), Some(hi)))` with `lo > hi` if the predicates are unsatisfiable, or
/// `None` if no supported range/equality/in-set predicate is present.
fn extract_ordered_i128_bounds(
    preds: &[EarlyPredicate],
    col_type: &goose_ir::DataType,
) -> Option<(Option<i128>, Option<i128>)> {
    use goose_ir::BinaryOp;
    let mut lo: Option<i128> = None;
    let mut hi: Option<i128> = None;
    let mut any = false;
    for p in preds {
        match p {
            EarlyPredicate::Cmp { op, lit } if lit.data_type() == *col_type => {
                let Some(v) = scalar_to_ordered_i128(lit) else {
                    continue;
                };
                match op {
                    BinaryOp::Eq => {
                        lo = Some(lo.map_or(v, |cur| cur.max(v)));
                        hi = Some(hi.map_or(v, |cur| cur.min(v)));
                        any = true;
                    }
                    BinaryOp::GtEq => {
                        lo = Some(lo.map_or(v, |cur| cur.max(v)));
                        any = true;
                    }
                    BinaryOp::Gt => {
                        if v == i128::MAX {
                            return Some((Some(1), Some(0)));
                        }
                        let b = v + 1;
                        lo = Some(lo.map_or(b, |cur| cur.max(b)));
                        any = true;
                    }
                    BinaryOp::LtEq => {
                        hi = Some(hi.map_or(v, |cur| cur.min(v)));
                        any = true;
                    }
                    BinaryOp::Lt => {
                        if v == i128::MIN {
                            return Some((Some(1), Some(0)));
                        }
                        let b = v - 1;
                        hi = Some(hi.map_or(b, |cur| cur.min(b)));
                        any = true;
                    }
                    _ => {}
                }
            }
            EarlyPredicate::Between { low, high }
                if low.data_type() == *col_type && high.data_type() == *col_type =>
            {
                if let (Some(l), Some(h)) =
                    (scalar_to_ordered_i128(low), scalar_to_ordered_i128(high))
                {
                    lo = Some(lo.map_or(l, |cur| cur.max(l)));
                    hi = Some(hi.map_or(h, |cur| cur.min(h)));
                    any = true;
                }
            }
            EarlyPredicate::InSet(vals) if !vals.is_empty() => {
                let mut set_min: Option<i128> = None;
                let mut set_max: Option<i128> = None;
                let mut all_ok = true;
                for v in vals {
                    if v.data_type() != *col_type {
                        all_ok = false;
                        break;
                    }
                    let Some(n) = scalar_to_ordered_i128(v) else {
                        all_ok = false;
                        break;
                    };
                    set_min = Some(set_min.map_or(n, |cur| cur.min(n)));
                    set_max = Some(set_max.map_or(n, |cur| cur.max(n)));
                }
                if all_ok {
                    if let (Some(l), Some(h)) = (set_min, set_max) {
                        lo = Some(lo.map_or(l, |cur| cur.max(l)));
                        hi = Some(hi.map_or(h, |cur| cur.min(h)));
                        any = true;
                    }
                }
            }
            _ => {}
        }
    }
    any.then_some((lo, hi))
}

/// Native table scan over a committed local or remote zero-copy FlatBuffers catalog snapshot.
pub struct GooseTableSource {
    pub(super) name: String,
    pub(super) table_name: String,
    pub(super) location: String,
    pub(super) data_end: u64,
    pub(super) pre_pruned: usize,
    pub(super) schema: Schema,
    pub(super) catalog: Arc<CatalogView>,
    pub(super) write_options: GooseWriteOptions,
    pub(super) scan_options: ObjectStoreScanOptions,
    pub(super) reader: LocationReader,
    pub(super) credentials: StorageCredentials,
    pub(super) scan_metrics: Arc<GooseScanCounters>,
    pub(super) stats_cache: Vec<OnceLock<Option<goose_ir::ColumnStatistics>>>,
    pub(super) ndv_cache: Vec<OnceLock<Option<CachedNdv>>>,
    pub(super) sorted_bounds_cache: Vec<OnceLock<Option<SortedStripeBounds>>>,
    pub(super) scratch_pool: parking_lot::Mutex<Vec<(PageDecodeScratch, V2StripeDecomp)>>,
}

/// Immutable per-column stripe metadata (`PGI1` page index, dictionary, FSST table, and raw
/// Zstd dictionary bytes) shared across sub-stripe morsels of the same split stripe so each
/// split stripe reads and decodes its metadata exactly once.
pub(super) struct SharedColMeta {
    index: PageIndex,
    pub(super) dict: Option<Arc<goose_vector::Vector>>,
    fsst: Option<Arc<FsstTable>>,
    raw_zdict: Option<Bytes>,
    narrow_decimal_i64: bool,
    /// Optional whole-column data slice prefetched once on unfiltered sub-stripe scans so all
    /// morsels of a split stripe share a single coalesced I/O without per-morsel syscalls.
    pub(super) prefetched_data: Option<Bytes>,
}

pub(super) struct SharedStripeMeta {
    pub(super) cols: parking_lot::Mutex<Vec<Option<Arc<SharedColMeta>>>>,
    pub(super) remaining_morsels: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Debug for SharedStripeMeta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedStripeMeta").finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(super) struct GooseMorsel {
    location: String,
    catalog: Arc<CatalogView>,
    stripe_run: StripeRun,
    stripe_local_idx: usize,
    stripe_id: u64,
    /// Full row count of the backing stripe (used for page-index validation).
    num_rows: usize,
    /// Estimated rows owned by this morsel (equal to `num_rows` unless split by `page_range`).
    estimated_rows: usize,
    /// Optional sub-stripe `[start_page, end_page)` range for page-level parallel morsel
    /// splitting.
    page_range: Option<(usize, usize)>,
    /// Shared per-stripe column metadata cache for sub-stripe morsels of a split stripe.
    pub(super) shared_meta: Option<Arc<SharedStripeMeta>>,
    /// Ensures `shared_meta.remaining_morsels` is decremented at most once across eager release
    /// and `Drop` (preventing leaks on `LIMIT` or cancellation).
    shared_released: AtomicBool,
    /// Optional cross-stripe async prefetch ticket on remote object-store scans.
    prefetch: Option<Arc<PrefetchMorselTicket>>,
    estimated_bytes: u64,
    needed_cols: Vec<usize>,
    schema: Arc<Schema>,
    pub(super) predicates: Vec<(usize, Vec<EarlyPredicate>)>,
    projection: Vec<usize>,
    output_schema: Arc<Schema>,
}

impl GooseMorsel {
    fn release_shared_meta(&self) {
        if self.shared_released.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(shared) = &self.shared_meta {
            let mut cur = shared.remaining_morsels.load(Ordering::Acquire);
            while cur > 0 {
                match shared.remaining_morsels.compare_exchange_weak(
                    cur,
                    cur - 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        if cur == 1 {
                            shared.cols.lock().fill(None);
                        }
                        break;
                    }
                    Err(next) => cur = next,
                }
            }
        }
    }

    fn release_resources(&self) {
        if let Some(ticket) = &self.prefetch {
            ticket.release();
        }
        self.release_shared_meta();
    }
}

impl Drop for GooseMorsel {
    fn drop(&mut self) {
        self.release_resources();
    }
}

impl CustomMorsel for GooseMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn estimated_rows(&self) -> usize {
        self.estimated_rows
    }
    fn estimated_storage_bytes(&self) -> Option<u64> {
        Some(self.estimated_bytes)
    }
    fn pending_io_signal(&self) -> Option<(Arc<dyn goose_vector::IoWakeSignal>, u64)> {
        self.prefetch
            .as_deref()
            .and_then(PrefetchMorselTicket::pending_io_signal)
    }

    fn waiting_for_io(&self) -> bool {
        self.prefetch
            .as_deref()
            .is_some_and(PrefetchMorselTicket::waiting_for_io)
    }

    fn io_state(&self) -> goose_vector::MorselIoState {
        match self.pending_io_signal() {
            Some(sig) => goose_vector::MorselIoState::Pending(Some(sig)),
            None => goose_vector::MorselIoState::Ready,
        }
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.location)
    }
    fn locality_sub_id(&self) -> u64 {
        self.stripe_id
    }
}

impl GooseTableSource {
    /// The settings persisted for future appends and compaction.
    pub fn write_options(&self) -> &GooseWriteOptions {
        &self.write_options
    }

    /// Configures remote object-store async prefetch concurrency, lookahead window, and byte cap.
    pub fn with_scan_options(mut self, scan_options: ObjectStoreScanOptions) -> Self {
        self.scan_options = scan_options;
        self
    }

    /// Returns the active remote object-store scan options.
    pub fn scan_options(&self) -> &ObjectStoreScanOptions {
        &self.scan_options
    }

    fn coalesce_gap(&self, split_morsel: bool) -> u64 {
        match self.reader {
            LocationReader::Remote(_) => self.scan_options.coalesce.max_gap_bytes as u64,
            LocationReader::Local(_) => {
                if split_morsel {
                    0
                } else {
                    64 << 10
                }
            }
        }
    }

    /// Cumulative page-pruning and bytes-read counters observed during scans on this source.
    pub fn scan_metrics(&self) -> GooseScanMetrics {
        self.scan_metrics.snapshot()
    }

    fn table_view(&self) -> Result<catalog::TableView<'_>, IoError> {
        self.catalog.table(&self.table_name).ok_or_else(|| {
            IoError::table_not_found(format!("Goose table '{}' does not exist", self.table_name))
                .into()
        })
    }

    pub(crate) fn from_stage(
        name: &str,
        schema: &Schema,
        scan: GooseStageScan,
        credentials: StorageCredentials,
    ) -> Result<Self, IoError> {
        let (reader, len) = LocationReader::open(&scan.location, credentials.clone())?;
        if len.is_some_and(|len| scan.data_end > len) {
            exn::bail!(IoError::data_corruption(
                "Goose stage exceeds database length"
            ));
        }
        let seg = VerifiedSegment::new(Bytes::from(scan.catalog_fb))?;
        let fb_tables = seg
            .root()
            .tables()
            .ok_or_else(|| IoError::data_corruption("Missing table in Goose stage catalog"))?;
        if fb_tables.len() != 1 {
            exn::bail!(IoError::data_corruption(
                "Expected exactly one table in Goose stage catalog"
            ));
        }
        let fb_table = fb_tables.get(0);
        let parsed_schema = schema::GooseSchema::from_fb(fb_table.schema())?;
        let ir_schema = Arc::new(parsed_schema.to_ir()?);
        if !ir_schema.same_layout(schema) {
            exn::bail!(IoError::data_corruption(
                "Goose stage catalog schema does not match planned schema"
            ));
        }
        let (stripe_count, stripe_rows) = match fb_table.stripes() {
            Some(batch) => catalog::validate_stripe_batch(batch, ir_schema.len())?,
            None => (0, 0),
        };
        if stripe_rows != fb_table.total_rows() {
            exn::bail!(IoError::data_corruption(
                "Goose stage catalog row count does not match its stripes"
            ));
        }
        let loc = catalog::TableLocation {
            name: scan.table_name.clone(),
            schema: parsed_schema,
            ir_schema,
            options: GooseWriteOptions::default(),
            metadata: BTreeMap::new(),
            sort_keys: Vec::new(),
            next_stripe_id: fb_table.next_stripe_id(),
            total_rows: fb_table.total_rows(),
            total_storage_bytes: fb_table.total_storage_bytes(),
            column_summaries: vec![MergedColumnSummary::default(); schema.len()],
            stripe_runs: if stripe_count > 0 {
                vec![StripeRun {
                    seg_idx: 0,
                    container_idx: 0,
                    is_delta_op: false,
                    count: stripe_count,
                    committed_end: scan.data_end,
                }]
            } else {
                Vec::new()
            },
            total_stripes: stripe_count,
        };
        let mut tables = BTreeMap::new();
        tables.insert(scan.table_name.clone(), loc);
        let catalog = Arc::new(CatalogView {
            segments: vec![seg],
            file_metadata: BTreeMap::new(),
            tables,
        });
        let tv = catalog.table(&scan.table_name).unwrap();
        for i in 0..tv.num_stripes() {
            tv.stripe(i)?.validate_for_schema(schema)?;
        }
        let col_count = schema.len();
        Ok(Self {
            name: name.to_owned(),
            table_name: scan.table_name,
            location: scan.location,
            data_end: scan.data_end,
            pre_pruned: scan.pre_pruned,
            schema: schema.clone(),
            catalog,
            write_options: GooseWriteOptions::default(),
            scan_options: ObjectStoreScanOptions::default(),
            reader,
            credentials,
            scan_metrics: Arc::new(GooseScanCounters::default()),
            stats_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            ndv_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            sorted_bounds_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            scratch_pool: parking_lot::Mutex::new(Vec::new()),
        })
    }

    fn prune(&self, stripe: catalog::StripeView<'_>, filters: &[Expr]) -> Result<bool, IoError> {
        if filters.is_empty() {
            return Ok(false);
        }
        let mut stats = Vec::with_capacity(self.schema.len());
        for i in 0..self.schema.len() {
            stats.push(Some(
                stripe.column(i)?.stats(&self.schema.field(i).data_type)?,
            ));
        }
        Ok(can_prune_with_filters(filters, &self.schema, &stats))
    }

    pub(super) fn morsel_columns(&self, gm: &GooseMorsel) -> Result<Vec<ColumnChunkMeta>, IoError> {
        let sv = gm
            .catalog
            .stripe_by_loc(gm.stripe_run, gm.stripe_local_idx)?;
        let mut cols = Vec::with_capacity(gm.needed_cols.len());
        for (local_i, &stripe_col_i) in gm.needed_cols.iter().enumerate() {
            let cv = sv.column(stripe_col_i)?;
            cv.validate_for_field(gm.schema.field(local_i))?;
            cols.push(cv.to_owned_meta()?);
        }
        Ok(cols)
    }

    pub(super) fn read_stripe(
        &self,
        morsel: &IoMorsel,
        max_window_bytes: usize,
    ) -> Result<RowVector, IoError> {
        let gm = morsel
            .downcast_custom::<GooseMorsel>()
            .ok_or_else(|| IoError::data_corruption("Expected a Goose morsel"))?;
        let columns = self.morsel_columns(gm)?;
        let mut batches = Vec::new();
        self.read_v2_stripe_streaming(gm, &columns, READ_BATCH_ROWS, max_window_bytes, &mut |b| {
            batches.push(b);
            Ok(true)
        })?;
        if batches.len() <= 1 {
            return Ok(batches
                .pop()
                .unwrap_or_else(|| RowVector::empty(gm.output_schema.clone())));
        }
        RowVector::concat(gm.output_schema.clone(), &batches).map_err(IoError::from_vector)
    }
}
