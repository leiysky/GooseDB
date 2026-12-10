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

use std::any::Any;
use std::fmt;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::Schema;
pub use goose_vector::CustomMorsel;
pub use goose_vector::IoMorsel;
pub use goose_vector::MemoryMorsel;
use goose_vector::RowVector;
pub use goose_vector::ScanPlanStats;
pub use goose_vector::SinkCommitInfo;
pub use goose_vector::SinkDriverWriter;
pub use goose_vector::SinkRuntime;
pub use goose_vector::TableSource;
pub use goose_vector::WireGrantEntry;
pub use goose_vector::WorkerStorageProvider;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::SerializedFileReader;
use roaring::RoaringTreemap;

use crate::object_store::ObjectStore;
use crate::pread::PreadFile;
use crate::prefetch::ObjectStoreScanOptions;
use crate::prefetch::PrefetchMorselTicket;
use crate::runtime_filter::RuntimeFilter;
use crate::IoError;

pub(crate) fn collect_morsel(
    source: &dyn TableSource,
    morsel: &IoMorsel,
    batch_size: usize,
) -> exn::Result<Vec<RowVector>, IoError> {
    let mut batches = Vec::new();
    source.read_morsel_streaming(morsel, batch_size, usize::MAX, &mut |batch| {
        batches.push(batch);
        Ok(true)
    })?;
    Ok(batches)
}

pub(crate) fn emit_window(
    batch: RowVector,
    batch_size: usize,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<bool, IoError> {
    if batch.num_rows <= batch_size {
        return emit(batch);
    }
    for offset in (0..batch.num_rows).step_by(batch_size) {
        if !emit(batch.slice(offset, batch_size.min(batch.num_rows - offset)))? {
            return Ok(false);
        }
    }
    Ok(true)
}

#[derive(Debug, Default)]
struct FilterSample {
    rows_in: u64,
    rows_out: u64,
    eval_ns: u64,
}

#[derive(Debug, Default)]
pub struct ColumnFilterFeedback {
    sample: parking_lot::Mutex<FilterSample>,
    throttled: AtomicBool,
    calls: AtomicU64,
    dict_probes: AtomicU32,
    dict_pruned: AtomicU32,
}

/// Scan-scoped adaptive filter feedback shared across all morsels of one Parquet/Iceberg scan.
///
/// Tracks per-column observed selectivity and evaluation time so subsequent morsels can:
/// 1. Dynamically reorder filter stages by empirical cost per eliminated row;
/// 2. Automatically disable unprojected advisory runtime filters whose observed pass-through rate
///    remains high (`>= 88%` over `>= 131,072` tested rows), avoiding redundant column decode.
#[derive(Debug)]
pub struct AdaptiveFilterFeedback {
    cols: Vec<ColumnFilterFeedback>,
}

impl AdaptiveFilterFeedback {
    /// Minimum observed rows before reordering a stage based on empirical throughput.
    pub const REORDER_WARMUP_ROWS: u64 = 65_536;
    /// Minimum observed rows before disabling an ineffective unprojected advisory runtime filter.
    pub const DISABLE_WARMUP_ROWS: u64 = 131_072;
    /// Dictionary-first probes of a filter column on object storage that rejected no morsel
    /// before later morsels stop issuing a separate dictionary read for it. Each probe is a
    /// synchronous GET ahead of the column chunk read.
    pub const DICT_BAILOUT_PROBES: u32 = 16;

    pub fn new(num_columns: usize) -> Arc<Self> {
        Arc::new(Self {
            cols: (0..num_columns)
                .map(|_| ColumnFilterFeedback::default())
                .collect(),
        })
    }

    #[inline]
    pub fn should_skip_advisory(&self, col_idx: usize) -> bool {
        self.cols.get(col_idx).is_some_and(|c| {
            c.throttled.load(Ordering::Relaxed)
                && c.calls.fetch_add(1, Ordering::Relaxed) % 16 != 15
        })
    }

    /// Records whether a dictionary-first probe of `col_idx` proved that a morsel has no match.
    #[inline]
    pub fn record_dict_probe(&self, col_idx: usize, pruned: bool) {
        if let Some(c) = self.cols.get(col_idx) {
            c.dict_probes.fetch_add(1, Ordering::Relaxed);
            if pruned {
                c.dict_pruned.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Whether dictionary-first probes of `col_idx` have stopped rejecting morsels, so its
    /// dictionary is read together with the rest of the column chunk.
    #[inline]
    pub fn should_skip_dict_first(&self, col_idx: usize) -> bool {
        self.cols.get(col_idx).is_some_and(|c| {
            c.dict_probes.load(Ordering::Relaxed) >= Self::DICT_BAILOUT_PROBES
                && c.dict_pruned.load(Ordering::Relaxed) == 0
        })
    }

    /// Observed pass rate (`rows_out / rows_in`) once warmup rows have been sampled for `col_idx`.
    #[inline]
    pub fn observed_pass_rate(&self, col_idx: usize) -> Option<f64> {
        let c = self.cols.get(col_idx)?;
        let sample = c.sample.lock();
        if sample.rows_in < Self::REORDER_WARMUP_ROWS {
            return None;
        }
        Some((sample.rows_out as f64 / sample.rows_in as f64).clamp(0.0, 1.0))
    }

    #[inline]
    pub fn record(
        &self,
        col_idx: usize,
        rows_in: u64,
        rows_out: u64,
        eval_ns: u64,
        can_disable_advisory: bool,
    ) {
        let Some(c) = self.cols.get(col_idx) else {
            return;
        };
        if rows_in == 0 {
            return;
        }
        let mut sample = c.sample.lock();
        if sample.rows_in >= Self::DISABLE_WARMUP_ROWS {
            sample.rows_in /= 2;
            sample.rows_out /= 2;
            sample.eval_ns /= 2;
        }
        sample.rows_in = sample.rows_in.saturating_add(rows_in);
        sample.rows_out = sample.rows_out.saturating_add(rows_out);
        sample.eval_ns = sample.eval_ns.saturating_add(eval_ns.max(1));
        if can_disable_advisory {
            let throttled = if c.throttled.load(Ordering::Relaxed) {
                rows_out.saturating_mul(100) >= rows_in.saturating_mul(88)
            } else {
                sample.rows_in >= Self::DISABLE_WARMUP_ROWS
                    && sample.rows_out.saturating_mul(100) >= sample.rows_in.saturating_mul(88)
            };
            if c.throttled.swap(throttled, Ordering::Relaxed) != throttled {
                c.calls.store(0, Ordering::Relaxed);
                if !throttled {
                    sample.rows_in = rows_in;
                    sample.rows_out = rows_out;
                    sample.eval_ns = eval_ns.max(1);
                }
            }
        }
    }

    /// Returns empirical nanoseconds spent per eliminated row once warmed up, or `None` while
    /// warming up. Lower scores run earlier.
    #[inline]
    pub fn cost_per_eliminated_ns(&self, col_idx: usize) -> Option<u64> {
        let c = self.cols.get(col_idx)?;
        let sample = c.sample.lock();
        let rows_in = sample.rows_in;
        if rows_in < Self::REORDER_WARMUP_ROWS {
            return None;
        }
        let rows_out = sample.rows_out.min(rows_in);
        let eval_ns = sample.eval_ns.max(1);
        let eliminated = rows_in.saturating_sub(rows_out);
        // Scale by 1024 to preserve sub-nanosecond resolution in integer comparison.
        Some(
            eval_ns
                .saturating_mul(1024)
                .checked_div(eliminated)
                .unwrap_or(u64::MAX / 2),
        )
    }
}

#[derive(Clone)]
pub struct ObjectStoreMorselContext {
    pub file_metadata: Arc<ParquetMetaData>,
    pub file_len: u64,
    pub store: Arc<dyn ObjectStore>,
    pub opts: ObjectStoreScanOptions,
    pub prefetch_ticket: Option<Arc<PrefetchMorselTicket>>,
}

#[derive(Clone)]
pub struct ParquetMorsel {
    pub file_key: Arc<str>,
    pub row_group_idx: usize,
    pub start_row_in_rg: usize,
    pub num_rows: usize,
    pub rg_file_row_offset: u64,
    pub rg_planned_bytes: u64,
    pub rg_rows: usize,
    pub projection: Option<Arc<[usize]>>,
    /// Explicit projection paths by file root ordinal. A path omits the root name.
    /// A projected root with no entry supplies its complete Variant value.
    pub struct_leaf_paths: Option<Arc<std::collections::HashMap<usize, Vec<Vec<String>>>>>,
    pub full_schema: Arc<Schema>,
    pub delete_positions: Option<Arc<RoaringTreemap>>,
    pub cached_reader: Option<Arc<SerializedFileReader<PreadFile>>>,
    pub pread_file: Option<PreadFile>,
    pub runtime_filters: Arc<Vec<RuntimeFilter>>,
    pub scan_filters: Arc<Vec<Expr>>,
    pub filter_feedback: Option<Arc<AdaptiveFilterFeedback>>,
    pub object_store: Option<Box<ObjectStoreMorselContext>>,
}

impl fmt::Debug for ParquetMorsel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParquetMorsel")
            .field("file_key", &self.file_key)
            .field("row_group_idx", &self.row_group_idx)
            .field("start_row_in_rg", &self.start_row_in_rg)
            .field("num_rows", &self.num_rows)
            .field("rg_file_row_offset", &self.rg_file_row_offset)
            .field("projection", &self.projection)
            .field("has_cached_reader", &self.cached_reader.is_some())
            .field("has_object_store", &self.object_store.is_some())
            .field(
                "has_prefetch_ticket",
                &self
                    .object_store
                    .as_ref()
                    .is_some_and(|ctx| ctx.prefetch_ticket.is_some()),
            )
            .field("num_runtime_filters", &self.runtime_filters.len())
            .field("num_scan_filters", &self.scan_filters.len())
            .finish()
    }
}

impl ParquetMorsel {
    pub(crate) fn set_variant_paths(
        &mut self,
        fields: &[(usize, Arc<[Vec<String>]>)],
        outputs: usize,
        inner_at: impl Fn(usize) -> Option<usize>,
    ) {
        let root_at = |output| {
            let inner = inner_at(output)?;
            match &self.projection {
                Some(indices) => indices.get(inner).copied(),
                None => (inner < self.full_schema.len()).then_some(inner),
            }
        };
        let paths = fields
            .iter()
            .filter_map(|(output, paths)| {
                let root = root_at(*output)?;
                // A second output occurrence may consume the complete root.
                (!(0..outputs).any(|other| other != *output && root_at(other) == Some(root)))
                    .then(|| (root, paths.to_vec()))
            })
            .collect::<std::collections::HashMap<_, _>>();
        self.struct_leaf_paths = (!paths.is_empty()).then(|| Arc::new(paths));
    }

    pub(crate) fn projected_range_bytes(
        bytes: u64,
        total_rows: usize,
        start: usize,
        rows: usize,
    ) -> u64 {
        let prefix = |row: usize| {
            u128::from(bytes) * row.min(total_rows) as u128 / total_rows.max(1) as u128
        };
        (prefix(start.saturating_add(rows)) - prefix(start)) as u64
    }

    pub(crate) fn range_bytes(meta: &ParquetMetaData, rg: usize, rows: usize) -> Option<u64> {
        let rg = meta.row_groups().get(rg)?;
        let bytes = u128::try_from(rg.compressed_size()).ok()?;
        let total = u128::try_from(rg.num_rows()).ok()?.max(1);
        u64::try_from((bytes * rows as u128).div_ceil(total)).ok()
    }

    pub(crate) fn integer_bounds(&self, output: usize) -> Option<(i64, i64)> {
        use parquet::basic::SortOrder;
        use parquet::file::reader::FileReader;
        use parquet::file::statistics::Statistics;
        if !self.runtime_filters.is_empty() || !self.scan_filters.is_empty() {
            return None;
        }
        let root = match &self.projection {
            Some(cols) => *cols.get(output)?,
            None => output,
        };
        let field = self.full_schema.fields.get(root)?;
        let meta = match &self.object_store {
            Some(ctx) if ctx.store.supports_local_replay() => ctx.file_metadata.as_ref(),
            Some(_) => return None,
            None => self.cached_reader.as_ref()?.metadata(),
        };
        let rg = meta.row_groups().get(self.row_group_idx)?;
        let column = rg
            .columns()
            .iter()
            .find(|c| c.column_path().parts() == [field.name.as_str()])?;
        if column.column_descr().sort_order() != SortOrder::SIGNED
            || column.column_descr().max_rep_level() != 0
        {
            return None;
        }
        let stats = column.statistics()?;
        if stats.null_count_opt() != Some(0) || !stats.min_is_exact() || !stats.max_is_exact() {
            return None;
        }
        let (lo, hi) = match (&field.data_type, stats) {
            (goose_ir::DataType::Int32, Statistics::Int32(s)) => {
                (i64::from(*s.min_opt()?), i64::from(*s.max_opt()?))
            }
            (goose_ir::DataType::Int64, Statistics::Int64(s)) => (*s.min_opt()?, *s.max_opt()?),
            _ => return None,
        };
        (lo <= hi).then_some((lo, hi))
    }
}

impl CustomMorsel for ParquetMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn project_variant_paths(&mut self, fields: &[(usize, Arc<[Vec<String>]>)]) {
        let outputs = self
            .projection
            .as_deref()
            .map_or(self.full_schema.len(), <[usize]>::len);
        self.set_variant_paths(fields, outputs, Some);
    }

    fn pending_io_signal(&self) -> Option<(Arc<dyn goose_vector::IoWakeSignal>, u64)> {
        if self.object_store.is_none()
            || self.num_rows == 0
            || self
                .runtime_filters
                .iter()
                .any(|filter| matches!(filter.kind, crate::RuntimeFilterKind::Empty))
        {
            return None;
        }
        self.object_store
            .as_ref()
            .and_then(|ctx| ctx.prefetch_ticket.as_ref())
            .and_then(|ticket| ticket.pending_io_signal())
    }

    fn waiting_for_io(&self) -> bool {
        self.pending_io_signal().is_some()
    }

    fn io_state(&self) -> goose_vector::MorselIoState {
        match self.pending_io_signal() {
            Some(sig) => goose_vector::MorselIoState::Pending(Some(sig)),
            None => goose_vector::MorselIoState::Ready,
        }
    }

    fn estimated_rows(&self) -> usize {
        self.num_rows
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        Some(Self::projected_range_bytes(
            self.rg_planned_bytes,
            self.rg_rows,
            self.start_row_in_rg,
            self.num_rows,
        ))
    }

    fn estimated_storage_bytes(&self) -> Option<u64> {
        use parquet::file::reader::FileReader;
        let meta = self
            .object_store
            .as_ref()
            .map(|o| o.file_metadata.as_ref())
            .or_else(|| self.cached_reader.as_ref().map(|r| r.metadata()))?;
        Self::range_bytes(meta, self.row_group_idx, self.num_rows)
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.file_key)
    }

    fn locality_offset(&self) -> u64 {
        self.start_row_in_rg as u64
    }

    fn locality_sub_id(&self) -> u64 {
        self.row_group_idx as u64
    }
}

/// Returns the storage format of a known source or `external` for custom sources.
pub fn source_format_name(source: &dyn TableSource) -> &'static str {
    let source = source.as_any();
    if source.is::<crate::IcebergTableSource>() {
        "iceberg"
    } else if source.is::<crate::GooseTableSource>() {
        "goose"
    } else if source.is::<crate::ParquetTableSource>() {
        "parquet"
    } else if let Some(text) = source.downcast_ref::<crate::TextTableSource>() {
        match text.format() {
            crate::TextFormat::Csv => "csv",
            crate::TextFormat::Tsv => "tsv",
            crate::TextFormat::Jsonl => "jsonl",
        }
    } else if source.is::<crate::MemoryTableSource>() {
        "memory"
    } else if source.is::<crate::SampleTableSource>() || source.is::<crate::SampleMetadataSource>()
    {
        "sample"
    } else {
        "external"
    }
}

/// Returns partition columns when the storage format provides them.
pub fn source_partition_columns(source: &dyn TableSource) -> Vec<String> {
    let source = source.as_any();
    if let Some(ice) = source.downcast_ref::<crate::IcebergTableSource>() {
        ice.partition_columns()
    } else if let Some(parquet) = source.downcast_ref::<crate::ParquetTableSource>() {
        parquet.partition_columns()
    } else if let Some(text) = source.downcast_ref::<crate::TextTableSource>() {
        text.partition_columns()
    } else {
        Vec::new()
    }
}
