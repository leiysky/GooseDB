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

use std::cmp::Ordering;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use parking_lot::Mutex;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::index_reader::decode_column_index;
use parquet::file::page_index::index_reader::decode_offset_index;
use parquet::file::reader::ChunkReader;

use super::CachedParquetFile;
use crate::CacheHint;
use crate::error::IoError;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::object_store::JoinAllResults;
use crate::object_store::ObjectStore;
use crate::object_store::plan_coalesced_spans;
use crate::object_store::reassemble_span_into_outputs;
use crate::object_store::run_io;
use crate::object_store::validate_range_batch;
use crate::parquet_decoder::EarlyPredicate;
use crate::pread::ColumnChunkSlice;
use crate::runtime_filter::RuntimeFilterKind;

#[derive(Debug, Default)]
pub(crate) struct PageIndexCache {
    groups: Mutex<HashMap<usize, Arc<Mutex<CachedIndexes>>>>,
}

#[derive(Debug, Default)]
struct CachedIndexes {
    bounds: HashMap<usize, Option<ColumnIndexMetaData>>,
    data_pages: HashMap<usize, Option<Arc<[IndexedPage]>>>,
}

#[derive(Debug)]
pub(crate) struct IndexedPage {
    pub(crate) rows: Range<usize>,
    pub(crate) bytes: ByteRange,
}

#[derive(Debug)]
pub(crate) struct PageScanPlan {
    pub(crate) rows: Vec<Range<usize>>,
    pub(crate) columns: HashMap<usize, Arc<[IndexedPage]>>,
}

impl PageScanPlan {
    /// Retain complete page runs as candidates. Exact filtering still runs on the candidate rows.
    pub(crate) fn candidates(&self, morsel: Range<usize>) -> Option<Vec<u32>> {
        if morsel.len() > u32::MAX as usize {
            return None;
        }
        let start = morsel.start;
        let clipped = intersect(&self.rows, std::slice::from_ref(&morsel));
        if clipped.as_slice() == [morsel] {
            return None;
        }
        Some(
            clipped
                .into_iter()
                .flatten()
                .map(|row| (row - start) as u32)
                .collect(),
        )
    }

    pub(crate) fn intersects(&self, morsel: Range<usize>) -> bool {
        let first = self.rows.partition_point(|rows| rows.end <= morsel.start);
        self.rows
            .get(first)
            .is_some_and(|rows| rows.start < morsel.end)
    }
    pub(super) fn plan_sparse_column(
        &self,
        col: usize,
        meta: &ColumnChunkMetaData,
        morsel: Range<usize>,
        active: Option<&[u32]>,
        file_len: u64,
    ) -> Option<(Vec<ByteRange>, Vec<Range<usize>>)> {
        if morsel.len() > u32::MAX as usize {
            return None;
        }
        let pages = self.columns.get(&col)?;
        let mut rows = Vec::new();
        let mut ranges = Vec::new();
        let start = morsel.start;
        if meta.dictionary_page_offset().is_some() {
            let dict = dictionary_bytes(meta, file_len)?;
            ranges.push(dict);
        }
        let first = pages.partition_point(|page| page.rows.end <= morsel.start);
        for page in &pages[first..] {
            if page.rows.start >= morsel.end {
                break;
            }
            if let Some(active) = active {
                let lower = page.rows.start.saturating_sub(start) as u32;
                let row = active.partition_point(|&r| r < lower);
                if active
                    .get(row)
                    .is_none_or(|&row| start + row as usize >= page.rows.end)
                {
                    continue;
                }
            }
            ranges.push(page.bytes);
            rows.push(page.rows.clone());
        }
        if rows.is_empty() || rows.len() == pages.len() {
            return None;
        }
        Some((ranges, rows))
    }

    pub(super) fn read_column(
        &self,
        col: usize,
        meta: &ColumnChunkMetaData,
        morsel: Range<usize>,
        active: Option<&[u32]>,
        file_len: u64,
        load: impl FnOnce(&[ByteRange]) -> exn::Result<Bytes, IoError>,
    ) -> exn::Result<Option<ColumnChunkSlice>, IoError> {
        let Some((ranges, rows)) = self.plan_sparse_column(col, meta, morsel, active, file_len)
        else {
            return Ok(None);
        };
        let data = load(&ranges)?;
        Ok(Some(
            ColumnChunkSlice::from_bytes(data, 0, file_len).with_indexed_rows(rows),
        ))
    }
}

pub(crate) struct IndexFile<'a> {
    pub key: &'a str,
    pub file_size: u64,
    pub metadata: &'a parquet::file::metadata::ParquetMetaData,
    pub file_schema: &'a Schema,
    pub pread: Option<&'a crate::pread::PreadFile>,
    pub tail_bytes: Option<&'a Bytes>,
}

impl<'a> From<&'a CachedParquetFile> for IndexFile<'a> {
    fn from(file: &'a CachedParquetFile) -> Self {
        Self {
            key: &file.key,
            file_size: file.file_size,
            metadata: &file.metadata,
            file_schema: &file.file_schema,
            pread: file.pread.as_ref(),
            tail_bytes: file.tail_bytes.as_ref(),
        }
    }
}

/// Number of probed row groups in which a predicate column's page index rejected no
/// page before an object-store scan stops reading that column's page index. Each
/// probe is a synchronous metadata GET, so a column whose values are spread across
/// every page would otherwise cost one round trip per surviving row group.
pub(super) const ADAPTIVE_BAILOUT_PROBES: usize = 16;

#[derive(Debug, Default, Clone, Copy)]
struct ColumnPageProbe {
    probes: usize,
    pruned: usize,
}

/// Per-scan adaptive state tracking whether page-index reads prune pages for each
/// predicate column.
#[derive(Debug, Default)]
pub(super) struct PageIndexProbeState {
    columns: Vec<(usize, ColumnPageProbe)>,
}

impl PageIndexProbeState {
    pub(super) fn is_disabled(&self, col_idx: usize) -> bool {
        self.columns.iter().any(|&(col, st)| {
            col == col_idx && st.probes >= ADAPTIVE_BAILOUT_PROBES && st.pruned == 0
        })
    }

    pub(super) fn record(&mut self, col_idx: usize, pruned_any_page: bool) {
        let index = match self.columns.iter().position(|(col, _)| *col == col_idx) {
            Some(index) => index,
            None => {
                self.columns.push((col_idx, ColumnPageProbe::default()));
                self.columns.len() - 1
            }
        };
        let st = &mut self.columns[index].1;
        st.probes += 1;
        st.pruned += usize::from(pruned_any_page);
    }
}

impl PageIndexCache {
    pub(crate) fn plan(
        &self,
        file: &IndexFile<'_>,
        rg_idx: usize,
        projection: &[usize],
        predicates: Option<&[(usize, Vec<EarlyPredicate>)]>,
        store: Option<&Arc<dyn ObjectStore>>,
        coalesce: CoalesceOptions,
    ) -> exn::Result<Option<Arc<PageScanPlan>>, IoError> {
        self.plan_probed(file, rg_idx, projection, predicates, store, coalesce, None)
    }

    /// Plans candidate pages for one row group. The column indexes of the predicate
    /// columns are read first; offset indexes are read only when a column index
    /// rejects at least one page. `probe` skips predicate columns whose page index
    /// has stopped pruning and records the outcome for the rest.
    #[expect(
        clippy::too_many_arguments,
        reason = "Page planning threads file metadata, I/O options, and the scan's probe state"
    )]
    pub(super) fn plan_probed(
        &self,
        file: &IndexFile<'_>,
        rg_idx: usize,
        projection: &[usize],
        predicates: Option<&[(usize, Vec<EarlyPredicate>)]>,
        store: Option<&Arc<dyn ObjectStore>>,
        coalesce: CoalesceOptions,
        mut probe: Option<&mut PageIndexProbeState>,
    ) -> exn::Result<Option<Arc<PageScanPlan>>, IoError> {
        let rg = file.metadata.row_group(rg_idx);
        let num_rows = super::row_group_rows(rg)?;
        let only_offsets = predicates.is_none();
        let predicates = predicates
            .unwrap_or_default()
            .iter()
            .filter(|(col, _)| !probe.as_deref().is_some_and(|p| p.is_disabled(*col)))
            .collect::<Vec<_>>();
        if num_rows == 0 || !only_offsets && predicates.is_empty() {
            return Ok(None);
        }
        let cache = self.groups.lock().entry(rg_idx).or_default().clone();
        let mut cache = cache.lock();

        let mut page_masks = Vec::new();
        if !only_offsets {
            let requests = predicates
                .iter()
                .filter(|(col, _)| !cache.bounds.contains_key(col))
                .filter_map(|&&(col, _)| {
                    let range = rg.column(col).column_index_range()?;
                    Some((col, checked_range(range, file.file_size)?))
                })
                .collect::<Vec<_>>();
            let ranges = requests.iter().map(|&(_, range)| range).collect::<Vec<_>>();
            let buffers = read_metadata_ranges(file, store, &ranges, coalesce)?;
            for ((col, _), bytes) in requests.into_iter().zip(buffers) {
                let meta = rg.column(col);
                let order = file.metadata.file_metadata().column_order(col);
                let decoded =
                    super::metadata::is_column_order_compatible(order, meta.column_descr())
                        .then(|| decode_column_index(&bytes, meta.column_type()).ok())
                        .flatten()
                        .filter(|idx| {
                            idx.nan_counts().is_none_or(|nc| {
                                nc.len() as u64 == idx.num_pages() && nc.iter().all(|&c| c >= 0)
                            })
                        });
                cache.bounds.insert(col, decoded);
            }
            for &&(col, ref tests) in &predicates {
                let mask = cache
                    .bounds
                    .get(&col)
                    .and_then(Option::as_ref)
                    .map(|bounds| {
                        let descr = rg.column(col).column_descr();
                        let tp = &file.file_schema.field(col).data_type;
                        (0..bounds.num_pages() as usize)
                            .map(|idx| page_matches(bounds, idx, descr, tp, tests))
                            .collect::<Vec<_>>()
                    });
                let pruned = mask.as_ref().is_some_and(|mask| mask.contains(&false));
                if let Some(probe) = probe.as_deref_mut() {
                    probe.record(col, pruned);
                }
                if pruned {
                    page_masks.extend(mask.map(|mask| (col, mask)));
                }
            }
            // Every page may match, so the offset index cannot narrow the scan.
            if page_masks.is_empty() {
                return Ok(None);
            }
        }

        let mut columns = projection.to_vec();
        columns.extend(predicates.iter().map(|(col, _)| *col));
        columns.sort_unstable();
        columns.dedup();
        let requests = columns
            .iter()
            .filter(|col| !cache.data_pages.contains_key(col))
            .filter_map(|&col| {
                let range = rg.column(col).offset_index_range()?;
                Some((col, checked_range(range, file.file_size)?))
            })
            .collect::<Vec<_>>();
        let ranges = requests.iter().map(|&(_, range)| range).collect::<Vec<_>>();
        let buffers = read_metadata_ranges(file, store, &ranges, coalesce)?;
        for ((col, _), bytes) in requests.into_iter().zip(buffers) {
            let decoded = decode_offset_index(&bytes).ok().and_then(|idx| {
                indexed_pages(
                    rg.column(col),
                    idx.page_locations(),
                    num_rows,
                    file.file_size,
                )
            });
            cache.data_pages.insert(col, decoded);
        }

        let rows = candidate_ranges(&cache, &page_masks, num_rows);
        if !only_offsets && rows.len() == 1 && rows[0] == (0..num_rows) {
            return Ok(None);
        }
        let columns = columns
            .into_iter()
            .filter_map(|index| {
                cache
                    .data_pages
                    .get(&index)?
                    .as_ref()
                    .filter(|pages| pages.len() > 1)
                    .map(|pages| (index, Arc::clone(pages)))
            })
            .collect::<HashMap<_, _>>();
        Ok(Some(Arc::new(PageScanPlan { rows, columns })))
    }
}

fn checked_range(range: Range<u64>, file_len: u64) -> Option<ByteRange> {
    if range.start >= range.end || range.end > file_len {
        return None;
    }
    Some(ByteRange::new(
        range.start,
        usize::try_from(range.end - range.start).ok()?,
    ))
}

pub(super) fn dictionary_bytes(meta: &ColumnChunkMetaData, file_len: u64) -> Option<ByteRange> {
    let start = u64::try_from(meta.dictionary_page_offset()?).ok()?;
    let end = u64::try_from(meta.data_page_offset()).ok()?;
    checked_range(start..end, file_len)
}

pub(super) fn read_metadata_ranges(
    file: &IndexFile<'_>,
    store: Option<&Arc<dyn ObjectStore>>,
    ranges: &[ByteRange],
    coalesce: CoalesceOptions,
) -> exn::Result<Vec<Bytes>, IoError> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let mut output = vec![Bytes::new(); ranges.len()];
    let mut missing = Vec::new();
    for (index, &range) in ranges.iter().enumerate() {
        let tail_bytes = file.tail_bytes.and_then(|tail| {
            let tail_start = file.file_size - tail.len() as u64;
            let start = usize::try_from(range.start.checked_sub(tail_start)?).ok()?;
            let end = start.checked_add(range.len)?;
            (end <= tail.len()).then(|| tail.slice(start..end))
        });
        if let Some(bytes) = tail_bytes {
            output[index] = bytes;
        } else {
            missing.push((index, range));
        }
    }
    let indexed_ranges = missing.iter().map(|(_, range)| *range).collect::<Vec<_>>();
    let buffers = if let Some(store) = store {
        let store = Arc::clone(store);
        let key = file.key.to_owned();
        let ranges_for_io = indexed_ranges.clone();
        run_io(
            async move { read_ranges_hot(store.as_ref(), &key, &ranges_for_io, coalesce).await },
        )?
    } else {
        let pread = file
            .pread
            .as_ref()
            .ok_or_else(|| IoError::internal("Missing Parquet file reader"))?;
        indexed_ranges
            .iter()
            .map(|range| {
                pread
                    .get_bytes(range.start, range.len)
                    .map_err(|err| crate::object_store::parquet_error_to_io(err).into())
            })
            .collect::<exn::Result<Vec<_>, IoError>>()?
    };
    validate_range_batch(&indexed_ranges, &buffers)?;
    for ((index, _), bytes) in missing.into_iter().zip(buffers) {
        output[index] = bytes;
    }
    Ok(output)
}

async fn read_ranges_hot(
    store: &dyn ObjectStore,
    key: &str,
    ranges: &[ByteRange],
    options: CoalesceOptions,
) -> exn::Result<Vec<Bytes>, IoError> {
    let (spans, _, _) = plan_coalesced_spans(ranges, options)?;
    let requests = spans
        .iter()
        .map(|span| {
            store.get_with_hint(
                key,
                span.start,
                (span.end - span.start) as usize,
                CacheHint::HotMetadata,
            )
        })
        .collect();
    let buffers = JoinAllResults::new(requests).await?;
    let mut output = vec![Bytes::new(); ranges.len()];
    for (span, bytes) in spans.iter().zip(buffers) {
        crate::object_store::validate_range_len(
            ByteRange::new(span.start, (span.end - span.start) as usize),
            bytes.len(),
        )?;
        reassemble_span_into_outputs(span, &[(span.start, bytes)], &mut output)?;
    }
    Ok(output)
}

fn indexed_pages(
    column: &ColumnChunkMetaData,
    locations: &[parquet::file::page_index::offset_index::PageLocation],
    rows: usize,
    file_len: u64,
) -> Option<Arc<[IndexedPage]>> {
    if locations.first()?.first_row_index != 0 || locations[0].offset != column.data_page_offset() {
        return None;
    }
    let chunk_start = if column.dictionary_page_offset().is_some() {
        dictionary_bytes(column, file_len)?.start
    } else {
        u64::try_from(column.data_page_offset()).ok()?
    };
    let chunk_len = u64::try_from(column.compressed_size()).ok()?;
    let chunk_end = chunk_start.checked_add(chunk_len)?.min(file_len);
    let mut result = Vec::with_capacity(locations.len());
    let mut prev_end = chunk_start;
    for (index, location) in locations.iter().enumerate() {
        let row_start = usize::try_from(location.first_row_index).ok()?;
        let row_end = locations
            .get(index + 1)
            .map_or(Some(rows), |p| usize::try_from(p.first_row_index).ok())?;
        let start = u64::try_from(location.offset).ok()?;
        let len = usize::try_from(location.compressed_page_size).ok()?;
        let end = start.checked_add(len as u64)?;
        if row_start >= row_end || row_end > rows || start < prev_end || len == 0 || end > chunk_end
        {
            return None;
        }
        prev_end = end;
        result.push(IndexedPage {
            rows: row_start..row_end,
            bytes: ByteRange::new(start, len),
        });
    }
    Some(result.into())
}

fn candidate_ranges(
    cache: &CachedIndexes,
    page_masks: &[(usize, Vec<bool>)],
    num_rows: usize,
) -> Vec<Range<usize>> {
    let mut ranges = std::iter::once(0..num_rows).collect::<Vec<_>>();
    for (col, mask) in page_masks {
        let Some(Some(pages)) = cache.data_pages.get(col) else {
            continue;
        };
        if mask.len() != pages.len() {
            continue;
        }
        let mut kept = Vec::new();
        for (page, _) in pages.iter().zip(mask).filter(|&(_, &keep)| keep) {
            append_range(&mut kept, page.rows.clone());
        }
        ranges = intersect(&ranges, &kept);
        if ranges.is_empty() {
            break;
        }
    }
    ranges
}

/// Whether page `idx` of a column chunk may hold a row satisfying every predicate.
fn page_matches(
    bounds: &ColumnIndexMetaData,
    idx: usize,
    descr: &parquet::schema::types::ColumnDescriptor,
    tp: &DataType,
    predicates: &[EarlyPredicate],
) -> bool {
    let (min, max) = page_bounds(bounds, idx, descr, tp);
    let usable_bounds = min.zip(max).filter(|(lo, hi)| {
        matches!(
            lo.sql_partial_cmp(hi),
            Some(Ordering::Less | Ordering::Equal)
        )
    });
    let nan_count = bounds
        .nan_counts()
        .filter(|nc| nc.len() as u64 == bounds.num_pages())
        .and_then(|nc| nc.get(idx).copied())
        .filter(|&c| c >= 0);
    predicates.iter().all(|p| {
        page_may_match(
            p,
            bounds.is_null_page(idx),
            bounds.null_count(idx),
            nan_count,
            tp,
            usable_bounds.as_ref(),
        )
    })
}

fn page_bounds(
    bounds: &ColumnIndexMetaData,
    index: usize,
    descr: &parquet::schema::types::ColumnDescriptor,
    dt: &DataType,
) -> (Option<ScalarValue>, Option<ScalarValue>) {
    use ColumnIndexMetaData as I;
    let decode = |bytes: &[u8]| super::metadata::decode_statistic_bound(bytes, dt, descr);
    macro_rules! le_bounds {
        ($index:expr) => {
            (
                $index
                    .min_value(index)
                    .and_then(|v| decode(&v.to_le_bytes())),
                $index
                    .max_value(index)
                    .and_then(|v| decode(&v.to_le_bytes())),
            )
        };
    }
    match bounds {
        I::BOOLEAN(i) => (
            i.min_value(index).map(|v| ScalarValue::Boolean(*v)),
            i.max_value(index).map(|v| ScalarValue::Boolean(*v)),
        ),
        I::INT32(i) => le_bounds!(i),
        I::INT64(i) => le_bounds!(i),
        I::FLOAT(i) => le_bounds!(i),
        I::DOUBLE(i) => le_bounds!(i),
        I::BYTE_ARRAY(i) | I::FIXED_LEN_BYTE_ARRAY(i) => (
            i.min_value(index).and_then(decode),
            i.max_value(index).and_then(decode),
        ),
        I::INT96(_) => (None, None),
    }
}

fn page_may_match(
    predicate: &EarlyPredicate,
    all_null: bool,
    null_count: Option<i64>,
    nan_count: Option<i64>,
    dt: &DataType,
    bounds: Option<&(ScalarValue, ScalarValue)>,
) -> bool {
    match predicate {
        EarlyPredicate::IsNull => return all_null || null_count != Some(0),
        EarlyPredicate::IsNotNull => return !all_null,
        EarlyPredicate::Runtime(filter) if filter.logical_type().is_some_and(|tag| tag != dt) => {
            return true;
        }
        _ if all_null => return false,
        _ => {}
    }
    let Some((min, max)) = bounds else {
        return true;
    };
    if bounds_may_match(predicate, dt, min, max) {
        return true;
    }
    // The column index describes the non-NaN interval. When a writer omits
    // nan_counts, include the NaN singleton as a second possible interval.
    if nan_count == Some(0) {
        return false;
    }
    let nan = match dt {
        DataType::Float32 => ScalarValue::Float32(f32::NAN),
        DataType::Float64 => ScalarValue::Float64(f64::NAN),
        _ => return false,
    };
    bounds_may_match(predicate, dt, &nan, &nan)
}

fn bounds_may_match(
    predicate: &EarlyPredicate,
    dt: &DataType,
    min: &ScalarValue,
    max: &ScalarValue,
) -> bool {
    match predicate {
        EarlyPredicate::Cmp { op, lit } => {
            let lo = min.sql_partial_cmp(lit);
            let hi = max.sql_partial_cmp(lit);
            match op {
                BinaryOp::Eq => lo != Some(Ordering::Greater) && hi != Some(Ordering::Less),
                BinaryOp::NotEq => lo != Some(Ordering::Equal) || hi != Some(Ordering::Equal),
                BinaryOp::Lt => !matches!(lo, Some(Ordering::Equal | Ordering::Greater)),
                BinaryOp::LtEq => lo != Some(Ordering::Greater),
                BinaryOp::Gt => !matches!(hi, Some(Ordering::Equal | Ordering::Less)),
                BinaryOp::GtEq => hi != Some(Ordering::Less),
                _ => true,
            }
        }
        EarlyPredicate::Between { low, high } => {
            max.sql_partial_cmp(low) != Some(Ordering::Less)
                && min.sql_partial_cmp(high) != Some(Ordering::Greater)
        }
        EarlyPredicate::InSet(values) => values.iter().any(|lit| {
            min.sql_partial_cmp(lit) != Some(Ordering::Greater)
                && max.sql_partial_cmp(lit) != Some(Ordering::Less)
        }),
        EarlyPredicate::Runtime(filter) => {
            if let Some(keys) = filter.sorted_integer_keys(dt) {
                return !super::filter::sparse_keys_exclude(keys, min, max);
            }
            let overlaps = |low: &ScalarValue, high: &ScalarValue| {
                max.sql_partial_cmp(low) != Some(Ordering::Less)
                    && min.sql_partial_cmp(high) != Some(Ordering::Greater)
            };
            let integer_bound = |value: i64, narrow: bool| {
                Some(match dt {
                    DataType::Decimal(p, s) if !narrow && filter.logical_type() == Some(dt) => {
                        ScalarValue::Decimal128(value.into(), *p, *s)
                    }
                    DataType::Date32 if narrow => ScalarValue::Date32(i32::try_from(value).ok()?),
                    DataType::TimestampMicros if !narrow => ScalarValue::TimestampMicros(value),
                    DataType::Int32 | DataType::Int64 if narrow => {
                        ScalarValue::Int32(i32::try_from(value).ok()?)
                    }
                    DataType::Int32 | DataType::Int64 => ScalarValue::Int64(value),
                    _ => return None,
                })
            };
            let integer_overlaps = |lo, hi, narrow| {
                integer_bound(lo, narrow)
                    .zip(integer_bound(hi, narrow))
                    .is_none_or(|(lo, hi)| overlaps(&lo, &hi))
            };
            match &filter.kind {
                RuntimeFilterKind::Empty => false,
                RuntimeFilterKind::Int32 { min, max, .. } => {
                    integer_overlaps(i64::from(*min), i64::from(*max), true)
                }
                RuntimeFilterKind::Int64 { min, max, .. } => integer_overlaps(*min, *max, false),
                RuntimeFilterKind::Range { min, max } => overlaps(min, max),
                RuntimeFilterKind::Utf8 {
                    min: low,
                    max: high,
                    ..
                } => match (min, max) {
                    (ScalarValue::Utf8(min), ScalarValue::Utf8(max)) => min <= high && max >= low,
                    _ => true,
                },
            }
        }
        _ => true,
    }
}

fn append_range(ranges: &mut Vec<Range<usize>>, range: Range<usize>) {
    if let Some(last) = ranges.last_mut().filter(|last| last.end == range.start) {
        last.end = range.end;
    } else {
        ranges.push(range);
    }
}

fn intersect(left: &[Range<usize>], right: &[Range<usize>]) -> Vec<Range<usize>> {
    let mut out = Vec::new();
    let (mut a, mut b) = (0, 0);
    while let (Some(l), Some(r)) = (left.get(a), right.get(b)) {
        let start = l.start.max(r.start);
        let end = l.end.min(r.end);
        if start < end {
            append_range(&mut out, start..end);
        }
        if l.end < r.end {
            a += 1;
        } else {
            b += 1;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_index_compares_decimal_runtime_bounds_at_column_scale() {
        use parquet::data_type::Int64Type;
        use parquet::file::properties::EnabledStatistics;
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        use crate::RuntimeFilter;

        let path = std::env::temp_dir().join(format!("{}.parquet", crate::new_run_id()));
        let schema = Arc::new(
            parse_message_type("message root { REQUIRED INT64 amount (DECIMAL(10,2)); }").unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_statistics_enabled(EnabledStatistics::Page)
                .set_data_page_row_count_limit(8)
                .set_write_batch_size(8)
                .build(),
        );
        let mut writer =
            SerializedFileWriter::new(std::fs::File::create(&path).unwrap(), schema, props)
                .unwrap();
        let mut rg = writer.next_row_group().unwrap();
        let mut amount = rg.next_column().unwrap().unwrap();
        amount
            .typed::<Int64Type>()
            .write_batch(&(0..64).collect::<Vec<_>>(), None, None)
            .unwrap();
        amount.close().unwrap();
        rg.close().unwrap();
        writer.close().unwrap();

        let file = super::super::metadata::load_single_parquet_file(
            path.to_str().unwrap(),
            None,
            None,
            None,
            false,
        )
        .unwrap();
        let plan = |filter: RuntimeFilter| {
            let predicates = vec![(0, vec![EarlyPredicate::Runtime(filter)])];
            file.plan_pages(0, &[0], &predicates, None, CoalesceOptions::default(), None)
                .unwrap()
        };
        let decimal = DataType::Decimal(10, 2);
        let matching =
            RuntimeFilter::from_i64_keys("amount", &[25]).with_logical_type(decimal.clone());
        let page = plan(matching).unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0], 24..32);

        let unselective =
            RuntimeFilter::from_i64_range("amount", 0, 63, 1.0).with_logical_type(decimal);
        assert!(plan(unselective).is_none());

        let incompatible = RuntimeFilter::from_i64_keys("amount", &[25])
            .with_logical_type(DataType::Decimal(10, 3));
        assert!(plan(incompatible).is_none());
        assert!(plan(RuntimeFilter::from_i64_keys("amount", &[25])).is_none());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn sparse_pages_fall_back_before_reading_an_invalid_dictionary() {
        use parquet::file::page_index::offset_index::PageLocation;
        use parquet::schema::parser::parse_message_type;
        use parquet::schema::types::SchemaDescriptor;

        let schema = SchemaDescriptor::new(Arc::new(
            parse_message_type("message root { REQUIRED INT64 key; }").unwrap(),
        ));
        let plan = PageScanPlan {
            rows: std::iter::once(0..1).collect(),
            columns: [(
                0,
                Arc::from([
                    IndexedPage {
                        rows: 0..1,
                        bytes: ByteRange::new(10, 4),
                    },
                    IndexedPage {
                        rows: 1..2,
                        bytes: ByteRange::new(14, 4),
                    },
                ]),
            )]
            .into(),
        };
        let offsets = [
            PageLocation {
                offset: 10,
                compressed_page_size: 4,
                first_row_index: 0,
            },
            PageLocation {
                offset: 14,
                compressed_page_size: 4,
                first_row_index: 1,
            },
        ];
        for offset in [-1, 10, 20] {
            let metadata = ColumnChunkMetaData::builder(schema.column(0))
                .set_data_page_offset(10)
                .set_dictionary_page_offset(Some(offset))
                .set_total_compressed_size(16)
                .build()
                .unwrap();
            assert!(indexed_pages(&metadata, &offsets, 2, 32).is_none());
            let column = plan
                .read_column(0, &metadata, 0..2, Some(&[0]), 32, |_| {
                    panic!("invalid dictionary offset reached sparse loader")
                })
                .unwrap();
            assert!(column.is_none());
        }
    }

    #[test]
    fn nullable_float_page_bounds_preserve_nan_not_equal_rows() {
        let predicate = EarlyPredicate::Cmp {
            op: BinaryOp::NotEq,
            lit: ScalarValue::Float32(7.0),
        };
        let bounds = (ScalarValue::Float32(7.0), ScalarValue::Float32(7.0));
        for maybe_nan in [None, Some(1)] {
            assert!(page_may_match(
                &predicate,
                false,
                Some(0),
                maybe_nan,
                &DataType::Float32,
                Some(&bounds),
            ));
        }
        assert!(!page_may_match(
            &predicate,
            false,
            Some(0),
            Some(0),
            &DataType::Float32,
            Some(&bounds),
        ));
        assert!(!page_may_match(
            &predicate,
            true,
            None,
            None,
            &DataType::Float32,
            None,
        ));
        assert!(page_may_match(
            &EarlyPredicate::IsNull,
            true,
            None,
            None,
            &DataType::Float32,
            None,
        ));
    }

    #[test]
    fn floating_page_bounds_include_nan_only_if_possible() {
        let bounds = (ScalarValue::Float64(1.0), ScalarValue::Float64(2.0));
        let nan = ScalarValue::Float64(f64::NAN);
        for predicate in [
            EarlyPredicate::Cmp {
                op: BinaryOp::Gt,
                lit: ScalarValue::Float64(f64::INFINITY),
            },
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: nan.clone(),
            },
            EarlyPredicate::InSet(vec![nan.clone()]),
            EarlyPredicate::Between {
                low: nan.clone(),
                high: nan.clone(),
            },
        ] {
            for count in [None, Some(0), Some(1)] {
                assert_eq!(
                    page_may_match(
                        &predicate,
                        false,
                        Some(0),
                        count,
                        &DataType::Float64,
                        Some(&bounds)
                    ),
                    count != Some(0)
                );
            }
        }
    }

    #[test]
    fn truncated_nan_counts_do_not_panic_and_reject_unsafe_column_index() {
        let mut raw = Vec::new();
        // Field 1: required list<bool> null_pages = [false, false]
        raw.extend([0x19, 0x22, 0x00, 0x00]);
        // Field 2: required list<binary> min_values = [1.0f32, 2.0f32]
        raw.extend([0x19, 0x28]);
        for v in [1.0f32, 2.0f32] {
            raw.push(4);
            raw.extend(v.to_le_bytes());
        }
        // Field 3: required list<binary> max_values = [1.0f32, 2.0f32]
        raw.extend([0x19, 0x28]);
        for v in [1.0f32, 2.0f32] {
            raw.push(4);
            raw.extend(v.to_le_bytes());
        }
        // Field 4: required BoundaryOrder::UNORDERED (0)
        raw.extend([0x15, 0x00]);
        // Field 8 (delta 4): optional list<i64> nan_counts = [] (truncated length!)
        raw.extend([0x49, 0x06, 0x00]);

        let bad_index =
            decode_column_index(&raw, parquet::basic::Type::FLOAT).expect("valid thrift struct");
        assert_eq!(bad_index.num_pages(), 2);
        assert!(
            bad_index
                .nan_counts()
                .is_some_and(|nc| nc.len() as u64 != bad_index.num_pages())
        );
        assert!(
            bad_index
                .nan_counts()
                .filter(|nc| nc.len() as u64 == bad_index.num_pages())
                .and_then(|nc| nc.get(1).copied())
                .filter(|&c| c >= 0)
                .is_none()
        );
    }
}
