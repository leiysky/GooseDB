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
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use parquet::column::reader::get_column_reader;
use parquet::column::reader::ColumnReader;
use parquet::data_type::ByteArray;
use parquet::data_type::FixedLenByteArray;
use parquet::data_type::Int96;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;
use parquet::file::reader::SerializedPageReader;
use parquet::schema::types::ColumnDescPtr;
use parquet::schema::types::ColumnDescriptor;

use super::filter::collect_early_stages;
use super::filter::defer_sparse_stage;
use super::filter::is_unprojected_advisory_stage;
use super::filter::reorder_stages_with_feedback;
use super::filter::FilterStage;
use super::metadata::int96_to_micros;
use super::metadata::row_group_rows;
use super::metadata::scalar_encoding;
use super::metadata::ScalarEncoding;
use super::page_index::dictionary_bytes;
use super::page_index::PageScanPlan;
use crate::error::IoError;
use crate::object_store::validate_range_batch;
use crate::object_store::validate_range_len;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::parquet_decoder::dictionary_may_match;
use crate::parquet_decoder::eval_early_predicates;
use crate::parquet_decoder::filter_column_morsel_with_loader;
use crate::parquet_decoder::gather_payload_column_with_loader;
use crate::parquet_decoder::is_all_dictionary_encoded;
use crate::parquet_decoder::shared_reader_properties;
use crate::parquet_decoder::supports_native_col;
use crate::parquet_decoder::CachedFilterCol;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;
use crate::prefetch::ObjectStoreScanMode;
use crate::prefetch::PrefetchMorselTicket;
use crate::runtime_filter::RuntimeFilterKind;
use crate::table_source::ObjectStoreMorselContext;
use crate::table_source::ParquetMorsel;

/// Decodes a single Parquet leaf column slice `[start_row .. start_row + num_rows]` from a
/// `RowGroupReader` without touching any other columns in the file (safe for schema evolution
/// and Iceberg position/equality delete files containing extra or nested columns).
pub(crate) fn decode_rg_column_slice(
    rg_reader: &dyn parquet::file::reader::RowGroupReader,
    col_idx: usize,
    dt: &DataType,
    start_row: usize,
    num_rows: usize,
) -> exn::Result<Vector, IoError> {
    let descr = rg_reader.metadata().column(col_idx).column_descr();
    let reader = rg_reader
        .get_column_reader(col_idx)
        .map_err(crate::object_store::parquet_error_to_io)?;
    decode_fallback_payload_column(reader, descr, dt, start_row, num_rows, None)
}

pub(super) struct ColSlot {
    pub(super) reader: ColumnReader,
    pub(super) descr: ColumnDescPtr,
    pub(super) dt: DataType,
    pub(super) pending_skip: usize,
}

#[derive(Default)]
pub(super) struct DecodeScratch {
    i32_vals: Vec<i32>,
    i64_vals: Vec<i64>,
    int96_vals: Vec<Int96>,
    f32_vals: Vec<f32>,
    f64_vals: Vec<f64>,
    bool_vals: Vec<bool>,
    byte_array_values: Vec<ByteArray>,
    fixed_len_byte_array_values: Vec<FixedLenByteArray>,
    def_levels: Vec<i16>,
}

pub(super) fn decode_fallback_payload_column(
    mut reader: ColumnReader,
    descr: &ColumnDescriptor,
    dt: &DataType,
    start_row: usize,
    num_rows: usize,
    active: Option<&[u32]>,
) -> exn::Result<Vector, IoError> {
    if start_row > 0 {
        skip_column_records(&mut reader, start_row)?;
    }
    let mut scratch = DecodeScratch::default();
    let vec = decode_column_chunk(&mut reader, descr, dt, num_rows, &mut scratch)?;
    Ok(match active {
        Some(indices) => vec.take(indices),
        None => vec,
    })
}

pub(super) fn window_rows_for_budget(
    max_bytes: usize,
    rg: &RowGroupMetaData,
    indices: &[usize],
    schema: &Schema,
) -> usize {
    let rg_rows = rg.num_rows().max(1) as usize;
    let width = indices
        .iter()
        .enumerate()
        .map(|(pos, &idx)| {
            let ty = &schema.field(pos).data_type;
            let nominal = ty.nominal_byte_width();
            if ty.is_variable_width() {
                nominal.saturating_add(
                    (rg.column(idx).uncompressed_size().max(0) as usize).div_ceil(rg_rows),
                )
            } else {
                nominal
            }
        })
        .fold(0usize, usize::saturating_add);
    (max_bytes / width.max(1)).max(1)
}

struct BatchOutput<'a> {
    max_bytes: usize,
    emit: &'a mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
}

impl BatchOutput<'_> {
    fn window_rows(&self, rg: &RowGroupMetaData, indices: &[usize], schema: &Schema) -> usize {
        window_rows_for_budget(self.max_bytes, rg, indices, schema)
    }
}

pub(super) enum PayloadColumn {
    Cached(Vector),
    Native {
        chunk: ColumnChunkSlice,
        rows: usize,
        block: Option<(usize, Vector)>,
    },
    Indexed(Option<(std::ops::Range<usize>, Vector)>),
    Sequential(Box<ColumnReader>),
}

#[expect(
    clippy::too_many_arguments,
    reason = "Window decoder eligibility checks share metadata, selection cardinality, and memory budgets"
)]
pub(super) fn try_build_native_window_column(
    group: &RowGroupMetaData,
    has_pages: bool,
    morsel_rows: usize,
    col: usize,
    dt: &DataType,
    active: Option<&[u32]>,
    column_budget: usize,
    scratch_budget: usize,
    batch_size: usize,
    load: impl FnOnce(u64, usize) -> exn::Result<ColumnChunkSlice, IoError>,
) -> exn::Result<Option<PayloadColumn>, IoError> {
    let meta = group.column(col);
    if has_pages
        || !supports_native_col(group, col, dt)
        || (dt.is_variable_width()
            && (*dt != DataType::Utf8 || meta.dictionary_page_offset().is_none()))
    {
        return Ok(None);
    }
    let (start, len) = meta.byte_range();
    // Keep compressed inputs and decoded blocks bounded separately. The
    // remaining budget covers the callback batch and shared decoder scratch.
    let share = column_budget / 3;
    if len > share as u64
        || meta.uncompressed_size() < 0
        || meta.uncompressed_size() as u64 > column_budget as u64
    {
        return Ok(None);
    }
    let selected = active.map_or(morsel_rows, <[u32]>::len);
    let row_width = dt.nominal_byte_width() + 1;
    let usable = |rows: usize| rows >= batch_size && selected.div_ceil(rows.max(1)) <= 8;
    if !usable(share / row_width) {
        return Ok(None);
    }
    let chunk = load(start, len as usize)?;
    let Some((storage, max_value)) =
        crate::parquet_decoder::window_decode_bounds(chunk.data(), dt, scratch_budget)
    else {
        return Ok(None);
    };
    let rows = share.saturating_sub(storage) / row_width.saturating_add(max_value);
    if !usable(rows) {
        return Ok(None);
    }
    Ok(Some(PayloadColumn::Native {
        chunk,
        rows,
        block: None,
    }))
}

// A short series of native gathers can share one compressed chunk. For larger
// chunks or much smaller windows keep the existing forward-only page reader.
fn native_window_column(
    native: &NativeColumns<'_>,
    col: usize,
    dt: &DataType,
    active: Option<&[u32]>,
    column_budget: usize,
    scratch_budget: usize,
    batch_size: usize,
) -> exn::Result<Option<PayloadColumn>, IoError> {
    try_build_native_window_column(
        native.group,
        native.pages.is_some(),
        native.morsel.num_rows,
        col,
        dt,
        active,
        column_budget,
        scratch_budget,
        batch_size,
        |start, len| native.load(col, active, start, len),
    )
}

/// Filter columns have already been evaluated across the morsel. Each remaining
/// column keeps one forward-only decoder until the last requested window.
fn emit_payload_windows(
    native: &mut NativeColumns<'_>,
    indices: &[usize],
    schema: &Arc<Schema>,
    active: Option<&[u32]>,
    cached: Vec<Option<CachedFilterCol>>,
    batch_size: usize,
    output: &mut BatchOutput<'_>,
) -> exn::Result<(), IoError> {
    let rg = native.group;
    let morsel = native.morsel;
    let per_page = output.max_bytes / indices.len().max(1) / 4;
    let mut columns = Vec::with_capacity(indices.len());
    for (pos, (cached, &col)) in cached.into_iter().zip(indices).enumerate() {
        let dt = &schema.field(pos).data_type;
        columns.push(if let Some(values) = cached {
            PayloadColumn::Cached(values.narrow_to(
                active.ok_or_else(|| IoError::internal("Missing filter selection"))?,
                dt,
            )?)
        } else if native.pages.is_some_and(|p| p.columns.contains_key(&col))
            && super::is_direct_fixed_storage(rg.column(col).column_descr(), dt)
            && rg.column(col).dictionary_page_offset().is_none()
            && supports_native_col(rg, col, dt)
        {
            PayloadColumn::Indexed(None)
        } else if let Some(column) = native_window_column(
            native,
            col,
            dt,
            active,
            output.max_bytes / indices.len().max(1),
            output.max_bytes / 3,
            batch_size,
        )? {
            column
        } else {
            PayloadColumn::Sequential(Box::new(native.reader_at(col, morsel.start_row_in_rg)?))
        });
    }
    let total = active.map_or(morsel.num_rows, <[u32]>::len);
    let mut width_rows = output.window_rows(rg, indices, schema);
    if columns
        .iter()
        .any(|c| matches!(c, PayloadColumn::Indexed(_)))
    {
        // Retain at most one bounded page per projected column across callbacks.
        width_rows = (width_rows / 2).max(1);
    }
    width_rows = width_rows.min(batch_size);
    let mut start = 0;
    let mut cursor = 0;
    let mut scratch = DecodeScratch::default();
    while start < total {
        let end = start.saturating_add(width_rows).min(total);
        let mut vecs = Vec::with_capacity(columns.len());
        for (pos, col) in columns.iter_mut().enumerate() {
            if let PayloadColumn::Native { chunk, rows, block } = col {
                // Align refills to callback boundaries so each result is a
                // slice of one retained vector, even if batch widths shrink.
                if block.as_ref().is_none_or(|(from, v)| end > from + v.len()) {
                    *block = None;
                    let stop = start
                        .saturating_add(*rows / width_rows * width_rows)
                        .min(total);
                    let (base, count, selected) = match active {
                        Some(a) => (
                            morsel.start_row_in_rg,
                            morsel.num_rows,
                            Some(&a[start..stop]),
                        ),
                        None => (morsel.start_row_in_rg + start, stop - start, None),
                    };
                    *block = gather_payload_column_with_loader(
                        rg,
                        indices[pos],
                        &schema.field(pos).data_type,
                        base,
                        count,
                        selected,
                        |_, _| Ok(chunk.clone()),
                    )?
                    .map(|v| (start, v));
                }
                if let Some((from, v)) = block {
                    vecs.push(Arc::new(v.slice(start - *from, end - start)));
                    continue;
                }
                *col = PayloadColumn::Sequential(Box::new(
                    native.reader_at(indices[pos], morsel.start_row_in_rg + cursor)?,
                ));
            }
            if let PayloadColumn::Indexed(page) = col {
                let col_idx = indices[pos];
                let dt = &schema.field(pos).data_type;
                if let Some(vector) =
                    native.indexed_window(col_idx, dt, active, start..end, per_page, page)?
                {
                    vecs.push(Arc::new(vector));
                    continue;
                }
                // Unsupported encodings and oversized pages switch once, before this
                // window is emitted, and keep the forward-only reader thereafter.
                *col = PayloadColumn::Sequential(Box::new(
                    native.reader_at(col_idx, morsel.start_row_in_rg + cursor)?,
                ));
            }
            let vec = match col {
                PayloadColumn::Native { .. } | PayloadColumn::Indexed(_) => unreachable!(),
                PayloadColumn::Cached(v) => v.slice(start, end - start),
                PayloadColumn::Sequential(reader) => {
                    let dt = &schema.field(pos).data_type;
                    let descr = rg.column(indices[pos]).column_descr();
                    if let Some(rows) = active {
                        let mut pieces = Vec::new();
                        let mut at = start;
                        let mut prev = cursor;
                        while at < end {
                            let first = rows[at] as usize;
                            if first > prev {
                                skip_column_records(reader, first - prev)?;
                            }
                            // Consume nearby selected rows in bounded contiguous reads.
                            let n = rows[at..end]
                                .partition_point(|&r| (r as usize) - first < width_rows);
                            let raw = rows[at + n - 1] as usize + 1 - first;
                            let decoded =
                                decode_column_chunk(reader, descr, dt, raw, &mut scratch)?;
                            pieces.push(if raw == n {
                                decoded
                            } else {
                                decoded.take(
                                    &rows[at..at + n]
                                        .iter()
                                        .map(|r| *r - first as u32)
                                        .collect::<Vec<_>>(),
                                )
                            });
                            prev = first + raw;
                            at += n;
                        }
                        if pieces.len() == 1 {
                            pieces.pop().unwrap()
                        } else {
                            Vector::concat(dt, &pieces.iter().collect::<Vec<_>>())
                                .map_err(IoError::from_vector)?
                        }
                    } else {
                        decode_column_chunk(reader, descr, dt, end - start, &mut scratch)?
                    }
                }
            };
            vecs.push(Arc::new(vec));
        }
        cursor = active.map_or(end, |r| r[end - 1] as usize + 1);
        let batch = RowVector::new_with_rows(schema.clone(), vecs, end - start)
            .map_err(IoError::from_vector)?;
        width_rows = width_rows
            .min((output.max_bytes / batch.decoded_bytes().div_ceil(end - start).max(1)).max(1));
        if !(output.emit)(batch)? {
            break;
        }
        start = end;
    }
    Ok(())
}

enum NativeFilterOutcome {
    Fallback,
    Empty,
    Match {
        active: Option<Vec<u32>>,
        cached_cols: Vec<Option<CachedFilterCol>>,
    },
}

pub(super) fn init_delete_active(morsel: &ParquetMorsel) -> ControlFlow<(), Option<Vec<u32>>> {
    if let Some(del_set) = &morsel.delete_positions {
        if !del_set.is_empty() {
            let base = morsel.rg_file_row_offset + morsel.start_row_in_rg as u64;
            if (0..morsel.num_rows).any(|i| del_set.contains(base + i as u64)) {
                let kept: Vec<u32> = (0..morsel.num_rows)
                    .filter(|&i| !del_set.contains(base + i as u64))
                    .map(|i| i as u32)
                    .collect();
                if kept.is_empty() {
                    return ControlFlow::Break(());
                }
                return ControlFlow::Continue(Some(kept));
            }
        }
    }
    ControlFlow::Continue(None)
}

fn run_native_filter_stages(
    stages: &[FilterStage],
    proj_len: usize,
    morsel: &ParquetMorsel,
    pages: Option<&PageScanPlan>,
    mut run_filter: impl FnMut(
        &FilterStage,
        Option<&[u32]>,
    ) -> exn::Result<Option<(Vec<u32>, Option<CachedFilterCol>)>, IoError>,
) -> exn::Result<NativeFilterOutcome, IoError> {
    let ControlFlow::Continue(mut active) = init_delete_active(morsel) else {
        return Ok(NativeFilterOutcome::Empty);
    };
    let span = morsel.start_row_in_rg..morsel.start_row_in_rg + morsel.num_rows;
    if let Some(pruned) = pages.and_then(|pages| pages.candidates(span)) {
        active = Some(match active {
            Some(active) => active
                .into_iter()
                .filter(|row| pruned.binary_search(row).is_ok())
                .collect(),
            None => pruned,
        });
        if active.as_ref().is_some_and(Vec::is_empty) {
            return Ok(NativeFilterOutcome::Empty);
        }
    }
    let mut cached_cols: Vec<Option<CachedFilterCol>> = (0..proj_len).map(|_| None).collect();

    let fb = morsel.filter_feedback.as_deref();
    for stage in stages {
        let can_disable_advisory = is_unprojected_advisory_stage(stage);
        if can_disable_advisory && fb.is_some_and(|f| f.should_skip_advisory(stage.col_idx)) {
            continue;
        }
        if defer_sparse_stage(stage, active.as_deref()) {
            continue;
        }
        let rows_in = active.as_ref().map_or(morsel.num_rows, Vec::len) as u64;
        let t_stage = fb.map(|_| fastant::Instant::now());
        let Some((new_active, cached_opt)) = run_filter(stage, active.as_deref())? else {
            return Ok(NativeFilterOutcome::Fallback);
        };
        if let (Some(f), Some(t0)) = (fb, t_stage) {
            f.record(
                stage.col_idx,
                rows_in,
                new_active.len() as u64,
                t0.elapsed().as_nanos() as u64,
                can_disable_advisory,
            );
        }
        if new_active.is_empty() {
            return Ok(NativeFilterOutcome::Empty);
        }
        active = Some(new_active);
        if let Some(pos) = stage.output_pos {
            cached_cols[pos] = cached_opt;
        }
    }
    Ok(NativeFilterOutcome::Match {
        active,
        cached_cols,
    })
}

pub(super) fn can_use_native_morsel(
    stages: &[FilterStage],
    rg_meta: &RowGroupMetaData,
    proj_indices: &[usize],
    full_schema: &Schema,
) -> bool {
    let stages_native = stages
        .iter()
        .all(|s| supports_native_col(rg_meta, s.col_idx, &full_schema.field(s.col_idx).data_type));
    stages_native
        && (proj_indices.is_empty()
            || !stages.is_empty()
            || proj_indices
                .iter()
                .any(|&ci| supports_native_col(rg_meta, ci, &full_schema.field(ci).data_type)))
}

pub(super) fn open_slice_column_reader(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    chunk: ColumnChunkSlice,
) -> exn::Result<ColumnReader, IoError> {
    let column = rg_meta.column(col_idx);
    let page_reader = SerializedPageReader::new_with_properties(
        Arc::new(chunk),
        column,
        row_group_rows(rg_meta)?,
        None,
        shared_reader_properties(),
    )
    .map_err(crate::object_store::parquet_error_to_io)?;
    Ok(get_column_reader(
        column.column_descr_ptr(),
        Box::new(page_reader),
    ))
}

struct TicketReleaseGuard<'a>(Option<&'a PrefetchMorselTicket>);

impl Drop for TicketReleaseGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if let Some(t) = self.0 {
            t.release();
        }
    }
}

enum ColumnInput<'a> {
    Local(
        &'a PreadFile,
        &'a mut dyn FnMut(usize) -> exn::Result<ColumnReader, IoError>,
        Option<&'a HashMap<usize, ColumnChunkSlice>>,
        Option<&'a mut crate::uring::PooledUring>,
    ),
    Object(
        &'a ObjectStoreMorselContext,
        Option<&'a HashMap<usize, ColumnChunkSlice>>,
    ),
}

struct NativeColumns<'a> {
    input: ColumnInput<'a>,
    group: &'a RowGroupMetaData,
    pages: Option<&'a PageScanPlan>,
    morsel: &'a ParquetMorsel,
    fetched: HashMap<usize, ColumnChunkSlice>,
}

impl NativeColumns<'_> {
    fn load(
        &self,
        idx: usize,
        active: Option<&[u32]>,
        start: u64,
        len: usize,
    ) -> exn::Result<ColumnChunkSlice, IoError> {
        let col = self.group.column(idx);
        let m = self.morsel;
        match &self.input {
            ColumnInput::Local(file, _, prefetched, _) => {
                if let Some(slice) = prefetched
                    .and_then(|map| map.get(&idx))
                    .or_else(|| self.fetched.get(&idx))
                {
                    return Ok(slice.clone());
                }
                if let Some(slice) = sparse_column(
                    self.pages,
                    idx,
                    col,
                    m,
                    active,
                    parquet::file::reader::Length::len(*file),
                    |ranges| {
                        // Adjacent physical page runs are one seekable read. The row
                        // ranges remain separate for native page-header validation.
                        if let Some(first) = ranges
                            .first()
                            .filter(|_| ranges.windows(2).all(|p| p[0].end() == Some(p[1].start)))
                        {
                            let end = ranges.last().unwrap().checked_end()?;
                            let bytes = usize::try_from(end - first.start).map_err(|_| {
                                IoError::overflow("Parquet page span exceeds address space")
                            })?;
                            file.read_bytes_at(first.start, bytes)
                        } else {
                            join_page_bytes(
                                ranges
                                    .iter()
                                    .map(|r| file.read_bytes_at(r.start, r.len))
                                    .collect::<exn::Result<Vec<_>, IoError>>()?,
                            )
                        }
                    },
                )? {
                    return Ok(slice);
                }
                file.read_column_chunk(start, len)
            }
            ColumnInput::Object(ctx, cached) => {
                if let Some(slice) = cached
                    .and_then(|map| map.get(&idx))
                    .or_else(|| self.fetched.get(&idx))
                {
                    return Ok(slice.clone());
                }
                if let Some(slice) =
                    sparse_column(self.pages, idx, col, m, active, ctx.file_len, |ranges| {
                        join_page_bytes(fetch_sparse_object_ranges(ctx, &m.file_key, ranges)?)
                    })?
                {
                    return Ok(slice);
                }
                fetch_object_chunk(ctx, &m.file_key, start, len)
            }
        }
    }

    fn reader(
        &mut self,
        idx: usize,
        fetched: Option<ColumnChunkSlice>,
    ) -> exn::Result<ColumnReader, IoError> {
        match &mut self.input {
            ColumnInput::Local(_, open, prefetched, _) => {
                if let Some(chunk) = fetched.or_else(|| {
                    prefetched
                        .and_then(|m| m.get(&idx))
                        .or_else(|| self.fetched.get(&idx))
                        .cloned()
                }) {
                    return open_slice_column_reader(self.group, idx, chunk);
                }
                open(idx)
            }
            ColumnInput::Object(ctx, cached) => {
                let chunk = match fetched.or_else(|| {
                    cached
                        .and_then(|m| m.get(&idx))
                        .or_else(|| self.fetched.get(&idx))
                        .cloned()
                }) {
                    Some(chunk) => chunk,
                    None => {
                        let (start, len) = self.group.column(idx).byte_range();
                        fetch_object_chunk(
                            ctx,
                            &self.morsel.file_key,
                            start,
                            usize::try_from(len).map_err(|_| {
                                IoError::data_corruption(
                                    "Parquet column chunk exceeds addressable size",
                                )
                            })?,
                        )?
                    }
                };
                open_slice_column_reader(self.group, idx, chunk)
            }
        }
    }

    fn reader_at(&mut self, col: usize, row: usize) -> exn::Result<ColumnReader, IoError> {
        let mut reader = self.reader(col, None)?;
        if row > 0 {
            skip_column_records(&mut reader, row)?;
        }
        Ok(reader)
    }

    /// Retain the decoded page across adjacent windows. A sparse selection advances
    /// directly to its next page, without replaying a chunk header or a prior value.
    fn indexed_window(
        &self,
        col: usize,
        dt: &DataType,
        active: Option<&[u32]>,
        window: std::ops::Range<usize>,
        page_budget: usize,
        cached: &mut Option<(std::ops::Range<usize>, Vector)>,
    ) -> exn::Result<Option<Vector>, IoError> {
        let Some(pages) = self.pages.and_then(|p| p.columns.get(&col)) else {
            return Ok(None);
        };
        let base = self.morsel.start_row_in_rg;
        let physical = |i| base + active.map_or(i, |a| a[i] as usize);
        let mut at = window.start;
        let mut pieces = Vec::new();
        while at < window.end {
            let first = physical(at);
            if cached
                .as_ref()
                .is_none_or(|(span, _)| !span.contains(&first))
            {
                *cached = None;
                let Some(page) = pages
                    .get(pages.partition_point(|p| p.rows.end <= first))
                    .filter(|p| p.rows.contains(&first))
                else {
                    return Ok(None);
                };
                let decoded = page
                    .rows
                    .len()
                    .saturating_mul(dt.nominal_byte_width().max(1) + 1);
                if decoded.saturating_add(page.bytes.len) > page_budget {
                    return Ok(None);
                }
                let range = page.bytes;
                let slice = match &self.input {
                    ColumnInput::Local(file, _, prefetched, _) => {
                        if let Some(chunk) = prefetched
                            .and_then(|map| map.get(&col))
                            .or_else(|| self.fetched.get(&col))
                        {
                            let bytes = chunk
                                .get_bytes(range.start, range.len)
                                .map_err(crate::object_store::parquet_error_to_io)?;
                            ColumnChunkSlice::from_bytes(
                                bytes,
                                range.start,
                                parquet::file::reader::Length::len(*file),
                            )
                        } else {
                            file.read_column_chunk(range.start, range.len)?
                        }
                    }
                    ColumnInput::Object(ctx, prefetched) => {
                        if let Some(chunk) = prefetched
                            .and_then(|map| map.get(&col))
                            .or_else(|| self.fetched.get(&col))
                        {
                            let bytes = chunk
                                .get_bytes(range.start, range.len)
                                .map_err(crate::object_store::parquet_error_to_io)?;
                            ColumnChunkSlice::from_bytes(bytes, range.start, ctx.file_len)
                        } else {
                            fetch_object_chunk(ctx, &self.morsel.file_key, range.start, range.len)?
                        }
                    }
                }
                .with_indexed_rows(vec![page.rows.clone()]);
                let Some(vector) = gather_payload_column_with_loader(
                    self.group,
                    col,
                    dt,
                    page.rows.start,
                    page.rows.len(),
                    None,
                    |_, _| Ok(slice),
                )?
                else {
                    return Ok(None);
                };
                *cached = Some((page.rows.clone(), vector));
            }
            let (span, vector) = cached.as_ref().unwrap();
            let count = active.map_or_else(
                || (span.end - first).min(window.end - at),
                |a| a[at..window.end].partition_point(|&r| base + (r as usize) < span.end),
            );
            let last = physical(at + count - 1);
            pieces.push(if last - first + 1 == count && count == window.len() {
                vector.slice(first - span.start, count)
            } else {
                let indices = (at..at + count)
                    .map(|i| (physical(i) - span.start) as u32)
                    .collect::<Vec<_>>();
                vector.take(&indices)
            });
            at += count;
        }
        if pieces.len() == 1 {
            Ok(pieces.pop())
        } else {
            Ok(Some(
                Vector::concat(dt, &pieces.iter().collect::<Vec<_>>())
                    .map_err(IoError::from_vector)?,
            ))
        }
    }

    fn prefetch_payload(
        &mut self,
        projection: &[usize],
        cached: &[Option<CachedFilterCol>],
        max_window_bytes: usize,
    ) -> exn::Result<(), IoError> {
        let (os_ctx, prefetched) = match &mut self.input {
            ColumnInput::Local(file, _, prefetched, Some(ring)) => {
                if self.pages.is_some() {
                    return Ok(());
                }
                let mut reqs: Vec<crate::uring::ColumnRangeReq> = Vec::new();
                for (pos, &col_idx) in projection.iter().enumerate() {
                    if cached[pos].is_some()
                        || prefetched
                            .as_ref()
                            .is_some_and(|m| m.contains_key(&col_idx))
                        || self.fetched.contains_key(&col_idx)
                        || reqs.iter().any(|r| r.col_idx == col_idx)
                    {
                        continue;
                    }
                    let (c_start, c_len) = self.group.column(col_idx).byte_range();
                    let c_len = usize::try_from(c_len).map_err(|_| {
                        IoError::data_corruption("Parquet column chunk exceeds addressable size")
                    })?;
                    reqs.push(crate::uring::ColumnRangeReq {
                        col_idx,
                        start: c_start,
                        len: c_len,
                    });
                }
                if !reqs.is_empty() {
                    let first_offset = reqs.iter().map(|r| r.start).min().unwrap_or(0);
                    if ring.should_use_uring(file, first_offset) {
                        let budget = if max_window_bytes == usize::MAX {
                            0
                        } else {
                            max_window_bytes
                        };
                        let fetched = ring.read_ranges_blocking(file, reqs, budget, false)?;
                        self.fetched.extend(fetched);
                    }
                }
                return Ok(());
            }
            ColumnInput::Local(..) => return Ok(()),
            ColumnInput::Object(os_ctx, prefetched) => (*os_ctx, *prefetched),
        };
        if os_ctx.opts.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced && self.pages.is_none() {
            let mut missing_cols: Vec<(usize, u64, usize)> = Vec::new();
            for (pos, &col_idx) in projection.iter().enumerate() {
                if cached[pos].is_some() {
                    continue;
                }
                if prefetched
                    .as_ref()
                    .is_some_and(|m| m.contains_key(&col_idx))
                {
                    continue;
                }
                if missing_cols.iter().any(|&(c, _, _)| c == col_idx) {
                    continue;
                }
                let (c_start, c_len) = self.group.column(col_idx).byte_range();
                let c_len = usize::try_from(c_len).map_err(|_| {
                    IoError::data_corruption("Parquet column chunk exceeds addressable size")
                })?;
                missing_cols.push((col_idx, c_start, c_len));
            }

            if !missing_cols.is_empty() {
                let ranges: Vec<ByteRange> = missing_cols
                    .iter()
                    .map(|&(_, s, l)| ByteRange::new(s, l))
                    .collect();
                if ranges
                    .iter()
                    .any(|range| range.end().is_none_or(|end| end > os_ctx.file_len))
                {
                    return Err(exn::Exn::new(IoError::internal(
                        "On-demand column chunk exceeds the object size",
                    )));
                }
                let buffers = fetch_object_ranges(
                    os_ctx,
                    &self.morsel.file_key,
                    &ranges,
                    os_ctx.opts.coalesce,
                )?;
                for (&(col_idx, c_start, _), bytes) in missing_cols.iter().zip(buffers) {
                    self.fetched.insert(
                        col_idx,
                        ColumnChunkSlice::from_bytes(bytes, c_start, os_ctx.file_len),
                    );
                }
            }
        }

        Ok(())
    }
}

fn read_native_columns(
    mut columns: NativeColumns<'_>,
    projection: &[usize],
    schema: &Arc<Schema>,
    batch_size: usize,
    output: &mut BatchOutput<'_>,
    stages: &[FilterStage],
) -> exn::Result<Option<()>, IoError> {
    let morsel = columns.morsel;
    let group = columns.group;
    let (active, mut cached) = match run_native_filter_stages(
        stages,
        projection.len(),
        morsel,
        columns.pages,
        |stage, active| {
            let idx = stage.col_idx;
            let dt = &morsel.full_schema.field(idx).data_type;
            if let ColumnInput::Object(ctx, prefetched) = columns.input {
                let column = group.column(idx);
                let feedback = morsel.filter_feedback.as_deref();
                // A dictionary that has stopped rejecting morsels is read with its chunk.
                if prefetched.is_none_or(|map| !map.contains_key(&idx))
                    && !feedback.is_some_and(|fb| fb.should_skip_dict_first(idx))
                {
                    if let Some(range) =
                        dictionary_first_range(column, dt, ctx.file_len, ctx.opts.coalesce)
                    {
                        let dictionary =
                            fetch_object_chunk(ctx, &morsel.file_key, range.start, range.len)?;
                        let matched =
                            dictionary_may_match(column, dt, &stage.preds, dictionary.data())?;
                        if let Some(fb) = feedback {
                            fb.record_dict_probe(idx, !matched);
                        }
                        if !matched {
                            return Ok(Some((Vec::new(), None)));
                        }
                    }
                }
            }
            filter_column_morsel_with_loader(
                group,
                idx,
                dt,
                morsel.start_row_in_rg,
                morsel.num_rows,
                active,
                &stage.preds,
                stage.output_pos.is_some(),
                |start, len| columns.load(idx, active, start, len),
            )
        },
    )? {
        NativeFilterOutcome::Fallback => return Ok(None),
        NativeFilterOutcome::Empty => return Ok(Some(())),
        NativeFilterOutcome::Match {
            active,
            cached_cols,
        } => (active, cached_cols),
    };
    let active = active.as_deref();
    let rows = active.map_or(morsel.num_rows, <[u32]>::len);
    if rows == 0 {
        return Ok(Some(()));
    }
    columns.prefetch_payload(projection, &cached, output.max_bytes)?;
    if rows > output.window_rows(group, projection, schema) {
        emit_payload_windows(
            &mut columns,
            projection,
            schema,
            active,
            cached,
            batch_size,
            output,
        )?;
        return Ok(Some(()));
    }
    let mut vectors = Vec::with_capacity(projection.len());
    for (pos, &idx) in projection.iter().enumerate() {
        let dt = &schema.field(pos).data_type;
        let vector = if let Some(col) = cached[pos].take() {
            col.narrow_to(
                active.ok_or_else(|| {
                    IoError::internal("Internal error: cached filter col without active rows")
                })?,
                dt,
            )?
        } else {
            let mut fetched = None;
            let vector = gather_payload_column_with_loader(
                group,
                idx,
                dt,
                morsel.start_row_in_rg,
                morsel.num_rows,
                active,
                |start, len| {
                    let chunk = columns.load(idx, active, start, len)?;
                    // Sparse page slices cannot back a whole-column fallback reader.
                    if matches!(columns.input, ColumnInput::Object(..))
                        && chunk.indexed_rows().is_none()
                    {
                        fetched = Some(chunk.clone());
                    }
                    Ok(chunk)
                },
            )?;
            match vector {
                Some(v) => v,
                None => decode_fallback_payload_column(
                    columns.reader(idx, fetched)?,
                    group.column(idx).column_descr(),
                    dt,
                    morsel.start_row_in_rg,
                    morsel.num_rows,
                    active,
                )?,
            }
        };
        vectors.push(Arc::new(vector));
    }
    let batch =
        RowVector::new_with_rows(schema.clone(), vectors, rows).map_err(IoError::from_vector)?;
    // Materialize numeric dictionaries at execution-vector granularity. The
    // row group keeps compact codes while consumers receive dense coefficients.
    crate::table_source::emit_window(batch, batch_size, &mut |mut batch| {
        flatten_decimal_dictionaries(&mut batch)?;
        (output.emit)(batch)
    })?;
    Ok(Some(()))
}

pub(super) fn flatten_decimal_dictionaries(batch: &mut RowVector) -> exn::Result<(), IoError> {
    for column in &mut batch.columns {
        if matches!(column.as_ref(), Vector::Dictionary(dict)
            if matches!(dict.values.as_ref(), Vector::Flat(FlatVector::Decimal128 { .. })))
        {
            *column = Arc::new(Vector::Flat(
                column.try_to_flat().map_err(IoError::from_vector)?,
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_morsel_projection(
    morsel: &ParquetMorsel,
    proj_indices: &[usize],
    meta: &ParquetMetaData,
) -> exn::Result<(), IoError> {
    let requested = super::requested_columns(
        &morsel.full_schema,
        proj_indices,
        &morsel.scan_filters,
        &morsel.runtime_filters,
    );
    let schema = meta.file_metadata().schema_descr();
    let ranges = crate::parquet_variant::has_nested_parquet_fields(meta)
        .then(|| crate::parquet_variant::root_leaf_ranges(meta));
    for column in requested {
        let leaves = if let Some(ranges) = &ranges {
            ranges
                .get(column)
                .ok_or_else(|| IoError::data_corruption("Invalid Parquet root column index"))?
                .clone()
        } else {
            column..column.saturating_add(1)
        };
        for leaf in leaves {
            let descr = schema
                .columns()
                .get(leaf)
                .ok_or_else(|| IoError::data_corruption("Invalid Parquet leaf column index"))?;
            super::map_parquet_type(descr)?;
        }
    }
    Ok(())
}

pub(super) fn dictionary_first_range(
    column: &parquet::file::metadata::ColumnChunkMetaData,
    dt: &DataType,
    file_len: u64,
    options: crate::object_store::CoalesceOptions,
) -> Option<ByteRange> {
    if !matches!(dt, DataType::Utf8 | DataType::Binary)
        || !supports_native_dictionary(column)
        || !is_all_dictionary_encoded(column)
    {
        return None;
    }
    let range = dictionary_bytes(column, file_len)?;
    let data_bytes = column.compressed_size().saturating_sub(range.len as i64);
    (u64::try_from(data_bytes).ok()? > options.max_gap_bytes as u64).then_some(range)
}

fn supports_native_dictionary(column: &parquet::file::metadata::ColumnChunkMetaData) -> bool {
    matches!(
        column.compression(),
        parquet::basic::Compression::UNCOMPRESSED
            | parquet::basic::Compression::SNAPPY
            | parquet::basic::Compression::ZSTD(_)
    )
}

fn sparse_column(
    plan: Option<&PageScanPlan>,
    column: usize,
    meta: &parquet::file::metadata::ColumnChunkMetaData,
    morsel: &ParquetMorsel,
    active: Option<&[u32]>,
    file_len: u64,
    load: impl FnOnce(&[ByteRange]) -> exn::Result<bytes::Bytes, IoError>,
) -> exn::Result<Option<ColumnChunkSlice>, IoError> {
    let Some(plan) = plan else { return Ok(None) };
    let bounds = morsel.start_row_in_rg..morsel.start_row_in_rg + morsel.num_rows;
    plan.read_column(column, meta, bounds, active, file_len, load)
}

pub(super) fn join_page_bytes(
    mut buffers: Vec<bytes::Bytes>,
) -> exn::Result<bytes::Bytes, IoError> {
    if buffers.len() == 1 {
        return Ok(buffers.pop().unwrap());
    }
    let size = buffers
        .iter()
        .try_fold(0usize, |n, b| n.checked_add(b.len()))
        .ok_or_else(|| IoError::overflow("Parquet page span exceeds address space"))?;
    let mut data = Vec::with_capacity(size);
    for bytes in buffers {
        data.extend_from_slice(&bytes);
    }
    Ok(data.into())
}

fn fetch_sparse_object_ranges(
    context: &ObjectStoreMorselContext,
    key: &str,
    ranges: &[ByteRange],
) -> exn::Result<Vec<bytes::Bytes>, IoError> {
    let options = crate::object_store::CoalesceOptions {
        max_gap_bytes: 0,
        ..context.opts.coalesce
    };
    fetch_object_ranges(context, key, ranges, options)
}

fn fetch_object_ranges(
    context: &ObjectStoreMorselContext,
    key: &str,
    ranges: &[ByteRange],
    options: CoalesceOptions,
) -> exn::Result<Vec<bytes::Bytes>, IoError> {
    let bytes = ranges
        .iter()
        .fold(0u64, |sum, r| sum.saturating_add(r.len as u64));
    let store = Arc::clone(&context.store);
    let ticket = context.prefetch_ticket.clone();
    let key = key.to_owned();
    let ranges_owned = ranges.to_vec();
    let buffers = run_object_store_io(store, ticket, bytes, move |st, planned_bytes| async move {
        match planned_bytes {
            Some(planned) if st.supports_local_replay() => {
                st.get_prefetch_ranges(&key, &ranges_owned, options, planned)
                    .await
            }
            _ => st.get_ranges_coalesced(&key, &ranges_owned, options).await,
        }
    })?;
    validate_range_batch(ranges, &buffers)?;
    Ok(buffers)
}

fn fetch_object_chunk(
    context: &ObjectStoreMorselContext,
    key: &str,
    start: u64,
    len: usize,
) -> exn::Result<ColumnChunkSlice, IoError> {
    let range = ByteRange::new(start, len);
    if range.end().is_none_or(|end| end > context.file_len) {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Parquet column chunk {range:?} exceeds file length {}",
            context.file_len
        ))));
    }
    let bytes = if context.prefetch_ticket.is_some() && context.store.supports_local_replay() {
        fetch_object_ranges(context, key, &[range], context.opts.coalesce)?
            .pop()
            .ok_or_else(|| IoError::transport("Missing Parquet column chunk"))?
    } else {
        let store = Arc::clone(&context.store);
        let ticket = context.prefetch_ticket.clone();
        let key = key.to_owned();
        let bytes = run_object_store_io(store, ticket, len as u64, move |st, _| async move {
            st.get_range(&key, start, len).await
        })?;
        validate_range_len(range, bytes.len())?;
        bytes
    };
    Ok(ColumnChunkSlice::from_bytes(bytes, start, context.file_len))
}

fn run_object_store_io<T, F, Fut>(
    store: Arc<dyn crate::ObjectStore>,
    ticket: Option<Arc<crate::prefetch::PrefetchMorselTicket>>,
    bytes: u64,
    read: F,
) -> exn::Result<T, IoError>
where
    T: Send + 'static,
    F: FnOnce(Arc<dyn crate::ObjectStore>, Option<u64>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = exn::Result<T, IoError>> + Send + 'static,
{
    let planned_bytes = ticket.as_ref().map(|t| t.planned_bytes());
    crate::run_io(async move {
        match ticket {
            Some(ticket) => {
                ticket
                    .with_io_permit(bytes, read(store, planned_bytes))
                    .await
            }
            None => {
                let io = crate::IoGlobalContext::current();
                let store_for_read = Arc::clone(&store);
                crate::object_store::before_deadline(
                    crate::object_store::io_deadline(),
                    io.read(store.as_ref(), bytes, read(store_for_read, None)),
                )
                .await
            }
        }
    })
}

/// Directly decodes a Parquet morsel into `RowVector` batches with cached file metadata,
/// lock-free `pread` I/O (or decoupled async `ObjectStore` prefetching), native column-chunk
/// page decoding, and staged late materialization.
pub fn read_parquet_morsel(
    morsel: &ParquetMorsel,
    batch_size: usize,
) -> exn::Result<Vec<RowVector>, IoError> {
    let mut batches = Vec::new();
    stream_parquet_morsel(morsel, batch_size, usize::MAX, &mut |b| {
        batches.push(b);
        Ok(true)
    })?;
    Ok(batches)
}

fn release_prefetch_ticket(morsel: &ParquetMorsel) {
    if let Some(t) = morsel
        .object_store
        .as_ref()
        .and_then(|ctx| ctx.prefetch_ticket.as_ref())
    {
        t.release();
    }
}

pub(crate) fn stream_parquet_morsel(
    morsel: &ParquetMorsel,
    batch_size: usize,
    max_window_bytes: usize,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    stream_planned_parquet_morsel(morsel, None, None, batch_size, max_window_bytes, emit)
}

/// Selects the column byte ranges to prefetch for a local Parquet row group using both
/// static stage estimates and empirical `AdaptiveFilterFeedback` pass rates.
pub(super) fn select_local_prefetch_ranges(
    rg_meta: &RowGroupMetaData,
    proj_indices: &[usize],
    stages: &[FilterStage],
    morsel: &ParquetMorsel,
) -> exn::Result<Vec<crate::uring::ColumnRangeReq>, IoError> {
    let cols = super::filter::select_prefetch_columns_with_feedback(
        proj_indices,
        stages,
        morsel.num_rows.max(1),
        morsel.filter_feedback.as_deref(),
    );
    let mut reqs = Vec::with_capacity(cols.len());
    for col_idx in cols {
        let (start, len) = rg_meta.column(col_idx).byte_range();
        let len = usize::try_from(len).map_err(|_| {
            IoError::data_corruption("Parquet column chunk exceeds addressable size")
        })?;
        reqs.push(crate::uring::ColumnRangeReq {
            col_idx,
            start,
            len,
        });
    }
    Ok(reqs)
}

/// Plans non-blocking `io_uring` column-chunk prefetch ranges for a local [`ParquetMorsel`].
/// Returns `None` for non-local, nested, empty, or page-indexed morsels.
pub(crate) fn plan_local_morsel_prefetch<'a>(
    morsel: &'a ParquetMorsel,
    pages: Option<&PageScanPlan>,
) -> Option<(&'a PreadFile, Vec<crate::uring::ColumnRangeReq>)> {
    if morsel.object_store.is_some()
        || pages.is_some()
        || morsel.num_rows == 0
        || morsel
            .runtime_filters
            .iter()
            .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty))
    {
        return None;
    }
    let pread = morsel.pread_file.as_ref()?;
    let meta = morsel.cached_reader.as_ref()?.metadata();
    if crate::parquet_variant::has_nested_parquet_fields(meta) {
        return None;
    }
    let rg_meta = meta.row_group(morsel.row_group_idx);
    let proj_indices: Vec<usize> = match &morsel.projection {
        Some(idxs) => idxs.to_vec(),
        None => (0..morsel.full_schema.len()).collect(),
    };
    if proj_indices.is_empty()
        && morsel.scan_filters.is_empty()
        && morsel.runtime_filters.is_empty()
    {
        return None;
    }
    let mut stages = collect_early_stages(
        &proj_indices,
        &morsel.full_schema,
        rg_meta,
        Some(meta.file_metadata()),
        &morsel.runtime_filters,
        &morsel.scan_filters,
    );
    reorder_stages_with_feedback(&mut stages, morsel.filter_feedback.as_deref());
    if !can_use_native_morsel(&stages, rg_meta, &proj_indices, &morsel.full_schema) {
        return None;
    }
    let reqs = select_local_prefetch_ranges(rg_meta, &proj_indices, &stages, morsel).ok()?;
    (!reqs.is_empty()).then_some((pread, reqs))
}

pub(crate) fn stream_planned_parquet_morsel(
    morsel: &ParquetMorsel,
    pages: Option<&PageScanPlan>,
    arrow_cache: Option<&crate::parquet_variant::ArrowScanCache>,
    batch_size: usize,
    max_window_bytes: usize,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    stream_planned_parquet_morsel_with_uring(
        morsel,
        pages,
        arrow_cache,
        None,
        None,
        batch_size,
        max_window_bytes,
        emit,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Streaming Parquet morsel entry point wires optional page plan, Variant cache, and driver-local io_uring state"
)]
pub(crate) fn stream_planned_parquet_morsel_with_uring(
    morsel: &ParquetMorsel,
    pages: Option<&PageScanPlan>,
    arrow_cache: Option<&crate::parquet_variant::ArrowScanCache>,
    local_prefetched: Option<&HashMap<usize, ColumnChunkSlice>>,
    mut local_uring: Option<&mut crate::uring::PooledUring>,
    batch_size: usize,
    max_window_bytes: usize,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    let mut output = BatchOutput {
        max_bytes: max_window_bytes,
        emit,
    };
    if morsel
        .runtime_filters
        .iter()
        .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty))
        || morsel.num_rows == 0
    {
        release_prefetch_ticket(morsel);
        return Ok(());
    }

    let b_size = batch_size.max(1);
    let proj_indices: Vec<usize> = match &morsel.projection {
        Some(idxs) => idxs.to_vec(),
        None => (0..morsel.full_schema.len()).collect(),
    };
    let proj_schema = Arc::new(
        morsel
            .full_schema
            .project(&proj_indices)
            .map_err(IoError::from)?,
    );

    // Zero-column unfiltered projection fast path (e.g. SELECT COUNT(*) FROM t without predicates)
    if proj_indices.is_empty()
        && morsel.scan_filters.is_empty()
        && morsel.runtime_filters.is_empty()
    {
        release_prefetch_ticket(morsel);
        let mut offset = 0usize;
        while offset < morsel.num_rows {
            let chunk = (morsel.num_rows - offset).min(b_size);
            let mut batch = RowVector::new_with_rows(Arc::clone(&proj_schema), vec![], chunk)
                .map_err(IoError::from_vector)?;
            if let Some(del_set) = &morsel.delete_positions {
                let batch_file_start =
                    morsel.rg_file_row_offset + (morsel.start_row_in_rg + offset) as u64;
                if let Some(sel) = build_delete_selectivity(chunk, batch_file_start, del_set) {
                    batch = batch.with_selection(sel);
                }
            }
            if batch.active_rows() > 0 && !(output.emit)(batch)? {
                break;
            }
            offset += chunk;
        }
        return Ok(());
    }

    let try_mixed_layout = |meta: &ParquetMetaData, output: &mut BatchOutput<'_>| {
        if !crate::parquet_variant::has_nested_parquet_fields(meta) {
            return Ok(None);
        }
        if let Some(layout) =
            crate::parquet_variant::native_scalar_layout(meta, morsel, &proj_indices)
        {
            return Ok(Some(layout));
        }
        for batch in crate::parquet_variant::read_nested_parquet_morsel(
            morsel,
            meta,
            arrow_cache,
            &proj_indices,
            &proj_schema,
            b_size,
        )? {
            if !(output.emit)(batch)? {
                break;
            }
        }
        Ok::<_, exn::Exn<IoError>>(None)
    };

    let _release_guard = TicketReleaseGuard(
        morsel
            .object_store
            .as_deref()
            .and_then(|ctx| ctx.prefetch_ticket.as_deref()),
    );
    let mut owned_pread: Option<PreadFile> = None;
    let owned_reader: Option<Arc<SerializedFileReader<PreadFile>>> =
        if morsel.object_store.is_none() && morsel.cached_reader.is_none() {
            let pread = match &morsel.pread_file {
                Some(p) => p.clone(),
                None => PreadFile::open(Path::new(&*morsel.file_key))?,
            };
            let reader = Arc::new(SerializedFileReader::new(pread.clone()).map_err(|e| {
                IoError::internal(format!("Failed to read {}: {e}", morsel.file_key))
            })?);
            owned_pread = Some(pread);
            Some(reader)
        } else {
            None
        };
    let local_reader = morsel.cached_reader.as_deref().or(owned_reader.as_deref());
    let meta = match morsel.object_store.as_deref() {
        Some(os_ctx) => os_ctx.file_metadata.as_ref(),
        None => local_reader.expect("local morsel reader").metadata(),
    };
    validate_morsel_projection(morsel, &proj_indices, meta)?;
    let layout = if crate::parquet_variant::has_nested_parquet_fields(meta) {
        let Some(layout) = try_mixed_layout(meta, &mut output)? else {
            return Ok(());
        };
        Some(layout)
    } else {
        None
    };
    let pages = if layout.is_some() { None } else { pages };
    let (morsel, proj_indices) = match &layout {
        Some((native, indices)) => (native, indices),
        None => (morsel, &proj_indices),
    };
    let rg_meta = meta.row_group(morsel.row_group_idx);
    let mut stages = collect_early_stages(
        proj_indices,
        &morsel.full_schema,
        rg_meta,
        Some(meta.file_metadata()),
        &morsel.runtime_filters,
        &morsel.scan_filters,
    );
    reorder_stages_with_feedback(&mut stages, morsel.filter_feedback.as_deref());
    let use_native = can_use_native_morsel(&stages, rg_meta, proj_indices, &morsel.full_schema);

    if let Some(os_ctx) = morsel.object_store.as_deref() {
        let prefetched = match &os_ctx.prefetch_ticket {
            Some(ticket) => ticket.try_get_chunks()?,
            None => None,
        };
        if use_native
            && read_native_columns(
                NativeColumns {
                    input: ColumnInput::Object(os_ctx, prefetched.as_deref()),
                    group: rg_meta,
                    pages,
                    morsel,
                    fetched: HashMap::new(),
                },
                proj_indices,
                &proj_schema,
                b_size,
                &mut output,
                &stages,
            )?
            .is_some()
        {
            return Ok(());
        }
        return read_parquet_morsel_fallback(
            rg_meta,
            |col_idx| {
                let chunk = if let Some(chunk) =
                    prefetched.as_ref().and_then(|chunks| chunks.get(&col_idx))
                {
                    chunk.clone()
                } else {
                    let (start, len) = rg_meta.column(col_idx).byte_range();
                    let len = usize::try_from(len).map_err(|_| {
                        IoError::data_corruption("Parquet column chunk exceeds addressable size")
                    })?;
                    fetch_object_chunk(os_ctx, &morsel.file_key, start, len)?
                };
                open_slice_column_reader(rg_meta, col_idx, chunk)
            },
            proj_indices,
            &proj_schema,
            morsel,
            b_size,
            &stages,
            &mut output,
        );
    }

    let file_reader = local_reader.expect("local morsel reader");
    if use_native {
        let pread_ref: &PreadFile = match (&morsel.pread_file, &owned_pread) {
            (Some(p), _) => p,
            (None, Some(p)) => p,
            (None, None) => {
                owned_pread = Some(PreadFile::open(Path::new(&*morsel.file_key))?);
                owned_pread.as_ref().unwrap()
            }
        };
        let initial_fetched = if pages.is_none() {
            if let Some(ring) = local_uring.as_deref_mut() {
                let mut reqs =
                    select_local_prefetch_ranges(rg_meta, proj_indices, &stages, morsel)?;
                if let Some(pf) = local_prefetched {
                    reqs.retain(|r| !pf.contains_key(&r.col_idx));
                }
                let first_offset = reqs.iter().map(|r| r.start).min().unwrap_or(0);
                if reqs.is_empty() || !ring.should_use_uring(pread_ref, first_offset) {
                    HashMap::new()
                } else {
                    let budget = if output.max_bytes == usize::MAX {
                        0
                    } else {
                        output.max_bytes
                    };
                    ring.read_ranges_blocking(pread_ref, reqs, budget, false)?
                }
            } else {
                HashMap::new()
            }
        } else {
            HashMap::new()
        };
        let mut fallback_rg: Option<Box<dyn parquet::file::reader::RowGroupReader>> = None;
        let mut open = |col_idx| {
            if fallback_rg.is_none() {
                fallback_rg = Some(
                    file_reader
                        .get_row_group(morsel.row_group_idx)
                        .map_err(crate::object_store::parquet_error_to_io)?,
                );
            }
            fallback_rg
                .as_ref()
                .unwrap()
                .get_column_reader(col_idx)
                .map_err(|error| crate::object_store::parquet_error_to_io(error).into())
        };
        if read_native_columns(
            NativeColumns {
                input: ColumnInput::Local(pread_ref, &mut open, local_prefetched, local_uring),
                group: rg_meta,
                pages,
                morsel,
                fetched: initial_fetched,
            },
            proj_indices,
            &proj_schema,
            b_size,
            &mut output,
            &stages,
        )?
        .is_some()
        {
            return Ok(());
        }
    }

    let rg_reader = file_reader
        .get_row_group(morsel.row_group_idx)
        .map_err(crate::object_store::parquet_error_to_io)?;

    read_parquet_morsel_fallback(
        rg_reader.metadata(),
        |col_idx| {
            rg_reader
                .get_column_reader(col_idx)
                .map_err(|error| crate::object_store::parquet_error_to_io(error).into())
        },
        proj_indices,
        &proj_schema,
        morsel,
        b_size,
        &stages,
        &mut output,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Fallback decoders share the projection, filter stages, and streaming consumer"
)]
fn read_parquet_morsel_fallback(
    rg_meta: &RowGroupMetaData,
    mut open_column: impl FnMut(usize) -> exn::Result<ColumnReader, IoError>,
    proj_indices: &[usize],
    proj_schema: &Arc<Schema>,
    morsel: &ParquetMorsel,
    b_size: usize,
    stages: &[FilterStage],
    output: &mut BatchOutput<'_>,
) -> exn::Result<(), IoError> {
    let out_col_count = proj_indices.len();
    let mut slots: Vec<ColSlot> = Vec::with_capacity(out_col_count + stages.len());
    for &col_idx in proj_indices {
        let dt = morsel.full_schema.field(col_idx).data_type.clone();
        let col_reader = open_column(col_idx)?;
        slots.push(ColSlot {
            reader: col_reader,
            descr: rg_meta.column(col_idx).column_descr_ptr(),
            dt,
            pending_skip: morsel.start_row_in_rg,
        });
    }
    let mut stage_slot_idxs: Vec<usize> = Vec::with_capacity(stages.len());
    for stage in stages {
        if let Some(pos) = stage.output_pos {
            stage_slot_idxs.push(pos);
        } else {
            let slot_idx = slots.len();
            let col_idx = stage.col_idx;
            let dt = morsel.full_schema.field(col_idx).data_type.clone();
            let col_reader = open_column(col_idx)?;
            slots.push(ColSlot {
                reader: col_reader,
                descr: rg_meta.column(col_idx).column_descr_ptr(),
                dt,
                pending_skip: morsel.start_row_in_rg,
            });
            stage_slot_idxs.push(slot_idx);
        }
    }

    let mut scratch = DecodeScratch::default();
    let b_size = b_size.min(output.window_rows(rg_meta, proj_indices, proj_schema));
    let mut read_so_far = 0usize;

    while read_so_far < morsel.num_rows {
        let chunk = (morsel.num_rows - read_so_far).min(b_size);

        let mut sel: Option<SelectivityVector> = None;
        if let Some(del_set) = &morsel.delete_positions {
            let batch_file_start =
                morsel.rg_file_row_offset + (morsel.start_row_in_rg + read_so_far) as u64;
            if let Some(ds) = build_delete_selectivity(chunk, batch_file_start, del_set) {
                if ds.active_count() == 0 {
                    for s in &mut slots {
                        s.pending_skip += chunk;
                    }
                    read_so_far += chunk;
                    continue;
                }
                sel = Some(ds);
            }
        }

        let mut decoded: Vec<Option<Arc<Vector>>> = vec![None; slots.len()];
        let mut all_filtered_out = false;

        for (stage, &slot_idx) in stages.iter().zip(stage_slot_idxs.iter()) {
            let slot = &mut slots[slot_idx];
            if slot.pending_skip > 0 {
                skip_column_records(&mut slot.reader, slot.pending_skip)?;
                slot.pending_skip = 0;
            }
            let vec = Arc::new(decode_column_chunk(
                &mut slot.reader,
                &slot.descr,
                &slot.dt,
                chunk,
                &mut scratch,
            )?);
            let next_sel = eval_early_predicates(&stage.preds, &vec, sel.as_ref())?;
            decoded[slot_idx] = Some(vec);
            if next_sel.active_count() == 0 {
                all_filtered_out = true;
                break;
            }
            sel = Some(next_sel);
        }

        if all_filtered_out {
            for (pos, slot) in slots.iter_mut().enumerate() {
                if decoded[pos].is_none() {
                    slot.pending_skip += chunk;
                }
            }
            read_so_far += chunk;
            continue;
        }

        // Materialize remaining output payload columns only for chunks with surviving rows
        let mut cols = Vec::with_capacity(out_col_count);
        for (pos, slot) in slots.iter_mut().take(out_col_count).enumerate() {
            if let Some(vec) = decoded[pos].take() {
                cols.push(vec);
            } else {
                if slot.pending_skip > 0 {
                    skip_column_records(&mut slot.reader, slot.pending_skip)?;
                    slot.pending_skip = 0;
                }
                let vec = decode_column_chunk(
                    &mut slot.reader,
                    &slot.descr,
                    &slot.dt,
                    chunk,
                    &mut scratch,
                )?;
                cols.push(Arc::new(vec));
            }
        }

        let mut batch = RowVector::new_with_rows(Arc::clone(proj_schema), cols, chunk)
            .map_err(IoError::from_vector)?;
        if let Some(s) = sel {
            let active = s.active_count();
            batch = batch.with_selection(s);
            if active * 4 < chunk {
                batch = batch.compact();
            }
        }
        if batch.active_rows() > 0 && !(output.emit)(batch)? {
            break;
        }
        read_so_far += chunk;
    }

    Ok(())
}

pub(crate) fn build_delete_selectivity(
    chunk: usize,
    batch_file_start: u64,
    del_set: &roaring::RoaringTreemap,
) -> Option<SelectivityVector> {
    if del_set.is_empty() {
        return None;
    }
    let mut any_deleted = false;
    let mut mb = MutableBitmap::with_capacity(chunk);
    for i in 0..chunk {
        let pos = batch_file_start + i as u64;
        if del_set.contains(pos) {
            any_deleted = true;
            mb.push(false);
        } else {
            mb.push(true);
        }
    }
    if any_deleted {
        Some(SelectivityVector::from_bitmap(mb.freeze()))
    } else {
        None
    }
}

pub(super) fn skip_column_records(
    reader: &mut ColumnReader,
    count: usize,
) -> exn::Result<(), IoError> {
    let skipped = match reader {
        ColumnReader::BoolColumnReader(r) => r.skip_records(count),
        ColumnReader::Int32ColumnReader(r) => r.skip_records(count),
        ColumnReader::Int64ColumnReader(r) => r.skip_records(count),
        ColumnReader::Int96ColumnReader(r) => r.skip_records(count),
        ColumnReader::FloatColumnReader(r) => r.skip_records(count),
        ColumnReader::DoubleColumnReader(r) => r.skip_records(count),
        ColumnReader::ByteArrayColumnReader(r) => r.skip_records(count),
        ColumnReader::FixedLenByteArrayColumnReader(r) => r.skip_records(count),
    }
    .map_err(crate::object_store::parquet_error_to_io)?;
    if skipped != count {
        return Err(exn::Exn::new(IoError::internal(format!(
            "Expected to skip {count} records, skipped {skipped}"
        ))));
    }
    Ok(())
}

pub(super) fn decode_column_chunk(
    reader: &mut ColumnReader,
    descr: &ColumnDescriptor,
    dt: &DataType,
    chunk: usize,
    scratch: &mut DecodeScratch,
) -> exn::Result<Vector, IoError> {
    if *dt == DataType::Null {
        return Ok(Vector::new_null(DataType::Null, chunk));
    }
    let max_def = descr.max_def_level();
    let def_levels = &mut scratch.def_levels;
    def_levels.clear();

    macro_rules! read_prim {
        ($r:expr, $vals_field:ident, $rust_ty:ty, $variant:ident) => {{
            let vals = &mut scratch.$vals_field;
            vals.clear();
            if vals.capacity() < chunk {
                vals.reserve(chunk - vals.len());
            }
            let mut read = 0usize;
            while read < chunk {
                let need = chunk - read;
                let defs = if max_def > 0 {
                    Some(&mut *def_levels)
                } else {
                    None
                };
                let (recs, _, _) = $r
                    .read_records(need, defs, None, vals)
                    .map_err(crate::object_store::parquet_error_to_io)?;
                if recs == 0 {
                    break;
                }
                read += recs;
            }
            if max_def == 0 || vals.len() == read {
                Ok(Vector::Flat(FlatVector::$variant {
                    values: goose_vector::AlignedBuffer::from_slice(vals),
                    nulls: None,
                }))
            } else {
                let mut out = MutableBuffer::<$rust_ty>::with_capacity(read);
                let mut nulls = MutableBitmap::with_capacity(read);
                let mut has_null = false;
                let mut v_idx = 0usize;
                for &d in def_levels.iter() {
                    if d == max_def {
                        nulls.push(true);
                        out.push(vals[v_idx]);
                        v_idx += 1;
                    } else {
                        has_null = true;
                        nulls.push(false);
                        out.push(Default::default());
                    }
                }
                Ok(Vector::Flat(FlatVector::$variant {
                    values: out.freeze(),
                    nulls: if has_null { Some(nulls.freeze()) } else { None },
                }))
            }
        }};
    }

    if let Some(encoding) = scalar_encoding(descr)? {
        return match (reader, encoding) {
            (ColumnReader::Int32ColumnReader(reader), ScalarEncoding::TimeMillis) => {
                read_converted(
                    reader,
                    &mut scratch.i32_vals,
                    def_levels,
                    max_def,
                    chunk,
                    dt,
                    |value| encoding.decode_i64(i64::from(*value)),
                )
            }
            (
                ColumnReader::Int64ColumnReader(reader),
                ScalarEncoding::TimestampMillis
                | ScalarEncoding::TimestampNanos
                | ScalarEncoding::TimeNanos,
            ) => read_converted(
                reader,
                &mut scratch.i64_vals,
                def_levels,
                max_def,
                chunk,
                dt,
                |value| encoding.decode_i64(*value),
            ),
            (ColumnReader::Int96ColumnReader(reader), ScalarEncoding::Int96) => read_converted(
                reader,
                &mut scratch.int96_vals,
                def_levels,
                max_def,
                chunk,
                dt,
                |value| Ok(ScalarValue::TimestampMicros(int96_to_micros(value.data())?)),
            ),
            (
                ColumnReader::FixedLenByteArrayColumnReader(reader),
                ScalarEncoding::Uuid | ScalarEncoding::Float16,
            ) => read_converted(
                reader,
                &mut scratch.fixed_len_byte_array_values,
                def_levels,
                max_def,
                chunk,
                dt,
                |value| encoding.decode(value.data()),
            ),
            _ => exn::bail!(IoError::data_corruption(
                "Unexpected storage for converted Parquet scalar"
            )),
        };
    }

    if let DataType::Decimal(p, s) = dt {
        macro_rules! decimal_values {
            ($reader:expr,$scratch:ident,$decode:expr) => {{
                let values = &mut scratch.$scratch;
                values.clear();
                let (mut rows, mut read) = (0, 0);
                while rows < chunk {
                    let (n, v, _) = $reader
                        .read_records(
                            chunk - rows,
                            (max_def > 0).then_some(&mut *def_levels),
                            None,
                            values,
                        )
                        .map_err(|e| IoError::internal(e.to_string()))?;
                    if n == 0 {
                        break;
                    }
                    rows += n;
                    read += v;
                }
                let mut coeffs = MutableBuffer::with_capacity(rows);
                let mut valid = MutableBitmap::with_capacity(rows);
                let mut index = 0;
                let limit = 10u128.pow(u32::from(*p));
                for i in 0..rows {
                    let present = max_def == 0 || def_levels[i] == max_def;
                    valid.push(present);
                    if present {
                        let value: i128 = ($decode)(&values[index]).map_err(IoError::from)?;
                        if value.unsigned_abs() >= limit {
                            return Err(exn::Exn::new(IoError::data_corruption(
                                "Parquet decimal exceeds declared precision",
                            )));
                        }
                        coeffs.push(value);
                        index += 1;
                    } else {
                        coeffs.push(0);
                    }
                }
                Ok(Vector::Flat(FlatVector::Decimal128 {
                    values: coeffs.freeze(),
                    precision: *p,
                    scale: *s,
                    nulls: (rows != read).then(|| valid.freeze()),
                }))
            }};
        }
        return match reader {
            ColumnReader::Int32ColumnReader(r) => {
                decimal_values!(r, i32_vals, |v: &i32| Ok::<_, goose_ir::IrError>(
                    i128::from(*v)
                ))
            }
            ColumnReader::Int64ColumnReader(r) => {
                decimal_values!(r, i64_vals, |v: &i64| Ok::<_, goose_ir::IrError>(
                    i128::from(*v)
                ))
            }
            ColumnReader::ByteArrayColumnReader(r) => {
                decimal_values!(r, byte_array_values, |v: &ByteArray| {
                    goose_ir::decimal::from_be_bytes(v.data())
                })
            }
            ColumnReader::FixedLenByteArrayColumnReader(r) => {
                decimal_values!(r, fixed_len_byte_array_values, |v: &FixedLenByteArray| {
                    goose_ir::decimal::from_be_bytes(v.data())
                })
            }
            _ => Err(exn::Exn::new(IoError::data_corruption(
                "Unsupported Parquet decimal physical type",
            ))),
        };
    }
    if let Some(storage) = crate::parquet_decoder::parquet_integer_storage(dt) {
        let raw: exn::Result<Vector, IoError> = match (reader, storage) {
            (ColumnReader::Int32ColumnReader(r), DataType::Int32) => {
                read_prim!(r, i32_vals, i32, Int32)
            }
            (ColumnReader::Int64ColumnReader(r), DataType::Int64) => {
                read_prim!(r, i64_vals, i64, Int64)
            }
            _ => exn::bail!(IoError::data_corruption(
                "Unexpected Parquet integer physical type"
            )),
        };
        return crate::parquet_decoder::decode_parquet_integer(raw?, dt);
    }
    match (reader, dt) {
        (ColumnReader::BoolColumnReader(r), DataType::Boolean) => {
            let bool_vals = &mut scratch.bool_vals;
            bool_vals.clear();
            let mut read = 0usize;
            while read < chunk {
                let need = chunk - read;
                let defs = if max_def > 0 {
                    Some(&mut *def_levels)
                } else {
                    None
                };
                let (recs, _, _) = r.read_records(need, defs, None, bool_vals).map_err(|e| {
                    IoError::data_corruption(format!("Parquet bool read error: {e}"))
                })?;
                if recs == 0 {
                    break;
                }
                read += recs;
            }
            if max_def == 0 || bool_vals.len() == read {
                Ok(Vector::Flat(FlatVector::Boolean {
                    values: Bitmap::from_bools(bool_vals),
                    nulls: None,
                    len: read,
                }))
            } else {
                let mut out = MutableBitmap::with_capacity(read);
                let mut nulls = MutableBitmap::with_capacity(read);
                let mut has_null = false;
                let mut v_idx = 0usize;
                for &d in def_levels.iter() {
                    if d == max_def {
                        nulls.push(true);
                        out.push(bool_vals[v_idx]);
                        v_idx += 1;
                    } else {
                        has_null = true;
                        nulls.push(false);
                        out.push(false);
                    }
                }
                Ok(Vector::Flat(FlatVector::Boolean {
                    values: out.freeze(),
                    nulls: if has_null { Some(nulls.freeze()) } else { None },
                    len: read,
                }))
            }
        }
        (ColumnReader::Int32ColumnReader(r), DataType::Int32) => {
            read_prim!(r, i32_vals, i32, Int32)
        }
        (ColumnReader::Int32ColumnReader(r), DataType::Date32) => {
            read_prim!(r, i32_vals, i32, Date32)
        }
        (ColumnReader::Int64ColumnReader(r), DataType::Int64) => {
            read_prim!(r, i64_vals, i64, Int64)
        }
        (ColumnReader::Int64ColumnReader(r), DataType::TimestampMicros) => {
            read_prim!(r, i64_vals, i64, TimestampMicros)
        }
        (ColumnReader::FloatColumnReader(r), DataType::Float32) => {
            read_prim!(r, f32_vals, f32, Float32)
        }
        (ColumnReader::DoubleColumnReader(r), DataType::Float64) => {
            read_prim!(r, f64_vals, f64, Float64)
        }
        (ColumnReader::ByteArrayColumnReader(r), DataType::Utf8 | DataType::Binary) => {
            read_and_build_bytes(
                &mut *r,
                &mut scratch.byte_array_values,
                ByteArray::data,
                *dt == DataType::Binary,
                def_levels,
                chunk,
                max_def,
            )
        }
        (ColumnReader::ByteArrayColumnReader(r), DataType::Variant) => {
            let byte_array_values = &mut scratch.byte_array_values;
            byte_array_values.clear();
            let mut read = 0usize;
            while read < chunk {
                let need = chunk - read;
                let defs = (max_def > 0).then_some(&mut *def_levels);
                let (recs, _, _) = r
                    .read_records(need, defs, None, byte_array_values)
                    .map_err(|e| {
                        IoError::data_corruption(format!("Parquet variant JSON read error: {e}"))
                    })?;
                if recs == 0 {
                    break;
                }
                read += recs;
            }
            let mut builder = goose_vector::VariantVectorBuilder::with_capacity(read);
            let mut vb = goose_ir::VariantBuilder::new();
            let push_json = |data: &[u8],
                             vb: &mut goose_ir::VariantBuilder,
                             builder: &mut goose_vector::VariantVectorBuilder|
             -> exn::Result<(), IoError> {
                let s = std::str::from_utf8(data).map_err(|e| {
                    IoError::data_corruption(format!("Invalid UTF-8 in parquet variant: {e}"))
                })?;
                vb.clear();
                goose_ir::variant::parse_json_into(s, vb).map_err(|e| {
                    IoError::data_corruption(format!("Invalid JSON in parquet variant: {e}"))
                })?;
                builder
                    .try_append_builder(vb)
                    .map_err(crate::error::from_vector)?;
                Ok(())
            };
            if max_def == 0 || byte_array_values.len() == read {
                for byte_array in byte_array_values.iter() {
                    push_json(byte_array.data(), &mut vb, &mut builder)?;
                }
            } else {
                let mut v_idx = 0usize;
                for &d in def_levels.iter() {
                    if d == max_def {
                        push_json(byte_array_values[v_idx].data(), &mut vb, &mut builder)?;
                        v_idx += 1;
                    } else {
                        builder.append_null();
                    }
                }
            }
            byte_array_values.clear();
            Ok(Vector::Flat(builder.finish()))
        }
        (ColumnReader::FixedLenByteArrayColumnReader(r), DataType::Utf8 | DataType::Binary) => {
            read_and_build_bytes(
                &mut *r,
                &mut scratch.fixed_len_byte_array_values,
                |flba| flba.data(),
                *dt == DataType::Binary,
                def_levels,
                chunk,
                max_def,
            )
        }
        (_, other_dt) => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Parquet column reader mismatch for target DataType {other_dt:?}"
        )))),
    }
}

fn read_converted<T: parquet::data_type::DataType>(
    reader: &mut parquet::column::reader::ColumnReaderImpl<T>,
    raw: &mut Vec<T::T>,
    def_levels: &mut Vec<i16>,
    max_def: i16,
    chunk: usize,
    dt: &DataType,
    decode: impl Fn(&T::T) -> exn::Result<ScalarValue, IoError>,
) -> exn::Result<Vector, IoError> {
    raw.clear();
    let mut rows = 0;
    while rows < chunk {
        let (read, _, _) = reader
            .read_records(
                chunk - rows,
                (max_def > 0).then_some(&mut *def_levels),
                None,
                raw,
            )
            .map_err(crate::object_store::parquet_error_to_io)?;
        if read == 0 {
            break;
        }
        rows += read;
    }
    let values = if max_def == 0 || raw.len() == rows {
        raw.iter()
            .map(decode)
            .collect::<exn::Result<Vec<_>, IoError>>()?
    } else {
        let mut iter = raw.iter();
        let mut values = Vec::with_capacity(rows);
        for &level in def_levels.iter() {
            if level == max_def {
                let value = iter
                    .next()
                    .ok_or_else(|| IoError::data_corruption("Missing Parquet scalar"))?;
                values.push(decode(value)?);
            } else {
                values.push(ScalarValue::Null(dt.clone()));
            }
        }
        values
    };
    Vector::from_scalars(dt, &values).map_err(crate::error::from_vector)
}

fn read_and_build_bytes<T: parquet::data_type::DataType>(
    r: &mut parquet::column::reader::ColumnReaderImpl<T>,
    values: &mut Vec<T::T>,
    as_bytes: fn(&T::T) -> &[u8],
    binary: bool,
    def_levels: &mut Vec<i16>,
    chunk: usize,
    max_def: i16,
) -> exn::Result<Vector, IoError> {
    values.clear();
    let mut read = 0usize;
    while read < chunk {
        let need = chunk - read;
        let defs = (max_def > 0).then_some(&mut *def_levels);
        let (recs, _, _) = r
            .read_records(need, defs, None, values)
            .map_err(crate::object_store::parquet_error_to_io)?;
        if recs == 0 {
            break;
        }
        read += recs;
    }
    if binary {
        let mut builder = goose_vector::BinaryViewBuilder::with_capacity(read);
        let mut dense = values.iter();
        for row in 0..read {
            if max_def > 0 && def_levels.get(row) != Some(&max_def) {
                builder.append_null();
            } else {
                let value = dense
                    .next()
                    .ok_or_else(|| IoError::data_corruption("Missing Parquet binary value"))?;
                builder
                    .try_append(as_bytes(value))
                    .map_err(crate::error::from_vector)?;
            }
        }
        values.clear();
        return Ok(Vector::Flat(builder.finish()));
    }
    let mut builder = StringViewBuilder::with_capacity(read);
    let append_bytes = |builder: &mut StringViewBuilder, raw: &[u8]| -> exn::Result<(), IoError> {
        let s = std::str::from_utf8(raw)
            .map_err(|e| IoError::data_corruption(format!("Invalid UTF-8 in parquet: {e}")))?;
        builder
            .try_append_str(s)
            .map_err(crate::error::from_vector)?;
        Ok(())
    };
    if max_def == 0 || values.len() == read {
        for item in values.iter() {
            append_bytes(&mut builder, as_bytes(item))?;
        }
    } else {
        let mut v_idx = 0usize;
        for &d in def_levels.iter() {
            if d == max_def {
                append_bytes(&mut builder, as_bytes(&values[v_idx]))?;
                v_idx += 1;
            } else {
                builder.append_null();
            }
        }
    }
    values.clear();
    Ok(Vector::Flat(builder.finish()))
}
