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
use std::io::Cursor;
use std::io::Seek;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;

use exn::Result;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::catalog::MergedColumnSummary;
use super::catalog::OwnedTableEntry;
use super::catalog_generated::goose::format as fb;
use super::codec::CodecChoice;
use super::encoding::EncodingChoice;
use super::encoding::fixed_bytes;
use super::encoding::lane_payload;
use super::io_error;
use super::paged::PagedColumnMeta;
use super::paged::write_paged_column;
use super::schema::TableHll;
use crate::IoError;
use crate::adaptive_encoder::EncoderProfile;

pub(super) const READ_BATCH_ROWS: usize = 65_536;
pub(super) const MAX_STRIPE_ROWS: usize = 1_048_576;
const STRIPE_ALIGNMENT: usize = 4096;
const HARD_MAX_STRIPE_BYTES: usize = 64 << 20;
/// Rows the writer sizes at once when no stripe boundary can fall among them, so buffering a
/// batch costs one pass per column instead of one pass per row.
const SIZING_CHUNK_ROWS: usize = STRIPE_ALIGNMENT;
/// Fewest stripe rows whose column chunks encode on parallel threads; smaller stripes encode
/// faster than threads start.
const MIN_PARALLEL_ENCODE_ROWS: usize = 4096;

#[derive(Clone, Copy, Debug)]
pub(super) struct StripeSizing {
    pub(super) target_stripe_bytes: usize,
    pub(super) target_column_chunk_bytes: usize,
    exact_rows: Option<usize>,
}

impl Default for StripeSizing {
    fn default() -> Self {
        Self {
            target_stripe_bytes: 64 << 20,
            target_column_chunk_bytes: 16 << 20,
            exact_rows: None,
        }
    }
}

impl StripeSizing {
    pub(super) fn with_exact_rows(mut self, rows: Option<usize>) -> Result<Self, IoError> {
        if rows.is_some_and(|n| !(1..=MAX_STRIPE_ROWS).contains(&n)) {
            exn::bail!(IoError::invalid_sql(
                "Goose stripe_rows must be between 1 and 1048576"
            ));
        }
        self.exact_rows = rows;
        Ok(self)
    }

    /// Without `exact_rows`, a stripe closes when its estimated size reaches the stripe or
    /// column chunk byte target, at a row count aligned to `STRIPE_ALIGNMENT`, or at
    /// `MAX_STRIPE_ROWS`. Narrow columns therefore produce up to 1,048,576-row stripes.
    fn should_flush(self, rows: usize, total: usize, largest_column: usize) -> bool {
        const MIN_STRIPE_ROWS: usize = 2048;

        if let Some(exact) = self.exact_rows {
            return rows == exact;
        }
        if rows == MAX_STRIPE_ROWS {
            return true;
        }
        let byte_limit_hit =
            total >= self.target_stripe_bytes || largest_column >= self.target_column_chunk_bytes;
        if !byte_limit_hit {
            return false;
        }
        rows >= MIN_STRIPE_ROWS
            && (rows < STRIPE_ALIGNMENT || rows.is_multiple_of(STRIPE_ALIGNMENT))
    }

    /// Whether `should_flush` or the hard stripe limit could hold at any row count up to `rows`,
    /// given the sizes at `rows`. Sizes never shrink as rows are added, so `false` proves that
    /// buffering every one of those rows closes no stripe.
    fn may_flush_within(self, rows: usize, total: usize, largest_column: usize) -> bool {
        total > HARD_MAX_STRIPE_BYTES
            || match self.exact_rows {
                Some(exact) => rows >= exact,
                None => {
                    rows >= MAX_STRIPE_ROWS
                        || total >= self.target_stripe_bytes
                        || largest_column >= self.target_column_chunk_bytes
                }
            }
    }
}

#[derive(Clone)]
pub(super) struct StripeOptions {
    pub(super) profile: EncoderProfile,
    pub(super) codec: CodecChoice,
    pub(super) column_options: BTreeMap<String, (EncodingChoice, CodecChoice)>,
    pub(super) sizing: StripeSizing,
    pub(super) page_rows: usize,
}

impl Default for StripeOptions {
    fn default() -> Self {
        Self {
            profile: EncoderProfile::default(),
            codec: CodecChoice::default(),
            column_options: BTreeMap::new(),
            sizing: StripeSizing::default(),
            page_rows: super::paged::V2_PAGE_ROWS,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DistinctCount {
    Exact(u64),
    Approximate(u64),
}

#[derive(Clone, Debug)]
pub(super) struct StripeMeta {
    pub(super) stripe_id: u64,
    pub(super) num_rows: u64,
    pub(super) columns: Vec<ColumnChunkMeta>,
}

#[derive(Clone, Debug)]
pub(super) struct ColumnChunkMeta {
    pub(super) uncompressed_len: u64,
    pub(super) logical_bytes: u64,
    pub(super) null_count: u64,
    pub(super) distinct_count: Option<DistinctCount>,
    pub(super) min: Option<ScalarValue>,
    pub(super) max: Option<ScalarValue>,
    pub(super) paged: PagedColumnMeta,
    /// Data-area span of the chunk's optional stripe Bloom filter (see `skip_index`).
    pub(super) bloom: Option<BlockSpan>,
    /// Data-area span of the chunk's optional page-level dictionary bitmap (see `skip_index`).
    pub(super) page_dict_mask: Option<BlockSpan>,
    pub(super) metadata: BTreeMap<String, String>,
}

impl ColumnChunkMeta {
    /// Data-area bytes of the chunk, including its skip indexes.
    pub(super) fn storage_bytes(&self) -> u64 {
        let index_bytes = |s: Option<BlockSpan>| s.map_or(0, |b| u64::from(b.compressed_len));
        self.paged
            .storage_bytes()
            .saturating_add(index_bytes(self.bloom))
            .saturating_add(index_bytes(self.page_dict_mask))
    }

    pub(super) fn effective_bytes(&self) -> u64 {
        self.logical_bytes.max(self.uncompressed_len)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BlockSpan {
    pub(super) offset: u64,
    pub(super) compressed_len: u32,
    pub(super) uncompressed_len: u32,
    pub(super) crc32: u32,
}

impl BlockSpan {
    pub(super) fn from_fb(s: &fb::BlockSpan) -> Self {
        Self {
            offset: s.offset(),
            compressed_len: s.compressed_len(),
            uncompressed_len: s.uncompressed_len(),
            crc32: s.crc32(),
        }
    }

    pub(super) fn to_fb(self) -> fb::BlockSpan {
        fb::BlockSpan::new(
            self.offset,
            self.compressed_len,
            self.uncompressed_len,
            self.crc32,
            0,
        )
    }

    pub(super) fn verify(&self, bytes: &[u8]) -> Result<(), IoError> {
        if bytes.len() != self.compressed_len as usize || crc32fast::hash(bytes) != self.crc32 {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose column block checksum"
            ));
        }
        Ok(())
    }
}

/// Threads encoding stripe columns across the process. Concurrent writers, such as the drivers
/// of one sink, share the host's parallelism instead of each spawning a thread per core.
static ACTIVE_STRIPE_ENCODE_THREADS: AtomicUsize = AtomicUsize::new(0);

/// Encoder threads a stripe write holds from a shared count until it is dropped, including
/// during a panic.
struct EncodeThreads<'a> {
    active: &'a AtomicUsize,
    count: usize,
}

impl<'a> EncodeThreads<'a> {
    /// Takes up to `want` threads while at most `budget` are active. A writer that would get
    /// fewer than two takes none and encodes on its own thread.
    fn acquire(active: &'a AtomicUsize, budget: usize, want: usize) -> Self {
        let mut current = active.load(Ordering::Acquire);
        loop {
            let count = want.min(budget.saturating_sub(current));
            if count < 2 {
                return Self { active, count: 0 };
            }
            match active.compare_exchange_weak(
                current,
                current + count,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Self { active, count },
                Err(actual) => current = actual,
            }
        }
    }
}

impl Drop for EncodeThreads<'_> {
    fn drop(&mut self) {
        if self.count > 0 {
            self.active.fetch_sub(self.count, Ordering::AcqRel);
        }
    }
}

pub(super) fn write_stripe(
    out: &mut (impl Seek + Write),
    schema: &Schema,
    batch: &RowVector,
    options: &StripeOptions,
) -> Result<(StripeMeta, Vec<Option<TableHll>>), IoError> {
    let budget = GlobalContext::current().available_parallelism();
    let want = if batch.num_rows >= MIN_PARALLEL_ENCODE_ROWS && schema.len() >= 2 {
        budget.min(schema.len())
    } else {
        0
    };
    let threads = EncodeThreads::acquire(&ACTIVE_STRIPE_ENCODE_THREADS, budget, want);
    write_stripe_with_threads(out, schema, batch, options, threads.count.max(1))
}

/// Writes one stripe: its column chunks in column order, then a region holding the chunks'
/// Bloom filters. With `threads > 1` the chunks encode concurrently into memory and each is
/// written once it and every earlier chunk are ready, so the bytes match a sequential write and
/// the first failing column, in column order, determines the error.
pub(super) fn write_stripe_with_threads(
    out: &mut (impl Seek + Write),
    schema: &Schema,
    batch: &RowVector,
    options: &StripeOptions,
    threads: usize,
) -> Result<(StripeMeta, Vec<Option<TableHll>>), IoError> {
    let num_cols = schema.len();
    if batch.columns.len() != num_cols {
        exn::bail!(IoError::type_mismatch(
            "Batch schema does not match Goose table"
        ));
    }
    let mut columns = Vec::with_capacity(num_cols);
    let mut hlls = Vec::with_capacity(num_cols);
    if threads <= 1 || num_cols <= 1 {
        for (field, vector) in schema.fields.iter().zip(&batch.columns) {
            let (column, hll) = encode_column(out, field, vector, options)?;
            columns.push(column);
            hlls.push(hll);
        }
    } else {
        let next = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            for _ in 0..threads.min(num_cols) {
                let tx = tx.clone();
                let (next, failed) = (&next, &failed);
                scope.spawn(move || {
                    loop {
                        let idx = next.fetch_add(1, Ordering::Relaxed);
                        if idx >= num_cols || failed.load(Ordering::Relaxed) {
                            break;
                        }
                        let mut buf = Cursor::new(Vec::new());
                        let res = encode_column(
                            &mut buf,
                            &schema.fields[idx],
                            &batch.columns[idx],
                            options,
                        );
                        if res.is_err() {
                            failed.store(true, Ordering::Relaxed);
                        }
                        if tx.send((idx, res.map(|r| (buf.into_inner(), r)))).is_err() {
                            break;
                        }
                    }
                });
            }
            drop(tx);
            let mut ready: Vec<Option<_>> = (0..num_cols).map(|_| None).collect();
            let mut written = 0;
            let outcome = (|| -> Result<(), IoError> {
                for (idx, res) in &rx {
                    ready[idx] = Some(res);
                    while let Some(res) = ready.get_mut(written).and_then(Option::take) {
                        let (bytes, (mut column, hll)) = res?;
                        let base = out.stream_position().map_err(io_error)?;
                        out.write_all(&bytes).map_err(io_error)?;
                        relocate(&mut column, base);
                        columns.push(column);
                        hlls.push(hll);
                        written += 1;
                    }
                }
                if written != num_cols {
                    exn::bail!(IoError::internal("A Goose column encoder stopped early"));
                }
                Ok(())
            })();
            if outcome.is_err() {
                failed.store(true, Ordering::Relaxed);
            }
            outcome
        })?;
    }
    // The stripe's Bloom filters follow its column chunks so planning can read them with one
    // request, and only when a predicate probes them.
    for col in &mut columns {
        if let Some(bytes) = col.paged.bloom_filter.take() {
            col.bloom = Some(write_span(out, &bytes)?);
        }
    }
    Ok((
        StripeMeta {
            stripe_id: 0,
            num_rows: batch.num_rows as u64,
            columns,
        },
        hlls,
    ))
}

/// Encodes one column chunk at the current position of `out`. Any page-level dictionary bitmap
/// is written immediately after the column's `page_index` (outside the `[data .. page_index]`
/// unfiltered whole-column span, yet adjacent to `[dict .. page_index]` so filtered scans fetch
/// them in one range read with zero gap bridging). The chunk's Bloom filter stays in
/// `paged.bloom_filter` until the stripe writes its filter region.
fn encode_column(
    out: &mut (impl Seek + Write),
    field: &Field,
    vector: &Arc<Vector>,
    options: &StripeOptions,
) -> Result<(ColumnChunkMeta, Option<TableHll>), IoError> {
    if vector.data_type() != field.data_type {
        exn::bail!(IoError::type_mismatch(format!(
            "Invalid type for Goose column '{}'",
            field.name
        )));
    }
    let (encoding_choice, codec_choice) = options
        .column_options
        .get(&field.name)
        .copied()
        .unwrap_or((EncodingChoice::Auto, options.codec));
    let res = write_paged_column(
        out,
        field,
        vector,
        encoding_choice,
        codec_choice,
        options.profile,
        options.page_rows,
    )?;
    let mut paged = res.meta;
    let page_dict_mask = paged
        .page_dict_masks
        .take()
        .map(|bytes| write_span(out, &bytes))
        .transpose()?;
    let column = ColumnChunkMeta {
        uncompressed_len: res.uncompressed_len,
        logical_bytes: res.logical_bytes,
        null_count: res.null_count,
        distinct_count: res.distinct_count,
        min: res.min,
        max: res.max,
        paged,
        bloom: None,
        page_dict_mask,
        metadata: BTreeMap::new(),
    };
    Ok((column, res.hll))
}

/// Moves the spans of a chunk encoded at offset zero to start at `base`.
fn relocate(col: &mut ColumnChunkMeta, base: u64) {
    let meta = &mut col.paged;
    meta.data_offset += base;
    meta.page_index.offset += base;
    for span in [
        &mut meta.dict,
        &mut meta.fsst,
        &mut meta.zstd_dict,
        &mut col.page_dict_mask,
    ]
    .into_iter()
    .flatten()
    {
        span.offset += base;
    }
}

/// Appends `bytes` as one uncompressed checksummed block.
fn write_span(out: &mut (impl Seek + Write), bytes: &[u8]) -> Result<BlockSpan, IoError> {
    let offset = out.stream_position().map_err(io_error)?;
    let len = u32::try_from(bytes.len())
        .map_err(|_| IoError::overflow("Goose skip index exceeds 4 GiB"))?;
    out.write_all(bytes).map_err(io_error)?;
    Ok(BlockSpan {
        offset,
        compressed_len: len,
        uncompressed_len: len,
        crc32: crc32fast::hash(bytes),
    })
}

/// Payload bytes of rows `start..end` of `vector` and whether any of them is NULL. Only
/// variable-width values carry payload beyond their fixed lane.
fn range_size(vector: &Vector, start: usize, end: usize) -> (usize, bool) {
    let payload = if matches!(
        vector.data_type(),
        DataType::Utf8 | DataType::Binary | DataType::Variant
    ) {
        (start..end)
            .map(|row| lane_payload(vector, row))
            .fold(0usize, usize::saturating_add)
    } else {
        0
    };
    let has_nulls = vector.may_have_nulls() && (start..end).any(|row| vector.is_null(row));
    (payload, has_nulls)
}

#[derive(Clone, Copy, Default)]
struct ColumnSize {
    payload: usize,
    has_nulls: bool,
}

/// Accumulates stripes during a write/append transaction and tracks delta summaries
/// so append-only commits can emit delta FlatBuffers without rewriting existing stripes.
pub(super) struct StripeDeltaCollector {
    pub(super) next_stripe_id: u64,
    pub(super) stripes: Vec<StripeMeta>,
    pub(super) summaries: Vec<MergedColumnSummary>,
    pub(super) added_rows: u64,
    pub(super) added_storage_bytes: u64,
}

impl StripeDeltaCollector {
    pub(super) fn new(start_stripe_id: u64, num_cols: usize) -> Self {
        Self {
            next_stripe_id: start_stripe_id,
            stripes: Vec::new(),
            summaries: vec![MergedColumnSummary::default(); num_cols],
            added_rows: 0,
            added_storage_bytes: 0,
        }
    }

    pub(super) fn push(
        &mut self,
        mut stripe: StripeMeta,
        hlls: &[Option<TableHll>],
    ) -> Result<(), IoError> {
        stripe.stripe_id = self.next_stripe_id;
        self.next_stripe_id = self
            .next_stripe_id
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Goose stripe ID overflow"))?;
        self.added_rows = self.added_rows.saturating_add(stripe.num_rows);
        for (idx, col) in stripe.columns.iter().enumerate() {
            self.added_storage_bytes = self.added_storage_bytes.saturating_add(col.storage_bytes());
            if let Some(summary) = self.summaries.get_mut(idx) {
                let regs = hlls
                    .get(idx)
                    .and_then(|o| o.as_ref())
                    .map(|h| h.regs.as_slice());
                summary.record_stripe_col(col, stripe.num_rows, regs);
            }
        }
        self.stripes.push(stripe);
        Ok(())
    }
}

pub(super) struct StripeWriter {
    schema: Arc<Schema>,
    pending: Vec<RowVector>,
    pending_rows: usize,
    /// Estimated encoded-input size of the buffered rows, as compared with the size targets.
    pending_bytes: usize,
    widths: Vec<ColumnSize>,
    options: StripeOptions,
}

impl StripeWriter {
    pub(super) fn new(schema: &Schema, options: StripeOptions) -> Self {
        Self {
            schema: Arc::new(schema.clone()),
            pending: Vec::new(),
            pending_rows: 0,
            pending_bytes: 0,
            widths: vec![ColumnSize::default(); schema.len()],
            options,
        }
    }

    /// Estimated size of the rows buffered for the next stripe.
    pub(super) fn pending_bytes(&self) -> usize {
        self.pending_bytes
    }

    pub(super) fn push_to_table(
        &mut self,
        out: &mut (impl Seek + Write),
        table: &mut OwnedTableEntry,
        batch: &RowVector,
    ) -> Result<(), IoError> {
        self.push_with(out, batch, |stripe, hlls| table.push_stripe(stripe, hlls))
    }

    pub(super) fn flush_to_table(
        &mut self,
        out: &mut (impl Seek + Write),
        table: &mut OwnedTableEntry,
    ) -> Result<(), IoError> {
        self.flush_with(out, |stripe, hlls| table.push_stripe(stripe, hlls))
    }

    pub(super) fn push_to_delta(
        &mut self,
        out: &mut (impl Seek + Write),
        collector: &mut StripeDeltaCollector,
        batch: &RowVector,
    ) -> Result<(), IoError> {
        self.push_with(out, batch, |stripe, hlls| collector.push(stripe, hlls))
    }

    pub(super) fn flush_to_delta(
        &mut self,
        out: &mut (impl Seek + Write),
        collector: &mut StripeDeltaCollector,
    ) -> Result<(), IoError> {
        self.flush_with(out, |stripe, hlls| collector.push(stripe, hlls))
    }

    fn push_with(
        &mut self,
        out: &mut (impl Seek + Write),
        batch: &RowVector,
        mut emit: impl FnMut(StripeMeta, &[Option<TableHll>]) -> Result<(), IoError>,
    ) -> Result<(), IoError> {
        if batch.schema.len() != self.schema.len()
            || batch
                .schema
                .fields
                .iter()
                .zip(&self.schema.fields)
                .any(|(src, dst)| src.data_type != dst.data_type)
        {
            exn::bail!(IoError::type_mismatch(
                "Batch schema does not match Goose table"
            ));
        }
        let batch = batch.compact();
        let mut start = 0;
        let mut row = 0;
        let mut next_widths = vec![ColumnSize::default(); self.widths.len()];
        while row < batch.num_rows {
            // Buffer a chunk of rows at once when no stripe boundary can fall inside it.
            let chunk_end = row.saturating_add(SIZING_CHUNK_ROWS).min(batch.num_rows);
            let rows = self.pending_rows + (chunk_end - row);
            let (total, largest_column) = self.measure(&batch, row, chunk_end, &mut next_widths);
            if !self
                .options
                .sizing
                .may_flush_within(rows, total, largest_column)
            {
                std::mem::swap(&mut self.widths, &mut next_widths);
                self.pending_rows = rows;
                self.pending_bytes = total;
                row = chunk_end;
                continue;
            }
            // Otherwise find the boundary row by row.
            while row < chunk_end {
                let rows = self.pending_rows + 1;
                let (total, largest_column) = self.measure(&batch, row, row + 1, &mut next_widths);
                if total > HARD_MAX_STRIPE_BYTES {
                    if self.pending_rows == 0 {
                        exn::bail!(IoError::overflow(
                            "A Goose row exceeds the 64 MiB stripe limit"
                        ));
                    }
                    if self.options.sizing.exact_rows.is_some() {
                        exn::bail!(IoError::overflow(
                            "Configured stripe_rows exceeds the 64 MiB stripe limit"
                        ));
                    }
                    if row > start {
                        self.pending.push(batch.slice(start, row - start));
                    }
                    self.flush_with(out, &mut emit)?;
                    start = row;
                    break;
                }
                std::mem::swap(&mut self.widths, &mut next_widths);
                self.pending_rows = rows;
                self.pending_bytes = total;
                row += 1;
                if self
                    .options
                    .sizing
                    .should_flush(rows, total, largest_column)
                {
                    self.pending.push(batch.slice(start, row - start));
                    self.flush_with(out, &mut emit)?;
                    start = row;
                    break;
                }
            }
        }
        if row > start {
            self.pending.push(batch.slice(start, row - start));
        }
        Ok(())
    }

    /// Sizes of the buffered rows plus rows `start..end` of `batch`: writes each column's size to
    /// `next` and returns the estimated stripe size and its largest column.
    fn measure(
        &self,
        batch: &RowVector,
        start: usize,
        end: usize,
        next: &mut [ColumnSize],
    ) -> (usize, usize) {
        let rows = self.pending_rows + (end - start);
        let mut total = 0usize;
        let mut largest_column = 0;
        for (((current, next), field), vector) in self
            .widths
            .iter()
            .zip(next)
            .zip(&self.schema.fields)
            .zip(&batch.columns)
        {
            let (payload, has_nulls) = range_size(vector, start, end);
            let payload = current.payload.saturating_add(payload);
            let has_nulls = current.has_nulls || has_nulls;
            *next = ColumnSize { payload, has_nulls };
            let validity = if has_nulls { rows.div_ceil(8) } else { 0 };
            let column = fixed_bytes(&field.data_type, rows)
                .saturating_add(payload)
                .saturating_add(validity);
            total = total.saturating_add(column);
            largest_column = largest_column.max(column);
        }
        (total, largest_column)
    }

    fn flush_with(
        &mut self,
        out: &mut (impl Seek + Write),
        mut emit: impl FnMut(StripeMeta, &[Option<TableHll>]) -> Result<(), IoError>,
    ) -> Result<(), IoError> {
        if self.pending_rows > 0 {
            let batch = RowVector::concat(self.schema.clone(), &self.pending)
                .map_err(IoError::from_vector)?;
            let (stripe, hlls) = write_stripe(out, &self.schema, &batch, &self.options)?;
            emit(stripe, &hlls)?;
            self.pending.clear();
            self.pending_rows = 0;
            self.pending_bytes = 0;
            self.widths.fill(ColumnSize::default());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::EncodeThreads;

    #[test]
    fn concurrent_stripe_writers_share_one_encoder_budget() {
        const BUDGET: usize = 8;
        const WRITERS: usize = 16;
        let active = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let held = Barrier::new(WRITERS);
        let counts = std::thread::scope(|scope| {
            let writers: Vec<_> = (0..WRITERS)
                .map(|_| {
                    scope.spawn(|| {
                        let threads = EncodeThreads::acquire(&active, BUDGET, 3);
                        peak.fetch_max(active.load(Ordering::Acquire), Ordering::AcqRel);
                        // Every writer holds its threads at once.
                        held.wait();
                        threads.count
                    })
                })
                .collect();
            writers
                .into_iter()
                .map(|writer| writer.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert!(peak.load(Ordering::Acquire) <= BUDGET);
        // Two writers get three threads, a third gets the remaining two, and the rest encode
        // on their own threads.
        let mut counts = counts;
        counts.sort_unstable();
        assert_eq!(counts[WRITERS - 3..], [2, 3, 3]);
        assert!(counts[..WRITERS - 3].iter().all(|&count| count == 0));
        assert_eq!(active.load(Ordering::Acquire), 0);

        // A lone writer gets every thread it wants, and a panic returns them.
        let lone = EncodeThreads::acquire(&active, BUDGET, BUDGET);
        assert_eq!(lone.count, BUDGET);
        assert_eq!(EncodeThreads::acquire(&active, BUDGET, BUDGET).count, 0);
        drop(lone);
        let unwound = std::panic::catch_unwind(|| {
            let _threads = EncodeThreads::acquire(&active, BUDGET, BUDGET);
            panic!("encode failed");
        });
        assert!(unwound.is_err());
        assert_eq!(active.load(Ordering::Acquire), 0);
    }
}
