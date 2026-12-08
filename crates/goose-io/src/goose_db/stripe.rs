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
use std::io::Seek;
use std::io::Write;
use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::MutableAlignedSlab;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::catalog::MergedColumnSummary;
use super::catalog::OwnedTableEntry;
use super::catalog_generated::goose::format as fb;
use super::codec::CodecChoice;
use super::codec::ColumnCodec;
use super::encoding::fixed_bytes;
use super::encoding::lane_payload;
use super::encoding::ColumnEncoding;
use super::encoding::EncodingChoice;
use super::io_error;
use super::paged::write_paged_column;
use super::paged::PagedColumnMeta;
use super::schema::micros_to_nanos;
use super::schema::TableHll;
use super::DATA_START;
use crate::adaptive_encoder::EncoderProfile;
use crate::IoError;
use crate::PreadFile;

const BLOCK_BYTES: usize = 4 << 20;
pub(super) const READ_BATCH_ROWS: usize = 65_536;
pub(super) const MAX_STRIPE_ROWS: usize = 1_048_576;
const STRIPE_ALIGNMENT: usize = 4096;
const HARD_MAX_STRIPE_BYTES: usize = 64 << 20;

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

    fn should_flush(self, rows: usize, total: usize, largest_column: usize) -> bool {
        const MIN_STRIPE_ROWS: usize = 2048;
        const DEFAULT_MAX_STRIPE_ROWS: usize = 131_072;

        if let Some(exact) = self.exact_rows {
            return rows == exact;
        }
        if rows == DEFAULT_MAX_STRIPE_ROWS {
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
pub(super) enum ColumnLayout {
    Paged(PagedColumnMeta),
    Blocks {
        codec: ColumnCodec,
        encoding: ColumnEncoding,
        blocks: Vec<BlockSpan>,
    },
}

impl ColumnLayout {
    pub(super) fn validate_blocks(
        codec: ColumnCodec,
        blocks: &[BlockSpan],
        uncompressed_len: u64,
        end: u64,
    ) -> Result<(), IoError> {
        let mut next_offset = blocks.first().map(|b| b.offset).unwrap_or(0);
        let mut total = 0u64;
        for block in blocks {
            let uncompressed = block.uncompressed_len as usize;
            if block.offset < DATA_START
                || block.offset != next_offset
                || uncompressed == 0
                || uncompressed > BLOCK_BYTES
                || !codec.accepts_block(block.compressed_len as usize, uncompressed)
            {
                exn::bail!(IoError::data_corruption("Invalid Goose column block"));
            }
            next_offset = block
                .offset
                .checked_add(u64::from(block.compressed_len))
                .filter(|&offset| offset <= end)
                .ok_or_else(|| IoError::data_corruption("Goose block exceeds committed data"))?;
            total = total
                .checked_add(u64::from(block.uncompressed_len))
                .ok_or_else(|| IoError::data_corruption("Goose column length overflow"))?;
        }
        if total == 0 || total != uncompressed_len {
            exn::bail!(IoError::data_corruption("Invalid Goose column block size"));
        }
        Ok(())
    }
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
    pub(super) layout: ColumnLayout,
    pub(super) metadata: BTreeMap<String, String>,
}

impl ColumnChunkMeta {
    pub(super) fn storage_bytes(&self) -> u64 {
        match &self.layout {
            ColumnLayout::Paged(paged) => paged.storage_bytes(),
            ColumnLayout::Blocks { blocks, .. } => blocks.iter().fold(0u64, |acc, b| {
                acc.saturating_add(u64::from(b.compressed_len))
            }),
        }
    }

    pub(super) fn effective_bytes(&self) -> u64 {
        self.logical_bytes.max(self.uncompressed_len)
    }

    pub(super) fn read_payload(
        &self,
        direct: Option<&PreadFile>,
        buffered: &mut impl Iterator<Item = Bytes>,
    ) -> Result<MutableAlignedSlab, IoError> {
        let ColumnLayout::Blocks { codec, blocks, .. } = &self.layout else {
            exn::bail!(IoError::internal(
                "read_payload called on paged Goose column"
            ));
        };
        let size = self.uncompressed_len as usize;
        let mut payload = goose_vector::MutableBuffer::with_capacity(size);
        let mut scratch = Vec::new();
        for block in blocks {
            let len = block.uncompressed_len as usize;
            let bytes = if let Some(file) = direct {
                file.read_column_chunk(block.offset, block.compressed_len as usize)?
                    .data()
                    .clone()
            } else {
                buffered
                    .next()
                    .ok_or_else(|| IoError::data_corruption("Missing Goose block"))?
            };
            block.verify(&bytes)?;
            if *codec == ColumnCodec::Uncompressed {
                if bytes.len() != len {
                    exn::bail!(IoError::data_corruption(
                        "Invalid uncompressed Goose block length"
                    ));
                }
                payload.extend_from_slice(&bytes);
            } else {
                scratch.resize(len, 0);
                codec.decompress(&bytes, &mut scratch)?;
                payload.extend_from_slice(&scratch);
            }
        }
        if payload.len() != size {
            exn::bail!(IoError::data_corruption("Invalid Goose payload length"));
        }
        Ok(payload.into())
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

/// Paged columns and zone-map bounds store timestamps as i64 nanoseconds, which cover
/// 1677-09-21 to 2262-04-11. A column holding a timestamp outside that range is written in the
/// block layout, which keeps microseconds, and without bounds.
fn exceeds_nanosecond_range(vector: &Vector) -> bool {
    vector.data_type() == DataType::TimestampMicros
        && (0..vector.len()).any(|row| {
            !vector.is_null(row)
                && matches!(
                    vector.get_scalar(row),
                    ScalarValue::TimestampMicros(micros) if micros_to_nanos(micros).is_err()
                )
        })
}

fn is_nan(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Float32(value) => value.is_nan(),
        ScalarValue::Float64(value) => value.is_nan(),
        _ => false,
    }
}

pub(super) fn write_stripe(
    out: &mut (impl Seek + Write),
    schema: &Schema,
    batch: &RowVector,
    options: &StripeOptions,
) -> Result<(StripeMeta, Vec<Option<TableHll>>), IoError> {
    let mut columns = Vec::with_capacity(schema.len());
    let mut hlls = Vec::with_capacity(schema.len());
    for (field, vector) in schema.fields.iter().zip(&batch.columns) {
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
        let nanosecond_overflow = exceeds_nanosecond_range(vector);
        let use_paged = !matches!(
            encoding_choice,
            EncodingChoice::Frame | EncodingChoice::Physical(ColumnEncoding::ByteStreamSplit)
        ) && !matches!(codec_choice, CodecChoice::Explicit(ColumnCodec::Snappy))
            && !nanosecond_overflow;
        if use_paged {
            let res = write_paged_column(
                out,
                field,
                vector,
                encoding_choice,
                codec_choice,
                options.profile,
                options.page_rows,
            )?;
            columns.push(ColumnChunkMeta {
                uncompressed_len: res.uncompressed_len,
                logical_bytes: res.logical_bytes,
                null_count: res.null_count,
                distinct_count: res.distinct_count,
                min: res.min,
                max: res.max,
                layout: ColumnLayout::Paged(res.meta),
                metadata: BTreeMap::new(),
            });
            hlls.push(res.hll);
            continue;
        }
        let mut min: Option<ScalarValue> = None;
        let mut max: Option<ScalarValue> = None;
        let mut ordered = !matches!(field.data_type, DataType::Variant) && !nanosecond_overflow;
        let mut null_count = 0;
        let mut logical_bytes = fixed_bytes(&field.data_type, batch.num_rows);
        for i in 0..batch.num_rows {
            if vector.is_null(i) {
                null_count += 1;
                continue;
            }
            logical_bytes += lane_payload(vector, i);
            if ordered {
                let scalar = vector.get_scalar(i);
                if is_nan(&scalar) {
                    ordered = false;
                } else {
                    if min.as_ref().is_none_or(|value| scalar < *value) {
                        min = Some(scalar.clone());
                    }
                    if max.as_ref().is_none_or(|value| scalar > *value) {
                        max = Some(scalar);
                    }
                }
            }
        }
        if null_count != 0 && !field.nullable {
            exn::bail!(IoError::type_mismatch(format!(
                "Null in Goose column '{}'",
                field.name
            )));
        }
        if null_count != 0 {
            logical_bytes += batch.num_rows.div_ceil(8);
        }
        let (encoding, payload) =
            encoding_choice.encode(field, vector, options.profile, codec_choice, logical_bytes)?;
        let codec = codec_choice.choose(&payload, &field.data_type)?;
        let mut blocks = Vec::with_capacity(payload.len().div_ceil(BLOCK_BYTES));
        for block in payload.chunks(BLOCK_BYTES) {
            let compressed = codec.compress(block)?;
            blocks.push(BlockSpan {
                offset: out.stream_position().map_err(io_error)?,
                compressed_len: compressed.len() as u32,
                uncompressed_len: block.len() as u32,
                crc32: crc32fast::hash(&compressed),
            });
            out.write_all(&compressed).map_err(io_error)?;
        }
        columns.push(ColumnChunkMeta {
            uncompressed_len: payload.len() as u64,
            logical_bytes: logical_bytes as u64,
            null_count,
            distinct_count: None,
            min: min.filter(|_| ordered),
            max: max.filter(|_| ordered),
            layout: ColumnLayout::Blocks {
                codec,
                encoding,
                blocks,
            },
            metadata: BTreeMap::new(),
        });
        hlls.push(None);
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
    widths: Vec<ColumnSize>,
    options: StripeOptions,
}

impl StripeWriter {
    pub(super) fn new(schema: &Schema, options: StripeOptions) -> Self {
        Self {
            schema: Arc::new(schema.clone()),
            pending: Vec::new(),
            pending_rows: 0,
            widths: vec![ColumnSize::default(); schema.len()],
            options,
        }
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
            let rows = self.pending_rows + 1;
            let mut total = 0usize;
            let mut largest_column = 0;
            for (((current, next), field), vector) in self
                .widths
                .iter()
                .zip(&mut next_widths)
                .zip(&self.schema.fields)
                .zip(&batch.columns)
            {
                let payload = current.payload.saturating_add(lane_payload(vector, row));
                let has_nulls = current.has_nulls || vector.is_null(row);
                *next = ColumnSize { payload, has_nulls };
                let validity = if has_nulls { rows.div_ceil(8) } else { 0 };
                let column = fixed_bytes(&field.data_type, rows)
                    .saturating_add(payload)
                    .saturating_add(validity);
                total = total.saturating_add(column);
                largest_column = largest_column.max(column);
            }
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
                continue;
            }
            std::mem::swap(&mut self.widths, &mut next_widths);
            self.pending_rows = rows;
            row += 1;
            if self
                .options
                .sizing
                .should_flush(rows, total, largest_column)
            {
                self.pending.push(batch.slice(start, row - start));
                self.flush_with(out, &mut emit)?;
                start = row;
            }
        }
        if row > start {
            self.pending.push(batch.slice(start, row - start));
        }
        Ok(())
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
            self.widths.fill(ColumnSize::default());
        }
        Ok(())
    }
}
