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

use std::io::Seek;
use std::io::Write;
use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::MutableAlignedSlab;
use goose_vector::RowVector;
use serde::Deserialize;
use serde::Serialize;

use super::codec::CodecChoice;
use super::codec::ColumnCodec;
use super::encoding::fixed_bytes;
use super::encoding::lane_payload;
use super::encoding::ColumnEncoding;
use super::encoding::EncodingChoice;
use super::io_error;
use super::paged::write_paged_column;
use super::paged::PagedColumnMeta;
use super::GooseTableEntry;
use super::DATA_START;
use super::VERSION;
use crate::adaptive_encoder::EncoderProfile;
use crate::stage_scan::WireScalar;
use crate::stats::ColumnStats;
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
            target_stripe_bytes: 32 << 20,
            target_column_chunk_bytes: 8 << 20,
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
        const DEFAULT_MAX_STRIPE_ROWS: usize = 65_536;

        if let Some(exact) = self.exact_rows {
            return rows == exact;
        }
        rows == DEFAULT_MAX_STRIPE_ROWS
            || (rows >= MIN_STRIPE_ROWS
                && (total >= self.target_stripe_bytes
                    || largest_column >= self.target_column_chunk_bytes)
                && (rows < STRIPE_ALIGNMENT || rows.is_multiple_of(STRIPE_ALIGNMENT)))
    }
}

#[derive(Clone)]
pub(super) struct StripeOptions {
    pub(super) profile: EncoderProfile,
    pub(super) codec: CodecChoice,
    pub(super) column_options: std::collections::BTreeMap<String, (EncodingChoice, CodecChoice)>,
    pub(super) sizing: StripeSizing,
    pub(super) format_version: u16,
}

impl Default for StripeOptions {
    fn default() -> Self {
        Self {
            profile: EncoderProfile::default(),
            codec: CodecChoice::default(),
            column_options: std::collections::BTreeMap::new(),
            sizing: StripeSizing::default(),
            format_version: VERSION,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct StripeMeta {
    pub(super) stripe_id: u64,
    pub(super) num_rows: u64,
    pub(super) columns: Vec<ColumnChunkMeta>,
}

impl StripeMeta {
    pub(super) fn validate(&self, schema: &Schema, end: u64) -> Result<(), IoError> {
        if self.num_rows == 0
            || self.num_rows > MAX_STRIPE_ROWS as u64
            || self.columns.len() != schema.len()
        {
            exn::bail!(IoError::data_corruption("Invalid Goose stripe dimensions"));
        }
        for (col, field) in self.columns.iter().zip(&schema.fields) {
            col.validate(self.num_rows, end)?;
            if (col.paged.is_none() && !col.encoding.compatible(&field.data_type))
                || (!field.nullable && col.null_count > 0)
            {
                exn::bail!(IoError::data_corruption(
                    "Invalid Goose encoding or column nullability"
                ));
            }
            let minimum = fixed_bytes(&field.data_type, self.num_rows as usize)
                + if col.null_count > 0 {
                    (self.num_rows as usize).div_ceil(8)
                } else {
                    0
                };
            if col.logical_bytes < minimum as u64 {
                exn::bail!(IoError::data_corruption(
                    "Invalid Goose logical column length"
                ));
            }
            let stats = col.stats()?;
            if let (Some(min), Some(max)) = (&stats.min, &stats.max) {
                if min.data_type() != field.data_type
                    || max.data_type() != field.data_type
                    || !min.partial_cmp(max).is_some_and(|ord| ord.is_le())
                    || is_nan(min)
                    || is_nan(max)
                {
                    exn::bail!(IoError::data_corruption("Invalid Goose zone-map bounds"));
                }
            } else if stats.min.is_some() || stats.max.is_some() {
                exn::bail!(IoError::data_corruption("Incomplete Goose zone-map bounds"));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct ColumnChunkMeta {
    pub(super) uncompressed_len: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) blocks: Vec<BlockSpan>,
    pub(super) codec: ColumnCodec,
    pub(super) encoding: ColumnEncoding,
    pub(super) logical_bytes: u64,
    null_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) distinct_count: Option<u64>,
    min: Option<WireScalar>,
    max: Option<WireScalar>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) paged: Option<PagedColumnMeta>,
}

impl ColumnChunkMeta {
    fn validate(&self, rows: u64, end: u64) -> Result<(), IoError> {
        if let Some(paged) = &self.paged {
            paged.validate(end)?;
            if self.uncompressed_len == 0 || self.null_count > rows {
                exn::bail!(IoError::data_corruption(
                    "Invalid Goose v2 column size or null count"
                ));
            }
            return Ok(());
        }
        let mut next_offset = self.blocks.first().map(|b| b.offset).unwrap_or(0);
        let mut total = 0u64;
        for block in &self.blocks {
            let uncompressed = block.uncompressed_len as usize;
            if block.offset < DATA_START
                || block.offset != next_offset
                || uncompressed == 0
                || uncompressed > BLOCK_BYTES
                || !self
                    .codec
                    .accepts_block(block.compressed_len as usize, uncompressed)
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
        if total == 0 || total != self.uncompressed_len || self.null_count > rows {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose column size or null count"
            ));
        }
        Ok(())
    }

    pub(super) fn storage_bytes(&self) -> u64 {
        if let Some(paged) = &self.paged {
            paged.storage_bytes()
        } else {
            self.blocks.iter().fold(0u64, |acc, b| {
                acc.saturating_add(u64::from(b.compressed_len))
            })
        }
    }

    pub(super) fn page_index_bytes(&self) -> u64 {
        self.paged
            .as_ref()
            .map_or(0, |p| u64::from(p.page_index.compressed_len))
    }

    pub(super) fn effective_bytes(&self) -> u64 {
        self.logical_bytes.max(self.uncompressed_len)
    }

    pub(super) fn read_payload(
        &self,
        direct: Option<&PreadFile>,
        buffered: &mut impl Iterator<Item = Bytes>,
    ) -> Result<MutableAlignedSlab, IoError> {
        let size = self.uncompressed_len as usize;
        let mut payload = goose_vector::MutableBuffer::with_capacity(size);
        let mut scratch = Vec::new();
        for block in &self.blocks {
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
            if self.codec == ColumnCodec::Uncompressed {
                if bytes.len() != len {
                    exn::bail!(IoError::data_corruption(
                        "Invalid uncompressed Goose block length"
                    ));
                }
                payload.extend_from_slice(&bytes);
            } else {
                // Codecs require an initialized output slice. Reuse a bounded block
                // buffer and initialize the aligned payload exactly once on append.
                scratch.resize(len, 0);
                self.codec.decompress(&bytes, &mut scratch)?;
                payload.extend_from_slice(&scratch);
            }
        }
        if payload.len() != size {
            exn::bail!(IoError::data_corruption("Invalid Goose payload length"));
        }
        Ok(payload.into())
    }

    pub(super) fn stats(&self) -> Result<ColumnStats, IoError> {
        Ok(ColumnStats {
            min: self.min.clone().map(WireScalar::into_ir).transpose()?,
            max: self.max.clone().map(WireScalar::into_ir).transpose()?,
            null_count: Some(self.null_count),
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct BlockSpan {
    pub(super) offset: u64,
    pub(super) compressed_len: u32,
    pub(super) uncompressed_len: u32,
    pub(super) crc32: u32,
}

impl BlockSpan {
    pub(super) fn verify(&self, bytes: &[u8]) -> Result<(), IoError> {
        if bytes.len() != self.compressed_len as usize || crc32fast::hash(bytes) != self.crc32 {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose column block checksum"
            ));
        }
        Ok(())
    }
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
) -> Result<StripeMeta, IoError> {
    let mut columns = Vec::with_capacity(schema.len());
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
        let use_v2 = options.format_version >= 2
            && !matches!(
                encoding_choice,
                EncodingChoice::Frame | EncodingChoice::Physical(ColumnEncoding::ByteStreamSplit)
            )
            && !matches!(codec_choice, CodecChoice::Explicit(ColumnCodec::Snappy));
        if use_v2 {
            let res = write_paged_column(
                out,
                field,
                vector,
                encoding_choice,
                codec_choice,
                options.profile,
            )?;
            columns.push(ColumnChunkMeta {
                uncompressed_len: res.uncompressed_len,
                blocks: Vec::new(),
                codec: res.primary_codec,
                encoding: if res.primary_encoding.compatible(&field.data_type) {
                    res.primary_encoding
                } else {
                    ColumnEncoding::Frame
                },
                logical_bytes: res.logical_bytes,
                null_count: res.null_count,
                distinct_count: res.distinct_count,
                min: res.min.as_ref().map(WireScalar::from),
                max: res.max.as_ref().map(WireScalar::from),
                paged: Some(res.meta),
            });
            continue;
        }
        let mut min: Option<ScalarValue> = None;
        let mut max: Option<ScalarValue> = None;
        let mut ordered = !matches!(field.data_type, goose_ir::DataType::Variant);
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
            blocks,
            codec,
            encoding,
            logical_bytes: logical_bytes as u64,
            null_count,
            distinct_count: None,
            min: min.as_ref().filter(|_| ordered).map(WireScalar::from),
            max: max.as_ref().filter(|_| ordered).map(WireScalar::from),
            paged: None,
        });
    }
    Ok(StripeMeta {
        stripe_id: 0,
        num_rows: batch.num_rows as u64,
        columns,
    })
}

#[derive(Clone, Copy, Default)]
struct ColumnSize {
    payload: usize,
    has_nulls: bool,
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

    pub(super) fn push(
        &mut self,
        out: &mut (impl Seek + Write),
        table: &mut GooseTableEntry,
        batch: &RowVector,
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
                self.flush(out, table)?;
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
                self.flush(out, table)?;
                start = row;
            }
        }
        if row > start {
            self.pending.push(batch.slice(start, row - start));
        }
        Ok(())
    }

    pub(super) fn flush(
        &mut self,
        out: &mut (impl Seek + Write),
        table: &mut GooseTableEntry,
    ) -> Result<(), IoError> {
        if self.pending_rows > 0 {
            let batch = RowVector::concat(self.schema.clone(), &self.pending)
                .map_err(IoError::from_vector)?;
            table.push_stripe(write_stripe(out, &self.schema, &batch, &self.options)?)?;
            self.pending.clear();
            self.pending_rows = 0;
            self.widths.fill(ColumnSize::default());
        }
        Ok(())
    }
}
