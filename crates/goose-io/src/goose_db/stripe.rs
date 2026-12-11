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

use exn::Result;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;

use super::catalog::MergedColumnSummary;
use super::catalog::OwnedTableEntry;
use super::catalog_generated::goose::format as fb;
use super::codec::CodecChoice;
use super::encoding::fixed_bytes;
use super::encoding::lane_payload;
use super::encoding::EncodingChoice;
use super::paged::write_paged_column;
use super::paged::PagedColumnMeta;
use super::schema::TableHll;
use crate::adaptive_encoder::EncoderProfile;
use crate::IoError;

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
    pub(super) metadata: BTreeMap<String, String>,
}

impl ColumnChunkMeta {
    pub(super) fn storage_bytes(&self) -> u64 {
        self.paged.storage_bytes()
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
            paged: res.meta,
            metadata: BTreeMap::new(),
        });
        hlls.push(res.hll);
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
            self.pending_bytes = 0;
            self.widths.fill(ColumnSize::default());
        }
        Ok(())
    }
}
