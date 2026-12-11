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

//! Zero-copy FlatBuffers catalog reader and writer for `.goose` v1 files.
//!
//! Opening a file verifies each FlatBuffers catalog segment once via
//! `flatbuffers::root_with_opts`, then serves table schemas, table-level summaries,
//! stripes, and column chunks directly out of borrowed `Bytes` without deserializing
//! per-stripe or per-column structs on the read path.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use super::catalog_generated::goose::format as fb;
use super::encoding::fixed_bytes;
use super::paged::PagedColumnMeta;
use super::schema::decode_scalar_bound;
use super::schema::encode_kv_map;
use super::schema::encode_scalar_bound;
use super::schema::physical_type_compatible_with_ir;
use super::schema::read_kv_map;
use super::schema::GooseSchema;
use super::schema::TableHll;
use super::schema::MAX_SCALAR_BYTES_LEN;
use super::skip_index::MAX_BLOOM_FILTER_BYTES;
use super::skip_index::MAX_PAGE_DICT_MASK_BYTES;
use super::stripe::BlockSpan;
use super::stripe::ColumnChunkMeta;
use super::stripe::DistinctCount;
use super::stripe::StripeMeta;
use super::stripe::MAX_STRIPE_ROWS;
use super::GooseColumnWriteOptions;
use super::GooseWriteOptions;
use super::Root;
use super::DATA_START;
use super::MAX_CATALOG_BYTES;
use super::ROOT_BYTES;
use super::VERSION;
use crate::adaptive_encoder::EncoderProfile;
use crate::sink::SinkWriteMode;
use crate::stats::ColumnStats;
use crate::IoError;

pub(super) const MAX_CATALOG_DELTA_CHAIN: usize = 16;
pub(super) const CATALOG_CODEC_NONE: u8 = 0;
pub(super) const CATALOG_CODEC_LZ4: u8 = 1;
const CATALOG_INLINE_UNCOMPRESSED_MAX: usize = 64 * 1024;

pub(super) fn catalog_verifier_opts() -> flatbuffers::VerifierOptions {
    flatbuffers::VerifierOptions {
        max_depth: 64,
        max_tables: 16_000_000,
        max_apparent_size: 1 << 31,
        ignore_missing_null_terminator: false,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct CatalogSegmentRef {
    pub(super) offset: u64,
    pub(super) compressed_len: u64,
    pub(super) uncompressed_len: u64,
    pub(super) crc32: u32,
    pub(super) codec: u8,
}

impl From<Root> for CatalogSegmentRef {
    fn from(root: Root) -> Self {
        Self {
            offset: root.catalog_offset,
            compressed_len: root.compressed_len,
            uncompressed_len: root.uncompressed_len,
            crc32: root.catalog_crc32,
            codec: root.catalog_codec,
        }
    }
}

impl CatalogSegmentRef {
    fn from_fb(r: &fb::CatalogSegmentRef) -> Self {
        Self {
            offset: r.offset(),
            compressed_len: r.compressed_len(),
            uncompressed_len: r.uncompressed_len(),
            crc32: r.crc32(),
            codec: r.codec(),
        }
    }

    fn to_fb(self) -> fb::CatalogSegmentRef {
        fb::CatalogSegmentRef::new(
            self.offset,
            self.compressed_len,
            self.uncompressed_len,
            self.crc32,
            self.codec,
            0,
            0,
        )
    }

    fn validate(self, before: u64) -> Result<(), IoError> {
        if self.offset < DATA_START
            || self.uncompressed_len == 0
            || self.uncompressed_len > MAX_CATALOG_BYTES as u64
            || self.compressed_len == 0
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose catalog segment bounds"
            ));
        }
        let max_comp = match self.codec {
            CATALOG_CODEC_NONE => self.uncompressed_len,
            CATALOG_CODEC_LZ4 => {
                lz4_flex::block::get_maximum_output_size(self.uncompressed_len as usize) as u64
            }
            other => {
                exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Goose catalog codec {other}"
                )));
            }
        };
        if self.compressed_len > max_comp
            || self
                .offset
                .checked_add(self.compressed_len)
                .is_none_or(|end| end > before)
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose catalog segment bounds"
            ));
        }
        Ok(())
    }

    fn decode(self, raw: Bytes) -> Result<VerifiedSegment, IoError> {
        if raw.len() as u64 != self.compressed_len || crc32fast::hash(&raw) != self.crc32 {
            exn::bail!(IoError::data_corruption("Invalid Goose catalog checksum"));
        }
        let fb_bytes = match self.codec {
            CATALOG_CODEC_NONE => {
                if raw.len() as u64 != self.uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Invalid uncompressed Goose catalog length"
                    ));
                }
                raw
            }
            CATALOG_CODEC_LZ4 => {
                let mut dst = vec![0u8; self.uncompressed_len as usize];
                let n = lz4_flex::block::decompress_into(&raw, &mut dst).map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose LZ4 catalog: {e}"))
                })?;
                if n != dst.len() {
                    exn::bail!(IoError::data_corruption(
                        "Goose decoded catalog length mismatch"
                    ));
                }
                Bytes::from(dst)
            }
            other => {
                exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Goose catalog codec {other}"
                )));
            }
        };
        VerifiedSegment::new(fb_bytes)
    }
}

/// Verified FlatBuffers catalog segment backed by `Bytes`.
#[derive(Clone, Debug)]
pub(super) struct VerifiedSegment {
    bytes: Bytes,
    ordered_skip_indexes: bool,
}

impl VerifiedSegment {
    pub(super) fn new(bytes: Bytes) -> Result<Self, IoError> {
        if bytes.len() < 8 || !fb::catalog_segment_buffer_has_identifier(&bytes) {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose FlatBuffers catalog identifier"
            ));
        }
        let opts = catalog_verifier_opts();
        let seg = fb::root_as_catalog_segment_with_opts(&opts, &bytes).map_err(|err| {
            IoError::data_corruption(format!("Invalid Goose FlatBuffers catalog: {err}"))
        })?;
        if seg.version() != VERSION {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose catalog version {} (supported: {VERSION})",
                seg.version()
            )));
        }
        // Check once per segment so probing many stripes keeps logarithmic sparse lookups.
        let tables = seg
            .tables()
            .into_iter()
            .flatten()
            .filter_map(|t| t.stripes());
        let ops = seg.ops().into_iter().flatten().flat_map(|op| {
            [op.stripes(), op.table().and_then(|t| t.stripes())]
                .into_iter()
                .flatten()
        });
        let ordered_skip_indexes = tables.chain(ops).all(|batch| {
            let chunks = batch
                .stripe_ids()
                .map_or(0, |ids| ids.len())
                .saturating_mul(batch.num_columns() as usize);
            sorted_spans(batch.bloom_spans(), chunks)
                && sorted_spans(batch.page_dict_mask_spans(), chunks)
        });
        Ok(Self {
            bytes,
            ordered_skip_indexes,
        })
    }

    #[inline]
    pub(super) fn root(&self) -> fb::CatalogSegment<'_> {
        // SAFETY: `self.bytes` passed `fb::root_as_catalog_segment_with_opts` in `Self::new`.
        unsafe { fb::root_as_catalog_segment_unchecked(&self.bytes) }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct CatalogChain {
    pub(super) depth: usize,
    pub(super) compressed_bytes: u64,
    pub(super) uncompressed_bytes: u64,
}

impl CatalogChain {
    fn permits_delta(self, uncompressed: u64) -> bool {
        self.depth < MAX_CATALOG_DELTA_CHAIN
            && self.uncompressed_bytes.saturating_add(uncompressed) <= MAX_CATALOG_BYTES as u64
            && self
                .compressed_bytes
                .saturating_add(
                    lz4_flex::block::get_maximum_output_size(uncompressed as usize) as u64,
                )
                <= lz4_flex::block::get_maximum_output_size(MAX_CATALOG_BYTES) as u64
    }

    fn charge(&mut self, segment: CatalogSegmentRef) -> Result<(), IoError> {
        self.compressed_bytes += segment.compressed_len;
        self.uncompressed_bytes += segment.uncompressed_len;
        let compressed_cap = lz4_flex::block::get_maximum_output_size(MAX_CATALOG_BYTES) as u64;
        if self.compressed_bytes > compressed_cap
            || self.uncompressed_bytes > MAX_CATALOG_BYTES as u64
        {
            exn::bail!(IoError::data_corruption(
                "Goose catalog chain exceeds its byte budget"
            ));
        }
        Ok(())
    }
}

fn scalar_exceeds_bound_len(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Utf8(s) => s.len() > MAX_SCALAR_BYTES_LEN,
        ScalarValue::Binary(b) => b.len() > MAX_SCALAR_BYTES_LEN,
        _ => false,
    }
}

/// Pre-aggregated table-level column summary, merged across snapshot + delta appends.
#[derive(Clone, Debug, Default)]
pub(super) struct MergedColumnSummary {
    pub(super) null_count: u64,
    pub(super) storage_bytes: u64,
    pub(super) logical_bytes: u64,
    pub(super) min: Option<ScalarValue>,
    pub(super) max: Option<ScalarValue>,
    /// True if any non-all-null stripe lacked a valid lower bound (e.g. NaN float / Variant).
    pub(super) min_incomplete: bool,
    /// True if any non-all-null stripe lacked a valid upper bound.
    pub(super) max_incomplete: bool,
    /// True if at least one non-null value exists across merged stripes.
    pub(super) has_non_null: bool,
    pub(super) hll: Option<TableHll>,
    pub(super) exact_distinct: Option<u64>,
    pub(super) all_stripes_exact_const: bool,
    pub(super) recorded_stripes: u32,
}

impl MergedColumnSummary {
    fn recompute_exact_distinct(&mut self) {
        self.exact_distinct = if !self.has_non_null {
            Some(0)
        } else if !self.min_incomplete && !self.max_incomplete {
            match (&self.min, &self.max) {
                (Some(lo), Some(hi))
                    if !matches!(lo, ScalarValue::Float32(_) | ScalarValue::Float64(_))
                        && !scalar_exceeds_bound_len(lo)
                        && lo == hi =>
                {
                    Some(1)
                }
                _ => None,
            }
        } else {
            None
        };
        self.all_stripes_exact_const = self.exact_distinct.is_some();
    }

    fn from_fb(
        s: fb::TableColumnSummary<'_>,
        data_type: &DataType,
        total_rows: u64,
    ) -> Result<Self, IoError> {
        if s.null_count() > total_rows {
            exn::bail!(IoError::data_corruption(
                "Goose table column summary null_count exceeds total_rows"
            ));
        }
        let has_non_null = total_rows > s.null_count();
        let min = s
            .min_scalar()
            .map(|v| decode_scalar_bound(v.bytes(), false))
            .transpose()?
            .flatten();
        let max = s
            .max_scalar()
            .map(|v| decode_scalar_bound(v.bytes(), true))
            .transpose()?
            .flatten();
        validate_minmax_bounds(min.as_ref(), max.as_ref(), data_type)?;
        let min_incomplete = has_non_null && min.is_none();
        let max_incomplete = has_non_null && max.is_none();
        let hll = s
            .hll_registers()
            .and_then(|v| TableHll::from_registers(v.bytes()));
        let exact_distinct = match s.exact_distinct_kind() {
            fb::DistinctKind::Exact => {
                let v = s.exact_distinct_value();
                if v == 0 && has_non_null {
                    None
                } else {
                    Some(v)
                }
            }
            _ => None,
        };
        Ok(Self {
            null_count: s.null_count(),
            storage_bytes: s.storage_bytes(),
            logical_bytes: s.logical_bytes(),
            min,
            max,
            min_incomplete,
            max_incomplete,
            has_non_null,
            hll,
            exact_distinct,
            all_stripes_exact_const: exact_distinct.is_some_and(|v| v <= 1),
            recorded_stripes: if total_rows > 0 { 1 } else { 0 },
        })
    }

    pub(super) fn merge_from(&mut self, other: &Self) {
        let self_was_empty =
            !self.has_non_null && self.null_count == 0 && self.recorded_stripes == 0;
        let other_was_empty =
            !other.has_non_null && other.null_count == 0 && other.recorded_stripes == 0;
        self.null_count = self.null_count.saturating_add(other.null_count);
        self.storage_bytes = self.storage_bytes.saturating_add(other.storage_bytes);
        self.logical_bytes = self.logical_bytes.saturating_add(other.logical_bytes);
        self.has_non_null |= other.has_non_null;
        self.min_incomplete |= other.min_incomplete;
        self.max_incomplete |= other.max_incomplete;
        self.recorded_stripes = self.recorded_stripes.saturating_add(other.recorded_stripes);
        if self.min_incomplete {
            self.min = None;
        } else {
            match (&self.min, &other.min) {
                (Some(a), Some(b)) => {
                    if b.partial_cmp(a).is_some_and(|o| o.is_lt()) {
                        self.min = Some(b.clone());
                    }
                }
                (None, Some(b)) => self.min = Some(b.clone()),
                _ => {}
            }
        }
        if self.max_incomplete {
            self.max = None;
        } else {
            match (&self.max, &other.max) {
                (Some(a), Some(b)) => {
                    if b.partial_cmp(a).is_some_and(|o| o.is_gt()) {
                        self.max = Some(b.clone());
                    }
                }
                (None, Some(b)) => self.max = Some(b.clone()),
                _ => {}
            }
        }
        if let Some(other_hll) = &other.hll {
            match &mut self.hll {
                Some(h) => h.merge_slice(&other_hll.regs),
                None => self.hll = Some(other_hll.clone()),
            }
        }
        if self_was_empty {
            self.exact_distinct = other.exact_distinct;
            self.all_stripes_exact_const = other.all_stripes_exact_const;
        } else if !other_was_empty {
            self.recompute_exact_distinct();
        }
    }

    pub(super) fn record_stripe_col(
        &mut self,
        col: &ColumnChunkMeta,
        stripe_rows: u64,
        hll_regs: Option<&[u8]>,
    ) {
        let first_stripe = self.recorded_stripes == 0;
        self.recorded_stripes = self.recorded_stripes.saturating_add(1);
        self.null_count = self.null_count.saturating_add(col.null_count);
        self.storage_bytes = self.storage_bytes.saturating_add(col.storage_bytes());
        self.logical_bytes = self.logical_bytes.saturating_add(col.logical_bytes);
        let stripe_has_non_null = stripe_rows > col.null_count;
        self.has_non_null |= stripe_has_non_null;
        if stripe_has_non_null {
            match &col.min {
                None => {
                    self.min_incomplete = true;
                    self.min = None;
                }
                Some(b) if !self.min_incomplete => {
                    if self
                        .min
                        .as_ref()
                        .is_none_or(|a| b.partial_cmp(a).is_some_and(|o| o.is_lt()))
                    {
                        self.min = Some(b.clone());
                    }
                }
                Some(_) => {}
            }
            match &col.max {
                None => {
                    self.max_incomplete = true;
                    self.max = None;
                }
                Some(b) if !self.max_incomplete => {
                    if self
                        .max
                        .as_ref()
                        .is_none_or(|a| b.partial_cmp(a).is_some_and(|o| o.is_gt()))
                    {
                        self.max = Some(b.clone());
                    }
                }
                Some(_) => {}
            }
        }
        if let Some(regs) = hll_regs {
            match &mut self.hll {
                Some(h) => h.merge_slice(regs),
                None => self.hll = TableHll::from_registers(regs),
            }
        }
        if first_stripe {
            if let Some(DistinctCount::Exact(v)) = col.distinct_count {
                if v > 0 || !stripe_has_non_null {
                    self.exact_distinct = Some(v);
                    self.all_stripes_exact_const = v <= 1;
                    return;
                }
            }
        }
        self.recompute_exact_distinct();
    }

    fn encode_fb<'a>(
        &self,
        fbb: &mut flatbuffers::FlatBufferBuilder<'a>,
    ) -> Result<flatbuffers::WIPOffset<fb::TableColumnSummary<'a>>, IoError> {
        let min_vec = match &self.min {
            Some(v) if !self.min_incomplete => {
                let b = encode_scalar_bound(v, false)?;
                if b.is_empty() {
                    None
                } else {
                    Some(fbb.create_vector(&b))
                }
            }
            _ => None,
        };
        let max_vec = match &self.max {
            Some(v) if !self.max_incomplete => {
                let b = encode_scalar_bound(v, true)?;
                if b.is_empty() {
                    None
                } else {
                    Some(fbb.create_vector(&b))
                }
            }
            _ => None,
        };
        let hll_vec = self
            .hll
            .as_ref()
            .filter(|h| !h.is_empty())
            .map(|h| fbb.create_vector(&h.regs));
        let (exact_distinct_kind, exact_distinct_value) = match self.exact_distinct {
            Some(v) => (fb::DistinctKind::Exact, v),
            None => (fb::DistinctKind::Unknown, 0),
        };
        Ok(fb::TableColumnSummary::create(
            fbb,
            &fb::TableColumnSummaryArgs {
                null_count: self.null_count,
                storage_bytes: self.storage_bytes,
                logical_bytes: self.logical_bytes,
                min_scalar: min_vec,
                max_scalar: max_vec,
                hll_registers: hll_vec,
                exact_distinct_kind,
                exact_distinct_value,
            },
        ))
    }
}

/// Table-level sort / clustering key descriptor (references `Field.id`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SortKey {
    pub(super) field_id: u32,
    pub(super) descending: bool,
    pub(super) nulls_first: bool,
}

/// Points to a `fb::StripeBatch` inside a verified FlatBuffers segment.
#[derive(Clone, Copy, Debug)]
pub(super) struct StripeRun {
    pub(super) seg_idx: usize,
    /// Index into `seg.tables()` (when `is_delta_op == false`) or `seg.ops()` (when true).
    pub(super) container_idx: usize,
    pub(super) is_delta_op: bool,
    pub(super) count: usize,
    /// File byte offset bound (`current.offset` of the segment that published these stripes).
    pub(super) committed_end: u64,
}

#[derive(Clone, Debug)]
pub(super) struct TableLocation {
    pub(super) name: String,
    pub(super) schema: GooseSchema,
    pub(super) ir_schema: Arc<Schema>,
    pub(super) options: GooseWriteOptions,
    pub(super) metadata: BTreeMap<String, String>,
    pub(super) sort_keys: Vec<SortKey>,
    pub(super) next_stripe_id: u64,
    pub(super) total_rows: u64,
    pub(super) total_storage_bytes: u64,
    pub(super) column_summaries: Vec<MergedColumnSummary>,
    pub(super) stripe_runs: Vec<StripeRun>,
    pub(super) total_stripes: usize,
}

/// Zero-copy catalog view backed by verified FlatBuffers `Bytes` segments.
#[derive(Clone, Debug)]
pub(super) struct CatalogView {
    pub(super) segments: Vec<VerifiedSegment>,
    pub(super) file_metadata: BTreeMap<String, String>,
    pub(super) tables: BTreeMap<String, TableLocation>,
}

impl CatalogView {
    pub(super) fn table(&self, name: &str) -> Option<TableView<'_>> {
        self.tables
            .get(name)
            .map(|loc| TableView { catalog: self, loc })
    }

    pub(super) fn stripe_by_loc(
        &self,
        run: StripeRun,
        local_idx: usize,
    ) -> Result<StripeView<'_>, IoError> {
        let seg = self
            .segments
            .get(run.seg_idx)
            .ok_or_else(|| IoError::data_corruption("Invalid Goose catalog segment index"))?;
        let root = seg.root();
        let batch = if run.is_delta_op {
            root.ops()
                .and_then(|ops| (run.container_idx < ops.len()).then(|| ops.get(run.container_idx)))
                .and_then(|op| match op.kind() {
                    fb::DeltaOpKind::PutTable => op.table().and_then(|t| t.stripes()),
                    fb::DeltaOpKind::AppendStripes => op.stripes(),
                    _ => None,
                })
        } else {
            root.tables()
                .and_then(|ts| (run.container_idx < ts.len()).then(|| ts.get(run.container_idx)))
                .and_then(|t| t.stripes())
        }
        .ok_or_else(|| IoError::data_corruption("Missing Goose stripe batch in catalog"))?;
        let num_stripes = batch.stripe_ids().map_or(0, |v| v.len());
        if local_idx >= num_stripes {
            exn::bail!(IoError::data_corruption(
                "Goose stripe index out of catalog bounds"
            ));
        }
        Ok(StripeView {
            batch,
            num_stripes,
            stripe_idx: local_idx,
            num_columns: batch.num_columns() as usize,
            committed_end: run.committed_end,
            ordered_skip_indexes: seg.ordered_skip_indexes,
        })
    }

    /// Materializes an owned catalog for full-snapshot rewrites or compaction.
    /// Never called on the read/query path.
    pub(super) fn materialize_owned(&self) -> Result<OwnedCatalog, IoError> {
        let mut tables = BTreeMap::new();
        for (name, loc) in &self.tables {
            let tv = TableView { catalog: self, loc };
            let mut stripes = Vec::with_capacity(tv.num_stripes());
            for i in 0..tv.num_stripes() {
                let sv = tv.stripe(i)?;
                stripes.push(sv.to_owned_meta(&loc.ir_schema)?);
            }
            tables.insert(
                name.clone(),
                OwnedTableEntry {
                    name: loc.name.clone(),
                    schema: loc.schema.clone(),
                    next_stripe_id: loc.next_stripe_id,
                    total_rows: loc.total_rows,
                    total_storage_bytes: loc.total_storage_bytes,
                    stripes,
                    column_summaries: loc.column_summaries.clone(),
                    options: loc.options.clone(),
                    metadata: loc.metadata.clone(),
                    sort_keys: loc.sort_keys.clone(),
                },
            );
        }
        Ok(OwnedCatalog {
            metadata: self.file_metadata.clone(),
            tables,
        })
    }
}

#[derive(Clone, Copy)]
pub(super) struct TableView<'a> {
    pub(super) catalog: &'a CatalogView,
    pub(super) loc: &'a TableLocation,
}

impl<'a> TableView<'a> {
    #[inline]
    pub(super) fn num_stripes(&self) -> usize {
        self.loc.total_stripes
    }

    pub(super) fn locate_stripe(&self, idx: usize) -> Result<(StripeRun, usize), IoError> {
        let mut rem = idx;
        for &run in &self.loc.stripe_runs {
            if rem < run.count {
                return Ok((run, rem));
            }
            rem -= run.count;
        }
        exn::bail!(IoError::data_corruption("Goose stripe index out of range"))
    }

    pub(super) fn stripe(&self, idx: usize) -> Result<StripeView<'a>, IoError> {
        let (run, local_idx) = self.locate_stripe(idx)?;
        self.catalog.stripe_by_loc(run, local_idx)
    }
}

#[derive(Clone, Copy)]
pub(super) struct StripeView<'a> {
    batch: fb::StripeBatch<'a>,
    num_stripes: usize,
    stripe_idx: usize,
    num_columns: usize,
    pub(super) committed_end: u64,
    ordered_skip_indexes: bool,
}

impl<'a> StripeView<'a> {
    #[inline]
    pub(super) fn stripe_id(&self) -> u64 {
        self.batch
            .stripe_ids()
            .map_or(0, |v| v.get(self.stripe_idx))
    }

    #[inline]
    pub(super) fn num_rows(&self) -> u64 {
        self.batch
            .stripe_rows()
            .map_or(0, |v| v.get(self.stripe_idx))
    }

    #[inline]
    pub(super) fn num_columns(&self) -> usize {
        self.num_columns
    }

    pub(super) fn column(&self, col_idx: usize) -> Result<ColumnChunkView<'a>, IoError> {
        if col_idx >= self.num_columns {
            exn::bail!(IoError::data_corruption(
                "Goose column index out of stripe bounds"
            ));
        }
        let chunk_idx = col_idx
            .checked_mul(self.num_stripes)
            .and_then(|v| v.checked_add(self.stripe_idx))
            .ok_or_else(|| IoError::data_corruption("Goose chunk index overflow"))?;
        Ok(ColumnChunkView {
            batch: self.batch,
            chunk_idx,
            stripe_rows: self.num_rows(),
            committed_end: self.committed_end,
            ordered_skip_indexes: self.ordered_skip_indexes,
        })
    }

    pub(super) fn validate_for_schema(&self, schema: &Schema) -> Result<(), IoError> {
        let num_rows = self.num_rows();
        if num_rows == 0 || num_rows > MAX_STRIPE_ROWS as u64 || self.num_columns() != schema.len()
        {
            exn::bail!(IoError::data_corruption("Invalid Goose stripe dimensions"));
        }
        for (idx, field) in schema.fields.iter().enumerate() {
            let col = self.column(idx)?;
            col.validate_for_field(field)?;
        }
        Ok(())
    }

    pub(super) fn to_owned_meta(self, schema: &Schema) -> Result<StripeMeta, IoError> {
        let num_rows = self.num_rows();
        if num_rows == 0 || num_rows > MAX_STRIPE_ROWS as u64 || self.num_columns() != schema.len()
        {
            exn::bail!(IoError::data_corruption("Invalid Goose stripe dimensions"));
        }
        let mut columns = Vec::with_capacity(schema.len());
        for (idx, field) in schema.fields.iter().enumerate() {
            let cv = self.column(idx)?;
            cv.validate_for_field(field)?;
            columns.push(cv.to_owned_meta()?);
        }
        Ok(StripeMeta {
            stripe_id: self.stripe_id(),
            num_rows,
            columns,
        })
    }
}

fn sorted_spans(
    spans: Option<flatbuffers::Vector<'_, fb::IndexedBlockSpan>>,
    chunks: usize,
) -> bool {
    let mut prev = None;
    spans.into_iter().flatten().all(|span| {
        let idx = span.chunk_idx();
        (idx as usize) < chunks && prev.replace(idx).is_none_or(|p| p < idx)
    })
}

fn find_indexed_span(
    spans: Option<flatbuffers::Vector<'_, fb::IndexedBlockSpan>>,
    chunk_idx: u32,
) -> Option<BlockSpan> {
    let vec = spans?;
    let mut lo = 0usize;
    let mut hi = vec.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let entry = vec.get(mid);
        match entry.chunk_idx().cmp(&chunk_idx) {
            std::cmp::Ordering::Equal => return Some(BlockSpan::from_fb(entry.span())),
            std::cmp::Ordering::Less => lo = mid + 1,
            std::cmp::Ordering::Greater => hi = mid,
        }
    }
    None
}

fn read_indexed_kv(
    kvs: Option<flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::IndexedKeyValue<'_>>>>,
    chunk_idx: u32,
) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    let Some(vec) = kvs else {
        return map;
    };
    if vec.is_empty() {
        return map;
    }
    let mut lo = 0usize;
    let mut hi = vec.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if vec.get(mid).chunk_idx() < chunk_idx {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let mut i = lo;
    while i < vec.len() {
        let kv = vec.get(i);
        if kv.chunk_idx() != chunk_idx {
            break;
        }
        map.insert(kv.key().to_owned(), kv.value().to_owned());
        i += 1;
    }
    map
}

fn pool_slice<'a>(
    pool: Option<fb::PackedBytePool<'a>>,
    chunk_idx: usize,
) -> Result<Option<&'a [u8]>, IoError> {
    let Some(pool) = pool else {
        return Ok(None);
    };
    let (Some(offsets), Some(data)) = (pool.offsets(), pool.data()) else {
        return Ok(None);
    };
    if chunk_idx + 1 >= offsets.len() {
        exn::bail!(IoError::data_corruption(
            "Goose scalar pool offset index out of bounds"
        ));
    }
    let start = offsets.get(chunk_idx) as usize;
    let end = offsets.get(chunk_idx + 1) as usize;
    let bytes = data.bytes();
    if start > end || end > bytes.len() {
        exn::bail!(IoError::data_corruption(
            "Goose scalar pool byte range out of bounds"
        ));
    }
    Ok((start < end).then_some(&bytes[start..end]))
}

/// Looks up the advisory skip-index span of `chunk_idx` in `spans`. A span that is not stored
/// uncompressed, whose length is outside `1..=max_len`, or that leaves the committed data reads
/// as absent, so a malformed index never fails a scan.
fn advisory_span(
    spans: Option<flatbuffers::Vector<'_, fb::IndexedBlockSpan>>,
    chunk_idx: u32,
    max_len: usize,
    committed_end: u64,
) -> Option<BlockSpan> {
    let span = find_indexed_span(spans, chunk_idx)?;
    let len = span.compressed_len;
    (span.offset >= DATA_START
        && len == span.uncompressed_len
        && (1..=max_len).contains(&(len as usize))
        && span
            .offset
            .checked_add(u64::from(len))
            .is_some_and(|end| end <= committed_end))
    .then_some(span)
}

#[derive(Clone, Copy)]
pub(super) struct ColumnChunkView<'a> {
    batch: fb::StripeBatch<'a>,
    chunk_idx: usize,
    stripe_rows: u64,
    committed_end: u64,
    ordered_skip_indexes: bool,
}

impl<'a> ColumnChunkView<'a> {
    #[inline]
    fn chunk_idx_u32(&self) -> u32 {
        self.chunk_idx as u32
    }

    #[inline]
    pub(super) fn uncompressed_len(&self) -> u64 {
        self.batch
            .uncompressed_len()
            .map_or(0, |v| v.get(self.chunk_idx))
    }

    #[inline]
    pub(super) fn logical_bytes(&self) -> u64 {
        self.batch
            .logical_bytes()
            .map_or(0, |v| v.get(self.chunk_idx))
    }

    #[inline]
    pub(super) fn null_count(&self) -> u64 {
        self.batch.null_count().map_or(0, |v| v.get(self.chunk_idx))
    }

    #[inline]
    pub(super) fn distinct_count(&self) -> Option<DistinctCount> {
        let kind = self
            .batch
            .distinct_kind()
            .map_or(0, |v| v.get(self.chunk_idx));
        let val = self
            .batch
            .distinct_value()
            .map_or(0, |v| v.get(self.chunk_idx));
        match fb::DistinctKind(kind) {
            fb::DistinctKind::Exact => Some(DistinctCount::Exact(val)),
            fb::DistinctKind::Approximate => Some(DistinctCount::Approximate(val)),
            _ => None,
        }
    }

    /// Zone-map bounds for a column of `data_type`. Bounds of another type, NaN bounds and
    /// `min > max` are rejected so pruning never compares a literal with a misread bound.
    pub(super) fn stats(&self, data_type: &DataType) -> Result<ColumnStats, IoError> {
        let stats = self.decode_stats()?;
        validate_minmax_bounds(stats.min.as_ref(), stats.max.as_ref(), data_type)?;
        Ok(stats)
    }

    fn decode_stats(&self) -> Result<ColumnStats, IoError> {
        let min = pool_slice(self.batch.min_scalars(), self.chunk_idx)?
            .map(|b| decode_scalar_bound(b, false))
            .transpose()?
            .flatten();
        let max = pool_slice(self.batch.max_scalars(), self.chunk_idx)?
            .map(|b| decode_scalar_bound(b, true))
            .transpose()?
            .flatten();
        Ok(ColumnStats {
            min,
            max,
            null_count: Some(self.null_count()),
        })
    }

    pub(super) fn storage_bytes(&self) -> u64 {
        let idx = self.chunk_idx_u32();
        let mut total = self
            .batch
            .paged_data_len()
            .map_or(0, |v| v.get(self.chunk_idx));
        if let Some(pi) = self.batch.paged_page_index().map(|v| v.get(self.chunk_idx)) {
            total = total.saturating_add(u64::from(pi.compressed_len()));
        }
        if let Some(s) = find_indexed_span(self.batch.dict_spans(), idx) {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = find_indexed_span(self.batch.fsst_spans(), idx) {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = find_indexed_span(self.batch.zstd_dict_spans(), idx) {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = self.bloom_span() {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = self.page_dict_mask_span() {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        total
    }

    /// Data-area span of this chunk's optional page-level dictionary inverted bitmap. A span with
    /// a length no bitmap can have, or one outside the committed data, reads as absent.
    pub(super) fn page_dict_mask_span(&self) -> Option<BlockSpan> {
        if !self.ordered_skip_indexes {
            return None;
        }
        advisory_span(
            self.batch.page_dict_mask_spans(),
            self.chunk_idx_u32(),
            MAX_PAGE_DICT_MASK_BYTES,
            self.committed_end,
        )
    }

    /// Data-area span of this chunk's optional stripe Bloom filter. A span with a length no
    /// filter can have, or one outside the committed data, reads as absent.
    pub(super) fn bloom_span(&self) -> Option<BlockSpan> {
        if !self.ordered_skip_indexes {
            return None;
        }
        advisory_span(
            self.batch.bloom_spans(),
            self.chunk_idx_u32(),
            MAX_BLOOM_FILTER_BYTES,
            self.committed_end,
        )
    }

    pub(super) fn page_index_bytes(&self) -> u64 {
        self.batch
            .paged_page_index()
            .map_or(0, |v| u64::from(v.get(self.chunk_idx).compressed_len()))
    }

    pub(super) fn paged_meta(&self) -> Result<PagedColumnMeta, IoError> {
        let idx = self.chunk_idx_u32();
        let data_offset = self
            .batch
            .paged_data_offset()
            .ok_or_else(|| IoError::data_corruption("Missing Goose paged_data_offset array"))?
            .get(self.chunk_idx);
        let data_len = self
            .batch
            .paged_data_len()
            .ok_or_else(|| IoError::data_corruption("Missing Goose paged_data_len array"))?
            .get(self.chunk_idx);
        let page_index = BlockSpan::from_fb(
            self.batch
                .paged_page_index()
                .ok_or_else(|| IoError::data_corruption("Missing Goose paged_page_index array"))?
                .get(self.chunk_idx),
        );
        let page_count = self
            .batch
            .paged_page_count()
            .ok_or_else(|| IoError::data_corruption("Missing Goose paged_page_count array"))?
            .get(self.chunk_idx);
        let physical_type = fb::PhysicalType(
            self.batch
                .paged_physical_type()
                .ok_or_else(|| IoError::data_corruption("Missing Goose paged_physical_type array"))?
                .get(self.chunk_idx),
        );
        let meta = PagedColumnMeta {
            data_offset,
            data_len,
            page_index,
            dict: find_indexed_span(self.batch.dict_spans(), idx),
            fsst: find_indexed_span(self.batch.fsst_spans(), idx),
            zstd_dict: find_indexed_span(self.batch.zstd_dict_spans(), idx),
            page_count,
            physical_type,
            page_dict_masks: None,
            bloom_filter: None,
        };
        meta.validate(self.committed_end)?;
        Ok(meta)
    }

    pub(super) fn validate_for_field(&self, field: &goose_ir::Field) -> Result<(), IoError> {
        let null_count = self.null_count();
        if self.stripe_rows == 0
            || self.stripe_rows > MAX_STRIPE_ROWS as u64
            || self.uncompressed_len() == 0
            || null_count > self.stripe_rows
            || (!field.nullable && null_count > 0)
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose column size or nullability"
            ));
        }
        let stripe_rows_usize = self.stripe_rows as usize;
        let null_bytes = if null_count > 0 {
            stripe_rows_usize.div_ceil(8)
        } else {
            0
        };
        let minimum = fixed_bytes(&field.data_type, stripe_rows_usize).saturating_add(null_bytes);
        if self.logical_bytes() < minimum as u64 {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose logical column length"
            ));
        }
        self.stats(&field.data_type)?;
        let p = self.paged_meta()?;
        if !physical_type_compatible_with_ir(p.physical_type, &field.data_type) {
            exn::bail!(IoError::data_corruption(format!(
                "Incompatible Goose physical type {:?} for column '{}'",
                p.physical_type, field.name
            )));
        }
        Ok(())
    }

    pub(super) fn to_owned_meta(self) -> Result<ColumnChunkMeta, IoError> {
        let st = self.decode_stats()?;
        let idx = self.chunk_idx_u32();
        Ok(ColumnChunkMeta {
            uncompressed_len: self.uncompressed_len(),
            logical_bytes: self.logical_bytes(),
            null_count: self.null_count(),
            distinct_count: self.distinct_count(),
            min: st.min,
            max: st.max,
            paged: self.paged_meta()?,
            bloom: self.bloom_span(),
            page_dict_mask: self.page_dict_mask_span(),
            metadata: read_indexed_kv(self.batch.chunk_metadata(), idx),
        })
    }
}

pub(super) fn validate_minmax_bounds(
    min: Option<&ScalarValue>,
    max: Option<&ScalarValue>,
    data_type: &DataType,
) -> Result<(), IoError> {
    let is_nan = |v: &ScalarValue| match v {
        ScalarValue::Float32(x) => x.is_nan(),
        ScalarValue::Float64(x) => x.is_nan(),
        _ => false,
    };
    if let Some(lo) = min {
        if lo.data_type() != *data_type || is_nan(lo) {
            exn::bail!(IoError::data_corruption("Invalid Goose zone-map min bound"));
        }
    }
    if let Some(hi) = max {
        if hi.data_type() != *data_type || is_nan(hi) {
            exn::bail!(IoError::data_corruption("Invalid Goose zone-map max bound"));
        }
    }
    if let (Some(lo), Some(hi)) = (min, max) {
        if !lo.partial_cmp(hi).is_some_and(|o| o.is_le()) {
            exn::bail!(IoError::data_corruption("Invalid Goose zone-map bounds"));
        }
    }
    Ok(())
}

// =============================================================================
// Advisory TableWriteOptions lenient parsing on read
// =============================================================================

fn parse_write_options_lenient(opts: Option<fb::TableWriteOptions<'_>>) -> GooseWriteOptions {
    let Some(opts) = opts else {
        return GooseWriteOptions::default();
    };
    let profile = match opts.profile() {
        None | Some("") | Some("balanced") => EncoderProfile::Balanced,
        Some("fast_query") => EncoderProfile::FastQuery,
        Some("compact_archive") => EncoderProfile::CompactArchive,
        Some(other) => {
            log::warn!("Ignoring unrecognized Goose table write profile '{other}' on read");
            EncoderProfile::Balanced
        }
    };
    let mut column_options = BTreeMap::new();
    if let Some(vec) = opts.column_options() {
        for i in 0..vec.len() {
            let entry = vec.get(i);
            column_options.insert(
                entry.column().to_owned(),
                GooseColumnWriteOptions {
                    encoding: entry.encoding().map(str::to_owned),
                    compression: entry.compression().map(str::to_owned),
                },
            );
        }
    }
    GooseWriteOptions {
        profile,
        column_options,
        compression: opts.compression().map(str::to_owned),
        target_stripe_bytes: opts
            .has_target_stripe_bytes()
            .then_some(opts.target_stripe_bytes()),
        target_column_chunk_bytes: opts
            .has_target_column_chunk_bytes()
            .then_some(opts.target_column_chunk_bytes()),
        stripe_rows: opts
            .has_stripe_rows()
            .then(|| usize::try_from(opts.stripe_rows()).ok())
            .flatten(),
        page_rows: (opts.page_rows() > 0).then_some(opts.page_rows() as usize),
    }
}

fn encode_write_options_fb<'a>(
    fbb: &mut flatbuffers::FlatBufferBuilder<'a>,
    opts: &GooseWriteOptions,
) -> Option<flatbuffers::WIPOffset<fb::TableWriteOptions<'a>>> {
    if opts.is_default() {
        return None;
    }
    let profile = match opts.profile {
        EncoderProfile::FastQuery => Some(fbb.create_string("fast_query")),
        EncoderProfile::Balanced => Some(fbb.create_string("balanced")),
        EncoderProfile::CompactArchive => Some(fbb.create_string("compact_archive")),
    };
    let compression = opts.compression.as_deref().map(|s| fbb.create_string(s));
    let col_opts = if opts.column_options.is_empty() {
        None
    } else {
        let entries: Vec<_> = opts
            .column_options
            .iter()
            .map(|(name, co)| {
                let col = fbb.create_string(name);
                let enc = co.encoding.as_deref().map(|s| fbb.create_string(s));
                let comp = co.compression.as_deref().map(|s| fbb.create_string(s));
                fb::ColumnWriteOption::create(
                    fbb,
                    &fb::ColumnWriteOptionArgs {
                        column: Some(col),
                        encoding: enc,
                        compression: comp,
                    },
                )
            })
            .collect();
        Some(fbb.create_vector(&entries))
    };
    Some(fb::TableWriteOptions::create(
        fbb,
        &fb::TableWriteOptionsArgs {
            profile,
            compression,
            target_stripe_bytes: opts.target_stripe_bytes.unwrap_or(0),
            has_target_stripe_bytes: opts.target_stripe_bytes.is_some(),
            target_column_chunk_bytes: opts.target_column_chunk_bytes.unwrap_or(0),
            has_target_column_chunk_bytes: opts.target_column_chunk_bytes.is_some(),
            stripe_rows: opts.stripe_rows.map_or(0, |v| v as u64),
            has_stripe_rows: opts.stripe_rows.is_some(),
            column_options: col_opts,
            page_rows: opts.page_rows.map_or(0, |v| v as u32),
        },
    ))
}

/// Validates a stripe batch's parallel arrays and returns its stripe count and total row count.
pub(super) fn validate_stripe_batch(
    batch: fb::StripeBatch<'_>,
    expected_cols: usize,
) -> Result<(usize, u64), IoError> {
    let s = batch.stripe_ids().map_or(0, |v| v.len());
    let rows_vec = batch.stripe_rows();
    if rows_vec.map_or(0, |v| v.len()) != s {
        exn::bail!(IoError::data_corruption(
            "Goose StripeBatch stripe_rows length mismatch"
        ));
    }
    if s == 0 {
        return Ok((0, 0));
    }
    let c = batch.num_columns() as usize;
    if c != expected_cols {
        exn::bail!(IoError::data_corruption(
            "Goose StripeBatch num_columns mismatch"
        ));
    }
    let n = s
        .checked_mul(c)
        .ok_or_else(|| IoError::data_corruption("Goose StripeBatch chunk count overflow"))?;
    if u32::try_from(n).is_err() {
        exn::bail!(IoError::data_corruption(
            "Goose StripeBatch chunk count exceeds u32"
        ));
    }
    // Each stripe holds at most `MAX_STRIPE_ROWS` rows and `n` fits in u32, so the sum fits u64.
    let mut rows = 0u64;
    if let Some(rv) = rows_vec {
        for i in 0..s {
            let r = rv.get(i);
            if r == 0 || r > MAX_STRIPE_ROWS as u64 {
                exn::bail!(IoError::data_corruption(
                    "Invalid Goose stripe row count in StripeBatch"
                ));
            }
            rows += r;
        }
    }
    let check_len = |got: usize, name: &str| -> Result<(), IoError> {
        if got != n {
            exn::bail!(IoError::data_corruption(format!(
                "Goose StripeBatch {name} length {got} != {n}"
            )));
        }
        Ok(())
    };
    check_len(
        batch.uncompressed_len().map_or(0, |v| v.len()),
        "uncompressed_len",
    )?;
    check_len(
        batch.logical_bytes().map_or(0, |v| v.len()),
        "logical_bytes",
    )?;
    check_len(batch.null_count().map_or(0, |v| v.len()), "null_count")?;
    check_len(
        batch.distinct_kind().map_or(0, |v| v.len()),
        "distinct_kind",
    )?;
    check_len(
        batch.distinct_value().map_or(0, |v| v.len()),
        "distinct_value",
    )?;
    check_len(
        batch.paged_data_offset().map_or(0, |v| v.len()),
        "paged_data_offset",
    )?;
    check_len(
        batch.paged_data_len().map_or(0, |v| v.len()),
        "paged_data_len",
    )?;
    check_len(
        batch.paged_page_index().map_or(0, |v| v.len()),
        "paged_page_index",
    )?;
    check_len(
        batch.paged_page_count().map_or(0, |v| v.len()),
        "paged_page_count",
    )?;
    check_len(
        batch.paged_physical_type().map_or(0, |v| v.len()),
        "paged_physical_type",
    )?;
    for pool in [batch.min_scalars(), batch.max_scalars()]
        .into_iter()
        .flatten()
    {
        let Some(offsets) = pool.offsets() else {
            exn::bail!(IoError::data_corruption(
                "Goose scalar pool missing offsets"
            ));
        };
        if offsets.len() != n + 1 {
            exn::bail!(IoError::data_corruption(
                "Goose scalar pool offsets length mismatch"
            ));
        }
    }
    for spans in [
        batch.dict_spans(),
        batch.fsst_spans(),
        batch.zstd_dict_spans(),
        batch.blob_spans(),
    ] {
        if !sorted_spans(spans, n) {
            exn::bail!(IoError::data_corruption(
                "Goose StripeBatch sparse span indices out of order or range"
            ));
        }
    }
    if let Some(vec) = batch.chunk_metadata() {
        let mut prev: Option<u32> = None;
        for i in 0..vec.len() {
            let idx = vec.get(i).chunk_idx();
            if idx as usize >= n || prev.is_some_and(|p| idx < p) {
                exn::bail!(IoError::data_corruption(
                    "Goose StripeBatch chunk_metadata indices out of order or range"
                ));
            }
            prev = Some(idx);
        }
    }
    Ok((s, rows))
}

// =============================================================================
// Zero-copy catalog loading (full snapshot + delta chains)
// =============================================================================

pub(super) struct CatalogRead {
    pub(super) root: Root,
    pub(super) catalog: Arc<CatalogView>,
    pub(super) chain: CatalogChain,
    pub(super) file_len: u64,
}

fn parse_table_location(
    entry: fb::TableEntry<'_>,
    seg_idx: usize,
    container_idx: usize,
    is_delta_op: bool,
    committed_end: u64,
) -> Result<TableLocation, IoError> {
    let name = entry.name().to_owned();
    if name.is_empty() {
        exn::bail!(IoError::data_corruption("Invalid empty Goose table name"));
    }
    let schema = GooseSchema::from_fb(entry.schema())?;
    let ir_schema = Arc::new(schema.to_ir()?);
    let options = parse_write_options_lenient(entry.options());
    if let Err(err) = options.validate_for_schema(&ir_schema) {
        log::warn!("Ignoring unrecognized Goose write option hints on table '{name}': {err}");
    }
    let metadata = read_kv_map(entry.metadata());
    let sort_keys = entry
        .sort_keys()
        .map(|sks| {
            (0..sks.len())
                .map(|i| {
                    let sk = sks.get(i);
                    SortKey {
                        field_id: sk.field_id(),
                        descending: sk.descending(),
                        nulls_first: sk.nulls_first(),
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    let (stripe_count, stripe_rows) = match entry.stripes() {
        Some(batch) => validate_stripe_batch(batch, ir_schema.len())?,
        None => (0, 0),
    };
    // Planning treats `total_rows` as an exact count and an upper bound for overflow proofs.
    if stripe_rows != entry.total_rows() {
        exn::bail!(IoError::data_corruption(format!(
            "Goose table '{name}' claims {} rows but its stripes hold {stripe_rows}",
            entry.total_rows()
        )));
    }
    let mut column_summaries = Vec::with_capacity(ir_schema.len());
    if let Some(fb_sums) = entry.column_summaries() {
        if fb_sums.len() != ir_schema.len() {
            exn::bail!(IoError::data_corruption(
                "Goose table column summaries length mismatch"
            ));
        }
        for (i, field) in ir_schema.fields.iter().enumerate() {
            column_summaries.push(MergedColumnSummary::from_fb(
                fb_sums.get(i),
                &field.data_type,
                entry.total_rows(),
            )?);
        }
    } else if entry.total_rows() > 0 {
        column_summaries.resize_with(ir_schema.len(), || MergedColumnSummary {
            min_incomplete: true,
            max_incomplete: true,
            has_non_null: true,
            recorded_stripes: 1,
            ..Default::default()
        });
    } else {
        column_summaries.resize_with(ir_schema.len(), MergedColumnSummary::default);
    }
    let stripe_runs = if stripe_count > 0 {
        vec![StripeRun {
            seg_idx,
            container_idx,
            is_delta_op,
            count: stripe_count,
            committed_end,
        }]
    } else {
        Vec::new()
    };
    Ok(TableLocation {
        name,
        schema,
        ir_schema,
        options,
        metadata,
        sort_keys,
        next_stripe_id: entry.next_stripe_id(),
        total_rows: entry.total_rows(),
        total_storage_bytes: entry.total_storage_bytes(),
        column_summaries,
        stripe_runs,
        total_stripes: stripe_count,
    })
}

pub(super) fn read_catalog(
    root: Root,
    file_len: u64,
    mut read: impl FnMut(CatalogSegmentRef) -> Result<Bytes, IoError>,
) -> Result<CatalogRead, IoError> {
    let mut current = CatalogSegmentRef::from(root);
    let mut before = root.committed_len - ROOT_BYTES as u64;
    let mut chain = CatalogChain::default();
    let mut raw_segments: Vec<(VerifiedSegment, u64)> = Vec::new();
    let base_seg_idx = loop {
        current.validate(before)?;
        chain.charge(current)?;
        let raw = read(current)?;
        let seg = current.decode(raw)?;
        let committed_end = current.offset;
        let seg_root = seg.root();
        let has_tables = seg_root.tables().is_some();
        let has_base = seg_root.base().is_some();
        let has_ops = seg_root.ops().is_some_and(|ops| !ops.is_empty());
        let seg_idx = raw_segments.len();
        if has_tables && !has_base && !has_ops {
            raw_segments.push((seg, committed_end));
            break seg_idx;
        }
        if !has_tables
            && has_base
            && chain.depth < MAX_CATALOG_DELTA_CHAIN
            && (chain.depth as u64) < root.generation - 1
        {
            let base = CatalogSegmentRef::from_fb(seg_root.base().unwrap());
            raw_segments.push((seg, committed_end));
            chain.depth += 1;
            before = current
                .offset
                .checked_sub(ROOT_BYTES as u64)
                .ok_or_else(|| IoError::data_corruption("Invalid Goose catalog base offset"))?;
            current = base;
            continue;
        }
        exn::bail!(IoError::data_corruption(
            "Invalid Goose catalog delta chain"
        ));
    };

    let (base_seg, base_end) = &raw_segments[base_seg_idx];
    let base_root = base_seg.root();
    let file_metadata = read_kv_map(base_root.metadata());
    let mut tables = BTreeMap::new();
    if let Some(fb_tables) = base_root.tables() {
        for i in 0..fb_tables.len() {
            let loc = parse_table_location(fb_tables.get(i), base_seg_idx, i, false, *base_end)?;
            if tables.insert(loc.name.clone(), loc).is_some() {
                exn::bail!(IoError::data_corruption("Duplicate Goose table in catalog"));
            }
        }
    }

    // Apply delta segments oldest-to-newest (reverse of discovery order) with zero stripe copy.
    for seg_idx in (0..base_seg_idx).rev() {
        let (seg, seg_end) = &raw_segments[seg_idx];
        let seg_root = seg.root();
        let Some(ops) = seg_root.ops() else {
            continue;
        };
        for op_idx in 0..ops.len() {
            let op = ops.get(op_idx);
            match op.kind() {
                fb::DeltaOpKind::PutTable => {
                    if op.stripes().is_some() {
                        exn::bail!(IoError::data_corruption(
                            "Goose PutTable delta must not carry sibling stripes"
                        ));
                    }
                    let fb_table = op.table().ok_or_else(|| {
                        IoError::data_corruption("Goose PutTable delta missing table entry")
                    })?;
                    let loc = parse_table_location(fb_table, seg_idx, op_idx, true, *seg_end)?;
                    tables.insert(loc.name.clone(), loc);
                }
                fb::DeltaOpKind::DropTable => {
                    if op.table().is_some() || op.stripes().is_some() {
                        exn::bail!(IoError::data_corruption(
                            "Goose DropTable delta must not carry table or stripes"
                        ));
                    }
                    let name = op.table_name();
                    if tables.remove(name).is_none() {
                        exn::bail!(IoError::data_corruption(
                            "Goose delta drops an unknown table"
                        ));
                    }
                }
                fb::DeltaOpKind::AppendStripes => {
                    if op.table().is_some() {
                        exn::bail!(IoError::data_corruption(
                            "Goose AppendStripes delta must not carry sibling table"
                        ));
                    }
                    let name = op.table_name();
                    let table = tables.get_mut(name).ok_or_else(|| {
                        IoError::data_corruption("Goose delta appends stripes to an unknown table")
                    })?;
                    let (added_stripes, added_rows) = match op.stripes() {
                        Some(batch) => {
                            let (count, rows) =
                                validate_stripe_batch(batch, table.ir_schema.len())?;
                            if let Some(ids) = batch.stripe_ids() {
                                for j in 0..count {
                                    if ids.get(j) != table.next_stripe_id {
                                        exn::bail!(IoError::data_corruption(
                                            "Unexpected Goose delta stripe ID"
                                        ));
                                    }
                                    table.next_stripe_id =
                                        table.next_stripe_id.checked_add(1).ok_or_else(|| {
                                            IoError::overflow("Goose stripe ID overflow")
                                        })?;
                                }
                            }
                            (count, rows)
                        }
                        None => (0, 0),
                    };
                    if added_rows != op.added_rows() {
                        exn::bail!(IoError::data_corruption(format!(
                            "Goose delta claims {} added rows but its stripes hold {added_rows}",
                            op.added_rows()
                        )));
                    }
                    if added_stripes > 0 {
                        table.stripe_runs.push(StripeRun {
                            seg_idx,
                            container_idx: op_idx,
                            is_delta_op: true,
                            count: added_stripes,
                            committed_end: *seg_end,
                        });
                        table.total_stripes += added_stripes;
                    }
                    table.total_rows =
                        table.total_rows.checked_add(added_rows).ok_or_else(|| {
                            IoError::data_corruption("Goose table row count overflow")
                        })?;
                    table.total_storage_bytes = table
                        .total_storage_bytes
                        .saturating_add(op.added_storage_bytes());
                    if let Some(delta_sums) = op.column_summaries() {
                        if delta_sums.len() != table.ir_schema.len() {
                            exn::bail!(IoError::data_corruption(
                                "Goose delta column summary length mismatch"
                            ));
                        }
                        for (col_idx, field) in table.ir_schema.fields.iter().enumerate() {
                            let delta_sum = MergedColumnSummary::from_fb(
                                delta_sums.get(col_idx),
                                &field.data_type,
                                op.added_rows(),
                            )?;
                            table.column_summaries[col_idx].merge_from(&delta_sum);
                        }
                    } else if op.added_rows() > 0 {
                        for sum in &mut table.column_summaries {
                            sum.has_non_null = true;
                            sum.min_incomplete = true;
                            sum.max_incomplete = true;
                            sum.min = None;
                            sum.max = None;
                            sum.recorded_stripes = sum.recorded_stripes.saturating_add(1);
                            sum.recompute_exact_distinct();
                        }
                    }
                }
                other => {
                    exn::bail!(IoError::data_corruption(format!(
                        "Unsupported Goose catalog delta op kind {}",
                        other.0
                    )));
                }
            }
        }
    }

    let segments = raw_segments.into_iter().map(|(s, _)| s).collect();
    Ok(CatalogRead {
        root,
        catalog: Arc::new(CatalogView {
            segments,
            file_metadata,
            tables,
        }),
        chain,
        file_len,
    })
}

// =============================================================================
// Owned catalog structures (used only on write/compaction) + FlatBuffers encoder
// =============================================================================

#[derive(Clone, Debug, Default)]
pub(super) struct OwnedCatalog {
    pub(super) metadata: BTreeMap<String, String>,
    pub(super) tables: BTreeMap<String, OwnedTableEntry>,
}

#[derive(Clone, Debug)]
pub(super) struct OwnedTableEntry {
    pub(super) name: String,
    pub(super) schema: GooseSchema,
    pub(super) next_stripe_id: u64,
    pub(super) total_rows: u64,
    pub(super) total_storage_bytes: u64,
    pub(super) stripes: Vec<StripeMeta>,
    pub(super) column_summaries: Vec<MergedColumnSummary>,
    pub(super) options: GooseWriteOptions,
    pub(super) metadata: BTreeMap<String, String>,
    pub(super) sort_keys: Vec<SortKey>,
}

impl OwnedTableEntry {
    pub(super) fn new(name: &str, schema: &Schema, options: GooseWriteOptions) -> Self {
        Self {
            name: name.to_owned(),
            schema: GooseSchema::from_ir(schema),
            next_stripe_id: 0,
            total_rows: 0,
            total_storage_bytes: 0,
            stripes: Vec::new(),
            column_summaries: vec![MergedColumnSummary::default(); schema.len()],
            options,
            metadata: BTreeMap::new(),
            sort_keys: Vec::new(),
        }
    }

    pub(super) fn push_stripe(
        &mut self,
        mut stripe: StripeMeta,
        hlls: &[Option<TableHll>],
    ) -> Result<(), IoError> {
        stripe.stripe_id = self.next_stripe_id;
        self.next_stripe_id = self
            .next_stripe_id
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Goose stripe ID overflow"))?;
        self.total_rows = self.total_rows.saturating_add(stripe.num_rows);
        for (idx, col) in stripe.columns.iter().enumerate() {
            self.total_storage_bytes = self.total_storage_bytes.saturating_add(col.storage_bytes());
            if let Some(summary) = self.column_summaries.get_mut(idx) {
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

impl OwnedCatalog {
    pub(super) fn table_mut(
        &mut self,
        name: &str,
        schema: &Schema,
        mode: SinkWriteMode,
        options: Option<&GooseWriteOptions>,
    ) -> Result<&mut OwnedTableEntry, IoError> {
        if name.is_empty() {
            exn::bail!(IoError::invalid_sql("Goose table name cannot be empty"));
        }
        use std::collections::btree_map::Entry;
        match self.tables.entry(name.to_owned()) {
            Entry::Vacant(entry) => Ok(entry.insert(OwnedTableEntry::new(
                name,
                schema,
                options.cloned().unwrap_or_default(),
            ))),
            Entry::Occupied(mut entry) => {
                match mode {
                    SinkWriteMode::ErrorIfExists => exn::bail!(IoError::cas_conflict(format!(
                        "Goose table '{name}' already exists"
                    ))),
                    SinkWriteMode::Overwrite => {
                        let options = options.unwrap_or(&entry.get().options).clone();
                        *entry.get_mut() = OwnedTableEntry::new(name, schema, options);
                    }
                    SinkWriteMode::Append => {
                        if !entry.get().schema.to_ir()?.same_layout(schema) {
                            exn::bail!(IoError::type_mismatch(format!(
                                "Schema of append does not match Goose table '{name}'"
                            )));
                        }
                    }
                }
                Ok(entry.into_mut())
            }
        }
    }
}

fn encode_packed_pool<'a>(
    fbb: &mut flatbuffers::FlatBufferBuilder<'a>,
    offsets: &[u32],
    data: &[u8],
) -> Option<flatbuffers::WIPOffset<fb::PackedBytePool<'a>>> {
    if data.is_empty() {
        return None;
    }
    let off_vec = fbb.create_vector(offsets);
    let data_vec = fbb.create_vector(data);
    Some(fb::PackedBytePool::create(
        fbb,
        &fb::PackedBytePoolArgs {
            offsets: Some(off_vec),
            data: Some(data_vec),
        },
    ))
}

fn encode_stripe_batch_fb<'a>(
    fbb: &mut flatbuffers::FlatBufferBuilder<'a>,
    num_columns: usize,
    stripes: &[StripeMeta],
) -> Result<Option<flatbuffers::WIPOffset<fb::StripeBatch<'a>>>, IoError> {
    if stripes.is_empty() {
        return Ok(None);
    }
    let s = stripes.len();
    let n = s
        .checked_mul(num_columns)
        .ok_or_else(|| IoError::overflow("Goose stripe chunk count overflow"))?;
    if u32::try_from(n).is_err() {
        exn::bail!(IoError::overflow("Goose stripe chunk count exceeds u32"));
    }
    let stripe_ids: Vec<u64> = stripes.iter().map(|st| st.stripe_id).collect();
    let stripe_rows: Vec<u64> = stripes.iter().map(|st| st.num_rows).collect();

    let mut uncompressed_len = Vec::with_capacity(n);
    let mut logical_bytes = Vec::with_capacity(n);
    let mut null_count = Vec::with_capacity(n);
    let mut distinct_kind = Vec::with_capacity(n);
    let mut distinct_value = Vec::with_capacity(n);
    let mut paged_data_offset = Vec::with_capacity(n);
    let mut paged_data_len = Vec::with_capacity(n);
    let mut paged_page_index = Vec::with_capacity(n);
    let mut paged_page_count = Vec::with_capacity(n);
    let mut paged_physical_type = Vec::with_capacity(n);

    let mut min_offsets = Vec::with_capacity(n + 1);
    let mut min_data = Vec::new();
    let mut max_offsets = Vec::with_capacity(n + 1);
    let mut max_data = Vec::new();
    min_offsets.push(0u32);
    max_offsets.push(0u32);

    let mut dict_spans: Vec<fb::IndexedBlockSpan> = Vec::new();
    let mut fsst_spans: Vec<fb::IndexedBlockSpan> = Vec::new();
    let mut zstd_dict_spans: Vec<fb::IndexedBlockSpan> = Vec::new();
    // Skip indexes live in the data area, so the catalog carries only their spans and its size
    // scales with the schema and stripe count alone.
    let mut bloom_spans: Vec<fb::IndexedBlockSpan> = Vec::new();
    let mut page_dict_mask_spans: Vec<fb::IndexedBlockSpan> = Vec::new();
    let mut chunk_metadata = Vec::new();

    // Column-major order: `chunk_idx = col_idx * s + stripe_idx`.
    for col_idx in 0..num_columns {
        for (stripe_idx, stripe) in stripes.iter().enumerate() {
            let chunk_idx = (col_idx * s + stripe_idx) as u32;
            let col = stripe
                .columns
                .get(col_idx)
                .ok_or_else(|| IoError::data_corruption("Goose stripe missing column chunk"))?;
            uncompressed_len.push(col.uncompressed_len);
            logical_bytes.push(col.logical_bytes);
            null_count.push(col.null_count);
            let (dk, dv) = match col.distinct_count {
                Some(DistinctCount::Exact(v)) => (fb::DistinctKind::Exact.0, v),
                Some(DistinctCount::Approximate(v)) => (fb::DistinctKind::Approximate.0, v),
                None => (fb::DistinctKind::Unknown.0, 0),
            };
            distinct_kind.push(dk);
            distinct_value.push(dv);

            if let Some(v) = &col.min {
                let b = encode_scalar_bound(v, false)?;
                min_data.extend_from_slice(&b);
            }
            let min_off = u32::try_from(min_data.len())
                .map_err(|_| IoError::overflow("Goose min_scalars pool exceeds 4 GiB"))?;
            min_offsets.push(min_off);

            if let Some(v) = &col.max {
                let b = encode_scalar_bound(v, true)?;
                max_data.extend_from_slice(&b);
            }
            let max_off = u32::try_from(max_data.len())
                .map_err(|_| IoError::overflow("Goose max_scalars pool exceeds 4 GiB"))?;
            max_offsets.push(max_off);

            let p = &col.paged;
            if let Some(b) = col.bloom {
                bloom_spans.push(fb::IndexedBlockSpan::new(chunk_idx, 0, &b.to_fb()));
            }
            if let Some(m) = col.page_dict_mask {
                page_dict_mask_spans.push(fb::IndexedBlockSpan::new(chunk_idx, 0, &m.to_fb()));
            }
            paged_data_offset.push(p.data_offset);
            paged_data_len.push(p.data_len);
            paged_page_index.push(p.page_index.to_fb());
            paged_page_count.push(p.page_count);
            paged_physical_type.push(p.physical_type.0);
            if let Some(d) = p.dict {
                dict_spans.push(fb::IndexedBlockSpan::new(chunk_idx, 0, &d.to_fb()));
            }
            if let Some(f) = p.fsst {
                fsst_spans.push(fb::IndexedBlockSpan::new(chunk_idx, 0, &f.to_fb()));
            }
            if let Some(z) = p.zstd_dict {
                zstd_dict_spans.push(fb::IndexedBlockSpan::new(chunk_idx, 0, &z.to_fb()));
            }
            for (k, v) in &col.metadata {
                let ko = fbb.create_string(k);
                let vo = fbb.create_string(v);
                chunk_metadata.push(fb::IndexedKeyValue::create(
                    fbb,
                    &fb::IndexedKeyValueArgs {
                        chunk_idx,
                        key: Some(ko),
                        value: Some(vo),
                    },
                ));
            }
        }
    }

    let stripe_ids_v = fbb.create_vector(&stripe_ids);
    let stripe_rows_v = fbb.create_vector(&stripe_rows);
    let uncompressed_len_v = fbb.create_vector(&uncompressed_len);
    let logical_bytes_v = fbb.create_vector(&logical_bytes);
    let null_count_v = fbb.create_vector(&null_count);
    let distinct_kind_v = fbb.create_vector(&distinct_kind);
    let distinct_value_v = fbb.create_vector(&distinct_value);
    let paged_data_offset_v = fbb.create_vector(&paged_data_offset);
    let paged_data_len_v = fbb.create_vector(&paged_data_len);
    let paged_page_index_v = fbb.create_vector(&paged_page_index);
    let paged_page_count_v = fbb.create_vector(&paged_page_count);
    let paged_physical_type_v = fbb.create_vector(&paged_physical_type);
    let min_scalars = encode_packed_pool(fbb, &min_offsets, &min_data);
    let max_scalars = encode_packed_pool(fbb, &max_offsets, &max_data);
    let dict_spans_v = (!dict_spans.is_empty()).then(|| fbb.create_vector(&dict_spans));
    let fsst_spans_v = (!fsst_spans.is_empty()).then(|| fbb.create_vector(&fsst_spans));
    let zstd_dict_spans_v =
        (!zstd_dict_spans.is_empty()).then(|| fbb.create_vector(&zstd_dict_spans));
    let bloom_spans_v = (!bloom_spans.is_empty()).then(|| fbb.create_vector(&bloom_spans));
    let page_dict_mask_spans_v =
        (!page_dict_mask_spans.is_empty()).then(|| fbb.create_vector(&page_dict_mask_spans));
    let chunk_metadata_v = (!chunk_metadata.is_empty()).then(|| fbb.create_vector(&chunk_metadata));

    Ok(Some(fb::StripeBatch::create(
        fbb,
        &fb::StripeBatchArgs {
            num_columns: num_columns as u32,
            stripe_ids: Some(stripe_ids_v),
            stripe_rows: Some(stripe_rows_v),
            uncompressed_len: Some(uncompressed_len_v),
            logical_bytes: Some(logical_bytes_v),
            null_count: Some(null_count_v),
            distinct_kind: Some(distinct_kind_v),
            distinct_value: Some(distinct_value_v),
            paged_data_offset: Some(paged_data_offset_v),
            paged_data_len: Some(paged_data_len_v),
            paged_page_index: Some(paged_page_index_v),
            paged_page_count: Some(paged_page_count_v),
            paged_physical_type: Some(paged_physical_type_v),
            min_scalars,
            max_scalars,
            dict_spans: dict_spans_v,
            fsst_spans: fsst_spans_v,
            zstd_dict_spans: zstd_dict_spans_v,
            blob_spans: None,
            chunk_metadata: chunk_metadata_v,
            bloom_spans: bloom_spans_v,
            page_dict_mask_spans: page_dict_mask_spans_v,
        },
    )))
}

fn encode_table_fb<'a>(
    fbb: &mut flatbuffers::FlatBufferBuilder<'a>,
    table: &OwnedTableEntry,
) -> Result<flatbuffers::WIPOffset<fb::TableEntry<'a>>, IoError> {
    let name = fbb.create_string(&table.name);
    let schema = table.schema.encode_fb(fbb);
    let stripes = encode_stripe_batch_fb(fbb, table.schema.fields.len(), &table.stripes)?;
    let mut sum_offs = Vec::with_capacity(table.column_summaries.len());
    for sum in &table.column_summaries {
        sum_offs.push(sum.encode_fb(fbb)?);
    }
    let sums_vec = fbb.create_vector(&sum_offs);
    let options = encode_write_options_fb(fbb, &table.options);
    let metadata = encode_kv_map(fbb, &table.metadata);
    let sort_keys = if table.sort_keys.is_empty() {
        None
    } else {
        let sk_offs: Vec<_> = table
            .sort_keys
            .iter()
            .map(|sk| {
                fb::SortKey::create(
                    fbb,
                    &fb::SortKeyArgs {
                        field_id: sk.field_id,
                        descending: sk.descending,
                        nulls_first: sk.nulls_first,
                    },
                )
            })
            .collect();
        Some(fbb.create_vector(&sk_offs))
    };
    Ok(fb::TableEntry::create(
        fbb,
        &fb::TableEntryArgs {
            name: Some(name),
            schema: Some(schema),
            next_stripe_id: table.next_stripe_id,
            total_rows: table.total_rows,
            total_storage_bytes: table.total_storage_bytes,
            stripes,
            column_summaries: Some(sums_vec),
            options,
            metadata,
            sort_keys,
        },
    ))
}

pub(super) fn encode_snapshot_fb(catalog: &OwnedCatalog) -> Result<Vec<u8>, IoError> {
    let est_stripes: usize = catalog.tables.values().map(|t| t.stripes.len()).sum();
    let mut fbb = flatbuffers::FlatBufferBuilder::with_capacity(1024 + est_stripes * 1024);
    let metadata = encode_kv_map(&mut fbb, &catalog.metadata);
    let mut table_offs = Vec::with_capacity(catalog.tables.len());
    for table in catalog.tables.values() {
        table_offs.push(encode_table_fb(&mut fbb, table)?);
    }
    let tables_vec = fbb.create_vector(&table_offs);
    let seg = fb::CatalogSegment::create(
        &mut fbb,
        &fb::CatalogSegmentArgs {
            version: VERSION,
            metadata,
            tables: Some(tables_vec),
            base: None,
            ops: None,
        },
    );
    fb::finish_catalog_segment_buffer(&mut fbb, seg);
    Ok(fbb.finished_data().to_vec())
}

pub(super) enum DeltaMutation<'a> {
    PutTable(&'a OwnedTableEntry),
    DropTable(&'a str),
    AppendStripes {
        table_name: &'a str,
        stripes: &'a [StripeMeta],
        delta_summaries: &'a [MergedColumnSummary],
        added_rows: u64,
        added_storage_bytes: u64,
    },
}

pub(super) fn encode_delta_fb(
    base: (Root, CatalogChain),
    mutation: DeltaMutation<'_>,
) -> Result<Option<Vec<u8>>, IoError> {
    let (base_root, chain) = base;
    if chain.depth >= MAX_CATALOG_DELTA_CHAIN {
        return Ok(None);
    }
    let mut fbb = flatbuffers::FlatBufferBuilder::with_capacity(2048);
    let op = match mutation {
        DeltaMutation::PutTable(table) => {
            let name = fbb.create_string(&table.name);
            let tbl = encode_table_fb(&mut fbb, table)?;
            fb::CatalogDeltaOp::create(
                &mut fbb,
                &fb::CatalogDeltaOpArgs {
                    kind: fb::DeltaOpKind::PutTable,
                    table_name: Some(name),
                    table: Some(tbl),
                    stripes: None,
                    column_summaries: None,
                    added_rows: 0,
                    added_storage_bytes: 0,
                },
            )
        }
        DeltaMutation::DropTable(name_str) => {
            let name = fbb.create_string(name_str);
            fb::CatalogDeltaOp::create(
                &mut fbb,
                &fb::CatalogDeltaOpArgs {
                    kind: fb::DeltaOpKind::DropTable,
                    table_name: Some(name),
                    table: None,
                    stripes: None,
                    column_summaries: None,
                    added_rows: 0,
                    added_storage_bytes: 0,
                },
            )
        }
        DeltaMutation::AppendStripes {
            table_name,
            stripes,
            delta_summaries,
            added_rows,
            added_storage_bytes,
        } => {
            let name = fbb.create_string(table_name);
            let num_columns = delta_summaries.len();
            let stripes_batch = encode_stripe_batch_fb(&mut fbb, num_columns, stripes)?;
            let mut sum_offs = Vec::with_capacity(delta_summaries.len());
            for sum in delta_summaries {
                sum_offs.push(sum.encode_fb(&mut fbb)?);
            }
            let sums_vec = fbb.create_vector(&sum_offs);
            fb::CatalogDeltaOp::create(
                &mut fbb,
                &fb::CatalogDeltaOpArgs {
                    kind: fb::DeltaOpKind::AppendStripes,
                    table_name: Some(name),
                    table: None,
                    stripes: stripes_batch,
                    column_summaries: Some(sums_vec),
                    added_rows,
                    added_storage_bytes,
                },
            )
        }
    };
    let ops_vec = fbb.create_vector(&[op]);
    let base_ref = CatalogSegmentRef::from(base_root).to_fb();
    let seg = fb::CatalogSegment::create(
        &mut fbb,
        &fb::CatalogSegmentArgs {
            version: VERSION,
            metadata: None,
            tables: None,
            base: Some(&base_ref),
            ops: Some(ops_vec),
        },
    );
    fb::finish_catalog_segment_buffer(&mut fbb, seg);
    let bytes = fbb.finished_data().to_vec();
    if chain.permits_delta(bytes.len() as u64) {
        Ok(Some(bytes))
    } else {
        Ok(None)
    }
}

/// Choose uncompressed (zero-copy/zero-decompress for small catalogs <= 64 KiB) or LZ4
/// when a large FlatBuffers catalog shrinks meaningfully.
pub(super) fn compress_catalog_payload(fb_bytes: &[u8]) -> (Vec<u8>, u8) {
    if fb_bytes.len() <= CATALOG_INLINE_UNCOMPRESSED_MAX {
        return (fb_bytes.to_vec(), CATALOG_CODEC_NONE);
    }
    let compressed = lz4_flex::block::compress(fb_bytes);
    if compressed.len() * 100 < fb_bytes.len() * 85 {
        (compressed, CATALOG_CODEC_LZ4)
    } else {
        (fb_bytes.to_vec(), CATALOG_CODEC_NONE)
    }
}

/// Table metadata key marking field IDs a writer assigned from an external schema (such as an
/// Apache Iceberg table's) rather than by column position.
pub(super) const ASSIGNED_FIELD_IDS_KEY: &str = "goose.assigned-field-ids";

/// `(field_id, storage_bytes, bounds and null count)` of each column of a table.
pub(super) type ColumnSummaries = Vec<(u32, u64, ColumnStats)>;

/// File-level statistics of each column, keyed by the field ID the writer stored:
/// `(field_id, storage_bytes, bounds and null count)`. A bound some stripe could not
/// record is omitted, so the remaining bounds always cover every stored value.
fn normalize_summary_bound(bound: &ScalarValue, is_upper: bool) -> Option<ScalarValue> {
    match bound {
        ScalarValue::Utf8(s) if s.len() > MAX_SCALAR_BYTES_LEN => {
            if is_upper {
                super::schema::utf8_prefix_upper(s).map(ScalarValue::Utf8)
            } else {
                Some(ScalarValue::Utf8(
                    super::schema::truncate_utf8_prefix(s, MAX_SCALAR_BYTES_LEN).to_owned(),
                ))
            }
        }
        ScalarValue::Binary(b) if b.len() > MAX_SCALAR_BYTES_LEN => {
            if is_upper {
                super::schema::binary_prefix_upper(b).map(ScalarValue::Binary)
            } else {
                Some(ScalarValue::Binary(b[..MAX_SCALAR_BYTES_LEN].to_vec()))
            }
        }
        _ => Some(bound.clone()),
    }
}

pub(super) fn summarize_columns(
    schema: &GooseSchema,
    summaries: &[MergedColumnSummary],
) -> ColumnSummaries {
    schema
        .fields
        .iter()
        .zip(summaries)
        .map(|(field, summary)| {
            let stats = ColumnStats {
                min: summary
                    .min
                    .as_ref()
                    .filter(|_| !summary.min_incomplete)
                    .and_then(|v| normalize_summary_bound(v, false)),
                max: summary
                    .max
                    .as_ref()
                    .filter(|_| !summary.max_incomplete)
                    .and_then(|v| normalize_summary_bound(v, true)),
                null_count: Some(summary.null_count),
            };
            (field.id, summary.storage_bytes, stats)
        })
        .collect()
}

impl super::GooseTableSource {
    fn table_location(&self) -> Result<&TableLocation, IoError> {
        self.catalog.tables.get(&self.table_name).ok_or_else(|| {
            IoError::table_not_found(format!("Goose table '{}' does not exist", self.table_name))
                .into()
        })
    }

    /// Field IDs stored for the table's columns, in schema order.
    pub(crate) fn field_ids(&self) -> Result<Vec<u32>, IoError> {
        Ok(self
            .table_location()?
            .schema
            .fields
            .iter()
            .map(|f| f.id)
            .collect())
    }

    /// Whether the writer assigned the field IDs from an external schema; see
    /// [`ASSIGNED_FIELD_IDS_KEY`]. Positional IDs alone do not identify a column across schemas.
    pub(crate) fn has_assigned_field_ids(&self) -> Result<bool, IoError> {
        Ok(self
            .table_location()?
            .metadata
            .get(ASSIGNED_FIELD_IDS_KEY)
            .is_some_and(|v| v == "true"))
    }

    /// Committed row count of the table.
    pub(crate) fn total_rows(&self) -> Result<u64, IoError> {
        Ok(self.table_location()?.total_rows)
    }

    /// Table-level column statistics; see [`summarize_columns`].
    pub(crate) fn column_summaries(&self) -> Result<ColumnSummaries, IoError> {
        let loc = self.table_location()?;
        Ok(summarize_columns(&loc.schema, &loc.column_summaries))
    }

    /// `(stripe_id, num_rows)` of each stripe in row order. A row's ordinal position in the
    /// table is the sum of the rows of the stripes before its own plus its offset in it.
    pub(crate) fn stripe_rows(&self) -> Result<Vec<(u64, u64)>, IoError> {
        let tv = TableView {
            catalog: self.catalog.as_ref(),
            loc: self.table_location()?,
        };
        (0..tv.num_stripes())
            .map(|i| {
                let sv = tv.stripe(i)?;
                Ok((sv.stripe_id(), sv.num_rows()))
            })
            .collect()
    }

    /// Zone-map statistics of each column in stripe `stripe_idx`, when recorded.
    pub(crate) fn stripe_column_stats(
        &self,
        stripe_idx: usize,
    ) -> Result<Vec<Option<ColumnStats>>, IoError> {
        let tv = TableView {
            catalog: self.catalog.as_ref(),
            loc: self.table_location()?,
        };
        let sv = tv.stripe(stripe_idx)?;
        Ok(self
            .schema
            .fields
            .iter()
            .enumerate()
            .map(|(c, field)| {
                (c < sv.num_columns())
                    .then(|| sv.column(c).ok()?.stats(&field.data_type).ok())
                    .flatten()
            })
            .collect())
    }
}
