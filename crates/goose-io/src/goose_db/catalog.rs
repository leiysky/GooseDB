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
use super::codec::ColumnCodec;
use super::encoding::fixed_bytes;
use super::encoding::ColumnEncoding;
use super::paged::PagedColumnMeta;
use super::schema::decode_scalar;
use super::schema::encode_kv_map;
use super::schema::encode_scalar;
use super::schema::physical_type_compatible_with_ir;
use super::schema::read_kv_map;
use super::schema::GooseSchema;
use super::schema::TableHll;
use super::stripe::BlockSpan;
use super::stripe::ColumnChunkMeta;
use super::stripe::ColumnLayout;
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

/// Distinguishes torn/incomplete writes (eligible to fall back to the other root slot)
/// from valid-CRC commits that are unsupported or structurally invalid (never rolled back).
pub(super) enum CatalogAttemptError {
    Fallback(exn::Exn<IoError>),
    Fatal(exn::Exn<IoError>),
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

    fn validate(self, before: u64) -> std::result::Result<(), CatalogAttemptError> {
        let max_comp = match self.codec {
            CATALOG_CODEC_NONE => self.uncompressed_len,
            CATALOG_CODEC_LZ4 => {
                lz4_flex::block::get_maximum_output_size(self.uncompressed_len as usize) as u64
            }
            other => {
                return Err(CatalogAttemptError::Fatal(exn::Exn::new(
                    IoError::data_corruption(format!("Unsupported Goose catalog codec {other}")),
                )));
            }
        };
        if self.offset < DATA_START
            || self.uncompressed_len == 0
            || self.uncompressed_len > MAX_CATALOG_BYTES as u64
            || self.compressed_len == 0
            || self.compressed_len > max_comp
            || self
                .offset
                .checked_add(self.compressed_len)
                .is_none_or(|end| end > before)
        {
            return Err(CatalogAttemptError::Fallback(exn::Exn::new(
                IoError::data_corruption("Invalid Goose catalog segment bounds"),
            )));
        }
        Ok(())
    }

    fn decode(self, raw: Bytes) -> std::result::Result<VerifiedSegment, CatalogAttemptError> {
        if raw.len() as u64 != self.compressed_len || crc32fast::hash(&raw) != self.crc32 {
            return Err(CatalogAttemptError::Fallback(exn::Exn::new(
                IoError::data_corruption("Invalid Goose catalog checksum"),
            )));
        }
        let fb_bytes = match self.codec {
            CATALOG_CODEC_NONE => {
                if raw.len() as u64 != self.uncompressed_len {
                    return Err(CatalogAttemptError::Fallback(exn::Exn::new(
                        IoError::data_corruption("Invalid uncompressed Goose catalog length"),
                    )));
                }
                raw
            }
            CATALOG_CODEC_LZ4 => {
                let mut dst = vec![0u8; self.uncompressed_len as usize];
                ColumnCodec::Lz4
                    .decompress(&raw, &mut dst)
                    .map_err(CatalogAttemptError::Fallback)?;
                Bytes::from(dst)
            }
            other => {
                return Err(CatalogAttemptError::Fatal(exn::Exn::new(
                    IoError::data_corruption(format!("Unsupported Goose catalog codec {other}")),
                )));
            }
        };
        // From this point on the catalog CRC is valid; any FlatBuffers verification or
        // version/schema error is fatal and must never roll back to an older generation.
        VerifiedSegment::new(fb_bytes).map_err(CatalogAttemptError::Fatal)
    }
}

/// Verified FlatBuffers catalog segment backed by `Bytes`.
#[derive(Clone, Debug)]
pub(super) struct VerifiedSegment {
    bytes: Bytes,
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
        Ok(Self { bytes })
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

    fn charge(
        &mut self,
        segment: CatalogSegmentRef,
    ) -> std::result::Result<(), CatalogAttemptError> {
        self.compressed_bytes += segment.compressed_len;
        self.uncompressed_bytes += segment.uncompressed_len;
        let compressed_cap = lz4_flex::block::get_maximum_output_size(MAX_CATALOG_BYTES) as u64;
        if self.compressed_bytes > compressed_cap
            || self.uncompressed_bytes > MAX_CATALOG_BYTES as u64
        {
            return Err(CatalogAttemptError::Fatal(exn::Exn::new(
                IoError::data_corruption("Goose catalog chain exceeds its byte budget"),
            )));
        }
        Ok(())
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
    pub(super) hll: Option<TableHll>,
    pub(super) exact_distinct: Option<u64>,
    pub(super) all_stripes_exact_const: bool,
}

impl MergedColumnSummary {
    fn from_fb(s: fb::TableColumnSummary<'_>, data_type: &DataType) -> Result<Self, IoError> {
        let min = s
            .min_scalar()
            .map(|v| decode_scalar(v.bytes()))
            .transpose()?
            .flatten();
        let max = s
            .max_scalar()
            .map(|v| decode_scalar(v.bytes()))
            .transpose()?
            .flatten();
        validate_minmax_bounds(min.as_ref(), max.as_ref(), data_type)?;
        let hll = s
            .hll_registers()
            .and_then(|v| TableHll::from_registers(v.bytes()));
        let exact_distinct = match s.exact_distinct_kind() {
            fb::DistinctKind::Exact => Some(s.exact_distinct_value()),
            _ => None,
        };
        Ok(Self {
            null_count: s.null_count(),
            storage_bytes: s.storage_bytes(),
            logical_bytes: s.logical_bytes(),
            min,
            max,
            hll,
            exact_distinct,
            all_stripes_exact_const: exact_distinct.is_some_and(|v| v <= 1),
        })
    }

    pub(super) fn merge_from(&mut self, other: &Self) {
        self.null_count = self.null_count.saturating_add(other.null_count);
        self.storage_bytes = self.storage_bytes.saturating_add(other.storage_bytes);
        self.logical_bytes = self.logical_bytes.saturating_add(other.logical_bytes);
        match (&self.min, &other.min) {
            (Some(a), Some(b)) => {
                if b.partial_cmp(a).is_some_and(|o| o.is_lt()) {
                    self.min = Some(b.clone());
                }
            }
            (None, Some(b)) => self.min = Some(b.clone()),
            _ => {}
        }
        match (&self.max, &other.max) {
            (Some(a), Some(b)) => {
                if b.partial_cmp(a).is_some_and(|o| o.is_gt()) {
                    self.max = Some(b.clone());
                }
            }
            (None, Some(b)) => self.max = Some(b.clone()),
            _ => {}
        }
        if let Some(other_hll) = &other.hll {
            match &mut self.hll {
                Some(h) => h.merge_slice(&other_hll.regs),
                None => self.hll = Some(other_hll.clone()),
            }
        }
        // Preserve exact distinct only if the combined table is still constant or all-null.
        self.exact_distinct = match (&self.min, &self.max) {
            (None, None) => Some(0),
            (Some(lo), Some(hi))
                if !matches!(lo, ScalarValue::Float32(_) | ScalarValue::Float64(_)) && lo == hi =>
            {
                Some(1)
            }
            _ => None,
        };
        self.all_stripes_exact_const = self.exact_distinct.is_some();
    }

    pub(super) fn record_stripe_col(&mut self, col: &ColumnChunkMeta, hll_regs: Option<&[u8]>) {
        self.null_count = self.null_count.saturating_add(col.null_count);
        self.storage_bytes = self.storage_bytes.saturating_add(col.storage_bytes());
        self.logical_bytes = self.logical_bytes.saturating_add(col.logical_bytes);
        if let Some(b) = &col.min {
            if self
                .min
                .as_ref()
                .is_none_or(|a| b.partial_cmp(a).is_some_and(|o| o.is_lt()))
            {
                self.min = Some(b.clone());
            }
        }
        if let Some(b) = &col.max {
            if self
                .max
                .as_ref()
                .is_none_or(|a| b.partial_cmp(a).is_some_and(|o| o.is_gt()))
            {
                self.max = Some(b.clone());
            }
        }
        if let Some(regs) = hll_regs {
            match &mut self.hll {
                Some(h) => h.merge_slice(regs),
                None => self.hll = TableHll::from_registers(regs),
            }
        }
        self.exact_distinct = match (&self.min, &self.max) {
            (None, None) => Some(0),
            (Some(lo), Some(hi))
                if !matches!(lo, ScalarValue::Float32(_) | ScalarValue::Float64(_)) && lo == hi =>
            {
                Some(1)
            }
            _ => None,
        };
        self.all_stripes_exact_const = self.exact_distinct.is_some();
    }

    fn encode_fb<'a>(
        &self,
        fbb: &mut flatbuffers::FlatBufferBuilder<'a>,
    ) -> Result<flatbuffers::WIPOffset<fb::TableColumnSummary<'a>>, IoError> {
        let min_vec = match &self.min {
            Some(v) => {
                let b = encode_scalar(v)?;
                if b.is_empty() {
                    None
                } else {
                    Some(fbb.create_vector(&b))
                }
            }
            None => None,
        };
        let max_vec = match &self.max {
            Some(v) => {
                let b = encode_scalar(v)?;
                if b.is_empty() {
                    None
                } else {
                    Some(fbb.create_vector(&b))
                }
            }
            None => None,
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

/// Points to a contiguous vector of `fb::StripeMeta` inside a verified FlatBuffers segment.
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
        let stripes = if run.is_delta_op {
            root.ops()
                .and_then(|ops| (run.container_idx < ops.len()).then(|| ops.get(run.container_idx)))
                .and_then(|op| {
                    op.stripes()
                        .or_else(|| op.table().and_then(|t| t.stripes()))
                })
        } else {
            root.tables()
                .and_then(|ts| (run.container_idx < ts.len()).then(|| ts.get(run.container_idx)))
                .and_then(|t| t.stripes())
        }
        .ok_or_else(|| IoError::data_corruption("Missing Goose stripe vector in catalog"))?;
        if local_idx >= stripes.len() {
            exn::bail!(IoError::data_corruption(
                "Goose stripe index out of catalog bounds"
            ));
        }
        Ok(StripeView {
            fb: stripes.get(local_idx),
            committed_end: run.committed_end,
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
    fb: fb::StripeMeta<'a>,
    pub(super) committed_end: u64,
}

impl<'a> StripeView<'a> {
    #[inline]
    pub(super) fn stripe_id(&self) -> u64 {
        self.fb.stripe_id()
    }

    #[inline]
    pub(super) fn num_rows(&self) -> u64 {
        self.fb.num_rows()
    }

    #[inline]
    pub(super) fn num_columns(&self) -> usize {
        self.fb.columns().map_or(0, |c| c.len())
    }

    pub(super) fn column(&self, col_idx: usize) -> Result<ColumnChunkView<'a>, IoError> {
        let cols = self
            .fb
            .columns()
            .ok_or_else(|| IoError::data_corruption("Missing Goose stripe columns"))?;
        if col_idx >= cols.len() {
            exn::bail!(IoError::data_corruption(
                "Goose column index out of stripe bounds"
            ));
        }
        Ok(ColumnChunkView {
            fb: cols.get(col_idx),
            stripe_rows: self.fb.num_rows(),
            committed_end: self.committed_end,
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

#[derive(Clone, Copy)]
pub(super) struct ColumnChunkView<'a> {
    fb: fb::ColumnChunkMeta<'a>,
    stripe_rows: u64,
    committed_end: u64,
}

impl<'a> ColumnChunkView<'a> {
    #[inline]
    pub(super) fn uncompressed_len(&self) -> u64 {
        self.fb.uncompressed_len()
    }

    #[inline]
    pub(super) fn logical_bytes(&self) -> u64 {
        self.fb.logical_bytes()
    }

    #[inline]
    pub(super) fn null_count(&self) -> u64 {
        self.fb.null_count()
    }

    #[inline]
    pub(super) fn distinct_count(&self) -> Option<DistinctCount> {
        match self.fb.distinct_kind() {
            fb::DistinctKind::Exact => Some(DistinctCount::Exact(self.fb.distinct_value())),
            fb::DistinctKind::Approximate => {
                Some(DistinctCount::Approximate(self.fb.distinct_value()))
            }
            _ => None,
        }
    }

    pub(super) fn stats(&self) -> Result<ColumnStats, IoError> {
        let min = self
            .fb
            .min_scalar()
            .map(|v| decode_scalar(v.bytes()))
            .transpose()?
            .flatten();
        let max = self
            .fb
            .max_scalar()
            .map(|v| decode_scalar(v.bytes()))
            .transpose()?
            .flatten();
        Ok(ColumnStats {
            min,
            max,
            null_count: Some(self.null_count()),
        })
    }

    pub(super) fn storage_bytes(&self) -> u64 {
        match self.fb.layout_type() {
            fb::ColumnLayout::PagedColumnMeta => {
                if let Some(p) = self.fb.layout_as_paged_column_meta() {
                    let mut total = p.data_len();
                    if let Some(s) = p.page_index() {
                        total = total.saturating_add(u64::from(s.compressed_len()));
                    }
                    if let Some(s) = p.dict() {
                        total = total.saturating_add(u64::from(s.compressed_len()));
                    }
                    if let Some(s) = p.fsst() {
                        total = total.saturating_add(u64::from(s.compressed_len()));
                    }
                    if let Some(s) = p.zstd_dict() {
                        total = total.saturating_add(u64::from(s.compressed_len()));
                    }
                    total
                } else {
                    0
                }
            }
            fb::ColumnLayout::BlocksColumnMeta => {
                if let Some(b) = self.fb.layout_as_blocks_column_meta() {
                    b.blocks().map_or(0, |vec| {
                        (0..vec.len()).fold(0u64, |acc, i| {
                            acc.saturating_add(u64::from(vec.get(i).compressed_len()))
                        })
                    })
                } else {
                    0
                }
            }
            _ => 0,
        }
    }

    pub(super) fn page_index_bytes(&self) -> u64 {
        if self.fb.layout_type() == fb::ColumnLayout::PagedColumnMeta {
            self.fb
                .layout_as_paged_column_meta()
                .and_then(|p| p.page_index())
                .map_or(0, |s| u64::from(s.compressed_len()))
        } else {
            0
        }
    }

    pub(super) fn paged_meta(&self) -> Result<Option<PagedColumnMeta>, IoError> {
        if self.fb.layout_type() != fb::ColumnLayout::PagedColumnMeta {
            return Ok(None);
        }
        let p = self
            .fb
            .layout_as_paged_column_meta()
            .ok_or_else(|| IoError::data_corruption("Missing PagedColumnMeta union payload"))?;
        let page_index = p
            .page_index()
            .map(BlockSpan::from_fb)
            .ok_or_else(|| IoError::data_corruption("Missing Goose page_index span"))?;
        let meta = PagedColumnMeta {
            data_offset: p.data_offset(),
            data_len: p.data_len(),
            page_index,
            dict: p.dict().map(BlockSpan::from_fb),
            fsst: p.fsst().map(BlockSpan::from_fb),
            zstd_dict: p.zstd_dict().map(BlockSpan::from_fb),
            page_count: p.page_count(),
            physical_type: p.physical_type(),
        };
        meta.validate(self.committed_end)?;
        Ok(Some(meta))
    }

    pub(super) fn validate_for_field(&self, field: &goose_ir::Field) -> Result<(), IoError> {
        let null_count = self.null_count();
        if self.uncompressed_len() == 0
            || null_count > self.stripe_rows
            || (!field.nullable && null_count > 0)
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose column size or nullability"
            ));
        }
        let minimum = fixed_bytes(&field.data_type, self.stripe_rows as usize)
            + if null_count > 0 {
                (self.stripe_rows as usize).div_ceil(8)
            } else {
                0
            };
        if self.logical_bytes() < minimum as u64 {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose logical column length"
            ));
        }
        let st = self.stats()?;
        validate_minmax_bounds(st.min.as_ref(), st.max.as_ref(), &field.data_type)?;
        match self.fb.layout_type() {
            fb::ColumnLayout::PagedColumnMeta => {
                let p = self.paged_meta()?.ok_or_else(|| {
                    IoError::data_corruption("Missing PagedColumnMeta union payload")
                })?;
                if !physical_type_compatible_with_ir(p.physical_type, &field.data_type) {
                    exn::bail!(IoError::data_corruption(format!(
                        "Incompatible Goose physical type {:?} for column '{}'",
                        p.physical_type, field.name
                    )));
                }
            }
            fb::ColumnLayout::BlocksColumnMeta => {
                let b = self.fb.layout_as_blocks_column_meta().ok_or_else(|| {
                    IoError::data_corruption("Missing BlocksColumnMeta union payload")
                })?;
                let codec = ColumnCodec::from_u8(b.codec())?;
                let encoding = ColumnEncoding::from_u8(b.encoding())?;
                if !encoding.compatible(&field.data_type) {
                    exn::bail!(IoError::data_corruption(
                        "Invalid Goose blocks encoding for column type"
                    ));
                }
                let blocks: Vec<BlockSpan> = b
                    .blocks()
                    .map(|v| (0..v.len()).map(|i| BlockSpan::from_fb(v.get(i))).collect())
                    .unwrap_or_default();
                ColumnLayout::validate_blocks(
                    codec,
                    &blocks,
                    self.uncompressed_len(),
                    self.committed_end,
                )?;
            }
            other => exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose column layout tag {}",
                other.0
            ))),
        }
        Ok(())
    }

    pub(super) fn to_owned_meta(self) -> Result<ColumnChunkMeta, IoError> {
        let st = self.stats()?;
        let layout = match self.fb.layout_type() {
            fb::ColumnLayout::PagedColumnMeta => {
                let p = self.paged_meta()?.ok_or_else(|| {
                    IoError::data_corruption("Missing PagedColumnMeta union payload")
                })?;
                ColumnLayout::Paged(p)
            }
            fb::ColumnLayout::BlocksColumnMeta => {
                let b = self.fb.layout_as_blocks_column_meta().ok_or_else(|| {
                    IoError::data_corruption("Missing BlocksColumnMeta union payload")
                })?;
                let codec = ColumnCodec::from_u8(b.codec())?;
                let encoding = ColumnEncoding::from_u8(b.encoding())?;
                let blocks: Vec<BlockSpan> = b
                    .blocks()
                    .map(|v| (0..v.len()).map(|i| BlockSpan::from_fb(v.get(i))).collect())
                    .unwrap_or_default();
                ColumnLayout::Blocks {
                    codec,
                    encoding,
                    blocks,
                }
            }
            other => exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose column layout tag {}",
                other.0
            ))),
        };
        Ok(ColumnChunkMeta {
            uncompressed_len: self.uncompressed_len(),
            logical_bytes: self.logical_bytes(),
            null_count: self.null_count(),
            distinct_count: self.distinct_count(),
            min: st.min,
            max: st.max,
            layout,
            metadata: read_kv_map(self.fb.metadata()),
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
    match (min, max) {
        (Some(lo), Some(hi)) => {
            if lo.data_type() != *data_type
                || hi.data_type() != *data_type
                || !lo.partial_cmp(hi).is_some_and(|o| o.is_le())
                || is_nan(lo)
                || is_nan(hi)
            {
                exn::bail!(IoError::data_corruption("Invalid Goose zone-map bounds"));
            }
        }
        (Some(_), None) | (None, Some(_)) => {
            exn::bail!(IoError::data_corruption("Incomplete Goose zone-map bounds"));
        }
        (None, None) => {}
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
        },
    ))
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
    let stripe_count = entry.stripes().map_or(0, |s| s.len());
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
            )?);
        }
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
) -> std::result::Result<CatalogRead, CatalogAttemptError> {
    let mut current = CatalogSegmentRef::from(root);
    let mut before = root.committed_len - ROOT_BYTES as u64;
    let mut chain = CatalogChain::default();
    let mut raw_segments: Vec<(VerifiedSegment, u64)> = Vec::new();
    let base_seg_idx = loop {
        current.validate(before)?;
        chain.charge(current)?;
        let raw = read(current).map_err(CatalogAttemptError::Fallback)?;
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
                .ok_or_else(|| {
                    CatalogAttemptError::Fatal(exn::Exn::new(IoError::data_corruption(
                        "Invalid Goose catalog base offset",
                    )))
                })?;
            current = base;
            continue;
        }
        return Err(CatalogAttemptError::Fatal(exn::Exn::new(
            IoError::data_corruption("Invalid Goose catalog delta chain"),
        )));
    };

    let (base_seg, base_end) = &raw_segments[base_seg_idx];
    let base_root = base_seg.root();
    let file_metadata = read_kv_map(base_root.metadata());
    let mut tables = BTreeMap::new();
    if let Some(fb_tables) = base_root.tables() {
        for i in 0..fb_tables.len() {
            let loc = parse_table_location(fb_tables.get(i), base_seg_idx, i, false, *base_end)
                .map_err(CatalogAttemptError::Fatal)?;
            if tables.insert(loc.name.clone(), loc).is_some() {
                return Err(CatalogAttemptError::Fatal(exn::Exn::new(
                    IoError::data_corruption("Duplicate Goose table in catalog"),
                )));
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
                    let fb_table = op.table().ok_or_else(|| {
                        CatalogAttemptError::Fatal(exn::Exn::new(IoError::data_corruption(
                            "Goose PutTable delta missing table entry",
                        )))
                    })?;
                    let loc = parse_table_location(fb_table, seg_idx, op_idx, true, *seg_end)
                        .map_err(CatalogAttemptError::Fatal)?;
                    tables.insert(loc.name.clone(), loc);
                }
                fb::DeltaOpKind::DropTable => {
                    let name = op.table_name();
                    if tables.remove(name).is_none() {
                        return Err(CatalogAttemptError::Fatal(exn::Exn::new(
                            IoError::data_corruption("Goose delta drops an unknown table"),
                        )));
                    }
                }
                fb::DeltaOpKind::AppendStripes => {
                    let name = op.table_name();
                    let table = tables.get_mut(name).ok_or_else(|| {
                        CatalogAttemptError::Fatal(exn::Exn::new(IoError::data_corruption(
                            "Goose delta appends stripes to an unknown table",
                        )))
                    })?;
                    let added_stripes = op.stripes().map_or(0, |s| s.len());
                    if let Some(fb_stripes) = op.stripes() {
                        for j in 0..fb_stripes.len() {
                            let st = fb_stripes.get(j);
                            if st.stripe_id() != table.next_stripe_id {
                                return Err(CatalogAttemptError::Fatal(exn::Exn::new(
                                    IoError::data_corruption("Unexpected Goose delta stripe ID"),
                                )));
                            }
                            table.next_stripe_id =
                                table.next_stripe_id.checked_add(1).ok_or_else(|| {
                                    CatalogAttemptError::Fatal(exn::Exn::new(IoError::overflow(
                                        "Goose stripe ID overflow",
                                    )))
                                })?;
                        }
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
                    table.total_rows = table.total_rows.saturating_add(op.added_rows());
                    table.total_storage_bytes = table
                        .total_storage_bytes
                        .saturating_add(op.added_storage_bytes());
                    if let Some(delta_sums) = op.column_summaries() {
                        if delta_sums.len() != table.ir_schema.len() {
                            return Err(CatalogAttemptError::Fatal(exn::Exn::new(
                                IoError::data_corruption(
                                    "Goose delta column summary length mismatch",
                                ),
                            )));
                        }
                        for (col_idx, field) in table.ir_schema.fields.iter().enumerate() {
                            let delta_sum = MergedColumnSummary::from_fb(
                                delta_sums.get(col_idx),
                                &field.data_type,
                            )
                            .map_err(CatalogAttemptError::Fatal)?;
                            table.column_summaries[col_idx].merge_from(&delta_sum);
                        }
                    }
                }
                other => {
                    return Err(CatalogAttemptError::Fatal(exn::Exn::new(
                        IoError::data_corruption(format!(
                            "Unsupported Goose catalog delta op kind {}",
                            other.0
                        )),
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
                summary.record_stripe_col(col, regs);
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

fn encode_column_chunk_fb<'a>(
    fbb: &mut flatbuffers::FlatBufferBuilder<'a>,
    col: &ColumnChunkMeta,
) -> Result<flatbuffers::WIPOffset<fb::ColumnChunkMeta<'a>>, IoError> {
    let min_vec = match &col.min {
        Some(v) => {
            let b = encode_scalar(v)?;
            if b.is_empty() {
                None
            } else {
                Some(fbb.create_vector(&b))
            }
        }
        None => None,
    };
    let max_vec = match &col.max {
        Some(v) => {
            let b = encode_scalar(v)?;
            if b.is_empty() {
                None
            } else {
                Some(fbb.create_vector(&b))
            }
        }
        None => None,
    };
    let (distinct_kind, distinct_value) = match col.distinct_count {
        Some(DistinctCount::Exact(v)) => (fb::DistinctKind::Exact, v),
        Some(DistinctCount::Approximate(v)) => (fb::DistinctKind::Approximate, v),
        None => (fb::DistinctKind::Unknown, 0),
    };
    let (layout_type, layout) = match &col.layout {
        ColumnLayout::Paged(p) => {
            let pi = p.page_index.to_fb();
            let dict = p.dict.map(BlockSpan::to_fb);
            let fsst = p.fsst.map(BlockSpan::to_fb);
            let zstd_dict = p.zstd_dict.map(BlockSpan::to_fb);
            let table = fb::PagedColumnMeta::create(
                fbb,
                &fb::PagedColumnMetaArgs {
                    data_offset: p.data_offset,
                    data_len: p.data_len,
                    page_index: Some(&pi),
                    dict: dict.as_ref(),
                    fsst: fsst.as_ref(),
                    zstd_dict: zstd_dict.as_ref(),
                    page_count: p.page_count,
                    physical_type: p.physical_type,
                },
            );
            (
                fb::ColumnLayout::PagedColumnMeta,
                Some(table.as_union_value()),
            )
        }
        ColumnLayout::Blocks {
            codec,
            encoding,
            blocks,
        } => {
            let fb_blocks: Vec<fb::BlockSpan> =
                blocks.iter().copied().map(BlockSpan::to_fb).collect();
            let blocks_vec = fbb.create_vector(&fb_blocks);
            let table = fb::BlocksColumnMeta::create(
                fbb,
                &fb::BlocksColumnMetaArgs {
                    codec: codec.as_u8(),
                    encoding: encoding.as_u8(),
                    blocks: Some(blocks_vec),
                },
            );
            (
                fb::ColumnLayout::BlocksColumnMeta,
                Some(table.as_union_value()),
            )
        }
    };
    let meta_vec = encode_kv_map(fbb, &col.metadata);
    Ok(fb::ColumnChunkMeta::create(
        fbb,
        &fb::ColumnChunkMetaArgs {
            uncompressed_len: col.uncompressed_len,
            logical_bytes: col.logical_bytes,
            null_count: col.null_count,
            distinct_kind,
            distinct_value,
            min_scalar: min_vec,
            max_scalar: max_vec,
            layout_type,
            layout,
            metadata: meta_vec,
        },
    ))
}

fn encode_stripe_fb<'a>(
    fbb: &mut flatbuffers::FlatBufferBuilder<'a>,
    stripe: &StripeMeta,
) -> Result<flatbuffers::WIPOffset<fb::StripeMeta<'a>>, IoError> {
    let mut col_offs = Vec::with_capacity(stripe.columns.len());
    for col in &stripe.columns {
        col_offs.push(encode_column_chunk_fb(fbb, col)?);
    }
    let cols_vec = fbb.create_vector(&col_offs);
    Ok(fb::StripeMeta::create(
        fbb,
        &fb::StripeMetaArgs {
            stripe_id: stripe.stripe_id,
            num_rows: stripe.num_rows,
            columns: Some(cols_vec),
        },
    ))
}

fn encode_table_fb<'a>(
    fbb: &mut flatbuffers::FlatBufferBuilder<'a>,
    table: &OwnedTableEntry,
) -> Result<flatbuffers::WIPOffset<fb::TableEntry<'a>>, IoError> {
    let name = fbb.create_string(&table.name);
    let schema = table.schema.encode_fb(fbb);
    let mut stripe_offs = Vec::with_capacity(table.stripes.len());
    for s in &table.stripes {
        stripe_offs.push(encode_stripe_fb(fbb, s)?);
    }
    let stripes_vec = fbb.create_vector(&stripe_offs);
    let mut sum_offs = Vec::with_capacity(table.column_summaries.len());
    for sum in &table.column_summaries {
        sum_offs.push(sum.encode_fb(fbb)?);
    }
    let sums_vec = fbb.create_vector(&sum_offs);
    let options = encode_write_options_fb(fbb, &table.options);
    let metadata = encode_kv_map(fbb, &table.metadata);
    Ok(fb::TableEntry::create(
        fbb,
        &fb::TableEntryArgs {
            name: Some(name),
            schema: Some(schema),
            next_stripe_id: table.next_stripe_id,
            total_rows: table.total_rows,
            total_storage_bytes: table.total_storage_bytes,
            stripes: Some(stripes_vec),
            column_summaries: Some(sums_vec),
            options,
            metadata,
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
            let mut stripe_offs = Vec::with_capacity(stripes.len());
            for s in stripes {
                stripe_offs.push(encode_stripe_fb(&mut fbb, s)?);
            }
            let stripes_vec = fbb.create_vector(&stripe_offs);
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
                    stripes: Some(stripes_vec),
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
