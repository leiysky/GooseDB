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

//! Paged column layout for `.goose` v1 files: 4,096-row pages, extensible `PGI1` binary per-page
//! zone-map directory, adaptive Pareto-3page encoding selection, pure-Rust FSST string pushdown,
//! dictionary-level predicate pruning, and direct vectorized decode into `goose_vector::Vector`.

use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Seek;
use std::io::Write;
use std::sync::Arc;

use exn::Result;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryView;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::ConstantVector;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::GooseFrame;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

use super::catalog_generated::goose::format as fb;
use super::codec::CodecChoice;
use super::codec::ColumnCodec;
use super::codec::DEFAULT_ZSTD_LEVEL;
use super::encoding::fixed_bytes;
use super::encoding::lane_payload;
use super::encoding::EncodingChoice;
use super::fsst::decode_utf8_fsst_selected_to_vector;
use super::fsst::decode_utf8_fsst_to_vector;
use super::fsst::encode_utf8_fsst_rows;
use super::fsst::eval_fsst_eq_page;
use super::fsst::eval_fsst_like_page;
use super::fsst::eval_fsst_prefix_page;
use super::fsst::literal_like_prefix;
use super::fsst::FsstTable;
use super::io_error;
use super::schema::micros_to_nanos;
use super::schema::nanos_to_micros;
use super::schema::physical_type_for_ir;
use super::schema::TableHll;
use super::stripe::BlockSpan;
use super::stripe::DistinctCount;
use super::DATA_START;
use crate::adaptive_encoder::EncoderProfile;
use crate::parquet_decoder::eval_early_predicates;
use crate::parquet_decoder::EarlyPredicate;
use crate::IoError;

pub(super) const V2_PAGE_ROWS: usize = 4_096;
/// Maximum uncompressed byte target per physical sub-block inside a large variable-width page.
pub(super) const MAX_PAGE_SUB_BLOCK_BYTES: usize = 1 << 20;
const MAX_DICT_CARD: usize = 4_096;
pub(super) const PAGE_INDEX_MAGIC: &[u8; 4] = b"PGI1";
pub(super) const PAGE_INDEX_VERSION: u16 = 1;
const PAGE_INDEX_HEADER_BYTES: usize = 16;
const PAGE_INDEX_FIXED_ENTRY_BYTES: u16 = 26;
const PAGE_INDEX_INCOMPAT_SUB_BLOCKS: u16 = 1 << 0;
const SUPPORTED_PAGE_INDEX_INCOMPAT_FLAGS: u16 = PAGE_INDEX_INCOMPAT_SUB_BLOCKS;
const STAT_KIND_MINMAX: u8 = 1;
const STAT_KIND_SUB_BLOCKS: u8 = 2;
const SUB_BLOCK_ENTRY_BYTES: usize = 21;
/// Byte-string min/max bounds longer than `MAX_MINMAX_BYTES` are truncated to a 64-byte prefix
/// and marked with `MINMAX_BYTES_TRUNC_LO` / `MINMAX_BYTES_TRUNC_HI` in the page index.
/// Readers must decline exact/upper-bound pruning whenever truncation bits are set.
const MAX_MINMAX_BYTES: usize = 64;
const MINMAX_BYTES_TRUNC_LO: u8 = 1 << 0;
const MINMAX_BYTES_TRUNC_HI: u8 = 1 << 1;
const MAX_ZSTD_WINDOW_LOG: u32 = 22;

#[derive(Clone, Debug)]
pub(super) struct PagedColumnMeta {
    pub(super) data_offset: u64,
    pub(super) data_len: u64,
    pub(super) page_index: BlockSpan,
    pub(super) dict: Option<BlockSpan>,
    pub(super) fsst: Option<BlockSpan>,
    pub(super) zstd_dict: Option<BlockSpan>,
    pub(super) page_count: u32,
    pub(super) physical_type: fb::PhysicalType,
}

impl PagedColumnMeta {
    #[inline]
    pub(super) fn is_narrow_decimal(&self, dt: &DataType) -> bool {
        matches!(dt, DataType::Decimal(..)) && self.physical_type == fb::PhysicalType::Int64
    }
    pub(super) fn validate(&self, end: u64) -> Result<(), IoError> {
        if self.page_count == 0
            || self.data_offset < DATA_START
            || self
                .data_offset
                .checked_add(self.data_len)
                .is_none_or(|e| e > end)
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose v2 paged column bounds"
            ));
        }
        let check_span = |span: &BlockSpan, label: &str| -> Result<(), IoError> {
            if span.offset < DATA_START
                || span.compressed_len == 0
                || span.uncompressed_len == 0
                || span
                    .offset
                    .checked_add(u64::from(span.compressed_len))
                    .is_none_or(|e| e > end)
            {
                exn::bail!(IoError::data_corruption(format!(
                    "Invalid Goose v2 {label} span"
                )));
            }
            Ok(())
        };
        check_span(&self.page_index, "page index")?;
        if let Some(span) = &self.dict {
            check_span(span, "dictionary")?;
        }
        if let Some(span) = &self.fsst {
            check_span(span, "fsst table")?;
        }
        if let Some(span) = &self.zstd_dict {
            check_span(span, "zstd dict")?;
        }
        Ok(())
    }

    pub(super) fn storage_bytes(&self) -> u64 {
        let mut total = self
            .data_len
            .saturating_add(u64::from(self.page_index.compressed_len));
        if let Some(s) = &self.dict {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = &self.fsst {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = &self.zstd_dict {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        total
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum PageEncoding {
    Constant = 0,
    Plain = 1,
    ForBitPack = 2,
    DeltaBitPack = 3,
    Rle = 4,
    DictBitPack = 5,
    Fsst = 6,
    Frame = 7,
    SubBlocks = 8,
    ByteStreamSplit = 9,
}

impl PageEncoding {
    fn from_u8(v: u8) -> Result<Self, IoError> {
        Ok(match v {
            0 => Self::Constant,
            1 => Self::Plain,
            2 => Self::ForBitPack,
            3 => Self::DeltaBitPack,
            4 => Self::Rle,
            5 => Self::DictBitPack,
            6 => Self::Fsst,
            7 => Self::Frame,
            8 => Self::SubBlocks,
            9 => Self::ByteStreamSplit,
            _ => exn::bail!(IoError::data_corruption(format!(
                "Unknown Goose v2 page encoding {v}"
            ))),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum PageCodec {
    None = 0,
    Lz4 = 1,
    Zstd = 2,
    ZstdDict = 3,
    Snappy = 4,
}

impl PageCodec {
    fn from_u8(v: u8) -> Result<Self, IoError> {
        Ok(match v {
            0 => Self::None,
            1 => Self::Lz4,
            2 => Self::Zstd,
            3 => Self::ZstdDict,
            4 => Self::Snappy,
            _ => exn::bail!(IoError::data_corruption(format!(
                "Unknown Goose v2 page codec {v}"
            ))),
        })
    }
}

/// Per-page min/max zone-map statistics stored inside `PGI1` TLV stats blocks.
///
/// Byte-string truncation rule for [`PageMinMax::Bytes`]:
/// - Values `<= MAX_MINMAX_BYTES` (64 bytes) are stored verbatim with `truncated_flags = 0`.
/// - Values `> MAX_MINMAX_BYTES` are truncated to a 64-byte prefix and set `MINMAX_BYTES_TRUNC_LO`
///   (bit 0) and/or `MINMAX_BYTES_TRUNC_HI` (bit 1).
/// - Readers only prune with `Bytes` when `truncated_flags == 0`, so future writers may adjust
///   truncation limits without breaking older readers.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum PageMinMax {
    None,
    I64(i64, i64),
    U64(u64, u64),
    I128(i128, i128),
    F64(f64, f64),
    Bool(bool, bool),
    Bytes {
        lo: Vec<u8>,
        hi: Vec<u8>,
        truncated_flags: u8,
    },
}

impl PageMinMax {
    fn kind_tag(&self) -> u8 {
        match self {
            Self::None => 0,
            Self::I64(..) => 1,
            Self::U64(..) => 2,
            Self::I128(..) => 3,
            Self::F64(..) => 4,
            Self::Bool(..) => 5,
            Self::Bytes { .. } => 6,
        }
    }

    fn encode_payload(&self, out: &mut Vec<u8>) {
        out.push(self.kind_tag());
        match self {
            Self::None => {}
            Self::I64(lo, hi) => {
                out.extend_from_slice(&lo.to_le_bytes());
                out.extend_from_slice(&hi.to_le_bytes());
            }
            Self::U64(lo, hi) => {
                out.extend_from_slice(&lo.to_le_bytes());
                out.extend_from_slice(&hi.to_le_bytes());
            }
            Self::I128(lo, hi) => {
                out.extend_from_slice(&lo.to_le_bytes());
                out.extend_from_slice(&hi.to_le_bytes());
            }
            Self::F64(lo, hi) => {
                out.extend_from_slice(&lo.to_bits().to_le_bytes());
                out.extend_from_slice(&hi.to_bits().to_le_bytes());
            }
            Self::Bool(lo, hi) => {
                out.push(u8::from(*lo));
                out.push(u8::from(*hi));
            }
            Self::Bytes {
                lo,
                hi,
                truncated_flags,
            } => {
                out.push(*truncated_flags);
                out.extend_from_slice(&(lo.len() as u16).to_le_bytes());
                out.extend_from_slice(lo);
                out.extend_from_slice(&(hi.len() as u16).to_le_bytes());
                out.extend_from_slice(hi);
            }
        }
    }

    /// Decode a min/max TLV payload slice. Unknown future tags return `PageMinMax::None`
    /// so older readers skip unrecognized bound encodings conservatively without failing.
    fn decode_payload(src: &[u8]) -> Result<Self, IoError> {
        let Some((&tag, rest)) = src.split_first() else {
            exn::bail!(IoError::data_corruption("Truncated page min/max tag"));
        };
        let mut pos = 0usize;
        let read_exact = |pos: &mut usize, n: usize| -> Result<&[u8], IoError> {
            let end = pos
                .checked_add(n)
                .filter(|&e| e <= rest.len())
                .ok_or_else(|| IoError::data_corruption("Truncated page min/max payload"))?;
            let slice = &rest[*pos..end];
            *pos = end;
            Ok(slice)
        };
        let parsed = match tag {
            0 => Self::None,
            1 => {
                let lo = i64::from_le_bytes(read_exact(&mut pos, 8)?.try_into().unwrap());
                let hi = i64::from_le_bytes(read_exact(&mut pos, 8)?.try_into().unwrap());
                Self::I64(lo, hi)
            }
            2 => {
                let lo = u64::from_le_bytes(read_exact(&mut pos, 8)?.try_into().unwrap());
                let hi = u64::from_le_bytes(read_exact(&mut pos, 8)?.try_into().unwrap());
                Self::U64(lo, hi)
            }
            3 => {
                let lo = i128::from_le_bytes(read_exact(&mut pos, 16)?.try_into().unwrap());
                let hi = i128::from_le_bytes(read_exact(&mut pos, 16)?.try_into().unwrap());
                Self::I128(lo, hi)
            }
            4 => {
                let lo = f64::from_bits(u64::from_le_bytes(
                    read_exact(&mut pos, 8)?.try_into().unwrap(),
                ));
                let hi = f64::from_bits(u64::from_le_bytes(
                    read_exact(&mut pos, 8)?.try_into().unwrap(),
                ));
                if lo.is_nan() || hi.is_nan() {
                    exn::bail!(IoError::data_corruption("NaN in page min/max bounds"));
                }
                Self::F64(lo, hi)
            }
            5 => {
                let b = read_exact(&mut pos, 2)?;
                Self::Bool(b[0] != 0, b[1] != 0)
            }
            6 => {
                let truncated_flags = read_exact(&mut pos, 1)?[0];
                let lo_len = usize::from(u16::from_le_bytes(
                    read_exact(&mut pos, 2)?.try_into().unwrap(),
                ));
                let lo = read_exact(&mut pos, lo_len)?.to_vec();
                let hi_len = usize::from(u16::from_le_bytes(
                    read_exact(&mut pos, 2)?.try_into().unwrap(),
                ));
                let hi = read_exact(&mut pos, hi_len)?.to_vec();
                Self::Bytes {
                    lo,
                    hi,
                    truncated_flags,
                }
            }
            _ => return Ok(Self::None),
        };
        if pos != rest.len() {
            exn::bail!(IoError::data_corruption(
                "Trailing bytes in page min/max TLV payload"
            ));
        }
        Ok(parsed)
    }
}

/// Physical byte-capped sub-block inside a large variable-width `PageEncoding::SubBlocks` page.
/// Row-aligned page granules remain unchanged across columns while physical I/O and decode stay
/// bounded at `<= MAX_PAGE_SUB_BLOCK_BYTES` (or 1 row if a single value exceeds 1 MiB).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SubBlockEntry {
    pub(super) rel_offset: u32,
    pub(super) compressed_len: u32,
    pub(super) uncompressed_len: u32,
    pub(super) crc32: u32,
    pub(super) num_rows: u32,
    pub(super) codec: PageCodec,
}

#[derive(Clone, Debug)]
pub(super) struct PageEntry {
    pub(super) rel_offset: u32,
    pub(super) compressed_len: u32,
    pub(super) uncompressed_len: u32,
    pub(super) crc32: u32,
    pub(super) num_rows: u32,
    pub(super) null_count: u32,
    pub(super) encoding: PageEncoding,
    pub(super) codec: PageCodec,
    pub(super) min_max: PageMinMax,
    pub(super) sub_blocks: Vec<SubBlockEntry>,
}

#[derive(Clone, Debug)]
pub(super) struct PageIndex {
    pub(super) pages: Vec<PageEntry>,
}

impl PageIndex {
    pub(super) fn encode(&self) -> Vec<u8> {
        let has_sub_blocks = self.pages.iter().any(|p| !p.sub_blocks.is_empty());
        let incompat_flags = if has_sub_blocks {
            PAGE_INDEX_INCOMPAT_SUB_BLOCKS
        } else {
            0u16
        };
        let mut out = Vec::with_capacity(PAGE_INDEX_HEADER_BYTES + self.pages.len() * 48);
        out.extend_from_slice(PAGE_INDEX_MAGIC);
        out.extend_from_slice(&PAGE_INDEX_VERSION.to_le_bytes());
        out.extend_from_slice(&PAGE_INDEX_FIXED_ENTRY_BYTES.to_le_bytes());
        out.extend_from_slice(&incompat_flags.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // compat_flags
        out.extend_from_slice(&(self.pages.len() as u32).to_le_bytes());
        let mut tlv_buf = Vec::with_capacity(140);
        let mut stats_block = Vec::with_capacity(256);
        for p in &self.pages {
            out.extend_from_slice(&p.rel_offset.to_le_bytes());
            out.extend_from_slice(&p.compressed_len.to_le_bytes());
            out.extend_from_slice(&p.uncompressed_len.to_le_bytes());
            out.extend_from_slice(&p.crc32.to_le_bytes());
            out.extend_from_slice(&p.num_rows.to_le_bytes());
            out.extend_from_slice(&p.null_count.to_le_bytes());
            out.push(p.encoding as u8);
            out.push(p.codec as u8);
            stats_block.clear();
            if !matches!(p.min_max, PageMinMax::None) {
                tlv_buf.clear();
                p.min_max.encode_payload(&mut tlv_buf);
                if let Ok(stat_len) = u16::try_from(tlv_buf.len()) {
                    if stat_len > 0 {
                        stats_block.push(STAT_KIND_MINMAX);
                        stats_block.extend_from_slice(&stat_len.to_le_bytes());
                        stats_block.extend_from_slice(&tlv_buf);
                    }
                }
            }
            if !p.sub_blocks.is_empty() {
                let payload_len = 2 + p.sub_blocks.len() * SUB_BLOCK_ENTRY_BYTES;
                if let (Ok(sub_cnt), Ok(stat_len)) = (
                    u16::try_from(p.sub_blocks.len()),
                    u16::try_from(payload_len),
                ) {
                    stats_block.push(STAT_KIND_SUB_BLOCKS);
                    stats_block.extend_from_slice(&stat_len.to_le_bytes());
                    stats_block.extend_from_slice(&sub_cnt.to_le_bytes());
                    for sb in &p.sub_blocks {
                        stats_block.extend_from_slice(&sb.rel_offset.to_le_bytes());
                        stats_block.extend_from_slice(&sb.compressed_len.to_le_bytes());
                        stats_block.extend_from_slice(&sb.uncompressed_len.to_le_bytes());
                        stats_block.extend_from_slice(&sb.crc32.to_le_bytes());
                        stats_block.extend_from_slice(&sb.num_rows.to_le_bytes());
                        stats_block.push(sb.codec as u8);
                    }
                }
            }
            let stats_block_len = u16::try_from(stats_block.len()).unwrap_or(0);
            out.extend_from_slice(&stats_block_len.to_le_bytes());
            if stats_block_len > 0 {
                out.extend_from_slice(&stats_block);
            }
        }
        out
    }

    pub(super) fn decode(src: &[u8], expected_pages: u32, data_len: u64) -> Result<Self, IoError> {
        const MAX_PAGE_UNCOMPRESSED_BYTES: u32 = 64 << 20;
        if src.len() < PAGE_INDEX_HEADER_BYTES || &src[0..4] != PAGE_INDEX_MAGIC {
            exn::bail!(IoError::data_corruption("Invalid Goose page index magic"));
        }
        let version = u16::from_le_bytes(src[4..6].try_into().unwrap());
        if version != PAGE_INDEX_VERSION {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose page index version {version} (supported: {PAGE_INDEX_VERSION})"
            )));
        }
        let fixed_entry_bytes = usize::from(u16::from_le_bytes(src[6..8].try_into().unwrap()));
        if fixed_entry_bytes < usize::from(PAGE_INDEX_FIXED_ENTRY_BYTES) {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose page index fixed entry size"
            ));
        }
        let incompat_flags = u16::from_le_bytes(src[8..10].try_into().unwrap());
        if incompat_flags & !SUPPORTED_PAGE_INDEX_INCOMPAT_FLAGS != 0 {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose page index incompatible flags 0x{incompat_flags:04x}"
            )));
        }
        // Bytes 10..12 are compat_flags, safely ignored by older readers.
        let count = u32::from_le_bytes(src[12..16].try_into().unwrap());
        if count != expected_pages {
            exn::bail!(IoError::data_corruption("Goose page index count mismatch"));
        }
        let min_entry_bytes = fixed_entry_bytes + 2;
        if (src.len() - PAGE_INDEX_HEADER_BYTES) / min_entry_bytes < count as usize {
            exn::bail!(IoError::data_corruption(
                "Truncated Goose page index payload"
            ));
        }
        let mut pos = PAGE_INDEX_HEADER_BYTES;
        let mut pages = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let fixed_end = pos
                .checked_add(fixed_entry_bytes)
                .filter(|&e| e <= src.len())
                .ok_or_else(|| IoError::data_corruption("Truncated Goose page entry"))?;
            let rel_offset = u32::from_le_bytes(src[pos..pos + 4].try_into().unwrap());
            let compressed_len = u32::from_le_bytes(src[pos + 4..pos + 8].try_into().unwrap());
            let uncompressed_len = u32::from_le_bytes(src[pos + 8..pos + 12].try_into().unwrap());
            let crc32 = u32::from_le_bytes(src[pos + 12..pos + 16].try_into().unwrap());
            let num_rows = u32::from_le_bytes(src[pos + 16..pos + 20].try_into().unwrap());
            let null_count = u32::from_le_bytes(src[pos + 20..pos + 24].try_into().unwrap());
            let encoding = PageEncoding::from_u8(src[pos + 24])?;
            let codec = PageCodec::from_u8(src[pos + 25])?;
            // Skip any extra future trailing fixed fields (`fixed_entry_bytes - 26`).
            pos = fixed_end;
            let stats_len_end = pos
                .checked_add(2)
                .filter(|&e| e <= src.len())
                .ok_or_else(|| IoError::data_corruption("Truncated Goose page stats length"))?;
            let stats_len = usize::from(u16::from_le_bytes(
                src[pos..stats_len_end].try_into().unwrap(),
            ));
            pos = stats_len_end;
            let stats_end = pos
                .checked_add(stats_len)
                .filter(|&e| e <= src.len())
                .ok_or_else(|| IoError::data_corruption("Truncated Goose page stats block"))?;
            let mut min_max = PageMinMax::None;
            let mut sub_blocks = Vec::new();
            let mut seen_minmax = false;
            let mut seen_sub_blocks = false;
            let mut spos = pos;
            while spos < stats_end {
                let hdr_end = spos
                    .checked_add(3)
                    .filter(|&e| e <= stats_end)
                    .ok_or_else(|| {
                        IoError::data_corruption("Truncated Goose page stat TLV header")
                    })?;
                let stat_kind = src[spos];
                let payload_len = usize::from(u16::from_le_bytes(
                    src[spos + 1..hdr_end].try_into().unwrap(),
                ));
                let payload_end = hdr_end
                    .checked_add(payload_len)
                    .filter(|&e| e <= stats_end)
                    .ok_or_else(|| {
                        IoError::data_corruption("Truncated Goose page stat TLV payload")
                    })?;
                if stat_kind == STAT_KIND_MINMAX {
                    if seen_minmax {
                        exn::bail!(IoError::data_corruption(
                            "Duplicate Goose page min/max TLV record"
                        ));
                    }
                    seen_minmax = true;
                    min_max = PageMinMax::decode_payload(&src[hdr_end..payload_end])?;
                } else if stat_kind == STAT_KIND_SUB_BLOCKS {
                    if seen_sub_blocks {
                        exn::bail!(IoError::data_corruption(
                            "Duplicate Goose page sub-blocks TLV record"
                        ));
                    }
                    seen_sub_blocks = true;
                    let sb_slice = &src[hdr_end..payload_end];
                    if sb_slice.len() < 2 {
                        exn::bail!(IoError::data_corruption("Truncated Goose sub-blocks TLV"));
                    }
                    let sub_cnt =
                        usize::from(u16::from_le_bytes(sb_slice[0..2].try_into().unwrap()));
                    if sub_cnt == 0 || sb_slice.len() != 2 + sub_cnt * SUB_BLOCK_ENTRY_BYTES {
                        exn::bail!(IoError::data_corruption(
                            "Invalid Goose sub-blocks TLV length"
                        ));
                    }
                    sub_blocks.reserve(sub_cnt);
                    for i in 0..sub_cnt {
                        let base = 2 + i * SUB_BLOCK_ENTRY_BYTES;
                        let sb_rel =
                            u32::from_le_bytes(sb_slice[base..base + 4].try_into().unwrap());
                        let sb_comp =
                            u32::from_le_bytes(sb_slice[base + 4..base + 8].try_into().unwrap());
                        let sb_uncomp =
                            u32::from_le_bytes(sb_slice[base + 8..base + 12].try_into().unwrap());
                        let sb_crc =
                            u32::from_le_bytes(sb_slice[base + 12..base + 16].try_into().unwrap());
                        let sb_rows =
                            u32::from_le_bytes(sb_slice[base + 16..base + 20].try_into().unwrap());
                        let sb_codec = PageCodec::from_u8(sb_slice[base + 20])?;
                        sub_blocks.push(SubBlockEntry {
                            rel_offset: sb_rel,
                            compressed_len: sb_comp,
                            uncompressed_len: sb_uncomp,
                            crc32: sb_crc,
                            num_rows: sb_rows,
                            codec: sb_codec,
                        });
                    }
                }
                // Unknown stat_kind records are skipped cleanly for forward compatibility.
                spos = payload_end;
            }
            pos = stats_end;
            if u64::from(rel_offset)
                .checked_add(u64::from(compressed_len))
                .is_none_or(|e| e > data_len)
                || num_rows == 0
                || num_rows as usize > super::stripe::MAX_STRIPE_ROWS
                || (encoding != PageEncoding::SubBlocks
                    && uncompressed_len > MAX_PAGE_UNCOMPRESSED_BYTES)
                || null_count > num_rows
            {
                exn::bail!(IoError::data_corruption("Invalid Goose page entry bounds"));
            }
            if encoding == PageEncoding::SubBlocks {
                const MAX_SUB_BLOCKS_TOTAL_UNCOMPRESSED: u64 =
                    2 * (MAX_PAGE_UNCOMPRESSED_BYTES as u64);
                if incompat_flags & PAGE_INDEX_INCOMPAT_SUB_BLOCKS == 0 || sub_blocks.is_empty() {
                    exn::bail!(IoError::data_corruption(
                        "SubBlocks page missing required incompat flag or sub-block metadata"
                    ));
                }
                let mut expected_off = 0u64;
                let mut total_sb_rows = 0u64;
                let mut total_sb_uncomp = 0u64;
                for sb in &sub_blocks {
                    if sb.num_rows == 0
                        || sb.compressed_len == 0
                        || sb.uncompressed_len == 0
                        || sb.uncompressed_len > MAX_PAGE_UNCOMPRESSED_BYTES
                        || u64::from(sb.rel_offset) != expected_off
                    {
                        exn::bail!(IoError::data_corruption(
                            "Invalid Goose sub-block entry bounds"
                        ));
                    }
                    expected_off = expected_off
                        .checked_add(u64::from(sb.compressed_len))
                        .filter(|&e| e <= u64::from(compressed_len))
                        .ok_or_else(|| {
                            IoError::data_corruption("Invalid Goose sub-block byte span")
                        })?;
                    total_sb_rows += u64::from(sb.num_rows);
                    total_sb_uncomp =
                        total_sb_uncomp.saturating_add(u64::from(sb.uncompressed_len));
                    if total_sb_uncomp > MAX_SUB_BLOCKS_TOTAL_UNCOMPRESSED {
                        exn::bail!(IoError::data_corruption(
                            "Goose sub-blocks total uncompressed size exceeds limit"
                        ));
                    }
                }
                if expected_off != u64::from(compressed_len) || total_sb_rows != u64::from(num_rows)
                {
                    exn::bail!(IoError::data_corruption(
                        "Goose sub-block byte coverage or row sum mismatch"
                    ));
                }
            } else if !sub_blocks.is_empty() {
                exn::bail!(IoError::data_corruption(
                    "Unexpected sub-blocks metadata on non-SubBlocks page"
                ));
            }
            pages.push(PageEntry {
                rel_offset,
                compressed_len,
                uncompressed_len,
                crc32,
                num_rows,
                null_count,
                encoding,
                codec,
                min_max,
                sub_blocks,
            });
        }
        if pos != src.len() {
            exn::bail!(IoError::data_corruption(
                "Trailing bytes in Goose page index"
            ));
        }
        Ok(Self { pages })
    }
}

// =============================================================================
// Bit-packing & integer primitives (0 unsafe, TrustedLen vectorized)
// =============================================================================

#[inline]
pub(super) fn bit_width_u64(max_val: u64) -> u8 {
    if max_val == 0 {
        0
    } else {
        (64 - max_val.leading_zeros()) as u8
    }
}

#[inline]
fn zigzag_encode(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
fn zigzag_decode(z: u64) -> i64 {
    ((z >> 1) as i64) ^ (-((z & 1) as i64))
}

pub(super) fn pack_u64_lanes(vals: &[u64], bw: u8, out: &mut Vec<u8>) {
    if bw == 0 || vals.is_empty() {
        return;
    }
    if bw == 64 {
        out.reserve(vals.len() * 8);
        for &v in vals {
            out.extend_from_slice(&v.to_le_bytes());
        }
        return;
    }
    let bw_usize = usize::from(bw);
    let total_bytes = (vals.len() * bw_usize).div_ceil(8);
    let base = out.len();
    out.resize(base + total_bytes, 0);
    let dst = &mut out[base..];
    let mut bit_pos = 0usize;
    for &v in vals {
        let byte_idx = bit_pos >> 3;
        let bit_off = bit_pos & 7;
        let mut rem = v << bit_off;
        let mut bits_written = 0usize;
        let mut bi = byte_idx;
        while bits_written < bw_usize {
            dst[bi] |= (rem & 0xFF) as u8;
            let avail = if bi == byte_idx { 8 - bit_off } else { 8 };
            bits_written += avail;
            rem >>= 8;
            bi += 1;
            if bits_written < bw_usize && bi - byte_idx == 8 {
                rem = v >> (64 - bit_off);
            }
        }
        bit_pos += bw_usize;
    }
}

pub(super) fn unpack_u64_lanes(src: &[u8], count: usize, bw: u8, dst: &mut Vec<u64>) {
    dst.clear();
    dst.reserve(count);
    if bw == 0 {
        dst.resize(count, 0);
        return;
    }
    if bw == 64 {
        let take = count.min(src.len() / 8);
        dst.extend(
            src[..take * 8]
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&chunk| u64::from_le_bytes(chunk)),
        );
        if dst.len() < count {
            dst.resize(count, 0);
        }
        return;
    }
    let bw_usize = usize::from(bw);
    let mask = (1u64 << bw) - 1;
    let mut bit_pos = 0usize;
    let src_len = src.len();
    for _ in 0..count {
        let byte_idx = bit_pos >> 3;
        let bit_off = bit_pos & 7;
        let val = if byte_idx + 8 <= src_len {
            let word = u64::from_le_bytes(src[byte_idx..byte_idx + 8].try_into().unwrap());
            let low = word >> bit_off;
            if bit_off + bw_usize <= 64 {
                low & mask
            } else if byte_idx + 8 < src_len {
                let high = u64::from(src[byte_idx + 8]) << (64 - bit_off);
                (low | high) & mask
            } else {
                low & mask
            }
        } else if byte_idx < src_len {
            let mut acc = 0u128;
            let end = (byte_idx + 9).min(src_len);
            for (k, &b) in src[byte_idx..end].iter().enumerate() {
                acc |= u128::from(b) << (k * 8);
            }
            ((acc >> bit_off) as u64) & mask
        } else {
            0
        };
        dst.push(val);
        bit_pos += bw_usize;
    }
}

/// Unpacks ONLY the row positions named in `rows` from a tightly bit-packed LE stream.
pub(super) fn unpack_u64_selected(src: &[u8], rows: &[u32], bw: u8, dst: &mut Vec<u64>) {
    dst.clear();
    dst.reserve(rows.len());
    if bw == 0 {
        dst.resize(rows.len(), 0);
        return;
    }
    let src_len = src.len();
    if bw == 64 {
        for &r in rows {
            let byte_idx = (r as usize).saturating_mul(8);
            let val = if byte_idx + 8 <= src_len {
                u64::from_le_bytes(src[byte_idx..byte_idx + 8].try_into().unwrap())
            } else {
                0
            };
            dst.push(val);
        }
        return;
    }
    let bw_usize = usize::from(bw);
    let mask = (1u64 << bw) - 1;
    for &r in rows {
        let bit_pos = (r as usize) * bw_usize;
        let byte_idx = bit_pos >> 3;
        let bit_off = bit_pos & 7;
        let val = if byte_idx + 8 <= src_len {
            let word = u64::from_le_bytes(src[byte_idx..byte_idx + 8].try_into().unwrap());
            let low = word >> bit_off;
            if bit_off + bw_usize <= 64 {
                low & mask
            } else if byte_idx + 8 < src_len {
                let high = u64::from(src[byte_idx + 8]) << (64 - bit_off);
                (low | high) & mask
            } else {
                low & mask
            }
        } else if byte_idx < src_len {
            let mut acc = 0u128;
            let end = (byte_idx + 9).min(src_len);
            for (k, &b) in src[byte_idx..end].iter().enumerate() {
                acc |= u128::from(b) << (k * 8);
            }
            ((acc >> bit_off) as u64) & mask
        } else {
            0
        };
        dst.push(val);
    }
}

#[inline]
fn write_varint_u32(mut v: u32, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn read_varint_u32(src: &[u8], pos: &mut usize) -> Result<u32, IoError> {
    let mut shift = 0u32;
    let mut v = 0u32;
    loop {
        if *pos >= src.len() || shift >= 35 {
            exn::bail!(IoError::data_corruption("Invalid Goose v2 varint"));
        }
        let b = src[*pos];
        *pos += 1;
        v |= u32::from(b & 0x7F) << shift;
        if b & 0x80 == 0 {
            return Ok(v);
        }
        shift += 7;
    }
}

// =============================================================================
// Page null header encoding / decoding
// =============================================================================

fn encode_null_header(
    num_rows: usize,
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) -> u32 {
    let Some(bm) = nulls else {
        out.push(0);
        return 0;
    };
    let mut null_count = 0u32;
    for i in 0..num_rows {
        if !bm.is_set(start + i) {
            null_count += 1;
        }
    }
    if null_count == 0 {
        out.push(0);
    } else if null_count as usize == num_rows {
        out.push(1);
    } else {
        out.push(2);
        let nbytes = num_rows.div_ceil(8);
        let base = out.len();
        out.resize(base + nbytes, 0);
        let dst = &mut out[base..];
        for i in 0..num_rows {
            if bm.is_set(start + i) {
                dst[i >> 3] |= 1u8 << (i & 7);
            }
        }
    }
    null_count
}

fn bitmap_from_le_bytes(src: &[u8], num_rows: usize) -> Bitmap {
    let nwords = num_rows.div_ceil(64);
    let mut words = MutableBuffer::<u64>::with_capacity(nwords);
    words.resize(nwords, 0);
    let full = src.len() / 8;
    for (dst, chunk) in words[..full.min(nwords)]
        .iter_mut()
        .zip(src.as_chunks::<8>().0.iter())
    {
        *dst = u64::from_le_bytes(*chunk);
    }
    if full < nwords && full * 8 < src.len() {
        let mut last = 0u64;
        for (k, &b) in src[full * 8..].iter().enumerate() {
            last |= u64::from(b) << (k * 8);
        }
        words[full] = last;
    }
    // Mask any trailing bits past num_rows in the final word.
    let rem = num_rows & 63;
    if rem != 0 && nwords > 0 {
        words[nwords - 1] &= (1u64 << rem) - 1;
    }
    Bitmap::from_raw_words(words.freeze(), num_rows)
}

fn decode_null_header(
    raw: &[u8],
    num_rows: usize,
) -> Result<(Option<Bitmap>, usize, bool), IoError> {
    if raw.is_empty() {
        exn::bail!(IoError::data_corruption("Empty Goose v2 page"));
    }
    match raw[0] {
        0 => Ok((None, 1, false)),
        1 => Ok((Some(Bitmap::new_all_unset(num_rows)), 1, true)),
        2 => {
            let nbytes = num_rows.div_ceil(8);
            let end = 1usize
                .checked_add(nbytes)
                .filter(|&e| e <= raw.len())
                .ok_or_else(|| IoError::data_corruption("Truncated Goose v2 null bitmap"))?;
            let bm = bitmap_from_le_bytes(&raw[1..end], num_rows);
            Ok((Some(bm), end, false))
        }
        _ => exn::bail!(IoError::data_corruption(
            "Invalid Goose v2 null header mode"
        )),
    }
}

/// Decodes the page null header for ONLY the rows named in `active_rows`, returning
/// `(dense_nulls, body_start, all_selected_null)`.
fn decode_null_header_selected(
    raw: &[u8],
    num_rows: usize,
    active_rows: &[u32],
) -> Result<(Option<Bitmap>, usize, bool), IoError> {
    if raw.is_empty() {
        exn::bail!(IoError::data_corruption("Empty Goose v2 page"));
    }
    match raw[0] {
        0 => Ok((None, 1, false)),
        1 => Ok((Some(Bitmap::new_all_unset(active_rows.len())), 1, true)),
        2 => {
            let nbytes = num_rows.div_ceil(8);
            let end = 1usize
                .checked_add(nbytes)
                .filter(|&e| e <= raw.len())
                .ok_or_else(|| IoError::data_corruption("Truncated Goose v2 null bitmap"))?;
            let bm_bytes = &raw[1..end];
            let mut out = MutableBitmap::with_capacity(active_rows.len());
            let mut any_null = false;
            let mut any_valid = false;
            for &r in active_rows {
                let idx = r as usize;
                let valid = (bm_bytes[idx >> 3] & (1u8 << (idx & 7))) != 0;
                out.push(valid);
                if valid {
                    any_valid = true;
                } else {
                    any_null = true;
                }
            }
            if !any_null {
                Ok((None, end, false))
            } else if !any_valid {
                Ok((Some(out.freeze()), end, true))
            } else {
                Ok((Some(out.freeze()), end, false))
            }
        }
        _ => exn::bail!(IoError::data_corruption(
            "Invalid Goose v2 null header mode"
        )),
    }
}

// =============================================================================
// Per-page compression / decompression
// =============================================================================

fn compress_page(
    raw: &[u8],
    codec: PageCodec,
    zstd_level: i32,
    zstd_dict: Option<&[u8]>,
) -> Result<Vec<u8>, IoError> {
    match codec {
        PageCodec::None => Ok(raw.to_vec()),
        PageCodec::Lz4 => Ok(lz4_flex::block::compress(raw)),
        PageCodec::Snappy => snap::raw::Encoder::new().compress_vec(raw).map_err(|e| {
            IoError::internal(format!("Failed to compress Goose v2 Snappy page: {e}")).into()
        }),
        PageCodec::Zstd => zstd::bulk::compress(raw, zstd_level).map_err(|e| {
            IoError::internal(format!("Failed to compress Goose v2 Zstd page: {e}")).into()
        }),
        PageCodec::ZstdDict => {
            let dict = zstd_dict.ok_or_else(|| IoError::internal("Missing Zstd dict for page"))?;
            let mut comp =
                zstd::bulk::Compressor::with_dictionary(zstd_level, dict).map_err(|e| {
                    IoError::internal(format!("Failed to init Zstd dict compressor: {e}"))
                })?;
            comp.compress(raw).map_err(|e| {
                IoError::internal(format!("Failed to compress ZstdDict page: {e}")).into()
            })
        }
    }
}

/// Decompresses a Snappy page into `dst`, which must be exactly `uncompressed_len` bytes.
fn decompress_snappy(src: &[u8], dst: &mut [u8]) -> Result<(), IoError> {
    let n = snap::raw::Decoder::new()
        .decompress(src, dst)
        .map_err(|e| IoError::data_corruption(format!("Invalid Goose v2 Snappy page: {e}")))?;
    if n != dst.len() {
        exn::bail!(IoError::data_corruption(
            "Goose v2 Snappy page decoded length mismatch"
        ));
    }
    Ok(())
}

/// Reusable per-driver decompression state shared across all columns of a stripe and pooled on
/// `GooseTableSource`, avoiding per-column/per-stripe `ZSTD_createDCtx` allocations and buffer
/// zero-fills.
pub(super) struct V2StripeDecomp {
    zstd: Option<zstd::bulk::Decompressor<'static>>,
    scratch: Vec<u8>,
}

impl V2StripeDecomp {
    pub(super) fn new() -> Self {
        Self {
            zstd: None,
            scratch: Vec::new(),
        }
    }

    fn ensure_zstd(&mut self) -> Result<(), IoError> {
        if self.zstd.is_none() {
            let mut dec = zstd::bulk::Decompressor::new()
                .map_err(|e| IoError::internal(format!("Failed to init Zstd decompressor: {e}")))?;
            let _ = dec.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(
                MAX_ZSTD_WINDOW_LOG,
            ));
            self.zstd = Some(dec);
        }
        Ok(())
    }
}

pub(super) struct V2PageDecompressor {
    zstd_dict: Option<zstd::bulk::Decompressor<'static>>,
}

impl V2PageDecompressor {
    pub(super) fn new(zstd_dict_bytes: Option<&[u8]>) -> Result<Self, IoError> {
        let zstd_dict = match zstd_dict_bytes {
            Some(d) => {
                let mut dec = zstd::bulk::Decompressor::with_dictionary(d).map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose v2 Zstd dictionary: {e}"))
                })?;
                let _ = dec.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(
                    MAX_ZSTD_WINDOW_LOG,
                ));
                Some(dec)
            }
            None => None,
        };
        Ok(Self { zstd_dict })
    }

    pub(super) fn decompress<'a>(
        &mut self,
        src: &'a [u8],
        uncompressed_len: usize,
        codec: PageCodec,
        ctx: &'a mut V2StripeDecomp,
    ) -> Result<&'a [u8], IoError> {
        match codec {
            PageCodec::None => {
                if src.len() != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 uncompressed page length mismatch"
                    ));
                }
                Ok(src)
            }
            PageCodec::Lz4 => {
                if ctx.scratch.len() < uncompressed_len {
                    ctx.scratch.resize(uncompressed_len, 0);
                }
                let n = lz4_flex::block::decompress_into(src, &mut ctx.scratch[..uncompressed_len])
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Goose v2 LZ4 page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 LZ4 page decoded length mismatch"
                    ));
                }
                Ok(&ctx.scratch[..uncompressed_len])
            }
            PageCodec::Snappy => {
                if ctx.scratch.len() < uncompressed_len {
                    ctx.scratch.resize(uncompressed_len, 0);
                }
                decompress_snappy(src, &mut ctx.scratch[..uncompressed_len])?;
                Ok(&ctx.scratch[..uncompressed_len])
            }
            PageCodec::Zstd => {
                ctx.ensure_zstd()?;
                ctx.scratch.clear();
                ctx.scratch.reserve(uncompressed_len);
                let n = ctx
                    .zstd
                    .as_mut()
                    .unwrap()
                    .decompress_to_buffer(src, &mut ctx.scratch)
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Goose v2 Zstd page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 Zstd page decoded length mismatch"
                    ));
                }
                Ok(&ctx.scratch[..uncompressed_len])
            }
            PageCodec::ZstdDict => {
                let dec = self.zstd_dict.as_mut().ok_or_else(|| {
                    IoError::data_corruption("Missing Zstd dictionary for ZstdDict page")
                })?;
                ctx.scratch.clear();
                ctx.scratch.reserve(uncompressed_len);
                let n = dec
                    .decompress_to_buffer(src, &mut ctx.scratch)
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Goose v2 ZstdDict page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 ZstdDict page decoded length mismatch"
                    ));
                }
                Ok(&ctx.scratch[..uncompressed_len])
            }
        }
    }

    /// Decompresses directly into a freshly allocated owned `Vec<u8>` without zero-filling
    /// (for Zstd/ZstdDict), enabling zero-copy `StringBuffer::Owned` handoff on plain
    /// variable-width pages.
    pub(super) fn decompress_owned(
        &mut self,
        src: &[u8],
        uncompressed_len: usize,
        codec: PageCodec,
        ctx: &mut V2StripeDecomp,
    ) -> Result<Vec<u8>, IoError> {
        match codec {
            PageCodec::None => {
                if src.len() != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 uncompressed page length mismatch"
                    ));
                }
                Ok(src.to_vec())
            }
            PageCodec::Lz4 => {
                let mut out = vec![0u8; uncompressed_len];
                let n = lz4_flex::block::decompress_into(src, &mut out).map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose v2 LZ4 page: {e}"))
                })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 LZ4 page decoded length mismatch"
                    ));
                }
                Ok(out)
            }
            PageCodec::Snappy => {
                let mut out = vec![0u8; uncompressed_len];
                decompress_snappy(src, &mut out)?;
                Ok(out)
            }
            PageCodec::Zstd => {
                ctx.ensure_zstd()?;
                let mut out = Vec::with_capacity(uncompressed_len);
                let n = ctx
                    .zstd
                    .as_mut()
                    .unwrap()
                    .decompress_to_buffer(src, &mut out)
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Goose v2 Zstd page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 Zstd page decoded length mismatch"
                    ));
                }
                Ok(out)
            }
            PageCodec::ZstdDict => {
                let dec = self.zstd_dict.as_mut().ok_or_else(|| {
                    IoError::data_corruption("Missing Zstd dictionary for ZstdDict page")
                })?;
                let mut out = Vec::with_capacity(uncompressed_len);
                let n = dec.decompress_to_buffer(src, &mut out).map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose v2 ZstdDict page: {e}"))
                })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 ZstdDict page decoded length mismatch"
                    ));
                }
                Ok(out)
            }
        }
    }
}

// =============================================================================
// Per-page zone-map pruning
// =============================================================================

#[inline]
fn scalar_as_i64(s: &ScalarValue, data_type: &DataType) -> Option<i64> {
    match (s, data_type) {
        (ScalarValue::TimestampMicros(v), DataType::TimestampMicros) => micros_to_nanos(*v).ok(),
        (ScalarValue::TimestampMicros(_), _) | (_, DataType::TimestampMicros) => None,
        (ScalarValue::Int8(v), _) => Some(i64::from(*v)),
        (ScalarValue::Int16(v), _) => Some(i64::from(*v)),
        (ScalarValue::Int32(v) | ScalarValue::Date32(v), _) => Some(i64::from(*v)),
        (ScalarValue::Int64(v), _) => Some(*v),
        (ScalarValue::UInt8(v), _) => Some(i64::from(*v)),
        (ScalarValue::UInt16(v), _) => Some(i64::from(*v)),
        (ScalarValue::UInt32(v), _) => Some(i64::from(*v)),
        _ => None,
    }
}

#[inline]
fn cmp_range_pruned<T: PartialOrd>(lo: T, hi: T, op: BinaryOp, lit: T) -> bool {
    match op {
        BinaryOp::Eq => lit < lo || lit > hi,
        BinaryOp::NotEq => lo == hi && lo == lit,
        BinaryOp::Lt => lo >= lit,
        BinaryOp::LtEq => lo > lit,
        BinaryOp::Gt => hi <= lit,
        BinaryOp::GtEq => hi < lit,
        _ => false,
    }
}

fn single_pred_prunes_page(entry: &PageEntry, data_type: &DataType, pred: &EarlyPredicate) -> bool {
    let all_null = entry.null_count == entry.num_rows;
    let col_dec_scale = match data_type {
        DataType::Decimal(_, s) => Some(*s),
        _ => None,
    };
    match pred {
        EarlyPredicate::IsNull => entry.null_count == 0,
        EarlyPredicate::IsNotNull => all_null,
        EarlyPredicate::Cmp { op, lit } => {
            if all_null || lit.is_null() {
                return true;
            }
            match (&entry.min_max, lit) {
                (PageMinMax::I64(lo, hi), s) if col_dec_scale.is_none() => {
                    scalar_as_i64(s, data_type).is_some_and(|v| cmp_range_pruned(*lo, *hi, *op, v))
                }
                (PageMinMax::U64(lo, hi), ScalarValue::UInt64(v)) => {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (PageMinMax::I128(lo, hi), ScalarValue::Decimal128(v, _, s))
                    if col_dec_scale == Some(*s) =>
                {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (PageMinMax::F64(lo, hi), ScalarValue::Float32(v)) if !v.is_nan() => {
                    cmp_range_pruned(*lo, *hi, *op, f64::from(*v))
                }
                (PageMinMax::F64(lo, hi), ScalarValue::Float64(v)) if !v.is_nan() => {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (PageMinMax::Bool(lo, hi), ScalarValue::Boolean(v)) => {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (
                    PageMinMax::Bytes {
                        lo,
                        hi,
                        truncated_flags,
                    },
                    ScalarValue::Utf8(s),
                ) if *truncated_flags == 0 => {
                    cmp_range_pruned(lo.as_slice(), hi.as_slice(), *op, s.as_bytes())
                }
                _ => false,
            }
        }
        EarlyPredicate::Between { low, high } => {
            if all_null || low.is_null() || high.is_null() {
                return true;
            }
            match (&entry.min_max, low, high) {
                (PageMinMax::I64(lo, hi), a, b) if col_dec_scale.is_none() => {
                    match (scalar_as_i64(a, data_type), scalar_as_i64(b, data_type)) {
                        (Some(al), Some(bh)) => *hi < al || *lo > bh,
                        _ => false,
                    }
                }
                (PageMinMax::U64(lo, hi), ScalarValue::UInt64(al), ScalarValue::UInt64(bh)) => {
                    *hi < *al || *lo > *bh
                }
                (
                    PageMinMax::I128(lo, hi),
                    ScalarValue::Decimal128(al, _, sl),
                    ScalarValue::Decimal128(bh, _, sh),
                ) if col_dec_scale == Some(*sl) && col_dec_scale == Some(*sh) => {
                    *hi < *al || *lo > *bh
                }
                (PageMinMax::F64(lo, hi), ScalarValue::Float64(al), ScalarValue::Float64(bh))
                    if !al.is_nan() && !bh.is_nan() =>
                {
                    *hi < *al || *lo > *bh
                }
                (
                    PageMinMax::Bytes {
                        lo,
                        hi,
                        truncated_flags,
                    },
                    ScalarValue::Utf8(al),
                    ScalarValue::Utf8(bh),
                ) if *truncated_flags == 0 => {
                    hi.as_slice() < al.as_bytes() || lo.as_slice() > bh.as_bytes()
                }
                _ => false,
            }
        }
        EarlyPredicate::InSet(values) => {
            if all_null {
                return true;
            }
            if values.is_empty() {
                return true;
            }
            values.iter().all(|v| {
                single_pred_prunes_page(
                    entry,
                    data_type,
                    &EarlyPredicate::Cmp {
                        op: BinaryOp::Eq,
                        lit: v.clone(),
                    },
                )
            })
        }
        EarlyPredicate::Like(pattern) => {
            if all_null {
                return true;
            }
            if let (
                PageMinMax::Bytes {
                    lo,
                    hi,
                    truncated_flags,
                },
                Some(prefix),
            ) = (&entry.min_max, literal_like_prefix(pattern))
            {
                if !prefix.is_empty() && *truncated_flags == 0 {
                    if hi.as_slice() < prefix {
                        return true;
                    }
                    // Upper bound: increment prefix lexically.
                    let mut upper = prefix.to_vec();
                    while let Some(&last) = upper.last() {
                        if last < 0xFF {
                            *upper.last_mut().unwrap() = last + 1;
                            return lo.as_slice() >= upper.as_slice();
                        }
                        upper.pop();
                    }
                }
            }
            false
        }
        EarlyPredicate::NotLike(_) => all_null,
        EarlyPredicate::Runtime(rf) => runtime_filter_prunes_page(entry, data_type, rf),
    }
}

fn runtime_filter_prunes_page(entry: &PageEntry, data_type: &DataType, rf: &RuntimeFilter) -> bool {
    if entry.null_count == entry.num_rows {
        return true;
    }
    let rf_type_matches = |expected_dec: bool| -> bool {
        if expected_dec {
            matches!(
                (data_type, rf.logical_type()),
                (DataType::Decimal(_, s1), Some(DataType::Decimal(_, s2))) if s1 == s2
            )
        } else {
            !matches!(data_type, DataType::Decimal(..) | DataType::TimestampMicros)
                && rf.logical_type().is_none_or(|lt| {
                    !matches!(lt, DataType::Decimal(..) | DataType::TimestampMicros)
                })
        }
    };
    match (&entry.min_max, &rf.kind) {
        (_, RuntimeFilterKind::Empty) => true,
        (PageMinMax::I64(lo, hi), RuntimeFilterKind::Int32 { min, max, .. })
            if rf_type_matches(false) =>
        {
            *hi < i64::from(*min) || *lo > i64::from(*max)
        }
        (PageMinMax::I64(lo, hi), RuntimeFilterKind::Int64 { min, max, .. })
            if *data_type == DataType::TimestampMicros
                && rf.logical_type() == Some(&DataType::TimestampMicros) =>
        {
            match (micros_to_nanos(*min).ok(), micros_to_nanos(*max).ok()) {
                (Some(min_ns), Some(max_ns)) => *hi < min_ns || *lo > max_ns,
                _ => false,
            }
        }
        (PageMinMax::I64(lo, hi), RuntimeFilterKind::Int64 { min, max, .. })
            if rf_type_matches(false) =>
        {
            *hi < *min || *lo > *max
        }
        (PageMinMax::I128(lo, hi), RuntimeFilterKind::Int64 { min, max, .. })
            if rf_type_matches(true) =>
        {
            *hi < i128::from(*min) || *lo > i128::from(*max)
        }
        (
            PageMinMax::Bytes {
                lo,
                hi,
                truncated_flags,
            },
            RuntimeFilterKind::Utf8 { min, max, .. },
        ) if *truncated_flags == 0 => {
            hi.as_slice() < min.as_bytes() || lo.as_slice() > max.as_bytes()
        }
        (_, RuntimeFilterKind::Range { min, max }) => single_pred_prunes_page(
            entry,
            data_type,
            &EarlyPredicate::Between {
                low: min.clone(),
                high: max.clone(),
            },
        ),
        _ => false,
    }
}

pub(super) fn page_pruned_by_predicates(
    entry: &PageEntry,
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    preds
        .iter()
        .any(|p| single_pred_prunes_page(entry, data_type, p))
}

// =============================================================================
// Encoding helpers (FOR / Delta / RLE / Dict / Plain / FSST / Frame)
// =============================================================================

fn encode_i64_for_body(vals: &[i64], nulls: Option<&Bitmap>, start: usize, out: &mut Vec<u8>) {
    if vals.is_empty() {
        out.extend_from_slice(&0i64.to_le_bytes());
        out.push(0);
        return;
    }
    let mut min_v = i64::MAX;
    let mut max_v = i64::MIN;
    let mut any = false;
    for (i, &v) in vals.iter().enumerate() {
        if nulls.is_none_or(|b| b.is_set(start + i)) {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
            any = true;
        }
    }
    if !any {
        min_v = 0;
        max_v = 0;
    }
    let range = (max_v as u64).wrapping_sub(min_v as u64);
    let bw = bit_width_u64(range);
    out.extend_from_slice(&min_v.to_le_bytes());
    out.push(bw);
    let deltas: Vec<u64> = vals
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            if nulls.is_none_or(|b| b.is_set(start + i)) {
                (v as u64).wrapping_sub(min_v as u64)
            } else {
                0
            }
        })
        .collect();
    pack_u64_lanes(&deltas, bw, out);
}

fn encode_i64_delta_body(vals: &[i64], nulls: Option<&Bitmap>, start: usize, out: &mut Vec<u8>) {
    if vals.is_empty() {
        out.extend_from_slice(&0i64.to_le_bytes());
        out.push(0);
        return;
    }
    let first = vals
        .iter()
        .enumerate()
        .find(|&(i, _)| nulls.is_none_or(|b| b.is_set(start + i)))
        .map_or(0, |(_, &v)| v);
    let mut zdeltas = Vec::with_capacity(vals.len().saturating_sub(1));
    let mut max_z = 0u64;
    let mut prev = first;
    for (i, &v) in vals.iter().enumerate().skip(1) {
        let cur = if nulls.is_none_or(|b| b.is_set(start + i)) {
            v
        } else {
            prev
        };
        let z = zigzag_encode(cur.wrapping_sub(prev));
        max_z |= z;
        zdeltas.push(z);
        prev = cur;
    }
    let bw = bit_width_u64(max_z);
    out.extend_from_slice(&first.to_le_bytes());
    out.push(bw);
    pack_u64_lanes(&zdeltas, bw, out);
}

fn encode_i64_rle_body(vals: &[i64], nulls: Option<&Bitmap>, start: usize, out: &mut Vec<u8>) {
    if vals.is_empty() {
        out.extend_from_slice(&0u32.to_le_bytes());
        return;
    }
    let first = vals
        .iter()
        .enumerate()
        .find(|&(i, _)| nulls.is_none_or(|b| b.is_set(start + i)))
        .map_or(0, |(_, &v)| v);
    let mut run_vals: Vec<i64> = Vec::new();
    let mut run_lens: Vec<u32> = Vec::new();
    let mut prev = first;
    for (i, &v) in vals.iter().enumerate() {
        let cur = if nulls.is_none_or(|b| b.is_set(start + i)) {
            v
        } else {
            prev
        };
        prev = cur;
        if let Some(&last_v) = run_vals.last() {
            if last_v == cur {
                *run_lens.last_mut().unwrap() += 1;
                continue;
            }
        }
        run_vals.push(cur);
        run_lens.push(1);
    }
    let mut val_buf = Vec::new();
    encode_i64_for_body(&run_vals, None, 0, &mut val_buf);
    out.extend_from_slice(&(run_vals.len() as u32).to_le_bytes());
    out.extend_from_slice(&(val_buf.len() as u32).to_le_bytes());
    out.extend_from_slice(&val_buf);
    for cnt in run_lens {
        write_varint_u32(cnt - 1, out);
    }
}

fn encode_dict_codes_body(codes: &[u32], out: &mut Vec<u8>) {
    let max_c = codes.iter().copied().max().unwrap_or(0);
    let bw = bit_width_u64(u64::from(max_c));
    out.push(bw);
    if bw > 0 {
        let u64s: Vec<u64> = codes.iter().map(|&c| u64::from(c)).collect();
        pack_u64_lanes(&u64s, bw, out);
    }
}

fn encode_utf8_plain_body<'a>(
    num_rows: usize,
    get_row: impl Fn(usize) -> Option<&'a [u8]>,
    out: &mut Vec<u8>,
) {
    if num_rows == 0 {
        out.extend_from_slice(&0u32.to_le_bytes());
        out.push(0);
        return;
    }
    let mut lens = Vec::with_capacity(num_rows);
    let mut total = 0usize;
    let mut min_l = u32::MAX;
    let mut max_l = 0u32;
    for i in 0..num_rows {
        let l = get_row(i).map_or(0, <[u8]>::len) as u32;
        min_l = min_l.min(l);
        max_l = max_l.max(l);
        total += l as usize;
        lens.push(l);
    }
    let bw = bit_width_u64(u64::from(max_l - min_l));
    out.extend_from_slice(&min_l.to_le_bytes());
    out.push(bw);
    if bw > 0 {
        let deltas: Vec<u64> = lens.iter().map(|&l| u64::from(l - min_l)).collect();
        pack_u64_lanes(&deltas, bw, out);
    }
    out.reserve(total);
    for i in 0..num_rows {
        if let Some(s) = get_row(i) {
            out.extend_from_slice(s);
        }
    }
}

// =============================================================================
// Typed column view for fast zero-get_scalar stripe writing
// =============================================================================

enum IntLikeKind {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    Date32,
    TimestampMicros,
    NarrowDecimal(u8, i8),
}

impl IntLikeKind {
    fn from_data_type(dt: &DataType) -> Option<Self> {
        match *dt {
            DataType::Int8 => Some(Self::Int8),
            DataType::Int16 => Some(Self::Int16),
            DataType::Int32 => Some(Self::Int32),
            DataType::Int64 => Some(Self::Int64),
            DataType::UInt8 => Some(Self::UInt8),
            DataType::UInt16 => Some(Self::UInt16),
            DataType::UInt32 => Some(Self::UInt32),
            DataType::Date32 => Some(Self::Date32),
            DataType::TimestampMicros => Some(Self::TimestampMicros),
            _ => None,
        }
    }

    fn physical_type(&self) -> fb::PhysicalType {
        fb::PhysicalType::Int64
    }

    fn to_scalar(&self, v: i64) -> ScalarValue {
        match *self {
            Self::Int8 => ScalarValue::Int8(v as i8),
            Self::Int16 => ScalarValue::Int16(v as i16),
            Self::Int32 => ScalarValue::Int32(v as i32),
            Self::Int64 => ScalarValue::Int64(v),
            Self::UInt8 => ScalarValue::UInt8(v as u8),
            Self::UInt16 => ScalarValue::UInt16(v as u16),
            Self::UInt32 => ScalarValue::UInt32(v as u32),
            Self::Date32 => ScalarValue::Date32(v as i32),
            Self::TimestampMicros => ScalarValue::TimestampMicros(nanos_to_micros(v)),
            Self::NarrowDecimal(p, s) => ScalarValue::Decimal128(i128::from(v), p, s),
        }
    }

    fn vector_from_i64(&self, vals: &[i64], nulls: Option<Bitmap>) -> Vector {
        match *self {
            Self::Int8 => {
                let mut b = MutableBuffer::<i8>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as i8;
                }
                Vector::Flat(FlatVector::Int8 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::Int16 => {
                let mut b = MutableBuffer::<i16>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as i16;
                }
                Vector::Flat(FlatVector::Int16 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::Int32 => {
                let mut b = MutableBuffer::<i32>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as i32;
                }
                Vector::Flat(FlatVector::Int32 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::Date32 => {
                let mut b = MutableBuffer::<i32>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as i32;
                }
                Vector::Flat(FlatVector::Date32 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::Int64 => Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(vals),
                nulls,
            }),
            Self::TimestampMicros => {
                let mut b = MutableBuffer::<i64>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = nanos_to_micros(v);
                }
                Vector::Flat(FlatVector::TimestampMicros {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::UInt8 => {
                let mut b = MutableBuffer::<u8>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as u8;
                }
                Vector::Flat(FlatVector::UInt8 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::UInt16 => {
                let mut b = MutableBuffer::<u16>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as u16;
                }
                Vector::Flat(FlatVector::UInt16 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::UInt32 => {
                let mut b = MutableBuffer::<u32>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = v as u32;
                }
                Vector::Flat(FlatVector::UInt32 {
                    values: b.freeze(),
                    nulls,
                })
            }
            Self::NarrowDecimal(precision, scale) => {
                let mut b = MutableBuffer::<i128>::with_capacity(vals.len());
                b.resize(vals.len(), 0);
                for (d, &v) in b.iter_mut().zip(vals.iter()) {
                    *d = i128::from(v);
                }
                Vector::Flat(FlatVector::Decimal128 {
                    values: b.freeze(),
                    precision,
                    scale,
                    nulls,
                })
            }
        }
    }
}

fn write_block_span(out: &mut (impl Seek + Write), bytes: &[u8]) -> Result<BlockSpan, IoError> {
    let offset = out.stream_position().map_err(io_error)?;
    let len = u32::try_from(bytes.len())
        .map_err(|_| IoError::overflow("Goose v2 metadata block exceeds 4 GiB"))?;
    let crc32 = crc32fast::hash(bytes);
    out.write_all(bytes).map_err(io_error)?;
    Ok(BlockSpan {
        offset,
        compressed_len: len,
        uncompressed_len: len,
        crc32,
    })
}

/// Appends the compressed, checksummed pages of one column chunk and builds its `PGI1` index.
struct PageSink {
    data_offset: u64,
    pages: Vec<PageEntry>,
    rel_offset: u32,
    total_uncompressed: u64,
    total_nulls: u64,
    zstd_level: i32,
}

/// Byte layout of a finished paged column chunk.
struct PageSinkSummary {
    data_offset: u64,
    data_len: u64,
    page_index: BlockSpan,
    page_count: u32,
    uncompressed_len: u64,
    null_count: u64,
}

impl PageSink {
    fn new(
        out: &mut impl Seek,
        num_rows: usize,
        page_rows: usize,
        zstd_level: i32,
    ) -> Result<Self, IoError> {
        Ok(Self {
            data_offset: out.stream_position().map_err(io_error)?,
            pages: Vec::with_capacity(num_rows.div_ceil(page_rows.max(1))),
            rel_offset: 0,
            total_uncompressed: 0,
            total_nulls: 0,
            zstd_level,
        })
    }

    /// Compresses `raw` with `codec`, keeping it uncompressed when compression does not shrink
    /// it, and appends it as one page.
    #[expect(
        clippy::too_many_arguments,
        reason = "One argument per fixed PGI1 page entry field"
    )]
    fn push(
        &mut self,
        out: &mut impl Write,
        raw: &[u8],
        encoding: PageEncoding,
        codec: PageCodec,
        num_rows: usize,
        null_count: u32,
        min_max: PageMinMax,
    ) -> Result<(), IoError> {
        let compressed = compress_page(raw, codec, self.zstd_level, None)?;
        let (bytes, codec) = if codec != PageCodec::None && compressed.len() < raw.len() {
            (compressed.as_slice(), codec)
        } else {
            (raw, PageCodec::None)
        };
        out.write_all(bytes).map_err(io_error)?;
        self.record(PageEntry {
            rel_offset: self.rel_offset,
            compressed_len: page_len(bytes.len())?,
            uncompressed_len: page_len(raw.len())?,
            crc32: crc32fast::hash(bytes),
            num_rows: num_rows as u32,
            null_count,
            encoding,
            codec,
            min_max,
            sub_blocks: Vec::new(),
        })
    }

    /// Records an entry whose bytes the caller already wrote at `rel_offset`.
    fn record(&mut self, entry: PageEntry) -> Result<(), IoError> {
        self.rel_offset = self
            .rel_offset
            .checked_add(entry.compressed_len)
            .ok_or_else(|| IoError::overflow("Goose v2 stripe column exceeds 4 GiB"))?;
        self.total_uncompressed += u64::from(entry.uncompressed_len);
        self.total_nulls += u64::from(entry.null_count);
        self.pages.push(entry);
        Ok(())
    }

    fn finish(self, out: &mut (impl Seek + Write)) -> Result<PageSinkSummary, IoError> {
        let page_count = self.pages.len() as u32;
        let page_index = write_block_span(out, &PageIndex { pages: self.pages }.encode())?;
        Ok(PageSinkSummary {
            data_offset: self.data_offset,
            data_len: u64::from(self.rel_offset),
            page_index,
            page_count,
            uncompressed_len: self.total_uncompressed.max(1),
            null_count: self.total_nulls,
        })
    }
}

fn page_len(len: usize) -> Result<u32, IoError> {
    u32::try_from(len).map_err(|_| IoError::overflow("Goose v2 page exceeds 4 GiB").into())
}

impl PageSinkSummary {
    fn meta(&self, physical_type: fb::PhysicalType) -> PagedColumnMeta {
        PagedColumnMeta {
            data_offset: self.data_offset,
            data_len: self.data_len,
            page_index: self.page_index,
            dict: None,
            fsst: None,
            zstd_dict: None,
            page_count: self.page_count,
            physical_type,
        }
    }
}

fn sample_page_ranges(num_rows: usize, page_rows: usize) -> Vec<(usize, usize)> {
    let num_pages = num_rows.div_ceil(page_rows);
    if num_pages == 0 {
        return Vec::new();
    }
    let indices: Vec<usize> = if num_pages <= 4 {
        vec![0]
    } else {
        vec![0, num_pages / 2, num_pages - 1]
    };
    indices
        .into_iter()
        .map(|p| {
            let start = p * page_rows;
            (start, (num_rows - start).min(page_rows))
        })
        .collect()
}

fn codec_choice_to_page_codec(choice: CodecChoice, default_codec: PageCodec) -> PageCodec {
    match choice {
        CodecChoice::Auto => default_codec,
        CodecChoice::Explicit(ColumnCodec::Uncompressed) => PageCodec::None,
        CodecChoice::Explicit(ColumnCodec::Lz4) => PageCodec::Lz4,
        CodecChoice::Explicit(ColumnCodec::Snappy) => PageCodec::Snappy,
        CodecChoice::Explicit(ColumnCodec::Zstd { .. }) => PageCodec::Zstd,
    }
}

/// Zstd level for `PageCodec::Zstd` pages: the explicit `zstd(N)` level, else the default.
fn zstd_level(choice: CodecChoice) -> i32 {
    match choice {
        CodecChoice::Explicit(ColumnCodec::Zstd { level }) => level,
        _ => DEFAULT_ZSTD_LEVEL,
    }
}

pub(super) struct PagedColumnWriteResult {
    pub(super) meta: PagedColumnMeta,
    pub(super) uncompressed_len: u64,
    pub(super) logical_bytes: u64,
    pub(super) null_count: u64,
    pub(super) distinct_count: Option<DistinctCount>,
    pub(super) min: Option<ScalarValue>,
    pub(super) max: Option<ScalarValue>,
    pub(super) hll: Option<TableHll>,
}

#[derive(Clone, Copy)]
struct WriteColOpts {
    logical_bytes: u64,
    encoding_choice: EncodingChoice,
    codec_choice: CodecChoice,
    profile: EncoderProfile,
    page_rows: usize,
}

/// Writes a single column of a stripe using the `.goose` v1 paged format (configurable `page_rows`,
/// default `4,096`, with extensible `PGI1` per-page zone maps, Pareto-3page adaptive encoding,
/// byte-capped `SubBlocks` for large binary/string pages, and optional Dict/FSST).
pub(super) fn write_paged_column(
    out: &mut (impl Seek + Write),
    field: &Field,
    vector: &Arc<Vector>,
    encoding_choice: EncodingChoice,
    codec_choice: CodecChoice,
    profile: EncoderProfile,
    page_rows: usize,
) -> Result<PagedColumnWriteResult, IoError> {
    let page_rows = page_rows.max(1);
    let num_rows = vector.len();
    let flat = vector.to_flat();
    let nulls = flat.nulls().cloned();

    // Validate non-nullable constraint upfront.
    if !field.nullable {
        if let Some(bm) = &nulls {
            if bm.count_ones() < num_rows {
                exn::bail!(IoError::type_mismatch(format!(
                    "Null in Goose column '{}'",
                    field.name
                )));
            }
        }
    }

    let logical_bytes = compute_logical_bytes(field, vector, &nulls);
    let opts = WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    };

    let nanosecond_overflow = exceeds_nanosecond_range(vector);
    if field.data_type == DataType::Null
        || encoding_choice == EncodingChoice::Frame
        || nanosecond_overflow
    {
        let zone_maps =
            !nanosecond_overflow && !matches!(field.data_type, DataType::Null | DataType::Variant);
        return write_frame_paged_column(
            out,
            field,
            vector,
            nulls.as_ref(),
            logical_bytes,
            codec_choice,
            page_rows,
            zone_maps,
        );
    }
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;

    // Dispatch by flat storage family.
    match &flat {
        FlatVector::Int8 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::Int8, &vals, nulls.as_ref(), opts)
        }
        FlatVector::Int16 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::Int16, &vals, nulls.as_ref(), opts)
        }
        FlatVector::Int32 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::Int32, &vals, nulls.as_ref(), opts)
        }
        FlatVector::Date32 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::Date32, &vals, nulls.as_ref(), opts)
        }
        FlatVector::Int64 { values, .. } => write_int_like_column(
            out,
            IntLikeKind::Int64,
            values.as_slice(),
            nulls.as_ref(),
            opts,
        ),
        FlatVector::TimestampMicros { values, .. } => {
            let slice = values.as_slice();
            let mut nanos = Vec::with_capacity(slice.len());
            if let Some(bm) = nulls.as_ref() {
                for (i, &v) in slice.iter().enumerate() {
                    if bm.is_set(i) {
                        nanos.push(micros_to_nanos(v)?);
                    } else {
                        nanos.push(0);
                    }
                }
            } else {
                for &v in slice {
                    nanos.push(micros_to_nanos(v)?);
                }
            }
            write_int_like_column(
                out,
                IntLikeKind::TimestampMicros,
                &nanos,
                nulls.as_ref(),
                opts,
            )
        }
        FlatVector::UInt8 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::UInt8, &vals, nulls.as_ref(), opts)
        }
        FlatVector::UInt16 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::UInt16, &vals, nulls.as_ref(), opts)
        }
        FlatVector::UInt32 { values, .. } => {
            let vals: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            write_int_like_column(out, IntLikeKind::UInt32, &vals, nulls.as_ref(), opts)
        }
        FlatVector::Decimal128 {
            values,
            precision,
            scale,
            ..
        } => {
            let slice = values.as_slice();
            let fits_i64 = slice.iter().enumerate().all(|(i, &v)| {
                nulls.as_ref().is_some_and(|b| !b.is_set(i))
                    || (v >= i128::from(i64::MIN) && v <= i128::from(i64::MAX))
            });
            if *precision <= 18 && fits_i64 {
                let vals: Vec<i64> = slice.iter().map(|&v| v as i64).collect();
                write_int_like_column(
                    out,
                    IntLikeKind::NarrowDecimal(*precision, *scale),
                    &vals,
                    nulls.as_ref(),
                    opts,
                )
            } else {
                write_wide_decimal_column(out, slice, *precision, *scale, nulls.as_ref(), opts)
            }
        }
        FlatVector::UInt64 { values, .. } => write_u64_column(
            out,
            values.as_slice(),
            nulls.as_ref(),
            logical_bytes,
            codec_choice,
            page_rows,
            encoding_choice,
        ),
        FlatVector::Float32 { values, .. } => {
            let widened: Vec<f64> = values.as_slice().iter().map(|&v| f64::from(v)).collect();
            write_f64_column(
                out,
                &widened,
                true,
                nulls.as_ref(),
                logical_bytes,
                codec_choice,
                page_rows,
                split,
            )
        }
        FlatVector::Float64 { values, .. } => write_f64_column(
            out,
            values.as_slice(),
            false,
            nulls.as_ref(),
            logical_bytes,
            codec_choice,
            page_rows,
            split,
        ),
        FlatVector::Boolean { values, len, .. } => write_bool_column(
            out,
            values,
            *len,
            nulls.as_ref(),
            logical_bytes,
            codec_choice,
            page_rows,
        ),
        FlatVector::Utf8 { views, buffers, .. } => write_bytes_column(
            out,
            views.len(),
            |i| views.as_slice()[i].as_bytes(buffers),
            true,
            nulls.as_ref(),
            opts,
        ),
        FlatVector::Binary { views, buffers, .. } => write_bytes_column(
            out,
            views.len(),
            |i| views.as_slice()[i].0.as_bytes(buffers),
            false,
            nulls.as_ref(),
            opts,
        ),
        _ => write_frame_paged_column(
            out,
            field,
            vector,
            nulls.as_ref(),
            logical_bytes,
            codec_choice,
            page_rows,
            false,
        ),
    }
}

fn compute_logical_bytes(field: &Field, vector: &Arc<Vector>, nulls: &Option<Bitmap>) -> u64 {
    let n = vector.len();
    let mut bytes = fixed_bytes(&field.data_type, n);
    let has_nulls = nulls.as_ref().is_some_and(|bm| bm.count_ones() < n);
    if has_nulls {
        bytes += n.div_ceil(8);
    }
    if matches!(
        field.data_type,
        DataType::Utf8 | DataType::Binary | DataType::Variant
    ) {
        for i in 0..n {
            if !vector.is_null(i) {
                bytes += lane_payload(vector, i);
            }
        }
    }
    bytes as u64
}

fn write_int_like_column(
    out: &mut (impl Seek + Write),
    kind: IntLikeKind,
    vals: &[i64],
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    } = opts;
    let num_rows = vals.len();
    let sample_ranges = sample_page_ranges(num_rows, page_rows);
    let explicit_codec = match codec_choice {
        CodecChoice::Explicit(_) => Some(codec_choice_to_page_codec(codec_choice, PageCodec::None)),
        CodecChoice::Auto => None,
    };

    // Quick low-cardinality pre-check before building a full stripe dictionary.
    let mut dict_vals: Option<Vec<i64>> = None;
    let mut dict_codes: Option<Vec<u32>> = None;
    let try_dict = matches!(
        encoding_choice,
        EncodingChoice::Auto | EncodingChoice::Dictionary
    ) && num_rows >= 32;
    if try_dict {
        let low_card = if encoding_choice == EncodingChoice::Dictionary {
            true
        } else {
            let mut seen = HashSet::with_capacity(512);
            let mut ok = true;
            let mut sample_n = 0usize;
            for &(st, ln) in &sample_ranges {
                for (i, &val) in vals.iter().enumerate().skip(st).take(ln) {
                    if nulls.is_none_or(|b| b.is_set(i)) {
                        sample_n += 1;
                        seen.insert(val);
                        if seen.len() > MAX_DICT_CARD
                            || (sample_n >= 256 && seen.len() * 2 > sample_n)
                        {
                            ok = false;
                            break;
                        }
                    }
                }
                if !ok {
                    break;
                }
            }
            ok && !seen.is_empty() && seen.len() * 4 <= num_rows.max(1)
        };
        if low_card {
            let mut map: HashMap<i64, u32> = HashMap::with_capacity(256);
            let mut dv: Vec<i64> = Vec::with_capacity(256);
            let mut codes = Vec::with_capacity(num_rows);
            let mut fits = true;
            for (i, &v) in vals.iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    let c = if let Some(&existing) = map.get(&v) {
                        existing
                    } else {
                        if dv.len() >= MAX_DICT_CARD {
                            fits = false;
                            break;
                        }
                        let id = dv.len() as u32;
                        dv.push(v);
                        map.insert(v, id);
                        id
                    };
                    codes.push(c);
                } else {
                    codes.push(0);
                }
            }
            if fits && !dv.is_empty() {
                dict_vals = Some(dv);
                dict_codes = Some(codes);
            }
        }
    }

    // Choose stripe encoding via Pareto-3page sampling.
    let (chosen_enc, chosen_codec) = match encoding_choice {
        EncodingChoice::Plain => (
            PageEncoding::Plain,
            explicit_codec.unwrap_or(PageCodec::None),
        ),
        EncodingChoice::ForBitPack => (
            PageEncoding::ForBitPack,
            explicit_codec.unwrap_or(PageCodec::None),
        ),
        EncodingChoice::DeltaBitPack => (
            PageEncoding::DeltaBitPack,
            explicit_codec.unwrap_or(PageCodec::None),
        ),
        EncodingChoice::Rle => (PageEncoding::Rle, explicit_codec.unwrap_or(PageCodec::None)),
        EncodingChoice::ByteStreamSplit => (
            PageEncoding::ByteStreamSplit,
            explicit_codec.unwrap_or(PageCodec::Lz4),
        ),
        EncodingChoice::Dictionary if dict_codes.is_some() => (
            PageEncoding::DictBitPack,
            explicit_codec.unwrap_or(PageCodec::None),
        ),
        _ => {
            let mut candidates: Vec<(PageEncoding, PageCodec)> = vec![
                (
                    PageEncoding::ForBitPack,
                    explicit_codec.unwrap_or(PageCodec::None),
                ),
                (
                    PageEncoding::DeltaBitPack,
                    explicit_codec.unwrap_or(PageCodec::None),
                ),
                (PageEncoding::Rle, explicit_codec.unwrap_or(PageCodec::None)),
            ];
            if dict_codes.is_some() {
                candidates.push((
                    PageEncoding::DictBitPack,
                    explicit_codec.unwrap_or(PageCodec::None),
                ));
            }
            let mut best = (
                PageEncoding::ForBitPack,
                explicit_codec.unwrap_or(PageCodec::None),
            );
            let mut best_score = u64::MAX;
            let dict_overhead = dict_vals.as_ref().map_or(0u64, |dv| {
                (dv.len() * 8) as u64 * sample_ranges.len() as u64
                    / num_rows.div_ceil(page_rows).max(1) as u64
            });
            let mut buf = Vec::with_capacity(16 * 1024);
            for &(enc, codec) in &candidates {
                let mut total = if enc == PageEncoding::DictBitPack {
                    dict_overhead
                } else {
                    0
                };
                for &(st, ln) in &sample_ranges {
                    buf.clear();
                    encode_null_header(ln, nulls, st, &mut buf);
                    match enc {
                        PageEncoding::ForBitPack => {
                            encode_i64_for_body(&vals[st..st + ln], nulls, st, &mut buf)
                        }
                        PageEncoding::DeltaBitPack => {
                            encode_i64_delta_body(&vals[st..st + ln], nulls, st, &mut buf)
                        }
                        PageEncoding::Rle => {
                            encode_i64_rle_body(&vals[st..st + ln], nulls, st, &mut buf)
                        }
                        PageEncoding::DictBitPack => encode_dict_codes_body(
                            &dict_codes.as_ref().unwrap()[st..st + ln],
                            &mut buf,
                        ),
                        _ => {}
                    }
                    let sz = if codec == PageCodec::None {
                        buf.len()
                    } else {
                        compress_page(&buf, codec, DEFAULT_ZSTD_LEVEL, None)?.len()
                    };
                    total += sz as u64;
                }
                // Slight tie-break preference for ForBitPack (fastest SIMD decode).
                let score = if enc == PageEncoding::ForBitPack {
                    total.saturating_mul(98) / 100
                } else if enc == PageEncoding::Rle && profile == EncoderProfile::FastQuery {
                    total.saturating_mul(103) / 100
                } else {
                    total
                };
                if score < best_score {
                    best_score = score;
                    best = (enc, codec);
                }
            }
            best
        }
    };

    if chosen_enc != PageEncoding::DictBitPack {
        dict_vals = None;
        dict_codes = None;
    }

    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<i64> = None;
    let mut stripe_max: Option<i64> = None;
    let mut raw = Vec::with_capacity(32 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let mut pmin = i64::MAX;
        let mut pmax = i64::MIN;
        let mut any = false;
        for (i, &v) in slice.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                pmin = pmin.min(v);
                pmax = pmax.max(v);
                any = true;
            }
        }
        let min_max = if any {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m.min(pmin)));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m.max(pmax)));
            match kind {
                IntLikeKind::NarrowDecimal(..) => {
                    PageMinMax::I128(i128::from(pmin), i128::from(pmax))
                }
                _ => PageMinMax::I64(pmin, pmax),
            }
        } else {
            PageMinMax::None
        };

        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let all_null = pnulls as usize == len;
        let (page_enc, page_codec) = if all_null {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && pmin == pmax {
            raw.extend_from_slice(&pmin.to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else {
            match chosen_enc {
                PageEncoding::Plain => {
                    for &v in slice {
                        raw.extend_from_slice(&v.to_le_bytes());
                    }
                }
                PageEncoding::ForBitPack => encode_i64_for_body(slice, nulls, page_start, &mut raw),
                PageEncoding::DeltaBitPack => {
                    encode_i64_delta_body(slice, nulls, page_start, &mut raw)
                }
                PageEncoding::Rle => encode_i64_rle_body(slice, nulls, page_start, &mut raw),
                PageEncoding::ByteStreamSplit => {
                    encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw)
                }
                PageEncoding::DictBitPack => encode_dict_codes_body(
                    &dict_codes.as_ref().unwrap()[page_start..page_start + len],
                    &mut raw,
                ),
                _ => encode_i64_for_body(slice, nulls, page_start, &mut raw),
            }
            (chosen_enc, chosen_codec)
        };

        sink.push(out, &raw, page_enc, page_codec, len, pnulls, min_max)?;
    }

    let non_null = num_rows as u64 - sink.total_nulls;
    let distinct_count = if let Some(dv) = dict_vals.as_ref() {
        Some(DistinctCount::Exact(dv.len() as u64))
    } else if non_null == 0 {
        Some(DistinctCount::Exact(0))
    } else if stripe_min.is_some() && stripe_min == stripe_max {
        Some(DistinctCount::Exact(1))
    } else {
        None
    };
    let hll = if non_null > 0 {
        let mut h = TableHll::new();
        if let Some(dv) = dict_vals.as_ref() {
            for &v in dv {
                h.add_u64(v as u64);
            }
        } else if let Some(bm) = nulls {
            for (i, &v) in vals.iter().enumerate() {
                if bm.is_set(i) {
                    h.add_u64(v as u64);
                }
            }
        } else {
            for &v in vals {
                h.add_u64(v as u64);
            }
        }
        Some(h)
    } else {
        None
    };
    let dict_span = if let Some(dv) = dict_vals {
        let mut dict_bytes = Vec::with_capacity(4 + dv.len() * 8);
        dict_bytes.extend_from_slice(&(dv.len() as u32).to_le_bytes());
        for v in dv {
            dict_bytes.extend_from_slice(&v.to_le_bytes());
        }
        Some(write_block_span(out, &dict_bytes)?)
    } else {
        None
    };

    let summary = sink.finish(out)?;
    Ok(PagedColumnWriteResult {
        meta: PagedColumnMeta {
            dict: dict_span,
            ..summary.meta(kind.physical_type())
        },
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count,
        min: stripe_min.map(|v| kind.to_scalar(v)),
        max: stripe_max.map(|v| kind.to_scalar(v)),
        hll,
    })
}

fn write_wide_decimal_column(
    out: &mut (impl Seek + Write),
    vals: &[i128],
    precision: u8,
    scale: i8,
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        page_rows,
        ..
    } = opts;
    let num_rows = vals.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<i128> = None;
    let mut stripe_max: Option<i128> = None;
    let mut raw = Vec::with_capacity(64 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let mut pmin = i128::MAX;
        let mut pmax = i128::MIN;
        let mut any = false;
        for (i, &v) in slice.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                pmin = pmin.min(v);
                pmax = pmax.max(v);
                any = true;
            }
        }
        let min_max = if any {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m.min(pmin)));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m.max(pmax)));
            PageMinMax::I128(pmin, pmax)
        } else {
            PageMinMax::None
        };
        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && pmin == pmax {
            raw.extend_from_slice(&pmin.to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else if split {
            encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw);
            (PageEncoding::ByteStreamSplit, page_codec)
        } else {
            for &v in slice {
                raw.extend_from_slice(&v.to_le_bytes());
            }
            (PageEncoding::Plain, page_codec)
        };
        sink.push(out, &raw, enc, codec, len, pnulls, min_max)?;
    }
    let summary = sink.finish(out)?;
    let non_null = vals.len() as u64 - summary.null_count;
    let hll = if non_null > 0 {
        let mut h = TableHll::new();
        for (i, &v) in vals.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(i)) {
                let lo = v as u64;
                let hi = (v >> 64) as u64;
                h.add_u64(lo ^ hi.rotate_left(29));
            }
        }
        Some(h)
    } else {
        None
    };
    let distinct_count = if non_null == 0 {
        Some(DistinctCount::Exact(0))
    } else if stripe_min.is_some() && stripe_min == stripe_max {
        Some(DistinctCount::Exact(1))
    } else {
        None
    };
    Ok(PagedColumnWriteResult {
        meta: summary.meta(fb::PhysicalType::Int128),
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count,
        min: stripe_min.map(|v| ScalarValue::Decimal128(v, precision, scale)),
        max: stripe_max.map(|v| ScalarValue::Decimal128(v, precision, scale)),
        hll,
    })
}

/// Writes a `UInt64` column as `Constant`, frame-of-reference bit-packed, `Plain`, or
/// `ByteStreamSplit` pages. `Plain` stores each row as 8 little-endian bytes; it is used when
/// requested and whenever a page's value range needs all 64 bits, where bit packing saves
/// nothing. `ByteStreamSplit` is used only when requested.
fn write_u64_column(
    out: &mut (impl Seek + Write),
    vals: &[u64],
    nulls: Option<&Bitmap>,
    logical_bytes: u64,
    codec_choice: CodecChoice,
    page_rows: usize,
    encoding_choice: EncodingChoice,
) -> Result<PagedColumnWriteResult, IoError> {
    let num_rows = vals.len();
    let plain = encoding_choice == EncodingChoice::Plain;
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;
    let page_codec = codec_choice_to_page_codec(
        codec_choice,
        if split {
            PageCodec::Lz4
        } else {
            PageCodec::None
        },
    );
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<u64> = None;
    let mut stripe_max: Option<u64> = None;
    let mut raw = Vec::with_capacity(32 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let mut pmin = u64::MAX;
        let mut pmax = u64::MIN;
        let mut any = false;
        for (i, &v) in slice.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                pmin = pmin.min(v);
                pmax = pmax.max(v);
                any = true;
            }
        }
        let min_max = if any {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m.min(pmin)));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m.max(pmax)));
            PageMinMax::U64(pmin, pmax)
        } else {
            PageMinMax::None
        };
        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && pmin == pmax {
            raw.extend_from_slice(&pmin.to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else if split {
            encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw);
            (PageEncoding::ByteStreamSplit, page_codec)
        } else if plain || bit_width_u64(pmax - pmin) == 64 {
            for &v in slice {
                raw.extend_from_slice(&v.to_le_bytes());
            }
            (PageEncoding::Plain, page_codec)
        } else {
            // FOR bitpack in unsigned domain.
            let bw = bit_width_u64(pmax - pmin);
            raw.extend_from_slice(&pmin.to_le_bytes());
            raw.push(bw);
            let deltas: Vec<u64> = slice
                .iter()
                .enumerate()
                .map(|(i, &v)| {
                    if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                        v - pmin
                    } else {
                        0
                    }
                })
                .collect();
            pack_u64_lanes(&deltas, bw, &mut raw);
            (PageEncoding::ForBitPack, page_codec)
        };
        sink.push(out, &raw, enc, codec, len, pnulls, min_max)?;
    }
    let summary = sink.finish(out)?;
    let non_null = vals.len() as u64 - summary.null_count;
    let hll = if non_null > 0 {
        let mut h = TableHll::new();
        for (i, &v) in vals.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(i)) {
                h.add_u64(v);
            }
        }
        Some(h)
    } else {
        None
    };
    let distinct_count = if non_null == 0 {
        Some(DistinctCount::Exact(0))
    } else if stripe_min.is_some() && stripe_min == stripe_max {
        Some(DistinctCount::Exact(1))
    } else {
        None
    };
    Ok(PagedColumnWriteResult {
        meta: summary.meta(fb::PhysicalType::UInt64),
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count,
        min: stripe_min.map(ScalarValue::UInt64),
        max: stripe_max.map(ScalarValue::UInt64),
        hll,
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "Float writer takes the shared column write options plus the f32 and split switches"
)]
fn write_f64_column(
    out: &mut (impl Seek + Write),
    vals: &[f64],
    is_f32: bool,
    nulls: Option<&Bitmap>,
    logical_bytes: u64,
    codec_choice: CodecChoice,
    page_rows: usize,
    split: bool,
) -> Result<PagedColumnWriteResult, IoError> {
    let num_rows = vals.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<f64> = None;
    let mut stripe_max: Option<f64> = None;
    let mut stripe_has_nan = false;
    let mut raw = Vec::with_capacity(32 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let mut pmin = f64::INFINITY;
        let mut pmax = f64::NEG_INFINITY;
        let mut any = false;
        let mut has_nan = false;
        let mut first_bits: Option<u64> = None;
        let mut all_same_bits = true;
        for (i, &v) in slice.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                any = true;
                let bits = v.to_bits();
                if let Some(fb) = first_bits {
                    if fb != bits {
                        all_same_bits = false;
                    }
                } else {
                    first_bits = Some(bits);
                }
                if v.is_nan() {
                    has_nan = true;
                    stripe_has_nan = true;
                } else {
                    if v < pmin {
                        pmin = v;
                    }
                    if v > pmax {
                        pmax = v;
                    }
                }
            }
        }
        let min_max = if any && !has_nan {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m.min(pmin)));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m.max(pmax)));
            PageMinMax::F64(pmin, pmax)
        } else {
            PageMinMax::None
        };
        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && all_same_bits {
            raw.extend_from_slice(&first_bits.unwrap().to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else if split {
            encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw);
            (PageEncoding::ByteStreamSplit, page_codec)
        } else {
            for &v in slice {
                raw.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            (PageEncoding::Plain, page_codec)
        };
        sink.push(out, &raw, enc, codec, len, pnulls, min_max)?;
    }
    let summary = sink.finish(out)?;
    let to_scalar = |v: f64| {
        if is_f32 {
            ScalarValue::Float32(v as f32)
        } else {
            ScalarValue::Float64(v)
        }
    };
    Ok(PagedColumnWriteResult {
        meta: summary.meta(fb::PhysicalType::Float64),
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count: None,
        min: (!stripe_has_nan)
            .then_some(stripe_min)
            .flatten()
            .map(to_scalar),
        max: (!stripe_has_nan)
            .then_some(stripe_max)
            .flatten()
            .map(to_scalar),
        hll: None,
    })
}

fn write_bool_column(
    out: &mut (impl Seek + Write),
    values: &Bitmap,
    num_rows: usize,
    nulls: Option<&Bitmap>,
    logical_bytes: u64,
    codec_choice: CodecChoice,
    page_rows: usize,
) -> Result<PagedColumnWriteResult, IoError> {
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::None);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<bool> = None;
    let mut stripe_max: Option<bool> = None;
    let mut raw = Vec::with_capacity(1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let mut pmin = true;
        let mut pmax = false;
        let mut any = false;
        for i in 0..len {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                let v = values.is_set(page_start + i);
                pmin &= v;
                pmax |= v;
                any = true;
            }
        }
        let min_max = if any {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m & pmin));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m | pmax));
            PageMinMax::Bool(pmin, pmax)
        } else {
            PageMinMax::None
        };
        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && pmin == pmax {
            raw.push(u8::from(pmin));
            (PageEncoding::Constant, PageCodec::None)
        } else {
            let nbytes = len.div_ceil(8);
            let base = raw.len();
            raw.resize(base + nbytes, 0);
            let dst = &mut raw[base..];
            for i in 0..len {
                if values.is_set(page_start + i) {
                    dst[i >> 3] |= 1u8 << (i & 7);
                }
            }
            (PageEncoding::Plain, page_codec)
        };
        sink.push(out, &raw, enc, codec, len, pnulls, min_max)?;
    }
    let summary = sink.finish(out)?;
    Ok(PagedColumnWriteResult {
        meta: summary.meta(fb::PhysicalType::Boolean),
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count: match (stripe_min, stripe_max) {
            (Some(a), Some(b)) => Some(DistinctCount::Exact(if a == b { 1 } else { 2 })),
            _ => Some(DistinctCount::Exact(0)),
        },
        min: stripe_min.map(ScalarValue::Boolean),
        max: stripe_max.map(ScalarValue::Boolean),
        hll: None,
    })
}

fn write_bytes_column<'a>(
    out: &mut (impl Seek + Write),
    num_rows: usize,
    get_row: impl Fn(usize) -> &'a [u8],
    is_utf8: bool,
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        profile: _profile,
        page_rows,
    } = opts;
    let avg_row_bytes = logical_bytes / num_rows.max(1) as u64;
    let large_values = avg_row_bytes > 65_536;
    let sample_ranges = sample_page_ranges(num_rows, page_rows);
    let explicit_codec = match codec_choice {
        CodecChoice::Explicit(_) => Some(codec_choice_to_page_codec(codec_choice, PageCodec::None)),
        CodecChoice::Auto => None,
    };

    // Dict-first check with early high-uniqueness bailout (skipped for large-blob columns).
    let mut dict_entries: Option<Vec<&'a [u8]>> = None;
    let mut dict_codes: Option<Vec<u32>> = None;
    let try_dict = matches!(
        encoding_choice,
        EncodingChoice::Auto | EncodingChoice::Dictionary
    ) && num_rows >= 16
        && (!large_values || encoding_choice == EncodingChoice::Dictionary);
    if try_dict {
        let mut map: HashMap<&'a [u8], u32> = HashMap::with_capacity(256);
        let mut dv: Vec<&'a [u8]> = Vec::with_capacity(256);
        let mut codes = Vec::with_capacity(num_rows);
        let mut fits = true;
        let mut valid_seen = 0usize;
        for i in 0..num_rows {
            if nulls.is_none_or(|b| b.is_set(i)) {
                valid_seen += 1;
                let s = get_row(i);
                let c = if let Some(&id) = map.get(s) {
                    id
                } else {
                    if dv.len() >= MAX_DICT_CARD {
                        fits = false;
                        break;
                    }
                    let id = dv.len() as u32;
                    dv.push(s);
                    map.insert(s, id);
                    id
                };
                codes.push(c);
                if encoding_choice == EncodingChoice::Auto
                    && valid_seen == 512
                    && dv.len() * 2 > valid_seen
                {
                    fits = false;
                    break;
                }
            } else {
                codes.push(0);
            }
        }
        if fits
            && !dv.is_empty()
            && (encoding_choice == EncodingChoice::Dictionary || dv.len() * 2 <= valid_seen.max(1))
        {
            dict_entries = Some(dv);
            dict_codes = Some(codes);
        }
    }

    let mut fsst_table: Option<FsstTable> = None;
    let (chosen_enc, chosen_codec) = if encoding_choice == EncodingChoice::Plain {
        (
            PageEncoding::Plain,
            explicit_codec.unwrap_or(PageCodec::None),
        )
    } else if dict_codes.is_some() {
        (
            PageEncoding::DictBitPack,
            explicit_codec.unwrap_or(PageCodec::None),
        )
    } else if large_values {
        (
            PageEncoding::Plain,
            explicit_codec.unwrap_or(PageCodec::Lz4),
        )
    } else {
        // Measure Plain vs Plain+Zstd(3) on sampled pages; try FSST on Utf8 when Zstd isn't already
        // >3x.
        let mut plain_total = 0usize;
        let mut zstd_total = 0usize;
        let mut buf = Vec::with_capacity(32 * 1024);
        for &(st, ln) in &sample_ranges {
            buf.clear();
            encode_null_header(ln, nulls, st, &mut buf);
            encode_utf8_plain_body(
                ln,
                |i| {
                    nulls
                        .is_none_or(|b| b.is_set(st + i))
                        .then(|| get_row(st + i))
                },
                &mut buf,
            );
            plain_total += buf.len();
            let z = compress_page(&buf, PageCodec::Zstd, DEFAULT_ZSTD_LEVEL, None)?;
            zstd_total += z.len();
        }
        let default_plain_codec = explicit_codec.unwrap_or_else(|| {
            if zstd_total * 100 <= plain_total * 85 {
                PageCodec::Zstd
            } else {
                PageCodec::None
            }
        });
        let try_fsst = is_utf8
            && explicit_codec.is_none()
            && num_rows >= 4 * page_rows
            && plain_total >= 4 * 1024
            && zstd_total * 100 >= plain_total * 32;
        if try_fsst {
            let mut samples: Vec<&[u8]> = Vec::new();
            let mut sample_bytes = 0usize;
            'outer: for &(st, ln) in &sample_ranges {
                for i in st..st + ln {
                    if nulls.is_none_or(|b| b.is_set(i)) {
                        let s = get_row(i);
                        if !s.is_empty() {
                            samples.push(s);
                            sample_bytes += s.len();
                            if sample_bytes >= 24 * 1024 {
                                break 'outer;
                            }
                        }
                    }
                }
            }
            if let Some(tbl) = FsstTable::train(&samples) {
                let mut fsst_total = 0usize;
                for &(st, ln) in &sample_ranges {
                    buf.clear();
                    encode_null_header(ln, nulls, st, &mut buf);
                    encode_utf8_fsst_rows(
                        ln,
                        |i| {
                            nulls
                                .is_none_or(|b| b.is_set(st + i))
                                .then(|| get_row(st + i))
                        },
                        &tbl,
                        &mut buf,
                    );
                    fsst_total += buf.len();
                }
                if fsst_total * 100 <= plain_total * 90 && fsst_total * 100 <= zstd_total * 105 {
                    fsst_table = Some(tbl);
                    (PageEncoding::Fsst, PageCodec::None)
                } else {
                    (PageEncoding::Plain, default_plain_codec)
                }
            } else {
                (PageEncoding::Plain, default_plain_codec)
            }
        } else {
            (PageEncoding::Plain, default_plain_codec)
        }
    };

    if chosen_enc != PageEncoding::DictBitPack {
        dict_entries = None;
        dict_codes = None;
    }

    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<&'a [u8]> = None;
    let mut stripe_max: Option<&'a [u8]> = None;
    let mut raw = Vec::with_capacity(64 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let mut pmin: Option<&'a [u8]> = None;
        let mut pmax: Option<&'a [u8]> = None;
        let mut page_payload_bytes = 0usize;
        for i in 0..len {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                let s = get_row(page_start + i);
                page_payload_bytes = page_payload_bytes.saturating_add(s.len());
                if pmin.is_none_or(|m| s < m) {
                    pmin = Some(s);
                }
                if pmax.is_none_or(|m| s > m) {
                    pmax = Some(s);
                }
            }
        }
        let min_max = match (pmin, pmax) {
            (Some(lo), Some(hi)) => {
                if stripe_min.is_none_or(|m| lo < m) {
                    stripe_min = Some(lo);
                }
                if stripe_max.is_none_or(|m| hi > m) {
                    stripe_max = Some(hi);
                }
                let mut truncated_flags = 0u8;
                let lo_b = if lo.len() <= MAX_MINMAX_BYTES {
                    lo.to_vec()
                } else {
                    truncated_flags |= MINMAX_BYTES_TRUNC_LO;
                    lo[..MAX_MINMAX_BYTES].to_vec()
                };
                let hi_b = if hi.len() <= MAX_MINMAX_BYTES {
                    hi.to_vec()
                } else {
                    truncated_flags |= MINMAX_BYTES_TRUNC_HI;
                    hi[..MAX_MINMAX_BYTES].to_vec()
                };
                PageMinMax::Bytes {
                    lo: lo_b,
                    hi: hi_b,
                    truncated_flags,
                }
            }
            _ => PageMinMax::None,
        };
        let pnulls = nulls.map_or(0u32, |bm| {
            (0..len).filter(|&i| !bm.is_set(page_start + i)).count() as u32
        });
        let is_const_or_all_null = (pnulls as usize == len) || (pmin.is_some() && pmin == pmax);
        let use_sub_blocks = !is_const_or_all_null
            && chosen_enc != PageEncoding::DictBitPack
            && len > 1
            && page_payload_bytes > MAX_PAGE_SUB_BLOCK_BYTES;

        if use_sub_blocks {
            // Split large variable-width page into byte-capped sub-blocks (`<= 1 MiB` target)
            // while preserving cross-column row alignment of the enclosing page granule.
            let mut sub_blocks = Vec::new();
            let mut sub_rel = 0u32;
            let mut page_ulen = 0u64;
            let mut page_hasher = crc32fast::Hasher::new();
            let mut pos_in_page = 0usize;
            while pos_in_page < len {
                let mut sub_len = 0usize;
                let mut sub_bytes = 0usize;
                while pos_in_page + sub_len < len {
                    let row_idx = page_start + pos_in_page + sub_len;
                    let rlen = if nulls.is_none_or(|b| b.is_set(row_idx)) {
                        get_row(row_idx).len().saturating_add(4)
                    } else {
                        4
                    };
                    if sub_len > 0 && sub_bytes.saturating_add(rlen) > MAX_PAGE_SUB_BLOCK_BYTES {
                        break;
                    }
                    sub_bytes = sub_bytes.saturating_add(rlen);
                    sub_len += 1;
                }
                raw.clear();
                let _ = encode_null_header(sub_len, nulls, page_start + pos_in_page, &mut raw);
                encode_utf8_plain_body(
                    sub_len,
                    |i| {
                        nulls
                            .is_none_or(|b| b.is_set(page_start + pos_in_page + i))
                            .then(|| get_row(page_start + pos_in_page + i))
                    },
                    &mut raw,
                );
                let compressed = compress_page(&raw, chosen_codec, sink.zstd_level, None)?;
                let (final_bytes, final_codec) =
                    if chosen_codec != PageCodec::None && compressed.len() >= raw.len() {
                        (raw.as_slice(), PageCodec::None)
                    } else {
                        (compressed.as_slice(), chosen_codec)
                    };
                let sb_crc = crc32fast::hash(final_bytes);
                page_hasher.update(final_bytes);
                out.write_all(final_bytes).map_err(io_error)?;
                let sb_comp = u32::try_from(final_bytes.len())
                    .map_err(|_| IoError::overflow("Goose sub-block exceeds 4 GiB"))?;
                let sb_uncomp = u32::try_from(raw.len())
                    .map_err(|_| IoError::overflow("Goose sub-block exceeds 4 GiB"))?;
                sub_blocks.push(SubBlockEntry {
                    rel_offset: sub_rel,
                    compressed_len: sb_comp,
                    uncompressed_len: sb_uncomp,
                    crc32: sb_crc,
                    num_rows: sub_len as u32,
                    codec: final_codec,
                });
                sub_rel = sub_rel
                    .checked_add(sb_comp)
                    .ok_or_else(|| IoError::overflow("Goose sub-block page exceeds 4 GiB"))?;
                page_ulen = page_ulen.saturating_add(u64::from(sb_uncomp));
                pos_in_page += sub_len;
            }
            sink.record(PageEntry {
                rel_offset: sink.rel_offset,
                compressed_len: sub_rel,
                uncompressed_len: u32::try_from(page_ulen).unwrap_or(u32::MAX),
                crc32: page_hasher.finalize(),
                num_rows: len as u32,
                null_count: pnulls,
                encoding: PageEncoding::SubBlocks,
                codec: PageCodec::None,
                min_max,
                sub_blocks,
            })?;
            continue;
        }

        raw.clear();
        let _ = encode_null_header(len, nulls, page_start, &mut raw);
        let (page_enc, page_codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if pmin.is_some() && pmin == pmax {
            let s = pmin.unwrap();
            raw.extend_from_slice(&(s.len() as u32).to_le_bytes());
            raw.extend_from_slice(s);
            (PageEncoding::Constant, PageCodec::None)
        } else {
            match chosen_enc {
                PageEncoding::DictBitPack => encode_dict_codes_body(
                    &dict_codes.as_ref().unwrap()[page_start..page_start + len],
                    &mut raw,
                ),
                PageEncoding::Fsst => encode_utf8_fsst_rows(
                    len,
                    |i| {
                        nulls
                            .is_none_or(|b| b.is_set(page_start + i))
                            .then(|| get_row(page_start + i))
                    },
                    fsst_table.as_ref().unwrap(),
                    &mut raw,
                ),
                _ => encode_utf8_plain_body(
                    len,
                    |i| {
                        nulls
                            .is_none_or(|b| b.is_set(page_start + i))
                            .then(|| get_row(page_start + i))
                    },
                    &mut raw,
                ),
            }
            (chosen_enc, chosen_codec)
        };
        sink.push(out, &raw, page_enc, page_codec, len, pnulls, min_max)?;
    }

    let non_null = num_rows as u64 - sink.total_nulls;
    let distinct_count = if let Some(dv) = dict_entries.as_ref() {
        Some(DistinctCount::Exact(dv.len() as u64))
    } else if non_null == 0 {
        Some(DistinctCount::Exact(0))
    } else if stripe_min.is_some() && stripe_min == stripe_max {
        Some(DistinctCount::Exact(1))
    } else {
        None
    };
    let hll = if non_null > 0 {
        let mut h = TableHll::new();
        if let Some(dv) = dict_entries.as_ref() {
            for s in dv {
                h.add_bytes(s);
            }
        } else if let Some(bm) = nulls {
            for i in 0..num_rows {
                if bm.is_set(i) {
                    h.add_bytes(get_row(i));
                }
            }
        } else {
            for i in 0..num_rows {
                h.add_bytes(get_row(i));
            }
        }
        Some(h)
    } else {
        None
    };
    let dict_span = if let Some(dv) = dict_entries {
        let mut dict_bytes = Vec::with_capacity(4 + dv.len() * 12);
        dict_bytes.extend_from_slice(&(dv.len() as u32).to_le_bytes());
        for s in dv {
            dict_bytes.extend_from_slice(&(s.len() as u32).to_le_bytes());
            dict_bytes.extend_from_slice(s);
        }
        Some(write_block_span(out, &dict_bytes)?)
    } else {
        None
    };
    let fsst_span = if let Some(tbl) = &fsst_table {
        Some(write_block_span(out, &tbl.serialize())?)
    } else {
        None
    };

    let summary = sink.finish(out)?;
    let to_scalar = |b: &[u8]| -> ScalarValue {
        if is_utf8 {
            ScalarValue::Utf8(String::from_utf8_lossy(b).into_owned())
        } else {
            ScalarValue::Binary(b.to_vec())
        }
    };

    Ok(PagedColumnWriteResult {
        meta: PagedColumnMeta {
            dict: dict_span,
            fsst: fsst_span,
            ..summary.meta(fb::PhysicalType::Binary)
        },
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count,
        min: stripe_min.map(to_scalar),
        max: stripe_max.map(to_scalar),
        hll,
    })
}

/// Writes each page as a self-describing single-column `GooseFrame` (`PageEncoding::Frame`).
///
/// Frame pages carry the in-memory vector layout, so they hold `Null` and `Variant` columns,
/// timestamps outside the nanosecond range (kept as microseconds), and columns that request
/// `ENCODING 'frame'`. With `zone_maps`, the stripe keeps `min`/`max` bounds; NaN or an
/// unordered type leaves the bounds empty. Pages carry no per-page bounds.
#[expect(
    clippy::too_many_arguments,
    reason = "Frame writer takes the shared column write options plus the bounds switch"
)]
fn write_frame_paged_column(
    out: &mut (impl Seek + Write),
    field: &Field,
    vector: &Arc<Vector>,
    nulls: Option<&Bitmap>,
    logical_bytes: u64,
    codec_choice: CodecChoice,
    page_rows: usize,
    zone_maps: bool,
) -> Result<PagedColumnWriteResult, IoError> {
    let num_rows = vector.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let col_schema = Arc::new(Schema::new(vec![field.clone()]));
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut raw = Vec::with_capacity(16 * 1024);
    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let pnulls = nulls.map_or(0u32, |bm| {
            (0..len).filter(|&i| !bm.is_set(page_start + i)).count() as u32
        });
        let sub_vec = Arc::new(vector.slice(page_start, len));
        let row =
            RowVector::new(col_schema.clone(), vec![sub_vec]).map_err(IoError::from_vector)?;
        raw.clear();
        GooseFrame::encode_batch_into(&row, &mut raw);
        sink.push(
            out,
            &raw,
            PageEncoding::Frame,
            page_codec,
            len,
            pnulls,
            PageMinMax::None,
        )?;
    }
    let (min, max) = if zone_maps {
        frame_zone_map(vector, nulls)
    } else {
        (None, None)
    };
    let summary = sink.finish(out)?;
    Ok(PagedColumnWriteResult {
        meta: summary.meta(physical_type_for_ir(&field.data_type)),
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count: None,
        min,
        max,
        hll: None,
    })
}

/// Stripe `min`/`max` of the non-null rows, or no bounds when any value is NaN.
fn frame_zone_map(
    vector: &Vector,
    nulls: Option<&Bitmap>,
) -> (Option<ScalarValue>, Option<ScalarValue>) {
    let mut min: Option<ScalarValue> = None;
    let mut max: Option<ScalarValue> = None;
    for row in (0..vector.len()).filter(|&row| nulls.is_none_or(|bm| bm.is_set(row))) {
        let value = vector.get_scalar(row);
        if matches!(value, ScalarValue::Float32(v) if v.is_nan())
            || matches!(value, ScalarValue::Float64(v) if v.is_nan())
        {
            return (None, None);
        }
        if min.as_ref().is_none_or(|m| value < *m) {
            min = Some(value.clone());
        }
        if max.as_ref().is_none_or(|m| value > *m) {
            max = Some(value);
        }
    }
    (min, max)
}

/// Paged integer columns and zone-map bounds store timestamps as i64 nanoseconds, which cover
/// 1677-09-21 to 2262-04-11. A column holding a timestamp outside that range is written as
/// `Frame` pages, which keep microseconds, and without bounds.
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

// =============================================================================
// Dictionary decoding & per-stripe reader state
// =============================================================================

pub(super) fn decode_dict_vector(
    bytes: &[u8],
    data_type: &DataType,
    narrow_decimal_i64: bool,
) -> Result<Arc<Vector>, IoError> {
    if bytes.len() < 4 {
        exn::bail!(IoError::data_corruption("Truncated Goose v2 dictionary"));
    }
    let count = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    if count > MAX_DICT_CARD {
        exn::bail!(IoError::data_corruption(
            "Goose v2 dictionary exceeds max cardinality"
        ));
    }
    let body = &bytes[4..];
    match data_type {
        DataType::Utf8 => {
            let mut pos = 0usize;
            let mut b = StringViewBuilder::with_capacity(count);
            for _ in 0..count {
                let end_len = pos
                    .checked_add(4)
                    .filter(|&e| e <= body.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated Utf8 dict entry length"))?;
                let slen = u32::from_le_bytes(body[pos..end_len].try_into().unwrap()) as usize;
                pos = end_len;
                let end = pos
                    .checked_add(slen)
                    .filter(|&e| e <= body.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated Utf8 dict entry"))?;
                let s = std::str::from_utf8(&body[pos..end])
                    .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Goose v2 dict"))?;
                b.try_append_str(s).map_err(IoError::from_vector)?;
                pos = end;
            }
            if pos != body.len() {
                exn::bail!(IoError::data_corruption("Trailing bytes in Utf8 dict"));
            }
            Ok(Arc::new(Vector::Flat(b.finish())))
        }
        DataType::Binary => {
            let mut pos = 0usize;
            let mut b = BinaryViewBuilder::with_capacity(count);
            for _ in 0..count {
                let end_len = pos
                    .checked_add(4)
                    .filter(|&e| e <= body.len())
                    .ok_or_else(|| {
                        IoError::data_corruption("Truncated Binary dict entry length")
                    })?;
                let slen = u32::from_le_bytes(body[pos..end_len].try_into().unwrap()) as usize;
                pos = end_len;
                let end = pos
                    .checked_add(slen)
                    .filter(|&e| e <= body.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated Binary dict entry"))?;
                b.try_append(&body[pos..end])
                    .map_err(IoError::from_vector)?;
                pos = end;
            }
            if pos != body.len() {
                exn::bail!(IoError::data_corruption("Trailing bytes in Binary dict"));
            }
            Ok(Arc::new(Vector::Flat(b.finish())))
        }
        DataType::Decimal(p, s) if narrow_decimal_i64 => {
            if body.len() != count * 8 {
                exn::bail!(IoError::data_corruption("Invalid Decimal dict length"));
            }
            let vals: Vec<i64> = body
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| i64::from_le_bytes(c))
                .collect();
            Ok(Arc::new(
                IntLikeKind::NarrowDecimal(*p, *s).vector_from_i64(&vals, None),
            ))
        }
        dt => {
            let kind = IntLikeKind::from_data_type(dt).ok_or_else(|| {
                IoError::data_corruption("Unsupported data type for Goose v2 dict")
            })?;
            if body.len() != count * 8 {
                exn::bail!(IoError::data_corruption("Invalid integer dict length"));
            }
            let vals: Vec<i64> = body
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| i64::from_le_bytes(c))
                .collect();
            Ok(Arc::new(kind.vector_from_i64(&vals, None)))
        }
    }
}

// =============================================================================
// Direct vectorized page decoding into `goose_vector::Vector`
// =============================================================================

fn check_packed_bytes(
    body_len: usize,
    header_len: usize,
    count: usize,
    bw: u8,
) -> Result<(), IoError> {
    let packed_bytes = count
        .checked_mul(usize::from(bw))
        .ok_or_else(|| IoError::data_corruption("Bit-packed bit count overflow"))?
        .div_ceil(8);
    let required = header_len
        .checked_add(packed_bytes)
        .ok_or_else(|| IoError::data_corruption("Bit-packed byte length overflow"))?;
    if body_len < required {
        exn::bail!(IoError::data_corruption(
            "Truncated bit-packed page payload"
        ));
    }
    Ok(())
}

fn decode_i64_for_to_vec(
    body: &[u8],
    num_rows: usize,
    tmp: &mut Vec<u64>,
    out: &mut Vec<i64>,
) -> Result<(), IoError> {
    if body.len() < 9 {
        exn::bail!(IoError::data_corruption("Truncated FOR page header"));
    }
    let min_v = i64::from_le_bytes(body[0..8].try_into().unwrap());
    let bw = body[8];
    if bw > 64 {
        exn::bail!(IoError::data_corruption("Invalid FOR bit width"));
    }
    check_packed_bytes(body.len(), 9, num_rows, bw)?;
    unpack_u64_lanes(&body[9..], num_rows, bw, tmp);
    out.clear();
    out.extend(tmp.iter().map(|&d| (min_v as u64).wrapping_add(d) as i64));
    Ok(())
}

fn decode_i64_delta_to_vec(
    body: &[u8],
    num_rows: usize,
    tmp: &mut Vec<u64>,
    out: &mut Vec<i64>,
) -> Result<(), IoError> {
    out.clear();
    if num_rows == 0 {
        return Ok(());
    }
    if body.len() < 9 {
        exn::bail!(IoError::data_corruption("Truncated Delta page header"));
    }
    let first = i64::from_le_bytes(body[0..8].try_into().unwrap());
    let bw = body[8];
    if bw > 64 {
        exn::bail!(IoError::data_corruption("Invalid Delta bit width"));
    }
    check_packed_bytes(body.len(), 9, num_rows - 1, bw)?;
    unpack_u64_lanes(&body[9..], num_rows - 1, bw, tmp);
    out.reserve(num_rows);
    out.push(first);
    let mut cur = first;
    out.extend(tmp.iter().map(|&z| {
        cur = cur.wrapping_add(zigzag_decode(z));
        cur
    }));
    Ok(())
}

fn decode_i64_rle_to_vec(
    body: &[u8],
    num_rows: usize,
    tmp: &mut Vec<u64>,
    out: &mut Vec<i64>,
) -> Result<(), IoError> {
    out.clear();
    if body.len() < 4 {
        exn::bail!(IoError::data_corruption("Truncated RLE page header"));
    }
    let nruns = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    if nruns == 0 {
        if num_rows != 0 {
            exn::bail!(IoError::data_corruption("Zero RLE runs for non-empty page"));
        }
        return Ok(());
    }
    if nruns > num_rows {
        exn::bail!(IoError::data_corruption(
            "RLE run count exceeds page row count"
        ));
    }
    if body.len() < 8 {
        exn::bail!(IoError::data_corruption("Truncated RLE value length"));
    }
    let vlen = u32::from_le_bytes(body[4..8].try_into().unwrap()) as usize;
    let vend = 8usize
        .checked_add(vlen)
        .filter(|&e| e <= body.len())
        .ok_or_else(|| IoError::data_corruption("Truncated RLE run values"))?;
    let mut run_vals = Vec::with_capacity(nruns);
    decode_i64_for_to_vec(&body[8..vend], nruns, tmp, &mut run_vals)?;
    out.reserve(num_rows);
    let mut pos = vend;
    for &v in &run_vals {
        let cnt = read_varint_u32(body, &mut pos)? as usize + 1;
        if out.len().saturating_add(cnt) > num_rows {
            exn::bail!(IoError::data_corruption("RLE run lengths exceed page rows"));
        }
        out.resize(out.len() + cnt, v);
    }
    if out.len() != num_rows {
        exn::bail!(IoError::data_corruption("RLE decoded row count mismatch"));
    }
    Ok(())
}

fn decode_dict_codes(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    tmp: &mut Vec<u64>,
) -> Result<AlignedBuffer<u32>, IoError> {
    if body.is_empty() {
        exn::bail!(IoError::data_corruption("Empty DictBitPack page"));
    }
    let bw = body[0];
    if bw > 32 {
        exn::bail!(IoError::data_corruption("Invalid DictBitPack bit width"));
    }
    let needed = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| IoError::data_corruption("DictBitPack bit count overflow"))?
            .div_ceil(8)
    };
    if 1 + needed > body.len() {
        exn::bail!(IoError::data_corruption("Truncated DictBitPack codes"));
    }
    unpack_u64_lanes(&body[1..], num_rows, bw, tmp);
    let mut buf = MutableBuffer::<u32>::with_capacity(num_rows);
    buf.resize(num_rows, 0);
    for (dst, &code) in buf.iter_mut().zip(tmp.iter()) {
        if code as usize >= dict_len {
            exn::bail!(IoError::data_corruption("DictBitPack code out of bounds"));
        }
        *dst = code as u32;
    }
    Ok(buf.freeze())
}

fn decode_dict_codes_selected(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    active_rows: &[u32],
    tmp: &mut Vec<u64>,
) -> Result<AlignedBuffer<u32>, IoError> {
    if body.is_empty() {
        exn::bail!(IoError::data_corruption("Empty DictBitPack page"));
    }
    let bw = body[0];
    if bw > 32 {
        exn::bail!(IoError::data_corruption("Invalid DictBitPack bit width"));
    }
    let needed = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| IoError::data_corruption("DictBitPack bit count overflow"))?
            .div_ceil(8)
    };
    if 1 + needed > body.len() {
        exn::bail!(IoError::data_corruption("Truncated DictBitPack codes"));
    }
    unpack_u64_selected(&body[1..], active_rows, bw, tmp);
    let mut buf = MutableBuffer::<u32>::with_capacity(active_rows.len());
    buf.resize(active_rows.len(), 0);
    for (dst, &code) in buf.iter_mut().zip(tmp.iter()) {
        if code as usize >= dict_len {
            exn::bail!(IoError::data_corruption("DictBitPack code out of bounds"));
        }
        *dst = code as u32;
    }
    Ok(buf.freeze())
}

/// Parses a plain variable-width byte page header `(min_l, bw, data_start)` and validates length.
#[inline]
fn parse_plain_bytes_header(body: &[u8], num_rows: usize) -> Result<(usize, u8, usize), IoError> {
    if body.len() < 5 {
        exn::bail!(IoError::data_corruption(
            "Truncated plain string page header"
        ));
    }
    let min_l = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    let bw = body[4];
    if bw > 64 {
        exn::bail!(IoError::data_corruption(
            "Invalid plain string length bit width"
        ));
    }
    let packed_bytes = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| IoError::data_corruption("Plain string bit count overflow"))?
            .div_ceil(8)
    };
    let data_start = 5usize
        .checked_add(packed_bytes)
        .filter(|&e| e <= body.len())
        .ok_or_else(|| IoError::data_corruption("Truncated plain string lengths"))?;
    Ok((min_l, bw, data_start))
}

/// Validates UTF-8 (once on the whole buffer via SWAR `is_ascii()` / `from_utf8` when non-null)
/// and builds `StringView`s pointing at `slab_base + pos` without per-row copies.
/// Returns `(views, data_start, used_out_of_line_slab)`.
fn build_plain_byte_views(
    body: &[u8],
    slab_base: usize,
    num_rows: usize,
    nulls: Option<&Bitmap>,
    is_utf8: bool,
    tmp: &mut Vec<u64>,
) -> Result<(AlignedBuffer<StringView>, usize, bool), IoError> {
    let (min_l, bw, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let data = &body[data_start..];
    // UTF-8 validation mode:
    //   0 = already guaranteed valid (Binary or whole-page ASCII)
    //   1 = whole `data` validated as UTF-8 once; only check char boundary at each slice end
    //   2 = per-row UTF-8 check (only when nulls exist and page contains non-ASCII)
    let utf8_mode: u8 = if !is_utf8 || data.is_ascii() {
        0
    } else if nulls.is_none() {
        std::str::from_utf8(data)
            .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Goose v2 page"))?;
        1
    } else {
        2
    };

    let mut views = MutableBuffer::<StringView>::with_capacity(num_rows);
    let mut used_slab = false;
    let mut pos = 0usize;

    if bw == 0 {
        let total_needed = num_rows
            .checked_mul(min_l)
            .filter(|&n| n <= data.len())
            .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
        let _ = total_needed;
        if nulls.is_none() && utf8_mode == 0 {
            if min_l <= StringView::INLINE_MAX {
                for _ in 0..num_rows {
                    let end = pos + min_l;
                    views.push(StringView::new_inline(&data[pos..end]));
                    pos = end;
                }
            } else {
                used_slab = num_rows > 0;
                for _ in 0..num_rows {
                    let end = pos + min_l;
                    let off = u32::try_from(slab_base + pos)
                        .map_err(|_| IoError::overflow("Plain string buffer offset exceeds u32"))?;
                    views.push(
                        StringView::try_new_out_of_line(&data[pos..end], 0, off)
                            .map_err(IoError::from_vector)?,
                    );
                    pos = end;
                }
            }
        } else {
            for i in 0..num_rows {
                let end = pos + min_l;
                if nulls.is_some_and(|n| !n.is_set(i)) {
                    views.push(StringView::default());
                } else {
                    if utf8_mode == 1 {
                        if end < data.len() && (data[end] & 0xC0) == 0x80 {
                            exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose v2 page"));
                        }
                    } else if utf8_mode == 2 && std::str::from_utf8(&data[pos..end]).is_err() {
                        exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose v2 page"));
                    }
                    if min_l <= StringView::INLINE_MAX {
                        views.push(StringView::new_inline(&data[pos..end]));
                    } else {
                        used_slab = true;
                        let off = u32::try_from(slab_base + pos).map_err(|_| {
                            IoError::overflow("Plain string buffer offset exceeds u32")
                        })?;
                        views.push(
                            StringView::try_new_out_of_line(&data[pos..end], 0, off)
                                .map_err(IoError::from_vector)?,
                        );
                    }
                }
                pos = end;
            }
        }
    } else {
        unpack_u64_lanes(&body[5..data_start], num_rows, bw, tmp);
        if nulls.is_none() && utf8_mode == 0 {
            for &d in tmp.iter() {
                let slen = min_l
                    .checked_add(d as usize)
                    .ok_or_else(|| IoError::data_corruption("Plain string length overflow"))?;
                let end = pos
                    .checked_add(slen)
                    .filter(|&e| e <= data.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
                if slen <= StringView::INLINE_MAX {
                    views.push(StringView::new_inline(&data[pos..end]));
                } else {
                    used_slab = true;
                    let off = u32::try_from(slab_base + pos)
                        .map_err(|_| IoError::overflow("Plain string buffer offset exceeds u32"))?;
                    views.push(
                        StringView::try_new_out_of_line(&data[pos..end], 0, off)
                            .map_err(IoError::from_vector)?,
                    );
                }
                pos = end;
            }
        } else {
            for (i, &d) in tmp.iter().enumerate() {
                let slen = min_l
                    .checked_add(d as usize)
                    .ok_or_else(|| IoError::data_corruption("Plain string length overflow"))?;
                let end = pos
                    .checked_add(slen)
                    .filter(|&e| e <= data.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
                if nulls.is_some_and(|n| !n.is_set(i)) {
                    views.push(StringView::default());
                } else {
                    if utf8_mode == 1 {
                        if end < data.len() && (data[end] & 0xC0) == 0x80 {
                            exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose v2 page"));
                        }
                    } else if utf8_mode == 2 && std::str::from_utf8(&data[pos..end]).is_err() {
                        exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose v2 page"));
                    }
                    if slen <= StringView::INLINE_MAX {
                        views.push(StringView::new_inline(&data[pos..end]));
                    } else {
                        used_slab = true;
                        let off = u32::try_from(slab_base + pos).map_err(|_| {
                            IoError::overflow("Plain string buffer offset exceeds u32")
                        })?;
                        views.push(
                            StringView::try_new_out_of_line(&data[pos..end], 0, off)
                                .map_err(IoError::from_vector)?,
                        );
                    }
                }
                pos = end;
            }
        }
    }
    Ok((views.freeze(), data_start, used_slab))
}

fn finish_byte_views_vector(
    views: AlignedBuffer<StringView>,
    buffers: Arc<Vec<StringBuffer>>,
    nulls: Option<Bitmap>,
    is_utf8: bool,
) -> Vector {
    if is_utf8 {
        Vector::Flat(FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        })
    } else {
        let mut bviews = MutableBuffer::<BinaryView>::with_capacity(views.len());
        for &v in views.as_slice() {
            bviews.push(BinaryView(v));
        }
        Vector::Flat(FlatVector::Binary {
            views: bviews.freeze(),
            buffers,
            nulls,
        })
    }
}

fn decode_plain_bytes_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    is_utf8: bool,
    tmp: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let (views, data_start, used_slab) =
        build_plain_byte_views(body, 0, num_rows, nulls.as_ref(), is_utf8, tmp)?;
    let buffers = if used_slab {
        Arc::new(vec![StringBuffer::Owned(Arc::new(
            body[data_start..].to_vec(),
        ))])
    } else {
        Arc::new(Vec::new())
    };
    Ok(finish_byte_views_vector(views, buffers, nulls, is_utf8))
}

/// Zero-copy decoder for an owned decompressed `PageEncoding::Plain` Utf8/Binary page: transfers
/// ownership of `raw` directly into `StringBuffer::Owned` with zero payload copying.
pub(super) fn decode_v2_plain_bytes_owned(
    raw: Vec<u8>,
    num_rows: usize,
    data_type: &DataType,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let is_utf8 = match data_type {
        DataType::Utf8 => true,
        DataType::Binary => false,
        _ => exn::bail!(IoError::data_corruption(
            "Plain owned byte decoder called on non-bytes column"
        )),
    };
    let (nulls, body_start, all_null) = decode_null_header(&raw, num_rows)?;
    if all_null {
        return Ok(Vector::Constant(ConstantVector {
            value: ScalarValue::Null(data_type.clone()),
            len: num_rows,
        }));
    }
    let body = &raw[body_start..];
    let (_, _, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let (views, _, used_slab) = build_plain_byte_views(
        body,
        body_start + data_start,
        num_rows,
        nulls.as_ref(),
        is_utf8,
        &mut scratch.tmp_u64,
    )?;
    let buffers = if used_slab {
        Arc::new(vec![StringBuffer::Owned(Arc::new(raw))])
    } else {
        Arc::new(Vec::new())
    };
    Ok(finish_byte_views_vector(views, buffers, nulls, is_utf8))
}

/// Selective decoder for `PageEncoding::Plain` Utf8/Binary pages: skips UTF-8 validation and
/// materialization of inactive rows, packing only surviving out-of-line bytes into a compact slab.
fn decode_plain_bytes_selected_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    active_rows: &[u32],
    is_utf8: bool,
    tmp: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let (min_l, bw, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let data = &body[data_start..];
    let whole_ascii = !is_utf8 || data.is_ascii();
    let out_rows = active_rows.len();
    let mut views = MutableBuffer::<StringView>::with_capacity(out_rows);
    let mut slab: Vec<u8> = Vec::new();

    macro_rules! push_slice {
        ($out_idx:expr, $slice:expr) => {{
            if nulls.as_ref().is_some_and(|n| !n.is_set($out_idx)) {
                views.push(StringView::default());
            } else {
                let s: &[u8] = $slice;
                if !whole_ascii && std::str::from_utf8(s).is_err() {
                    exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose v2 page"));
                }
                if s.len() <= StringView::INLINE_MAX {
                    views.push(StringView::new_inline(s));
                } else {
                    let off = u32::try_from(slab.len()).map_err(|_| {
                        IoError::overflow("Selective string buffer offset exceeds u32")
                    })?;
                    slab.extend_from_slice(s);
                    views.push(
                        StringView::try_new_out_of_line(s, 0, off).map_err(IoError::from_vector)?,
                    );
                }
            }
        }};
    }

    if bw == 0 {
        let _ = num_rows
            .checked_mul(min_l)
            .filter(|&n| n <= data.len())
            .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
        if min_l > StringView::INLINE_MAX {
            slab.reserve(out_rows.saturating_mul(min_l));
        }
        for (out_idx, &r) in active_rows.iter().enumerate() {
            let pos = (r as usize) * min_l;
            push_slice!(out_idx, &data[pos..pos + min_l]);
        }
    } else {
        unpack_u64_lanes(&body[5..data_start], num_rows, bw, tmp);
        let mut pos = 0usize;
        let mut ai = 0usize;
        for (row_idx, &d) in tmp.iter().enumerate() {
            let slen = min_l
                .checked_add(d as usize)
                .ok_or_else(|| IoError::data_corruption("Plain string length overflow"))?;
            let end = pos
                .checked_add(slen)
                .filter(|&e| e <= data.len())
                .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
            if ai < out_rows && active_rows[ai] as usize == row_idx {
                push_slice!(ai, &data[pos..end]);
                ai += 1;
            }
            pos = end;
        }
    }

    let buffers = if slab.is_empty() {
        Arc::new(Vec::new())
    } else {
        Arc::new(vec![StringBuffer::Owned(Arc::new(slab))])
    };
    Ok(finish_byte_views_vector(
        views.freeze(),
        buffers,
        nulls,
        is_utf8,
    ))
}

pub(super) struct PageDecodeScratch {
    pub(super) tmp_u64: Vec<u64>,
    pub(super) tmp_i64: Vec<i64>,
    pub(super) fsst_slab: Vec<u8>,
    pub(super) fsst_spans: Vec<(usize, usize, usize)>,
}

impl PageDecodeScratch {
    pub(super) fn new() -> Self {
        Self {
            tmp_u64: Vec::with_capacity(V2_PAGE_ROWS),
            tmp_i64: Vec::with_capacity(V2_PAGE_ROWS),
            fsst_slab: Vec::new(),
            fsst_spans: Vec::with_capacity(V2_PAGE_ROWS),
        }
    }
}

/// Decodes an uncompressed Goose v2 page directly into a `goose_vector::Vector`.
fn materialize_dict_vector(
    dict_vec: &Arc<Vector>,
    indices: AlignedBuffer<u32>,
    nulls: Option<Bitmap>,
) -> Vector {
    let nulls = nulls.filter(|bits| !bits.all_set());
    let flat_width = match dict_vec.as_ref() {
        // Preserve DictionaryVector for Utf8 (avoids StringView/slab copies and enables
        // dictionary-pair grouping in HashAggExec). Materialize Decimal128 to flat so
        // fused_decimal and vectorized decimal arithmetic kernels stay on their dense fast path.
        Vector::Flat(FlatVector::Utf8 { .. }) => std::mem::size_of::<goose_vector::StringView>(),
        _ => 0,
    };
    if flat_width > 0 && dict_vec.len() < indices.len() {
        let mut bytes = indices.len().saturating_mul(std::mem::size_of::<u32>());
        dict_vec.visit_allocations(&mut |_, size| bytes = bytes.saturating_add(size));
        if bytes <= indices.len().saturating_mul(flat_width) {
            return Vector::Dictionary(DictionaryVector {
                indices,
                values: Arc::clone(dict_vec),
                nulls,
            });
        }
    }
    let codes = indices.as_slice();
    match dict_vec.as_ref() {
        Vector::Flat(FlatVector::Int32 { values, .. }) => {
            let d = values.as_slice();
            let mut out = MutableBuffer::<i32>::with_capacity(codes.len());
            out.resize(codes.len(), 0);
            for (dst, &c) in out.as_mut_slice().iter_mut().zip(codes) {
                *dst = d[c as usize];
            }
            Vector::Flat(FlatVector::Int32 {
                values: out.freeze(),
                nulls,
            })
        }
        Vector::Flat(FlatVector::Int64 { values, .. }) => {
            let d = values.as_slice();
            let mut out = MutableBuffer::<i64>::with_capacity(codes.len());
            out.resize(codes.len(), 0);
            for (dst, &c) in out.as_mut_slice().iter_mut().zip(codes) {
                *dst = d[c as usize];
            }
            Vector::Flat(FlatVector::Int64 {
                values: out.freeze(),
                nulls,
            })
        }
        Vector::Flat(FlatVector::Date32 { values, .. }) => {
            let d = values.as_slice();
            let mut out = MutableBuffer::<i32>::with_capacity(codes.len());
            out.resize(codes.len(), 0);
            for (dst, &c) in out.as_mut_slice().iter_mut().zip(codes) {
                *dst = d[c as usize];
            }
            Vector::Flat(FlatVector::Date32 {
                values: out.freeze(),
                nulls,
            })
        }
        Vector::Flat(FlatVector::Decimal128 {
            values,
            precision,
            scale,
            ..
        }) => {
            let d = values.as_slice();
            let mut out = MutableBuffer::<i128>::with_capacity(codes.len());
            out.resize(codes.len(), 0);
            for (dst, &c) in out.as_mut_slice().iter_mut().zip(codes) {
                *dst = d[c as usize];
            }
            Vector::Flat(FlatVector::Decimal128 {
                values: out.freeze(),
                precision: *precision,
                scale: *scale,
                nulls,
            })
        }
        _ => Vector::Flat(
            Vector::Dictionary(DictionaryVector {
                indices,
                values: Arc::clone(dict_vec),
                nulls,
            })
            .to_flat(),
        ),
    }
}

/// Decodes a single compressed sub-block from a `PageEncoding::SubBlocks` page.
pub(super) fn decode_sub_block_raw(
    compressed: &[u8],
    sb: &SubBlockEntry,
    field: &Field,
    decomp: &mut V2PageDecompressor,
    decomp_ctx: &mut V2StripeDecomp,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    if !matches!(field.data_type, DataType::Utf8 | DataType::Binary) {
        exn::bail!(IoError::data_corruption(
            "SubBlocks page on non-bytes column"
        ));
    }
    if crc32fast::hash(compressed) != sb.crc32 {
        exn::bail!(IoError::data_corruption(
            "Goose sub-block checksum mismatch"
        ));
    }
    let raw = decomp.decompress_owned(
        compressed,
        sb.uncompressed_len as usize,
        sb.codec,
        decomp_ctx,
    )?;
    decode_v2_plain_bytes_owned(raw, sb.num_rows as usize, &field.data_type, scratch)
}

/// Decodes a whole `PageEncoding::SubBlocks` page from its stored (compressed) bytes. Each
/// sub-block is decompressed with the column's decompressor, so a Zstd dictionary applies,
/// and with the caller's pooled `V2StripeDecomp` state.
pub(super) fn decode_v2_sub_blocks(
    raw: &[u8],
    entry: &PageEntry,
    field: &Field,
    decomp: &mut V2PageDecompressor,
    decomp_ctx: &mut V2StripeDecomp,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let mut parts = Vec::with_capacity(entry.sub_blocks.len());
    for sb in &entry.sub_blocks {
        let start = sb.rel_offset as usize;
        let end = start
            .checked_add(sb.compressed_len as usize)
            .filter(|&e| e <= raw.len())
            .ok_or_else(|| IoError::data_corruption("Truncated Goose sub-block payload"))?;
        parts.push(decode_sub_block_raw(
            &raw[start..end],
            sb,
            field,
            decomp,
            decomp_ctx,
            scratch,
        )?);
    }
    if parts.len() == 1 {
        Ok(parts.pop().unwrap())
    } else {
        let refs: Vec<&Vector> = parts.iter().collect();
        Vector::concat(&field.data_type, &refs).map_err(IoError::from_vector)
    }
}

/// Appends `ByteStreamSplit` lanes after the null header: byte `b` of row `r` is stored at
/// `b * rows + r`, so each of the `W` lanes holds one byte position of every row.
fn encode_byte_stream_split_body<const W: usize>(
    values: impl ExactSizeIterator<Item = [u8; W]>,
    out: &mut Vec<u8>,
) {
    let rows = values.len();
    let base = out.len();
    out.resize(base + rows * W, 0);
    let lanes = &mut out[base..];
    for (row, bytes) in values.enumerate() {
        for (lane, byte) in bytes.into_iter().enumerate() {
            lanes[lane * rows + row] = byte;
        }
    }
}

/// Gathers `W`-byte values from `ByteStreamSplit` lanes, either every row or only `active_rows`.
/// Each value is read directly from its lanes, so a selective decode costs O(1) per row.
fn gather_byte_stream_split<T: Copy + Default + Send + Sync + 'static, const W: usize>(
    lanes: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    decode: impl Fn([u8; W]) -> T,
) -> Result<MutableBuffer<T>, IoError> {
    if num_rows.checked_mul(W) != Some(lanes.len()) {
        exn::bail!(IoError::data_corruption(
            "Invalid Goose ByteStreamSplit page length"
        ));
    }
    let value = |row: usize| decode(std::array::from_fn(|lane| lanes[lane * num_rows + row]));
    let mut out = MutableBuffer::with_capacity(active_rows.map_or(num_rows, <[u32]>::len));
    match active_rows {
        Some(rows) => {
            for &row in rows {
                out.push(value(row as usize));
            }
        }
        None => {
            for row in 0..num_rows {
                out.push(value(row));
            }
        }
    }
    Ok(out)
}

/// Decodes a `ByteStreamSplit` page body. Lane width follows the physical type: 8 bytes for
/// `Int64`, `UInt64` and `Float64` (including narrow integers, dates, timestamps, `Float32` and
/// `Decimal(p <= 18)`), and 16 bytes for `Int128` wide decimals.
fn decode_byte_stream_split(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    data_type: &DataType,
    int_kind: Option<IntLikeKind>,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    if let Some(kind) = int_kind {
        let vals = gather_byte_stream_split(body, num_rows, active_rows, i64::from_le_bytes)?;
        return Ok(kind.vector_from_i64(&vals, nulls));
    }
    let flat = match data_type {
        DataType::UInt64 => FlatVector::UInt64 {
            values: gather_byte_stream_split(body, num_rows, active_rows, u64::from_le_bytes)?
                .freeze(),
            nulls,
        },
        DataType::Float64 => FlatVector::Float64 {
            values: gather_byte_stream_split(body, num_rows, active_rows, f64::from_le_bytes)?
                .freeze(),
            nulls,
        },
        DataType::Float32 => FlatVector::Float32 {
            values: gather_byte_stream_split(body, num_rows, active_rows, |b| {
                f64::from_le_bytes(b) as f32
            })?
            .freeze(),
            nulls,
        },
        DataType::Decimal(precision, scale) => FlatVector::Decimal128 {
            values: gather_byte_stream_split(body, num_rows, active_rows, i128::from_le_bytes)?
                .freeze(),
            precision: *precision,
            scale: *scale,
            nulls,
        },
        _ => exn::bail!(IoError::data_corruption(
            "ByteStreamSplit page on unsupported type"
        )),
    };
    Ok(Vector::Flat(flat))
}

pub(super) fn decode_v2_page(
    raw: &[u8],
    entry: &PageEntry,
    field: &Field,
    narrow_decimal_i64: bool,
    dict: Option<&Arc<Vector>>,
    fsst: Option<&FsstTable>,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let num_rows = entry.num_rows as usize;
    if entry.encoding == PageEncoding::SubBlocks {
        exn::bail!(IoError::internal(
            "SubBlocks pages decode through decode_v2_sub_blocks with the column decompressor"
        ));
    }
    if entry.encoding == PageEncoding::Frame {
        let mut slab = MutableBuffer::with_capacity(raw.len());
        slab.extend_from_slice(raw);
        let mut one = GooseFrame::mount_slab(goose_vector::MutableAlignedSlab::from(slab).freeze())
            .map_err(IoError::from_vector)?;
        if one.num_rows != num_rows
            || one.schema.len() != 1
            || one.schema.field(0).data_type != field.data_type
        {
            exn::bail!(IoError::data_corruption(
                "Goose v2 Frame page schema/rows mismatch"
            ));
        }
        return Ok(one.columns.remove(0).as_ref().clone());
    }

    let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
    if all_null {
        return Ok(Vector::Constant(ConstantVector {
            value: ScalarValue::Null(field.data_type.clone()),
            len: num_rows,
        }));
    }
    let body = &raw[body_start..];
    let int_kind = match &field.data_type {
        DataType::Decimal(p, s) if narrow_decimal_i64 => Some(IntLikeKind::NarrowDecimal(*p, *s)),
        dt => IntLikeKind::from_data_type(dt),
    };

    match entry.encoding {
        PageEncoding::Constant => {
            if let Some(kind) = int_kind {
                if body.len() < 8 {
                    exn::bail!(IoError::data_corruption("Truncated Constant int page"));
                }
                let v = i64::from_le_bytes(body[0..8].try_into().unwrap());
                if nulls.is_none() {
                    return Ok(Vector::Constant(ConstantVector {
                        value: kind.to_scalar(v),
                        len: num_rows,
                    }));
                }
                scratch.tmp_i64.clear();
                scratch.tmp_i64.resize(num_rows, v);
                return Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls));
            }
            match &field.data_type {
                DataType::Decimal(p, s) => {
                    if body.len() < 16 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Decimal page"));
                    }
                    let v = i128::from_le_bytes(body[0..16].try_into().unwrap());
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Decimal128(v, *p, *s),
                            len: num_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<i128>::with_capacity(num_rows);
                        b.resize(num_rows, v);
                        Ok(Vector::Flat(FlatVector::Decimal128 {
                            values: b.freeze(),
                            precision: *p,
                            scale: *s,
                            nulls,
                        }))
                    }
                }
                DataType::UInt64 => {
                    if body.len() < 8 {
                        exn::bail!(IoError::data_corruption("Truncated Constant UInt64 page"));
                    }
                    let v = u64::from_le_bytes(body[0..8].try_into().unwrap());
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::UInt64(v),
                            len: num_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<u64>::with_capacity(num_rows);
                        b.resize(num_rows, v);
                        Ok(Vector::Flat(FlatVector::UInt64 {
                            values: b.freeze(),
                            nulls,
                        }))
                    }
                }
                DataType::Float32 => {
                    if body.len() < 8 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Float32 page"));
                    }
                    let v =
                        f64::from_bits(u64::from_le_bytes(body[0..8].try_into().unwrap())) as f32;
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Float32(v),
                            len: num_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<f32>::with_capacity(num_rows);
                        b.resize(num_rows, v);
                        Ok(Vector::Flat(FlatVector::Float32 {
                            values: b.freeze(),
                            nulls,
                        }))
                    }
                }
                DataType::Float64 => {
                    if body.len() < 8 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Float64 page"));
                    }
                    let v = f64::from_bits(u64::from_le_bytes(body[0..8].try_into().unwrap()));
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Float64(v),
                            len: num_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<f64>::with_capacity(num_rows);
                        b.resize(num_rows, v);
                        Ok(Vector::Flat(FlatVector::Float64 {
                            values: b.freeze(),
                            nulls,
                        }))
                    }
                }
                DataType::Boolean => {
                    if body.is_empty() {
                        exn::bail!(IoError::data_corruption("Truncated Constant Bool page"));
                    }
                    let v = body[0] != 0;
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Boolean(v),
                            len: num_rows,
                        }))
                    } else {
                        let bm = if v {
                            Bitmap::new_all_set(num_rows)
                        } else {
                            Bitmap::new_all_unset(num_rows)
                        };
                        Ok(Vector::Flat(FlatVector::Boolean {
                            values: bm,
                            nulls,
                            len: num_rows,
                        }))
                    }
                }
                DataType::Utf8 => {
                    if body.len() < 4 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Utf8 page"));
                    }
                    let slen = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
                    if 4 + slen > body.len() {
                        exn::bail!(IoError::data_corruption("Truncated Constant Utf8 payload"));
                    }
                    let s = std::str::from_utf8(&body[4..4 + slen])
                        .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Constant page"))?;
                    if let Some(bm) = &nulls {
                        let mut b = StringViewBuilder::with_capacity(num_rows);
                        for i in 0..num_rows {
                            if bm.is_set(i) {
                                b.try_append_str(s).map_err(IoError::from_vector)?;
                            } else {
                                b.append_null();
                            }
                        }
                        Ok(Vector::Flat(b.finish()))
                    } else {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Utf8(s.to_owned()),
                            len: num_rows,
                        }))
                    }
                }
                DataType::Binary => {
                    if body.len() < 4 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Binary page"));
                    }
                    let slen = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
                    if 4 + slen > body.len() {
                        exn::bail!(IoError::data_corruption(
                            "Truncated Constant Binary payload"
                        ));
                    }
                    let bytes = &body[4..4 + slen];
                    if let Some(bm) = &nulls {
                        let mut b = BinaryViewBuilder::with_capacity(num_rows);
                        for i in 0..num_rows {
                            if bm.is_set(i) {
                                b.try_append(bytes).map_err(IoError::from_vector)?;
                            } else {
                                b.append_null();
                            }
                        }
                        Ok(Vector::Flat(b.finish()))
                    } else {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Binary(bytes.to_vec()),
                            len: num_rows,
                        }))
                    }
                }
                _ => exn::bail!(IoError::data_corruption("Unsupported Constant page type")),
            }
        }
        PageEncoding::DictBitPack => {
            let dict_vec = dict.ok_or_else(|| {
                IoError::data_corruption("Missing dictionary for DictBitPack page")
            })?;
            let indices = decode_dict_codes(body, num_rows, dict_vec.len(), &mut scratch.tmp_u64)?;
            Ok(materialize_dict_vector(dict_vec, indices, nulls))
        }
        PageEncoding::ForBitPack => {
            if field.data_type == DataType::UInt64 {
                if body.len() < 9 {
                    exn::bail!(IoError::data_corruption("Truncated UInt64 FOR page"));
                }
                let min_v = u64::from_le_bytes(body[0..8].try_into().unwrap());
                let bw = body[8];
                if bw > 64 {
                    exn::bail!(IoError::data_corruption("Invalid UInt64 FOR bit width"));
                }
                check_packed_bytes(body.len(), 9, num_rows, bw)?;
                unpack_u64_lanes(&body[9..], num_rows, bw, &mut scratch.tmp_u64);
                let mut b = MutableBuffer::<u64>::with_capacity(num_rows);
                b.resize(num_rows, 0);
                for (d, &delta) in b.iter_mut().zip(scratch.tmp_u64.iter()) {
                    *d = min_v.wrapping_add(delta);
                }
                return Ok(Vector::Flat(FlatVector::UInt64 {
                    values: b.freeze(),
                    nulls,
                }));
            }
            let kind = int_kind
                .ok_or_else(|| IoError::data_corruption("ForBitPack page on non-integer type"))?;
            decode_i64_for_to_vec(body, num_rows, &mut scratch.tmp_u64, &mut scratch.tmp_i64)?;
            Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls))
        }
        PageEncoding::DeltaBitPack => {
            let kind = int_kind
                .ok_or_else(|| IoError::data_corruption("DeltaBitPack page on non-integer type"))?;
            decode_i64_delta_to_vec(body, num_rows, &mut scratch.tmp_u64, &mut scratch.tmp_i64)?;
            Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls))
        }
        PageEncoding::Rle => {
            let kind =
                int_kind.ok_or_else(|| IoError::data_corruption("Rle page on non-integer type"))?;
            decode_i64_rle_to_vec(body, num_rows, &mut scratch.tmp_u64, &mut scratch.tmp_i64)?;
            Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls))
        }
        PageEncoding::Fsst => {
            if field.data_type != DataType::Utf8 {
                exn::bail!(IoError::data_corruption("FSST page on non-Utf8 column"));
            }
            let tbl =
                fsst.ok_or_else(|| IoError::data_corruption("Missing FSST table for FSST page"))?;
            decode_utf8_fsst_to_vector(body, num_rows, nulls, tbl, &mut scratch.tmp_u64)
        }
        PageEncoding::Plain => {
            if let Some(kind) = int_kind {
                if body.len() < num_rows * 8 {
                    exn::bail!(IoError::data_corruption("Truncated Plain int page"));
                }
                scratch.tmp_i64.clear();
                scratch.tmp_i64.extend(
                    body[..num_rows * 8]
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|&c| i64::from_le_bytes(c)),
                );
                return Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls));
            }
            match &field.data_type {
                DataType::Decimal(p, s) => {
                    if body.len() < num_rows * 16 {
                        exn::bail!(IoError::data_corruption("Truncated Plain Decimal page"));
                    }
                    let mut b = MutableBuffer::<i128>::with_capacity(num_rows);
                    b.resize(num_rows, 0);
                    for (dst, chunk) in b
                        .iter_mut()
                        .zip(body[..num_rows * 16].as_chunks::<16>().0.iter())
                    {
                        *dst = i128::from_le_bytes(*chunk);
                    }
                    Ok(Vector::Flat(FlatVector::Decimal128 {
                        values: b.freeze(),
                        precision: *p,
                        scale: *s,
                        nulls,
                    }))
                }
                DataType::Float32 => {
                    if body.len() < num_rows * 8 {
                        exn::bail!(IoError::data_corruption("Truncated Plain Float32 page"));
                    }
                    let mut b = MutableBuffer::<f32>::with_capacity(num_rows);
                    b.resize(num_rows, 0.0);
                    for (dst, chunk) in b
                        .iter_mut()
                        .zip(body[..num_rows * 8].as_chunks::<8>().0.iter())
                    {
                        *dst = f64::from_le_bytes(*chunk) as f32;
                    }
                    Ok(Vector::Flat(FlatVector::Float32 {
                        values: b.freeze(),
                        nulls,
                    }))
                }
                DataType::Float64 => {
                    if body.len() < num_rows * 8 {
                        exn::bail!(IoError::data_corruption("Truncated Plain Float64 page"));
                    }
                    let mut b = MutableBuffer::<f64>::with_capacity(num_rows);
                    b.extend_from_le_bytes(&body[..num_rows * 8]);
                    Ok(Vector::Flat(FlatVector::Float64 {
                        values: b.freeze(),
                        nulls,
                    }))
                }
                DataType::UInt64 => {
                    if body.len() < num_rows * 8 {
                        exn::bail!(IoError::data_corruption("Truncated Plain UInt64 page"));
                    }
                    let mut b = MutableBuffer::<u64>::with_capacity(num_rows);
                    b.resize(num_rows, 0);
                    for (dst, chunk) in b
                        .iter_mut()
                        .zip(body[..num_rows * 8].as_chunks::<8>().0.iter())
                    {
                        *dst = u64::from_le_bytes(*chunk);
                    }
                    Ok(Vector::Flat(FlatVector::UInt64 {
                        values: b.freeze(),
                        nulls,
                    }))
                }
                DataType::Boolean => {
                    let nbytes = num_rows.div_ceil(8);
                    if body.len() < nbytes {
                        exn::bail!(IoError::data_corruption("Truncated Plain Bool page"));
                    }
                    let bm = bitmap_from_le_bytes(&body[..nbytes], num_rows);
                    Ok(Vector::Flat(FlatVector::Boolean {
                        values: bm,
                        nulls,
                        len: num_rows,
                    }))
                }
                DataType::Utf8 => {
                    decode_plain_bytes_to_vector(body, num_rows, nulls, true, &mut scratch.tmp_u64)
                }
                DataType::Binary => {
                    decode_plain_bytes_to_vector(body, num_rows, nulls, false, &mut scratch.tmp_u64)
                }
                _ => exn::bail!(IoError::data_corruption("Unsupported Plain page type")),
            }
        }
        PageEncoding::ByteStreamSplit => {
            decode_byte_stream_split(body, num_rows, None, &field.data_type, int_kind, nulls)
        }
        PageEncoding::Frame | PageEncoding::SubBlocks => unreachable!("handled above"),
    }
}

/// Decodes ONLY the sorted row positions in `active_rows` from an uncompressed Goose v2 page
/// directly into a dense `active_rows.len()`-row `goose_vector::Vector`.
///
/// For random-access encodings (`Constant`, `DictBitPack`, `ForBitPack`, `Plain` fixed-width/bool,
/// `Fsst`), skips unpacking and materializing filtered-out rows. Sequential encodings
/// (`DeltaBitPack`, `Rle`, `SubBlocks`, `Frame`, and plain variable-width) decode the page and
/// gather `active_rows`.
#[expect(
    clippy::too_many_arguments,
    reason = "Selective page decoder mirrors decode_v2_page with explicit active row indices"
)]
pub(super) fn decode_v2_page_selected(
    raw: &[u8],
    entry: &PageEntry,
    field: &Field,
    narrow_decimal_i64: bool,
    dict: Option<&Arc<Vector>>,
    fsst: Option<&FsstTable>,
    active_rows: &[u32],
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let num_rows = entry.num_rows as usize;
    let out_rows = active_rows.len();
    if matches!(
        entry.encoding,
        PageEncoding::DeltaBitPack
            | PageEncoding::Rle
            | PageEncoding::SubBlocks
            | PageEncoding::Frame
    ) {
        let full = decode_v2_page(raw, entry, field, narrow_decimal_i64, dict, fsst, scratch)?;
        return Ok(full.take(active_rows));
    }

    let (nulls, body_start, all_null) = decode_null_header_selected(raw, num_rows, active_rows)?;
    if all_null {
        return Ok(Vector::Constant(ConstantVector {
            value: ScalarValue::Null(field.data_type.clone()),
            len: out_rows,
        }));
    }
    let body = &raw[body_start..];
    let int_kind = match &field.data_type {
        DataType::Decimal(p, s) if narrow_decimal_i64 => Some(IntLikeKind::NarrowDecimal(*p, *s)),
        dt => IntLikeKind::from_data_type(dt),
    };

    match entry.encoding {
        PageEncoding::Constant => {
            if let Some(kind) = int_kind {
                if body.len() < 8 {
                    exn::bail!(IoError::data_corruption("Truncated Constant int page"));
                }
                let v = i64::from_le_bytes(body[0..8].try_into().unwrap());
                if nulls.is_none() {
                    return Ok(Vector::Constant(ConstantVector {
                        value: kind.to_scalar(v),
                        len: out_rows,
                    }));
                }
                scratch.tmp_i64.clear();
                scratch.tmp_i64.resize(out_rows, v);
                return Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls));
            }
            match &field.data_type {
                DataType::Decimal(p, s) => {
                    if body.len() < 16 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Decimal page"));
                    }
                    let v = i128::from_le_bytes(body[0..16].try_into().unwrap());
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Decimal128(v, *p, *s),
                            len: out_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<i128>::with_capacity(out_rows);
                        b.resize(out_rows, v);
                        Ok(Vector::Flat(FlatVector::Decimal128 {
                            values: b.freeze(),
                            precision: *p,
                            scale: *s,
                            nulls,
                        }))
                    }
                }
                DataType::UInt64 => {
                    if body.len() < 8 {
                        exn::bail!(IoError::data_corruption("Truncated Constant UInt64 page"));
                    }
                    let v = u64::from_le_bytes(body[0..8].try_into().unwrap());
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::UInt64(v),
                            len: out_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<u64>::with_capacity(out_rows);
                        b.resize(out_rows, v);
                        Ok(Vector::Flat(FlatVector::UInt64 {
                            values: b.freeze(),
                            nulls,
                        }))
                    }
                }
                DataType::Float32 => {
                    if body.len() < 8 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Float32 page"));
                    }
                    let v =
                        f64::from_bits(u64::from_le_bytes(body[0..8].try_into().unwrap())) as f32;
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Float32(v),
                            len: out_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<f32>::with_capacity(out_rows);
                        b.resize(out_rows, v);
                        Ok(Vector::Flat(FlatVector::Float32 {
                            values: b.freeze(),
                            nulls,
                        }))
                    }
                }
                DataType::Float64 => {
                    if body.len() < 8 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Float64 page"));
                    }
                    let v = f64::from_bits(u64::from_le_bytes(body[0..8].try_into().unwrap()));
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Float64(v),
                            len: out_rows,
                        }))
                    } else {
                        let mut b = MutableBuffer::<f64>::with_capacity(out_rows);
                        b.resize(out_rows, v);
                        Ok(Vector::Flat(FlatVector::Float64 {
                            values: b.freeze(),
                            nulls,
                        }))
                    }
                }
                DataType::Boolean => {
                    if body.is_empty() {
                        exn::bail!(IoError::data_corruption("Truncated Constant Bool page"));
                    }
                    let v = body[0] != 0;
                    if nulls.is_none() {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Boolean(v),
                            len: out_rows,
                        }))
                    } else {
                        let bm = if v {
                            Bitmap::new_all_set(out_rows)
                        } else {
                            Bitmap::new_all_unset(out_rows)
                        };
                        Ok(Vector::Flat(FlatVector::Boolean {
                            values: bm,
                            nulls,
                            len: out_rows,
                        }))
                    }
                }
                DataType::Utf8 => {
                    if body.len() < 4 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Utf8 page"));
                    }
                    let slen = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
                    if 4 + slen > body.len() {
                        exn::bail!(IoError::data_corruption("Truncated Constant Utf8 payload"));
                    }
                    let s = std::str::from_utf8(&body[4..4 + slen])
                        .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Constant page"))?;
                    if let Some(bm) = &nulls {
                        let mut b = StringViewBuilder::with_capacity(out_rows);
                        for i in 0..out_rows {
                            if bm.is_set(i) {
                                b.try_append_str(s).map_err(IoError::from_vector)?;
                            } else {
                                b.append_null();
                            }
                        }
                        Ok(Vector::Flat(b.finish()))
                    } else {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Utf8(s.to_owned()),
                            len: out_rows,
                        }))
                    }
                }
                DataType::Binary => {
                    if body.len() < 4 {
                        exn::bail!(IoError::data_corruption("Truncated Constant Binary page"));
                    }
                    let slen = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
                    if 4 + slen > body.len() {
                        exn::bail!(IoError::data_corruption(
                            "Truncated Constant Binary payload"
                        ));
                    }
                    let bytes = &body[4..4 + slen];
                    if let Some(bm) = &nulls {
                        let mut b = BinaryViewBuilder::with_capacity(out_rows);
                        for i in 0..out_rows {
                            if bm.is_set(i) {
                                b.try_append(bytes).map_err(IoError::from_vector)?;
                            } else {
                                b.append_null();
                            }
                        }
                        Ok(Vector::Flat(b.finish()))
                    } else {
                        Ok(Vector::Constant(ConstantVector {
                            value: ScalarValue::Binary(bytes.to_vec()),
                            len: out_rows,
                        }))
                    }
                }
                _ => exn::bail!(IoError::data_corruption("Unsupported Constant page type")),
            }
        }
        PageEncoding::DictBitPack => {
            let dict_vec = dict.ok_or_else(|| {
                IoError::data_corruption("Missing dictionary for DictBitPack page")
            })?;
            let indices = decode_dict_codes_selected(
                body,
                num_rows,
                dict_vec.len(),
                active_rows,
                &mut scratch.tmp_u64,
            )?;
            Ok(materialize_dict_vector(dict_vec, indices, nulls))
        }
        PageEncoding::ForBitPack => {
            if field.data_type == DataType::UInt64 {
                if body.len() < 9 {
                    exn::bail!(IoError::data_corruption("Truncated UInt64 FOR page"));
                }
                let min_v = u64::from_le_bytes(body[0..8].try_into().unwrap());
                let bw = body[8];
                if bw > 64 {
                    exn::bail!(IoError::data_corruption("Invalid UInt64 FOR bit width"));
                }
                check_packed_bytes(body.len(), 9, num_rows, bw)?;
                unpack_u64_selected(&body[9..], active_rows, bw, &mut scratch.tmp_u64);
                let mut b = MutableBuffer::<u64>::with_capacity(out_rows);
                b.resize(out_rows, 0);
                for (d, &delta) in b.iter_mut().zip(scratch.tmp_u64.iter()) {
                    *d = min_v.wrapping_add(delta);
                }
                return Ok(Vector::Flat(FlatVector::UInt64 {
                    values: b.freeze(),
                    nulls,
                }));
            }
            let kind = int_kind
                .ok_or_else(|| IoError::data_corruption("ForBitPack page on non-integer type"))?;
            if body.len() < 9 {
                exn::bail!(IoError::data_corruption("Truncated FOR page header"));
            }
            let min_v = i64::from_le_bytes(body[0..8].try_into().unwrap());
            let bw = body[8];
            if bw > 64 {
                exn::bail!(IoError::data_corruption("Invalid FOR bit width"));
            }
            check_packed_bytes(body.len(), 9, num_rows, bw)?;
            unpack_u64_selected(&body[9..], active_rows, bw, &mut scratch.tmp_u64);
            scratch.tmp_i64.clear();
            scratch.tmp_i64.extend(
                scratch
                    .tmp_u64
                    .iter()
                    .map(|&d| (min_v as u64).wrapping_add(d) as i64),
            );
            Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls))
        }
        PageEncoding::Fsst => {
            if field.data_type != DataType::Utf8 {
                exn::bail!(IoError::data_corruption("FSST page on non-Utf8 column"));
            }
            let tbl =
                fsst.ok_or_else(|| IoError::data_corruption("Missing FSST table for FSST page"))?;
            decode_utf8_fsst_selected_to_vector(
                body,
                num_rows,
                nulls,
                active_rows,
                tbl,
                &mut scratch.tmp_u64,
            )
        }
        PageEncoding::Plain => {
            if let Some(kind) = int_kind {
                if body.len() < num_rows * 8 {
                    exn::bail!(IoError::data_corruption("Truncated Plain int page"));
                }
                scratch.tmp_i64.clear();
                scratch.tmp_i64.reserve(out_rows);
                for &r in active_rows {
                    let off = (r as usize) * 8;
                    scratch
                        .tmp_i64
                        .push(i64::from_le_bytes(body[off..off + 8].try_into().unwrap()));
                }
                return Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls));
            }
            match &field.data_type {
                DataType::Decimal(p, s) => {
                    if body.len() < num_rows * 16 {
                        exn::bail!(IoError::data_corruption("Truncated Plain Decimal page"));
                    }
                    let mut b = MutableBuffer::<i128>::with_capacity(out_rows);
                    b.resize(out_rows, 0);
                    for (dst, &r) in b.iter_mut().zip(active_rows) {
                        let off = (r as usize) * 16;
                        *dst = i128::from_le_bytes(body[off..off + 16].try_into().unwrap());
                    }
                    Ok(Vector::Flat(FlatVector::Decimal128 {
                        values: b.freeze(),
                        precision: *p,
                        scale: *s,
                        nulls,
                    }))
                }
                DataType::Float32 => {
                    if body.len() < num_rows * 8 {
                        exn::bail!(IoError::data_corruption("Truncated Plain Float32 page"));
                    }
                    let mut b = MutableBuffer::<f32>::with_capacity(out_rows);
                    b.resize(out_rows, 0.0);
                    for (dst, &r) in b.iter_mut().zip(active_rows) {
                        let off = (r as usize) * 8;
                        *dst = f64::from_le_bytes(body[off..off + 8].try_into().unwrap()) as f32;
                    }
                    Ok(Vector::Flat(FlatVector::Float32 {
                        values: b.freeze(),
                        nulls,
                    }))
                }
                DataType::Float64 => {
                    if body.len() < num_rows * 8 {
                        exn::bail!(IoError::data_corruption("Truncated Plain Float64 page"));
                    }
                    let mut b = MutableBuffer::<f64>::with_capacity(out_rows);
                    b.resize(out_rows, 0.0);
                    for (dst, &r) in b.iter_mut().zip(active_rows) {
                        let off = (r as usize) * 8;
                        *dst = f64::from_le_bytes(body[off..off + 8].try_into().unwrap());
                    }
                    Ok(Vector::Flat(FlatVector::Float64 {
                        values: b.freeze(),
                        nulls,
                    }))
                }
                DataType::UInt64 => {
                    if body.len() < num_rows * 8 {
                        exn::bail!(IoError::data_corruption("Truncated Plain UInt64 page"));
                    }
                    let mut b = MutableBuffer::<u64>::with_capacity(out_rows);
                    b.resize(out_rows, 0);
                    for (dst, &r) in b.iter_mut().zip(active_rows) {
                        let off = (r as usize) * 8;
                        *dst = u64::from_le_bytes(body[off..off + 8].try_into().unwrap());
                    }
                    Ok(Vector::Flat(FlatVector::UInt64 {
                        values: b.freeze(),
                        nulls,
                    }))
                }
                DataType::Boolean => {
                    let nbytes = num_rows.div_ceil(8);
                    if body.len() < nbytes {
                        exn::bail!(IoError::data_corruption("Truncated Plain Bool page"));
                    }
                    let mut bm = MutableBitmap::with_capacity(out_rows);
                    for &r in active_rows {
                        let idx = r as usize;
                        bm.push((body[idx >> 3] & (1u8 << (idx & 7))) != 0);
                    }
                    Ok(Vector::Flat(FlatVector::Boolean {
                        values: bm.freeze(),
                        nulls,
                        len: out_rows,
                    }))
                }
                DataType::Utf8 => decode_plain_bytes_selected_to_vector(
                    body,
                    num_rows,
                    nulls,
                    active_rows,
                    true,
                    &mut scratch.tmp_u64,
                ),
                DataType::Binary => decode_plain_bytes_selected_to_vector(
                    body,
                    num_rows,
                    nulls,
                    active_rows,
                    false,
                    &mut scratch.tmp_u64,
                ),
                _ => exn::bail!(IoError::data_corruption("Unsupported Plain page type")),
            }
        }
        PageEncoding::ByteStreamSplit => decode_byte_stream_split(
            body,
            num_rows,
            Some(active_rows),
            &field.data_type,
            int_kind,
            nulls,
        ),
        PageEncoding::DeltaBitPack
        | PageEncoding::Rle
        | PageEncoding::SubBlocks
        | PageEncoding::Frame => unreachable!("handled above"),
    }
}

/// Evaluates `EarlyPredicate`s on a Goose v2 page, using encoded-domain fast paths for FSST
/// (`Eq`, prefix `Like`, and slab-matched `Like`/`NotLike`) and DictBitPack (dictionary-level
/// bitmask cached per stripe, with sparse active-row unpacking) before falling back to selective
/// or full page decode. Returns `(selection, optional_decoded_vector)`.
#[expect(
    clippy::too_many_arguments,
    reason = "Page predicate evaluator takes explicit metadata and scratch buffers without extra allocation"
)]
pub(super) fn eval_v2_page_predicates(
    raw: &[u8],
    entry: &PageEntry,
    field: &Field,
    narrow_decimal_i64: bool,
    dict: Option<&Arc<Vector>>,
    dict_match_mask: Option<&[bool]>,
    fsst: Option<&FsstTable>,
    preds: &[EarlyPredicate],
    initial_active: Option<&SelectivityVector>,
    need_output_vector: bool,
    scratch: &mut PageDecodeScratch,
) -> Result<(SelectivityVector, Option<Vector>), IoError> {
    let num_rows = entry.num_rows as usize;

    // Fast path 1: FSST encoded-domain Eq, prefix LIKE, and zero-StringView slab LIKE/NOT LIKE.
    if entry.encoding == PageEncoding::Fsst && field.data_type == DataType::Utf8 {
        if let Some(tbl) = fsst {
            let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
            if !all_null {
                let body = &raw[body_start..];
                let mut cur_sel: Option<SelectivityVector> = initial_active.cloned();
                let mut residual: Vec<&EarlyPredicate> = Vec::new();
                for pred in preds {
                    match pred {
                        EarlyPredicate::Cmp {
                            op: BinaryOp::Eq,
                            lit: ScalarValue::Utf8(target),
                        } => {
                            let next = eval_fsst_eq_page(
                                body,
                                num_rows,
                                nulls.as_ref(),
                                cur_sel.as_ref(),
                                tbl,
                                target.as_bytes(),
                                &mut scratch.tmp_u64,
                            )?;
                            if next.active_count() == 0 {
                                return Ok((next, None));
                            }
                            cur_sel = Some(next);
                        }
                        EarlyPredicate::Like(pat) => {
                            if let Some(prefix) = literal_like_prefix(pat) {
                                let next = eval_fsst_prefix_page(
                                    body,
                                    num_rows,
                                    nulls.as_ref(),
                                    cur_sel.as_ref(),
                                    tbl,
                                    prefix,
                                    &mut scratch.tmp_u64,
                                )?;
                                if next.active_count() == 0 {
                                    return Ok((next, None));
                                }
                                cur_sel = Some(next);
                            } else if !need_output_vector {
                                let next = eval_fsst_like_page(
                                    body,
                                    num_rows,
                                    nulls.as_ref(),
                                    cur_sel.as_ref(),
                                    tbl,
                                    pat,
                                    false,
                                    &mut scratch.tmp_u64,
                                    &mut scratch.fsst_slab,
                                    &mut scratch.fsst_spans,
                                )?;
                                if next.active_count() == 0 {
                                    return Ok((next, None));
                                }
                                cur_sel = Some(next);
                            } else {
                                residual.push(pred);
                            }
                        }
                        EarlyPredicate::NotLike(pat) if !need_output_vector => {
                            let next = eval_fsst_like_page(
                                body,
                                num_rows,
                                nulls.as_ref(),
                                cur_sel.as_ref(),
                                tbl,
                                pat,
                                true,
                                &mut scratch.tmp_u64,
                                &mut scratch.fsst_slab,
                                &mut scratch.fsst_spans,
                            )?;
                            if next.active_count() == 0 {
                                return Ok((next, None));
                            }
                            cur_sel = Some(next);
                        }
                        _ => residual.push(pred),
                    }
                }
                if residual.is_empty() {
                    let sel = cur_sel.unwrap_or_else(|| SelectivityVector::all(num_rows));
                    let vec = if need_output_vector {
                        Some(decode_utf8_fsst_to_vector(
                            body,
                            num_rows,
                            nulls,
                            tbl,
                            &mut scratch.tmp_u64,
                        )?)
                    } else {
                        None
                    };
                    return Ok((sel, vec));
                }
                let vec =
                    decode_utf8_fsst_to_vector(body, num_rows, nulls, tbl, &mut scratch.tmp_u64)?;
                let rem: Vec<EarlyPredicate> = residual.into_iter().cloned().collect();
                let sel = eval_early_predicates(&rem, &vec, cur_sel.as_ref())?;
                return Ok((sel, need_output_vector.then_some(vec)));
            }
        }
    }

    // Fast path 2: DictBitPack using pre-evaluated stripe dictionary mask!
    if entry.encoding == PageEncoding::DictBitPack {
        if let (Some(dict_vec), Some(mask)) = (dict, dict_match_mask) {
            let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
            if !all_null {
                let body = &raw[body_start..];
                if !need_output_vector {
                    if body.is_empty() {
                        exn::bail!(IoError::data_corruption("Empty DictBitPack page"));
                    }
                    let bw = body[0];
                    if bw > 32 {
                        exn::bail!(IoError::data_corruption("Invalid DictBitPack bit width"));
                    }
                    let needed = if bw == 0 {
                        0
                    } else {
                        num_rows
                            .checked_mul(usize::from(bw))
                            .ok_or_else(|| {
                                IoError::data_corruption("DictBitPack bit count overflow")
                            })?
                            .div_ceil(8)
                    };
                    if 1 + needed > body.len() {
                        exn::bail!(IoError::data_corruption("Truncated DictBitPack codes"));
                    }
                    let dict_len = dict_vec.len();
                    let mut bits = MutableBitmap::new_all_unset(num_rows);
                    if let Some(active) =
                        initial_active.filter(|s| s.active_count().saturating_mul(4) < num_rows)
                    {
                        let active_rows = active.to_indices();
                        unpack_u64_selected(&body[1..], &active_rows, bw, &mut scratch.tmp_u64);
                        for (&r, &code) in active_rows.iter().zip(scratch.tmp_u64.iter()) {
                            let c = code as usize;
                            if c >= dict_len {
                                exn::bail!(IoError::data_corruption(
                                    "DictBitPack code out of bounds"
                                ));
                            }
                            let idx = r as usize;
                            if nulls.as_ref().is_none_or(|n| n.is_set(idx)) && mask[c] {
                                bits.set(idx);
                            }
                        }
                    } else {
                        unpack_u64_lanes(&body[1..], num_rows, bw, &mut scratch.tmp_u64);
                        for (i, &code) in scratch.tmp_u64.iter().enumerate() {
                            let c = code as usize;
                            if c >= dict_len {
                                exn::bail!(IoError::data_corruption(
                                    "DictBitPack code out of bounds"
                                ));
                            }
                            if initial_active.is_none_or(|s| s.is_selected(i))
                                && nulls.as_ref().is_none_or(|n| n.is_set(i))
                                && mask[c]
                            {
                                bits.set(i);
                            }
                        }
                    }
                    return Ok((SelectivityVector::from_bitmap(bits.freeze()), None));
                }
                let indices =
                    decode_dict_codes(body, num_rows, dict_vec.len(), &mut scratch.tmp_u64)?;
                let mut bits = MutableBitmap::new_all_unset(num_rows);
                for (i, &code) in indices.as_slice().iter().enumerate() {
                    if initial_active.is_none_or(|s| s.is_selected(i))
                        && nulls.as_ref().is_none_or(|n| n.is_set(i))
                        && mask[code as usize]
                    {
                        bits.set(i);
                    }
                }
                let sel = SelectivityVector::from_bitmap(bits.freeze());
                let vec = if sel.active_count() > 0 {
                    Some(materialize_dict_vector(dict_vec, indices, nulls))
                } else {
                    None
                };
                return Ok((sel, vec));
            }
        }
    }

    // Fast path 3: Unprojected sparse predicate evaluation — decode ONLY active rows.
    if !need_output_vector {
        if let Some(active) = initial_active {
            let active_cnt = active.active_count();
            if active_cnt == 0 {
                return Ok((SelectivityVector::empty(num_rows), None));
            }
            if active_cnt.saturating_mul(4) < num_rows {
                let active_rows = active.to_indices();
                let dense_vec = decode_v2_page_selected(
                    raw,
                    entry,
                    field,
                    narrow_decimal_i64,
                    dict,
                    fsst,
                    &active_rows,
                    scratch,
                )?;
                let dense_sel = eval_early_predicates(preds, &dense_vec, None)?;
                let mut bits = MutableBitmap::new_all_unset(num_rows);
                for (slot, &row_idx) in active_rows.iter().enumerate() {
                    if dense_sel.is_selected(slot) {
                        bits.set(row_idx as usize);
                    }
                }
                return Ok((SelectivityVector::from_bitmap(bits.freeze()), None));
            }
        }
    }

    // General path: decode page directly to Vector and run eval_early_predicates.
    let vec = decode_v2_page(raw, entry, field, narrow_decimal_i64, dict, fsst, scratch)?;
    let sel = eval_early_predicates(preds, &vec, initial_active)?;
    let keep = need_output_vector && sel.active_count() > 0;
    Ok((sel, keep.then_some(vec)))
}

/// Pre-evaluates all non-null-sensitive predicates against a stripe's dictionary vector once,
/// returning `Some(mask)` when every predicate can be answered purely from non-null dictionary
/// entries.
///
/// Every predicate that contributes to the mask rejects NULL rows, so an all-false mask proves
/// that no row of a `DictBitPack` page can pass. `IS NULL` and the distinct comparisons
/// (`IS [NOT] DISTINCT FROM`), which can select NULL rows, disable the mask.
pub(super) fn precompute_dict_pred_mask(
    dict_vec: &Vector,
    preds: &[EarlyPredicate],
) -> Result<Option<Vec<bool>>, IoError> {
    let null_selecting = |p: &EarlyPredicate| match p {
        EarlyPredicate::IsNull => true,
        EarlyPredicate::Cmp { op, .. } => !op.is_comparison(),
        _ => false,
    };
    if preds.is_empty() || preds.iter().any(null_selecting) {
        return Ok(None);
    }
    let non_null_preds: Vec<EarlyPredicate> = preds
        .iter()
        .filter(|p| !matches!(p, EarlyPredicate::IsNotNull))
        .cloned()
        .collect();
    if non_null_preds.is_empty() {
        return Ok(Some(vec![true; dict_vec.len()]));
    }
    let sel = eval_early_predicates(&non_null_preds, dict_vec, None)?;
    Ok(Some(
        (0..dict_vec.len()).map(|i| sel.is_selected(i)).collect(),
    ))
}

/// Writes a nullable `Utf8` column as `Plain` pages compressed with `PageCodec::ZstdDict` against
/// `dictionary`, which is stored as the column's `zstd_dict` sidecar. The automatic writer does not
/// choose `ZstdDict`; the compatibility corpus uses this to freeze the reader's support for it.
#[cfg(test)]
pub(super) fn write_zstd_dict_utf8_column(
    out: &mut (impl Seek + Write),
    rows: &[Option<&str>],
    dictionary: &[u8],
    page_rows: usize,
) -> Result<PagedColumnWriteResult, IoError> {
    let validity: Vec<bool> = rows.iter().map(Option::is_some).collect();
    let nulls = Bitmap::from_bools(&validity);
    let mut sink = PageSink::new(out, rows.len(), page_rows, DEFAULT_ZSTD_LEVEL)?;
    let mut raw = Vec::new();
    for page_start in (0..rows.len()).step_by(page_rows) {
        let len = (rows.len() - page_start).min(page_rows);
        raw.clear();
        let null_count = encode_null_header(len, Some(&nulls), page_start, &mut raw);
        encode_utf8_plain_body(len, |i| rows[page_start + i].map(str::as_bytes), &mut raw);
        let page = compress_page(
            &raw,
            PageCodec::ZstdDict,
            DEFAULT_ZSTD_LEVEL,
            Some(dictionary),
        )?;
        out.write_all(&page).map_err(io_error)?;
        sink.record(PageEntry {
            rel_offset: sink.rel_offset,
            compressed_len: page_len(page.len())?,
            uncompressed_len: page_len(raw.len())?,
            crc32: crc32fast::hash(&page),
            num_rows: len as u32,
            null_count,
            encoding: PageEncoding::Plain,
            codec: PageCodec::ZstdDict,
            min_max: PageMinMax::None,
            sub_blocks: Vec::new(),
        })?;
    }
    let zstd_dict = write_block_span(out, dictionary)?;
    let summary = sink.finish(out)?;
    let payload: usize = rows
        .iter()
        .flatten()
        .filter(|s| s.len() > StringView::INLINE_MAX)
        .map(|s| s.len())
        .sum();
    let logical_bytes = fixed_bytes(&DataType::Utf8, rows.len())
        + payload
        + if summary.null_count > 0 {
            rows.len().div_ceil(8)
        } else {
            0
        };
    Ok(PagedColumnWriteResult {
        meta: PagedColumnMeta {
            zstd_dict: Some(zstd_dict),
            ..summary.meta(fb::PhysicalType::Binary)
        },
        uncompressed_len: summary.uncompressed_len,
        logical_bytes: logical_bytes as u64,
        null_count: summary.null_count,
        distinct_count: None,
        min: None,
        max: None,
        hll: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Decodes every page of a written column, through both the full and selective decoders.
    fn decode_column(
        bytes: &[u8],
        meta: &PagedColumnMeta,
        field: &Field,
        active_rows: &[u32],
    ) -> (Vec<PageEncoding>, Vec<ScalarValue>, Vec<ScalarValue>) {
        let span = meta.page_index;
        let start = span.offset as usize;
        let index = PageIndex::decode(
            &bytes[start..start + span.compressed_len as usize],
            meta.page_count,
            meta.data_len,
        )
        .unwrap();
        let narrow = meta.is_narrow_decimal(&field.data_type);
        let mut decomp = V2PageDecompressor::new(None).unwrap();
        let mut ctx = V2StripeDecomp::new();
        let mut scratch = PageDecodeScratch::new();
        let (mut encodings, mut full, mut selected) = (Vec::new(), Vec::new(), Vec::new());
        for entry in &index.pages {
            let start = (meta.data_offset + u64::from(entry.rel_offset)) as usize;
            let stored = &bytes[start..start + entry.compressed_len as usize];
            assert_eq!(crc32fast::hash(stored), entry.crc32);
            let raw = decomp
                .decompress(
                    stored,
                    entry.uncompressed_len as usize,
                    entry.codec,
                    &mut ctx,
                )
                .unwrap()
                .to_vec();
            encodings.push(entry.encoding);
            let page =
                decode_v2_page(&raw, entry, field, narrow, None, None, &mut scratch).unwrap();
            full.extend((0..page.len()).map(|r| page.get_scalar(r)));
            let page = decode_v2_page_selected(
                &raw,
                entry,
                field,
                narrow,
                None,
                None,
                active_rows,
                &mut scratch,
            )
            .unwrap();
            selected.extend((0..page.len()).map(|r| page.get_scalar(r)));
        }
        (encodings, full, selected)
    }

    #[test]
    fn plain_u64_pages_round_trip_through_full_and_selective_decoders() {
        let field = Field::new("u", DataType::UInt64, true);
        let validity = [true, true, true, false, true, true];
        let nulls = Bitmap::from_bools(&validity);
        let expect = |vals: &[u64]| -> Vec<ScalarValue> {
            vals.iter()
                .zip(validity)
                .map(|(&v, valid)| {
                    if valid {
                        ScalarValue::UInt64(v)
                    } else {
                        ScalarValue::Null(DataType::UInt64)
                    }
                })
                .collect()
        };
        let wide = [0, u64::MAX, 7, 3, u64::MAX - 1, 1 << 63];
        let narrow = [10, 12, 11, 0, 15, 13];
        let active = [1u32, 3, 4];
        for (vals, choice, codec, encoding) in [
            // A page whose range needs all 64 bits is stored plain even when not requested.
            (
                wide,
                EncodingChoice::Auto,
                CodecChoice::default(),
                PageEncoding::Plain,
            ),
            (
                wide,
                EncodingChoice::Plain,
                CodecChoice::Explicit(ColumnCodec::Lz4),
                PageEncoding::Plain,
            ),
            (
                narrow,
                EncodingChoice::Plain,
                CodecChoice::default(),
                PageEncoding::Plain,
            ),
            (
                narrow,
                EncodingChoice::Auto,
                CodecChoice::default(),
                PageEncoding::ForBitPack,
            ),
            (
                wide,
                EncodingChoice::ByteStreamSplit,
                CodecChoice::default(),
                PageEncoding::ByteStreamSplit,
            ),
        ] {
            let mut out = std::io::Cursor::new(vec![0u8; 16]);
            out.set_position(16);
            let written =
                write_u64_column(&mut out, &vals, Some(&nulls), 48, codec, 4096, choice).unwrap();
            let (encodings, full, selected) =
                decode_column(out.get_ref(), &written.meta, &field, &active);
            assert_eq!(encodings, [encoding], "{vals:?} {choice:?}");
            let expected = expect(&vals);
            assert_eq!(full, expected);
            let expected_selected: Vec<_> = active
                .iter()
                .map(|&r| expected[r as usize].clone())
                .collect();
            assert_eq!(selected, expected_selected);
            let valid = vals
                .iter()
                .zip(validity)
                .filter(|(_, ok)| *ok)
                .map(|(v, _)| *v);
            assert_eq!(written.min, valid.clone().min().map(ScalarValue::UInt64));
            assert_eq!(written.max, valid.max().map(ScalarValue::UInt64));
        }
    }

    #[test]
    fn byte_stream_split_pages_round_trip_every_lane_width() {
        let cases: Vec<(DataType, Vec<ScalarValue>)> = vec![
            (
                DataType::Int8,
                vec![
                    ScalarValue::Int8(-128),
                    ScalarValue::Int8(127),
                    ScalarValue::Int8(5),
                ],
            ),
            (
                DataType::Int32,
                vec![
                    ScalarValue::Int32(i32::MIN),
                    ScalarValue::Int32(i32::MAX),
                    ScalarValue::Int32(0),
                ],
            ),
            (
                DataType::Int64,
                vec![
                    ScalarValue::Int64(i64::MIN),
                    ScalarValue::Int64(i64::MAX),
                    ScalarValue::Int64(-1),
                ],
            ),
            (
                DataType::UInt32,
                vec![
                    ScalarValue::UInt32(u32::MAX),
                    ScalarValue::UInt32(1),
                    ScalarValue::UInt32(9),
                ],
            ),
            (
                DataType::UInt64,
                vec![
                    ScalarValue::UInt64(u64::MAX),
                    ScalarValue::UInt64(0),
                    ScalarValue::UInt64(1 << 63),
                ],
            ),
            (
                DataType::Float32,
                vec![
                    ScalarValue::Float32(-0.0),
                    ScalarValue::Float32(f32::NAN),
                    ScalarValue::Float32(1.5),
                ],
            ),
            (
                DataType::Float64,
                vec![
                    ScalarValue::Float64(f64::from_bits(0x7ff8_0000_0000_0003)),
                    ScalarValue::Float64(f64::NEG_INFINITY),
                    ScalarValue::Float64(-0.0),
                ],
            ),
            (
                DataType::Date32,
                vec![
                    ScalarValue::Date32(-719_162),
                    ScalarValue::Date32(2_932_896),
                    ScalarValue::Date32(0),
                ],
            ),
            (
                DataType::TimestampMicros,
                vec![
                    ScalarValue::TimestampMicros(-9_000_000_000_000_000),
                    ScalarValue::TimestampMicros(9_000_000_000_000_000),
                    ScalarValue::TimestampMicros(1),
                ],
            ),
            (
                DataType::Decimal(12, 2),
                vec![
                    ScalarValue::Decimal128(-999_999_999_999, 12, 2),
                    ScalarValue::Decimal128(43, 12, 2),
                    ScalarValue::Decimal128(0, 12, 2),
                ],
            ),
            (
                DataType::Decimal(38, 4),
                vec![
                    ScalarValue::Decimal128(-(10i128.pow(37)), 38, 4),
                    ScalarValue::Decimal128(10i128.pow(37) + 7, 38, 4),
                    ScalarValue::Decimal128(-1, 38, 4),
                ],
            ),
        ];
        let active = [0u32, 1];
        for (ty, values) in cases {
            // Two pages of 4 and 2 rows; neither page is constant and the first holds a NULL.
            let scalars = vec![
                values[0].clone(),
                ScalarValue::Null(ty.clone()),
                values[1].clone(),
                values[2].clone(),
                values[1].clone(),
                values[0].clone(),
            ];
            let vector = Arc::new(Vector::from_scalars(&ty, &scalars).unwrap());
            let field = Field::new("v", ty.clone(), true);
            let mut out = std::io::Cursor::new(vec![0u8; 16]);
            out.set_position(16);
            let written = write_paged_column(
                &mut out,
                &field,
                &vector,
                EncodingChoice::ByteStreamSplit,
                CodecChoice::default(),
                EncoderProfile::default(),
                4,
            )
            .unwrap();
            let lane_width = if written.meta.physical_type == fb::PhysicalType::Int128 {
                16
            } else {
                8
            };
            assert_eq!(
                lane_width == 16,
                matches!(ty, DataType::Decimal(38, _)),
                "{ty}"
            );
            let (encodings, full, selected) =
                decode_column(out.get_ref(), &written.meta, &field, &active);
            assert_eq!(encodings, [PageEncoding::ByteStreamSplit; 2], "{ty}");
            let debug = |v: &[ScalarValue]| format!("{v:?}");
            assert_eq!(debug(&full), debug(&scalars), "{ty}");
            let expected_selected: Vec<_> = [0usize, 1, 4, 5]
                .iter()
                .map(|&r| scalars[r].clone())
                .collect();
            assert_eq!(debug(&selected), debug(&expected_selected), "{ty}");
        }
        let truncated = decode_byte_stream_split(
            &[0u8; 15],
            2,
            None,
            &DataType::Int64,
            IntLikeKind::from_data_type(&DataType::Int64),
            None,
        );
        assert_eq!(
            truncated.err().unwrap().code,
            goose_ir::ErrorCode::DataCorruption
        );
    }

    #[test]
    fn dict_mask_ignores_predicates_that_can_select_nulls() {
        let dict = Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
        )
        .unwrap();
        let cmp = |op| EarlyPredicate::Cmp {
            op,
            lit: ScalarValue::Int64(9),
        };
        assert_eq!(
            precompute_dict_pred_mask(&dict, &[cmp(BinaryOp::Eq)]).unwrap(),
            Some(vec![false, false])
        );
        for preds in [
            vec![EarlyPredicate::IsNull],
            vec![cmp(BinaryOp::IsNotDistinctFrom)],
            vec![cmp(BinaryOp::IsDistinctFrom)],
            vec![cmp(BinaryOp::Eq), cmp(BinaryOp::IsDistinctFrom)],
        ] {
            assert_eq!(precompute_dict_pred_mask(&dict, &preds).unwrap(), None);
        }
    }

    #[test]
    fn snappy_pages_require_the_exact_decoded_length() {
        let raw: Vec<u8> = (0..4096u32).map(|i| (i % 7) as u8).collect();
        let compressed = compress_page(&raw, PageCodec::Snappy, DEFAULT_ZSTD_LEVEL, None).unwrap();
        let mut decomp = V2PageDecompressor::new(None).unwrap();
        let mut ctx = V2StripeDecomp::new();
        let got = decomp
            .decompress(&compressed, raw.len(), PageCodec::Snappy, &mut ctx)
            .unwrap();
        assert_eq!(got, raw.as_slice());
        let owned = decomp
            .decompress_owned(&compressed, raw.len(), PageCodec::Snappy, &mut ctx)
            .unwrap();
        assert_eq!(owned, raw);
        for wrong in [raw.len() - 1, raw.len() + 1] {
            let err = decomp
                .decompress(&compressed, wrong, PageCodec::Snappy, &mut ctx)
                .err()
                .unwrap();
            assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
        }
    }

    #[test]
    fn zstd_dict_sub_blocks_decode_with_the_column_dictionary() {
        let field = Field::new("s", DataType::Utf8, true);
        let dict = b"goose sub-block payload shared by every row of the column ".repeat(32);
        let rows: Vec<Option<String>> = (0..5)
            .map(|i| (i != 2).then(|| format!("goose sub-block payload row {i}")))
            .collect();
        let validity: Vec<bool> = rows.iter().map(Option::is_some).collect();
        let nulls = Bitmap::from_bools(&validity);
        let mut payload = Vec::new();
        let mut sub_blocks = Vec::new();
        for (start, len) in [(0usize, 3usize), (3, 2)] {
            let mut raw = Vec::new();
            let _ = encode_null_header(len, Some(&nulls), start, &mut raw);
            encode_utf8_plain_body(
                len,
                |i| rows[start + i].as_deref().map(str::as_bytes),
                &mut raw,
            );
            let compressed =
                compress_page(&raw, PageCodec::ZstdDict, DEFAULT_ZSTD_LEVEL, Some(&dict)).unwrap();
            sub_blocks.push(SubBlockEntry {
                rel_offset: payload.len() as u32,
                compressed_len: compressed.len() as u32,
                uncompressed_len: raw.len() as u32,
                crc32: crc32fast::hash(&compressed),
                num_rows: len as u32,
                codec: PageCodec::ZstdDict,
            });
            payload.extend_from_slice(&compressed);
        }
        let entry = PageEntry {
            rel_offset: 0,
            compressed_len: payload.len() as u32,
            uncompressed_len: sub_blocks.iter().map(|sb| sb.uncompressed_len).sum(),
            crc32: crc32fast::hash(&payload),
            num_rows: rows.len() as u32,
            null_count: 1,
            encoding: PageEncoding::SubBlocks,
            codec: PageCodec::None,
            min_max: PageMinMax::None,
            sub_blocks,
        };
        let expected: Vec<ScalarValue> = rows
            .iter()
            .map(|row| match row {
                Some(s) => ScalarValue::Utf8(s.clone()),
                None => ScalarValue::Null(DataType::Utf8),
            })
            .collect();

        let mut decomp = V2PageDecompressor::new(Some(&dict)).unwrap();
        let mut ctx = V2StripeDecomp::new();
        let mut scratch = PageDecodeScratch::new();
        // The pooled state is reused across pages without carrying anything between them.
        for _ in 0..2 {
            let page = decode_v2_sub_blocks(
                &payload,
                &entry,
                &field,
                &mut decomp,
                &mut ctx,
                &mut scratch,
            )
            .unwrap();
            let got: Vec<_> = (0..page.len()).map(|r| page.get_scalar(r)).collect();
            assert_eq!(got, expected);
        }

        let mut without_dict = V2PageDecompressor::new(None).unwrap();
        let error = decode_v2_sub_blocks(
            &payload,
            &entry,
            &field,
            &mut without_dict,
            &mut ctx,
            &mut scratch,
        )
        .err()
        .unwrap();
        assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
        let truncated = decode_v2_sub_blocks(
            &payload[..payload.len() - 1],
            &entry,
            &field,
            &mut decomp,
            &mut ctx,
            &mut scratch,
        )
        .err()
        .unwrap();
        assert_eq!(truncated.code, goose_ir::ErrorCode::DataCorruption);
    }
}
