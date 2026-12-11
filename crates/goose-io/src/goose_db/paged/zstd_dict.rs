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

#[cfg(test)]
use std::io::Seek;
use std::io::Write;

use exn::Result;
#[cfg(test)]
use goose_ir::DataType;
#[cfg(test)]
use goose_vector::Bitmap;
#[cfg(test)]
use goose_vector::StringView;

#[cfg(test)]
use super::bitpack::compress_page;
#[cfg(test)]
use super::bitpack::encode_null_header;
use super::encode::page_len;
#[cfg(test)]
use super::encode::write_block_span;
use super::encode::PageSink;
#[cfg(test)]
use super::encode::PagedColumnWriteResult;
#[cfg(test)]
use super::encode_bytes::encode_utf8_plain_body;
use super::index::PageEntry;
use super::index::PageMinMax;
use super::PageCodec;
use super::PageEncoding;
#[cfg(test)]
use super::PagedColumnMeta;
#[cfg(test)]
use crate::goose_db::catalog_generated::goose::format as fb;
#[cfg(test)]
use crate::goose_db::codec::DEFAULT_ZSTD_LEVEL;
#[cfg(test)]
use crate::goose_db::encoding::fixed_bytes;
use crate::goose_db::io_error;
use crate::IoError;

/// Smallest capacity of a trained column dictionary. It is stored once per column chunk as the
/// `zstd_dict` sidecar, so it stays small next to the pages it primes.
const MIN_TRAINED_ZSTD_DICT_BYTES: usize = 8 << 10;
/// Largest capacity of a trained column dictionary, reached by pages of 512 KiB.
const MAX_TRAINED_ZSTD_DICT_BYTES: usize = 64 << 10;
/// Fewer sampled payload bytes than this do not train a dictionary that generalizes past them.
const MIN_ZSTD_DICT_TRAINING_BYTES: usize = 16 << 10;
/// Sampled bytes a dictionary is trained from: at least this many, and eight per byte of
/// capacity, which bounds the training cost per column chunk at 512 KiB.
const BASE_ZSTD_DICT_TRAINING_BYTES: usize = 128 << 10;

/// Capacity and training sample size of a column dictionary for pages of `avg_page_bytes`.
///
/// Within a page, Zstd pays for the first occurrence of every repeated token, such as a URL path
/// or a log template, so a page holding more distinct tokens needs a larger dictionary to prime
/// it. The capacity is an eighth of a page, from `MIN_TRAINED_ZSTD_DICT_BYTES` to
/// `MAX_TRAINED_ZSTD_DICT_BYTES`.
#[derive(Clone, Copy, Debug)]
pub(super) struct ZstdDictBudget {
    pub(super) capacity: usize,
    pub(super) training_bytes: usize,
}

impl ZstdDictBudget {
    pub(super) fn for_page_bytes(avg_page_bytes: usize) -> Self {
        let capacity =
            (avg_page_bytes / 8).clamp(MIN_TRAINED_ZSTD_DICT_BYTES, MAX_TRAINED_ZSTD_DICT_BYTES);
        Self {
            capacity,
            training_bytes: (capacity * 8).max(BASE_ZSTD_DICT_TRAINING_BYTES),
        }
    }
}

/// Trains a Zstd dictionary of at most `budget.capacity` bytes from row samples, each row being
/// one training sample, stopping at `budget.training_bytes`. Returns `None` when the rows hold
/// fewer than `MIN_ZSTD_DICT_TRAINING_BYTES` or training finds no useful content.
pub(super) fn train_zstd_dict<'a>(
    rows: impl IntoIterator<Item = &'a [u8]>,
    budget: ZstdDictBudget,
) -> Option<Vec<u8>> {
    let mut data = Vec::with_capacity(budget.training_bytes);
    let mut sizes = Vec::new();
    for row in rows {
        if row.is_empty() {
            continue;
        }
        if data.len() + row.len() > budget.training_bytes {
            break;
        }
        data.extend_from_slice(row);
        sizes.push(row.len());
    }
    if data.len() < MIN_ZSTD_DICT_TRAINING_BYTES {
        return None;
    }
    zstd::dict::from_continuous(&data, &sizes, budget.capacity)
        .ok()
        .filter(|dict| !dict.is_empty())
}

/// Compresses the pages of one column chunk against a trained dictionary, reusing one context.
pub(super) struct ZstdDictPageCompressor {
    inner: zstd::bulk::Compressor<'static>,
}

impl ZstdDictPageCompressor {
    pub(super) fn new(level: i32, dictionary: &[u8]) -> Result<Self, IoError> {
        let inner = zstd::bulk::Compressor::with_dictionary(level, dictionary)
            .map_err(|e| IoError::internal(format!("Failed to init Zstd dict compressor: {e}")))?;
        Ok(Self { inner })
    }

    pub(super) fn compress(&mut self, raw: &[u8]) -> Result<Vec<u8>, IoError> {
        self.inner
            .compress(raw)
            .map_err(|e| IoError::internal(format!("Failed to compress ZstdDict page: {e}")).into())
    }

    /// Appends `raw` as one `ZstdDict` page, or uncompressed when compression does not shrink it.
    #[expect(
        clippy::too_many_arguments,
        reason = "One argument per fixed PGI1 page entry field"
    )]
    pub(super) fn push_page(
        &mut self,
        sink: &mut PageSink,
        out: &mut impl Write,
        raw: &[u8],
        encoding: PageEncoding,
        num_rows: usize,
        null_count: u32,
        min_max: PageMinMax,
    ) -> Result<(), IoError> {
        let compressed = self.compress(raw)?;
        let (bytes, codec) = if compressed.len() < raw.len() {
            (compressed.as_slice(), PageCodec::ZstdDict)
        } else {
            (raw, PageCodec::None)
        };
        out.write_all(bytes).map_err(io_error)?;
        sink.record(PageEntry {
            rel_offset: sink.rel_offset,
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
}

/// Writes a nullable `Utf8` column as `Plain` pages compressed with `PageCodec::ZstdDict` against
/// a fixed `dictionary`, which is stored as the column's `zstd_dict` sidecar. The compatibility
/// corpus uses this to freeze the reader's support for `ZstdDict` pages independently of the
/// automatic writer's codec choice.
#[cfg(test)]
pub(in crate::goose_db) fn write_zstd_dict_utf8_column(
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
