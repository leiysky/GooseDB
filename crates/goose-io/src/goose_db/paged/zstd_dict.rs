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

use exn::Result;
use goose_ir::DataType;
use goose_vector::Bitmap;
use goose_vector::StringView;

use super::bitpack::compress_page;
use super::bitpack::encode_null_header;
use super::encode::page_len;
use super::encode::write_block_span;
use super::encode::PageSink;
use super::encode::PagedColumnWriteResult;
use super::encode_bytes::encode_utf8_plain_body;
use super::index::PageEntry;
use super::index::PageMinMax;
use super::PageCodec;
use super::PageEncoding;
use super::PagedColumnMeta;
use crate::goose_db::catalog_generated::goose::format as fb;
use crate::goose_db::codec::DEFAULT_ZSTD_LEVEL;
use crate::goose_db::encoding::fixed_bytes;
use crate::goose_db::io_error;
use crate::IoError;

/// Writes a nullable `Utf8` column as `Plain` pages compressed with `PageCodec::ZstdDict` against
/// `dictionary`, which is stored as the column's `zstd_dict` sidecar. The automatic writer does not
/// choose `ZstdDict`; the compatibility corpus uses this to freeze the reader's support for it.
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
