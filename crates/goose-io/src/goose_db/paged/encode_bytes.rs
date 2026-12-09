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
use std::io::Seek;
use std::io::Write;

use exn::Result;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;

use super::bitpack::bit_width_u64;
use super::bitpack::compress_page;
use super::bitpack::encode_null_header;
use super::bitpack::pack_u64_lanes;
use super::encode::codec_choice_to_page_codec;
use super::encode::sample_page_ranges;
use super::encode::write_block_span;
use super::encode::zstd_level;
use super::encode::PageSink;
use super::encode::PagedColumnWriteResult;
use super::encode::WriteColOpts;
use super::index::PageEntry;
use super::index::PageMinMax;
use super::index::SubBlockEntry;
use super::PageCodec;
use super::PageEncoding;
use super::PagedColumnMeta;
use super::MAX_DICT_CARD;
use super::MAX_MINMAX_BYTES;
use super::MAX_PAGE_SUB_BLOCK_BYTES;
use super::MINMAX_BYTES_TRUNC_HI;
use super::MINMAX_BYTES_TRUNC_LO;
use crate::goose_db::catalog_generated::goose::format as fb;
use crate::goose_db::codec::CodecChoice;
use crate::goose_db::codec::DEFAULT_ZSTD_LEVEL;
use crate::goose_db::encoding::EncodingChoice;
use crate::goose_db::fsst::encode_utf8_fsst_rows;
use crate::goose_db::fsst::FsstTable;
use crate::goose_db::io_error;
use crate::goose_db::schema::TableHll;
use crate::goose_db::skip_index::build_page_dict_masks;
use crate::goose_db::stripe::DistinctCount;
use crate::IoError;

pub(super) fn encode_dict_codes_body(codes: &[u32], out: &mut Vec<u8>) {
    let max_c = codes.iter().copied().max().unwrap_or(0);
    let bw = bit_width_u64(u64::from(max_c));
    out.push(bw);
    if bw > 0 {
        let u64s: Vec<u64> = codes.iter().map(|&c| u64::from(c)).collect();
        pack_u64_lanes(&u64s, bw, out);
    }
}

pub(super) fn encode_utf8_plain_body<'a>(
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

pub(super) fn write_bytes_column<'a>(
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
    let page_dict_masks = dict_entries
        .as_ref()
        .zip(dict_codes.as_ref())
        .and_then(|(dv, codes)| build_page_dict_masks(codes, nulls, page_rows, dv.len()));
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
            page_dict_masks,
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
