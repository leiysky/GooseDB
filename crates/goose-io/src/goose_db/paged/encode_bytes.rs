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
use std::collections::HashSet;
use std::io::Seek;
use std::io::Write;

use exn::Result;
use goose_ir::ScalarValue;
use goose_ir::hash::hash_bytes;
use goose_vector::Bitmap;

use super::DICT_ENTRIES_ZSTD;
use super::MAX_DICT_CARD;
use super::MAX_MINMAX_BYTES;
use super::MAX_PAGE_SUB_BLOCK_BYTES;
use super::MAX_ZSTD_DICT_ENTRY_BYTES;
use super::MINMAX_BYTES_TRUNC_HI;
use super::MINMAX_BYTES_TRUNC_LO;
use super::PageCodec;
use super::PageEncoding;
use super::PagedColumnMeta;
use super::bitpack::bit_width_u64;
use super::bitpack::compress_page;
use super::bitpack::encode_null_header;
use super::bitpack::pack_u64_lanes;
use super::encode::PageSink;
use super::encode::PagedColumnWriteResult;
use super::encode::WriteColOpts;
use super::encode::codec_choice_to_page_codec;
use super::encode::sample_page_ranges;
use super::encode::write_block_span;
use super::encode::zstd_level;
use super::index::PageEntry;
use super::index::PageMinMax;
use super::index::SubBlockEntry;
use super::zstd_dict::ZstdDictBudget;
use super::zstd_dict::ZstdDictPageCompressor;
use super::zstd_dict::train_zstd_dict;
use crate::IoError;
use crate::goose_db::catalog_generated::goose::format as fb;
use crate::goose_db::codec::CodecChoice;
use crate::goose_db::codec::DEFAULT_ZSTD_LEVEL;
use crate::goose_db::encoding::EncodingChoice;
use crate::goose_db::fsst::FsstTable;
use crate::goose_db::fsst::encode_utf8_fsst_rows;
use crate::goose_db::io_error;
use crate::goose_db::schema::TableHll;
use crate::goose_db::skip_index::build_page_dict_masks;
use crate::goose_db::skip_index::build_stripe_bloom;
use crate::goose_db::stripe::DistinctCount;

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

/// Dictionaries up to this many entries are accepted on cardinality alone; larger ones must also
/// shrink the payload (see `dict_pays_off`).
const SMALL_DICT_CARD: usize = 4_096;
/// Fewest repeated values in 4,096 rows for which a stripe dictionary stays worth building. In
/// rows drawn at random from `k` values, about `4,096^2 / (2k)` rows repeat an earlier value, which
/// is 128 even at `k = MAX_DICT_CARD`, so fewer repeats indicate a column far above the dictionary
/// limit.
const MIN_DICT_PREFIX_REPEATS: usize = 32;
/// Rows sampled across a stripe of at least `SPREAD_SAMPLE_MIN_ROWS` rows before a dictionary is
/// abandoned for a unique 4,096-row prefix.
const SPREAD_SAMPLE_ROWS: usize = 4_096;
/// Fewest stripe rows for which a unique prefix is confirmed on rows spread across the stripe. A
/// value may first appear in the prefix and repeat only later, as in sequential or clustered
/// keys; smaller stripes have too few rows after the prefix to repay the dictionary.
const SPREAD_SAMPLE_MIN_ROWS: usize = 32_768;
/// Fewest raw entry bytes for which a dictionary sidecar is compressed.
const MIN_ZSTD_DICT_ENTRY_BYTES: usize = 4 << 10;
/// Fewest rows for which FSST is trained (or four pages, when pages are smaller).
const FSST_MIN_ROWS: usize = 1_024;
/// Fewest sampled plain page bytes for which FSST is trained.
const FSST_MIN_SAMPLE_BYTES: usize = 2 << 10;
/// Sampled row bytes an FSST symbol table is trained from.
const FSST_TRAINING_BYTES: usize = 24 << 10;
/// Sampled pages at least this large on average give per-page Zstd enough history on their own,
/// so no column dictionary is trained. Below it, a trained dictionary is still kept only when it
/// saves at least 8% on held-out pages, so this bound mainly limits training cost.
const ZSTD_DICT_MAX_AVG_PAGE_BYTES: usize = 512 << 10;

/// True when the first `valid_seen` non-null rows of an automatically encoded column already hold
/// too many distinct values (`distinct`) for a dictionary to pay off. Checked once at 512 rows,
/// which catches near-unique values in small stripes, and once at 4,096 rows. In stripes of at
/// least `SPREAD_SAMPLE_MIN_ROWS` rows the 4,096-row result is only a candidate, confirmed by
/// `spread_sample_too_distinct`.
fn dict_prefix_too_distinct(valid_seen: usize, distinct: usize, num_rows: usize) -> bool {
    match valid_seen {
        512 => distinct > 480 && num_rows < 16_384,
        4_096 => {
            (distinct * 4 > valid_seen * 3 && num_rows < SPREAD_SAMPLE_MIN_ROWS)
                || distinct + MIN_DICT_PREFIX_REPEATS > valid_seen
        }
        _ => false,
    }
}

/// True when the non-null rows among `SPREAD_SAMPLE_ROWS` rows spaced evenly across the stripe
/// repeat fewer than `MIN_DICT_PREFIX_REPEATS` values, so values repeating only after a unique
/// prefix still get a dictionary while unique columns are abandoned after reading the sample.
fn spread_sample_too_distinct<'a>(
    num_rows: usize,
    get_row: &impl Fn(usize) -> &'a [u8],
    nulls: Option<&Bitmap>,
) -> bool {
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(SPREAD_SAMPLE_ROWS);
    let mut sampled = 0usize;
    for row in (0..SPREAD_SAMPLE_ROWS).map(|k| k * num_rows / SPREAD_SAMPLE_ROWS) {
        if nulls.is_none_or(|b| b.is_set(row)) {
            sampled += 1;
            seen.insert(get_row(row));
        }
    }
    seen.len() + MIN_DICT_PREFIX_REPEATS > sampled
}

/// True when an automatic dictionary of `entries` values over `valid_rows` non-null rows (of
/// `num_rows` rows whose values total `payload_bytes`) is worth writing: it holds at most one
/// entry per two valid rows, and, beyond `SMALL_DICT_CARD` entries, its `sidecar_bytes` sidecar
/// plus bit-packed codes take at most three quarters of the plain payload.
fn dict_pays_off(
    entries: usize,
    sidecar_bytes: usize,
    valid_rows: usize,
    num_rows: usize,
    payload_bytes: usize,
) -> bool {
    if entries * 2 > valid_rows.max(1) {
        return false;
    }
    if entries <= SMALL_DICT_CARD {
        return true;
    }
    let code_bits = usize::from(bit_width_u64(entries as u64 - 1));
    let code_bytes = (num_rows * code_bits).div_ceil(8);
    (sidecar_bytes + code_bytes) * 4 <= payload_bytes * 3
}

/// Serializes a byte-string dictionary sidecar: `[count: u32]`, then `[len: u32][bytes]` per
/// entry. With a `zstd_level`, entries of `MIN_ZSTD_DICT_ENTRY_BYTES` to
/// `MAX_ZSTD_DICT_ENTRY_BYTES` are stored as `[raw_len: u32][Zstd frame]` after the count, which
/// is flagged with `DICT_ENTRIES_ZSTD`, when that saves at least 15%.
fn encode_dict_sidecar(entries: &[&[u8]], zstd_level: Option<i32>) -> Result<Vec<u8>, IoError> {
    let count = u32::try_from(entries.len())
        .map_err(|_| IoError::overflow("Goose dictionary exceeds u32 entries"))?;
    let raw_len = entries.iter().map(|s| 4 + s.len()).sum::<usize>();
    let mut raw = Vec::with_capacity(4 + raw_len);
    raw.extend_from_slice(&count.to_le_bytes());
    for s in entries {
        let len = u32::try_from(s.len())
            .map_err(|_| IoError::overflow("Goose dictionary entry exceeds 4 GiB"))?;
        raw.extend_from_slice(&len.to_le_bytes());
        raw.extend_from_slice(s);
    }
    let Some(level) = zstd_level
        .filter(|_| (MIN_ZSTD_DICT_ENTRY_BYTES..=MAX_ZSTD_DICT_ENTRY_BYTES).contains(&raw_len))
    else {
        return Ok(raw);
    };
    let frame = compress_page(&raw[4..], PageCodec::Zstd, level, None)?;
    if frame.len() * 100 > raw_len * 85 {
        return Ok(raw);
    }
    let mut packed = Vec::with_capacity(8 + frame.len());
    packed.extend_from_slice(&(count | DICT_ENTRIES_ZSTD).to_le_bytes());
    packed.extend_from_slice(&(raw_len as u32).to_le_bytes());
    packed.extend_from_slice(&frame);
    Ok(packed)
}

/// Page encoding, codec and sidecars chosen for a non-dictionary string column.
struct StringCodecChoice {
    encoding: PageEncoding,
    codec: PageCodec,
    fsst: Option<FsstTable>,
    zstd_dict: Option<Vec<u8>>,
}

impl StringCodecChoice {
    fn plain(codec: PageCodec) -> Self {
        Self {
            encoding: PageEncoding::Plain,
            codec,
            fsst: None,
            zstd_dict: None,
        }
    }
}

/// Encodes rows `start..start + len` as an uncompressed `Plain` page into `buf`.
fn encode_plain_page<'a>(
    start: usize,
    len: usize,
    nulls: Option<&Bitmap>,
    row: &impl Fn(usize) -> Option<&'a [u8]>,
    buf: &mut Vec<u8>,
) {
    buf.clear();
    encode_null_header(len, nulls, start, buf);
    encode_utf8_plain_body(len, |i| row(start + i), buf);
}

/// Chooses the encoding and codec of a non-dictionary string column from its sampled pages.
///
/// An explicit codec is kept on `Plain` pages. Otherwise `Plain` pages use Zstd when it saves at
/// least 15%. For `Utf8`, FSST is preferred over that whenever it is close: uncompressed FSST
/// pages keep random row access and encoded-domain equality and `LIKE` evaluation, and FSST
/// pages under LZ4 keep the same page layout after a fast decompression. When Zstd still wins on
/// pages too small to give it much history, a dictionary trained on the sampled rows primes every
/// page and is kept if it saves at least 8% on held-out pages.
fn choose_string_codec<'a>(
    num_rows: usize,
    get_row: &impl Fn(usize) -> &'a [u8],
    is_utf8: bool,
    nulls: Option<&Bitmap>,
    page_rows: usize,
    sample_ranges: &[(usize, usize)],
    explicit_codec: Option<PageCodec>,
) -> Result<StringCodecChoice, IoError> {
    if let Some(codec) = explicit_codec {
        return Ok(StringCodecChoice::plain(codec));
    }
    let row = |i: usize| nulls.is_none_or(|b| b.is_set(i)).then(|| get_row(i));
    let mut plain_total = 0usize;
    let mut zstd_total = 0usize;
    let mut buf = Vec::with_capacity(32 * 1024);
    for &(st, ln) in sample_ranges {
        encode_plain_page(st, ln, nulls, &row, &mut buf);
        plain_total += buf.len();
        zstd_total += compress_page(&buf, PageCodec::Zstd, DEFAULT_ZSTD_LEVEL, None)?.len();
    }
    let plain_codec = if zstd_total * 100 <= plain_total * 85 {
        PageCodec::Zstd
    } else {
        PageCodec::None
    };

    if is_utf8
        && num_rows >= FSST_MIN_ROWS.min(4 * page_rows)
        && plain_total >= FSST_MIN_SAMPLE_BYTES
    {
        let mut samples: Vec<&[u8]> = Vec::new();
        let mut sample_bytes = 0usize;
        for s in sample_ranges
            .iter()
            .flat_map(|&(st, ln)| (st..st + ln).filter_map(row))
            .filter(|s| !s.is_empty())
        {
            samples.push(s);
            sample_bytes += s.len();
            if sample_bytes >= FSST_TRAINING_BYTES {
                break;
            }
        }
        if let Some(tbl) = FsstTable::train(&samples) {
            let mut fsst_total = 0usize;
            let mut fsst_lz4_total = 0usize;
            for &(st, ln) in sample_ranges {
                buf.clear();
                encode_null_header(ln, nulls, st, &mut buf);
                encode_utf8_fsst_rows(ln, |i| row(st + i), &tbl, &mut buf);
                fsst_total += buf.len();
                let lz4 = compress_page(&buf, PageCodec::Lz4, DEFAULT_ZSTD_LEVEL, None)?;
                fsst_lz4_total += lz4.len().min(buf.len());
            }
            // The symbol table is stored once per chunk; charge the sampled rows their share.
            let sampled_rows: usize = sample_ranges.iter().map(|&(_, ln)| ln).sum();
            let table_share = (tbl.serialize().len() * sampled_rows).div_ceil(num_rows.max(1));
            fsst_total += table_share;
            fsst_lz4_total += table_share;
            let codec =
                if fsst_total * 100 <= plain_total * 82 && fsst_total * 100 <= zstd_total * 130 {
                    Some(PageCodec::None)
                } else if fsst_lz4_total * 100 <= zstd_total * 112
                    && fsst_lz4_total * 100 <= plain_total * 75
                {
                    Some(PageCodec::Lz4)
                } else {
                    None
                };
            if let Some(codec) = codec {
                return Ok(StringCodecChoice {
                    encoding: PageEncoding::Fsst,
                    codec,
                    fsst: Some(tbl),
                    zstd_dict: None,
                });
            }
        }
    }

    if plain_codec == PageCodec::Zstd
        && num_rows >= 2 * page_rows
        && plain_total < ZSTD_DICT_MAX_AVG_PAGE_BYTES * sample_ranges.len()
    {
        let budget = ZstdDictBudget::for_page_bytes(plain_total / sample_ranges.len());
        // Large pages would fill the training sample from the first sampled page alone, so each
        // sampled page contributes an equal share.
        let share = budget.training_bytes / sample_ranges.len();
        let training = sample_ranges.iter().flat_map(|&(st, ln)| {
            let mut taken = 0usize;
            (st..st + ln).filter_map(row).take_while(move |s| {
                taken += s.len();
                taken <= share
            })
        });
        if let Some(dict) = train_zstd_dict(training, budget) {
            // Score the dictionary on pages it was not trained on: the neighbor of each sampled
            // page.
            let num_pages = num_rows.div_ceil(page_rows);
            let sampled: Vec<usize> = sample_ranges
                .iter()
                .map(|&(st, _)| st / page_rows)
                .collect();
            let mut held_out: Vec<usize> = sampled
                .iter()
                .map(|&p| if p + 1 < num_pages { p + 1 } else { p - 1 })
                .filter(|p| !sampled.contains(p))
                .collect();
            held_out.sort_unstable();
            held_out.dedup();
            let mut compressor = ZstdDictPageCompressor::new(DEFAULT_ZSTD_LEVEL, &dict)?;
            let (mut zstd_held_out, mut dict_held_out, mut held_out_rows) = (0usize, 0usize, 0);
            for page in held_out {
                let st = page * page_rows;
                let ln = (num_rows - st).min(page_rows);
                encode_plain_page(st, ln, nulls, &row, &mut buf);
                let zstd = compress_page(&buf, PageCodec::Zstd, DEFAULT_ZSTD_LEVEL, None)?;
                zstd_held_out += zstd.len().min(buf.len());
                dict_held_out += compressor.compress(&buf)?.len().min(buf.len());
                held_out_rows += ln;
            }
            let dict_share = (dict.len() * held_out_rows).div_ceil(num_rows);
            if held_out_rows > 0 && (dict_held_out + dict_share) * 100 < zstd_held_out * 92 {
                return Ok(StringCodecChoice {
                    encoding: PageEncoding::Plain,
                    codec: PageCodec::ZstdDict,
                    fsst: None,
                    zstd_dict: Some(dict),
                });
            }
        }
    }
    Ok(StringCodecChoice::plain(plain_codec))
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
    let mut dict_sidecar: Option<Vec<u8>> = None;
    // An explicitly uncompressed column keeps its dictionary uncompressed too.
    let dict_zstd_level =
        (explicit_codec != Some(PageCodec::None)).then(|| zstd_level(codec_choice));
    let try_dict = matches!(
        encoding_choice,
        EncodingChoice::Auto | EncodingChoice::Dictionary
    ) && num_rows >= 16
        && (!large_values || encoding_choice == EncodingChoice::Dictionary);
    if try_dict {
        let auto = encoding_choice == EncodingChoice::Auto;
        let valid_rows = nulls.map_or(num_rows, Bitmap::count_ones);
        let mut map: HashMap<&'a [u8], u32> = HashMap::with_capacity(256);
        let mut dv: Vec<&'a [u8]> = Vec::with_capacity(256);
        let mut codes = Vec::with_capacity(num_rows);
        let mut fits = true;
        let mut valid_seen = 0usize;
        let mut payload_bytes = 0usize;
        for i in 0..num_rows {
            if nulls.is_none_or(|b| b.is_set(i)) {
                valid_seen += 1;
                let s = get_row(i);
                payload_bytes += s.len();
                let c = if let Some(&id) = map.get(s) {
                    id
                } else {
                    // An automatic dictionary must stay within half the valid rows.
                    if dv.len() >= MAX_DICT_CARD || (auto && (dv.len() + 1) * 2 > valid_rows) {
                        fits = false;
                        break;
                    }
                    let id = dv.len() as u32;
                    dv.push(s);
                    map.insert(s, id);
                    id
                };
                codes.push(c);
                if auto
                    && dict_prefix_too_distinct(valid_seen, dv.len(), num_rows)
                    && (num_rows < SPREAD_SAMPLE_MIN_ROWS
                        || spread_sample_too_distinct(num_rows, &get_row, nulls))
                {
                    fits = false;
                    break;
                }
            } else {
                codes.push(0);
            }
        }
        if fits && !dv.is_empty() {
            let sidecar = encode_dict_sidecar(&dv, dict_zstd_level)?;
            if !auto || dict_pays_off(dv.len(), sidecar.len(), valid_seen, num_rows, payload_bytes)
            {
                dict_entries = Some(dv);
                dict_codes = Some(codes);
                dict_sidecar = Some(sidecar);
            }
        }
    }

    let mut fsst_table: Option<FsstTable> = None;
    let mut zstd_dict: Option<Vec<u8>> = None;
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
        let choice = choose_string_codec(
            num_rows,
            &get_row,
            is_utf8,
            nulls,
            page_rows,
            &sample_ranges,
            explicit_codec,
        )?;
        fsst_table = choice.fsst;
        zstd_dict = choice.zstd_dict;
        (choice.encoding, choice.codec)
    };

    if chosen_enc != PageEncoding::DictBitPack {
        dict_entries = None;
        dict_codes = None;
        dict_sidecar = None;
    }

    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut zstd_dict_pages = zstd_dict
        .as_deref()
        .map(|d| ZstdDictPageCompressor::new(sink.zstd_level, d))
        .transpose()?;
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
                let compressed =
                    compress_page(&raw, chosen_codec, sink.zstd_level, zstd_dict.as_deref())?;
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
        match zstd_dict_pages.as_mut() {
            Some(pages) if page_codec == PageCodec::ZstdDict => {
                pages.push_page(&mut sink, out, &raw, page_enc, len, pnulls, min_max)?;
            }
            _ => sink.push(out, &raw, page_enc, page_codec, len, pnulls, min_max)?,
        }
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
    let bloom_filter = dict_entries
        .as_ref()
        .and_then(|values| build_stripe_bloom(non_null, values.iter().map(|v| hash_bytes(v))));
    let dict_span = dict_sidecar
        .map(|bytes| write_block_span(out, &bytes))
        .transpose()?;
    let fsst_span = if let Some(tbl) = &fsst_table {
        Some(write_block_span(out, &tbl.serialize())?)
    } else {
        None
    };
    let zstd_dict_span = zstd_dict
        .as_deref()
        .map(|d| write_block_span(out, d))
        .transpose()?;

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
            bloom_filter,
            fsst: fsst_span,
            zstd_dict: zstd_dict_span,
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

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::Arc;

    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_vector::Vector;

    use super::super::PageDecodeScratch;
    use super::super::PageIndex;
    use super::super::V2_PAGE_ROWS;
    use super::super::V2PageDecompressor;
    use super::super::V2StripeDecomp;
    use super::super::decode_dict_vector;
    use super::super::decode_v2_page;
    use super::super::eval_v2_page_predicates;
    use super::super::precompute_dict_pred_mask;
    use super::*;
    use crate::adaptive_encoder::EncoderProfile;
    use crate::goose_db::skip_index::pages_with_selected_codes;
    use crate::parquet_decoder::EarlyPredicate;

    struct Written {
        bytes: Vec<u8>,
        result: PagedColumnWriteResult,
        data_type: DataType,
    }

    impl Written {
        fn span(&self, span: &crate::goose_db::stripe::BlockSpan) -> &[u8] {
            let start = span.offset as usize;
            &self.bytes[start..start + span.compressed_len as usize]
        }

        fn pages(&self) -> Vec<PageEntry> {
            let meta = &self.result.meta;
            PageIndex::decode(self.span(&meta.page_index), meta.page_count, meta.data_len)
                .unwrap()
                .pages
        }

        fn dict(&self) -> Option<Arc<Vector>> {
            let span = self.result.meta.dict.as_ref()?;
            Some(decode_dict_vector(self.span(span), &self.data_type, false).unwrap())
        }

        fn fsst(&self) -> Option<FsstTable> {
            let span = self.result.meta.fsst.as_ref()?;
            Some(FsstTable::deserialize(self.span(span)).unwrap())
        }

        /// Decompressed bytes of every page.
        fn raw_pages(&self) -> Vec<(PageEntry, Vec<u8>)> {
            let meta = &self.result.meta;
            let zstd_dict = meta.zstd_dict.as_ref().map(|s| self.span(s));
            let mut decomp = V2PageDecompressor::new(zstd_dict).unwrap();
            let mut ctx = V2StripeDecomp::new();
            self.pages()
                .into_iter()
                .map(|entry| {
                    let start = (meta.data_offset + u64::from(entry.rel_offset)) as usize;
                    let stored = &self.bytes[start..start + entry.compressed_len as usize];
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
                    (entry, raw)
                })
                .collect()
        }

        /// Every row, decoded page by page.
        fn rows(&self) -> Vec<Vec<u8>> {
            let field = Field::new("s", self.data_type.clone(), false);
            let dict = self.dict();
            let fsst = self.fsst();
            let mut scratch = PageDecodeScratch::new();
            let mut rows = Vec::new();
            for (entry, raw) in self.raw_pages() {
                let page = decode_v2_page(
                    &raw,
                    &entry,
                    &field,
                    false,
                    dict.as_ref(),
                    fsst.as_ref(),
                    &mut scratch,
                )
                .unwrap();
                rows.extend((0..page.len()).map(|r| match page.get_scalar(r) {
                    ScalarValue::Utf8(s) => s.into_bytes(),
                    ScalarValue::Binary(b) => b,
                    other => panic!("unexpected {other:?}"),
                }));
            }
            rows
        }

        /// Distinct `(encoding, codec)` pairs of the pages, in first-use order.
        fn page_kinds(&self) -> Vec<(PageEncoding, PageCodec)> {
            let mut kinds = Vec::new();
            for p in self.pages() {
                if !kinds.contains(&(p.encoding, p.codec)) {
                    kinds.push((p.encoding, p.codec));
                }
            }
            kinds
        }
    }

    fn bytes_of<T: AsRef<[u8]>>(rows: &[T]) -> Vec<Vec<u8>> {
        rows.iter().map(|r| r.as_ref().to_vec()).collect()
    }

    fn write_utf8(rows: &[String], page_rows: usize) -> Written {
        write_column(rows, true, page_rows)
    }

    fn write_column<T: AsRef<[u8]>>(rows: &[T], is_utf8: bool, page_rows: usize) -> Written {
        let mut out = Cursor::new(vec![0u8; 16]);
        out.set_position(16);
        let logical_bytes = rows.iter().map(|s| s.as_ref().len() as u64 + 16).sum();
        let result = write_bytes_column(
            &mut out,
            rows.len(),
            |i| rows[i].as_ref(),
            is_utf8,
            None,
            WriteColOpts {
                logical_bytes,
                encoding_choice: EncodingChoice::Auto,
                codec_choice: CodecChoice::Auto,
                profile: EncoderProfile::default(),
                page_rows,
            },
        )
        .unwrap();
        Written {
            bytes: out.into_inner(),
            result,
            data_type: if is_utf8 {
                DataType::Utf8
            } else {
                DataType::Binary
            },
        }
    }

    fn xorshift(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    #[test]
    fn dictionary_heuristics_keep_medium_cardinality_and_reject_unique_prefixes() {
        // A 512-row prefix only rejects near-unique values in small stripes.
        assert!(dict_prefix_too_distinct(512, 481, 8_192));
        assert!(!dict_prefix_too_distinct(512, 481, 65_536));
        assert!(!dict_prefix_too_distinct(512, 300, 8_192));
        // At 4,096 rows: mostly distinct values in a small stripe, or almost no repeats at all.
        assert!(dict_prefix_too_distinct(4_096, 3_100, 16_384));
        assert!(!dict_prefix_too_distinct(4_096, 3_100, 65_536));
        assert!(dict_prefix_too_distinct(4_096, 4_080, 262_144));
        assert!(!dict_prefix_too_distinct(4_096, 3_968, 262_144));
        assert!(!dict_prefix_too_distinct(1_000, 1_000, 8_192));

        // 12,000 entries over 65,536 rows of 15 bytes: 228 KB of entries + 115 KB of codes.
        let sidecar = 4 + 12_000 * 19;
        assert!(dict_pays_off(12_000, sidecar, 65_536, 65_536, 65_536 * 15));
        // The same entries cover too few rows to save bytes, unless the sidecar compresses.
        assert!(!dict_pays_off(12_000, sidecar, 24_000, 24_000, 24_000 * 10));
        assert!(dict_pays_off(
            12_000,
            sidecar / 4,
            24_000,
            24_000,
            24_000 * 10
        ));
        // More than one entry per two rows is never accepted.
        assert!(!dict_pays_off(12_000, 0, 23_999, 65_536, 1 << 30));
        // Small dictionaries are accepted on cardinality alone.
        assert!(dict_pays_off(4_096, sidecar, 8_192, 8_192, 0));
    }

    #[test]
    fn large_dictionary_sidecars_are_compressed_and_validated() {
        // 10,000 clerk names: 190 KB of raw entries.
        let names: Vec<String> = (0..10_000)
            .map(|k| format!("Clerk#{:09}", k * 7 + 1))
            .collect();
        let entries: Vec<&[u8]> = names.iter().map(String::as_bytes).collect();
        let raw = encode_dict_sidecar(&entries, None).unwrap();
        let packed = encode_dict_sidecar(&entries, Some(DEFAULT_ZSTD_LEVEL)).unwrap();
        assert_eq!(raw.len(), 4 + 10_000 * 19);
        assert!(
            packed.len() * 4 < raw.len(),
            "{} of {}",
            packed.len(),
            raw.len()
        );
        let expect: Vec<ScalarValue> = names.iter().cloned().map(ScalarValue::Utf8).collect();
        for bytes in [&raw, &packed] {
            let dict = decode_dict_vector(bytes, &DataType::Utf8, false).unwrap();
            assert_eq!(
                (0..dict.len())
                    .map(|i| dict.get_scalar(i))
                    .collect::<Vec<_>>(),
                expect
            );
        }

        // Small or incompressible dictionaries stay inline.
        assert_eq!(
            encode_dict_sidecar(&entries[..100], Some(DEFAULT_ZSTD_LEVEL)).unwrap(),
            encode_dict_sidecar(&entries[..100], None).unwrap()
        );
        let mut state = 0x7a11_u64;
        let noise: Vec<Vec<u8>> = (0..1_000)
            .map(|_| {
                (0..8)
                    .flat_map(|_| xorshift(&mut state).to_le_bytes())
                    .collect()
            })
            .collect();
        let noise: Vec<&[u8]> = noise.iter().map(Vec::as_slice).collect();
        assert_eq!(
            encode_dict_sidecar(&noise, Some(DEFAULT_ZSTD_LEVEL)).unwrap(),
            encode_dict_sidecar(&noise, None).unwrap()
        );

        // A truncated frame, a wrong or oversized declared length, and a missing length fail.
        let with_raw_len = |len: u32| {
            let mut b = packed.clone();
            b[4..8].copy_from_slice(&len.to_le_bytes());
            b
        };
        let declared = u32::from_le_bytes(packed[4..8].try_into().unwrap());
        for bad in [
            packed[..packed.len() - 9].to_vec(),
            with_raw_len(declared + 1),
            with_raw_len(declared - 1),
            with_raw_len(u32::MAX),
            packed[..6].to_vec(),
        ] {
            let err = decode_dict_vector(&bad, &DataType::Utf8, false)
                .err()
                .unwrap();
            assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
        }

        // A written clerk column stores the compressed sidecar and reads back every row.
        let rows: Vec<String> = (0..65_536)
            .map(|i| names[(i * 37) % 10_000].clone())
            .collect();
        let written = write_utf8(&rows, V2_PAGE_ROWS);
        assert_eq!(
            written.page_kinds(),
            [(PageEncoding::DictBitPack, PageCodec::None)]
        );
        let span = written.result.meta.dict.as_ref().unwrap();
        assert!((span.compressed_len as usize) * 4 < raw.len());
        assert_eq!(written.dict().unwrap().len(), 10_000);
        assert_eq!(written.rows(), bytes_of(&rows));
    }

    #[test]
    fn unique_prefixes_keep_a_dictionary_when_values_repeat_later_in_the_stripe() {
        const ROWS: usize = 131_072;
        const DISTINCT: usize = 40_000;
        // 7,919 is coprime to 40,000, so the first 40,000 rows are distinct and the rest repeat.
        let mid: Vec<String> = (0..ROWS)
            .map(|i| format!("mid-{:08}", (i * 7_919) % DISTINCT))
            .collect();
        let unique: Vec<String> = (0..ROWS)
            .map(|i| format!("{:016x}", (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)))
            .collect();
        // Both 4,096-row prefixes are unique; only the spread sample tells them apart.
        assert!(dict_prefix_too_distinct(4_096, 4_096, ROWS));
        assert!(!spread_sample_too_distinct(
            ROWS,
            &|i| mid[i].as_bytes(),
            None
        ));
        assert!(spread_sample_too_distinct(
            ROWS,
            &|i| unique[i].as_bytes(),
            None
        ));

        let written = write_utf8(&mid, V2_PAGE_ROWS);
        assert_eq!(
            written.page_kinds(),
            [(PageEncoding::DictBitPack, PageCodec::None)]
        );
        assert_eq!(
            written.result.distinct_count,
            Some(DistinctCount::Exact(DISTINCT as u64))
        );
        assert_eq!(written.rows(), bytes_of(&mid));

        let written = write_utf8(&unique, V2_PAGE_ROWS);
        assert!(written.result.meta.dict.is_none());
        assert_eq!(written.rows(), bytes_of(&unique));
    }

    #[test]
    fn medium_cardinality_strings_use_a_dictionary_with_bucketed_page_masks() {
        const ROWS: usize = 65_536;
        const DISTINCT: usize = 12_000;
        let value = |k: usize| format!("Part#{k:06}|LG BOX|Brand#{}", k % 55);
        // Every value at least five times, in random order.
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut shuffled: Vec<String> = (0..ROWS).map(|i| value(i % DISTINCT)).collect();
        for i in (1..ROWS).rev() {
            shuffled.swap(i, (xorshift(&mut state) % (i as u64 + 1)) as usize);
        }
        // Each value in one run of five or six adjacent rows.
        let clustered: Vec<String> = (0..ROWS).map(|i| value(i * DISTINCT / ROWS)).collect();

        for rows in [&shuffled, &clustered] {
            let written = write_utf8(rows, V2_PAGE_ROWS);
            assert_eq!(
                written.page_kinds(),
                [(PageEncoding::DictBitPack, PageCodec::None)]
            );
            let dict = written.dict().unwrap();
            assert_eq!(dict.len(), DISTINCT);
            assert_eq!(
                written.result.distinct_count,
                Some(DistinctCount::Exact(DISTINCT as u64))
            );
            assert_eq!(written.rows(), bytes_of(rows));
            // 16 pages need two bitmap bytes per row, so 12,000 codes share 2,048 buckets.
            let masks = written.result.meta.page_dict_masks.clone().unwrap();
            assert_eq!(masks.len(), 2_048 * 2);
        }

        // In clustered data the bucketed bitmap skips most pages for an equality predicate and
        // never skips a page holding the value.
        let written = write_utf8(&clustered, V2_PAGE_ROWS);
        let dict = written.dict().unwrap();
        let masks = written.result.meta.page_dict_masks.clone().unwrap();
        for k in (0..DISTINCT).step_by(331) {
            let target = value(k);
            let pred = EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Utf8(target.clone()),
            };
            let selected = precompute_dict_pred_mask(&dict, &[pred]).unwrap().unwrap();
            let pages = pages_with_selected_codes(&masks, &selected, 16).unwrap();
            for (row, s) in clustered.iter().enumerate() {
                if *s == target {
                    assert!(pages[row / V2_PAGE_ROWS], "{target} row {row}");
                }
            }
            let read = pages.iter().filter(|&&p| p).count();
            assert!(read <= 8, "{target} reads {read} of 16 pages");
        }
    }

    #[test]
    fn near_unique_strings_skip_the_dictionary() {
        for rows in [8_192usize, 65_536] {
            let values: Vec<String> = (0..rows)
                .map(|i| format!("{:016x}", (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)))
                .collect();
            let written = write_utf8(&values, V2_PAGE_ROWS);
            assert!(written.result.meta.dict.is_none(), "{rows}");
            assert!(written.result.meta.page_dict_masks.is_none(), "{rows}");
            assert_eq!(written.rows(), bytes_of(&values));
        }
    }

    #[test]
    fn compressible_patterned_strings_choose_fsst_with_encoded_domain_predicates() {
        const WORDS: [&str; 32] = [
            "furious", "careful", "quickly", "blithe", "regular", "express", "pending", "final",
            "ironic", "special", "deposit", "package", "request", "account", "even", "silent",
            "bold", "unusual", "slyly", "fluffy", "ruthless", "idle", "busy", "daring", "AIR",
            "RAIL", "SHIP", "TRUCK", "MAIL", "FOB", "BUILDING", "MACHINE",
        ];
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let rows: Vec<String> = (0..16_384usize)
            .map(|i| {
                let mut row = format!("Customer#{:09}", i * 7);
                for _ in 0..6 {
                    row.push('|');
                    row.push_str(WORDS[(xorshift(&mut state) % 32) as usize]);
                }
                row
            })
            .collect();

        // Zstd shrinks the sampled pages more than 3.125x, which used to rule out FSST.
        let (mut plain, mut zstd) = (0usize, 0usize);
        for (st, ln) in sample_page_ranges(rows.len(), V2_PAGE_ROWS) {
            let mut buf = Vec::new();
            encode_plain_page(st, ln, None, &|i| Some(rows[i].as_bytes()), &mut buf);
            plain += buf.len();
            zstd += compress_page(&buf, PageCodec::Zstd, DEFAULT_ZSTD_LEVEL, None)
                .unwrap()
                .len();
        }
        assert!(zstd * 100 < plain * 32, "zstd {zstd} of plain {plain}");

        let written = write_utf8(&rows, V2_PAGE_ROWS);
        assert_eq!(
            written.page_kinds(),
            [(PageEncoding::Fsst, PageCodec::None)]
        );
        assert_eq!(written.rows(), bytes_of(&rows));

        let field = Field::new("s", DataType::Utf8, false);
        let tbl = written.fsst().unwrap();
        let mut scratch = PageDecodeScratch::new();
        let target = rows[5_000].clone();
        let preds = [
            (
                EarlyPredicate::Like("Customer#0001%".into()),
                "Customer#0001",
            ),
            (
                EarlyPredicate::Cmp {
                    op: BinaryOp::Eq,
                    lit: ScalarValue::Utf8(target.clone()),
                },
                target.as_str(),
            ),
        ];
        for (pred, needle) in &preds {
            let mut matched = Vec::new();
            for (page, (entry, raw)) in written.raw_pages().into_iter().enumerate() {
                let (sel, _) = eval_v2_page_predicates(
                    &raw,
                    &entry,
                    &field,
                    false,
                    None,
                    None,
                    Some(&tbl),
                    std::slice::from_ref(pred),
                    None,
                    false,
                    &mut scratch,
                )
                .unwrap();
                let base = page * V2_PAGE_ROWS;
                matched.extend(
                    (0..entry.num_rows as usize)
                        .filter(|&r| sel.is_selected(r))
                        .map(|r| base + r),
                );
            }
            let expected: Vec<usize> = (0..rows.len())
                .filter(|&i| match pred {
                    EarlyPredicate::Like(_) => rows[i].starts_with(needle),
                    _ => rows[i] == *needle,
                })
                .collect();
            assert!(!expected.is_empty());
            assert_eq!(matched, expected, "{pred:?}");
        }
    }

    #[test]
    fn small_structured_pages_train_a_zstd_dictionary() {
        // Binary records: one of 16 random 96-byte templates, eight random bytes and a sequence
        // number. Each 64-row page alone spends most of its Zstd output on the templates' first
        // copies.
        let mut state = 0x1234_5678_9abc_def1u64;
        let templates: Vec<Vec<u8>> = (0..16)
            .map(|_| {
                (0..12)
                    .flat_map(|_| xorshift(&mut state).to_le_bytes())
                    .collect()
            })
            .collect();
        let rows: Vec<Vec<u8>> = (0..4_096u32)
            .map(|i| {
                let r = xorshift(&mut state);
                let mut row = vec![0x0a, 0x60];
                row.extend_from_slice(&templates[(r % 16) as usize]);
                row.extend_from_slice(&xorshift(&mut state).to_le_bytes());
                row.extend_from_slice(&i.to_le_bytes());
                row
            })
            .collect();
        let page_rows = 64;
        let written = write_column(&rows, false, page_rows);
        let meta = &written.result.meta;
        assert!(meta.zstd_dict.is_some());
        assert!(meta.fsst.is_none() && meta.dict.is_none());
        let kinds = written.page_kinds();
        assert!(kinds.contains(&(PageEncoding::Plain, PageCodec::ZstdDict)));
        assert!(kinds.iter().all(|&(e, c)| e == PageEncoding::Plain
            && matches!(c, PageCodec::ZstdDict | PageCodec::None)));
        assert_eq!(written.rows(), rows);

        // The pages and their dictionary are smaller than per-page Zstd of the same rows.
        let mut zstd_bytes = 0usize;
        let mut buf = Vec::new();
        for st in (0..rows.len()).step_by(page_rows) {
            let ln = (rows.len() - st).min(page_rows);
            encode_plain_page(st, ln, None, &|i| Some(rows[i].as_slice()), &mut buf);
            zstd_bytes += compress_page(&buf, PageCodec::Zstd, DEFAULT_ZSTD_LEVEL, None)
                .unwrap()
                .len();
        }
        let dict_len = u64::from(meta.zstd_dict.as_ref().unwrap().compressed_len);
        assert!(
            meta.data_len + dict_len < zstd_bytes as u64,
            "{} + {dict_len} vs {zstd_bytes}",
            meta.data_len
        );

        // Pages cannot be read without the column dictionary.
        let entry = written
            .pages()
            .into_iter()
            .find(|p| p.codec == PageCodec::ZstdDict)
            .unwrap();
        let start = (meta.data_offset + u64::from(entry.rel_offset)) as usize;
        let stored = &written.bytes[start..start + entry.compressed_len as usize];
        let err = V2PageDecompressor::new(None)
            .unwrap()
            .decompress(
                stored,
                entry.uncompressed_len as usize,
                entry.codec,
                &mut V2StripeDecomp::new(),
            )
            .err()
            .unwrap();
        assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
    }

    #[test]
    fn url_log_pages_train_a_column_dictionary_when_it_beats_per_page_zstd() {
        // About 80-byte request lines: 24 hosts and 1,000 paths of random letters, with a random
        // id per row. Each 4,096-row page (330 KB) pays Zstd for the first copy of most paths.
        let mut state = 0x0001_u64;
        let word = |state: &mut u64, len: usize| -> String {
            (0..len)
                .map(|_| char::from(b'a' + (xorshift(state) % 26) as u8))
                .collect()
        };
        let hosts: Vec<String> = (0..24)
            .map(|_| {
                format!(
                    "{}.{}.example.com",
                    word(&mut state, 6),
                    word(&mut state, 4)
                )
            })
            .collect();
        let paths: Vec<String> = (0..1_000)
            .map(|_| {
                let (a, b, c) = (
                    word(&mut state, 5),
                    word(&mut state, 8),
                    word(&mut state, 6),
                );
                format!("/{a}/{b}/{c}")
            })
            .collect();
        const METHODS: [&str; 4] = ["GET", "GET", "POST", "PUT"];
        const STATUS: [u16; 5] = [200, 200, 200, 304, 404];
        let rows: Vec<String> = (0..16 * V2_PAGE_ROWS)
            .map(|_| {
                let r = xorshift(&mut state);
                format!(
                    "{} https://{}{}?id={:x}&p={} {}",
                    METHODS[(r % 4) as usize],
                    hosts[((r >> 8) % 24) as usize],
                    paths[((r >> 16) % 1_000) as usize],
                    xorshift(&mut state) as u32,
                    (r >> 40) % 50,
                    STATUS[((r >> 50) % 5) as usize],
                )
            })
            .collect();

        let written = write_utf8(&rows, V2_PAGE_ROWS);
        let meta = &written.result.meta;
        assert!(meta.fsst.is_none() && meta.dict.is_none());
        assert!(
            written
                .page_kinds()
                .contains(&(PageEncoding::Plain, PageCodec::ZstdDict))
        );
        assert_eq!(written.rows(), bytes_of(&rows));

        // The pages and their dictionary take under 95% of per-page Zstd of the same rows.
        let mut zstd_bytes = 0usize;
        let mut buf = Vec::new();
        for st in (0..rows.len()).step_by(V2_PAGE_ROWS) {
            encode_plain_page(
                st,
                V2_PAGE_ROWS,
                None,
                &|i| Some(rows[i].as_bytes()),
                &mut buf,
            );
            zstd_bytes += compress_page(&buf, PageCodec::Zstd, DEFAULT_ZSTD_LEVEL, None)
                .unwrap()
                .len();
        }
        let dict_len = u64::from(meta.zstd_dict.as_ref().unwrap().compressed_len);
        assert!(
            (meta.data_len + dict_len) * 100 < zstd_bytes as u64 * 95,
            "{} + {dict_len} vs {zstd_bytes}",
            meta.data_len
        );
    }

    #[test]
    fn large_pages_keep_per_page_zstd() {
        // 4,096-row pages of these records give Zstd enough history on their own, so a trained
        // column dictionary does not save enough on held-out pages to be kept.
        let mut state = 0x0bad_5eed_u64;
        let templates: Vec<Vec<u8>> = (0..16)
            .map(|_| {
                (0..12)
                    .flat_map(|_| xorshift(&mut state).to_le_bytes())
                    .collect()
            })
            .collect();
        let rows: Vec<Vec<u8>> = (0..16_384u32)
            .map(|i| {
                let mut row = templates[(xorshift(&mut state) % 16) as usize].clone();
                row.extend_from_slice(&xorshift(&mut state).to_le_bytes());
                row.extend_from_slice(&i.to_le_bytes());
                row
            })
            .collect();
        let written = write_column(&rows, false, V2_PAGE_ROWS);
        assert!(written.result.meta.zstd_dict.is_none());
        assert_eq!(
            written.page_kinds(),
            [(PageEncoding::Plain, PageCodec::Zstd)]
        );
        assert_eq!(written.rows(), rows);
    }
}
