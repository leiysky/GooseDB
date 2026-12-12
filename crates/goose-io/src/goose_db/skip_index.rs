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

//! Optional advisory skip indexes referenced from the `StripeBatch` catalog metadata.
//!
//! - Page-level dictionary inverted bitmaps map each dictionary code of a `DictBitPack` column
//!   chunk to the set of pages that contain it, so an equality or `IN` predicate reads only the
//!   pages holding a matching code. A dictionary too large for one bitmap row per code maps each
//!   code to row `code & (buckets - 1)` of a power-of-two bucket count instead; a bucket row is the
//!   union of its codes' pages, so it can only over-select pages. A reader tells the two layouts
//!   apart by the bitmap length alone. The bitmaps are at most a few KiB per chunk and live in the
//!   data area after their stripe's Bloom filters; the catalog keeps only a checksummed span per
//!   chunk, so opening a file, counting rows or scanning without a NULL-rejecting predicate on a
//!   dictionary column reads none of their bytes.
//! - Stripe-level Split-Block Bloom Filters over the non-null values of a selective column let
//!   planning skip a whole stripe when every probed literal misses. The filters live in the data
//!   area after their stripe's column chunks, and the catalog keeps only a checksummed span per
//!   chunk, so opening a file or planning a scan without equality or `IN` predicates reads none of
//!   their bytes.
//!
//! Both are advisory: readers that predate them read files identically, and a reader that finds an
//! entry whose size or checksum does not match falls back to reading every page or stripe.

use std::collections::HashSet;

use bytes::Bytes;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::hash::hash_bytes;
use goose_vector::Bitmap;
use goose_vector::FlatVector;

use crate::parquet_decoder::EarlyPredicate;

/// Largest dictionary that receives a page-level inverted bitmap.
pub(super) const MAX_PAGE_DICT_MASK_CODES: usize = 4_096;
/// Upper bound on one column chunk's page-level dictionary bitmap, which keeps the read that a
/// filtered scan adds for it small. Readers treat a longer span as absent.
pub(super) const MAX_PAGE_DICT_MASK_BYTES: usize = 4 << 10;
/// Fewest bucket rows a bucketed page-level bitmap has. With fewer, each row unions so many codes
/// that it rarely skips a page, so no bitmap is written.
const MIN_PAGE_DICT_MASK_BUCKETS: usize = 64;

const BLOOM_VERSION: u8 = 1;
const BLOOM_HASH_XXH3_64: u8 = 1;
const BLOOM_HEADER_BYTES: usize = 8;
const BLOOM_WORDS_PER_BLOCK: usize = 8;
const BLOOM_BLOCK_BYTES: usize = BLOOM_WORDS_PER_BLOCK * 4;
const BLOOM_BLOCK_BITS: usize = BLOOM_BLOCK_BYTES * 8;
/// Sizing target for a new filter.
const BLOOM_BITS_PER_KEY: usize = 10;
/// A filter that would fall below this density after hitting `MAX_BLOOM_BLOCKS` is not written.
const BLOOM_MIN_BITS_PER_KEY: usize = 8;
/// 256 KiB of filter blocks per column chunk.
const MAX_BLOOM_BLOCKS: usize = 8_192;
const MAX_BLOOM_KEYS: usize = MAX_BLOOM_BLOCKS * BLOOM_BLOCK_BITS / BLOOM_MIN_BITS_PER_KEY;
/// Largest encoded filter: the header and `MAX_BLOOM_BLOCKS` blocks.
pub(super) const MAX_BLOOM_FILTER_BYTES: usize =
    BLOOM_HEADER_BYTES + MAX_BLOOM_BLOCKS * BLOOM_BLOCK_BYTES;
/// Smaller chunks are cheap to scan and their zone maps are already tight.
const MIN_BLOOM_VALUES: usize = 1_024;
/// Smaller dictionaries already provide a cheap exact membership test.
const MIN_BLOOM_DICT_KEYS: usize = 32;
/// `IN` lists longer than this are not probed.
const MAX_BLOOM_PROBES: usize = 64;
/// Odd multipliers that pick one bit in each 32-bit word of a block.
const BLOOM_SALT: [u32; BLOOM_WORDS_PER_BLOCK] = [
    0x47b6_137b,
    0x4497_4d91,
    0x8824_ad5b,
    0xa2b7_289d,
    0x7054_95c7,
    0x2df1_424b,
    0x9efc_4947,
    0x5c6b_fb31,
];

/// Number of bitmap rows for a dictionary of `dict_len` codes over pages of `stride` bitmap bytes:
/// one row per code when that fits the size bounds, otherwise the largest power-of-two bucket
/// count that does, or `None` when that leaves fewer than `MIN_PAGE_DICT_MASK_BUCKETS` buckets.
fn page_dict_mask_rows(dict_len: usize, stride: usize) -> Option<usize> {
    if dict_len <= MAX_PAGE_DICT_MASK_CODES
        && dict_len.checked_mul(stride)? <= MAX_PAGE_DICT_MASK_BYTES
    {
        return Some(dict_len);
    }
    let fit = MAX_PAGE_DICT_MASK_CODES.min(MAX_PAGE_DICT_MASK_BYTES / stride);
    let buckets = 1usize << fit.checked_ilog2()?;
    (buckets >= MIN_PAGE_DICT_MASK_BUCKETS && buckets < dict_len).then_some(buckets)
}

/// Bitmap row that holds `code` when the bitmap has `rows` rows for `dict_len` codes.
#[inline]
fn page_dict_mask_row(code: usize, rows: usize, dict_len: usize) -> usize {
    if rows == dict_len {
        code
    } else {
        code & (rows - 1)
    }
}

/// Builds the code-major page bitmap for a dictionary-encoded column chunk, bucketing codes when
/// the dictionary is too large for one row per code. Returns `None` when the chunk has one page,
/// its dictionary is empty, a code is out of range, or even the bucketed bitmap would be too
/// coarse to skip pages.
pub(super) fn build_page_dict_masks(
    codes: &[u32],
    nulls: Option<&Bitmap>,
    page_rows: usize,
    dict_len: usize,
) -> Option<Bytes> {
    let page_rows = page_rows.max(1);
    let num_pages = codes.len().div_ceil(page_rows);
    if num_pages < 2 || dict_len == 0 {
        return None;
    }
    let stride = num_pages.div_ceil(8);
    let rows = page_dict_mask_rows(dict_len, stride)?;
    let mut out = vec![0u8; rows * stride];
    for (row, &code) in codes.iter().enumerate() {
        if nulls.is_some_and(|b| !b.is_set(row)) {
            continue;
        }
        let code = code as usize;
        if code >= dict_len {
            return None;
        }
        let page = row / page_rows;
        out[page_dict_mask_row(code, rows, dict_len) * stride + page / 8] |= 1 << (page % 8);
    }
    Some(Bytes::from(out))
}

/// Returns, per page, whether the page may hold any dictionary code selected by `dict_mask`.
/// Returns `None` when the bitmap length is neither `dict_mask.len() * ceil(num_pages / 8)` nor a
/// bucketed layout: a power-of-two count of at least `MIN_PAGE_DICT_MASK_BUCKETS` rows that is
/// smaller than the dictionary.
pub(super) fn pages_with_selected_codes(
    masks: &[u8],
    dict_mask: &[bool],
    num_pages: usize,
) -> Option<Vec<bool>> {
    let stride = num_pages.div_ceil(8);
    if stride == 0 || !masks.len().is_multiple_of(stride) {
        return None;
    }
    let rows = masks.len() / stride;
    let dict_len = dict_mask.len();
    if rows != dict_len
        && !(rows >= MIN_PAGE_DICT_MASK_BUCKETS && rows.is_power_of_two() && rows < dict_len)
    {
        return None;
    }
    let mut union = vec![0u8; stride];
    for (code, _) in dict_mask
        .iter()
        .enumerate()
        .filter(|&(_, &selected)| selected)
    {
        let start = page_dict_mask_row(code, rows, dict_len) * stride;
        for (acc, &bits) in union.iter_mut().zip(&masks[start..start + stride]) {
            *acc |= bits;
        }
    }
    Some(
        (0..num_pages)
            .map(|p| union[p / 8] & (1 << (p % 8)) != 0)
            .collect(),
    )
}

/// True when every predicate is false for a NULL value, so a NULL row can never be selected.
pub(super) fn predicates_reject_nulls(preds: &[EarlyPredicate]) -> bool {
    !preds.is_empty()
        && preds.iter().all(|p| match p {
            EarlyPredicate::IsNull => false,
            EarlyPredicate::Cmp { op, .. } => op.is_comparison(),
            EarlyPredicate::IsNotNull
            | EarlyPredicate::Runtime(_)
            | EarlyPredicate::Between { .. }
            | EarlyPredicate::InSet(_)
            | EarlyPredicate::Like(_)
            | EarlyPredicate::NotLike(_) => true,
        })
}

#[inline]
fn bloom_block_index(hash: u64, num_blocks: usize) -> usize {
    (((hash >> 32) * num_blocks as u64) >> 32) as usize
}

#[inline]
fn bloom_word_bits(hash: u64) -> [u32; BLOOM_WORDS_PER_BLOCK] {
    let key = hash as u32;
    BLOOM_SALT.map(|salt| 1u32 << (key.wrapping_mul(salt) >> 27))
}

fn bloom_supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int32
            | DataType::Date32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Decimal(..)
            | DataType::Utf8
            | DataType::Binary
    )
}

/// Hashes the non-null value at `row` in its canonical byte form: little-endian `i64` (`Int32`
/// and `Date32` values widened to their physical `Int64` storage), `u64` or `i128` (decimal
/// mantissa), or the raw UTF-8/binary bytes.
fn hash_row(data_type: &DataType, flat: &FlatVector, row: usize) -> Option<u64> {
    Some(match (data_type, flat) {
        (DataType::Int32, FlatVector::Int32 { values, .. })
        | (DataType::Date32, FlatVector::Date32 { values, .. }) => {
            hash_bytes(&i64::from(values.as_slice()[row]).to_le_bytes())
        }
        (DataType::Int64, FlatVector::Int64 { values, .. }) => {
            hash_bytes(&values.as_slice()[row].to_le_bytes())
        }
        (DataType::UInt64, FlatVector::UInt64 { values, .. }) => {
            hash_bytes(&values.as_slice()[row].to_le_bytes())
        }
        (DataType::Decimal(..), FlatVector::Decimal128 { values, .. }) => {
            hash_bytes(&values.as_slice()[row].to_le_bytes())
        }
        (DataType::Utf8, FlatVector::Utf8 { views, buffers, .. }) => {
            hash_bytes(views.as_slice()[row].as_bytes(buffers))
        }
        (DataType::Binary, FlatVector::Binary { views, buffers, .. }) => {
            hash_bytes(views.as_slice()[row].0.as_bytes(buffers))
        }
        _ => return None,
    })
}

/// Hashes a predicate literal exactly as [`hash_row`] hashes an equal column value, or returns
/// `None` when the literal cannot be represented losslessly in the column type.
fn hash_literal(data_type: &DataType, lit: &ScalarValue) -> Option<u64> {
    if lit.is_null() {
        return None;
    }
    let owned;
    let value = if lit.data_type() == *data_type {
        lit
    } else {
        owned = lit.cast_to(data_type).ok()?;
        if !owned.sql_partial_cmp(lit)?.is_eq() {
            return None;
        }
        &owned
    };
    Some(match (data_type, value) {
        (DataType::Int32, ScalarValue::Int32(v)) | (DataType::Date32, ScalarValue::Date32(v)) => {
            hash_bytes(&i64::from(*v).to_le_bytes())
        }
        (DataType::Int64, ScalarValue::Int64(v)) => hash_bytes(&v.to_le_bytes()),
        (DataType::UInt64, ScalarValue::UInt64(v)) => hash_bytes(&v.to_le_bytes()),
        (DataType::Decimal(..), ScalarValue::Decimal128(v, ..)) => hash_bytes(&v.to_le_bytes()),
        (DataType::Utf8, ScalarValue::Utf8(s)) => hash_bytes(s.as_bytes()),
        (DataType::Binary, ScalarValue::Binary(b)) => hash_bytes(b),
        _ => return None,
    })
}

/// Builds a stripe Bloom filter for a non-dictionary column chunk of a supported type when it has
/// at least `MIN_BLOOM_VALUES` non-null values and few enough distinct values to keep
/// `BLOOM_MIN_BITS_PER_KEY` within `MAX_BLOOM_BLOCKS`.
pub(super) fn build_flat_bloom(
    data_type: &DataType,
    flat: &FlatVector,
    nulls: Option<&Bitmap>,
) -> Option<Bytes> {
    if !bloom_supported(data_type) {
        return None;
    }
    let rows = flat.len();
    let non_null = nulls.map_or(rows, Bitmap::count_ones);
    if non_null < MIN_BLOOM_VALUES {
        return None;
    }
    let mut hashes = HashSet::with_capacity(non_null.min(MAX_BLOOM_KEYS + 1));
    for row in 0..rows {
        if nulls.is_some_and(|b| !b.is_set(row)) {
            continue;
        }
        hashes.insert(hash_row(data_type, flat, row)?);
        if hashes.len() > MAX_BLOOM_KEYS {
            return None;
        }
    }
    if hashes.len() < 2 {
        return None;
    }
    Some(encode_bloom(hashes.into_iter()))
}

/// Distinct dictionary entries are already deduplicated. Hash them directly into the blocks.
pub(super) fn build_stripe_bloom(
    non_null: u64,
    hashes: impl ExactSizeIterator<Item = u64>,
) -> Option<Bytes> {
    (non_null >= MIN_BLOOM_VALUES as u64
        && (MIN_BLOOM_DICT_KEYS..=MAX_BLOOM_KEYS).contains(&hashes.len()))
    .then(|| encode_bloom(hashes))
}

fn encode_bloom(hashes: impl ExactSizeIterator<Item = u64>) -> Bytes {
    let num_blocks = (hashes.len() * BLOOM_BITS_PER_KEY)
        .div_ceil(BLOOM_BLOCK_BITS)
        .clamp(1, MAX_BLOOM_BLOCKS);
    let mut blocks = vec![[0u32; BLOOM_WORDS_PER_BLOCK]; num_blocks];
    for hash in hashes {
        let block = &mut blocks[bloom_block_index(hash, num_blocks)];
        for (word, bit) in block.iter_mut().zip(bloom_word_bits(hash)) {
            *word |= bit;
        }
    }
    let mut out = Vec::with_capacity(BLOOM_HEADER_BYTES + num_blocks * BLOOM_BLOCK_BYTES);
    out.extend_from_slice(&[BLOOM_VERSION, BLOOM_HASH_XXH3_64, 0, 0]);
    out.extend_from_slice(&(num_blocks as u32).to_le_bytes());
    for word in blocks.iter().flatten() {
        out.extend_from_slice(&word.to_le_bytes());
    }
    Bytes::from(out)
}

/// Returns `Some(false)` only when `hash` is definitely absent; `None` for an unrecognized or
/// malformed filter.
fn bloom_may_contain(filter: &[u8], hash: u64) -> Option<bool> {
    let (header, body) = filter.split_first_chunk::<BLOOM_HEADER_BYTES>()?;
    if header[0] != BLOOM_VERSION || header[1] != BLOOM_HASH_XXH3_64 {
        return None;
    }
    let num_blocks = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
    if num_blocks == 0
        || num_blocks > MAX_BLOOM_BLOCKS
        || body.len() != num_blocks * BLOOM_BLOCK_BYTES
    {
        return None;
    }
    let start = bloom_block_index(hash, num_blocks) * BLOOM_BLOCK_BYTES;
    let block = &body[start..start + BLOOM_BLOCK_BYTES];
    let (words, _) = block.as_chunks::<4>();
    Some(
        words
            .iter()
            .zip(bloom_word_bits(hash))
            .all(|(word, bit)| u32::from_le_bytes(*word) & bit != 0),
    )
}

/// Literals of an equality or bounded `IN` conjunct a Bloom filter can probe.
fn probed_literals(pred: &EarlyPredicate) -> Option<&[ScalarValue]> {
    match pred {
        EarlyPredicate::Cmp {
            op: BinaryOp::Eq,
            lit,
        } => Some(std::slice::from_ref(lit)),
        EarlyPredicate::InSet(values) if (1..=MAX_BLOOM_PROBES).contains(&values.len()) => {
            Some(values.as_slice())
        }
        _ => None,
    }
}

/// True when a filter of a `data_type` column could prune a stripe for `preds`: the type is
/// supported, no predicate can select NULL rows, and some conjunct is an equality or a bounded
/// `IN` list. Planning reads a stripe's filter only when this holds.
pub(super) fn bloom_can_prune(data_type: &DataType, preds: &[EarlyPredicate]) -> bool {
    bloom_supported(data_type)
        && predicates_reject_nulls(preds)
        && preds.iter().any(|pred| probed_literals(pred).is_some())
}

/// True when some conjunct is an equality or `IN` list whose every literal is definitely absent
/// from the stripe. Never prunes when a predicate can select NULL rows, the type is unsupported,
/// a literal does not convert exactly, or the filter is malformed.
pub(super) fn bloom_excludes(
    filter: &[u8],
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    if !bloom_can_prune(data_type, preds) {
        return false;
    }
    preds.iter().filter_map(probed_literals).any(|values| {
        values.iter().all(|v| {
            hash_literal(data_type, v).and_then(|h| bloom_may_contain(filter, h)) == Some(false)
        })
    })
}

#[cfg(test)]
mod tests {
    use goose_vector::Vector;

    use super::*;

    fn flat_of(data_type: &DataType, values: &[ScalarValue]) -> FlatVector {
        Vector::from_scalars(data_type, values).unwrap().to_flat()
    }

    fn eq(lit: ScalarValue) -> Vec<EarlyPredicate> {
        vec![EarlyPredicate::Cmp {
            op: BinaryOp::Eq,
            lit,
        }]
    }

    #[test]
    fn page_dict_masks_mark_pages_per_code_and_skip_null_rows() {
        // 3 pages of 4 rows; code 2 only in page 1; row 0 is NULL with placeholder code 1.
        let codes = [1, 0, 0, 0, 0, 2, 0, 0, 1, 1, 1, 1];
        let nulls = Bitmap::from_bools(&(0..12).map(|i| i != 0).collect::<Vec<_>>());
        let masks = build_page_dict_masks(&codes, Some(&nulls), 4, 3).unwrap();
        assert_eq!(masks.as_ref(), &[0b011, 0b100, 0b010]);
        let pages = pages_with_selected_codes(&masks, &[false, false, true], 3).unwrap();
        assert_eq!(pages, vec![false, true, false]);
        let pages = pages_with_selected_codes(&masks, &[false, true, false], 3).unwrap();
        assert_eq!(pages, vec![false, false, true]);

        // One page, empty, or out-of-range dictionaries produce no bitmap.
        assert!(build_page_dict_masks(&codes, None, 16, 3).is_none());
        assert!(build_page_dict_masks(&codes, None, 4, 0).is_none());
        assert!(build_page_dict_masks(&codes, None, 4, 2).is_none());

        // Lengths that disagree with the dictionary or page count are rejected.
        assert!(pages_with_selected_codes(&masks, &[true, true], 3).is_none());
        assert!(pages_with_selected_codes(&masks[..2], &[true, true, true], 3).is_none());
        assert!(pages_with_selected_codes(&masks, &[true, true, true], 9).is_none());
        assert!(pages_with_selected_codes(&masks, &[true, true, true], 0).is_none());
    }

    #[test]
    fn bucketed_page_dict_masks_over_select_without_false_negatives() {
        // 8 pages of 1,000 rows over 6,000 codes: row `r` holds code `r % 6,000`, so code `c`
        // sits in page `c / 1,000` and, for `c < 2,000`, also in page `6 + c / 1,000`.
        let (page_rows, dict_len) = (1_000, 6_000);
        let codes: Vec<u32> = (0..8_000u32).map(|r| r % 6_000).collect();
        let masks = build_page_dict_masks(&codes, None, page_rows, dict_len).unwrap();
        // One bitmap byte per bucket; 4,096 buckets is the largest power of two within the bound.
        assert_eq!(masks.len(), MAX_PAGE_DICT_MASK_CODES);
        let true_pages = |code: usize| -> Vec<usize> {
            let mut pages = vec![code / 1_000];
            if code < 2_000 {
                pages.push(6 + code / 1_000);
            }
            pages
        };
        let select = |selected: &[usize]| -> Vec<bool> {
            let mut mask = vec![false; dict_len];
            for &c in selected {
                mask[c] = true;
            }
            mask
        };
        for code in (0..dict_len).step_by(97) {
            let pages = pages_with_selected_codes(&masks, &select(&[code]), 8).unwrap();
            for p in true_pages(code) {
                assert!(pages[p], "code {code} page {p}");
            }
            // Each bucket holds at most two codes, so at most four of eight pages are read.
            assert!(pages.iter().filter(|&&p| p).count() <= 4, "code {code}");
        }
        // Code 10 shares bucket 10 with code 4,106 (page 4).
        let pages = pages_with_selected_codes(&masks, &select(&[10]), 8).unwrap();
        assert_eq!(pages, [true, false, false, false, true, false, true, false]);
        // NULL rows do not mark their placeholder code's page.
        let nulls = Bitmap::from_bools(&(0..8_000).map(|r| r != 4_106).collect::<Vec<_>>());
        let masks_nulls = build_page_dict_masks(&codes, Some(&nulls), page_rows, dict_len).unwrap();
        let pages = pages_with_selected_codes(&masks_nulls, &select(&[10]), 8).unwrap();
        assert_eq!(
            pages,
            [true, false, false, false, false, false, true, false]
        );

        // Lengths that are neither the exact nor a bucketed layout are rejected, as is a bucket
        // count that is not smaller than the dictionary.
        assert!(pages_with_selected_codes(&masks[..4_095], &select(&[10]), 8).is_none());
        assert!(pages_with_selected_codes(&masks[..32], &select(&[10]), 8).is_none());
        assert!(pages_with_selected_codes(&masks, &vec![true; 3_000], 8).is_none());
        // A reader that only knows the exact layout sees a length mismatch.
        assert_ne!(masks.len(), dict_len * 8usize.div_ceil(8));

        // 1,024 pages leave room for only 32 bucket rows, which is too coarse to write.
        let wide: Vec<u32> = (0..1_024).collect();
        assert!(build_page_dict_masks(&wide, None, 1, 5_000).is_none());
        // A dictionary over the exact-layout byte bound is bucketed even under 4,096 codes:
        // 16 pages need two bytes per row, so 3,000 codes use 2,048 buckets.
        let mid: Vec<u32> = (0..16_000u32).map(|r| r % 3_000).collect();
        let mid_masks = build_page_dict_masks(&mid, None, 1_000, 3_000).unwrap();
        assert_eq!(mid_masks.len(), 2_048 * 2);
    }

    #[test]
    fn null_selecting_predicates_disable_skipping() {
        let lit = ScalarValue::Int64(1);
        assert!(predicates_reject_nulls(&eq(lit.clone())));
        assert!(!predicates_reject_nulls(&[]));
        assert!(!predicates_reject_nulls(&[EarlyPredicate::IsNull]));
        assert!(!predicates_reject_nulls(&[
            EarlyPredicate::IsNull,
            EarlyPredicate::InSet(vec![lit.clone()]),
        ]));
        assert!(!predicates_reject_nulls(&[EarlyPredicate::Cmp {
            op: BinaryOp::IsNotDistinctFrom,
            lit,
        }]));
    }

    #[test]
    fn bloom_has_no_false_negatives_and_rejects_absent_keys() {
        let present: Vec<ScalarValue> = (0..4_096).map(|i| ScalarValue::Int64(i * 2)).collect();
        let flat = flat_of(&DataType::Int64, &present);
        let filter = build_flat_bloom(&DataType::Int64, &flat, None).unwrap();
        for v in &present {
            assert!(!bloom_excludes(&filter, &DataType::Int64, &eq(v.clone())));
        }
        let misses = (0..4_096)
            .filter(|i| {
                bloom_excludes(
                    &filter,
                    &DataType::Int64,
                    &eq(ScalarValue::Int64(i * 2 + 1)),
                )
            })
            .count();
        assert!(misses > 3_900, "too many false positives: {misses}");

        // An exact Int32 literal hashes like the Int64 value; NULL and lossy literals never prune.
        assert!(!bloom_excludes(
            &filter,
            &DataType::Int64,
            &eq(ScalarValue::Int32(8))
        ));
        assert!(!bloom_excludes(
            &filter,
            &DataType::Int64,
            &eq(ScalarValue::Null(DataType::Int64))
        ));
        assert!(!bloom_excludes(
            &filter,
            &DataType::Int64,
            &eq(ScalarValue::Float64(1.5))
        ));
        let in_set = vec![EarlyPredicate::InSet(vec![
            ScalarValue::Int64(1),
            ScalarValue::Int64(4),
        ])];
        assert!(!bloom_excludes(&filter, &DataType::Int64, &in_set));
        let mut with_null = eq(ScalarValue::Int64(1));
        with_null.push(EarlyPredicate::IsNull);
        assert!(!bloom_excludes(&filter, &DataType::Int64, &with_null));
    }

    #[test]
    fn int32_and_date32_blooms_probe_exact_literals() {
        type Make = fn(i32) -> ScalarValue;
        for (ty, make) in [
            (DataType::Int32, ScalarValue::Int32 as Make),
            (DataType::Date32, ScalarValue::Date32 as Make),
        ] {
            let present: Vec<ScalarValue> = (0..4_096).map(|i| make(i * 2)).collect();
            let filter = build_flat_bloom(&ty, &flat_of(&ty, &present), None).unwrap();
            for v in &present {
                assert!(!bloom_excludes(&filter, &ty, &eq(v.clone())), "{ty}");
            }
            let misses = (0..4_096)
                .filter(|i| bloom_excludes(&filter, &ty, &eq(make(i * 2 + 1))))
                .count();
            assert!(misses > 3_900, "{ty}: too many false positives: {misses}");
            assert!(bloom_can_prune(&ty, &eq(make(1))));
        }

        // An `Int64` literal that fits `Int32` probes the same hash; one that does not fit never
        // prunes.
        let present: Vec<ScalarValue> = (0..4_096).map(|i| ScalarValue::Int32(i * 2)).collect();
        let ty = DataType::Int32;
        let filter = build_flat_bloom(&ty, &flat_of(&ty, &present), None).unwrap();
        assert!(!bloom_excludes(&filter, &ty, &eq(ScalarValue::Int64(8))));
        assert!((0..64).any(|i| bloom_excludes(&filter, &ty, &eq(ScalarValue::Int64(i * 2 + 1)))));
        assert!(!bloom_excludes(
            &filter,
            &ty,
            &eq(ScalarValue::Int64(1 << 40))
        ));

        // Range predicates never read or probe a filter.
        let range = [EarlyPredicate::Cmp {
            op: BinaryOp::Lt,
            lit: ScalarValue::Int32(3),
        }];
        assert!(!bloom_can_prune(&ty, &range));
        assert!(!bloom_can_prune(
            &DataType::Float64,
            &eq(ScalarValue::Float64(1.0))
        ));
    }

    #[test]
    fn bloom_build_skips_small_dictionary_and_constant_chunks() {
        assert!(build_stripe_bloom(1_024, (0..31u32).map(u64::from)).is_none());
        assert!(build_stripe_bloom(1_023, (0..32u32).map(u64::from)).is_none());
        let strings: Vec<ScalarValue> = (0..2_048)
            .map(|i| ScalarValue::Utf8(format!("k{i}")))
            .collect();
        let flat = flat_of(&DataType::Utf8, &strings);
        assert!(build_flat_bloom(&DataType::Utf8, &flat, None).is_some());
        assert!(build_flat_bloom(&DataType::Binary, &flat, None).is_none());
        let small = flat_of(&DataType::Utf8, &strings[..100]);
        assert!(build_flat_bloom(&DataType::Utf8, &small, None).is_none());
        let constant = flat_of(&DataType::Utf8, &vec![ScalarValue::Utf8("x".into()); 2_048]);
        assert!(build_flat_bloom(&DataType::Utf8, &constant, None).is_none());
        let unique: Vec<ScalarValue> = (0..MAX_BLOOM_KEYS as i64 + 1)
            .map(ScalarValue::Int64)
            .collect();
        let wide = flat_of(&DataType::Int64, &unique);
        assert!(build_flat_bloom(&DataType::Int64, &wide, None).is_none());
    }

    #[test]
    fn malformed_bloom_bytes_fail_open() {
        let values: Vec<ScalarValue> = (0..2_048).map(|i| ScalarValue::Int64(i * 2)).collect();
        let flat = flat_of(&DataType::Int64, &values);
        let filter = build_flat_bloom(&DataType::Int64, &flat, None).unwrap();
        let absent = (0..64)
            .map(|i| ScalarValue::Int64(i * 2 + 1))
            .find(|v| bloom_excludes(&filter, &DataType::Int64, &eq(v.clone())))
            .unwrap();
        let mut bad_version = filter.to_vec();
        bad_version[0] = 9;
        let mut bad_blocks = filter.to_vec();
        bad_blocks[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        for bytes in [
            &filter[..filter.len() - 1],
            &filter[..4],
            &[][..],
            &bad_version[..],
            &bad_blocks[..],
        ] {
            assert!(!bloom_excludes(
                bytes,
                &DataType::Int64,
                &eq(absent.clone())
            ));
        }
        assert!(!bloom_excludes(&filter, &DataType::Float64, &eq(absent)));
    }
}
