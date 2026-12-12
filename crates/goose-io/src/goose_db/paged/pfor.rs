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

//! Patched frame-of-reference pages (`PageEncoding::PforFastLanes1024`).
//!
//! A page stores every value as `delta = value - base` (`base` is the minimum valid value; NULL
//! slots store delta `0`). The low `bw` bits of every delta go into 1,024-lane transposed
//! bit-packing (see `fastlanes`); the few deltas wider than `bw` are exceptions whose upper bits
//! are patched in after the lanes decode, so one outlier no longer widens every row of the page.
//!
//! Body layout after the page null header (all integers little-endian):
//!
//! | Field        | Bytes                                   | Meaning                          |
//! |--------------|-----------------------------------------|----------------------------------|
//! | `base`       | 8                                       | `i64` frame of reference         |
//! | `bw`         | 1                                       | lane bit width, `0..=64`         |
//! | `exc_count`  | 2                                       | `u16` number of exceptions       |
//! | lanes        | `fastlanes_packed_len(num_rows, bw)`    | `delta & (2^bw - 1)` per row     |
//! | `exc_bw`     | 1 (only when `exc_count > 0`)           | width of `delta >> bw`           |
//! | `exc_rows`   | `2 * exc_count`                         | strictly increasing `u16` rows   |
//! | `exc_high`   | `ceil(exc_count * exc_bw / 8)`          | `delta >> bw`, LSB-first packed  |
//!
//! Without exceptions the body costs 2 bytes more than a plain frame-of-reference body of the
//! same width.

use exn::Result;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use super::bitpack::bit_width_u64;
use super::bitpack::low_bits_mask;
use super::bitpack::pack_u64_lanes;
use super::bitpack::read_packed_bits;
use super::encode::IntLikeFill;
use super::encode::IntLikeKind;
use super::fastlanes::FlCmp;
use super::fastlanes::FlPredicate;
use super::fastlanes::FlSummary;
use super::fastlanes::PackedLanes;
use super::fastlanes::aggregate_fastlanes_1024_i64;
use super::fastlanes::decode_fastlanes_1024;
use super::fastlanes::eval_fastlanes_1024_cmp_bitmap;
use super::fastlanes::fastlanes_packed_len;
use super::fastlanes::pack_fastlanes_1024;
use super::fastlanes::unpack_fastlanes_1024_selected;
use crate::IoError;
use crate::parquet_decoder::EarlyPredicate;
use crate::parquet_decoder::eval_early_predicates;

/// `base` + `bw` + `exc_count`.
const PFOR_HEADER_BYTES: usize = 8 + 1 + 2;
/// Exception rows are stored as `u16`, so pages above this many rows never patch.
const MAX_PATCHED_ROWS: usize = 1 << 16;
/// At most one exception per this many rows, which bounds the scatter work of a decode.
const ROWS_PER_EXCEPTION: usize = 16;

/// Bytes spent on `exc` exceptions whose high parts are `exc_bw` bits wide.
fn exception_bytes(exc: usize, exc_bw: usize) -> usize {
    if exc == 0 {
        0
    } else {
        1 + 2 * exc + (exc * exc_bw).div_ceil(8)
    }
}

/// Picks the lane width minimizing the body size from `hist[w]`, the number of deltas whose bit
/// width is exactly `w`. Ties keep the wider lanes (fewer patches). Returns `(bw, exceptions)`.
fn choose_bit_width(hist: &[usize; 65], n: usize) -> (u8, usize) {
    let bw_max = hist.iter().rposition(|&c| c > 0).unwrap_or(0);
    let max_exc = if n <= MAX_PATCHED_ROWS {
        n / ROWS_PER_EXCEPTION
    } else {
        0
    };
    let size = |bw: usize, exc: usize| {
        fastlanes_packed_len(n, bw as u8)
            .unwrap_or(usize::MAX)
            .saturating_add(exception_bytes(exc, bw_max - bw))
    };
    let mut best = (bw_max, 0, size(bw_max, 0));
    let mut exc = 0;
    for bw in (0..bw_max).rev() {
        exc += hist[bw + 1];
        if exc > max_exc {
            break;
        }
        let cost = size(bw, exc);
        if cost < best.2 {
            best = (bw, exc, cost);
        }
    }
    (best.0 as u8, best.1)
}

/// Appends the PFOR body of `vals` (rows `start..start + vals.len()` of `nulls`).
pub(super) fn encode_pfor_body(
    vals: &[i64],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) {
    let valid = |i: usize| nulls.is_none_or(|b| b.is_set(start + i));
    let base = vals
        .iter()
        .enumerate()
        .filter(|&(i, _)| valid(i))
        .map(|(_, &v)| v)
        .min()
        .unwrap_or(0);
    let mut hist = [0usize; 65];
    let deltas: Vec<u64> = vals
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            let d = if valid(i) {
                (v as u64).wrapping_sub(base as u64)
            } else {
                0
            };
            hist[usize::from(bit_width_u64(d))] += 1;
            d
        })
        .collect();
    let (bw, exc) = choose_bit_width(&hist, vals.len());
    out.extend_from_slice(&base.to_le_bytes());
    out.push(bw);
    out.extend_from_slice(&(exc as u16).to_le_bytes());
    pack_fastlanes_1024(&deltas, bw, out);
    if exc > 0 {
        let exc_bw = bit_width_u64(deltas.iter().fold(0, |m, &d| m.max(d >> bw)));
        out.push(exc_bw);
        let mut high = Vec::with_capacity(exc);
        for (row, &d) in deltas.iter().enumerate() {
            if d >> bw != 0 {
                out.extend_from_slice(&(row as u16).to_le_bytes());
                high.push(d >> bw);
            }
        }
        debug_assert_eq!(high.len(), exc);
        pack_u64_lanes(&high, exc_bw, out);
    }
}

/// A validated PFOR page body of `num_rows` rows.
#[derive(Clone, Copy, Debug)]
pub(super) struct PforPage<'a> {
    base: i64,
    lanes: PackedLanes<'a>,
    exc_count: usize,
    exc_rows: &'a [u8],
    exc_high: &'a [u8],
    exc_bw: u8,
}

impl<'a> PforPage<'a> {
    pub(super) fn parse(body: &'a [u8], num_rows: usize) -> Result<Self, IoError> {
        let truncated = || IoError::data_corruption("Truncated PFOR page");
        let header = body
            .first_chunk::<PFOR_HEADER_BYTES>()
            .ok_or_else(truncated)?;
        let base = i64::from_le_bytes(header[..8].try_into().unwrap());
        let bw = header[8];
        let exc_count = usize::from(u16::from_le_bytes([header[9], header[10]]));
        let lanes = PackedLanes::new(&body[PFOR_HEADER_BYTES..], num_rows, bw)?;
        let mut page = Self {
            base,
            lanes,
            exc_count,
            exc_rows: &[],
            exc_high: &[],
            exc_bw: 0,
        };
        if exc_count == 0 {
            return Ok(page);
        }
        let rest = &body[PFOR_HEADER_BYTES + lanes.byte_len()..];
        let (&exc_bw, rest) = rest.split_first().ok_or_else(truncated)?;
        if exc_count > num_rows || bw >= 64 || u32::from(bw) + u32::from(exc_bw) > 64 {
            exn::bail!(IoError::data_corruption("Invalid PFOR exception header"));
        }
        let rows_len = 2 * exc_count;
        let high_len = (exc_count * usize::from(exc_bw)).div_ceil(8);
        if rest.len() < rows_len + high_len {
            exn::bail!(truncated());
        }
        page.exc_rows = &rest[..rows_len];
        page.exc_high = &rest[rows_len..rows_len + high_len];
        page.exc_bw = exc_bw;
        let mut prev = None;
        for k in 0..exc_count {
            let row = page.exc_row(k);
            if row >= num_rows || prev.is_some_and(|p| p >= row) {
                exn::bail!(IoError::data_corruption("Invalid PFOR exception row"));
            }
            prev = Some(row);
        }
        Ok(page)
    }

    pub(super) fn len(&self) -> usize {
        self.lanes.len()
    }

    fn exc_row(&self, k: usize) -> usize {
        usize::from(u16::from_le_bytes([
            self.exc_rows[2 * k],
            self.exc_rows[2 * k + 1],
        ]))
    }

    /// Row and full delta of exception `k`.
    fn exception(&self, k: usize) -> (usize, u64) {
        let row = self.exc_row(k);
        let bw = self.lanes.bit_width();
        let high = read_packed_bits(
            self.exc_high,
            k * usize::from(self.exc_bw),
            low_bits_mask(self.exc_bw),
        );
        // `parse` guarantees `bw < 64` and `bw + exc_bw <= 64`, so no high bit is lost.
        (row, self.lanes.get(row) | (high << bw))
    }

    fn exceptions(&self) -> impl Iterator<Item = (usize, u64)> + '_ {
        (0..self.exc_count).map(|k| self.exception(k))
    }

    /// Index of the exception at `row`, by binary search over the sorted exception rows.
    fn find_exception(&self, row: usize) -> Option<usize> {
        let (mut lo, mut hi) = (0, self.exc_count);
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.exc_row(mid).cmp(&row) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }

    fn value(&self, delta: u64) -> i64 {
        (self.base as u64).wrapping_add(delta) as i64
    }
}

/// Every row of a page: lanes decode straight into the output, then exceptions scatter.
struct PforRows<'a>(PforPage<'a>);

impl IntLikeFill for PforRows<'_> {
    fn fill<T: Copy>(&self, out: &mut [T], conv: impl Fn(i64) -> T + Copy) -> Result<(), IoError> {
        let page = &self.0;
        decode_fastlanes_1024(page.lanes, page.base, out, conv)?;
        for (row, delta) in page.exceptions() {
            out[row] = conv(page.value(delta));
        }
        Ok(())
    }
}

/// Only the given sorted rows of a page.
struct PforSelected<'a> {
    page: PforPage<'a>,
    rows: &'a [u32],
}

impl IntLikeFill for PforSelected<'_> {
    fn fill<T: Copy>(&self, out: &mut [T], conv: impl Fn(i64) -> T + Copy) -> Result<(), IoError> {
        let page = &self.page;
        unpack_fastlanes_1024_selected(page.lanes, page.base, self.rows, out, conv)?;
        if page.exc_count > 0 {
            for (slot, &row) in out.iter_mut().zip(self.rows) {
                if let Some(k) = page.find_exception(row as usize) {
                    *slot = conv(page.value(page.exception(k).1));
                }
            }
        }
        Ok(())
    }
}

/// Decodes a whole PFOR page body into caller-supplied reusable `Vec<i64>` scratch without
/// allocating an `AlignedBuffer` or `Vector`.
pub(in crate::goose_db) fn decode_pfor_i64_slice(
    body: &[u8],
    num_rows: usize,
    out: &mut Vec<i64>,
    conv: impl Fn(i64) -> i64 + Copy,
) -> Result<(), IoError> {
    let page = PforPage::parse(body, num_rows)?;
    out.resize(num_rows, 0);
    PforRows(page).fill(out, conv)
}

/// Decodes a whole PFOR page body into a flat vector of `kind`.
pub(super) fn decode_pfor_to_vector(
    body: &[u8],
    num_rows: usize,
    kind: IntLikeKind,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    let page = PforPage::parse(body, num_rows)?;
    kind.vector_from_fill(num_rows, nulls, &PforRows(page))
}

/// Decodes only `active_rows` of a PFOR page body into a dense vector of `kind`.
pub(super) fn decode_pfor_selected(
    body: &[u8],
    num_rows: usize,
    active_rows: &[u32],
    kind: IntLikeKind,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    let page = PforPage::parse(body, num_rows)?;
    kind.vector_from_fill(
        active_rows.len(),
        nulls,
        &PforSelected {
            page,
            rows: active_rows,
        },
    )
}

/// Evaluates `pred` on every row of `page` (NULL slots unmasked): the lanes answer in the delta
/// domain, then each exception bit is overwritten with the exact result on its patched value.
pub(super) fn eval_pfor_predicate(page: &PforPage<'_>, pred: &FlPredicate<'_>) -> Bitmap {
    let mut bits: MutableBitmap = eval_fastlanes_1024_cmp_bitmap(page.lanes, page.base, pred);
    for (row, delta) in page.exceptions() {
        bits.set_val(row, pred.matches(page.value(delta)));
    }
    bits.freeze()
}

/// The stored `i64` of a literal compared against a column of `kind`, when comparing stored
/// integers gives the same answer as comparing decoded values.
fn stored_literal(kind: IntLikeKind, lit: &ScalarValue) -> Option<i64> {
    use ScalarValue as S;
    match (kind, lit) {
        (IntLikeKind::Int8, S::Int8(v)) => Some(i64::from(*v)),
        (IntLikeKind::Int16, S::Int16(v)) => Some(i64::from(*v)),
        (IntLikeKind::Int32, S::Int32(v)) | (IntLikeKind::Date32, S::Date32(v)) => {
            Some(i64::from(*v))
        }
        (IntLikeKind::Int64, S::Int64(v)) => Some(*v),
        (IntLikeKind::UInt8, S::UInt8(v)) => Some(i64::from(*v)),
        (IntLikeKind::UInt16, S::UInt16(v)) => Some(i64::from(*v)),
        (IntLikeKind::UInt32, S::UInt32(v)) => Some(i64::from(*v)),
        (IntLikeKind::NarrowDecimal(_, scale), S::Decimal128(v, _, lit_scale))
            if scale == *lit_scale =>
        {
            i64::try_from(*v).ok()
        }
        _ => None,
    }
}

/// How one `EarlyPredicate` evaluates on a PFOR page.
enum PforTest {
    /// Conjunction of compressed-domain predicates on non-NULL rows.
    Values(Vec<(FlCmp, i64)>),
    InSet(Vec<i64>),
    IsNull,
    IsNotNull,
}

impl PforTest {
    fn of(kind: IntLikeKind, pred: &EarlyPredicate) -> Option<Self> {
        Some(match pred {
            EarlyPredicate::IsNull => Self::IsNull,
            EarlyPredicate::IsNotNull => Self::IsNotNull,
            EarlyPredicate::Cmp { op, lit } => Self::Values(vec![(
                FlCmp::from_binary_op(*op)?,
                stored_literal(kind, lit)?,
            )]),
            EarlyPredicate::Between { low, high } => Self::Values(vec![
                (FlCmp::GtEq, stored_literal(kind, low)?),
                (FlCmp::LtEq, stored_literal(kind, high)?),
            ]),
            EarlyPredicate::InSet(vals) => Self::InSet(
                vals.iter()
                    .map(|v| stored_literal(kind, v))
                    .collect::<Option<_>>()?,
            ),
            _ => return None,
        })
    }

    fn eval(&self, page: &PforPage<'_>, nulls: Option<&Bitmap>) -> Bitmap {
        let n = page.len();
        let valid = |bits: Bitmap| match nulls {
            Some(v) => bits.bitwise_and(v),
            None => bits,
        };
        match self {
            Self::IsNull => nulls.map_or_else(|| Bitmap::new_all_unset(n), Bitmap::bitwise_not),
            Self::IsNotNull => nulls.cloned().unwrap_or_else(|| Bitmap::new_all_set(n)),
            Self::InSet(set) => valid(eval_pfor_predicate(page, &FlPredicate::InSet(set))),
            Self::Values(cmps) => {
                let mut bits: Option<Bitmap> = None;
                for &(op, threshold) in cmps {
                    let next = eval_pfor_predicate(page, &FlPredicate::Cmp(op, threshold));
                    bits = Some(match bits {
                        Some(b) => b.bitwise_and(&next),
                        None => next,
                    });
                }
                valid(bits.unwrap_or_else(|| Bitmap::new_all_set(n)))
            }
        }
    }
}

/// Whether [`eval_pfor_predicates`] answers `pred` on the packed lanes of a `kind` column.
pub(super) fn pfor_supports_predicate(kind: IntLikeKind, pred: &EarlyPredicate) -> bool {
    matches!(
        PforTest::of(kind, pred),
        Some(PforTest::Values(_) | PforTest::InSet(_))
    )
}

/// Evaluates `preds` on a PFOR page body. Comparisons, `BETWEEN`, `IN` lists and NULL tests
/// on literals of the column type run on the packed lanes; any other predicate runs on the
/// decoded vector. Returns the selection and, when requested and any row passes, the decoded
/// page.
pub(super) fn eval_pfor_predicates(
    body: &[u8],
    num_rows: usize,
    kind: IntLikeKind,
    nulls: Option<Bitmap>,
    preds: &[EarlyPredicate],
    initial_active: Option<&SelectivityVector>,
    need_output_vector: bool,
) -> Result<(SelectivityVector, Option<Vector>), IoError> {
    let page = PforPage::parse(body, num_rows)?;
    let mut selected: Option<Bitmap> = initial_active.and_then(|s| s.bitmap().cloned());
    let mut residual = Vec::new();
    for pred in preds {
        let Some(test) = PforTest::of(kind, pred) else {
            residual.push(pred.clone());
            continue;
        };
        let bits = test.eval(&page, nulls.as_ref());
        let bits = match selected {
            Some(s) => s.bitwise_and(&bits),
            None => bits,
        };
        if !bits.any_set() {
            return Ok((SelectivityVector::empty(num_rows), None));
        }
        selected = Some(bits);
    }
    let sel = selected.map_or_else(
        || SelectivityVector::all(num_rows),
        SelectivityVector::from_bitmap,
    );
    if residual.is_empty() && !need_output_vector {
        return Ok((sel, None));
    }
    let vec = kind.vector_from_fill(num_rows, nulls, &PforRows(page))?;
    let sel = if residual.is_empty() {
        sel
    } else {
        eval_early_predicates(&residual, &vec, Some(&sel))?
    };
    let keep = need_output_vector && sel.active_count() > 0;
    Ok((sel, keep.then_some(vec)))
}

/// `(count, sum, min, max)` of the valid values of a PFOR page body, computed on the packed
/// lanes with exception rows folded in from their patched values.
pub(in crate::goose_db) fn aggregate_pfor_i64(
    body: &[u8],
    num_rows: usize,
    nulls: Option<&Bitmap>,
) -> Result<FlSummary, IoError> {
    let page = PforPage::parse(body, num_rows)?;
    let mut lane_rows = MutableBitmap::with_capacity(num_rows);
    lane_rows.append_range(nulls, num_rows);
    for (row, _) in page.exceptions() {
        lane_rows.unset(row);
    }
    let lane_rows = lane_rows.freeze();
    let mut summary = aggregate_fastlanes_1024_i64(page.lanes, page.base, Some(&lane_rows));
    for (row, delta) in page.exceptions() {
        if nulls.is_none_or(|v| v.is_set(row)) {
            summary.push(page.value(delta));
        }
    }
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use goose_ir::BinaryOp;
    use goose_ir::DataType;

    use super::*;
    use crate::goose_db::paged::bitpack::encode_null_header;

    const ROW_COUNTS: [usize; 11] = [0, 1, 15, 16, 63, 64, 1023, 1024, 1025, 4096, 5000];

    fn body(vals: &[i64], nulls: Option<&Bitmap>) -> Vec<u8> {
        let mut out = Vec::new();
        encode_pfor_body(vals, nulls, 0, &mut out);
        out
    }

    fn xorshift(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    /// 4,090 values in `0..100` and 6 outliers at `i64::MAX / 2`.
    fn outlier_page() -> Vec<i64> {
        (0..4096i64)
            .map(|i| {
                if i % 683 == 5 {
                    i64::MAX / 2
                } else {
                    i * 37 % 100
                }
            })
            .collect()
    }

    /// Values spanning `width` bits above `base`, with a few wide outliers.
    fn values(n: usize, width: u8, base: i64, seed: u64) -> Vec<i64> {
        let mut state = seed | 1;
        let mask = low_bits_mask(width);
        (0..n)
            .map(|i| {
                let d = if i % 211 == 7 {
                    mask
                } else {
                    xorshift(&mut state) & (mask >> 3)
                };
                (base as u64).wrapping_add(d) as i64
            })
            .collect()
    }

    fn every_third_null(n: usize) -> Bitmap {
        let mut bits = MutableBitmap::with_capacity(n);
        for i in 0..n {
            bits.push(i % 3 != 1);
        }
        bits.freeze()
    }

    fn scalars(vec: &Vector) -> Vec<ScalarValue> {
        (0..vec.len()).map(|i| vec.get_scalar(i)).collect()
    }

    fn expected(vals: &[i64], nulls: Option<&Bitmap>) -> Vec<ScalarValue> {
        vals.iter()
            .enumerate()
            .map(|(i, &v)| {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    ScalarValue::Int64(v)
                } else {
                    ScalarValue::Null(DataType::Int64)
                }
            })
            .collect()
    }

    #[test]
    fn outliers_become_patches_and_shrink_the_page() {
        let vals = outlier_page();
        let bytes = body(&vals, None);
        let page = PforPage::parse(&bytes, vals.len()).unwrap();
        assert_eq!(page.lanes.bit_width(), 7);
        assert_eq!(page.exc_count, 6);
        // Plain frame of reference needs 62 bits per row for the same page.
        let for_bytes = 9 + (4096 * 62usize).div_ceil(8);
        assert!(
            for_bytes > 4 * bytes.len(),
            "{for_bytes} vs {}",
            bytes.len()
        );
        let vec = decode_pfor_to_vector(&bytes, vals.len(), IntLikeKind::Int64, None).unwrap();
        assert_eq!(scalars(&vec), expected(&vals, None));
    }

    #[test]
    fn exception_free_pages_cost_two_bytes_over_frame_of_reference() {
        let vals: Vec<i64> = (0..3000).map(|i| 1_000 + i % 512).collect();
        let bytes = body(&vals, None);
        assert_eq!(bytes.len(), 9 + 2 + (3000 * 9usize).div_ceil(8));
        assert_eq!(&bytes[9..11], &[0, 0]);
    }

    #[test]
    fn round_trips_every_width_length_and_nullability() {
        for width in [0u8, 1, 7, 31, 62, 64] {
            for n in ROW_COUNTS {
                let base = if width == 64 { i64::MIN } else { -1_000 };
                let vals = values(n, width, base, u64::from(width) + n as u64);
                let validity = every_third_null(n);
                for nulls in [None, Some(&validity)] {
                    let bytes = body(&vals, nulls);
                    let vec = decode_pfor_to_vector(&bytes, n, IntLikeKind::Int64, nulls.cloned())
                        .unwrap();
                    assert_eq!(scalars(&vec), expected(&vals, nulls), "w {width} n {n}");
                    let rows: Vec<u32> = (0..n as u32).filter(|r| r % 5 != 3).collect();
                    let sel = decode_pfor_selected(
                        &bytes,
                        n,
                        &rows,
                        IntLikeKind::Int64,
                        nulls.map(|b| b.take(&rows)),
                    )
                    .unwrap();
                    let want: Vec<ScalarValue> = rows
                        .iter()
                        .map(|&r| expected(&vals, nulls)[r as usize].clone())
                        .collect();
                    assert_eq!(scalars(&sel), want, "w {width} n {n}");
                }
            }
        }
    }

    #[test]
    fn decodes_into_every_int_like_kind() {
        let n = 2_500;
        let cases: [(IntLikeKind, i64, i64); 10] = [
            (IntLikeKind::Int8, -128, 127),
            (IntLikeKind::Int16, -30_000, 30_000),
            (IntLikeKind::Int32, i64::from(i32::MIN), i64::from(i32::MAX)),
            (IntLikeKind::Int64, i64::MIN, i64::MAX),
            (IntLikeKind::UInt8, 0, 255),
            (IntLikeKind::UInt16, 0, 65_535),
            (IntLikeKind::UInt32, 0, i64::from(u32::MAX)),
            (IntLikeKind::Date32, -719_162, 2_932_896),
            (
                IntLikeKind::TimestampMicros,
                -9_000_000_000,
                9_000_000_000_000,
            ),
            (
                IntLikeKind::NarrowDecimal(18, 2),
                -999_999_999,
                999_999_999_999,
            ),
        ];
        let mut state = 99u64;
        for (kind, lo, hi) in cases {
            let span = (hi as i128 - lo as i128) as u128;
            let mut vals: Vec<i64> = (0..n)
                .map(|i| match i % 400 {
                    0 => hi,
                    1 => lo,
                    _ => {
                        (lo as i128 + (u128::from(xorshift(&mut state)) % (span / 50 + 1)) as i128)
                            as i64
                    }
                })
                .collect();
            if matches!(kind, IntLikeKind::TimestampMicros) {
                // Timestamps are stored as nanoseconds.
                vals.iter_mut().for_each(|v| *v *= 1_000);
            }
            let validity = every_third_null(n);
            let bytes = body(&vals, Some(&validity));
            let got = decode_pfor_to_vector(&bytes, n, kind, Some(validity.clone())).unwrap();
            let want = kind.vector_from_i64(&vals, Some(validity.clone()));
            assert_eq!(scalars(&got), scalars(&want), "{kind:?}");
        }
    }

    fn reference_selection(
        vec: &Vector,
        preds: &[EarlyPredicate],
        initial: Option<&SelectivityVector>,
    ) -> Vec<u32> {
        eval_early_predicates(preds, vec, initial)
            .unwrap()
            .to_indices()
    }

    #[test]
    fn compressed_domain_predicates_match_decoded_evaluation() {
        let n = 4_100;
        let mut vals = outlier_page();
        vals.extend([-3, 250, 99, 4]);
        let validity = every_third_null(n);
        let mut active = MutableBitmap::with_capacity(n);
        for i in 0..n {
            active.push(i % 7 != 0);
        }
        let active = SelectivityVector::from_bitmap(active.freeze());
        let lit = ScalarValue::Int64;
        let mut preds: Vec<Vec<EarlyPredicate>> = Vec::new();
        for op in [
            BinaryOp::Eq,
            BinaryOp::NotEq,
            BinaryOp::Lt,
            BinaryOp::LtEq,
            BinaryOp::Gt,
            BinaryOp::GtEq,
        ] {
            for v in [i64::MIN, -3, 0, 42, 99, 100, i64::MAX / 2, i64::MAX] {
                preds.push(vec![EarlyPredicate::Cmp { op, lit: lit(v) }]);
            }
        }
        preds.push(vec![EarlyPredicate::InSet(vec![
            lit(4),
            lit(i64::MAX / 2),
            lit(-9),
        ])]);
        preds.push(vec![EarlyPredicate::Between {
            low: lit(10),
            high: lit(20),
        }]);
        preds.push(vec![
            EarlyPredicate::IsNotNull,
            EarlyPredicate::Cmp {
                op: BinaryOp::Gt,
                lit: lit(50),
            },
        ]);
        preds.push(vec![EarlyPredicate::IsNull]);
        for nulls in [None, Some(&validity)] {
            let bytes = body(&vals, nulls);
            let vec = decode_pfor_to_vector(&bytes, n, IntLikeKind::Int64, nulls.cloned()).unwrap();
            for pred in &preds {
                for initial in [None, Some(&active)] {
                    for need in [false, true] {
                        let (sel, out) = eval_pfor_predicates(
                            &bytes,
                            n,
                            IntLikeKind::Int64,
                            nulls.cloned(),
                            pred,
                            initial,
                            need,
                        )
                        .unwrap();
                        let want = reference_selection(&vec, pred, initial);
                        assert_eq!(sel.to_indices(), want, "{pred:?}");
                        assert_eq!(out.is_some(), need && !want.is_empty(), "{pred:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn decimal_predicates_require_the_column_scale() {
        let kind = IntLikeKind::NarrowDecimal(12, 2);
        let cmp = |lit| EarlyPredicate::Cmp {
            op: BinaryOp::Eq,
            lit,
        };
        assert!(pfor_supports_predicate(
            kind,
            &cmp(ScalarValue::Decimal128(5, 18, 2))
        ));
        assert!(!pfor_supports_predicate(
            kind,
            &cmp(ScalarValue::Decimal128(5, 12, 3))
        ));
        assert!(!pfor_supports_predicate(
            IntLikeKind::TimestampMicros,
            &cmp(ScalarValue::TimestampMicros(5))
        ));
        assert!(!pfor_supports_predicate(kind, &EarlyPredicate::IsNull));
    }

    #[test]
    fn aggregates_fold_patched_exceptions() {
        for n in ROW_COUNTS {
            let vals = values(n, 40, -77, n as u64);
            let validity = every_third_null(n);
            for nulls in [None, Some(&validity)] {
                let bytes = body(&vals, nulls);
                let mut want = FlSummary::default();
                for (i, &v) in vals.iter().enumerate() {
                    if nulls.is_none_or(|b| b.is_set(i)) {
                        want.push(v);
                    }
                }
                assert_eq!(aggregate_pfor_i64(&bytes, n, nulls).unwrap(), want, "n {n}");
            }
        }
        let vals = outlier_page();
        let summary = aggregate_pfor_i64(&body(&vals, None), vals.len(), None).unwrap();
        assert_eq!(summary.max, Some(i64::MAX / 2));
        assert_eq!(
            summary.sum,
            vals.iter().map(|&v| i128::from(v)).sum::<i128>()
        );
    }

    #[test]
    fn corrupt_and_truncated_bodies_fail_without_panicking() {
        let n = 1_500;
        let mut vals = values(n, 20, 3, 17);
        vals[10] = i64::MAX / 3;
        vals[900] = i64::MAX / 5;
        let validity = every_third_null(n);
        let bytes = body(&vals, Some(&validity));
        assert!(PforPage::parse(&bytes, n).unwrap().exc_count > 0);
        for cut in 0..bytes.len() {
            assert!(PforPage::parse(&bytes[..cut], n).is_err(), "cut {cut}");
        }
        let rows: Vec<u32> = (0..n as u32).step_by(3).collect();
        let preds = [EarlyPredicate::Cmp {
            op: BinaryOp::Gt,
            lit: ScalarValue::Int64(1_000),
        }];
        let mut raw = Vec::new();
        encode_null_header(n, Some(&validity), 0, &mut raw);
        let header = raw.len();
        raw.extend_from_slice(&bytes);
        for at in 0..raw.len() {
            for bit in [0u8, 3, 7] {
                let mut bad = raw.clone();
                bad[at] ^= 1 << bit;
                let body = &bad[header..];
                // Each call must return, with an error or with some values.
                let _ = decode_pfor_to_vector(body, n, IntLikeKind::Int32, None);
                let _ = decode_pfor_selected(body, n, &rows, IntLikeKind::Int16, None);
                let _ = eval_pfor_predicates(body, n, IntLikeKind::Int64, None, &preds, None, true);
                let _ = aggregate_pfor_i64(body, n, None);
            }
        }
        let mut bad_rows = bytes.clone();
        let rows_at = PFOR_HEADER_BYTES + fastlanes_packed_len(n, bytes[8]).unwrap() + 1;
        bad_rows[rows_at..rows_at + 4].copy_from_slice(&[9, 0, 9, 0]);
        assert!(PforPage::parse(&bad_rows, n).is_err());
        assert!(PforPage::parse(&bytes, 10).is_err());
    }
}
