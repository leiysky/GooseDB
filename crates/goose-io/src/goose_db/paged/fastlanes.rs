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

//! 1,024-value transposed bit-packing of unsigned deltas (`0..=64` bits per value).
//!
//! # Byte layout
//!
//! A stream of `n` values at bit width `bw` is `n / 1024` full blocks followed by one tail:
//!
//! - **Full block** (`bw * 128` bytes): `bw * 16` little-endian `u64` words. Logical value `j in
//!   0..1024` of the block lives in lane `l = j % 16` at lane row `r = j / 16`. Lane `l` packs its
//!   64 values LSB-first into its own `bw` words: lane bit `r * bw` sits in lane word `k = r * bw /
//!   64` at offset `r * bw % 64`, and a value that crosses a word boundary continues at bit 0 of
//!   lane word `k + 1`. Lane word `k` of lane `l` is stored at block word `k * 16 + l`, so the 16
//!   lanes advance in lockstep and never carry bits into each other. With `bw = 64` this
//!   degenerates to plain little-endian values in logical order.
//! - **Tail** (`ceil((n % 1024) * bw / 8)` bytes): the remaining values packed LSB-first into one
//!   contiguous bit stream, exactly like the `ForBitPack` page body.
//!
//! Width `0` stores no bytes and decodes every value as `0`.
//!
//! Every kernel processes one lane row (`[u64; 16]`: 16 consecutive logical values) at a time
//! with the same shift and mask for all lanes, so the fixed-size inner loops compile to plain
//! vector shifts, masks, adds and compares without architecture-specific code.

use exn::Result;
use goose_ir::BinaryOp;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;

use super::bitpack::low_bits_mask;
use super::bitpack::pack_u64_lanes;
use super::bitpack::read_packed_bits;
use crate::IoError;

/// Values per transposed block.
pub(super) const FL_BLOCK: usize = 1024;
/// Independent `u64` lanes per block.
const FL_LANES: usize = 16;
/// Values held by each lane of a block.
const FL_LANE_ROWS: usize = FL_BLOCK / FL_LANES;
/// Bytes of one full block per bit of width.
const FL_BLOCK_BYTES_PER_BIT: usize = FL_BLOCK / 8;

/// Byte length of `n` values packed at width `bw`, or `None` on overflow.
pub(super) fn fastlanes_packed_len(n: usize, bw: u8) -> Option<usize> {
    let bw = usize::from(bw);
    let full = (n / FL_BLOCK).checked_mul(bw * FL_BLOCK_BYTES_PER_BIT)?;
    full.checked_add(((n % FL_BLOCK) * bw).div_ceil(8))
}

/// Appends `vals` in the transposed layout described in the module docs. Only the low `bw`
/// bits of each value are stored.
pub(super) fn pack_fastlanes_1024(vals: &[u64], bw: u8, out: &mut Vec<u8>) {
    debug_assert!(bw <= 64);
    if bw == 0 {
        return;
    }
    let bw_bits = usize::from(bw);
    let mask = low_bits_mask(bw);
    out.reserve(fastlanes_packed_len(vals.len(), bw).unwrap_or(0));
    let (blocks, tail) = vals.as_chunks::<FL_BLOCK>();
    let mut words = [0u64; FL_BLOCK];
    for block in blocks {
        let words = &mut words[..bw_bits * FL_LANES];
        words.fill(0);
        for (r, row) in block.as_chunks::<FL_LANES>().0.iter().enumerate() {
            let bit = r * bw_bits;
            let k = bit / 64 * FL_LANES;
            let off = (bit % 64) as u32;
            for (w, &v) in words[k..k + FL_LANES].iter_mut().zip(row) {
                *w |= (v & mask) << off;
            }
            if off as usize + bw_bits > 64 {
                for (w, &v) in words[k + FL_LANES..k + 2 * FL_LANES].iter_mut().zip(row) {
                    *w |= (v & mask) >> (64 - off);
                }
            }
        }
        for w in words.iter() {
            out.extend_from_slice(&w.to_le_bytes());
        }
    }
    pack_u64_lanes(tail, bw, out);
}

/// Lane row `r` (logical values `16 * r .. 16 * r + 16`) of one full block of `bw >= 1` bits.
#[inline(always)]
fn lane_row(words: &[[u8; 8]], bw: usize, mask: u64, r: usize) -> [u64; FL_LANES] {
    let bit = r * bw;
    let k = bit / 64 * FL_LANES;
    let off = (bit % 64) as u32;
    let mut row = [0u64; FL_LANES];
    for (d, w) in row.iter_mut().zip(&words[k..k + FL_LANES]) {
        *d = u64::from_le_bytes(*w) >> off;
    }
    if off as usize + bw > 64 {
        for (d, w) in row.iter_mut().zip(&words[k + FL_LANES..k + 2 * FL_LANES]) {
            *d |= u64::from_le_bytes(*w) << (64 - off);
        }
    }
    for d in &mut row {
        *d &= mask;
    }
    row
}

/// A validated view of `n` values packed by [`pack_fastlanes_1024`].
#[derive(Clone, Copy, Debug)]
pub(super) struct PackedLanes<'a> {
    src: &'a [u8],
    n: usize,
    bw: u8,
}

impl<'a> PackedLanes<'a> {
    /// Checks that `src` holds `n` values of width `bw`; trailing bytes are not part of the view.
    pub(super) fn new(src: &'a [u8], n: usize, bw: u8) -> Result<Self, IoError> {
        if bw > 64 {
            exn::bail!(IoError::data_corruption(format!(
                "Invalid transposed bit-pack width {bw}"
            )));
        }
        let len = fastlanes_packed_len(n, bw)
            .filter(|&len| len <= src.len())
            .ok_or_else(|| IoError::data_corruption("Truncated transposed bit-packed payload"))?;
        Ok(Self {
            src: &src[..len],
            n,
            bw,
        })
    }

    pub(super) fn len(&self) -> usize {
        self.n
    }

    pub(super) fn bit_width(&self) -> u8 {
        self.bw
    }

    /// Bytes covered by the view.
    pub(super) fn byte_len(&self) -> usize {
        self.src.len()
    }

    fn block_bytes(&self) -> usize {
        usize::from(self.bw) * FL_BLOCK_BYTES_PER_BIT
    }

    /// The delta at `row < len()` in O(1), reading at most two words.
    #[inline]
    pub(super) fn get(&self, row: usize) -> u64 {
        debug_assert!(row < self.n);
        if self.bw == 0 {
            return 0;
        }
        let bw = usize::from(self.bw);
        let mask = low_bits_mask(self.bw);
        let full_rows = self.n / FL_BLOCK * FL_BLOCK;
        if row >= full_rows {
            let tail = &self.src[full_rows / FL_BLOCK * self.block_bytes()..];
            return read_packed_bits(tail, (row - full_rows) * bw, mask);
        }
        let block = &self.src[row / FL_BLOCK * self.block_bytes()..];
        let j = row % FL_BLOCK;
        let (r, l) = (j / FL_LANES, j % FL_LANES);
        let bit = r * bw;
        let off = (bit % 64) as u32;
        let word = |k: usize| {
            let at = (k * FL_LANES + l) * 8;
            u64::from_le_bytes(*block[at..].first_chunk::<8>().unwrap())
        };
        let mut v = word(bit / 64) >> off;
        if off as usize + bw > 64 {
            v |= word(bit / 64 + 1) << (64 - off);
        }
        v & mask
    }

    /// Calls `run(start, row)` for each 16-value lane row of the full blocks, in logical order;
    /// `row` holds the deltas of values `start..start + 16`.
    #[inline(always)]
    fn for_each_run(&self, mut run: impl FnMut(usize, &[u64; FL_LANES])) {
        let full = self.n / FL_BLOCK;
        let bw = usize::from(self.bw);
        if bw == 0 {
            let zeros = [0u64; FL_LANES];
            for start in (0..full * FL_BLOCK).step_by(FL_LANES) {
                run(start, &zeros);
            }
            return;
        }
        let mask = low_bits_mask(self.bw);
        let block_bytes = self.block_bytes();
        for b in 0..full {
            let words = self.src[b * block_bytes..(b + 1) * block_bytes]
                .as_chunks::<8>()
                .0;
            for r in 0..FL_LANE_ROWS {
                run(b * FL_BLOCK + r * FL_LANES, &lane_row(words, bw, mask, r));
            }
        }
    }

    /// Calls `single(i, delta)` for each value of the tail after the last full block.
    #[inline(always)]
    fn for_each_tail(&self, mut single: impl FnMut(usize, u64)) {
        let full = self.n / FL_BLOCK;
        let bw = usize::from(self.bw);
        let mask = low_bits_mask(self.bw);
        let tail = &self.src[full * self.block_bytes()..];
        for (j, i) in (full * FL_BLOCK..self.n).enumerate() {
            single(i, read_packed_bits(tail, j * bw, mask));
        }
    }
}

#[inline(always)]
fn add_base(base: i64, delta: u64) -> i64 {
    (base as u64).wrapping_add(delta) as i64
}

/// Decodes every value as `conv(base + delta)` straight into `out` (`out.len() == lanes.len()`)
/// in one pass, without an intermediate buffer.
pub(super) fn decode_fastlanes_1024<T: Copy>(
    lanes: PackedLanes<'_>,
    base: i64,
    out: &mut [T],
    conv: impl Fn(i64) -> T + Copy,
) -> Result<(), IoError> {
    if out.len() != lanes.len() {
        exn::bail!(IoError::internal(
            "Transposed bit-pack output length mismatch"
        ));
    }
    lanes.for_each_run(|start, row| {
        let dst: &mut [T; FL_LANES] = (&mut out[start..start + FL_LANES]).try_into().unwrap();
        for (d, &delta) in dst.iter_mut().zip(row) {
            *d = conv(add_base(base, delta));
        }
    });
    lanes.for_each_tail(|i, delta| out[i] = conv(add_base(base, delta)));
    Ok(())
}

/// Decodes only `rows` (each `< lanes.len()`) as `conv(base + delta)` into `out[k]` for
/// `rows[k]`, locating each value in O(1) without unpacking the rest of its block.
pub(super) fn unpack_fastlanes_1024_selected<T: Copy>(
    lanes: PackedLanes<'_>,
    base: i64,
    rows: &[u32],
    out: &mut [T],
    conv: impl Fn(i64) -> T,
) -> Result<(), IoError> {
    if out.len() != rows.len() {
        exn::bail!(IoError::internal(
            "Transposed bit-pack selected output length mismatch"
        ));
    }
    for (d, &row) in out.iter_mut().zip(rows) {
        let row = row as usize;
        if row >= lanes.len() {
            exn::bail!(IoError::data_corruption(
                "Selected row outside bit-packed page"
            ));
        }
        *d = conv(add_base(base, lanes.get(row)));
    }
    Ok(())
}

/// Comparison operators evaluated in the packed delta domain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FlCmp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl FlCmp {
    pub(super) fn from_binary_op(op: BinaryOp) -> Option<Self> {
        Some(match op {
            BinaryOp::Eq => Self::Eq,
            BinaryOp::NotEq => Self::NotEq,
            BinaryOp::Lt => Self::Lt,
            BinaryOp::LtEq => Self::LtEq,
            BinaryOp::Gt => Self::Gt,
            BinaryOp::GtEq => Self::GtEq,
            _ => return None,
        })
    }

    #[inline(always)]
    fn eval<T: Ord>(self, v: T, threshold: T) -> bool {
        match self {
            Self::Eq => v == threshold,
            Self::NotEq => v != threshold,
            Self::Lt => v < threshold,
            Self::LtEq => v <= threshold,
            Self::Gt => v > threshold,
            Self::GtEq => v >= threshold,
        }
    }
}

/// A predicate on decoded `i64` values that rejects NULL; the caller applies validity.
#[derive(Clone, Copy, Debug)]
pub(super) enum FlPredicate<'a> {
    Cmp(FlCmp, i64),
    InSet(&'a [i64]),
}

impl FlPredicate<'_> {
    /// Exact evaluation on one decoded value.
    pub(super) fn matches(&self, v: i64) -> bool {
        match *self {
            Self::Cmp(op, threshold) => op.eval(v, threshold),
            Self::InSet(set) => set.contains(&v),
        }
    }
}

/// A predicate rewritten against deltas in `0..=max_delta` of a page with frame `base`.
enum DeltaTest {
    Const(bool),
    Cmp(FlCmp, u64),
    InSet(Vec<u64>),
}

impl DeltaTest {
    fn plan(pred: &FlPredicate<'_>, base: i64, max_delta: u64) -> Self {
        // Where `threshold` falls relative to the frame `[base, base + max_delta]`.
        enum Place {
            Below,
            Inside(u64),
            Above,
        }
        let locate = |threshold: i64| {
            let delta = i128::from(threshold) - i128::from(base);
            if delta < 0 {
                Place::Below
            } else if delta > i128::from(max_delta) {
                Place::Above
            } else {
                Place::Inside(delta as u64)
            }
        };
        match *pred {
            FlPredicate::Cmp(op, threshold) => match locate(threshold) {
                Place::Inside(delta) => Self::Cmp(op, delta),
                // Every value is below `threshold`.
                Place::Above => Self::Const(matches!(op, FlCmp::NotEq | FlCmp::Lt | FlCmp::LtEq)),
                // Every value is above `threshold`.
                Place::Below => Self::Const(matches!(op, FlCmp::NotEq | FlCmp::Gt | FlCmp::GtEq)),
            },
            FlPredicate::InSet(set) => {
                let mut deltas: Vec<u64> = set
                    .iter()
                    .filter_map(|&v| match locate(v) {
                        Place::Inside(delta) => Some(delta),
                        Place::Below | Place::Above => None,
                    })
                    .collect();
                deltas.sort_unstable();
                deltas.dedup();
                match deltas.as_slice() {
                    [] => Self::Const(false),
                    &[only] => Self::Cmp(FlCmp::Eq, only),
                    _ => Self::InSet(deltas),
                }
            }
        }
    }
}

fn eval_into_words(lanes: PackedLanes<'_>, words: &mut [u64], test: impl Fn(u64) -> bool) {
    lanes.for_each_run(|start, row| {
        let mut bits = 0u64;
        for (l, &d) in row.iter().enumerate() {
            bits |= u64::from(test(d)) << l;
        }
        // A lane row starts at a multiple of 16, so its 16 bits never straddle a word.
        words[start / 64] |= bits << (start % 64);
    });
    lanes.for_each_tail(|i, d| words[i / 64] |= u64::from(test(d)) << (i % 64));
}

/// Evaluates `pred` on `base + delta` for every packed value directly on the lanes, without
/// materializing values. Bit `i` is the predicate on value `i`; NULL slots are not masked.
///
/// The threshold `threshold` becomes the unsigned delta `threshold - base` after a range check
/// against `[base, base + max_delta]`, so each lane compares raw deltas; a threshold outside the
/// frame resolves to a constant answer without reading the lanes.
pub(super) fn eval_fastlanes_1024_cmp_bitmap(
    lanes: PackedLanes<'_>,
    base: i64,
    pred: &FlPredicate<'_>,
) -> MutableBitmap {
    let n = lanes.len();
    let mut words = MutableBuffer::<u64>::zeroed(n.div_ceil(64));
    match DeltaTest::plan(pred, base, low_bits_mask(lanes.bit_width())) {
        DeltaTest::Const(false) => {}
        DeltaTest::Const(true) => words.fill(u64::MAX),
        DeltaTest::Cmp(op, threshold) => match op {
            FlCmp::Eq => eval_into_words(lanes, &mut words, |d| d == threshold),
            FlCmp::NotEq => eval_into_words(lanes, &mut words, |d| d != threshold),
            FlCmp::Lt => eval_into_words(lanes, &mut words, |d| d < threshold),
            FlCmp::LtEq => eval_into_words(lanes, &mut words, |d| d <= threshold),
            FlCmp::Gt => eval_into_words(lanes, &mut words, |d| d > threshold),
            FlCmp::GtEq => eval_into_words(lanes, &mut words, |d| d >= threshold),
        },
        DeltaTest::InSet(set) => {
            eval_into_words(lanes, &mut words, |d| set.binary_search(&d).is_ok());
        }
    }
    let mut bits = MutableBitmap::with_capacity(n);
    for (w, &word) in words.iter().enumerate() {
        bits.append_bits(word, (n - w * 64).min(64));
    }
    bits
}

/// Fixed-width summary of the valid values of a page.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Compressed-domain page summary for scan-level aggregate pushdown"
    )
)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct FlSummary {
    pub(super) count: u64,
    pub(super) sum: i128,
    pub(super) min: Option<i64>,
    pub(super) max: Option<i64>,
}

impl FlSummary {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Compressed-domain page summary for scan-level aggregate pushdown"
        )
    )]
    /// Folds one more valid value into the summary.
    pub(super) fn push(&mut self, v: i64) {
        self.count += 1;
        self.sum += i128::from(v);
        self.min = Some(self.min.map_or(v, |m| m.min(v)));
        self.max = Some(self.max.map_or(v, |m| m.max(v)));
    }
}

/// Computes `(count, sum, min, max)` of `base + delta` over the values whose `valid` bit is set
/// (all values when `valid` is `None`) directly from the packed lanes.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Compressed-domain page summary for scan-level aggregate pushdown"
    )
)]
pub(super) fn aggregate_fastlanes_1024_i64(
    lanes: PackedLanes<'_>,
    base: i64,
    valid: Option<&Bitmap>,
) -> FlSummary {
    debug_assert!(valid.is_none_or(|v| v.len() == lanes.len()));
    let valid_bits = |start: usize, width: usize| -> u64 {
        let all = low_bits_mask(width as u8);
        valid.map_or(all, |v| (v.get_word(start / 64) >> (start % 64)) & all)
    };
    // Sixteen deltas of at most 59 bits cannot overflow a `u64` row sum.
    let narrow = lanes.bit_width() <= 59;
    let mut count = 0u64;
    let mut delta_sum = 0u128;
    let mut min_d = u64::MAX;
    let mut max_d = 0u64;
    lanes.for_each_run(|start, row| {
        let bits = valid_bits(start, FL_LANES);
        if bits == 0 {
            return;
        }
        let mut kept = [0u64; FL_LANES];
        let mut lo = u64::MAX;
        let mut hi = 0u64;
        for ((k, &d), l) in kept.iter_mut().zip(row).zip(0..) {
            let keep = (bits >> l) & 1 == 1;
            *k = if keep { d } else { 0 };
            lo = lo.min(if keep { d } else { u64::MAX });
            hi = hi.max(*k);
        }
        delta_sum += if narrow {
            u128::from(kept.iter().sum::<u64>())
        } else {
            kept.iter().map(|&d| u128::from(d)).sum()
        };
        count += u64::from(bits.count_ones());
        min_d = min_d.min(lo);
        max_d = max_d.max(hi);
    });
    lanes.for_each_tail(|i, d| {
        if valid_bits(i, 1) == 1 {
            count += 1;
            delta_sum += u128::from(d);
            min_d = min_d.min(d);
            max_d = max_d.max(d);
        }
    });
    if count == 0 {
        return FlSummary::default();
    }
    FlSummary {
        count,
        sum: i128::from(count as i64) * i128::from(base) + delta_sum as i128,
        min: Some(add_base(base, min_d)),
        max: Some(add_base(base, max_d)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROW_COUNTS: [usize; 11] = [0, 1, 15, 16, 63, 64, 1023, 1024, 1025, 4096, 5000];

    /// Deterministic deltas of exactly `bw` bits, with the all-ones value at a few positions.
    fn deltas(n: usize, bw: u8, seed: u64) -> Vec<u64> {
        let mask = low_bits_mask(bw);
        let mut state = seed | 1;
        (0..n)
            .map(|i| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                if i % 97 == 3 {
                    mask
                } else {
                    state & mask
                }
            })
            .collect()
    }

    fn packed(vals: &[u64], bw: u8) -> Vec<u8> {
        let mut out = Vec::new();
        pack_fastlanes_1024(vals, bw, &mut out);
        assert_eq!(out.len(), fastlanes_packed_len(vals.len(), bw).unwrap());
        out
    }

    #[test]
    fn every_width_and_length_round_trips() {
        for bw in 0..=64u8 {
            for n in ROW_COUNTS {
                let vals = deltas(n, bw, u64::from(bw) * 31 + n as u64);
                let bytes = packed(&vals, bw);
                let lanes = PackedLanes::new(&bytes, n, bw).unwrap();
                let mut out = vec![0i64; n];
                decode_fastlanes_1024(lanes, 0, &mut out, |v| v).unwrap();
                let got: Vec<u64> = out.iter().map(|&v| v as u64).collect();
                assert_eq!(got, vals, "bw {bw} n {n}");
                for (row, &want) in vals.iter().enumerate() {
                    assert_eq!(lanes.get(row), want, "bw {bw} n {n} row {row}");
                }
            }
        }
    }

    #[test]
    fn full_blocks_use_the_documented_transposed_layout() {
        let vals: Vec<u64> = (0..FL_BLOCK as u64).collect();
        let bytes = packed(&vals, 10);
        let words: Vec<u64> = bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|w| u64::from_le_bytes(*w))
            .collect();
        assert_eq!(words.len(), 10 * FL_LANES);
        // Lane 3 holds values 3, 19, 35, ...; its first word packs rows 0..6 (60 bits) and the
        // low 4 bits of row 6.
        let lane3: u64 = (0..7).fold(0, |acc, r| acc | ((r * 16 + 3) << (r * 10)));
        assert_eq!(words[3], lane3);
        assert_eq!(words[FL_LANES + 3] & 0x3F, (6 * 16 + 3) >> 4);
        // Width 64 stores values in logical order.
        let wide = packed(&vals, 64);
        assert_eq!(&wide[8 * 5..8 * 6], &5u64.to_le_bytes());
    }

    #[test]
    fn decodes_with_base_into_every_output_width() {
        let n = 2_100;
        let vals = deltas(n, 7, 9);
        let bytes = packed(&vals, 7);
        let lanes = PackedLanes::new(&bytes, n, 7).unwrap();
        let base = -60i64;
        let want: Vec<i64> = vals.iter().map(|&d| base + d as i64).collect();
        let mut i8s = vec![0i8; n];
        decode_fastlanes_1024(lanes, base, &mut i8s, |v| v as i8).unwrap();
        assert!(i8s.iter().zip(&want).all(|(&a, &b)| i64::from(a) == b));
        let mut i128s = vec![0i128; n];
        decode_fastlanes_1024(lanes, base, &mut i128s, i128::from).unwrap();
        assert!(i128s.iter().zip(&want).all(|(&a, &b)| a == i128::from(b)));
        let mut u16s = vec![0u16; n];
        decode_fastlanes_1024(lanes, 1_000, &mut u16s, |v| v as u16).unwrap();
        assert!(u16s
            .iter()
            .zip(&vals)
            .all(|(&a, &d)| u64::from(a) == 1_000 + d));
        let mut short = vec![0i64; n - 1];
        assert!(decode_fastlanes_1024(lanes, 0, &mut short, |v| v).is_err());
    }

    #[test]
    fn selected_rows_match_full_decode() {
        for bw in [0u8, 1, 13, 33, 63, 64] {
            let n = 5_000;
            let vals = deltas(n, bw, 5);
            let bytes = packed(&vals, bw);
            let lanes = PackedLanes::new(&bytes, n, bw).unwrap();
            let rows: Vec<u32> = (0..n as u32)
                .filter(|r| r % 7 == 0 || *r >= 4_090)
                .collect();
            let mut out = vec![0i64; rows.len()];
            unpack_fastlanes_1024_selected(lanes, 11, &rows, &mut out, |v| v).unwrap();
            for (&r, &v) in rows.iter().zip(&out) {
                assert_eq!(v, add_base(11, vals[r as usize]), "bw {bw} row {r}");
            }
            let mut one = [0i64];
            assert!(
                unpack_fastlanes_1024_selected(lanes, 0, &[n as u32], &mut one, |v| v).is_err()
            );
        }
    }

    #[test]
    fn compressed_domain_predicates_match_decoded_values() {
        let set = [-5i64, 40, 41, 1_000_000];
        let preds = |threshold: i64| {
            [
                FlPredicate::Cmp(FlCmp::Eq, threshold),
                FlPredicate::Cmp(FlCmp::NotEq, threshold),
                FlPredicate::Cmp(FlCmp::Lt, threshold),
                FlPredicate::Cmp(FlCmp::LtEq, threshold),
                FlPredicate::Cmp(FlCmp::Gt, threshold),
                FlPredicate::Cmp(FlCmp::GtEq, threshold),
                FlPredicate::InSet(&set),
            ]
        };
        for (bw, base) in [(0u8, 40i64), (6, 10), (20, -3), (64, i64::MIN)] {
            for n in ROW_COUNTS {
                let vals = deltas(n, bw, 77);
                let bytes = packed(&vals, bw);
                let lanes = PackedLanes::new(&bytes, n, bw).unwrap();
                let decoded: Vec<i64> = vals.iter().map(|&d| add_base(base, d)).collect();
                for threshold in [
                    i64::MIN,
                    base.saturating_sub(1),
                    base,
                    base.saturating_add(25),
                    base.saturating_add(63),
                    -4,
                    i64::MAX,
                ] {
                    for pred in preds(threshold) {
                        let bits = eval_fastlanes_1024_cmp_bitmap(lanes, base, &pred);
                        assert_eq!(bits.len(), n);
                        for (i, &v) in decoded.iter().enumerate() {
                            assert_eq!(bits.is_set(i), pred.matches(v), "{pred:?} bw {bw} n {n}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn aggregates_match_decoded_values() {
        for bw in [0u8, 5, 31, 54, 60, 64] {
            for n in ROW_COUNTS {
                let vals = deltas(n, bw, 3);
                let bytes = packed(&vals, bw);
                let lanes = PackedLanes::new(&bytes, n, bw).unwrap();
                // Writers pick `base` as the page minimum, so `base + delta` never wraps.
                let base = if bw == 64 { i64::MIN } else { -7 };
                let mut validity = MutableBitmap::with_capacity(n);
                for i in 0..n {
                    validity.push(i % 5 != 2);
                }
                let validity = validity.freeze();
                for valid in [None, Some(&validity)] {
                    let mut want = FlSummary::default();
                    for (i, &d) in vals.iter().enumerate() {
                        if valid.is_none_or(|v| v.is_set(i)) {
                            want.push(add_base(base, d));
                        }
                    }
                    assert_eq!(
                        aggregate_fastlanes_1024_i64(lanes, base, valid),
                        want,
                        "bw {bw} n {n}"
                    );
                }
            }
        }
    }

    #[test]
    fn rejects_truncated_payloads_and_invalid_widths() {
        let vals = deltas(1_500, 9, 1);
        let bytes = packed(&vals, 9);
        for cut in [0, 1, bytes.len() / 2, bytes.len() - 1] {
            assert!(
                PackedLanes::new(&bytes[..cut], 1_500, 9).is_err(),
                "cut {cut}"
            );
        }
        assert!(PackedLanes::new(&bytes, 1_500, 65).is_err());
        assert!(PackedLanes::new(&bytes, usize::MAX, 64).is_err());
        assert_eq!(
            PackedLanes::new(&bytes, 1_500, 9).unwrap().byte_len(),
            bytes.len()
        );
    }
}
