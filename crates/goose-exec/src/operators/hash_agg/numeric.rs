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

use std::ops::Range;
use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::Vector;

use super::AggSpec;
use super::DecimalAverage;
use super::HashAggMode;
use crate::error::ExecError;

/// Contiguous 32-byte accumulator for wide decimal SUM/AVG, reusing the 8-byte alignment
/// padding of `WideDecimal` (`low: u128, high: i64`) to store `count: u64` in one cache line.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct DecimalLimbState {
    low: u128,
    high: i64,
    count: u64,
}

impl DecimalLimbState {
    #[cfg(test)]
    #[inline]
    fn from_total(total: WideDecimal, count: u64) -> Self {
        Self {
            low: total.low,
            high: total.high,
            count,
        }
    }

    #[inline]
    fn total(self) -> WideDecimal {
        WideDecimal {
            low: self.low,
            high: self.high,
        }
    }

    #[inline]
    fn set_total(&mut self, total: WideDecimal) {
        self.low = total.low;
        self.high = total.high;
    }

    #[inline]
    fn add_value(&mut self, value: i128) {
        let mut total = self.total();
        total.add(value);
        self.set_total(total);
        self.count += 1;
    }

    #[inline]
    fn merge_total(&mut self, other: WideDecimal, count: u64) {
        let mut total = self.total();
        total.merge(other);
        self.set_total(total);
        self.count += count;
    }

    #[inline]
    fn sub_value(&mut self, value: i128) {
        let mut total = self.total();
        total.sub(value);
        self.set_total(total);
    }
}

/// Contiguous 24-byte Welford state keeping `(count, mean, m2)` in a single cache line.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct StddevState {
    count: u64,
    mean: f64,
    m2: f64,
}

const _: () = {
    assert!(std::mem::size_of::<DecimalLimbState>() == 32);
    assert!(std::mem::size_of::<StddevState>() == 24);
};

pub(super) enum NumericAcc {
    DecimalSum {
        sums: Vec<i128>,
        flags: Vec<u8>,
    },
    DecimalLimbs {
        sum: bool,
        states: Vec<DecimalLimbState>,
        scale: i8,
    },
    Stddev {
        states: Vec<StddevState>,
    },
    DecimalExtremum {
        values: Vec<i128>,
        valid: Vec<u8>,
        min: bool,
    },
}

impl NumericAcc {
    pub(super) fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::DecimalSum { sums, flags } => sums
                .capacity()
                .saturating_mul(std::mem::size_of::<i128>())
                .saturating_add(flags.capacity()),
            Self::DecimalLimbs { states, .. } => states
                .capacity()
                .saturating_mul(std::mem::size_of::<DecimalLimbState>()),
            Self::Stddev { states } => states
                .capacity()
                .saturating_mul(std::mem::size_of::<StddevState>()),
            Self::DecimalExtremum { values, valid, .. } => values
                .capacity()
                .saturating_mul(std::mem::size_of::<i128>())
                .saturating_add(valid.capacity()),
        }
    }
}

/// The sum of at most u64::MAX signed i128 coefficients fits in 192 bits.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default)]
pub struct WideDecimal {
    low: u128,
    high: i64,
}

impl WideDecimal {
    const RADIX: u128 = 10_000_000_000_000_000_000;

    #[inline]
    pub(crate) fn add(&mut self, value: i128) {
        self.merge(Self {
            low: value as u128,
            high: (value >> 127) as i64,
        });
    }

    #[inline]
    pub(crate) fn sub(&mut self, value: i128) {
        let (low, borrow) = self.low.overflowing_sub(value as u128);
        self.low = low;
        self.high = self
            .high
            .wrapping_sub((value >> 127) as i64)
            .wrapping_sub(i64::from(borrow));
    }

    #[inline]
    pub(super) fn merge(&mut self, other: Self) {
        let (low, carry) = self.low.overflowing_add(other.low);
        self.low = low;
        self.high = self
            .high
            .wrapping_add(other.high)
            .wrapping_add(i64::from(carry));
    }

    fn negated(self) -> Self {
        let low = self.low.wrapping_neg();
        Self {
            low,
            high: (!self.high).wrapping_add(i64::from(low == 0)),
        }
    }

    fn narrow(self) -> Option<i128> {
        let v = self.low as i128;
        (self.high == (v >> 127) as i64).then_some(v)
    }

    pub(crate) fn sum(self) -> exn::Result<i128, ExecError> {
        self.narrow()
            .filter(|v| v.unsigned_abs() < 10u128.pow(38))
            .ok_or_else(|| exn::Exn::new(ExecError::overflow("Decimal SUM overflow")))
    }

    pub(crate) fn coefficient(self) -> f64 {
        if let Some(v) = self.narrow() {
            return v as f64;
        }
        let negative = self.high < 0;
        let mag = if negative { self.negated() } else { self };
        let value = (mag.high as u64 as f64) * 2f64.powi(128) + mag.low as f64;
        if negative {
            -value
        } else {
            value
        }
    }

    // Preserve the existing two DECIMAL(38) columns on the wire. Common small
    // coefficients bypass long division in both directions.
    pub(super) fn parts(self) -> (i128, i128) {
        if let Some(v) = self.narrow() {
            if v.unsigned_abs() < Self::RADIX {
                return (v, 0);
            }
            return (v % Self::RADIX as i128, v / Self::RADIX as i128);
        }
        let negative = self.high < 0;
        let mag = if negative { self.negated() } else { self };
        let mut rem = mag.high as u64 as u128;
        let mut quotient = 0u128;
        for limb in [(mag.low >> 64) as u64, mag.low as u64] {
            let word = (rem << 64) | u128::from(limb);
            quotient = (quotient << 64) | (word / Self::RADIX);
            rem = word % Self::RADIX;
        }
        let sign = if negative { -1 } else { 1 };
        (rem as i128 * sign, quotient as i128 * sign)
    }

    pub(super) fn from_parts(low: i128, high: i128) -> Self {
        let mut sum = Self::default();
        if high != 0 {
            let mag = high.unsigned_abs();
            let bottom = u128::from(mag as u64) * Self::RADIX;
            let top = (mag >> 64) * Self::RADIX + (bottom >> 64);
            sum = Self {
                low: (top << 64) | u128::from(bottom as u64),
                high: (top >> 64) as i64,
            };
            if high < 0 {
                sum = sum.negated();
            }
        }
        sum.add(low);
        sum
    }
}

// Independent partials let a driver work on repeated group IDs without waiting
// for the carry chain of the preceding row. All partials use the full width.
const SMALL_DECIMAL_GROUPS: usize = 16;
pub(super) type DecimalGroupCounts = [u64; SMALL_DECIMAL_GROUPS];

fn update_small_decimal_groups<T: Copy + Default>(
    states: &mut [DecimalLimbState],
    values: &[i128],
    rows: impl Iterator<Item = (usize, usize)>,
    add: impl Fn(&mut T, i128),
    merge: impl Fn(&mut WideDecimal, T),
) {
    const LANES: usize = 4;
    let mut sums = [T::default(); SMALL_DECIMAL_GROUPS * LANES];
    let mut seen = [0_u64; SMALL_DECIMAL_GROUPS * LANES];
    for (position, (group, row)) in rows.enumerate() {
        let slot = group * LANES + position % LANES;
        add(&mut sums[slot], values[row]);
        seen[slot] += 1;
    }
    for (group, state) in states.iter_mut().enumerate() {
        let mut total = state.total();
        let mut count = state.count;
        for lane in 0..LANES {
            let slot = group * LANES + lane;
            merge(&mut total, sums[slot]);
            count += seen[slot];
        }
        state.set_total(total);
        state.count = count;
    }
}

const SUM_VALID: u8 = 1;
const SUM_OVERFLOW: u8 = 2;

fn add_sum(sum: &mut i128, flags: &mut u8, value: i128) {
    let (next, wrapped) = sum.overflowing_add(value);
    *sum = next;
    *flags |= SUM_VALID | if wrapped { SUM_OVERFLOW } else { 0 };
}

fn add_extreme(dst: &mut i128, valid: &mut u8, min: bool, value: i128) {
    if *valid == 0 || (min && value < *dst) || (!min && value > *dst) {
        *dst = value;
        *valid = 1;
    }
}

#[inline]
pub(super) fn add_variance(n: &mut u64, mean: &mut f64, m2: &mut f64, value: f64) {
    // For any finite first observation from zeroed state: delta = value, mean = 0.0 + value
    // (canonicalizing -0.0 to +0.0 identically to IEEE-754 `0.0 + (-0.0) / 1.0`), and m2 stays
    // +0.0. Non-finite inputs fall through so `Inf - Inf = NaN` still propagates into `m2`.
    if *n == 0 && value.is_finite() {
        *n = 1;
        *mean = 0.0 + value;
        return;
    }
    *n += 1;
    let delta = value - *mean;
    *mean += delta / *n as f64;
    *m2 += delta * (value - *mean);
}

pub(super) fn nonnegative_variance(value: f64) -> f64 {
    if value <= 0.0 {
        0.0
    } else {
        value
    }
}

/// Apply the merge weight before forming a product that can overflow or underflow.
pub(super) fn weighted_product(a: f64, b: f64, weight: f64) -> f64 {
    if (a.abs() > b.abs()) == (weight < 1.0) {
        (a * weight) * b
    } else {
        a * (b * weight)
    }
}

pub(super) fn merge_variance(n: &mut u64, mean: &mut f64, m2: &mut f64, b: u64, bm: f64, bs: f64) {
    if *n == 0 {
        *n = b;
        *mean = bm;
        *m2 = bs;
    } else if b != 0 {
        let total = *n + b;
        let delta = bm - *mean;
        let right = b as f64 / total as f64;
        *m2 += bs + weighted_product(delta, delta, *n as f64 * right);
        *mean += delta * right;
        *n = total;
    }
}

impl NumericAcc {
    pub(super) fn new(spec: &AggSpec) -> Option<Self> {
        Some(match (&spec.func, &spec.input_type) {
            (AggFunc::Sum, DataType::Decimal(..)) if !spec.wide_decimal_sum => Self::DecimalSum {
                sums: vec![],
                flags: vec![],
            },
            (AggFunc::Sum | AggFunc::Avg, DataType::Decimal(_, scale)) => Self::DecimalLimbs {
                sum: spec.func == AggFunc::Sum,
                states: vec![],
                scale: *scale,
            },
            (AggFunc::Min | AggFunc::Max, DataType::Decimal(..)) => Self::DecimalExtremum {
                values: vec![],
                valid: vec![],
                min: spec.func == AggFunc::Min,
            },
            (AggFunc::StddevSamp, dt) if dt.is_numeric() => Self::Stddev { states: vec![] },
            _ => return None,
        })
    }

    pub(super) fn push(&mut self) {
        match self {
            Self::DecimalSum { sums, flags } => {
                sums.push(0);
                flags.push(0);
            }
            Self::DecimalLimbs { states, .. } => {
                states.push(DecimalLimbState::default());
            }
            Self::Stddev { states } => {
                states.push(StddevState::default());
            }
            Self::DecimalExtremum { values, valid, .. } => {
                values.push(0);
                valid.push(0);
            }
        }
    }

    pub(super) fn reserve(&mut self, extra: usize) {
        match self {
            Self::DecimalSum { sums, flags } => {
                sums.reserve(extra);
                flags.reserve(extra);
            }
            Self::DecimalLimbs { states, .. } => {
                states.reserve(extra);
            }
            Self::Stddev { states } => {
                states.reserve(extra);
            }
            Self::DecimalExtremum { values, valid, .. } => {
                values.reserve(extra);
                valid.reserve(extra);
            }
        }
    }

    pub(super) fn merge(&mut self, d: usize, other: &Self, s: usize) {
        match (self, other) {
            (Self::DecimalSum { sums, flags }, Self::DecimalSum { sums: b, flags: bv }) => {
                if bv[s] != 0 {
                    add_sum(&mut sums[d], &mut flags[d], b[s]);
                    flags[d] |= bv[s];
                }
            }
            (
                Self::DecimalLimbs { states, .. },
                Self::DecimalLimbs {
                    states: other_states,
                    ..
                },
            ) => {
                let src = other_states[s];
                states[d].merge_total(src.total(), src.count);
            }
            (Self::Stddev { states }, Self::Stddev { states: other }) => {
                let dst = &mut states[d];
                let src = other[s];
                merge_variance(
                    &mut dst.count,
                    &mut dst.mean,
                    &mut dst.m2,
                    src.count,
                    src.mean,
                    src.m2,
                );
            }
            (
                Self::DecimalExtremum { values, valid, min },
                Self::DecimalExtremum {
                    values: b,
                    valid: bv,
                    ..
                },
            ) => {
                if bv[s] != 0 {
                    add_extreme(&mut values[d], &mut valid[d], *min, b[s]);
                }
            }
            _ => unreachable!("aggregate layout must match"),
        }
    }

    pub(super) fn add_scalar(&mut self, gid: usize, value: &ScalarValue) {
        match (self, value) {
            (Self::DecimalSum { sums, flags }, ScalarValue::Decimal128(v, ..)) => {
                add_sum(&mut sums[gid], &mut flags[gid], *v);
            }
            (Self::DecimalLimbs { states, .. }, ScalarValue::Decimal128(v, ..)) => {
                states[gid].add_value(*v);
            }
            (Self::DecimalExtremum { values, valid, min }, ScalarValue::Decimal128(v, ..)) => {
                add_extreme(&mut values[gid], &mut valid[gid], *min, *v)
            }
            (Self::Stddev { states }, v) => {
                if let Ok(ScalarValue::Float64(x)) = v.cast_to(&DataType::Float64) {
                    let s = &mut states[gid];
                    add_variance(&mut s.count, &mut s.mean, &mut s.m2, x);
                }
            }
            _ => {}
        }
    }

    /// Fold an unfiltered input into registers, updating the single group once per batch.
    pub(super) fn update_dense_decimal(&mut self, flat: &FlatVector, len: usize) -> bool {
        let FlatVector::Decimal128 {
            values,
            nulls: None,
            ..
        } = flat
        else {
            return false;
        };
        let input = &values[..len];
        match self {
            Self::DecimalSum { sums, flags } => {
                let mut total = sums[0];
                let mut state = flags[0];
                for &value in input {
                    add_sum(&mut total, &mut state, value);
                }
                sums[0] = total;
                flags[0] = state;
            }
            Self::DecimalLimbs { states, .. } => {
                let mut total = states[0].total();
                if let Some(partial) = input.iter().try_fold(0i128, |sum, &v| sum.checked_add(v)) {
                    total.add(partial);
                } else {
                    for &value in input {
                        total.add(value);
                    }
                }
                states[0].set_total(total);
                states[0].count += input.len() as u64;
            }
            _ => return false,
        }
        true
    }

    /// A narrow SUM and a wide AVG of the same selected values can share a single
    /// grouped pass. The change in SUM is exactly the contribution to AVG unless
    /// a prefix wraps. In that case both original accumulators are still untouched.
    pub(super) fn update_decimal_pair(
        &mut self,
        avg: &mut Self,
        flat: &FlatVector,
        gids: &[u32],
        rows: &[usize],
    ) -> Option<DecimalGroupCounts> {
        let (
            Self::DecimalSum { sums, flags, .. },
            Self::DecimalLimbs {
                sum: false, states, ..
            },
            FlatVector::Decimal128 { values, nulls, .. },
        ) = (self, avg, flat)
        else {
            return None;
        };
        if sums.len() > SMALL_DECIMAL_GROUPS {
            return None;
        }
        let mut next = [0i128; SMALL_DECIMAL_GROUPS];
        next[..sums.len()].copy_from_slice(sums);
        let mut seen = [0u64; SMALL_DECIMAL_GROUPS];
        let mut wrapped = false;
        for (i, &group) in gids.iter().enumerate() {
            let row = if rows.is_empty() { i } else { rows[i] };
            if nulls.as_ref().is_some_and(|mask| !mask.is_set(row)) {
                continue;
            }
            let g = group as usize;
            let (total, overflow) = next[g].overflowing_add(values[row]);
            next[g] = total;
            wrapped |= overflow;
            seen[g] += 1;
        }
        if wrapped {
            return None;
        }
        for (g, sum) in sums.iter_mut().enumerate() {
            states[g].sub_value(*sum);
            let mut total = states[g].total();
            total.add(next[g]);
            states[g].set_total(total);
            states[g].count += seen[g];
            *sum = next[g];
            flags[g] |= u8::from(seen[g] != 0);
        }
        Some(seen)
    }

    pub(super) fn update(&mut self, flat: &FlatVector, rows: impl Iterator<Item = (usize, usize)>) {
        let (input_rows, max_rows) = rows.size_hint();
        match flat.nulls() {
            Some(valid) => self.update_valid(
                flat,
                input_rows,
                max_rows,
                rows.filter(|&(_, row)| valid.is_set(row)),
            ),
            None => self.update_valid(flat, input_rows, max_rows, rows),
        }
    }

    fn update_valid(
        &mut self,
        flat: &FlatVector,
        input_rows: usize,
        max_rows: Option<usize>,
        rows: impl Iterator<Item = (usize, usize)>,
    ) {
        match (self, flat) {
            (Self::DecimalSum { sums, flags }, FlatVector::Decimal128 { values, .. }) => {
                let mut rows = rows.peekable();
                while let Some((group, row)) = rows.next() {
                    // Keep a contiguous run in registers. Accumulate in input order
                    // so a wrapped prefix is visible even after later cancellation.
                    let mut total = sums[group];
                    let mut state = flags[group];
                    add_sum(&mut total, &mut state, values[row]);
                    while let Some((_, row)) = rows.next_if(|&(next, _)| next == group) {
                        add_sum(&mut total, &mut state, values[row]);
                    }
                    sums[group] = total;
                    flags[group] = state;
                }
            }
            (Self::DecimalLimbs { states, .. }, FlatVector::Decimal128 { values, .. }) => {
                if states.len() <= SMALL_DECIMAL_GROUPS && input_rows >= 512 {
                    // A selected row may repeat. Bound the full batch contribution
                    // using physical coefficients, regardless of declared precision.
                    let bound = max_rows.map_or(u128::MAX, |n| {
                        goose_vector::kernels::decimal_magnitude_bound(values)
                            .saturating_mul(n as u128)
                    });
                    if bound <= i64::MAX as u128 {
                        update_small_decimal_groups(
                            states,
                            values.as_slice(),
                            rows,
                            |s: &mut i64, v| *s += v as i64,
                            |dest, v| dest.add(i128::from(v)),
                        );
                    } else if bound <= i128::MAX as u128 {
                        update_small_decimal_groups(
                            states,
                            values.as_slice(),
                            rows,
                            |s: &mut i128, v| *s += v,
                            WideDecimal::add,
                        );
                    } else {
                        update_small_decimal_groups(
                            states,
                            values.as_slice(),
                            rows,
                            WideDecimal::add,
                            WideDecimal::merge,
                        );
                    }
                    return;
                }
                for (g, r) in rows {
                    states[g].add_value(values[r]);
                }
            }
            (
                Self::DecimalExtremum { values, valid, min },
                FlatVector::Decimal128 { values: input, .. },
            ) => {
                for (g, r) in rows {
                    add_extreme(&mut values[g], &mut valid[g], *min, input[r]);
                }
            }
            (Self::Stddev { states }, input) => {
                let mut visit = |g: usize, x| {
                    let s = &mut states[g];
                    add_variance(&mut s.count, &mut s.mean, &mut s.m2, x);
                };
                match input {
                    FlatVector::Int32 { values, .. } => {
                        rows.for_each(|(g, r)| visit(g, values[r] as f64))
                    }
                    FlatVector::Int64 { values, .. } => {
                        rows.for_each(|(g, r)| visit(g, values[r] as f64))
                    }
                    FlatVector::Float32 { values, .. } => {
                        rows.for_each(|(g, r)| visit(g, values[r] as f64))
                    }
                    FlatVector::Float64 { values, .. } => {
                        rows.for_each(|(g, r)| visit(g, values[r]))
                    }
                    FlatVector::Decimal128 { values, scale, .. } => {
                        let divisor = 10f64.powi((*scale).into());
                        rows.for_each(|(g, r)| visit(g, values[r] as f64 / divisor));
                    }
                    _ => unreachable!("numeric aggregate argument"),
                }
            }
            _ => unreachable!("decimal aggregate argument"),
        }
    }

    pub(super) fn merge_partials(
        &mut self,
        cols: &[Arc<Vector>],
        rows: impl Iterator<Item = (usize, usize)>,
    ) -> exn::Result<usize, ExecError> {
        let flat = |i: usize| match cols.get(i).map(Arc::as_ref) {
            Some(Vector::Flat(f)) => Ok(f),
            _ => Err(ExecError::internal("Missing numeric partial state")),
        };
        match self {
            Self::DecimalSum { .. } | Self::DecimalExtremum { .. } => {
                self.update(flat(0)?, rows);
                Ok(1)
            }
            Self::DecimalLimbs { states, sum, .. } => {
                let (l, h, c) = if *sum { (1, 2, 0) } else { (0, 1, 2) };
                let (
                    FlatVector::Decimal128 { values: lows, .. },
                    FlatVector::Decimal128 { values: highs, .. },
                    FlatVector::Int64 { values: ns, .. },
                ) = (flat(l)?, flat(h)?, flat(c)?)
                else {
                    return Err(exn::Exn::new(ExecError::invalid_sql(
                        "Invalid decimal partial state",
                    )));
                };
                let (lo, hi, n) = (flat(l)?.nulls(), flat(h)?.nulls(), flat(c)?.nulls());
                for (g, r) in rows {
                    if lo.is_some_and(|b| !b.is_set(r))
                        || hi.is_some_and(|b| !b.is_set(r))
                        || n.is_some_and(|b| !b.is_set(r))
                    {
                        continue;
                    }
                    let count = u64::try_from(ns[r])
                        .map_err(|_| ExecError::internal("Negative partial aggregate count"))?;
                    states[g].merge_total(WideDecimal::from_parts(lows[r], highs[r]), count);
                }
                Ok(3)
            }
            Self::Stddev { states } => {
                let (
                    FlatVector::Int64 { values: ns, .. },
                    FlatVector::Float64 { values: ms, .. },
                    FlatVector::Float64 { values: ss, .. },
                ) = (flat(0)?, flat(1)?, flat(2)?)
                else {
                    return Err(exn::Exn::new(ExecError::invalid_sql(
                        "Invalid variance partial state",
                    )));
                };
                let (n, m, s) = (flat(0)?.nulls(), flat(1)?.nulls(), flat(2)?.nulls());
                for (g, r) in rows {
                    if n.is_some_and(|b| !b.is_set(r))
                        || m.is_some_and(|b| !b.is_set(r))
                        || s.is_some_and(|b| !b.is_set(r))
                    {
                        continue;
                    }
                    let count = u64::try_from(ns[r])
                        .map_err(|_| ExecError::internal("Negative partial aggregate count"))?;
                    let dst = &mut states[g];
                    merge_variance(
                        &mut dst.count,
                        &mut dst.mean,
                        &mut dst.m2,
                        count,
                        ms[r],
                        ss[r],
                    );
                }
                Ok(3)
            }
        }
    }

    pub(super) fn emit(
        &self,
        range: Range<usize>,
        spec: &AggSpec,
        mode: HashAggMode,
    ) -> exn::Result<Vec<Arc<Vector>>, ExecError> {
        fn validity(valid: impl ExactSizeIterator<Item = bool>) -> Option<Bitmap> {
            let mut bits = MutableBitmap::with_capacity(valid.len());
            let mut all = true;
            for v in valid {
                bits.push(v);
                all &= v;
            }
            (!all).then(|| bits.freeze())
        }
        let dec = |vals: &[i128], precision, scale, nulls| {
            Arc::new(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(vals),
                precision,
                scale,
                nulls,
            }))
        };
        Ok(match self {
            Self::DecimalSum { sums, flags } => {
                let DataType::Decimal(p, s) = spec.output_type else {
                    return Err(exn::Exn::new(ExecError::type_mismatch(
                        "Decimal SUM type mismatch",
                    )));
                };
                if flags[range.clone()].iter().any(|v| v & SUM_OVERFLOW != 0) {
                    return Err(exn::Exn::new(ExecError::overflow("Decimal SUM overflow")));
                }
                let limit = 10u128.pow(p.into());
                for &v in &sums[range.clone()] {
                    if v.unsigned_abs() >= limit {
                        return Err(exn::Exn::new(ExecError::overflow(format!(
                            "DECIMAL({p},{s}) overflow"
                        ))));
                    }
                }
                vec![dec(
                    &sums[range.clone()],
                    p,
                    s,
                    validity(range.map(|i| flags[i] != 0)),
                )]
            }
            Self::DecimalExtremum { values, valid, .. } => {
                let DataType::Decimal(p, s) = spec.output_type else {
                    return Err(exn::Exn::new(ExecError::type_mismatch(
                        "Decimal extremum type mismatch",
                    )));
                };
                vec![dec(
                    &values[range.clone()],
                    p,
                    s,
                    validity(range.map(|i| valid[i] != 0)),
                )]
            }
            Self::DecimalLimbs { states, scale, sum } if mode == HashAggMode::Partial => {
                let slice = &states[range];
                let mut lows = MutableBuffer::with_capacity(slice.len());
                let mut highs = MutableBuffer::with_capacity(slice.len());
                let mut counts = MutableBuffer::with_capacity(slice.len());
                for state in slice {
                    let (lo, hi) = state.total().parts();
                    lows.push(lo);
                    highs.push(hi);
                    counts.push(state.count as i64);
                }
                let low = Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: lows.freeze(),
                    precision: 38,
                    scale: *scale,
                    nulls: None,
                }));
                let high = Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: highs.freeze(),
                    precision: 38,
                    scale: 0,
                    nulls: None,
                }));
                let count = Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: counts.freeze(),
                    nulls: None,
                }));
                if *sum {
                    vec![count, low, high]
                } else {
                    vec![low, high, count]
                }
            }
            Self::DecimalLimbs {
                states,
                scale,
                sum: true,
            } => {
                let slice = &states[range];
                let mut coefficients = MutableBuffer::with_capacity(slice.len());
                for state in slice {
                    coefficients.push(state.total().sum()?);
                }
                vec![Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: coefficients.freeze(),
                    precision: 38,
                    scale: *scale,
                    nulls: validity(slice.iter().map(|s| s.count != 0)),
                }))]
            }
            Self::DecimalLimbs { states, scale, .. } => {
                let slice = &states[range];
                let mut vals = MutableBuffer::with_capacity(slice.len());
                for state in slice {
                    vals.push(
                        DecimalAverage {
                            total: state.total(),
                            count: state.count,
                            scale: *scale,
                        }
                        .value()
                        .unwrap_or_default(),
                    );
                }
                vec![Arc::new(Vector::Flat(FlatVector::Float64 {
                    values: vals.freeze(),
                    nulls: validity(slice.iter().map(|s| s.count != 0)),
                }))]
            }
            Self::Stddev { states } if mode == HashAggMode::Partial => {
                let slice = &states[range];
                let mut counts = MutableBuffer::with_capacity(slice.len());
                let mut means = MutableBuffer::with_capacity(slice.len());
                let mut m2s = MutableBuffer::with_capacity(slice.len());
                for state in slice {
                    counts.push(state.count as i64);
                    means.push(state.mean);
                    m2s.push(state.m2);
                }
                vec![
                    Arc::new(Vector::Flat(FlatVector::Int64 {
                        values: counts.freeze(),
                        nulls: None,
                    })),
                    Arc::new(Vector::Flat(FlatVector::Float64 {
                        values: means.freeze(),
                        nulls: None,
                    })),
                    Arc::new(Vector::Flat(FlatVector::Float64 {
                        values: m2s.freeze(),
                        nulls: None,
                    })),
                ]
            }
            Self::Stddev { states } => {
                let slice = &states[range];
                let mut vals = MutableBuffer::with_capacity(slice.len());
                for state in slice {
                    vals.push(if state.count < 2 {
                        0.0
                    } else {
                        nonnegative_variance(state.m2 / (state.count - 1) as f64).sqrt()
                    });
                }
                vec![Arc::new(Vector::Flat(FlatVector::Float64 {
                    values: vals.freeze(),
                    nulls: validity(slice.iter().map(|s| s.count >= 2)),
                }))]
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::avg;
    use goose_ir::col;
    use goose_ir::max;
    use goose_ir::min;
    use goose_ir::sum;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_vector::RowVector;

    use super::super::DriverAggState;
    use super::super::HashAggExec;
    use super::*;
    use crate::metrics::OperatorMetrics;

    #[test]
    fn grouped_avg_preserves_wide_physical_coefficients() {
        let mut input = vec![1; 512];
        input[511] = i128::from(i64::MAX) + 1;
        let flat = FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&input),
            precision: 5,
            scale: 0,
            nulls: None,
        };
        let mut avg = NumericAcc::DecimalLimbs {
            sum: false,
            scale: 0,
            states: vec![DecimalLimbState::default()],
        };
        avg.update(&flat, (0..512).map(|row| (0, row)));
        assert!(matches!(avg, NumericAcc::DecimalLimbs { states, .. }
            if states[0].count == 512 && states[0].total().narrow() == Some(i128::from(i64::MAX) + 512)));
    }

    #[test]
    fn dense_decimal_prefix_retains_overflow_and_wide_cancellation() {
        let input = FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&[i128::MAX, 1, -1, 17]),
            precision: 38,
            scale: 0,
            nulls: None,
        };
        let mut narrow = NumericAcc::DecimalSum {
            sums: vec![0],
            flags: vec![0],
        };
        assert!(narrow.update_dense_decimal(&input, 0));
        assert!(matches!(&narrow, NumericAcc::DecimalSum { flags, .. } if flags[0] == 0));
        assert!(narrow.update_dense_decimal(&input, 3));
        assert!(matches!(&narrow, NumericAcc::DecimalSum { sums, flags }
            if sums[0] == i128::MAX && flags[0] == (SUM_VALID | SUM_OVERFLOW)));
        let mut merged = NumericAcc::DecimalSum {
            sums: vec![0, 0],
            flags: vec![0, 0],
        };
        merged.merge(0, &narrow, 0);
        let mut empty = NumericAcc::DecimalSum {
            sums: vec![],
            flags: vec![],
        };
        empty.push();
        merged.merge(1, &empty, 0);
        assert!(matches!(merged, NumericAcc::DecimalSum { sums, flags }
            if sums == [i128::MAX, 0] && flags == [SUM_VALID | SUM_OVERFLOW, 0]));
        let mut wide = NumericAcc::DecimalLimbs {
            states: vec![DecimalLimbState::default()],
            sum: true,
            scale: 0,
        };
        assert!(wide.update_dense_decimal(&input, 3));
        assert!(matches!(&wide, NumericAcc::DecimalLimbs { states, .. }
            if states[0].total().narrow() == Some(i128::MAX) && states[0].count == 3));
    }

    #[test]
    fn paired_decimal_prefix_overflow_leaves_both_prior_states_for_replay() {
        let mut sum = NumericAcc::DecimalSum {
            sums: vec![i128::MAX - 1],
            flags: vec![1],
        };
        let mut total = WideDecimal::default();
        total.add(9);
        let mut avg = NumericAcc::DecimalLimbs {
            sum: false,
            scale: 2,
            states: vec![DecimalLimbState::from_total(total, 3)],
        };
        // SUM and AVG start from different restored states. The two additions cancel
        // mathematically, but ordinary narrow SUM records the intermediate overflow.
        let flat = FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&[2, -2]),
            precision: 15,
            scale: 2,
            nulls: None,
        };
        assert!(sum
            .update_decimal_pair(&mut avg, &flat, &[0, 0], &[])
            .is_none());
        assert!(
            matches!(&sum, NumericAcc::DecimalSum { sums, flags } if sums[0] == i128::MAX - 1 && flags[0] == SUM_VALID)
        );
        assert!(
            matches!(&avg, NumericAcc::DecimalLimbs { states, .. } if states[0].total().narrow() == Some(9) && states[0].count == 3)
        );
        sum.update(&flat, [(0, 0), (0, 1)].into_iter());
        avg.update(&flat, [(0, 0), (0, 1)].into_iter());
        assert!(
            matches!(&sum, NumericAcc::DecimalSum { sums, flags } if sums[0] == i128::MAX - 1 && flags[0] == (SUM_VALID | SUM_OVERFLOW))
        );
        assert!(
            matches!(&avg, NumericAcc::DecimalLimbs { states, .. } if states[0].total().narrow() == Some(9) && states[0].count == 5)
        );
        assert_eq!(
            sum.update_decimal_pair(&mut avg, &flat, &[0], &[1])
                .unwrap()[0],
            1
        );
        assert!(
            matches!(&sum, NumericAcc::DecimalSum { sums, flags } if sums[0] == i128::MAX - 3 && flags[0] == (SUM_VALID | SUM_OVERFLOW))
        );
        assert!(
            matches!(&avg, NumericAcc::DecimalLimbs { states, .. } if states[0].total().narrow() == Some(7) && states[0].count == 6)
        );
    }

    #[test]
    fn empty_partial_accepts_extreme_constant_mean() {
        let (mut n, mut mean, mut m2) = (0, 0.0, 0.0);
        super::merge_variance(&mut n, &mut mean, &mut m2, 2, 1e180, 0.0);
        assert_eq!((n, mean, m2), (2, 1e180, 0.0));
        assert_eq!(super::nonnegative_variance(-0.0).to_bits(), 0);
        assert!(super::nonnegative_variance(f64::NAN).is_nan());
    }

    #[test]
    fn grouped_wide_partials_preserve_selection_nulls_and_signed_carries() {
        for precision in [12, 18, 19, 34, 38] {
            let limit = 10i128.pow(precision.into()) - 1;
            let values: Vec<_> = (0..4096)
                .map(|i| if i % 512 < 256 { limit } else { -limit })
                .collect();
            let valid: Vec<_> = (0..values.len()).map(|i| i % 13 != 0).collect();
            let input = FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&values),
                precision,
                scale: 0,
                nulls: Some(Bitmap::from_bools(&valid)),
            };
            for groups in [1, 4, 16, 17] {
                let selected = (0..values.len()).rev().step_by(2).map(|r| (r % groups, r));
                let mut expected = vec![WideDecimal::default(); groups];
                let mut seen = vec![0; groups];
                for (g, r) in selected.clone().filter(|&(_, r)| valid[r]) {
                    expected[g].add(values[r]);
                    seen[g] += 1;
                }
                let mut state = NumericAcc::DecimalLimbs {
                    sum: true,
                    states: vec![DecimalLimbState::default(); groups],
                    scale: 0,
                };
                state.update(&input, selected);
                let NumericAcc::DecimalLimbs { states, .. } = state else {
                    unreachable!()
                };
                for ((observed, expected_total), expected_count) in
                    states.iter().zip(expected).zip(seen)
                {
                    assert_eq!(observed.count, expected_count);
                    assert_eq!(observed.total().parts(), expected_total.parts());
                }
            }
        }
    }

    #[test]
    fn subtract_wide_coefficients_without_negating_i128_min() {
        let mut sum = WideDecimal::default();
        sum.add(i128::MAX);
        sum.add(i128::MAX);
        assert!(sum.narrow().is_none());
        sum.sub(i128::MAX);
        sum.sub(i128::MAX);
        sum.add(i128::MIN);
        sum.sub(i128::MIN);
        assert_eq!(sum.sum().unwrap(), 0);
    }

    #[test]
    fn wide_coefficient_cancels_after_signed_overflow_and_roundtrips_on_wire() {
        let limit = 10i128.pow(38);
        for sign in [-1, 1] {
            let mut acc = WideDecimal::default();
            acc.add(sign * (limit - 1));
            assert_eq!(acc.sum().unwrap(), sign * (limit - 1));
            acc.add(sign);
            assert!(acc.sum().is_err());
            acc.add(sign * (limit - 1));
            assert!(acc.narrow().is_none());
            let (lo, hi) = acc.parts();
            assert!(lo.unsigned_abs() < limit as u128 && hi.unsigned_abs() < limit as u128);
            let mut restored = WideDecimal::from_parts(lo, hi);
            assert_eq!(restored.coefficient() / 2., sign as f64 * limit as f64);
            restored.add(-sign * (limit - 1));
            restored.add(-sign * (limit - 1));
            assert_eq!(restored.sum().unwrap(), sign);
        }
    }
    #[test]
    fn wide_sum_checks_overflow_only_after_combining_all_selected_partials() {
        let schema = Schema::new(vec![Field::new("v", DataType::Decimal(38, 0), true)]);
        let spec = AggSpec::from_expr(&sum(col("v")), &schema).unwrap();
        let max = 10i128.pow(38) - 1;
        let mut dst = NumericAcc::new(&spec).unwrap();
        dst.push();
        assert!(dst.emit(0..1, &spec, HashAggMode::Final).unwrap()[0]
            .get_scalar(0)
            .is_null());
        for (i, coeff) in [max, -max, 1].into_iter().enumerate() {
            let mut src = NumericAcc::new(&spec).unwrap();
            src.push();
            for _ in 0..2 {
                src.add_scalar(0, &ScalarValue::Decimal128(coeff, 38, 0));
            }
            let states = src.emit(0..1, &spec, HashAggMode::Partial).unwrap();
            assert_eq!(
                dst.merge_partials(&states, std::iter::once((0, 0)))
                    .unwrap(),
                3
            );
            if i == 0 {
                assert!(dst
                    .emit(0..1, &spec, HashAggMode::Final)
                    .unwrap_err()
                    .message
                    .contains("overflow"));
            }
        }
        assert_eq!(
            dst.emit(0..1, &spec, HashAggMode::Final).unwrap()[0].get_scalar(0),
            ScalarValue::Decimal128(2, 38, 0)
        );
    }
    #[test]
    fn nullable_keys_and_numeric_partials_survive_partition_promotion() {
        let ty = DataType::Decimal(18, 2);
        for (decimal_key, width, date) in [
            (false, 3, false),
            (true, 1, false),
            (false, 2, false),
            (false, 2, true),
        ] {
            let keys = if decimal_key {
                vec![Field::new("k", ty.clone(), true)]
            } else {
                ["k", "b", "c"][..width]
                    .iter()
                    .map(|k| {
                        Field::new(
                            *k,
                            if date && *k == "b" {
                                DataType::Date32
                            } else {
                                DataType::Int32
                            },
                            true,
                        )
                    })
                    .collect()
            };
            let groups: Vec<_> = keys.iter().map(|f| col(&f.name)).collect();
            let mut fields = keys.clone();
            fields.push(Field::new("v", ty.clone(), true));
            let schema = Arc::new(Schema::new(fields));
            let args = [
                sum(col("v")),
                avg(col("v")),
                min(col("v")),
                max(col("v")),
                Expr::Aggregate {
                    func: AggFunc::StddevSamp,
                    args: vec![col("v")],

                    order_by: Vec::new(),
                    distinct: false,
                    filter: None,
                    data_type: DataType::Float64,
                },
            ];
            let specs: Vec<_> = args
                .iter()
                .map(|e| AggSpec::from_expr(e, &schema).unwrap())
                .collect();
            let mut fields = keys.clone();
            for (i, spec) in specs.iter().enumerate() {
                fields.extend(spec.partial_fields(i));
            }
            let partial_schema = Arc::new(Schema::new(fields));
            let partial = HashAggExec::new(
                groups.clone(),
                &args,
                &schema,
                HashAggMode::Partial,
                partial_schema.clone(),
                8,
                OperatorMetrics::new_arc(),
            )
            .unwrap();
            let mut states = vec![];
            for (batch_no, n) in [5000usize, 5000, 200].into_iter().enumerate() {
                let mut cols = vec![];
                for (ki, f) in keys.iter().enumerate() {
                    let vals = (0..n)
                        .map(|i| match (ki, decimal_key) {
                            (0, _) if i == 0 => ScalarValue::Null(f.data_type.clone()),
                            (0, true) => ScalarValue::Decimal128(i as i128, 18, 2),
                            (0, false) => ScalarValue::Int32(i as i32),
                            (_, _) if i % 3 == ki => ScalarValue::Null(f.data_type.clone()),
                            (_, _) if date => ScalarValue::Date32(ki as i32),
                            (_, _) => ScalarValue::Int32(ki as i32),
                        })
                        .collect::<Vec<_>>();
                    cols.push(Arc::new(Vector::from_scalars(&f.data_type, &vals).unwrap()));
                }
                let vals = (0..n)
                    .map(|i| {
                        if i == 1 {
                            ScalarValue::Null(ty.clone())
                        } else {
                            ScalarValue::Decimal128(100 * (batch_no as i128 + 1), 18, 2)
                        }
                    })
                    .collect::<Vec<_>>();
                cols.push(Arc::new(Vector::from_scalars(&ty, &vals).unwrap()));
                let batch = RowVector::new(schema.clone(), cols).unwrap();
                let mut state = partial.new_driver_state();
                partial.ingest_batch(&mut state, &batch).unwrap();
                assert_eq!(
                    matches!(
                        state,
                        DriverAggState::Row(super::super::AdaptiveState::Partitioned { .. })
                    ),
                    n > 4096
                );
                states.push(state);
            }
            let batches = partial.finalize_parallel(states, 4, 256).unwrap();
            let mut fields = keys.clone();
            fields.extend(
                specs
                    .iter()
                    .map(|s| Field::new(&s.name, s.output_type.clone(), true)),
            );
            let final_agg = HashAggExec::new(
                groups,
                &args,
                &partial_schema,
                HashAggMode::Final,
                Arc::new(Schema::new(fields)),
                8,
                OperatorMetrics::new_arc(),
            )
            .unwrap();
            let mut states: Vec<_> = (0..4).map(|_| final_agg.new_driver_state()).collect();
            for (i, b) in batches.iter().enumerate() {
                if date {
                    use goose_vector::DictionaryVector;
                    use goose_vector::SelectivityVector;
                    let indices = AlignedBuffer::from_slice(
                        &(0..b.num_rows as u32).rev().collect::<Vec<_>>(),
                    );
                    let cols = b
                        .columns
                        .iter()
                        .map(|v| {
                            Arc::new(Vector::Dictionary(DictionaryVector {
                                values: v.clone(),
                                indices: indices.clone(),
                                nulls: None,
                            }))
                        })
                        .collect();
                    let shuffled = RowVector::new(b.schema.clone(), cols).unwrap();
                    for parity in 0..2 {
                        let bits = (0..b.num_rows).map(|r| r % 2 == parity).collect::<Vec<_>>();
                        let part = shuffled
                            .clone()
                            .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(
                                &bits,
                            )));
                        final_agg
                            .ingest_batch(&mut states[(i + parity) % 4], &part)
                            .unwrap();
                    }
                } else {
                    final_agg.ingest_batch(&mut states[i % 4], b).unwrap();
                }
            }
            let out = final_agg.finalize_parallel(states, 4, 512).unwrap();
            let mut seen = vec![false; 5000];
            for b in out {
                for r in 0..b.num_rows {
                    let k = match b.column(0).get_scalar(r) {
                        ScalarValue::Null(_) => 0,
                        ScalarValue::Int32(v) => v as usize,
                        ScalarValue::Decimal128(v, ..) => v as usize,
                        _ => unreachable!(),
                    };
                    assert!(!std::mem::replace(&mut seen[k], true));
                    let vals = &b.get_row(r)[keys.len()..];
                    if k == 1 {
                        assert!(vals.iter().all(ScalarValue::is_null));
                        continue;
                    }
                    let n = if k < 200 { 3 } else { 2 };
                    assert_eq!(
                        vals[0],
                        ScalarValue::Decimal128(if n == 3 { 600 } else { 300 }, 38, 2)
                    );
                    assert_eq!(
                        vals[1],
                        ScalarValue::Float64(if n == 3 { 2.0 } else { 1.5 })
                    );
                    assert_eq!(vals[2], ScalarValue::Decimal128(100, 18, 2));
                    assert_eq!(vals[3], ScalarValue::Decimal128(n * 100, 18, 2));
                    assert_eq!(
                        vals[4],
                        ScalarValue::Float64(if n == 3 { 1.0 } else { 0.5f64.sqrt() })
                    );
                }
            }
            assert!(seen.iter().all(|v| *v));
        }
    }

    #[test]
    fn numeric_merge_partials_rejects_negative_counts() {
        let low = Arc::new(
            Vector::from_scalars(
                &DataType::Decimal(38, 0),
                &[ScalarValue::Decimal128(10, 38, 0)],
            )
            .unwrap(),
        );
        let high = Arc::new(
            Vector::from_scalars(
                &DataType::Decimal(38, 0),
                &[ScalarValue::Decimal128(0, 38, 0)],
            )
            .unwrap(),
        );
        let neg =
            Arc::new(Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(-1)]).unwrap());

        let mut avg = NumericAcc::DecimalLimbs {
            sum: false,
            states: vec![DecimalLimbState::default()],
            scale: 2,
        };
        let err = avg
            .merge_partials(
                &[Arc::clone(&low), Arc::clone(&high), Arc::clone(&neg)],
                std::iter::once((0, 0)),
            )
            .unwrap_err();
        assert!(err.message.contains("Negative partial aggregate count"));
        if let NumericAcc::DecimalLimbs { states, .. } = avg {
            assert_eq!(states[0].total().parts(), (0, 0));
            assert_eq!(states[0].count, 0);
        }

        let mut wide_sum = NumericAcc::DecimalLimbs {
            sum: true,
            states: vec![DecimalLimbState::default()],
            scale: 2,
        };
        let err = wide_sum
            .merge_partials(&[Arc::clone(&neg), low, high], std::iter::once((0, 0)))
            .unwrap_err();
        assert!(err.message.contains("Negative partial aggregate count"));
        if let NumericAcc::DecimalLimbs { states, .. } = wide_sum {
            assert_eq!(states[0].total().parts(), (0, 0));
            assert_eq!(states[0].count, 0);
        }

        let mut stddev = NumericAcc::Stddev {
            states: vec![StddevState::default()],
        };
        let stddev_states = [
            Arc::new(Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(-1)]).unwrap()),
            Arc::new(
                Vector::from_scalars(&DataType::Float64, &[ScalarValue::Float64(1.0)]).unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(&DataType::Float64, &[ScalarValue::Float64(0.0)]).unwrap(),
            ),
        ];
        let err = stddev
            .merge_partials(&stddev_states, std::iter::once((0, 0)))
            .unwrap_err();
        assert!(err.message.contains("Negative partial aggregate count"));
    }

    #[test]
    fn aos_stddev_and_decimal_limbs_match_reference_bit_for_bit() {
        fn ref_add_variance(n: &mut u64, mean: &mut f64, m2: &mut f64, value: f64) {
            *n += 1;
            let delta = value - *mean;
            *mean += delta / *n as f64;
            *m2 += delta * (value - *mean);
        }

        // 1. Single-observation (n=1) bit-for-bit parity across extremes, signed zeros, subnormals,
        //    infinities, and NaN.
        let extremes = [
            0.0_f64,
            -0.0_f64,
            1.0,
            -42.75,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            f64::MAX,
            f64::MIN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
        ];
        for &x in &extremes {
            let (mut rn, mut rm, mut rs) = (0u64, 0.0f64, 0.0f64);
            ref_add_variance(&mut rn, &mut rm, &mut rs, x);
            let (mut an, mut am, mut as2) = (0u64, 0.0f64, 0.0f64);
            add_variance(&mut an, &mut am, &mut as2, x);
            assert_eq!(an, rn);
            assert_eq!(am.is_nan(), rm.is_nan());
            if !rm.is_nan() {
                assert_eq!(am.to_bits(), rm.to_bits(), "mean bits diverged for {x:?}");
            }
            assert_eq!(as2.is_nan(), rs.is_nan());
            if !rs.is_nan() {
                assert_eq!(as2.to_bits(), rs.to_bits(), "m2 bits diverged for {x:?}");
            }
        }

        // 2. Multi-group Stddev differential check (n=0 all-NULL, n=1, n=2..=5, extremes, partial
        //    emit -> merge_partials -> final emit).
        let group_inputs: Vec<Vec<Option<f64>>> = vec![
            vec![None, None],
            vec![None, Some(-0.0), None],
            vec![Some(1e308)],
            vec![Some(f64::INFINITY)],
            vec![Some(f64::NAN), Some(5.0)],
            vec![Some(10.0), Some(10.0), Some(10.0)],
            vec![Some(-1e150), None, Some(1e150), Some(0.0)],
            vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0), Some(1000.0)],
        ];
        let mut flat_vals = Vec::new();
        let mut flat_valid = Vec::new();
        let mut row_groups = Vec::new();
        for (g, seq) in group_inputs.iter().enumerate() {
            for &opt in seq {
                row_groups.push(g);
                match opt {
                    Some(v) => {
                        flat_vals.push(v);
                        flat_valid.push(true);
                    }
                    None => {
                        flat_vals.push(0.0);
                        flat_valid.push(false);
                    }
                }
            }
        }
        let flat = FlatVector::Float64 {
            values: AlignedBuffer::from_slice(&flat_vals),
            nulls: Some(Bitmap::from_bools(&flat_valid)),
        };
        let mut aos = NumericAcc::Stddev {
            states: vec![StddevState::default(); group_inputs.len()],
        };
        aos.update(
            &flat,
            row_groups.iter().copied().enumerate().map(|(r, g)| (g, r)),
        );

        let schema = Schema::new(vec![Field::new("x", DataType::Float64, true)]);
        let stddev_spec = AggSpec::from_expr(
            &Expr::Aggregate {
                func: AggFunc::StddevSamp,
                args: vec![col("x")],
                order_by: Vec::new(),
                distinct: false,
                filter: None,
                data_type: DataType::Float64,
            },
            &schema,
        )
        .unwrap();
        let partials = aos
            .emit(0..group_inputs.len(), &stddev_spec, HashAggMode::Partial)
            .unwrap();
        let mut merged = NumericAcc::Stddev {
            states: vec![StddevState::default(); group_inputs.len()],
        };
        assert_eq!(
            merged
                .merge_partials(&partials, (0..group_inputs.len()).map(|g| (g, g)))
                .unwrap(),
            3
        );
        let final_col = &merged
            .emit(0..group_inputs.len(), &stddev_spec, HashAggMode::Final)
            .unwrap()[0];

        for (g, seq) in group_inputs.iter().enumerate() {
            let (mut rn, mut rm, mut rs) = (0u64, 0.0f64, 0.0f64);
            for v in seq.iter().flatten() {
                ref_add_variance(&mut rn, &mut rm, &mut rs, *v);
            }
            let (NumericAcc::Stddev { states: aos_s }, NumericAcc::Stddev { states: m_s }) =
                (&aos, &merged)
            else {
                unreachable!()
            };
            for st in [aos_s[g], m_s[g]] {
                assert_eq!(st.count, rn);
                assert_eq!(st.mean.is_nan(), rm.is_nan());
                if !rm.is_nan() {
                    assert_eq!(st.mean.to_bits(), rm.to_bits(), "group {g} mean mismatch");
                }
                assert_eq!(st.m2.is_nan(), rs.is_nan());
                if !rs.is_nan() {
                    assert_eq!(st.m2.to_bits(), rs.to_bits(), "group {g} m2 mismatch");
                }
            }
            if rn < 2 {
                assert!(final_col.get_scalar(g).is_null());
            } else {
                let expected = nonnegative_variance(rs / (rn - 1) as f64).sqrt();
                let ScalarValue::Float64(actual) = final_col.get_scalar(g) else {
                    panic!("expected Float64 at group {g}");
                };
                assert_eq!(actual.is_nan(), expected.is_nan());
                if !expected.is_nan() {
                    assert_eq!(actual.to_bits(), expected.to_bits());
                }
            }
        }

        // 3. Multi-group DecimalLimbs (>16 groups, bypassing SMALL_DECIMAL_GROUPS) differential
        //    check across n=0 (NULL), n=1, wide carry/cancellation, partial -> merge -> final AVG.
        let groups = 20usize;
        let limit = 10i128.pow(37);
        let mut dec_vals = Vec::new();
        let mut dec_valid = Vec::new();
        let mut dec_groups = Vec::new();
        let mut ref_totals = vec![WideDecimal::default(); groups];
        let mut ref_counts = vec![0u64; groups];
        for g in 0..groups {
            match g {
                0 => {
                    dec_vals.push(0);
                    dec_valid.push(false);
                    dec_groups.push(g);
                }
                1 => {
                    let v = i128::MAX;
                    dec_vals.push(v);
                    dec_valid.push(true);
                    dec_groups.push(g);
                    ref_totals[g].add(v);
                    ref_counts[g] += 1;
                }
                2 => {
                    for v in [i128::MAX, i128::MAX, -i128::MAX, i128::MIN] {
                        dec_vals.push(v);
                        dec_valid.push(true);
                        dec_groups.push(g);
                        ref_totals[g].add(v);
                        ref_counts[g] += 1;
                    }
                }
                _ => {
                    for k in 0..4i128 {
                        let is_null = k == 2 && g % 3 == 0;
                        let v = if k % 2 == 0 {
                            limit + g as i128 * 17 + k
                        } else {
                            -(limit / 2) - g as i128
                        };
                        dec_vals.push(v);
                        dec_valid.push(!is_null);
                        dec_groups.push(g);
                        if !is_null {
                            ref_totals[g].add(v);
                            ref_counts[g] += 1;
                        }
                    }
                }
            }
        }
        let dec_flat = FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&dec_vals),
            precision: 38,
            scale: 2,
            nulls: Some(Bitmap::from_bools(&dec_valid)),
        };
        let dec_schema = Schema::new(vec![Field::new("d", DataType::Decimal(38, 2), true)]);
        let avg_spec = AggSpec::from_expr(&avg(col("d")), &dec_schema).unwrap();
        let mut dec_aos = NumericAcc::DecimalLimbs {
            sum: false,
            states: vec![DecimalLimbState::default(); groups],
            scale: 2,
        };
        dec_aos.update(
            &dec_flat,
            dec_groups.iter().copied().enumerate().map(|(r, g)| (g, r)),
        );
        let dec_partials = dec_aos
            .emit(0..groups, &avg_spec, HashAggMode::Partial)
            .unwrap();
        let mut dec_merged = NumericAcc::DecimalLimbs {
            sum: false,
            states: vec![DecimalLimbState::default(); groups],
            scale: 2,
        };
        assert_eq!(
            dec_merged
                .merge_partials(&dec_partials, (0..groups).map(|g| (g, g)))
                .unwrap(),
            3
        );
        let dec_final = &dec_merged
            .emit(0..groups, &avg_spec, HashAggMode::Final)
            .unwrap()[0];
        for g in 0..groups {
            let expected = DecimalAverage {
                total: ref_totals[g],
                count: ref_counts[g],
                scale: 2,
            }
            .value();
            match expected {
                None => assert!(dec_final.get_scalar(g).is_null()),
                Some(exp) => {
                    let ScalarValue::Float64(act) = dec_final.get_scalar(g) else {
                        panic!("expected Float64 at group {g}");
                    };
                    assert_eq!(
                        act.to_bits(),
                        exp.to_bits(),
                        "decimal avg mismatch at group {g}"
                    );
                }
            }
        }
    }
}
