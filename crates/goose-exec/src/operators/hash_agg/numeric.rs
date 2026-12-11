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
use goose_vector::Vector;

use super::AggSpec;
use super::DecimalAverage;
use super::HashAggMode;
use crate::error::ExecError;

pub(super) enum NumericAcc {
    DecimalSum {
        sums: Vec<i128>,
        flags: Vec<u8>,
    },
    DecimalLimbs {
        sum: bool,
        totals: Vec<WideDecimal>,
        counts: Vec<u64>,
        scale: i8,
    },
    /// Exact integer AVG accumulator for Int8..Int64 and UInt8..UInt32.
    /// Up to `u64::MAX` values sum in `i128` without overflow.
    IntAvg {
        sums: Vec<i128>,
        counts: Vec<u64>,
    },
    Stddev {
        counts: Vec<u64>,
        means: Vec<f64>,
        m2s: Vec<f64>,
    },
    /// Columnar centered online variance for integer `STDDEV_SAMP` (`Int8..Int64`,
    /// `UInt8..UInt32`). Preserves exact per-group origin centering without per-group
    /// `Box<ExtendedAgg>` heap allocations or 2D covariance work.
    StddevCenteredInt {
        counts: Vec<u64>,
        origins: Vec<i64>,
        means: Vec<f64>,
        m2s: Vec<f64>,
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
            Self::DecimalLimbs { totals, counts, .. } => totals
                .capacity()
                .saturating_mul(std::mem::size_of::<WideDecimal>())
                .saturating_add(counts.capacity().saturating_mul(std::mem::size_of::<u64>())),
            Self::IntAvg { sums, counts } => sums
                .capacity()
                .saturating_mul(std::mem::size_of::<i128>())
                .saturating_add(counts.capacity().saturating_mul(std::mem::size_of::<u64>())),
            Self::Stddev { counts, means, m2s } => counts
                .capacity()
                .saturating_mul(std::mem::size_of::<u64>())
                .saturating_add(means.capacity().saturating_mul(std::mem::size_of::<f64>()))
                .saturating_add(m2s.capacity().saturating_mul(std::mem::size_of::<f64>())),
            Self::StddevCenteredInt {
                counts,
                origins,
                means,
                m2s,
            } => counts
                .capacity()
                .saturating_mul(std::mem::size_of::<u64>())
                .saturating_add(
                    origins
                        .capacity()
                        .saturating_mul(std::mem::size_of::<i64>()),
                )
                .saturating_add(means.capacity().saturating_mul(std::mem::size_of::<f64>()))
                .saturating_add(m2s.capacity().saturating_mul(std::mem::size_of::<f64>())),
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
    pub(crate) const RADIX: u128 = 10_000_000_000_000_000_000;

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
pub(super) const SMALL_DECIMAL_GROUPS: usize = 16;
pub(super) type DecimalGroupCounts = [u64; SMALL_DECIMAL_GROUPS];

fn update_small_decimal_groups<T: Copy + Default, V: Copy>(
    totals: &mut [WideDecimal],
    counts: &mut [u64],
    values: &[V],
    rows: impl Iterator<Item = (usize, usize)>,
    add: impl Fn(&mut T, V),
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
    for (group, (sum, count)) in totals.iter_mut().zip(counts).enumerate() {
        for lane in 0..LANES {
            let slot = group * LANES + lane;
            merge(sum, sums[slot]);
            *count += seen[slot];
        }
    }
}

const SUM_VALID: u8 = 1;
const SUM_OVERFLOW: u8 = 2;

fn add_sum(sum: &mut i128, flags: &mut u8, value: i128) {
    let (next, wrapped) = sum.overflowing_add(value);
    *sum = next;
    *flags |= SUM_VALID | if wrapped { SUM_OVERFLOW } else { 0 };
}

/// Upper bound on the magnitude of every 64-bit coefficient.
fn narrow_magnitude_bound(values: &[i64]) -> u128 {
    u128::from(values.iter().fold(0u64, |max, v| max.max(v.unsigned_abs())))
}

/// Visit every non-NULL selected row of `gids` in order, adding its coefficient
/// to a staged per-group sum. Returns whether any prefix of a group wrapped.
fn stage_decimal_pair(
    next: &mut [i128; SMALL_DECIMAL_GROUPS],
    seen: &mut [u64; SMALL_DECIMAL_GROUPS],
    gids: &[u32],
    rows: &[usize],
    nulls: Option<&Bitmap>,
    value: impl Fn(usize) -> i128,
) -> bool {
    let mut wrapped = false;
    for (i, &group) in gids.iter().enumerate() {
        let row = if rows.is_empty() { i } else { rows[i] };
        if nulls.is_some_and(|mask| !mask.is_set(row)) {
            continue;
        }
        let g = group as usize;
        let (total, overflow) = next[g].overflowing_add(value(row));
        next[g] = total;
        wrapped |= overflow;
        seen[g] += 1;
    }
    wrapped
}

fn add_extreme(dst: &mut i128, valid: &mut u8, min: bool, value: i128) {
    if *valid == 0 || (min && value < *dst) || (!min && value > *dst) {
        *dst = value;
        *valid = 1;
    }
}

pub(super) fn add_variance(n: &mut u64, mean: &mut f64, m2: &mut f64, value: f64) {
    let next = *n + 1;
    *n = next;
    // Exact IEEE-754 identities: when n == 1 and value is finite, delta == value
    // so mean becomes value + 0.0 and delta * (value - mean) == 0.0. Dividing by
    // powers of two (2, 4) is bit-identical to multiplying by 0.5 / 0.25.
    if next == 1 && value.is_finite() {
        *mean = value + 0.0;
        return;
    }
    let delta = value - *mean;
    *mean += match next {
        2 => delta * 0.5,
        4 => delta * 0.25,
        _ => delta / next as f64,
    };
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

#[inline(always)]
fn add_centered_i64(n: &mut u64, origin: &mut i64, mean: &mut f64, m2: &mut f64, value: i64) {
    let next = *n + 1;
    *n = next;
    if next == 1 {
        *origin = value;
        return;
    }
    let x = (i128::from(value) - i128::from(*origin)) as f64;
    let delta = x - *mean;
    *mean += match next {
        2 => delta * 0.5,
        4 => delta * 0.25,
        _ => delta / next as f64,
    };
    *m2 += delta * (x - *mean);
}

#[inline(always)]
fn add_centered_narrow(n: &mut u64, origin: &mut i64, mean: &mut f64, m2: &mut f64, value: i64) {
    let next = *n + 1;
    *n = next;
    if next == 1 {
        *origin = value;
        return;
    }
    // Narrow integer inputs (Int8..Int32, UInt8..UInt32) never overflow i64 subtraction.
    let x = (value - *origin) as f64;
    let delta = x - *mean;
    *mean += match next {
        2 => delta * 0.5,
        4 => delta * 0.25,
        _ => delta / next as f64,
    };
    *m2 += delta * (x - *mean);
}

#[expect(
    clippy::too_many_arguments,
    reason = "Columnar centered variance fields are passed by mutable slice element"
)]
fn merge_centered_i64(
    n: &mut u64,
    origin: &mut i64,
    mean: &mut f64,
    m2: &mut f64,
    b_n: u64,
    b_origin: i64,
    b_mean: f64,
    b_m2: f64,
) {
    if b_n == 0 {
        return;
    }
    if *n == 0 {
        *n = b_n;
        *origin = b_origin;
        *mean = b_mean;
        *m2 = b_m2;
        return;
    }
    let total = *n + b_n;
    let right = b_n as f64 / total as f64;
    let weight = *n as f64 * right;
    let dx = (i128::from(b_origin) - i128::from(*origin)) as f64 + (b_mean - *mean);
    *m2 += b_m2 + weighted_product(dx, dx, weight);
    *mean += dx * right;
    *n = total;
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
                totals: vec![],
                counts: vec![],
                scale: *scale,
            },
            (AggFunc::Avg, _) if spec.has_int_avg_state() => Self::IntAvg {
                sums: vec![],
                counts: vec![],
            },
            (AggFunc::Min | AggFunc::Max, DataType::Decimal(..)) => Self::DecimalExtremum {
                values: vec![],
                valid: vec![],
                min: spec.func == AggFunc::Min,
            },
            (AggFunc::StddevSamp, dt) if dt.is_numeric() => Self::Stddev {
                counts: vec![],
                means: vec![],
                m2s: vec![],
            },
            (AggFunc::StddevSampCentered, _) if spec.has_int_centered_stddev_state() => {
                Self::StddevCenteredInt {
                    counts: vec![],
                    origins: vec![],
                    means: vec![],
                    m2s: vec![],
                }
            }
            _ => return None,
        })
    }

    pub(super) fn push(&mut self) {
        match self {
            Self::DecimalSum { sums, flags } => {
                sums.push(0);
                flags.push(0);
            }
            Self::DecimalLimbs { totals, counts, .. } => {
                totals.push(WideDecimal::default());
                counts.push(0);
            }
            Self::IntAvg { sums, counts } => {
                sums.push(0);
                counts.push(0);
            }
            Self::Stddev { counts, means, m2s } => {
                counts.push(0);
                means.push(0.0);
                m2s.push(0.0);
            }
            Self::StddevCenteredInt {
                counts,
                origins,
                means,
                m2s,
            } => {
                counts.push(0);
                origins.push(0);
                means.push(0.0);
                m2s.push(0.0);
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
            Self::DecimalLimbs { totals, counts, .. } => {
                totals.reserve(extra);
                counts.reserve(extra);
            }
            Self::IntAvg { sums, counts } => {
                sums.reserve(extra);
                counts.reserve(extra);
            }
            Self::Stddev { counts, means, m2s } => {
                counts.reserve(extra);
                means.reserve(extra);
                m2s.reserve(extra);
            }
            Self::StddevCenteredInt {
                counts,
                origins,
                means,
                m2s,
            } => {
                counts.reserve(extra);
                origins.reserve(extra);
                means.reserve(extra);
                m2s.reserve(extra);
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
                Self::DecimalLimbs { totals, counts, .. },
                Self::DecimalLimbs {
                    totals: b,
                    counts: c,
                    ..
                },
            ) => {
                totals[d].merge(b[s]);
                counts[d] += c[s];
            }
            (Self::IntAvg { sums, counts }, Self::IntAvg { sums: b, counts: c }) => {
                sums[d] = sums[d].wrapping_add(b[s]);
                counts[d] += c[s];
            }
            (
                Self::Stddev { counts, means, m2s },
                Self::Stddev {
                    counts: n,
                    means: m,
                    m2s: b,
                },
            ) => {
                merge_variance(&mut counts[d], &mut means[d], &mut m2s[d], n[s], m[s], b[s]);
            }
            (
                Self::StddevCenteredInt {
                    counts,
                    origins,
                    means,
                    m2s,
                },
                Self::StddevCenteredInt {
                    counts: n,
                    origins: o,
                    means: m,
                    m2s: b,
                },
            ) => {
                merge_centered_i64(
                    &mut counts[d],
                    &mut origins[d],
                    &mut means[d],
                    &mut m2s[d],
                    n[s],
                    o[s],
                    m[s],
                    b[s],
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
            // A 64-bit physical decimal carries its scale in the schema.
            (Self::DecimalSum { sums, flags }, ScalarValue::Int64(v)) => {
                add_sum(&mut sums[gid], &mut flags[gid], i128::from(*v));
            }
            (Self::DecimalLimbs { totals, counts, .. }, ScalarValue::Decimal128(v, ..)) => {
                totals[gid].add(*v);
                counts[gid] += 1;
            }
            (Self::DecimalLimbs { totals, counts, .. }, ScalarValue::Int64(v)) => {
                totals[gid].add(i128::from(*v));
                counts[gid] += 1;
            }
            (Self::IntAvg { sums, counts }, v) => {
                if let Some(x) = v.as_integer() {
                    sums[gid] = sums[gid].wrapping_add(x);
                    counts[gid] += 1;
                }
            }
            (Self::DecimalExtremum { values, valid, min }, ScalarValue::Decimal128(v, ..)) => {
                add_extreme(&mut values[gid], &mut valid[gid], *min, *v)
            }
            (Self::DecimalExtremum { values, valid, min }, ScalarValue::Int64(v)) => {
                add_extreme(&mut values[gid], &mut valid[gid], *min, i128::from(*v))
            }
            (Self::Stddev { counts, means, m2s }, v) => {
                if let Ok(ScalarValue::Float64(x)) = v.cast_to(&DataType::Float64) {
                    add_variance(&mut counts[gid], &mut means[gid], &mut m2s[gid], x);
                }
            }
            (
                Self::StddevCenteredInt {
                    counts,
                    origins,
                    means,
                    m2s,
                },
                v,
            ) => {
                if let Some(x) = v.as_integer().and_then(|n| i64::try_from(n).ok()) {
                    add_centered_i64(
                        &mut counts[gid],
                        &mut origins[gid],
                        &mut means[gid],
                        &mut m2s[gid],
                        x,
                    );
                }
            }
            _ => {}
        }
    }

    /// Fold an unfiltered input into registers, updating the single group once per batch.
    pub(super) fn update_dense_decimal(&mut self, flat: &FlatVector, len: usize) -> bool {
        if let Self::IntAvg { sums, counts } = self {
            if flat.nulls().is_some() {
                return false;
            }
            goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32] {
                match flat {
                    #(FlatVector::Kind { values, .. } => {
                        let mut total = sums[0];
                        for &value in &values[..len] {
                            total = total.wrapping_add(i128::from(value));
                        }
                        sums[0] = total;
                        counts[0] += len as u64;
                        return true;
                    })*
                    _ => return false,
                }
            });
        }
        if let FlatVector::Int64 {
            values,
            nulls: None,
        } = flat
        {
            return self.update_dense_narrow_decimal(&values[..len]);
        }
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
            Self::DecimalLimbs { totals, counts, .. } => {
                if let Some(partial) = input.iter().try_fold(0i128, |sum, &v| sum.checked_add(v)) {
                    totals[0].add(partial);
                } else {
                    let mut total = totals[0];
                    for &value in input {
                        total.add(value);
                    }
                    totals[0] = total;
                }
                counts[0] += input.len() as u64;
            }
            _ => return false,
        }
        true
    }

    /// Fold 64-bit decimal coefficients into the single group. Fewer than 2^64
    /// such values always sum exactly in `i128`.
    fn update_dense_narrow_decimal(&mut self, input: &[i64]) -> bool {
        let partial = || input.iter().map(|&v| i128::from(v)).sum::<i128>();
        match self {
            Self::DecimalSum { sums, flags } => {
                // Every prefix stays within `n * 2^63` of the prior sum. When that
                // cannot wrap, adding the exact batch total records the same state.
                let swing = (input.len() as u128) << 63;
                if sums[0].unsigned_abs().saturating_add(swing) <= i128::MAX as u128 {
                    sums[0] += partial();
                    if !input.is_empty() {
                        flags[0] |= SUM_VALID;
                    }
                } else {
                    let mut total = sums[0];
                    let mut state = flags[0];
                    for &value in input {
                        add_sum(&mut total, &mut state, i128::from(value));
                    }
                    sums[0] = total;
                    flags[0] = state;
                }
            }
            Self::DecimalLimbs { totals, counts, .. } => {
                totals[0].add(partial());
                counts[0] += input.len() as u64;
            }
            _ => return false,
        }
        true
    }

    pub(super) fn can_commit_small_deltas(
        &self,
        num_groups: usize,
        deltas: &[i128; SMALL_DECIMAL_GROUPS],
        counts: &[u64; SMALL_DECIMAL_GROUPS],
        max_swing: u128,
    ) -> bool {
        match self {
            Self::DecimalLimbs { totals, .. } => totals.len() >= num_groups,
            Self::DecimalSum { sums, flags } => {
                sums.len() >= num_groups
                    && (0..num_groups).all(|g| {
                        counts[g] == 0
                            || ((flags[g] & SUM_OVERFLOW) == 0
                                && sums[g].unsigned_abs().saturating_add(max_swing)
                                    < i128::MAX as u128
                                && sums[g].checked_add(deltas[g]).is_some())
                    })
            }
            _ => false,
        }
    }

    pub(super) fn commit_small_deltas(
        &mut self,
        num_groups: usize,
        deltas: &[i128; SMALL_DECIMAL_GROUPS],
        counts: &[u64; SMALL_DECIMAL_GROUPS],
    ) {
        match self {
            Self::DecimalSum { sums, flags } => {
                for g in 0..num_groups {
                    if counts[g] != 0 {
                        sums[g] += deltas[g];
                        flags[g] |= SUM_VALID;
                    }
                }
            }
            Self::DecimalLimbs {
                totals,
                counts: dst_counts,
                ..
            } => {
                for g in 0..num_groups {
                    if counts[g] != 0 {
                        totals[g].add(deltas[g]);
                        dst_counts[g] += counts[g];
                    }
                }
            }
            _ => unreachable!("validated by can_commit_small_deltas"),
        }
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
                sum: false,
                totals,
                counts,
                ..
            },
        ) = (self, avg)
        else {
            return None;
        };
        if sums.len() > SMALL_DECIMAL_GROUPS {
            return None;
        }
        let mut next = [0i128; SMALL_DECIMAL_GROUPS];
        next[..sums.len()].copy_from_slice(sums);
        let mut seen = [0u64; SMALL_DECIMAL_GROUPS];
        let wrapped = match flat {
            FlatVector::Decimal128 { values, nulls, .. } => {
                stage_decimal_pair(&mut next, &mut seen, gids, rows, nulls.as_ref(), |row| {
                    values[row]
                })
            }
            FlatVector::Int64 { values, nulls } => {
                stage_decimal_pair(&mut next, &mut seen, gids, rows, nulls.as_ref(), |row| {
                    i128::from(values[row])
                })
            }
            _ => return None,
        };
        if wrapped {
            return None;
        }
        for (g, sum) in sums.iter_mut().enumerate() {
            totals[g].sub(*sum);
            totals[g].add(next[g]);
            *sum = next[g];
            counts[g] += seen[g];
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
            (Self::DecimalSum { sums, flags }, FlatVector::Int64 { values, .. }) => {
                let mut rows = rows.peekable();
                while let Some((group, row)) = rows.next() {
                    let mut total = sums[group];
                    let mut state = flags[group];
                    add_sum(&mut total, &mut state, i128::from(values[row]));
                    while let Some((_, row)) = rows.next_if(|&(next, _)| next == group) {
                        add_sum(&mut total, &mut state, i128::from(values[row]));
                    }
                    sums[group] = total;
                    flags[group] = state;
                }
            }
            (Self::DecimalLimbs { totals, counts, .. }, FlatVector::Int64 { values, .. }) => {
                if totals.len() <= SMALL_DECIMAL_GROUPS && input_rows >= 512 {
                    let bound = max_rows.map_or(u128::MAX, |n| {
                        narrow_magnitude_bound(values).saturating_mul(n as u128)
                    });
                    if bound <= i64::MAX as u128 {
                        update_small_decimal_groups(
                            totals,
                            counts,
                            values.as_slice(),
                            rows,
                            |s: &mut i64, v: i64| *s += v,
                            |dest, v| dest.add(i128::from(v)),
                        );
                    } else if bound <= i128::MAX as u128 {
                        update_small_decimal_groups(
                            totals,
                            counts,
                            values.as_slice(),
                            rows,
                            |s: &mut i128, v: i64| *s += i128::from(v),
                            WideDecimal::add,
                        );
                    } else {
                        update_small_decimal_groups(
                            totals,
                            counts,
                            values.as_slice(),
                            rows,
                            |s: &mut WideDecimal, v: i64| s.add(i128::from(v)),
                            WideDecimal::merge,
                        );
                    }
                    return;
                }
                for (g, r) in rows {
                    totals[g].add(i128::from(values[r]));
                    counts[g] += 1;
                }
            }
            (Self::DecimalLimbs { totals, counts, .. }, FlatVector::Decimal128 { values, .. }) => {
                if totals.len() <= SMALL_DECIMAL_GROUPS && input_rows >= 512 {
                    // A selected row may repeat. Bound the full batch contribution
                    // using physical coefficients, regardless of declared precision.
                    let bound = max_rows.map_or(u128::MAX, |n| {
                        goose_vector::kernels::decimal_magnitude_bound(values)
                            .saturating_mul(n as u128)
                    });
                    if bound <= i64::MAX as u128 {
                        update_small_decimal_groups(
                            totals,
                            counts,
                            values.as_slice(),
                            rows,
                            |s: &mut i64, v| *s += v as i64,
                            |dest, v| dest.add(i128::from(v)),
                        );
                    } else if bound <= i128::MAX as u128 {
                        update_small_decimal_groups(
                            totals,
                            counts,
                            values.as_slice(),
                            rows,
                            |s: &mut i128, v| *s += v,
                            WideDecimal::add,
                        );
                    } else {
                        update_small_decimal_groups(
                            totals,
                            counts,
                            values.as_slice(),
                            rows,
                            WideDecimal::add,
                            WideDecimal::merge,
                        );
                    }
                    return;
                }
                for (g, r) in rows {
                    totals[g].add(values[r]);
                    counts[g] += 1;
                }
            }
            (Self::IntAvg { sums, counts }, input) => {
                goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32] {
                    match input {
                        #(FlatVector::Kind { values, .. } => {
                            for (g, r) in rows {
                                sums[g] = sums[g].wrapping_add(i128::from(values[r]));
                                counts[g] += 1;
                            }
                        })*
                        _ => unreachable!("integer AVG argument"),
                    }
                });
            }
            (
                Self::DecimalExtremum { values, valid, min },
                FlatVector::Decimal128 { values: input, .. },
            ) => {
                for (g, r) in rows {
                    add_extreme(&mut values[g], &mut valid[g], *min, input[r]);
                }
            }
            (
                Self::DecimalExtremum { values, valid, min },
                FlatVector::Int64 { values: input, .. },
            ) => {
                for (g, r) in rows {
                    add_extreme(&mut values[g], &mut valid[g], *min, i128::from(input[r]));
                }
            }
            (Self::Stddev { counts, means, m2s }, input) => {
                let mut visit =
                    |g: usize, x| add_variance(&mut counts[g], &mut means[g], &mut m2s[g], x);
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
            (
                Self::StddevCenteredInt {
                    counts,
                    origins,
                    means,
                    m2s,
                },
                input,
            ) => {
                goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, UInt8, UInt16, UInt32] {
                    match input {
                        #(FlatVector::Kind { values, .. } => {
                            for (g, r) in rows {
                                add_centered_narrow(
                                    &mut counts[g],
                                    &mut origins[g],
                                    &mut means[g],
                                    &mut m2s[g],
                                    i64::from(values[r]),
                                );
                            }
                        })*
                        FlatVector::Int64 { values, .. } => {
                            for (g, r) in rows {
                                add_centered_i64(
                                    &mut counts[g],
                                    &mut origins[g],
                                    &mut means[g],
                                    &mut m2s[g],
                                    values[r],
                                );
                            }
                        }
                        _ => unreachable!("centered integer STDDEV_SAMP argument"),
                    }
                });
            }
            _ => unreachable!("decimal aggregate argument"),
        }
    }

    pub(super) fn merge_partials(
        &mut self,
        cols: &[Arc<Vector>],
        rows: impl Iterator<Item = (usize, usize)>,
    ) -> exn::Result<usize, ExecError> {
        enum FlatOrOwned<'a> {
            Borrowed(&'a FlatVector),
            Owned(FlatVector),
        }
        impl<'a> FlatOrOwned<'a> {
            fn as_flat(&self) -> &FlatVector {
                match self {
                    Self::Borrowed(f) => f,
                    Self::Owned(f) => f,
                }
            }
        }
        let flat = |i: usize| -> Result<FlatOrOwned<'_>, ExecError> {
            match cols.get(i).map(Arc::as_ref) {
                Some(Vector::Flat(f)) => Ok(FlatOrOwned::Borrowed(f)),
                Some(Vector::Constant(c)) => {
                    Ok(FlatOrOwned::Owned(Vector::Constant(c.clone()).to_flat()))
                }
                _ => Err(ExecError::internal("Missing numeric partial state")),
            }
        };
        enum Dec128Col<'a> {
            Flat {
                values: &'a [i128],
                nulls: Option<&'a Bitmap>,
            },
            Const(Option<i128>),
        }
        let dec128_col =
            |i: usize, err_msg: &'static str| -> exn::Result<Dec128Col<'_>, ExecError> {
                match cols.get(i).map(Arc::as_ref) {
                    Some(Vector::Flat(FlatVector::Decimal128 { values, nulls, .. })) => {
                        Ok(Dec128Col::Flat {
                            values: values.as_slice(),
                            nulls: nulls.as_ref(),
                        })
                    }
                    Some(Vector::Constant(c)) => match &c.value {
                        ScalarValue::Decimal128(v, _, _) => Ok(Dec128Col::Const(Some(*v))),
                        ScalarValue::Null(DataType::Decimal(..)) => Ok(Dec128Col::Const(None)),
                        _ => Err(exn::Exn::new(ExecError::invalid_sql(err_msg))),
                    },
                    Some(Vector::Flat(_)) => Err(exn::Exn::new(ExecError::invalid_sql(err_msg))),
                    _ => Err(exn::Exn::new(ExecError::internal(
                        "Missing numeric partial state",
                    ))),
                }
            };
        enum Int64Col<'a> {
            Flat {
                values: &'a [i64],
                nulls: Option<&'a Bitmap>,
            },
            Const(Option<i64>),
        }
        let int64_col = |i: usize, err_msg: &'static str| -> exn::Result<Int64Col<'_>, ExecError> {
            match cols.get(i).map(Arc::as_ref) {
                Some(Vector::Flat(FlatVector::Int64 { values, nulls })) => Ok(Int64Col::Flat {
                    values: values.as_slice(),
                    nulls: nulls.as_ref(),
                }),
                Some(Vector::Constant(c)) => match &c.value {
                    ScalarValue::Int64(v) => Ok(Int64Col::Const(Some(*v))),
                    ScalarValue::Null(DataType::Int64) => Ok(Int64Col::Const(None)),
                    _ => Err(exn::Exn::new(ExecError::invalid_sql(err_msg))),
                },
                Some(Vector::Flat(_)) => Err(exn::Exn::new(ExecError::invalid_sql(err_msg))),
                _ => Err(exn::Exn::new(ExecError::internal(
                    "Missing numeric partial state",
                ))),
            }
        };
        match self {
            Self::DecimalSum { .. } | Self::DecimalExtremum { .. } => {
                let f0 = flat(0)?;
                self.update(f0.as_flat(), rows);
                Ok(1)
            }
            Self::DecimalLimbs {
                totals,
                counts,
                sum,
                ..
            } => {
                let (l, h, c) = if *sum { (1, 2, 0) } else { (0, 1, 2) };
                let err = "Invalid decimal partial state";
                let low_col = dec128_col(l, err)?;
                let high_col = dec128_col(h, err)?;
                let cnt_col = int64_col(c, err)?;
                match (low_col, high_col, cnt_col) {
                    (
                        Dec128Col::Flat {
                            values: lows,
                            nulls: lo,
                        },
                        Dec128Col::Const(Some(0)),
                        Int64Col::Const(Some(const_n)),
                    ) => {
                        let mut count = None;
                        for (g, r) in rows {
                            if lo.is_some_and(|b| !b.is_set(r)) {
                                continue;
                            }
                            let c_val = match count {
                                Some(v) => v,
                                None => {
                                    let v = u64::try_from(const_n).map_err(|_| {
                                        ExecError::internal("Negative partial aggregate count")
                                    })?;
                                    count = Some(v);
                                    v
                                }
                            };
                            totals[g].add(lows[r]);
                            counts[g] += c_val;
                        }
                    }
                    (
                        Dec128Col::Flat {
                            values: lows,
                            nulls: lo,
                        },
                        Dec128Col::Const(Some(0)),
                        Int64Col::Flat {
                            values: ns,
                            nulls: n,
                        },
                    ) => {
                        for (g, r) in rows {
                            if lo.is_some_and(|b| !b.is_set(r)) || n.is_some_and(|b| !b.is_set(r)) {
                                continue;
                            }
                            let count = u64::try_from(ns[r]).map_err(|_| {
                                ExecError::internal("Negative partial aggregate count")
                            })?;
                            totals[g].add(lows[r]);
                            counts[g] += count;
                        }
                    }
                    (Dec128Col::Const(None), _, _)
                    | (_, Dec128Col::Const(None), _)
                    | (_, _, Int64Col::Const(None)) => {}
                    (low_col, high_col, cnt_col) => {
                        for (g, r) in rows {
                            let Some(lo_val) = (match low_col {
                                Dec128Col::Flat { values, nulls } => {
                                    nulls.is_none_or(|b| b.is_set(r)).then(|| values[r])
                                }
                                Dec128Col::Const(v) => v,
                            }) else {
                                continue;
                            };
                            let Some(hi_val) = (match high_col {
                                Dec128Col::Flat { values, nulls } => {
                                    nulls.is_none_or(|b| b.is_set(r)).then(|| values[r])
                                }
                                Dec128Col::Const(v) => v,
                            }) else {
                                continue;
                            };
                            let Some(n_val) = (match cnt_col {
                                Int64Col::Flat { values, nulls } => {
                                    nulls.is_none_or(|b| b.is_set(r)).then(|| values[r])
                                }
                                Int64Col::Const(v) => v,
                            }) else {
                                continue;
                            };
                            let count = u64::try_from(n_val).map_err(|_| {
                                ExecError::internal("Negative partial aggregate count")
                            })?;
                            if hi_val == 0 {
                                totals[g].add(lo_val);
                            } else {
                                totals[g].merge(WideDecimal::from_parts(lo_val, hi_val));
                            }
                            counts[g] += count;
                        }
                    }
                }
                Ok(3)
            }
            Self::IntAvg { sums, counts } => {
                let err = "Invalid integer AVG partial state";
                let low_col = int64_col(0, err)?;
                let high_col = int64_col(1, err)?;
                let cnt_col = int64_col(2, err)?;
                match (low_col, high_col, cnt_col) {
                    (Int64Col::Const(None), _, _)
                    | (_, Int64Col::Const(None), _)
                    | (_, _, Int64Col::Const(None)) => {}
                    (
                        Int64Col::Flat {
                            values: lows,
                            nulls: lo,
                        },
                        Int64Col::Const(Some(const_hi)),
                        Int64Col::Flat {
                            values: ns,
                            nulls: n,
                        },
                    ) => {
                        for (g, r) in rows {
                            if lo.is_some_and(|b| !b.is_set(r)) || n.is_some_and(|b| !b.is_set(r)) {
                                continue;
                            }
                            let count = u64::try_from(ns[r]).map_err(|_| {
                                ExecError::internal("Negative partial aggregate count")
                            })?;
                            sums[g] = sums[g]
                                .wrapping_add(super::signed_sum_from_parts(lows[r], const_hi));
                            counts[g] += count;
                        }
                    }
                    (low_col, high_col, cnt_col) => {
                        for (g, r) in rows {
                            let Some(lo_val) = (match low_col {
                                Int64Col::Flat { values, nulls } => {
                                    nulls.is_none_or(|b| b.is_set(r)).then(|| values[r])
                                }
                                Int64Col::Const(v) => v,
                            }) else {
                                continue;
                            };
                            let Some(hi_val) = (match high_col {
                                Int64Col::Flat { values, nulls } => {
                                    nulls.is_none_or(|b| b.is_set(r)).then(|| values[r])
                                }
                                Int64Col::Const(v) => v,
                            }) else {
                                continue;
                            };
                            let Some(n_val) = (match cnt_col {
                                Int64Col::Flat { values, nulls } => {
                                    nulls.is_none_or(|b| b.is_set(r)).then(|| values[r])
                                }
                                Int64Col::Const(v) => v,
                            }) else {
                                continue;
                            };
                            let count = u64::try_from(n_val).map_err(|_| {
                                ExecError::internal("Negative partial aggregate count")
                            })?;
                            sums[g] =
                                sums[g].wrapping_add(super::signed_sum_from_parts(lo_val, hi_val));
                            counts[g] += count;
                        }
                    }
                }
                Ok(3)
            }
            Self::Stddev { counts, means, m2s } => {
                let (f0, f1, f2) = (flat(0)?, flat(1)?, flat(2)?);
                let (
                    FlatVector::Int64 { values: ns, .. },
                    FlatVector::Float64 { values: ms, .. },
                    FlatVector::Float64 { values: ss, .. },
                ) = (f0.as_flat(), f1.as_flat(), f2.as_flat())
                else {
                    return Err(exn::Exn::new(ExecError::invalid_sql(
                        "Invalid variance partial state",
                    )));
                };
                let (n, m, s) = (
                    f0.as_flat().nulls(),
                    f1.as_flat().nulls(),
                    f2.as_flat().nulls(),
                );
                for (g, r) in rows {
                    if n.is_some_and(|b| !b.is_set(r))
                        || m.is_some_and(|b| !b.is_set(r))
                        || s.is_some_and(|b| !b.is_set(r))
                    {
                        continue;
                    }
                    let count = u64::try_from(ns[r])
                        .map_err(|_| ExecError::internal("Negative partial aggregate count"))?;
                    merge_variance(
                        &mut counts[g],
                        &mut means[g],
                        &mut m2s[g],
                        count,
                        ms[r],
                        ss[r],
                    );
                }
                Ok(3)
            }
            Self::StddevCenteredInt {
                counts,
                origins,
                means,
                m2s,
            } => {
                let (f0, f1, f2, f3) = (flat(0)?, flat(1)?, flat(2)?, flat(3)?);
                let (
                    FlatVector::Int64 { values: ns, .. },
                    FlatVector::Int64 { values: orgs, .. },
                    FlatVector::Float64 { values: ms, .. },
                    FlatVector::Float64 { values: ss, .. },
                ) = (f0.as_flat(), f1.as_flat(), f2.as_flat(), f3.as_flat())
                else {
                    return Err(exn::Exn::new(ExecError::invalid_sql(
                        "Invalid centered integer STDDEV partial state",
                    )));
                };
                let (n_nulls, o_nulls, m_nulls, s_nulls) = (
                    f0.as_flat().nulls(),
                    f1.as_flat().nulls(),
                    f2.as_flat().nulls(),
                    f3.as_flat().nulls(),
                );
                for (g, r) in rows {
                    if n_nulls.is_some_and(|b| !b.is_set(r))
                        || o_nulls.is_some_and(|b| !b.is_set(r))
                        || m_nulls.is_some_and(|b| !b.is_set(r))
                        || s_nulls.is_some_and(|b| !b.is_set(r))
                    {
                        continue;
                    }
                    let count = u64::try_from(ns[r])
                        .map_err(|_| ExecError::internal("Negative partial aggregate count"))?;
                    merge_centered_i64(
                        &mut counts[g],
                        &mut origins[g],
                        &mut means[g],
                        &mut m2s[g],
                        count,
                        orgs[r],
                        ms[r],
                        ss[r],
                    );
                }
                Ok(4)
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
        let doubles = |vals: &[f64], nulls| {
            Arc::new(Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(vals),
                nulls,
            }))
        };
        let count_col = |vals: &[u64]| {
            if let Some(&first) = vals.first() {
                if vals[1..].iter().all(|&n| n == first) {
                    return Arc::new(Vector::new_constant(
                        ScalarValue::Int64(first as i64),
                        vals.len(),
                    ));
                }
            }
            let mut out = goose_vector::MutableBuffer::with_capacity(vals.len());
            for &n in vals {
                out.push(n as i64);
            }
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: out.freeze(),
                nulls: None,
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
            Self::DecimalLimbs {
                totals,
                counts,
                scale,
                sum,
            } if mode == HashAggMode::Partial => {
                let slice = &totals[range.clone()];
                let mut lows = goose_vector::MutableBuffer::with_capacity(slice.len());
                let mut any_high = false;
                for t in slice {
                    let (lo, hi) = t.parts();
                    lows.push(lo);
                    any_high |= hi != 0;
                }
                let low = Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: lows.freeze(),
                    precision: 38,
                    scale: *scale,
                    nulls: None,
                }));
                let high = if !any_high && !slice.is_empty() {
                    Arc::new(Vector::new_constant(
                        ScalarValue::Decimal128(0, 38, 0),
                        slice.len(),
                    ))
                } else {
                    let mut highs = goose_vector::MutableBuffer::with_capacity(slice.len());
                    for t in slice {
                        highs.push(t.parts().1);
                    }
                    Arc::new(Vector::Flat(FlatVector::Decimal128 {
                        values: highs.freeze(),
                        precision: 38,
                        scale: 0,
                        nulls: None,
                    }))
                };
                let count = count_col(&counts[range]);
                if *sum {
                    vec![count, low, high]
                } else {
                    vec![low, high, count]
                }
            }
            Self::DecimalLimbs {
                totals,
                counts,
                scale,
                sum: true,
            } => {
                let mut coefficients = Vec::with_capacity(range.len());
                for i in range.clone() {
                    let coefficient = totals[i].sum()?;
                    coefficients.push(coefficient);
                }
                vec![dec(
                    &coefficients,
                    38,
                    *scale,
                    validity(range.map(|i| counts[i] != 0)),
                )]
            }
            Self::DecimalLimbs {
                totals,
                counts,
                scale,
                ..
            } => {
                let vals: Vec<_> = range
                    .clone()
                    .map(|i| {
                        DecimalAverage {
                            total: totals[i],
                            count: counts[i],
                            scale: *scale,
                        }
                        .value()
                        .unwrap_or_default()
                    })
                    .collect();
                vec![doubles(&vals, validity(range.map(|i| counts[i] != 0)))]
            }
            Self::IntAvg { sums, counts } if mode == HashAggMode::Partial => {
                let slice = &sums[range.clone()];
                let mut lows = goose_vector::MutableBuffer::with_capacity(slice.len());
                let first_hi = slice.first().map(|&s| (s >> 64) as i64);
                let mut same_hi = first_hi.is_some();
                for &sum in slice {
                    lows.push(sum as i64);
                    if same_hi && Some((sum >> 64) as i64) != first_hi {
                        same_hi = false;
                    }
                }
                let high = if let Some(hi) = first_hi.filter(|_| same_hi) {
                    Arc::new(Vector::new_constant(ScalarValue::Int64(hi), slice.len()))
                } else {
                    let mut highs = goose_vector::MutableBuffer::with_capacity(slice.len());
                    for &sum in slice {
                        highs.push((sum >> 64) as i64);
                    }
                    Arc::new(Vector::Flat(FlatVector::Int64 {
                        values: highs.freeze(),
                        nulls: None,
                    }))
                };
                vec![
                    Arc::new(Vector::Flat(FlatVector::Int64 {
                        values: lows.freeze(),
                        nulls: None,
                    })),
                    high,
                    count_col(&counts[range]),
                ]
            }
            Self::IntAvg { sums, counts } => {
                let vals: Vec<_> = range
                    .clone()
                    .map(|i| {
                        if counts[i] == 0 {
                            0.0
                        } else {
                            sums[i] as f64 / counts[i] as f64
                        }
                    })
                    .collect();
                vec![doubles(&vals, validity(range.map(|i| counts[i] != 0)))]
            }
            Self::Stddev { counts, means, m2s } if mode == HashAggMode::Partial => vec![
                count_col(&counts[range.clone()]),
                doubles(&means[range.clone()], None),
                doubles(&m2s[range], None),
            ],
            Self::Stddev { counts, m2s, .. } => {
                let vals: Vec<_> = range
                    .clone()
                    .map(|i| {
                        if counts[i] < 2 {
                            0.0
                        } else {
                            nonnegative_variance(m2s[i] / (counts[i] - 1) as f64).sqrt()
                        }
                    })
                    .collect();
                vec![doubles(&vals, validity(range.map(|i| counts[i] >= 2)))]
            }
            Self::StddevCenteredInt {
                counts,
                origins,
                means,
                m2s,
            } if mode == HashAggMode::Partial => vec![
                count_col(&counts[range.clone()]),
                Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&origins[range.clone()]),
                    nulls: None,
                })),
                doubles(&means[range.clone()], None),
                doubles(&m2s[range], None),
            ],
            Self::StddevCenteredInt { counts, m2s, .. } => {
                let vals: Vec<_> = range
                    .clone()
                    .map(|i| {
                        if counts[i] < 2 {
                            0.0
                        } else {
                            (nonnegative_variance(m2s[i]) / (counts[i] - 1) as f64).sqrt()
                        }
                    })
                    .collect();
                vec![doubles(&vals, validity(range.map(|i| counts[i] >= 2)))]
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
            totals: vec![WideDecimal::default()],
            counts: vec![0],
        };
        avg.update(&flat, (0..512).map(|row| (0, row)));
        assert!(
            matches!(avg, NumericAcc::DecimalLimbs { totals, counts, .. }
            if counts == [512] && totals[0].narrow() == Some(i128::from(i64::MAX) + 512))
        );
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
            totals: vec![WideDecimal::default()],
            counts: vec![0],
            sum: true,
            scale: 0,
        };
        assert!(wide.update_dense_decimal(&input, 3));
        assert!(
            matches!(&wide, NumericAcc::DecimalLimbs { totals, counts, .. }
            if totals[0].narrow() == Some(i128::MAX) && counts[0] == 3)
        );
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
            totals: vec![total],
            counts: vec![3],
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
            matches!(&avg, NumericAcc::DecimalLimbs { totals, counts, .. } if totals[0].narrow() == Some(9) && counts[0] == 3)
        );
        sum.update(&flat, [(0, 0), (0, 1)].into_iter());
        avg.update(&flat, [(0, 0), (0, 1)].into_iter());
        assert!(
            matches!(&sum, NumericAcc::DecimalSum { sums, flags } if sums[0] == i128::MAX - 1 && flags[0] == (SUM_VALID | SUM_OVERFLOW))
        );
        assert!(
            matches!(&avg, NumericAcc::DecimalLimbs { totals, counts, .. } if totals[0].narrow() == Some(9) && counts[0] == 5)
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
            matches!(&avg, NumericAcc::DecimalLimbs { totals, counts, .. } if totals[0].narrow() == Some(7) && counts[0] == 6)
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
                    totals: vec![WideDecimal::default(); groups],
                    counts: vec![0; groups],
                    scale: 0,
                };
                state.update(&input, selected);
                let NumericAcc::DecimalLimbs { totals, counts, .. } = state else {
                    unreachable!()
                };
                assert_eq!(counts, seen);
                for (observed, expected) in totals.iter().zip(expected) {
                    assert_eq!(observed.parts(), expected.parts());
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
            totals: vec![WideDecimal::default()],
            counts: vec![0],
            scale: 2,
        };
        let err = avg
            .merge_partials(
                &[Arc::clone(&low), Arc::clone(&high), Arc::clone(&neg)],
                std::iter::once((0, 0)),
            )
            .unwrap_err();
        assert!(err.message.contains("Negative partial aggregate count"));
        if let NumericAcc::DecimalLimbs { totals, counts, .. } = avg {
            assert_eq!(totals[0].parts(), (0, 0));
            assert_eq!(counts[0], 0);
        }

        let mut wide_sum = NumericAcc::DecimalLimbs {
            sum: true,
            totals: vec![WideDecimal::default()],
            counts: vec![0],
            scale: 2,
        };
        let err = wide_sum
            .merge_partials(&[Arc::clone(&neg), low, high], std::iter::once((0, 0)))
            .unwrap_err();
        assert!(err.message.contains("Negative partial aggregate count"));
        if let NumericAcc::DecimalLimbs { totals, counts, .. } = wide_sum {
            assert_eq!(totals[0].parts(), (0, 0));
            assert_eq!(counts[0], 0);
        }

        let mut stddev = NumericAcc::Stddev {
            counts: vec![0],
            means: vec![0.0],
            m2s: vec![0.0],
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
    fn int_avg_preserves_exact_i128_sum_across_partial_merge_and_finalize() {
        let schema = goose_ir::Schema::new(vec![goose_ir::Field::new("x", DataType::Int64, true)]);
        let expr = goose_ir::Expr::Aggregate {
            func: AggFunc::Avg,
            args: vec![goose_ir::col("x")],
            distinct: false,
            order_by: vec![],
            filter: None,
            data_type: DataType::Float64,
        };
        let spec = AggSpec::from_expr(&expr, &schema).unwrap();
        assert!(spec.has_int_avg_state());
        assert_eq!(spec.partial_col_count(), 3);

        // Two partial partitions with values exceeding 53-bit f64 precision and opposite signs.
        // Group 0: [i64::MAX, i64::MAX, -i64::MAX, -i64::MAX, 10] -> exact sum = 10, count = 5, avg
        // = 2.0 Group 1: all NULL -> NULL
        // Group 2: [i64::MIN, i64::MAX] -> exact sum = -1, count = 2, avg = -0.5
        let mut p1 = NumericAcc::new(&spec).unwrap();
        let mut p2 = NumericAcc::new(&spec).unwrap();
        for _ in 0..3 {
            p1.push();
            p2.push();
        }
        let v1 = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(i64::MAX),
                ScalarValue::Int64(i64::MAX),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(i64::MIN),
            ],
        )
        .unwrap()
        .to_flat();
        let v2 = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(-i64::MAX),
                ScalarValue::Int64(-i64::MAX),
                ScalarValue::Int64(10),
                ScalarValue::Int64(i64::MAX),
            ],
        )
        .unwrap()
        .to_flat();
        p1.update(&v1, [(0, 0), (0, 1), (1, 2), (2, 3)].into_iter());
        p2.update(&v2, [(0, 0), (0, 1), (0, 2), (2, 3)].into_iter());

        let s1 = p1.emit(0..3, &spec, HashAggMode::Partial).unwrap();
        let s2 = p2.emit(0..3, &spec, HashAggMode::Partial).unwrap();
        assert_eq!(s1.len(), 3);

        // Merge both partials into Final IntAvg.
        let mut fin = NumericAcc::new(&spec).unwrap();
        for _ in 0..3 {
            fin.push();
        }
        fin.merge_partials(&s1, (0..3).map(|i| (i, i))).unwrap();
        fin.merge_partials(&s2, (0..3).map(|i| (i, i))).unwrap();
        let out = fin.emit(0..3, &spec, HashAggMode::Final).unwrap();
        assert_eq!(out[0].get_scalar(0), ScalarValue::Float64(2.0));
        assert_eq!(out[0].get_scalar(1), ScalarValue::Null(DataType::Float64));
        assert_eq!(out[0].get_scalar(2), ScalarValue::Float64(-0.5));

        // Direct finalize_partial_column matches Final emit on single partial state.
        let direct = spec.finalize_partial_column(&s2).unwrap();
        assert_eq!(
            direct.get_scalar(0),
            ScalarValue::Float64((-2i128 * i128::from(i64::MAX) + 10) as f64 / 3.0)
        );
        assert_eq!(direct.get_scalar(1), ScalarValue::Null(DataType::Float64));
        assert_eq!(direct.get_scalar(2), ScalarValue::Float64(i64::MAX as f64));

        // Dense single-group fast path (no nulls) matches exact sum.
        let mut dense = NumericAcc::new(&spec).unwrap();
        dense.push();
        let dv = Vector::from_scalars(
            &DataType::Int32,
            &[
                ScalarValue::Int32(10),
                ScalarValue::Int32(-4),
                ScalarValue::Int32(6),
            ],
        )
        .unwrap()
        .to_flat();
        assert!(dense.update_dense_decimal(&dv, 3));
        let dense_out = dense.emit(0..1, &spec, HashAggMode::Single).unwrap();
        assert_eq!(dense_out[0].get_scalar(0), ScalarValue::Float64(4.0));

        // Exact IEEE-754 round-to-nearest-even boundary parity against DecimalAverage(scale=0):
        // covers 0.5 ties, 53-bit mantissa ties ((2^53+1)/1 -> 2^53, (2^53+3)/1 -> 2^53+4),
        // negative ties, and non-power-of-two divisors.
        let boundary_cases: &[(&[i64], u64)] = &[
            (&[1, 2], 2),
            (&[3, 0], 2),
            (&[-1, -2], 2),
            (&[(1i64 << 53) + 1], 1),
            (&[(1i64 << 53) + 3], 1),
            (&[(1i64 << 53) + 1, (1i64 << 53) + 2], 2),
            (&[(1i64 << 53) + 1, 2, 0], 3),
        ];
        for &(vals, expected_cnt) in boundary_cases {
            let mut int_acc = NumericAcc::new(&spec).unwrap();
            int_acc.push();
            let mut dec_avg = DecimalAverage {
                total: WideDecimal::default(),
                count: 0,
                scale: 0,
            };
            let scalars: Vec<_> = vals.iter().map(|&v| ScalarValue::Int64(v)).collect();
            let flat = Vector::from_scalars(&DataType::Int64, &scalars)
                .unwrap()
                .to_flat();
            int_acc.update(&flat, (0..scalars.len()).map(|r| (0, r)));
            for &v in vals {
                dec_avg.total.add(i128::from(v));
                dec_avg.count += 1;
            }
            assert_eq!(dec_avg.count, expected_cnt);
            let got = int_acc.emit(0..1, &spec, HashAggMode::Single).unwrap()[0].get_scalar(0);
            let want = ScalarValue::Float64(dec_avg.value().unwrap());
            match (got, want) {
                (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
                    assert_eq!(a.to_bits(), b.to_bits(), "rounding mismatch on {vals:?}");
                }
                (g, w) => panic!("expected Float64, got {g:?} vs {w:?}"),
            }
        }
    }

    #[test]
    fn stddev_centered_int_matches_moments_bit_exact_and_roundtrips_wire() {
        let schema = goose_ir::Schema::new(vec![goose_ir::Field::new("x", DataType::Int64, true)]);
        let expr = goose_ir::Expr::Aggregate {
            func: AggFunc::StddevSampCentered,
            args: vec![goose_ir::col("x")],
            distinct: false,
            order_by: vec![],
            filter: None,
            data_type: DataType::Float64,
        };
        let spec = AggSpec::from_expr(&expr, &schema).unwrap();
        assert!(spec.has_int_centered_stddev_state());

        let groups_data: [Vec<i64>; 5] = [
            vec![],
            vec![42],
            vec![i64::MAX, i64::MAX - 1],
            vec![i64::MIN, i64::MAX, i64::MIN + 1, i64::MAX - 1],
            vec![100, 102, 98, 104, 96],
        ];
        let mut acc = NumericAcc::new(&spec).unwrap();
        let mut expected_moments = Vec::new();
        for (g, vals) in groups_data.iter().enumerate() {
            acc.push();
            let mut m = super::super::moments::Moments::default();
            let scalars: Vec<_> = vals.iter().map(|&v| ScalarValue::Int64(v)).collect();
            for sv in &scalars {
                m.add_values(sv, sv);
            }
            if !scalars.is_empty() {
                let flat = Vector::from_scalars(&DataType::Int64, &scalars)
                    .unwrap()
                    .to_flat();
                acc.update(&flat, (0..scalars.len()).map(|r| (g, r)));
            }
            expected_moments.push(m);
        }

        // Single mode output must match Moments bit-for-bit.
        let single_out = acc.emit(0..5, &spec, HashAggMode::Single).unwrap();
        for (g, m) in expected_moments.iter().enumerate() {
            let got = single_out[0].get_scalar(g);
            let want = m
                .finish(AggFunc::StddevSampCentered)
                .map_or(ScalarValue::Null(DataType::Float64), ScalarValue::Float64);
            match (&got, &want) {
                (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
                    assert_eq!(a.to_bits(), b.to_bits(), "group {g} mismatch: {a} vs {b}");
                }
                _ => assert_eq!(got, want, "group {g} mismatch"),
            }
        }

        // Partial 4-column flat output must finalize identically.
        let partial_out = acc.emit(0..5, &spec, HashAggMode::Partial).unwrap();
        assert_eq!(partial_out.len(), 4);
        let finalized = spec.finalize_partial_column(&partial_out).unwrap();
        for g in 0..5 {
            assert_eq!(finalized.get_scalar(g), single_out[0].get_scalar(g));
        }

        // Split two-partial merge via Final flat columns must match direct Moments::merge.
        let mut left = NumericAcc::new(&spec).unwrap();
        let mut right = NumericAcc::new(&spec).unwrap();
        left.push();
        right.push();
        let lv = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(i64::MAX),
                ScalarValue::Int64(i64::MAX - 2),
            ],
        )
        .unwrap()
        .to_flat();
        let rv = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(i64::MAX - 1),
                ScalarValue::Int64(i64::MAX - 3),
            ],
        )
        .unwrap()
        .to_flat();
        left.update(&lv, [(0, 0), (0, 1)].into_iter());
        right.update(&rv, [(0, 0), (0, 1)].into_iter());
        let lp = left.emit(0..1, &spec, HashAggMode::Partial).unwrap();
        let rp = right.emit(0..1, &spec, HashAggMode::Partial).unwrap();
        let partial_schema = Schema::new(spec.partial_fields(0));
        let final_spec =
            AggSpec::from_final_expr(&expr, &partial_schema, 0, DataType::Float64).unwrap();
        assert!(final_spec.has_int_centered_stddev_state());
        let mut merged_final = NumericAcc::new(&final_spec).unwrap();
        merged_final.push();
        assert_eq!(
            merged_final
                .merge_partials(&lp, [(0, 0)].into_iter())
                .unwrap(),
            4
        );
        assert_eq!(
            merged_final
                .merge_partials(&rp, [(0, 0)].into_iter())
                .unwrap(),
            4
        );
        let final_out = merged_final
            .emit(0..1, &final_spec, HashAggMode::Final)
            .unwrap();
        let mut m_left = super::super::moments::Moments::default();
        let mut m_right = super::super::moments::Moments::default();
        for v in [i64::MAX, i64::MAX - 2] {
            let sv = ScalarValue::Int64(v);
            assert!(m_left.add_values(&sv, &sv));
        }
        for v in [i64::MAX - 1, i64::MAX - 3] {
            let sv = ScalarValue::Int64(v);
            assert!(m_right.add_values(&sv, &sv));
        }
        assert!(m_left.merge(&m_right));
        left.merge(0, &right, 0);
        let merged_out = left.emit(0..1, &spec, HashAggMode::Single).unwrap();
        let want = ScalarValue::Float64(m_left.finish(AggFunc::StddevSampCentered).unwrap());
        assert_eq!(merged_out[0].get_scalar(0), want);
        assert_eq!(final_out[0].get_scalar(0), want);
    }

    #[test]
    fn add_variance_power_of_two_fast_path_is_bit_exact() {
        let naive = |vals: &[f64]| -> (u64, f64, f64) {
            let (mut n, mut mean, mut m2) = (0u64, 0.0f64, 0.0f64);
            for &v in vals {
                n += 1;
                let delta = v - mean;
                mean += delta / n as f64;
                m2 += delta * (v - mean);
            }
            (n, mean, m2)
        };
        for seq in [
            vec![0.0, 1.0, 2.0, 3.0, 4.0],
            vec![-0.0, 10.5, -3.25, 7.125, 0.0],
            vec![f64::INFINITY, 1.0],
            vec![f64::NEG_INFINITY, 1.0],
            vec![f64::NAN, 1.0],
            vec![f64::MAX, f64::MAX, f64::MAX, f64::MAX],
        ] {
            let (mut n, mut mean, mut m2) = (0u64, 0.0f64, 0.0f64);
            for &v in &seq {
                add_variance(&mut n, &mut mean, &mut m2, v);
            }
            let (en, em, em2) = naive(&seq);
            assert_eq!(n, en);
            if em.is_nan() {
                assert!(mean.is_nan());
            } else {
                assert_eq!(mean.to_bits(), em.to_bits(), "mean bits differ on {seq:?}");
            }
            if em2.is_nan() {
                assert!(m2.is_nan());
            } else {
                assert_eq!(m2.to_bits(), em2.to_bits(), "m2 bits differ on {seq:?}");
            }
        }
    }

    #[test]
    fn decimal_limbs_and_int_avg_partial_emit_constant_high_and_merge() {
        let sum_spec = AggSpec {
            func: AggFunc::Sum,
            arg_expr: Some(goose_ir::col("x")),
            extra_arg: None,
            extra_type: DataType::Null,
            filter_expr: None,
            order_by: Default::default(),
            input_type: DataType::Decimal(18, 2),
            output_type: DataType::Decimal(38, 2),
            wide_decimal_sum: true,
            distinct: false,
            name: "s".into(),
        };
        let mut small = NumericAcc::new(&sum_spec).unwrap();
        for _ in 0..4 {
            small.push();
        }
        let vals = Vector::from_scalars(
            &DataType::Decimal(18, 2),
            &[
                ScalarValue::Decimal128(100, 18, 2),
                ScalarValue::Decimal128(250, 18, 2),
                ScalarValue::Decimal128(-50, 18, 2),
                ScalarValue::Decimal128(400, 18, 2),
            ],
        )
        .unwrap()
        .to_flat();
        small.update(&vals, (0..4).map(|i| (i, i)));
        let partial = small.emit(0..4, &sum_spec, HashAggMode::Partial).unwrap();
        assert_eq!(partial.len(), 3);
        // Uniform count=1 and all-zero high limb both emit as Constant vectors.
        assert!(matches!(
            partial[0].as_ref(),
            Vector::Constant(c) if c.value == ScalarValue::Int64(1) && c.len == 4
        ));
        assert!(matches!(
            partial[2].as_ref(),
            Vector::Constant(c) if c.value == ScalarValue::Decimal128(0, 38, 0) && c.len == 4
        ));

        // Round-trip through GooseFrame and merge directly without flattening constants.
        let schema = Arc::new(goose_ir::Schema::new(sum_spec.partial_fields(0)));
        let batch = goose_vector::RowVector::new(Arc::clone(&schema), partial).unwrap();
        let slab = goose_vector::GooseFrame::encode_batch_aligned(&batch);
        let decoded = goose_vector::GooseFrame::mount_slab(slab).unwrap();
        assert!(matches!(decoded.columns[0].as_ref(), Vector::Constant(_)));
        assert!(matches!(decoded.columns[2].as_ref(), Vector::Constant(_)));

        let mut merged = NumericAcc::new(&sum_spec).unwrap();
        for _ in 0..4 {
            merged.push();
        }
        merged
            .merge_partials(&decoded.columns, (0..4).map(|i| (i, i)))
            .unwrap();
        merged
            .merge_partials(&decoded.columns, (0..4).map(|i| (i, i)))
            .unwrap();
        let out = merged.emit(0..4, &sum_spec, HashAggMode::Final).unwrap();
        assert_eq!(out[0].get_scalar(0), ScalarValue::Decimal128(200, 38, 2));
        assert_eq!(out[0].get_scalar(2), ScalarValue::Decimal128(-100, 38, 2));

        // Negative constant count must still be rejected.
        let neg_cnt = Arc::new(Vector::new_constant(ScalarValue::Int64(-1), 4));
        let err = merged
            .merge_partials(
                &[
                    neg_cnt,
                    Arc::clone(&decoded.columns[1]),
                    Arc::clone(&decoded.columns[2]),
                ],
                std::iter::once((0, 0)),
            )
            .unwrap_err();
        assert!(err.message.contains("Negative partial aggregate count"));

        // Non-zero high limb falls back to Flat and merges identically.
        let mut wide = NumericAcc::new(&sum_spec).unwrap();
        wide.push();
        let huge = Vector::from_scalars(
            &DataType::Decimal(38, 2),
            &[ScalarValue::Decimal128(20_000_000_000_000_000_000, 38, 2)],
        )
        .unwrap()
        .to_flat();
        wide.update(&huge, std::iter::once((0, 0)));
        let wide_partial = wide.emit(0..1, &sum_spec, HashAggMode::Partial).unwrap();
        assert!(matches!(
            wide_partial[2].as_ref(),
            Vector::Flat(FlatVector::Decimal128 { .. })
        ));
    }

    fn decimal_accumulators(groups: usize) -> Vec<NumericAcc> {
        vec![
            NumericAcc::DecimalSum {
                sums: vec![0; groups],
                flags: vec![0; groups],
            },
            NumericAcc::DecimalLimbs {
                sum: true,
                totals: vec![WideDecimal::default(); groups],
                counts: vec![0; groups],
                scale: 2,
            },
            NumericAcc::DecimalLimbs {
                sum: false,
                totals: vec![WideDecimal::default(); groups],
                counts: vec![0; groups],
                scale: 2,
            },
            NumericAcc::DecimalExtremum {
                values: vec![0; groups],
                valid: vec![0; groups],
                min: true,
            },
            NumericAcc::DecimalExtremum {
                values: vec![0; groups],
                valid: vec![0; groups],
                min: false,
            },
        ]
    }

    fn decimal_state(acc: &NumericAcc) -> Vec<(i128, i128, u64)> {
        match acc {
            NumericAcc::DecimalSum { sums, flags } => sums
                .iter()
                .zip(flags)
                .map(|(&s, &f)| (s, 0, u64::from(f)))
                .collect(),
            NumericAcc::DecimalLimbs { totals, counts, .. } => totals
                .iter()
                .zip(counts)
                .map(|(t, &c)| {
                    let (low, high) = t.parts();
                    (low, high, c)
                })
                .collect(),
            NumericAcc::DecimalExtremum { values, valid, .. } => values
                .iter()
                .zip(valid)
                .map(|(&v, &f)| (v, 0, u64::from(f)))
                .collect(),
            _ => unreachable!("decimal accumulator"),
        }
    }

    fn narrow_and_wide(raw: &[i64], nulls: Option<Bitmap>) -> (FlatVector, FlatVector) {
        let wide: Vec<i128> = raw.iter().map(|&v| i128::from(v)).collect();
        (
            FlatVector::Int64 {
                values: AlignedBuffer::from_slice(raw),
                nulls: nulls.clone(),
            },
            FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&wide),
                precision: 18,
                scale: 2,
                nulls,
            },
        )
    }

    #[test]
    fn narrow_decimal_coefficients_match_decimal128_bit_for_bit() {
        let n = 600usize;
        let small: Vec<i64> = (0..n).map(|i| (i as i64 - 300) * 1_234_567).collect();
        let large: Vec<i64> = (0..n)
            .map(|i| match i % 5 {
                0 => i64::MAX - i as i64,
                1 => i64::MIN + i as i64,
                _ => (i as i64 - 300) * 987_654_321_987,
            })
            .collect();
        let valid: Vec<bool> = (0..n).map(|i| i % 13 != 5).collect();
        for raw in [&small, &large] {
            for nulls in [None, Some(Bitmap::from_bools(&valid))] {
                let (narrow, wide) = narrow_and_wide(raw, nulls.clone());
                // Small-group lanes, wide group counts, a few rows, and selected rows.
                let shapes: Vec<(usize, Vec<(usize, usize)>)> = vec![
                    (4, (0..n).map(|r| (r % 4, r)).collect()),
                    (20, (0..n).map(|r| (r % 20, r)).collect()),
                    (3, (0..40).map(|r| (r / 14, r)).collect()),
                    (
                        2,
                        (0..n).filter(|r| r % 3 != 0).map(|r| (r % 2, r)).collect(),
                    ),
                ];
                for (groups, rows) in &shapes {
                    let mut narrow_accs = decimal_accumulators(*groups);
                    let mut wide_accs = decimal_accumulators(*groups);
                    for (a, b) in narrow_accs.iter_mut().zip(&mut wide_accs) {
                        a.update(&narrow, rows.iter().copied());
                        b.update(&wide, rows.iter().copied());
                        assert_eq!(decimal_state(a), decimal_state(b));
                    }
                }
                // Scalars of either physical width update the same state.
                let mut narrow_accs = decimal_accumulators(1);
                let mut wide_accs = decimal_accumulators(1);
                for (a, b) in narrow_accs.iter_mut().zip(&mut wide_accs) {
                    for &v in raw.iter().take(7) {
                        a.add_scalar(0, &ScalarValue::Int64(v));
                        b.add_scalar(0, &ScalarValue::Decimal128(i128::from(v), 18, 2));
                    }
                    assert_eq!(decimal_state(a), decimal_state(b));
                }
            }
            // Dense single-group folds, including a prior sum that a prefix wraps.
            let (narrow, wide) = narrow_and_wide(raw, None);
            for start in [0, i128::MAX - 10, i128::MIN + 10] {
                for len in [0, 1, 33, n] {
                    let mut narrow_accs = decimal_accumulators(1);
                    let mut wide_accs = decimal_accumulators(1);
                    for (a, b) in narrow_accs.iter_mut().zip(&mut wide_accs).take(3) {
                        a.add_scalar(0, &ScalarValue::Decimal128(start, 38, 2));
                        b.add_scalar(0, &ScalarValue::Decimal128(start, 38, 2));
                        assert!(a.update_dense_decimal(&narrow, len));
                        assert!(b.update_dense_decimal(&wide, len));
                        assert_eq!(
                            decimal_state(a),
                            decimal_state(b),
                            "start {start} len {len}"
                        );
                    }
                }
            }
        }
        let (narrow_nulls, _) = narrow_and_wide(&small, Some(Bitmap::from_bools(&valid)));
        let mut sum = decimal_accumulators(1).remove(0);
        assert!(!sum.update_dense_decimal(&narrow_nulls, n));
    }

    #[test]
    fn narrow_decimal_pair_matches_decimal128_and_leaves_state_on_wrap() {
        let n = 520usize;
        let raw: Vec<i64> = (0..n).map(|i| (i as i64 - 200) * 7_654_321).collect();
        let gids: Vec<u32> = (0..n).map(|i| (i % 3) as u32).collect();
        let selected: Vec<usize> = (0..n).filter(|r| r % 4 != 1).collect();
        let selected_gids: Vec<u32> = selected.iter().map(|&r| (r % 3) as u32).collect();
        let valid: Vec<bool> = (0..n).map(|i| i % 11 != 2).collect();
        for nulls in [None, Some(Bitmap::from_bools(&valid))] {
            let (narrow, wide) = narrow_and_wide(&raw, nulls);
            for (gids, rows) in [(&gids, &[][..]), (&selected_gids, &selected[..])] {
                let mut states = Vec::new();
                for flat in [&narrow, &wide] {
                    let mut accs = decimal_accumulators(3);
                    let mut avg = accs.remove(2);
                    let mut sum = accs.remove(0);
                    let seen = sum
                        .update_decimal_pair(&mut avg, flat, gids, rows)
                        .expect("no prefix wraps");
                    states.push((seen, decimal_state(&sum), decimal_state(&avg)));
                }
                assert_eq!(states[0], states[1]);
            }
        }
        // A wrapping prefix leaves both accumulators for replay.
        let (narrow, _) = narrow_and_wide(&[i64::MAX, i64::MAX], None);
        let mut sum = NumericAcc::DecimalSum {
            sums: vec![i128::MAX - 1],
            flags: vec![SUM_VALID],
        };
        let mut avg = decimal_accumulators(1).remove(2);
        assert!(sum
            .update_decimal_pair(&mut avg, &narrow, &[0, 0], &[])
            .is_none());
        assert_eq!(decimal_state(&sum), vec![(i128::MAX - 1, 0, 1)]);
        assert_eq!(decimal_state(&avg), vec![(0, 0, 0)]);
    }
}
