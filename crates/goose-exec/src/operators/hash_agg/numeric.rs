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
mod tests;
mod variance;
mod wide_decimal;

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

use self::variance::add_centered_i64;
use self::variance::add_centered_narrow;
pub(super) use self::variance::add_variance;
use self::variance::merge_centered_i64;
pub(super) use self::variance::merge_variance;
pub(super) use self::variance::nonnegative_variance;
pub(super) use self::variance::weighted_product;
use self::wide_decimal::add_extreme;
use self::wide_decimal::add_sum;
use self::wide_decimal::narrow_magnitude_bound;
use self::wide_decimal::stage_decimal_pair;
use self::wide_decimal::update_small_decimal_groups;
pub(super) use self::wide_decimal::DecimalGroupCounts;
pub use self::wide_decimal::WideDecimal;
pub(super) use self::wide_decimal::SMALL_DECIMAL_GROUPS;
use self::wide_decimal::SUM_OVERFLOW;
use self::wide_decimal::SUM_VALID;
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
