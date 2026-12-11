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

//! Compressed-domain predicate certificates, packed-page predicate evaluation, and fixed-width
//! packed-page `COUNT / SUM / MIN / MAX` (+ adjusted product) kernels for `.goose` scans.

use std::sync::Arc;

use exn::Result;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::runtime_filter::ExactBitset;
use goose_vector::Bitmap;
use goose_vector::BloomFilter;
use goose_vector::ConstantVector;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RuntimeFilter;
use goose_vector::ScanAggAdjOp;
use goose_vector::ScanAggOp;
use goose_vector::ScanAggSpec;
use goose_vector::ScanAggStateKind;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::goose_db::fsst::literal_like_prefix;
use crate::goose_db::paged::page_pruned_by_predicates;
use crate::goose_db::paged::unpack_u64_lanes;
use crate::goose_db::paged::PageDecodeScratch;
use crate::goose_db::paged::PageEncoding;
use crate::goose_db::paged::PageIndex;
use crate::goose_db::schema::nanos_to_micros;
use crate::parquet_decoder::EarlyPredicate;
use crate::runtime_filter::RuntimeFilterKind;
use crate::stats::ColumnStats;
use crate::IoError;

// =============================================================================
// 1. Stripe-Level & Page-Level Always-True Predicate Certificates
// =============================================================================

#[inline]
fn exact_ordered_scalar_cmp(
    a: &ScalarValue,
    b: &ScalarValue,
    data_type: &DataType,
) -> Option<std::cmp::Ordering> {
    match (data_type, a, b) {
        (DataType::Boolean, ScalarValue::Boolean(x), ScalarValue::Boolean(y)) => Some(x.cmp(y)),
        (DataType::Int8, ScalarValue::Int8(x), ScalarValue::Int8(y)) => Some(x.cmp(y)),
        (DataType::Int16, ScalarValue::Int16(x), ScalarValue::Int16(y)) => Some(x.cmp(y)),
        (DataType::Int32, ScalarValue::Int32(x), ScalarValue::Int32(y))
        | (DataType::Date32, ScalarValue::Date32(x), ScalarValue::Date32(y)) => Some(x.cmp(y)),
        (DataType::Int64, ScalarValue::Int64(x), ScalarValue::Int64(y))
        | (
            DataType::TimestampMicros,
            ScalarValue::TimestampMicros(x),
            ScalarValue::TimestampMicros(y),
        ) => Some(x.cmp(y)),
        (DataType::UInt8, ScalarValue::UInt8(x), ScalarValue::UInt8(y)) => Some(x.cmp(y)),
        (DataType::UInt16, ScalarValue::UInt16(x), ScalarValue::UInt16(y)) => Some(x.cmp(y)),
        (DataType::UInt32, ScalarValue::UInt32(x), ScalarValue::UInt32(y)) => Some(x.cmp(y)),
        (DataType::UInt64, ScalarValue::UInt64(x), ScalarValue::UInt64(y)) => Some(x.cmp(y)),
        (
            DataType::Decimal(_, s),
            ScalarValue::Decimal128(x, _, sx),
            ScalarValue::Decimal128(y, _, sy),
        ) if sx == s && sy == s => Some(x.cmp(y)),
        (DataType::Utf8, ScalarValue::Utf8(x), ScalarValue::Utf8(y)) => Some(x.cmp(y)),
        (DataType::Binary, ScalarValue::Binary(x), ScalarValue::Binary(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// Pure literal prefix pattern `"{prefix}%"` with no interior `%`, `_`, or `\` escapes.
#[inline]
fn pure_like_prefix(pattern: &str) -> Option<&[u8]> {
    let prefix = literal_like_prefix(pattern)?;
    let pat_bytes = pattern.as_bytes();
    let ok = pat_bytes.len() == prefix.len() + 1
        && pat_bytes.last() == Some(&b'%')
        && !prefix.contains(&b'%')
        && !prefix.contains(&b'_')
        && !prefix.contains(&b'\\');
    ok.then_some(prefix)
}

fn single_pred_always_true_stats(
    stats: &ColumnStats,
    num_rows: u64,
    data_type: &DataType,
    pred: &EarlyPredicate,
) -> bool {
    match pred {
        EarlyPredicate::IsNotNull => stats.null_count == Some(0),
        EarlyPredicate::IsNull => stats.null_count == Some(num_rows),
        EarlyPredicate::Cmp { op, lit } => {
            if stats.null_count != Some(0) || lit.is_null() {
                return false;
            }
            let (Some(lo), Some(hi)) = (stats.min.as_ref(), stats.max.as_ref()) else {
                return false;
            };
            let (Some(ord_lo), Some(ord_hi)) = (
                exact_ordered_scalar_cmp(lo, lit, data_type),
                exact_ordered_scalar_cmp(hi, lit, data_type),
            ) else {
                return false;
            };
            match op {
                BinaryOp::Eq => ord_lo.is_eq() && ord_hi.is_eq(),
                BinaryOp::NotEq => ord_hi.is_lt() || ord_lo.is_gt(),
                BinaryOp::Lt => ord_hi.is_lt(),
                BinaryOp::LtEq => ord_hi.is_le(),
                BinaryOp::Gt => ord_lo.is_gt(),
                BinaryOp::GtEq => ord_lo.is_ge(),
                _ => false,
            }
        }
        EarlyPredicate::Between { low, high } => {
            single_pred_always_true_stats(
                stats,
                num_rows,
                data_type,
                &EarlyPredicate::Cmp {
                    op: BinaryOp::GtEq,
                    lit: low.clone(),
                },
            ) && single_pred_always_true_stats(
                stats,
                num_rows,
                data_type,
                &EarlyPredicate::Cmp {
                    op: BinaryOp::LtEq,
                    lit: high.clone(),
                },
            )
        }
        EarlyPredicate::InSet(vals) => {
            if stats.null_count != Some(0) || vals.is_empty() {
                return false;
            }
            let (Some(lo), Some(hi)) = (stats.min.as_ref(), stats.max.as_ref()) else {
                return false;
            };
            if exact_ordered_scalar_cmp(lo, hi, data_type) != Some(std::cmp::Ordering::Equal) {
                return false;
            }
            vals.iter().any(|v| {
                exact_ordered_scalar_cmp(lo, v, data_type) == Some(std::cmp::Ordering::Equal)
            })
        }
        EarlyPredicate::Like(pattern) => {
            if stats.null_count != Some(0) || *data_type != DataType::Utf8 {
                return false;
            }
            let Some(prefix) = pure_like_prefix(pattern) else {
                return false;
            };
            match (stats.min.as_ref(), stats.max.as_ref()) {
                (Some(ScalarValue::Utf8(lo)), Some(ScalarValue::Utf8(hi))) => {
                    lo.as_bytes().starts_with(prefix) && hi.as_bytes().starts_with(prefix)
                }
                _ => false,
            }
        }
        EarlyPredicate::NotLike(_) => false,
        EarlyPredicate::Runtime(rf) => match &rf.kind {
            RuntimeFilterKind::Range { min, max } => single_pred_always_true_stats(
                stats,
                num_rows,
                data_type,
                &EarlyPredicate::Between {
                    low: min.clone(),
                    high: max.clone(),
                },
            ),
            _ => false,
        },
    }
}

/// Sound certificate returning `true` only when every row in a stripe of `num_rows` rows is
/// guaranteed to satisfy all `preds` without reading or decoding the column.
pub(in crate::goose_db) fn stripe_always_true_by_predicates(
    stats: &ColumnStats,
    num_rows: u64,
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    if preds.is_empty() || num_rows == 0 {
        return true;
    }
    preds
        .iter()
        .all(|p| single_pred_always_true_stats(stats, num_rows, data_type, p))
}

fn single_pred_always_true_page(
    index: &PageIndex,
    page_idx: usize,
    data_type: &DataType,
    pred: &EarlyPredicate,
) -> bool {
    let Some(entry) = index.pages.get(page_idx) else {
        return false;
    };
    if entry.num_rows == 0 {
        return true;
    }
    if matches!(data_type, DataType::Float32 | DataType::Float64) {
        return matches!(pred, EarlyPredicate::IsNotNull if entry.null_count == 0)
            || matches!(pred, EarlyPredicate::IsNull if entry.null_count == entry.num_rows);
    }
    match pred {
        EarlyPredicate::IsNotNull => entry.null_count == 0,
        EarlyPredicate::IsNull => entry.null_count == entry.num_rows,
        EarlyPredicate::Cmp { op, lit } => {
            if entry.null_count != 0 || lit.is_null() {
                return false;
            }
            let complement = match op {
                BinaryOp::Eq => BinaryOp::NotEq,
                BinaryOp::NotEq => BinaryOp::Eq,
                BinaryOp::Lt => BinaryOp::GtEq,
                BinaryOp::LtEq => BinaryOp::Gt,
                BinaryOp::Gt => BinaryOp::LtEq,
                BinaryOp::GtEq => BinaryOp::Lt,
                _ => return false,
            };
            page_pruned_by_predicates(
                entry,
                data_type,
                &[EarlyPredicate::Cmp {
                    op: complement,
                    lit: lit.clone(),
                }],
            )
        }
        EarlyPredicate::Between { low, high } => {
            single_pred_always_true_page(
                index,
                page_idx,
                data_type,
                &EarlyPredicate::Cmp {
                    op: BinaryOp::GtEq,
                    lit: low.clone(),
                },
            ) && single_pred_always_true_page(
                index,
                page_idx,
                data_type,
                &EarlyPredicate::Cmp {
                    op: BinaryOp::LtEq,
                    lit: high.clone(),
                },
            )
        }
        EarlyPredicate::InSet(vals) => {
            if entry.null_count != 0 || vals.is_empty() {
                return false;
            }
            vals.iter().any(|v| {
                !v.is_null()
                    && page_pruned_by_predicates(
                        entry,
                        data_type,
                        &[EarlyPredicate::Cmp {
                            op: BinaryOp::NotEq,
                            lit: v.clone(),
                        }],
                    )
            })
        }
        EarlyPredicate::Like(pattern) => {
            if entry.null_count != 0 || *data_type != DataType::Utf8 {
                return false;
            }
            let Some(prefix) = pure_like_prefix(pattern) else {
                return false;
            };
            let Ok(prefix_str) = std::str::from_utf8(prefix) else {
                return false;
            };
            let Some(&last_b) = prefix.last() else {
                return false;
            };
            // Construct strict ASCII lexicographic successor `next_prefix` (`"PROMO"` ->
            // `"PROMP"`).
            if last_b >= 0x7F {
                return false;
            }
            let mut next_bytes = prefix.to_vec();
            *next_bytes.last_mut().expect("non-empty prefix") = last_b + 1;
            let Ok(next_prefix) = String::from_utf8(next_bytes) else {
                return false;
            };
            page_pruned_by_predicates(
                entry,
                data_type,
                &[EarlyPredicate::Cmp {
                    op: BinaryOp::Lt,
                    lit: ScalarValue::Utf8(prefix_str.to_owned()),
                }],
            ) && page_pruned_by_predicates(
                entry,
                data_type,
                &[EarlyPredicate::Cmp {
                    op: BinaryOp::GtEq,
                    lit: ScalarValue::Utf8(next_prefix),
                }],
            )
        }
        EarlyPredicate::NotLike(_) => false,
        EarlyPredicate::Runtime(rf) => match &rf.kind {
            RuntimeFilterKind::Range { min, max } => single_pred_always_true_page(
                index,
                page_idx,
                data_type,
                &EarlyPredicate::Between {
                    low: min.clone(),
                    high: max.clone(),
                },
            ),
            _ => false,
        },
    }
}

/// Sound page-level certificate returning `true` when every row in `index.pages[page_idx]` is
/// guaranteed to satisfy all `preds` from `PGI1` zone-map bounds alone (zero page data I/O).
pub(in crate::goose_db) fn page_always_true_in_index(
    index: &PageIndex,
    page_idx: usize,
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    if preds.is_empty() {
        return true;
    }
    preds
        .iter()
        .all(|p| single_pred_always_true_page(index, page_idx, data_type, p))
}

// =============================================================================
// 2. Packed-Domain Page Null Header & Integer Lane Normalization
// =============================================================================

enum NullHeader<'a> {
    NoNulls,
    AllNulls,
    Validity(&'a [u8]),
}

#[inline]
fn parse_null_header(raw: &[u8], num_rows: usize) -> Result<(NullHeader<'_>, &[u8]), IoError> {
    let Some((&tag, rest)) = raw.split_first() else {
        exn::bail!(IoError::data_corruption("Truncated Goose page null header"));
    };
    match tag {
        0 => Ok((NullHeader::NoNulls, rest)),
        1 => Ok((NullHeader::AllNulls, rest)),
        2 => {
            let nbytes = num_rows.div_ceil(8);
            if rest.len() < nbytes {
                exn::bail!(IoError::data_corruption(
                    "Truncated Goose page validity bitmap"
                ));
            }
            Ok((NullHeader::Validity(&rest[..nbytes]), &rest[nbytes..]))
        }
        _ => exn::bail!(IoError::data_corruption("Invalid Goose page null tag")),
    }
}

#[inline]
fn validity_word(validity_bytes: &[u8], word_idx: usize, num_rows: usize) -> u64 {
    let byte_start = word_idx * 8;
    if byte_start >= validity_bytes.len() {
        return 0;
    }
    let rem_bytes = validity_bytes.len() - byte_start;
    let mut w = if rem_bytes >= 8 {
        u64::from_le_bytes(
            validity_bytes[byte_start..byte_start + 8]
                .try_into()
                .unwrap(),
        )
    } else {
        let mut tmp = 0u64;
        for (k, &b) in validity_bytes[byte_start..].iter().enumerate() {
            tmp |= u64::from(b) << (k * 8);
        }
        tmp
    };
    let row_start = word_idx * 64;
    let rem_rows = num_rows.saturating_sub(row_start);
    if rem_rows < 64 {
        w &= if rem_rows == 0 {
            0
        } else {
            (1u64 << rem_rows) - 1
        };
    }
    w
}

#[inline]
fn active_word(active: Option<&SelectivityVector>, word_idx: usize, num_rows: usize) -> u64 {
    let row_start = word_idx * 64;
    let rem_rows = num_rows.saturating_sub(row_start).min(64);
    let tail_mask = if rem_rows == 64 {
        u64::MAX
    } else if rem_rows == 0 {
        0
    } else {
        (1u64 << rem_rows) - 1
    };
    match active {
        None => tail_mask,
        Some(sel) => match sel.as_bitmap() {
            None => tail_mask,
            Some(bm) => {
                if word_idx < bm.num_words() {
                    bm.get_word(word_idx) & tail_mask
                } else {
                    0
                }
            }
        },
    }
}

#[inline]
fn read_varint_u32_local(src: &[u8], pos: &mut usize) -> Result<u32, IoError> {
    let mut shift = 0u32;
    let mut v = 0u32;
    loop {
        if *pos >= src.len() || shift >= 35 {
            exn::bail!(IoError::data_corruption("Invalid Goose v2 varint"));
        }
        let b = src[*pos];
        *pos += 1;
        v |= u32::from(b & 0x7F) << shift;
        if b & 0x80 == 0 {
            return Ok(v);
        }
        shift += 7;
    }
}

#[derive(Clone, Copy)]
enum PackedLaneKind {
    Int8,
    Int16,
    Int32,
    Int64,
    Date32,
    TimestampNanos,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    NarrowDecimal { precision: u8, scale: i8 },
}

impl PackedLaneKind {
    fn from_type(dt: &DataType, narrow_decimal_i64: bool) -> Option<Self> {
        match dt {
            DataType::Int8 => Some(Self::Int8),
            DataType::Int16 => Some(Self::Int16),
            DataType::Int32 => Some(Self::Int32),
            DataType::Int64 => Some(Self::Int64),
            DataType::Date32 => Some(Self::Date32),
            DataType::TimestampMicros => Some(Self::TimestampNanos),
            DataType::UInt8 => Some(Self::UInt8),
            DataType::UInt16 => Some(Self::UInt16),
            DataType::UInt32 => Some(Self::UInt32),
            DataType::UInt64 => Some(Self::UInt64),
            DataType::Decimal(p, s) if narrow_decimal_i64 => Some(Self::NarrowDecimal {
                precision: *p,
                scale: *s,
            }),
            _ => None,
        }
    }

    #[inline]
    fn is_u64(self) -> bool {
        matches!(self, Self::UInt64)
    }

    /// Normalizes a decoded physical `i64` lane to match `IntLikeKind::vector_from_i64` semantics.
    #[inline]
    fn normalize_i64(self, raw: i64) -> i64 {
        match self {
            Self::Int8 => i64::from(raw as i8),
            Self::Int16 => i64::from(raw as i16),
            Self::Int32 | Self::Date32 => i64::from(raw as i32),
            Self::UInt8 => i64::from(raw as u8),
            Self::UInt16 => i64::from(raw as u16),
            Self::UInt32 => i64::from(raw as u32),
            Self::TimestampNanos => nanos_to_micros(raw),
            Self::Int64 | Self::NarrowDecimal { .. } => raw,
            Self::UInt64 => raw,
        }
    }

    #[inline]
    fn is_canonical_range(self, lo: i64, hi: i64) -> bool {
        match self {
            Self::Int8 => lo >= i64::from(i8::MIN) && hi <= i64::from(i8::MAX),
            Self::Int16 => lo >= i64::from(i16::MIN) && hi <= i64::from(i16::MAX),
            Self::Int32 | Self::Date32 => lo >= i64::from(i32::MIN) && hi <= i64::from(i32::MAX),
            Self::UInt8 => lo >= 0 && hi <= i64::from(u8::MAX),
            Self::UInt16 => lo >= 0 && hi <= i64::from(u16::MAX),
            Self::UInt32 => lo >= 0 && hi <= i64::from(u32::MAX),
            Self::Int64 | Self::NarrowDecimal { .. } => true,
            // `nanos_to_micros` is monotonically non-decreasing (`div_euclid(1_000)`).
            Self::TimestampNanos => true,
            Self::UInt64 => false,
        }
    }

    fn constant_scalar(self, raw_bits: u64) -> ScalarValue {
        let raw_i64 = raw_bits as i64;
        match self {
            Self::Int8 => ScalarValue::Int8(raw_i64 as i8),
            Self::Int16 => ScalarValue::Int16(raw_i64 as i16),
            Self::Int32 => ScalarValue::Int32(raw_i64 as i32),
            Self::Int64 => ScalarValue::Int64(raw_i64),
            Self::Date32 => ScalarValue::Date32(raw_i64 as i32),
            Self::TimestampNanos => ScalarValue::TimestampMicros(nanos_to_micros(raw_i64)),
            Self::UInt8 => ScalarValue::UInt8(raw_i64 as u8),
            Self::UInt16 => ScalarValue::UInt16(raw_i64 as u16),
            Self::UInt32 => ScalarValue::UInt32(raw_i64 as u32),
            Self::UInt64 => ScalarValue::UInt64(raw_bits),
            Self::NarrowDecimal { precision, scale } => {
                ScalarValue::Decimal128(i128::from(raw_i64), precision, scale)
            }
        }
    }
}

// =============================================================================
// 3. Packed-Domain Page Predicate Evaluator
// =============================================================================

enum CompiledPredI64 {
    IsNull,
    IsNotNull,
    AlwaysFalseOnNonNull,
    Eq(i64),
    NotEq(i64),
    Lt(i64),
    LtEq(i64),
    Gt(i64),
    GtEq(i64),
    Between(i64, i64),
    InSet(Vec<i64>),
    /// Integer join-key membership: the `[min, max]` bounds, then the exact bitset or Bloom probe.
    Runtime {
        min: i64,
        max: i64,
        exact_bitset: Option<Arc<ExactBitset>>,
        bloom: Option<Arc<BloomFilter>>,
    },
}

impl CompiledPredI64 {
    #[inline]
    fn eval_non_null(&self, v: i64) -> bool {
        match self {
            Self::IsNull | Self::AlwaysFalseOnNonNull => false,
            Self::IsNotNull => true,
            Self::Eq(x) => v == *x,
            Self::NotEq(x) => v != *x,
            Self::Lt(x) => v < *x,
            Self::LtEq(x) => v <= *x,
            Self::Gt(x) => v > *x,
            Self::GtEq(x) => v >= *x,
            Self::Between(lo, hi) => v >= *lo && v <= *hi,
            Self::InSet(vals) => vals.contains(&v),
            Self::Runtime {
                min,
                max,
                exact_bitset,
                bloom,
            } => {
                v >= *min
                    && v <= *max
                    && match (exact_bitset, bloom) {
                        (Some(bits), _) => {
                            bits.might_contain_offset((v as u64).wrapping_sub(*min as u64))
                        }
                        (None, Some(bloom)) => bloom.might_contain_i64(v),
                        (None, None) => true,
                    }
            }
        }
    }

    #[inline]
    fn eval_null(&self) -> bool {
        matches!(self, Self::IsNull)
    }

    #[inline]
    fn rejects_null(&self) -> bool {
        !matches!(self, Self::IsNull)
    }
}

enum CompiledPredU64 {
    IsNull,
    IsNotNull,
    AlwaysFalseOnNonNull,
    Eq(u64),
    NotEq(u64),
    Lt(u64),
    LtEq(u64),
    Gt(u64),
    GtEq(u64),
    Between(u64, u64),
    InSet(Vec<u64>),
}

impl CompiledPredU64 {
    #[inline]
    fn eval_non_null(&self, v: u64) -> bool {
        match self {
            Self::IsNull | Self::AlwaysFalseOnNonNull => false,
            Self::IsNotNull => true,
            Self::Eq(x) => v == *x,
            Self::NotEq(x) => v != *x,
            Self::Lt(x) => v < *x,
            Self::LtEq(x) => v <= *x,
            Self::Gt(x) => v > *x,
            Self::GtEq(x) => v >= *x,
            Self::Between(lo, hi) => v >= *lo && v <= *hi,
            Self::InSet(vals) => vals.contains(&v),
        }
    }

    #[inline]
    fn eval_null(&self) -> bool {
        matches!(self, Self::IsNull)
    }
}

fn lit_to_logical_i64(lit: &ScalarValue, kind: PackedLaneKind) -> Option<i64> {
    match (kind, lit) {
        (PackedLaneKind::Int8, ScalarValue::Int8(v)) => Some(i64::from(*v)),
        (PackedLaneKind::Int16, ScalarValue::Int16(v)) => Some(i64::from(*v)),
        (PackedLaneKind::Int32, ScalarValue::Int32(v))
        | (PackedLaneKind::Date32, ScalarValue::Date32(v)) => Some(i64::from(*v)),
        (PackedLaneKind::Int64, ScalarValue::Int64(v))
        | (PackedLaneKind::TimestampNanos, ScalarValue::TimestampMicros(v)) => Some(*v),
        (PackedLaneKind::UInt8, ScalarValue::UInt8(v)) => Some(i64::from(*v)),
        (PackedLaneKind::UInt16, ScalarValue::UInt16(v)) => Some(i64::from(*v)),
        (PackedLaneKind::UInt32, ScalarValue::UInt32(v)) => Some(i64::from(*v)),
        (PackedLaneKind::NarrowDecimal { scale, .. }, ScalarValue::Decimal128(v, _, s))
            if *s == scale =>
        {
            i64::try_from(*v).ok()
        }
        _ => None,
    }
}

/// Compiles a runtime filter only where the decoded evaluator (`RuntimeFilter::eval_on_vector`)
/// probes the same logical integer, so packed and decoded selections agree bit for bit.
fn compile_runtime_i64(rf: &RuntimeFilter, kind: PackedLaneKind) -> Option<CompiledPredI64> {
    let (min, max, exact_bitset, bloom) = match &rf.kind {
        RuntimeFilterKind::Empty => return Some(CompiledPredI64::AlwaysFalseOnNonNull),
        RuntimeFilterKind::Range { min, max } => {
            return Some(CompiledPredI64::Between(
                lit_to_logical_i64(min, kind)?,
                lit_to_logical_i64(max, kind)?,
            ));
        }
        RuntimeFilterKind::Utf8 { .. } => return None,
        RuntimeFilterKind::Int32 {
            min,
            max,
            exact_bitset,
            bloom,
        } => {
            let supported = matches!(
                kind,
                PackedLaneKind::Int32 | PackedLaneKind::Date32 | PackedLaneKind::Int64
            );
            supported.then_some((i64::from(*min), i64::from(*max), exact_bitset, bloom))?
        }
        RuntimeFilterKind::Int64 {
            min,
            max,
            exact_bitset,
            bloom,
        } => {
            let supported = match kind {
                PackedLaneKind::Int32
                | PackedLaneKind::Date32
                | PackedLaneKind::Int64
                | PackedLaneKind::TimestampNanos => true,
                PackedLaneKind::NarrowDecimal { scale, .. } => {
                    matches!(rf.logical_type(), Some(DataType::Decimal(_, s)) if *s == scale)
                }
                _ => false,
            };
            supported.then_some((*min, *max, exact_bitset, bloom))?
        }
    };
    Some(CompiledPredI64::Runtime {
        min,
        max,
        exact_bitset: exact_bitset.clone(),
        bloom: bloom.clone(),
    })
}

fn compile_preds_i64(
    preds: &[EarlyPredicate],
    kind: PackedLaneKind,
) -> Option<Vec<CompiledPredI64>> {
    let mut out = Vec::with_capacity(preds.len());
    for p in preds {
        match p {
            EarlyPredicate::IsNull => out.push(CompiledPredI64::IsNull),
            EarlyPredicate::IsNotNull => out.push(CompiledPredI64::IsNotNull),
            EarlyPredicate::Cmp { op, lit } => {
                if lit.is_null() {
                    out.push(CompiledPredI64::AlwaysFalseOnNonNull);
                    continue;
                }
                let v = lit_to_logical_i64(lit, kind)?;
                out.push(match op {
                    BinaryOp::Eq => CompiledPredI64::Eq(v),
                    BinaryOp::NotEq => CompiledPredI64::NotEq(v),
                    BinaryOp::Lt => CompiledPredI64::Lt(v),
                    BinaryOp::LtEq => CompiledPredI64::LtEq(v),
                    BinaryOp::Gt => CompiledPredI64::Gt(v),
                    BinaryOp::GtEq => CompiledPredI64::GtEq(v),
                    _ => return None,
                });
            }
            EarlyPredicate::Between { low, high } => {
                if low.is_null() || high.is_null() {
                    out.push(CompiledPredI64::AlwaysFalseOnNonNull);
                    continue;
                }
                out.push(CompiledPredI64::Between(
                    lit_to_logical_i64(low, kind)?,
                    lit_to_logical_i64(high, kind)?,
                ));
            }
            EarlyPredicate::InSet(vals) if vals.len() <= 32 => {
                let mut set = Vec::with_capacity(vals.len());
                for lit in vals {
                    if lit.is_null() {
                        continue;
                    }
                    set.push(lit_to_logical_i64(lit, kind)?);
                }
                if set.is_empty() {
                    out.push(CompiledPredI64::AlwaysFalseOnNonNull);
                } else {
                    out.push(CompiledPredI64::InSet(set));
                }
            }
            EarlyPredicate::Runtime(rf) => out.push(compile_runtime_i64(rf, kind)?),
            _ => return None,
        }
    }
    Some(out)
}

fn compile_preds_u64(preds: &[EarlyPredicate]) -> Option<Vec<CompiledPredU64>> {
    let mut out = Vec::with_capacity(preds.len());
    for p in preds {
        match p {
            EarlyPredicate::IsNull => out.push(CompiledPredU64::IsNull),
            EarlyPredicate::IsNotNull => out.push(CompiledPredU64::IsNotNull),
            EarlyPredicate::Cmp { op, lit } => {
                if lit.is_null() {
                    out.push(CompiledPredU64::AlwaysFalseOnNonNull);
                    continue;
                }
                let ScalarValue::UInt64(v) = lit else {
                    return None;
                };
                out.push(match op {
                    BinaryOp::Eq => CompiledPredU64::Eq(*v),
                    BinaryOp::NotEq => CompiledPredU64::NotEq(*v),
                    BinaryOp::Lt => CompiledPredU64::Lt(*v),
                    BinaryOp::LtEq => CompiledPredU64::LtEq(*v),
                    BinaryOp::Gt => CompiledPredU64::Gt(*v),
                    BinaryOp::GtEq => CompiledPredU64::GtEq(*v),
                    _ => return None,
                });
            }
            EarlyPredicate::Between { low, high } => {
                if low.is_null() || high.is_null() {
                    out.push(CompiledPredU64::AlwaysFalseOnNonNull);
                    continue;
                }
                let (ScalarValue::UInt64(l), ScalarValue::UInt64(h)) = (low, high) else {
                    return None;
                };
                out.push(CompiledPredU64::Between(*l, *h));
            }
            EarlyPredicate::InSet(vals) if vals.len() <= 32 => {
                let mut set = Vec::with_capacity(vals.len());
                for lit in vals {
                    if lit.is_null() {
                        continue;
                    }
                    let ScalarValue::UInt64(v) = lit else {
                        return None;
                    };
                    set.push(*v);
                }
                if set.is_empty() {
                    out.push(CompiledPredU64::AlwaysFalseOnNonNull);
                } else {
                    out.push(CompiledPredU64::InSet(set));
                }
            }
            _ => return None,
        }
    }
    Some(out)
}

#[inline]
fn range_outcome_i64(preds: &[CompiledPredI64], lo: i64, hi: i64) -> Option<bool> {
    if lo > hi {
        return None;
    }
    let mut all_true = true;
    for p in preds {
        match p {
            CompiledPredI64::IsNull | CompiledPredI64::AlwaysFalseOnNonNull => return Some(false),
            CompiledPredI64::IsNotNull => {}
            CompiledPredI64::Eq(x) => {
                if *x < lo || *x > hi {
                    return Some(false);
                }
                if lo != *x || hi != *x {
                    all_true = false;
                }
            }
            CompiledPredI64::NotEq(x) => {
                if lo == *x && hi == *x {
                    return Some(false);
                }
                if lo <= *x && *x <= hi {
                    all_true = false;
                }
            }
            CompiledPredI64::Lt(x) => {
                if lo >= *x {
                    return Some(false);
                }
                if hi >= *x {
                    all_true = false;
                }
            }
            CompiledPredI64::LtEq(x) => {
                if lo > *x {
                    return Some(false);
                }
                if hi > *x {
                    all_true = false;
                }
            }
            CompiledPredI64::Gt(x) => {
                if hi <= *x {
                    return Some(false);
                }
                if lo <= *x {
                    all_true = false;
                }
            }
            CompiledPredI64::GtEq(x) => {
                if hi < *x {
                    return Some(false);
                }
                if lo < *x {
                    all_true = false;
                }
            }
            CompiledPredI64::Between(a, b) => {
                if a > b || hi < *a || lo > *b {
                    return Some(false);
                }
                if lo < *a || hi > *b {
                    all_true = false;
                }
            }
            CompiledPredI64::InSet(vals) => {
                if vals.iter().all(|&x| x < lo || x > hi) {
                    return Some(false);
                }
                if lo != hi || !vals.contains(&lo) {
                    all_true = false;
                }
            }
            CompiledPredI64::Runtime {
                min,
                max,
                exact_bitset,
                bloom,
            } => {
                if hi < *min || lo > *max {
                    return Some(false);
                }
                if lo == hi {
                    if !p.eval_non_null(lo) {
                        return Some(false);
                    }
                } else if lo < *min || hi > *max || exact_bitset.is_some() || bloom.is_some() {
                    all_true = false;
                }
            }
        }
    }
    all_true.then_some(true)
}

fn build_selection_from_words(words: MutableBuffer<u64>, num_rows: usize) -> SelectivityVector {
    SelectivityVector::from_bitmap(Bitmap::from_raw_words(words.freeze(), num_rows))
}

fn mask_all_valid_with_active(
    null_hdr: &NullHeader<'_>,
    num_rows: usize,
    initial_active: Option<&SelectivityVector>,
) -> SelectivityVector {
    let nwords = num_rows.div_ceil(64);
    match (null_hdr, initial_active) {
        (NullHeader::NoNulls, None) => SelectivityVector::all(num_rows),
        (NullHeader::NoNulls, Some(sel)) => sel.clone(),
        (NullHeader::AllNulls, _) => SelectivityVector::empty(num_rows),
        (NullHeader::Validity(vb), active) => {
            let mut words = MutableBuffer::<u64>::with_capacity(nwords);
            words.resize(nwords, 0);
            for (wi, dst) in words.iter_mut().enumerate() {
                *dst = active_word(active, wi, num_rows) & validity_word(vb, wi, num_rows);
            }
            build_selection_from_words(words, num_rows)
        }
    }
}

fn mask_all_null_with_active(
    null_hdr: &NullHeader<'_>,
    num_rows: usize,
    initial_active: Option<&SelectivityVector>,
) -> SelectivityVector {
    let nwords = num_rows.div_ceil(64);
    match (null_hdr, initial_active) {
        (NullHeader::NoNulls, _) => SelectivityVector::empty(num_rows),
        (NullHeader::AllNulls, None) => SelectivityVector::all(num_rows),
        (NullHeader::AllNulls, Some(sel)) => sel.clone(),
        (NullHeader::Validity(vb), active) => {
            let mut words = MutableBuffer::<u64>::with_capacity(nwords);
            words.resize(nwords, 0);
            for (wi, dst) in words.iter_mut().enumerate() {
                *dst = active_word(active, wi, num_rows) & !validity_word(vb, wi, num_rows);
            }
            build_selection_from_words(words, num_rows)
        }
    }
}

/// Evaluates `preds` directly on decompressed `.goose` page bytes without allocating a `FlatVector`
/// or widening `NarrowDecimal` to `i128`.
///
/// `Ok(None)` means the page needs the decoded evaluator. Otherwise the selection is final. When
/// `need_output_vector` is set, a non-null `Constant` page also returns its vector; for other
/// surviving pages the caller decodes the projected column without evaluating `preds` again.
#[expect(
    clippy::too_many_arguments,
    reason = "Direct page-byte predicate evaluation shares decode scratch and avoids wrapper allocations"
)]
pub(in crate::goose_db) fn try_eval_page_predicates_packed(
    raw: &[u8],
    index: &PageIndex,
    page_idx: usize,
    field: &Field,
    narrow_decimal_i64: bool,
    preds: &[EarlyPredicate],
    initial_active: Option<&SelectivityVector>,
    need_output_vector: bool,
    scratch: &mut PageDecodeScratch,
) -> Result<Option<(SelectivityVector, Option<Vector>)>, IoError> {
    if preds.is_empty() {
        return Ok(None);
    }
    let Some(entry) = index.pages.get(page_idx) else {
        return Ok(None);
    };
    let num_rows = entry.num_rows as usize;
    if num_rows == 0 {
        return Ok(Some((SelectivityVector::empty(0), None)));
    }
    let Some(kind) = PackedLaneKind::from_type(&field.data_type, narrow_decimal_i64) else {
        return Ok(None);
    };
    if !matches!(
        entry.encoding,
        PageEncoding::Constant
            | PageEncoding::ForBitPack
            | PageEncoding::PforFastLanes1024
            | PageEncoding::Rle
            | PageEncoding::Plain
    ) {
        return Ok(None);
    }
    // Native `eval_pfor_predicates` evaluates non-runtime predicates directly on packed FastLanes
    // words without unpacking; let `eval_v2_page_predicates` take it unless a runtime filter is
    // present (which this packed kernel handles with zero `Vector` allocation).
    if entry.encoding == PageEncoding::PforFastLanes1024
        && (kind.is_u64()
            || (!cfg!(test)
                && !preds
                    .iter()
                    .any(|p| matches!(p, EarlyPredicate::Runtime(_)))))
    {
        return Ok(None);
    }

    if kind.is_u64() {
        let Some(cpreds) = compile_preds_u64(preds) else {
            return Ok(None);
        };
        return eval_packed_u64(
            raw,
            entry.encoding,
            num_rows,
            &cpreds,
            initial_active,
            need_output_vector,
            scratch,
        );
    }

    let Some(cpreds) = compile_preds_i64(preds, kind) else {
        return Ok(None);
    };
    let (null_hdr, body) = parse_null_header(raw, num_rows)?;
    let null_passes = cpreds.iter().all(CompiledPredI64::eval_null);
    let rejects_null = cpreds.iter().all(CompiledPredI64::rejects_null);

    if matches!(null_hdr, NullHeader::AllNulls) {
        let sel = if null_passes {
            mask_all_null_with_active(&null_hdr, num_rows, initial_active)
        } else {
            SelectivityVector::empty(num_rows)
        };
        return Ok(Some((sel, None)));
    }

    let eval_lane = |raw_i64: i64| -> bool {
        let v = kind.normalize_i64(raw_i64);
        cpreds.iter().all(|p| p.eval_non_null(v))
    };

    match entry.encoding {
        PageEncoding::Constant => {
            if body.len() < 8 {
                exn::bail!(IoError::data_corruption("Truncated Constant int page"));
            }
            let raw_bits = u64::from_le_bytes(body[0..8].try_into().unwrap());
            let val_passes = eval_lane(raw_bits as i64);
            let sel = match (val_passes, null_passes) {
                (false, false) => SelectivityVector::empty(num_rows),
                (true, false) => mask_all_valid_with_active(&null_hdr, num_rows, initial_active),
                (false, true) => mask_all_null_with_active(&null_hdr, num_rows, initial_active),
                (true, true) => match initial_active {
                    Some(s) => s.clone(),
                    None => SelectivityVector::all(num_rows),
                },
            };
            if sel.active_count() == 0 {
                return Ok(Some((sel, None)));
            }
            if need_output_vector && matches!(null_hdr, NullHeader::NoNulls) {
                let vec = Vector::Constant(ConstantVector {
                    value: kind.constant_scalar(raw_bits),
                    len: num_rows,
                });
                return Ok(Some((sel, Some(vec))));
            }
            Ok(Some((sel, None)))
        }
        PageEncoding::ForBitPack => {
            if body.len() < 9 {
                exn::bail!(IoError::data_corruption("Truncated FOR page header"));
            }
            let min_v = i64::from_le_bytes(body[0..8].try_into().unwrap());
            let bw = body[8];
            if bw > 64 {
                exn::bail!(IoError::data_corruption("Invalid FOR bit width"));
            }
            let packed_bytes = num_rows
                .checked_mul(usize::from(bw))
                .ok_or_else(|| IoError::data_corruption("Bit-packed bit count overflow"))?
                .div_ceil(8);
            if body.len() < 9 + packed_bytes {
                exn::bail!(IoError::data_corruption(
                    "Truncated bit-packed page payload"
                ));
            }
            // Future PFOR outlier trailer guard: delegate unknown extra payload bytes cleanly.
            if body.len() != 9 + packed_bytes {
                return Ok(None);
            }

            // O(1) zero-unpacking range shortcut when FOR delta range does not wrap i64.
            if rejects_null && bw < 64 {
                let max_delta = if bw == 0 { 0 } else { (1u64 << bw) - 1 };
                if let Some(max_raw) = min_v.checked_add_unsigned(max_delta) {
                    if kind.is_canonical_range(min_v, max_raw) {
                        let lo = kind.normalize_i64(min_v);
                        let hi = kind.normalize_i64(max_raw);
                        if let Some(outcome) = range_outcome_i64(&cpreds, lo, hi) {
                            let sel = if outcome {
                                mask_all_valid_with_active(&null_hdr, num_rows, initial_active)
                            } else {
                                SelectivityVector::empty(num_rows)
                            };
                            return Ok(Some((sel, None)));
                        }
                    }
                }
            }

            unpack_u64_lanes(&body[9..], num_rows, bw, &mut scratch.tmp_u64);
            let nwords = num_rows.div_ceil(64);
            let mut words = MutableBuffer::<u64>::with_capacity(nwords);
            words.resize(nwords, 0);
            let deltas = &scratch.tmp_u64[..num_rows];
            for (wi, dst) in words.iter_mut().enumerate() {
                let act = active_word(initial_active, wi, num_rows);
                if act == 0 {
                    continue;
                }
                let val_mask = match &null_hdr {
                    NullHeader::NoNulls => act,
                    NullHeader::AllNulls => 0,
                    NullHeader::Validity(vb) => act & validity_word(vb, wi, num_rows),
                };
                let mut out_w = if null_passes { act & !val_mask } else { 0 };
                let mut m = val_mask;
                let base = wi * 64;
                while m != 0 {
                    let bit = m.trailing_zeros() as usize;
                    m &= m - 1;
                    let raw_v = (min_v as u64).wrapping_add(deltas[base + bit]) as i64;
                    if eval_lane(raw_v) {
                        out_w |= 1u64 << bit;
                    }
                }
                *dst = out_w;
            }
            let sel = build_selection_from_words(words, num_rows);
            Ok(Some((sel, None)))
        }
        PageEncoding::Rle => {
            if body.len() < 4 {
                exn::bail!(IoError::data_corruption("Truncated RLE page header"));
            }
            let nruns = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
            if nruns == 0 || nruns > num_rows || body.len() < 8 {
                return Ok(None);
            }
            let vlen = u32::from_le_bytes(body[4..8].try_into().unwrap()) as usize;
            let Some(vend) = 8usize.checked_add(vlen).filter(|&e| e <= body.len()) else {
                exn::bail!(IoError::data_corruption("Truncated RLE run values"));
            };
            let vbody = &body[8..vend];
            if vbody.len() < 9 {
                exn::bail!(IoError::data_corruption("Truncated FOR page header"));
            }
            let min_v = i64::from_le_bytes(vbody[0..8].try_into().unwrap());
            let bw = vbody[8];
            if bw > 64 {
                exn::bail!(IoError::data_corruption("Invalid FOR bit width"));
            }
            let vpacked = nruns
                .checked_mul(usize::from(bw))
                .ok_or_else(|| IoError::data_corruption("Bit-packed bit count overflow"))?
                .div_ceil(8);
            if vbody.len() != 9 + vpacked {
                return Ok(None);
            }
            unpack_u64_lanes(&vbody[9..], nruns, bw, &mut scratch.tmp_u64);
            let nwords = num_rows.div_ceil(64);
            let mut words = MutableBuffer::<u64>::with_capacity(nwords);
            words.resize(nwords, 0);

            let mut row_pos = 0usize;
            let mut pos = vend;
            for &delta in scratch.tmp_u64.iter().take(nruns) {
                let cnt = read_varint_u32_local(body, &mut pos)? as usize + 1;
                if row_pos.saturating_add(cnt) > num_rows {
                    exn::bail!(IoError::data_corruption("RLE run lengths exceed page rows"));
                }
                let raw_v = (min_v as u64).wrapping_add(delta) as i64;
                if eval_lane(raw_v) {
                    set_bit_range(&mut words, row_pos, row_pos + cnt);
                }
                row_pos += cnt;
            }
            if row_pos != num_rows {
                exn::bail!(IoError::data_corruption(
                    "RLE run lengths do not sum to page rows"
                ));
            }
            for (wi, dst) in words.iter_mut().enumerate() {
                let act = active_word(initial_active, wi, num_rows);
                let val_mask = match &null_hdr {
                    NullHeader::NoNulls => act,
                    NullHeader::AllNulls => 0,
                    NullHeader::Validity(vb) => act & validity_word(vb, wi, num_rows),
                };
                *dst = (*dst & val_mask) | if null_passes { act & !val_mask } else { 0 };
            }
            let sel = build_selection_from_words(words, num_rows);
            Ok(Some((sel, None)))
        }
        PageEncoding::PforFastLanes1024 => {
            crate::goose_db::paged::decode_pfor_i64_slice(
                body,
                num_rows,
                &mut scratch.tmp_i64,
                |v| v,
            )?;
            let vals = &scratch.tmp_i64[..num_rows];
            let nwords = num_rows.div_ceil(64);
            let mut words = MutableBuffer::<u64>::with_capacity(nwords);
            words.resize(nwords, 0);
            for (wi, dst) in words.iter_mut().enumerate() {
                let act = active_word(initial_active, wi, num_rows);
                if act == 0 {
                    continue;
                }
                let val_mask = match &null_hdr {
                    NullHeader::NoNulls => act,
                    NullHeader::AllNulls => 0,
                    NullHeader::Validity(vb) => act & validity_word(vb, wi, num_rows),
                };
                let mut out_w = if null_passes { act & !val_mask } else { 0 };
                let mut m = val_mask;
                let base = wi * 64;
                while m != 0 {
                    let bit = m.trailing_zeros() as usize;
                    m &= m - 1;
                    if eval_lane(vals[base + bit]) {
                        out_w |= 1u64 << bit;
                    }
                }
                *dst = out_w;
            }
            let sel = build_selection_from_words(words, num_rows);
            Ok(Some((sel, None)))
        }
        PageEncoding::Plain => {
            if body.len() < num_rows * 8 {
                exn::bail!(IoError::data_corruption("Truncated Plain int page"));
            }
            let chunks = body[..num_rows * 8].as_chunks::<8>().0;
            let nwords = num_rows.div_ceil(64);
            let mut words = MutableBuffer::<u64>::with_capacity(nwords);
            words.resize(nwords, 0);
            for (wi, dst) in words.iter_mut().enumerate() {
                let act = active_word(initial_active, wi, num_rows);
                if act == 0 {
                    continue;
                }
                let val_mask = match &null_hdr {
                    NullHeader::NoNulls => act,
                    NullHeader::AllNulls => 0,
                    NullHeader::Validity(vb) => act & validity_word(vb, wi, num_rows),
                };
                let mut out_w = if null_passes { act & !val_mask } else { 0 };
                let mut m = val_mask;
                let base = wi * 64;
                while m != 0 {
                    let bit = m.trailing_zeros() as usize;
                    m &= m - 1;
                    let raw_v = i64::from_le_bytes(chunks[base + bit]);
                    if eval_lane(raw_v) {
                        out_w |= 1u64 << bit;
                    }
                }
                *dst = out_w;
            }
            let sel = build_selection_from_words(words, num_rows);
            Ok(Some((sel, None)))
        }
        _ => Ok(None),
    }
}

fn eval_packed_u64(
    raw: &[u8],
    encoding: PageEncoding,
    num_rows: usize,
    cpreds: &[CompiledPredU64],
    initial_active: Option<&SelectivityVector>,
    need_output_vector: bool,
    scratch: &mut PageDecodeScratch,
) -> Result<Option<(SelectivityVector, Option<Vector>)>, IoError> {
    let (null_hdr, body) = parse_null_header(raw, num_rows)?;
    let null_passes = cpreds.iter().all(CompiledPredU64::eval_null);
    if matches!(null_hdr, NullHeader::AllNulls) {
        let sel = if null_passes {
            mask_all_null_with_active(&null_hdr, num_rows, initial_active)
        } else {
            SelectivityVector::empty(num_rows)
        };
        return Ok(Some((sel, None)));
    }
    let eval_lane = |v: u64| cpreds.iter().all(|p| p.eval_non_null(v));
    match encoding {
        PageEncoding::Constant => {
            if body.len() < 8 {
                exn::bail!(IoError::data_corruption("Truncated Constant u64 page"));
            }
            let v = u64::from_le_bytes(body[0..8].try_into().unwrap());
            let val_passes = eval_lane(v);
            let sel = match (val_passes, null_passes) {
                (false, false) => SelectivityVector::empty(num_rows),
                (true, false) => mask_all_valid_with_active(&null_hdr, num_rows, initial_active),
                (false, true) => mask_all_null_with_active(&null_hdr, num_rows, initial_active),
                (true, true) => match initial_active {
                    Some(s) => s.clone(),
                    None => SelectivityVector::all(num_rows),
                },
            };
            if sel.active_count() == 0 {
                return Ok(Some((sel, None)));
            }
            if need_output_vector && matches!(null_hdr, NullHeader::NoNulls) {
                return Ok(Some((
                    sel,
                    Some(Vector::Constant(ConstantVector {
                        value: ScalarValue::UInt64(v),
                        len: num_rows,
                    })),
                )));
            }
            Ok(Some((sel, None)))
        }
        PageEncoding::ForBitPack => {
            if body.len() < 9 {
                exn::bail!(IoError::data_corruption("Truncated UInt64 FOR page"));
            }
            let min_v = u64::from_le_bytes(body[0..8].try_into().unwrap());
            let bw = body[8];
            if bw > 64 {
                exn::bail!(IoError::data_corruption("Invalid UInt64 FOR bit width"));
            }
            let packed_bytes = num_rows
                .checked_mul(usize::from(bw))
                .ok_or_else(|| IoError::data_corruption("Bit-packed bit count overflow"))?
                .div_ceil(8);
            if body.len() < 9 + packed_bytes {
                exn::bail!(IoError::data_corruption(
                    "Truncated bit-packed page payload"
                ));
            }
            if body.len() != 9 + packed_bytes {
                return Ok(None);
            }
            unpack_u64_lanes(&body[9..], num_rows, bw, &mut scratch.tmp_u64);
            let nwords = num_rows.div_ceil(64);
            let mut words = MutableBuffer::<u64>::with_capacity(nwords);
            words.resize(nwords, 0);
            let deltas = &scratch.tmp_u64[..num_rows];
            for (wi, dst) in words.iter_mut().enumerate() {
                let act = active_word(initial_active, wi, num_rows);
                if act == 0 {
                    continue;
                }
                let val_mask = match &null_hdr {
                    NullHeader::NoNulls => act,
                    NullHeader::AllNulls => 0,
                    NullHeader::Validity(vb) => act & validity_word(vb, wi, num_rows),
                };
                let mut out_w = if null_passes { act & !val_mask } else { 0 };
                let mut m = val_mask;
                let base = wi * 64;
                while m != 0 {
                    let bit = m.trailing_zeros() as usize;
                    m &= m - 1;
                    if eval_lane(min_v.wrapping_add(deltas[base + bit])) {
                        out_w |= 1u64 << bit;
                    }
                }
                *dst = out_w;
            }
            let sel = build_selection_from_words(words, num_rows);
            Ok(Some((sel, None)))
        }
        PageEncoding::Plain => {
            if body.len() < num_rows * 8 {
                exn::bail!(IoError::data_corruption("Truncated Plain u64 page"));
            }
            let chunks = body[..num_rows * 8].as_chunks::<8>().0;
            let nwords = num_rows.div_ceil(64);
            let mut words = MutableBuffer::<u64>::with_capacity(nwords);
            words.resize(nwords, 0);
            for (wi, dst) in words.iter_mut().enumerate() {
                let act = active_word(initial_active, wi, num_rows);
                if act == 0 {
                    continue;
                }
                let val_mask = match &null_hdr {
                    NullHeader::NoNulls => act,
                    NullHeader::AllNulls => 0,
                    NullHeader::Validity(vb) => act & validity_word(vb, wi, num_rows),
                };
                let mut out_w = if null_passes { act & !val_mask } else { 0 };
                let mut m = val_mask;
                let base = wi * 64;
                while m != 0 {
                    let bit = m.trailing_zeros() as usize;
                    m &= m - 1;
                    if eval_lane(u64::from_le_bytes(chunks[base + bit])) {
                        out_w |= 1u64 << bit;
                    }
                }
                *dst = out_w;
            }
            let sel = build_selection_from_words(words, num_rows);
            Ok(Some((sel, None)))
        }
        _ => Ok(None),
    }
}

#[inline]
fn set_bit_range(words: &mut [u64], start: usize, end: usize) {
    if start >= end {
        return;
    }
    let first_w = start >> 6;
    let last_w = (end - 1) >> 6;
    let start_bit = start & 63;
    let end_bit = end & 63;
    let end_mask = if end_bit == 0 {
        u64::MAX
    } else {
        (1u64 << end_bit) - 1
    };
    if first_w == last_w {
        words[first_w] |= (u64::MAX << start_bit) & end_mask;
    } else {
        words[first_w] |= u64::MAX << start_bit;
        for w in &mut words[first_w + 1..last_w] {
            *w = u64::MAX;
        }
        words[last_w] |= end_mask;
    }
}

// =============================================================================
// 4. Packed-Domain Page Fixed-Width COUNT / SUM / MIN / MAX / Product Kernels
// =============================================================================

pub(in crate::goose_db) struct PackedColPage<'a> {
    pub raw: &'a [u8],
    pub index: &'a PageIndex,
    pub page_idx: usize,
    pub data_type: &'a DataType,
    pub narrow_decimal_i64: bool,
    pub dict: Option<&'a Vector>,
}

fn dict_entry_i64(dict: &Vector, code: usize, kind: PackedLaneKind) -> Option<i64> {
    match dict {
        Vector::Flat(FlatVector::Int8 { values, nulls })
            if nulls.as_ref().is_none_or(|b| b.is_set(code)) =>
        {
            values.as_slice().get(code).map(|&v| i64::from(v))
        }
        Vector::Flat(FlatVector::Int16 { values, nulls })
            if nulls.as_ref().is_none_or(|b| b.is_set(code)) =>
        {
            values.as_slice().get(code).map(|&v| i64::from(v))
        }
        Vector::Flat(FlatVector::Int32 { values, nulls })
        | Vector::Flat(FlatVector::Date32 { values, nulls })
            if nulls.as_ref().is_none_or(|b| b.is_set(code)) =>
        {
            values.as_slice().get(code).map(|&v| i64::from(v))
        }
        Vector::Flat(FlatVector::Int64 { values, nulls })
        | Vector::Flat(FlatVector::TimestampMicros { values, nulls })
            if nulls.as_ref().is_none_or(|b| b.is_set(code)) =>
        {
            values.as_slice().get(code).copied()
        }
        Vector::Flat(FlatVector::UInt8 { values, nulls })
            if nulls.as_ref().is_none_or(|b| b.is_set(code)) =>
        {
            values.as_slice().get(code).map(|&v| i64::from(v))
        }
        Vector::Flat(FlatVector::UInt16 { values, nulls })
            if nulls.as_ref().is_none_or(|b| b.is_set(code)) =>
        {
            values.as_slice().get(code).map(|&v| i64::from(v))
        }
        Vector::Flat(FlatVector::UInt32 { values, nulls })
            if nulls.as_ref().is_none_or(|b| b.is_set(code)) =>
        {
            values.as_slice().get(code).map(|&v| i64::from(v))
        }
        Vector::Flat(FlatVector::Decimal128 { values, nulls, .. })
            if matches!(kind, PackedLaneKind::NarrowDecimal { .. })
                && nulls.as_ref().is_none_or(|b| b.is_set(code)) =>
        {
            values
                .as_slice()
                .get(code)
                .and_then(|&v| i64::try_from(v).ok())
        }
        _ => None,
    }
}

/// Decodes a supported packed page's `i64` lanes into `out_vals` (`len == num_rows`) and returns
/// `(NullHeader, valid)` without allocating any `Vector` or `AlignedBuffer`.
/// Returns `Ok(None)` if the page encoding/type is unsupported so the caller falls back cleanly.
fn unpack_page_i64_lanes<'a>(
    page: &PackedColPage<'a>,
    tmp_u64: &mut Vec<u64>,
    out_vals: &mut Vec<i64>,
) -> Result<Option<NullHeader<'a>>, IoError> {
    let Some(entry) = page.index.pages.get(page.page_idx) else {
        return Ok(None);
    };
    let num_rows = entry.num_rows as usize;
    let Some(kind) = PackedLaneKind::from_type(page.data_type, page.narrow_decimal_i64) else {
        return Ok(None);
    };
    if kind.is_u64() {
        return Ok(None);
    }
    let (null_hdr, body) = parse_null_header(page.raw, num_rows)?;
    out_vals.clear();
    if matches!(null_hdr, NullHeader::AllNulls) || num_rows == 0 {
        out_vals.resize(num_rows, 0);
        return Ok(Some(null_hdr));
    }

    match entry.encoding {
        PageEncoding::Constant => {
            if body.len() < 8 {
                exn::bail!(IoError::data_corruption("Truncated Constant int page"));
            }
            let v = kind.normalize_i64(i64::from_le_bytes(body[0..8].try_into().unwrap()));
            out_vals.resize(num_rows, v);
            Ok(Some(null_hdr))
        }
        PageEncoding::ForBitPack => {
            if body.len() < 9 {
                exn::bail!(IoError::data_corruption("Truncated FOR page header"));
            }
            let min_v = i64::from_le_bytes(body[0..8].try_into().unwrap());
            let bw = body[8];
            if bw > 64 {
                exn::bail!(IoError::data_corruption("Invalid FOR bit width"));
            }
            let packed = num_rows
                .checked_mul(usize::from(bw))
                .ok_or_else(|| IoError::data_corruption("Bit-packed bit count overflow"))?
                .div_ceil(8);
            if body.len() < 9 + packed {
                exn::bail!(IoError::data_corruption(
                    "Truncated bit-packed page payload"
                ));
            }
            if body.len() != 9 + packed {
                return Ok(None);
            }
            unpack_u64_lanes(&body[9..], num_rows, bw, tmp_u64);
            out_vals.reserve(num_rows);
            for &d in &tmp_u64[..num_rows] {
                out_vals.push(kind.normalize_i64((min_v as u64).wrapping_add(d) as i64));
            }
            Ok(Some(null_hdr))
        }
        PageEncoding::Rle => {
            if body.len() < 4 {
                exn::bail!(IoError::data_corruption("Truncated RLE page header"));
            }
            let nruns = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
            if nruns == 0 || nruns > num_rows || body.len() < 8 {
                return Ok(None);
            }
            let vlen = u32::from_le_bytes(body[4..8].try_into().unwrap()) as usize;
            let Some(vend) = 8usize.checked_add(vlen).filter(|&e| e <= body.len()) else {
                exn::bail!(IoError::data_corruption("Truncated RLE run values"));
            };
            let vbody = &body[8..vend];
            if vbody.len() < 9 {
                exn::bail!(IoError::data_corruption("Truncated FOR page header"));
            }
            let min_v = i64::from_le_bytes(vbody[0..8].try_into().unwrap());
            let bw = vbody[8];
            if bw > 64 {
                exn::bail!(IoError::data_corruption("Invalid FOR bit width"));
            }
            let vpacked = nruns
                .checked_mul(usize::from(bw))
                .ok_or_else(|| IoError::data_corruption("Bit-packed bit count overflow"))?
                .div_ceil(8);
            if vbody.len() != 9 + vpacked {
                return Ok(None);
            }
            unpack_u64_lanes(&vbody[9..], nruns, bw, tmp_u64);
            out_vals.reserve(num_rows);
            let mut pos = vend;
            for &delta in tmp_u64.iter().take(nruns) {
                let cnt = read_varint_u32_local(body, &mut pos)? as usize + 1;
                if out_vals.len().saturating_add(cnt) > num_rows {
                    exn::bail!(IoError::data_corruption("RLE run lengths exceed page rows"));
                }
                let v = kind.normalize_i64((min_v as u64).wrapping_add(delta) as i64);
                out_vals.resize(out_vals.len() + cnt, v);
            }
            if out_vals.len() != num_rows {
                exn::bail!(IoError::data_corruption(
                    "RLE run lengths do not sum to page rows"
                ));
            }
            Ok(Some(null_hdr))
        }
        PageEncoding::DictBitPack => {
            let Some(dict) = page.dict else {
                return Ok(None);
            };
            if dict.may_have_nulls() {
                return Ok(None);
            }
            if body.is_empty() {
                exn::bail!(IoError::data_corruption("Empty DictBitPack page"));
            }
            let bw = body[0];
            if bw > 32 {
                exn::bail!(IoError::data_corruption("Invalid DictBitPack bit width"));
            }
            let needed = if bw == 0 {
                0
            } else {
                num_rows
                    .checked_mul(usize::from(bw))
                    .ok_or_else(|| IoError::data_corruption("DictBitPack bit count overflow"))?
                    .div_ceil(8)
            };
            if 1 + needed > body.len() {
                exn::bail!(IoError::data_corruption("Truncated DictBitPack codes"));
            }
            let dict_len = dict.len();
            let mut entries_i64 = Vec::with_capacity(dict_len);
            for c in 0..dict_len {
                let Some(ev) = dict_entry_i64(dict, c, kind) else {
                    return Ok(None);
                };
                entries_i64.push(ev);
            }
            unpack_u64_lanes(&body[1..], num_rows, bw, tmp_u64);
            out_vals.reserve(num_rows);
            for &code in &tmp_u64[..num_rows] {
                let c = code as usize;
                if c >= dict_len {
                    exn::bail!(IoError::data_corruption("DictBitPack code out of bounds"));
                }
                out_vals.push(entries_i64[c]);
            }
            Ok(Some(null_hdr))
        }
        PageEncoding::PforFastLanes1024 => {
            crate::goose_db::paged::decode_pfor_i64_slice(body, num_rows, out_vals, |v| {
                kind.normalize_i64(v)
            })?;
            Ok(Some(null_hdr))
        }
        PageEncoding::Plain => {
            if body.len() < num_rows * 8 {
                exn::bail!(IoError::data_corruption("Truncated Plain int page"));
            }
            out_vals.reserve(num_rows);
            for chunk in body[..num_rows * 8].as_chunks::<8>().0 {
                out_vals.push(kind.normalize_i64(i64::from_le_bytes(*chunk)));
            }
            Ok(Some(null_hdr))
        }
        _ => Ok(None),
    }
}

/// Attempts to accumulate `spec` directly over decompressed packed page bytes without allocating
/// any `Vector` or `AlignedBuffer`. Returns `Ok(true)` if handled, or `Ok(false)` to fall back.
pub(in crate::goose_db) fn try_update_packed_agg_on_page(
    spec: &ScanAggSpec,
    active: Option<&SelectivityVector>,
    pages: &[Option<PackedColPage<'_>>],
    scratch: &mut PageDecodeScratch,
    aux_i64: &mut Vec<i64>,
    count: &mut u64,
    acc: &mut Option<i128>,
) -> Result<bool, IoError> {
    if matches!(
        spec.state_kind,
        ScanAggStateKind::MinMaxScalar {
            output_type: DataType::UInt64
        }
    ) {
        return Ok(false);
    }
    match &spec.op {
        ScanAggOp::CountStar => Ok(false),
        ScanAggOp::CountCol { output_slot } => {
            let Some(page) = pages.get(*output_slot).and_then(Option::as_ref) else {
                return Ok(false);
            };
            let Some(entry) = page.index.pages.get(page.page_idx) else {
                return Ok(false);
            };
            let num_rows = entry.num_rows as usize;
            if active.is_none() {
                *count += u64::from(entry.num_rows.saturating_sub(entry.null_count));
                return Ok(true);
            }
            let (null_hdr, _) = parse_null_header(page.raw, num_rows)?;
            let nwords = num_rows.div_ceil(64);
            let mut valid_cnt = 0u64;
            for wi in 0..nwords {
                let act = active_word(active, wi, num_rows);
                let w = match &null_hdr {
                    NullHeader::NoNulls => act,
                    NullHeader::AllNulls => 0,
                    NullHeader::Validity(vb) => act & validity_word(vb, wi, num_rows),
                };
                valid_cnt += u64::from(w.count_ones());
            }
            *count += valid_cnt;
            Ok(true)
        }
        ScanAggOp::SumCol { output_slot }
        | ScanAggOp::MinCol { output_slot }
        | ScanAggOp::MaxCol { output_slot } => {
            let Some(page) = pages.get(*output_slot).and_then(Option::as_ref) else {
                return Ok(false);
            };
            let Some(entry) = page.index.pages.get(page.page_idx) else {
                return Ok(false);
            };
            let num_rows = entry.num_rows as usize;
            let Some(kind) = PackedLaneKind::from_type(page.data_type, page.narrow_decimal_i64)
            else {
                return Ok(false);
            };
            if kind.is_u64() {
                return Ok(false);
            }

            // O(1) Constant page fast path!
            if entry.encoding == PageEncoding::Constant {
                let (null_hdr, body) = parse_null_header(page.raw, num_rows)?;
                if matches!(null_hdr, NullHeader::AllNulls) || num_rows == 0 {
                    return Ok(true);
                }
                if body.len() < 8 {
                    exn::bail!(IoError::data_corruption("Truncated Constant int page"));
                }
                let v = i128::from(
                    kind.normalize_i64(i64::from_le_bytes(body[0..8].try_into().unwrap())),
                );
                let nwords = num_rows.div_ceil(64);
                let mut valid_cnt = 0u64;
                for wi in 0..nwords {
                    let act = active_word(active, wi, num_rows);
                    let w = match &null_hdr {
                        NullHeader::NoNulls => act,
                        NullHeader::AllNulls => 0,
                        NullHeader::Validity(vb) => act & validity_word(vb, wi, num_rows),
                    };
                    valid_cnt += u64::from(w.count_ones());
                }
                if valid_cnt > 0 {
                    *count += valid_cnt;
                    match &spec.op {
                        ScanAggOp::SumCol { .. } => {
                            let delta = v
                                .checked_mul(i128::from(valid_cnt))
                                .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?;
                            *acc = Some(match *acc {
                                Some(cur) => cur
                                    .checked_add(delta)
                                    .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?,
                                None => delta,
                            });
                        }
                        ScanAggOp::MinCol { .. } => {
                            *acc = Some(acc.map_or(v, |cur| cur.min(v)));
                        }
                        ScanAggOp::MaxCol { .. } => {
                            *acc = Some(acc.map_or(v, |cur| cur.max(v)));
                        }
                        _ => unreachable!(),
                    }
                }
                return Ok(true);
            }

            // Direct 1,024-lane FastLanes PFOR packed summary (`count / sum / min / max`) with
            // exception patching and zero `Vector` or unpack-buffer allocation!
            if entry.encoding == PageEncoding::PforFastLanes1024
                && !matches!(kind, PackedLaneKind::TimestampNanos)
            {
                let (null_hdr, body) = parse_null_header(page.raw, num_rows)?;
                if matches!(null_hdr, NullHeader::AllNulls) || num_rows == 0 {
                    return Ok(true);
                }
                let valid_mask: Option<Bitmap> =
                    if active.is_none() && matches!(null_hdr, NullHeader::NoNulls) {
                        None
                    } else {
                        let mut bits = goose_vector::MutableBitmap::with_capacity(num_rows);
                        let nwords = num_rows.div_ceil(64);
                        for wi in 0..nwords {
                            let rem = (num_rows - wi * 64).min(64);
                            let act = active_word(active, wi, num_rows);
                            let w = match &null_hdr {
                                NullHeader::NoNulls => act,
                                NullHeader::AllNulls => 0,
                                NullHeader::Validity(vb) => act & validity_word(vb, wi, num_rows),
                            };
                            bits.append_bits(w, rem);
                        }
                        Some(bits.freeze())
                    };
                let summary = crate::goose_db::paged::aggregate_pfor_i64(
                    body,
                    num_rows,
                    valid_mask.as_ref(),
                )?;
                if summary.count == 0 {
                    return Ok(true);
                }
                if let (Some(mn), Some(mx)) = (summary.min, summary.max) {
                    if kind.is_canonical_range(mn, mx) {
                        *count += summary.count;
                        match &spec.op {
                            ScanAggOp::SumCol { .. } => {
                                *acc = Some(match *acc {
                                    Some(cur) => cur.checked_add(summary.sum).ok_or_else(|| {
                                        IoError::overflow("SUM accumulator overflow")
                                    })?,
                                    None => summary.sum,
                                });
                            }
                            ScanAggOp::MinCol { .. } => {
                                let v = i128::from(mn);
                                *acc = Some(acc.map_or(v, |cur| cur.min(v)));
                            }
                            ScanAggOp::MaxCol { .. } => {
                                let v = i128::from(mx);
                                *acc = Some(acc.map_or(v, |cur| cur.max(v)));
                            }
                            _ => unreachable!(),
                        }
                        return Ok(true);
                    }
                }
            }

            // Unselected non-null ForBitPack direct delta sum fast path (`n * min_v +
            // sum(deltas)`).
            if active.is_none()
                && entry.null_count == 0
                && entry.encoding == PageEncoding::ForBitPack
                && matches!(spec.op, ScanAggOp::SumCol { .. })
            {
                let (null_hdr, body) = parse_null_header(page.raw, num_rows)?;
                if matches!(null_hdr, NullHeader::NoNulls) && body.len() >= 9 {
                    let min_v = i64::from_le_bytes(body[0..8].try_into().unwrap());
                    let bw = body[8];
                    if bw < 64 {
                        let packed = num_rows
                            .checked_mul(usize::from(bw))
                            .ok_or_else(|| {
                                IoError::data_corruption("Bit-packed bit count overflow")
                            })?
                            .div_ceil(8);
                        let max_delta = if bw == 0 { 0 } else { (1u64 << bw) - 1 };
                        if body.len() == 9 + packed
                            && !matches!(kind, PackedLaneKind::TimestampNanos)
                        {
                            if let Some(max_raw) = min_v.checked_add_unsigned(max_delta) {
                                if kind.is_canonical_range(min_v, max_raw) {
                                    unpack_u64_lanes(
                                        &body[9..],
                                        num_rows,
                                        bw,
                                        &mut scratch.tmp_u64,
                                    );
                                    let delta_sum: u128 = scratch.tmp_u64[..num_rows]
                                        .iter()
                                        .map(|&d| u128::from(d))
                                        .sum();
                                    let page_sum = i128::from(min_v) * (num_rows as i128)
                                        + i128::try_from(delta_sum).map_err(|_| {
                                            IoError::overflow("FOR delta sum overflow")
                                        })?;
                                    *count += num_rows as u64;
                                    *acc = Some(match *acc {
                                        Some(cur) => {
                                            cur.checked_add(page_sum).ok_or_else(|| {
                                                IoError::overflow("SUM accumulator overflow")
                                            })?
                                        }
                                        None => page_sum,
                                    });
                                    return Ok(true);
                                }
                            }
                        }
                    }
                }
            }

            let Some(null_hdr) =
                unpack_page_i64_lanes(page, &mut scratch.tmp_u64, &mut scratch.tmp_i64)?
            else {
                return Ok(false);
            };
            if matches!(null_hdr, NullHeader::AllNulls) || num_rows == 0 {
                return Ok(true);
            }
            let vals = &scratch.tmp_i64[..num_rows];
            if active.is_none() && matches!(null_hdr, NullHeader::NoNulls) {
                *count += num_rows as u64;
                match &spec.op {
                    ScanAggOp::SumCol { .. } => {
                        let page_sum: i128 = vals.iter().map(|&x| i128::from(x)).sum();
                        *acc = Some(match *acc {
                            Some(cur) => cur
                                .checked_add(page_sum)
                                .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?,
                            None => page_sum,
                        });
                    }
                    ScanAggOp::MinCol { .. } => {
                        if let Some(&m) = vals.iter().min() {
                            let mv = i128::from(m);
                            *acc = Some(acc.map_or(mv, |cur| cur.min(mv)));
                        }
                    }
                    ScanAggOp::MaxCol { .. } => {
                        if let Some(&m) = vals.iter().max() {
                            let mv = i128::from(m);
                            *acc = Some(acc.map_or(mv, |cur| cur.max(mv)));
                        }
                    }
                    _ => unreachable!(),
                }
                return Ok(true);
            }

            let nwords = num_rows.div_ceil(64);
            let mut page_cnt = 0u64;
            let mut page_sum = 0i128;
            let mut page_min = i64::MAX;
            let mut page_max = i64::MIN;
            for wi in 0..nwords {
                let act = active_word(active, wi, num_rows);
                let mut m = match &null_hdr {
                    NullHeader::NoNulls => act,
                    NullHeader::AllNulls => 0,
                    NullHeader::Validity(vb) => act & validity_word(vb, wi, num_rows),
                };
                let base = wi * 64;
                while m != 0 {
                    let bit = m.trailing_zeros() as usize;
                    m &= m - 1;
                    let v = vals[base + bit];
                    page_cnt += 1;
                    page_sum += i128::from(v);
                    if v < page_min {
                        page_min = v;
                    }
                    if v > page_max {
                        page_max = v;
                    }
                }
            }
            if page_cnt > 0 {
                *count += page_cnt;
                match &spec.op {
                    ScanAggOp::SumCol { .. } => {
                        *acc = Some(match *acc {
                            Some(cur) => cur
                                .checked_add(page_sum)
                                .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?,
                            None => page_sum,
                        });
                    }
                    ScanAggOp::MinCol { .. } => {
                        let mv = i128::from(page_min);
                        *acc = Some(acc.map_or(mv, |cur| cur.min(mv)));
                    }
                    ScanAggOp::MaxCol { .. } => {
                        let mv = i128::from(page_max);
                        *acc = Some(acc.map_or(mv, |cur| cur.max(mv)));
                    }
                    _ => unreachable!(),
                }
            }
            Ok(true)
        }
        ScanAggOp::SumAdjustedProduct {
            left_slot,
            right_slot,
            right_adj,
        } => {
            let (Some(l_page), Some(r_page)) = (
                pages.get(*left_slot).and_then(Option::as_ref),
                pages.get(*right_slot).and_then(Option::as_ref),
            ) else {
                return Ok(false);
            };
            let Some(l_entry) = l_page.index.pages.get(l_page.page_idx) else {
                return Ok(false);
            };
            let num_rows = l_entry.num_rows as usize;
            let Some(l_nulls) =
                unpack_page_i64_lanes(l_page, &mut scratch.tmp_u64, &mut scratch.tmp_i64)?
            else {
                return Ok(false);
            };
            if matches!(l_nulls, NullHeader::AllNulls) || num_rows == 0 {
                return Ok(true);
            }
            let Some(r_nulls) = unpack_page_i64_lanes(r_page, &mut scratch.tmp_u64, aux_i64)?
            else {
                return Ok(false);
            };
            if matches!(r_nulls, NullHeader::AllNulls) {
                return Ok(true);
            }
            let apply_adj = |b: i128| -> i128 {
                match right_adj {
                    None => b,
                    Some((ScanAggAdjOp::Add, k)) => b + i128::from(*k),
                    Some((ScanAggAdjOp::ConstSub, k)) => i128::from(*k) - b,
                    Some((ScanAggAdjOp::SubConst, k)) => b - i128::from(*k),
                }
            };
            let ls = &scratch.tmp_i64[..num_rows];
            let rs = &aux_i64[..num_rows];
            if active.is_none()
                && matches!(l_nulls, NullHeader::NoNulls)
                && matches!(r_nulls, NullHeader::NoNulls)
            {
                let mut page_sum = 0i128;
                for (&a, &b) in ls.iter().zip(rs.iter()) {
                    let prod = i128::from(a)
                        .checked_mul(apply_adj(i128::from(b)))
                        .ok_or_else(|| IoError::overflow("Decimal multiplication overflow"))?;
                    page_sum = page_sum
                        .checked_add(prod)
                        .ok_or_else(|| IoError::overflow("Decimal SUM overflow"))?;
                }
                *count += num_rows as u64;
                *acc = Some(match *acc {
                    Some(cur) => cur
                        .checked_add(page_sum)
                        .ok_or_else(|| IoError::overflow("Decimal SUM overflow"))?,
                    None => page_sum,
                });
                return Ok(true);
            }

            let nwords = num_rows.div_ceil(64);
            let mut page_cnt = 0u64;
            let mut page_sum = 0i128;
            for wi in 0..nwords {
                let act = active_word(active, wi, num_rows);
                let lm = match &l_nulls {
                    NullHeader::NoNulls => act,
                    NullHeader::AllNulls => 0,
                    NullHeader::Validity(vb) => act & validity_word(vb, wi, num_rows),
                };
                let mut m = match &r_nulls {
                    NullHeader::NoNulls => lm,
                    NullHeader::AllNulls => 0,
                    NullHeader::Validity(vb) => lm & validity_word(vb, wi, num_rows),
                };
                let base = wi * 64;
                while m != 0 {
                    let bit = m.trailing_zeros() as usize;
                    m &= m - 1;
                    let idx = base + bit;
                    let prod = i128::from(ls[idx])
                        .checked_mul(apply_adj(i128::from(rs[idx])))
                        .ok_or_else(|| IoError::overflow("Decimal multiplication overflow"))?;
                    page_sum = page_sum
                        .checked_add(prod)
                        .ok_or_else(|| IoError::overflow("Decimal SUM overflow"))?;
                    page_cnt += 1;
                }
            }
            if page_cnt > 0 {
                *count += page_cnt;
                *acc = Some(match *acc {
                    Some(cur) => cur
                        .checked_add(page_sum)
                        .ok_or_else(|| IoError::overflow("Decimal SUM overflow"))?,
                    None => page_sum,
                });
            }
            Ok(true)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::Arc;

    use goose_vector::AlignedBuffer;
    use goose_vector::RuntimeFilter;

    use super::*;
    use crate::adaptive_encoder::EncoderProfile;
    use crate::goose_db::codec::CodecChoice;
    use crate::goose_db::codec::ColumnCodec;
    use crate::goose_db::encoding::EncodingChoice;
    use crate::goose_db::paged::decode_dict_vector;
    use crate::goose_db::paged::decode_v2_page;
    use crate::goose_db::paged::eval_v2_page_predicates;
    use crate::goose_db::paged::write_paged_column;
    use crate::goose_db::paged::V2PageDecompressor;
    use crate::goose_db::paged::V2StripeDecomp;
    use crate::parquet_decoder::eval_early_predicates;

    #[test]
    fn stripe_always_true_certificates_are_sound_across_bounds_nulls_like_and_runtime_filters() {
        let stats = ColumnStats {
            min: Some(ScalarValue::Date32(10_000)),
            max: Some(ScalarValue::Date32(10_400)),
            null_count: Some(0),
        };
        assert!(stripe_always_true_by_predicates(
            &stats,
            4096,
            &DataType::Date32,
            &[EarlyPredicate::Cmp {
                op: BinaryOp::LtEq,
                lit: ScalarValue::Date32(10_400),
            }]
        ));
        assert!(!stripe_always_true_by_predicates(
            &stats,
            4096,
            &DataType::Date32,
            &[EarlyPredicate::Cmp {
                op: BinaryOp::Lt,
                lit: ScalarValue::Date32(10_400),
            }]
        ));

        // Nulls > 0 must reject value comparisons!
        let nullable_stats = ColumnStats {
            null_count: Some(1),
            ..stats.clone()
        };
        assert!(!stripe_always_true_by_predicates(
            &nullable_stats,
            4096,
            &DataType::Date32,
            &[EarlyPredicate::Cmp {
                op: BinaryOp::LtEq,
                lit: ScalarValue::Date32(20_000),
            }]
        ));

        // Hash-membership RuntimeFilter must NEVER be certified always-true even when bounds cover!
        let rf_hash = RuntimeFilter::from_i64_keys("k", &[10, 50]);
        let int_stats = ColumnStats {
            min: Some(ScalarValue::Int64(20)),
            max: Some(ScalarValue::Int64(30)),
            null_count: Some(0),
        };
        assert!(!stripe_always_true_by_predicates(
            &int_stats,
            100,
            &DataType::Int64,
            &[EarlyPredicate::Runtime(rf_hash)]
        ));

        // Pure LIKE prefix certificate.
        let str_stats = ColumnStats {
            min: Some(ScalarValue::Utf8("PROMO-AAA".to_owned())),
            max: Some(ScalarValue::Utf8("PROMO-ZZZ".to_owned())),
            null_count: Some(0),
        };
        assert!(stripe_always_true_by_predicates(
            &str_stats,
            100,
            &DataType::Utf8,
            &[EarlyPredicate::Like("PROMO%".to_owned())]
        ));
        assert!(!stripe_always_true_by_predicates(
            &str_stats,
            100,
            &DataType::Utf8,
            &[EarlyPredicate::Like("PROMO%X".to_owned())]
        ));
    }

    #[test]
    fn packed_predicates_and_aggregates_match_reference_across_encodings_and_nulls() {
        let n = 2_500usize;
        let field = Field::new("p", DataType::Decimal(15, 2), true);
        let vals_i128: Vec<i128> = (0..n).map(|i| ((i % 17) as i128 - 5) * 100).collect();
        let valid: Vec<bool> = (0..n).map(|i| i % 11 != 3).collect();
        let nulls = Some(Bitmap::from_bools(&valid));
        let vec = Arc::new(Vector::Flat(FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&vals_i128),
            precision: 15,
            scale: 2,
            nulls: nulls.clone(),
        }));

        let pfor_vals_i128: Vec<i128> = (0..n)
            .map(|i| (i as i128 * 17 - 500) * 100 + if i % 683 == 5 { 9_000_000 } else { 0 })
            .collect();
        let pfor_vec = Arc::new(Vector::Flat(FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&pfor_vals_i128),
            precision: 15,
            scale: 2,
            nulls: nulls.clone(),
        }));

        for (enc_choice, src_vec, src_vals) in [
            (EncodingChoice::Plain, &vec, &vals_i128),
            (EncodingChoice::ForBitPack, &vec, &vals_i128),
            (EncodingChoice::Rle, &vec, &vals_i128),
            (EncodingChoice::Dictionary, &vec, &vals_i128),
            (EncodingChoice::Auto, &pfor_vec, &pfor_vals_i128),
        ] {
            let mut buf = Cursor::new(Vec::new());
            let written = write_paged_column(
                &mut buf,
                &field,
                src_vec,
                enc_choice,
                CodecChoice::Explicit(ColumnCodec::Uncompressed),
                EncoderProfile::default(),
                4096,
            )
            .unwrap();
            let file_bytes = buf.into_inner();
            let p = &written.meta;
            let idx_start = p.page_index.offset as usize;
            let idx_end = idx_start + p.page_index.compressed_len as usize;
            let index =
                PageIndex::decode(&file_bytes[idx_start..idx_end], p.page_count, p.data_len)
                    .unwrap();
            let dict = p.dict.map(|d| {
                let s = d.offset as usize;
                decode_dict_vector(
                    &file_bytes[s..s + d.compressed_len as usize],
                    &DataType::Int64,
                    true,
                )
                .unwrap()
            });

            let entry = &index.pages[0];
            if enc_choice == EncodingChoice::Auto {
                assert_eq!(entry.encoding, PageEncoding::PforFastLanes1024);
            }
            let p_start = (p.data_offset + u64::from(entry.rel_offset)) as usize;
            let p_end = p_start + entry.compressed_len as usize;
            let mut decomp = V2PageDecompressor::new(None).unwrap();
            let mut sdecomp = V2StripeDecomp::new();
            let raw = decomp
                .decompress(
                    &file_bytes[p_start..p_end],
                    entry.uncompressed_len as usize,
                    entry.codec,
                    &mut sdecomp,
                )
                .unwrap()
                .to_vec();

            let preds = vec![EarlyPredicate::Between {
                low: ScalarValue::Decimal128(-200, 15, 2),
                high: ScalarValue::Decimal128(600, 15, 2),
            }];
            let active_mask: Vec<bool> = (0..n).map(|i| i % 5 != 1).collect();
            let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&active_mask));
            let mut scratch = PageDecodeScratch::new();

            if enc_choice != EncodingChoice::Dictionary {
                let got = try_eval_page_predicates_packed(
                    &raw,
                    &index,
                    0,
                    &field,
                    true,
                    &preds,
                    Some(&active),
                    false,
                    &mut scratch,
                )
                .unwrap()
                .expect("packed predicate path should handle encoding");
                let (expected_sel, _) = eval_v2_page_predicates(
                    &raw,
                    entry,
                    &field,
                    true,
                    None,
                    None,
                    None,
                    &preds,
                    Some(&active),
                    false,
                    &mut scratch,
                )
                .unwrap();
                let got_rows: Vec<usize> = got.0.iter_selected().collect();
                let exp_rows: Vec<usize> = expected_sel.iter_selected().collect();
                assert_eq!(got_rows, exp_rows, "encoding {enc_choice:?}");
            }

            // Verify packed SUM / MIN / MAX / COUNT(col) match reference values on active & valid
            // rows.
            let col_page = PackedColPage {
                raw: &raw,
                index: &index,
                page_idx: 0,
                data_type: &field.data_type,
                narrow_decimal_i64: true,
                dict: dict.as_deref(),
            };
            let pages = [Some(col_page)];
            let mut exp_cnt = 0u64;
            let mut exp_sum = 0i128;
            let mut exp_prod = 0i128;
            let mut exp_min = i128::MAX;
            let mut exp_max = i128::MIN;
            for i in 0..n {
                if active_mask[i] && valid[i] {
                    exp_cnt += 1;
                    exp_sum += src_vals[i];
                    exp_prod += src_vals[i] * (100 - src_vals[i]);
                    exp_min = exp_min.min(src_vals[i]);
                    exp_max = exp_max.max(src_vals[i]);
                }
            }

            let mut aux = Vec::new();
            for (op, state_kind, expected_acc) in [
                (
                    ScanAggOp::SumCol { output_slot: 0 },
                    ScanAggStateKind::WideDecimalSum3 { scale: 2 },
                    Some(exp_sum),
                ),
                (
                    ScanAggOp::MinCol { output_slot: 0 },
                    ScanAggStateKind::MinMaxScalar {
                        output_type: field.data_type.clone(),
                    },
                    Some(exp_min),
                ),
                (
                    ScanAggOp::MaxCol { output_slot: 0 },
                    ScanAggStateKind::MinMaxScalar {
                        output_type: field.data_type.clone(),
                    },
                    Some(exp_max),
                ),
                (
                    ScanAggOp::SumAdjustedProduct {
                        left_slot: 0,
                        right_slot: 0,
                        right_adj: Some((goose_vector::ScanAggAdjOp::ConstSub, 100)),
                    },
                    ScanAggStateKind::WideDecimalSum3 { scale: 4 },
                    Some(exp_prod),
                ),
            ] {
                let spec = ScanAggSpec { op, state_kind };
                let mut cnt = 0u64;
                let mut acc = None;
                let handled = try_update_packed_agg_on_page(
                    &spec,
                    Some(&active),
                    &pages,
                    &mut scratch,
                    &mut aux,
                    &mut cnt,
                    &mut acc,
                )
                .unwrap();
                assert!(handled, "packed agg should handle {enc_choice:?}");
                assert_eq!(cnt, exp_cnt);
                assert_eq!(acc, expected_acc);
            }
        }
    }

    #[test]
    fn integer_runtime_filters_evaluate_on_packed_pages_like_decoded_vectors() {
        let n = 3_000usize;
        let values: Vec<i64> = (0..n as i64)
            .map(|i| (i * 17) % 2_400 - 500 + if i % 683 == 5 { 9_000_000 } else { 0 })
            .collect();
        let valid: Vec<bool> = (0..n).map(|i| i % 11 != 3).collect();
        let nulls = Some(Bitmap::from_bools(&valid));
        let active_mask: Vec<bool> = (0..n).map(|i| i % 5 != 1).collect();
        let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&active_mask));
        // Dense keys skip the PFOR exception values; sparse keys add one plus far-apart keys.
        let dense_keys: Vec<i64> = values
            .iter()
            .copied()
            .step_by(7)
            .filter(|&v| v < 1_000_000)
            .collect();
        let sparse_keys: Vec<i64> = dense_keys
            .iter()
            .copied()
            .chain([9_000_005, -40_000_000, 90_000_000])
            .collect();

        for data_type in [DataType::Int32, DataType::Int64] {
            let field = Field::new("k", data_type.clone(), true);
            let vec = Arc::new(Vector::Flat(if data_type == DataType::Int32 {
                let narrow: Vec<i32> = values.iter().map(|&v| v as i32).collect();
                FlatVector::Int32 {
                    values: AlignedBuffer::from_slice(&narrow),
                    nulls: nulls.clone(),
                }
            } else {
                FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&values),
                    nulls: nulls.clone(),
                }
            }));
            let narrow_keys = |keys: &[i64]| keys.iter().map(|&k| k as i32).collect::<Vec<_>>();
            let filters = [
                RuntimeFilter::from_i64_range("k", -100, 1_200, 0.5),
                RuntimeFilter::from_i32_range("k", 0, 9_000_005, 0.5),
                RuntimeFilter::from_i64_keys("k", &dense_keys),
                RuntimeFilter::from_i64_keys("k", &sparse_keys),
                RuntimeFilter::from_i32_keys("k", &narrow_keys(&dense_keys)),
                RuntimeFilter::from_i32_keys("k", &narrow_keys(&sparse_keys)),
                RuntimeFilter::from_i32_keys("k", &[1_000_000]),
                RuntimeFilter::empty("k"),
            ];
            assert!(matches!(
                &filters[2].kind,
                RuntimeFilterKind::Int64 {
                    exact_bitset: Some(_),
                    ..
                }
            ));
            assert!(matches!(
                &filters[3].kind,
                RuntimeFilterKind::Int64 { bloom: Some(_), .. }
            ));

            for (enc_choice, encoding) in [
                (EncodingChoice::ForBitPack, PageEncoding::ForBitPack),
                (EncodingChoice::Auto, PageEncoding::PforFastLanes1024),
            ] {
                let mut buf = Cursor::new(Vec::new());
                let written = write_paged_column(
                    &mut buf,
                    &field,
                    &vec,
                    enc_choice,
                    CodecChoice::Explicit(ColumnCodec::Uncompressed),
                    EncoderProfile::default(),
                    4096,
                )
                .unwrap();
                let file_bytes = buf.into_inner();
                let p = &written.meta;
                let idx_start = p.page_index.offset as usize;
                let idx_end = idx_start + p.page_index.compressed_len as usize;
                let index =
                    PageIndex::decode(&file_bytes[idx_start..idx_end], p.page_count, p.data_len)
                        .unwrap();
                let entry = &index.pages[0];
                assert_eq!(entry.encoding, encoding, "{data_type:?}");
                let p_start = (p.data_offset + u64::from(entry.rel_offset)) as usize;
                let raw = &file_bytes[p_start..p_start + entry.compressed_len as usize];
                let mut scratch = PageDecodeScratch::new();
                let decoded =
                    decode_v2_page(raw, entry, &field, false, None, None, &mut scratch).unwrap();

                for rf in &filters {
                    for extra in [None, Some(ScalarValue::Int64(5_000))] {
                        let mut preds = vec![EarlyPredicate::Runtime(rf.clone())];
                        if let Some(lit) = extra {
                            let lit = if data_type == DataType::Int32 {
                                ScalarValue::Int32(5_000)
                            } else {
                                lit
                            };
                            preds.push(EarlyPredicate::Cmp {
                                op: BinaryOp::Lt,
                                lit,
                            });
                        }
                        for initial in [None, Some(&active)] {
                            let expected = eval_early_predicates(&preds, &decoded, initial)
                                .unwrap()
                                .iter_selected()
                                .collect::<Vec<_>>();
                            for need_output_vector in [false, true] {
                                let (sel, _) = try_eval_page_predicates_packed(
                                    raw,
                                    &index,
                                    0,
                                    &field,
                                    false,
                                    &preds,
                                    initial,
                                    need_output_vector,
                                    &mut scratch,
                                )
                                .unwrap()
                                .expect("runtime filter evaluates on the packed page");
                                assert_eq!(
                                    sel.iter_selected().collect::<Vec<_>>(),
                                    expected,
                                    "{data_type:?} {encoding:?} {:?}",
                                    rf.kind
                                );
                            }
                        }
                    }
                }
            }
        }

        // String filters and mismatched logical types stay on the decoded path.
        let kind = PackedLaneKind::Int64;
        let utf8 = RuntimeFilter::from_str_keys("k", ["a"].into_iter());
        assert!(compile_runtime_i64(&utf8, kind).is_none());
        let decimal = PackedLaneKind::NarrowDecimal {
            precision: 15,
            scale: 2,
        };
        let other_scale =
            RuntimeFilter::from_i64_keys("k", &[1]).with_logical_type(DataType::Decimal(15, 3));
        assert!(compile_runtime_i64(&other_scale, decimal).is_none());
        let same_scale =
            RuntimeFilter::from_i64_keys("k", &[1]).with_logical_type(DataType::Decimal(15, 2));
        assert!(compile_runtime_i64(&same_scale, decimal).is_some());
    }
}
