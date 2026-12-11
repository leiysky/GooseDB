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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;

use super::index::PageEntry;
use super::index::PageMinMax;
use crate::goose_db::fsst::literal_like_prefix;
use crate::goose_db::schema::micros_to_nanos;
use crate::parquet_decoder::EarlyPredicate;

#[inline]
fn scalar_as_i64(s: &ScalarValue, data_type: &DataType) -> Option<i64> {
    match (s, data_type) {
        (ScalarValue::TimestampMicros(v), DataType::TimestampMicros) => micros_to_nanos(*v).ok(),
        (ScalarValue::TimestampMicros(_), _) | (_, DataType::TimestampMicros) => None,
        (ScalarValue::Int8(v), _) => Some(i64::from(*v)),
        (ScalarValue::Int16(v), _) => Some(i64::from(*v)),
        (ScalarValue::Int32(v) | ScalarValue::Date32(v), _) => Some(i64::from(*v)),
        (ScalarValue::Int64(v), _) => Some(*v),
        (ScalarValue::UInt8(v), _) => Some(i64::from(*v)),
        (ScalarValue::UInt16(v), _) => Some(i64::from(*v)),
        (ScalarValue::UInt32(v), _) => Some(i64::from(*v)),
        _ => None,
    }
}

#[inline]
fn cmp_range_pruned<T: PartialOrd>(lo: T, hi: T, op: BinaryOp, lit: T) -> bool {
    match op {
        BinaryOp::Eq => lit < lo || lit > hi,
        BinaryOp::NotEq => lo == hi && lo == lit,
        BinaryOp::Lt => lo >= lit,
        BinaryOp::LtEq => lo > lit,
        BinaryOp::Gt => hi <= lit,
        BinaryOp::GtEq => hi < lit,
        _ => false,
    }
}

fn single_pred_prunes_page(entry: &PageEntry, data_type: &DataType, pred: &EarlyPredicate) -> bool {
    let all_null = entry.null_count == entry.num_rows;
    let col_dec_scale = match data_type {
        DataType::Decimal(_, s) => Some(*s),
        _ => None,
    };
    match pred {
        EarlyPredicate::IsNull => entry.null_count == 0,
        EarlyPredicate::IsNotNull => all_null,
        EarlyPredicate::Cmp { op, lit } => {
            if all_null || lit.is_null() {
                return true;
            }
            match (&entry.min_max, lit) {
                (PageMinMax::I64(lo, hi), s) if col_dec_scale.is_none() => {
                    scalar_as_i64(s, data_type).is_some_and(|v| cmp_range_pruned(*lo, *hi, *op, v))
                }
                (PageMinMax::U64(lo, hi), ScalarValue::UInt64(v)) => {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (PageMinMax::I128(lo, hi), ScalarValue::Decimal128(v, _, s))
                    if col_dec_scale == Some(*s) =>
                {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (PageMinMax::F64(lo, hi), ScalarValue::Float32(v)) if !v.is_nan() => {
                    cmp_range_pruned(*lo, *hi, *op, f64::from(*v))
                }
                (PageMinMax::F64(lo, hi), ScalarValue::Float64(v)) if !v.is_nan() => {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (PageMinMax::Bool(lo, hi), ScalarValue::Boolean(v)) => {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (
                    PageMinMax::Bytes {
                        lo,
                        hi,
                        truncated_flags,
                    },
                    ScalarValue::Utf8(s),
                ) if *truncated_flags == 0 => {
                    cmp_range_pruned(lo.as_slice(), hi.as_slice(), *op, s.as_bytes())
                }
                _ => false,
            }
        }
        EarlyPredicate::Between { low, high } => {
            if all_null || low.is_null() || high.is_null() {
                return true;
            }
            match (&entry.min_max, low, high) {
                (PageMinMax::I64(lo, hi), a, b) if col_dec_scale.is_none() => {
                    match (scalar_as_i64(a, data_type), scalar_as_i64(b, data_type)) {
                        (Some(al), Some(bh)) => *hi < al || *lo > bh,
                        _ => false,
                    }
                }
                (PageMinMax::U64(lo, hi), ScalarValue::UInt64(al), ScalarValue::UInt64(bh)) => {
                    *hi < *al || *lo > *bh
                }
                (
                    PageMinMax::I128(lo, hi),
                    ScalarValue::Decimal128(al, _, sl),
                    ScalarValue::Decimal128(bh, _, sh),
                ) if col_dec_scale == Some(*sl) && col_dec_scale == Some(*sh) => {
                    *hi < *al || *lo > *bh
                }
                (PageMinMax::F64(lo, hi), ScalarValue::Float64(al), ScalarValue::Float64(bh))
                    if !al.is_nan() && !bh.is_nan() =>
                {
                    *hi < *al || *lo > *bh
                }
                (
                    PageMinMax::Bytes {
                        lo,
                        hi,
                        truncated_flags,
                    },
                    ScalarValue::Utf8(al),
                    ScalarValue::Utf8(bh),
                ) if *truncated_flags == 0 => {
                    hi.as_slice() < al.as_bytes() || lo.as_slice() > bh.as_bytes()
                }
                _ => false,
            }
        }
        EarlyPredicate::InSet(values) => {
            if all_null {
                return true;
            }
            if values.is_empty() {
                return true;
            }
            values.iter().all(|v| {
                single_pred_prunes_page(
                    entry,
                    data_type,
                    &EarlyPredicate::Cmp {
                        op: BinaryOp::Eq,
                        lit: v.clone(),
                    },
                )
            })
        }
        EarlyPredicate::Like(pattern) => {
            if all_null {
                return true;
            }
            if let (
                PageMinMax::Bytes {
                    lo,
                    hi,
                    truncated_flags,
                },
                Some(prefix),
            ) = (&entry.min_max, literal_like_prefix(pattern))
            {
                if !prefix.is_empty() && *truncated_flags == 0 {
                    if hi.as_slice() < prefix {
                        return true;
                    }
                    // Upper bound: increment prefix lexically.
                    let mut upper = prefix.to_vec();
                    while let Some(&last) = upper.last() {
                        if last < 0xFF {
                            *upper.last_mut().unwrap() = last + 1;
                            return lo.as_slice() >= upper.as_slice();
                        }
                        upper.pop();
                    }
                }
            }
            false
        }
        EarlyPredicate::NotLike(_) => all_null,
        EarlyPredicate::Runtime(rf) => runtime_filter_prunes_page(entry, data_type, rf),
    }
}

/// True when no key of the complete sorted join-key set falls inside `[lo, hi]`, so interior gaps
/// between sparse keys prune pages that the filter's overall bounds still cover.
fn sparse_keys_exclude(keys: &[i64], lo: i64, hi: i64) -> bool {
    lo <= hi
        && keys
            .get(keys.partition_point(|k| *k < lo))
            .is_none_or(|k| *k > hi)
}

fn runtime_filter_prunes_page(entry: &PageEntry, data_type: &DataType, rf: &RuntimeFilter) -> bool {
    if entry.null_count == entry.num_rows {
        return true;
    }
    if let (PageMinMax::I64(lo, hi), Some(keys)) =
        (&entry.min_max, rf.sorted_integer_keys(data_type))
    {
        if sparse_keys_exclude(keys, *lo, *hi) {
            return true;
        }
    }
    let rf_type_matches = |expected_dec: bool| -> bool {
        if expected_dec {
            matches!(
                (data_type, rf.logical_type()),
                (DataType::Decimal(_, s1), Some(DataType::Decimal(_, s2))) if s1 == s2
            )
        } else {
            !matches!(data_type, DataType::Decimal(..) | DataType::TimestampMicros)
                && rf.logical_type().is_none_or(|lt| {
                    !matches!(lt, DataType::Decimal(..) | DataType::TimestampMicros)
                })
        }
    };
    match (&entry.min_max, &rf.kind) {
        (_, RuntimeFilterKind::Empty) => true,
        (PageMinMax::I64(lo, hi), RuntimeFilterKind::Int32 { min, max, .. })
            if rf_type_matches(false) =>
        {
            *hi < i64::from(*min) || *lo > i64::from(*max)
        }
        (PageMinMax::I64(lo, hi), RuntimeFilterKind::Int64 { min, max, .. })
            if *data_type == DataType::TimestampMicros
                && rf.logical_type() == Some(&DataType::TimestampMicros) =>
        {
            match (micros_to_nanos(*min).ok(), micros_to_nanos(*max).ok()) {
                (Some(min_ns), Some(max_ns)) => *hi < min_ns || *lo > max_ns,
                _ => false,
            }
        }
        (PageMinMax::I64(lo, hi), RuntimeFilterKind::Int64 { min, max, .. })
            if rf_type_matches(false) =>
        {
            *hi < *min || *lo > *max
        }
        (PageMinMax::I128(lo, hi), RuntimeFilterKind::Int64 { min, max, .. })
            if rf_type_matches(true) =>
        {
            *hi < i128::from(*min) || *lo > i128::from(*max)
        }
        (
            PageMinMax::Bytes {
                lo,
                hi,
                truncated_flags,
            },
            RuntimeFilterKind::Utf8 { min, max, .. },
        ) if *truncated_flags == 0 => {
            hi.as_slice() < min.as_bytes() || lo.as_slice() > max.as_bytes()
        }
        (_, RuntimeFilterKind::Range { min, max }) => single_pred_prunes_page(
            entry,
            data_type,
            &EarlyPredicate::Between {
                low: min.clone(),
                high: max.clone(),
            },
        ),
        _ => false,
    }
}

pub(in crate::goose_db) fn page_pruned_by_predicates(
    entry: &PageEntry,
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    preds
        .iter()
        .any(|p| single_pred_prunes_page(entry, data_type, p))
}

// =============================================================================
// Encoding helpers (FOR / Delta / RLE / Dict / Plain / FSST / Frame)
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::goose_db::paged::PageCodec;
    use crate::goose_db::paged::PageEncoding;

    fn int_page(lo: i64, hi: i64) -> PageEntry {
        PageEntry {
            rel_offset: 0,
            compressed_len: 16,
            uncompressed_len: 16,
            crc32: 0,
            num_rows: 4096,
            null_count: 0,
            encoding: PageEncoding::ForBitPack,
            codec: PageCodec::None,
            min_max: PageMinMax::I64(lo, hi),
            sub_blocks: Vec::new(),
        }
    }

    #[test]
    fn sparse_join_keys_prune_interior_gap_pages() {
        let keys = [-40_000_000i64, 5, 60_000_000, 90_000_000];
        let rf = RuntimeFilter::from_i64_keys("k", &keys);
        assert!(rf.sorted_integer_keys(&DataType::Int64).is_some());
        let prunes = |lo, hi| {
            page_pruned_by_predicates(
                &int_page(lo, hi),
                &DataType::Int64,
                &[EarlyPredicate::Runtime(rf.clone())],
            )
        };
        // Interior gaps lie inside the filter's [min, max] bounds but hold no key.
        assert!(prunes(1_000, 59_999_999));
        assert!(prunes(-39_999_999, 4));
        assert!(prunes(60_000_001, 89_999_999));
        // Pages holding a key, including pages bounded exactly by one, survive.
        assert!(!prunes(0, 10));
        assert!(!prunes(5, 5));
        assert!(!prunes(60_000_000, 60_000_100));
        assert!(!prunes(89_999_999, 90_000_000));
        // Outside the bounds the range check prunes as before.
        assert!(prunes(90_000_001, 100_000_000));

        let narrow = RuntimeFilter::from_i32_keys("k", &[-2_000_000_000, 7, 2_000_000_000]);
        assert!(narrow.sorted_integer_keys(&DataType::Int32).is_some());
        let pred = [EarlyPredicate::Runtime(narrow)];
        assert!(page_pruned_by_predicates(
            &int_page(8, 1_000_000),
            &DataType::Int32,
            &pred
        ));
        assert!(!page_pruned_by_predicates(
            &int_page(0, 7),
            &DataType::Int32,
            &pred
        ));
        // A key set typed for another logical column never prunes on its gaps.
        assert!(!page_pruned_by_predicates(
            &int_page(8, 1_000_000),
            &DataType::Date32,
            &pred
        ));
    }
}
