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

//! Co-located `eval_range` interval arithmetic & zone-map pruning over [`DataRange`].

use std::cmp::Ordering;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_vector::DataRange;
use goose_vector::NullRange;
use goose_vector::OrderedF32;
use goose_vector::OrderedF64;
use stacksafe::stacksafe;

use crate::registry::FuncRegistry;

/// Sound range propagation for an arbitrary filter/value expression over per-column [`DataRange`]s.
///
/// Returns `Some(DataRange)` when a sound conservative bound can be derived, or `None` when
/// unknown. Callers checking zone-map pruning test `range.is_always_false_or_null()`.
pub fn eval_expr_range(
    expr: &Expr,
    schema: &Schema,
    col_ranges: &[Option<DataRange>],
) -> Option<DataRange> {
    eval_expr_range_with(expr, schema, &|index| col_ranges.get(index)?.clone())
}

/// Evaluates bounds on demand when a storage format supplies per-column statistics.
#[stacksafe]
pub fn eval_expr_range_with(
    expr: &Expr,
    schema: &Schema,
    column_range: &dyn Fn(usize) -> Option<DataRange>,
) -> Option<DataRange> {
    let reg = FuncRegistry::get();
    match expr {
        Expr::Literal(v) => Some(DataRange::from_scalar(v)),
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => {
            let idx = schema.resolve_column(*id, qualifier.as_deref(), name)?;
            column_range(idx)
        }
        Expr::Alias { expr, .. } => eval_expr_range_with(expr, schema, column_range),
        Expr::Cast { expr, data_type } => {
            let inner = eval_expr_range_with(expr, schema, column_range)?;
            reg.eval_range_cast(&inner, data_type)
        }
        Expr::UnaryExpr {
            op,
            expr,
            data_type,
        } => {
            let inner = eval_expr_range_with(expr, schema, column_range)?;
            reg.eval_range_unary(*op, &inner, data_type)
        }
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            let lr = eval_expr_range_with(left, schema, column_range);
            let rr = eval_expr_range_with(right, schema, column_range);
            eval_range_and(lr.as_ref(), rr.as_ref())
        }
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } => {
            let lr = eval_expr_range_with(left, schema, column_range);
            let rr = eval_expr_range_with(right, schema, column_range);
            eval_range_or(lr.as_ref(), rr.as_ref())
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            let lr = eval_expr_range_with(left, schema, column_range)?;
            let rr = eval_expr_range_with(right, schema, column_range)?;
            reg.eval_range_binary(*op, &lr, &rr, data_type)
        }
        Expr::IsNull(inner) => {
            let r = eval_expr_range_with(inner, schema, column_range)?;
            let (lo, hi, contains_null) = r.to_min_max();
            let has_non_null = lo.is_some() && hi.is_some();
            Some(DataRange::Boolean(NullRange::non_null((
                !has_non_null,
                contains_null,
            ))))
        }
        Expr::IsNotNull(inner) => {
            let r = eval_expr_range_with(inner, schema, column_range)?;
            let (lo, hi, contains_null) = r.to_min_max();
            let has_non_null = lo.is_some() && hi.is_some();
            Some(DataRange::Boolean(NullRange::non_null((
                !contains_null,
                has_non_null,
            ))))
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let vr = eval_expr_range_with(expr, schema, column_range)?;
            let lr = eval_expr_range_with(low, schema, column_range)?;
            let hr = eval_expr_range_with(high, schema, column_range)?;
            let ge = reg.eval_range_binary(BinaryOp::GtEq, &vr, &lr, &DataType::Boolean);
            let le = reg.eval_range_binary(BinaryOp::LtEq, &vr, &hr, &DataType::Boolean);
            let combined = eval_range_and(ge.as_ref(), le.as_ref())?;
            if *negated {
                reg.eval_range_unary(UnaryOp::Not, &combined, &DataType::Boolean)
            } else {
                Some(combined)
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            if list.is_empty() {
                return Some(DataRange::from_scalar(&ScalarValue::Boolean(*negated)));
            }
            let vr = eval_expr_range_with(expr, schema, column_range)?;
            if *negated {
                return None;
            }
            let mut acc: Option<DataRange> = None;
            for item in list {
                let ir = eval_expr_range_with(item, schema, column_range)?;
                let eq = reg.eval_range_binary(BinaryOp::Eq, &vr, &ir, &DataType::Boolean)?;
                acc = match acc {
                    None => Some(eq),
                    Some(prev) => eval_range_or(Some(&prev), Some(&eq)),
                };
            }
            acc
        }
        Expr::ScalarFunction {
            func,
            args,
            data_type,
        } => {
            let mut arg_ranges = Vec::with_capacity(args.len());
            for a in args {
                arg_ranges.push(eval_expr_range_with(a, schema, column_range)?);
            }
            let refs: Vec<&DataRange> = arg_ranges.iter().collect();
            reg.eval_range_scalar(*func, &refs, data_type)
        }
        _ => None,
    }
}

pub(crate) fn bool_range(can_be_false: bool, can_be_true: bool, contains_null: bool) -> DataRange {
    match (can_be_false, can_be_true) {
        (false, false) => DataRange::Boolean(NullRange::AllNull),
        (true, false) => DataRange::Boolean(NullRange::new((false, false), contains_null)),
        (false, true) => DataRange::Boolean(NullRange::new((true, true), contains_null)),
        (true, true) => DataRange::Boolean(NullRange::new((false, true), contains_null)),
    }
}

fn bool_bounds(nr: &NullRange<(bool, bool)>) -> (bool, bool) {
    match nr.range() {
        Some(&(lo, hi)) => (!lo, hi),
        None => (false, false),
    }
}

pub(crate) fn eval_range_and(
    lhs: Option<&DataRange>,
    rhs: Option<&DataRange>,
) -> Option<DataRange> {
    if lhs.is_some_and(DataRange::is_always_false_or_null)
        || rhs.is_some_and(DataRange::is_always_false_or_null)
    {
        let contains_null =
            lhs.is_none_or(DataRange::contains_null) || rhs.is_none_or(DataRange::contains_null);
        return Some(bool_range(true, false, contains_null));
    }
    let (Some(DataRange::Boolean(l)), Some(DataRange::Boolean(r))) = (lhs, rhs) else {
        return None;
    };
    let (l_f, l_t) = bool_bounds(l);
    let (r_f, r_t) = bool_bounds(r);
    let can_true = l_t && r_t;
    let can_false = l_f || r_f;
    let contains_null = (l.contains_null() && (r_t || r.contains_null()))
        || (r.contains_null() && (l_t || l.contains_null()));
    Some(bool_range(can_false, can_true, contains_null))
}

pub(crate) fn eval_range_or(lhs: Option<&DataRange>, rhs: Option<&DataRange>) -> Option<DataRange> {
    let (Some(DataRange::Boolean(l)), Some(DataRange::Boolean(r))) = (lhs, rhs) else {
        return None;
    };
    let (l_f, l_t) = bool_bounds(l);
    let (r_f, r_t) = bool_bounds(r);
    let can_true = l_t || r_t;
    let can_false = l_f && r_f;
    let contains_null = (l.contains_null() && (r_f || r.contains_null()))
        || (r.contains_null() && (l_f || l.contains_null()));
    Some(bool_range(can_false, can_true, contains_null))
}

pub(crate) fn eval_range_not(arg: &DataRange) -> Option<DataRange> {
    let DataRange::Boolean(b) = arg else {
        return None;
    };
    Some(DataRange::Boolean(match b {
        NullRange::AllNull => NullRange::AllNull,
        NullRange::Range {
            range: (lo, hi),
            contains_null,
        } => NullRange::new((!*hi, !*lo), *contains_null),
    }))
}

/// Sound comparison range evaluation between two [`DataRange`] intervals.
///
/// Float bounds follow the total SQL order, where NaN equals itself and sorts after
/// every other value. An upper bound below NaN therefore proves that no NaN is present.
/// A statistics source that cannot prove this, such as a file footer that skips NaN
/// when it records a maximum, must widen the upper bound to NaN.
pub(crate) fn eval_range_cmp(op: BinaryOp, lhs: &DataRange, rhs: &DataRange) -> Option<DataRange> {
    let (l_min, l_max, l_null) = lhs.to_min_max();
    let (r_min, r_max, r_null) = rhs.to_min_max();
    let contains_null = l_null || r_null;
    let (Some(l_min), Some(l_max), Some(r_min), Some(r_max)) = (l_min, l_max, r_min, r_max) else {
        return Some(DataRange::all_null(&DataType::Boolean));
    };
    // Float intervals can omit NaN values in Parquet/Iceberg stats; be conservative on NotEq.
    let is_float = matches!(lhs, DataRange::Float32(_) | DataRange::Float64(_))
        || matches!(rhs, DataRange::Float32(_) | DataRange::Float64(_));
    if is_float && op == BinaryOp::NotEq {
        return Some(bool_range(true, true, contains_null));
    }

    let min_vs_max = l_min.sql_partial_cmp(&r_max)?;
    let max_vs_min = l_max.sql_partial_cmp(&r_min)?;

    let (can_false, can_true) = match op {
        BinaryOp::Eq => {
            if max_vs_min == Ordering::Less || min_vs_max == Ordering::Greater {
                (true, false)
            } else if min_vs_max == Ordering::Equal && max_vs_min == Ordering::Equal && !is_float {
                (false, true)
            } else {
                (true, true)
            }
        }
        BinaryOp::NotEq => {
            if min_vs_max == Ordering::Equal && max_vs_min == Ordering::Equal {
                (true, false)
            } else if max_vs_min == Ordering::Less || min_vs_max == Ordering::Greater {
                (false, true)
            } else {
                (true, true)
            }
        }
        BinaryOp::Lt => {
            if min_vs_max != Ordering::Less {
                (true, false)
            } else if max_vs_min == Ordering::Less && !is_float {
                (false, true)
            } else {
                (true, true)
            }
        }
        BinaryOp::LtEq => {
            if min_vs_max == Ordering::Greater {
                (true, false)
            } else if max_vs_min != Ordering::Greater && !is_float {
                (false, true)
            } else {
                (true, true)
            }
        }
        BinaryOp::Gt => {
            if max_vs_min != Ordering::Greater {
                (true, false)
            } else if min_vs_max == Ordering::Greater && !is_float {
                (false, true)
            } else {
                (true, true)
            }
        }
        BinaryOp::GtEq => {
            if max_vs_min == Ordering::Less {
                (true, false)
            } else if min_vs_max != Ordering::Less && !is_float {
                (false, true)
            } else {
                (true, true)
            }
        }
        _ => return None,
    };
    Some(bool_range(can_false, can_true, contains_null))
}

/// Sound interval arithmetic for monotonic arithmetic ops (`+`, `-`, `*`).
pub(crate) fn eval_range_arith(
    op: BinaryOp,
    lhs: &DataRange,
    rhs: &DataRange,
    out_type: &DataType,
) -> Option<DataRange> {
    let (l_min, l_max, l_null) = lhs.to_min_max();
    let (r_min, r_max, r_null) = rhs.to_min_max();
    let contains_null = l_null || r_null;
    let (Some(l_min), Some(l_max), Some(r_min), Some(r_max)) = (l_min, l_max, r_min, r_max) else {
        return Some(DataRange::all_null(out_type));
    };
    macro_rules! int_arith_range {
        ($l0:expr, $l1:expr, $r0:expr, $r1:expr, $Variant:ident) => {{
            let (l0, l1, r0, r1) = ($l0, $l1, $r0, $r1);
            let (lo, hi) = match op {
                BinaryOp::Add => (l0.checked_add(r0)?, l1.checked_add(r1)?),
                BinaryOp::Sub => (l0.checked_sub(r1)?, l1.checked_sub(r0)?),
                BinaryOp::Mul => {
                    let c = [
                        l0.checked_mul(r0)?,
                        l0.checked_mul(r1)?,
                        l1.checked_mul(r0)?,
                        l1.checked_mul(r1)?,
                    ];
                    (*c.iter().min()?, *c.iter().max()?)
                }
                _ => return None,
            };
            Some(DataRange::$Variant(NullRange::new((lo, hi), contains_null)))
        }};
    }
    match (l_min, l_max, r_min, r_max, out_type) {
        (
            ScalarValue::Int64(l0),
            ScalarValue::Int64(l1),
            ScalarValue::Int64(r0),
            ScalarValue::Int64(r1),
            DataType::Int64,
        ) => int_arith_range!(l0, l1, r0, r1, Int64),
        (
            ScalarValue::Int32(l0),
            ScalarValue::Int32(l1),
            ScalarValue::Int32(r0),
            ScalarValue::Int32(r1),
            DataType::Int32,
        ) => int_arith_range!(l0, l1, r0, r1, Int32),
        (
            ScalarValue::Int8(l0),
            ScalarValue::Int8(l1),
            ScalarValue::Int8(r0),
            ScalarValue::Int8(r1),
            DataType::Int8,
        ) => int_arith_range!(l0, l1, r0, r1, Int8),
        (
            ScalarValue::Int16(l0),
            ScalarValue::Int16(l1),
            ScalarValue::Int16(r0),
            ScalarValue::Int16(r1),
            DataType::Int16,
        ) => int_arith_range!(l0, l1, r0, r1, Int16),
        (
            ScalarValue::UInt8(l0),
            ScalarValue::UInt8(l1),
            ScalarValue::UInt8(r0),
            ScalarValue::UInt8(r1),
            DataType::UInt8,
        ) => int_arith_range!(l0, l1, r0, r1, UInt8),
        (
            ScalarValue::UInt16(l0),
            ScalarValue::UInt16(l1),
            ScalarValue::UInt16(r0),
            ScalarValue::UInt16(r1),
            DataType::UInt16,
        ) => int_arith_range!(l0, l1, r0, r1, UInt16),
        (
            ScalarValue::UInt32(l0),
            ScalarValue::UInt32(l1),
            ScalarValue::UInt32(r0),
            ScalarValue::UInt32(r1),
            DataType::UInt32,
        ) => int_arith_range!(l0, l1, r0, r1, UInt32),
        (
            ScalarValue::UInt64(l0),
            ScalarValue::UInt64(l1),
            ScalarValue::UInt64(r0),
            ScalarValue::UInt64(r1),
            DataType::UInt64,
        ) => int_arith_range!(l0, l1, r0, r1, UInt64),
        (
            ScalarValue::Float64(l0),
            ScalarValue::Float64(l1),
            ScalarValue::Float64(r0),
            ScalarValue::Float64(r1),
            DataType::Float64,
        ) if l0.is_finite() && l1.is_finite() && r0.is_finite() && r1.is_finite() => {
            let (lo, hi) = match op {
                BinaryOp::Add => (l0 + r0, l1 + r1),
                BinaryOp::Sub => (l0 - r1, l1 - r0),
                BinaryOp::Mul => {
                    let c = [l0 * r0, l0 * r1, l1 * r0, l1 * r1];
                    let lo = c.iter().copied().fold(f64::INFINITY, f64::min);
                    let hi = c.iter().copied().fold(f64::NEG_INFINITY, f64::max);
                    (lo, hi)
                }
                _ => return None,
            };
            if !lo.is_finite() || !hi.is_finite() {
                return None;
            }
            let lo_sv = ScalarValue::Float64(lo);
            let hi_sv = ScalarValue::Float64(hi);
            DataRange::from_min_max(out_type, Some(&lo_sv), Some(&hi_sv), contains_null)
        }
        _ => None,
    }
}

pub(crate) fn eval_range_neg(arg: &DataRange) -> Option<DataRange> {
    macro_rules! neg_int {
        ($nr:expr, $Variant:ident) => {
            Some(DataRange::$Variant(match $nr {
                NullRange::AllNull => NullRange::AllNull,
                NullRange::Range {
                    range: (lo, hi),
                    contains_null,
                } => NullRange::new((hi.checked_neg()?, lo.checked_neg()?), *contains_null),
            }))
        };
    }
    macro_rules! neg_float {
        ($nr:expr, $Variant:ident, $Wrapper:ident) => {
            match $nr {
                NullRange::AllNull => Some(DataRange::$Variant(NullRange::AllNull)),
                NullRange::Range {
                    range: (lo, hi),
                    contains_null,
                } => {
                    if lo.0.is_nan() || hi.0.is_nan() {
                        return None;
                    }
                    Some(DataRange::$Variant(NullRange::new(
                        ($Wrapper(-hi.0), $Wrapper(-lo.0)),
                        *contains_null,
                    )))
                }
            }
        };
    }
    match arg {
        DataRange::Int8(nr) => neg_int!(nr, Int8),
        DataRange::Int16(nr) => neg_int!(nr, Int16),
        DataRange::Int32(nr) => neg_int!(nr, Int32),
        DataRange::Int64(nr) => neg_int!(nr, Int64),
        DataRange::Float32(nr) => neg_float!(nr, Float32, OrderedF32),
        DataRange::Float64(nr) => neg_float!(nr, Float64, OrderedF64),
        _ => None,
    }
}

pub(crate) fn eval_range_abs(arg: &DataRange) -> Option<DataRange> {
    macro_rules! abs_int {
        ($nr:expr, $Variant:ident) => {
            Some(DataRange::$Variant(match $nr {
                NullRange::AllNull => NullRange::AllNull,
                NullRange::Range {
                    range: (lo, hi),
                    contains_null,
                } => {
                    let abs_lo = lo.checked_abs()?;
                    let abs_hi = hi.checked_abs()?;
                    let min_abs = if *lo <= 0 && *hi >= 0 {
                        0
                    } else {
                        abs_lo.min(abs_hi)
                    };
                    NullRange::new((min_abs, abs_lo.max(abs_hi)), *contains_null)
                }
            }))
        };
    }
    macro_rules! abs_float {
        ($nr:expr, $Variant:ident, $Wrapper:ident) => {
            match $nr {
                NullRange::AllNull => Some(DataRange::$Variant(NullRange::AllNull)),
                NullRange::Range {
                    range: (lo, hi),
                    contains_null,
                } => {
                    if lo.0.is_nan() || hi.0.is_nan() {
                        return None;
                    }
                    let abs_lo = lo.0.abs();
                    let abs_hi = hi.0.abs();
                    let min_abs = if lo.0 <= 0.0 && hi.0 >= 0.0 {
                        0.0
                    } else {
                        abs_lo.min(abs_hi)
                    };
                    Some(DataRange::$Variant(NullRange::new(
                        ($Wrapper(min_abs), $Wrapper(abs_lo.max(abs_hi))),
                        *contains_null,
                    )))
                }
            }
        };
    }
    match arg {
        DataRange::Int8(nr) => abs_int!(nr, Int8),
        DataRange::Int16(nr) => abs_int!(nr, Int16),
        DataRange::UInt8(_)
        | DataRange::UInt16(_)
        | DataRange::UInt32(_)
        | DataRange::UInt64(_) => Some(arg.clone()),
        DataRange::Int32(nr) => abs_int!(nr, Int32),
        DataRange::Int64(nr) => abs_int!(nr, Int64),
        DataRange::Float32(nr) => abs_float!(nr, Float32, OrderedF32),
        DataRange::Float64(nr) => abs_float!(nr, Float64, OrderedF64),
        _ => None,
    }
}

pub(crate) fn eval_range_cast(arg: &DataRange, target: &DataType) -> Option<DataRange> {
    let (lo, hi, contains_null) = arg.to_min_max();
    let (Some(lo), Some(hi)) = (lo, hi) else {
        return Some(DataRange::all_null(target));
    };
    if lo.data_type() == *target {
        return Some(arg.clone());
    }
    let source = lo.data_type();
    let monotonic = (source.is_integer()
        && (target.is_integer() || target.is_float() || matches!(target, DataType::Decimal(..))))
        || matches!(
            (&source, target),
            (
                DataType::Int32,
                DataType::Int64 | DataType::Float64 | DataType::Decimal(..)
            ) | (DataType::Int64, DataType::Float64 | DataType::Decimal(..))
                | (DataType::Float32, DataType::Float64)
                | (
                    DataType::Date32,
                    DataType::TimestampMicros | DataType::Int32 | DataType::Int64
                )
                | (DataType::TimestampMicros, DataType::Date32)
                | (
                    DataType::Decimal(..),
                    DataType::Decimal(..) | DataType::Float64
                )
        );
    if !monotonic {
        return None;
    }
    let c_lo = lo.cast_to(target).ok()?;
    let c_hi = hi.cast_to(target).ok()?;
    DataRange::from_min_max(target, Some(&c_lo), Some(&c_hi), contains_null)
}

pub(crate) fn eval_range_scalar_builtin(
    func: ScalarFunc,
    args: &[&DataRange],
    _out_type: &DataType,
) -> Option<DataRange> {
    match (func, args) {
        (
            ScalarFunc::Like | ScalarFunc::StartsWith,
            [DataRange::Utf8(values), DataRange::Utf8(pattern)],
        ) => {
            let (Some((lo, hi)), Some((p, q))) = (values.range(), pattern.range()) else {
                return Some(DataRange::Boolean(NullRange::AllNull));
            };
            if p != q {
                return None;
            }
            let prefix = if func == ScalarFunc::Like {
                let literal = p.strip_suffix('%')?;
                if literal.contains(['%', '_']) {
                    return None;
                }
                literal
            } else {
                p.as_str()
            };
            // All strings with this prefix form one contiguous lexical interval.
            let inside = lo.starts_with(prefix) && hi.starts_with(prefix);
            let intersects =
                hi.as_str() >= prefix && (lo.as_str() <= prefix || lo.starts_with(prefix));
            Some(bool_range(
                !inside,
                intersects,
                values.contains_null() || pattern.contains_null(),
            ))
        }
        (ScalarFunc::Abs, [a]) => eval_range_abs(a),
        (ScalarFunc::ExtractYear, [DataRange::Date32(nr)]) => Some(DataRange::Int32(match nr {
            NullRange::AllNull => NullRange::AllNull,
            NullRange::Range {
                range: (lo, hi),
                contains_null,
            } => {
                let (y0, _, _) = goose_ir::civil_from_days(*lo);
                let (y1, _, _) = goose_ir::civil_from_days(*hi);
                NullRange::new((y0.min(y1), y0.max(y1)), *contains_null)
            }
        })),
        (ScalarFunc::ExtractMonth, [DataRange::Date32(nr)]) => Some(DataRange::Int32(match nr {
            NullRange::AllNull => NullRange::AllNull,
            NullRange::Range {
                range: (lo, hi),
                contains_null,
            } => {
                let (y0, m0, _) = goose_ir::civil_from_days(*lo);
                let (y1, m1, _) = goose_ir::civil_from_days(*hi);
                let bounds = if y0 == y1 {
                    (m0 as i32, m1 as i32)
                } else {
                    (1, 12)
                };
                NullRange::new(bounds, *contains_null)
            }
        })),
        (ScalarFunc::ExtractDay, [DataRange::Date32(nr)]) => Some(DataRange::Int32(match nr {
            NullRange::AllNull => NullRange::AllNull,
            NullRange::Range {
                range: (lo, hi),
                contains_null,
            } => {
                let (y0, m0, d0) = goose_ir::civil_from_days(*lo);
                let (y1, m1, d1) = goose_ir::civil_from_days(*hi);
                let bounds = if y0 == y1 && m0 == m1 {
                    (d0 as i32, d1 as i32)
                } else {
                    (1, 31)
                };
                NullRange::new(bounds, *contains_null)
            }
        })),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_ranges_preserve_overlaps_and_nulls() {
        let pattern = DataRange::from_scalar(&ScalarValue::Utf8("é%".into()));
        for (lo, hi, can_false, can_true) in [
            ("a", "z", true, false),
            ("è", "ê", true, true),
            ("é", "é水", false, true),
            ("ê", "水", true, false),
        ] {
            let input = DataRange::Utf8(NullRange::new((lo.into(), hi.into()), true));
            let result = eval_range_scalar_builtin(
                ScalarFunc::Like,
                &[&input, &pattern],
                &DataType::Boolean,
            );
            assert_eq!(result, Some(bool_range(can_false, can_true, true)));
        }
    }

    #[test]
    fn nan_and_infinite_bounds_stay_sound_through_neg_abs_cast_and_not_equal() {
        let f64_range = |lo: f64, hi: f64| {
            DataRange::Float64(NullRange::new((OrderedF64(lo), OrderedF64(hi)), false))
        };
        // A bound that may be NaN cannot be negated or folded through ABS.
        assert_eq!(eval_range_neg(&f64_range(1.0, f64::NAN)), None);
        assert_eq!(eval_range_abs(&f64_range(1.0, f64::NAN)), None);
        // Infinite bounds negate and fold exactly, and a signed-zero interval folds to zero.
        assert_eq!(
            eval_range_neg(&f64_range(f64::NEG_INFINITY, 2.0)),
            Some(f64_range(-2.0, f64::INFINITY))
        );
        assert_eq!(
            eval_range_abs(&f64_range(f64::NEG_INFINITY, -1.0)),
            Some(f64_range(1.0, f64::INFINITY))
        );
        assert_eq!(
            eval_range_abs(&f64_range(-0.0, 0.0)),
            Some(f64_range(0.0, 0.0))
        );
        // Widening keeps a NaN upper bound, so `x > 10` is still possible after the cast.
        let maybe_nan = DataRange::Float32(NullRange::new(
            (OrderedF32(1.0), OrderedF32(f32::NAN)),
            false,
        ));
        let widened = eval_range_cast(&maybe_nan, &DataType::Float64).unwrap();
        let ten = DataRange::from_scalar(&ScalarValue::Float64(10.0));
        let gt = eval_range_cmp(BinaryOp::Gt, &widened, &ten).unwrap();
        assert!(!gt.is_always_false_or_null());
        // Float `<>` never prunes, and float `=` on equal singletons is never proven true,
        // because statistics may omit NaN values.
        assert_eq!(
            eval_range_cmp(BinaryOp::NotEq, &f64_range(1.0, 2.0), &f64_range(5.0, 6.0)),
            Some(bool_range(true, true, false))
        );
        assert_eq!(
            eval_range_cmp(BinaryOp::Eq, &f64_range(3.0, 3.0), &f64_range(3.0, 3.0)),
            Some(bool_range(true, true, false))
        );
    }

    #[test]
    fn float_ranges_that_may_hold_nan_keep_greater_and_equal_matches() {
        let ten = DataRange::from_scalar(&ScalarValue::Float64(10.0));
        let nan = DataRange::from_scalar(&ScalarValue::Float64(f64::NAN));
        let ten_f32 = DataRange::from_scalar(&ScalarValue::Float32(10.0));
        let f64_range =
            |hi| DataRange::Float64(NullRange::new((OrderedF64(1.0), OrderedF64(hi)), false));
        let f32_range =
            |hi| DataRange::Float32(NullRange::new((OrderedF32(1.0), OrderedF32(hi)), false));
        let cases = [
            (BinaryOp::Gt, &ten),
            (BinaryOp::GtEq, &ten),
            (BinaryOp::Eq, &nan),
            (BinaryOp::GtEq, &nan),
        ];
        for (op, rhs) in cases {
            let maybe_nan = eval_range_cmp(op, &f64_range(f64::NAN), rhs).unwrap();
            assert!(!maybe_nan.is_always_false_or_null(), "{op:?}");
            let finite = eval_range_cmp(op, &f64_range(5.0), rhs).unwrap();
            assert!(finite.is_always_false_or_null(), "{op:?}");
        }
        let maybe_nan = eval_range_cmp(BinaryOp::Gt, &f32_range(f32::NAN), &ten_f32).unwrap();
        assert!(!maybe_nan.is_always_false_or_null());
        // NaN sorts last, so `x < 0` still prunes and `NaN > NaN` is FALSE.
        let zero = DataRange::from_scalar(&ScalarValue::Float64(0.0));
        let lt = eval_range_cmp(BinaryOp::Lt, &f64_range(f64::NAN), &zero).unwrap();
        assert!(lt.is_always_false_or_null());
        let all_nan = DataRange::from_scalar(&ScalarValue::Float64(f64::NAN));
        let gt = eval_range_cmp(BinaryOp::Gt, &all_nan, &nan).unwrap();
        assert!(gt.is_always_false_or_null());
        // Interval arithmetic cannot bound a NaN operand.
        let sum = eval_range_arith(
            BinaryOp::Add,
            &f64_range(f64::NAN),
            &ten,
            &DataType::Float64,
        );
        assert!(sum.is_none());
        let sum = eval_range_arith(BinaryOp::Add, &f64_range(5.0), &ten, &DataType::Float64);
        let expected =
            DataRange::Float64(NullRange::new((OrderedF64(11.0), OrderedF64(15.0)), false));
        assert_eq!(sum, Some(expected));
    }

    #[test]
    fn float_nan_disables_abs_and_neg_range_pruning() {
        let f64_nan = DataRange::Float64(NullRange::new(
            (OrderedF64(0.0), OrderedF64(f64::NAN)),
            false,
        ));
        assert!(eval_range_abs(&f64_nan).is_none());
        assert!(eval_range_neg(&f64_nan).is_none());

        let f32_nan = DataRange::Float32(NullRange::new(
            (OrderedF32(-5.0), OrderedF32(f32::NAN)),
            true,
        ));
        assert!(eval_range_abs(&f32_nan).is_none());
        assert!(eval_range_neg(&f32_nan).is_none());
    }

    #[test]
    fn range_cast_rejects_date_to_timestamp_overflow_and_handles_max_timestamp() {
        let huge_date = DataRange::Date32(NullRange::new((0, i32::MAX), false));
        assert!(eval_range_cast(&huge_date, &DataType::TimestampMicros).is_none());

        let wide_ts = DataRange::TimestampMicros(NullRange::new((i64::MIN, i64::MAX), false));
        let cast = eval_range_cast(&wide_ts, &DataType::Date32)
            .expect("i64::MIN..=i64::MAX microseconds fit in Date32 without wrapping");
        match cast {
            DataRange::Date32(NullRange::Range {
                range: (lo, hi), ..
            }) => {
                assert!(lo <= hi, "Date32 range must not invert: ({lo}, {hi})");
                assert_eq!(lo, i64::MIN.div_euclid(86_400_000_000) as i32);
                assert_eq!(hi, i64::MAX.div_euclid(86_400_000_000) as i32);
            }
            other => panic!("unexpected range: {other:?}"),
        }
    }

    fn bigint(lo: i64, hi: i64) -> DataRange {
        DataRange::Int64(NullRange::new((lo, hi), false))
    }

    fn double(lo: f64, hi: f64) -> DataRange {
        DataRange::Float64(NullRange::new((OrderedF64(lo), OrderedF64(hi)), false))
    }

    /// Boolean range whose bounds are `[lo, hi]` (`false < true`).
    fn truth(lo: bool, hi: bool, contains_null: bool) -> DataRange {
        DataRange::Boolean(NullRange::new((lo, hi), contains_null))
    }

    #[test]
    fn integer_interval_arithmetic_declines_to_bound_overflowing_corners() {
        let int64 = DataType::Int64;
        let sound = [
            (BinaryOp::Add, bigint(-5, 10), bigint(1, 2), bigint(-4, 12)),
            (BinaryOp::Sub, bigint(-5, 10), bigint(1, 2), bigint(-7, 9)),
            (BinaryOp::Mul, bigint(-3, 2), bigint(-5, 4), bigint(-12, 15)),
            (
                BinaryOp::Add,
                bigint(i64::MAX - 1, i64::MAX),
                bigint(0, 0),
                bigint(i64::MAX - 1, i64::MAX),
            ),
            (
                BinaryOp::Sub,
                bigint(i64::MIN, 0),
                bigint(0, 0),
                bigint(i64::MIN, 0),
            ),
        ];
        for (op, lhs, rhs, expected) in sound {
            assert_eq!(
                eval_range_arith(op, &lhs, &rhs, &int64),
                Some(expected),
                "{op:?}"
            );
        }
        let overflowing = [
            (BinaryOp::Add, bigint(i64::MAX - 1, i64::MAX), bigint(0, 1)),
            (BinaryOp::Sub, bigint(i64::MIN, 0), bigint(0, 1)),
            (BinaryOp::Sub, bigint(0, 0), bigint(i64::MIN, 0)),
            (BinaryOp::Mul, bigint(i64::MIN, i64::MIN), bigint(-1, -1)),
            (BinaryOp::Mul, bigint(-1, 1), bigint(i64::MIN, 0)),
            (BinaryOp::Div, bigint(1, 2), bigint(1, 2)),
            (BinaryOp::Mod, bigint(1, 2), bigint(1, 2)),
        ];
        for (op, lhs, rhs) in overflowing {
            assert_eq!(eval_range_arith(op, &lhs, &rhs, &int64), None, "{op:?}");
        }
        let narrow = |lo: i8, hi: i8| DataRange::Int8(NullRange::new((lo, hi), true));
        assert_eq!(
            eval_range_arith(
                BinaryOp::Mul,
                &narrow(i8::MIN, 0),
                &narrow(-1, 1),
                &DataType::Int8
            ),
            None
        );
        assert_eq!(
            eval_range_arith(
                BinaryOp::Add,
                &narrow(-100, 0),
                &narrow(-28, 0),
                &DataType::Int8
            ),
            Some(narrow(i8::MIN, 0))
        );
        let unsigned = |lo: u64, hi: u64| DataRange::UInt64(NullRange::new((lo, hi), false));
        assert_eq!(
            eval_range_arith(
                BinaryOp::Sub,
                &unsigned(0, 5),
                &unsigned(1, 1),
                &DataType::UInt64
            ),
            None
        );
        assert_eq!(
            eval_range_arith(
                BinaryOp::Add,
                &unsigned(u64::MAX, u64::MAX),
                &unsigned(0, 0),
                &DataType::UInt64
            ),
            Some(unsigned(u64::MAX, u64::MAX))
        );
        // The declared output type must match the operand ranges.
        assert_eq!(
            eval_range_arith(
                BinaryOp::Add,
                &bigint(1, 2),
                &bigint(1, 2),
                &DataType::Int32
            ),
            None
        );
        // NULL inputs: an all-NULL side yields an all-NULL result; a nullable side stays nullable.
        assert_eq!(
            eval_range_arith(
                BinaryOp::Add,
                &DataRange::Int64(NullRange::AllNull),
                &bigint(1, 2),
                &int64
            ),
            Some(DataRange::Int64(NullRange::AllNull))
        );
        assert_eq!(
            eval_range_arith(
                BinaryOp::Add,
                &DataRange::Int64(NullRange::new((1, 2), true)),
                &bigint(1, 2),
                &int64
            ),
            Some(DataRange::Int64(NullRange::new((2, 4), true)))
        );
        // Floating-point bounds must stay finite.
        let float64 = DataType::Float64;
        assert_eq!(
            eval_range_arith(
                BinaryOp::Add,
                &double(1e308, 1e308),
                &double(1e308, 1e308),
                &float64
            ),
            None
        );
        assert_eq!(
            eval_range_arith(
                BinaryOp::Sub,
                &double(f64::NEG_INFINITY, 0.0),
                &double(1.0, 1.0),
                &float64
            ),
            None
        );
        assert_eq!(
            eval_range_arith(
                BinaryOp::Mul,
                &double(-2.0, 3.0),
                &double(-1.0, 0.5),
                &float64
            ),
            Some(double(-3.0, 2.0))
        );
    }

    #[test]
    fn negation_and_abs_ranges_reject_the_minimum_signed_value() {
        assert_eq!(eval_range_neg(&bigint(i64::MIN, 0)), None);
        assert_eq!(
            eval_range_neg(&bigint(i64::MIN + 1, 5)),
            Some(bigint(-5, i64::MAX))
        );
        let tiny = |lo: i8, hi: i8| DataRange::Int8(NullRange::new((lo, hi), true));
        assert_eq!(eval_range_neg(&tiny(-5, i8::MAX)), Some(tiny(-i8::MAX, 5)));
        assert_eq!(eval_range_neg(&tiny(i8::MIN, 0)), None);
        assert_eq!(
            eval_range_neg(&DataRange::UInt8(NullRange::non_null((0, 1)))),
            None
        );
        assert_eq!(
            eval_range_neg(&DataRange::Int32(NullRange::AllNull)),
            Some(DataRange::Int32(NullRange::AllNull))
        );
        let neg_zero = eval_range_neg(&double(-0.0, 2.0)).unwrap();
        let DataRange::Float64(NullRange::Range {
            range: (lo, hi), ..
        }) = neg_zero
        else {
            panic!("unexpected {neg_zero:?}");
        };
        assert_eq!((lo.0, hi.0), (-2.0, 0.0));
        assert!(hi.0.is_sign_positive());

        for (input, expected) in [
            (bigint(-7, 3), Some(bigint(0, 7))),
            (bigint(-7, -3), Some(bigint(3, 7))),
            (bigint(2, 9), Some(bigint(2, 9))),
            (bigint(i64::MIN, 0), None),
            (bigint(i64::MIN + 1, i64::MAX), Some(bigint(0, i64::MAX))),
            (double(-0.0, -0.0), Some(double(0.0, 0.0))),
            (
                double(f64::NEG_INFINITY, -1.0),
                Some(double(1.0, f64::INFINITY)),
            ),
        ] {
            assert_eq!(eval_range_abs(&input), expected, "{input:?}");
        }
        let unsigned = DataRange::UInt64(NullRange::new((0, u64::MAX), true));
        assert_eq!(eval_range_abs(&unsigned), Some(unsigned.clone()));
        assert_eq!(
            eval_range_abs(&DataRange::Date32(NullRange::non_null((-1, 1)))),
            None
        );
    }

    #[test]
    fn comparison_ranges_prove_truth_only_when_exact() {
        let cases = [
            (
                BinaryOp::Lt,
                bigint(1, 5),
                bigint(6, 9),
                Some(truth(true, true, false)),
            ),
            (
                BinaryOp::Gt,
                bigint(1, 5),
                bigint(6, 9),
                Some(truth(false, false, false)),
            ),
            (
                BinaryOp::Eq,
                bigint(3, 3),
                bigint(3, 3),
                Some(truth(true, true, false)),
            ),
            (
                BinaryOp::NotEq,
                bigint(3, 3),
                bigint(3, 3),
                Some(truth(false, false, false)),
            ),
            (
                BinaryOp::NotEq,
                bigint(1, 2),
                bigint(3, 4),
                Some(truth(true, true, false)),
            ),
            (
                BinaryOp::LtEq,
                bigint(1, 5),
                bigint(5, 9),
                Some(truth(true, true, false)),
            ),
            (
                BinaryOp::Lt,
                bigint(1, 5),
                bigint(5, 9),
                Some(truth(false, true, false)),
            ),
            (
                BinaryOp::GtEq,
                bigint(5, 9),
                bigint(1, 5),
                Some(truth(true, true, false)),
            ),
            // BIGINT against 2^63 compares exactly, so equality is impossible.
            (
                BinaryOp::Eq,
                bigint(i64::MAX - 1, i64::MAX),
                double(9_223_372_036_854_775_808.0, 9_223_372_036_854_775_808.0),
                Some(truth(false, false, false)),
            ),
            // Float statistics never prove truth, but signed zeros still compare equal.
            (
                BinaryOp::Eq,
                double(1.0, 1.0),
                double(1.0, 1.0),
                Some(truth(false, true, false)),
            ),
            (
                BinaryOp::NotEq,
                double(1.0, 2.0),
                double(5.0, 6.0),
                Some(truth(false, true, false)),
            ),
            (
                BinaryOp::Lt,
                double(-0.0, -0.0),
                double(0.0, 0.0),
                Some(truth(false, false, false)),
            ),
            (
                BinaryOp::Eq,
                DataRange::Int64(NullRange::AllNull),
                bigint(1, 2),
                Some(DataRange::Boolean(NullRange::AllNull)),
            ),
            (
                BinaryOp::Lt,
                DataRange::Int64(NullRange::new((1, 5), true)),
                bigint(6, 9),
                Some(truth(true, true, true)),
            ),
            (
                BinaryOp::LtEq,
                DataRange::Decimal128 {
                    precision: 10,
                    scale: 2,
                    range: NullRange::non_null((100, 150)),
                },
                DataRange::Decimal128 {
                    precision: 10,
                    scale: 3,
                    range: NullRange::non_null((1_500, 1_500)),
                },
                Some(truth(true, true, false)),
            ),
            (
                BinaryOp::Eq,
                DataRange::Utf8(NullRange::non_null(("a".into(), "b".into()))),
                bigint(1, 2),
                None,
            ),
            (BinaryOp::Add, bigint(1, 2), bigint(1, 2), None),
        ];
        for (op, lhs, rhs, expected) in cases {
            assert_eq!(
                eval_range_cmp(op, &lhs, &rhs),
                expected,
                "{lhs:?} {op:?} {rhs:?}"
            );
        }
    }

    #[test]
    fn casts_and_boolean_connectives_keep_sound_bounds() {
        let cases = [
            (bigint(-1, 300), DataType::Int8, None),
            (
                bigint(-1, 100),
                DataType::Int8,
                Some(DataRange::Int8(NullRange::non_null((-1, 100)))),
            ),
            (
                DataRange::UInt64(NullRange::non_null((0, u64::MAX))),
                DataType::Int64,
                None,
            ),
            (
                DataRange::Int32(NullRange::non_null((i32::MIN, i32::MAX))),
                DataType::Int64,
                Some(bigint(i32::MIN.into(), i32::MAX.into())),
            ),
            (double(0.5, 1.5), DataType::Int64, None),
            (
                DataRange::Utf8(NullRange::non_null(("1".into(), "2".into()))),
                DataType::Int64,
                None,
            ),
            (
                DataRange::Decimal128 {
                    precision: 10,
                    scale: 2,
                    range: NullRange::non_null((-150, 250)),
                },
                DataType::Decimal(10, 0),
                Some(DataRange::Decimal128 {
                    precision: 10,
                    scale: 0,
                    range: NullRange::non_null((-2, 3)),
                }),
            ),
            (
                DataRange::Date32(NullRange::new((-1, 1), true)),
                DataType::TimestampMicros,
                Some(DataRange::TimestampMicros(NullRange::new(
                    (-86_400_000_000, 86_400_000_000),
                    true,
                ))),
            ),
            (
                DataRange::Int64(NullRange::AllNull),
                DataType::Utf8,
                Some(DataRange::Utf8(NullRange::AllNull)),
            ),
        ];
        for (input, target, expected) in cases {
            assert_eq!(
                eval_range_cast(&input, &target),
                expected,
                "{input:?} -> {target:?}"
            );
        }

        let always_false = truth(false, false, false);
        let always_true = truth(true, true, false);
        let unknown = truth(false, true, true);
        let all_null = DataRange::Boolean(NullRange::AllNull);
        // FALSE AND x is FALSE even when x has no known bounds.
        assert_eq!(
            eval_range_and(Some(&always_false), None),
            Some(truth(false, false, true))
        );
        assert_eq!(
            eval_range_and(Some(&always_true), Some(&always_true)),
            Some(always_true.clone())
        );
        assert_eq!(eval_range_and(Some(&always_true), None), None);
        assert_eq!(
            eval_range_and(Some(&always_true), Some(&all_null)),
            Some(truth(false, false, true))
        );
        // TRUE OR NULL is TRUE without a NULL result.
        assert_eq!(
            eval_range_or(Some(&always_true), Some(&all_null)),
            Some(always_true.clone())
        );
        assert_eq!(
            eval_range_or(Some(&always_false), Some(&all_null)),
            Some(all_null.clone())
        );
        assert_eq!(eval_range_or(None, Some(&always_true)), None);
        assert_eq!(eval_range_not(&unknown), Some(unknown.clone()));
        assert_eq!(eval_range_not(&always_true), Some(always_false.clone()));
        assert_eq!(eval_range_not(&all_null), Some(all_null.clone()));
        assert_eq!(eval_range_not(&bigint(0, 1)), None);
    }
}
