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
}
