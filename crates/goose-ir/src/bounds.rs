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

//! Sound numeric interval and overflow proofs shared by logical and physical planners.

use crate::decimal;
use crate::BinaryOp;
use crate::DataType;
use crate::Expr;
use crate::ScalarValue;
use crate::Schema;

/// Proven value bound for a numeric expression and every intermediate inside it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumericBound {
    /// Closed signed integer interval `[lo, hi]` with `lo <= hi`.
    Integer { lo: i128, hi: i128 },
    /// Maximum absolute decimal coefficient `|coeff| <= max_abs` at `scale`.
    DecimalAbs { max_abs: i128, scale: i8 },
}

/// Optional bound-proving context passed to `Expr::is_infallible_with_bounds`.
#[derive(Clone, Copy)]
pub struct BoundContext<'a> {
    /// When `true`, decimal columns without an explicit `col_bound` entry fall back
    /// to their declared decimal precision bound.
    pub decimal_type_bounds: bool,
    /// Optional per-column bound lookup by schema slot index.
    pub col_bound: Option<&'a dyn Fn(usize) -> Option<NumericBound>>,
}

impl<'a> BoundContext<'a> {
    pub const fn decimal_types() -> Self {
        Self {
            decimal_type_bounds: true,
            col_bound: None,
        }
    }

    pub fn decimal_with(col_bound: &'a dyn Fn(usize) -> Option<NumericBound>) -> Self {
        Self {
            decimal_type_bounds: true,
            col_bound: Some(col_bound),
        }
    }

    pub fn with_columns(
        decimal_type_bounds: bool,
        col_bound: &'a dyn Fn(usize) -> Option<NumericBound>,
    ) -> Self {
        Self {
            decimal_type_bounds,
            col_bound: Some(col_bound),
        }
    }

    pub fn expr_bound(&self, expr: &Expr, schema: &Schema) -> Option<NumericBound> {
        match self.col_bound {
            Some(f) => expr_numeric_bound(expr, schema, self.decimal_type_bounds, &|i| f(i)),
            None => expr_numeric_bound(expr, schema, self.decimal_type_bounds, &|_| None),
        }
    }
}

fn integer_fits(value: i128, ty: &DataType) -> bool {
    ScalarValue::from_integer(value, ty).is_ok()
}

fn as_decimal_abs(bound: NumericBound) -> Option<(i128, i8)> {
    match bound {
        NumericBound::DecimalAbs { max_abs, scale } => Some((max_abs, scale)),
        NumericBound::Integer { lo, hi } => Some((lo.checked_abs()?.max(hi.checked_abs()?), 0)),
    }
}

/// Evaluate a sound numeric bound for `expr`, succeeding only when `expr` and
/// every intermediate value fit their declared SQL types.
///
/// When `decimal_type_bounds` is `true`, decimal columns without an explicit
/// `col_bound` entry fall back to their declared decimal precision bound.
#[stacksafe::stacksafe]
pub fn expr_numeric_bound(
    expr: &Expr,
    schema: &Schema,
    decimal_type_bounds: bool,
    col_bound: &impl Fn(usize) -> Option<NumericBound>,
) -> Option<NumericBound> {
    match expr {
        Expr::Alias { expr, .. } => {
            expr_numeric_bound(expr, schema, decimal_type_bounds, col_bound)
        }
        Expr::Literal(v) => {
            if let Some(n) = v.as_integer() {
                let ty = v.data_type();
                integer_fits(n, &ty).then_some(NumericBound::Integer { lo: n, hi: n })
            } else if let Some((coeff, scale)) = decimal::coefficient(v) {
                Some(NumericBound::DecimalAbs {
                    max_abs: coeff.checked_abs()?,
                    scale,
                })
            } else {
                None
            }
        }
        Expr::Column { .. } => {
            let slot = crate::properties::column_slot(expr, schema)?;
            let ty = &schema.field(slot).data_type;
            if let Some(bound) = col_bound(slot) {
                match bound {
                    NumericBound::Integer { lo, hi }
                        if ty.is_integer()
                            && lo <= hi
                            && integer_fits(lo, ty)
                            && integer_fits(hi, ty) =>
                    {
                        return Some(bound);
                    }
                    NumericBound::DecimalAbs { max_abs, scale }
                        if max_abs >= 0
                            && matches!(decimal::parts(ty), Some((_, s)) if s == scale) =>
                    {
                        return Some(bound);
                    }
                    _ => {}
                }
            }
            if decimal_type_bounds {
                let (p, s) = decimal::parts(ty)?;
                return Some(NumericBound::DecimalAbs {
                    max_abs: 10_i128.checked_pow(p.into())? - 1,
                    scale: s,
                });
            }
            None
        }
        Expr::Cast {
            expr: inner,
            data_type,
        } if data_type.is_integer()
            && inner.data_type(schema).ok().is_some_and(|t| t.is_integer()) =>
        {
            let NumericBound::Integer { lo, hi } =
                expr_numeric_bound(inner, schema, decimal_type_bounds, col_bound)?
            else {
                return None;
            };
            (lo <= hi && integer_fits(lo, data_type) && integer_fits(hi, data_type))
                .then_some(NumericBound::Integer { lo, hi })
        }
        Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul),
            right,
            data_type,
        } => {
            let out_ty = if *data_type != DataType::Null {
                data_type.clone()
            } else {
                expr.data_type(schema).ok()?
            };
            if out_ty.is_integer() {
                if left.data_type(schema).ok().as_ref() != Some(&out_ty)
                    || right.data_type(schema).ok().as_ref() != Some(&out_ty)
                {
                    return None;
                }
                let NumericBound::Integer { lo: alo, hi: ahi } =
                    expr_numeric_bound(left, schema, decimal_type_bounds, col_bound)?
                else {
                    return None;
                };
                let NumericBound::Integer { lo: blo, hi: bhi } =
                    expr_numeric_bound(right, schema, decimal_type_bounds, col_bound)?
                else {
                    return None;
                };
                let (lo, hi) = match op {
                    BinaryOp::Add => (alo.checked_add(blo)?, ahi.checked_add(bhi)?),
                    BinaryOp::Sub => (alo.checked_sub(bhi)?, ahi.checked_sub(blo)?),
                    BinaryOp::Mul => {
                        let products = [
                            alo.checked_mul(blo)?,
                            alo.checked_mul(bhi)?,
                            ahi.checked_mul(blo)?,
                            ahi.checked_mul(bhi)?,
                        ];
                        (*products.iter().min()?, *products.iter().max()?)
                    }
                    _ => unreachable!(),
                };
                (lo <= hi && integer_fits(lo, &out_ty) && integer_fits(hi, &out_ty))
                    .then_some(NumericBound::Integer { lo, hi })
            } else if let DataType::Decimal(p, s) = out_ty {
                let a = as_decimal_abs(expr_numeric_bound(
                    left,
                    schema,
                    decimal_type_bounds,
                    col_bound,
                )?)?;
                let b = as_decimal_abs(expr_numeric_bound(
                    right,
                    schema,
                    decimal_type_bounds,
                    col_bound,
                )?)?;
                let upper = if *op == BinaryOp::Sub {
                    BinaryOp::Add
                } else {
                    *op
                };
                Some(NumericBound::DecimalAbs {
                    max_abs: decimal::fixed_arithmetic(a, upper, b, p, s).ok()?,
                    scale: s,
                })
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Bound a signed/unsigned integer expression and every intermediate value.
pub fn integer_bounds(
    expr: &Expr,
    schema: &Schema,
    col_bound: &impl Fn(usize) -> Option<(i128, i128)>,
) -> Option<(i128, i128)> {
    match expr_numeric_bound(expr, schema, false, &|slot| {
        col_bound(slot).map(|(lo, hi)| NumericBound::Integer { lo, hi })
    })? {
        NumericBound::Integer { lo, hi } => Some((lo, hi)),
        NumericBound::DecimalAbs { .. } => None,
    }
}

/// Bound the absolute scaled coefficient of a decimal expression and every intermediate.
/// Columns without an explicit `col_bound` entry fall back to their type precision bound.
pub fn decimal_abs_bound(
    expr: &Expr,
    schema: &Schema,
    col_bound: &impl Fn(usize) -> Option<(i128, i8)>,
) -> Option<(i128, i8)> {
    match expr_numeric_bound(expr, schema, true, &|slot| {
        col_bound(slot).map(|(max_abs, scale)| NumericBound::DecimalAbs { max_abs, scale })
    })? {
        NumericBound::DecimalAbs { max_abs, scale } => Some((max_abs, scale)),
        NumericBound::Integer { .. } => None,
    }
}

/// Bound `SUM(DECIMAL(precision, scale))` into `DECIMAL(output_precision, scale)` over at most
/// `max_rows` inputs.
pub fn decimal_sum_bound(
    precision: u8,
    scale: i8,
    output_precision: u8,
    max_rows: u64,
) -> Option<(i128, i8)> {
    let max = (10_i128.checked_pow(precision.into())? - 1).checked_mul(max_rows.into())?;
    (max < 10_i128.checked_pow(output_precision.into())?).then_some((max, scale))
}

/// Return true when `SUM(input)` into `output` cannot overflow for at most `max_rows` inputs.
///
/// The worst signed input is its negative endpoint; the positive endpoint is one smaller, so
/// bounding the negative endpoint also bounds every intermediate partial sum in any order.
pub fn integer_sum_fits(input: &DataType, output: &DataType, max_rows: u64) -> bool {
    let Some(bits) = input.integer_bits() else {
        return false;
    };
    match output {
        DataType::Int64 if input.is_signed_integer() => {
            u128::from(max_rows) << (bits - 1) <= 1_u128 << 63
        }
        DataType::UInt64 if input.is_unsigned_integer() => {
            u128::from(max_rows) * ((1_u128 << bits) - 1) <= u128::from(u64::MAX)
        }
        _ => false,
    }
}

/// Return true when `SUM(input)` widened to `DECIMAL(38, s)` cannot overflow over `max_rows` rows.
pub fn wide_decimal_sum_fits(input: &DataType, max_rows: u64) -> bool {
    let Some(magnitude) = (match input {
        DataType::Int8
        | DataType::UInt8
        | DataType::Int16
        | DataType::UInt16
        | DataType::Int32
        | DataType::UInt32 => Some(u128::from(u32::MAX)),
        DataType::Int64 | DataType::UInt64 => Some(u128::from(u64::MAX)),
        DataType::Decimal(precision, _) => 10_u128
            .checked_pow(u32::from(*precision))
            .and_then(|v| v.checked_sub(1)),
        _ => None,
    }) else {
        return false;
    };
    u128::from(max_rows) <= (10_u128.pow(38) - 1) / magnitude.max(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::col_typed;
    use crate::Field;

    #[test]
    fn integer_bounds_prove_fitting_and_reject_overflow() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("u", DataType::UInt16, false),
        ]);
        let a = col_typed(None, "a", DataType::Int32);
        let u = col_typed(None, "u", DataType::UInt16);

        let expr = (a.clone() + Expr::Literal(ScalarValue::Int32(10)))
            * Expr::Literal(ScalarValue::Int32(-2));
        assert_eq!(
            integer_bounds(&expr, &schema, &|slot| (slot == 0).then_some((-5, 20))),
            Some((-60, -10))
        );

        let overflow = a.clone() + Expr::Literal(ScalarValue::Int32(1));
        assert_eq!(
            integer_bounds(&overflow, &schema, &|slot| {
                (slot == 0).then_some((0, i128::from(i32::MAX)))
            }),
            None
        );

        let sub_underflow = u.clone() - Expr::Literal(ScalarValue::UInt16(5));
        assert_eq!(
            integer_bounds(&sub_underflow, &schema, &|slot| {
                (slot == 1).then_some((3, 10))
            }),
            None
        );

        let narrowed = Expr::Cast {
            expr: Box::new(a),
            data_type: DataType::Int16,
        };
        assert_eq!(
            integer_bounds(&narrowed, &schema, &|slot| {
                (slot == 0).then_some((-100, 100))
            }),
            Some((-100, 100))
        );
        assert_eq!(
            integer_bounds(&narrowed, &schema, &|slot| {
                (slot == 0).then_some((0, i128::from(i16::MAX) + 1))
            }),
            None
        );
    }

    #[test]
    fn decimal_bounds_handle_overrides_integer_literals_and_overflow() {
        let ty = DataType::Decimal(38, 2);
        let schema = Schema::new(vec![Field::new("amount", ty.clone(), true)]);
        let amount = col_typed(None, "amount", ty);

        let scaled = amount.clone() * Expr::Literal(ScalarValue::Int32(-5));
        assert_eq!(
            decimal_abs_bound(&scaled, &schema, &|slot| (slot == 0).then_some((1000, 2))),
            Some((5000, 2))
        );
        // Without a column override, Decimal(38, 2) falls back to 10^38 - 1 and overflows * 5.
        assert_eq!(decimal_abs_bound(&scaled, &schema, &|_| None), None);

        // `is_infallible_with_bounds` respects column bounds and `None` disables bound proving.
        let half = amount * Expr::Literal(ScalarValue::Decimal128(5, 1, 1));
        let lookup = |slot: usize| {
            (slot == 0).then_some(NumericBound::DecimalAbs {
                max_abs: 1_000_000,
                scale: 2,
            })
        };
        assert!(half.is_infallible_with_bounds(
            Some(&schema),
            false,
            &|_| false,
            Some(BoundContext::decimal_with(&lookup)),
        ));
        assert!(!half.is_infallible_with_bounds(Some(&schema), false, &|_| false, None));
    }

    #[test]
    fn sum_capacity_proofs_match_boundaries() {
        assert_eq!(
            decimal_sum_bound(15, 2, 38, 6_000_000),
            Some((5_999_999_999_999_994_000_000, 2))
        );
        assert_eq!(decimal_sum_bound(38, 2, 38, 2), None);

        assert!(integer_sum_fits(
            &DataType::Int32,
            &DataType::Int64,
            1_u64 << 32
        ));
        assert!(!integer_sum_fits(
            &DataType::Int32,
            &DataType::Int64,
            (1_u64 << 32) + 1
        ));
        assert!(integer_sum_fits(
            &DataType::UInt16,
            &DataType::UInt64,
            1_000_000
        ));
        assert!(!integer_sum_fits(&DataType::Int32, &DataType::UInt64, 1));

        assert!(wide_decimal_sum_fits(&DataType::Int32, 1_000_000_000));
        assert!(wide_decimal_sum_fits(
            &DataType::Decimal(15, 2),
            1_000_000_000
        ));
        assert!(!wide_decimal_sum_fits(&DataType::Decimal(38, 2), 2));
        assert!(!wide_decimal_sum_fits(&DataType::Float64, 1));
    }
}
