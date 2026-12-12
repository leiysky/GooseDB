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

//! Narrow integer comparisons using the bounds of the exact row group being decoded.
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use parquet::file::metadata::FileMetaData;
use parquet::file::metadata::RowGroupMetaData;

use super::extract_rg_col_stats_with_order;
use crate::parquet_decoder::EarlyPredicate;

fn signed(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Int32(v) => Some(i128::from(*v)),
        ScalarValue::Int64(v) => Some(i128::from(*v)),
        _ => None,
    }
}

fn convert(value: i128, ty: &DataType) -> Option<ScalarValue> {
    match ty {
        DataType::Int32 => Some(ScalarValue::Int32(value.try_into().ok()?)),
        DataType::Int64 => Some(ScalarValue::Int64(value.try_into().ok()?)),
        _ => None,
    }
}

struct Shift<'a> {
    column: &'a Expr,
    delta: i128,
    arithmetic_type: &'a DataType,
    bound: i128,
    comparison: BinaryOp,
}
impl<'a> Shift<'a> {
    fn parse(expr: &'a Expr) -> Option<Self> {
        use Expr::*;
        let BinaryExpr {
            left, op, right, ..
        } = expr
        else {
            return None;
        };
        let (arithmetic, comparison, bound) = match (left.as_ref(), right.as_ref()) {
            (a, Literal(b)) if op.is_comparison() => (a, *op, signed(b)?),
            (Literal(b), a) => (a, op.flip_comparison()?, signed(b)?),
            _ => return None,
        };
        let BinaryExpr {
            left,
            op,
            right,
            data_type,
        } = arithmetic
        else {
            return None;
        };
        let (column, delta) = match (left.as_ref(), op, right.as_ref()) {
            (c @ Column { .. }, BinaryOp::Add, Literal(v))
            | (Literal(v), BinaryOp::Add, c @ Column { .. }) => (c, signed(v)?),
            (c @ Column { .. }, BinaryOp::Sub, Literal(v)) => (c, -signed(v)?),
            _ => return None,
        };
        Some(Self {
            column,
            delta,
            arithmetic_type: data_type,
            bound,
            comparison,
        })
    }

    fn invert(
        &self,
        lo: &ScalarValue,
        hi: &ScalarValue,
        column_type: &DataType,
    ) -> Option<EarlyPredicate> {
        let (lo, hi) = (signed(lo)?, signed(hi)?);
        if hi < lo {
            return None;
        }
        // Addition/subtraction is monotone only while both endpoints fit.
        // Leave overflowing or unproven groups for the original SQL residual.
        convert(lo + self.delta, self.arithmetic_type)?;
        convert(hi + self.delta, self.arithmetic_type)?;
        Some(EarlyPredicate::Cmp {
            op: self.comparison,
            lit: convert(self.bound - self.delta, column_type)?,
        })
    }
}

pub(super) fn at_row_group(
    expr: &Expr,
    schema: &Schema,
    group: &RowGroupMetaData,
    file: &FileMetaData,
) -> Option<(usize, EarlyPredicate)> {
    let shift = Shift::parse(expr)?;
    let Expr::Column {
        id,
        qualifier,
        name,
        data_type,
    } = shift.column
    else {
        return None;
    };
    let idx = schema.resolve_column(*id, qualifier.as_deref(), name)?;
    let field = schema.field(idx);
    if field.data_type != *data_type || !matches!(data_type, DataType::Int32 | DataType::Int64) {
        return None;
    }
    let stats = group.columns().get(idx)?.statistics()?;
    if !stats.min_is_exact() || !stats.max_is_exact() {
        return None;
    }
    let bounds =
        extract_rg_col_stats_with_order(group, idx, data_type, Some(file.column_order(idx)))?;
    Some((
        idx,
        shift.invert(bounds.min.as_ref()?, bounds.max.as_ref()?, data_type)?,
    ))
}

#[cfg(test)]
mod tests {
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;

    use super::*;

    #[test]
    fn bounds_must_prove_both_endpoints_and_the_inverse_representable() {
        let e = binary(
            lit(5i64),
            BinaryOp::Lt,
            binary(col("k"), BinaryOp::Add, lit(2i64)),
        );
        let mut s = Shift::parse(&e).unwrap();
        s.arithmetic_type = &DataType::Int64;
        assert!(matches!(
            s.invert(
                &ScalarValue::Int64(-8),
                &ScalarValue::Int64(9),
                &DataType::Int64
            ),
            Some(EarlyPredicate::Cmp {
                op: BinaryOp::Gt,
                lit: ScalarValue::Int64(3)
            })
        ));
        assert!(
            s.invert(
                &ScalarValue::Int64(0),
                &ScalarValue::Int64(i64::MAX),
                &DataType::Int64
            )
            .is_none()
        );
        s.delta = -2;
        assert!(
            s.invert(
                &ScalarValue::Int64(i64::MIN),
                &ScalarValue::Int64(0),
                &DataType::Int64
            )
            .is_none()
        );
        s.bound = i128::from(i64::MAX);
        assert!(
            s.invert(
                &ScalarValue::Int64(0),
                &ScalarValue::Int64(10),
                &DataType::Int64
            )
            .is_none()
        );
    }
}
