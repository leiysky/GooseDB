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

//! Reduce SUM(x ± constant) from a single batch sum and non-NULL count.
//! The declared source range must prove that every row operation fits in i64.

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::hash::TableMap;
use goose_vector::concrete::Int8Type;
use goose_vector::concrete::Int16Type;
use goose_vector::concrete::Int32Type;

use super::*;

/// Combining a whole batch must not hide saturation of an intermediate prefix,
/// including when execution resumes from an already populated accumulator.
pub(super) fn has_headroom(accs: &ColumnarAccs, rows: usize) -> bool {
    let max_prefix = (rows as u128) << 63;
    accs.cols.iter().all(|col| match col {
        TypedAccCol::SumI64 { sums, .. } => {
            sums[0].unsigned_abs() <= i128::MAX as u128 - max_prefix
        }
        _ => true,
    })
}

#[derive(Clone)]
pub(super) struct ShiftedSum {
    id: ColumnId,
    qualifier: Option<String>,
    name: String,
    source_type: DataType,
    offset: i64,
}

impl ShiftedSum {
    pub(super) fn compile(spec: &AggSpec) -> Option<Self> {
        if !spec.has_signed_sum_state() || !spec.order_by.is_empty() || spec.filter_expr.is_some() {
            return None;
        }
        let Expr::BinaryExpr {
            left,
            op,
            right,
            data_type: DataType::Int64,
        } = spec.arg_expr.as_ref()?
        else {
            return None;
        };
        let (column, offset) = match (left.as_ref(), op, right.as_ref()) {
            (x, BinaryOp::Add, Expr::Literal(ScalarValue::Int64(c)))
            | (Expr::Literal(ScalarValue::Int64(c)), BinaryOp::Add, x) => (x, *c),
            (x, BinaryOp::Sub, Expr::Literal(ScalarValue::Int64(c))) => (x, c.checked_neg()?),
            _ => return None,
        };
        let Expr::Cast {
            expr,
            data_type: DataType::Int64,
        } = column
        else {
            return None;
        };
        let Expr::Column {
            id,
            qualifier,
            name,
            data_type,
        } = expr.as_ref()
        else {
            return None;
        };
        let (lo, hi) = match data_type {
            DataType::Int8 => (i64::from(i8::MIN), i64::from(i8::MAX)),
            DataType::Int16 => (i64::from(i16::MIN), i64::from(i16::MAX)),
            DataType::Int32 => (i64::from(i32::MIN), i64::from(i32::MAX)),
            _ => return None,
        };
        lo.checked_add(offset)?;
        hi.checked_add(offset)?;
        Some(Self {
            id: *id,
            qualifier: qualifier.clone(),
            name: name.clone(),
            source_type: data_type.clone(),
            offset,
        })
    }

    // None requests ordinary expression evaluation if the physical binding changed.
    // Some(None) is a SQL NULL subtotal.
    pub(super) fn evaluate(
        &self,
        batch: &RowVector,
        cache: &mut TableMap<usize, (i128, usize)>,
    ) -> Option<Option<i128>> {
        let index = batch
            .schema
            .resolve_column(self.id, self.qualifier.as_deref(), &self.name)?;
        let column = &batch.columns[index];
        if column.data_type() != self.source_type {
            return None;
        }
        let (sum, count) = *cache.entry(index).or_insert_with(|| {
            macro_rules! reduce {
                ($ty:ty) => {{
                    let input = column
                        .downcast::<$ty>()
                        .expect("checked signed source type");
                    let mut sum = 0i128;
                    let mut count = 0usize;
                    let mut add = |row| {
                        if let Some(v) = input.get(row) {
                            sum += i128::from(v.0);
                            count += 1;
                        }
                    };
                    match &batch.selection {
                        Some(mask) if !mask.is_all_selected() => mask.iter_selected().for_each(add),
                        _ => (0..batch.num_rows).for_each(&mut add),
                    }
                    (sum, count)
                }};
            }
            match self.source_type {
                DataType::Int8 => reduce!(Int8Type),
                DataType::Int16 => reduce!(Int16Type),
                DataType::Int32 => reduce!(Int32Type),
                _ => unreachable!("proven signed source type"),
            }
        });
        Some((count != 0).then(|| sum + i128::from(self.offset) * count as i128))
    }
}
