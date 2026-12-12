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

use goose_ir::DataType;
use goose_ir::hash::TableMap;
use goose_ir::properties::direct_slot;
use goose_vector::DictionaryVector;

use super::*;
use crate::operators::hash_agg::WideDecimal;

#[derive(Default)]
struct DecimalGroup {
    total: WideDecimal,
    extremum: i128,
    count: usize,
}

impl DecimalGroup {
    fn update(&mut self, func: WindowFunc, value: i128) {
        match func {
            WindowFunc::Min if self.count == 0 || value < self.extremum => self.extremum = value,
            WindowFunc::Max if self.count == 0 || value > self.extremum => self.extremum = value,
            WindowFunc::Sum | WindowFunc::Avg => self.total.add(value),
            _ => {}
        }
        self.count += 1;
    }

    fn finish(
        &self,
        func: WindowFunc,
        ty: &DataType,
        scale: i8,
    ) -> exn::Result<ScalarValue, ExecError> {
        if self.count == 0 {
            return Ok(ScalarValue::Null(ty.clone()));
        }
        if func == WindowFunc::Avg {
            return Ok(ScalarValue::Float64(
                self.total.coefficient() / (self.count as f64 * 10f64.powi(scale.into())),
            ));
        }
        let DataType::Decimal(precision, scale) = ty else {
            return Err(ExecError::internal("Invalid decimal window result type").into());
        };
        let coefficient = if func == WindowFunc::Sum {
            self.total.sum()?
        } else {
            self.extremum
        };
        if coefficient.unsigned_abs() >= 10u128.pow((*precision).into()) {
            return Err(ExecError::overflow("Window decimal SUM overflow").into());
        }
        Ok(ScalarValue::Decimal128(coefficient, *precision, *scale))
    }
}

// With no ordering every row is a peer. A whole-partition aggregate needs one
// result per key and one group index per row; the original payload stays in place.
pub(super) fn decimal_window(
    batches: &[RowVector],
    input: &Schema,
    expr: &WindowExpr,
    schema: &Schema,
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    if !expr.order_by.is_empty()
        || expr.frame.is_some()
        || expr.filter.is_some()
        || expr.partition_by.len() > 2
        || !matches!(
            expr.func,
            WindowFunc::Min | WindowFunc::Max | WindowFunc::Sum | WindowFunc::Avg
        )
    {
        return Ok(None);
    }
    let [arg] = expr.args.as_slice() else {
        return Ok(None);
    };
    let Some(value_slot) = direct_slot(arg, input) else {
        return Ok(None);
    };
    let DataType::Decimal(_, scale) = input.field(value_slot).data_type else {
        return Ok(None);
    };
    let Some(keys) = expr
        .partition_by
        .iter()
        .map(|key| {
            direct_slot(key, input)
                .filter(|&i| matches!(input.field(i).data_type, DataType::Int32 | DataType::Int64))
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let ty = expr.get_type();
    if schema.len() != input.len() + 1
        || schema.field(input.len()).data_type != ty
        || !(matches!(ty, DataType::Decimal(..)) && expr.func != WindowFunc::Avg
            || ty == DataType::Float64 && expr.func == WindowFunc::Avg)
    {
        return Ok(None);
    }

    let mut temporary =
        MemoryReservation::new(reservation.pool().cloned(), "WindowExec group state");
    let largest = batches.iter().map(|b| b.num_rows).max().unwrap_or_default();
    // Expanding dictionary values and keys may require fresh flat buffers.
    temporary.try_grow(largest.saturating_mul(48))?;
    let descriptors = batches.len().saturating_mul(256 + schema.len() * 16);
    reservation.try_grow(descriptors)?;
    let mut indices = Vec::with_capacity(batches.len());
    let mut states = vec![DecimalGroup::default()];
    let mut groups = TableMap::default();
    let mut capacity = 0;
    for batch in batches {
        check()?;
        let FlatVector::Decimal128 { values, nulls, .. } = batch.column(value_slot).to_flat()
        else {
            return Err(ExecError::internal("Invalid decimal window input").into());
        };
        if keys.is_empty() {
            for (i, &value) in values.iter().enumerate() {
                if nulls.as_ref().is_none_or(|b| b.is_set(i)) {
                    states[0].update(expr.func, value);
                }
            }
            continue;
        }
        reservation.try_grow(batch.num_rows.saturating_mul(8))?;
        let partition: Vec<_> = keys.iter().map(|&i| batch.column(i).to_flat()).collect();
        let mut gids = Vec::with_capacity(batch.num_rows);
        for row in 0..batch.num_rows {
            let mut key = [0i128; 2];
            for (slot, col) in key.iter_mut().zip(&partition) {
                *slot = if col.nulls().is_some_and(|b| !b.is_set(row)) {
                    i128::MIN
                } else {
                    match col {
                        FlatVector::Int32 { values, .. } => i128::from(values[row]),
                        FlatVector::Int64 { values, .. } => i128::from(values[row]),
                        _ => return Err(ExecError::internal("Invalid integer window key").into()),
                    }
                };
            }
            let gid = if let Some(&gid) = groups.get(&key) {
                gid
            } else {
                if groups.len() == capacity {
                    let next = capacity.max(4) * 2;
                    // Covers the old and growing hash tables, aggregate states,
                    // scalar finalization and the dictionary value buffer.
                    temporary.try_grow((next - capacity) * 384)?;
                    capacity = next;
                }
                let gid = groups.len() as u32;
                if gid != 0 {
                    states.push(DecimalGroup::default());
                }
                groups.insert(key, gid);
                gid
            };
            if nulls.as_ref().is_none_or(|b| b.is_set(row)) {
                states[gid as usize].update(expr.func, values[row]);
            }
            gids.push(gid);
        }
        indices.push(gids);
    }
    let results = states
        .iter()
        .map(|s| s.finish(expr.func, &ty, scale))
        .collect::<Result<Vec<_>, _>>()?;
    let dictionary = if keys.is_empty() {
        None
    } else {
        reservation.try_grow(results.len().saturating_mul(32))?;
        Some(Arc::new(
            Vector::from_scalars(&ty, &results).map_err(ExecError::from_vector)?,
        ))
    };
    let schema = Arc::new(schema.clone());
    let mut indices = indices.into_iter();
    let mut result = Vec::with_capacity(batches.len());
    for batch in batches {
        check()?;
        let vector = match &dictionary {
            Some(values) => Vector::Dictionary(DictionaryVector {
                indices: indices.next().expect("one group index per batch").into(),
                values: values.clone(),
                nulls: None,
            }),
            None => Vector::new_constant(results[0].clone(), batch.num_rows),
        };
        if batch.num_rows != 0 {
            let mut columns = batch.columns.clone();
            columns.push(Arc::new(vector));
            result.push(RowVector {
                schema: schema.clone(),
                columns,
                num_rows: batch.num_rows,
                selection: None,
            });
        }
    }
    Ok(Some(result))
}
