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

use std::sync::Arc;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableSet;
use goose_ir::variant::VariantRef;
use goose_vector::AlignedBuffer;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::expr_eval::eval_expr_with_active;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;

pub struct UnnestOp {
    outer_on: Option<Expr>,
    exprs: Vec<Expr>,
    fields: Vec<Field>,
    batch_size: usize,
    pool: Option<Arc<MemoryPool>>,
    pub metrics: Arc<OperatorMetrics>,
}

impl UnnestOp {
    pub fn new(
        outer_on: Option<Expr>,
        exprs: Vec<Expr>,
        fields: Vec<Field>,
        batch_size: usize,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        Self {
            outer_on,
            exprs,
            fields,
            batch_size: batch_size.max(1),
            pool,
            metrics: OperatorMetrics::new_arc(),
        }
    }

    pub fn process(
        &self,
        batch: RowVector,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let started = Instant::now();
        let active = batch.active_rows();
        self.metrics.add_rows_in(active as u64);
        self.metrics.add_batches_in(1);
        if active == 0 {
            return Ok(());
        }
        let mut inputs = MemoryReservation::new(self.pool.clone(), "UnnestExec inputs");
        let mut retained = TableSet::default();
        if self.pool.is_some() {
            batch.visit_allocations(|id, _| {
                retained.insert(id);
            });
        }
        let vectors = self
            .exprs
            .iter()
            .map(|expr| {
                let values = eval_expr_with_active(expr, &batch, batch.selection.as_ref())?;
                if !matches!(values.data_type(), DataType::Variant | DataType::Null) {
                    exn::bail!(ExecError::type_mismatch("UNNEST expects a VARIANT array"));
                }
                if self.pool.is_some() {
                    let mut bytes = 0usize;
                    values.visit_allocations(&mut |id, size| {
                        if retained.insert(id) {
                            bytes = bytes.saturating_add(size);
                        }
                    });
                    inputs.try_grow(bytes)?;
                }
                Ok(values)
            })
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        let mut schema = batch.schema.as_ref().clone();
        schema.fields.extend(self.fields.iter().cloned());
        let schema = Arc::new(schema);
        let mut charge = MemoryReservation::new(self.pool.clone(), "UnnestExec");
        let mut chunk = Chunk::new(vectors.len(), self.fields.len() > vectors.len());
        let mut arrays = Vec::with_capacity(vectors.len());
        let mut elements = Vec::with_capacity(vectors.len());
        let fixed = std::mem::size_of::<u32>().saturating_add(schema.len().saturating_mul(48));
        let condition = self
            .outer_on
            .as_ref()
            .filter(|on| !matches!(on, Expr::Literal(ScalarValue::Boolean(true))));
        let mut flush =
            |chunk: &mut Chunk, charge: &mut MemoryReservation, fallback: Option<usize>| {
                let out = if let Some(row) = fallback {
                    charge.try_grow(fixed)?;
                    let mut columns = batch.take(&[row as u32]).columns;
                    columns.extend(self.fields.iter().map(|f| {
                        Arc::new(Vector::new_constant(
                            ScalarValue::Null(f.data_type.clone()),
                            1,
                        ))
                    }));
                    RowVector::new(schema.clone(), columns).map_err(ExecError::from_vector)?
                } else {
                    let out = chunk.take(&batch, &schema)?;
                    if let Some(on) = condition {
                        let mask = eval_expr_with_active(on, &out, None)?;
                        let rows = (0..out.num_rows)
                            .filter(|i| mask.get_scalar(*i) == ScalarValue::Boolean(true))
                            .map(|i| i as u32)
                            .collect::<Vec<_>>();
                        if rows.len() == out.num_rows {
                            out
                        } else {
                            out.take(&rows)
                        }
                    } else {
                        out
                    }
                };
                let n = out.num_rows;
                if n > 0 {
                    self.metrics.add_rows_out(n as u64);
                    self.metrics.add_batches_out(1);
                    emit(out)?;
                }
                charge.clear();
                Ok::<_, exn::Exn<ExecError>>(n)
            };
        for row in 0..batch.num_rows {
            if batch
                .selection
                .as_ref()
                .is_some_and(|s| !s.is_selected(row))
            {
                continue;
            }
            arrays.clear();
            for vector in &vectors {
                arrays.push(match vector.variant_at(row) {
                    None | Some(VariantRef::JsonNull) => None,
                    Some(VariantRef::Array(array)) => Some(array),
                    Some(_) => exn::bail!(ExecError::type_mismatch(
                        "UNNEST encountered a non-array VARIANT"
                    )),
                });
            }
            let count = arrays.iter().flatten().map(|a| a.len()).max().unwrap_or(0);
            let mut matched = 0;
            for index in 0..count {
                elements.clear();
                elements.extend(arrays.iter().map(|a| a.as_ref().and_then(|a| a.get(index))));
                let encoded_bytes = elements.iter().flatten().fold(0usize, |n, value| {
                    n.saturating_add(value.encoded_size_upper_bound())
                });
                let arena_limit = u32::MAX as usize;
                if encoded_bytes > arena_limit {
                    exn::bail!(ExecError::overflow(
                        "UNNEST row exceeds the Variant arena limit"
                    ));
                }
                if chunk.encoded_bytes.saturating_add(encoded_bytes) > arena_limit {
                    matched += flush(&mut chunk, &mut charge, None)?;
                }
                // Allow for growing builder capacities, temporary encodings, and the final arena.
                let bytes = fixed.saturating_add(encoded_bytes.saturating_mul(4));
                if let Err(err) = charge.try_grow(bytes) {
                    if err.code != ErrorCode::MemoryLimitExceeded || chunk.rows.is_empty() {
                        return Err(err);
                    }
                    matched += flush(&mut chunk, &mut charge, None)?;
                    charge.try_grow(bytes)?;
                }
                chunk.rows.push(
                    u32::try_from(row)
                        .map_err(|_| ExecError::overflow("UNNEST row index overflow"))?,
                );
                chunk.encoded_bytes += encoded_bytes;
                if let Some(ordinals) = &mut chunk.ordinals {
                    ordinals.push((index + 1) as i64);
                }
                for (out, element) in chunk.columns.iter_mut().zip(&elements) {
                    match element {
                        Some(value) => out.append_variant(*value),
                        None => out.append_null(),
                    }
                }
                if chunk.rows.len() == self.batch_size {
                    matched += flush(&mut chunk, &mut charge, None)?;
                }
            }
            if condition.is_some() {
                if !chunk.rows.is_empty() {
                    matched += flush(&mut chunk, &mut charge, None)?;
                }
                if matched == 0 {
                    flush(&mut chunk, &mut charge, Some(row))?;
                }
            } else if self.outer_on.is_some() && count == 0 {
                if !chunk.rows.is_empty() {
                    flush(&mut chunk, &mut charge, None)?;
                }
                flush(&mut chunk, &mut charge, Some(row))?;
            }
        }
        if !chunk.rows.is_empty() {
            flush(&mut chunk, &mut charge, None)?;
        }
        self.metrics
            .add_wall_ns(started.elapsed().as_nanos() as u64);
        Ok(())
    }
}

struct Chunk {
    ordinals: Option<goose_vector::MutableBuffer<i64>>,
    rows: Vec<u32>,
    columns: Vec<VariantVectorBuilder>,
    encoded_bytes: usize,
}

impl Chunk {
    fn new(cols: usize, ordinality: bool) -> Self {
        Self {
            ordinals: ordinality.then(goose_vector::MutableBuffer::new),
            rows: Vec::new(),
            columns: (0..cols)
                .map(|_| VariantVectorBuilder::with_capacity(0))
                .collect(),
            encoded_bytes: 0,
        }
    }

    fn take(
        &mut self,
        input: &RowVector,
        schema: &Arc<Schema>,
    ) -> exn::Result<RowVector, ExecError> {
        // Share input payloads across each repeat of a row, including variable-length constants.
        let mut columns = Vec::with_capacity(schema.len());
        let mut constant_indices: Option<AlignedBuffer<u32>> = None;
        for values in &input.columns {
            let gathered = match values.as_ref() {
                Vector::Constant(c)
                    if matches!(c.value, ScalarValue::Variant(_) | ScalarValue::Utf8(_)) =>
                {
                    let indices = constant_indices
                        .get_or_insert_with(|| AlignedBuffer::from_slice(&self.rows))
                        .clone();
                    Vector::Dictionary(DictionaryVector {
                        indices,
                        values: values.clone(),
                        nulls: None,
                    })
                }
                _ => values.take_shared(&self.rows),
            };
            columns.push(Arc::new(gathered));
        }
        for builder in &mut self.columns {
            let finished =
                std::mem::replace(builder, VariantVectorBuilder::with_capacity(0)).finish();
            columns.push(Arc::new(Vector::Flat(finished)));
        }
        if let Some(ordinals) = &mut self.ordinals {
            columns.push(Arc::new(Vector::Flat(goose_vector::FlatVector::Int64 {
                values: std::mem::take(ordinals).freeze(),
                nulls: None,
            })));
        }
        let count = self.rows.len();
        self.rows = Vec::new();
        self.encoded_bytes = 0;
        RowVector::new_with_rows(schema.clone(), columns, count).map_err(ExecError::from_vector)
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::col_ref;
    use goose_ir::variant::parse_json;
    use goose_vector::Bitmap;
    use goose_vector::SelectivityVector;

    use super::*;

    #[test]
    fn unnest_flushes_on_budget_and_ignores_inactive_rows() {
        let tags = Field::new("tags", DataType::Variant, false);
        let schema = Arc::new(Schema::new(vec![tags.clone()]));
        let array = format!("[{}]", vec!["42"; 30].join(","));
        let values = Vector::from_scalars(
            &DataType::Variant,
            &[
                ScalarValue::Variant(parse_json(&array).unwrap()),
                ScalarValue::Variant(parse_json(r#""not an array""#).unwrap()),
            ],
        )
        .unwrap();
        let batch = RowVector::new_with_rows(schema, vec![Arc::new(values)], 2)
            .unwrap()
            .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                true, false,
            ])));
        let pool = MemoryPool::new(4096);
        let output = Field::new("tag", DataType::Variant, true);
        let op = UnnestOp::new(
            None,
            vec![col_ref(&tags)],
            vec![output],
            30,
            Some(pool.clone()),
        );
        let mut chunk_sizes = Vec::new();
        op.process(batch, |chunk| {
            assert!(pool.reserved_bytes() > 0);
            chunk_sizes.push(chunk.num_rows);
            let tags = chunk.column(1);
            assert!((0..chunk.num_rows).all(|row| matches!(
                tags.variant_at(row),
                Some(VariantRef::UInt(42) | VariantRef::Int(42))
            )));
            Ok(())
        })
        .unwrap();
        assert!(chunk_sizes.len() > 1, "{chunk_sizes:?}");
        assert_eq!(chunk_sizes.iter().sum::<usize>(), 30);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
