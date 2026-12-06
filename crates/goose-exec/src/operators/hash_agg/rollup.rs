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

//! A strict prefix chain can merge the preceding level's distinct groups.
//! Carry partial states across every level and finalize a separate output row per group.
use goose_ir::hash::TableSet;
use goose_ir::Field;

use super::slot::finish_signed_sum;
use super::slot::signed_sum_from_parts;
use super::*;
use crate::config::ExecutionConfig;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::spill_buffer::charge_batch;
use crate::spill_buffer::SpillableBatchBuffer;

pub(crate) fn prefix_chain(sets: &[Vec<Expr>], n: usize) -> bool {
    let Some(first) = sets.first() else {
        return false;
    };
    if sets.len() < 2 || first.len() <= n || sets.iter().any(|s| s.len() != first.len()) {
        return false;
    }
    let positions: Vec<_> = (0..n)
        .filter(|&i| matches!(first[i], Expr::Column { .. }))
        .collect();
    if positions.is_empty() {
        return false;
    }
    // Different levels must remain distinguishable even when real keys are NULL.
    let tagged = (0..n).any(|i| {
        let mut seen = TableSet::default();
        sets.iter()
            .all(|s| matches!(&s[i],Expr::Literal(v) if !v.is_null() && seen.insert(v)))
    });
    let mut prev = positions.len() + 1;
    tagged
        && sets.iter().all(|s| {
            if s[n..] != first[n..] || !s[n..].iter().all(|e| matches!(e, Expr::Column { .. })) {
                return false;
            }
            let width = positions.iter().take_while(|&&i| s[i] == first[i]).count();
            let ok = width < prev
                && positions[width..]
                    .iter()
                    .all(|&i| matches!(&s[i],Expr::Literal(v) if v.is_null()))
                && (0..n).all(|i| positions.contains(&i) || matches!(s[i], Expr::Literal(_)));
            prev = width;
            ok
        })
}
/// Prepare the swaps once for all batches at the finest level. The suffix of
/// `order` contains exactly the input columns not yet used by the projection.
fn permutation_swaps(indices: &[usize], width: usize) -> Option<Vec<(usize, usize)>> {
    if indices.len() != width {
        return None;
    }
    let mut order: Vec<_> = (0..width).collect();
    let mut swaps = Vec::new();
    for (target, source) in indices.iter().enumerate() {
        let from = target + order[target..].iter().position(|i| i == source)?;
        if from != target {
            order.swap(target, from);
            swaps.push((target, from));
        }
    }
    Some(swaps)
}

#[expect(
    clippy::too_many_arguments,
    reason = "The executor consumes the grouping operator inputs and driver configuration"
)]
pub(crate) fn execute(
    mut batches: Vec<(RowVector, MemoryReservation)>,
    mut input: Schema,
    sets: &[Vec<Expr>],
    groups: &[Expr],
    args: &[Expr],
    schema: &Schema,
    defaults: &[Vec<ScalarValue>],
    partial_result_types: Option<&[DataType]>,
    level0_grouped: bool,
    config: &ExecutionConfig,
    shard: Option<(usize, usize)>,
    pool: Option<&Arc<MemoryPool>>,
    spill_runtime: Option<&Arc<dyn goose_vector::SpillRuntime>>,
    output: &mut SpillableBatchBuffer,
) -> exn::Result<(), ExecError> {
    let n = groups.len();
    if !prefix_chain(sets, n)
        || partial_result_types.map_or(schema.len() != n + args.len(), |ts| {
            ts.len() != args.len() || schema.len() != sets[0].len()
        })
    {
        return Err(exn::Exn::new(ExecError::invalid_sql(
            "Invalid prefix rollup layout",
        )));
    }
    let state_fields = sets[0][n..]
        .iter()
        .map(|e| e.to_field(&input))
        .collect::<Result<Vec<_>, _>>()
        .map_err(ExecError::from)?;
    let metrics = OperatorMetrics::new_arc();
    let charge_partial = |batch: RowVector| {
        let charge = charge_batch(&batch, pool.cloned(), "CascadingRollupPartial", None)?;
        Ok::<_, exn::Exn<ExecError>>((batch, charge))
    };
    for (level_idx, set) in sets.iter().enumerate() {
        let keys: Vec<_> = set[..n]
            .iter()
            .filter(|e| matches!(e, Expr::Column { .. }))
            .cloned()
            .collect();
        let key_fields = keys
            .iter()
            .map(|e| e.to_field(&input))
            .collect::<Result<Vec<Field>, _>>()
            .map_err(ExecError::from)?;
        let key_count = keys.len();
        let mut partial_fields = key_fields.clone();
        partial_fields.extend(state_fields.clone());
        let partial_schema = Arc::new(Schema::new(partial_fields));
        let mut output_fields = key_fields;
        if let Some(types) = partial_result_types {
            output_fields.extend(
                types
                    .iter()
                    .zip(args)
                    .map(|(t, a)| Field::new(a.output_name(), t.clone(), true)),
            );
        } else {
            output_fields.extend_from_slice(&schema.fields[n..]);
        }
        let mut agg = HashAggExec::new(
            keys.clone(),
            args,
            &partial_schema,
            HashAggMode::Final,
            Arc::new(Schema::new(output_fields)),
            config.aggregate_partitions(),
            metrics.clone(),
        )?
        .with_memory_pool(pool);
        let specs = agg.agg_specs.clone();
        let rows = batches.iter().map(|(batch, _)| batch.active_rows()).sum();
        if rows == 0 {
            if partial_result_types.is_some() || shard.is_some_and(|(id, _)| id != 0) {
                return Ok(());
            }
            for default in defaults {
                let mut cols = default
                    .iter()
                    .cloned()
                    .map(|v| Arc::new(Vector::new_constant(v, 1)))
                    .collect::<Vec<_>>();
                for spec in specs.iter() {
                    cols.push(Arc::new(Vector::new_constant(
                        AggSlot::new(spec).finalize(&spec.output_type)?,
                        1,
                    )));
                }
                output.push(
                    RowVector::new_with_rows(Arc::new(schema.clone()), cols, 1)
                        .map_err(ExecError::from_vector)?,
                )?;
            }
            return Ok(());
        }
        let indices = keys
            .iter()
            .chain(&set[n..])
            .map(|e| {
                let Expr::Column {
                    id,
                    name,
                    qualifier,
                    ..
                } = e
                else {
                    return Err(ExecError::invalid_sql("Invalid rollup state expression"));
                };
                input
                    .resolve_column(*id, qualifier.as_deref(), name)
                    .ok_or_else(|| ExecError::internal(format!("Missing rollup input {name}")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let count = config.num_drivers.max(1).min(batches.len());
        if level_idx == 0 && level0_grouped {
            // Input batches were already finalized by an upstream HashAgg on the exact same
            // finest-level keys, so every Level-0 key is unique across all batches. Project
            // directly without a redundant full hash-table rebuild and merge.
            let swaps = permutation_swaps(&indices, input.len());
            batches = run_partition_merge_tasks(batches, count, |(mut b, charge)| {
                if b.active_rows() == 0 {
                    return Ok(vec![]);
                }
                // Reordering handles in their original Vec preserves both its private
                // capacity and every backing allocation registered with the input pool.
                let same_pool = charge.pool().map(Arc::as_ptr) == pool.map(Arc::as_ptr);
                if let Some(swaps) = swaps
                    .as_ref()
                    .filter(|_| b.selection.is_none() && same_pool)
                {
                    for &(a, b_col) in swaps {
                        b.columns.swap(a, b_col);
                    }
                    let projected =
                        RowVector::new_with_rows(partial_schema.clone(), b.columns, b.num_rows)
                            .map_err(ExecError::from_vector)?;
                    return Ok(vec![(projected, charge)]);
                }
                let b = if b.selection.is_some() {
                    b.compact()
                } else {
                    b
                };
                let projected = RowVector::new_with_rows(
                    partial_schema.clone(),
                    indices.iter().map(|&i| b.column(i).clone()).collect(),
                    b.num_rows,
                )
                .map_err(ExecError::from_vector)?;
                Ok(vec![charge_partial(projected)?])
            })?;
        } else {
            agg.enable_shared_partitions(
                &partial_schema,
                config.num_drivers,
                config.memory_limit_bytes,
                false,
            );
            agg.size_rollup_partitions(rows, count);
            let tasks = (0..count).collect::<Vec<_>>();
            let states = run_partition_merge_tasks(tasks, count, |d| {
                let mut state = agg.new_driver_state();
                let mut charge = MemoryReservation::new(pool.cloned(), "CascadingRollupState");
                for (b, _) in batches.iter().skip(d).step_by(count) {
                    let mut projected = RowVector::new_with_rows(
                        partial_schema.clone(),
                        indices.iter().map(|&i| b.column(i).clone()).collect(),
                        b.num_rows,
                    )
                    .map_err(ExecError::from_vector)?;
                    projected.selection = b.selection.clone();
                    agg.ingest_driver_batch(&mut state, &projected, Some(&mut charge))?;
                    state.charge_to(&mut charge)?;
                }
                Ok(vec![(state, charge)])
            })?;
            // Ingestion used Final to merge state columns. Both the next level and
            // this level's output consume the combined states without evaluating raw arguments.
            agg.mode = HashAggMode::Partial;
            agg.output_schema = partial_schema.clone();
            drop(batches);
            let batch_size = config.batch_size.max(1);
            let spill = spill_runtime
                .filter(|_| agg.memory_limit().is_some() && agg.can_spill() && count > 1);
            if let Some(runtime) = spill {
                let coord = spill::AggSpillCoordinator::new(
                    Arc::new(agg),
                    runtime.clone(),
                    batch_size,
                    pool.map(Arc::as_ref),
                    count,
                );
                let stream = coord.finalize(states, None, pool.cloned(), None, None)?;
                batches = Vec::new();
                while let Some(pair) =
                    stream.next_charged_batch(pool.cloned(), "CascadingRollupPartial")?
                {
                    batches.push(pair);
                }
            } else {
                let (states, charges): (Vec<_>, Vec<_>) = states.into_iter().unzip();
                let partials = agg.finalize_parallel(states, count, batch_size)?;
                drop(charges);
                batches = partials
                    .into_iter()
                    .map(charge_partial)
                    .collect::<Result<_, _>>()?;
            }
        }
        let widths = specs
            .iter()
            .map(|s| s.partial_fields(0).len())
            .collect::<Vec<_>>();
        let emit = |b: &RowVector| -> exn::Result<RowVector, ExecError> {
            let mut next = 0;
            let mut cols = Vec::with_capacity(schema.len());
            for e in &set[..n] {
                cols.push(match e {
                    Expr::Column { .. } => {
                        next += 1;
                        b.column(next - 1).clone()
                    }
                    Expr::Literal(v) => Arc::new(Vector::new_constant(v.clone(), b.num_rows)),
                    _ => unreachable!(),
                });
            }
            if partial_result_types.is_some() {
                cols.extend_from_slice(&b.columns[key_count..]);
                return RowVector::new_with_rows(Arc::new(schema.clone()), cols, b.num_rows)
                    .map_err(ExecError::from_vector);
            }
            let mut offset = key_count;
            for (spec, &width) in specs.iter().zip(&widths) {
                cols.push(final_column(spec, &b.columns[offset..offset + width])?);
                offset += width;
            }
            RowVector::new_with_rows(Arc::new(schema.clone()), cols, b.num_rows)
                .map_err(ExecError::from_vector)
        };
        for window in batches.chunks(count) {
            let emitted =
                run_partition_merge_tasks(window.iter().collect(), count, |(batch, _)| {
                    Ok(vec![emit(batch)?])
                })?;
            output.extend(emitted)?;
        }
        input = (*partial_schema).clone();
    }
    Ok(())
}

pub(super) fn final_column(
    spec: &AggSpec,
    states: &[Arc<Vector>],
) -> exn::Result<Arc<Vector>, ExecError> {
    if spec.func.uses_moments() {
        let [state] = states else {
            exn::bail!(ExecError::invalid_sql("Invalid rollup moments state"));
        };
        let FlatVector::Binary {
            views,
            buffers,
            nulls,
        } = state.to_flat()
        else {
            exn::bail!(ExecError::invalid_sql("Invalid rollup moments state"));
        };
        if nulls.as_ref().is_some_and(|mask| !mask.all_set()) {
            exn::bail!(ExecError::invalid_sql("Invalid rollup moments state"));
        }
        let mut values = MutableBuffer::with_capacity(views.len());
        let mut valid = MutableBitmap::with_capacity(views.len());
        for view in views.iter() {
            let value =
                super::moments::Moments::decode(view.0.as_bytes(&buffers))?.finish(spec.func);
            valid.push(value.is_some());
            values.push(value.unwrap_or_default());
        }
        return Ok(Arc::new(Vector::Flat(FlatVector::Float64 {
            values: values.freeze(),
            nulls: Some(valid.freeze()),
        })));
    }
    if spec.has_signed_sum_state() {
        let [low, high] = states else {
            exn::bail!(ExecError::invalid_sql("Invalid signed SUM partial state"));
        };
        let (
            FlatVector::Int64 { values: low, nulls },
            FlatVector::Int64 {
                values: high,
                nulls: hi_valid,
            },
        ) = (low.to_flat(), high.to_flat())
        else {
            exn::bail!(ExecError::invalid_sql("Invalid signed SUM partial state"));
        };
        if low.len() != high.len() {
            exn::bail!(ExecError::invalid_sql(
                "Unequal signed SUM state column lengths"
            ));
        }
        let mut values = MutableBuffer::with_capacity(low.len());
        for (row, (&l, &h)) in low.as_slice().iter().zip(high.as_slice()).enumerate() {
            let valid = nulls.as_ref().is_none_or(|mask| mask.is_set(row));
            if valid != hi_valid.as_ref().is_none_or(|mask| mask.is_set(row)) {
                exn::bail!(ExecError::invalid_sql(
                    "Inconsistent signed SUM partial validity"
                ));
            }
            values.push(if valid {
                finish_signed_sum(signed_sum_from_parts(l, h))?
            } else {
                0
            });
        }
        return Ok(Arc::new(Vector::Flat(FlatVector::Int64 {
            values: values.freeze(),
            nulls,
        })));
    }
    if states.len() == 1 {
        return Ok(states[0].clone());
    }
    let columns = states.iter().map(|s| s.to_flat()).collect::<Vec<_>>();
    let n = states[0].len();
    let (count, low, high) = match columns.as_slice() {
        [FlatVector::Int64 { values: c, .. }, FlatVector::Decimal128 { values: l, .. }, FlatVector::Decimal128 { values: h, .. }]
        | [FlatVector::Decimal128 { values: l, .. }, FlatVector::Decimal128 { values: h, .. }, FlatVector::Int64 { values: c, .. }] => {
            (c, Some(l), Some(h))
        }
        [FlatVector::Float64 { .. }, FlatVector::Int64 { values: c, .. }]
        | [FlatVector::Int64 { values: c, .. }, FlatVector::Float64 { .. }, FlatVector::Float64 { .. }] => {
            (c, None, None)
        }
        _ => {
            return Err(exn::Exn::new(ExecError::invalid_sql(
                "Invalid rollup aggregate state",
            )));
        }
    };
    let threshold = if spec.func == AggFunc::StddevSamp {
        2
    } else {
        1
    };
    let nulls = if count.as_slice().iter().any(|&c| c < threshold) {
        let mut bm = MutableBitmap::with_capacity(n);
        for &c in count.as_slice() {
            bm.push(c >= threshold);
        }
        Some(bm.freeze())
    } else {
        None
    };
    if let (Some(low), Some(high)) = (low, high) {
        if spec.func == AggFunc::Sum {
            let DataType::Decimal(precision, scale) = spec.output_type else {
                return Err(exn::Exn::new(ExecError::type_mismatch(
                    "Invalid decimal sum type",
                )));
            };
            let mut values = MutableBuffer::with_capacity(n);
            for (&l, &h) in low.as_slice().iter().zip(high.as_slice()) {
                values.push(numeric::WideDecimal::from_parts(l, h).sum()?);
            }
            return Ok(Arc::new(Vector::Flat(FlatVector::Decimal128 {
                values: values.freeze(),
                precision,
                scale,
                nulls,
            })));
        }
    }
    let mut values = MutableBuffer::with_capacity(n);
    match columns.as_slice() {
        [FlatVector::Decimal128 {
            values: l, scale, ..
        }, FlatVector::Decimal128 { values: h, .. }, _] => {
            for i in 0..n {
                values.push(
                    DecimalAverage {
                        total: numeric::WideDecimal::from_parts(l[i], h[i]),
                        count: count[i] as u64,
                        scale: *scale,
                    }
                    .value()
                    .unwrap_or_default(),
                );
            }
        }
        [FlatVector::Float64 { values: s, .. }, _] => {
            for i in 0..n {
                values.push(if count[i] > 0 {
                    s[i] / count[i] as f64
                } else {
                    0.0
                });
            }
        }
        [_, _, FlatVector::Float64 { values: m2, .. }] => {
            for i in 0..n {
                values.push(if count[i] >= 2 {
                    super::numeric::nonnegative_variance(m2[i] / (count[i] - 1) as f64).sqrt()
                } else {
                    0.0
                });
            }
        }
        _ => {
            return Err(exn::Exn::new(ExecError::invalid_sql(
                "Unsupported rollup aggregate state",
            )));
        }
    }
    Ok(Arc::new(Vector::Flat(FlatVector::Float64 {
        values: values.freeze(),
        nulls,
    })))
}

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::lit;

    use super::*;
    #[test]
    fn cascade_requires_distinct_tags_and_nested_prefixes() {
        let null = lit(ScalarValue::Null(DataType::Int64));
        let mut sets = vec![
            vec![col("a"), col("b"), lit(0i64), col("v")],
            vec![col("a"), null.clone(), lit(1i64), col("v")],
            vec![null.clone(), null.clone(), lit(3i64), col("v")],
        ];
        assert!(prefix_chain(&sets, 3));
        sets[2][2] = lit(1i64);
        assert!(!prefix_chain(&sets, 3));
        sets[2][2] = lit(3i64);
        sets[2][1] = col("b");
        assert!(!prefix_chain(&sets, 3));
    }

    #[test]
    fn finalizes_unique_centered_moments_and_rejects_invalid_states() {
        use super::super::moments::Moments;

        let expr = Expr::Aggregate {
            func: AggFunc::StddevSampCentered,
            args: vec![col("v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Float64,
        };
        let schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let spec = AggSpec::from_expr(&expr, &schema).unwrap();
        let mut moments = Moments::default();
        let mut states = vec![ScalarValue::Binary(moments.encode())];
        for v in [(1_i64 << 54) + 1, (1_i64 << 54) + 3] {
            let v = ScalarValue::Int64(v);
            assert!(moments.add_values(&v, &v));
            states.push(ScalarValue::Binary(moments.encode()));
        }
        let finish = |states: &[ScalarValue]| {
            final_column(
                &spec,
                &[Arc::new(
                    Vector::from_scalars(&DataType::Binary, states).unwrap(),
                )],
            )
        };
        let result = finish(&states).unwrap();
        assert_eq!(result.get_scalar(0), ScalarValue::Null(DataType::Float64));
        assert_eq!(result.get_scalar(1), ScalarValue::Null(DataType::Float64));
        assert_eq!(result.get_scalar(2), ScalarValue::Float64(2.0_f64.sqrt()));
        assert!(finish(&[ScalarValue::Null(DataType::Binary)]).is_err());
        assert!(finish(&[ScalarValue::Binary(vec![0; 47])]).is_err());
    }

    #[test]
    fn finalizes_signed_sum_from_two_state_columns() {
        let schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let spec = AggSpec::from_expr(&goose_ir::sum(col("v")), &schema).unwrap();
        let vector = |values: &[ScalarValue]| {
            Arc::new(Vector::from_scalars(&DataType::Int64, values).unwrap())
        };
        let null = ScalarValue::Null(DataType::Int64);
        let result = final_column(
            &spec,
            &[
                vector(&[ScalarValue::Int64(i64::MIN), null.clone()]),
                vector(&[ScalarValue::Int64(-1), null.clone()]),
            ],
        )
        .unwrap();
        assert_eq!(result.get_scalar(0), ScalarValue::Int64(i64::MIN));
        assert_eq!(result.get_scalar(1), null);

        let overflow = final_column(
            &spec,
            &[
                vector(&[ScalarValue::Int64(i64::MIN)]),
                vector(&[ScalarValue::Int64(0)]),
            ],
        )
        .unwrap_err();
        assert_eq!(overflow.code, goose_ir::ErrorCode::Overflow);
    }

    #[test]
    fn finest_level_reuses_only_an_exact_column_permutation() {
        let mut columns = [0, 1, 2, 3];
        let desired = [2, 0, 3, 1];
        for (a, b) in permutation_swaps(&desired, columns.len()).unwrap() {
            columns.swap(a, b);
        }
        assert_eq!(columns, desired);
        assert_eq!(permutation_swaps(&[0, 1, 2], 3), Some(vec![]));
        assert_eq!(permutation_swaps(&[1, 0], 3), None);
        assert_eq!(permutation_swaps(&[0, 2, 2], 3), None);
        assert_eq!(permutation_swaps(&[3, 0, 1], 3), None);
    }

    #[test]
    fn level0_grouped_matches_ungrouped_prefix_rollup() {
        use std::collections::BTreeMap;

        use goose_ir::sum;
        use goose_vector::SelectivityVector;

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Int32, true),
            Field::new("v", DataType::Int64, true),
            Field::new("sum_hi", DataType::Int64, true),
        ]));
        let out_schema = Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Int32, true),
            Field::new("gid", DataType::Int64, false),
            Field::new("sum_v", DataType::Int64, true),
        ]);

        let make_batch = |rows: &[(&str, Option<i32>, i64)], active: Option<&[bool]>| {
            let a = Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &rows
                        .iter()
                        .map(|(s, _, _)| {
                            if s.is_empty() {
                                ScalarValue::Null(DataType::Utf8)
                            } else {
                                ScalarValue::Utf8((*s).into())
                            }
                        })
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            );
            let b = Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &rows
                        .iter()
                        .map(|(_, x, _)| {
                            x.map_or(ScalarValue::Null(DataType::Int32), ScalarValue::Int32)
                        })
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            );
            let v = Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &rows
                        .iter()
                        .map(|(_, _, x)| ScalarValue::Int64(*x))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            );
            let hi = Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &rows
                        .iter()
                        .map(|(_, _, x)| ScalarValue::Int64(*x >> 63))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            );
            let mut rv = RowVector::new(input_schema.clone(), vec![a, b, v, hi]).unwrap();
            if let Some(mask) = active {
                rv.selection = Some(SelectivityVector::from_bitmap(Bitmap::from_bools(mask)));
            }
            rv
        };

        // Distinct finest-level (a, b) keys across two batches (one with a selection vector).
        let batches = vec![
            make_batch(
                &[
                    ("alpha_long_category", Some(1), 10),
                    ("alpha_long_category", Some(2), 20),
                    ("skipped_filtered_row", Some(9), 999),
                    ("", Some(1), 5),
                ],
                Some(&[true, true, false, true]),
            ),
            make_batch(
                &[
                    ("beta_long_category", Some(1), -30),
                    ("beta_long_category", None, 40),
                    ("", None, 7),
                ],
                None,
            ),
        ];

        let sets = vec![
            vec![col("a"), col("b"), lit(0i64), col("v"), col("sum_hi")],
            vec![
                col("a"),
                lit(ScalarValue::Null(DataType::Int32)),
                lit(1i64),
                col("v"),
                col("sum_hi"),
            ],
            vec![
                lit(ScalarValue::Null(DataType::Utf8)),
                lit(ScalarValue::Null(DataType::Int32)),
                lit(3i64),
                col("v"),
                col("sum_hi"),
            ],
        ];
        let groups = vec![col("a"), col("b"), col("gid")];
        let args = vec![sum(col("v"))];
        let cfg = ExecutionConfig::default().with_num_drivers(2);

        let collect = |bs: Vec<RowVector>| -> BTreeMap<String, i64> {
            let mut map = BTreeMap::new();
            for b in bs {
                for r in 0..b.num_rows {
                    let key = format!(
                        "{:?}|{:?}|{:?}",
                        b.column(0).get_scalar(r),
                        b.column(1).get_scalar(r),
                        b.column(2).get_scalar(r)
                    );
                    let ScalarValue::Int64(val) = b.column(3).get_scalar(r) else {
                        panic!("expected Int64 sum");
                    };
                    assert!(map.insert(key, val).is_none());
                }
            }
            map
        };

        let run = |rows: Vec<RowVector>, grouped, pool: Option<&Arc<MemoryPool>>| {
            let mut buffer = SpillableBatchBuffer::new(
                pool.cloned(),
                None,
                OperatorMetrics::new_arc(),
                "RollupOutput",
            );
            let batches = rows
                .into_iter()
                .map(|batch| {
                    let charge = charge_batch(&batch, pool.cloned(), "RollupInput", None)?;
                    Ok((batch, charge))
                })
                .collect::<exn::Result<Vec<_>, ExecError>>()?;
            execute(
                batches,
                (*input_schema).clone(),
                &sets,
                &groups,
                &args,
                &out_schema,
                &[],
                None,
                grouped,
                &cfg,
                None,
                pool,
                None,
                &mut buffer,
            )?;
            buffer.finish()?.into_batches()
        };
        let ungrouped = collect(run(batches.clone(), false, None).unwrap());
        let pool = MemoryPool::unbounded();
        let grouped = collect(run(batches.clone(), true, Some(&pool)).unwrap());
        assert!(pool.peak_bytes() > 0);
        assert_eq!(pool.reserved_bytes(), 0);
        // The input fits exactly. The first driver's live grouping state needs more.
        let input_charges = batches
            .iter()
            .map(|b| charge_batch(b, Some(pool.clone()), "RollupInput", None).unwrap())
            .collect::<Vec<_>>();
        let limited = MemoryPool::new(pool.reserved_bytes());
        drop(input_charges);
        let err = run(batches, false, Some(&limited)).unwrap_err();
        assert!(
            err.message.contains("CascadingRollupState")
                || err.message.contains("HashAggRowIndices"),
            "{err}"
        );
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert_eq!(limited.reserved_bytes(), 0);
        assert_eq!(grouped, ungrouped);
        assert_eq!(grouped.len(), 10); // 6 level-0 + 3 level-1 + 1 grand total
    }
}
