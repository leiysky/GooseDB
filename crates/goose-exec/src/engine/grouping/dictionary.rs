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

//! Encode a low-cardinality build payload once, then recover its SQL value after grouping.
use fastant::Instant;
use goose_ir::hash::TableMap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::StringBuffer;
use goose_vector::StringView;

use super::*;
use crate::planner::properties::join_input_slots;

// Price one pass over the build, then require reuse on both sides of the join.
const MIN_PROBE_ROWS_PER_BUILD_ROW: usize = 4;
const MIN_BUILD_ROWS_PER_LABEL: usize = 4;
const MIN_PROBE_ROWS_PER_LABEL: usize = 64;

pub(super) struct GroupDictionary {
    pub input_slot: usize,
    pub group_slot: usize,
    pub description: String,
    labels: Arc<Vector>,
    _reservation: MemoryReservation,
}

impl GroupDictionary {
    pub(super) fn decode(
        &mut self,
        batches: BatchStream,
        schema: &Schema,
        ctx: &ExecutionContext<'_>,
        metrics: &Arc<OperatorMetrics>,
    ) -> exn::Result<BatchStream, ExecError> {
        let schema = Arc::new(schema.clone());
        let start = Instant::now();
        // The encoding reservation stays live through recovery. The output buffer also
        // charges the shared label slabs once while it holds any resident decoded batches.
        let result = map_group_output(batches, ctx, metrics, |mut batch| {
            let FlatVector::UInt32 { values, nulls } = batch.columns[self.group_slot].to_flat()
            else {
                return Err(exn::Exn::new(ExecError::internal(
                    "invalid dictionary group ID type",
                )));
            };
            batch.columns[self.group_slot] = Arc::new(Vector::Dictionary(DictionaryVector {
                indices: values,
                values: self.labels.clone(),
                nulls,
            }));
            batch.schema = schema.clone();
            Ok(batch)
        })?;
        self.description
            .push_str(&format!(", decode us={}", start.elapsed().as_micros()));
        Ok(result)
    }
}

/// Use the same payload-lineage proof as deferred grouping. Every intermediate
/// step must pass the column through exactly once without consuming it as a key.
fn payload_route<'a>(
    steps: &'a [StreamStep],
    mut schema: &'a Schema,
    mut slot: usize,
) -> Option<Vec<usize>> {
    let mut slots = vec![slot];
    for step in steps {
        let lineage = through_unique_probes(std::slice::from_ref(step), schema)?;
        if lineage.protected.contains(&slot) {
            return None;
        }
        let mut outputs = lineage
            .columns
            .iter()
            .enumerate()
            .filter(|(_, origin)| **origin == Some(slot));
        let next = outputs.next()?.0;
        if outputs.next().is_some() {
            return None;
        }
        if matches!(step, StreamStep::Project { .. })
            && bare_column_index(&goose_ir::col_ref(schema.field(slot)), schema) != Some(slot)
        {
            return None;
        }
        schema = lineage.group_input;
        slot = next;
        slots.push(slot);
    }
    Some(slots)
}

struct EncodedColumn {
    codes: Vector,
    labels: Vector,
    reservation: MemoryReservation,
}

fn encode(
    column: &Vector,
    max_labels: usize,
    pool: Option<Arc<crate::MemoryPool>>,
) -> Option<EncodedColumn> {
    let Vector::Flat(FlatVector::Utf8 {
        views,
        buffers,
        nulls,
    }) = column
    else {
        return None;
    };
    if max_labels == 0 || !views.as_slice().iter().any(|v| !v.is_inline()) {
        return None;
    }
    // Budget the codes, borrowed-key map and representative rows before allocating.
    let mut reservation = MemoryReservation::new(pool, "HashAggBuildDictionary");
    let code_bytes = views.len().checked_mul(size_of::<u32>())?;
    // The map holds (&str, u32) plus a control byte. It rounds its bucket
    // count up to a power of two. The reverse list holds one &str per label.
    let buckets = max_labels
        .checked_add(2)?
        .checked_mul(8)?
        .div_ceil(7)
        .checked_next_power_of_two()?;
    let scratch = buckets
        .checked_mul(size_of::<(&str, u32)>() + 1)?
        .checked_add(max_labels.checked_mul(size_of::<&str>())?)?
        .checked_add(512)?;
    reservation
        .try_grow(code_bytes.checked_add(scratch)?)
        .ok()?;
    let mut map = TableMap::with_capacity_and_hasher(max_labels + 1, Default::default());
    let mut representatives = Vec::with_capacity(max_labels);
    let mut codes = MutableBuffer::<u32>::with_capacity(views.len());
    let mut bytes = 0usize;
    for (row, view) in views.as_slice().iter().enumerate() {
        if nulls.as_ref().is_some_and(|mask| !mask.is_set(row)) {
            codes.push(0);
            continue;
        }
        let label = view.as_str(buffers);
        let next = representatives.len();
        let id = match map.entry(label) {
            std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                if next == max_labels {
                    return None;
                }
                if !view.is_inline() {
                    bytes = bytes.checked_add(label.len())?;
                }
                representatives.push(label);
                *entry.insert(next as u32)
            }
        };
        codes.push(id);
    }
    if representatives.is_empty() {
        return None;
    }
    drop(map);
    // Copy only distinct strings. Recovery need not keep the join's build table alive.
    u32::try_from(bytes).ok()?; // One contiguous payload uses 32-bit view offsets.
    let n = representatives.len();
    reservation
        .try_grow(bytes.checked_add(n.checked_mul(20)?)?.checked_add(512)?)
        .ok()?;
    let mut label_views = MutableBuffer::<StringView>::with_capacity(n);
    let mut payload = Vec::with_capacity(bytes);
    for label in representatives {
        let value = label.as_bytes();
        let view = if value.len() <= StringView::INLINE_MAX {
            StringView::new_inline(value)
        } else {
            let view =
                StringView::try_new_out_of_line(value, 0, u32::try_from(payload.len()).ok()?)
                    .ok()?;
            payload.extend_from_slice(value);
            view
        };
        label_views.push(view);
    }
    reservation.shrink(scratch);
    Some(EncodedColumn {
        codes: Vector::Flat(FlatVector::UInt32 {
            values: codes.freeze(),
            nulls: nulls.clone(),
        }),
        labels: Vector::Flat(FlatVector::Utf8 {
            views: label_views.freeze(),
            buffers: Arc::new(vec![StringBuffer::from(payload)]),
            nulls: None,
        }),
        reservation,
    })
}

/// Estimate uses of the payload at its originating hash probe, before later joins.
fn probe_rows(
    mut plan: &PhysicalPlan,
    mut slot: usize,
    ctx: &ExecutionContext<'_>,
) -> Option<usize> {
    loop {
        match plan {
            PhysicalPlan::Project { input, exprs, .. } => {
                slot = bare_column_index(exprs.get(slot)?, &input.schema_ref())?;
                plan = input;
            }
            PhysicalPlan::HashJoin {
                left,
                join_type: JoinType::Inner,
                output_projection,
                ..
            } => {
                let (probe, build) =
                    join_input_slots(slot, left.schema_ref().len(), output_projection.as_ref());
                if build.is_some() {
                    return crate::planner::cardinality::estimated_filter_rows(left, ctx.catalog)
                        .map(|n| n as usize);
                }
                slot = probe?;
                plan = left;
            }
            _ => return None,
        }
    }
}

pub(super) fn prepare(
    steps: &mut [StreamStep],
    req: &GroupingRequest<'_, '_>,
    ctx: &ExecutionContext<'_>,
) -> Option<GroupDictionary> {
    if req.mode != HashAggMode::Single
        || !req.default_groups.is_empty()
        || ctx.worker_shard.is_some()
        || !req
            .schema
            .fields
            .iter()
            .take(req.group_exprs.len())
            .any(|f| f.data_type == DataType::Utf8)
        || !steps
            .iter()
            .any(|s| matches!(s, StreamStep::HashJoinProbe { .. }))
    {
        return None;
    }
    let input = req.input.schema();
    let mut referenced = HashSet::new();
    for expr in req.aggr_exprs.iter().chain(
        req.group_exprs
            .iter()
            .filter(|e| bare_column_index(e, &input).is_none()),
    ) {
        expr.referenced_keys_in(&input, &mut referenced);
    }
    for key in &referenced {
        input.index_of_key(key)?;
    }
    for step_idx in 0..steps.len() {
        let (prefix, suffix) = steps.split_at_mut(step_idx + 1);
        let Some(StreamStep::HashJoinProbe {
            table,
            residual_filter: None,
            probe_schema,
            output_schema,
            output_projection,
            ..
        }) = prefix.last_mut()
        else {
            continue;
        };
        if table.join_type != JoinType::Inner || table.unique_integer_key_col().is_none() {
            continue;
        }
        let build_rows = table.build_batch.num_rows;
        // A shared or cached build may still serve a consumer requiring the original SQL type.
        let Some(table) = Arc::get_mut(table) else {
            continue;
        };
        for join_slot in 0..output_schema.len() {
            if output_schema.field(join_slot).data_type != DataType::Utf8 {
                continue;
            }
            let Some(right) =
                join_input_slots(join_slot, probe_schema.len(), output_projection.as_ref()).1
            else {
                continue;
            };
            if output_projection
                .as_ref()
                .is_some_and(|(_, cols)| cols.iter().filter(|&&r| r == right).count() != 1)
            {
                continue;
            }
            let Some(route) = payload_route(suffix, output_schema, join_slot) else {
                continue;
            };
            let input_slot = *route.last()?;
            let field = input.field(input_slot);
            if referenced.contains(&field.key())
                || bare_column_index(&goose_ir::col_ref(field), &input) != Some(input_slot)
            {
                continue;
            }
            let mut uses = req
                .group_exprs
                .iter()
                .enumerate()
                .filter(|(_, e)| bare_column_index(e, &input) == Some(input_slot));
            let Some((group_slot, _)) = uses.next() else {
                continue;
            };
            if uses.next().is_some() {
                continue;
            }
            let Some(estimate) = probe_rows(req.input, input_slot, ctx) else {
                continue;
            };
            if build_rows == 0 || build_rows > estimate / MIN_PROBE_ROWS_PER_BUILD_ROW {
                continue;
            }
            let max_labels = (estimate / MIN_PROBE_ROWS_PER_LABEL)
                .min(build_rows / MIN_BUILD_ROWS_PER_LABEL)
                .min(u32::MAX as usize);
            let packed = if output_projection.is_some() {
                table.right_col_map.as_ref().map_or(right, |m| m[right])
            } else {
                right
            };
            let start = Instant::now();
            let Some(encoded) = encode(
                &table.build_batch.columns[packed],
                max_labels,
                ctx.memory_pool.clone(),
            ) else {
                continue;
            };
            table.build_batch.columns[packed] = Arc::new(encoded.codes);
            Arc::make_mut(&mut table.build_batch.schema).fields[packed].data_type =
                DataType::UInt32;
            Arc::make_mut(output_schema).fields[join_slot].data_type = DataType::UInt32;
            let mut field = output_schema.field(join_slot).clone();
            for (op, path) in suffix.iter_mut().zip(route.windows(2)) {
                let schema = match op {
                    StreamStep::HashJoinProbe {
                        probe_schema,
                        output_schema,
                        ..
                    } => {
                        probe_schema.fields[path[0]].data_type = DataType::UInt32;
                        output_schema
                    }
                    StreamStep::Project { op, .. } => {
                        op.exprs[path[1]] = goose_ir::col_ref(&field);
                        &mut op.output_schema
                    }
                    _ => unreachable!("verified payload path"),
                };
                let out = &mut Arc::make_mut(schema).fields[path[1]];
                out.data_type = DataType::UInt32;
                field = out.clone();
            }
            return Some(GroupDictionary {
                input_slot, group_slot,
                description: format!("dictionary group key={}, distinct={}, build rows={build_rows}, estimated probe rows={estimate}, encode us={}", field.name, encoded.labels.len(), start.elapsed().as_micros()),
                labels: Arc::new(encoded.labels), _reservation: encoded.reservation,
            });
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoded_batches_share_labels_and_preserve_values_through_disk_spill() {
        use goose_ir::Field;

        let long = ScalarValue::Utf8("z".repeat(8192));
        let text = [
            long,
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8(String::new()),
        ];
        let input = Vector::from_scalars(&DataType::Utf8, &text).unwrap();
        let codes = [
            ScalarValue::UInt32(0),
            ScalarValue::Null(DataType::UInt32),
            ScalarValue::UInt32(1),
        ];
        let schema = Schema::new(vec![
            Field::new("label", DataType::Utf8, true),
            Field::new("sum", DataType::Int64, false),
        ]);
        let mut id_schema = schema.clone();
        id_schema.fields[0].data_type = DataType::UInt32;
        let id_schema = Arc::new(id_schema);
        let config = crate::ExecutionConfig::default();
        let catalog = Default::default();
        let rows = 192;
        let mut first_charge = 0;
        for batches in [1, 2, 12] {
            let pool = crate::MemoryPool::new(64 << 10);
            let ctx = ExecutionContext::local(&config, &catalog)
                .with_memory_pool(pool.clone())
                .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(
                    std::env::temp_dir(),
                )));
            let metrics = OperatorMetrics::new_arc();
            let encoded = encode(&input, 2, Some(pool.clone())).unwrap();
            let mut dictionary = GroupDictionary {
                input_slot: 0,
                group_slot: 0,
                description: String::new(),
                labels: Arc::new(encoded.labels),
                _reservation: encoded.reservation,
            };
            let batch = |index: usize| {
                let ids: Vec<_> = codes.iter().cycle().take(rows).cloned().collect();
                let sums: Vec<_> = (index * rows..(index + 1) * rows)
                    .map(|i| ScalarValue::Int64(i as i64))
                    .collect();
                RowVector::new_with_rows(
                    id_schema.clone(),
                    vec![
                        Arc::new(Vector::from_scalars(&DataType::UInt32, &ids).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int64, &sums).unwrap()),
                    ],
                    rows,
                )
                .unwrap()
            };
            let stream = BatchStream::from_references((0..batches).map(batch).collect());
            let output = dictionary.decode(stream, &schema, &ctx, &metrics).unwrap();
            drop(dictionary);
            let charged = pool.reserved_bytes();
            if batches == 1 {
                first_charge = charged;
            } else if batches == 2 {
                // A second copy of the 8 KiB label alone would exceed this delta.
                assert!((first_charge + 1..first_charge + 8192).contains(&charged));
            }
            assert_eq!(metrics.snapshot().spilled_bytes > 0, batches == 12);
            let mut count = 0;
            while let Some(batch) = output.next_batch().unwrap() {
                assert_eq!(batch.schema.as_ref(), &schema);
                for i in batch.active_indices() {
                    assert_eq!(batch.columns[0].get_scalar(i), text[count % text.len()]);
                    assert_eq!(
                        batch.columns[1].get_scalar(i),
                        ScalarValue::Int64(count as i64)
                    );
                    count += 1;
                }
            }
            assert_eq!(count, rows * batches);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }

    #[test]
    fn preserves_nulls_and_full_string_equality_under_a_distinct_limit() {
        let labels = [
            "shared prefix alpha",
            "shared prefix beta",
            "",
            "shared prefix alpha",
        ];
        let mut rows: Vec<_> = labels
            .iter()
            .map(|s| ScalarValue::Utf8((*s).into()))
            .collect();
        rows.insert(1, ScalarValue::Null(DataType::Utf8));
        let input = Vector::from_scalars(&DataType::Utf8, &rows).unwrap();
        let pool = crate::MemoryPool::new(1 << 20);
        assert!(encode(&input, 2, Some(pool.clone())).is_none());
        assert_eq!(pool.reserved_bytes(), 0);
        let encoded = encode(&input, 3, Some(pool.clone())).unwrap();
        assert_eq!(encoded.labels.len(), 3);
        let FlatVector::UInt32 { values, nulls } = encoded.codes.to_flat() else {
            unreachable!()
        };
        let decoded = Vector::Dictionary(DictionaryVector {
            indices: values,
            nulls,
            values: Arc::new(encoded.labels),
        });
        for (i, value) in rows.into_iter().enumerate() {
            assert_eq!(decoded.get_scalar(i), value);
        }
        drop(encoded.reservation);
        assert_eq!(pool.reserved_bytes(), 0);
        let tight = crate::MemoryPool::new(1);
        assert!(encode(&input, 3, Some(tight.clone())).is_none());
        assert_eq!(tight.reserved_bytes(), 0);
        let inline =
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("tiny".into())]).unwrap();
        assert!(encode(&inline, 1, None).is_none());
    }
}
