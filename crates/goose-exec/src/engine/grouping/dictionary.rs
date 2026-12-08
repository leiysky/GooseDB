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
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringBuffer;
use goose_vector::StringView;

use super::*;
use crate::planner::properties::join_input_slots;

// Price one pass over the build, then require reuse on both sides of the join.
const MIN_PROBE_ROWS_PER_BUILD_ROW: usize = 4;
const MIN_INLINE_PROBE_ROWS_PER_BUILD_ROW: usize = 8;
const MIN_BUILD_ROWS_PER_LABEL: usize = 4;
const SMALL_BUILD_LABEL_CAP: usize = 4096;
const MIN_PROBE_ROWS_PER_LABEL: usize = 64;
// Packed keys already encode strings of 3 bytes or fewer directly without a dictionary.
const PACKED_INLINE_STR_MAX: u32 = 3;

pub(super) struct GroupDictionary {
    pub input_slot: usize,
    pub group_slot: usize,
    pub code_type: DataType,
    pub description: String,
    labels: Arc<Vector>,
    _reservation: MemoryReservation,
}

fn widen_indices(
    column: &Vector,
) -> exn::Result<
    (
        goose_vector::AlignedBuffer<u32>,
        Option<goose_vector::Bitmap>,
    ),
    ExecError,
> {
    match column.to_flat() {
        FlatVector::UInt8 { values, nulls } => {
            let mut out = MutableBuffer::<u32>::with_capacity(values.len());
            for &v in values.as_slice() {
                out.push(u32::from(v));
            }
            Ok((out.freeze(), nulls))
        }
        FlatVector::UInt16 { values, nulls } => {
            let mut out = MutableBuffer::<u32>::with_capacity(values.len());
            for &v in values.as_slice() {
                out.push(u32::from(v));
            }
            Ok((out.freeze(), nulls))
        }
        FlatVector::UInt32 { values, nulls } => Ok((values, nulls)),
        _ => Err(exn::Exn::new(ExecError::internal(
            "invalid dictionary group ID type",
        ))),
    }
}

pub(super) fn decode_all(
    dictionaries: &mut [GroupDictionary],
    batches: BatchStream,
    schema: &Schema,
    ctx: &ExecutionContext<'_>,
    metrics: &Arc<OperatorMetrics>,
) -> exn::Result<BatchStream, ExecError> {
    let schema = Arc::new(schema.clone());
    let start = Instant::now();
    // Encoding reservations stay live through recovery. The output buffer also
    // charges shared label slabs once while it holds any resident decoded batches.
    let decode_batch = |mut batch: RowVector| -> exn::Result<RowVector, ExecError> {
        for dict in dictionaries.iter() {
            let (values, nulls) = widen_indices(&batch.columns[dict.group_slot])?;
            if dict.labels.len() > SMALL_BUILD_LABEL_CAP {
                // Materialize high-cardinality dictionaries per output batch so downstream
                // retaining operators (e.g. WindowExec / CascadingRollupExec) do not retain
                // or repeatedly charge the full label slab on every small partition batch.
                let mut gathered = match dict.labels.as_ref() {
                    Vector::Flat(flat) => flat.take(values.as_slice()),
                    other => other.to_flat().take(values.as_slice()),
                };
                if nulls.is_some() {
                    gathered = gathered.with_validity(nulls);
                }
                batch.columns[dict.group_slot] = Arc::new(Vector::Flat(gathered));
            } else {
                batch.columns[dict.group_slot] = Arc::new(Vector::Dictionary(DictionaryVector {
                    indices: values,
                    values: dict.labels.clone(),
                    nulls,
                }));
            }
        }
        batch.schema = schema.clone();
        Ok(batch)
    };
    let workers = crate::pool::MorselThreadPool::effective_workers(
        batches.num_rows(),
        16,
        ctx.config.num_drivers,
    )
    .min(batches.num_batches());
    let result = if workers > 1
        && !batches.has_disk_segments()
        && batches.num_rows() >= 16_384
        && dictionaries
            .iter()
            .any(|d| d.labels.len() > SMALL_BUILD_LABEL_CAP)
    {
        let ranges = batches.into_ordered_ranges(workers);
        let decoded = crate::pool::MorselThreadPool::global()
            .map(ranges.len(), workers, |idx| {
                let mut out = SpillableBatchBuffer::new(
                    ctx.memory_pool.clone(),
                    ctx.spill_runtime.clone(),
                    metrics.clone(),
                    "HashAggRecoveredOutput",
                )
                .split_budget(workers);
                while let Some(batch) = ranges[idx].next_batch()? {
                    ctx.check_cancelled()?;
                    out.push(decode_batch(batch)?)?;
                }
                out.finish()
            })
            .into_iter()
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        BatchStream::concat(decoded)
    } else {
        map_group_output(batches, ctx, metrics, decode_batch)?
    };
    let decode_us = start.elapsed().as_micros();
    if let Some(last) = dictionaries.last_mut() {
        last.description
            .push_str(&format!(", decode us={decode_us}"));
    }
    Ok(result)
}

/// Use the same structural payload-lineage check as deferred grouping. Every intermediate
/// step must pass the column through exactly once without consuming it as a key.
/// Returns `(route_slots, suffix_join_indices)` where each suffix join must be verified
/// unique before rewriting the payload column.
fn payload_route<'a>(
    steps: &'a [StreamStep],
    mut schema: &'a Schema,
    mut slot: usize,
) -> Option<(Vec<usize>, Vec<usize>)> {
    let mut slots = vec![slot];
    let mut suffix_joins = Vec::new();
    for (step_idx, step) in steps.iter().enumerate() {
        let lineage = through_single_int_probes(std::slice::from_ref(step), schema)?;
        if !lineage.suffix_joins.is_empty() {
            suffix_joins.push(step_idx);
        }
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
    Some((slots, suffix_joins))
}

struct EncodedColumn {
    codes: Vector,
    code_type: DataType,
    labels: Vector,
    reservation: MemoryReservation,
}

fn finalize_encoded_column(
    representatives: Vec<&str>,
    codes: MutableBuffer<u32>,
    nulls: Option<Bitmap>,
    bytes: usize,
    code_bytes: usize,
    scratch: usize,
    mut reservation: MemoryReservation,
) -> Option<EncodedColumn> {
    if representatives.is_empty() {
        return None;
    }
    // Copy only distinct strings. Recovery need not keep the join's build table alive.
    u32::try_from(bytes).ok()?; // One contiguous payload uses 32-bit view offsets.
    let n = representatives.len();
    let row_count = codes.len();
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
    let (codes, code_type) = if n <= u8::MAX as usize + 1 {
        let narrow_bytes = row_count;
        reservation.try_grow(narrow_bytes).ok()?;
        let mut narrow = MutableBuffer::<u8>::with_capacity(row_count);
        for &c in codes.as_slice() {
            narrow.push(c as u8);
        }
        drop(codes);
        reservation.shrink(code_bytes);
        (
            Vector::Flat(FlatVector::UInt8 {
                values: narrow.freeze(),
                nulls,
            }),
            DataType::UInt8,
        )
    } else if n <= u16::MAX as usize + 1 {
        let narrow_bytes = row_count.checked_mul(size_of::<u16>())?;
        reservation.try_grow(narrow_bytes).ok()?;
        let mut narrow = MutableBuffer::<u16>::with_capacity(row_count);
        for &c in codes.as_slice() {
            narrow.push(c as u16);
        }
        drop(codes);
        reservation.shrink(code_bytes);
        (
            Vector::Flat(FlatVector::UInt16 {
                values: narrow.freeze(),
                nulls,
            }),
            DataType::UInt16,
        )
    } else {
        (
            Vector::Flat(FlatVector::UInt32 {
                values: codes.freeze(),
                nulls,
            }),
            DataType::UInt32,
        )
    };
    Some(EncodedColumn {
        codes,
        code_type,
        labels: Vector::Flat(FlatVector::Utf8 {
            views: label_views.freeze(),
            buffers: Arc::new(vec![StringBuffer::from(payload)]),
            nulls: None,
        }),
        reservation,
    })
}

fn effective_max_labels(
    has_out_of_line: bool,
    has_wide_inline: bool,
    max_labels: usize,
    allow_inline: bool,
) -> Option<usize> {
    let limit = if has_out_of_line {
        max_labels
    } else if allow_inline && has_wide_inline {
        max_labels.min(u16::MAX as usize + 1)
    } else {
        return None;
    };
    (limit > 0).then_some(limit)
}

fn encode_scratch_bytes(max_labels: usize, extra: usize) -> Option<usize> {
    // The map holds (&str, u32) plus a control byte. It rounds its bucket
    // count up to a power of two. The reverse list holds one &str per label.
    let buckets = max_labels
        .checked_add(2)?
        .checked_mul(8)?
        .div_ceil(7)
        .checked_next_power_of_two()?;
    buckets
        .checked_mul(size_of::<(&str, u32)>() + 1)?
        .checked_add(max_labels.checked_mul(size_of::<&str>())?)?
        .checked_add(extra)?
        .checked_add(512)
}

fn encode(
    column: &Vector,
    max_labels: usize,
    allow_inline: bool,
    pool: Option<Arc<crate::MemoryPool>>,
) -> Option<EncodedColumn> {
    match column {
        Vector::Flat(FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        }) => {
            let mut has_out_of_line = false;
            let mut has_wide_inline = false;
            for (row, v) in views.as_slice().iter().enumerate() {
                if nulls.as_ref().is_some_and(|mask| !mask.is_set(row)) {
                    continue;
                }
                if !v.is_inline() {
                    has_out_of_line = true;
                    break;
                }
                if v.len > PACKED_INLINE_STR_MAX {
                    has_wide_inline = true;
                }
            }
            let max_labels =
                effective_max_labels(has_out_of_line, has_wide_inline, max_labels, allow_inline)?;
            let mut reservation = MemoryReservation::new(pool, "HashAggBuildDictionary");
            let code_bytes = views.len().checked_mul(size_of::<u32>())?;
            let scratch = encode_scratch_bytes(max_labels, 0)?;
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
            drop(map);
            finalize_encoded_column(
                representatives,
                codes,
                nulls.clone(),
                bytes,
                code_bytes,
                scratch,
                reservation,
            )
        }
        Vector::Dictionary(dict) => {
            let Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                nulls: val_nulls,
            }) = dict.values.as_ref()
            else {
                return None;
            };
            let indices = dict.indices.as_slice();
            let values = views.as_slice();
            if indices.is_empty() || values.is_empty() {
                return None;
            }
            let mut has_out_of_line = false;
            let mut has_wide_inline = false;
            for (row, &idx) in indices.iter().enumerate() {
                if dict.nulls.as_ref().is_some_and(|mask| !mask.is_set(row)) {
                    continue;
                }
                let i = idx as usize;
                let view = *values.get(i)?;
                if val_nulls.as_ref().is_some_and(|mask| !mask.is_set(i)) {
                    continue;
                }
                if !view.is_inline() {
                    has_out_of_line = true;
                    break;
                }
                if view.len > PACKED_INLINE_STR_MAX {
                    has_wide_inline = true;
                }
            }
            let max_labels =
                effective_max_labels(has_out_of_line, has_wide_inline, max_labels, allow_inline)?;
            let use_remap = values.len() <= indices.len();
            let remap_bytes = if use_remap {
                values.len().checked_mul(size_of::<u32>())?
            } else {
                0
            };
            let null_bitmap_bytes = if val_nulls.is_some() {
                indices.len().div_ceil(8)
            } else {
                0
            };
            let mut reservation = MemoryReservation::new(pool, "HashAggBuildDictionary");
            let code_bytes = indices.len().checked_mul(size_of::<u32>())?;
            let scratch = encode_scratch_bytes(max_labels, remap_bytes)?;
            reservation
                .try_grow(
                    code_bytes
                        .checked_add(scratch)?
                        .checked_add(null_bitmap_bytes)?,
                )
                .ok()?;
            let mut map = TableMap::with_capacity_and_hasher(max_labels + 1, Default::default());
            let mut representatives = Vec::with_capacity(max_labels);
            let mut codes = MutableBuffer::<u32>::with_capacity(indices.len());
            let mut remap = if use_remap {
                vec![u32::MAX; values.len()]
            } else {
                Vec::new()
            };
            let mut combined_nulls = val_nulls
                .is_some()
                .then(|| MutableBitmap::with_capacity(indices.len()));
            let mut all_valid = true;
            let mut bytes = 0usize;
            for (row, &idx) in indices.iter().enumerate() {
                let outer_valid = dict.nulls.as_ref().is_none_or(|mask| mask.is_set(row));
                let i = idx as usize;
                let valid = outer_valid
                    && i < values.len()
                    && val_nulls.as_ref().is_none_or(|mask| mask.is_set(i));
                if !valid {
                    codes.push(0);
                    all_valid = false;
                    if let Some(bm) = &mut combined_nulls {
                        bm.push(false);
                    }
                    continue;
                }
                if let Some(bm) = &mut combined_nulls {
                    bm.push(true);
                }
                if use_remap {
                    let cached = remap[i];
                    if cached != u32::MAX {
                        codes.push(cached);
                        continue;
                    }
                }
                let view = &values[i];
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
                if use_remap {
                    remap[i] = id;
                }
                codes.push(id);
            }
            drop(map);
            drop(remap);
            let out_nulls = match combined_nulls {
                Some(bm) if !all_valid => Some(bm.freeze()),
                Some(_) => {
                    reservation.shrink(null_bitmap_bytes);
                    None
                }
                None => dict.nulls.clone(),
            };
            finalize_encoded_column(
                representatives,
                codes,
                out_nulls,
                bytes,
                code_bytes,
                scratch,
                reservation,
            )
        }
        Vector::Constant(cv) => {
            let ScalarValue::Utf8(label) = &cv.value else {
                return None;
            };
            if cv.len == 0 {
                return None;
            }
            let value = label.as_bytes();
            let has_out_of_line = value.len() > StringView::INLINE_MAX;
            let has_wide_inline = value.len() > PACKED_INLINE_STR_MAX as usize;
            effective_max_labels(has_out_of_line, has_wide_inline, max_labels, allow_inline)?;
            let payload_bytes = if has_out_of_line { value.len() } else { 0 };
            u32::try_from(payload_bytes).ok()?;
            let mut reservation = MemoryReservation::new(pool, "HashAggBuildDictionary");
            reservation
                .try_grow(
                    cv.len
                        .checked_add(payload_bytes)?
                        .checked_add(20)?
                        .checked_add(512)?,
                )
                .ok()?;
            let mut label_views = MutableBuffer::<StringView>::with_capacity(1);
            let mut payload = Vec::with_capacity(payload_bytes);
            let view = if has_out_of_line {
                let view = StringView::try_new_out_of_line(value, 0, 0).ok()?;
                payload.extend_from_slice(value);
                view
            } else {
                StringView::new_inline(value)
            };
            label_views.push(view);
            Some(EncodedColumn {
                codes: Vector::Flat(FlatVector::UInt8 {
                    values: MutableBuffer::<u8>::zeroed(cv.len).freeze(),
                    nulls: None,
                }),
                code_type: DataType::UInt8,
                labels: Vector::Flat(FlatVector::Utf8 {
                    views: label_views.freeze(),
                    buffers: Arc::new(vec![StringBuffer::from(payload)]),
                    nulls: None,
                }),
                reservation,
            })
        }
        _ => None,
    }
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
) -> Vec<GroupDictionary> {
    if !matches!(
        req.mode,
        HashAggMode::Single | HashAggMode::Partial | HashAggMode::RollupPartial(_)
    ) || !req.default_groups.is_empty()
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
        return Vec::new();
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
        if input.index_of_key(key).is_none() {
            return Vec::new();
        }
    }
    let mut encoded_dicts = Vec::new();
    let mut encoded_groups = HashSet::new();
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
        if table.join_type != JoinType::Inner || table.single_integer_key_col().is_none() {
            continue;
        }
        let build_rows = table.build_batch.num_rows;
        // A shared or cached build may still serve a consumer requiring the original SQL type.
        let Some(table) = Arc::get_mut(table) else {
            continue;
        };
        let mut verified_unique = false;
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
            let Some((route, suffix_joins)) = payload_route(suffix, output_schema, join_slot)
            else {
                continue;
            };
            let Some(&input_slot) = route.last() else {
                continue;
            };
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
            if uses.next().is_some() || encoded_groups.contains(&group_slot) {
                continue;
            }
            let Some(estimate) = probe_rows(req.input, input_slot, ctx) else {
                continue;
            };
            if build_rows == 0 || build_rows > estimate / MIN_PROBE_ROWS_PER_BUILD_ROW {
                continue;
            }
            const HIGH_REUSE_PROBE_PER_BUILD_ROW: usize = 16;
            const HIGH_REUSE_MAX_BUILD_ROWS: usize = 512 * 1024;
            let max_labels = if build_rows <= HIGH_REUSE_MAX_BUILD_ROWS
                && build_rows <= estimate / HIGH_REUSE_PROBE_PER_BUILD_ROW
            {
                build_rows.min(u32::MAX as usize)
            } else {
                let build_cap = if build_rows <= SMALL_BUILD_LABEL_CAP {
                    build_rows
                } else {
                    (build_rows / MIN_BUILD_ROWS_PER_LABEL).max(SMALL_BUILD_LABEL_CAP)
                };
                (estimate / MIN_PROBE_ROWS_PER_LABEL)
                    .min(build_cap)
                    .min(u32::MAX as usize)
            };
            let allow_inline = build_rows <= estimate / MIN_INLINE_PROBE_ROWS_PER_BUILD_ROW;
            let packed = if output_projection.is_some() {
                table.right_col_map.as_ref().map_or(right, |m| m[right])
            } else {
                right
            };
            if !verified_unique {
                if table.unique_integer_key_col().is_none() {
                    break;
                }
                verified_unique = true;
            }
            if !suffix_joins.is_empty() {
                let mut suffix_tables: Vec<_> = suffix_joins
                    .iter()
                    .filter_map(|&idx| match &suffix[idx] {
                        StreamStep::HashJoinProbe { table: t, .. } => {
                            Some((t.build_batch.num_rows, t.as_ref()))
                        }
                        _ => None,
                    })
                    .collect();
                suffix_tables.sort_unstable_by_key(|(rows, _)| *rows);
                if suffix_tables
                    .into_iter()
                    .any(|(_, t)| t.unique_integer_key_col().is_none())
                {
                    break;
                }
            }
            let start = Instant::now();
            let Some(encoded) = encode(
                &table.build_batch.columns[packed],
                max_labels,
                allow_inline,
                ctx.memory_pool.clone(),
            ) else {
                continue;
            };
            let code_type = encoded.code_type;
            table.build_batch.columns[packed] = Arc::new(encoded.codes);
            Arc::make_mut(&mut table.build_batch.schema).fields[packed].data_type =
                code_type.clone();
            Arc::make_mut(output_schema).fields[join_slot].data_type = code_type.clone();
            let mut field = output_schema.field(join_slot).clone();
            for (op, path) in suffix.iter_mut().zip(route.windows(2)) {
                let schema = match op {
                    StreamStep::HashJoinProbe {
                        probe_schema,
                        output_schema,
                        ..
                    } => {
                        probe_schema.fields[path[0]].data_type = code_type.clone();
                        output_schema
                    }
                    StreamStep::Project { op, .. } => {
                        op.exprs[path[1]] = goose_ir::col_ref(&field);
                        &mut op.output_schema
                    }
                    _ => unreachable!("verified payload path"),
                };
                let out = &mut Arc::make_mut(schema).fields[path[1]];
                out.data_type = code_type.clone();
                field = out.clone();
            }
            encoded_groups.insert(group_slot);
            encoded_dicts.push(GroupDictionary {
                input_slot,
                group_slot,
                code_type,
                description: format!(
                    "dictionary group key={}, distinct={}, build rows={build_rows}, estimated probe rows={estimate}, encode us={}",
                    field.name,
                    encoded.labels.len(),
                    start.elapsed().as_micros()
                ),
                labels: Arc::new(encoded.labels),
                _reservation: encoded.reservation,
            });
        }
    }
    encoded_dicts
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
            ScalarValue::UInt8(0),
            ScalarValue::Null(DataType::UInt8),
            ScalarValue::UInt8(1),
        ];
        let schema = Schema::new(vec![
            Field::new("label", DataType::Utf8, true),
            Field::new("sum", DataType::Int64, false),
        ]);
        let mut id_schema = schema.clone();
        id_schema.fields[0].data_type = DataType::UInt8;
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
            let encoded = encode(&input, 2, false, Some(pool.clone())).unwrap();
            assert_eq!(encoded.code_type, DataType::UInt8);
            let mut dictionaries = vec![GroupDictionary {
                input_slot: 0,
                group_slot: 0,
                code_type: encoded.code_type,
                description: String::new(),
                labels: Arc::new(encoded.labels),
                _reservation: encoded.reservation,
            }];
            let batch = |index: usize| {
                let ids: Vec<_> = codes.iter().cycle().take(rows).cloned().collect();
                let sums: Vec<_> = (index * rows..(index + 1) * rows)
                    .map(|i| ScalarValue::Int64(i as i64))
                    .collect();
                RowVector::new_with_rows(
                    id_schema.clone(),
                    vec![
                        Arc::new(Vector::from_scalars(&DataType::UInt8, &ids).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int64, &sums).unwrap()),
                    ],
                    rows,
                )
                .unwrap()
            };
            let stream = BatchStream::from_references((0..batches).map(batch).collect());
            let output = decode_all(&mut dictionaries, stream, &schema, &ctx, &metrics).unwrap();
            drop(dictionaries);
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
        assert!(encode(&input, 2, false, Some(pool.clone())).is_none());
        assert_eq!(pool.reserved_bytes(), 0);
        let encoded = encode(&input, 3, false, Some(pool.clone())).unwrap();
        assert_eq!(encoded.code_type, DataType::UInt8);
        assert_eq!(encoded.labels.len(), 3);
        let (values, nulls) = widen_indices(&encoded.codes).unwrap();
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
        assert!(encode(&input, 3, false, Some(tight.clone())).is_none());
        assert_eq!(tight.reserved_bytes(), 0);
        let short =
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("abc".into())]).unwrap();
        assert!(encode(&short, 1, true, None).is_none());
        let inline =
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("Electronics".into())])
                .unwrap();
        assert!(encode(&inline, 1, false, None).is_none());
        let encoded_inline = encode(&inline, 1, true, Some(pool.clone())).unwrap();
        assert_eq!(encoded_inline.code_type, DataType::UInt8);
        drop(encoded_inline.reservation);
        assert_eq!(pool.reserved_bytes(), 0);
        // 257 distinct values must select UInt16 rather than truncating to UInt8.
        let wide: Vec<_> = (0..257)
            .map(|i| ScalarValue::Utf8(format!("category-{i:04}")))
            .collect();
        let wide_vec = Vector::from_scalars(&DataType::Utf8, &wide).unwrap();
        let encoded_wide = encode(&wide_vec, 257, true, Some(pool.clone())).unwrap();
        assert_eq!(encoded_wide.code_type, DataType::UInt16);
        let (values, nulls) = widen_indices(&encoded_wide.codes).unwrap();
        let decoded_wide = Vector::Dictionary(DictionaryVector {
            indices: values,
            nulls,
            values: Arc::new(encoded_wide.labels),
        });
        for (i, value) in wide.into_iter().enumerate() {
            assert_eq!(decoded_wide.get_scalar(i), value);
        }
        drop(encoded_wide.reservation);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn flat_dictionary_and_constant_inputs_encode_identically() {
        use goose_vector::AlignedBuffer;

        fn assert_encoded_eq(a: &EncodedColumn, b: &EncodedColumn) {
            assert_eq!(a.code_type, b.code_type);
            assert_eq!(a.codes.len(), b.codes.len());
            for i in 0..a.codes.len() {
                assert_eq!(
                    a.codes.get_scalar(i),
                    b.codes.get_scalar(i),
                    "code mismatch at row {i}"
                );
            }
            assert_eq!(a.labels.len(), b.labels.len());
            for i in 0..a.labels.len() {
                assert_eq!(
                    a.labels.get_scalar(i),
                    b.labels.get_scalar(i),
                    "label mismatch at entry {i}"
                );
            }
        }

        let pool = crate::MemoryPool::new(4 << 20);

        // 1. Dictionary with duplicate entries, inner NULL, outer NULL (with OOB index), and an
        //    unreferenced long out-of-line entry.
        let dict_values = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("ought".into()),
                    ScalarValue::Utf8("able".into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("ought".into()), // duplicate label in dictionary
                    ScalarValue::Utf8("unreferenced_very_long_out_of_line_string".into()),
                    ScalarValue::Utf8("bar".into()),
                ],
            )
            .unwrap(),
        );
        let logical_rows = vec![
            ScalarValue::Utf8("ought".into()),
            ScalarValue::Null(DataType::Utf8), // outer NULL
            ScalarValue::Utf8("able".into()),
            ScalarValue::Null(DataType::Utf8), // inner NULL
            ScalarValue::Utf8("ought".into()), // via duplicate dict entry 3
            ScalarValue::Utf8("bar".into()),
            ScalarValue::Utf8("able".into()),
        ];
        let flat = Vector::from_scalars(&DataType::Utf8, &logical_rows).unwrap();
        let mut outer_nulls = MutableBitmap::with_capacity(logical_rows.len());
        for i in 0..logical_rows.len() {
            outer_nulls.push(i != 1);
        }
        let dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0u32, 999_999, 1, 2, 3, 5, 1]),
            values: Arc::clone(&dict_values),
            nulls: Some(outer_nulls.freeze()),
        });

        // Unreferenced out-of-line entry must not trigger encoding when allow_inline=false.
        assert!(encode(&flat, 8, false, Some(pool.clone())).is_none());
        assert!(encode(&dict, 8, false, Some(pool.clone())).is_none());
        assert_eq!(pool.reserved_bytes(), 0);

        // With allow_inline=true, Flat and Dictionary must produce identical codes and labels.
        let enc_flat = encode(&flat, 8, true, Some(pool.clone())).unwrap();
        let enc_dict = encode(&dict, 8, true, Some(pool.clone())).unwrap();
        assert_encoded_eq(&enc_flat, &enc_dict);
        assert_eq!(enc_dict.code_type, DataType::UInt8);
        assert_eq!(enc_dict.labels.len(), 3);
        drop((enc_flat, enc_dict));
        assert_eq!(pool.reserved_bytes(), 0);

        // Distinct limit exceeded must reject both identically and release reservation.
        assert!(encode(&flat, 2, true, Some(pool.clone())).is_none());
        assert!(encode(&dict, 2, true, Some(pool.clone())).is_none());
        assert_eq!(pool.reserved_bytes(), 0);

        // 2. Dictionary with >256 distinct out-of-line values (UInt16 narrowing) + no inner nulls.
        let wide_labels: Vec<_> = (0..260)
            .map(|i| ScalarValue::Utf8(format!("wide_out_of_line_label_{i:04}")))
            .collect();
        let wide_dict_vals = Arc::new(Vector::from_scalars(&DataType::Utf8, &wide_labels).unwrap());
        let wide_indices: Vec<u32> = (0..520).map(|i| (i % 260) as u32).collect();
        let wide_logical: Vec<_> = wide_indices
            .iter()
            .map(|&i| wide_labels[i as usize].clone())
            .collect();
        let wide_flat = Vector::from_scalars(&DataType::Utf8, &wide_logical).unwrap();
        let wide_dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&wide_indices),
            values: wide_dict_vals,
            nulls: None,
        });
        let enc_wf = encode(&wide_flat, 300, false, Some(pool.clone())).unwrap();
        let enc_wd = encode(&wide_dict, 300, false, Some(pool.clone())).unwrap();
        assert_encoded_eq(&enc_wf, &enc_wd);
        assert_eq!(enc_wd.code_type, DataType::UInt16);
        drop((enc_wf, enc_wd));
        assert_eq!(pool.reserved_bytes(), 0);

        // 3. Constant vs Flat vs 1-entry Dictionary (inline >3B "Unknown" and out-of-line).
        for (text, allow_inline, expected_some) in [
            ("Unknown", true, true),
            ("Unknown", false, false),
            ("abc", true, false),
            ("out_of_line_constant_company_name", false, true),
        ] {
            let len = 17;
            let flat_c =
                Vector::from_scalars(&DataType::Utf8, &vec![ScalarValue::Utf8(text.into()); len])
                    .unwrap();
            let dict_c = Vector::Dictionary(DictionaryVector {
                indices: AlignedBuffer::from_slice(&vec![0u32; len]),
                values: Arc::new(
                    Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(text.into())])
                        .unwrap(),
                ),
                nulls: None,
            });
            let const_c = Vector::new_constant(ScalarValue::Utf8(text.into()), len);
            let rf = encode(&flat_c, 4, allow_inline, Some(pool.clone()));
            let rd = encode(&dict_c, 4, allow_inline, Some(pool.clone()));
            let rc = encode(&const_c, 4, allow_inline, Some(pool.clone()));
            assert_eq!(rf.is_some(), expected_some);
            assert_eq!(rd.is_some(), expected_some);
            assert_eq!(rc.is_some(), expected_some);
            if let (Some(a), Some(b), Some(c)) = (rf, rd, rc) {
                assert_encoded_eq(&a, &b);
                assert_encoded_eq(&a, &c);
            }
            assert_eq!(pool.reserved_bytes(), 0);
        }

        // Constant NULL and tight memory limit must reject cleanly with 0 leaked bytes.
        let const_null = Vector::new_null(DataType::Utf8, 8);
        assert!(encode(&const_null, 4, true, Some(pool.clone())).is_none());
        let tight = crate::MemoryPool::new(1);
        assert!(encode(&dict, 8, true, Some(tight.clone())).is_none());
        let const_ool = Vector::new_constant(
            ScalarValue::Utf8("out_of_line_constant_company_name".into()),
            16,
        );
        assert!(encode(&const_ool, 4, false, Some(tight.clone())).is_none());
        assert_eq!(tight.reserved_bytes(), 0);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn partial_mode_and_high_reuse_parallel_flat_decode_preserve_exact_values() {
        use goose_ir::col_ref;
        use goose_ir::next_column_id;
        use goose_ir::Field;
        use goose_ir::TableScanSpec;
        use goose_vector::MemoryTableSource;
        use goose_vector::TableSource;

        // 1. High-cardinality (> SMALL_BUILD_LABEL_CAP) parallel flat decode preserves exact values
        //    + NULLs, materializes Flat vectors (not Dictionary), and leaks 0 pool bytes.
        let n_labels = SMALL_BUILD_LABEL_CAP + 512;
        let label_scalars: Vec<ScalarValue> = (0..n_labels)
            .map(|i| ScalarValue::Utf8(format!("high_cardinality_product_name_{i:05}")))
            .collect();
        let labels = Arc::new(Vector::from_scalars(&DataType::Utf8, &label_scalars).unwrap());
        let pool = crate::MemoryPool::new(64 * 1024 * 1024);
        let config = crate::ExecutionConfig::default().with_num_drivers(4);
        let catalog = std::collections::HashMap::new();
        let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
        let metrics = OperatorMetrics::new_arc();

        let code_schema = Arc::new(Schema::new(vec![Field::new(
            "prod",
            DataType::UInt16,
            true,
        )]));
        let out_schema = Schema::new(vec![Field::new("prod", DataType::Utf8, true)]);
        let mut buf = SpillableBatchBuffer::new(Some(pool.clone()), None, metrics.clone(), "in");
        let mut expected = Vec::new();
        // 20 batches * 1024 rows = 20,480 rows (>= 16,384 parallel threshold).
        for b in 0..20usize {
            let mut codes = Vec::with_capacity(1024);
            let mut validity = MutableBitmap::with_capacity(1024);
            for r in 0..1024usize {
                let row_idx = b * 1024 + r;
                if row_idx % 97 == 0 {
                    codes.push(0u16);
                    validity.push(false);
                    expected.push(ScalarValue::Null(DataType::Utf8));
                } else {
                    let lbl = (row_idx * 13) % n_labels;
                    codes.push(lbl as u16);
                    validity.push(true);
                    expected.push(label_scalars[lbl].clone());
                }
            }
            let vec = Vector::Flat(FlatVector::UInt16 {
                values: goose_vector::AlignedBuffer::from_slice(&codes),
                nulls: Some(validity.freeze()),
            });
            buf.push(RowVector::new(Arc::clone(&code_schema), vec![Arc::new(vec)]).unwrap())
                .unwrap();
        }
        let mut dicts = vec![GroupDictionary {
            input_slot: 0,
            group_slot: 0,
            code_type: DataType::UInt16,
            description: "dictionary group key=prod".into(),
            labels,
            _reservation: MemoryReservation::new(Some(pool.clone()), "test"),
        }];
        let decoded = decode_all(
            &mut dicts,
            buf.finish().unwrap(),
            &out_schema,
            &ctx,
            &metrics,
        )
        .unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = decoded.next_batch().unwrap() {
            assert!(
                matches!(
                    batch.column(0).as_ref(),
                    Vector::Flat(FlatVector::Utf8 { .. })
                ),
                "high-cardinality decoded column must materialize Flat Utf8 per batch"
            );
            for r in 0..batch.num_rows {
                actual.push(batch.column(0).get_scalar(r));
            }
        }
        assert_eq!(actual, expected);
        drop((decoded, dicts));
        assert_eq!(pool.reserved_bytes(), 0);

        // 2. HashAggMode::Partial (local single-node) activates build-side dictionary encoding and
        //    decodes exact SQL groups.
        let make_field =
            |name: &str, dt: DataType| Field::new(name, dt, true).with_id(next_column_id());
        let f_sk = make_field("ss_item_sk", DataType::Int32);
        let f_amt = make_field("amt", DataType::Float64);
        let fact_schema = Schema::new(vec![f_sk.clone(), f_amt.clone()]);

        let d_sk = make_field("i_item_sk", DataType::Int32);
        let d_cat = make_field("i_category", DataType::Utf8);
        let dim_schema = Schema::new(vec![d_sk.clone(), d_cat.clone()]);

        // 256 fact rows vs 4 dim rows (64x probe/build ratio -> qualifies for dictionary encoding).
        let fact_rows: Vec<ScalarValue> = (0..256).map(|i| ScalarValue::Int32(i % 4)).collect();
        let fact_amts: Vec<ScalarValue> = vec![ScalarValue::Float64(1.0); 256];
        let fact_batch = RowVector::new(
            Arc::new(fact_schema.clone()),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int32, &fact_rows).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Float64, &fact_amts).unwrap()),
            ],
        )
        .unwrap();
        let dim_batch = RowVector::new(
            Arc::new(dim_schema.clone()),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int32,
                        &[0, 1, 2, 3]
                            .into_iter()
                            .map(ScalarValue::Int32)
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Utf8,
                        &[
                            ScalarValue::Utf8("Electronics_Category_Long".into()),
                            ScalarValue::Utf8("Books_Category_Long_Label".into()),
                            ScalarValue::Utf8("Electronics_Category_Long".into()),
                            ScalarValue::Null(DataType::Utf8),
                        ],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let fact_tbl: Arc<dyn TableSource> = Arc::new(MemoryTableSource::new(
            "fact_sales",
            fact_schema.clone(),
            vec![fact_batch],
        ));
        let dim_tbl: Arc<dyn TableSource> = Arc::new(MemoryTableSource::new(
            "dim_item",
            dim_schema.clone(),
            vec![dim_batch],
        ));
        let catalog: std::collections::HashMap<String, Arc<dyn TableSource>> =
            std::collections::HashMap::from([
                ("fact_sales".into(), fact_tbl),
                ("dim_item".into(), dim_tbl),
            ]);
        let join_schema = Schema::new(vec![
            f_sk.clone(),
            f_amt.clone(),
            d_sk.clone(),
            d_cat.clone(),
        ]);
        let agg_out = make_field("sum_amt", DataType::Float64);
        let partial_plan = PhysicalPlan::HashAgg {
            input: Box::new(PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("fact_sales", fact_schema),
                }),
                right: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("dim_item", dim_schema),
                }),
                join_type: JoinType::Inner,
                on: vec![(col_ref(&f_sk), col_ref(&d_sk))],
                null_equals_null: vec![false],
                filter: None,
                schema: join_schema,
                output_projection: None,
            }),
            group_exprs: vec![col_ref(&d_cat)],
            aggr_exprs: vec![goose_ir::sum(col_ref(&f_amt))],
            mode: HashAggMode::Partial,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(vec![d_cat, agg_out]),
        };
        let ctx = ExecutionContext::local(&config, &catalog);
        let (batches, profile) = crate::engine::execute_physical_plan(&partial_plan, &ctx).unwrap();
        assert!(
            profile
                .root
                .as_ref()
                .unwrap()
                .operator
                .contains("dictionary group key=i_category"),
            "expected HashAggMode::Partial to trigger dictionary encoding: {}",
            profile.root.as_ref().unwrap().operator
        );
        let mut results: Vec<(Option<String>, i64)> = Vec::new();
        for b in batches {
            let b = b.compact();
            for r in 0..b.num_rows {
                let k = match b.column(0).get_scalar(r) {
                    ScalarValue::Null(_) => None,
                    ScalarValue::Utf8(s) => Some(s),
                    other => panic!("unexpected key {other:?}"),
                };
                let v = match b.column(1).get_scalar(r) {
                    ScalarValue::Float64(n) => n as i64,
                    other => panic!("unexpected sum {other:?}"),
                };
                results.push((k, v));
            }
        }
        results.sort();
        assert_eq!(
            results,
            vec![
                (None, 64),
                (Some("Books_Category_Long_Label".into()), 64),
                (Some("Electronics_Category_Long".into()), 128),
            ]
        );
    }
}
