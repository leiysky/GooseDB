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
use std::sync::Arc;

use fastant::Instant;
use goose_ir::hash::TableMap;
use goose_ir::DataType;
use goose_ir::JoinType;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

use super::deferred_keys::map_group_output;
use super::deferred_keys::through_single_int_probes;
use super::*;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::planner::properties::join_input_slots;

// Price one pass over the build, then require reuse on both sides of the join.
const MIN_PROBE_ROWS_PER_BUILD_ROW: usize = 4;
const MIN_INLINE_PROBE_ROWS_PER_BUILD_ROW: usize = 8;
const MIN_BUILD_ROWS_PER_LABEL: usize = 4;
const SMALL_BUILD_LABEL_CAP: usize = 4096;
const MIN_PROBE_ROWS_PER_LABEL: usize = 64;
// A unique or high-cardinality dimension string column (e.g. item.i_product_name) still
// pays off once every build row is probed many times: encoding once replaces repeated
// string hashing/cloning across the probe and aggregation with a fixed u32 code.
const MIN_PROBE_ROWS_PER_UNIQUE_BUILD_ROW: usize = 32;
const MAX_UNIQUE_BUILD_DICT_ROWS: usize = 512_000;
// Packed keys already encode strings of 3 bytes or fewer directly without a dictionary.
const PACKED_INLINE_STR_MAX: u32 = 3;

pub(in crate::engine) struct GroupDictionary {
    pub input_slot: usize,
    pub group_slot: usize,
    pub code_type: DataType,
    pub description: String,
    labels: Arc<Vector>,
    _reservation: MemoryReservation,
}

impl GroupDictionary {
    pub(crate) fn labels(&self) -> &Arc<Vector> {
        &self.labels
    }
}

pub(crate) fn decode_column(
    column: &Vector,
    labels: &Arc<Vector>,
) -> exn::Result<Arc<Vector>, ExecError> {
    if matches!(column, Vector::Constant(c) if c.value.is_null()) {
        return Ok(Arc::new(Vector::new_constant(
            ScalarValue::Null(DataType::Utf8),
            column.len(),
        )));
    }
    let (values, nulls) = widen_indices(column)?;
    Ok(Arc::new(Vector::Dictionary(DictionaryVector {
        indices: values,
        values: Arc::clone(labels),
        nulls,
    })))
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

pub(in crate::engine) fn decode_all(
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
    let result = map_group_output(batches, ctx, metrics, |mut batch| {
        for dict in dictionaries.iter() {
            if matches!(
                batch.columns[dict.group_slot].as_ref(),
                Vector::Constant(c) if c.value.is_null()
            ) {
                batch.columns[dict.group_slot] = Arc::new(Vector::new_constant(
                    ScalarValue::Null(DataType::Utf8),
                    batch.num_rows,
                ));
                continue;
            }
            let (values, nulls) = widen_indices(&batch.columns[dict.group_slot])?;
            batch.columns[dict.group_slot] = Arc::new(Vector::Dictionary(DictionaryVector {
                indices: values,
                values: dict.labels.clone(),
                nulls,
            }));
        }
        batch.schema = schema.clone();
        Ok(batch)
    })?;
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
    let labels = Vector::Flat(FlatVector::Utf8 {
        views: label_views.freeze(),
        buffers: Arc::new(vec![StringBuffer::from(payload)]),
        nulls: None,
    });
    finish_encoded_column(codes, code_type, labels, reservation)
}

fn finish_encoded_column(
    codes: Vector,
    code_type: DataType,
    labels: Vector,
    mut reservation: MemoryReservation,
) -> Option<EncodedColumn> {
    if reservation.pool().is_some() {
        let mut slabs = crate::memory_pool::SharedSlabs::default();
        labels.visit_allocations(&mut |id, size| {
            slabs.insert((id, size), size);
        });
        let mut codes_bytes = 0usize;
        codes.visit_allocations(&mut |_, size| {
            codes_bytes = codes_bytes.saturating_add(size);
        });
        reservation.resize_state(codes_bytes, slabs).ok()?;
    }
    Some(EncodedColumn {
        codes,
        code_type,
        labels,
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

struct LabelBuilder<'a> {
    map: TableMap<&'a str, u32>,
    representatives: Vec<&'a str>,
    max_labels: usize,
    reserved_cap: usize,
    scratch_bytes: usize,
    extra_scratch: usize,
}

impl<'a> LabelBuilder<'a> {
    fn new(
        max_labels: usize,
        extra_scratch: usize,
        reservation: &mut MemoryReservation,
    ) -> Option<Self> {
        let initial_cap = max_labels.min(1024);
        let scratch_bytes = encode_scratch_bytes(initial_cap, extra_scratch)?;
        reservation.try_grow(scratch_bytes).ok()?;
        Some(Self {
            map: TableMap::with_capacity_and_hasher(initial_cap, Default::default()),
            representatives: Vec::with_capacity(initial_cap),
            max_labels,
            reserved_cap: initial_cap,
            scratch_bytes,
            extra_scratch,
        })
    }

    fn intern(
        &mut self,
        label: &'a str,
        is_inline: bool,
        bytes: &mut usize,
        reservation: &mut MemoryReservation,
    ) -> Option<u32> {
        if let Some(&id) = self.map.get(label) {
            return Some(id);
        }
        let next = self.representatives.len();
        if next == self.max_labels {
            return None;
        }
        if next == self.reserved_cap {
            let new_cap = self.reserved_cap.saturating_mul(2).min(self.max_labels);
            let next_scratch = encode_scratch_bytes(new_cap, self.extra_scratch)?;
            reservation
                .try_grow(next_scratch.saturating_sub(self.scratch_bytes))
                .ok()?;
            self.map.reserve(new_cap - self.reserved_cap);
            self.representatives.reserve(new_cap - self.reserved_cap);
            self.reserved_cap = new_cap;
            self.scratch_bytes = next_scratch;
        }
        if !is_inline {
            *bytes = bytes.checked_add(label.len())?;
        }
        self.representatives.push(label);
        self.map.insert(label, next as u32);
        Some(next as u32)
    }

    fn finish(self) -> (Vec<&'a str>, usize) {
        let Self {
            map,
            representatives,
            scratch_bytes,
            ..
        } = self;
        drop(map);
        (representatives, scratch_bytes)
    }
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
            reservation.try_grow(code_bytes).ok()?;
            let mut builder = LabelBuilder::new(max_labels, 0, &mut reservation)?;
            let mut codes = MutableBuffer::<u32>::with_capacity(views.len());
            let mut bytes = 0usize;
            for (row, view) in views.as_slice().iter().enumerate() {
                if nulls.as_ref().is_some_and(|mask| !mask.is_set(row)) {
                    codes.push(0);
                    continue;
                }
                let label = view.as_str(buffers);
                let id = builder.intern(label, view.is_inline(), &mut bytes, &mut reservation)?;
                codes.push(id);
            }
            let (representatives, scratch) = builder.finish();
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
            reservation
                .try_grow(code_bytes.checked_add(null_bitmap_bytes)?)
                .ok()?;
            let mut builder = LabelBuilder::new(max_labels, remap_bytes, &mut reservation)?;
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
                let id = builder.intern(label, view.is_inline(), &mut bytes, &mut reservation)?;
                if use_remap {
                    remap[i] = id;
                }
                codes.push(id);
            }
            let (representatives, scratch) = builder.finish();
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
            let codes = Vector::Flat(FlatVector::UInt8 {
                values: MutableBuffer::<u8>::zeroed(cv.len).freeze(),
                nulls: None,
            });
            let labels = Vector::Flat(FlatVector::Utf8 {
                views: label_views.freeze(),
                buffers: Arc::new(vec![StringBuffer::from(payload)]),
                nulls: None,
            });
            finish_encoded_column(codes, DataType::UInt8, labels, reservation)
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
    if !matches!(req.mode, HashAggMode::Single | HashAggMode::Partial)
        || !req.default_groups.is_empty()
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
        struct EncodeCandidate {
            join_slot: usize,
            input_slot: usize,
            group_slot: usize,
            packed: usize,
            max_labels: usize,
            allow_inline: bool,
            route: Vec<usize>,
            estimate: usize,
        }
        let mut verified_unique = false;
        let mut candidates = Vec::new();
        let mut planned_groups = HashSet::new();
        let mut planned_packed = HashSet::new();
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
            if uses.next().is_some()
                || encoded_groups.contains(&group_slot)
                || planned_groups.contains(&group_slot)
            {
                continue;
            }
            let Some(estimate) = probe_rows(req.input, input_slot, ctx) else {
                continue;
            };
            if build_rows == 0 || build_rows > estimate / MIN_PROBE_ROWS_PER_BUILD_ROW {
                continue;
            }
            let high_reuse_build = build_rows <= MAX_UNIQUE_BUILD_DICT_ROWS
                && estimate / build_rows >= MIN_PROBE_ROWS_PER_UNIQUE_BUILD_ROW;
            let build_cap = if build_rows <= SMALL_BUILD_LABEL_CAP || high_reuse_build {
                build_rows
            } else {
                (build_rows / MIN_BUILD_ROWS_PER_LABEL).max(SMALL_BUILD_LABEL_CAP)
            };
            let probe_label_div = if high_reuse_build {
                MIN_PROBE_ROWS_PER_UNIQUE_BUILD_ROW
            } else {
                MIN_PROBE_ROWS_PER_LABEL
            };
            let max_labels = (estimate / probe_label_div)
                .min(build_cap)
                .min(u32::MAX as usize);
            let allow_inline = build_rows <= estimate / MIN_INLINE_PROBE_ROWS_PER_BUILD_ROW;
            let packed = if output_projection.is_some() {
                table.right_col_map.as_ref().map_or(right, |m| m[right])
            } else {
                right
            };
            if planned_packed.contains(&packed) {
                continue;
            }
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
            planned_groups.insert(group_slot);
            planned_packed.insert(packed);
            candidates.push(EncodeCandidate {
                join_slot,
                input_slot,
                group_slot,
                packed,
                max_labels,
                allow_inline,
                route,
                estimate,
            });
        }
        if candidates.is_empty() {
            continue;
        }
        let encoded_results: Vec<(Option<EncodedColumn>, u128)> =
            if candidates.len() >= 2 && build_rows >= 4096 && ctx.config.num_drivers > 1 {
                let workers = ctx.config.num_drivers.min(candidates.len());
                let columns = &table.build_batch.columns;
                let pool = &ctx.memory_pool;
                crate::pool::MorselThreadPool::global().map(candidates.len(), workers, |i| {
                    let cand = &candidates[i];
                    let start = Instant::now();
                    let encoded = encode(
                        &columns[cand.packed],
                        cand.max_labels,
                        cand.allow_inline,
                        pool.clone(),
                    );
                    (encoded, start.elapsed().as_micros())
                })
            } else {
                candidates
                    .iter()
                    .map(|cand| {
                        let start = Instant::now();
                        let encoded = encode(
                            &table.build_batch.columns[cand.packed],
                            cand.max_labels,
                            cand.allow_inline,
                            ctx.memory_pool.clone(),
                        );
                        (encoded, start.elapsed().as_micros())
                    })
                    .collect()
            };
        for (cand, (encoded, encode_us)) in candidates.into_iter().zip(encoded_results) {
            let Some(encoded) = encoded else {
                continue;
            };
            let code_type = encoded.code_type;
            table.build_batch.columns[cand.packed] = Arc::new(encoded.codes);
            Arc::make_mut(&mut table.build_batch.schema).fields[cand.packed].data_type =
                code_type.clone();
            Arc::make_mut(output_schema).fields[cand.join_slot].data_type = code_type.clone();
            let mut field = output_schema.field(cand.join_slot).clone();
            for (op, path) in suffix.iter_mut().zip(cand.route.windows(2)) {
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
            encoded_groups.insert(cand.group_slot);
            encoded_dicts.push(GroupDictionary {
                input_slot: cand.input_slot,
                group_slot: cand.group_slot,
                code_type,
                description: format!(
                    "dictionary group key={}, distinct={}, build rows={build_rows}, estimated probe rows={}, encode us={encode_us}",
                    field.name,
                    encoded.labels.len(),
                    cand.estimate,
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
    use goose_vector::RowVector;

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
    fn incremental_label_builder_grows_above_initial_cap_and_bounds_tight_pools() {
        // 1. Growing beyond the 1,024-entry initial scratch cap encodes accurately into UInt16.
        let pool = crate::MemoryPool::new(8 << 20);
        let distinct = 1_500usize;
        let rows: Vec<_> = (0..distinct * 2)
            .map(|i| ScalarValue::Utf8(format!("incremental_growth_label_{:06}", i % distinct)))
            .collect();
        let flat = Vector::from_scalars(&DataType::Utf8, &rows).unwrap();
        let enc = encode(&flat, distinct, false, Some(pool.clone())).unwrap();
        assert_eq!(enc.code_type, DataType::UInt16);
        assert_eq!(enc.labels.len(), distinct);
        let before_share = pool.reserved_bytes();
        let mut label_bytes = 0usize;
        enc.labels
            .visit_allocations(&mut |_, size| label_bytes += size);
        assert!(label_bytes > 32 * 1024);
        let shared_batch = RowVector::new(
            Arc::new(Schema::new(vec![goose_ir::Field::new(
                "s",
                DataType::Utf8,
                true,
            )])),
            vec![Arc::new(Vector::Dictionary(DictionaryVector {
                indices: goose_vector::AlignedBuffer::from_slice(&[0u32, 1u32]),
                values: Arc::new(enc.labels.clone()),
                nulls: None,
            }))],
        )
        .unwrap();
        let shared_charge =
            crate::spill_buffer::charge_batch(&shared_batch, Some(pool.clone()), "RollupOut", None)
                .unwrap();
        // Sharing `enc.labels` into an output batch must not double-charge the label slabs.
        assert!(
            pool.reserved_bytes().saturating_sub(before_share) < label_bytes / 4,
            "label slabs were double-charged: before={} after={} label_bytes={}",
            before_share,
            pool.reserved_bytes(),
            label_bytes
        );
        drop(shared_charge);
        drop(shared_batch);
        for (r, expected) in rows.iter().enumerate() {
            let ScalarValue::UInt16(code) = enc.codes.get_scalar(r) else {
                panic!("expected UInt16 code");
            };
            assert_eq!(enc.labels.get_scalar(usize::from(code)), *expected);
        }
        drop(enc);
        assert_eq!(pool.reserved_bytes(), 0);

        // 2. Low-cardinality column with a large max_labels ceiling must succeed in a tight pool
        //    instead of eagerly reserving scratch for all `max_labels`.
        let low_rows: Vec<_> = (0..4_096)
            .map(|i| ScalarValue::Utf8(format!("low_cardinality_category_{:02}", i % 10)))
            .collect();
        let low_flat = Vector::from_scalars(&DataType::Utf8, &low_rows).unwrap();
        let tight_pool = crate::MemoryPool::new(192 * 1024);
        let enc = encode(&low_flat, 200_000, false, Some(tight_pool.clone())).unwrap();
        assert_eq!(enc.code_type, DataType::UInt8);
        assert_eq!(enc.labels.len(), 10);
        drop(enc);
        assert_eq!(tight_pool.reserved_bytes(), 0);
    }
}
