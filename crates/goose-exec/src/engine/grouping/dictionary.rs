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
mod encode;
mod rollup;
mod table;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use fastant::Instant;
use goose_ir::ColumnKey;
use goose_ir::DataType;
use goose_ir::JoinType;
use goose_vector::Vector;

use self::encode::EncodedColumn;
use self::encode::encode;
use self::encode::encode_with_drivers;
pub(in crate::engine) use self::rollup::drain_and_unify_rollup_input;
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
const PARALLEL_ENCODE_MIN_ROWS: usize = 65_536;
const PARALLEL_ENCODE_MIN_CHUNK_ROWS: usize = 16_384;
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
            batch.columns[dict.group_slot] = crate::operators::hash_agg::decode_dict_column(
                &batch.columns[dict.group_slot],
                &dict.labels,
            )?;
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

/// Whether `expr` may read `slot`. Any reference by the field's name also counts, so an
/// unresolved or ambiguous column conservatively keeps the payload in its SQL type.
fn reads_slot(expr: &Expr, schema: &Schema, slot: usize) -> bool {
    let field = schema.field(slot);
    let mut keys = HashSet::new();
    expr.referenced_keys_in(schema, &mut keys);
    keys.contains(&field.key())
        || keys
            .iter()
            .any(|key| matches!(key, ColumnKey::Name(name) if *name == field.name))
        || expr.any_expr(&mut |e| matches!(e, Expr::Column { name, .. } if *name == field.name))
}

/// Use the same structural payload-lineage check as deferred grouping. Every intermediate
/// step must pass the column through exactly once without consuming it as a key. Row
/// filters keep every input slot in place, so they qualify when they do not read the payload.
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
        match step {
            StreamStep::Filter { op, .. } => {
                if reads_slot(&op.predicate, schema, slot) {
                    return None;
                }
                slots.push(slot);
                continue;
            }
            StreamStep::NotIn(membership) => {
                let output = membership.output_schema();
                if membership.probe_slot() == slot || output.len() != schema.len() + 1 {
                    return None;
                }
                schema = output;
                slots.push(slot);
                continue;
            }
            _ => {}
        }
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
            PhysicalPlan::Filter { input, .. } => plan = input,
            PhysicalPlan::HashJoin {
                left,
                join_type: JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMarkIn,
                output_projection,
                ..
            } => {
                // Probe columns pass through in place. A mark column follows them.
                let (probe, _) =
                    join_input_slots(slot, left.schema_ref().len(), output_projection.as_ref());
                slot = probe?;
                plan = left;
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
            if build_rows >= PARALLEL_ENCODE_MIN_ROWS && ctx.config.num_drivers > 1 {
                candidates
                    .iter()
                    .map(|cand| {
                        let start = Instant::now();
                        let encoded = encode_with_drivers(
                            &table.build_batch.columns[cand.packed],
                            cand.max_labels,
                            cand.allow_inline,
                            ctx.memory_pool.clone(),
                            ctx.config.num_drivers,
                        );
                        (encoded, start.elapsed().as_micros())
                    })
                    .collect()
            } else if candidates.len() >= 2 && build_rows >= 4096 && ctx.config.num_drivers > 1 {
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
                    StreamStep::NotIn(membership) => membership.output_schema_mut(),
                    StreamStep::Filter { .. } => continue,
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
