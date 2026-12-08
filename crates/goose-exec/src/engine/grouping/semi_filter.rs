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

//! Group-key semi-filter insertion, gated on row-count bounds and expression
//! infallibility.

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;

use super::bare_column_index;
use super::GroupingRequest;
use crate::engine::pipeline::UnionSemiFilterSpec;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggMode;

fn source_schema_and_bound(source: &PipelineSource<'_>) -> Option<(Schema, u64)> {
    match source {
        PipelineSource::Table {
            source,
            output_schema,
            ..
        } => Some((
            output_schema.as_ref().clone(),
            source.row_count_upper_bound()?,
        )),
        PipelineSource::Materialized {
            batches, schema, ..
        } => Some((schema.clone(), batches.num_rows() as u64)),
        _ => None,
    }
}

fn map_slot_backward(step: &StreamStep, prev_schema: &Schema, slot: usize) -> Option<usize> {
    match step {
        StreamStep::RuntimeFilter { .. }
        | StreamStep::Filter { .. }
        | StreamStep::UnionSemiFilter { .. } => Some(slot),
        StreamStep::Project { op, .. } => bare_column_index(op.exprs.get(slot)?, prev_schema),
        StreamStep::ElidedJoinProject { left_indices, .. } => match left_indices {
            Some(indices) => indices.get(slot).copied(),
            None => Some(slot),
        },
        StreamStep::HashJoinProbe {
            table,
            output_projection,
            ..
        } if matches!(
            table.join_type,
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::Inner
        ) =>
        {
            crate::planner::properties::join_input_slots(
                slot,
                prev_schema.len(),
                output_projection.as_ref(),
            )
            .0
        }
        _ => None,
    }
}

fn bounded_int_sum_fits(
    source: &PipelineSource<'_>,
    steps: &[StreamStep],
    schemas: &[Schema],
    arg: &Expr,
    out: &DataType,
    max_rows: u64,
) -> bool {
    let PipelineSource::Table {
        source: table_source,
        output_schema,
        ..
    } = source
    else {
        return false;
    };
    let Some(mut slot) = bare_column_index(arg, schemas.last().unwrap()) else {
        return false;
    };
    for idx in (0..steps.len()).rev() {
        let Some(prev) = map_slot_backward(&steps[idx], &schemas[idx], slot) else {
            return false;
        };
        slot = prev;
    }
    let Some((lo, hi)) = table_source.integer_bounds(&output_schema.field(slot).name) else {
        return false;
    };
    let rows = i128::from(max_rows);
    let (Some(min_sum), Some(max_sum)) = (rows.checked_mul(lo.min(0)), rows.checked_mul(hi.max(0)))
    else {
        return false;
    };
    match out {
        DataType::Int64 => min_sum >= i128::from(i64::MIN) && max_sum <= i128::from(i64::MAX),
        DataType::UInt64 => min_sum >= 0 && max_sum <= i128::from(u64::MAX),
        DataType::Decimal(p @ 1..=38, 0) => {
            let Some(limit) = 10_i128.checked_pow(u32::from(*p)).map(|v| v - 1) else {
                return false;
            };
            min_sum >= -limit && max_sum <= limit
        }
        _ => false,
    }
}

/// Inserts a disjunctive semi-filter on group keys into a `HashAgg(Single)` input
/// pipeline once row-count upper bounds and expression infallibility prove that
/// dropping non-matching groups cannot hide any projection, filter, or SUM overflow error.
pub(super) fn try_insert_group_semi_filter(
    source: &PipelineSource<'_>,
    steps: &mut Vec<StreamStep>,
    req: &GroupingRequest<'_, '_>,
    semi: UnionSemiFilterSpec,
) {
    if req.mode != HashAggMode::Single
        || !req.default_groups.is_empty()
        || req.positional_input.is_some()
        || semi.tables.is_empty()
        || semi.src_key_slots.is_empty()
    {
        return;
    }
    let raw_schema = req.input.schema();
    if !req
        .group_exprs
        .iter()
        .all(|g| goose_function::expr_is_infallible(g, Some(&raw_schema)))
    {
        return;
    }
    let mut input_key_slots = Vec::with_capacity(semi.src_key_slots.len());
    for &slot in &semi.src_key_slots {
        let Some(group_expr) = req.group_exprs.get(slot) else {
            return;
        };
        let Some(raw_slot) = bare_column_index(group_expr, &raw_schema) else {
            return;
        };
        if raw_schema.field(raw_slot).data_type != req.schema.field(slot).data_type {
            return;
        }
        input_key_slots.push(raw_slot);
    }
    let Some((src_schema, max_rows)) = source_schema_and_bound(source) else {
        return;
    };
    // Verify every step in the input pipeline preserves `<= max_rows` and is infallible,
    // while recording the exact schema at every boundary `0..=steps.len()`.
    let mut schemas = Vec::with_capacity(steps.len() + 1);
    schemas.push(src_schema);
    for step in steps.iter() {
        let cur_schema = schemas.last().unwrap();
        let next_schema = match step {
            StreamStep::RuntimeFilter { .. } | StreamStep::UnionSemiFilter { .. } => {
                cur_schema.clone()
            }
            StreamStep::Filter { op, .. } => {
                if !goose_function::expr_is_infallible(&op.predicate, Some(cur_schema)) {
                    return;
                }
                cur_schema.clone()
            }
            StreamStep::Project { op, .. } => {
                if !op
                    .exprs
                    .iter()
                    .all(|e| goose_function::expr_is_infallible(e, Some(cur_schema)))
                {
                    return;
                }
                op.output_schema.as_ref().clone()
            }
            StreamStep::ElidedJoinProject { output_schema, .. } => output_schema.as_ref().clone(),
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                residual_filter: None,
                output_schema,
                ..
            } if (matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
                || (table.join_type == JoinType::Inner
                    && (table.build_batch.num_rows == 0
                        || table.unique_integer_key_col().is_some())))
                && probe_keys
                    .iter()
                    .all(|k| goose_function::expr_is_infallible(k, Some(cur_schema))) =>
            {
                output_schema.as_ref().clone()
            }
            _ => return,
        };
        schemas.push(next_schema);
    }
    // Verify every aggregate expression cannot fail on dropped groups.
    for e in req.aggr_exprs {
        let expr = match e {
            Expr::Alias { expr, .. } => expr.as_ref(),
            e => e,
        };
        let Expr::Aggregate {
            func,
            args,
            filter,
            order_by,
            ..
        } = expr
        else {
            return;
        };
        if !args
            .iter()
            .all(|a| goose_function::expr_is_infallible(a, Some(&raw_schema)))
            || !filter
                .as_deref()
                .is_none_or(|f| goose_function::expr_is_infallible(f, Some(&raw_schema)))
            || !order_by.is_empty()
        {
            return;
        }
        match func {
            AggFunc::Count | AggFunc::Min | AggFunc::Max => {}
            AggFunc::Avg => {
                let Some(arg) = args.first() else {
                    return;
                };
                if !arg.data_type(&raw_schema).is_ok_and(|dt| {
                    matches!(
                        dt,
                        DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Float32
                            | DataType::Float64
                    )
                }) {
                    return;
                }
            }
            AggFunc::Sum => {
                let Some(arg) = args.first() else {
                    return;
                };
                let (Ok(src_dt), Ok(out_dt)) = (
                    arg.data_type(&raw_schema).map_err(|_| ()),
                    expr.data_type(&raw_schema).map_err(|_| ()),
                ) else {
                    return;
                };
                match (src_dt, out_dt) {
                    (DataType::Float32 | DataType::Float64, DataType::Float64) => {}
                    (src, out) => {
                        if goose_ir::properties::sum_bound(&src, &out, max_rows).is_none()
                            && !bounded_int_sum_fits(source, steps, &schemas, arg, &out, max_rows)
                        {
                            return;
                        }
                    }
                }
            }
            _ => return,
        }
    }

    // Push the semi-filter as early as possible across steps that preserve the bare key columns.
    let mut insert_at = steps.len();
    let mut cur_slots = input_key_slots;
    while insert_at > 0 {
        let step = &steps[insert_at - 1];
        let prev_schema = &schemas[insert_at - 1];
        let mapped: Option<Vec<usize>> = cur_slots
            .iter()
            .map(|&s| map_slot_backward(step, prev_schema, s))
            .collect();
        let Some(prev_slots) = mapped else {
            break;
        };
        cur_slots = prev_slots;
        insert_at -= 1;
    }
    // Keep cheap scan-side RuntimeFilter / Filter steps ahead of hash-table probes;
    // those steps preserve column slots identically.
    while matches!(
        steps.get(insert_at),
        Some(StreamStep::RuntimeFilter { .. } | StreamStep::Filter { .. })
    ) {
        insert_at += 1;
    }

    let insert_schema = &schemas[insert_at];
    let col_names: Vec<&str> = cur_slots
        .iter()
        .map(|&s| insert_schema.field(s).name.as_str())
        .collect();
    let name = format!(
        "UnionSemiFilterExec ([{}], tables={})",
        col_names.join(", "),
        semi.tables.len()
    );
    steps.insert(
        insert_at,
        StreamStep::UnionSemiFilter {
            tables: semi.tables,
            key_slots: cur_slots,
            metrics: OperatorMetrics::new_arc(),
            name,
        },
    );
}
