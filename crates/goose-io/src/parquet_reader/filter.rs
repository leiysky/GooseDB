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

mod shifted;

use std::collections::HashMap;

use goose_ir::split_conjunction;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use parquet::file::metadata::FileMetaData;
use parquet::file::metadata::RowGroupMetaData;

use super::metadata::extract_rg_col_stats_with_order;
use crate::parquet_decoder::EarlyPredicate;
use crate::runtime_filter::RuntimeFilter;
use crate::runtime_filter::RuntimeFilterKind;
use crate::stats::ColumnStats;
use crate::table_source::AdaptiveFilterFeedback;

/// Metadata bounds were normalized to the table schema when the footer was cached.
/// Missing, incompatible or reversed bounds cannot exclude a row group.
pub(super) fn sparse_keys_exclude(keys: &[i64], low: &ScalarValue, high: &ScalarValue) -> bool {
    let (low, high) = match (low, high) {
        (ScalarValue::Int32(a), ScalarValue::Int32(b)) => (i64::from(*a), i64::from(*b)),
        (ScalarValue::Int64(a), ScalarValue::Int64(b)) => (*a, *b),
        _ => return false,
    };
    low <= high
        && keys
            .get(keys.partition_point(|k| *k < low))
            .is_none_or(|k| *k > high)
}

pub(super) struct SparseRowGroups<'a>(Vec<(usize, &'a [i64])>);

impl<'a> SparseRowGroups<'a> {
    pub(super) fn new(schema: &Schema, filters: &'a [RuntimeFilter]) -> Self {
        Self(
            filters
                .iter()
                .filter_map(|filter| {
                    let index = schema.index_of(&filter.column_name)?;
                    let keys = filter.sorted_integer_keys(&schema.field(index).data_type)?;
                    Some((index, keys))
                })
                .collect(),
        )
    }

    pub(super) fn excludes(&self, columns: &[Option<ColumnStats>]) -> bool {
        self.0.iter().any(|&(index, keys)| {
            columns
                .get(index)
                .and_then(Option::as_ref)
                .is_some_and(|stats| {
                    stats
                        .min
                        .as_ref()
                        .zip(stats.max.as_ref())
                        .is_some_and(|(lo, hi)| sparse_keys_exclude(keys, lo, hi))
                })
        })
    }
}

pub(super) struct FilterStage {
    pub(super) col_idx: usize,
    pub(super) output_pos: Option<usize>,
    pub(super) est_selectivity: f64,
    pub(super) compressed_bytes: i64,
    pub(super) preds: Vec<EarlyPredicate>,
}

pub(super) fn expr_only_uses_schema(expr: &Expr, schema: &Schema) -> bool {
    let mut cols = std::collections::HashSet::new();
    expr.referenced_columns(&mut cols);
    cols.iter().all(|name| schema.index_of(name).is_some())
}

fn scalar_compatible_with_col(sv: &ScalarValue, dt: &DataType) -> bool {
    match (sv, dt) {
        (ScalarValue::Boolean(_), DataType::Boolean)
        | (ScalarValue::Binary(_), DataType::Binary) => true,
        _ if dt.is_integer() && sv.data_type() == *dt => true,
        (ScalarValue::Int32(_) | ScalarValue::Int64(_), DataType::Int32 | DataType::Int64) => true,
        (ScalarValue::Date32(_), DataType::Date32) => true,
        (ScalarValue::TimestampMicros(_), DataType::TimestampMicros) => true,
        (ScalarValue::Float32(v), DataType::Float32) => !v.is_nan(),
        (ScalarValue::Float64(v), DataType::Float64) => !v.is_nan(),
        (ScalarValue::Float32(v), DataType::Float64) => !v.is_nan(),
        (ScalarValue::Int32(_) | ScalarValue::Int64(_), DataType::Float64) => true,
        (ScalarValue::Decimal128(_, _, s), DataType::Decimal(_, scale)) => s == scale,
        (ScalarValue::Utf8(_), DataType::Utf8) => true,
        _ => false,
    }
}

fn comparison(expr: &Expr) -> Option<(&str, BinaryOp, &ScalarValue)> {
    let Expr::BinaryExpr {
        left, op, right, ..
    } = expr
    else {
        return None;
    };
    if !op.is_comparison() {
        return None;
    }
    match (left.as_ref(), right.as_ref()) {
        (Expr::Column { name, .. }, Expr::Literal(v)) if !v.is_null() => Some((name, *op, v)),
        (Expr::Literal(v), Expr::Column { name, .. }) if !v.is_null() => {
            Some((name, op.flip_comparison()?, v))
        }
        _ => None,
    }
}

// Use the same recognizer to promise exact evaluation and to build each scan stage.
fn column_predicate(expr: &Expr) -> Option<(&str, EarlyPredicate)> {
    match expr {
        Expr::BinaryExpr {
            op: BinaryOp::Or, ..
        } => {
            let mut column = None;
            let mut values = Vec::new();
            for arm in goose_ir::stats::disjunction_arms(expr) {
                let (name, op, lit) = comparison(arm)?;
                if op != BinaryOp::Eq || column.is_some_and(|previous| previous != name) {
                    return None;
                }
                column = Some(name);
                values.push(lit.clone());
            }
            Some((column?, EarlyPredicate::InSet(values)))
        }
        Expr::BinaryExpr { .. } => {
            let (name, op, lit) = comparison(expr)?;
            Some((
                name,
                EarlyPredicate::Cmp {
                    op,
                    lit: lit.clone(),
                },
            ))
        }
        Expr::IsNull(value) | Expr::IsNotNull(value) => {
            let Expr::Column { name, .. } = value.as_ref() else {
                return None;
            };
            Some((
                name,
                if matches!(expr, Expr::IsNull(_)) {
                    EarlyPredicate::IsNull
                } else {
                    EarlyPredicate::IsNotNull
                },
            ))
        }
        Expr::Between {
            expr,
            low,
            high,
            negated: false,
        } => match (expr.as_ref(), low.as_ref(), high.as_ref()) {
            (Expr::Column { name, .. }, Expr::Literal(low), Expr::Literal(high))
                if !low.is_null() && !high.is_null() =>
            {
                Some((
                    name,
                    EarlyPredicate::Between {
                        low: low.clone(),
                        high: high.clone(),
                    },
                ))
            }
            _ => None,
        },
        Expr::InList {
            expr,
            list,
            negated: false,
        } if !list.is_empty() => {
            let Expr::Column { name, .. } = expr.as_ref() else {
                return None;
            };
            let vals = list
                .iter()
                .map(|item| match item {
                    Expr::Literal(v) if !v.is_null() => Some(v.clone()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            Some((name, EarlyPredicate::InSet(vals)))
        }
        Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        } => literal_like(expr, EarlyPredicate::NotLike),
        Expr::ScalarFunction { .. } => literal_like(expr, EarlyPredicate::Like),
        _ => None,
    }
}

fn literal_like(
    expr: &Expr,
    predicate: fn(String) -> EarlyPredicate,
) -> Option<(&str, EarlyPredicate)> {
    let Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::Like,
        args,
        ..
    } = expr
    else {
        return None;
    };
    match args.as_slice() {
        [Expr::Column {
            name,
            data_type: DataType::Utf8,
            ..
        }, Expr::Literal(ScalarValue::Utf8(pattern))] => Some((name, predicate(pattern.clone()))),
        _ => None,
    }
}

pub(crate) fn parquet_supports_exact_filter(schema: &Schema, expr: &Expr) -> bool {
    if let Expr::BinaryExpr {
        op: BinaryOp::And,
        left,
        right,
        ..
    } = expr
    {
        return parquet_supports_exact_filter(schema, left)
            && parquet_supports_exact_filter(schema, right);
    }
    let Some((name, pred)) = column_predicate(expr) else {
        return false;
    };
    let Some(field) = schema.field_by_name(name) else {
        return false;
    };
    let compatible = |v: &ScalarValue| scalar_compatible_with_col(v, &field.data_type);
    match pred {
        EarlyPredicate::Cmp { lit, .. } => compatible(&lit),
        EarlyPredicate::Between { low, high } => compatible(&low) && compatible(&high),
        EarlyPredicate::InSet(values) => values.iter().all(compatible),
        EarlyPredicate::Like(_) | EarlyPredicate::NotLike(_) => field.data_type == DataType::Utf8,
        EarlyPredicate::IsNull | EarlyPredicate::IsNotNull => true,
        EarlyPredicate::Runtime(_) => false,
    }
}

pub(crate) fn parquet_supports_exact_runtime_filter(schema: &Schema, rf: &RuntimeFilter) -> bool {
    if !rf.is_exact() {
        return false;
    }
    let Some(field) = schema.field_by_name(&rf.column_name) else {
        return false;
    };
    match &rf.kind {
        RuntimeFilterKind::Empty => true,
        RuntimeFilterKind::Int32 {
            exact_bitset: Some(_),
            ..
        }
        | RuntimeFilterKind::Int64 {
            exact_bitset: Some(_),
            ..
        } => match rf.logical_type() {
            Some(tag) => {
                *tag == field.data_type
                    && matches!(
                        (&rf.kind, tag),
                        (RuntimeFilterKind::Int32 { .. }, DataType::Date32)
                            | (
                                RuntimeFilterKind::Int64 { .. },
                                DataType::TimestampMicros | DataType::Decimal(..)
                            )
                    )
            }
            None => matches!(
                field.data_type,
                DataType::Int32 | DataType::Date32 | DataType::Int64
            ),
        },
        _ => false,
    }
}

/// Returns true when a stage filters an unprojected column using exclusively advisory
/// runtime filters (which a downstream join re-verifies), so it is safe to skip dynamically
/// if online feedback shows poor pruning selectivity.
#[inline]
pub(super) fn is_unprojected_advisory_stage(stage: &FilterStage) -> bool {
    stage.output_pos.is_none()
        && !stage.preds.is_empty()
        && stage
            .preds
            .iter()
            .all(|p| matches!(p, EarlyPredicate::Runtime(rf) if rf.is_advisory()))
}

/// Reorders filter stages online using empirical nanoseconds spent per eliminated row once
/// every stage has passed warmup, while always keeping zero-match (`est_selectivity == 0.0`) stages
/// first.
pub(super) fn reorder_stages_with_feedback(
    stages: &mut [FilterStage],
    feedback: Option<&AdaptiveFilterFeedback>,
) {
    if stages.len() < 2 {
        return;
    }
    let Some(fb) = feedback else {
        return;
    };
    if !stages
        .iter()
        .all(|s| fb.cost_per_eliminated_ns(s.col_idx).is_some())
    {
        return;
    }
    stages.sort_by_key(|s| {
        let is_empty = s.est_selectivity == 0.0;
        let score = fb.cost_per_eliminated_ns(s.col_idx).unwrap_or(u64::MAX / 2);
        (if is_empty { 0u8 } else { 1u8 }, score, s.col_idx)
    });
}

/// Only a filter checked again by a retained join may be deferred.
pub(super) fn defer_sparse_stage(stage: &FilterStage, survivors: Option<&[u32]>) -> bool {
    is_unprojected_advisory_stage(stage)
        // A retained hash join reads a bucket and a candidate key (two cache lines).
        // Compare its remaining probe traffic with the compressed chunk to decode.
        && survivors.is_some_and(|s| stage.compressed_bytes.max(0) as u64 > (s.len() as u64).saturating_mul(128))
}

pub(super) fn scan_runtime_filters(filters: &[RuntimeFilter]) -> Vec<&RuntimeFilter> {
    let mut kept: Vec<&RuntimeFilter> = Vec::with_capacity(filters.len());
    for rf in filters {
        if rf.is_advisory()
            && !rf.is_exact()
            && filters.iter().any(|other| {
                other.column_name == rf.column_name
                    && other.logical_type() == rf.logical_type()
                    && other.is_exact()
                    && other.estimated_selectivity <= rf.estimated_selectivity
            })
        {
            continue;
        }
        if rf.is_exact() {
            if let Some(prev) = kept.iter_mut().find(|p| {
                p.column_name == rf.column_name
                    && p.logical_type() == rf.logical_type()
                    && p.kind == rf.kind
            }) {
                if prev.is_advisory() && !rf.is_advisory() {
                    *prev = rf;
                }
                continue;
            }
        }
        kept.push(rf);
    }
    kept
}

fn build_name_to_col_idx(full_schema: &Schema) -> HashMap<&str, usize> {
    let mut name_to_col_idx = HashMap::with_capacity(full_schema.len());
    for (schema_idx, f) in full_schema.fields.iter().enumerate() {
        name_to_col_idx.insert(f.name.as_str(), schema_idx);
    }
    name_to_col_idx
}

fn for_each_early_predicate<'a>(
    runtime_filters: impl IntoIterator<Item = &'a RuntimeFilter>,
    scan_filters: &[Expr],
    name_to_col_idx: &HashMap<&str, usize>,
    mut derived: impl FnMut(&Expr) -> Option<(usize, EarlyPredicate)>,
    mut on_pred: impl FnMut(usize, EarlyPredicate),
) {
    for rf in runtime_filters {
        if let Some(&idx) = name_to_col_idx.get(rf.column_name.as_str()) {
            on_pred(idx, EarlyPredicate::Runtime(rf.clone()));
        }
    }
    for f in scan_filters {
        for conj in split_conjunction(f.clone()) {
            if let Some((name, predicate)) = column_predicate(&conj) {
                if let Some(&idx) = name_to_col_idx.get(name) {
                    on_pred(idx, predicate);
                }
            } else if let Some((idx, predicate)) = derived(&conj) {
                on_pred(idx, predicate);
            }
        }
    }
}

fn cmp_int_interval(
    op: BinaryOp,
    lit: &ScalarValue,
    dt: Option<&DataType>,
) -> Option<(i128, i128)> {
    let v = scalar_as_i128(lit, dt)?;
    match op {
        BinaryOp::Eq => Some((v, v)),
        BinaryOp::Lt => Some((i128::MIN, v.saturating_sub(1))),
        BinaryOp::LtEq => Some((i128::MIN, v)),
        BinaryOp::Gt => Some((v.saturating_add(1), i128::MAX)),
        BinaryOp::GtEq => Some((v, i128::MAX)),
        _ => None,
    }
}

fn pred_int_interval(pred: &EarlyPredicate, dt: &DataType) -> Option<(i128, i128)> {
    match pred {
        EarlyPredicate::Cmp { op, lit } => cmp_int_interval(*op, lit, Some(dt)),
        EarlyPredicate::Between { low, high } => Some((
            scalar_as_i128(low, Some(dt))?,
            scalar_as_i128(high, Some(dt))?,
        )),
        _ => None,
    }
}

pub(super) fn is_rg_tautology(
    pred: &EarlyPredicate,
    dt: &DataType,
    non_null: bool,
    col_stats: Option<&ColumnStats>,
) -> bool {
    if !non_null {
        return false;
    }
    match pred {
        EarlyPredicate::IsNotNull => true,
        EarlyPredicate::Cmp { op, lit } => {
            scalar_compatible_with_col(lit, dt) && covers_int_range(*op, lit, dt, col_stats)
        }
        EarlyPredicate::Runtime(rf) => covers_int_runtime_range(rf, dt, col_stats),
        _ => false,
    }
}

/// Combined continuous selectivity for all predicates on one column in a row group.
/// Discrete range bounds (`Cmp`/`Between` on integer, date/timestamp, or fixed-scale
/// decimal columns) on the same column are intersected into a single interval before
/// computing overlap against row-group min/max statistics.
fn stage_rg_selectivity(
    preds: &[EarlyPredicate],
    dt: &DataType,
    non_null: bool,
    col_stats: Option<&ColumnStats>,
) -> f64 {
    let rg_bounds = rg_int_bounds(col_stats, Some(dt));
    let stats_span = rg_bounds
        .filter(|&(lo, hi)| hi >= lo)
        .map(|(lo, hi)| hi.abs_diff(lo) as f64 + 1.0);
    let mut int_range: Option<(i128, i128)> = None;
    let mut sel = 1.0;
    for pred in preds {
        if rg_bounds.is_some() {
            if let Some((lo, hi)) = pred_int_interval(pred, dt) {
                int_range = Some(match int_range {
                    Some((a, b)) => (a.max(lo), b.min(hi)),
                    None => (lo, hi),
                });
                continue;
            }
        }
        sel *= match pred {
            EarlyPredicate::Runtime(rf) => estimate_rf_rg_selectivity(rf, col_stats),
            EarlyPredicate::IsNull => {
                if non_null {
                    0.0
                } else {
                    0.04
                }
            }
            EarlyPredicate::IsNotNull => 0.96,
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq, ..
            } => 0.01,
            EarlyPredicate::Cmp { .. } | EarlyPredicate::Like(_) | EarlyPredicate::NotLike(_) => {
                0.5
            }
            EarlyPredicate::Between { .. } => 0.25,
            EarlyPredicate::InSet(vals) => {
                if vals.is_empty() {
                    0.0
                } else {
                    match stats_span {
                        Some(span) if span > 0.0 => (vals.len() as f64 / span).clamp(1e-6, 1.0),
                        _ => (vals.len() as f64 * 0.02).clamp(1e-5, 0.5),
                    }
                }
            }
        };
    }
    if let (Some((rg_lo, rg_hi)), Some((lo, hi))) = (rg_bounds, int_range) {
        sel *= estimate_rg_int_overlap(rg_lo, rg_hi, lo, hi);
    }
    sel.clamp(0.0, 1.0)
}

/// Relative per-row predicate work in machine words. Bitmaps and scalar bounds
/// check one word; blocked Blooms hash and probe three bits; string probes scan bytes.
fn pred_probe_words(pred: &EarlyPredicate) -> i64 {
    match pred {
        EarlyPredicate::Runtime(rf) => match &rf.kind {
            RuntimeFilterKind::Empty => 0,
            RuntimeFilterKind::Int32 {
                exact_bitset,
                bloom,
                ..
            }
            | RuntimeFilterKind::Int64 {
                exact_bitset,
                bloom,
                ..
            } => {
                if exact_bitset.is_some() {
                    1
                } else if bloom.is_some() {
                    4
                } else {
                    1
                }
            }
            RuntimeFilterKind::Utf8 { .. } => 6,
            RuntimeFilterKind::Range { .. } => 1,
        },
        EarlyPredicate::IsNull | EarlyPredicate::IsNotNull => 0,
        EarlyPredicate::Cmp { .. } | EarlyPredicate::Between { .. } => 1,
        EarlyPredicate::InSet(vals) => {
            if vals.len() <= 4 {
                1
            } else {
                2
            }
        }
        EarlyPredicate::Like(_) | EarlyPredicate::NotLike(_) => 6,
    }
}

pub(super) fn collect_early_stages(
    proj_indices: &[usize],
    full_schema: &Schema,
    rg_meta: &RowGroupMetaData,
    file_meta: Option<&FileMetaData>,
    runtime_filters: &[RuntimeFilter],
    scan_filters: &[Expr],
) -> Vec<FilterStage> {
    let name_to_col_idx = build_name_to_col_idx(full_schema);
    let mut col_idx_to_out_pos: HashMap<usize, usize> = HashMap::with_capacity(proj_indices.len());
    for (pos, &schema_idx) in proj_indices.iter().enumerate() {
        col_idx_to_out_pos.entry(schema_idx).or_insert(pos);
    }

    let mut cached_stats: HashMap<usize, (bool, Option<ColumnStats>)> = HashMap::new();
    let mut grouped: HashMap<usize, Vec<EarlyPredicate>> = HashMap::new();
    let push_pred = |col_idx: usize, pred: EarlyPredicate| {
        let dt = &full_schema.field(col_idx).data_type;
        let (non_null, col_stats) = cached_stats.entry(col_idx).or_insert_with(|| {
            let col_order = file_meta.map(|meta| meta.column_order(col_idx));
            let column = rg_meta.column(col_idx);
            let non_null = column.column_descr().max_def_level() == 0
                || column.statistics().and_then(|s| s.null_count_opt()) == Some(0);
            let stats = extract_rg_col_stats_with_order(rg_meta, col_idx, dt, col_order);
            (non_null, stats)
        });
        if is_rg_tautology(&pred, dt, *non_null, col_stats.as_ref()) {
            return;
        }
        grouped.entry(col_idx).or_default().push(pred);
    };

    for_each_early_predicate(
        scan_runtime_filters(runtime_filters),
        scan_filters,
        &name_to_col_idx,
        |expr| shifted::at_row_group(expr, full_schema, rg_meta, file_meta?),
        push_pred,
    );

    let mut stages: Vec<FilterStage> = grouped
        .into_iter()
        .map(|(col_idx, mut preds)| {
            let (non_null, col_stats) = cached_stats
                .get(&col_idx)
                .map(|(nn, st)| (*nn, st.as_ref()))
                .unwrap_or((false, None));
            let dt = &full_schema.field(col_idx).data_type;
            if preds.len() > 1 {
                preds.sort_by_key(|p| {
                    let sel =
                        stage_rg_selectivity(std::slice::from_ref(p), dt, non_null, col_stats);
                    let work = pred_probe_words(p).max(1) as f64;
                    let reject = (1.0 - sel).max(0.0);
                    let cost = if reject > 0.0 {
                        work / reject
                    } else {
                        f64::INFINITY
                    };
                    (sel > 0.0, cost.to_bits())
                });
            }
            FilterStage {
                col_idx,
                output_pos: col_idx_to_out_pos.get(&col_idx).copied(),
                est_selectivity: stage_rg_selectivity(&preds, dt, non_null, col_stats),
                compressed_bytes: rg_meta.column(col_idx).compressed_size(),
                preds,
            }
        })
        .collect();
    if stages.len() > 1 {
        let rg_rows = rg_meta.num_rows().max(0);
        stages.sort_by_key(|s| {
            let column = rg_meta.column(s.col_idx);
            let probe_words: i64 = s.preds.iter().map(pred_probe_words).sum();
            let probe_bytes =
                rg_rows.saturating_mul(probe_words.saturating_mul(size_of::<u64>() as i64));
            let work = (s.compressed_bytes.max(0) as f64)
                + (column.uncompressed_size().max(0) as f64)
                + (probe_bytes.max(0) as f64);
            let reject = (1.0 - s.est_selectivity).max(0.0);
            let cost = if reject > 0.0 {
                work / reject
            } else {
                f64::INFINITY
            };
            (s.est_selectivity > 0.0, cost.to_bits(), s.col_idx)
        });
    }
    stages
}

/// Extracts `(table_col_idx, predicates)` for exact scan & runtime filter evaluation
/// against an already-adapted `RowVector` (e.g. evolved Iceberg files or equality deletes).
pub(crate) fn collect_table_early_predicates(
    full_schema: &Schema,
    runtime_filters: &[RuntimeFilter],
    scan_filters: &[Expr],
) -> Vec<(usize, Vec<EarlyPredicate>)> {
    let name_to_col_idx = build_name_to_col_idx(full_schema);
    let mut grouped: HashMap<usize, Vec<EarlyPredicate>> = HashMap::new();
    for_each_early_predicate(
        runtime_filters,
        scan_filters,
        &name_to_col_idx,
        |_| None,
        |col_idx, pred| {
            grouped.entry(col_idx).or_default().push(pred);
        },
    );
    let mut out: Vec<(usize, Vec<EarlyPredicate>)> = grouped.into_iter().collect();
    out.sort_by_key(|(col_idx, _)| *col_idx);
    out
}

fn scalar_as_i128(sv: &ScalarValue, dt: Option<&DataType>) -> Option<i128> {
    if let Some(target @ DataType::Decimal(..)) = dt {
        let cast = if sv.data_type() == *target {
            sv.clone()
        } else {
            sv.cast_to(target).ok()?
        };
        return match cast {
            ScalarValue::Decimal128(v, ..)
                if cast
                    .sql_partial_cmp(sv)
                    .is_some_and(std::cmp::Ordering::is_eq) =>
            {
                Some(v)
            }
            _ => None,
        };
    }
    match sv {
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => Some(*v as i128),
        ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => Some(*v as i128),
        ScalarValue::Decimal128(v, ..) if dt.is_none() => Some(*v),
        _ => None,
    }
}

fn rg_int_bounds(col_stats: Option<&ColumnStats>, dt: Option<&DataType>) -> Option<(i128, i128)> {
    let st = col_stats?;
    let min = st.min.as_ref()?;
    let max = st.max.as_ref()?;
    if min.data_type() != max.data_type() {
        return None;
    }
    let lo = scalar_as_i128(min, dt)?;
    let hi = scalar_as_i128(max, dt)?;
    (hi >= lo).then_some((lo, hi))
}

/// A range-only integer runtime filter passes every value within its bounds. Exact
/// bitsets and Bloom filters can still reject such a value, and `Empty` rejects all.
fn covers_int_runtime_range(
    rf: &RuntimeFilter,
    dt: &DataType,
    stats: Option<&ColumnStats>,
) -> bool {
    let (min, max) = match &rf.kind {
        RuntimeFilterKind::Int32 {
            min,
            max,
            exact_bitset: None,
            bloom: None,
        } => (i128::from(*min), i128::from(*max)),
        RuntimeFilterKind::Int64 {
            min,
            max,
            exact_bitset: None,
            bloom: None,
        } => (i128::from(*min), i128::from(*max)),
        _ => return false,
    };
    // Decimal statistics are unscaled, so the bounds must carry the column's scale.
    if matches!(dt, DataType::Decimal(..)) && rf.logical_type() != Some(dt) {
        return false;
    }
    rg_int_bounds(stats, Some(dt)).is_some_and(|(lo, hi)| min <= lo && hi <= max)
}

/// The estimated pass rate can round to one even when an endpoint fails the predicate.
fn covers_int_range(
    op: BinaryOp,
    lit: &ScalarValue,
    dt: &DataType,
    stats: Option<&ColumnStats>,
) -> bool {
    let Some(((lo, hi), value)) = rg_int_bounds(stats, Some(dt)).zip(scalar_as_i128(lit, Some(dt)))
    else {
        return false;
    };
    match op {
        BinaryOp::Lt => hi < value,
        BinaryOp::LtEq => hi <= value,
        BinaryOp::Gt => lo > value,
        BinaryOp::GtEq => lo >= value,
        _ => false,
    }
}

fn estimate_rg_int_overlap(rg_lo: i128, rg_hi: i128, pred_lo: i128, pred_hi: i128) -> f64 {
    if rg_hi < rg_lo || pred_hi < pred_lo || pred_hi < rg_lo || pred_lo > rg_hi {
        return 0.0;
    }
    let ov_lo = rg_lo.max(pred_lo);
    let ov_hi = rg_hi.min(pred_hi);
    let rg_span = rg_hi.abs_diff(rg_lo) as f64 + 1.0;
    let ov_span = ov_hi.abs_diff(ov_lo) as f64 + 1.0;
    (ov_span / rg_span).clamp(1e-6, 1.0)
}

fn estimate_int_rf_selectivity(
    estimated_selectivity: f64,
    min: i128,
    max: i128,
    has_exact_or_bloom: bool,
    col_stats: Option<&ColumnStats>,
) -> f64 {
    let clamped = estimated_selectivity.clamp(1e-6, 1.0);
    if let Some((rg_lo, rg_hi)) = rg_int_bounds(col_stats, None) {
        let range_sel = estimate_rg_int_overlap(rg_lo, rg_hi, min, max);
        return if has_exact_or_bloom {
            range_sel.min(clamped)
        } else {
            range_sel
        };
    }
    clamped
}

pub(super) fn estimate_rf_rg_selectivity(
    rf: &RuntimeFilter,
    col_stats: Option<&ColumnStats>,
) -> f64 {
    match &rf.kind {
        RuntimeFilterKind::Empty => 0.0,
        RuntimeFilterKind::Int32 {
            min,
            max,
            exact_bitset,
            bloom,
        } => estimate_int_rf_selectivity(
            rf.estimated_selectivity,
            i128::from(*min),
            i128::from(*max),
            exact_bitset.is_some() || bloom.is_some(),
            col_stats,
        ),
        RuntimeFilterKind::Int64 {
            min,
            max,
            exact_bitset,
            bloom,
        } => estimate_int_rf_selectivity(
            rf.estimated_selectivity,
            i128::from(*min),
            i128::from(*max),
            exact_bitset.is_some() || bloom.is_some(),
            col_stats,
        ),
        RuntimeFilterKind::Utf8 { .. } | RuntimeFilterKind::Range { .. } => {
            rf.estimated_selectivity.clamp(1e-6, 1.0)
        }
    }
}

#[cfg(test)]
pub(super) fn estimate_cmp_rg_selectivity(
    op: BinaryOp,
    lit: &ScalarValue,
    col_stats: Option<&ColumnStats>,
) -> Option<f64> {
    if op == BinaryOp::Eq {
        return None;
    }
    let (rg_lo, rg_hi) = rg_int_bounds(col_stats, None)?;
    let (lo, hi) = cmp_int_interval(op, lit, None)?;
    Some(estimate_rg_int_overlap(rg_lo, rg_hi, lo, hi))
}

fn push_unique_col(out: &mut Vec<usize>, col_idx: usize) {
    if !out.contains(&col_idx) {
        out.push(col_idx);
    }
}

/// Adaptive column prefetch planner for a surviving row group:
/// - If unfiltered or expected surviving rows per RG `>= 1.0`: prefetch ALL filter + projected
///   columns in ONE coalesced/parallel lookahead batch (hides 100% of TTFB while CPU still does
///   staged late materialization).
/// - If ultra-selective (`expected_surviving < 1.0`): prefetch only the prefix of filter stages
///   needed to drop expected surviving rows below `1.0`, withholding payload columns so zero-match
///   row groups never transfer payload bytes.
pub(super) fn select_prefetch_columns(
    proj_indices: &[usize],
    stages: &[FilterStage],
    rg_rows: usize,
) -> Vec<usize> {
    select_prefetch_columns_with_feedback(proj_indices, stages, rg_rows, None)
}

pub(super) fn select_prefetch_columns_with_feedback(
    proj_indices: &[usize],
    stages: &[FilterStage],
    rg_rows: usize,
    feedback: Option<&AdaptiveFilterFeedback>,
) -> Vec<usize> {
    let mut cols = Vec::with_capacity(proj_indices.len() + stages.len());
    if stages.is_empty() {
        for &ci in proj_indices {
            push_unique_col(&mut cols, ci);
        }
        return cols;
    }

    let stage_sel = |s: &FilterStage| {
        feedback
            .and_then(|fb| fb.observed_pass_rate(s.col_idx))
            .unwrap_or(s.est_selectivity)
    };
    let combined_sel: f64 = stages.iter().map(stage_sel).product();
    let expected_surviving = combined_sel * (rg_rows as f64);
    if expected_surviving >= 1.0 {
        for stage in stages {
            push_unique_col(&mut cols, stage.col_idx);
        }
        for &ci in proj_indices {
            push_unique_col(&mut cols, ci);
        }
        return cols;
    }

    // Ultra-selective regime: prefetch only filter columns up to the stage that drops E[rows] < 1.0
    let mut running_expected = rg_rows as f64;
    for stage in stages {
        push_unique_col(&mut cols, stage.col_idx);
        running_expected *= stage_sel(stage);
        if running_expected < 1.0 {
            break;
        }
    }
    cols
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use goose_vector::BloomFilter;

    use super::*;

    #[test]
    fn covered_range_only_runtime_filters_are_row_group_tautologies() {
        let int32 = DataType::Int32;
        let stats = |lo: i32, hi: i32| ColumnStats {
            min: Some(ScalarValue::Int32(lo)),
            max: Some(ScalarValue::Int32(hi)),
            null_count: Some(0),
        };
        let runtime = |rf: &RuntimeFilter| EarlyPredicate::Runtime(rf.clone());
        let range = RuntimeFilter::from_i32_range("k", 0, 100, 0.5);
        let inside = stats(10, 90);
        assert!(is_rg_tautology(
            &runtime(&range),
            &int32,
            true,
            Some(&inside)
        ));
        let whole = stats(0, 100);
        assert!(is_rg_tautology(
            &runtime(&range),
            &int32,
            true,
            Some(&whole)
        ));
        // A NULL never passes the filter.
        assert!(!is_rg_tautology(
            &runtime(&range),
            &int32,
            false,
            Some(&inside)
        ));
        for (lo, hi) in [(-1, 90), (10, 101), (-5, 105)] {
            assert!(!is_rg_tautology(
                &runtime(&range),
                &int32,
                true,
                Some(&stats(lo, hi))
            ));
        }
        assert!(!is_rg_tautology(&runtime(&range), &int32, true, None));

        let mut bloom = range.clone();
        bloom.kind = RuntimeFilterKind::Int32 {
            min: 0,
            max: 100,
            exact_bitset: None,
            bloom: Some(Arc::new(BloomFilter::from_blocks(Arc::new(vec![
                u64::MAX;
                8
            ])))),
        };
        assert!(!is_rg_tautology(
            &runtime(&bloom),
            &int32,
            true,
            Some(&inside)
        ));
        let keys: Vec<i32> = (0..=100).collect();
        let exact = RuntimeFilter::from_i32_keys("k", &keys);
        assert!(matches!(
            exact.kind,
            RuntimeFilterKind::Int32 {
                exact_bitset: Some(_),
                ..
            }
        ));
        assert!(!is_rg_tautology(
            &runtime(&exact),
            &int32,
            true,
            Some(&inside)
        ));
        let mut empty = range.clone();
        empty.kind = RuntimeFilterKind::Empty;
        assert!(!is_rg_tautology(
            &runtime(&empty),
            &int32,
            true,
            Some(&inside)
        ));

        // A wider filter covers a narrower column.
        let wide = RuntimeFilter::from_i64_range("k", -(1 << 40), 1 << 40, 0.5);
        assert!(is_rg_tautology(
            &runtime(&wide),
            &int32,
            true,
            Some(&inside)
        ));
        let int64 = ColumnStats {
            min: Some(ScalarValue::Int64(-(1 << 40))),
            max: Some(ScalarValue::Int64(1 << 40)),
            null_count: Some(0),
        };
        assert!(is_rg_tautology(
            &runtime(&wide),
            &DataType::Int64,
            true,
            Some(&int64)
        ));
        let narrow = RuntimeFilter::from_i64_range("k", 0, 1 << 40, 0.5);
        assert!(!is_rg_tautology(
            &runtime(&narrow),
            &DataType::Int64,
            true,
            Some(&int64)
        ));

        // Unscaled decimal bounds need the column's scale.
        let decimal = DataType::Decimal(10, 2);
        let cents = ColumnStats {
            min: Some(ScalarValue::Decimal128(1_000, 10, 2)),
            max: Some(ScalarValue::Decimal128(9_000, 10, 2)),
            null_count: Some(0),
        };
        let scaled = RuntimeFilter::from_int_domain("k", &decimal, 0, 10_000, None, 0.5).unwrap();
        assert!(is_rg_tautology(
            &runtime(&scaled),
            &decimal,
            true,
            Some(&cents)
        ));
        let untagged = RuntimeFilter::from_i64_range("k", 0, 10_000, 0.5);
        assert!(!is_rg_tautology(
            &runtime(&untagged),
            &decimal,
            true,
            Some(&cents)
        ));
    }

    #[test]
    fn intra_column_stage_sorts_more_selective_runtime_filter_first() {
        use parquet::data_type::Int64Type;
        use parquet::file::metadata::ParquetMetaDataReader;
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let pq_schema = Arc::new(parse_message_type("message m { REQUIRED INT64 k; }").unwrap());
        let mut buf = Vec::new();
        {
            let mut w = SerializedFileWriter::new(
                &mut buf,
                pq_schema,
                Arc::new(WriterProperties::default()),
            )
            .unwrap();
            let mut rg = w.next_row_group().unwrap();
            let mut col = rg.next_column().unwrap().unwrap();
            let vals: Vec<i64> = (0..1000).collect();
            col.typed::<Int64Type>()
                .write_batch(&vals, None, None)
                .unwrap();
            col.close().unwrap();
            rg.close().unwrap();
            w.close().unwrap();
        }
        let meta = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(buf))
            .unwrap();
        let schema = Schema::new(vec![goose_ir::Field::new("k", DataType::Int64, false)]);
        let keys_wide: Vec<i64> = (0..600).collect();
        let keys_tight: Vec<i64> = (0..40).collect();
        let rf_wide = RuntimeFilter::from_i64_keys("k", &keys_wide).with_selectivity(0.60);
        let rf_tight = RuntimeFilter::from_i64_keys("k", &keys_tight).with_selectivity(0.04);

        let stages = collect_early_stages(
            &[0],
            &schema,
            meta.row_group(0),
            Some(meta.file_metadata()),
            &[rf_wide, rf_tight],
            &[],
        );
        assert_eq!(stages.len(), 1);
        assert_eq!(stages[0].preds.len(), 2);
        let EarlyPredicate::Runtime(first) = &stages[0].preds[0] else {
            panic!("expected runtime filter first");
        };
        assert!((first.estimated_selectivity - 0.04).abs() < 1e-6);
    }
}
