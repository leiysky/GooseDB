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
    pub(super) sel_rank: u8,
    pub(super) sel_pct: u8,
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
/// every stage has passed warmup, while always keeping zero-match (`sel_rank == 0`) stages first.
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
        let is_empty = s.sel_rank == 0;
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

fn stage_pred_rank_pct(
    pred: &EarlyPredicate,
    col_idx: usize,
    full_schema: &Schema,
    rg_meta: &RowGroupMetaData,
    file_meta: Option<&FileMetaData>,
) -> Option<(u8, u8)> {
    let col_order = file_meta.map(|meta| meta.column_order(col_idx));
    let column = rg_meta.column(col_idx);
    let non_null = column.column_descr().max_def_level() == 0
        || column.statistics().and_then(|stats| stats.null_count_opt()) == Some(0);
    Some(match pred {
        EarlyPredicate::Runtime(rf) => {
            let col_stats = extract_rg_col_stats_with_order(
                rg_meta,
                col_idx,
                &full_schema.field(col_idx).data_type,
                col_order,
            );
            let eff_sel = estimate_rf_rg_selectivity(rf, col_stats.as_ref());
            if matches!(rf.kind, RuntimeFilterKind::Empty) || eff_sel == 0.0 {
                (0, 0)
            } else {
                let pct = (eff_sel.clamp(0.0, 1.0) * 100.0).round() as u8;
                let rank = if eff_sel < 0.15 { 1 } else { 4 };
                (rank, pct)
            }
        }
        EarlyPredicate::IsNull => (1, 4),
        EarlyPredicate::IsNotNull if non_null => return None,
        EarlyPredicate::IsNotNull => (6, 95),
        EarlyPredicate::Cmp {
            op: BinaryOp::Eq, ..
        } => (2, 10),
        EarlyPredicate::Cmp { op, lit } => {
            let col_stats = extract_rg_col_stats_with_order(
                rg_meta,
                col_idx,
                &full_schema.field(col_idx).data_type,
                col_order,
            );
            if non_null
                && scalar_compatible_with_col(lit, &full_schema.field(col_idx).data_type)
                && covers_int_range(*op, lit, col_stats.as_ref())
            {
                return None;
            }
            match estimate_cmp_rg_selectivity(*op, lit, col_stats.as_ref()) {
                Some(eff_sel) => {
                    let pct = (eff_sel.clamp(0.0, 1.0) * 100.0).round() as u8;
                    let rank = if eff_sel == 0.0 {
                        0
                    } else if eff_sel < 0.15 {
                        2
                    } else if eff_sel < 0.35 {
                        3
                    } else {
                        5
                    };
                    (rank, pct)
                }
                None => (5, 50),
            }
        }
        EarlyPredicate::Between { .. } => (3, 25),
        EarlyPredicate::Like(_) | EarlyPredicate::NotLike(_) => (4, 50),
        EarlyPredicate::InSet(vals) => {
            if vals.len() <= 1 {
                (2, 10)
            } else {
                (3, 25)
            }
        }
    })
}

/// Relative work for one decoded integer key. A bitmap checks one offset. A
/// blocked Bloom hashes the key and checks three bits in a single fetched word.
fn integer_probe_work(stage: &FilterStage) -> Option<i64> {
    let [EarlyPredicate::Runtime(rf)] = stage.preds.as_slice() else {
        return None;
    };
    match &rf.kind {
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
                Some(1)
            } else {
                bloom.as_ref().map(|_| 4)
            }
        }
        _ => None,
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

    let mut grouped: HashMap<usize, (u8, u8, Vec<EarlyPredicate>)> = HashMap::new();
    let push_pred = |col_idx: usize, pred: EarlyPredicate| {
        let Some((rank, pct)) =
            stage_pred_rank_pct(&pred, col_idx, full_schema, rg_meta, file_meta)
        else {
            return;
        };
        let entry = grouped.entry(col_idx).or_insert((rank, pct, Vec::new()));
        if (rank, pct) < (entry.0, entry.1) {
            entry.0 = rank;
            entry.1 = pct;
        }
        entry.2.push(pred);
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
        .map(|(col_idx, (sel_rank, sel_pct, preds))| {
            let compressed_bytes = rg_meta.column(col_idx).compressed_size();
            let output_pos = col_idx_to_out_pos.get(&col_idx).copied();
            FilterStage {
                col_idx,
                output_pos,
                sel_rank,
                sel_pct,
                compressed_bytes,
                preds,
            }
        })
        .collect();
    if stages.len() > 1 && stages.iter().all(|s| integer_probe_work(s).is_some()) {
        stages.sort_by_key(|s| {
            let column = rg_meta.column(s.col_idx);
            // Express the per-row predicate work in machine words alongside
            // compressed input and decoded page bytes. All stages see the same
            // group, so its row count cancels from expected rows eliminated.
            let probe_bytes = rg_meta.num_rows().saturating_mul(
                integer_probe_work(s).unwrap_or_default() * size_of::<u64>() as i64,
            );
            let work = s
                .compressed_bytes
                .saturating_add(column.uncompressed_size())
                .saturating_add(probe_bytes);
            let cost = work
                .saturating_mul(100)
                .checked_div(i64::from(100 - s.sel_pct))
                .unwrap_or(i64::MAX);
            (s.sel_rank != 0, cost, s.col_idx)
        });
    } else {
        stages.sort_by_key(|s| {
            (
                s.sel_rank,
                s.compressed_bytes.saturating_mul(i64::from(s.sel_pct)),
                s.compressed_bytes,
                s.col_idx,
            )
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

fn scalar_as_i128(sv: &ScalarValue) -> Option<i128> {
    match sv {
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => Some(*v as i128),
        ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => Some(*v as i128),
        _ => None,
    }
}

fn rg_int_bounds(col_stats: Option<&ColumnStats>) -> Option<(i128, i128)> {
    let st = col_stats?;
    let lo = scalar_as_i128(st.min.as_ref()?)?;
    let hi = scalar_as_i128(st.max.as_ref()?)?;
    (hi >= lo).then_some((lo, hi))
}

/// The estimated pass rate can round to one even when an endpoint fails the predicate.
fn covers_int_range(op: BinaryOp, lit: &ScalarValue, stats: Option<&ColumnStats>) -> bool {
    let Some(((lo, hi), value)) = rg_int_bounds(stats).zip(scalar_as_i128(lit)) else {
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
    let rg_span = (rg_hi - rg_lo) as f64 + 1.0;
    let ov_span = (ov_hi - ov_lo) as f64 + 1.0;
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
    if let Some((rg_lo, rg_hi)) = rg_int_bounds(col_stats) {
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

pub(super) fn estimate_cmp_rg_selectivity(
    op: BinaryOp,
    lit: &ScalarValue,
    col_stats: Option<&ColumnStats>,
) -> Option<f64> {
    let (rg_lo, rg_hi) = rg_int_bounds(col_stats)?;
    let v = scalar_as_i128(lit)?;
    match op {
        BinaryOp::Lt => Some(estimate_rg_int_overlap(rg_lo, rg_hi, i128::MIN, v - 1)),
        BinaryOp::LtEq => Some(estimate_rg_int_overlap(rg_lo, rg_hi, i128::MIN, v)),
        BinaryOp::Gt => Some(estimate_rg_int_overlap(rg_lo, rg_hi, v + 1, i128::MAX)),
        BinaryOp::GtEq => Some(estimate_rg_int_overlap(rg_lo, rg_hi, v, i128::MAX)),
        _ => None,
    }
}

fn estimate_stage_selectivity(stage: &FilterStage, col_stats: Option<&ColumnStats>) -> f64 {
    let stats_span: Option<f64> = rg_int_bounds(col_stats).map(|(lo, hi)| (hi - lo) as f64 + 1.0);

    let mut sel = 1.0f64;
    for pred in &stage.preds {
        let p = match pred {
            EarlyPredicate::Runtime(rf) => estimate_rf_rg_selectivity(rf, col_stats),
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq, ..
            } => match stats_span {
                Some(span) if span > 1.0 => (1.0 / span).clamp(1e-6, 0.25),
                _ => 0.01,
            },
            EarlyPredicate::Between { low, high } => {
                match (
                    rg_int_bounds(col_stats),
                    scalar_as_i128(low),
                    scalar_as_i128(high),
                ) {
                    (Some((rg_lo, rg_hi)), Some(lo), Some(hi)) => {
                        estimate_rg_int_overlap(rg_lo, rg_hi, lo, hi)
                    }
                    _ => 0.25,
                }
            }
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
            EarlyPredicate::Like(_) | EarlyPredicate::NotLike(_) => 0.5,
            EarlyPredicate::IsNull => 0.04,
            EarlyPredicate::IsNotNull => 0.96,
            EarlyPredicate::Cmp { op, lit } => {
                estimate_cmp_rg_selectivity(*op, lit, col_stats).unwrap_or(0.5)
            }
        };
        sel *= p;
    }
    sel.clamp(0.0, 1.0)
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
    rg_stats: &[Option<ColumnStats>],
) -> Vec<usize> {
    let mut cols = Vec::with_capacity(proj_indices.len() + stages.len());
    if stages.is_empty() {
        for &ci in proj_indices {
            push_unique_col(&mut cols, ci);
        }
        return cols;
    }

    let mut stage_sels = Vec::with_capacity(stages.len());
    let mut combined_sel = 1.0f64;
    for stage in stages {
        let s =
            estimate_stage_selectivity(stage, rg_stats.get(stage.col_idx).and_then(|o| o.as_ref()));
        stage_sels.push(s);
        combined_sel *= s;
    }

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
    for (stage, sel) in stages.iter().zip(stage_sels) {
        push_unique_col(&mut cols, stage.col_idx);
        running_expected *= sel;
        if running_expected < 1.0 {
            break;
        }
    }
    cols
}
