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

use std::collections::HashMap;
use std::collections::HashSet;

use crate::split_conjunction;
use crate::stats::estimate_filter_selectivity;
use crate::stats::estimate_predicate_selectivity;
use crate::stats::CardinalityEstimate;
use crate::stats::Estimate;
use crate::stats::Provenance;
use crate::stats::RowEstimate;
use crate::ColumnId;
use crate::Expr;
use crate::JoinType;
use crate::LogicalPlan;
use crate::StatisticsProvider;
use crate::TableScanSpec;
pub const DEFAULT_BASE_ROWS: f64 = 10_000.0;

mod join_risk;
pub use join_risk::price_join_uncertainty;
pub use join_risk::uncertain_join;
pub use join_risk::JoinEstimate;

/// Marginal key domain through direct projections only. Derived expressions
/// need their own statistics.
pub fn key_ndv_expr_with_ctes(
    p: &LogicalPlan,
    expr: &Expr,
    stats: &dyn StatisticsProvider,
    ctes: &HashMap<u64, &LogicalPlan>,
) -> Option<u64> {
    key_domain(p, expr, ctes, |t, c| stats.distinct_estimate(t, c))
        .map(super::Estimate::costing_value)
}

/// Propagate NDV evidence through direct column lineage. A literal predicate
/// gives a hard cap even when the source only supplied a statistical interval.
pub fn key_domain(
    p: &LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &LogicalPlan>,
    base: impl Fn(&str, &str) -> Option<super::Estimate<u64>>,
) -> Option<super::Estimate<u64>> {
    let origin = expression_origin(p, expr, ctes)?;
    if origin.filtered && origin.domain.is_none() {
        return None;
    }
    let source = base(origin.table, &origin.column);
    match origin.domain {
        None => source,
        Some(cap) => {
            let source_kind = super::Provenance::LiteralDomain;
            Some(source.map_or(
                super::Estimate::Upper {
                    limit: cap,
                    source: source_kind,
                },
                |value| value.restricted_to(cap, source_kind),
            ))
        }
    }
}

/// Storage origin of a direct output column, including passthrough aliases and inner joins.
pub fn source_column<'a>(p: &'a LogicalPlan, expr: &Expr) -> Option<(&'a str, String)> {
    let origin = expression_origin(p, expr, &HashMap::new())?;
    Some((origin.table, origin.column))
}

/// Range of the source key when its values still describe the join input.
pub fn key_range(
    plan: &LogicalPlan,
    key: &Expr,
    ctes: &HashMap<u64, &LogicalPlan>,
    stats: &dyn StatisticsProvider,
) -> Option<(crate::ScalarValue, crate::ScalarValue)> {
    let origin = expression_origin(plan, key, ctes)?;
    if origin.filtered || origin.null_padded || origin.domain.is_some() {
        return None;
    }
    let column = stats.column_stats(origin.table, &origin.column)?;
    let (lo, hi) = (column.min_value?, column.max_value?);
    lo.sql_partial_cmp(&hi)?.is_le().then_some((lo, hi))
}

/// Grouping can duplicate a key through a join, but only NULL padding can add a
/// value to the source domain. A row estimate or point sketch is not a hard cap.
fn group_bound(
    plan: &LogicalPlan,
    keys: &[Expr],
    stats: &dyn StatisticsProvider,
    ctes: &HashMap<u64, &LogicalPlan>,
) -> Option<u64> {
    let mut scans = HashMap::<*const TableScanSpec, u64>::new();
    let mut product = 1_u64;
    for key in keys {
        let origin = expression_origin(plan, key, ctes)?;
        let rows = stats.table_stats(origin.table)?.num_rows?.upper_bound()?;
        let limit = rows.checked_add(u64::from(origin.null_padded))?;
        if let Some(scan) = origin.tuple_scan {
            // Direct columns from the same scan occurrence form at most one
            // tuple per input row. Separate occurrences in a self join can mix.
            let entry = scans.entry(std::ptr::from_ref(scan)).or_default();
            *entry = (*entry).max(limit);
        } else {
            product = product.checked_mul(limit)?;
        }
    }
    scans.values().try_fold(product, |p, n| p.checked_mul(*n))
}

/// An upper bound on the number of distinct complete output tuples, derived
/// from the source occurrences of their projected columns.
pub fn distinct_tuple_bound(plan: &LogicalPlan, stats: &dyn StatisticsProvider) -> Option<u64> {
    let keys = plan
        .schema_ref()
        .fields
        .iter()
        .map(crate::col_ref)
        .collect::<Vec<_>>();
    group_bound(plan, &keys, stats, &HashMap::new())
}

fn expression_origin<'a>(
    p: &'a LogicalPlan,
    mut expr: &Expr,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> Option<ColumnOrigin<'a>> {
    while let Expr::Alias { expr: inner, .. } = expr {
        expr = inner;
    }
    let Expr::Column {
        id,
        qualifier,
        name,
        ..
    } = expr
    else {
        return None;
    };
    resolve_column_origin(p, *id, qualifier.as_deref(), name, ctes)
}

struct ColumnOrigin<'a> {
    tuple_scan: Option<&'a TableScanSpec>,
    table: &'a str,
    column: String,
    null_padded: bool,
    filtered: bool,
    domain: Option<u64>,
}

#[stacksafe::stacksafe]
fn resolve_column_origin<'a>(
    p: &'a LogicalPlan,
    id: ColumnId,
    qualifier: Option<&str>,
    name: &str,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> Option<ColumnOrigin<'a>> {
    match p {
        LogicalPlan::TableScan(spec) => {
            let proj = spec.projected_schema();
            let col_name = proj
                .resolve_column(id, qualifier, name)
                .map(|i| proj.field(i).name.as_str())
                .unwrap_or(name);
            Some(ColumnOrigin {
                tuple_scan: Some(spec),
                table: &spec.table_name,
                column: col_name.to_owned(),
                null_padded: false,
                filtered: false,
                domain: spec
                    .filters
                    .iter()
                    .filter_map(|f| super::literal_domain(f, col_name))
                    .min(),
            })
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let i = schema.resolve_column(id, qualifier, name)?;
            expression_origin(input, exprs.get(i)?, ctes)
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            schema,
            default_groups,
            ..
        } if default_groups.is_empty() => {
            let i = schema.resolve_column(id, qualifier, name)?;
            let mut origin = expression_origin(input, group_exprs.get(i)?, ctes)?;
            origin.null_padded = true; // Grouping changes the column's frequency distribution.
            Some(origin)
        }
        LogicalPlan::Expand {
            input,
            projections,
            schema,
        } => {
            let i = schema.resolve_column(id, qualifier, name)?;
            let mut source = None;
            for row in projections {
                match row.get(i)? {
                    Expr::Literal(v) if v.is_null() => {}
                    key @ Expr::Column { .. } if source.is_none_or(|other| other == key) => {
                        source = Some(key)
                    }
                    _ => return None,
                }
            }
            let mut origin = expression_origin(input, source?, ctes)?;
            // Expansion can independently null individual keys of the same tuple.
            origin.tuple_scan = None;
            origin.null_padded = true;
            Some(origin)
        }
        LogicalPlan::Unnest { input, .. } => {
            // Appended element and ordinality columns have no base-table domain.
            let pos = p.schema_ref().resolve_column(id, qualifier, name)?;
            join_column_origin(input, pos, false, ctes)
        }
        LogicalPlan::Limit { input, .. }
        | LogicalPlan::TopN { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Distinct { input } => {
            let i = input.schema().resolve_column(id, qualifier, name)?;
            join_column_origin(input, i, !matches!(p, LogicalPlan::Sort { .. }), ctes)
        }
        LogicalPlan::SubqueryAlias {
            input,
            alias,
            schema,
        } => {
            let qualified = schema.with_qualifier(alias);
            let i = qualified.resolve_column(id, qualifier, name)?;
            let in_schema = input.schema_ref();
            let f = in_schema.fields.get(i)?;
            resolve_column_origin(input, f.column_id(), f.qualifier.as_deref(), &f.name, ctes)
        }
        LogicalPlan::Filter { input, predicate } => {
            let schema = input.schema_ref();
            let key = schema
                .field(schema.resolve_column(id, qualifier, name)?)
                .key();
            let mut referenced = HashSet::new();
            predicate.referenced_keys_in(&schema, &mut referenced);
            let mut origin = resolve_column_origin(input, id, qualifier, name, ctes)?;
            if referenced.contains(&key) {
                origin.filtered = true;
                origin.domain = origin
                    .domain
                    .into_iter()
                    .chain(super::literal_domain(predicate, name))
                    .min();
            }
            Some(origin)
        }
        LogicalPlan::WithCtes { ctes: defs, body } => {
            let mut scoped = ctes.clone();
            for def in defs {
                scoped.insert(def.id, &def.plan);
            }
            resolve_column_origin(body, id, qualifier, name, &scoped)
        }
        LogicalPlan::CteRef { id: cte_id, schema } => {
            let mut scope = ctes.clone();
            let def = scope.remove(cte_id)?;
            let pos = schema.resolve_column(id, qualifier, name)?;
            let def_schema = def.schema_ref();
            let field = def_schema.fields.get(pos)?;
            let mut origin = resolve_column_origin(
                def,
                field.column_id(),
                field.qualifier.as_deref(),
                &field.name,
                &scope,
            )?;
            // Multiple references can read independent rows of the same CTE.
            origin.tuple_scan = None;
            Some(origin)
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            schema,
            ..
        } => {
            let pos = schema.resolve_column(id, qualifier, name)?;
            let left_len = left.schema_ref().len();
            let (input, pos, padded) = if pos < left_len {
                (
                    left,
                    pos,
                    matches!(join_type, JoinType::Right | JoinType::Full),
                )
            } else {
                if !matches!(
                    join_type,
                    JoinType::Inner
                        | JoinType::Left
                        | JoinType::Right
                        | JoinType::Full
                        | JoinType::Cross
                ) {
                    return None;
                }
                (
                    right,
                    pos - left_len,
                    matches!(join_type, JoinType::Left | JoinType::Full),
                )
            };
            join_column_origin(input, pos, padded, ctes)
        }
        LogicalPlan::AsofJoin {
            left,
            right,
            join_type,
            schema,
            ..
        } => {
            let pos = schema.resolve_column(id, qualifier, name)?;
            let left_len = left.schema_ref().len();
            if pos < left_len {
                join_column_origin(left, pos, false, ctes)
            } else {
                join_column_origin(
                    right,
                    pos - left_len,
                    *join_type == crate::AsofJoinType::Left,
                    ctes,
                )
            }
        }
        _ => None,
    }
}

fn join_column_origin<'a>(
    input: &'a LogicalPlan,
    index: usize,
    null_padded: bool,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> Option<ColumnOrigin<'a>> {
    let schema = input.schema_ref();
    let field = schema.fields.get(index)?;
    let mut origin = resolve_column_origin(
        input,
        field.column_id(),
        field.qualifier.as_deref(),
        &field.name,
        ctes,
    )?;
    origin.null_padded |= null_padded;
    Some(origin)
}

// If a filtered unique dimension spans a much larger domain than the foreign
// key, its row selectivity understates a filter concentrated on active keys.
// Interpolate between uniform and full overlap; bound by surviving fact rows.
pub fn foreign_key_overlap(
    fe: CardinalityEstimate,
    de: CardinalityEstimate,
    child_ndv: u64,
    parent_ndv: u64,
    uniform: f64,
) -> Option<f64> {
    if de.est_rows >= de.base_rows || fe.base_rows <= de.base_rows {
        return None;
    }
    let parent = parent_ndv as f64;
    let child = child_ndv.max(1) as f64;
    if parent < de.base_rows * 0.95 || child >= parent {
        return None;
    }
    let overlap = (fe.est_rows * (de.est_rows / child).min(1.0)).max(uniform);
    Some((uniform * overlap).sqrt().min(fe.est_rows).max(1.0))
}

pub fn estimate_cardinality(
    plan: &LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
) -> CardinalityEstimate {
    estimate_with_ctes(plan, stats, &HashMap::new()).cardinality()
}

pub fn estimate_cardinality_with_ctes<'a>(
    plan: &'a LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    ctes: &HashMap<u64, CardinalityEstimate>,
    cte_plan: impl Fn(u64) -> Option<&'a LogicalPlan>,
) -> CardinalityEstimate {
    let estimates = ctes
        .iter()
        .map(|(&id, &rows)| {
            (
                id,
                (
                    RowEstimate::modeled(rows, Provenance::Logical),
                    cte_plan(id),
                ),
            )
        })
        .collect();
    estimate_with_ctes(plan, stats, &estimates).cardinality()
}

pub fn estimate_with_evidence<'a>(
    plan: &'a LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    ctes: &HashMap<u64, RowEstimate>,
    cte_plan: impl Fn(u64) -> Option<&'a LogicalPlan>,
) -> RowEstimate {
    let estimates = ctes
        .iter()
        .map(|(&id, &rows)| (id, (rows, cte_plan(id))))
        .collect();
    estimate_with_ctes(plan, stats, &estimates)
}

fn estimate_scan(
    spec: &TableScanSpec,
    filters: &[Expr],
    stats: Option<&dyn StatisticsProvider>,
) -> RowEstimate {
    let mut estimate = super::scan_cardinality(
        spec,
        filters,
        stats,
        Default::default(),
        Some(DEFAULT_BASE_ROWS),
        |_| None,
        |_| None,
    )
    .expect("optimizer provides a default scan cardinality");
    for value in [&mut estimate.base, &mut estimate.output] {
        if value.costing_value() < 1. {
            *value = Estimate::Point {
                value: 1.,
                source: Provenance::DefaultFloor,
            };
        }
    }
    estimate
}

/// Consecutive logical filters can describe the same range or enumeration.
pub fn filter_chain<'a>(input: &'a LogicalPlan, predicate: &Expr) -> (&'a LogicalPlan, Vec<Expr>) {
    let mut node = input;
    let mut filters = vec![predicate.clone()];
    while let LogicalPlan::Filter { input, predicate } = node {
        filters.push(predicate.clone());
        node = input;
    }
    (node, filters)
}

/// Estimates grouped output rows from key domains.
pub fn grouped_rows(keys: &[Expr], rows: f64, ndv: impl FnMut(&Expr) -> Option<u64>) -> f64 {
    if keys.is_empty() {
        return 1.0;
    }
    super::estimate_group_count(rows, &keys.iter().map(ndv).collect::<Vec<_>>())
}

/// Exact cardinality of literal inputs and the one-row sink summary.
pub fn literal_rows(plan: &LogicalPlan) -> CardinalityEstimate {
    let rows = match plan {
        LogicalPlan::Values { rows, .. } => rows.len() as f64,
        LogicalPlan::EmptyRelation {
            produce_one_row, ..
        } => f64::from(*produce_one_row),
        LogicalPlan::Sink { .. } => 1.0,
        _ => unreachable!("literal cardinality requires values, an empty relation, or a sink"),
    };
    CardinalityEstimate {
        est_rows: rows,
        base_rows: rows,
    }
}

/// LIMIT and TopN cap the surviving input after any OFFSET.
pub fn limited_rows(rows: f64, skip: usize, fetch: Option<usize>) -> f64 {
    (rows - skip as f64)
        .max(0.0)
        .min(fetch.map_or(f64::INFINITY, |n| n as f64))
}

/// Derive a unary operator's rows from its input estimate. Projecting a new
/// schema changes its retained bytes independently of this calculation.
pub fn unary_rows(
    plan: &LogicalPlan,
    input_rows: f64,
    ndv: impl FnMut(&Expr) -> Option<u64>,
) -> f64 {
    match plan {
        LogicalPlan::Distinct { input } => {
            let keys: Vec<_> = input
                .schema_ref()
                .fields
                .iter()
                .map(crate::col_ref)
                .collect();
            grouped_rows(&keys, input_rows, ndv)
        }
        LogicalPlan::Aggregate { group_exprs, .. } => grouped_rows(group_exprs, input_rows, ndv),
        LogicalPlan::Unnest { .. } => input_rows * crate::plan::DEFAULT_UNNEST_FANOUT,
        LogicalPlan::Expand { projections, .. } => input_rows * projections.len() as f64,
        LogicalPlan::Limit { skip, fetch, .. } => limited_rows(input_rows, *skip, *fetch),
        LogicalPlan::TopN { fetch, .. } => limited_rows(input_rows, 0, Some(*fetch)),
        LogicalPlan::Project { .. }
        | LogicalPlan::Window { .. }
        | LogicalPlan::SubqueryAlias { .. }
        | LogicalPlan::Sort { .. } => input_rows,
        _ => unreachable!("operator with an independently estimated cardinality"),
    }
}

/// Maximum output domain used for movement sizing before applying an optional
/// overlap prior to estimate the output of EXCEPT or INTERSECT.
pub fn set_bound(
    op: Option<crate::SetOp>,
    mut inputs: impl Iterator<Item = CardinalityEstimate>,
) -> CardinalityEstimate {
    let zero = CardinalityEstimate {
        est_rows: 0.,
        base_rows: 0.,
    };
    let first = inputs.next().unwrap_or(zero);
    match op {
        Some(crate::SetOp::Except) => first,
        Some(crate::SetOp::Intersect) => inputs.fold(first, |a, b| CardinalityEstimate {
            est_rows: a.est_rows.min(b.est_rows),
            base_rows: a.base_rows.min(b.base_rows),
        }),
        None => inputs.fold(first, |a, b| CardinalityEstimate {
            est_rows: a.est_rows + b.est_rows,
            base_rows: a.base_rows + b.base_rows,
        }),
    }
}

pub fn join_rows(
    plan: &LogicalPlan,
    left_rows: CardinalityEstimate,
    right_rows: CardinalityEstimate,
    mut ndv: impl FnMut(&LogicalPlan, &Expr) -> Option<u64>,
) -> CardinalityEstimate {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            filter,
            ..
        } => {
            let keys: Vec<_> = on
                .iter()
                .map(|(lk, rk)| (ndv(left, lk), ndv(right, rk)))
                .collect();
            super::estimate_join_cardinality_with_ndvs(
                left_rows,
                right_rows,
                *join_type,
                on.len(),
                &keys,
                filter.as_ref(),
            )
        }
        LogicalPlan::AsofJoin { join_type, .. } => CardinalityEstimate {
            est_rows: if *join_type == crate::AsofJoinType::Inner && right_rows.est_rows == 0.0 {
                0.0
            } else {
                left_rows.est_rows
            },
            ..left_rows
        },
        _ => unreachable!("join row estimate requires a join"),
    }
}
type CteEstimates<'a> = HashMap<u64, (RowEstimate, Option<&'a LogicalPlan>)>;

fn cte_definitions<'a>(ctes: &CteEstimates<'a>) -> HashMap<u64, &'a LogicalPlan> {
    ctes.iter()
        .filter_map(|(&id, (_, plan))| plan.map(|plan| (id, plan)))
        .collect()
}

#[stacksafe::stacksafe]
fn estimate_with_ctes<'a>(
    plan: &'a LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    ctes: &CteEstimates<'a>,
) -> RowEstimate {
    estimate_node(plan, stats, ctes, &mut |child, scope| {
        estimate_with_ctes(child, stats, scope)
    })
}

/// Estimate every logical boundary once, retaining the scope of materialized CTEs.
/// Keys refer to nodes in the supplied tree and are used only during profile setup.
pub struct LogicalCardinalities<'a> {
    rows: HashMap<*const LogicalPlan, RowEstimate>,
    tree: std::marker::PhantomData<&'a LogicalPlan>,
}

impl LogicalCardinalities<'_> {
    pub fn get(&self, node: &LogicalPlan) -> Option<RowEstimate> {
        self.rows.get(&std::ptr::from_ref(node)).copied()
    }
}

pub fn profile_cardinalities<'a>(
    plan: &'a LogicalPlan,
    stats: &dyn StatisticsProvider,
) -> LogicalCardinalities<'a> {
    #[stacksafe::stacksafe]
    fn visit<'a>(
        plan: &'a LogicalPlan,
        stats: &dyn StatisticsProvider,
        ctes: &CteEstimates<'a>,
        rows: &mut HashMap<*const LogicalPlan, RowEstimate>,
    ) -> RowEstimate {
        let key = std::ptr::from_ref(plan);
        if let Some(&known) = rows.get(&key) {
            return known;
        }
        let est = estimate_node(plan, Some(stats), ctes, &mut |child, scope| {
            visit(child, stats, scope, rows)
        });
        rows.insert(key, est);
        // Folded filters and sinks can get costed without visiting their input.
        for child in plan.children() {
            if !rows.contains_key(&std::ptr::from_ref(child)) {
                visit(child, stats, ctes, rows);
            }
        }
        est
    }
    let mut rows = HashMap::new();
    visit(plan, stats, &HashMap::new(), &mut rows);
    LogicalCardinalities {
        rows,
        tree: std::marker::PhantomData,
    }
}

fn estimate_node<'a>(
    plan: &'a LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    ctes: &CteEstimates<'a>,
    assess: &mut impl FnMut(&'a LogicalPlan, &CteEstimates<'a>) -> RowEstimate,
) -> RowEstimate {
    let mut used_default = false;
    let mut child_estimate = |p: &'a LogicalPlan, scope: &CteEstimates<'a>| {
        let child = assess(p, scope);
        used_default |= child.uses_default();
        child.cardinality()
    };
    let rows = match plan {
        LogicalPlan::WithCtes { ctes: defs, body } => {
            let mut scoped = ctes.clone();
            for def in defs {
                let est = assess(&def.plan, &scoped);
                scoped.insert(def.id, (est, Some(&def.plan)));
            }
            return assess(body, &scoped);
        }
        LogicalPlan::CteRef { id, .. } => {
            return ctes.get(id).map_or_else(
                || {
                    RowEstimate::modeled(
                        CardinalityEstimate {
                            est_rows: DEFAULT_BASE_ROWS,
                            base_rows: DEFAULT_BASE_ROWS,
                        },
                        Provenance::DefaultBase,
                    )
                },
                |(est, _)| *est,
            )
        }
        LogicalPlan::TableScan(spec) => return estimate_scan(spec, &spec.filters, stats),
        LogicalPlan::Values { .. }
        | LogicalPlan::EmptyRelation { .. }
        | LogicalPlan::Sink { .. } => {
            let rows = Estimate::Exact {
                value: literal_rows(plan).est_rows,
                source: Provenance::Logical,
            };
            return RowEstimate {
                base: rows,
                output: rows,
            };
        }
        LogicalPlan::Filter { input, predicate } => {
            if let Some(stats) = stats {
                let (cur, mut filters) = filter_chain(input, predicate);
                if let LogicalPlan::TableScan(spec) = cur {
                    filters.extend_from_slice(&spec.filters);
                    return estimate_scan(spec, &filters, Some(stats));
                } else {
                    let definitions = cte_definitions(ctes);
                    let used_default = std::cell::Cell::new(false);
                    if let Some(sel) = estimate_filter_selectivity(
                        &filters,
                        &cur.schema(),
                        |field| {
                            let origin = resolve_column_origin(
                                cur,
                                field.column_id(),
                                field.qualifier.as_deref(),
                                &field.name,
                                &definitions,
                            )?;
                            // Base-table NULL counts cannot describe rows added by outer joins.
                            if origin.null_padded || origin.filtered {
                                return None;
                            }
                            let column = stats.column_stats(origin.table, &origin.column)?;
                            let rows = stats
                                .table_stats(origin.table)
                                .and_then(|t| t.num_rows)
                                .map_or_else(
                                    || {
                                        used_default.set(true);
                                        DEFAULT_BASE_ROWS
                                    },
                                    |n| n.costing_value() as f64,
                                );
                            Some((column, rows))
                        },
                        |e| {
                            used_default.set(true);
                            estimate_predicate_selectivity(e)
                        },
                    ) {
                        let child = assess(cur, ctes);
                        return RowEstimate {
                            base: child.base,
                            output: Estimate::Point {
                                value: (child.output.costing_value() * sel).max(1.0),
                                source: if used_default.get() || child.uses_default() {
                                    Provenance::MixedDefault
                                } else {
                                    Provenance::Distribution
                                },
                            },
                        };
                    }
                }
            }
            let child = assess(input, ctes);
            let sel = match input.as_ref() {
                LogicalPlan::TableScan(spec) => split_conjunction(predicate.clone())
                    .iter()
                    .filter(|c| !spec.filters.contains(c))
                    .map(estimate_predicate_selectivity)
                    .product::<f64>(),
                _ => estimate_predicate_selectivity(predicate),
            }
            .clamp(1e-5, 1.0);
            return RowEstimate {
                base: child.base,
                output: Estimate::Point {
                    value: (child.output.costing_value() * sel).max(1.0),
                    source: Provenance::PredicateDefault,
                },
            };
        }
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::SubqueryAlias { input, .. }
        | LogicalPlan::Sort { input, .. } => return assess(input, ctes),
        LogicalPlan::Unnest { input, .. }
        | LogicalPlan::Expand { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::TopN { input, .. } => {
            let input_estimate = assess(input, ctes);
            used_default = input_estimate.uses_default();
            let child = input_estimate.cardinality();
            let definitions = std::cell::OnceCell::new();
            let est_rows = unary_rows(plan, child.est_rows, |key| {
                key_ndv_expr_with_ctes(
                    input,
                    key,
                    stats?,
                    definitions.get_or_init(|| cte_definitions(ctes)),
                )
            });
            if let LogicalPlan::Limit {
                fetch: Some(fetch), ..
            }
            | LogicalPlan::TopN { fetch, .. } = plan
            {
                let fetch = Estimate::Upper {
                    limit: *fetch as u64,
                    source: Provenance::Limit,
                }
                .as_rows();
                let (limit, limit_source) = input_estimate
                    .output
                    .certificate()
                    .filter(|(n, _)| *n < fetch.costing_value())
                    .unwrap_or((fetch.costing_value(), Provenance::Limit));
                let output = Estimate::Capped {
                    point: est_rows.min(limit),
                    point_source: if used_default {
                        Provenance::MixedDefault
                    } else {
                        Provenance::Logical
                    },
                    limit,
                    limit_source,
                };
                return RowEstimate {
                    base: input_estimate.base,
                    output,
                };
            }
            let bound = match plan {
                LogicalPlan::Aggregate {
                    group_exprs,
                    default_groups,
                    ..
                } if !group_exprs.is_empty() && default_groups.is_empty() => {
                    stats.and_then(|stats| {
                        group_bound(
                            input,
                            group_exprs,
                            stats,
                            definitions.get_or_init(|| cte_definitions(ctes)),
                        )
                    })
                }
                _ => None,
            };
            if let Some(limit) = bound {
                let upper = Estimate::Upper {
                    limit,
                    source: Provenance::GroupDomain,
                }
                .as_rows();
                let limit = upper.costing_value();
                let output = if limit < est_rows {
                    upper
                } else {
                    Estimate::Capped {
                        point: est_rows,
                        point_source: if used_default {
                            Provenance::MixedDefault
                        } else {
                            Provenance::Logical
                        },
                        limit,
                        limit_source: Provenance::GroupDomain,
                    }
                };
                return RowEstimate {
                    base: input_estimate.base,
                    output,
                };
            }
            CardinalityEstimate { est_rows, ..child }
        }
        LogicalPlan::SetOperation { inputs, .. } | LogicalPlan::Union { inputs, .. } => {
            let (op, factor) = match plan {
                LogicalPlan::SetOperation { op, all, .. } => (
                    Some(*op),
                    if *op == crate::SetOp::Intersect && *all {
                        0.7
                    } else {
                        0.5
                    },
                ),
                _ => (None, 1.0),
            };
            let bound = set_bound(op, inputs.iter().map(|p| child_estimate(p, ctes)));
            CardinalityEstimate {
                est_rows: (bound.est_rows * factor).max(1.0),
                base_rows: bound.base_rows.max(1.0),
            }
        }
        LogicalPlan::Join { left, right, .. } | LogicalPlan::AsofJoin { left, right, .. } => {
            let (l, r) = (child_estimate(left, ctes), child_estimate(right, ctes));
            let definitions = std::cell::OnceCell::new();
            join_rows(plan, l, r, |p, k| {
                key_ndv_expr_with_ctes(
                    p,
                    k,
                    stats?,
                    definitions.get_or_init(|| cte_definitions(ctes)),
                )
            })
        }
    };
    RowEstimate::modeled(
        rows,
        if used_default {
            Provenance::MixedDefault
        } else {
            Provenance::Logical
        },
    )
}
