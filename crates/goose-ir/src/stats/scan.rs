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

use super::estimate_predicate_selectivity;
use super::scan_bounds;
use super::Estimate;
use super::Provenance;
use crate::Expr;
use crate::StatisticsProvider;
use crate::TableScanSpec;
/// An equality or IN-list provides a domain bound even without footer distinct-value counts.
pub fn literal_domain(e: &Expr, name: &str) -> Option<u64> {
    use crate::BinaryOp;
    let bare = |e: &Expr| matches!(e, Expr::Column {name: n,..} if n == name);
    match e {
        Expr::BinaryExpr {
            op: BinaryOp::Eq,
            left,
            right,
            ..
        } if (bare(left) && matches!(**right, Expr::Literal(_)))
            || (bare(right) && matches!(**left, Expr::Literal(_))) =>
        {
            Some(1)
        }
        Expr::InList {
            expr,
            list,
            negated: false,
        } if bare(expr) && list.iter().all(|v| matches!(v, Expr::Literal(_))) => {
            Some(list.iter().collect::<HashSet<_>>().len() as u64)
        }
        Expr::BinaryExpr {
            op: BinaryOp::And,
            left,
            right,
            ..
        } => literal_domain(left, name)
            .into_iter()
            .chain(literal_domain(right, name))
            .min(),
        Expr::BinaryExpr {
            op: BinaryOp::Or,
            left,
            right,
            ..
        } => Some(literal_domain(left, name)?.saturating_add(literal_domain(right, name)?)),
        _ => None,
    }
}

/// Default selectivity without column statistics, keeping the tightest conjunct per column.
pub fn default_filter_selectivity(filters: &[Expr]) -> f64 {
    filter_domains(filters, None, None).0
}

fn filter_domains(
    filters: &[Expr],
    scan: Option<(&TableScanSpec, f64)>,
    stats: Option<&dyn StatisticsProvider>,
) -> (f64, Provenance) {
    if filters.is_empty() {
        return (1.0, Provenance::Unfiltered);
    }
    let terms: Vec<_> = filters
        .iter()
        .cloned()
        .flat_map(crate::split_conjunction)
        .collect();
    let mut seen: HashSet<_> = scan
        .into_iter()
        .flat_map(|(s, _)| terms.iter().flat_map(|f| scan_bounds(f, &s.schema)))
        .collect();
    let terms: Vec<_> = terms
        .into_iter()
        .filter(|f| seen.insert(f.clone()))
        .collect();
    // The same callbacks that price a predicate record the evidence they used.
    let used_default = std::cell::Cell::new(false);
    let used_ndv = std::cell::Cell::new(false);
    let label = |range| match (range, used_default.get(), used_ndv.get()) {
        (true, false, false) => Provenance::Distribution,
        (false, false, true) => Provenance::LiteralOverNdv,
        (false, _, false) => Provenance::PredicateDefault,
        (_, true, _) => Provenance::MixedDefault,
        _ => Provenance::Mixed,
    };
    let fallback = |e: &Expr| {
        let mut columns = HashSet::new();
        e.referenced_columns(&mut columns);
        let heuristic = || {
            used_default.set(true);
            estimate_predicate_selectivity(e)
        };
        if columns.len() != 1 {
            return (None, heuristic());
        }
        let name = columns.into_iter().next().unwrap();
        let fraction = literal_domain(e, &name)
            .and_then(|n| {
                let (spec, _) = scan?;
                stats?
                    .column_distinct_count(&spec.table_name, &name)
                    .map(|d| {
                        used_ndv.set(true);
                        (n as f64 / d.max(1) as f64).min(1.0)
                    })
            })
            .unwrap_or_else(heuristic);
        (Some(name), fraction)
    };
    if let Some((spec, base)) = scan {
        if let Some(sel) = super::range_selectivity::with_frequency(
            &terms,
            &spec.schema,
            |field| Some((stats?.column_stats(&spec.table_name, &field.name)?, base)),
            |field, literal| {
                (base > 0.0).then_some(())?;
                Some(stats?.equality_rows(&spec.table_name, &field.name, literal)? / base)
            },
            |e| fallback(e).1,
        ) {
            return (sel, label(true));
        }
    }
    used_default.set(false);
    used_ndv.set(false);
    let mut rates = HashMap::<String, f64>::new();
    let mut other = 1.0;
    for term in &terms {
        match fallback(term) {
            (Some(name), r) => {
                rates.entry(name).and_modify(|x| *x = x.min(r)).or_insert(r);
            }
            (None, r) => other *= r,
        }
    }
    (
        (other * rates.values().product::<f64>()).clamp(1e-5, 1.0),
        label(false),
    )
}

/// Base rows and rows after filtering, with independent evidence.
#[derive(Debug, Clone, Copy)]
pub struct RowEstimate {
    pub base: Estimate<f64>,
    pub output: Estimate<f64>,
}

impl RowEstimate {
    pub fn uses_default(self) -> bool {
        self.base.source().uses_default() || self.output.source().uses_default()
    }

    pub fn cardinality(self) -> super::CardinalityEstimate {
        super::CardinalityEstimate {
            base_rows: self.base.costing_value(),
            est_rows: self.output.costing_value(),
        }
    }
    pub(super) fn modeled(rows: super::CardinalityEstimate, source: Provenance) -> Self {
        Self {
            base: Estimate::Point {
                value: rows.base_rows,
                source,
            },
            output: Estimate::Point {
                value: rows.est_rows,
                source,
            },
        }
    }
}

/// Estimate scan cardinality from a `StatisticsProvider`, optional measured
/// single-equality row count, and optional default base rows.
pub fn scan_cardinality(
    spec: &TableScanSpec,
    filters: &[Expr],
    stats: Option<&dyn StatisticsProvider>,
    matching: Option<f64>,
    fallback: Option<f64>,
) -> Option<RowEstimate> {
    let base = stats
        .and_then(|s| s.table_stats(&spec.table_name)?.num_rows)
        .map(Estimate::as_rows)
        .or_else(|| {
            fallback.map(|value| Estimate::Point {
                value,
                source: Provenance::DefaultBase,
            })
        })
        .or_else(|| {
            matching.map(|value| Estimate::Point {
                value,
                source: Provenance::SourceMatching,
            })
        })?;
    let base_rows = base.costing_value();
    let mut output = if let Some(value) = matching {
        Estimate::Point {
            value,
            source: Provenance::SourceMatching,
        }
    } else {
        let (fraction, origin) = filter_domains(filters, Some((spec, base_rows)), stats);
        if origin == Provenance::Unfiltered {
            base
        } else {
            Estimate::Point {
                value: base_rows * fraction,
                source: if (base.source().uses_default()
                    || base.source() == Provenance::SourceMatching)
                    && !origin.uses_default()
                {
                    Provenance::MixedDefault
                } else {
                    origin
                },
            }
        }
    };
    if let Some(n) = spec.limit {
        let limit = Estimate::Upper {
            limit: n as u64,
            source: Provenance::Limit,
        }
        .as_rows();
        if limit.costing_value() < output.costing_value() {
            output = limit;
        }
    }
    if let Estimate::Point {
        value,
        source: point_source,
    } = output
    {
        if let Some((limit, limit_source)) = base.certificate() {
            output = Estimate::Capped {
                point: value.min(limit),
                point_source,
                limit,
                limit_source,
            };
        }
    }
    Some(RowEstimate { base, output })
}
