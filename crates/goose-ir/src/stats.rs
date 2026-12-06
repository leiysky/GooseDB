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

mod bounds;
mod evidence;
pub use evidence::Estimate;
pub use evidence::Provenance;
pub mod cardinality;
mod scan;
pub use scan::filter_selectivity;
pub use scan::literal_domain;
pub use scan::scan_cardinality;
pub use scan::scan_selectivity;
pub use scan::RowEstimate;
pub use scan::ScanRows;
mod range_selectivity;
pub use bounds::column_literal;
pub use bounds::disjunction_arms;
pub use bounds::scan_bounds;
pub use range_selectivity::estimate_filter_selectivity;
pub use range_selectivity::merge_closed_ranges;
use stacksafe::stacksafe;

use crate::BinaryOp;
use crate::Expr;
use crate::ScalarValue;
/// Logical table statistics exposed to the optimizer without binding `goose-ir`
/// to storage or I/O implementations.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableStatistics {
    pub num_rows: Option<Estimate<u64>>,
    pub total_byte_size: Option<u64>,
}

/// Marginal column statistics in the column's SQL type.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ColumnStatistics {
    pub min_value: Option<ScalarValue>,
    pub max_value: Option<ScalarValue>,
    pub null_count: Option<u64>,
    pub distinct_count: Option<Estimate<u64>>,
}

/// Read-only statistics provider used by cost-based optimization rules and physical planning.
pub trait StatisticsProvider: Send + Sync {
    fn distinct_estimate(&self, table: &str, column: &str) -> Option<Estimate<u64>> {
        self.column_stats(table, column)
            .and_then(|s| s.distinct_count)
            .or_else(|| {
                self.column_distinct_count(table, column)
                    .map(|value| Estimate::Point {
                        value,
                        source: Provenance::Unspecified,
                    })
            })
    }

    /// Domain used for ordinary equality joins. Sources that distinguish NULL
    /// from matchable values can provide the non-NULL domain here.
    fn equi_join_distinct_estimate(&self, table: &str, column: &str) -> Option<Estimate<u64>> {
        self.distinct_estimate(table, column)
    }

    /// Recorded during preparation and read only when explaining a plan.
    fn ignored_statistics(&self, _table: &str) -> Vec<&'static str> {
        Vec::new()
    }
    /// Inclusive non-NULL integer bounds certified for the complete bound source.
    fn integer_bounds(&self, _table: &str, _column: &str) -> Option<(i128, i128)> {
        None
    }

    fn table_stats(&self, table_name: &str) -> Option<TableStatistics>;
    fn column_stats(&self, _table: &str, _column: &str) -> Option<ColumnStatistics> {
        None
    }
    /// Estimated matching rows in the unfiltered source, summed over physical splits.
    fn equality_rows(&self, _table: &str, _column: &str, _value: &ScalarValue) -> Option<f64> {
        None
    }
    fn column_distinct_count(&self, _table: &str, _column: &str) -> Option<u64> {
        None
    }
}

/// Estimated transfer cost of a legal broadcast. Physical planning independently
/// checks join type, key coercion and whether a flipped build is representable.
pub fn broadcast_exchange_cost(
    build: u64,
    probe: u64,
    hash: Option<u64>,
    threshold: u64,
    workers: usize,
) -> Option<u64> {
    let bytes = build.saturating_mul(workers.saturating_sub(1) as u64);
    let allowed =
        build <= threshold && (build <= threshold / 8 || probe >= build.saturating_mul(2));
    let eligible_tie =
        hash != Some(bytes) || (bytes > 0 && build <= (threshold / 64).min(256 * 1024));
    (allowed && eligible_tie).then_some(bytes)
}

#[stacksafe]
pub fn estimate_predicate_selectivity(expr: &Expr) -> f64 {
    match expr {
        Expr::Literal(ScalarValue::Boolean(true)) => 1.0,
        Expr::Literal(ScalarValue::Boolean(false)) | Expr::Literal(ScalarValue::Null(_)) => 0.0001,
        Expr::Alias { expr, .. } => estimate_predicate_selectivity(expr),
        Expr::IsNull(_) => 0.05,
        Expr::IsNotNull(_) => 0.95,
        Expr::Between { negated, .. } => {
            if *negated {
                0.85
            } else {
                0.15
            }
        }
        Expr::InList { list, negated, .. } => {
            if *negated {
                0.70
            } else if list.is_empty() {
                0.0001
            } else {
                ((list.len() as f64) * 0.05).clamp(0.05, 0.50)
            }
        }
        Expr::UnaryExpr {
            op: crate::UnaryOp::Not,
            expr,
            ..
        } => (1.0 - estimate_predicate_selectivity(expr)).clamp(0.01, 0.99),
        Expr::BinaryExpr {
            left, op, right, ..
        } => match op {
            BinaryOp::And => (estimate_predicate_selectivity(left)
                * estimate_predicate_selectivity(right))
            .clamp(1e-6, 1.0),
            BinaryOp::Or => {
                let s1 = estimate_predicate_selectivity(left);
                let s2 = estimate_predicate_selectivity(right);
                (1.0 - (1.0 - s1) * (1.0 - s2)).clamp(1e-6, 1.0)
            }
            BinaryOp::Eq => 0.05,
            BinaryOp::NotEq => 0.95,
            BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => 0.33,
            _ => 0.50,
        },
        _ => 0.50,
    }
}

/// Estimated output and base row counts used for join ordering and build/probe selection.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CardinalityEstimate {
    pub est_rows: f64,
    pub base_rows: f64,
}

// Extra equalities often correlate with the first key. Cap the discount.
pub fn extra_key_selectivity(extra: usize) -> f64 {
    0.75_f64.powi(extra.min(4) as i32)
}

/// Common logical and physical estimate for an equi-join and its residual predicate.
pub fn estimate_join_cardinality(
    l: CardinalityEstimate,
    r: CardinalityEstimate,
    kind: crate::JoinType,
    keys: usize,
    filter: Option<&Expr>,
) -> CardinalityEstimate {
    estimate_join_cardinality_with_ndvs(l, r, kind, keys, &[], filter)
}

/// Estimate grouped output from distinct key domains, bounded by the input.
pub fn estimate_group_count(input_rows: f64, key_ndvs: &[Option<u64>]) -> f64 {
    if input_rows <= 0.0 {
        return 0.0;
    }
    let product = key_ndvs
        .iter()
        .try_fold(1.0, |n, key| Some(n * (*key)? as f64));
    product
        .unwrap_or(input_rows * 0.35)
        .max(1.0)
        .min(input_rows)
}

pub fn estimate_join_cardinality_with_ndvs(
    l: CardinalityEstimate,
    r: CardinalityEstimate,
    kind: crate::JoinType,
    keys: usize,
    key_ndvs: &[(Option<u64>, Option<u64>)],
    filter: Option<&Expr>,
) -> CardinalityEstimate {
    use crate::JoinType;
    // Use the most selective observed pair as the primary key domain. Additional
    // equalities often correlate, so apply the same damped discount used in the cold estimate.
    let known = key_ndvs
        .iter()
        .filter_map(|(left, right)| Some(((*left)? as f64, (*right)? as f64)))
        .max_by(|(al, ar), (bl, br)| al.max(*ar).total_cmp(&bl.max(*br)));
    let unique_side = key_ndvs.iter().find_map(|(a, b)| match (a, b) {
        (Some(n), None) if *n as f64 >= 0.95 * l.base_rows => Some(l.base_rows),
        (None, Some(n)) if *n as f64 >= 0.95 * r.base_rows => Some(r.base_rows),
        _ => None,
    });
    if keys > 0
        && (known.is_some() || unique_side.is_some())
        && !matches!(
            kind,
            JoinType::Cross | JoinType::Single | JoinType::LeftMark | JoinType::LeftMarkIn
        )
    {
        let domain = known
            .map(|(nl, nr)| nl.max(nr))
            .or(unique_side)
            .unwrap_or(1.)
            .max(1.);
        let residual = filter.map_or(1.0, estimate_predicate_selectivity);
        let coverage = known
            .map_or((r.est_rows / r.base_rows.max(1.)).min(1.), |(_, nr)| {
                nr.min(r.est_rows) / domain
            })
            .clamp(0.0, 1.0);
        let selectivity = extra_key_selectivity(keys.saturating_sub(1)) * residual;
        let matched = l.est_rows * r.est_rows / domain * selectivity;
        let est_rows = match kind {
            JoinType::LeftSemi => l.est_rows * coverage * selectivity,
            JoinType::LeftAnti => l.est_rows * (1. - coverage * selectivity),
            JoinType::Left => matched.max(l.est_rows),
            JoinType::Right => matched.max(r.est_rows),
            JoinType::Full => matched.max(l.est_rows).max(r.est_rows),
            _ => matched,
        };
        return CardinalityEstimate {
            est_rows: est_rows.max(1.0),
            base_rows: if matches!(kind, JoinType::LeftAnti | JoinType::LeftSemi) {
                l.base_rows
            } else {
                l.base_rows.max(r.base_rows)
            },
        };
    }
    let mut est = match kind {
        JoinType::Single | JoinType::LeftMark | JoinType::LeftMarkIn => l.est_rows,
        JoinType::Cross => (l.est_rows * r.est_rows).max(1.0),
        JoinType::LeftSemi | JoinType::LeftAnti => {
            let r_sel = (r.est_rows / r.base_rows.max(1.0)).clamp(1e-4, 1.0);
            if kind == JoinType::LeftSemi {
                // A semi join needs one matching key. Row selectivity on the right
                // understates coverage when many surviving rows repeat keys.
                // Without key distinct-value counts, use a square-root distinct-domain prior and
                // the occupied fraction after sampling the surviving rows.
                let domain = r.base_rows.max(1.0).sqrt();
                let coverage = -(-r.est_rows / domain).exp_m1();
                (l.est_rows * coverage.max(r_sel)).max(1.0)
            } else {
                (l.est_rows * (1.0 - r_sel).max(0.05)).max(1.0)
            }
        }
        JoinType::Left => {
            let r_sel = (r.est_rows / r.base_rows.max(1.0)).clamp(1e-4, 1.0);
            (l.est_rows * r_sel.max(0.5)).max(l.est_rows)
        }
        JoinType::Full => l.est_rows.max(r.est_rows),
        JoinType::Right => {
            let l_sel = (l.est_rows / l.base_rows.max(1.0)).clamp(1e-4, 1.0);
            (r.est_rows * l_sel.max(0.5)).max(r.est_rows)
        }
        JoinType::Inner => {
            if keys == 0 {
                (l.est_rows * r.est_rows).max(1.0)
            } else {
                let l_sel = (l.est_rows / l.base_rows.max(1.0)).clamp(1e-4, 1.0);
                let r_sel = (r.est_rows / r.base_rows.max(1.0)).clamp(1e-4, 1.0);
                // Assume star/PK-FK fanout bounded by max base size * product of selectivities
                (l.base_rows.max(r.base_rows) * l_sel * r_sel * extra_key_selectivity(keys - 1))
                    .max(1.0)
            }
        }
    };
    if let Some(f) = filter {
        est = (est * estimate_predicate_selectivity(f)).max(1.0);
    }
    est = match kind {
        JoinType::Left => est.max(l.est_rows),
        JoinType::Right => est.max(r.est_rows),
        JoinType::Full => est.max(l.est_rows).max(r.est_rows),
        _ => est,
    };
    CardinalityEstimate {
        est_rows: est,
        base_rows: if matches!(kind, JoinType::LeftSemi | JoinType::LeftAnti) {
            l.base_rows
        } else {
            l.base_rows.max(r.base_rows)
        },
    }
}

#[cfg(test)]
mod domain_tests {
    use super::*;
    use crate::JoinType;

    #[test]
    fn many_to_many_domains_and_group_counts() {
        let side = |n| CardinalityEstimate {
            est_rows: n,
            base_rows: n,
        };
        let rows = |kind, filter: Option<&Expr>| {
            estimate_join_cardinality_with_ndvs(
                side(1000.),
                side(500.),
                kind,
                1,
                &[(Some(20), Some(10))],
                filter,
            )
            .est_rows
        };
        assert_eq!(rows(JoinType::Inner, None), 25_000.);
        assert_eq!(rows(JoinType::LeftSemi, None), 500.);
        assert_eq!(rows(JoinType::Left, Some(&crate::lit(false))), 1000.);
        assert_eq!(estimate_group_count(150., &[Some(2), Some(3)]), 6.);
        assert_eq!(estimate_group_count(100., &[None]), 35.);
    }
}
