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
pub use scan::RowEstimate;
pub use scan::default_filter_selectivity;
pub use scan::literal_domain;
pub use scan::scan_cardinality;
mod range_selectivity;
pub use bounds::column_literal;
pub use bounds::disjunction_arms;
pub use bounds::scan_bounds;
pub use range_selectivity::estimate_filter_selectivity;
pub use range_selectivity::merge_closed_ranges;
use stacksafe::stacksafe;

use crate::BinaryOp;
use crate::Expr;
use crate::ScalarFunc;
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
    /// Fraction of source rows satisfying every predicate in `filters`, measured
    /// by evaluating them on a bounded sample of stored rows. Unlike the other
    /// lookups this may read data, so a provider answers only when sampling is
    /// enabled and caches the result for the query's later lookups.
    fn sampled_selectivity(&self, _table: &str, _filters: &[Expr]) -> Option<f64> {
        None
    }
}

/// Effective cost of hash-repartitioning one or both join inputs.
///
/// Adding a shuffle stage incurs per-worker framing, scatter, and RPC
/// coordination overhead even when the shuffled payload is tiny. Charging a
/// small per-worker floor (bounded by `threshold`) keeps tiny dimension tables
/// on broadcast as cluster width grows, while preserving zero-cost co-located
/// joins (`hash_bytes == 0`) and `threshold == 0` opt-outs.
pub fn repartition_exchange_cost(hash_bytes: u64, threshold: u64, workers: usize) -> u64 {
    if hash_bytes == 0 || workers <= 1 {
        return hash_bytes;
    }
    let per_worker = (threshold / 256).min(64 * 1024);
    let overhead = per_worker
        .saturating_mul(workers.saturating_sub(1) as u64)
        .min(threshold);
    hash_bytes.saturating_add(overhead)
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
        Expr::ScalarFunction { func, args, .. }
            if matches!(func, ScalarFunc::Like | ScalarFunc::Contains) =>
        {
            match func {
                ScalarFunc::Contains => 0.20,
                ScalarFunc::Like => match args.get(1) {
                    Some(Expr::Literal(ScalarValue::Utf8(pat))) => {
                        if !pat.is_empty() && pat.chars().all(|c| c == '%') {
                            0.95
                        } else if !pat.contains('%') && !pat.contains('_') {
                            0.05
                        } else if pat.starts_with('%') && pat.ends_with('%') && pat.len() > 2 {
                            0.20
                        } else {
                            0.50
                        }
                    }
                    _ => 0.50,
                },
                _ => unreachable!(),
            }
        }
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
    if kind == JoinType::RightSemi {
        // A right semi join keeps the right rows a left semi join with swapped inputs keeps.
        let swapped: Vec<_> = key_ndvs.iter().map(|&(a, b)| (b, a)).collect();
        return estimate_join_cardinality_with_ndvs(
            r,
            l,
            JoinType::LeftSemi,
            keys,
            &swapped,
            filter,
        );
    }
    // Sort observed key NDV pairs from most selective to least selective. For
    // multi-key equi-joins, combine distinct counts with exponential backoff
    // (`d0 * d1^0.5 * d2^0.25 ...`) capped by each side's base row count so
    // composite foreign-key joins (e.g. `(partkey, suppkey)`) do not explode
    // while still respecting correlation on non-unique attributes.
    //
    // When a foreign-key side has a strictly narrower active key domain than a
    // filtered unique/primary-key dimension (e.g. 5 years of `store_sales` dates
    // vs. a 200-year `date_dim` calendar filtered to 1 year), dividing by the
    // unfiltered dimension NDV assumes most filtered dimension keys fall outside
    // the fact table's active range and underestimates the join by an order of
    // magnitude. Clamp the filtered PK side's domain to its surviving rows so
    // the active FK domain governs the match rate.
    let mut known_pairs: Vec<(f64, f64)> = key_ndvs
        .iter()
        .filter_map(|(left, right)| {
            let nl = (*left)? as f64;
            let nr = (*right)? as f64;
            let nl_eff = if nl >= 0.95 * l.base_rows && l.est_rows < l.base_rows && nr < nl {
                nl.min(l.est_rows.max(1.0))
            } else {
                nl
            };
            let nr_eff = if nr >= 0.95 * r.base_rows && r.est_rows < r.base_rows && nl < nr {
                nr.min(r.est_rows.max(1.0))
            } else {
                nr
            };
            Some((nl_eff, nr_eff))
        })
        .collect();
    known_pairs.sort_by(|(al, ar), (bl, br)| br.max(*bl).total_cmp(&ar.max(*al)));
    let known = known_pairs.first().copied();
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
        fn damped_composite(ndvs: impl Iterator<Item = f64>, cap: f64) -> f64 {
            let cap = cap.max(1.0);
            let mut acc = 1.0_f64;
            for (idx, d) in ndvs.enumerate() {
                let d = d.max(1.0);
                let factor = if idx == 0 {
                    d
                } else {
                    d.powf(0.5_f64.powi(idx.min(4) as i32))
                };
                acc = (acc * factor).min(cap);
            }
            acc.max(1.0)
        }
        let single_max = known
            .map(|(nl, nr)| nl.max(nr))
            .or(unique_side)
            .unwrap_or(1.)
            .max(1.);
        let (domain, coverage_denom, effective_nr, extra_keys) = if known_pairs.len() >= 2 {
            let comp_l = damped_composite(known_pairs.iter().map(|(nl, _)| *nl), l.base_rows);
            let comp_r = damped_composite(known_pairs.iter().map(|(_, nr)| *nr), r.base_rows);
            let comp_domain = comp_l.min(comp_r);
            if comp_domain > single_max {
                (
                    comp_domain,
                    comp_l.max(comp_r),
                    Some(comp_r),
                    keys.saturating_sub(known_pairs.len()),
                )
            } else {
                (
                    single_max,
                    single_max,
                    known.map(|(_, nr)| nr),
                    keys.saturating_sub(1),
                )
            }
        } else {
            (
                single_max,
                single_max,
                known.map(|(_, nr)| nr),
                keys.saturating_sub(1),
            )
        };
        let residual = filter.map_or(1.0, estimate_predicate_selectivity);
        let coverage = effective_nr
            .map_or((r.est_rows / r.base_rows.max(1.)).min(1.), |nr| {
                nr.min(r.est_rows) / coverage_denom
            })
            .clamp(0.0, 1.0);
        let selectivity = extra_key_selectivity(extra_keys) * residual;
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
        JoinType::RightSemi => unreachable!("estimated as a left semi join with swapped inputs"),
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

    #[test]
    fn composite_ndv_and_like_selectivity_preserve_left_anti_coverage() {
        let like_expr = |pat: &str| Expr::ScalarFunction {
            func: ScalarFunc::Like,
            args: vec![crate::col("p_name"), crate::lit(pat)],
            data_type: crate::DataType::Boolean,
        };
        assert_eq!(estimate_predicate_selectivity(&like_expr("%green%")), 0.20);
        assert_eq!(estimate_predicate_selectivity(&like_expr("exact")), 0.05);
        assert_eq!(estimate_predicate_selectivity(&like_expr("")), 0.05);
        assert_eq!(estimate_predicate_selectivity(&like_expr("%")), 0.95);
        assert_eq!(estimate_predicate_selectivity(&like_expr("Unknown%")), 0.50);
        assert_eq!(
            estimate_predicate_selectivity(&Expr::ScalarFunction {
                func: ScalarFunc::Contains,
                args: vec![crate::col("p_name"), crate::lit("green")],
                data_type: crate::DataType::Boolean,
            }),
            0.20
        );

        // Composite FK -> PK Inner join: lineitem (30M) x filtered partsupp (0.8M / 4M)
        // on (partkey: 1M/1M, suppkey: 50K/50K) uses composite PK domain 4M -> 6.0M.
        let lineitem = CardinalityEstimate {
            est_rows: 30_000_000.,
            base_rows: 30_000_000.,
        };
        let partsupp_filtered = CardinalityEstimate {
            est_rows: 800_000.,
            base_rows: 4_000_000.,
        };
        let inner = estimate_join_cardinality_with_ndvs(
            lineitem,
            partsupp_filtered,
            JoinType::Inner,
            2,
            &[
                (Some(1_000_000), Some(1_000_000)),
                (Some(50_000), Some(50_000)),
            ],
            None,
        );
        assert!((inner.est_rows - 6_000_000.).abs() < 1.0);

        // Composite LeftAnti join: store_sales (288M) LeftAnti store_returns (28.8M)
        // on (item: 204K, ticket: 24M/17M) must use max(comp_l, comp_r) = 288M for
        // coverage (10% returned => ~90% survive), not min = 28.8M (which would give 0).
        let store_sales = CardinalityEstimate {
            est_rows: 288_000_000.,
            base_rows: 288_000_000.,
        };
        let store_returns = CardinalityEstimate {
            est_rows: 28_800_000.,
            base_rows: 28_800_000.,
        };
        let anti = estimate_join_cardinality_with_ndvs(
            store_sales,
            store_returns,
            JoinType::LeftAnti,
            2,
            &[
                (Some(204_000), Some(204_000)),
                (Some(24_000_000), Some(17_000_000)),
            ],
            None,
        );
        assert!((anti.est_rows - 259_200_000.).abs() < 1.0);
    }

    #[test]
    fn small_table_broadcast_stays_cheaper_than_repartition_across_worker_widths() {
        let threshold = 16 * 1024 * 1024;
        // Tiny tables (e.g. 25-row nation ~850B joining 5-row region ~145B)
        // must remain broadcast even at wide worker counts.
        for workers in [2, 4, 8, 16, 64, 128] {
            let repart = repartition_exchange_cost(850 + 145, threshold, workers);
            let right_bcast =
                broadcast_exchange_cost(145, 850, Some(repart), threshold, workers).unwrap();
            let left_bcast =
                broadcast_exchange_cost(850, 145, Some(repart), threshold, workers).unwrap();
            assert!(
                right_bcast < left_bcast && right_bcast < repart,
                "workers={workers}: right={right_bcast} left={left_bcast} repart={repart}"
            );
        }
        // Co-located inputs (0 shuffle bytes) still prefer zero-exchange repartition.
        assert_eq!(repartition_exchange_cost(0, threshold, 8), 0);
        assert!(broadcast_exchange_cost(145, 850, Some(0), threshold, 8).unwrap() > 0);
        // Disabled broadcast keeps repartition overhead at zero.
        assert_eq!(repartition_exchange_cost(995, 0, 8), 995);
        assert!(broadcast_exchange_cost(145, 850, Some(995), 0, 8).is_none());
        // Multi-megabyte builds still choose hash repartition over broadcast.
        let big_repart = repartition_exchange_cost(5 * 1024 * 1024, threshold, 8);
        let big_bcast = broadcast_exchange_cost(
            2 * 1024 * 1024,
            3 * 1024 * 1024,
            Some(big_repart),
            threshold,
            8,
        );
        assert!(big_bcast.is_none_or(|b| big_repart < b));
    }

    #[test]
    fn filtered_superset_pk_dimension_uses_active_fk_domain() {
        let sales = CardinalityEstimate {
            est_rows: 288_000_000.,
            base_rows: 288_000_000.,
        };
        let date_filtered = CardinalityEstimate {
            est_rows: 365.,
            base_rows: 73_049.,
        };
        let date_unfiltered = CardinalityEstimate {
            est_rows: 73_049.,
            base_rows: 73_049.,
        };

        // 5-year fact (NDV 1,823) joining 200-year date_dim (NDV 73,049) filtered
        // to 1 year (365 rows) must divide by the active FK domain (1,823), not 73,049.
        let forward = estimate_join_cardinality_with_ndvs(
            sales,
            date_filtered,
            JoinType::Inner,
            1,
            &[(Some(1_823), Some(73_049))],
            None,
        );
        let expected_1yr = 288_000_000. * 365. / 1_823.;
        assert!(
            (forward.est_rows - expected_1yr).abs() < 1.0,
            "got {}, expected {expected_1yr}",
            forward.est_rows
        );

        // Symmetric orientation (filtered PK dimension on the left).
        let reverse = estimate_join_cardinality_with_ndvs(
            date_filtered,
            sales,
            JoinType::Inner,
            1,
            &[(Some(73_049), Some(1_823))],
            None,
        );
        assert!((reverse.est_rows - expected_1yr).abs() < 1.0);

        // Semi-join coverage reflects the active domain (~20%, not ~0.5%).
        let semi = estimate_join_cardinality_with_ndvs(
            sales,
            date_filtered,
            JoinType::LeftSemi,
            1,
            &[(Some(1_823), Some(73_049))],
            None,
        );
        assert!((semi.est_rows - expected_1yr).abs() < 1.0);

        // Unfiltered PK dimension preserves full fact row count.
        let full = estimate_join_cardinality_with_ndvs(
            sales,
            date_unfiltered,
            JoinType::Inner,
            1,
            &[(Some(1_823), Some(73_049))],
            None,
        );
        assert!((full.est_rows - 288_000_000.).abs() < 1.0);

        // Equal-domain FK-PK join (orders x filtered customer) is unchanged.
        let orders = CardinalityEstimate {
            est_rows: 1_070_000.,
            base_rows: 7_500_000.,
        };
        let customer = CardinalityEstimate {
            est_rows: 300_000.,
            base_rows: 1_500_000.,
        };
        let eq_domain = estimate_join_cardinality_with_ndvs(
            orders,
            customer,
            JoinType::Inner,
            1,
            &[(Some(1_500_000), Some(1_500_000))],
            None,
        );
        assert!((eq_domain.est_rows - 214_000.).abs() < 1.0);
    }
}
