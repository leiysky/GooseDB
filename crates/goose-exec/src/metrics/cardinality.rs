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
use std::fmt::Write;

use goose_ir::stats::cardinality::profile_cardinalities;
use goose_ir::stats::cardinality::LogicalCardinalities;
use goose_ir::stats::Estimate;
use goose_ir::LogicalPlan;
use goose_ir::StatisticsProvider;

use super::ExecutionProfile;
use super::ExecutionProfileNode;
use super::ProfileHashAggMode;
use super::ProfileOperatorKind;

/// Compare actual and estimated rows only when the operator and its input relations
/// uniquely identify both ends. Physical splits, fused operators and repeated scans
/// can otherwise assign a plausible-looking error to the wrong operator.
#[derive(Default)]
pub struct CardinalityProfile {
    estimates: HashMap<Key, Option<Estimate<f64>>>,
    domains: HashMap<Key, usize>,
    result_rows: Option<Estimate<f64>>,
    details: HashMap<Key, String>,
    pushed_filters: HashSet<Key>,
}

type Key = (ProfileOperatorKind, Vec<usize>);

// Intern row-changing subtrees. A partial aggregate pushed below a join changes
// the input of that join, even when the same tables occur on both sides.
fn output_domain(domains: &mut HashMap<Key, usize>, key: &Key) -> usize {
    use ProfileOperatorKind as K;
    if let ([child], K::Sort | K::Project | K::ExchangeSource { .. } | K::ShuffleExchange) =
        (key.1.as_slice(), &key.0)
    {
        return *child;
    }
    let next = domains.len() + 1;
    *domains.entry(key.clone()).or_insert(next)
}

/// Point errors and certificate violations require different evidence.
#[derive(Default, Debug)]
pub struct CardinalitySummary {
    pub max_q_error: Option<f64>,
    pub matched: usize,
    pub operators: usize,
    pub zero_actual: usize,
    pub bound_violations: usize,
}

impl CardinalityProfile {
    pub fn new(plan: &LogicalPlan, stats: &dyn StatisticsProvider) -> Self {
        let mut result = Self::default();
        let rows = profile_cardinalities(plan, stats);
        result.result_rows = rows.get(plan).map(|estimate| estimate.output);
        let mut scans = HashMap::new();
        let _ = plan.try_visit(&mut |node| {
            if let LogicalPlan::TableScan(scan) = node {
                *scans.entry(scan.table_name.as_str()).or_insert(0_usize) += 1;
            }
            Ok::<(), std::convert::Infallible>(())
        });
        result.collect(plan, &rows, &scans);
        result
    }

    #[stacksafe::stacksafe]
    fn collect(
        &mut self,
        p: &LogicalPlan,
        rows: &LogicalCardinalities<'_>,
        scans: &HashMap<&str, usize>,
    ) -> usize {
        use LogicalPlan as L;
        use ProfileOperatorKind as K;
        let mut sources: Vec<_> = p
            .children()
            .into_iter()
            .map(|c| self.collect(c, rows, scans))
            .collect();

        let kind = match p {
            L::TableScan(s) => K::Scan {
                table_name: s.table_name.clone(),
            },
            L::Filter { .. } => K::Filter,
            L::Project { .. } => K::Project,
            L::Aggregate { .. } => K::HashAgg(ProfileHashAggMode::Single),
            L::Join { .. } => K::HashJoin,
            L::AsofJoin { .. } => K::AsofJoin,
            L::TopN { .. } => K::TopN,
            L::Sort { .. } => K::Sort,
            L::Limit { .. } => K::Limit,
            L::Distinct { .. } => K::Distinct { partial: false },
            L::Window { .. } => K::Window,
            L::Unnest { .. } => K::Unnest,
            L::Expand { .. } => K::Expand,
            L::Union { .. } => K::Union,
            L::Values { .. } => K::Values,
            L::EmptyRelation { .. } => K::EmptyRelation,
            L::SetOperation { op, .. } => match op {
                goose_ir::SetOp::Intersect => K::Intersect,
                goose_ir::SetOp::Except => K::Except,
            },
            L::CteRef { id, .. } => K::CteScan { id: Some(*id) },
            L::SubqueryAlias { .. } => return sources[0],
            L::WithCtes { .. } => return *sources.last().expect("CTE body"),
            L::Sink { .. } => K::Sink,
        };
        if matches!(kind, K::HashJoin) {
            sources.sort_unstable();
        }
        let key = (kind, sources);
        fn expressions<T: ToString>(items: &[T]) -> String {
            items
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        }
        let detail = match p {
            L::Sort { exprs, .. } | L::TopN { exprs, .. } => {
                format!("order by {}", expressions(exprs))
            }
            L::Aggregate { group_exprs, .. } if !group_exprs.is_empty() => {
                format!("group by {}", expressions(group_exprs))
            }
            L::Filter { predicate, .. } => predicate.to_string(),
            L::TableScan(spec) => spec
                .filters
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" AND "),
            L::Join { on, filter, .. } => on
                .iter()
                .map(|(l, r)| format!("{l} = {r}"))
                .chain(filter.iter().map(ToString::to_string))
                .collect::<Vec<_>>()
                .join(" AND "),
            _ => String::new(),
        };
        if !detail.is_empty() {
            self.details.entry(key.clone()).or_insert(detail);
        }
        // An exact pushed predicate can disappear from the physical pipeline. Its
        // presence in both the logical filter and the scan leaves the same domain
        // for the parent. Retain the filter's own estimate when it does execute.
        if let L::Filter { input, predicate } = p {
            if let L::TableScan(scan) = input.as_ref() {
                if scans.get(scan.table_name.as_str()) == Some(&1)
                    && goose_ir::split_conjunction(predicate.clone())
                        .iter()
                        .all(|e| scan.filters.contains(e))
                {
                    self.pushed_filters.insert(key.clone());
                }
            }
        }
        let domain = if self.pushed_filters.contains(&key) {
            key.1[0]
        } else {
            output_domain(&mut self.domains, &key)
        };
        self.estimates
            .entry(key)
            .and_modify(|v| *v = None)
            .or_insert_with(|| {
                // The source may emit a full batch before its parent enforces LIMIT.
                if matches!(p, L::TableScan(spec) if spec.limit.is_some()) {
                    None
                } else {
                    rows.get(p).map(|e| e.output)
                }
            });
        domain
    }

    pub fn format(self, profile: &ExecutionProfile) -> String {
        self.format_tree(profile, true)
    }

    pub fn format_tree(self, profile: &ExecutionProfile, verbose: bool) -> String {
        self.format_with_search(profile, verbose, |_, _| {})
    }

    pub fn format_with_search(
        mut self,
        profile: &ExecutionProfile,
        verbose: bool,
        write_search: impl FnOnce(&mut String, &HashMap<String, Option<usize>>),
    ) -> String {
        let (summary, by_node) = self.assess(profile);
        let mut scans = HashMap::new();
        let mut out = super::analysis_tree::render(profile, &by_node, verbose, &mut scans);
        writeln!(out, "bound_violations={}", summary.bound_violations).unwrap();
        writeln!(
            out,
            "max_q_error={} matched={} operators={} zero_actual={}",
            summary
                .max_q_error
                .map_or_else(|| "unknown".to_owned(), |v| v.to_string()),
            summary.matched,
            summary.operators,
            summary.zero_actual
        )
        .unwrap();
        if verbose {
            write_search(&mut out, &scans);
        }
        out
    }
    pub fn summary(mut self, profile: &ExecutionProfile) -> CardinalitySummary {
        self.assess(profile).0
    }

    fn assess(
        &mut self,
        profile: &ExecutionProfile,
    ) -> (CardinalitySummary, super::analysis_tree::Estimates<'_>) {
        let mut records = Vec::new();
        let mut counts = HashMap::new();
        if let Some(root) = &profile.root {
            observed(
                root,
                &mut records,
                &mut counts,
                &profile.exchange_profiles,
                &mut HashMap::new(),
                &mut self.domains,
                &self.pushed_filters,
            );
        }
        let mut maximum: Option<f64> = None;
        let mut matched = 0;
        let mut zero_actual = 0;
        let mut violations = 0;
        let mut by_node = HashMap::new();
        for (key, node) in &records {
            let root = profile
                .root
                .as_ref()
                .is_some_and(|r| std::ptr::eq(r, *node));
            let unique = counts.get(key) == Some(&1);
            let logical = self
                .estimates
                .get(key)
                .copied()
                .flatten()
                .filter(|_| unique);
            let estimate = if root { self.result_rows } else { logical };
            let actual = node.metrics.rows_out;
            zero_actual += usize::from(actual == 0);
            if let Some(point) = estimate.and_then(Estimate::point) {
                let error = q_error(point, actual as f64);
                matched += 1;
                maximum = Some(maximum.map_or(error, |m| m.max(error)));
            }
            if let Some((upper, _)) = estimate.and_then(Estimate::certificate) {
                violations += usize::from(u128::from(actual) > upper as u128);
            }
            let detail = logical
                .and_then(|_| self.details.get(key))
                .map(String::as_str);
            by_node.insert(std::ptr::from_ref(*node), (estimate, detail));
        }
        (
            CardinalitySummary {
                max_q_error: maximum,
                matched,
                operators: records.len(),
                zero_actual,
                bound_violations: violations,
            },
            by_node,
        )
    }
}

#[stacksafe::stacksafe]
fn observed<'a>(
    node: &'a ExecutionProfileNode,
    records: &mut Vec<(Key, &'a ExecutionProfileNode)>,
    counts: &mut HashMap<Key, usize>,
    stages: &'a HashMap<u64, ExecutionProfileNode>,
    visited: &mut HashMap<u64, usize>,
    domains: &mut HashMap<Key, usize>,
    pushed_filters: &HashSet<Key>,
) -> usize {
    use ProfileOperatorKind as K;
    let mut children: Vec<_> = node
        .children
        .iter()
        .map(|c| observed(c, records, counts, stages, visited, domains, pushed_filters))
        .collect();
    if let K::ExchangeSource { exchange_id } = node.kind {
        if let Some(&id) = visited.get(&exchange_id) {
            children.push(id);
        } else if let Some(stage) = stages.get(&exchange_id) {
            visited.insert(exchange_id, 0);
            let id = observed(
                stage,
                records,
                counts,
                stages,
                visited,
                domains,
                pushed_filters,
            );
            visited.insert(exchange_id, id);
            children.push(id);
        }
    }
    let kind = match &node.kind {
        K::MaterializeCte { id } | K::CteScan { id } => {
            children.clear();
            K::CteScan { id: *id }
        }
        K::HashAgg(ProfileHashAggMode::Final) => K::HashAgg(ProfileHashAggMode::Single),
        k => k.clone(),
    };
    if matches!(kind, K::HashJoin) {
        children.sort_unstable();
    }
    let key = (kind, children);
    let domain = if pushed_filters.contains(&key) {
        key.1[0]
    } else {
        output_domain(domains, &key)
    };
    *counts.entry(key.clone()).or_default() += 1;
    records.push((key, node));
    domain
}

pub(super) fn q_error(estimate: f64, actual: f64) -> f64 {
    let (estimate, actual) = (estimate.max(1.), actual.max(1.));
    estimate.max(actual) / estimate.min(actual)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn profiles_check_certificates_independently_of_point_errors() {
        use goose_ir::stats::Provenance;
        let profile = ExecutionProfile {
            root: Some(ExecutionProfileNode {
                kind: ProfileOperatorKind::Project,
                operator: "test".into(),
                metrics: crate::metrics::MetricsSnapshot {
                    rows_out: 5,
                    ..Default::default()
                },
                rf_meta: Default::default(),
                children: Vec::new(),
            }),
            ..Default::default()
        };
        let render = |estimate| {
            CardinalityProfile {
                result_rows: Some(estimate),
                ..Default::default()
            }
            .format(&profile)
        };
        let bound = render(Estimate::Upper {
            limit: 25.,
            source: Provenance::GroupDomain,
        });
        assert!(bound.contains("actual=5") && bound.contains("bound=25 within_bound=true"));
        assert!(bound.contains("max_q_error=unknown matched=0"));
        let capped = render(Estimate::Capped {
            point: 2.,
            point_source: Provenance::Logical,
            limit: 4.,
            limit_source: Provenance::GroupDomain,
        });
        assert!(capped.contains("estimated=2 actual=5 q_error=2.5"));
        assert!(capped.contains("bound=4 within_bound=false"));
        assert!(capped.contains("bound_violations=1"));
    }

    #[test]
    fn early_grouping_changes_join_input_domain() {
        use ProfileOperatorKind as K;
        let mut domains = HashMap::new();
        let fact = output_domain(
            &mut domains,
            &(
                K::Scan {
                    table_name: "fact".into(),
                },
                vec![],
            ),
        );
        let dimension = output_domain(
            &mut domains,
            &(
                K::Scan {
                    table_name: "dimension".into(),
                },
                vec![],
            ),
        );
        let projected = output_domain(&mut domains, &(K::Project, vec![fact]));
        let grouped = output_domain(
            &mut domains,
            &(K::HashAgg(ProfileHashAggMode::Partial), vec![fact]),
        );
        assert_eq!(fact, projected);
        let join = output_domain(&mut domains, &(K::HashJoin, vec![fact, dimension]));
        assert_ne!(
            join,
            output_domain(&mut domains, &(K::HashJoin, vec![grouped, dimension]))
        );
    }

    #[test]
    fn only_complete_pushdowns_to_an_unambiguous_scan_share_its_domain() {
        struct Stats;
        impl StatisticsProvider for Stats {
            fn table_stats(&self, _: &str) -> Option<goose_ir::TableStatistics> {
                None
            }
        }
        use goose_ir::col;
        use goose_ir::is_not_null;
        use goose_ir::is_null;
        use goose_ir::DataType;
        use goose_ir::Field;
        use goose_ir::Schema;
        use goose_ir::TableScanSpec;
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        let mut scan = TableScanSpec::new("t", schema.clone());
        let pushed = is_not_null(col("k"));
        scan.filters.push(pushed.clone());
        let filter = |predicate| LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(scan.clone())),
            predicate,
        };
        let full = filter(pushed.clone());
        assert_eq!(
            CardinalityProfile::new(&full, &Stats).pushed_filters.len(),
            1
        );
        let partial = filter(pushed.and(is_null(col("k"))));
        assert!(CardinalityProfile::new(&partial, &Stats)
            .pushed_filters
            .is_empty());
        let repeated = LogicalPlan::Union {
            inputs: vec![full, partial],
            schema,
            all: true,
        };
        assert!(CardinalityProfile::new(&repeated, &Stats)
            .pushed_filters
            .is_empty());
    }

    #[test]
    fn zero_and_symmetric_errors() {
        assert_eq!(q_error(0., 0.), 1.);
        assert_eq!(q_error(0., 3.), 3.);
        assert_eq!(q_error(3., 0.), 3.);
        assert_eq!(q_error(10., 20.), q_error(20., 10.));
    }
}
