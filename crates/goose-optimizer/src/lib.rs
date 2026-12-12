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

//! Three-stage RBO/CBO fixed-point query optimizer (normalization, main cost/rule rewrites, and
//! common-subplan sharing) with catalog-based cardinality, join fanout, and NDV estimation.

pub mod cardinality;
pub mod rules;

#[cfg(test)]
mod test_utils;

use std::fmt::Write;

use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::StatisticsProvider;
pub use rules::join_reorder::JoinTrace;
pub use rules::join_reorder::PricedSubset;

use crate::rules::ConstantFolding;
use crate::rules::FilterMerge;
use crate::rules::JoinReorder;
use crate::rules::LimitPushdown;
use crate::rules::PredicatePushdown;
use crate::rules::ProjectionPruning;
use crate::rules::RedundantElimination;

pub trait OptimizerRule: Send + Sync {
    fn name(&self) -> &'static str;
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError>;
    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        _stats: Option<&dyn StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), IrError> {
        self.optimize(plan)
    }
}

#[derive(Debug, Clone)]
pub struct RuleTraceEntry {
    pub iteration: usize,
    pub rule_name: &'static str,
    pub changed: bool,
    pub plan_tree: String,
}

/// Topology-independent work retained while a coordinator prices and admits the query.
pub struct PreRoutingPlan {
    pub plan: LogicalPlan,
    pub trace: Option<Vec<RuleTraceEntry>>,
    next_iteration: usize,
}

fn record(
    trace: &mut Vec<RuleTraceEntry>,
    iteration: usize,
    rule_name: &'static str,
    changed: bool,
    plan: &LogicalPlan,
) {
    trace.push(RuleTraceEntry {
        iteration,
        rule_name,
        changed,
        plan_tree: if changed {
            plan.display_tree()
        } else {
            String::new()
        },
    });
}

#[derive(Debug, Clone)]
pub struct OptimizationResult {
    pub plan: LogicalPlan,
    pub trace: Vec<RuleTraceEntry>,
    pub join_trace: String,
    pub join_subsets: Vec<PricedSubset>,
    join_scan_components: Vec<Vec<Option<String>>>,
}

impl OptimizationResult {
    pub fn take_join_search(&mut self) -> JoinTrace {
        JoinTrace {
            text: std::mem::take(&mut self.join_trace),
            scan_components: std::mem::take(&mut self.join_scan_components),
            subsets: std::mem::take(&mut self.join_subsets),
        }
    }

    pub fn format_trace(&self) -> String {
        let mut out = String::new();
        for entry in &self.trace {
            if entry.changed {
                out.push_str(&format!(
                    "[iter {}] Rule {} APPLIED:\n{}\n",
                    entry.iteration, entry.rule_name, entry.plan_tree
                ));
            }
        }
        if out.is_empty() {
            out.push_str("No RBO rules modified the plan.\n");
        }
        out.push_str(&self.join_trace);
        out
    }
}

/// Staged Rule-Based & Cost-Based Optimizer with per-rule trace logging.
pub struct Optimizer {
    skipped_rule: Option<&'static str>,
    topology: Option<JoinReorder>,
    normalize_rules: Vec<Box<dyn OptimizerRule>>,
    rules: Vec<Box<dyn OptimizerRule>>,
    max_iterations: usize,
}

impl Default for Optimizer {
    fn default() -> Self {
        Self::new()
    }
}

const PRE_REORDER_LAYOUT_RULES: &[&dyn OptimizerRule] = &[
    &rules::common_subplans::PreReorderCommonSubplans,
    &rules::cte::SharedCteFilters,
    &rules::projection_pruning::FinalProjectionPruning,
    &RedundantElimination,
];

const POST_LAYOUT_RULES: &[&dyn OptimizerRule] = &[
    &rules::common_subplans::CommonSubplans,
    &rules::cte::SharedCteFilters,
    &rules::projection_pruning::FinalProjectionPruning,
    &RedundantElimination,
    &rules::narrow_join_project::NarrowJoinProject,
    &rules::projection_pruning::FinalProjectionPruning,
    &RedundantElimination,
];

impl Optimizer {
    pub fn new() -> Self {
        Self::for_worker_pool(1, 0)
    }

    pub fn for_worker_pool(workers: usize, broadcast_threshold: u64) -> Self {
        Self {
            skipped_rule: None,
            topology: Some(JoinReorder {
                workers,
                broadcast_threshold,
            }),
            // Stage 1: Decorrelate subqueries and inline single-use and repeatable scan CTEs before
            // RBO/CBO.
            normalize_rules: vec![
                Box::new(rules::SubqueryDecorrelation),
                Box::new(rules::InlineCte),
            ],
            // Stage 2: Main RBO/CBO fixed-point without CommonSubplans CTE barriers.
            rules: vec![
                Box::new(rules::SubqueryDecorrelation),
                Box::new(rules::InlineCte),
                Box::new(ConstantFolding),
                Box::new(rules::fuse_aggregates::MergeSameTableAggregates),
                Box::new(FilterMerge),
                Box::new(rules::join_reductions::JoinReductions),
                Box::new(rules::EquivalencePropagation),
                Box::new(PredicatePushdown),
                Box::new(rules::cte::SharedCteFilters),
                Box::new(rules::WindowTopNPushdown),
                Box::new(ProjectionPruning),
                Box::new(rules::existential::ExistentialSelfJoin),
                Box::new(LimitPushdown),
                Box::new(RedundantElimination),
            ],
            max_iterations: 8,
        }
    }

    pub fn with_rules(rules: Vec<Box<dyn OptimizerRule>>, max_iterations: usize) -> Self {
        Self {
            skipped_rule: None,
            topology: None,
            normalize_rules: Vec::new(),
            rules,
            max_iterations,
        }
    }

    /// Omit one named rewrite in every stage while preserving the other rules and topology.
    pub fn without_rule(mut self, name: &'static str) -> Self {
        self.skipped_rule = Some(name);
        self
    }

    pub fn optimize(&self, plan: LogicalPlan) -> Result<LogicalPlan, IrError> {
        self.optimize_with_stats(plan, None)
    }

    pub fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<LogicalPlan, IrError> {
        self.optimize_with_observer(plan, stats, |_, _, _, _| {})
    }

    pub fn optimize_with_trace(&self, plan: LogicalPlan) -> Result<OptimizationResult, IrError> {
        self.optimize_with_trace_and_stats(plan, None)
    }

    pub fn optimize_with_trace_and_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<OptimizationResult, IrError> {
        let mut trace = Vec::new();
        let join_trace = std::cell::RefCell::new(JoinTrace::default());
        let mut observe = |iteration, name, changed, p: &LogicalPlan| {
            record(&mut trace, iteration, name, changed, p)
        };
        let (plan, iteration) = self.normalize(plan, stats, &mut observe)?;
        let plan = self.finish(
            plan,
            self.topology,
            stats,
            iteration,
            Some(&join_trace),
            &mut observe,
        )?;
        let join_trace = join_trace.into_inner();
        Ok(OptimizationResult {
            plan,
            trace,
            join_trace: join_trace.text,
            join_subsets: join_trace.subsets,
            join_scan_components: join_trace.scan_components,
        })
    }

    pub fn optimize_pre_routing(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
        trace: bool,
    ) -> Result<PreRoutingPlan, IrError> {
        let mut trace = trace.then(Vec::new);
        let (plan, next_iteration) =
            self.normalize(plan, stats, &mut |iteration, name, changed, plan| {
                if let Some(trace) = &mut trace {
                    record(trace, iteration, name, changed, plan);
                }
            })?;
        Ok(PreRoutingPlan {
            plan,
            trace,
            next_iteration,
        })
    }

    /// Complete the optimizer exactly once after the worker topology is known.
    pub fn finalize_for_topology(
        &self,
        prepared: PreRoutingPlan,
        workers: usize,
        broadcast_threshold: u64,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<OptimizationResult, IrError> {
        let PreRoutingPlan {
            plan,
            mut trace,
            next_iteration,
        } = prepared;
        let pool = self.topology.map(|_| JoinReorder {
            workers,
            broadcast_threshold,
        });
        let join_trace = trace
            .as_ref()
            .map(|_| std::cell::RefCell::new(JoinTrace::default()));
        let plan = self.finish(
            plan,
            pool,
            stats,
            next_iteration,
            join_trace.as_ref(),
            &mut |iteration, name, changed, plan| {
                if let Some(trace) = &mut trace {
                    record(trace, iteration, name, changed, plan);
                }
            },
        )?;
        let join_trace = join_trace
            .map(std::cell::RefCell::into_inner)
            .unwrap_or_default();
        Ok(OptimizationResult {
            plan,
            trace: trace.unwrap_or_default(),
            join_trace: join_trace.text,
            join_subsets: join_trace.subsets,
            join_scan_components: join_trace.scan_components,
        })
    }

    /// Run the standard optimizer and borrow the plan after each rule, including
    /// unchanged applications. Observers can inspect structured plans without
    /// cloning them or parsing EXPLAIN text.
    pub fn optimize_with_observer(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
        mut observe: impl FnMut(usize, &'static str, bool, &LogicalPlan),
    ) -> Result<LogicalPlan, IrError> {
        let (plan, next_iteration) = self.normalize(plan, stats, &mut observe)?;
        self.finish(
            plan,
            self.topology,
            stats,
            next_iteration,
            None,
            &mut observe,
        )
    }

    fn apply_rules(
        &self,
        mut plan: LogicalPlan,
        rules: &[&dyn OptimizerRule],
        iteration: usize,
        stats: Option<&dyn StatisticsProvider>,
        observe: &mut impl FnMut(usize, &'static str, bool, &LogicalPlan),
    ) -> Result<(LogicalPlan, bool), IrError> {
        let mut any_changed = false;
        for &rule in rules {
            if self.skipped_rule == Some(rule.name()) {
                continue;
            }
            let (next_plan, changed) = rule.optimize_with_stats(plan, stats)?;
            observe(iteration, rule.name(), changed, &next_plan);
            plan = next_plan;
            any_changed |= changed;
        }
        Ok((plan, any_changed))
    }

    fn normalize(
        &self,
        mut plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
        observe: &mut impl FnMut(usize, &'static str, bool, &LogicalPlan),
    ) -> Result<(LogicalPlan, usize), IrError> {
        let norm: Vec<_> = self.normalize_rules.iter().map(|r| r.as_ref()).collect();
        (plan, _) = self.apply_rules(plan, &norm, 0, stats, observe)?;
        let main: Vec<_> = self.rules.iter().map(|r| r.as_ref()).collect();
        let mut next_iter = 0usize;
        for iteration in 0..self.max_iterations {
            next_iter = iteration + 1;
            let (next_plan, any_changed) =
                self.apply_rules(plan, &main, iteration, stats, observe)?;
            plan = next_plan;
            if !any_changed {
                break;
            }
        }
        // Admission and execution must see the same materialized scans and
        // projected widths, including non-join common subplans and grouped membership.
        // Defer inner-join CTE lifting until after JoinReorder so SQL FROM order cannot
        // freeze an unselective fact-dimension prefix across selective dimensions.
        if self.topology.is_some() {
            let pre: &[&dyn OptimizerRule] = &[
                &rules::aggregate_membership::GroupedMembership,
                &rules::intersect_inputs::IntersectInputs,
            ];
            (plan, _) = self.apply_rules(plan, pre, next_iter, stats, observe)?;
            (plan, _) =
                self.apply_rules(plan, PRE_REORDER_LAYOUT_RULES, next_iter, stats, observe)?;
        }
        Ok((plan, next_iter))
    }

    fn finish(
        &self,
        mut plan: LogicalPlan,
        pool: Option<JoinReorder>,
        stats: Option<&dyn StatisticsProvider>,
        next_iter: usize,
        join_trace: Option<&std::cell::RefCell<JoinTrace>>,
        observe: &mut impl FnMut(usize, &'static str, bool, &LogicalPlan),
    ) -> Result<LogicalPlan, IrError> {
        if let (Some(trace), Some(stats)) = (join_trace, stats) {
            for table in plan.referenced_tables() {
                for reason in stats.ignored_statistics(&table) {
                    writeln!(
                        trace.borrow_mut().text,
                        "statistics table={table} ignored={reason}"
                    )
                    .unwrap();
                }
            }
        }
        if let Some(rule) = pool {
            if self.skipped_rule != Some(JoinReorder::NAME) {
                let (next, changed) = rule.search(plan, stats, join_trace)?;
                observe(next_iter, JoinReorder::NAME, changed, &next);
                plan = next;
                // Reordering exposes new join inputs for predicate and aggregate
                // placement. Revisit those rules without starting a second search.
                if changed {
                    let dependent: &[&dyn OptimizerRule] = &[
                        &PredicatePushdown,
                        &rules::join_reductions::JoinReductions,
                        &rules::existential::ExistentialSelfJoin,
                    ];
                    (plan, _) = self.apply_rules(plan, dependent, next_iter + 1, stats, observe)?;
                }
            }
            // Lift shared inner-join subplans after JoinReorder has placed selective
            // dimensions at the bottom of each branch.
            (plan, _) = self.apply_rules(plan, POST_LAYOUT_RULES, next_iter + 1, stats, observe)?;
        }
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::LogicalPlan;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::lit;

    use super::*;
    use crate::test_utils::MockStats;
    use crate::test_utils::inner_join;

    fn orders_schema() -> Schema {
        Schema::new(vec![
            Field::new("o_orderkey", DataType::Int64, false),
            Field::new("o_custkey", DataType::Int64, false),
            Field::new("o_totalprice", DataType::Float64, false),
            Field::new("o_comment", DataType::Utf8, true),
        ])
    }

    fn customer_schema() -> Schema {
        Schema::new(vec![
            Field::new("c_custkey", DataType::Int64, false),
            Field::new("c_mktsegment", DataType::Utf8, false),
            Field::new("c_acctbal", DataType::Float64, false),
        ])
    }

    #[test]
    fn expand_prunes_uniformly_and_pushes_only_invariant_keys() {
        use goose_ir::Expr;
        use goose_ir::ScalarValue;
        let source = LogicalPlan::TableScan(TableScanSpec::new("orders", orders_schema()));
        let sets = vec![
            vec![
                col("o_custkey"),
                col("o_orderkey"),
                col("o_totalprice"),
                lit(0_i64),
            ],
            vec![
                col("o_custkey"),
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
                col("o_totalprice"),
                lit(1_i64),
            ],
        ];
        let names = ["fixed", "rolled", "price", "set_id"].map(str::to_owned);
        let schema = goose_ir::plan::expand_schema(&source.schema(), &sets, &names).unwrap();
        assert!(schema.field(1).nullable);
        let expand = LogicalPlan::Expand {
            input: Box::new(source),
            projections: sets,
            schema,
        };
        let pred = col("fixed")
            .eq(lit(1_i64))
            .and(col("rolled").gt(lit(1_i64)))
            .and(col("set_id").eq(lit(0_i64)));
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(expand),
                predicate: pred,
            }),
            exprs: vec![col("rolled")],
            schema: Schema::new(vec![Field::new("rolled", DataType::Int64, true)]),
        };
        let optimized = Optimizer::new().optimize(plan).unwrap();
        fn find(p: &LogicalPlan) -> Option<&LogicalPlan> {
            if matches!(p, LogicalPlan::Expand { .. }) {
                Some(p)
            } else {
                p.children().into_iter().find_map(find)
            }
        }
        let Some(LogicalPlan::Expand {
            projections,
            schema,
            input,
        }) = find(&optimized)
        else {
            panic!("Expand missing")
        };
        assert!(projections.iter().all(|p| p.len() == schema.len()));
        assert!(schema.index_of("price").is_none());
        assert!(schema.index_of("fixed").is_none());
        assert!(input.any_expr(&mut |e| e == &col("o_custkey").eq(lit(1_i64))));
        assert!(!input.any_expr(&mut |e| e == &col("o_orderkey").gt(lit(1_i64))));
        assert!(optimized.any_expr(&mut |e| e == &col("set_id").eq(lit(0_i64))));
        assert!(optimized.any_expr(&mut |e| e == &col("rolled").gt(lit(1_i64))));
    }

    #[test]
    fn test_cost_based_join_reorder_star_schema_and_outer_safety() {
        let stats = MockStats::rows([
            ("lineorder", 6_000_000),
            ("ddate", 2_557),
            ("part", 200_000),
            ("supplier", 2_000),
        ])
        .with_ndvs([
            // Only the filtered supplier qualifies for the FK overlap adjustment.
            ("lineorder", "lo_suppkey", 1_800),
            ("supplier", "s_suppkey", 2_000),
            ("lineorder", "lo_orderdate", 2_557),
            ("ddate", "d_datekey", 2_557),
        ]);

        let lo_s = Schema::new(vec![
            Field::new("lo_orderdate", DataType::Int32, false),
            Field::new("lo_partkey", DataType::Int64, false),
            Field::new("lo_suppkey", DataType::Int64, false),
            Field::new("lo_revenue", DataType::Int64, false),
        ]);
        let dd_s = Schema::new(vec![
            Field::new("d_datekey", DataType::Int32, false),
            Field::new("d_year", DataType::Int32, false),
        ]);
        let p_s = Schema::new(vec![
            Field::new("p_partkey", DataType::Int64, false),
            Field::new("p_brand1", DataType::Utf8, false),
        ]);
        let s_s = Schema::new(vec![
            Field::new("s_suppkey", DataType::Int64, false),
            Field::new("s_region", DataType::Utf8, false),
        ]);

        let lo = LogicalPlan::TableScan(TableScanSpec::new("lineorder", lo_s.clone()));
        let dd = LogicalPlan::TableScan(TableScanSpec::new("ddate", dd_s.clone()));
        let part = LogicalPlan::TableScan(TableScanSpec::new("part", p_s.clone()));
        let supp = LogicalPlan::TableScan(TableScanSpec::new("supplier", s_s.clone()));

        // Original bad order: ((lineorder JOIN unfiltered_ddate) JOIN filtered_part) JOIN
        // filtered_supplier
        let j1 = inner_join(lo, dd, vec![(col("lo_orderdate"), col("d_datekey"))]);
        let j2 = inner_join(j1, part, vec![(col("lo_partkey"), col("p_partkey"))]);
        let j3 = inner_join(j2, supp, vec![(col("lo_suppkey"), col("s_suppkey"))]);
        let top_filter = LogicalPlan::Filter {
            input: Box::new(j3.clone()),
            predicate: col("p_brand1")
                .eq(lit("MFGR#2239"))
                .and(col("s_region").eq(lit("EUROPE"))),
        };
        let proj_schema = Schema::new(vec![
            Field::new("d_year", DataType::Int32, false),
            Field::new("lo_revenue", DataType::Int64, false),
        ]);
        let root = LogicalPlan::Project {
            input: Box::new(top_filter),
            exprs: vec![col("d_year"), col("lo_revenue")],
            schema: proj_schema.clone(),
        };

        let optimizer = Optimizer::new();
        let no_catalog = optimizer.optimize_with_trace(root.clone()).unwrap();
        let risk_edges = no_catalog
            .join_trace
            .lines()
            .filter(|line| line.starts_with("join estimate "))
            .collect::<Vec<_>>()
            .join("\n");
        insta::assert_snapshot!(
            "star_join_without_statistics",
            format!("{}\n{risk_edges}", no_catalog.plan.display_tree())
        );
        let plain = optimizer
            .optimize_pre_routing(root.clone(), Some(&stats), false)
            .unwrap();
        let plain = optimizer
            .finalize_for_topology(plain, 1, 0, Some(&stats))
            .unwrap();
        assert!(plain.join_trace.is_empty());
        let res = optimizer
            .optimize_with_trace_and_stats(root, Some(&stats))
            .unwrap();
        assert_eq!(res.join_trace, include_str!("tests/star_join.trace"));
        assert!(
            res.join_subsets
                .iter()
                .any(|s| s.cost_rows.is_none() && s.point.is_none())
        );
        assert!(
            res.join_subsets
                .iter()
                .any(|s| s.point.is_some() && s.mask.is_power_of_two())
        );
        assert!(
            res.trace.iter().any(|step| {
                step.rule_name == "FinalProjectionPruning"
                    && step.iteration < optimizer.max_iterations
            }),
            "join reordering and projection pruning must converge"
        );
        let tree = res.plan.display_tree();
        // Selective supplier and part joins MUST run before unfiltered ddate!
        let pos_supp = tree.find("supplier").unwrap();
        let pos_part = tree.find("part").unwrap();
        let pos_ddate = tree.find("ddate").unwrap();
        assert!(
            pos_supp < pos_ddate && pos_part < pos_ddate,
            "tree:\n{tree}"
        );
        insta::assert_snapshot!("star_join", tree);
        assert_eq!(res.plan.schema(), proj_schema);
    }

    #[test]
    fn test_optimizer_rules_through_sink_preserve_output_and_prune_deep() {
        use goose_ir::ParquetEncoderProfile;
        use goose_ir::SinkFormat;
        use goose_ir::SinkOptions;
        use goose_ir::SinkSpec;
        use goose_ir::SinkWriteMode;

        let orders = LogicalPlan::TableScan(TableScanSpec::new("orders", orders_schema()));
        let customer = LogicalPlan::TableScan(TableScanSpec::new("customer", customer_schema()));
        let join = inner_join(orders, customer, vec![(col("o_custkey"), col("c_custkey"))]);
        let filtered = LogicalPlan::Filter {
            input: Box::new(join),
            predicate: col("o_totalprice")
                .gt(lit(100.0) + lit(50.0))
                .and(col("c_mktsegment").eq(lit("BUILDING"))),
        };
        let proj_schema = Schema::new(vec![
            Field::new("o_orderkey", DataType::Int64, false),
            Field::new("c_mktsegment", DataType::Utf8, false),
        ]);
        let proj = LogicalPlan::Project {
            input: Box::new(filtered),
            exprs: vec![col("o_orderkey"), col("c_mktsegment")],
            schema: proj_schema.clone(),
        };
        let mut spec = SinkSpec::new(
            "/tmp/sink_out",
            SinkFormat::Parquet,
            SinkWriteMode::Overwrite,
        );
        spec.partition_by = vec!["c_mktsegment".into()];
        spec.options = SinkOptions::new().with_profile(ParquetEncoderProfile::FastQuery);
        let sink = LogicalPlan::Sink {
            input: Box::new(proj),
            spec,
        };

        let opt = Optimizer::new().optimize_with_trace(sink).unwrap();
        let tree = opt.plan.display_tree();
        assert!(
            tree.contains("filters=[(o_totalprice > 150)]"),
            "constant filter must reach orders: {tree}"
        );
        assert!(
            tree.contains("filters=[(c_mktsegment = 'BUILDING')]"),
            "customer filter must reach its scan: {tree}"
        );
        assert!(
            !tree.contains("o_comment") && !tree.contains("c_acctbal"),
            "unused scan columns: {tree}"
        );
        insta::assert_snapshot!("sink_filter_projection", tree);
        assert_eq!(opt.plan.schema(), SinkSpec::output_schema());
        // Sink input keeps both projected columns (o_orderkey, c_mktsegment)
        let LogicalPlan::Sink { input, .. } = &opt.plan else {
            panic!("expected Sink");
        };
        assert_eq!(input.schema(), proj_schema);
    }

    #[test]
    fn test_join_reorder_seeds_by_estimated_rows_not_raw_base_rows() {
        // `huge` has 10M base rows, but a very selective filter reduces est_rows dramatically below
        // `mid` (500K unfiltered).
        let stats = MockStats::rows([("huge", 10_000_000), ("mid", 500_000), ("tiny", 1_000)]);

        let h_s = Schema::new(vec![
            Field::new("h_k", DataType::Int64, false),
            Field::new("h_a", DataType::Int64, false),
            Field::new("h_b", DataType::Int64, false),
            Field::new("h_c", DataType::Int64, false),
        ]);
        let m_s = Schema::new(vec![
            Field::new("m_k", DataType::Int64, false),
            Field::new("m_t", DataType::Int64, false),
        ]);
        let t_s = Schema::new(vec![Field::new("t_k", DataType::Int64, false)]);

        // Three equality predicates on `huge`: 10_000_000 * 0.05^3 = 1_250 est_rows << 500_000
        // (`mid`)!
        let huge = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "huge",
                h_s.clone(),
            ))),
            predicate: col("h_a")
                .eq(lit(1_i64))
                .and(col("h_b").eq(lit(2_i64)))
                .and(col("h_c").eq(lit(3_i64))),
        };
        let mid = LogicalPlan::TableScan(TableScanSpec::new("mid", m_s.clone()));
        let tiny = LogicalPlan::TableScan(TableScanSpec::new("tiny", t_s.clone()));

        let j1 = inner_join(huge, mid, vec![(col("h_k"), col("m_k"))]);
        let j2 = inner_join(j1, tiny, vec![(col("m_t"), col("t_k"))]);

        let window = goose_ir::WindowExpr {
            func: goose_ir::WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![],
            order_by: vec![],
            frame: None,
            filter: None,
            output_name: "rownum".into(),
            data_type: DataType::Int64,
        };
        let windowed = LogicalPlan::Window {
            schema: goose_ir::WindowExpr::stage_schema(
                std::slice::from_ref(&window),
                None,
                &j2.schema(),
            )
            .unwrap(),
            window_exprs: vec![window],
            partition_limit: None,
            input: Box::new(j2.clone()),
        };
        let expanded = LogicalPlan::Expand {
            projections: vec![vec![col("h_k")]],
            schema: Schema::new(vec![Field::new("h_k", DataType::Int64, false)]),
            input: Box::new(j2.clone()),
        };
        for (name, plan) in [
            ("selective_join_expand", expanded),
            ("selective_join_window", windowed),
            ("selective_join", j2),
        ] {
            let tree = Optimizer::new()
                .optimize_with_stats(plan, Some(&stats))
                .unwrap()
                .display_tree();
            assert!(
                tree.find("TableScan: mid").unwrap() < tree.find("TableScan: huge").unwrap(),
                "join the filtered relation before the unfiltered mid input in execution order: {tree}"
            );
            insta::assert_snapshot!(name, tree);
        }
    }

    #[test]
    fn common_subplans_defers_inner_joins_until_after_join_reorder() {
        use goose_ir::JoinType;

        let stats = MockStats::rows([
            ("fact", 10_000_000),
            ("store", 100),
            ("promo", 1_000),
            ("date_dim", 73_000),
            ("item", 200_000),
        ])
        .with_ndvs([
            ("fact", "f_store_sk", 100),
            ("store", "s_store_sk", 100),
            ("fact", "f_promo_sk", 1_000),
            ("promo", "p_promo_sk", 1_000),
            ("fact", "f_date_sk", 73_000),
            ("date_dim", "d_date_sk", 73_000),
            ("fact", "f_item_sk", 200_000),
            ("item", "i_item_sk", 200_000),
        ]);

        let fact_schema = Schema::new(vec![
            Field::new("f_store_sk", DataType::Int64, false),
            Field::new("f_promo_sk", DataType::Int64, false),
            Field::new("f_date_sk", DataType::Int64, false),
            Field::new("f_item_sk", DataType::Int64, false),
            Field::new("f_price", DataType::Float64, false),
        ]);
        let store_schema = Schema::new(vec![
            Field::new("s_store_sk", DataType::Int64, false),
            Field::new("s_gmt", DataType::Int64, false),
        ]);
        let promo_schema = Schema::new(vec![
            Field::new("p_promo_sk", DataType::Int64, false),
            Field::new("p_flag", DataType::Int64, false),
        ]);
        let date_schema = Schema::new(vec![
            Field::new("d_date_sk", DataType::Int64, false),
            Field::new("d_year", DataType::Int64, false),
            Field::new("d_moy", DataType::Int64, false),
        ]);
        let item_schema = Schema::new(vec![
            Field::new("i_item_sk", DataType::Int64, false),
            Field::new("i_cat", DataType::Int64, false),
        ]);

        let scan = |name: &str, schema: &Schema| {
            LogicalPlan::TableScan(TableScanSpec::new(name, schema.clone()))
        };
        let filtered_store = || scan("store", &store_schema);
        let filtered_promo = || LogicalPlan::Filter {
            input: Box::new(scan("promo", &promo_schema)),
            predicate: col("p_flag").eq(lit(1_i64)),
        };
        let filtered_date = || LogicalPlan::Filter {
            input: Box::new(scan("date_dim", &date_schema)),
            predicate: col("d_year")
                .eq(lit(1998_i64))
                .and(col("d_moy").eq(lit(11_i64))),
        };
        let filtered_item = || LogicalPlan::Filter {
            input: Box::new(scan("item", &item_schema)),
            predicate: col("i_cat").eq(lit(7_i64)),
        };

        // Both branches start with `fact ⋈ store` (unselective), matching DS61's SQL FROM order,
        // before joining selective `date_dim` and `item` (and `promo` on the left branch).
        let promo_join = {
            let j1 = inner_join(
                scan("fact", &fact_schema),
                filtered_store(),
                vec![(col("f_store_sk"), col("s_store_sk"))],
            );
            let j2 = inner_join(
                j1,
                filtered_promo(),
                vec![(col("f_promo_sk"), col("p_promo_sk"))],
            );
            let j3 = inner_join(
                j2,
                filtered_date(),
                vec![(col("f_date_sk"), col("d_date_sk"))],
            );
            inner_join(
                j3,
                filtered_item(),
                vec![(col("f_item_sk"), col("i_item_sk"))],
            )
        };
        let all_join = {
            let j1 = inner_join(
                scan("fact", &fact_schema),
                filtered_store(),
                vec![(col("f_store_sk"), col("s_store_sk"))],
            );
            let j2 = inner_join(
                j1,
                filtered_date(),
                vec![(col("f_date_sk"), col("d_date_sk"))],
            );
            inner_join(
                j2,
                filtered_item(),
                vec![(col("f_item_sk"), col("i_item_sk"))],
            )
        };

        let sum_price = |alias: &str| goose_ir::sum(col("f_price")).alias(alias);
        let agg = |input: LogicalPlan, alias: &str| LogicalPlan::Aggregate {
            input: Box::new(input),
            group_exprs: vec![],
            aggr_exprs: vec![sum_price(alias)],
            default_groups: vec![],
            schema: Schema::new(vec![Field::new(alias, DataType::Float64, true)]),
        };

        let left = agg(promo_join, "promotions");
        let right = agg(all_join, "total");
        let schema = Schema::new(vec![
            Field::new("promotions", DataType::Float64, true),
            Field::new("total", DataType::Float64, true),
        ]);
        let plan = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Cross,
            on: vec![],
            filter: None,
            schema,
        };

        let opt = Optimizer::new();
        let pre = opt.optimize_pre_routing(plan, Some(&stats), false).unwrap();
        let pre_tree = pre.plan.display_tree();
        assert!(
            !pre_tree.contains("CteScan:"),
            "pre-routing must not freeze shared inner-join prefixes before JoinReorder:\n{pre_tree}"
        );

        let finalized = opt
            .finalize_for_topology(pre, 1, 8 * 1024 * 1024, Some(&stats))
            .unwrap();
        let final_tree = finalized.plan.display_tree();
        assert!(
            final_tree.contains("WithCtes"),
            "post-reorder CommonSubplans should still share the reordered join subtree:\n{final_tree}"
        );
        // The lifted CTE must already include selective `date_dim` and `item` filters
        // rather than materializing the raw 10M-row `fact ⋈ store` prefix.
        let LogicalPlan::WithCtes { ctes, .. } = &finalized.plan else {
            panic!("expected top-level WithCtes:\n{final_tree}");
        };
        let cte_trees: String = ctes
            .iter()
            .map(|c| c.plan.display_tree())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            cte_trees.contains("TableScan: date_dim") && !cte_trees.contains("TableScan: store"),
            "shared CTE should lift the selective post-reorder fact ⋈ date_dim subtree instead of freezing unselective store:\n{cte_trees}"
        );

        // Non-join common subplans (e.g. repeated Aggregates) must still lift pre-routing.
        let dup_agg = LogicalPlan::Aggregate {
            input: Box::new(scan("fact", &fact_schema)),
            group_exprs: vec![col("f_store_sk")],
            aggr_exprs: vec![sum_price("s")],
            default_groups: vec![],
            schema: Schema::new(vec![
                Field::new("f_store_sk", DataType::Int64, false),
                Field::new("s", DataType::Float64, true),
            ]),
        };
        let union_schema = dup_agg.schema();
        let dup_plan = LogicalPlan::Union {
            all: true,
            inputs: vec![dup_agg.clone(), dup_agg],
            schema: union_schema,
        };
        let pre_non_join = opt
            .optimize_pre_routing(dup_plan, Some(&stats), false)
            .unwrap();
        assert!(
            pre_non_join.plan.display_tree().contains("WithCtes"),
            "non-join common subplans must still lift before routing:\n{}",
            pre_non_join.plan.display_tree()
        );
    }
}
