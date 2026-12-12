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
mod tests;
