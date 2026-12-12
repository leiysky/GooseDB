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

pub(crate) mod aggregate;
mod display;
mod join;
mod order;
mod physical;
mod prune;
use aggregate::plan_distinct;
pub(crate) use join::swap_build_side;
pub use physical::PhysicalCteDef;
pub use physical::PhysicalPlan;
pub(crate) use prune::prune_join_outputs;
pub(crate) mod build_side;
mod eager;
pub use build_side::BuildSide;
pub use build_side::LeftBuild;
pub use build_side::WitnessSpec;
pub(crate) mod properties;
pub(crate) use properties::hash_partitioning;
use properties::Delivered;
use properties::Required;
pub(crate) mod cardinality;
pub(crate) mod filter_lineage;
pub mod filter_sample;
mod size;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Display;
use std::sync::Arc;

use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::next_column_id;
use goose_ir::properties::OrderKey;
use goose_ir::split_conjunction;
use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::ColumnKey;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_vector::TableSource;
pub use size::FanoutEstimate;

use crate::config::ExecutionConfig;
use crate::error::ExecError;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::HashAggMode;

fn join_display<T: Display>(items: &[T]) -> String {
    items
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

fn all_field_keys(schema: &Schema) -> HashSet<ColumnKey> {
    schema.fields.iter().map(Field::key).collect()
}

fn uses_cte_as_asof_build(plan: &LogicalPlan) -> bool {
    plan.try_visit(&mut |node| -> Result<(), ()> {
        if let LogicalPlan::AsofJoin { right, .. } = node {
            right.try_visit(&mut |input| match input {
                LogicalPlan::CteRef { .. } => Err(()),
                _ => Ok(()),
            })?;
        }
        Ok(())
    })
    .is_err()
}

fn default_key_positions(default_groups: &[Vec<ScalarValue>], positions: &[usize]) -> Vec<usize> {
    if default_groups.is_empty() {
        Vec::new()
    } else {
        positions.to_vec()
    }
}

pub(crate) fn wrap_single_exchange(plan: PhysicalPlan, num_workers: usize) -> PhysicalPlan {
    Required::partition(Partitioning::Single, num_workers, false).enforce(plan)
}

pub struct PhysicalPlanner<'a> {
    pub config: &'a ExecutionConfig,
    pub catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    pub stats: Option<&'a dyn goose_ir::StatisticsProvider>,
}

impl<'a> PhysicalPlanner<'a> {
    pub fn new(
        config: &'a ExecutionConfig,
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    ) -> Self {
        Self::new_with_stats(config, catalog, None)
    }

    pub fn new_with_stats(
        config: &'a ExecutionConfig,
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
        stats: Option<&'a dyn goose_ir::StatisticsProvider>,
    ) -> Self {
        Self {
            config,
            catalog,
            stats,
        }
    }

    pub fn plan(&self, logical: &LogicalPlan) -> exn::Result<PhysicalPlan, ExecError> {
        self.plan_for_workers(logical, 1)
    }

    /// Plan exchange boundaries for the requested pool width, including workers still joining.
    pub fn plan_for_workers(
        &self,
        logical: &LogicalPlan,
        target_workers: usize,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        Ok(self.plan_with_choices(logical, target_workers, false)?.0)
    }

    /// Explain the alternatives considered by the same search used for execution.
    pub fn explain_for_workers(
        &self,
        logical: &LogicalPlan,
        target_workers: usize,
    ) -> exn::Result<String, ExecError> {
        let (physical, choices) = self.plan_with_choices(logical, target_workers, true)?;
        Ok(Self::display_choices(&physical, &choices))
    }

    /// Format the plan and its optional optimizer cost trace without replanning.
    pub fn display_choices(physical: &PhysicalPlan, choices: &[String]) -> String {
        let mut tree = physical.display_tree();
        if !choices.is_empty() {
            tree.push_str("\n== Physical alternatives ==\n");
            tree.push_str(&choices.join("\n"));
        }
        tree
    }

    /// Plan the query and optionally retain the physical search trace.
    pub fn plan_with_choices(
        &self,
        logical: &LogicalPlan,
        target_workers: usize,
        trace: bool,
    ) -> exn::Result<(PhysicalPlan, Vec<String>), ExecError> {
        let mut grouping = false;
        let mut window = false;
        let subquery = logical.any_expr(&mut |expr| match expr {
            Expr::OuterColumn { .. }
            | Expr::Exists { .. }
            | Expr::InSubquery { .. }
            | Expr::ScalarSubquery(_) => true,
            _ => {
                grouping |= matches!(expr, Expr::Grouping(_));
                window |= matches!(expr, Expr::WindowFunction(_));
                false
            }
        });
        let error = if subquery {
            Some("Subqueries must be decorrelated before physical planning")
        } else if grouping {
            Some("GROUPING must be lowered before planning")
        } else if window {
            Some("Window functions must be lifted before physical planning")
        } else {
            None
        };
        if let Some(message) = error {
            return Err(exn::Exn::new(ExecError::internal(message)));
        }
        let num_workers = self.config.planning_workers(target_workers);
        let mut sizes = size::PlanSizer::new_with_stats(self.catalog, self.stats);
        sizes.search.trace = trace.then(Vec::new);
        let mut phys = self.plan_node(logical, num_workers, &mut sizes)?;
        let root_req = all_field_keys(&phys.schema());
        prune_join_outputs(&mut phys, &root_req, self.catalog);
        build_side::prepare(&mut phys, self.catalog);
        Ok((phys, sizes.search.trace.unwrap_or_default()))
    }

    fn plan_node(
        &self,
        logical: &LogicalPlan,
        num_workers: usize,
        sizes: &mut size::PlanSizer,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        self.plan_with_preference(logical, num_workers, sizes, &[])
    }

    fn plan_with_preference(
        &self,
        logical: &LogicalPlan,
        num_workers: usize,
        sizes: &mut size::PlanSizer,
        preferred: &[Expr],
    ) -> exn::Result<PhysicalPlan, ExecError> {
        match logical {
            LogicalPlan::TableScan(spec) => Ok(PhysicalPlan::Scan { spec: spec.clone() }),
            LogicalPlan::Values { schema, rows } => Ok(PhysicalPlan::Values {
                schema: schema.clone(),
                rows: rows.clone(),
            }),
            LogicalPlan::EmptyRelation {
                produce_one_row,
                schema,
            } => Ok(PhysicalPlan::EmptyRelation {
                produce_one_row: *produce_one_row,
                schema: schema.clone(),
            }),
            LogicalPlan::Unnest {
                outer_on,
                input,
                exprs,
                fields,
            } => {
                let input_schema = input.schema();
                let preferred = remap_preference(preferred, &input_schema, |i| {
                    Some(col_ref(input_schema.field(i)))
                });
                let input = self.plan_with_preference(input, num_workers, sizes, &preferred)?;
                goose_ir::plan::validate_unnest(&input.schema(), exprs, fields, outer_on.as_ref())
                    .map_err(ExecError::from)?;
                Ok(PhysicalPlan::Unnest {
                    outer_on: outer_on.clone(),
                    input: Box::new(input),
                    exprs: exprs.clone(),
                    fields: fields.clone(),
                })
            }
            LogicalPlan::Expand {
                input,
                projections,
                schema,
            } => {
                let input = self.plan_node(input, num_workers, sizes)?;
                goose_ir::plan::validate_expand_schema(&input.schema(), projections, schema)
                    .map_err(ExecError::from)?;
                Ok(PhysicalPlan::Expand {
                    input: Box::new(input),
                    projections: projections.clone(),
                    schema: schema.clone(),
                })
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                partition_limit,
                schema,
            } => {
                let first = window_exprs
                    .first()
                    .ok_or_else(|| ExecError::internal("Empty window stage"))?;
                let mut child = match self.try_plan_window_rollup_input(
                    input,
                    window_exprs,
                    *partition_limit,
                    num_workers,
                    sizes,
                )? {
                    Some(planned) => planned,
                    None => {
                        self.plan_with_preference(input, num_workers, sizes, &first.partition_by)?
                    }
                };
                if num_workers > 1 {
                    let partitioning = if first.partition_by.is_empty() {
                        Partitioning::Single
                    } else {
                        Partitioning::Hash(first.partition_by.clone(), num_workers)
                    };
                    let req = Required::partition(partitioning, num_workers, true);
                    if req.needs_exchange(&child) {
                        child = push_local_window_prefix(child, window_exprs, *partition_limit)?;
                    }
                    child = req.enforce(child);
                }
                let child_schema = child.schema();
                let mut phys_schema = goose_ir::WindowExpr::stage_schema(
                    window_exprs,
                    *partition_limit,
                    &child_schema,
                )
                .map_err(ExecError::from)?;
                let base_len = child_schema.len();
                let orig_win_start = schema.len().saturating_sub(window_exprs.len());
                for (pf, orig_f) in phys_schema.fields[base_len..]
                    .iter_mut()
                    .zip(&schema.fields[orig_win_start..])
                {
                    pf.id = orig_f.id;
                }
                Ok(PhysicalPlan::Window {
                    input: Box::new(child),
                    window_exprs: window_exprs.clone(),
                    partition_limit: *partition_limit,
                    partial: false,
                    schema: phys_schema,
                })
            }
            // A shared definition read by the order-sensitive side must be evaluated
            // once, in the same order for every reference. Keep its binding scope
            // together instead of reading only one shard of a distributed CTE.
            LogicalPlan::WithCtes { .. } if num_workers > 1 && uses_cte_as_asof_build(logical) => {
                Ok(PhysicalPlan::Exchange {
                    input: Box::new(PhysicalPlan::OrderedProducer {
                        input: Box::new(self.plan_node(logical, 1, sizes)?),
                    }),
                    partitioning: Partitioning::Single,
                })
            }
            LogicalPlan::WithCtes { ctes, body } => sizes.in_cte_scope(ctes, |sizes| {
                let mut phys_ctes = Vec::with_capacity(ctes.len());
                for (idx, cte) in ctes.iter().enumerate() {
                    let cte_pref = if num_workers > 1 {
                        let consumers: Vec<&LogicalPlan> = ctes[idx + 1..]
                            .iter()
                            .map(|c| &c.plan)
                            .chain(std::iter::once(body.as_ref()))
                            .collect();
                        cte_join_preference(cte.id, &cte.plan.schema(), &consumers)
                    } else {
                        Vec::new()
                    };
                    let plan =
                        self.plan_with_preference(&cte.plan, num_workers, sizes, &cte_pref)?;
                    sizes.record_cte(cte.id, &cte.plan);
                    sizes.record_cte_partitioning(cte.id, hash_partitioning(&plan));
                    phys_ctes.push(PhysicalCteDef { id: cte.id, plan });
                }
                let body = self.plan_with_preference(body, num_workers, sizes, preferred)?;
                Ok(PhysicalPlan::WithCtes {
                    ctes: phys_ctes,
                    body: Box::new(body),
                })
            }),
            LogicalPlan::CteRef { id, schema } => Ok(PhysicalPlan::CteRef {
                id: *id,
                schema: schema.clone(),
                partitioning: sizes.cte_partitioning(*id),
            }),
            LogicalPlan::SubqueryAlias {
                input,
                alias,
                schema,
            } => {
                let qualified = schema.with_qualifier(alias);
                let child = input.schema();
                let mapped =
                    remap_preference(preferred, &qualified, |i| Some(col(&child.field(i).name)));
                self.plan_with_preference(input, num_workers, sizes, &mapped)
            }
            LogicalPlan::Filter { input, predicate } => {
                let inp = self.plan_with_preference(input, num_workers, sizes, preferred)?;
                Ok(self.push_filter_into_scan(inp, predicate))
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let mapped = remap_preference(preferred, schema, |i| {
                    let expr = match &exprs[i] {
                        Expr::Alias { expr, .. } => expr.as_ref(),
                        other => other,
                    };
                    matches!(expr, Expr::Column { .. }).then(|| expr.clone())
                });
                let inp = self.plan_with_preference(input, num_workers, sizes, &mapped)?;
                Ok(PhysicalPlan::Project {
                    input: Box::new(inp),
                    exprs: exprs.clone(),
                    schema: schema.clone(),
                })
            }
            LogicalPlan::Aggregate {
                default_groups,
                input,
                group_exprs,
                aggr_exprs,
                schema,
            } => self.plan_aggregate(
                input,
                group_exprs,
                aggr_exprs,
                default_groups,
                schema,
                num_workers,
                sizes,
                preferred,
            ),
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                filter,
                schema,
            } => self.plan_join(
                left,
                right,
                *join_type,
                on,
                filter,
                schema,
                num_workers,
                sizes,
                preferred,
            ),
            asof @ LogicalPlan::AsofJoin { .. } => self.plan_asof_join(asof, num_workers, sizes),
            LogicalPlan::Sort { input, exprs } | LogicalPlan::TopN { input, exprs, .. } => {
                let fetch = match logical {
                    LogicalPlan::TopN { fetch, .. } => Some(*fetch),
                    _ => None,
                };
                let required = Required::ordered(exprs, num_workers);
                if let Some(winner) = sizes.search.cached(logical, &required) {
                    return Ok(winner);
                }
                let child = self.plan_node(input, num_workers, sizes)?;
                let search = sizes.search.reserve(&required);
                let result = match fetch {
                    None => required.enforce(child),
                    Some(k) => self.plan_ordered_limit(
                        child,
                        input,
                        &required,
                        k,
                        num_workers,
                        sizes,
                        search,
                    ),
                };
                if search {
                    sizes.search.remember(logical, required, &result);
                }
                Ok(result)
            }
            LogicalPlan::Limit { input, skip, fetch } => {
                let mut inp = self.plan_node(input, num_workers, sizes)?;
                if num_workers > 1 {
                    let local_lim = PhysicalPlan::Limit {
                        input: Box::new(inp),
                        skip: 0,
                        fetch: fetch.map(|f| skip.saturating_add(f)),
                    };
                    inp = Required::partition(Partitioning::Single, num_workers, false)
                        .enforce(local_lim);
                }
                // An inner prefix also bounds the outer page. Pass the combined
                // range directly to the sort so it can skip rows during merge.
                if let PhysicalPlan::Limit {
                    input,
                    skip: 0,
                    fetch: Some(prefix),
                } = inp
                {
                    let remaining = prefix.saturating_sub(*skip);
                    return Ok(PhysicalPlan::Limit {
                        input,
                        skip: *skip,
                        fetch: Some(fetch.map_or(remaining, |n| remaining.min(n))),
                    });
                }
                Ok(PhysicalPlan::Limit {
                    input: Box::new(inp),
                    skip: *skip,
                    fetch: *fetch,
                })
            }
            LogicalPlan::Distinct { input } => {
                let mut input = self.plan_node(input, num_workers, sizes)?;
                if let Some(pushed) =
                    eager::plan_distinct(&input, num_workers, self.catalog, self.stats)?
                {
                    input = pushed;
                }
                Ok(plan_distinct(input, num_workers))
            }
            LogicalPlan::SetOperation {
                inputs,
                op,
                all,
                schema,
            } => {
                let mut children = inputs
                    .iter()
                    .map(|c| self.plan_node(c, num_workers, sizes))
                    .collect::<Result<Vec<_>, _>>()?;
                if !*all && can_lower_set_operation_to_join(&children, schema) {
                    return Ok(self.lower_set_operation_to_join(
                        inputs,
                        children,
                        *op,
                        schema,
                        num_workers,
                        sizes,
                    ));
                }
                if num_workers > 1 {
                    children = properties::align_set(children, num_workers);
                }
                Ok(PhysicalPlan::SetOperation {
                    inputs: children,
                    op: *op,
                    all: *all,
                    schema: schema.clone(),
                })
            }
            LogicalPlan::Union {
                inputs,
                all,
                schema,
            } => {
                let phys_inputs: Vec<PhysicalPlan> = inputs
                    .iter()
                    .map(|i| {
                        if preferred.is_empty() {
                            self.plan_node(i, num_workers, sizes)
                        } else {
                            let child_schema = i.schema();
                            let mapped = remap_preference(preferred, schema, |slot| {
                                let field = child_schema.fields.get(slot)?;
                                (field.data_type == schema.field(slot).data_type)
                                    .then(|| col_ref(field))
                            });
                            self.plan_with_preference(i, num_workers, sizes, &mapped)
                        }
                    })
                    .collect::<Result<_, _>>()?;
                let u = PhysicalPlan::Union {
                    inputs: phys_inputs,
                    schema: schema.clone(),
                };
                if *all {
                    Ok(u)
                } else {
                    Ok(plan_distinct(u, num_workers))
                }
            }
            LogicalPlan::Sink { input, spec } => {
                // Each worker writes a file for every partition value it holds. Hashing
                // rows by the partition columns gives each value a single writer.
                let input_schema = input.schema();
                let part_exprs = (num_workers > 1
                    && !spec.partition_by.is_empty()
                    && !spec.is_single_file_target()
                    && !matches!(spec.format, SinkFormat::Memory | SinkFormat::Custom(_)))
                .then(|| {
                    spec.partition_by
                        .iter()
                        .map(|name| Some(col_ref(input_schema.field(input_schema.index_of(name)?))))
                        .collect::<Option<Vec<_>>>()
                })
                .flatten();
                let mut inp = match &part_exprs {
                    Some(keys) => {
                        let inp = self.plan_with_preference(input, num_workers, sizes, keys)?;
                        // A single stream, or a hash on any subset of the partition
                        // columns, already gives every partition value one writer.
                        let part = Partitioning::Hash(keys.clone(), num_workers);
                        if properties::delivered_distribution(&inp).colocates(
                            &inp.schema(),
                            &part,
                            true,
                        ) {
                            inp
                        } else {
                            Required::partition(part, num_workers, true).enforce(inp)
                        }
                    }
                    None => self.plan_node(input, num_workers, sizes)?,
                };
                if spec.is_single_file_target() {
                    inp = wrap_single_exchange(inp, num_workers);
                }
                Ok(PhysicalPlan::Sink {
                    input: Box::new(inp),
                    spec: spec.clone(),
                })
            }
        }
    }

    fn push_filter_into_scan(&self, inp: PhysicalPlan, predicate: &Expr) -> PhysicalPlan {
        let PhysicalPlan::Scan { mut spec } = inp else {
            return PhysicalPlan::Filter {
                input: Box::new(inp),
                predicate: predicate.clone(),
            };
        };
        let Some(ts) = self.catalog.get(&spec.table_name) else {
            return PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan { spec }),
                predicate: predicate.clone(),
            };
        };
        let mut residual = Vec::new();
        let mut stripped_any = false;
        for c in split_conjunction(predicate.clone()) {
            if ts.supports_exact_filter(&c) {
                if !spec.filters.contains(&c) {
                    spec.filters.push(c);
                }
                stripped_any = true;
            } else {
                residual.push(c);
            }
        }
        if !stripped_any {
            return PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan { spec }),
                predicate: predicate.clone(),
            };
        }
        let scan_node = PhysicalPlan::Scan { spec };
        match combine_conjunction(residual) {
            Some(rem) => PhysicalPlan::Filter {
                input: Box::new(scan_node),
                predicate: rem,
            },
            None => scan_node,
        }
    }

    fn lower_set_operation_to_join(
        &self,
        logical_inputs: &[LogicalPlan],
        children: Vec<PhysicalPlan>,
        op: goose_ir::SetOp,
        schema: &Schema,
        num_workers: usize,
        sizes: &mut size::PlanSizer<'_>,
    ) -> PhysicalPlan {
        let join_type = match op {
            goose_ir::SetOp::Intersect => JoinType::LeftSemi,
            goose_ir::SetOp::Except => JoinType::LeftAnti,
        };
        let null_equals_null = vec![true; schema.len()];
        let mut iter = children.into_iter();
        let first_physical = iter.next().expect("lowered set operation has >= 2 inputs");
        let left_distinct = set_input_provably_distinct(&logical_inputs[0], &first_physical);
        let lbytes = sizes.size(&logical_inputs[0]).est_bytes;
        let mut acc = first_physical;
        for (idx, mut p_right) in iter.enumerate() {
            let ls = acc.schema();
            let rs = p_right.schema();
            let on: Vec<(Expr, Expr)> = ls
                .fields
                .iter()
                .zip(&rs.fields)
                .map(|(l, r)| (goose_ir::col_ref(l), goose_ir::col_ref(r)))
                .collect();
            if num_workers > 1 {
                let r_est = sizes.size(&logical_inputs[idx + 1]);
                let alignment = properties::JoinAlignment::new(
                    &acc,
                    &p_right,
                    &on,
                    num_workers,
                    lbytes,
                    r_est.est_bytes,
                );
                let hash_bytes = Some(alignment.shuffle_bytes(lbytes, r_est.est_bytes));
                let repart_cost = hash_bytes.map(|h| {
                    goose_ir::stats::repartition_exchange_cost(
                        h,
                        self.config.broadcast_threshold_bytes,
                        num_workers,
                    )
                });
                let right_cost = (properties::delivered_distribution(&acc)
                    != properties::Distribution::Broadcast)
                    .then(|| {
                        goose_ir::stats::broadcast_exchange_cost(
                            r_est.broadcast_bytes,
                            lbytes,
                            repart_cost,
                            self.config.broadcast_threshold_bytes,
                            num_workers,
                        )
                    })
                    .flatten();
                if right_cost.is_some_and(|c| repart_cost.is_none_or(|h| c < h)) {
                    p_right = properties::Required::partition(
                        Partitioning::Broadcast,
                        num_workers,
                        false,
                    )
                    .enforce(p_right);
                } else {
                    (acc, p_right) = alignment.apply(acc, p_right);
                }
            }
            acc = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(acc),
                right: Box::new(p_right),
                join_type,
                on,
                null_equals_null: null_equals_null.clone(),
                filter: None,
                schema: ls,
                output_projection: None,
            };
        }
        let acc_schema = acc.schema();
        if acc_schema != *schema {
            acc = PhysicalPlan::Project {
                input: Box::new(acc),
                exprs: acc_schema.fields.iter().map(goose_ir::col_ref).collect(),
                schema: schema.clone(),
            };
        }
        if !left_distinct {
            acc = plan_distinct(acc, num_workers);
        }
        acc
    }
}

fn has_unique_column_keys(schema: &Schema) -> bool {
    schema
        .fields
        .iter()
        .enumerate()
        .all(|(i, f)| schema.index_of_key(&f.key()) == Some(i))
}

fn can_lower_set_operation_to_join(children: &[PhysicalPlan], schema: &Schema) -> bool {
    if children.len() < 2 || schema.fields.is_empty() || !has_unique_column_keys(schema) {
        return false;
    }
    children.iter().all(|child| {
        let s = child.schema_ref();
        s.len() == schema.len()
            && has_unique_column_keys(&s)
            && s.fields
                .iter()
                .zip(&schema.fields)
                .all(|(a, b)| a.data_type == b.data_type)
    })
}

fn rewrite_expr_columns(expr: Expr, resolve: &impl Fn(&Expr) -> Option<Expr>) -> Option<Expr> {
    if matches!(expr, Expr::Column { .. }) {
        return resolve(&expr);
    }
    goose_ir::tree::try_map_expr_children(expr, |child| {
        rewrite_expr_columns(child, resolve)
            .map(goose_ir::tree::Transformed::yes)
            .ok_or(())
    })
    .ok()
    .map(|t| t.data)
}

impl PhysicalPlanner<'_> {
    /// When a distributed pure ranking `Window` with `partition_limit` sits directly
    /// over a prefix-chain `ROLLUP` (through optional `SubqueryAlias` and `Project`),
    /// pass the remapped prefix window into `plan_aggregate_with_window_prune` so
    /// complete lower rollup levels prune in-place without a `SharedCte` or full
    /// `RollupOutput` materialization.
    fn try_plan_window_rollup_input(
        &self,
        input: &LogicalPlan,
        window_exprs: &[goose_ir::WindowExpr],
        partition_limit: Option<usize>,
        num_workers: usize,
        sizes: &mut size::PlanSizer,
    ) -> exn::Result<Option<PhysicalPlan>, ExecError> {
        if num_workers <= 1 {
            return Ok(None);
        }
        let Some(limit) = partition_limit.filter(|&k| k > 0) else {
            return Ok(None);
        };
        let Some(first) = window_exprs.first() else {
            return Ok(None);
        };
        if first.order_by.is_empty()
            || !window_exprs.iter().all(|w| {
                w.func.is_rank()
                    && w.filter.is_none()
                    && w.partition_by == first.partition_by
                    && w.order_by == first.order_by
            })
        {
            return Ok(None);
        }
        let Some(prefix_func) = goose_ir::WindowExpr::prefix_function(window_exprs) else {
            return Ok(None);
        };

        let mut cur = input;
        let mut part_exprs = first.partition_by.clone();
        let mut order_exprs = first.order_by.clone();
        let mut project_wrap: Option<(&[Expr], &Schema)> = None;

        loop {
            match cur {
                LogicalPlan::SubqueryAlias {
                    input: inner,
                    alias,
                    schema,
                } => {
                    let qualified = schema.with_qualifier(alias);
                    let child_schema = inner.schema();
                    let map_col = |e: &Expr| {
                        let slot = goose_ir::properties::column_slot(e, &qualified)
                            .or_else(|| goose_ir::properties::column_slot(e, schema))?;
                        Some(col_ref(child_schema.fields.get(slot)?))
                    };
                    let Some(next_part) = part_exprs
                        .into_iter()
                        .map(|e| rewrite_expr_columns(e, &map_col))
                        .collect::<Option<Vec<_>>>()
                    else {
                        return Ok(None);
                    };
                    let Some(next_order) = order_exprs
                        .into_iter()
                        .map(|mut s| {
                            s.expr = rewrite_expr_columns(s.expr, &map_col)?;
                            Some(s)
                        })
                        .collect::<Option<Vec<_>>>()
                    else {
                        return Ok(None);
                    };
                    part_exprs = next_part;
                    order_exprs = next_order;
                    cur = inner;
                }
                LogicalPlan::Project {
                    input: inner,
                    exprs,
                    schema,
                } if project_wrap.is_none() => {
                    let inner_schema = inner.schema();
                    if !exprs
                        .iter()
                        .all(|e| goose_function::expr_is_infallible(e, Some(&inner_schema)))
                    {
                        return Ok(None);
                    }
                    let map_col = |e: &Expr| {
                        let slot = goose_ir::properties::column_slot(e, schema)?;
                        let mapped = match exprs.get(slot)? {
                            Expr::Alias { expr, .. } => expr.as_ref(),
                            other => other,
                        };
                        Some(mapped.clone())
                    };
                    let Some(next_part) = part_exprs
                        .into_iter()
                        .map(|e| rewrite_expr_columns(e, &map_col))
                        .collect::<Option<Vec<_>>>()
                    else {
                        return Ok(None);
                    };
                    let Some(next_order) = order_exprs
                        .into_iter()
                        .map(|mut s| {
                            s.expr = rewrite_expr_columns(s.expr, &map_col)?;
                            Some(s)
                        })
                        .collect::<Option<Vec<_>>>()
                    else {
                        return Ok(None);
                    };
                    part_exprs = next_part;
                    order_exprs = next_order;
                    project_wrap = Some((exprs.as_slice(), schema));
                    cur = inner;
                }
                _ => break,
            }
        }

        let LogicalPlan::Aggregate {
            input: agg_input,
            group_exprs,
            aggr_exprs,
            default_groups,
            schema: agg_schema,
        } = cur
        else {
            return Ok(None);
        };
        if !matches!(agg_input.as_ref(), LogicalPlan::Expand { .. }) {
            return Ok(None);
        }
        // Every window expression evaluated inside `RollupPrunedPartial` must be
        // infallible, deterministic, and resolve unambiguously against the finalized
        // aggregate schema.
        let expr_ok = |e: &Expr| -> bool {
            if !goose_function::expr_is_infallible(e, Some(agg_schema)) {
                return false;
            }
            !e.any_expr(&mut |node| {
                matches!(
                    node,
                    Expr::ScalarFunction {
                        func: goose_ir::ScalarFunc::SamplePriority,
                        ..
                    }
                ) || (matches!(node, Expr::Column { .. })
                    && goose_ir::properties::column_slot(node, agg_schema).is_none())
            })
        };
        if !part_exprs.iter().all(expr_ok) || !order_exprs.iter().all(|s| expr_ok(&s.expr)) {
            return Ok(None);
        }

        let local_win = goose_ir::WindowExpr {
            func: prefix_func,
            args: Vec::new(),
            partition_by: part_exprs.clone(),
            order_by: order_exprs,
            frame: None,
            filter: None,
            output_name: "__rollup_rank_prefix".into(),
            data_type: DataType::Int64,
        };
        let hint = aggregate::RollupWindowHint { local_win, limit };
        let agg_plan = self.plan_aggregate_with_window_prune(
            agg_input,
            group_exprs,
            aggr_exprs,
            default_groups,
            agg_schema,
            num_workers,
            sizes,
            &part_exprs,
            Some(&hint),
        )?;
        let wrapped = match project_wrap {
            Some((exprs, schema)) => PhysicalPlan::Project {
                input: Box::new(agg_plan),
                exprs: exprs.to_vec(),
                schema: schema.clone(),
            },
            None => agg_plan,
        };
        Ok(Some(wrapped))
    }
}

/// Before shuffling rows into a partitioned or gathered ranking `Window` with a
/// `partition_limit`, prune each worker shard locally with the stage's inclusive
/// prefix ranking function (`DenseRank > Rank > RowNumber`) and project away the
/// temporary rank column. Any row whose local rank exceeds `limit` cannot enter
/// the global prefix (the prefix of a union is contained in the union of its
/// prefixes), preserving all ties and NULL sort keys while cutting shuffle
/// volume to at most `workers * partitions * limit` rows.
fn push_local_window_prefix(
    child: PhysicalPlan,
    window_exprs: &[goose_ir::WindowExpr],
    partition_limit: Option<usize>,
) -> exn::Result<PhysicalPlan, ExecError> {
    let Some(limit) = partition_limit.filter(|&k| k > 0) else {
        return Ok(child);
    };
    let Some(first) = window_exprs.first() else {
        return Ok(child);
    };
    if first.order_by.is_empty()
        || !window_exprs.iter().all(|w| {
            w.func.is_rank()
                && w.filter.is_none()
                && w.partition_by == first.partition_by
                && w.order_by == first.order_by
        })
    {
        return Ok(child);
    }
    let Some(prefix_func) = goose_ir::WindowExpr::prefix_function(window_exprs) else {
        return Ok(child);
    };
    let local_schema = child.schema();
    if !local_schema.fields.iter().enumerate().all(|(i, f)| {
        local_schema.resolve_column(f.column_id(), f.qualifier.as_deref(), &f.name) == Some(i)
    }) {
        return Ok(child);
    }
    let local_win = goose_ir::WindowExpr {
        func: prefix_func,
        args: Vec::new(),
        partition_by: first.partition_by.clone(),
        order_by: first.order_by.clone(),
        frame: None,
        filter: None,
        output_name: "__local_window_rank".into(),
        data_type: DataType::Int64,
    };
    let local_exprs = vec![local_win];
    let win_schema = goose_ir::WindowExpr::stage_schema(&local_exprs, Some(limit), &local_schema)
        .map_err(ExecError::from)?;
    let passthrough = local_schema.fields.iter().map(col_ref).collect();
    let local_window = PhysicalPlan::Window {
        input: Box::new(child),
        window_exprs: local_exprs,
        partition_limit: Some(limit),
        partial: true,
        schema: win_schema,
    };
    Ok(PhysicalPlan::Project {
        input: Box::new(local_window),
        exprs: passthrough,
        schema: local_schema,
    })
}

fn set_input_provably_distinct(mut logical: &LogicalPlan, physical: &PhysicalPlan) -> bool {
    while let LogicalPlan::SubqueryAlias { input, .. } = logical {
        logical = input;
    }
    matches!(
        logical,
        LogicalPlan::Distinct { .. }
            | LogicalPlan::SetOperation { all: false, .. }
            | LogicalPlan::Union { all: false, .. }
    ) || matches!(physical, PhysicalPlan::Distinct { partial: false, .. })
}

/// Resolve a join key expression through pass-through `Filter`/`Project`/`SubqueryAlias`
/// wrappers down to a column slot in `CteRef { id: cte_id }`.
fn resolve_cte_key_slot(mut plan: &LogicalPlan, cte_id: u64, expr: &Expr) -> Option<usize> {
    let mut current = expr.clone();
    loop {
        match plan {
            LogicalPlan::CteRef { id, schema } if *id == cte_id => {
                return goose_ir::properties::column_slot(&current, schema);
            }
            LogicalPlan::Filter { input, .. } => {
                plan = input;
            }
            LogicalPlan::SubqueryAlias {
                input,
                alias,
                schema,
            } => {
                let qualified = schema.with_qualifier(alias);
                let slot = goose_ir::properties::column_slot(&current, &qualified)
                    .or_else(|| goose_ir::properties::column_slot(&current, schema))?;
                current = col_ref(input.schema().fields.get(slot)?);
                plan = input;
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let slot = goose_ir::properties::column_slot(&current, schema)?;
                let mapped = match exprs.get(slot)? {
                    Expr::Alias { expr, .. } => expr.as_ref(),
                    other => other,
                };
                if !matches!(mapped, Expr::Column { .. }) {
                    return None;
                }
                current = mapped.clone();
                plan = input;
            }
            _ => return None,
        }
    }
}

fn collect_cte_join_keys(plan: &LogicalPlan, cte_id: u64, counts: &mut Vec<(Vec<usize>, usize)>) {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            ..
        } => {
            let mut record = |side: &LogicalPlan, keys: Vec<&Expr>| {
                let mut slots = Vec::new();
                for k in keys {
                    if let Some(s) = resolve_cte_key_slot(side, cte_id, k) {
                        if !slots.contains(&s) {
                            slots.push(s);
                        }
                    } else {
                        slots.clear();
                        break;
                    }
                }
                if !slots.is_empty() {
                    if let Some((_, n)) = counts.iter_mut().find(|(k, _)| *k == slots) {
                        *n += 1;
                    } else {
                        counts.push((slots, 1));
                    }
                }
            };
            if !on.is_empty() && !matches!(join_type, JoinType::Cross) {
                record(left, on.iter().map(|(l, _)| l).collect());
                record(right, on.iter().map(|(_, r)| r).collect());
            }
            collect_cte_join_keys(left, cte_id, counts);
            collect_cte_join_keys(right, cte_id, counts);
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let shadowed = ctes.iter().any(|c| c.id == cte_id);
            for c in ctes {
                if c.id == cte_id {
                    break;
                }
                collect_cte_join_keys(&c.plan, cte_id, counts);
            }
            if !shadowed {
                collect_cte_join_keys(body, cte_id, counts);
            }
        }
        other => {
            for child in other.children() {
                collect_cte_join_keys(child, cte_id, counts);
            }
        }
    }
}

/// Infer preferred hash-partitioning keys for a shared CTE from how consumers
/// equi-join against it, so multi-consumer self-joins stay co-located.
fn cte_join_preference(cte_id: u64, cte_schema: &Schema, consumers: &[&LogicalPlan]) -> Vec<Expr> {
    let mut counts: Vec<(Vec<usize>, usize)> = Vec::new();
    for consumer in consumers {
        collect_cte_join_keys(consumer, cte_id, &mut counts);
    }
    let Some((best_slots, _)) = counts
        .into_iter()
        .max_by(|(a_slots, a_cnt), (b_slots, b_cnt)| {
            a_cnt
                .cmp(b_cnt)
                .then_with(|| b_slots.len().cmp(&a_slots.len()))
        })
    else {
        return Vec::new();
    };
    best_slots
        .into_iter()
        .filter_map(|slot| cte_schema.fields.get(slot).map(col_ref))
        .collect()
}

// A pass-through project or relation alias may rename a window partition key.
fn remap_preference(
    preferred: &[Expr],
    output: &Schema,
    source: impl Fn(usize) -> Option<Expr>,
) -> Vec<Expr> {
    preferred
        .iter()
        .map(|key| {
            goose_ir::transform_expr_up(key.clone(), &mut |node| {
                if let Expr::Column {
                    id,
                    qualifier,
                    name,
                    ..
                } = &node
                {
                    let expr = output
                        .resolve_column(*id, qualifier.as_deref(), name)
                        .and_then(&source)
                        .ok_or_else(|| {
                            goose_ir::IrError::InvalidPlan(
                                "Partition column is computed or missing".into(),
                            )
                        })?;
                    return Ok(goose_ir::Transformed::yes(expr));
                }
                Ok(goose_ir::Transformed::no(node))
            })
            .map(|v| v.data)
        })
        .collect::<Result<Vec<_>, _>>()
        .unwrap_or_default()
}

pub(crate) fn hash_or_single_partitioning(
    keys: &[Expr],
    positions: &[usize],
    num_workers: usize,
) -> Partitioning {
    if keys.is_empty() {
        Partitioning::Single
    } else {
        Partitioning::Hash(partition_keys(keys, positions), num_workers)
    }
}

fn partition_keys(group_keys: &[Expr], positions: &[usize]) -> Vec<Expr> {
    if positions.is_empty() {
        group_keys.to_vec()
    } else {
        positions.iter().map(|&i| group_keys[i].clone()).collect()
    }
}

/// Estimate projected scan work, including columns needed only to evaluate filters.
pub fn estimate_scan_work(
    spec: &TableScanSpec,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> u64 {
    estimate_scan_work_with_stats(spec, catalog, None)
}

pub fn estimate_scan_work_with_stats(
    spec: &TableScanSpec,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> u64 {
    let mut spec = spec.clone();
    if let Some(cols) = &mut spec.projection {
        let mut refs = HashSet::new();
        for f in &spec.filters {
            f.referenced_columns(&mut refs);
        }
        cols.extend(refs.iter().filter_map(|name| spec.schema.index_of(name)));
        cols.sort_unstable();
        cols.dedup();
    }
    let output_work = size::PlanSizer::new_with_stats(catalog, stats)
        .scan(&spec, &spec.filters)
        .est_bytes;
    // A highly selective row predicate can still require every storage group. A pushed
    // LIMIT, on the other hand, may stop the scan before all candidate groups are read.
    if spec.limit.is_some() {
        return output_work;
    }
    let input_bytes = catalog.get(&spec.table_name).and_then(|source| {
        source.estimated_scan_input_bytes(spec.projection.as_deref(), &spec.filters)
    });
    output_work.max(input_bytes.unwrap_or_default())
}

#[cfg(test)]
mod tests;
