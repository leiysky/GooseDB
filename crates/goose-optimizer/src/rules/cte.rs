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

//! A single use stays inline so ordinary predicate and projection pushdown can cross it.
use std::collections::HashMap;

use goose_ir::transform_expr_up;
use goose_ir::transform_plan_up;
use goose_ir::CteDef;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Transformed;

use crate::OptimizerRule;

/// CTE rewrites can only change definitions attached to the relational tree.
/// Given a definition, its consumers can also occur in expression subqueries.
#[stacksafe::stacksafe]
pub(super) fn contains_cte(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::WithCtes { .. } | LogicalPlan::CteRef { .. }
    ) || plan.children().into_iter().any(contains_cte)
}

/// Visit only the expressions directly attached to `plan` (without recursing into relational
/// child plans), invoking `f` for each nested subquery plan found inside those expressions.
pub(super) fn visit_direct_subqueries(plan: &LogicalPlan, f: &mut impl FnMut(&LogicalPlan)) {
    plan.any_direct_expr(&mut |expr| {
        match expr {
            Expr::ScalarSubquery(sub)
            | Expr::Exists { subquery: sub, .. }
            | Expr::InSubquery { subquery: sub, .. } => f(sub),
            _ => {}
        }
        false
    });
}

/// Keep statement sinks at the root when attaching lifted subquery definitions.
pub(super) fn attach_ctes_below_sink(mut plan: LogicalPlan, ctes: Vec<CteDef>) -> LogicalPlan {
    if let LogicalPlan::Sink { input, .. } = &mut plan {
        **input = attach_ctes_below_sink(input.take(), ctes);
        plan
    } else {
        wrap_or_merge_ctes(plan, ctes)
    }
}

pub(super) fn wrap_or_merge_ctes(mut plan: LogicalPlan, new_defs: Vec<CteDef>) -> LogicalPlan {
    if let LogicalPlan::WithCtes { ctes, .. } = &mut plan {
        ctes.extend(new_defs);
        *ctes = topo_sort_ctes(std::mem::take(ctes));
        plan
    } else {
        LogicalPlan::WithCtes {
            ctes: topo_sort_ctes(new_defs),
            body: Box::new(plan),
        }
    }
}

/// Collect table sources whose statistics the executable query can use.
pub fn statistics_tables(plan: &LogicalPlan) -> std::collections::BTreeSet<String> {
    let mut tables = std::collections::BTreeSet::new();
    visit_reachable(plan, &mut HashMap::new(), &mut |node| {
        if let LogicalPlan::TableScan(scan) = node {
            tables.insert(scan.table_name.clone());
        }
    });
    tables
}

/// Definitions are in dependency order. Walk backwards from the body so an
/// unused CTE cannot trigger metadata I/O or count as a use of another CTE.
#[stacksafe::stacksafe]
fn visit_reachable(
    plan: &LogicalPlan,
    uses: &mut HashMap<u64, usize>,
    visit: &mut impl FnMut(&LogicalPlan),
) {
    visit(plan);
    match plan {
        LogicalPlan::CteRef { id, .. } => {
            *uses.entry(*id).or_default() += 1;
        }
        LogicalPlan::WithCtes { ctes, body } => {
            visit_reachable(body, uses, visit);
            for cte in ctes.iter().rev() {
                if uses.get(&cte.id).copied().unwrap_or(0) > 0 {
                    visit_reachable(&cte.plan, uses, visit);
                }
            }
        }
        _ => {
            visit_direct_subqueries(plan, &mut |sub| visit_reachable(sub, uses, visit));
            for child in plan.children() {
                visit_reachable(child, uses, visit);
            }
        }
    }
}

/// Topologically sort CTE definitions so every referenced CTE appears before its dependents,
/// inspecting both relational children and nested expression subqueries.
pub(crate) fn topo_sort_ctes(ctes: Vec<CteDef>) -> Vec<CteDef> {
    if ctes.len() <= 1 {
        return ctes;
    }
    fn collect_refs(plan: &LogicalPlan, out: &mut std::collections::HashSet<u64>) {
        match plan {
            LogicalPlan::CteRef { id, .. } => {
                out.insert(*id);
            }
            _ => {
                visit_direct_subqueries(plan, &mut |sub| collect_refs(sub, out));
                for child in plan.children() {
                    collect_refs(child, out);
                }
            }
        }
    }
    let by_id: HashMap<u64, usize> = ctes.iter().enumerate().map(|(i, c)| (c.id, i)).collect();
    let mut visited = vec![false; ctes.len()];
    let mut order = Vec::with_capacity(ctes.len());
    fn dfs(
        idx: usize,
        ctes: &[CteDef],
        by_id: &HashMap<u64, usize>,
        visited: &mut [bool],
        order: &mut Vec<usize>,
    ) {
        if visited[idx] {
            return;
        }
        visited[idx] = true;
        let mut refs = std::collections::HashSet::new();
        collect_refs(&ctes[idx].plan, &mut refs);
        let mut dep_idxs: Vec<usize> = refs
            .into_iter()
            .filter_map(|id| by_id.get(&id).copied())
            .collect();
        dep_idxs.sort_unstable();
        for dep in dep_idxs {
            dfs(dep, ctes, by_id, visited, order);
        }
        order.push(idx);
    }
    for i in 0..ctes.len() {
        dfs(i, &ctes, &by_id, &mut visited, &mut order);
    }
    let mut slots: Vec<Option<CteDef>> = ctes.into_iter().map(Some).collect();
    order.into_iter().filter_map(|i| slots[i].take()).collect()
}

/// Repeated consumers of a scan can each push their own predicates and projections.
fn is_inlineable_scan(mut plan: &LogicalPlan) -> bool {
    loop {
        match plan {
            LogicalPlan::TableScan(scan) => {
                return scan.limit.is_none() && scan.filters.iter().all(Expr::is_infallible);
            }
            LogicalPlan::SubqueryAlias { input, .. } => plan = input,
            LogicalPlan::Filter { input, predicate } if predicate.is_infallible() => plan = input,
            LogicalPlan::Project { input, exprs, .. } if exprs.iter().all(Expr::is_infallible) => {
                plan = input
            }
            _ => return false,
        }
    }
}

fn replace_cte_refs_in_expr(
    expr: Expr,
    inlined: &mut HashMap<u64, (LogicalPlan, usize)>,
) -> Result<Transformed<Expr>, goose_ir::IrError> {
    if inlined.is_empty() {
        return Ok(Transformed::no(expr));
    }
    transform_expr_up(expr, &mut |mut node| match &mut node {
        Expr::ScalarSubquery(sub)
        | Expr::Exists { subquery: sub, .. }
        | Expr::InSubquery { subquery: sub, .. } => {
            let r = replace_cte_refs(sub.take(), inlined)?;
            **sub = r.data;
            Ok(Transformed {
                data: node,
                transformed: r.transformed,
            })
        }
        _ => Ok(Transformed::no(node)),
    })
}

fn replace_cte_refs(
    plan: LogicalPlan,
    inlined: &mut HashMap<u64, (LogicalPlan, usize)>,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    if inlined.is_empty() {
        return Ok(Transformed::no(plan));
    }
    transform_plan_up(plan, &mut |node| {
        if let LogicalPlan::CteRef { id, .. } = &node {
            if let Some((definition, remaining)) = inlined.get_mut(id) {
                *remaining -= 1;
                let replacement = if *remaining == 0 {
                    inlined.remove(id).unwrap().0
                } else {
                    definition.clone()
                };
                return Ok(Transformed::yes(replacement));
            }
            return Ok(Transformed::no(node));
        }
        goose_ir::transform_plan_exprs(node, &mut |e| replace_cte_refs_in_expr(e, inlined))
    })
}

pub struct InlineCte;
impl OptimizerRule for InlineCte {
    fn name(&self) -> &'static str {
        "InlineCte"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        if !contains_cte(&plan) {
            return Ok((plan, false));
        }

        let mut uses = HashMap::new();
        visit_reachable(&plan, &mut uses, &mut |_| {});

        let res = transform_plan_up(plan, &mut |mut node| match &mut node {
            LogicalPlan::WithCtes { ctes, body } => {
                let mut changed = false;
                let mut kept: Vec<(usize, CteDef)> = Vec::with_capacity(ctes.len());
                let mut to_inline = HashMap::new();
                let mut orig_pos: HashMap<u64, usize> = HashMap::with_capacity(ctes.len());

                for (idx, cte) in std::mem::take(ctes).into_iter().enumerate() {
                    let count = uses.get(&cte.id).copied().unwrap_or(0);
                    if count == 0 {
                        changed = true;
                        continue;
                    }
                    orig_pos.insert(cte.id, idx);
                    // Inline any earlier eligible CTEs referenced inside this definition first.
                    let mut cte_plan = cte.plan;
                    if !to_inline.is_empty() {
                        let r = replace_cte_refs(cte_plan, &mut to_inline)?;
                        changed |= r.transformed;
                        cte_plan = r.data;
                    }
                    if !cte.materialized && (count == 1 || is_inlineable_scan(&cte_plan)) {
                        to_inline.insert(cte.id, (cte_plan, count));
                    } else {
                        kept.push((
                            idx,
                            CteDef {
                                materialized: cte.materialized,
                                id: cte.id,
                                plan: cte_plan,
                            },
                        ));
                    }
                }

                let mut body = body.take();
                if !to_inline.is_empty() {
                    let r = replace_cte_refs(body, &mut to_inline)?;
                    changed |= r.transformed;
                    body = r.data;
                }
                // Any remaining CTEs in `to_inline` were not consumed; reinsert in their original
                // topological position so dependencies are never reordered.
                if !to_inline.is_empty() {
                    for (id, (plan, _)) in to_inline {
                        let pos = orig_pos.get(&id).copied().unwrap_or(usize::MAX);
                        kept.push((
                            pos,
                            CteDef {
                                materialized: false,
                                id,
                                plan,
                            },
                        ));
                    }
                    kept.sort_by_key(|(pos, _)| *pos);
                }

                let kept: Vec<CteDef> = kept.into_iter().map(|(_, c)| c).collect();
                if kept.is_empty() {
                    Ok(Transformed::yes(body))
                } else {
                    Ok(Transformed {
                        data: LogicalPlan::WithCtes {
                            ctes: kept,
                            body: Box::new(body),
                        },
                        transformed: changed,
                    })
                }
            }
            _ => Ok(Transformed::no(node)),
        })?;
        Ok((res.data, res.transformed))
    }
}

/// PredicatePushdown moves consumer restrictions through ordinary aliases and projects first.
pub struct SharedCteFilters;
impl OptimizerRule for SharedCteFilters {
    fn name(&self) -> &'static str {
        "SharedCteFilters"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        if !contains_cte(&plan) {
            return Ok((plan, false));
        }

        use goose_ir::combine_conjunction;
        use goose_ir::split_conjunction;
        fn collect(
            p: &LogicalPlan,
            mut restrictions: Vec<Expr>,
            m: &mut HashMap<u64, Vec<Option<Expr>>>,
        ) {
            use super::bindings::map_columns;
            use super::bindings::slot;
            match p {
                LogicalPlan::CteRef { id, .. } => {
                    m.entry(*id)
                        .or_default()
                        .push(combine_conjunction(restrictions));
                }
                LogicalPlan::WithCtes { ctes, body } => {
                    collect(body, restrictions, m);
                    for cte in ctes.iter().rev() {
                        collect(&cte.plan, vec![], m);
                    }
                }
                LogicalPlan::Filter { input, predicate } => {
                    let schema = input.schema();
                    restrictions.extend(
                        split_conjunction(predicate.clone())
                            .into_iter()
                            .filter(|e| goose_function::expr_is_infallible(e, Some(&schema))),
                    );
                    collect(input, restrictions, m);
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    schema,
                } => {
                    let translated = restrictions
                        .iter()
                        .filter_map(|p| {
                            map_columns(p, |c| {
                                let e = super::bindings::unalias(exprs.get(slot(c, schema)?)?);
                                matches!(e, Expr::Column { .. }).then(|| e.clone())
                            })
                        })
                        .collect();
                    collect(input, translated, m);
                }
                LogicalPlan::SubqueryAlias {
                    input,
                    alias,
                    schema,
                } => {
                    let qualified = schema.with_qualifier(alias);
                    let source = input.schema();
                    let translated = restrictions
                        .iter()
                        .filter_map(|p| {
                            map_columns(p, |c| {
                                let i = slot(c, &qualified)?;
                                let e = goose_ir::col_ref(source.fields.get(i)?);
                                (slot(&e, &source) == Some(i)).then_some(e)
                            })
                        })
                        .collect();
                    collect(input, translated, m);
                }
                _ => {
                    // Any expression subquery referencing a CTE has no consumer restriction we can
                    // assume globally unless it's proven, so record `None` to stay sound.
                    visit_direct_subqueries(p, &mut |sub| collect(sub, vec![], m));
                    for c in p.children() {
                        collect(c, vec![], m);
                    }
                }
            }
        }
        let mut uses = HashMap::new();
        collect(&plan, vec![], &mut uses);
        let mut predicates = HashMap::new();
        for (id, list) in uses {
            if list.len() < 2 || list.iter().any(Option::is_none) {
                continue;
            }
            let mut unique = Vec::new();
            for p in list.into_iter().flatten() {
                if !unique.contains(&p) {
                    unique.push(p);
                }
            }
            unique.sort_by_cached_key(ToString::to_string);
            if let Some(or) = unique.into_iter().reduce(Expr::or) {
                let mut keys = std::collections::HashSet::new();
                or.referenced_column_keys(&mut keys);
                let mut keys: Vec<_> = keys.into_iter().collect();
                keys.sort();
                let mut conditions = vec![or.clone()];
                for k in keys {
                    if let Some(bound) = super::disjunction::side_predicate(
                        &or,
                        &[k].into_iter().collect(),
                        &Default::default(),
                        None,
                    ) {
                        if !conditions.contains(&bound) {
                            conditions.push(bound);
                        }
                    }
                }
                predicates.insert(id, combine_conjunction(conditions).unwrap());
            }
        }
        if predicates.is_empty() {
            return Ok((plan, false));
        }
        let next = transform_plan_up(plan, &mut |mut p| {
            if let LogicalPlan::WithCtes { ctes, .. } = &mut p {
                let mut changed = false;
                for cte in ctes.iter_mut() {
                    if let Some(pred) = predicates.get(&cte.id) {
                        changed |=
                            super::predicate_pushdown::push_implied(&mut cte.plan, pred.clone())?;
                    }
                }
                return Ok(Transformed {
                    data: p,
                    transformed: changed,
                });
            }
            Ok(Transformed::no(p))
        })?;
        Ok((next.data, next.transformed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statistics_follow_live_cte_dependencies_and_expression_subqueries() {
        let scan = |table| crate::test_utils::scan(table, &["key"]);
        let reference = |id| LogicalPlan::CteRef {
            id,
            schema: scan("used").schema(),
        };
        let plan = LogicalPlan::WithCtes {
            ctes: vec![
                CteDef {
                    materialized: false,
                    id: 1,
                    plan: scan("used"),
                },
                CteDef {
                    materialized: false,
                    id: 2,
                    plan: scan("unused"),
                },
                CteDef {
                    materialized: false,
                    id: 3,
                    plan: reference(1),
                },
            ],
            body: Box::new(LogicalPlan::Filter {
                input: Box::new(scan("body")),
                predicate: Expr::Exists {
                    subquery: Box::new(reference(3)),
                    negated: false,
                },
            }),
        };
        assert_eq!(
            statistics_tables(&plan).into_iter().collect::<Vec<_>>(),
            ["body", "used"]
        );
    }

    #[test]
    fn unnest_join_condition_contributes_cte_dependencies() {
        let schema = goose_ir::Schema::empty();
        let dependency = LogicalPlan::CteRef { id: 1, schema };
        let unnest = LogicalPlan::Unnest {
            input: Box::default(),
            exprs: vec![],
            fields: vec![],
            outer_on: Some(Expr::Exists {
                subquery: Box::new(dependency),
                negated: false,
            }),
        };
        let mut uses = HashMap::new();
        visit_reachable(&unnest, &mut uses, &mut |_| {});
        assert_eq!(uses, HashMap::from([(1, 1)]));
        let sorted = topo_sort_ctes(vec![
            CteDef {
                materialized: false,
                id: 2,
                plan: unnest,
            },
            CteDef {
                materialized: false,
                id: 1,
                plan: LogicalPlan::default(),
            },
        ]);
        assert_eq!(sorted.iter().map(|cte| cte.id).collect::<Vec<_>>(), [1, 2]);
    }
}
