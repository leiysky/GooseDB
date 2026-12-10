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

//! Decorrelate grouped, distinct or limited non-equality predicates over the distinct outer
//! bindings.
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up;
use goose_ir::BinaryOp;
use goose_ir::CteDef;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;

use super::correlation_key;
use super::has_outer;
use super::Pulled;
use super::Rewrite;
use crate::rules::bindings::unalias;
use crate::rules::bindings::wrap_filter;
use crate::rules::cte::visit_direct_subqueries;

#[stacksafe::stacksafe]
pub(super) fn reserve_cte_ids(plan: &LogicalPlan, ids: &mut HashSet<u64>) {
    match plan {
        LogicalPlan::WithCtes { ctes, .. } => ids.extend(ctes.iter().map(|cte| cte.id)),
        LogicalPlan::CteRef { id, .. } => {
            ids.insert(*id);
        }
        _ => {}
    }
    visit_direct_subqueries(plan, &mut |sub| reserve_cte_ids(sub, ids));
    for child in plan.children() {
        reserve_cte_ids(child, ids);
    }
}

/// Whether the subquery can fail while reading an inner row before aggregation
/// reduces the rows to groups. Only the inputs of an aggregate function count, and
/// constant subexpressions are folded first. Expressions on the unary operators
/// directly above an aggregate see finished groups and are not checked. The
/// cardinality check of a nested scalar subquery can fail for any probe row.
fn reads_rows_fallibly(plan: &LogicalPlan) -> bool {
    /// Returns whether `plan` reads rows fallibly and whether its output rows are
    /// the groups of an aggregate.
    #[stacksafe::stacksafe]
    fn walk(plan: &LogicalPlan) -> (bool, bool) {
        let children = plan.children();
        let results: Vec<_> = children.iter().map(|child| walk(child)).collect();
        let below = results.iter().any(|(fallible, _)| *fallible);
        let schema = match children.as_slice() {
            [one] => one.schema(),
            [left, right] => left.schema().merge(&right.schema()),
            _ => plan.schema(),
        };
        let fallible = |e: &Expr| {
            let folded = crate::rules::constant_folding::fold_expr(e.clone(), &schema)
                .map_or_else(|_| e.clone(), |folded| folded.data);
            !folded.is_infallible_with(Some(&schema), true, &goose_function::scalar_is_total, None)
        };
        if let LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            ..
        } = plan
        {
            let own = group_exprs.iter().any(fallible)
                || aggr_exprs.iter().any(|agg| match unalias(agg) {
                    Expr::Aggregate {
                        args,
                        filter,
                        order_by,
                        ..
                    } => args
                        .iter()
                        .chain(filter.as_deref())
                        .chain(order_by.iter().map(|key| &key.expr))
                        .any(fallible),
                    other => fallible(other),
                });
            return (below || own, true);
        }
        if let [(_, true)] = results.as_slice() {
            return (below, true);
        }
        let own = match plan {
            LogicalPlan::Filter { predicate, .. } => fallible(predicate),
            LogicalPlan::Project { exprs, .. } => exprs.iter().any(fallible),
            LogicalPlan::Join {
                join_type,
                on,
                filter,
                ..
            } => {
                *join_type == JoinType::Single
                    || on.iter().any(|(l, r)| fallible(l) || fallible(r))
                    || filter.as_ref().is_some_and(fallible)
            }
            LogicalPlan::Sort { exprs, .. } | LogicalPlan::TopN { exprs, .. } => {
                exprs.iter().any(|key| fallible(&key.expr))
            }
            LogicalPlan::TableScan(spec) => spec.filters.iter().any(fallible),
            LogicalPlan::Window { window_exprs, .. } => window_exprs
                .iter()
                .flat_map(|w| w.expressions())
                .any(fallible),
            other => other.any_direct_expr(&mut |e| fallible(e)),
        };
        (below || own, false)
    }
    walk(plan).0
}

#[stacksafe::stacksafe]
fn needs_domain(plan: &LogicalPlan, per_binding: bool) -> bool {
    let per_binding = per_binding
        || matches!(
            plan,
            LogicalPlan::Aggregate { .. }
                | LogicalPlan::Limit { .. }
                | LogicalPlan::Distinct { .. }
        );
    if per_binding {
        let needs = |predicate: &Expr| {
            split_conjunction(predicate.clone())
                .iter()
                .any(|p| has_outer(p) && correlation_key(p).is_none())
        };
        match plan {
            LogicalPlan::Filter { predicate, .. } if needs(predicate) => return true,
            LogicalPlan::Join { on, filter, .. }
                if filter.as_ref().is_some_and(needs)
                    || on.iter().any(|(a, b)| {
                        (has_outer(a) || has_outer(b))
                            && correlation_key(&a.clone().eq(b.clone())).is_none()
                    }) =>
            {
                return true
            }
            _ => {}
        }
    }
    plan.children()
        .into_iter()
        .any(|p| needs_domain(p, per_binding))
}

impl Rewrite {
    pub(super) fn share_outer(&mut self, outer: &mut LogicalPlan) {
        if let LogicalPlan::CteRef { id, .. } = outer {
            if self
                .lifted_ctes
                .iter()
                .any(|cte| cte.id == *id && cte.materialized)
            {
                return;
            }
        }
        // Both consumers read the same outer rows, including any non-deterministic outputs.
        let mut id = self.cte_ids.len() as u64;
        while !self.cte_ids.insert(id) {
            id += 1;
        }
        let schema = outer.schema();
        self.lifted_ctes.push(CteDef {
            materialized: true,
            id,
            plan: outer.take(),
        });
        *outer = LogicalPlan::CteRef { id, schema };
    }

    pub(super) fn pull_for_outer(
        &mut self,
        outer: &mut LogicalPlan,
        inner: LogicalPlan,
        guard: Option<&Expr>,
    ) -> Result<Pulled, IrError> {
        if super::dependent::DependentJoin::required(&inner, false) {
            self.share_outer(outer);
            let source = wrap_filter(outer.clone(), guard.cloned().into_iter().collect());
            return super::dependent::DependentJoin::new(source, &inner, self)?
                .eliminate(inner, self);
        }
        // Restricting fallible row-level work to the outer bindings keeps an inner
        // row or group that no outer row selects from raising an error.
        let fallible = reads_rows_fallibly(&inner);
        if guard.is_none() && !fallible && !needs_domain(&inner, false) {
            return self.pull(inner);
        }
        self.share_outer(outer);
        let previous = self.domain_source.replace(wrap_filter(
            outer.clone(),
            guard.cloned().into_iter().collect(),
        ));
        let was_guarded = std::mem::replace(&mut self.guarded_domain, guard.is_some() || fallible);
        let result = self.pull(inner);
        self.guarded_domain = was_guarded;
        self.domain_source = previous;
        result
    }

    /// A guarded uncorrelated subquery is shared across selected outer rows.
    /// Route fallible operators through the one-row permission relation before
    /// they read their inputs. An empty permission relation supplies zero rows.
    pub(super) fn guard_evaluation(
        &mut self,
        inner: LogicalPlan,
        outer: &mut LogicalPlan,
        guard: &Expr,
    ) -> Result<LogicalPlan, IrError> {
        use goose_ir::lit;
        use goose_ir::transform_plan_up;

        use super::conditional;
        use super::restore;
        #[stacksafe::stacksafe]
        fn has_cardinality_check(plan: &LogicalPlan) -> bool {
            matches!(
                plan,
                LogicalPlan::Join {
                    join_type: JoinType::Single,
                    ..
                }
            ) || plan.children().into_iter().any(has_cardinality_check)
        }
        if !inner.any_expr(&mut |e| !e.is_infallible()) && !has_cardinality_check(&inner) {
            return Ok(inner);
        }
        self.share_outer(outer);
        let active = wrap_filter(outer.clone(), vec![guard.clone()]);
        let alias = guard.clone().alias(self.fresh());
        let field = alias.to_field(&active.schema())?.with_id(next_column_id());
        let flag = col_ref(&field);
        let permission = LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(active),
                exprs: vec![alias],
                schema: Schema::new(vec![field]),
            }),
            skip: 0,
            fetch: Some(1),
        };
        Ok(transform_plan_up(inner, &mut |mut node| {
            let original = node.schema();
            // Empty every leaf, including the probe of a nested scalar join.
            // This also prevents eager computation of fallible build-side join keys.
            if matches!(
                node,
                LogicalPlan::TableScan(_)
                    | LogicalPlan::CteRef { .. }
                    | LogicalPlan::Values { .. }
                    | LogicalPlan::EmptyRelation { .. }
            ) {
                return Ok(Transformed::yes(LogicalPlan::Join {
                    left: Box::new(node),
                    right: Box::new(permission.clone()),
                    join_type: JoinType::LeftSemi,
                    on: vec![],
                    filter: None,
                    schema: original,
                }));
            }
            let needs_flag = matches!(node, LogicalPlan::Filter { .. });
            let input = match &mut node {
                LogicalPlan::Filter { predicate, input } if !predicate.is_infallible() => input,
                LogicalPlan::Project { exprs, input, .. }
                    if exprs.iter().any(|e| !e.is_infallible()) =>
                {
                    input
                }
                LogicalPlan::Aggregate { input, .. }
                | LogicalPlan::Window { input, .. }
                | LogicalPlan::Unnest { input, .. }
                | LogicalPlan::Expand { input, .. } => input,
                LogicalPlan::Sort { exprs, input } | LogicalPlan::TopN { exprs, input, .. }
                    if exprs.iter().any(|s| !s.expr.is_infallible()) =>
                {
                    input
                }
                _ => return Ok(Transformed::no(node)),
            };
            let (join_type, schema) = if needs_flag {
                (JoinType::Cross, input.schema().merge(&permission.schema()))
            } else {
                (JoinType::LeftSemi, input.schema())
            };
            **input = LogicalPlan::Join {
                left: Box::new(input.take()),
                right: Box::new(permission.clone()),
                join_type,
                on: vec![],
                filter: None,
                schema,
            };
            if let LogicalPlan::Filter { predicate, .. } = &mut node {
                // Both inputs are referenced, preventing the optimizer from
                // pushing the fallible predicate below the permission check.
                *predicate = conditional(flag.clone(), predicate.take(), lit(false));
            }
            Ok(Transformed::yes(restore(node, original)))
        })?
        .data)
    }

    pub(super) fn ensure_binding_keys(&mut self, pulled: &mut Pulled) -> Result<(), IrError> {
        if pulled
            .predicates
            .iter()
            .all(|p| correlation_key(p).is_some())
        {
            return Ok(());
        }
        self.join_binding_domain(pulled).map(|_| ())
    }

    pub(super) fn join_binding_domain(&mut self, pulled: &mut Pulled) -> Result<Expr, IrError> {
        let source = self.domain_source.clone().ok_or_else(|| {
            IrError::invalid_sql("Missing binding domain for non-equality correlation")
        })?;
        let schema = source.schema();
        let mut bindings = Vec::new();
        for predicate in &pulled.predicates {
            predicate.any_expr(&mut |e| {
                if matches!(e, Expr::OuterColumn { .. }) && !bindings.contains(e) {
                    bindings.push(e.clone());
                }
                false
            });
        }
        let mut fields = Vec::new();
        let mut exprs = Vec::new();
        let mut replacements = HashMap::new();
        let mut keys = Vec::new();
        for binding in bindings {
            let Expr::OuterColumn {
                id,
                qualifier,
                name,
                depth: 1,
                ..
            } = &binding
            else {
                return Err(IrError::invalid_sql(
                    "Multiple lexical depths in correlated binding domain",
                ));
            };
            let index = schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .ok_or_else(|| IrError::invalid_plan("Unresolved correlated binding"))?;
            let alias = self.fresh();
            let expr = col_ref(schema.field(index)).alias(&alias);
            let field = expr.to_field(&schema)?.with_id(next_column_id());
            let reference = col_ref(&field);
            replacements.insert(binding.clone(), reference.clone());
            keys.push(binary(binding, BinaryOp::IsNotDistinctFrom, reference));
            exprs.push(expr);
            fields.push(field);
        }
        let domain_schema = Schema::new(fields);
        let domain = LogicalPlan::Distinct {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(source),
                exprs,
                schema: domain_schema.clone(),
            }),
        };
        let merged = pulled.plan.schema().merge(&domain_schema);
        let predicates = std::mem::replace(&mut pulled.predicates, keys)
            .into_iter()
            .map(|p| {
                Ok(transform_expr_up(p, &mut |e| {
                    Ok(match replacements.get(&e) {
                        Some(slot) => Transformed::yes(slot.clone()),
                        None => Transformed::no(e),
                    })
                })?
                .data)
            })
            .collect::<Result<Vec<_>, IrError>>()?;
        let matches = combine_conjunction(predicates)
            .ok_or_else(|| IrError::invalid_plan("Missing correlation predicate"))?;
        pulled.plan = LogicalPlan::Join {
            left: Box::new(pulled.plan.take()),
            right: Box::new(domain),
            join_type: JoinType::Inner,
            on: vec![],
            filter: Some(matches.clone()),
            schema: merged,
        };
        Ok(matches)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binding_domain_and_outer_rows_share_one_materialized_input() {
        let mut rewrite = Rewrite::default();
        let mut outer = LogicalPlan::CteRef {
            id: 42,
            schema: LogicalPlan::default().schema(),
        };
        reserve_cte_ids(&outer, &mut rewrite.cte_ids);
        rewrite.share_outer(&mut outer);
        rewrite.share_outer(&mut outer);
        let [cte] = rewrite.lifted_ctes.as_slice() else {
            panic!("expected one shared outer input")
        };
        assert!(cte.materialized);
        assert!(matches!(&cte.plan, LogicalPlan::CteRef { id: 42, .. }));
        assert!(matches!(outer, LogicalPlan::CteRef { id, .. } if id == cte.id));
    }
}
