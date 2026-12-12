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

//! Lift predicates across query boundaries before ordinary join and scan optimization.
mod cte;
mod decorrelate;
mod dependent;
mod domain;
mod join_on;
mod lift;
mod quantified;
mod window;

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::ColumnKey;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::transform_expr_up;

use super::bindings::substitute_by_key;
use crate::OptimizerRule;

pub struct SubqueryDecorrelation;

impl OptimizerRule for SubqueryDecorrelation {
    fn name(&self) -> &'static str {
        "SubqueryDecorrelation"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        if !plan.any_expr(&mut |e| matches!(e, Expr::OuterColumn { .. }) || is_subquery(e)) {
            return Ok((plan, false));
        }
        let mut rewrite = Rewrite::default();
        domain::reserve_cte_ids(&plan, &mut rewrite.cte_ids);
        let mut result = rewrite.plan(plan)?;
        if !rewrite.lifted_ctes.is_empty() {
            result = super::cte::attach_ctes_below_sink(result, rewrite.lifted_ctes);
        }
        // Unsupported correlations must fail during planning, including when the outer input is
        // empty.
        if result.any_expr(&mut |e| matches!(e, Expr::OuterColumn { .. }) || is_subquery(e)) {
            return Err(IrError::invalid_sql(
                "Unsupported subquery or outer reference after decorrelation",
            ));
        }
        Ok((result, rewrite.changed))
    }
}

#[derive(Default)]
struct Rewrite {
    next: usize,
    changed: bool,
    reserved: HashSet<String>,
    lifted_ctes: Vec<CteDef>,
    cte_ids: HashSet<u64>,
    domain_source: Option<LogicalPlan>,
    guarded_domain: bool,
}

impl Rewrite {
    fn fresh(&mut self) -> String {
        loop {
            let name = format!("__subquery_{}", self.next);
            self.next += 1;
            if self.reserved.insert(name.clone()) {
                return name;
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Exists,
    In,
    Scalar,
}

struct Pulled {
    plan: LogicalPlan,
    predicates: Vec<Expr>,
    // Values a formerly global aggregate would have produced for an empty correlated group.
    empty: Option<HashMap<ColumnKey, Expr>>,
    // A scalar aggregate produces one row per domain, even if HAVING rejects it.
    // Keep an existence flag to distinguish a rejected actual group from an absent group.
    valid: Option<Expr>,
}

impl Pulled {
    fn plain(plan: LogicalPlan) -> Self {
        Self {
            plan,
            predicates: vec![],
            empty: None,
            valid: None,
        }
    }
}

fn is_subquery(e: &Expr) -> bool {
    matches!(
        e,
        Expr::Exists { .. } | Expr::InSubquery { .. } | Expr::ScalarSubquery(_)
    )
}

fn has_parent_reference(plan: &LogicalPlan) -> bool {
    let mut refs = HashSet::new();
    plan.outer_references(1, &mut refs);
    !refs.is_empty()
}

// An outer reference in the right subtree may belong to an enclosing SELECT.
// Only the left relation's own columns introduce a lateral join boundary here.
fn refers_to_left(right: &LogicalPlan, left: &LogicalPlan) -> bool {
    let schema = left.schema();
    let mut keys = HashSet::new();
    right.outer_reference_keys_in(1, &schema, &mut keys);
    keys.iter().any(|key| schema.index_of_key(key).is_some())
}

fn has_outer(e: &Expr) -> bool {
    e.any_expr(&mut |node| matches!(node, Expr::OuterColumn { .. }))
}

fn conditional(condition: Expr, yes: Expr, no: Expr) -> Expr {
    let data_type = yes.get_type();
    Expr::Case {
        operand: None,
        when_then: vec![(condition, yes)],
        else_expr: Some(Box::new(no)),
        data_type,
    }
}

fn project(input: LogicalPlan, exprs: Vec<Expr>) -> Result<LogicalPlan, IrError> {
    let schema = input.schema();
    let fields = exprs
        .iter()
        .map(|e| e.to_field(&schema))
        .collect::<Result<_, _>>()?;
    Ok(LogicalPlan::Project {
        input: Box::new(input),
        exprs,
        schema: Schema::new(fields),
    })
}

fn restore(plan: LogicalPlan, schema: Schema) -> LogicalPlan {
    if plan.schema() == schema {
        return plan;
    }
    let exprs = schema.fields.iter().map(col_ref).collect();
    LogicalPlan::Project {
        input: Box::new(plan),
        exprs,
        schema,
    }
}

fn substitute(expr: Expr, replacements: &HashMap<ColumnKey, Expr>) -> Result<Expr, IrError> {
    Ok(substitute_by_key(expr, replacements, true))
}

fn bind_outer(expr: Expr) -> Result<Expr, IrError> {
    Ok(transform_expr_up(expr, &mut |mut e| match &mut e {
        Expr::OuterColumn {
            id,
            name,
            data_type,
            depth: 1,
            ..
        } => Ok(Transformed::yes(col_with_id(
            *id,
            None,
            std::mem::take(name),
            std::mem::replace(data_type, DataType::Null),
        ))),
        Expr::OuterColumn { depth, .. } if *depth > 1 => {
            *depth -= 1;
            Ok(Transformed::yes(e))
        }
        Expr::OuterColumn { .. } => Err(IrError::invalid_sql("Invalid lexical correlation depth")),
        _ => Ok(Transformed::no(e)),
    })?
    .data)
}

/// Orient an equality across a correlation boundary, retaining its NULL semantics.
fn correlation_key(e: &Expr) -> Option<(Expr, BinaryOp, Expr)> {
    let Expr::BinaryExpr {
        left,
        op: op @ (BinaryOp::Eq | BinaryOp::IsNotDistinctFrom),
        right,
        ..
    } = e
    else {
        return None;
    };
    for (outer, inner) in [(left, right), (right, left)] {
        let mut local = HashSet::new();
        outer.referenced_columns(&mut local);
        if local.is_empty() && has_outer(outer) && !has_outer(inner) {
            return Some((*outer.clone(), *op, *inner.clone()));
        }
    }
    None
}

type CorrelationPredicates = (Vec<(Expr, Expr)>, Vec<Expr>);

fn split_correlation_predicates(predicates: Vec<Expr>) -> Result<CorrelationPredicates, IrError> {
    let mut keys = Vec::new();
    let mut residual = Vec::new();
    for pred in predicates {
        if let Some((outer, BinaryOp::Eq, inner)) = correlation_key(&pred) {
            keys.push((bind_outer(outer)?, inner));
        } else {
            residual.push(bind_outer(pred)?);
        }
    }
    Ok((keys, residual))
}
