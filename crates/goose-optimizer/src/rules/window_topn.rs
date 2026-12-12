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

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Transformed;
use goose_ir::split_conjunction;
use goose_ir::transform_plan_up;

use crate::OptimizerRule;

pub struct WindowTopNPushdown;
impl OptimizerRule for WindowTopNPushdown {
    fn name(&self) -> &'static str {
        "WindowTopNPushdown"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let result = transform_plan_up(plan, &mut |mut node| {
            let mut changed = false;
            if let LogicalPlan::Filter { input, predicate } = &mut node {
                let mut input = input.as_mut();
                let mut predicates = split_conjunction(predicate.clone());
                loop {
                    match input {
                        LogicalPlan::Project {
                            input: child,
                            exprs,
                            schema,
                        } => {
                            predicates = predicates
                                .iter()
                                .filter_map(|p| {
                                    super::bindings::map_columns(p, |column| {
                                        let expr = super::bindings::unalias(
                                            exprs.get(super::bindings::slot(column, schema)?)?,
                                        );
                                        matches!(expr, Expr::Column { .. }).then(|| expr.clone())
                                    })
                                })
                                .collect();
                            input = child;
                        }
                        LogicalPlan::SubqueryAlias {
                            input: child,
                            alias,
                            schema,
                        } => {
                            let output = schema.with_qualifier(alias.as_str());
                            let inner = child.schema();
                            predicates = predicates
                                .iter()
                                .filter_map(|p| {
                                    super::bindings::map_columns(p, |column| {
                                        let index = super::bindings::slot(column, &output)?;
                                        inner.fields.get(index).map(goose_ir::col_ref)
                                    })
                                })
                                .collect();
                            input = child;
                        }
                        _ => break,
                    }
                }
                if let LogicalPlan::Window {
                    window_exprs,
                    partition_limit,
                    schema,
                    ..
                } = input
                    && goose_ir::WindowExpr::supports_prefix(window_exprs)
                {
                    let base_len = schema.len().saturating_sub(window_exprs.len());
                    let predicates = predicates
                        .iter()
                        .filter_map(|p| {
                            super::bindings::map_columns(p, |c| {
                                Some(goose_ir::col_ref(
                                    schema.fields.get(super::bindings::slot(c, schema)?)?,
                                ))
                            })
                        })
                        .collect::<Vec<_>>();
                    for (idx, w) in window_exprs.iter().enumerate() {
                        if w.func.aggregate().is_some() {
                            continue;
                        }
                        let rank_key = schema
                            .fields
                            .get(base_len + idx)
                            .map(goose_ir::Field::key)
                            .unwrap_or_else(|| goose_ir::ColumnKey::Name(w.output_name.clone()));
                        for e in &predicates {
                            if let Some(k) = rank_limit(e.clone(), &rank_key)
                                && partition_limit.is_none_or(|old| k < old)
                            {
                                *partition_limit = Some(k);
                                changed = true;
                            }
                        }
                    }
                }
            }
            Ok(Transformed {
                data: node,
                transformed: changed,
            })
        })?;
        Ok((result.data, result.transformed))
    }
}
fn rank_limit(expr: Expr, rank: &goose_ir::ColumnKey) -> Option<usize> {
    fn positive(e: &Expr) -> Option<usize> {
        match e {
            Expr::Literal(ScalarValue::Int32(v)) => usize::try_from(*v).ok(),
            Expr::Literal(ScalarValue::Int64(v)) => usize::try_from(*v).ok(),
            _ => None,
        }
    }
    let is_rank = |e: &Expr| {
        matches!(e, Expr::Column { id, name, .. }
            if goose_ir::ColumnKey::from_column(*id, name) == *rank)
    };
    match &expr {
        Expr::Between {
            expr,
            high,
            negated: false,
            ..
        } if is_rank(expr) => return positive(high),
        Expr::InList {
            expr,
            list,
            negated: false,
        } if is_rank(expr) => {
            return list
                .iter()
                .map(positive)
                .collect::<Option<Vec<_>>>()?
                .into_iter()
                .max();
        }
        _ => {}
    }
    let Expr::BinaryExpr {
        left, op, right, ..
    } = &expr
    else {
        return None;
    };
    let (op, value) = match (left.as_ref(), right.as_ref()) {
        (c @ Expr::Column { .. }, Expr::Literal(value)) if is_rank(c) => (*op, value),
        (Expr::Literal(value), c @ Expr::Column { .. }) if is_rank(c) => {
            (op.flip_comparison()?, value)
        }
        _ => return None,
    };
    let k = match *value {
        ScalarValue::Int64(k) => k.try_into().ok()?,
        ScalarValue::Int32(k) => k.try_into().ok()?,
        _ => return None,
    };
    match op {
        BinaryOp::LtEq => Some(k),
        BinaryOp::Lt => Some(k.saturating_sub(1)),
        BinaryOp::Eq => Some(k),
        _ => None,
    }
}
