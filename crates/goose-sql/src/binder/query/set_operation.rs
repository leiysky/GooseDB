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

//! Resolve all branch types before constructing the binary set operations.

use goose_function::common_type::common_type;
use goose_function::common_type::TypeInput;
use goose_ir::col_ref;
use goose_ir::next_column_id;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;

use super::OutputSite;
use super::OutputSites;
use super::SqlBinder;
use crate::error::SqlError;
use crate::syntax::ast::QueryModifiers;
use crate::syntax::ast::SetExpr;
use crate::syntax::ast::SetOperator;
use crate::syntax::ast::SetQuantifier;

enum Step<'a> {
    Input(&'a SetExpr),
    Combine(SetOperator, bool),
}

#[stacksafe::stacksafe]
fn steps<'a>(tree: &'a SetExpr, out: &mut Vec<Step<'a>>) -> exn::Result<(), SqlError> {
    match tree {
        SetExpr::SetOperation {
            left,
            right,
            op,
            set_quantifier,
        } => {
            let all = match set_quantifier {
                SetQuantifier::All => true,
                SetQuantifier::Distinct | SetQuantifier::None => false,
                _ => exn::bail!(SqlError::invalid_sql(format!(
                    "Unsupported UNION quantifier: {set_quantifier:?}"
                ))),
            };
            steps(left, out)?;
            steps(right, out)?;
            out.push(Step::Combine(*op, all));
        }
        SetExpr::Query(q) if q.with.is_none() && q.modifiers == QueryModifiers::default() => {
            steps(&q.body, out)?
        }
        _ => out.push(Step::Input(tree)),
    }
    Ok(())
}

impl SqlBinder<'_> {
    pub(super) fn bind_set_operation(
        &mut self,
        tree: &SetExpr,
        output_sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let mut order = Vec::new();
        steps(tree, &mut order)?;
        let mut leaves = Vec::new();
        for step in &order {
            if let Step::Input(branch) = step {
                let mut sites = Vec::new();
                let plan = self.bind_set_expr(branch, Some(&mut sites))?;
                let schema = plan.schema();
                leaves.push((plan, schema, sites));
            }
        }
        let count = leaves[0].1.len();
        for (_, schema, _) in &leaves {
            if schema.len() != count {
                exn::bail!(SqlError::invalid_sql(format!(
                    "UNION column count mismatch: {count} vs {}",
                    schema.len()
                )));
            }
        }
        if let Some(sites) = output_sites {
            sites.extend(leaves[0].2.iter().map(|s| OutputSite {
                span: s.span,
                literal: None,
            }));
        }
        let types = (0..count)
            .map(|i| {
                let inputs = leaves
                    .iter()
                    .map(|(_, schema, sites)| {
                        let site = &sites[i];
                        match &site.literal {
                            Some(value) => TypeInput::literal(value, site.span),
                            None => TypeInput::typed(schema.fields[i].data_type.clone(), site.span),
                        }
                    })
                    .collect::<Vec<_>>();
                common_type(&inputs, "set operation").map_err(SqlError::from_function)
            })
            .collect::<Result<Vec<_>, _>>()?;

        let mut leaves = leaves.into_iter();
        let mut stack = Vec::new();
        for step in order {
            match step {
                Step::Input(_) => {
                    let (plan, schema, sites) = leaves.next().expect("one plan per set input");
                    stack.push(align(plan, schema, &types, &sites));
                }
                Step::Combine(op, all) => {
                    let right = stack.pop().expect("right set input");
                    let left = stack.pop().expect("left set input");
                    let schema = Schema::new(
                        left.schema()
                            .fields
                            .into_iter()
                            .zip(right.schema().fields)
                            .map(|(l, r)| {
                                Field::new(l.name, l.data_type, l.nullable || r.nullable)
                                    .with_id(next_column_id())
                            })
                            .collect(),
                    );
                    let inputs = vec![left, right];
                    stack.push(match op {
                        SetOperator::Union => LogicalPlan::Union {
                            inputs,
                            all,
                            schema,
                        },
                        SetOperator::Intersect | SetOperator::Except => LogicalPlan::SetOperation {
                            inputs,
                            all,
                            schema,
                            op: if op == SetOperator::Intersect {
                                goose_ir::SetOp::Intersect
                            } else {
                                goose_ir::SetOp::Except
                            },
                        },
                    });
                }
            }
        }
        Ok(stack.pop().expect("nonempty set expression"))
    }
}

fn align(
    plan: LogicalPlan,
    schema: Schema,
    types: &[DataType],
    sites: &[OutputSite],
) -> LogicalPlan {
    if schema
        .fields
        .iter()
        .zip(types)
        .all(|(field, ty)| field.data_type == *ty)
    {
        return plan;
    }
    let exprs = schema
        .fields
        .iter()
        .zip(types)
        .enumerate()
        .map(|(i, (field, ty))| {
            let expr = if field.data_type == *ty {
                col_ref(field)
            } else if let Some(value) = sites[i]
                .literal
                .as_ref()
                .and_then(|v| goose_function::common_type::coerce_literal(v, ty))
            {
                Expr::Literal(value)
            } else {
                goose_function::coerce_to(col_ref(field), ty)
            };
            expr.alias(&field.name)
        })
        .collect();
    let fields = schema
        .fields
        .into_iter()
        .zip(types)
        .map(|(field, ty)| {
            Field::new(field.name, ty.clone(), field.nullable).with_id(next_column_id())
        })
        .collect();
    LogicalPlan::Project {
        input: Box::new(plan),
        exprs,
        schema: Schema::new(fields),
    }
}
