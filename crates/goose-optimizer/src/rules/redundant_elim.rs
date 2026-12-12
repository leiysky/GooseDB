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

use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::properties::rewrite_with_properties;
use goose_ir::transform_expr_up_opt;

use super::bindings::slot;
use super::bindings::total;
use super::bindings::unalias;
use crate::OptimizerRule;

/// Eliminate identity projections, merge safe adjacent projections, and flatten redundant unions.
pub struct RedundantElimination;

fn is_trivial_copy(e: &Expr) -> bool {
    matches!(unalias(e), Expr::Column { .. } | Expr::Literal(_))
}

/// Safely fuse `Project(outer_exprs, Project(inner_exprs, base))` into `Project(merged, base)`.
/// Never duplicates non-trivial or fallible inner expressions, and never drops unused fallible
/// inner expressions or rewrites across nested subqueries.
fn try_merge_projects(
    outer_exprs: &[Expr],
    inner_exprs: &[Expr],
    inner_schema: &Schema,
    base_schema: &Schema,
) -> Option<Vec<Expr>> {
    if inner_exprs.len() != inner_schema.len() {
        return None;
    }
    // Count references from outer expressions into inner_schema; bail if any subquery or
    // unresolved column is present.
    let mut ref_counts = vec![0usize; inner_schema.len()];
    for oe in outer_exprs {
        let mut ok = true;
        oe.any_expr(&mut |e| {
            match e {
                Expr::ScalarSubquery(_)
                | Expr::Exists { .. }
                | Expr::InSubquery { .. }
                | Expr::OuterColumn { .. }
                | Expr::WindowFunction(_) => {
                    ok = false;
                    return true;
                }
                Expr::Column { .. } => {
                    if let Some(idx) = slot(e, inner_schema) {
                        ref_counts[idx] += 1;
                    } else {
                        ok = false;
                        return true;
                    }
                }
                _ => {}
            }
            false
        });
        if !ok {
            return None;
        }
    }

    for (i, inner_e) in inner_exprs.iter().enumerate() {
        let body = unalias(inner_e);
        let count = ref_counts[i];
        if is_trivial_copy(body) {
            continue;
        }
        // Preserve error semantics: never drop or relocate/duplicate a potentially fallible
        // expression, and never duplicate non-trivial computations.
        if !total(body, base_schema) || count > 1 {
            return None;
        }
    }

    let mut merged = Vec::with_capacity(outer_exprs.len());
    for oe in outer_exprs {
        let orig_name = oe.output_name();
        let rewritten = transform_expr_up_opt(oe.clone(), &mut |e| {
            if matches!(e, Expr::Column { .. }) {
                let idx = slot(&e, inner_schema)?;
                Some(Transformed::yes(unalias(&inner_exprs[idx]).clone()))
            } else {
                Some(Transformed::no(e))
            }
        })?
        .data;
        merged.push(if rewritten.output_name() != orig_name {
            rewritten.alias(orig_name)
        } else {
            rewritten
        });
    }
    Some(merged)
}

fn schemas_type_compatible(a: &goose_ir::Schema, b: &goose_ir::Schema) -> bool {
    a.len() == b.len()
        && a.fields
            .iter()
            .zip(&b.fields)
            .all(|(fa, fb)| fa.data_type == fb.data_type && (!fa.nullable || fb.nullable))
}

// With at most one input row per group, its payload can be projected directly.
// Restrict this to bare grouping columns and aggregates with exact singleton results.
fn unique_group_projection(
    facts: &goose_ir::properties::LogicalProperties,
    schema: &Schema,
    groups: &[Expr],
    aggregates: &[Expr],
) -> Option<Vec<Expr>> {
    let slots: Vec<_> = groups
        .iter()
        .map(|e| slot(e, schema))
        .collect::<Option<_>>()?;
    if slots.is_empty()
        || !facts.unique_on(&slots)
        || slots
            .iter()
            .any(|&i| !is_substitutable_eq_type(&schema.field(i).data_type))
    {
        return None;
    }
    let mut exprs = groups.to_vec();
    for agg in aggregates {
        exprs.push(goose_ir::properties::singleton_aggregate_expr(agg, schema)?);
    }
    Some(exprs)
}

// An aggregate with every input column in order implements row distinctness.
fn identity_group(input: &LogicalPlan, groups: &[Expr], schema: &goose_ir::Schema) -> bool {
    let src = input.schema();
    !groups.is_empty() && schemas_type_compatible(&src, schema) && groups.len() == src.len() && groups.iter().enumerate().all(|(i,e)| {
        matches!(e, Expr::Column { id, name, qualifier, .. } if src.resolve_column(*id, qualifier.as_deref(), name) == Some(i))
    })
}

fn flatten_union(
    inputs: Vec<LogicalPlan>,
    all: bool,
    outer_distinct: bool,
    schema: goose_ir::Schema,
) -> Transformed<LogicalPlan> {
    let mut pending: Vec<_> = inputs.into_iter().rev().collect();
    let mut out = Vec::new();
    let mut changed = false;
    while let Some(mut node) = pending.pop() {
        match &mut node {
            LogicalPlan::Union {
                inputs,
                all: child_all,
                schema: child_schema,
            } if schemas_type_compatible(child_schema, &schema)
                && (*child_all || !all || outer_distinct) =>
            {
                changed = true;
                pending.extend(std::mem::take(inputs).into_iter().rev());
            }
            LogicalPlan::Distinct { input } if !all || outer_distinct => {
                changed = true;
                pending.push(input.take());
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                aggr_exprs,
                default_groups,
                schema: child_schema,
            } if (!all || outer_distinct)
                && aggr_exprs.is_empty()
                && default_groups.is_empty()
                && identity_group(input, group_exprs, child_schema) =>
            {
                changed = true;
                pending.push(input.take());
            }
            _ => out.push(node),
        }
    }
    let plan = LogicalPlan::Union {
        inputs: out,
        all,
        schema,
    };
    if changed {
        Transformed::yes(plan)
    } else {
        Transformed::no(plan)
    }
}

// A later sort supersedes an earlier sort through cardinality-preserving
// column copies. Stop at LIMIT, windows and other order-sensitive consumers.
fn strip_covered_sort(input: &mut LogicalPlan, keys: &[goose_ir::SortExpr]) -> bool {
    let mut candidate = &*input;
    loop {
        candidate = match candidate {
            LogicalPlan::Sort { .. } => break,
            LogicalPlan::Project { input, .. } | LogicalPlan::SubqueryAlias { input, .. } => input,
            _ => return false,
        };
    }
    if !goose_ir::properties::LogicalProperties::derive(input).ordered_on(keys, &input.schema()) {
        return false;
    }
    #[stacksafe::stacksafe]
    fn strip(child: &mut LogicalPlan, count: usize) -> bool {
        match child {
            LogicalPlan::SubqueryAlias { input, .. } => strip(input, count),
            LogicalPlan::Project { input, exprs, .. } if exprs.iter().all(is_trivial_copy) => {
                strip(input, count)
            }
            LogicalPlan::Sort { input, exprs }
                if exprs.len() == count && exprs.iter().all(|k| k.expr.is_infallible()) =>
            {
                *child = input.take();
                true
            }
            _ => false,
        }
    }
    strip(input, keys.len())
}

impl OptimizerRule for RedundantElimination {
    fn name(&self) -> &'static str {
        "RedundantElimination"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let res = rewrite_with_properties(plan, &mut |mut node, children| match &mut node {
            LogicalPlan::Limit {
                input,
                skip: 0,
                fetch,
            } if children[0].infallible
                && fetch.is_none_or(|n| children[0].max_rows.is_some_and(|m| m <= n)) =>
            {
                Ok(Transformed::yes(input.take()))
            }
            LogicalPlan::Sort { input, exprs }
                if children[0].ordered_on(exprs, &input.schema()) =>
            {
                Ok(Transformed::yes(input.take()))
            }
            LogicalPlan::Distinct { input }
                if {
                    let schema = input.schema();
                    schema
                        .fields
                        .iter()
                        .all(|f| is_substitutable_eq_type(&f.data_type))
                        && children[0].unique_on(&(0..schema.len()).collect::<Vec<_>>())
                } =>
            {
                Ok(Transformed::yes(input.take()))
            }
            LogicalPlan::TopN { input, exprs, .. } | LogicalPlan::Sort { input, exprs } => {
                let changed = strip_covered_sort(input, exprs);
                Ok(Transformed {
                    data: node,
                    transformed: changed,
                })
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let mut changed = false;
                if let LogicalPlan::Project {
                    input: inner_input,
                    exprs: inner_exprs,
                    schema: inner_schema,
                } = input.as_mut()
                {
                    let base_schema = inner_input.schema();
                    if let Some(merged) =
                        try_merge_projects(exprs, inner_exprs, inner_schema, &base_schema)
                    {
                        let new_in = inner_input.take();
                        **input = new_in;
                        *exprs = merged;
                        changed = true;
                    }
                }
                let input_schema = input.schema();
                if exprs.len() == input_schema.len() && *schema == input_schema {
                    let is_identity = exprs.iter().enumerate().all(|(i, e)| {
                        matches!(e, Expr::Column { id, qualifier, name, .. }
                            if input_schema.resolve_column(*id, qualifier.as_deref(), name) == Some(i))
                    });
                    if is_identity {
                        return Ok(Transformed::yes(input.take()));
                    }
                }
                Ok(Transformed {
                    data: node,
                    transformed: changed,
                })
            }
            LogicalPlan::Union {
                inputs,
                all,
                schema,
            } => Ok(flatten_union(
                std::mem::take(inputs),
                *all,
                false,
                std::mem::replace(schema, goose_ir::Schema::empty()),
            )),
            LogicalPlan::Distinct { input } => match input.as_mut() {
                LogicalPlan::Union {
                    inputs,
                    all,
                    schema,
                } => {
                    let prev_all = *all;
                    let result = flatten_union(
                        std::mem::take(inputs),
                        true,
                        true,
                        std::mem::replace(schema, goose_ir::Schema::empty()),
                    );
                    let changed = !prev_all || result.transformed;
                    **input = result.data;
                    Ok(Transformed {
                        data: node,
                        transformed: changed,
                    })
                }
                _ => Ok(Transformed::no(node)),
            },
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                aggr_exprs,
                default_groups,
                schema,
            } if aggr_exprs.is_empty()
                && default_groups.is_empty()
                && identity_group(input, group_exprs, schema)
                && matches!(input.as_ref(), LogicalPlan::Union { .. }) =>
            {
                let LogicalPlan::Union {
                    inputs,
                    all,
                    schema: union_schema,
                } = input.as_mut()
                else {
                    unreachable!()
                };
                let prev_all = *all;
                let result = flatten_union(
                    std::mem::take(inputs),
                    true,
                    true,
                    std::mem::replace(union_schema, goose_ir::Schema::empty()),
                );
                let changed = !prev_all || result.transformed;
                **input = result.data;
                Ok(Transformed {
                    data: node,
                    transformed: changed,
                })
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                aggr_exprs,
                default_groups,
                schema,
            } if default_groups.is_empty() => {
                if let Some(exprs) =
                    unique_group_projection(&children[0], &input.schema(), group_exprs, aggr_exprs)
                {
                    return Ok(Transformed::yes(LogicalPlan::Project {
                        input: Box::new(input.take()),
                        exprs,
                        schema: schema.clone(),
                    }));
                }
                Ok(Transformed::no(node))
            }
            _ => Ok(Transformed::no(node)),
        })?;
        Ok((res.data, res.transformed))
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;

    use super::*;
    #[test]
    fn a_distinct_union_can_flatten_children_that_a_bag_union_must_retain() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]);
        let leaf = LogicalPlan::Values {
            schema: schema.clone(),
            rows: vec![],
        };
        let union = |inputs, all| LogicalPlan::Union {
            inputs,
            all,
            schema: schema.clone(),
        };
        for (outer, inner, n) in [
            (false, false, 3),
            (false, true, 3),
            (true, true, 3),
            (true, false, 2),
        ] {
            let nested = union(
                vec![union(vec![leaf.clone(), leaf.clone()], inner), leaf.clone()],
                outer,
            );
            let (out, changed) = RedundantElimination.optimize(nested).unwrap();
            let LogicalPlan::Union { inputs, all, .. } = &out else {
                panic!("expected union")
            };
            assert_eq!((inputs.len(), *all, changed), (n, outer, n == 3));
        }
    }

    #[test]
    fn merges_safe_adjacent_projects_and_guards_fallible_or_duplicated_exprs() {
        use goose_ir::BinaryOp;
        use goose_ir::TableScanSpec;
        use goose_ir::col_with_id;
        use goose_ir::lit;
        use goose_ir::next_column_id;

        let a_id = next_column_id();
        let b_id = next_column_id();
        let scan_schema = Schema::new(vec![
            Field::new("a", DataType::Float64, true).with_id(a_id),
            Field::new("b", DataType::Float64, true).with_id(b_id),
        ]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", scan_schema));

        // 1. Safe single-use arithmetic + column rename fuses into a single Project.
        let inner_x = next_column_id();
        let inner_b = next_column_id();
        let inner = LogicalPlan::Project {
            input: Box::new(scan.clone()),
            exprs: vec![
                goose_ir::binary(
                    col_with_id(a_id, None, "a", DataType::Float64),
                    BinaryOp::Add,
                    lit(1.0f64),
                )
                .alias("x"),
                col_with_id(b_id, None, "b", DataType::Float64),
            ],
            schema: Schema::new(vec![
                Field::new("x", DataType::Float64, true).with_id(inner_x),
                Field::new("b", DataType::Float64, true).with_id(inner_b),
            ]),
        };
        let outer_y = next_column_id();
        let outer = LogicalPlan::Project {
            input: Box::new(inner),
            exprs: vec![
                goose_ir::binary(
                    col_with_id(inner_x, None, "x", DataType::Float64),
                    BinaryOp::Mul,
                    lit(2.0f64),
                )
                .alias("y"),
            ],
            schema: Schema::new(vec![
                Field::new("y", DataType::Float64, true).with_id(outer_y),
            ]),
        };
        let (fused, changed) = RedundantElimination.optimize(outer).unwrap();
        assert!(changed);
        let LogicalPlan::Project { input, .. } = &fused else {
            panic!("expected fused Project");
        };
        assert!(matches!(input.as_ref(), LogicalPlan::TableScan(_)));

        // 2. Fallible inner expression (integer division) must NOT fuse/drop.
        let i_id = next_column_id();
        let int_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "ti",
            Schema::new(vec![Field::new("i", DataType::Int64, true).with_id(i_id)]),
        ));
        let div_id = next_column_id();
        let fallible_inner = LogicalPlan::Project {
            input: Box::new(int_scan),
            exprs: vec![
                goose_ir::binary(
                    lit(10i64),
                    BinaryOp::Div,
                    col_with_id(i_id, None, "i", DataType::Int64),
                )
                .alias("q"),
            ],
            schema: Schema::new(vec![Field::new("q", DataType::Int64, true).with_id(div_id)]),
        };
        let fallible_outer = LogicalPlan::Project {
            input: Box::new(fallible_inner),
            exprs: vec![lit(1i64).alias("c")],
            schema: Schema::new(vec![
                Field::new("c", DataType::Int64, false).with_id(next_column_id()),
            ]),
        };
        let (kept, changed) = RedundantElimination.optimize(fallible_outer).unwrap();
        assert!(!changed);
        let LogicalPlan::Project { input, .. } = &kept else {
            panic!("expected Project");
        };
        assert!(matches!(input.as_ref(), LogicalPlan::Project { .. }));
    }
}
