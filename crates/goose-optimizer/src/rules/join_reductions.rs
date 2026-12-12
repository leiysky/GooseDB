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

//! Rewrites that rely on which rows can satisfy an equality join.
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnKey;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::split_conjunction;
use goose_ir::transform_plan_up;

use super::bindings::column_key;
use super::bindings::unalias;
use crate::OptimizerRule;

pub struct JoinReductions;
impl OptimizerRule for JoinReductions {
    fn name(&self) -> &'static str {
        "JoinReductions"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        self.optimize_with_stats(plan, None)
    }

    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let mut cte_plans = HashMap::new();
        collect_cte_defs(&plan, &mut cte_plans);
        let res = transform_plan_up(plan, &mut |p| {
            if let LogicalPlan::Filter { input, predicate } = &p
                && let Some(q) = reduce(input, predicate)
            {
                return Ok(Transformed::yes(q));
            }
            if let Some(q) = pull_scalar_cross_above_aggregate(&p, &cte_plans) {
                return Ok(Transformed::yes(q));
            }
            if let Some(q) = super::membership::place(&p, stats) {
                return Ok(Transformed::yes(q));
            }
            if let Some(q) = super::outer_aggregate::place(&p, stats) {
                return Ok(Transformed::yes(q));
            }
            Ok(super::outer::rewrite(p))
        })?;
        Ok((res.data, res.transformed))
    }
}

fn collect_cte_defs(plan: &LogicalPlan, out: &mut HashMap<u64, LogicalPlan>) {
    if let LogicalPlan::WithCtes { ctes, body } = plan {
        for cte in ctes {
            collect_cte_defs(&cte.plan, out);
            out.insert(cte.id, cte.plan.clone());
        }
        collect_cte_defs(body, out);
        return;
    }
    for child in plan.children() {
        collect_cte_defs(child, out);
    }
}

/// Pull a cross join with an at-most-one-row scalar relation above a grouped `Aggregate`.
///
/// For non-empty `group_exprs` (without `default_groups`), multiplying `main` by 1 row of
/// `scalar` leaves every aggregate over `main` unchanged and makes `MIN(s_expr)` / `MAX(s_expr)`
/// over `scalar` equal to `s_expr`. When `scalar` emits 0 rows, both plans emit 0 rows.
/// Pulling the cross join above `Aggregate` avoids multiplying raw input rows and exposes
/// dimension joins directly to eager partial aggregation.
fn pull_scalar_cross_above_aggregate(
    plan: &LogicalPlan,
    ctes: &HashMap<u64, LogicalPlan>,
) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate {
        default_groups,
        input,
        group_exprs,
        aggr_exprs,
        schema,
    } = plan
    else {
        return None;
    };
    if group_exprs.is_empty() || !default_groups.is_empty() {
        return None;
    }
    let LogicalPlan::Join {
        left,
        right,
        join_type: JoinType::Cross,
        on,
        filter: None,
        ..
    } = input.as_ref()
    else {
        return None;
    };
    if !on.is_empty() {
        return None;
    }
    let left_props = goose_ir::properties::LogicalProperties::with_ctes(left, ctes);
    let left_one = left_props.max_rows.is_some_and(|n| n <= 1);
    let right_props = goose_ir::properties::LogicalProperties::with_ctes(right, ctes);
    let right_one = right_props.max_rows.is_some_and(|n| n <= 1);
    if left_one == right_one {
        return None;
    }
    let (main, scalar) = if right_one {
        (left, right)
    } else {
        (right, left)
    };
    let ms = main.schema();
    let ss = scalar.schema();
    let main_keys: HashSet<ColumnKey> = ms.fields.iter().map(|f| f.key()).collect();
    let scalar_keys: HashSet<ColumnKey> = ss.fields.iter().map(|f| f.key()).collect();
    if main_keys.len() != ms.len()
        || scalar_keys.len() != ss.len()
        || !main_keys.is_disjoint(&scalar_keys)
    {
        return None;
    }
    let combined = ms.merge(&ss);

    for g in group_exprs {
        let mut refs = HashSet::new();
        g.referenced_keys_in(&combined, &mut refs);
        if refs.iter().any(|k| scalar_keys.contains(k)) {
            return None;
        }
    }

    enum AggPlacement {
        Main,
        LiftedScalar(Expr),
    }

    let mut main_aggrs = Vec::with_capacity(aggr_exprs.len());
    let mut main_aggr_fields = Vec::with_capacity(aggr_exprs.len());
    let mut placements = Vec::with_capacity(aggr_exprs.len());

    for (idx, a) in aggr_exprs.iter().enumerate() {
        let out_field = schema.field(group_exprs.len() + idx);
        let mut refs = HashSet::new();
        a.referenced_keys_in(&combined, &mut refs);
        let touches_main = refs.iter().any(|k| main_keys.contains(k));
        let touches_scalar = refs.iter().any(|k| scalar_keys.contains(k));
        if !touches_scalar {
            main_aggrs.push(a.clone());
            main_aggr_fields.push(out_field.clone());
            placements.push(AggPlacement::Main);
        } else if !touches_main {
            let Expr::Aggregate {
                func: AggFunc::Min | AggFunc::Max,
                filter: None,
                args,
                ..
            } = unalias(a)
            else {
                return None;
            };
            if args.len() != 1 || args[0].contains_aggregate() {
                return None;
            }
            if args[0].data_type(&ss).ok().as_ref() != Some(&out_field.data_type) {
                return None;
            }
            placements.push(AggPlacement::LiftedScalar(args[0].clone()));
        } else {
            return None;
        }
    }

    if (if right_one {
        right_props.min_rows
    } else {
        left_props.min_rows
    }) == 0
        && !(group_exprs.iter().all(Expr::is_infallible)
            && main_aggrs.iter().all(Expr::is_infallible)
            && goose_ir::properties::evaluation_is_infallible(main, ctes))
    {
        return None;
    }

    let mut inner_fields = Vec::with_capacity(group_exprs.len() + main_aggr_fields.len());
    inner_fields.extend_from_slice(&schema.fields[..group_exprs.len()]);
    inner_fields.extend(main_aggr_fields);
    let inner_schema = Schema::new(inner_fields);

    let inner_agg = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: main.clone(),
        group_exprs: group_exprs.clone(),
        aggr_exprs: main_aggrs,
        schema: inner_schema.clone(),
    };
    let cross_schema = inner_schema.merge(&ss);
    let cross = LogicalPlan::Join {
        left: Box::new(inner_agg),
        right: scalar.clone(),
        join_type: JoinType::Cross,
        on: vec![],
        filter: None,
        schema: cross_schema,
    };

    let mut proj_exprs = Vec::with_capacity(schema.len());
    for g_field in &schema.fields[..group_exprs.len()] {
        proj_exprs.push(col_ref(g_field));
    }
    for (idx, placement) in placements.into_iter().enumerate() {
        let orig_field = schema.field(group_exprs.len() + idx);
        match placement {
            AggPlacement::Main => proj_exprs.push(col_ref(orig_field)),
            AggPlacement::LiftedScalar(expr) => {
                proj_exprs.push(if expr.output_name() == orig_field.name {
                    expr
                } else {
                    expr.alias(&orig_field.name)
                });
            }
        }
    }

    Some(LogicalPlan::Project {
        input: Box::new(cross),
        exprs: proj_exprs,
        schema: schema.clone(),
    })
}
fn reduce(join: &LogicalPlan, predicate: &Expr) -> Option<LogicalPlan> {
    let LogicalPlan::Join {
        left,
        right,
        join_type,
        on,
        filter: None,
        schema,
    } = join
    else {
        return None;
    };
    let ls = left.schema();
    let rs = right.schema();
    if ls
        .fields
        .iter()
        .chain(&rs.fields)
        .map(|f| f.key())
        .collect::<HashSet<_>>()
        .len()
        != ls.len() + rs.len()
    {
        return None;
    }
    let mut predicates = split_conjunction(predicate.clone());
    let replacement = match join_type {
        JoinType::Left => {
            let index = predicates.iter().position(|p| {
                matches!(p, Expr::IsNull(e) if column_key(e).is_some_and(|k| {
                    on.iter().any(|(_, r)| column_key(r).as_ref() == Some(&k))
                        && rs.index_of_key(&k).is_some()
                }))
            })?;
            predicates.remove(index);
            let anti = LogicalPlan::Join {
                left: left.clone(),
                right: right.clone(),
                join_type: JoinType::LeftAnti,
                on: on.clone(),
                filter: None,
                schema: ls.clone(),
            };
            let exprs = schema
                .fields
                .iter()
                .map(|f| {
                    if ls.index_of_key(&f.key()).is_some() {
                        col_ref(f)
                    } else {
                        lit(ScalarValue::Null(f.data_type.clone())).alias(&f.name)
                    }
                })
                .collect();
            LogicalPlan::Project {
                input: Box::new(anti),
                exprs,
                schema: schema.clone(),
            }
        }
        JoinType::Single if on.is_empty() && rs.len() == 1 => {
            let field = schema.fields.last()?;
            let field_key = field.key();
            let (i, key) = predicates.iter().enumerate().find_map(|(i, p)| {
                let Expr::BinaryExpr {
                    left,
                    op: BinaryOp::Eq,
                    right,
                    ..
                } = p
                else {
                    return None;
                };
                for (a, b) in [(left, right), (right, left)] {
                    if column_key(b).as_ref() == Some(&field_key)
                        && column_key(a).is_some_and(|k| ls.index_of_key(&k).is_some())
                        && a.data_type(&ls).ok()? == field.data_type
                    {
                        return Some((i, (**a).clone()));
                    }
                }
                None
            })?;
            predicates.remove(i);
            // Evaluate the scalar exactly once, retaining Single's too-many-rows check.
            let scalar = LogicalPlan::Join {
                left: Box::new(LogicalPlan::EmptyRelation {
                    produce_one_row: true,
                    schema: Schema::empty(),
                }),
                right: right.clone(),
                join_type: JoinType::Single,
                on: vec![],
                filter: None,
                schema: Schema::new(vec![field.clone()]),
            };
            LogicalPlan::Join {
                left: left.clone(),
                right: Box::new(scalar),
                join_type: JoinType::Inner,
                on: vec![(key, col_ref(field))],
                filter: None,
                schema: schema.clone(),
            }
        }
        _ => return None,
    };
    Some(match combine_conjunction(predicates) {
        Some(predicate) => LogicalPlan::Filter {
            input: Box::new(replacement),
            predicate,
        },
        None => replacement,
    })
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::TableScanSpec;
    use goose_ir::col;

    use super::*;
    #[test]
    fn anti_requires_a_null_rejecting_key_and_restores_the_original_schema() {
        let scan = |fields: &[&str]| {
            LogicalPlan::TableScan(TableScanSpec::new(
                fields[0],
                Schema::new(
                    fields
                        .iter()
                        .map(|n| Field::new(*n, DataType::Int64, true))
                        .collect(),
                ),
            ))
        };
        let left = scan(&["lk"]);
        let right = scan(&["rk", "rv"]);
        let schema = left.schema().merge(&right.schema());
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            on: vec![(col("lk"), col("rk"))],
            filter: None,
            join_type: JoinType::Left,
            schema: schema.clone(),
        };
        assert!(reduce(&join, &Expr::IsNull(Box::new(col("rv")))).is_none());
        let anti = reduce(&join, &Expr::IsNull(Box::new(col("rk")))).unwrap();
        assert_eq!(anti.schema(), schema);
        let LogicalPlan::Project { input, exprs, .. } = &anti else {
            panic!("expected null-extension projection")
        };
        assert!(matches!(
            input.as_ref(),
            LogicalPlan::Join {
                join_type: JoinType::LeftAnti,
                ..
            }
        ));
        assert!(exprs[1..].iter().all(|v| matches!(
            unalias(v),
            Expr::Literal(ScalarValue::Null(DataType::Int64))
        )));
    }

    #[test]
    fn pulls_single_row_global_aggregate_cross_join_above_grouped_aggregate() {
        let fact = LogicalPlan::TableScan(TableScanSpec::new(
            "sales",
            Schema::new(vec![
                Field::new("cust_sk", DataType::Int32, false),
                Field::new("amt", DataType::Int64, false),
            ]),
        ));
        let scalar = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "limits",
                Schema::new(vec![Field::new("v", DataType::Int64, true)]),
            ))),
            group_exprs: vec![],
            aggr_exprs: vec![goose_ir::max(col("v"))],
            default_groups: vec![],
            schema: Schema::new(vec![Field::new("cmax", DataType::Int64, true)]),
        };
        let cross = LogicalPlan::Join {
            schema: fact.schema().merge(&scalar.schema()),
            left: Box::new(fact),
            right: Box::new(scalar),
            join_type: JoinType::Cross,
            on: vec![],
            filter: None,
        };
        let agg = LogicalPlan::Aggregate {
            input: Box::new(cross),
            group_exprs: vec![col("cust_sk")],
            aggr_exprs: vec![goose_ir::sum(col("amt")), goose_ir::max(col("cmax"))],
            default_groups: vec![],
            schema: Schema::new(vec![
                Field::new("cust_sk", DataType::Int32, false),
                Field::new("SUM(amt)", DataType::Int64, true),
                Field::new("MAX(cmax)", DataType::Int64, true),
            ]),
        };
        let (out, changed) = JoinReductions.optimize(agg).unwrap();
        assert!(changed);
        let LogicalPlan::Project { input, .. } = &out else {
            panic!("expected restoring Project above lifted CrossJoin");
        };
        let LogicalPlan::Join {
            left,
            join_type: JoinType::Cross,
            ..
        } = input.as_ref()
        else {
            panic!("expected lifted CrossJoin above Aggregate");
        };
        assert!(matches!(left.as_ref(), LogicalPlan::Aggregate { .. }));
    }
}
