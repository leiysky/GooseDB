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

//! Remove the multiplicity of an inequality self-join only in a duplicate-insensitive consumer.
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::combine_conjunction;
use goose_ir::is_not_null;
use goose_ir::max;
use goose_ir::min;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::ColumnKey;
use goose_ir::CteDef;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;

use super::bindings::unalias;
use crate::cardinality::estimate_cardinality_with_ctes;
use crate::cardinality::CardinalityEstimate;
use crate::OptimizerRule;

pub struct ExistentialSelfJoin;
fn child_mode(p: &LogicalPlan, insensitive: bool, index: usize) -> bool {
    match p {
        LogicalPlan::Distinct { .. }
        | LogicalPlan::SetOperation { all: false, .. }
        | LogicalPlan::Union { all: false, .. } => true,
        LogicalPlan::Project { .. }
        | LogicalPlan::Filter { .. }
        | LogicalPlan::WithCtes { .. }
        | LogicalPlan::SubqueryAlias { .. } => insensitive,
        LogicalPlan::Join {
            join_type:
                JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark | JoinType::LeftMarkIn,
            ..
        } => index == 1 || insensitive,
        LogicalPlan::Join {
            join_type: JoinType::Inner,
            ..
        } => insensitive,
        _ => false,
    }
}
/// Reduce a column to its expression on a canonical deterministic relation.
fn lineage(p: &LogicalPlan, e: &Expr) -> Option<(LogicalPlan, Expr)> {
    use super::bindings::canonical;
    use super::bindings::map_columns;
    use super::bindings::slot;
    match p {
        LogicalPlan::SubqueryAlias {
            input,
            alias,
            schema,
        } => {
            let qualified = schema.with_qualifier(alias);
            let inner = input.schema();
            let translated = map_columns(e, |c| {
                Some(col_ref(inner.fields.get(slot(c, &qualified)?)?))
            })?;
            lineage(input, &translated)
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let translated =
                map_columns(e, |c| Some(unalias(exprs.get(slot(c, schema)?)?).clone()))?;
            lineage(input, &translated)
        }
        LogicalPlan::TableScan(scan) => {
            let mut scan = scan.clone();
            scan.projection = None;
            let full_schema = scan.projected_schema();
            let expr = map_columns(e, |c| {
                let idx = slot(c, &full_schema)?;
                Some(col_with_id(
                    ColumnId(u32::try_from(idx + 1).ok()?),
                    None,
                    String::new(),
                    full_schema.field(idx).data_type.clone(),
                ))
            })?;
            Some((canonical(&LogicalPlan::TableScan(scan))?, expr))
        }
        _ => {
            let schema = p.schema();
            Some((
                canonical(p)?,
                map_columns(e, |c| {
                    let idx = slot(c, &schema)?;
                    Some(col_with_id(
                        ColumnId(u32::try_from(idx + 1).ok()?),
                        None,
                        String::new(),
                        schema.field(idx).data_type.clone(),
                    ))
                })?,
            ))
        }
    }
}

struct SelfJoin {
    keys: Vec<Expr>,
    output_keys: Vec<(usize, Expr)>,
    value: Expr,
    restrictions: Vec<Expr>,
}
fn analyze(join: &LogicalPlan) -> Option<SelfJoin> {
    use super::bindings::map_columns;
    use super::bindings::slot;
    let LogicalPlan::Join {
        left,
        right,
        join_type: JoinType::Inner,
        on,
        filter: Some(filter),
        ..
    } = join
    else {
        return None;
    };
    if on.is_empty() {
        return None;
    }
    let (ls, rs) = (left.schema(), right.schema());
    let joined = ls.merge(&rs);
    let mut keys = vec![];
    let mut output_keys = vec![];
    for (l, r) in on {
        if lineage(left, l)? != lineage(right, r)? {
            return None;
        }
        let lpos = slot(l, &ls)?;
        let rpos = slot(r, &rs)? + ls.len();
        if !super::equivalence::is_substitutable_eq_type(&ls.fields[lpos].data_type) {
            return None;
        }
        let key = col_ref(&ls.fields[lpos]);
        if !keys.contains(&key) {
            keys.push(key.clone());
        }
        output_keys.extend([(lpos, key.clone()), (rpos, key)]);
    }
    let mut value = None;
    let mut restrictions = vec![];
    for conjunct in split_conjunction(filter.clone()) {
        if let Some(e) = map_columns(&conjunct, |c| {
            let i = slot(c, &joined)?;
            output_keys
                .iter()
                .find(|(pos, _)| *pos == i)
                .map(|(_, e)| e.clone())
        }) {
            if !super::bindings::total(&e, &ls) {
                return None;
            }
            restrictions.push(e);
            continue;
        }
        let Expr::BinaryExpr {
            left: a,
            op: BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::Gt,
            right: b,
            ..
        } = &conjunct
        else {
            return None;
        };
        let (a, b) = (slot(a, &joined)?, slot(b, &joined)?);
        let (l, r) = if a < ls.len() && b >= ls.len() {
            (a, b - ls.len())
        } else if b < ls.len() && a >= ls.len() {
            (b, a - ls.len())
        } else {
            return None;
        };
        let (lv, rv) = (col_ref(&ls.fields[l]), col_ref(&rs.fields[r]));
        if !super::equivalence::is_substitutable_eq_type(&ls.fields[l].data_type)
            || lineage(left, &lv)? != lineage(right, &rv)?
            || value.is_some()
        {
            return None;
        }
        value = Some(lv);
    }
    Some(SelfJoin {
        keys,
        output_keys,
        value: value?,
        restrictions,
    })
}
fn summary(join: &LogicalPlan, expressions: &[Expr], schema: &Schema) -> Option<LogicalPlan> {
    use super::bindings::map_columns;
    use super::bindings::slot;
    let SelfJoin {
        keys,
        output_keys,
        value,
        mut restrictions,
    } = analyze(join)?;
    let LogicalPlan::Join { left, right, .. } = join else {
        return None;
    };
    let input_schema = left.schema().merge(&right.schema());
    let exprs = expressions
        .iter()
        .map(|e| {
            map_columns(e, |c| {
                let i = slot(c, &input_schema)?;
                output_keys
                    .iter()
                    .find(|(pos, _)| i == *pos)
                    .map(|(_, v)| v.clone())
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let lo = min(value.clone());
    let hi = max(value);
    if keys
        .iter()
        .any(|k| k.output_name() == lo.output_name() || k.output_name() == hi.output_name())
    {
        return None;
    }
    restrictions.extend(keys.iter().cloned().map(is_not_null));
    let input = LogicalPlan::Filter {
        input: left.clone(),
        predicate: combine_conjunction(restrictions)?,
    };
    let aggs = vec![lo.clone(), hi.clone()];
    let lo_id = next_column_id();
    let hi_id = next_column_id();
    let mut fields = keys
        .iter()
        .map(|e| e.to_field(&input.schema()))
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    let lo_field = lo.to_field(&input.schema()).ok()?.with_id(lo_id);
    let hi_field = hi.to_field(&input.schema()).ok()?.with_id(hi_id);
    let lo_ref = col_ref(&lo_field);
    let hi_ref = col_ref(&hi_field);
    fields.push(lo_field);
    fields.push(hi_field);
    let agg = LogicalPlan::Aggregate {
        input: Box::new(input),
        group_exprs: keys,
        aggr_exprs: aggs,
        default_groups: vec![],
        schema: Schema::new(fields),
    };
    Some(LogicalPlan::Project {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(agg),
            predicate: lo_ref.neq(hi_ref),
        }),
        exprs,
        schema: schema.clone(),
    })
}

fn simplify(p: &LogicalPlan) -> Option<LogicalPlan> {
    match p {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => summary(input, exprs, schema),
        LogicalPlan::Join { schema, .. } => summary(
            p,
            &schema.fields.iter().map(col_ref).collect::<Vec<_>>(),
            schema,
        ),
        _ => None,
    }
}

fn direct(p: &LogicalPlan) -> Option<LogicalPlan> {
    match p {
        LogicalPlan::Join {
            left,
            right,
            on,
            filter: None,
            schema,
            join_type: ty @ (JoinType::LeftSemi | JoinType::LeftAnti),
        } => {
            let keys = on.iter().map(|(_, e)| e.clone()).collect::<Vec<_>>();
            let fields = keys
                .iter()
                .map(|e| e.to_field(&right.schema()))
                .collect::<Result<Vec<_>, _>>()
                .ok()?;
            let out_schema = Schema::new(fields);
            let compressed = summary(right, &keys, &out_schema)?;
            Some(LogicalPlan::Join {
                left: left.clone(),
                right: Box::new(compressed),
                on: on
                    .iter()
                    .zip(&out_schema.fields)
                    .map(|((l, _), f)| (l.clone(), col_ref(f)))
                    .collect(),
                join_type: *ty,
                filter: None,
                schema: schema.clone(),
            })
        }
        LogicalPlan::Distinct { input } => {
            let LogicalPlan::Join {
                left,
                right,
                on,
                filter,
                join_type: JoinType::Inner,
                schema,
            } = input.as_ref()
            else {
                return None;
            };
            analyze(input)?;
            // DISTINCT exposes both payloads. Every distinct pair is required;
            // deduplicate each complete tuple before enumerating matching pairs.
            if schema.len() != left.schema().len() + right.schema().len() {
                return None;
            }
            Some(LogicalPlan::Join {
                left: Box::new(LogicalPlan::Distinct {
                    input: left.clone(),
                }),
                right: Box::new(LogicalPlan::Distinct {
                    input: right.clone(),
                }),
                on: on.clone(),
                filter: filter.clone(),
                join_type: JoinType::Inner,
                schema: schema.clone(),
            })
        }
        _ => None,
    }
}
/// In a duplicate-insensitive consumer (`DISTINCT`, `INTERSECT`, `EXCEPT`, semi/anti right),
/// if an `InnerJoin(fact, dim)` projects columns exclusively from `dim` and `fact` is much
/// larger than `dim`, deduplicating `fact` on its equijoin keys before the join preserves set
/// semantics (`δ(L ⋈ R) == δ(δ(L) ⋈ R)`) while shrinking both the join probe and downstream
/// set operations by orders of magnitude.
fn dedup_unprojected_join_side(
    p: &LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    cte_cards: &HashMap<u64, CardinalityEstimate>,
    cte_defs: &HashMap<u64, &LogicalPlan>,
) -> Option<LogicalPlan> {
    let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = p
    else {
        return None;
    };
    let LogicalPlan::Join {
        left,
        right,
        join_type: JoinType::Inner,
        on,
        filter: None,
        schema: join_schema,
    } = input.as_ref()
    else {
        return None;
    };
    if on.is_empty() {
        return None;
    }
    let ls = left.schema();
    let rs = right.schema();
    let left_keys: HashSet<ColumnKey> = ls.fields.iter().map(|f| f.key()).collect();
    let right_keys: HashSet<ColumnKey> = rs.fields.iter().map(|f| f.key()).collect();
    if left_keys.len() != ls.len()
        || right_keys.len() != rs.len()
        || !left_keys.is_disjoint(&right_keys)
    {
        return None;
    }
    let mut refs = HashSet::new();
    for e in exprs {
        e.referenced_keys_in(join_schema, &mut refs);
    }
    if refs.is_empty() {
        return None;
    }
    let fact_is_left = if refs.iter().all(|k| right_keys.contains(k)) {
        true
    } else if refs.iter().all(|k| left_keys.contains(k)) {
        false
    } else {
        return None;
    };
    let (fact, dim, fact_schema) = if fact_is_left {
        (left.as_ref(), right.as_ref(), &ls)
    } else {
        (right.as_ref(), left.as_ref(), &rs)
    };
    if matches!(
        fact,
        LogicalPlan::Distinct { .. } | LogicalPlan::Aggregate { .. }
    ) {
        return None;
    }
    let mut key_fields = Vec::new();
    let mut seen = HashSet::new();
    for (l, r) in on {
        let fk = if fact_is_left { l } else { r };
        let Expr::Column { .. } = unalias(fk) else {
            return None;
        };
        let slot = super::bindings::slot(unalias(fk), fact_schema)?;
        let field = fact_schema.field(slot);
        if seen.insert(field.key()) {
            key_fields.push(field.clone());
        }
    }
    if key_fields.is_empty() {
        return None;
    }
    let cte_plan = |id| cte_defs.get(&id).copied();
    let fact_est = estimate_cardinality_with_ctes(fact, stats, cte_cards, cte_plan).est_rows;
    let dim_est = estimate_cardinality_with_ctes(dim, stats, cte_cards, cte_plan).est_rows;
    let key_width: f64 = key_fields
        .iter()
        .map(|f| f.data_type.nominal_byte_width() as f64)
        .sum::<f64>()
        .max(4.0);
    let out_width: f64 = schema
        .fields
        .iter()
        .map(|f| f.data_type.nominal_byte_width() as f64)
        .sum::<f64>()
        .max(4.0);
    let dedup_est = stats
        .and_then(|stats| {
            key_fields.iter().try_fold(1.0, |product, field| {
                let ndv = crate::cardinality::key_ndv_expr_with_ctes(
                    fact,
                    &col_ref(field),
                    stats,
                    cte_defs,
                )?;
                Some((product * ndv as f64).min(fact_est))
            })
        })
        .unwrap_or_else(|| dim_est.min(fact_est))
        .max(1.0);
    // Compare joining raw fact rows and deduplicating wide output against deduplicating narrow
    // join keys on the fact side first, requiring meaningful reduction above a small-table floor.
    let without_rewrite = fact_est * (16.0 + out_width);
    let with_rewrite = fact_est * key_width + dedup_est * (16.0 + out_width);
    if fact_est < 4_096.0 || fact_est <= dedup_est * 2.0 || with_rewrite >= without_rewrite * 0.75 {
        return None;
    }

    let proj_exprs = key_fields.iter().map(col_ref).collect();
    let proj_schema = Schema::new(key_fields);
    let dedup_fact = LogicalPlan::Distinct {
        input: Box::new(LogicalPlan::Project {
            input: Box::new(fact.clone()),
            exprs: proj_exprs,
            schema: proj_schema,
        }),
    };
    let (new_left, new_right) = if fact_is_left {
        (dedup_fact, dim.clone())
    } else {
        (dim.clone(), dedup_fact)
    };
    let new_join_schema = new_left.schema().merge(&new_right.schema());
    Some(LogicalPlan::Project {
        input: Box::new(LogicalPlan::Join {
            left: Box::new(new_left),
            right: Box::new(new_right),
            join_type: JoinType::Inner,
            on: on.clone(),
            filter: None,
            schema: new_join_schema,
        }),
        exprs: exprs.clone(),
        schema: schema.clone(),
    })
}

impl OptimizerRule for ExistentialSelfJoin {
    fn name(&self) -> &'static str {
        "ExistentialSelfJoin"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        self.optimize_with_stats(plan, None)
    }
    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        fn collect(p: &LogicalPlan, mode: bool, m: &mut HashMap<u64, bool>) {
            match p {
                LogicalPlan::CteRef { id, .. } => {
                    *m.entry(*id).or_insert(true) &= mode;
                }
                LogicalPlan::WithCtes { ctes, body } => {
                    collect(body, mode, m);
                    for cte in ctes.iter().rev() {
                        let cte_mode = m.get(&cte.id).copied().unwrap_or(false);
                        collect(&cte.plan, cte_mode, m);
                    }
                }
                _ => {
                    for (i, c) in p.children().iter().enumerate() {
                        collect(c, child_mode(p, mode, i), m);
                    }
                }
            }
        }
        fn walk<'a>(
            p: &'a LogicalPlan,
            mode: bool,
            m: &HashMap<u64, bool>,
            stats: Option<&dyn StatisticsProvider>,
            cte_cards: &HashMap<u64, CardinalityEstimate>,
            cte_defs: &HashMap<u64, &'a LogicalPlan>,
        ) -> Result<Option<LogicalPlan>, goose_ir::IrError> {
            if let Some(q) = direct(p) {
                return Ok(Some(q));
            }
            if mode {
                if let Some(q) = simplify(p) {
                    return Ok(Some(q));
                }
                if let Some(q) = dedup_unprojected_join_side(p, stats, cte_cards, cte_defs) {
                    return Ok(Some(q));
                }
            }
            if let LogicalPlan::WithCtes { ctes, body } = p {
                let mut changed = false;
                let mut new_ctes = Vec::with_capacity(ctes.len());
                let mut scoped_cards = cte_cards.clone();
                let mut defs = cte_defs.clone();
                for cte in ctes {
                    let cte_mode = m.get(&cte.id).copied().unwrap_or(false);
                    let next_plan = if let Some(next) =
                        walk(&cte.plan, cte_mode, m, stats, &scoped_cards, &defs)?
                    {
                        changed = true;
                        next
                    } else {
                        cte.plan.clone()
                    };
                    let est =
                        estimate_cardinality_with_ctes(&next_plan, stats, &scoped_cards, |id| {
                            defs.get(&id).copied()
                        });
                    scoped_cards.insert(cte.id, est);
                    defs.insert(cte.id, &cte.plan);
                    new_ctes.push(CteDef {
                        materialized: cte.materialized,
                        id: cte.id,
                        plan: next_plan,
                    });
                }
                let next_body = walk(body, mode, m, stats, &scoped_cards, &defs)?;
                changed |= next_body.is_some();
                return Ok(if changed {
                    Some(LogicalPlan::WithCtes {
                        ctes: new_ctes,
                        body: Box::new(next_body.unwrap_or_else(|| (**body).clone())),
                    })
                } else {
                    None
                });
            }
            let children = p.children();
            let mut replacements = Vec::new();
            let mut changed = false;
            for (i, c) in children.iter().enumerate() {
                let next = walk(c, child_mode(p, mode, i), m, stats, cte_cards, cte_defs)?;
                changed |= next.is_some();
                replacements.push(next);
            }
            if changed {
                Ok(Some(
                    p.with_new_children(
                        children
                            .into_iter()
                            .zip(replacements)
                            .map(|(c, r)| r.unwrap_or_else(|| c.clone()))
                            .collect(),
                    )?,
                ))
            } else {
                Ok(None)
            }
        }
        let mut m = HashMap::new();
        collect(&plan, false, &mut m);
        let cte_cards = HashMap::new();
        Ok(
            match walk(&plan, false, &m, stats, &cte_cards, &HashMap::new())? {
                Some(next) => (next, true),
                None => (plan, false),
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::SetOp;
    use goose_ir::TableScanSpec;

    use super::*;
    use crate::test_utils::count_nodes;
    use crate::test_utils::MockStats;

    #[test]
    fn deduplicates_large_unprojected_join_side_under_intersect() {
        let sales = LogicalPlan::TableScan(TableScanSpec::new(
            "sales",
            Schema::new(vec![Field::new("s_item_sk", DataType::Int32, false)]),
        ));
        let item = LogicalPlan::TableScan(TableScanSpec::new(
            "item",
            Schema::new(vec![
                Field::new("i_item_sk", DataType::Int32, false),
                Field::new("i_brand_id", DataType::Int32, true),
            ]),
        ));
        let branch = || {
            let join = LogicalPlan::Join {
                schema: sales.schema().merge(&item.schema()),
                left: Box::new(sales.clone()),
                right: Box::new(item.clone()),
                join_type: JoinType::Inner,
                on: vec![(col("s_item_sk"), col("i_item_sk"))],
                filter: None,
            };
            LogicalPlan::Project {
                input: Box::new(join),
                exprs: vec![col("i_brand_id")],
                schema: Schema::new(vec![Field::new("i_brand_id", DataType::Int32, true)]),
            }
        };
        let intersect = LogicalPlan::SetOperation {
            inputs: vec![branch(), branch()],
            op: SetOp::Intersect,
            all: false,
            schema: Schema::new(vec![Field::new("i_brand_id", DataType::Int32, true)]),
        };
        let stats = MockStats::rows([("sales", 50_000_000), ("item", 200_000)]);
        let unique = MockStats::rows([("sales", 50_000_000), ("item", 200_000)]).with_ndvs([(
            "sales",
            "s_item_sk",
            50_000_000,
        )]);
        for (provider, expected) in [(stats, 2), (unique, 0)] {
            let (plan, changed) = ExistentialSelfJoin
                .optimize_with_stats(intersect.clone(), Some(&provider))
                .unwrap();
            assert!(expected == 0 || changed);
            assert_eq!(
                count_nodes(&plan, |p| matches!(p, LogicalPlan::Distinct { .. })),
                expected
            );
        }
    }
}
