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

//! Order a membership test and an inner join using the same preference in both directions.
use std::collections::HashSet;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::col_ref;

use super::bindings::column_key;
use super::bindings::unalias;
use crate::cardinality::estimate_cardinality;

fn inner_first(
    probe: &LogicalPlan,
    dim: &LogicalPlan,
    build: &LogicalPlan,
    ty: JoinType,
    stats: Option<&dyn StatisticsProvider>,
) -> bool {
    let d = estimate_cardinality(dim, stats);
    let b = estimate_cardinality(build, stats);
    let a = estimate_cardinality(probe, stats);
    let inner = (d.est_rows / d.base_rows.max(1.))
        .min(d.est_rows / a.est_rows.max(1.))
        .min(1.);
    let membership = (b.est_rows / b.base_rows.max(1.)).min(1.);
    let membership = if ty == JoinType::LeftAnti {
        1. - membership.min(b.est_rows / a.est_rows.max(1.)).min(0.95)
    } else {
        membership
    };
    inner < membership
}
pub(super) fn place(
    p: &LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
) -> Option<LogicalPlan> {
    if let Some(ordered) = order_adjacent(p, stats) {
        return Some(ordered);
    }
    if let LogicalPlan::Join {
        left,
        right,
        on,
        filter: None,
        join_type: ty @ (JoinType::LeftSemi | JoinType::LeftAnti),
        ..
    } = p
    {
        push(left, right, on, *ty, stats)
    } else {
        commute(p, stats)
    }
}

/// Place the more selective of two adjacent filtered `LeftSemi`/`LeftAnti`
/// joins next to their shared probe input. Leave unfiltered membership joins
/// untouched so witness-filter ordering stays strictly behavior-preserving.
fn order_adjacent(p: &LogicalPlan, stats: Option<&dyn StatisticsProvider>) -> Option<LogicalPlan> {
    stats?;
    let LogicalPlan::Join {
        left,
        right: outer_r,
        on: outer_on,
        filter: outer_f,
        join_type: outer_ty @ (JoinType::LeftSemi | JoinType::LeftAnti),
        schema,
    } = p
    else {
        return None;
    };
    let LogicalPlan::Join {
        left: probe,
        right: inner_r,
        on: inner_on,
        filter: inner_f,
        join_type: inner_ty @ (JoinType::LeftSemi | JoinType::LeftAnti),
        schema: inner_schema,
    } = left.as_ref()
    else {
        return None;
    };
    if outer_on.is_empty()
        || inner_on.is_empty()
        || outer_f.is_none()
        || inner_f.is_none()
        || *schema != *inner_schema
        || *inner_schema != probe.schema()
    {
        return None;
    }
    let ps = probe.schema();
    let is_total = |r: &LogicalPlan, on: &[(Expr, Expr)], f: Option<&Expr>| {
        let rs = r.schema();
        on.iter()
            .all(|(a, b)| super::bindings::total(a, &ps) && super::bindings::total(b, &rs))
            && f.is_none_or(|e| super::bindings::total(e, &ps.merge(&rs)))
    };
    if !is_total(inner_r, inner_on, inner_f.as_ref())
        || !is_total(outer_r, outer_on, outer_f.as_ref())
    {
        return None;
    }
    // Compare both survivals against the same base probe for monotone convergence.
    let probe_rows = estimate_cardinality(probe, stats).est_rows.max(1.0);
    let inner_surv = estimate_cardinality(left, stats).est_rows / probe_rows;
    let swapped = LogicalPlan::Join {
        left: probe.clone(),
        right: outer_r.clone(),
        on: outer_on.clone(),
        filter: outer_f.clone(),
        join_type: *outer_ty,
        schema: schema.clone(),
    };
    if estimate_cardinality(&swapped, stats).est_rows / probe_rows >= inner_surv {
        return None;
    }
    Some(LogicalPlan::Join {
        left: Box::new(swapped),
        right: inner_r.clone(),
        on: inner_on.clone(),
        filter: inner_f.clone(),
        join_type: *inner_ty,
        schema: schema.clone(),
    })
}
/// Descend through projections and only the inner-join input owning every probe slot.
fn push(
    probe: &LogicalPlan,
    build: &LogicalPlan,
    on: &[(Expr, Expr)],
    ty: JoinType,
    stats: Option<&dyn StatisticsProvider>,
) -> Option<LogicalPlan> {
    use super::bindings::map_columns;
    use super::bindings::slot;
    use super::bindings::total;
    if on.is_empty() {
        return None;
    }
    let translate = |schema: &Schema, lookup: &dyn Fn(usize) -> Option<Expr>| {
        on.iter()
            .map(|(a, b)| {
                if !total(a, schema) {
                    return None;
                }
                Some((map_columns(a, |c| lookup(slot(c, schema)?))?, b.clone()))
            })
            .collect::<Option<Vec<_>>>()
    };
    let descend = |input: &LogicalPlan, keys: Vec<(Expr, Expr)>| {
        push(input, build, &keys, ty, stats).unwrap_or_else(|| LogicalPlan::Join {
            left: Box::new(input.clone()),
            right: Box::new(build.clone()),
            on: keys,
            join_type: ty,
            filter: None,
            schema: input.schema(),
        })
    };
    match probe {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let keys = translate(schema, &|i| {
                let src = unalias(exprs.get(i)?);
                matches!(src, Expr::Column { .. }).then(|| src.clone())
            })?;
            probe.with_new_children(vec![descend(input, keys)]).ok()
        }
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Inner,
            schema,
            ..
        } => {
            let ln = left.schema().len();
            let rn = right.schema().len();
            if schema.len() != ln + rn {
                return None;
            }
            for (side, other, start, is_left) in [(left, right, 0, true), (right, left, ln, false)]
            {
                let s = side.schema();
                let Some(keys) = translate(schema, &|i| {
                    let j = i.checked_sub(start)?;
                    let e = col_ref(s.fields.get(j)?);
                    (slot(&e, &s) == Some(j)).then_some(e)
                }) else {
                    continue;
                };
                if inner_first(side, other, build, ty, stats) {
                    continue;
                }
                let filtered = descend(side, keys);
                let children = if is_left {
                    vec![filtered, (**other).clone()]
                } else {
                    vec![(**other).clone(), filtered]
                };
                return probe.with_new_children(children).ok();
            }
            None
        }
        _ => None,
    }
}

fn commute(p: &LogicalPlan, stats: Option<&dyn StatisticsProvider>) -> Option<LogicalPlan> {
    let LogicalPlan::Join {
        left,
        right,
        join_type: JoinType::Inner,
        on,
        filter: None,
        schema,
    } = p
    else {
        return None;
    };
    if on.is_empty() {
        return None;
    }
    for (candidate, dim, swap) in [(left, right, false), (right, left, true)] {
        let mut child = candidate.as_ref();
        while let LogicalPlan::Project {
            input,
            exprs,
            schema,
        } = child
        {
            if !exprs
                .iter()
                .zip(&schema.fields)
                .all(|(e, f)| column_key(e).as_ref() == Some(&f.key()))
            {
                break;
            }
            child = input;
        }
        let LogicalPlan::Join {
            left: a,
            right: b,
            join_type: ty @ (JoinType::LeftSemi | JoinType::LeftAnti),
            on: semi_keys,
            filter: residual,
            ..
        } = child
        else {
            continue;
        };
        if !inner_first(a, dim, b, *ty, stats) {
            continue;
        }
        let mut keys_seen = HashSet::new();
        if [a, b, dim]
            .iter()
            .flat_map(|p| p.schema().fields)
            .any(|f| !keys_seen.insert(f.key()))
        {
            continue;
        }
        let keys: Vec<_> = on
            .iter()
            .map(|(l, r)| {
                if swap {
                    (r.clone(), l.clone())
                } else {
                    (l.clone(), r.clone())
                }
            })
            .collect();
        if !keys.iter().all(|(l, r)| {
            column_key(l).is_some_and(|k| a.schema().index_of_key(&k).is_some())
                && column_key(r).is_some_and(|k| dim.schema().index_of_key(&k).is_some())
        }) {
            continue;
        }
        let wide = a.schema().merge(&dim.schema());
        let inner = LogicalPlan::Join {
            left: a.clone(),
            right: dim.clone(),
            join_type: JoinType::Inner,
            on: keys,
            filter: None,
            schema: wide.clone(),
        };
        let semi = LogicalPlan::Join {
            left: Box::new(inner),
            right: b.clone(),
            join_type: *ty,
            on: semi_keys.clone(),
            filter: residual.clone(),
            schema: wide,
        };
        return Some(LogicalPlan::Project {
            input: Box::new(semi),
            exprs: schema.fields.iter().map(col_ref).collect(),
            schema: schema.clone(),
        });
    }
    None
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::lit;

    use super::*;
    #[test]
    fn selective_inner_moves_below_membership_and_preserves_column_order() {
        let scan = |key: &str| {
            LogicalPlan::TableScan(TableScanSpec::new(
                key,
                Schema::new(vec![Field::new(key, DataType::Int64, true)]),
            ))
        };
        for ty in [JoinType::LeftSemi, JoinType::LeftAnti] {
            let left = scan("ak");
            let preserved = left.schema();
            let member = LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(if ty == JoinType::LeftAnti {
                    LogicalPlan::Filter {
                        input: Box::new(scan("bk")),
                        predicate: col("bk").eq(lit(1i64)),
                    }
                } else {
                    scan("bk")
                }),
                on: vec![(col("ak"), col("bk"))],
                filter: None,
                join_type: ty,
                schema: preserved,
            };
            let dim = LogicalPlan::Filter {
                input: Box::new(scan("ck")),
                predicate: col("ck").eq(lit(1i64)),
            };
            let schema = dim.schema().merge(&member.schema());
            let plan = LogicalPlan::Join {
                left: Box::new(dim),
                right: Box::new(member),
                on: vec![(col("ck"), col("ak"))],
                filter: None,
                join_type: JoinType::Inner,
                schema: schema.clone(),
            };
            let commuted = commute(&plan, None).unwrap();
            let LogicalPlan::Project { input, exprs, .. } = &commuted else {
                panic!("expected original output order")
            };
            assert_eq!(*exprs, vec![col("ck"), col("ak")]);
            let LogicalPlan::Join {
                left,
                on,
                join_type,
                ..
            } = input.as_ref()
            else {
                panic!("expected membership join")
            };
            assert!(
                place(
                    &LogicalPlan::Join {
                        left: left.clone(),
                        right: Box::new(if ty == JoinType::LeftAnti {
                            LogicalPlan::Filter {
                                input: Box::new(scan("bk")),
                                predicate: col("bk").eq(lit(1i64)),
                            }
                        } else {
                            scan("bk")
                        }),
                        join_type: ty,
                        on: on.clone(),
                        filter: None,
                        schema: left.schema()
                    },
                    None
                )
                .is_none()
            );
            assert_eq!(*join_type, ty);
            assert_eq!(*on, vec![(col("ak"), col("bk"))]);
            assert!(matches!(
                left.as_ref(),
                LogicalPlan::Join {
                    join_type: JoinType::Inner,
                    ..
                }
            ));
        }
    }

    #[test]
    fn adjacent_membership_orders_more_selective_first_without_oscillating() {
        use goose_ir::BinaryOp;

        let stats = crate::test_utils::MockStats::rows([
            ("probe", 10_000),
            ("wide", 10_000),
            ("narrow", 500),
        ])
        .with_ndvs([
            ("probe", "k", 10_000),
            ("wide", "k", 10_000),
            ("narrow", "k", 500),
        ]);
        let probe = crate::test_utils::scan("probe", &["k", "px"]);
        let wide = crate::test_utils::scan("wide", &["k", "wx"]);
        let narrow = crate::test_utils::scan("narrow", &["k", "nx"]);
        let neq = |col_name: &str| {
            Some(Expr::BinaryExpr {
                left: Box::new(col(col_name)),
                op: BinaryOp::NotEq,
                right: Box::new(col("px")),
                data_type: DataType::Boolean,
            })
        };
        let plan = LogicalPlan::Join {
            left: Box::new(LogicalPlan::Join {
                left: Box::new(probe.clone()),
                right: Box::new(wide.clone()),
                on: vec![(col("k"), col("k"))],
                filter: neq("wx"),
                join_type: JoinType::LeftSemi,
                schema: probe.schema(),
            }),
            right: Box::new(narrow.clone()),
            on: vec![(col("k"), col("k"))],
            filter: neq("nx"),
            join_type: JoinType::LeftSemi,
            schema: probe.schema(),
        };
        let ordered = place(&plan, Some(&stats)).unwrap();
        let LogicalPlan::Join { left, .. } = &ordered else {
            panic!("expected outer join");
        };
        let LogicalPlan::Join { right, .. } = left.as_ref() else {
            panic!("expected inner join");
        };
        assert!(matches!(right.as_ref(), LogicalPlan::TableScan(s) if s.table_name == "narrow"));
        assert!(place(&ordered, Some(&stats)).is_none());

        // Mixed or unfiltered adjacent membership joins stay in place.
        let mixed = LogicalPlan::Join {
            left: Box::new(LogicalPlan::Join {
                left: Box::new(probe.clone()),
                right: Box::new(wide.clone()),
                on: vec![(col("k"), col("k"))],
                filter: neq("wx"),
                join_type: JoinType::LeftSemi,
                schema: probe.schema(),
            }),
            right: Box::new(narrow.clone()),
            on: vec![(col("k"), col("k"))],
            filter: None,
            join_type: JoinType::LeftSemi,
            schema: probe.schema(),
        };
        assert!(place(&mixed, Some(&stats)).is_none());
        let unfiltered = LogicalPlan::Join {
            left: Box::new(LogicalPlan::Join {
                left: Box::new(probe.clone()),
                right: Box::new(wide.clone()),
                on: vec![(col("k"), col("k"))],
                filter: None,
                join_type: JoinType::LeftSemi,
                schema: probe.schema(),
            }),
            right: Box::new(narrow.clone()),
            on: vec![(col("k"), col("k"))],
            filter: None,
            join_type: JoinType::LeftSemi,
            schema: probe.schema(),
        };
        assert!(place(&unfiltered, Some(&stats)).is_none());

        // Fallible residual filter blocks reordering.
        let div_filter = Some(Expr::BinaryExpr {
            left: Box::new(Expr::BinaryExpr {
                left: Box::new(col("nx")),
                op: BinaryOp::Div,
                right: Box::new(col("px")),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Gt,
            right: Box::new(lit(0i64)),
            data_type: DataType::Boolean,
        });
        let fallible = LogicalPlan::Join {
            left: Box::new(LogicalPlan::Join {
                left: Box::new(probe.clone()),
                right: Box::new(wide),
                on: vec![(col("k"), col("k"))],
                filter: neq("wx"),
                join_type: JoinType::LeftSemi,
                schema: probe.schema(),
            }),
            right: Box::new(narrow),
            on: vec![(col("k"), col("k"))],
            filter: div_filter,
            join_type: JoinType::LeftSemi,
            schema: probe.schema(),
        };
        assert!(place(&fallible, Some(&stats)).is_none());
    }
}
