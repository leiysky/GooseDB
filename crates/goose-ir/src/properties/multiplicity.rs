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

//! Upper and lower row counts and candidate keys proven by relational multiplicity.
use super::LogicalProperties as Facts;
use super::equal_key_slots;
use crate::Expr;
use crate::JoinType;
use crate::LogicalPlan;
use crate::Schema;
use crate::SetOp;

fn product(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(0), _) | (_, Some(0)) => Some(0),
        (Some(a), Some(b)) => a.checked_mul(b),
        _ => None,
    }
}

fn tighter(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        _ => a.or(b),
    }
}

/// Joining on a unique key can copy a row at most once. A coercion may
/// collapse distinct input keys, so only equal-type direct key pairs count.
pub(super) fn join(
    kind: JoinType,
    on: &[(Expr, Expr)],
    residual: Option<&Expr>,
    left: &LogicalPlan,
    right: &LogicalPlan,
    mut l: Facts,
    r: Facts,
) -> Facts {
    use JoinType::*;
    l.ordering.clear();
    match kind {
        LeftSemi | LeftAnti => {
            l.min_rows = 0;
            return l;
        }
        RightSemi => {
            let mut r = r;
            r.ordering.clear();
            r.min_rows = 0;
            return r;
        }
        LeftMark | LeftMarkIn | Single => return l,
        Full => {
            return Facts {
                min_rows: l.min_rows.max(r.min_rows),
                ..Facts::default()
            };
        }
        _ => {}
    }
    let (ls, rs) = (left.schema(), right.schema());
    let (lk, rk): (Vec<_>, Vec<_>) = equal_key_slots(on, &[], &ls, &rs).unzip();
    let one_left = l.unique_on(&lk);
    let one_right = r.unique_on(&rk);
    let mut max_rows = product(
        l.max_rows.map(|n| if kind == Right { n.max(1) } else { n }),
        r.max_rows.map(|n| if kind == Left { n.max(1) } else { n }),
    );
    let mut keys = Vec::new();
    if one_right && kind != Right {
        max_rows = tighter(max_rows, l.max_rows);
        keys.extend(l.candidate_keys().map(<[usize]>::to_vec));
    }
    if one_left && kind != Left {
        max_rows = tighter(max_rows, r.max_rows);
        keys.extend(
            r.candidate_keys()
                .map(|key| key.iter().map(|i| i + ls.len()).collect()),
        );
    }
    if matches!(kind, Inner | Cross) && !one_left && !one_right {
        for a in l.candidate_keys() {
            for b in r.candidate_keys() {
                keys.push(
                    a.iter()
                        .copied()
                        .chain(b.iter().map(|i| i + ls.len()))
                        .collect(),
                );
            }
        }
    }
    let mut constants = if kind != Right {
        l.constants
    } else {
        Default::default()
    };
    if kind != Left {
        constants.extend(r.constants.into_iter().map(|(i, v)| (i + ls.len(), v)));
    }
    if matches!(kind, Inner | Cross) {
        if let Some(pred) = residual {
            super::collect_constants(pred, &ls.merge(&rs), &mut constants);
        }
        for (&left, &right) in lk.iter().zip(&rk) {
            let right = right + ls.len();
            if let Some(v) = constants.get(&left).cloned() {
                constants.insert(right, v);
            } else if let Some(v) = constants.get(&right).cloned() {
                constants.insert(left, v);
            }
        }
    }
    let min_rows = match kind {
        Left => l.min_rows,
        Right => r.min_rows,
        _ if on.is_empty() && residual.is_none() => l.min_rows.saturating_mul(r.min_rows),
        _ => 0,
    };
    let mut result = Facts {
        constants,
        min_rows,
        max_rows,
        ..Facts::default()
    };
    result.set_candidate_keys(keys);
    result
}

pub(super) fn set(
    mut inputs: impl Iterator<Item = Facts>,
    op: Option<SetOp>,
    all: bool,
    schema: &Schema,
) -> Facts {
    let Some(first) = inputs.next() else {
        return Facts::default();
    };
    let mut min_rows = first.min_rows;
    let mut max_rows = first.max_rows;
    for input in inputs {
        match op {
            None => {
                min_rows = min_rows.saturating_add(input.min_rows);
                max_rows = max_rows
                    .zip(input.max_rows)
                    .and_then(|(a, b)| a.checked_add(b));
            }
            Some(SetOp::Intersect) => {
                min_rows = 0;
                max_rows = tighter(max_rows, input.max_rows);
            }
            Some(SetOp::Except) => {
                min_rows = if all {
                    input.max_rows.map_or(0, |n| min_rows.saturating_sub(n))
                } else {
                    0
                };
            }
        }
    }
    Facts {
        min_rows: if all { min_rows } else { min_rows.min(1) },
        max_rows,
        unique_keys: if all {
            Default::default()
        } else {
            super::UniqueKeySet::one((0..schema.len()).collect())
        },
        ..Facts::default()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::CteDef;
    use crate::DataType;
    use crate::Field;
    use crate::ScalarValue;
    use crate::SortExpr;
    use crate::col;

    fn values(name: &str, keys: &[Option<i64>], distinct: bool) -> LogicalPlan {
        let input = LogicalPlan::Values {
            schema: Schema::new(vec![Field::new(name, DataType::Int64, true)]),
            rows: keys
                .iter()
                .map(|key| vec![key.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)])
                .collect(),
        };
        if distinct {
            LogicalPlan::Distinct {
                input: Box::new(input),
            }
        } else {
            input
        }
    }

    #[test]
    fn join_bounds_and_uniqueness_hold_on_null_and_duplicate_bags() {
        let bags: &[&[Option<i64>]] = &[
            &[],
            &[None],
            &[Some(1)],
            &[Some(0), Some(0)],
            &[None, None, Some(0), Some(1)],
        ];
        for (unique_left, unique_right) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            for &a in bags {
                for &b in bags {
                    let left = values("l", a, unique_left);
                    let right = values("r", b, unique_right);
                    let schema = left.schema().merge(&right.schema());
                    let effective = |list: &[Option<i64>], distinct| {
                        let mut keys = list.to_vec();
                        if distinct {
                            keys.sort();
                            keys.dedup();
                        }
                        keys
                    };
                    let a = effective(a, unique_left);
                    let b = effective(b, unique_right);
                    for kind in [
                        JoinType::Inner,
                        JoinType::Left,
                        JoinType::Right,
                        JoinType::Full,
                    ] {
                        let plan = LogicalPlan::Join {
                            left: Box::new(left.clone()),
                            right: Box::new(right.clone()),
                            join_type: kind,
                            on: vec![(col("l"), col("r"))],
                            filter: None,
                            schema: schema.clone(),
                        };
                        let mut rows = vec![];
                        for &x in &a {
                            let mut matched = false;
                            for &y in &b {
                                if x.is_some() && x == y {
                                    matched = true;
                                    rows.push([x, y]);
                                }
                            }
                            if !matched && matches!(kind, JoinType::Left | JoinType::Full) {
                                rows.push([x, None]);
                            }
                        }
                        if matches!(kind, JoinType::Right | JoinType::Full) {
                            for &y in &b {
                                if y.is_none() || !a.contains(&y) {
                                    rows.push([None, y]);
                                }
                            }
                        }
                        let p = Facts::derive(&plan);
                        assert!(
                            p.min_rows <= rows.len() && p.max_rows.is_none_or(|n| rows.len() <= n)
                        );
                        for key in p.candidate_keys() {
                            let projected: BTreeSet<_> = rows
                                .iter()
                                .map(|r| key.iter().map(|&i| r[i]).collect::<Vec<_>>())
                                .collect();
                            assert_eq!(projected.len(), rows.len());
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn set_multiplicity_and_materialization_across_scoped_ctes() {
        let v = values("v", &[Some(1), Some(1), Some(1)], false);
        let u = values("v", &[Some(2)], false);
        let schema = v.schema();
        let plans = vec![v.clone(), u];
        for (op, all, minimum, maximum, unique) in [
            (None, true, 4, 4, false),
            (None, false, 1, 4, true),
            (Some(SetOp::Except), true, 2, 3, false),
            (Some(SetOp::Intersect), true, 0, 1, true),
            (Some(SetOp::Except), false, 0, 3, true),
            (Some(SetOp::Intersect), false, 0, 1, true),
        ] {
            let plan = match op {
                Some(op) => LogicalPlan::SetOperation {
                    op,
                    all,
                    inputs: plans.clone(),
                    schema: schema.clone(),
                },
                None => LogicalPlan::Union {
                    all,
                    inputs: plans.clone(),
                    schema: schema.clone(),
                },
            };
            let p = Facts::derive(&plan);
            assert_eq!(
                (p.min_rows, p.max_rows, p.unique_on(&[0])),
                (minimum, Some(maximum), unique)
            );
        }
        let reference = |id| LogicalPlan::CteRef {
            id,
            schema: schema.clone(),
        };
        let sort = LogicalPlan::Sort {
            input: Box::new(v),
            exprs: vec![SortExpr::new(col("v"), true, false)],
        };
        let plan = LogicalPlan::WithCtes {
            ctes: vec![
                CteDef {
                    materialized: false,
                    id: 1,
                    plan: sort,
                },
                CteDef {
                    materialized: false,
                    id: 2,
                    plan: reference(1),
                },
            ],
            body: Box::new(reference(2)),
        };
        let p = Facts::derive(&plan);
        assert_eq!((p.min_rows, p.max_rows), (3, Some(3)));
        assert!(p.ordering.is_empty());
        assert!(p.infallible);
        let cyclic = std::collections::HashMap::from([(1, reference(2)), (2, reference(1))]);
        assert!(!crate::properties::evaluation_is_infallible(
            &reference(1),
            &cyclic
        ));
        assert_eq!(Facts::with_ctes(&reference(1), &cyclic).max_rows, None);
    }
}
