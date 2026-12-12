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

use super::*;

#[test]
fn distinct_reestablishes_replication_and_round_robin_after_global_dedup() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let spec = TableScanSpec::new("base", schema.clone());
    let logical = LogicalPlan::Distinct {
        input: Box::new(LogicalPlan::TableScan(spec.clone())),
    };
    for partition in [Partitioning::Broadcast, Partitioning::RoundRobin(3)] {
        let mut demand = Required::partition(partition.clone(), 3, false);
        demand.distinct = true;
        let plan = demand.enforce(PhysicalPlan::Scan { spec: spec.clone() });
        let PhysicalPlan::Exchange {
            input,
            partitioning,
        } = &plan
        else {
            panic!("requested layout missing")
        };
        assert_eq!(partitioning, &partition);
        assert!(
            matches!(&**input,PhysicalPlan::Distinct{input,partial:false} if matches!(&**input, PhysicalPlan::Exchange{partitioning:Partitioning::Hash(..),..}))
        );
        let delivered = Delivered::of(&plan, &logical, &demand);
        assert_eq!(
            delivered.keys.global.unique_on(&[0]),
            partition != Partitioning::Broadcast
        );
        assert!(demand.satisfied_by(&plan, &delivered));
    }
}
#[test]
fn ordered_distinct_delivers_order_after_hash_deduplication() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let rows = [Some(1), None, Some(2), Some(1), None]
        .map(|v| vec![v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)]);
    let input = PhysicalPlan::Values {
        schema,
        rows: rows.to_vec(),
    };
    let mut required = Required::ordered(&[SortExpr::new(col("k"), false, false)], 1);
    required.distinct = true;
    let plan = required.enforce(input);
    assert!(
        matches!(&plan,PhysicalPlan::Sort{ input,..} if matches!(**input,PhysicalPlan::Distinct{partial:false,..}))
    );
    assert!(plan.ordered_on(&required.order));
}

#[test]
fn compound_plans_do_not_promote_replicated_keys() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let one = PhysicalPlan::Values {
        schema: schema.clone(),
        rows: vec![vec![ScalarValue::Int64(1)]],
    };
    for input in [
        one.clone(),
        Required::partition(Partitioning::Single, 3, false).enforce(one.clone()),
    ] {
        let gathered = matches!(&input, PhysicalPlan::Exchange { .. });
        assert_eq!(
            complete_rows(
                &PhysicalPlan::TopN {
                    input: Box::new(input.clone()),
                    exprs: vec![],
                    fetch: 1
                },
                3
            ),
            gathered
        );
        assert_eq!(
            complete_rows(
                &PhysicalPlan::Limit {
                    input: Box::new(input),
                    skip: 0,
                    fetch: Some(1)
                },
                3
            ),
            gathered
        );
    }
    let duplicate = Required::partition(Partitioning::Broadcast, 3, false).enforce(one.clone());
    let union = PhysicalPlan::Union {
        inputs: vec![one, duplicate.clone()],
        schema,
    };
    assert!(!complete_rows(&union, 3));
    let dedup = PhysicalPlan::Distinct {
        partial: false,
        input: Box::new(duplicate),
    };
    assert!(!complete_rows(&dedup, 3));
}
#[test]
fn partition_keys_do_not_escape_an_exchange_or_a_streaming_partial() {
    let schema = Schema::new(vec![Field::new("key", DataType::Int64, true)]);
    let spec = TableScanSpec::new("t", schema.clone());
    let logical = LogicalPlan::Distinct {
        input: Box::new(LogicalPlan::TableScan(spec.clone())),
    };
    let scan = PhysicalPlan::Scan { spec };
    let row = Required::distinct(&schema, 4);
    let partial = PhysicalPlan::Distinct {
        input: Box::new(scan.clone()),
        partial: true,
    };
    let facts = Delivered::of(&partial, &logical, &row);
    assert!(facts.keys.local.unique_on(&[0]));
    assert!(!row.satisfied_by(&partial, &facts));
    for part in [
        Partitioning::Single,
        Partitioning::Broadcast,
        Partitioning::Hash(vec![col("key")], 4),
    ] {
        let moved = Required::partition(part.clone(), 4, false).enforce(partial.clone());
        let facts = Delivered::of(&moved, &logical, &row);
        assert!(!facts.keys.global.unique_on(&[0]));
        assert!(!facts.keys.local.unique_on(&[0]));
        assert!(Required::partition(part.clone(), 4, false).satisfied_by(&moved, &facts));
        assert!(matches!(
            Required::partition(part, 1, false).enforce(scan.clone()),
            PhysicalPlan::Scan { .. }
        ));
    }
    let aggregate = PhysicalPlan::HashAgg {
        input: Box::new(scan),
        group_exprs: vec![col("key")],
        aggr_exprs: vec![],
        default_groups: vec![],
        default_key_positions: vec![],
        schema,
        mode: HashAggMode::Partial,
    };
    let facts = Delivered::of(&aggregate, &logical, &Required::ordered(&[], 1));
    assert!(!facts.keys.global.unique_on(&[0]) && !facts.keys.local.unique_on(&[0]));
}

#[test]
fn runtime_filter_proof_requires_typed_aliases_and_every_project_expression_to_be_total() {
    let schema = Schema::new(vec![
        Field::new("raw", DataType::Int64, true),
        Field::new("text", DataType::Utf8, true),
    ]);
    let spec = TableScanSpec::new("t", schema);
    let logical = LogicalPlan::TableScan(spec.clone());
    let scan = PhysicalPlan::Scan { spec };
    let project = |other, ty| PhysicalPlan::Project {
        input: Box::new(scan.clone()),
        exprs: vec![col("raw").alias("renamed"), other],
        schema: Schema::new(vec![
            Field::new("renamed", ty, true),
            Field::new("v", DataType::Int64, true),
        ]),
    };
    let null = goose_ir::lit(ScalarValue::Null(DataType::Int64));
    let pure = project(null.clone(), DataType::Int64);
    let mut goal = Required::hash_subset(&[col("renamed")], 1);
    goal.keys.lineage = Delivered::of(&pure, &logical, &goal).keys.lineage;
    assert_eq!(goal.keys.lineage.len(), 1);
    assert!(goal.satisfied_by(&pure, &Delivered::of(&pure, &logical, &goal)));
    for blocked in [
        project(
            goose_ir::cast(col("text"), DataType::Int64),
            DataType::Int64,
        ),
        project(null, DataType::Int32),
        PhysicalPlan::Limit {
            input: Box::new(pure.clone()),
            skip: 0,
            fetch: Some(1),
        },
    ] {
        assert!(!goal.satisfied_by(&blocked, &Delivered::of(&blocked, &logical, &goal)));
    }
}
#[test]
fn memo_does_not_copy_large_inline_values_or_deep_trees() {
    let mut query = LogicalPlan::Values {
        schema: Schema::new(vec![Field::new("v", DataType::Utf8, true)]),
        rows: vec![vec![ScalarValue::Utf8("x".repeat(65536))]],
    };
    assert!(!cacheable_group(&query));
    if let LogicalPlan::Values { rows, .. } = &mut query {
        rows.clear();
    }
    assert!(cacheable_group(&query));
    for _ in 0..128 {
        query = LogicalPlan::Limit {
            input: Box::new(query),
            skip: 0,
            fetch: None,
        };
    }
    assert!(!cacheable_group(&query));
}

#[test]
fn compatible_memo_winners_are_scoped_and_exchange_invalidates_order() {
    let catalog = HashMap::new();
    let mut memo = size::PlanSizer::new(&catalog);
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let query = LogicalPlan::CteRef {
        id: 7,
        schema: schema.clone(),
    };
    let input = PhysicalPlan::CteRef {
        id: 7,
        schema,
        partitioning: None,
    };
    let sort = SortExpr::new(col("k"), true, false);
    let mut exact = Required::hash_subset(&[col("k")], 3);
    exact.order = vec![sort.clone()];
    let result = exact.enforce(input.require_order(std::slice::from_ref(&sort)));
    assert!(
        matches!(&result,PhysicalPlan::Sort{input,..} if matches!(input.as_ref(),PhysicalPlan::Exchange{..}))
    );
    memo.search.remember(&query, exact, &result);
    let mut local = Required::ordered(&[sort], 3);
    local.partition = None;
    assert!(memo.search.cached(&query, &local).is_some());
    assert!(
        memo.search
            .cached(&query, &Required::hash_subset(&[col("k")], 4))
            .is_none()
    );
    assert!(
        memo.search
            .cached(
                &query,
                &Required::ordered(&[SortExpr::new(col("k"), true, true)], 3)
            )
            .is_none()
    );
    memo.in_cte_scope(
        &[goose_ir::CteDef {
            materialized: false,
            id: 7,
            plan: query.clone(),
        }],
        |inside| assert!(inside.search.cached(&query, &local).is_none()),
    );
    assert!(memo.search.cached(&query, &local).is_some());
}

fn require(input: P, part: Partitioning, allow_subset: bool) -> P {
    Required::partition(part, 4, allow_subset).enforce(input)
}
fn align_join(l: P, r: P, lk: Vec<Expr>, rk: Vec<Expr>, n: usize) -> (P, P) {
    let on = lk.into_iter().zip(rk).collect::<Vec<_>>();
    JoinAlignment::new(&l, &r, &on, n, 1, 1).apply(l, r)
}
fn rows(a: &str, b: &str, t: DataType) -> P {
    P::Values {
        schema: Schema::new(vec![
            Field::new(a, t, true),
            Field::new(b, DataType::Int64, true),
        ]),
        rows: vec![],
    }
}
fn hash(p: P, keys: &[&str]) -> P {
    exchange(
        p,
        Partitioning::Hash(keys.iter().map(|n| col(*n)).collect(), 4),
    )
}
fn shuffles(p: &P) -> usize {
    p.display_tree().matches("ShuffleExchangeExec").count()
}
#[test]
fn ordered_typed_join_subset_preserves_only_the_owner_side() {
    let l = hash(rows("a", "b", DataType::Int64), &["b"]);
    let r = hash(rows("x", "y", DataType::Int64), &["x"]);
    let (l, r) = align_join(l, r, vec![col("a"), col("b")], vec![col("x"), col("y")], 4);
    assert_eq!((shuffles(&l), shuffles(&r)), (1, 2));
    let hash_keys = |n: &str| Distribution::Hash(vec![vec![(col(n), DataType::Int64)]], 4);
    assert_eq!(delivered_distribution(&r), hash_keys("y"));
    let (l, r) = align_join(l, r, vec![col("b")], vec![col("y")], 4);
    assert_eq!((shuffles(&l), shuffles(&r)), (1, 2));
    let schema = l.schema().merge(&r.schema());
    for (kind, expected) in [
        (
            JoinType::Inner,
            Distribution::Hash(
                vec![vec![
                    (col("b"), DataType::Int64),
                    (col("y"), DataType::Int64),
                ]],
                4,
            ),
        ),
        (JoinType::Left, hash_keys("b")),
        (JoinType::Right, hash_keys("y")),
        (JoinType::Full, Distribution::Any),
    ] {
        let j = P::HashJoin {
            build_side: Default::default(),
            left: Box::new(l.clone()),
            right: Box::new(r.clone()),
            on: vec![(col("b"), col("y"))],
            join_type: kind,
            filter: None,
            null_equals_null: Vec::new(),
            output_projection: None,
            schema: schema.clone(),
        };
        assert_eq!(delivered_distribution(&j), expected);
        let reduced = P::HashAgg {
            schema: schema.clone(),
            input: Box::new(j),
            group_exprs: schema.fields.iter().map(|f| col(&f.name)).collect(),
            aggr_exprs: vec![],
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Partial,
        };
        assert_eq!(delivered_distribution(&reduced), expected);
    }
    let (l, r) = align_join(
        hash(rows("a", "b", DataType::Int32), &["a"]),
        hash(rows("x", "y", DataType::Int64), &["x"]),
        vec![col("a")],
        vec![col("x")],
        4,
    );
    assert_eq!((shuffles(&l), shuffles(&r)), (2, 2));
}
#[test]
fn grouping_defaults_require_exact_keys_while_local_ctes_and_aliases_preserve_hash() {
    let cte_plan = hash(rows("a", "b", DataType::Int64), &["b"]);
    let p = P::CteRef {
        id: 7,
        schema: cte_plan.schema(),
        partitioning: hash_partitioning(&cte_plan),
    };
    let q = P::Project {
        input: Box::new(p),
        exprs: vec![col("a"), col("b").alias("z")],
        schema: rows("a", "z", DataType::Int64).schema(),
    };
    let part = Partitioning::Hash(vec![col("a"), col("z")], 4);
    assert_eq!(shuffles(&require(q.clone(), part.clone(), true)), 0);
    assert_eq!(shuffles(&require(q.clone(), part.clone(), false)), 1);
    let mut cast = q.clone();
    if let P::Project { exprs, .. } = &mut cast {
        exprs[1] = goose_ir::cast(col("b"), DataType::Int64)
    }
    assert_eq!(delivered_distribution(&cast), Distribution::Any);
    let (l, r) = align_join(q.clone(), q, vec![col("z")], vec![col("z")], 4);
    assert_eq!((shuffles(&l), shuffles(&r)), (0, 0));
    let single = require(l, Partitioning::Single, false);
    assert_eq!(
        shuffles(&require(single.clone(), Partitioning::Single, false)),
        1
    );
    assert_eq!(
        delivered_distribution(&P::CteRef {
            id: 8,
            schema: single.schema(),
            partitioning: hash_partitioning(&single),
        }),
        Distribution::Any
    );
}
#[test]
fn positional_set_requires_the_same_ordered_keys_on_every_branch() {
    let a = hash(rows("a", "b", DataType::Int64), &["b"]);
    let b = hash(rows("x", "y", DataType::Int64), &["x"]);
    let u = |inputs: Vec<P>| P::Union {
        inputs,
        schema: rows("c", "d", DataType::Int64).schema(),
    };
    assert_eq!(
        delivered_distribution(&u(vec![a.clone(), b.clone()])),
        Distribution::Any
    );
    let aligned = align_set(vec![a, b], 4);
    assert_eq!((shuffles(&aligned[0]), shuffles(&aligned[1])), (1, 2));
    assert_eq!(
        delivered_distribution(&u(aligned)),
        Distribution::Hash(vec![vec![(col("d"), DataType::Int64)]], 4)
    );
}
#[test]
fn projected_join_maps_owner_hash_by_position_including_duplicate_names() {
    let ls = rows("x", "x", DataType::Int64).schema().with_global_ids();
    let rs = rows("b", "c", DataType::Int64).schema().with_global_ids();
    let hashed = |schema: &Schema| {
        exchange(
            P::Values {
                schema: schema.clone(),
                rows: vec![],
            },
            Partitioning::Hash(vec![col_ref(schema.field(1))], 4),
        )
    };
    let join = |kind, l: &[usize], r: &[usize]| P::HashJoin {
        build_side: Default::default(),
        left: Box::new(hashed(&ls)),
        right: Box::new(hashed(&rs)),
        join_type: kind,
        on: vec![(col_ref(ls.field(1)), col_ref(rs.field(1)))],
        null_equals_null: vec![],
        filter: None,
        schema: Schema::new(
            l.iter()
                .map(|&i| ls.field(i).clone())
                .chain(r.iter().map(|&i| rs.field(i).clone()))
                .collect(),
        ),
        output_projection: Some((l.to_vec(), r.to_vec())),
    };
    let req = |input: P, f: &Field| {
        shuffles(&require(
            input,
            Partitioning::Hash(vec![col_ref(f)], 4),
            false,
        ))
    };
    let keep = join(JoinType::Left, &[1, 0], &[]);
    assert_eq!(req(keep.clone(), ls.field(1)), 2);
    assert_eq!(req(keep, ls.field(0)), 3);
    assert_eq!(
        delivered_distribution(&join(JoinType::Left, &[0], &[1])),
        Distribution::Any
    );
    let inner = join(JoinType::Inner, &[0], &[1]);
    assert_eq!(req(inner, rs.field(1)), 2);
    let right = join(JoinType::Right, &[0], &[1, 0]);
    assert_eq!(req(right.clone(), rs.field(1)), 2);
    assert_eq!(req(right, rs.field(0)), 3);
    assert_eq!(
        delivered_distribution(&join(JoinType::Right, &[0], &[0])),
        Distribution::Any
    );
    assert_eq!(
        delivered_distribution(&join(JoinType::Full, &[0, 1], &[0, 1])),
        Distribution::Any
    );
}

#[test]
fn rehash_elision_requires_matching_order_width_and_direct_projection() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int32, true),
        Field::new("v", DataType::Int32, true),
    ]);
    let source = PhysicalPlan::Values {
        schema: schema.clone(),
        rows: vec![],
    };
    let keys = vec![col("k"), col("v")];
    for (outer, width, projected, expected) in [
        (keys.clone(), 2, vec![col("k"), col("v")], 1),
        (keys.clone(), 3, vec![col("k"), col("v")], 2),
        (vec![col("v"), col("k")], 2, vec![col("k"), col("v")], 2),
        (vec![col("k")], 2, vec![col("k"), col("v")], 2),
        (keys.clone(), 2, vec![col("k"), goose_ir::lit(1)], 2),
    ] {
        let mut plan = exchange(
            P::Project {
                input: Box::new(exchange(
                    source.clone(),
                    Partitioning::Hash(keys.clone(), 2),
                )),
                exprs: projected,
                schema: schema.clone(),
            },
            Partitioning::Hash(outer, width),
        );
        collapse_hash_exchange(&mut plan);
        let mut n = 0;
        plan.visit(&mut |p| {
            n += usize::from(matches!(p, P::Exchange { .. }));
        });
        assert_eq!(n, expected);
    }
}
