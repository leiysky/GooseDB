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

use goose_ir::*;

use super::*;
use crate::test_utils::count_nodes;
use crate::test_utils::filter;
use crate::test_utils::join;
use crate::test_utils::project;
use crate::test_utils::scan;
use crate::OptimizerRule;

fn scalar(p: LogicalPlan, name: &str) -> LogicalPlan {
    let agg = count_star();
    let schema = Schema::new(vec![agg.to_field(&p.schema()).unwrap()]);
    project(
        LogicalPlan::Aggregate {
            input: Box::new(p),
            group_exprs: vec![],
            aggr_exprs: vec![agg.clone()],
            default_groups: vec![],
            schema,
        },
        vec![col(agg.output_name()).alias(name)],
    )
}
#[test]
fn existential_inequalities_preserve_composite_domains_and_observable_pairs() {
    let input = filter(scan("sales", &["k", "n", "v"]), is_not_null(col("v")));
    let side = |prefix: &str| {
        project(
            input.clone(),
            ["k", "n", "v"]
                .iter()
                .map(|n| col(*n).alias(format!("{prefix}{n}")))
                .collect(),
        )
    };
    for op in [BinaryOp::Lt, BinaryOp::Gt, BinaryOp::NotEq] {
        let pairs = join(
            side("l"),
            side("r"),
            JoinType::Inner,
            vec![(col("lk"), col("rk")), (col("ln"), col("rn"))],
            Some(binary(col("lv"), op, col("rv")).and(col("rn").gt(lit(1i64)))),
        );
        let distinct = |p| LogicalPlan::Distinct { input: Box::new(p) };
        let rule = existential::ExistentialSelfJoin;
        let (keys, changed) = rule
            .optimize(distinct(project(pairs.clone(), vec![col("rk"), col("ln")])))
            .unwrap();
        assert!(changed);
        assert_eq!(
            count_nodes(&keys, |n| matches!(n, LogicalPlan::Join { .. })),
            0
        );
        for expr in [
            is_not_null(col("lk")),
            is_not_null(col("ln")),
            col("ln").gt(lit(1i64)),
        ] {
            assert!(keys.any_expr(&mut |e| e == &expr));
        }
        let (direct, changed) = rule.optimize(distinct(pairs.clone())).unwrap();
        assert!(changed && matches!(direct, LogicalPlan::Join { .. }));
        assert_eq!(
            count_nodes(&direct, |n| matches!(n, LogicalPlan::Distinct { .. })),
            2
        );
        let membership = join(
            scan("probes", &["p"]),
            pairs.clone(),
            JoinType::LeftSemi,
            vec![(col("p"), col("rn"))],
            None,
        );
        let (rewritten, changed) = rule.optimize(membership).unwrap();
        assert!(changed);
        assert_eq!(
            count_nodes(&rewritten, |n| matches!(n, LogicalPlan::Aggregate { .. })),
            1
        );
        assert!(!rule.optimize(pairs).unwrap().1);
    }
}
#[test]
fn aggregate_fusion_collects_bushy_joined_sources_across_other_leaves() {
    let source = join(
        scan("facts", &["f"]),
        scan("dimensions", &["d"]),
        JoinType::Inner,
        vec![(col("f"), col("d"))],
        None,
    );
    let a = scalar(
        filter(source.clone(), unary(UnaryOp::Not, col("f").lt(lit(7i64)))),
        "a",
    );
    let b = scalar(filter(source, col("d").lt(lit(3i64))), "b");
    let cross = |l, r| join(l, r, JoinType::Cross, vec![], None);
    let tree = cross(
        cross(a, scan("middle", &["z"])),
        cross(scan("more", &["w"]), b),
    );
    let original = tree.schema();
    let (result, changed) = fuse_aggregates::MergeSameTableAggregates
        .optimize(tree)
        .unwrap();
    assert!(changed);
    assert_eq!(original, result.schema());
    assert_eq!(
        count_nodes(
            &result,
            |p| matches!(p,LogicalPlan::TableScan(s) if s.table_name=="facts")
        ),
        1
    );
    assert_eq!(
        count_nodes(&result, |p| matches!(p, LogicalPlan::Aggregate { .. })),
        1
    );
}
#[test]
fn aggregate_fusion_factors_common_conjuncts_and_preserves_partial_overlap() {
    let source = join(
        scan("facts", &["f", "s"]),
        scan("dimensions", &["d", "h"]),
        JoinType::Cross,
        vec![],
        None,
    );
    let shared_join = col("f").eq(col("d"));
    let partial_flag = col("s").eq(lit(1i64));
    let a = scalar(
        filter(
            source.clone(),
            shared_join
                .clone()
                .and(partial_flag.clone())
                .and(col("h").eq(lit(8i64))),
        ),
        "a",
    );
    let b = scalar(
        filter(
            source.clone(),
            shared_join
                .clone()
                .and(partial_flag)
                .and(col("h").eq(lit(9i64))),
        ),
        "b",
    );
    let c = scalar(
        filter(source, shared_join.clone().and(col("h").eq(lit(10i64)))),
        "c",
    );
    let cross = |l, r| join(l, r, JoinType::Cross, vec![], None);
    let tree = cross(cross(a, b), c);
    let (result, changed) = fuse_aggregates::MergeSameTableAggregates
        .optimize(tree)
        .unwrap();
    assert!(changed);
    assert_eq!(
        count_nodes(
            &result,
            |p| matches!(p, LogicalPlan::TableScan(s) if s.table_name == "facts")
        ),
        1
    );
    // Find the outer Filter above the fused CrossJoin source: it must contain the shared join
    // equality at top level (not buried in an OR), and must NOT lift `s = 1` (absent from branch
    // c).
    let mut filter_preds = Vec::new();
    let _ = goose_ir::transform_plan_down_infallible(result.clone(), &mut |p| {
        if let LogicalPlan::Filter { predicate, .. } = &p {
            filter_preds.push(predicate.clone());
        }
        goose_ir::Transformed::no(p)
    });
    assert_eq!(filter_preds.len(), 1);
    let top_conjuncts = goose_ir::split_conjunction(filter_preds[0].clone());
    let partial_flag_str = format!("{}", col("s").eq(lit(1i64)));
    assert_eq!(
        top_conjuncts.len(),
        2,
        "expected [shared_join, OR(residuals)]: {top_conjuncts:?}"
    );
    assert!(
        top_conjuncts
            .iter()
            .any(|e| format!("{e}") == format!("{shared_join}")),
        "expected shared join equality at top level: {top_conjuncts:?}"
    );
    assert!(
        !top_conjuncts
            .iter()
            .any(|e| format!("{e}") == partial_flag_str),
        "partial-overlap conjunct `s = 1` must stay inside branch residuals: {top_conjuncts:?}"
    );
    assert!(
        top_conjuncts.iter().any(|e| matches!(
            e,
            Expr::BinaryExpr {
                op: goose_ir::BinaryOp::Or,
                ..
            }
        )),
        "expected disjunction of branch residuals at top level: {top_conjuncts:?}"
    );

    // Full optimizer pass: constant-foldable arithmetic (4 + 2) in a shared predicate must fold
    // before MergeSameTableAggregates so the 2 branches fuse into 1 scan + 1 HashJoin.
    let arith_pred = |hour: i64| {
        col("f")
            .eq(col("d"))
            .and(col("s").lte(lit(4i64) + lit(2i64)))
            .and(col("h").eq(lit(hour)))
    };
    let s2 = join(
        scan("facts", &["f", "s"]),
        scan("dimensions", &["d", "h"]),
        JoinType::Cross,
        vec![],
        None,
    );
    let tree2 = cross(
        scalar(filter(s2.clone(), arith_pred(8)), "x"),
        scalar(filter(s2, arith_pred(9)), "y"),
    );
    let optimized = crate::Optimizer::new().optimize(tree2).unwrap();
    assert_eq!(
        count_nodes(
            &optimized,
            |p| matches!(p, LogicalPlan::TableScan(s) if s.table_name == "facts")
        ),
        1,
        "constant-folded predicate should unlock aggregate fusion:\n{}",
        optimized.display_tree()
    );
    assert_eq!(
        count_nodes(&optimized, |p| matches!(
            p,
            LogicalPlan::Join {
                join_type: JoinType::Inner,
                on,
                ..
            } if !on.is_empty()
        )),
        1,
        "factored join equality should convert CrossJoin to Inner HashJoin:\n{}",
        optimized.display_tree()
    );
}
#[test]
fn shared_windows_and_sets_bind_self_join_columns_by_position() {
    let make = |l: &str, r: &str, wrong: bool| {
        let base = scan("items", &["id"]);
        let a = project(base.clone(), vec![col("id").alias(format!("{l}.id"))]);
        let b = project(base, vec![col("id").alias(format!("{r}.id"))]);
        let inner = join(
            a,
            b,
            JoinType::Inner,
            vec![(qualified_col(l, "id"), qualified_col(r, "id"))],
            Some(qualified_col(if wrong { r } else { l }, "id").gt(lit(0i64))),
        );
        let projection = project(inner, vec![qualified_col(l, "id").alias("k")]);
        let win = WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: vec![],
            order_by: vec![SortExpr::new(col("k"), true, false)],
            frame: None,
            filter: None,
            output_name: "rank".into(),
            data_type: DataType::Int64,
        };
        let schema =
            WindowExpr::stage_schema(std::slice::from_ref(&win), None, &projection.schema())
                .unwrap();
        let w = LogicalPlan::Window {
            input: Box::new(projection),
            window_exprs: vec![win],
            schema,
            partition_limit: None,
        };
        let schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let expanded = LogicalPlan::Expand {
            input: Box::new(w),
            projections: vec![vec![col("k")], vec![col("rank")]],
            schema: schema.clone(),
        };
        LogicalPlan::Distinct {
            input: Box::new(LogicalPlan::Union {
                inputs: vec![expanded.clone(), expanded],
                all: true,
                schema,
            }),
        }
    };
    let a = make("a", "b", false);
    let b = make("x", "y", false);
    let opposite = make("a", "b", true);
    assert_eq!(bindings::canonical(&a), bindings::canonical(&b));
    assert_ne!(bindings::canonical(&a), bindings::canonical(&opposite));
    let schema = a.schema();
    let (m, changed) = common_subplans::CommonSubplans
        .optimize(LogicalPlan::Union {
            inputs: vec![a, b],
            all: true,
            schema,
        })
        .unwrap();
    assert!(changed);
    let LogicalPlan::WithCtes { ctes, body } = &m else {
        panic!("with_ctes")
    };
    assert_eq!(ctes.len(), 1);
    let LogicalPlan::Union { inputs, .. } = body.as_ref() else {
        panic!("union")
    };
    assert!(
        matches!((&inputs[0],&inputs[1]),(LogicalPlan::CteRef{id:a,..},LogicalPlan::CteRef{id:b,..}) if *a == *b && *a == ctes[0].id)
    );
    assert!(bindings::slot(&col("id"), &scan("x", &["a.id", "b.id"]).schema()).is_none());
}
#[test]
fn anti_moves_through_computed_projection_to_owning_input_and_stabilizes() {
    let inner = join(
        scan("a", &["a"]),
        scan("d", &["d"]),
        JoinType::Inner,
        vec![(col("a"), col("d"))],
        None,
    );
    let p = project(
        inner,
        vec![col("a").alias("k"), col("d").gt(lit(1i64)).alias("flag")],
    );
    let tree = join(
        p,
        scan("b", &["b"]),
        JoinType::LeftAnti,
        vec![(col("k"), col("b"))],
        None,
    );
    let rule = join_reductions::JoinReductions;
    let (out, changed) = rule.optimize(tree).unwrap();
    assert!(changed);
    let LogicalPlan::Project { input, .. } = &out else {
        panic!("project")
    };
    assert!(
        matches!(input.as_ref(),LogicalPlan::Join{left,..} if matches!(left.as_ref(),LogicalPlan::Join{join_type:JoinType::LeftAnti,..}))
    );
    assert_eq!(rule.optimize(out.clone()).unwrap(), (out, false));
}
#[test]
fn right_outer_equivalence_propagates_only_from_preserved_side() {
    let l = filter(scan("a", &["a"]), col("a").gt(lit(9i64)));
    let r = filter(scan("b", &["b"]), is_not_null(col("b")));
    let tree = join(l, r, JoinType::Right, vec![(col("a"), col("b"))], None);
    let (out, changed) = EquivalencePropagation.optimize(tree).unwrap();
    assert!(changed);
    let LogicalPlan::Join { left, right, .. } = &out else {
        panic!("join")
    };
    assert!(left.any_expr(&mut |e| e == &is_not_null(col("a"))));
    assert!(!right.any_expr(&mut |e| e == &col("b").gt(lit(9i64))));
}
#[test]
fn shared_cte_filters_translate_alias_project_and_stacked_restrictions() {
    let cte_plan = scan("t", &["v"]);
    let cte_ref = LogicalPlan::CteRef {
        id: 7,
        schema: cte_plan.schema(),
    };
    let consumer = |n| {
        let p = LogicalPlan::SubqueryAlias {
            input: Box::new(cte_ref.clone()),
            alias: "q".into(),
            schema: cte_ref.schema(),
        };
        let p = project(p, vec![qualified_col("q", "v").alias("renamed")]);
        filter(
            filter(p, col("renamed").lt(lit(9i64))),
            unary(UnaryOp::Not, col("renamed").eq(lit(n))),
        )
    };
    let a = consumer(1i64);
    let schema = a.schema();
    let root = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized: false,
            id: 7,
            plan: cte_plan,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![a, consumer(2i64)],
            all: true,
            schema,
        }),
    };
    let (next, changed) = cte::SharedCteFilters.optimize(root).unwrap();
    assert!(changed);
    let LogicalPlan::WithCtes { ctes, .. } = &next else {
        panic!("with_ctes")
    };
    assert_eq!(ctes.len(), 1);
    fn scan_pred(p: &LogicalPlan) -> bool {
        match p {
            LogicalPlan::TableScan(s) => {
                s.filters.contains(&col("v").lt(lit(9i64)))
                    && s.filters
                        .iter()
                        .any(|p| p.to_string().contains("NOT") && p.to_string().contains("v"))
            }
            _ => p.children().into_iter().any(scan_pred),
        }
    }
    assert!(scan_pred(&ctes[0].plan), "{}", ctes[0].plan);
}
#[test]
fn bounded_multiwindow_accepts_rank_aliases_and_rejects_future_frames() {
    let base = scan("t", &["k"]);
    let w = WindowExpr {
        func: WindowFunc::Sum,
        args: vec![col("k")],
        partition_by: vec![],
        order_by: vec![SortExpr::new(col("k"), true, true)],
        frame: None,
        filter: None,
        output_name: "s".into(),
        data_type: DataType::Int64,
    };
    for future in [true, false] {
        let mut sum = w.clone();
        if future {
            sum.frame = Some(WindowFrame {
                units: WindowFrameUnits::Rows,
                start: WindowFrameBound::CurrentRow,
                end: WindowFrameBound::Following(1),
            });
        }
        let windows = vec![
            sum,
            WindowExpr {
                func: WindowFunc::DenseRank,
                args: vec![],
                output_name: "r".into(),
                ..w.clone()
            },
        ];
        let schema = WindowExpr::stage_schema(&windows, None, &base.schema()).unwrap();
        let window = LogicalPlan::Window {
            input: Box::new(base.clone()),
            window_exprs: windows,
            partition_limit: None,
            schema,
        };
        let wrap = |input: LogicalPlan, alias: &str| LogicalPlan::SubqueryAlias {
            schema: input.schema(),
            input: Box::new(input),
            alias: alias.into(),
        };
        let p = wrap(
            project(
                wrap(window, "inner"),
                vec![col("r").alias("alias"), col("s")],
            ),
            "outer",
        );
        for predicate in [
            Expr::Between {
                expr: Box::new(col("alias")),
                low: Box::new(lit(1i64)),
                high: Box::new(lit(3i64)),
                negated: false,
            },
            Expr::InList {
                expr: Box::new(col("alias")),
                list: vec![lit(3i64), lit(1i64)],
                negated: false,
            },
        ] {
            let (out, changed) = WindowTopNPushdown
                .optimize(filter(p.clone(), predicate))
                .unwrap();
            assert_eq!(changed, !future);
            assert_eq!(
                count_nodes(&out, |p| matches!(
                    p,
                    LogicalPlan::Window {
                        partition_limit: Some(3),
                        ..
                    }
                )),
                usize::from(!future)
            );
        }
    }
}

#[test]
fn deterministic_truncation_can_be_shared_without_merging_tied_payloads() {
    let base = scan("history", &["day", "value"]);
    let top = |names: &[&str]| LogicalPlan::TopN {
        input: Box::new(base.clone()),
        exprs: names
            .iter()
            .map(|n| SortExpr::new(col(*n), true, false))
            .collect(),
        fetch: 2,
    };
    assert!(bindings::canonical(&top(&["day"])).is_none());
    assert!(bindings::canonical(&top(&["day", "value"])).is_some());
}

#[test]
fn sparse_unfiltered_anti_build_allows_the_selective_inner_join_first() {
    let rows = |name: &str, n: i64| LogicalPlan::Values {
        schema: Schema::new(vec![Field::new(name, DataType::Int64, false)]),
        rows: (0..n).map(|i| vec![ScalarValue::Int64(i)]).collect(),
    };
    let member = join(
        rows("probe", 128),
        rows("excluded", 8),
        JoinType::LeftAnti,
        vec![(col("probe"), col("excluded"))],
        None,
    );
    let tree = join(
        member,
        rows("allowed", 3),
        JoinType::Inner,
        vec![(col("probe"), col("allowed"))],
        None,
    );
    let rule = join_reductions::JoinReductions;
    let (next, changed) = rule.optimize(tree).unwrap();
    assert!(changed);
    let LogicalPlan::Project { input, .. } = &next else {
        panic!("restore original output")
    };
    assert!(
        matches!(input.as_ref(),LogicalPlan::Join{left,join_type:JoinType::LeftAnti,..} if matches!(left.as_ref(),LogicalPlan::Join{join_type:JoinType::Inner,..}))
    );
    assert_eq!(rule.optimize(next.clone()).unwrap(), (next, false));
}

#[test]
fn speculative_masks_only_evaluate_total_arithmetic() {
    let schema = Schema::new(vec![
        Field::new("i", DataType::Int64, false),
        Field::new("f", DataType::Float64, false),
        Field::new("d", DataType::Decimal(12, 2), true),
    ]);
    for (name, expected) in [("i", false), ("f", true), ("d", true)] {
        let addition = binary(col(name), BinaryOp::Add, col(name));
        assert_eq!(bindings::total(&addition, &schema), expected);
    }
    assert!(bindings::total(
        &goose_ir::cast(col("i"), DataType::Int64),
        &schema
    ));
    assert!(!bindings::total(
        &goose_ir::cast(col("i"), DataType::Int8),
        &schema
    ));
    let outer = Expr::OuterColumn {
        id: goose_ir::ColumnId(1),
        qualifier: None,
        name: "i".into(),
        data_type: DataType::Int64,
        nullable: true,
        depth: 1,
    };
    let correlated = binary(
        outer,
        BinaryOp::Eq,
        Expr::Literal(ScalarValue::Null(DataType::Null)),
    );
    assert!(correlated.is_infallible());
    assert!(!bindings::total(&correlated, &schema));
    let narrowed = Expr::BinaryExpr {
        left: Box::new(col("d")),
        op: BinaryOp::Mul,
        right: Box::new(col("d")),
        data_type: DataType::Decimal(6, 1),
    };
    assert!(!bindings::total(&narrowed, &schema));
    assert!(!bindings::total(
        &binary(col("f"), BinaryOp::Div, col("f")),
        &schema
    ));
}

#[test]
fn inner_below_left_preserves_fields_and_rebinds_only_preserved_columns() {
    let a = scan("a", &["a.k", "a.v"]);
    let b = scan("b", &["b.k"]);
    let c = scan("c", &["c.k"]);
    let ab = join(
        a,
        b,
        JoinType::Left,
        vec![(col("a.k"), col("b.k"))],
        Some(col("a.v").gt(col("b.k"))),
    );
    let make = |key, filter| {
        join(
            ab.clone(),
            c.clone(),
            JoinType::Inner,
            vec![(key, qualified_col("c", "k"))],
            filter,
        )
    };
    let orig = make(qualified_col("a", "k"), Some(col("a.v").lt(col("c.k"))));
    let out = super::outer::rewrite(orig.clone());
    assert!(out.transformed);
    assert_eq!(out.data.schema(), orig.schema());
    let LogicalPlan::Project { input, exprs, .. } = &out.data else {
        panic!()
    };
    assert_eq!(*exprs, vec![col("a.k"), col("a.v"), col("b.k"), col("c.k")]);
    let LogicalPlan::Join {
        join_type: JoinType::Left,
        left,
        filter,
        ..
    } = input.as_ref()
    else {
        panic!()
    };
    assert_eq!(*filter, Some(col("a.v").gt(col("b.k"))));
    assert!(
        matches!(left.as_ref(),LogicalPlan::Join{join_type:JoinType::Inner,ref on,..} if on == &[(col("a.k"),col("c.k"))])
    );
    // Strengthening may independently make a null-rejecting join inner. Neither
    // the B-dependent key nor residual can be pushed through the outer join.
    for plan in [
        make(col("b.k"), None),
        make(col("a.k"), Some(col("b.k").gt(lit(0i64)))),
        join(
            ab,
            scan("dup", &["a.v"]),
            JoinType::Inner,
            vec![(col("a.k"), col("a.v"))],
            None,
        ),
    ] {
        assert!(!matches!(
            super::outer::rewrite(plan).data,
            LogicalPlan::Project { .. }
        ));
    }
}

#[test]
fn variant_equality_propagates_filters_and_preserves_projected_columns() {
    let table = |name: &str| {
        LogicalPlan::TableScan(TableScanSpec::new(
            name,
            Schema::new(vec![Field::new(name, DataType::Variant, false)]),
        ))
    };
    let one = lit(ScalarValue::Variant(VariantValue::decimal128(10, 1)));
    let input = join(
        filter(table("a"), col("a").eq(one.clone())),
        table("b"),
        JoinType::Inner,
        vec![(col("a"), col("b"))],
        None,
    );
    let (out, _) = EquivalencePropagation
        .optimize(project(input, vec![col("a"), col("b")]))
        .unwrap();
    let LogicalPlan::Project { input, exprs, .. } = &out else {
        panic!("expected projection")
    };
    assert!(exprs.iter().all(|e| matches!(e, Expr::Column { .. })));
    assert!(input.any_expr(&mut |e| matches!(e, Expr::BinaryExpr { left, op: BinaryOp::Eq, right, .. } if matches!(&**left, Expr::Column { name, .. } if name == "b") && **right == one)));
}

#[test]
fn unused_outer_join_requires_proof_on_every_fanout_path() {
    let distinct = |input| LogicalPlan::Distinct {
        input: Box::new(input),
    };
    for one_build in [true, false] {
        let build = scan("c", &["c"]);
        let inner = join(
            distinct(scan("b", &["b"])),
            if one_build { distinct(build) } else { build },
            JoinType::Inner,
            vec![(col("b"), col("c"))],
            None,
        );
        for output_key in ["b", "c"] {
            let outer = join(
                scan("a", &["a"]),
                inner.clone(),
                JoinType::Left,
                vec![(col("a"), col(output_key))],
                None,
            );
            let query = project(outer, vec![col("a")]);
            let (plan, _) = projection_pruning::ProjectionPruning
                .optimize(query)
                .unwrap();
            assert_eq!(
                count_nodes(&plan, |p| matches!(p, LogicalPlan::Join { .. })),
                if one_build { 0 } else { 2 },
                "{plan}"
            );
        }
    }
}
