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

use goose_ir::col;

use super::*;

#[test]
fn extreme_fanout_requires_two_observed_nonempty_domains_and_range_overlap() {
    use goose_ir::stats::Provenance;
    let rel = CardinalityEstimate {
        est_rows: 100_000.,
        base_rows: 100_000.,
    };
    let exact = Estimate::Exact {
        value: 25,
        source: Provenance::NativeCatalog,
    };
    let sketch = Estimate::Sketch {
        point: 25,
        interval: None,
        source: Provenance::IcebergTheta { snapshot: 7 },
    };
    let model = Estimate::Point {
        value: 25,
        source: Provenance::Unspecified,
    };
    let factor = |a, b, overlap| single_key_factor(rel, rel, a, b, || overlap).unwrap().0;
    assert_eq!(factor(exact, sketch, true), 4_000.);
    assert_eq!(factor(exact, sketch, false), 1_000.);
    assert_eq!(factor(model, sketch, true), 1_000.);
    let empty = Estimate::Exact {
        value: 0,
        source: Provenance::NativeCatalog,
    };
    assert_eq!(factor(empty, sketch, true), 1_000.);
}

fn chain(count: usize) -> Vec<EquiEdge> {
    (1..count)
        .map(|i| EquiEdge {
            left_leaf: i - 1,
            right_leaf: i,
            left_expr: col(format!("k{}", i - 1)),
            right_expr: col(format!("k{i}")),
        })
        .collect()
}

#[test]
fn uncertain_pair_fanout_needs_a_second_key_at_both_ends_of_a_cycle() {
    let leaf = CardinalityEstimate {
        base_rows: 1000.,
        est_rows: 1000.,
    };
    let domain = Some(Estimate::Upper {
        limit: 10,
        source: Provenance::NativeCatalog,
    });
    let estimate = uncertain_join(leaf, leaf, 10., [domain; 2], [None; 2]).unwrap();
    let pair = EquiEdge {
        left_leaf: 0,
        right_leaf: 1,
        left_expr: col("sold_item"),
        right_expr: col("stock_item"),
    };
    for (from_sales, from_stock, independent) in [
        (col("sold_day"), col("stock_day"), true),
        (
            Expr::IsNotNull(Box::new(col("sold_day"))),
            col("stock_day"),
            true,
        ),
        (col("sold_item"), col("stock_item"), false),
        (col("sold_item"), col("stock_day"), false),
        (
            Expr::IsNotNull(Box::new(col("sold_item"))),
            col("stock_day"),
            false,
        ),
        (
            col("sold_day"),
            Expr::IsNull(Box::new(col("stock_item"))),
            false,
        ),
    ] {
        let edges = [
            pair.clone(),
            EquiEdge {
                left_leaf: 0,
                right_leaf: 2,
                left_expr: from_sales,
                right_expr: col("d1"),
            },
            EquiEdge {
                left_leaf: 2,
                right_leaf: 1,
                left_expr: col("d2"),
                right_expr: from_stock,
            },
        ];
        let pricing = PairPricing {
            factors: vec![],
            risks: vec![PairRisk {
                pair: 3,
                input_base: leaf.base_rows,
                estimate,
                cycle_edge: Some(FanoutEdge {
                    left_leaf: 0,
                    right_leaf: 1,
                    fanout_key_cols: bare_column_key(&pair.left_expr)
                        .zip(bare_column_key(&pair.right_expr)),
                }),
            }],
        };
        let (_, rows, _) = price_subsets(&[leaf; 3], &edges, &pricing, None);
        assert_eq!(rows[3], estimate.risk);
        let point = 1000. * crate::cardinality::extra_key_selectivity(1);
        let expected = if independent {
            point
        } else {
            price_join_uncertainty(point, std::iter::once(estimate))
        };
        assert_eq!(rows[7], expected);
    }
}

#[test]
fn an_independent_cycle_anchors_an_adjacent_risk_to_its_own_inputs() {
    let leaf = |rows| CardinalityEstimate {
        base_rows: rows,
        est_rows: rows,
    };
    let estimates = [leaf(1000.), leaf(2000.), leaf(100.)];
    let domain = Some(Estimate::Upper {
        limit: 10,
        source: Provenance::NativeCatalog,
    });
    let stock_sales =
        uncertain_join(estimates[0], estimates[1], 10., [domain; 2], [None; 2]).unwrap();
    let sales_date =
        uncertain_join(estimates[0], estimates[2], 100., [None; 2], [None; 2]).unwrap();
    let edge = |i, j, a, b| EquiEdge {
        left_leaf: i,
        right_leaf: j,
        left_expr: col(a),
        right_expr: col(b),
    };
    let edges = [
        edge(0, 1, "sold_item", "stock_item"),
        edge(0, 2, "sold_day", "date1"),
        edge(1, 2, "stock_day", "date2"),
    ];
    let pricing = PairPricing {
        factors: vec![],
        risks: vec![
            PairRisk {
                pair: 3,
                input_base: 2000.,
                estimate: stock_sales,
                cycle_edge: Some(FanoutEdge {
                    left_leaf: 0,
                    right_leaf: 1,
                    fanout_key_cols: bare_column_key(&edges[0].left_expr)
                        .zip(bare_column_key(&edges[0].right_expr)),
                }),
            },
            PairRisk {
                pair: 5,
                input_base: 1000.,
                estimate: sales_date,
                cycle_edge: None,
            },
        ],
    };
    let (_, closed, _) = price_subsets(&estimates, &edges, &pricing, None);
    let (_, open, _) = price_subsets(&estimates, &edges[..2], &pricing, None);
    assert_eq!(closed[5], sales_date.risk);
    assert_eq!(closed[3], stock_sales.risk);
    let extra = crate::cardinality::extra_key_selectivity(1);
    assert_eq!(
        closed[7],
        (1000. * extra * (sales_date.risk / 1000.)).max(2000. * extra)
    );
    assert_eq!(
        open[7],
        price_join_uncertainty(2000., [stock_sales, sales_date].into_iter())
    );

    // A separate small dimension pair connected to the triangle by one
    // edge retains its usual uncertainty. Neither endpoint is constrained.
    let mut graph = edges.to_vec();
    graph.extend([edge(2, 3, "d3", "k3"), edge(3, 4, "k4", "k5")]);
    let extra_risk = uncertain_join(leaf(100.), leaf(100.), 2., [None; 2], [None; 2]).unwrap();
    let mut pricing = pricing;
    pricing.risks.push(PairRisk {
        pair: 24,
        input_base: 100.,
        estimate: extra_risk,
        cycle_edge: None,
    });
    let (_, rows, _) = price_subsets(
        &[
            estimates[0],
            estimates[1],
            estimates[2],
            leaf(100.),
            leaf(100.),
        ],
        &graph,
        &pricing,
        None,
    );
    assert_eq!(
        rows[31],
        price_join_uncertainty(2000. * extra, std::iter::once(extra_risk))
    );
}

#[test]
fn binary_joins_choose_the_smaller_build_without_join_output_statistics() {
    use goose_ir::stats::TableStatistics;

    use crate::test_utils::MockStats;
    use crate::test_utils::inner_join;
    use crate::test_utils::scan;

    struct InputsOnly(MockStats);
    impl StatisticsProvider for InputsOnly {
        fn table_stats(&self, name: &str) -> Option<TableStatistics> {
            self.0.table_stats(name)
        }
        fn column_distinct_count(&self, _: &str, _: &str) -> Option<u64> {
            panic!("join output size is common to both orientations");
        }
    }
    for (a, b, probe) in [(20, 3, "a"), (3, 20, "b"), (5, 5, "a")] {
        let stats = InputsOnly(MockStats::rows([("a", a), ("b", b)]));
        let plan = inner_join(
            scan("a", &["k1"]),
            scan("b", &["k2"]),
            vec![(goose_ir::col("k1"), goose_ir::col("k2"))],
        );
        let expected = plan.schema();
        let (plan, _) = JoinReorder::LOCAL.search(plan, Some(&stats), None).unwrap();
        assert_eq!(plan.schema(), expected);
        let join = match &plan {
            LogicalPlan::Project { input, .. } => input.as_ref(),
            plan => plan,
        };
        assert!(
            matches!(join, LogicalPlan::Join {left, ..} if matches!(left.as_ref(), LogicalPlan::TableScan(s) if s.table_name == probe))
        );
    }
}

#[test]
fn missing_key_multiplicity_plans() {
    use crate::test_utils::MockStats;
    use crate::test_utils::inner_join;
    use crate::test_utils::scan;
    let rows = [
        ("people", 1500000),
        ("purchases", 15000000),
        ("items", 60000000),
        ("vendors", 100000),
        ("zones", 25),
    ];
    let base = MockStats::rows(rows);
    let measured = MockStats::rows(rows)
        .with_ndvs([("people", "p_zone", 100000), ("vendors", "v_zone", 100000)]);
    for (label, stats, cycle) in [
        ("unknown", &base, true),
        ("measured", &measured, true),
        ("acyclic", &base, false),
    ] {
        let pair = |l, r| (col(l), col(r));
        let people = scan("people", &["person", "p_zone"]);
        let purchases = scan("purchases", &["buyer", "purchase"]);
        let items = scan("items", &["item_order", "item_vendor"]);
        let vendors = scan("vendors", &["vendor", "v_zone"]);
        let zones = scan("zones", &["zone"]);
        let lhs = inner_join(people, purchases, vec![pair("person", "buyer")]);
        let lhs = inner_join(lhs, items, vec![pair("purchase", "item_order")]);
        let mut on = vec![pair("p_zone", "v_zone")];
        if cycle {
            on.push(pair("item_vendor", "vendor"));
        }
        let lhs = inner_join(lhs, vendors, on);
        let plan = inner_join(lhs, zones, vec![pair("v_zone", "zone")]);
        let trace = std::cell::RefCell::new(JoinTrace::default());
        let plan = reorder(
            plan,
            Context {
                stats: Some(stats),
                pool: JoinReorder::LOCAL,
                admission: false,
                trace: Some(&trace),
            },
            &HashMap::new(),
            &HashMap::new(),
        )
        .unwrap()
        .data;
        // Mask 9 joins the people and vendors leaves on their shared zone.
        let trace = &trace.borrow().text;
        let risk = trace
            .lines()
            .any(|line| line.starts_with("join estimate ") && line.contains(" mask=9 "));
        assert_eq!(risk, label != "measured", "{trace}");
        insta::assert_snapshot!(format!("shared_key_{label}"), plan.display_tree());
    }
}

#[test]
fn binary_unmeasured_join_reports_point_risk_and_an_independent_bound() {
    use crate::test_utils::MockStats;
    use crate::test_utils::inner_join;
    use crate::test_utils::scan;
    let stats = MockStats::rows([("people", 25), ("vendors", 100)]);
    let plan = inner_join(
        scan("people", &["p_zone"]),
        scan("vendors", &["v_zone"]),
        vec![(col("p_zone"), col("v_zone"))],
    );
    let trace = std::cell::RefCell::new(JoinTrace::default());
    let plan = reorder(
        plan,
        Context {
            stats: Some(&stats),
            pool: JoinReorder::LOCAL,
            admission: false,
            trace: Some(&trace),
        },
        &HashMap::new(),
        &HashMap::new(),
    )
    .unwrap()
    .data;
    insta::assert_snapshot!(
        "binary_unmeasured",
        format!("{}\n{}", plan.display_tree(), trace.into_inner().text)
    );
}

#[test]
fn cte_literal_count_and_limit_bound_an_unmeasured_composite_join() {
    use goose_ir::CteDef;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;

    use crate::test_utils::inner_join;
    use crate::test_utils::scan;

    let schema = Schema::new(vec![
        Field::new("x", DataType::Int64, false),
        Field::new("y", DataType::Int64, false),
    ]);
    let values = LogicalPlan::Values {
        schema: schema.clone(),
        rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(2)]; 3],
    };
    let right = LogicalPlan::Limit {
        input: Box::new(scan("events", &["a", "b"])),
        skip: 0,
        fetch: Some(7),
    };
    let body = inner_join(
        LogicalPlan::CteRef { id: 1, schema },
        right,
        vec![(col("x"), col("a")), (col("y"), col("b"))],
    );
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized: false,
            id: 1,
            plan: values,
        }],
        body: Box::new(body),
    };
    let trace = std::cell::RefCell::new(JoinTrace::default());
    reorder(
        plan,
        Context {
            stats: None,
            pool: JoinReorder::LOCAL,
            admission: false,
            trace: Some(&trace),
        },
        &HashMap::new(),
        &HashMap::new(),
    )
    .unwrap();
    let text = trace.into_inner().text;
    let price = text
        .lines()
        .find(|line| line.starts_with("join estimate "))
        .unwrap();
    assert!(
        price.ends_with("upper=21 upper_source=bound:input-row-product"),
        "{text}"
    );
}

#[test]
fn snowflake_optimizes_both_build_and_probe_subtrees() {
    let fact = CardinalityEstimate {
        base_rows: 1_000_000.,
        est_rows: 1_000_000.,
    };
    let dim = CardinalityEstimate {
        base_rows: 10_000.,
        est_rows: 100.,
    };
    let est = [dim, fact, fact, dim];
    let (n, rows) = subset_estimates(&est, &chain(4));
    let JoinTree::Join(l, r) = best_connected_tree(&n, &rows).unwrap() else {
        panic!()
    };
    assert!(matches!((*l, *r), (JoinTree::Join(..), JoinTree::Join(..))));
    let (n, rows) = subset_estimates(&est, &chain(3));
    assert!(best_connected_tree(&n, &rows).is_none());
}

#[test]
fn connected_greedy_fallback_handles_more_than_one_machine_word() {
    let est = vec![
        CardinalityEstimate {
            base_rows: 10.,
            est_rows: 10.
        };
        70
    ];
    let tree = greedy_tree(&est, &chain(est.len()), None).unwrap();
    fn walk(tree: JoinTree, seen: &mut HashSet<usize>) {
        match tree {
            JoinTree::Leaf(i) => assert!(seen.insert(i)),
            JoinTree::Join(l, r) => {
                walk(*l, seen);
                walk(*r, seen);
            }
        }
    }
    let mut seen = HashSet::new();
    walk(tree, &mut seen);
    assert_eq!(seen.len(), est.len());
}

#[test]
fn reorders_three_way_join_through_trivial_using_projects_with_fk_ndv() {
    use goose_ir::DataType;
    use goose_ir::col_ref;
    use goose_ir::lit;

    use crate::test_utils::MockStats;
    use crate::test_utils::bound_field;
    use crate::test_utils::bound_scan;
    use crate::test_utils::inner_join;

    let stats = MockStats::rows([("fact", 1_000_000), ("dim_a", 50_000), ("dim_b", 50_000)])
        .with_ndvs([
            ("fact", "k", 1_000),
            ("dim_a", "k", 50_000),
            ("dim_b", "k", 50_000),
        ]);
    let key = || bound_field("k", DataType::Int64);
    let (fact_key, a_key, b_key, using_key) = (key(), key(), key(), key());
    let value = bound_field("v", DataType::Int64);
    let fact = bound_scan("fact", &[&fact_key], vec![]);
    let dim_a = bound_scan("dim_a", &[&a_key], vec![]);
    let dim_b = bound_scan(
        "dim_b",
        &[&b_key, &value],
        vec![col_ref(&value).eq(lit(42_i64))],
    );

    let j1 = inner_join(fact, dim_a, vec![(col_ref(&fact_key), col_ref(&a_key))]);
    let using_proj = LogicalPlan::Project {
        input: Box::new(j1),
        exprs: vec![col_ref(&fact_key).alias("k")],
        schema: Schema::new(vec![using_key.clone()]),
    };
    let j2 = inner_join(
        using_proj,
        dim_b,
        vec![(col_ref(&using_key), col_ref(&b_key))],
    );
    let (reordered, changed) = JoinReorder::LOCAL.search(j2, Some(&stats), None).unwrap();
    assert!(
        changed,
        "Expected 3-way JOIN through trivial USING Project to reorder"
    );
    // The lower join must consume the selective dimension. With equivalent
    // keys it may first reduce dim_a, before either dimension probes the fact.
    let mut nodes = vec![&reordered];
    let mut lower = None;
    while let Some(node) = nodes.pop() {
        if matches!(node, LogicalPlan::Join { .. }) {
            let tables = node.referenced_tables();
            if tables.len() == 2 {
                lower = Some(tables);
            }
        }
        nodes.extend(node.children());
    }
    assert!(
        lower.unwrap().iter().any(|name| name == "dim_b"),
        "Expected the selective dimension in the lower join:\n{}",
        reordered.display_tree()
    );
}

#[test]
fn cyclic_mn_join_keeps_cycle_closing_dimension_before_large_fact() {
    use goose_ir::DataType;
    use goose_ir::col_ref;
    use goose_ir::lit;

    use crate::test_utils::MockStats;
    use crate::test_utils::bound_field;
    use crate::test_utils::bound_scan;
    use crate::test_utils::inner_join;

    // Models a cyclic 4-way join:
    //   inv(399M) --(item_sk, M:N)--> sales(144M) --(sold_date_sk)--> d1(filtered 365/73k)
    //      \--(date_sk)---------------- d2(73k) --(week_seq, 7x fanout)--/
    // Distinct-value estimates keep both item and date in the inventory probe.
    let stats = MockStats::rows([
        ("inv", 399_330_000),
        ("sales", 144_000_000),
        ("d1", 73_049),
        ("d2", 73_049),
    ])
    .with_ndvs([
        ("inv", "inv_item_sk", 204_000),
        ("sales", "cs_item_sk", 204_000),
        ("inv", "inv_date_sk", 261),
        ("sales", "cs_sold_date_sk", 1_826),
        ("d1", "d_date_sk", 73_049),
        ("d2", "d_date_sk", 73_049),
        ("d1", "d_week_seq", 10_436),
        ("d2", "d_week_seq", 10_436),
    ]);
    let key = |name| bound_field(name, DataType::Int32);
    let [inv_item, inv_date, cs_item, cs_date] = [
        "inv_item_sk",
        "inv_date_sk",
        "cs_item_sk",
        "cs_sold_date_sk",
    ]
    .map(key);
    let [d1_sk, d1_wk, d1_yr] = ["d_date_sk", "d_week_seq", "d_year"].map(key);
    let [d2_sk, d2_wk] = ["d_date_sk", "d_week_seq"].map(key);

    let inv = bound_scan("inv", &[&inv_item, &inv_date], vec![]);
    let sales = bound_scan(
        "sales",
        &[&cs_item, &cs_date],
        vec![col_ref(&cs_item).gt(lit(0_i32))],
    );
    let d1 = bound_scan(
        "d1",
        &[&d1_sk, &d1_wk, &d1_yr],
        vec![col_ref(&d1_yr).eq(lit(1999_i32))],
    );
    let d2 = bound_scan("d2", &[&d2_sk, &d2_wk], vec![]);
    let j1 = inner_join(sales, d1, vec![(col_ref(&cs_date), col_ref(&d1_sk))]);
    let j2 = inner_join(j1, inv, vec![(col_ref(&cs_item), col_ref(&inv_item))]);
    let j3 = inner_join(
        j2,
        d2,
        vec![
            (col_ref(&d1_wk), col_ref(&d2_wk)),
            (col_ref(&inv_date), col_ref(&d2_sk)),
        ],
    );
    let (reordered, _) = JoinReorder::LOCAL.search(j3, Some(&stats), None).unwrap();
    let tree = reordered.display_tree();
    // Neither fact table may be joined on single-key M:N `inv_item_sk = cs_item_sk` alone:
    // the cycle-closing date dimension (`d2`) must join before `inv` and `sales` meet so the
    // outer join carries BOTH the item key and the date key.
    let root_join_line = tree
        .lines()
        .find(|l| l.trim_start().starts_with("Join (Inner):"))
        .expect("root inner join");
    assert!(
        root_join_line.contains("inv_item_sk") && root_join_line.contains("inv_date_sk"),
        "Expected inv to join with BOTH inv_item_sk and inv_date_sk at the top, got:\n{tree}"
    );
    assert!(
        !tree
            .lines()
            .any(|l| l.contains("on=[inv_item_sk = cs_item_sk]")
                || l.contains("on=[cs_item_sk = inv_item_sk]")),
        "Must never produce an unconstrained single-key M:N inv_item_sk = cs_item_sk join:\n{tree}"
    );
    insta::assert_snapshot!("cycle_closing_join", tree);
}

#[test]
fn reorders_inner_joins_across_intermediate_residual_filter() {
    use goose_ir::DataType;
    use goose_ir::lit;

    use crate::test_utils::MockStats;
    use crate::test_utils::bound_field;
    use crate::test_utils::bound_scan;
    use crate::test_utils::inner_join;

    let stats = MockStats::rows([
        ("store_sales", 14_400_000),
        ("customer_demographics", 1_920_800),
        ("date_dim", 73_049),
    ])
    .with_ndvs(vec![
        ("store_sales", "ss_sold_date_sk", 1_823),
        ("store_sales", "ss_cdemo_sk", 1_920_800),
        ("customer_demographics", "cd_demo_sk", 1_920_800),
        ("customer_demographics", "cd_marital_status", 5),
        ("date_dim", "d_date_sk", 73_049),
        ("date_dim", "d_year", 200),
    ]);
    let [ss_date, ss_cdemo, ss_price] = ["ss_sold_date_sk", "ss_cdemo_sk", "ss_sales_price"]
        .map(|n| bound_field(n, DataType::Int32));
    let [cd_sk, cd_status] =
        ["cd_demo_sk", "cd_marital_status"].map(|n| bound_field(n, DataType::Int32));
    let [d_sk, d_year] = ["d_date_sk", "d_year"].map(|n| bound_field(n, DataType::Int32));

    let ss = bound_scan(
        "store_sales",
        &[&ss_date, &ss_cdemo, &ss_price],
        vec![col_ref(&ss_price).gt(lit(50_i32))],
    );
    let cd = bound_scan(
        "customer_demographics",
        &[&cd_sk, &cd_status],
        vec![col_ref(&cd_status).eq(lit(1_i32))],
    );
    let dd = bound_scan(
        "date_dim",
        &[&d_sk, &d_year],
        vec![col_ref(&d_year).eq(lit(2001_i32))],
    );

    let residual = col_ref(&cd_status)
        .eq(lit(1_i32))
        .and(col_ref(&ss_price).lt(lit(150_i32)))
        .or(col_ref(&cd_status)
            .eq(lit(2_i32))
            .and(col_ref(&ss_price).gt(lit(100_i32))));
    let cd_ss = inner_join(cd, ss, vec![(col_ref(&cd_sk), col_ref(&ss_cdemo))]);
    let filtered_cd_ss = LogicalPlan::Filter {
        input: Box::new(cd_ss),
        predicate: residual.clone(),
    };
    let root = inner_join(
        dd,
        filtered_cd_ss,
        vec![(col_ref(&d_sk), col_ref(&ss_date))],
    );
    let orig_schema = root.schema();

    let (reordered, changed) = JoinReorder::LOCAL.search(root, Some(&stats), None).unwrap();
    assert!(changed);
    assert_eq!(reordered.schema(), orig_schema);

    // `date_dim` (tiny selective dimension) must move directly onto `store_sales` at the
    // bottom, and the residual filter must sit as a `Filter` node (not `Join.filter`).
    let tree = reordered.display_tree();
    assert!(
        tree.contains("d_date_sk = ss_sold_date_sk")
            || tree.contains("ss_sold_date_sk = d_date_sk"),
        "missing date join:\n{tree}"
    );
    let mut saw_filter_above_join = false;
    let mut saw_join_filter = false;
    let mut inner_date_join_found = false;
    fn walk(
        p: &LogicalPlan,
        saw_filter_above_join: &mut bool,
        saw_join_filter: &mut bool,
        inner_date_join_found: &mut bool,
    ) {
        match p {
            LogicalPlan::Filter { input, .. } => {
                if matches!(input.as_ref(), LogicalPlan::Join { .. }) {
                    *saw_filter_above_join = true;
                }
                walk(
                    input,
                    saw_filter_above_join,
                    saw_join_filter,
                    inner_date_join_found,
                );
            }
            LogicalPlan::Join {
                left,
                right,
                filter,
                ..
            } => {
                if filter.is_some() {
                    *saw_join_filter = true;
                }
                let l_tables = left.referenced_tables();
                let r_tables = right.referenced_tables();
                let has = |tables: &[String], name: &str| tables.iter().any(|t| t == name);
                if l_tables.len() == 1
                    && r_tables.len() == 1
                    && ((has(&l_tables, "store_sales") && has(&r_tables, "date_dim"))
                        || (has(&r_tables, "store_sales") && has(&l_tables, "date_dim")))
                {
                    *inner_date_join_found = true;
                }
                walk(
                    left,
                    saw_filter_above_join,
                    saw_join_filter,
                    inner_date_join_found,
                );
                walk(
                    right,
                    saw_filter_above_join,
                    saw_join_filter,
                    inner_date_join_found,
                );
            }
            LogicalPlan::Project { input, .. } => walk(
                input,
                saw_filter_above_join,
                saw_join_filter,
                inner_date_join_found,
            ),
            _ => {}
        }
    }
    walk(
        &reordered,
        &mut saw_filter_above_join,
        &mut saw_join_filter,
        &mut inner_date_join_found,
    );
    assert!(
        inner_date_join_found,
        "date_dim must join store_sales directly at the bottom:\n{tree}"
    );
    assert!(
        saw_filter_above_join && !saw_join_filter,
        "residual must stay in Filter above Inner Join (Join.filter = None):\n{tree}"
    );
}

#[test]
fn fallible_intermediate_filter_blocks_reordering_across_join() {
    use goose_ir::DataType;
    use goose_ir::lit;

    use crate::test_utils::MockStats;
    use crate::test_utils::bound_field;
    use crate::test_utils::bound_scan;
    use crate::test_utils::inner_join;

    let stats = MockStats::rows([
        ("store_sales", 14_400_000),
        ("customer_demographics", 1_920_800),
        ("date_dim", 73_049),
    ]);
    let [ss_date, ss_cdemo, ss_price] = ["ss_sold_date_sk", "ss_cdemo_sk", "ss_sales_price"]
        .map(|n| bound_field(n, DataType::Int32));
    let [cd_sk, cd_div] = ["cd_demo_sk", "cd_div"].map(|n| bound_field(n, DataType::Int32));
    let [d_sk, d_year] = ["d_date_sk", "d_year"].map(|n| bound_field(n, DataType::Int32));

    let ss = bound_scan("store_sales", &[&ss_date, &ss_cdemo, &ss_price], vec![]);
    let cd = bound_scan("customer_demographics", &[&cd_sk, &cd_div], vec![]);
    let dd = bound_scan(
        "date_dim",
        &[&d_sk, &d_year],
        vec![col_ref(&d_year).eq(lit(2001_i32))],
    );
    let fallible_pred = Expr::BinaryExpr {
        left: Box::new(col_ref(&ss_price)),
        op: goose_ir::BinaryOp::IntDiv,
        right: Box::new(col_ref(&cd_div)),
        data_type: DataType::Int32,
    }
    .gt(lit(1_i32));
    let cd_ss = inner_join(cd, ss, vec![(col_ref(&cd_sk), col_ref(&ss_cdemo))]);
    let filtered = LogicalPlan::Filter {
        input: Box::new(cd_ss),
        predicate: fallible_pred,
    };
    let root = inner_join(dd, filtered, vec![(col_ref(&d_sk), col_ref(&ss_date))]);

    let (out, _) = JoinReorder::LOCAL.search(root, Some(&stats), None).unwrap();
    // The fallible division filter must prevent `date_dim` from moving below `cd_ss`.
    let LogicalPlan::Join { left, right, .. } = &out else {
        panic!("expected top-level join, got:\n{}", out.display_tree());
    };
    let top_tables = (left.referenced_tables(), right.referenced_tables());
    assert!(
        (top_tables.0.len() == 1 && top_tables.0[0] == "date_dim")
            || (top_tables.1.len() == 1 && top_tables.1[0] == "date_dim"),
        "date_dim must remain at the top join when intermediate Filter is fallible:\n{}",
        out.display_tree()
    );
}

#[test]
fn reorders_through_stacked_project_and_filter_preserving_output_schema() {
    use goose_ir::DataType;
    use goose_ir::lit;

    use crate::test_utils::MockStats;
    use crate::test_utils::bound_field;
    use crate::test_utils::bound_scan;
    use crate::test_utils::inner_join;

    let stats = MockStats::rows([
        ("store_sales", 10_000_000),
        ("customer_demographics", 1_000_000),
        ("date_dim", 73_049),
    ])
    .with_ndvs(vec![
        ("store_sales", "ss_sold_date_sk", 1_823),
        ("store_sales", "ss_cdemo_sk", 1_000_000),
        ("customer_demographics", "cd_demo_sk", 1_000_000),
        ("date_dim", "d_date_sk", 73_049),
        ("date_dim", "d_year", 200),
    ]);
    let [ss_date, ss_cdemo, ss_price] = ["ss_sold_date_sk", "ss_cdemo_sk", "ss_sales_price"]
        .map(|n| bound_field(n, DataType::Int32));
    let [cd_sk, cd_status] =
        ["cd_demo_sk", "cd_marital_status"].map(|n| bound_field(n, DataType::Int32));
    let [d_sk, d_year] = ["d_date_sk", "d_year"].map(|n| bound_field(n, DataType::Int32));

    let ss = bound_scan("store_sales", &[&ss_date, &ss_cdemo, &ss_price], vec![]);
    let cd = bound_scan("customer_demographics", &[&cd_sk, &cd_status], vec![]);
    let dd = bound_scan(
        "date_dim",
        &[&d_sk, &d_year],
        vec![col_ref(&d_year).eq(lit(2001_i32))],
    );
    let cd_ss = inner_join(cd, ss, vec![(col_ref(&cd_sk), col_ref(&ss_cdemo))]);
    let filtered = LogicalPlan::Filter {
        input: Box::new(cd_ss),
        predicate: col_ref(&cd_status)
            .eq(lit(1_i32))
            .and(col_ref(&ss_price).lt(lit(150_i32))),
    };
    // Project drops `cd_status` and `ss_price` (both used by the inner Filter) and reorders.
    let projected = LogicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![col_ref(&ss_date)],
        schema: Schema::new(vec![ss_date.clone()]),
    };
    let root = inner_join(dd, projected, vec![(col_ref(&d_sk), col_ref(&ss_date))]);
    let orig_schema = root.schema();

    let (reordered, changed) = JoinReorder::LOCAL.search(root, Some(&stats), None).unwrap();
    assert!(changed);
    assert_eq!(reordered.schema(), orig_schema);
}
