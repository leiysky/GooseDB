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

//! Disjunctive left-semi filter placement below hash aggregation.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::config::ExecutionConfig;
use crate::engine::ExecutionContext;
use crate::metrics::ExecutionProfileNode;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

#[test]
fn disjunctive_left_semi_filter_pushes_below_hash_agg_and_guards_unsound_cases() {
    use std::collections::HashMap;

    use goose_ir::col_ref;
    use goose_ir::next_column_id;
    use goose_ir::BinaryOp;
    use goose_ir::Field;
    use goose_ir::ScalarFunc;
    use goose_ir::TableScanSpec;
    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;

    let make_field =
        |name: &str, dt: DataType| Field::new(name, dt, true).with_id(next_column_id());
    let f_k1 = make_field("ss_item_sk", DataType::Int32);
    let f_k2 = make_field("ss_customer_sk", DataType::Int32);
    let f_qty = make_field("ss_qty", DataType::Int32);
    let f_big = make_field("ss_big", DataType::Int64);
    let fact_schema = Schema::new(vec![
        f_k1.clone(),
        f_k2.clone(),
        f_qty.clone(),
        f_big.clone(),
    ]);

    let t1_k1 = make_field("ws_item_sk", DataType::Int32);
    let t1_k2 = make_field("ws_customer_sk", DataType::Int32);
    let t1_v = make_field("ws_qty", DataType::Int64);
    let t1_schema = Schema::new(vec![t1_k1.clone(), t1_k2.clone(), t1_v.clone()]);

    let t2_k1 = make_field("cs_item_sk", DataType::Int32);
    let t2_k2 = make_field("cs_customer_sk", DataType::Int32);
    let t2_v = make_field("cs_qty", DataType::Int64);
    let t2_schema = Schema::new(vec![t2_k1.clone(), t2_k2.clone(), t2_v.clone()]);

    // Groups:
    // (1, 10): matches T1 only (ws_qty=5) -> survives
    // (2, 20): matches T2 only (cs_qty=7) -> survives
    // (3, 30): matches both T1 (0) and T2 (9) -> survives
    // (4, 40): matches T1 (0) only -> survives semi-filter, rejected by Filter (ws_qty=0)
    // (5, 50)..(24, 240): unmatched in both -> dropped by UnionSemiFilterExec before HashAgg
    // (NULL, 99): NULL key -> dropped by UnionSemiFilterExec before HashAgg
    let mut fk1 = vec![
        ScalarValue::Int32(1),
        ScalarValue::Int32(1),
        ScalarValue::Int32(2),
        ScalarValue::Int32(3),
        ScalarValue::Int32(4),
        ScalarValue::Null(DataType::Int32),
    ];
    let mut fk2 = vec![
        ScalarValue::Int32(10),
        ScalarValue::Int32(10),
        ScalarValue::Int32(20),
        ScalarValue::Int32(30),
        ScalarValue::Int32(40),
        ScalarValue::Int32(99),
    ];
    let mut fqty = vec![
        ScalarValue::Int32(3),
        ScalarValue::Int32(4),
        ScalarValue::Int32(8),
        ScalarValue::Int32(9),
        ScalarValue::Int32(11),
        ScalarValue::Int32(2),
    ];
    let mut fbig = vec![
        ScalarValue::Int64(1),
        ScalarValue::Int64(2),
        ScalarValue::Int64(3),
        ScalarValue::Int64(4),
        ScalarValue::Int64(5),
        ScalarValue::Int64(6),
    ];
    for i in 5..25i32 {
        fk1.push(ScalarValue::Int32(i));
        fk2.push(ScalarValue::Int32(i * 10));
        fqty.push(ScalarValue::Int32(1));
        fbig.push(ScalarValue::Int64(1));
    }
    let make_fact =
        |k1: &[ScalarValue], k2: &[ScalarValue], qty: &[ScalarValue], big_vals: &[ScalarValue]| {
            RowVector::new(
                Arc::new(fact_schema.clone()),
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Int32, k1).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int32, k2).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int32, qty).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int64, big_vals).unwrap()),
                ],
            )
            .unwrap()
        };
    let t1_batch = RowVector::new(
        Arc::new(t1_schema.clone()),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &[
                        ScalarValue::Int32(1),
                        ScalarValue::Int32(3),
                        ScalarValue::Int32(4),
                    ],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &[
                        ScalarValue::Int32(10),
                        ScalarValue::Int32(30),
                        ScalarValue::Int32(40),
                    ],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &[
                        ScalarValue::Int64(5),
                        ScalarValue::Int64(0),
                        ScalarValue::Int64(0),
                    ],
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    let t2_batch = RowVector::new(
        Arc::new(t2_schema.clone()),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &[ScalarValue::Int32(2), ScalarValue::Int32(3)],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &[ScalarValue::Int32(20), ScalarValue::Int32(30)],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &[ScalarValue::Int64(7), ScalarValue::Int64(9)],
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();

    let sum_f = make_field("ss_qty_sum", DataType::Int64);
    let agg_schema = Schema::new(vec![f_k1.clone(), f_k2.clone(), sum_f.clone()]);
    let j1_schema = Schema::new(vec![
        f_k1.clone(),
        f_k2.clone(),
        sum_f.clone(),
        t1_k1.clone(),
        t1_k2.clone(),
        t1_v.clone(),
    ]);
    let j2_schema = Schema::new(vec![
        f_k1.clone(),
        f_k2.clone(),
        sum_f.clone(),
        t1_k1.clone(),
        t1_k2.clone(),
        t1_v.clone(),
        t2_k1.clone(),
        t2_k2.clone(),
        t2_v.clone(),
    ]);

    let build_plan = |sum_col: &Field, predicate: Expr| {
        let agg = PhysicalPlan::HashAgg {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("fact", fact_schema.clone()),
            }),
            group_exprs: vec![col_ref(&f_k1), col_ref(&f_k2)],
            aggr_exprs: vec![goose_ir::sum(col_ref(sum_col))],
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: agg_schema.clone(),
        };
        let j1 = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(agg),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t1", t1_schema.clone()),
            }),
            join_type: JoinType::Left,
            on: vec![
                (col_ref(&f_k1), col_ref(&t1_k1)),
                (col_ref(&f_k2), col_ref(&t1_k2)),
            ],
            null_equals_null: vec![false, false],
            filter: None,
            schema: j1_schema.clone(),
            output_projection: None,
        };
        let j2 = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(j1),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t2", t2_schema.clone()),
            }),
            join_type: JoinType::Left,
            on: vec![
                (col_ref(&f_k1), col_ref(&t2_k1)),
                (col_ref(&f_k2), col_ref(&t2_k2)),
            ],
            null_equals_null: vec![false, false],
            filter: None,
            schema: j2_schema.clone(),
            output_projection: None,
        };
        PhysicalPlan::Filter {
            input: Box::new(j2),
            predicate,
        }
    };

    let coalesce_gt_zero = |col: &Field, default: i64| Expr::BinaryExpr {
        left: Box::new(Expr::ScalarFunction {
            func: ScalarFunc::Coalesce,
            args: vec![col_ref(col), Expr::Literal(ScalarValue::Int64(default))],
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
        data_type: DataType::Boolean,
    };
    let ds78_pred = Expr::BinaryExpr {
        left: Box::new(coalesce_gt_zero(&t1_v, 0)),
        op: BinaryOp::Or,
        right: Box::new(coalesce_gt_zero(&t2_v, 0)),
        data_type: DataType::Boolean,
    };

    let has_semi_node = |profile: &crate::ExecutionProfile| {
        fn walk(n: &ExecutionProfileNode) -> Option<u64> {
            if n.operator.starts_with("UnionSemiFilterExec") {
                return Some(n.metrics.rows_out);
            }
            n.children.iter().find_map(walk)
        }
        profile.root.as_ref().and_then(walk)
    };

    let catalog = HashMap::from([
        (
            "fact".to_string(),
            Arc::new(MemoryTableSource::new(
                "fact",
                fact_schema.clone(),
                vec![make_fact(&fk1, &fk2, &fqty, &fbig)],
            )) as Arc<dyn TableSource>,
        ),
        (
            "t1".to_string(),
            Arc::new(MemoryTableSource::new(
                "t1",
                t1_schema.clone(),
                vec![t1_batch],
            )) as Arc<dyn TableSource>,
        ),
        (
            "t2".to_string(),
            Arc::new(MemoryTableSource::new(
                "t2",
                t2_schema.clone(),
                vec![t2_batch],
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let ctx = ExecutionContext::local(&cfg, &catalog);

    // 1. Positive DS78-shaped case: fires UnionSemiFilterExec, drops 21 unmatched/NULL rows before
    //    HashAgg, and produces exact surviving groups.
    let plan = build_plan(&f_qty, ds78_pred.clone());
    let (batches, profile) = crate::engine::execute_physical_plan(&plan, &ctx).unwrap();
    assert_eq!(
        has_semi_node(&profile),
        Some(5),
        "only the 5 rows matching T1 U T2 should reach HashAgg"
    );
    let mut got: Vec<(i32, i64)> = Vec::new();
    for b in batches {
        let b = b.compact();
        for r in 0..b.num_rows {
            let ScalarValue::Int32(k1) = b.column(0).get_scalar(r) else {
                panic!("expected Int32 k1");
            };
            let ScalarValue::Int64(sum) = b.column(2).get_scalar(r) else {
                panic!("expected Int64 sum");
            };
            got.push((k1, sum));
        }
    }
    got.sort_unstable();
    assert_eq!(got, vec![(1, 7), (2, 8), (3, 9)]);

    // 2. Both build tables empty: fires UnionSemiFilterExec, drops all rows, returns empty.
    let empty_catalog = HashMap::from([
        ("fact".to_string(), Arc::clone(&catalog["fact"])),
        (
            "t1".to_string(),
            Arc::new(MemoryTableSource::new("t1", t1_schema.clone(), vec![]))
                as Arc<dyn TableSource>,
        ),
        (
            "t2".to_string(),
            Arc::new(MemoryTableSource::new("t2", t2_schema.clone(), vec![]))
                as Arc<dyn TableSource>,
        ),
    ]);
    let empty_ctx = ExecutionContext::local(&cfg, &empty_catalog);
    let (empty_batches, empty_prof) =
        crate::engine::execute_physical_plan(&plan, &empty_ctx).unwrap();
    assert_eq!(has_semi_node(&empty_prof), Some(0));
    assert_eq!(
        empty_batches.iter().map(|b| b.active_rows()).sum::<usize>(),
        0
    );

    // 3. Negative case: non-null-rejecting filter (COALESCE(ws_qty, 1) > 0) must NOT fire.
    let non_rejecting = Expr::BinaryExpr {
        left: Box::new(coalesce_gt_zero(&t1_v, 1)),
        op: BinaryOp::Or,
        right: Box::new(coalesce_gt_zero(&t2_v, 0)),
        data_type: DataType::Boolean,
    };
    let (nr_batches, nr_prof) =
        crate::engine::execute_physical_plan(&build_plan(&f_qty, non_rejecting), &ctx).unwrap();
    assert_eq!(has_semi_node(&nr_prof), None);
    assert_eq!(
        nr_batches.iter().map(|b| b.active_rows()).sum::<usize>(),
        24
    );

    // 4. Negative case: filter referencing probe column must NOT fire.
    let probe_ref = Expr::BinaryExpr {
        left: Box::new(coalesce_gt_zero(&t1_v, 0)),
        op: BinaryOp::Or,
        right: Box::new(Expr::BinaryExpr {
            left: Box::new(col_ref(&sum_f)),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
            data_type: DataType::Boolean,
        }),
        data_type: DataType::Boolean,
    };
    let (pr_batches, pr_prof) =
        crate::engine::execute_physical_plan(&build_plan(&f_qty, probe_ref), &ctx).unwrap();
    assert_eq!(has_semi_node(&pr_prof), None);
    assert_eq!(
        pr_batches.iter().map(|b| b.active_rows()).sum::<usize>(),
        25
    );

    // 5. Negative case: unproved SUM(Int64) -> Int64 overflow on an unmatched group must NOT be
    //    hidden by UnionSemiFilterExec.
    fk1.push(ScalarValue::Int32(999));
    fk2.push(ScalarValue::Int32(9990));
    fqty.push(ScalarValue::Int32(1));
    fbig.push(ScalarValue::Int64(i64::MAX));
    fk1.push(ScalarValue::Int32(999));
    fk2.push(ScalarValue::Int32(9990));
    fqty.push(ScalarValue::Int32(1));
    fbig.push(ScalarValue::Int64(1));
    let mut overflow_catalog = catalog.clone();
    overflow_catalog.insert(
        "fact".to_string(),
        Arc::new(MemoryTableSource::new(
            "fact",
            fact_schema.clone(),
            vec![make_fact(&fk1, &fk2, &fqty, &fbig)],
        )) as Arc<dyn TableSource>,
    );
    let overflow_ctx = ExecutionContext::local(&cfg, &overflow_catalog);
    let overflow_res =
        crate::engine::execute_physical_plan(&build_plan(&f_big, ds78_pred), &overflow_ctx);
    assert!(
        overflow_res.is_err(),
        "unproved SUM(Int64) overflow on unmatched group must not be hidden"
    );
}
