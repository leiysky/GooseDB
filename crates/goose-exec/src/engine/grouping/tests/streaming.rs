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

//! Order-sensitive aggregate guards and spill when streaming a child grouping.

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::col;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::config::ExecutionConfig;
use crate::engine::grouping::streaming::expr_is_order_independent_mergeable_agg;
use crate::engine::ExecutionContext;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::ProfileOperatorKind as Kind;

#[test]
fn streaming_child_agg_guards_order_sensitive_aggs_and_handles_spill() {
    use goose_ir::AggFunc;
    use goose_ir::Expr;
    use goose_vector::TableSource;

    // 1. Guard: only order-independent, non-DISTINCT mergeable aggregates are admitted.
    let make_agg = |func: AggFunc, distinct: bool, ordered: bool| Expr::Aggregate {
        func,
        args: vec![col("v")],
        distinct,
        filter: None,
        order_by: if ordered {
            vec![SortExpr {
                expr: col("k"),
                asc: true,
                nulls_first: false,
            }]
        } else {
            vec![]
        },
        data_type: DataType::Int64,
    };
    assert!(expr_is_order_independent_mergeable_agg(&make_agg(
        AggFunc::Sum,
        false,
        false
    )));
    assert!(expr_is_order_independent_mergeable_agg(&make_agg(
        AggFunc::Count,
        false,
        false
    )));
    assert!(expr_is_order_independent_mergeable_agg(&make_agg(
        AggFunc::Avg,
        false,
        false
    )));
    assert!(!expr_is_order_independent_mergeable_agg(&make_agg(
        AggFunc::Sum,
        true,
        false
    )));
    assert!(!expr_is_order_independent_mergeable_agg(&make_agg(
        AggFunc::StringAgg,
        false,
        true
    )));
    assert!(!expr_is_order_independent_mergeable_agg(&make_agg(
        AggFunc::ArrayAgg,
        false,
        false
    )));
    assert!(!expr_is_order_independent_mergeable_agg(&make_agg(
        AggFunc::AnyValue,
        false,
        false
    )));
    assert!(!expr_is_order_independent_mergeable_agg(&make_agg(
        AggFunc::ArgMax,
        false,
        false
    )));

    // 2. End-to-end Distinct -> HashAgg(Single): unbounded parallel + tight-memory spill must match
    //    exact oracle (256 distinct (g, k, v) pairs per group across 64 groups, with duplicate rows
    //    dropped by Distinct).
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let mut batches = Vec::new();
    for rep in 0..2_i64 {
        for chunk in 0..4_i64 {
            let mut gs = Vec::with_capacity(4_096);
            let mut ks = Vec::with_capacity(4_096);
            let mut vs = Vec::with_capacity(4_096);
            for i in 0..4_096_i64 {
                let row = chunk * 4_096 + i;
                let g = row % 64;
                let k = row / 64; // 0..256 per group; rep=0 and rep=1 produce exact duplicates
                let v = (k + 1) * 3;
                gs.push(ScalarValue::Int64(g));
                ks.push(ScalarValue::Int64(k + if rep == 2 { 10_000 } else { 0 }));
                vs.push(ScalarValue::Int64(v));
            }
            batches.push(
                RowVector::new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Vector::from_scalars(&DataType::Int64, &gs).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int64, &ks).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int64, &vs).unwrap()),
                    ],
                )
                .unwrap(),
            );
        }
    }
    let table: Arc<dyn TableSource> = Arc::new(goose_vector::MemoryTableSource::new(
        "t",
        schema.as_ref().clone(),
        batches,
    ));
    let mut catalog = HashMap::new();
    catalog.insert("t".to_string(), table);

    let scan = PhysicalPlan::Scan {
        spec: goose_ir::TableScanSpec::new("t", schema.as_ref().clone()),
    };
    let distinct = PhysicalPlan::Distinct {
        input: Box::new(scan),
        partial: false,
    };
    let parent_schema = Schema::new(vec![
        Field::new("g", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
    ]);
    let plan = PhysicalPlan::HashAgg {
        input: Box::new(distinct),
        group_exprs: vec![col("g")],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![col("v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
        }],
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: parent_schema.clone(),
    };

    // Expected sum per group g: sum_{k=0..256} (k + 1) * 3 = 3 * 256 * 257 / 2 = 98_688.
    let expected_sum: i64 = 3 * 256 * 257 / 2;
    let check_results = |batches: &[RowVector]| {
        let mut got = HashMap::new();
        for b in batches {
            for row in 0..b.active_rows() {
                let g = match b.columns[0].get_scalar(row) {
                    ScalarValue::Int64(v) => v,
                    other => panic!("unexpected group scalar {other:?}"),
                };
                let s = match b.columns[1].get_scalar(row) {
                    ScalarValue::Int64(v) => v,
                    other => panic!("unexpected sum scalar {other:?}"),
                };
                assert!(got.insert(g, s).is_none(), "duplicate group {g}");
            }
        }
        assert_eq!(got.len(), 64);
        for g in 0..64_i64 {
            assert_eq!(got.get(&g), Some(&expected_sum), "wrong sum for group {g}");
        }
    };

    // 2a. Unbounded multi-driver streaming execution.
    let cfg = ExecutionConfig {
        num_drivers: 4,
        ..Default::default()
    };
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let (out_unbounded, prof_unbounded) = crate::execute_physical_plan(&plan, &ctx).unwrap();
    check_results(&out_unbounded);
    let root_unbounded = prof_unbounded.root.as_ref().unwrap();
    assert_eq!(root_unbounded.children.len(), 1);
    assert!(
        matches!(root_unbounded.children[0].kind, Kind::Distinct { .. }),
        "child profile should preserve Distinct node"
    );

    // 2b. Tight-memory spill path: forces AggSpillCoordinator::finalize(..., Some(&consume)).
    let spill_dir = std::env::temp_dir().join(format!(
        "goose_stream_child_agg_spill_{}",
        std::process::id()
    ));
    let _ = std::fs::create_dir_all(&spill_dir);
    let spill_cfg = ExecutionConfig {
        num_drivers: 4,
        memory_limit_bytes: Some(512 * 1024),
        ..Default::default()
    };
    let mut spill_ctx = ExecutionContext::local(&spill_cfg, &catalog);
    spill_ctx.memory_pool = Some(crate::memory_pool::MemoryPool::new(512 * 1024));
    spill_ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(&spill_dir)));
    let (out_spilled, prof_spilled) = crate::execute_physical_plan(&plan, &spill_ctx).unwrap();
    check_results(&out_spilled);
    let child_spilled = prof_spilled.root.as_ref().unwrap().children[0]
        .metrics
        .spilled_bytes;
    assert!(
        child_spilled > 0,
        "tight memory budget should spill child Distinct through AggSpillCoordinator::finalize(..., Some(&consume))"
    );
    let _ = std::fs::remove_dir_all(&spill_dir);

    // 3. Empty Distinct child under global scalar COUNT(*) must still emit 1 identity row [0].
    let empty_table: Arc<dyn TableSource> = Arc::new(goose_vector::MemoryTableSource::new(
        "empty_t",
        schema.as_ref().clone(),
        vec![],
    ));
    let mut empty_catalog = HashMap::new();
    empty_catalog.insert("empty_t".to_string(), empty_table);
    let empty_plan = PhysicalPlan::HashAgg {
        input: Box::new(PhysicalPlan::Distinct {
            input: Box::new(PhysicalPlan::Scan {
                spec: goose_ir::TableScanSpec::new("empty_t", schema.as_ref().clone()),
            }),
            partial: false,
        }),
        group_exprs: vec![],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Count,
            args: vec![],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
        }],
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: Schema::new(vec![Field::new("cnt", DataType::Int64, false)]),
    };
    let empty_ctx = ExecutionContext::local(&cfg, &empty_catalog);
    let (empty_out, _) = crate::execute_physical_plan(&empty_plan, &empty_ctx).unwrap();
    let total_rows: usize = empty_out.iter().map(RowVector::active_rows).sum();
    assert_eq!(total_rows, 1);
    assert_eq!(empty_out[0].columns[0].get_scalar(0), ScalarValue::Int64(0));
}
