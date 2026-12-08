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

//! Parallel unmatched-right collection and union branch execution.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::config::ExecutionConfig;
use crate::engine::pipeline::decompose::decompose_pipeline;
use crate::engine::pipeline::stage::run_decomposed_pipeline;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::ExecutionContext;
use crate::planner::PhysicalPlan;

#[test]
fn parallel_unmatched_right_collect_and_union_branch() {
    use goose_vector::MemoryTableSource;

    let probe_schema = Schema::new(vec![
        Field::new("pk", DataType::Int64, true),
        Field::new("pv", DataType::Int64, true),
    ]);
    let build_schema = Schema::new(vec![
        Field::new("bk", DataType::Int64, true),
        Field::new("bv", DataType::Int64, true),
    ]);
    // Build side > 65,536 rows so MorselThreadPool::effective_workers(rows, 8, 4) > 1.
    let n_build = 70_000_usize;
    let build_keys: Vec<_> = (0..n_build)
        .map(|i| {
            if i % 500 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i as i64) / 2)
            }
        })
        .collect();
    let build_vals: Vec<_> = (0..n_build).map(|i| ScalarValue::Int64(i as i64)).collect();
    let build_batches: Vec<_> = (0..n_build)
        .step_by(4096)
        .map(|s| {
            let e = (s + 4096).min(n_build);
            RowVector::new_with_rows(
                Arc::new(build_schema.clone()),
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Int64, &build_keys[s..e]).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int64, &build_vals[s..e]).unwrap()),
                ],
                e - s,
            )
            .unwrap()
        })
        .collect();

    // Probe side matches ~10% of build keys plus unmatched probe rows (for Full join).
    let probe_batches: Vec<_> = (0..8)
        .map(|chunk| {
            let base = chunk * 500;
            let pk: Vec<_> = (0..500)
                .map(|j| {
                    let k = (base + j) as i64;
                    if k % 10 == 0 {
                        ScalarValue::Int64(1_000_000 + k)
                    } else {
                        ScalarValue::Int64(k * 7)
                    }
                })
                .collect();
            let pv: Vec<_> = (0..500)
                .map(|j| ScalarValue::Int64((base + j) as i64))
                .collect();
            RowVector::new_with_rows(
                Arc::new(probe_schema.clone()),
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Int64, &pk).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int64, &pv).unwrap()),
                ],
                500,
            )
            .unwrap()
        })
        .collect();

    let catalog: std::collections::HashMap<String, Arc<dyn TableSource>> = [
        (
            "probe".to_string(),
            Arc::new(MemoryTableSource::new(
                "probe",
                probe_schema.clone(),
                probe_batches,
            )) as Arc<dyn TableSource>,
        ),
        (
            "build".to_string(),
            Arc::new(MemoryTableSource::new(
                "build",
                build_schema.clone(),
                build_batches,
            )) as Arc<dyn TableSource>,
        ),
    ]
    .into_iter()
    .collect();

    let join_schema = Schema::new(vec![
        Field::new("pk", DataType::Int64, true),
        Field::new("pv", DataType::Int64, true),
        Field::new("bk", DataType::Int64, true),
        Field::new("bv", DataType::Int64, true),
    ]);
    let proj_schema = Schema::new(vec![
        Field::new("pv", DataType::Int64, true),
        Field::new("bv2", DataType::Int64, true),
    ]);
    let make_join_proj = |join_type: JoinType, offset: i64| PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: crate::planner::BuildSide::Right,
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("probe", probe_schema.clone()),
            }),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("build", build_schema.clone()),
            }),
            join_type,
            on: vec![(goose_ir::col("pk"), goose_ir::col("bk"))],
            null_equals_null: vec![],
            filter: None,
            schema: join_schema.clone(),
            output_projection: None,
        }),
        exprs: vec![
            goose_ir::col("pv"),
            goose_ir::Expr::BinaryExpr {
                left: Box::new(goose_ir::col("bv")),
                op: goose_ir::BinaryOp::Add,
                right: Box::new(goose_ir::lit(ScalarValue::Int64(offset))),
                data_type: DataType::Int64,
            },
        ],
        schema: proj_schema.clone(),
    };

    let collect_pairs = |plan: &PhysicalPlan, drivers: usize, ordered: bool, bounded: bool| {
        let cfg = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(512);
        let mut ctx = ExecutionContext::local(&cfg, &catalog);
        if bounded {
            ctx.memory_pool = Some(crate::memory_pool::MemoryPool::new(256 * 1024 * 1024));
        }
        let (source, steps) = decompose_pipeline(plan, &ctx, vec![]).unwrap();
        let pipe = run_decomposed_pipeline(source, steps, ordered, PipelineSinkKind::Collect, &ctx)
            .unwrap();
        let GlobalSinkResult::Batches(stream) = pipe.sink_result else {
            panic!("expected Collect batches");
        };
        let mut out = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for r in batch.active_indices() {
                let pv = match batch.column(0).get_scalar(r) {
                    ScalarValue::Int64(v) => Some(v),
                    ScalarValue::Null(_) => None,
                    other => panic!("unexpected pv {other:?}"),
                };
                let bv = match batch.column(1).get_scalar(r) {
                    ScalarValue::Int64(v) => Some(v),
                    ScalarValue::Null(_) => None,
                    other => panic!("unexpected bv {other:?}"),
                };
                out.push((pv, bv));
            }
        }
        out
    };

    // 1. Direct Right join + Project -> Collect (unbounded and bounded pool)
    let right_plan = make_join_proj(JoinType::Right, 1);
    let mut expected_right = collect_pairs(&right_plan, 1, false, false);
    expected_right.sort_unstable();
    for bounded in [false, true] {
        let mut actual = collect_pairs(&right_plan, 4, false, bounded);
        actual.sort_unstable();
        assert_eq!(actual, expected_right, "Right join bounded={bounded}");
    }

    // 2. Ordered Right join -> Collect preserves exact unmatched build order
    let single_build_batch = RowVector::new_with_rows(
        Arc::new(build_schema.clone()),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &build_keys).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Int64, &build_vals).unwrap()),
        ],
        n_build,
    )
    .unwrap();
    let mut ordered_catalog = catalog.clone();
    ordered_catalog.insert(
        "build".to_string(),
        Arc::new(MemoryTableSource::new(
            "build",
            build_schema.clone(),
            vec![single_build_batch],
        )) as Arc<dyn TableSource>,
    );
    let run_ordered = |drivers: usize| {
        let build_cfg = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(512);
        let build_ctx = ExecutionContext::local(&build_cfg, &ordered_catalog);
        let (source, steps) = decompose_pipeline(&right_plan, &build_ctx, vec![]).unwrap();
        let cfg = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(512);
        let ctx = ExecutionContext::local(&cfg, &ordered_catalog);
        let pipe =
            run_decomposed_pipeline(source, steps, true, PipelineSinkKind::Collect, &ctx).unwrap();
        let GlobalSinkResult::Batches(stream) = pipe.sink_result else {
            panic!("expected Collect batches");
        };
        let mut out = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for r in batch.active_indices() {
                if matches!(batch.column(0).get_scalar(r), ScalarValue::Null(_)) {
                    let ScalarValue::Int64(bv) = batch.column(1).get_scalar(r) else {
                        panic!("expected Int64 bv");
                    };
                    out.push(bv);
                }
            }
        }
        out
    };
    assert_eq!(run_ordered(4), run_ordered(1));

    // 3. Union of two Right join + Project branches -> Collect (Branch -> Collect)
    let union_plan = PhysicalPlan::Union {
        inputs: vec![
            make_join_proj(JoinType::Right, 1),
            make_join_proj(JoinType::Right, 100),
        ],
        schema: proj_schema.clone(),
    };
    let mut expected_union = collect_pairs(&union_plan, 1, false, false);
    expected_union.sort_unstable();
    for bounded in [false, true] {
        let mut actual = collect_pairs(&union_plan, 4, false, bounded);
        actual.sort_unstable();
        assert_eq!(actual, expected_union, "Union Right join bounded={bounded}");
    }

    // 4. Full join + Project -> Collect
    let full_plan = make_join_proj(JoinType::Full, 7);
    let mut expected_full = collect_pairs(&full_plan, 1, false, false);
    expected_full.sort_unstable();
    let mut actual_full = collect_pairs(&full_plan, 4, false, false);
    actual_full.sort_unstable();
    assert_eq!(actual_full, expected_full);
}
