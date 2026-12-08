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

//! Runtime filter publication across committed, worker-local, and advisory filters.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::ScanMorsels;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::config::ExecutionConfig;
use crate::engine::pipeline::run_pipeline_with_filters;
use crate::engine::pipeline::source::build_scan_source;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineSource;
use crate::engine::ExecutionContext;
use crate::metrics::ExecutionProfileNode;
use crate::planner::PhysicalPlan;

#[test]
fn mixed_committed_and_worker_local_filters_keep_every_shared_row_once() {
    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let mut writer = goose_io::StreamingParquetWriter::new(&path, &schema, 32).unwrap();
    let values: Vec<_> = (0..256).map(ScalarValue::Int64).collect();
    let col = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    let batch =
        RowVector::new_with_rows(Arc::new(schema.clone()), vec![Arc::new(col)], 256).unwrap();
    writer.write_batch(&batch).unwrap();
    writer.finish().unwrap();
    let source: Arc<dyn TableSource> =
        Arc::new(goose_io::ParquetTableSource::open("t", vec![path.clone()]).unwrap());
    let catalog = [("t".to_string(), source.clone())].into_iter().collect();
    let cfg = ExecutionConfig::default().with_morsel_size(8);
    let mut policy = cfg.stage_split_policy(4);
    policy.worker_ring = vec![21, 22, 23, 24].into();
    let spec = TableScanSpec::new("t", schema);
    for has_shared in [true, false] {
        for local_shard in 0..4 {
            let mut rows = Vec::new();
            for shard in 0..4 {
                let mut ctx = ExecutionContext::local(&cfg, &catalog);
                ctx.worker_shard = Some((shard, 4));
                ctx.stage_split_policy = Some(policy.clone());
                let mut filters = Vec::new();
                if shard == local_shard {
                    filters.push(
                        RuntimeFilter::from_i64_range("v", 0, 255, 1.).with_producer_join_id(1),
                    );
                }
                if has_shared {
                    filters.push(
                        RuntimeFilter::from_i64_range("v", 96, 127, 0.125).with_producer_join_id(0),
                    );
                }
                let PipelineSource::Table {
                    morsels: ScanMorsels::Fixed(splits),
                    ..
                } = build_scan_source(&spec, &mut vec![], filters, &ctx).unwrap()
                else {
                    panic!("expected a fixed stage scan");
                };
                for split in splits {
                    for batch in source.read_morsel(&split, 32).unwrap() {
                        for row in batch.active_indices() {
                            let ScalarValue::Int64(id) = batch.column(0).get_scalar(row) else {
                                panic!("bad integer")
                            };
                            rows.push(id);
                        }
                    }
                }
            }
            rows.sort_unstable();
            let expected = if has_shared { 96..128 } else { 0..256 };
            assert_eq!(rows, expected.collect::<Vec<_>>());
        }
    }
    let scan = PhysicalPlan::Scan { spec };
    let progress = |plan: &PhysicalPlan, filters, drivers| {
        let mut config = cfg.clone().with_num_drivers(drivers);
        config.scan_byte_budget = goose_vector::ScanByteBudget::tracked(None);
        plan.register_scan_progress(&config.scan_byte_budget, &catalog);
        let ctx = ExecutionContext::local(&config, &catalog);
        run_pipeline_with_filters(plan, PipelineSinkKind::Collect, &ctx, filters).unwrap();
        let (done, total) = config.scan_byte_budget.scan_bytes();
        assert_eq!(Some(done), total);
        (done, config.scan_byte_budget.progress().unwrap())
    };
    let (full, _) = progress(&scan, vec![], 1);
    let (pruned, _) = progress(
        &scan,
        vec![RuntimeFilter::from_i64_range("v", 96, 127, 0.125)],
        1,
    );
    assert!(0 < pruned && pruned < full);
    let early_limit = PhysicalPlan::Limit {
        input: Box::new(scan),
        skip: 0,
        fetch: Some(1),
    };
    assert!(!early_limit.produces_ordered_rows());
    for drivers in [1, 4] {
        let (bytes, (splits, finished, _, _)) = progress(&early_limit, vec![], drivers);
        assert!(splits >= drivers as u64 && finished < splits);
        assert_eq!(bytes, full);
    }
    std::fs::remove_file(path).unwrap();
}

#[test]
fn incoming_advisory_rf_forwards_to_inner_build_and_skips_null_safe_or_outer() {
    use std::collections::HashMap;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    let probe_schema = Schema::new(vec![
        Field::new("pk", DataType::Int64, true),
        Field::new("pv", DataType::Int64, false),
    ]);
    let build_schema = Schema::new(vec![
        Field::new("bk", DataType::Int64, true),
        Field::new("bv", DataType::Int64, false),
    ]);
    let n = 500i64;
    let mut p_keys: Vec<ScalarValue> = (0..n).map(ScalarValue::Int64).collect();
    p_keys.push(ScalarValue::Null(DataType::Int64));
    let p_vals: Vec<ScalarValue> = (0..=n).map(ScalarValue::Int64).collect();
    let mut b_keys: Vec<ScalarValue> = (0..n).map(ScalarValue::Int64).collect();
    b_keys.push(ScalarValue::Null(DataType::Int64));
    let b_vals: Vec<ScalarValue> = (0..=n).map(|i| ScalarValue::Int64(i * 10)).collect();

    let probe_batch = RowVector::new(
        Arc::new(probe_schema.clone()),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &p_keys).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Int64, &p_vals).unwrap()),
        ],
    )
    .unwrap();
    let build_batch = RowVector::new(
        Arc::new(build_schema.clone()),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &b_keys).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Int64, &b_vals).unwrap()),
        ],
    )
    .unwrap();
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "probe_t".to_string(),
        Arc::new(MemoryTableSource::new(
            "probe_t",
            probe_schema.clone(),
            vec![probe_batch],
        )),
    );
    catalog.insert(
        "build_t".to_string(),
        Arc::new(MemoryTableSource::new(
            "build_t",
            build_schema.clone(),
            vec![build_batch],
        )),
    );

    let make_join = |join_type: JoinType, null_safe: bool| {
        let mut fields = probe_schema.fields.clone();
        fields.extend(build_schema.fields.clone());
        PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("probe_t", probe_schema.clone()),
            }),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("build_t", build_schema.clone()),
            }),
            join_type,
            on: vec![(goose_ir::col("pk"), goose_ir::col("bk"))],
            null_equals_null: vec![null_safe],
            filter: None,
            output_projection: None,
            build_side: crate::planner::BuildSide::Right,
            schema: Schema::new(fields),
        }
    };

    let build_pipeline_out = |node: &ExecutionProfileNode| -> u64 {
        fn find_join(node: &ExecutionProfileNode) -> Option<&ExecutionProfileNode> {
            if node.operator.starts_with("HashJoin") {
                return Some(node);
            }
            for child in &node.children {
                if let Some(found) = find_join(child) {
                    return Some(found);
                }
            }
            None
        }
        let join = find_join(node).expect("missing HashJoin profile");
        join.children
            .get(1)
            .expect("missing HashJoin build child profile")
            .metrics
            .rows_out
    };

    let cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(64);
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let incoming = vec![RuntimeFilter::from_i64_range("pk", 10, 19, 0.02).advisory()];

    // 1. Inner join: incoming advisory RF forwards to build_t, pruning its build input to 10 rows.
    let inner_plan = make_join(JoinType::Inner, false);
    let res = run_pipeline_with_filters(
        &inner_plan,
        PipelineSinkKind::Collect,
        &ctx,
        incoming.clone(),
    )
    .unwrap();
    assert_eq!(
        build_pipeline_out(&res.profile),
        10,
        "inner build side should be pruned by forwarded advisory RF"
    );
    let GlobalSinkResult::Batches(stream) = res.sink_result else {
        panic!("expected batches");
    };
    let mut out_rows = 0usize;
    while let Some(batch) = stream.next_batch().unwrap() {
        out_rows += batch.active_rows();
    }
    assert_eq!(out_rows, 10);

    // 2. Null-safe Inner join (IS NOT DISTINCT FROM): must NOT forward non-null advisory RF.
    let null_safe_plan = make_join(JoinType::Inner, true);
    let res = run_pipeline_with_filters(
        &null_safe_plan,
        PipelineSinkKind::Collect,
        &ctx,
        incoming.clone(),
    )
    .unwrap();
    assert_eq!(
        build_pipeline_out(&res.profile),
        (n + 1) as u64,
        "null-safe join must not forward advisory RF to build side"
    );

    // 3. Full outer join: must NOT forward advisory RF to build side (unmatched build rows stay).
    let full_plan = make_join(JoinType::Full, false);
    let res =
        run_pipeline_with_filters(&full_plan, PipelineSinkKind::Collect, &ctx, incoming).unwrap();
    assert_eq!(
        build_pipeline_out(&res.profile),
        (n + 1) as u64,
        "full outer join must not forward advisory RF to build side"
    );
}
