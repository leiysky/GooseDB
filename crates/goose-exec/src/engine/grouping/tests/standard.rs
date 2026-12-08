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

//! Certified integer key domains, radix gating, and spill.

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::col;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::build_sparse_int64_join;
use crate::config::ExecutionConfig;
use crate::engine::grouping::standard::certified_single_int_group_domain;
use crate::engine::grouping::standard::configure_parallel_groups_with_domain;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::ExecutionContext;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::ProfileOperatorKind as Kind;

#[test]
fn bounded_integer_domain_radix_gate_guards_and_spills() {
    use std::any::Any;

    use goose_ir::Expr;
    use goose_vector::IoMorsel;
    use goose_vector::ScanPlanStats;
    use goose_vector::TableSource;

    struct BoundedIntSource {
        inner: goose_vector::MemoryTableSource,
        bounds: Option<(i128, i128)>,
    }

    impl TableSource for BoundedIntSource {
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn plan_morsels(
            &self,
            projection: Option<&[usize]>,
            filters: &[Expr],
            morsel_size: usize,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_vector::IoError> {
            self.inner.plan_morsels(projection, filters, morsel_size)
        }
        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
            self.inner.read_morsel(morsel, batch_size)
        }
        fn integer_bounds(&self, column: &str) -> Option<(i128, i128)> {
            (column == "k").then_some(self.bounds).flatten()
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]));
    let make_source = |bounds: Option<(i128, i128)>, batches: Vec<RowVector>| {
        let src: Arc<dyn TableSource> = Arc::new(BoundedIntSource {
            inner: goose_vector::MemoryTableSource::new("t", schema.as_ref().clone(), batches),
            bounds,
        });
        PipelineSource::Table {
            scan_table: "t".into(),
            scan_pass: None,
            rf_meta: Default::default(),
            source: src,
            morsels: goose_vector::ScanMorsels::Fixed(vec![]),
            output_schema: Arc::clone(&schema),
            metrics: OperatorMetrics::new_arc(),
            name: "ScanExec (t)".into(),
        }
    };

    let agg_exprs = vec![Expr::Aggregate {
        func: goose_ir::AggFunc::Sum,
        args: vec![col("v")],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
    }];
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Int64, true),
    ]));
    let catalog = HashMap::new();
    let config = ExecutionConfig {
        num_drivers: 4,
        ..Default::default()
    };

    let check_uses_radix = |source: &PipelineSource<'_>,
                            steps: &[StreamStep],
                            eff_schema: &Schema,
                            group_exprs: Vec<Expr>,
                            pool: Option<Arc<crate::memory_pool::MemoryPool>>,
                            spill: bool|
     -> bool {
        let mut exec = HashAggExec::new(
            group_exprs,
            &agg_exprs,
            eff_schema,
            HashAggMode::Partial,
            Arc::clone(&out_schema),
            16,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(pool.as_ref());
        let mut ctx = ExecutionContext::local(&config, &catalog);
        ctx.memory_pool = pool;
        if spill {
            ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(
                std::env::temp_dir(),
            )));
        }
        let max_groups =
            certified_single_int_group_domain(source, steps, eff_schema, &exec.group_exprs);
        configure_parallel_groups_with_domain(&mut exec, eff_schema, max_groups, &ctx);
        exec.uses_radix()
    };

    // 1. Bare integer key with small certified domain (1..=204_000) skips raw Radix.
    let small_src = make_source(Some((1, 204_000)), vec![]);
    assert_eq!(
        certified_single_int_group_domain(&small_src, &[], &schema, &[col("k")]),
        Some(204_001)
    );
    assert!(
        !check_uses_radix(&small_src, &[], &schema, vec![col("k")], None, false),
        "small certified integer domain should skip raw Radix staging"
    );

    // 2. Cast or expression on group key must NOT trigger the gate.
    let cast_key = Expr::Cast {
        expr: Box::new(col("k")),
        data_type: DataType::Int64,
    };
    assert_eq!(
        certified_single_int_group_domain(
            &small_src,
            &[],
            &schema,
            std::slice::from_ref(&cast_key)
        ),
        None
    );
    assert!(check_uses_radix(
        &small_src,
        &[],
        &schema,
        vec![cast_key],
        None,
        false
    ));
    let add_key = Expr::BinaryExpr {
        left: Box::new(col("k")),
        op: goose_ir::BinaryOp::Add,
        right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
        data_type: DataType::Int64,
    };
    assert_eq!(
        certified_single_int_group_domain(&small_src, &[], &schema, std::slice::from_ref(&add_key)),
        None
    );
    assert!(check_uses_radix(
        &small_src,
        &[],
        &schema,
        vec![add_key],
        None,
        false
    ));

    // 3. Widened bounds (e.g. after write/append in a new table snapshot) fall back to Radix.
    let wide_src = make_source(Some((1, 500_000)), vec![]);
    assert_eq!(
        certified_single_int_group_domain(&wide_src, &[], &schema, &[col("k")]),
        Some(500_001)
    );
    assert!(
        check_uses_radix(&wide_src, &[], &schema, vec![col("k")], None, false),
        "widened integer bounds past threshold must keep Radix enabled"
    );

    // 4. Outer join probe-side column preserves domain (+1 NULL already counted), while build-side
    //    column is rejected.
    let build_schema = Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
    ]);
    let build_table = build_sparse_int64_join(
        build_schema,
        &[1, 2],
        Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Int64(10), ScalarValue::Int64(20)],
        )
        .unwrap(),
    );
    let join_out = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("o_orderkey", DataType::Int64, true),
    ]));
    let join_steps = vec![StreamStep::HashJoinProbe {
        table: build_table,
        probe_keys: vec![col("k")],
        residual_filter: None,
        probe_schema: schema.as_ref().clone(),
        output_schema: Arc::clone(&join_out),
        output_projection: Some((vec![0, 1], vec![0])),
        batch_size: 1024,
        name: "HashJoinExec (Inner)".into(),
        right_profile: ExecutionProfileNode {
            kind: Kind::Values,
            rf_meta: Default::default(),
            operator: "ValuesExec".into(),
            metrics: Default::default(),
            children: vec![],
        },
    }];
    assert_eq!(
        certified_single_int_group_domain(&small_src, &join_steps, &join_out, &[col("k")]),
        Some(204_001)
    );
    assert_eq!(
        certified_single_int_group_domain(&small_src, &join_steps, &join_out, &[col("o_orderkey")]),
        None,
        "build-side column must not inherit probe-side TableSource bounds"
    );

    // 5. Tight memory limit keeps Radix + spill enabled and spills cleanly to disk.
    let tight_pool = crate::memory_pool::MemoryPool::new(2 * 1024 * 1024);
    assert!(
        check_uses_radix(
            &small_src,
            &[],
            &schema,
            vec![col("k")],
            Some(Arc::clone(&tight_pool)),
            true,
        ),
        "tight memory pool must retain Radix for spill"
    );
    let mut batches = Vec::new();
    for chunk in 0..8_i64 {
        let ks: Vec<ScalarValue> = (0..4_096_i64)
            .map(|i| ScalarValue::Int64((chunk * 4_096 + i) % 16_384 + 1))
            .collect();
        let vs: Vec<ScalarValue> = (0..4_096_i64).map(|_| ScalarValue::Int64(1)).collect();
        batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Int64, &ks).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int64, &vs).unwrap()),
                ],
            )
            .unwrap(),
        );
    }
    let bounded_table: Arc<dyn TableSource> = Arc::new(BoundedIntSource {
        inner: goose_vector::MemoryTableSource::new("t", schema.as_ref().clone(), batches),
        bounds: Some((1, 16_384)),
    });
    let mut spill_catalog = HashMap::new();
    spill_catalog.insert("t".to_string(), bounded_table);
    let scan = PhysicalPlan::Scan {
        spec: goose_ir::TableScanSpec::new("t", schema.as_ref().clone()),
    };
    let agg_plan = PhysicalPlan::HashAgg {
        input: Box::new(scan),
        group_exprs: vec![col("k")],
        aggr_exprs: agg_exprs.clone(),
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: out_schema.as_ref().clone(),
    };
    let spill_dir =
        std::env::temp_dir().join(format!("goose_bounded_domain_spill_{}", std::process::id()));
    let _ = std::fs::create_dir_all(&spill_dir);
    let spill_cfg = ExecutionConfig {
        num_drivers: 4,
        memory_limit_bytes: Some(512 * 1024),
        ..Default::default()
    };
    let mut spill_ctx = ExecutionContext::local(&spill_cfg, &spill_catalog);
    spill_ctx.memory_pool = Some(crate::memory_pool::MemoryPool::new(512 * 1024));
    spill_ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(&spill_dir)));
    let (out_batches, profile) = crate::execute_physical_plan(&agg_plan, &spill_ctx).unwrap();
    let total_rows: usize = out_batches.iter().map(RowVector::active_rows).sum();
    assert_eq!(total_rows, 16_384);
    assert!(
        profile.root.as_ref().unwrap().metrics.spilled_bytes > 0,
        "tight memory budget should still spill bounded-domain HashAgg to disk"
    );
    let _ = std::fs::remove_dir_all(&spill_dir);
}
