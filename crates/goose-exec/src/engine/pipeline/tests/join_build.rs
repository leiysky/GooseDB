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

//! Join build reservations and grace retry output ordering.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::RowVector;

use crate::config::ExecutionConfig;
use crate::engine::execute_node;
use crate::engine::pipeline::join_build::build_one_join;
use crate::engine::pipeline::join_build::BuiltJoin;
use crate::engine::pipeline::sink::build_driver_sink;
use crate::engine::pipeline::sink::collect_global_sink_result;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pull::PhysicalPullSink;
use crate::engine::steps::apply_steps_and_feed;
use crate::engine::ExecutionContext;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

#[test]
fn retained_join_build_reserves_for_its_probe_before_the_probe_opens() {
    let schema = |name| Schema::new(vec![Field::new(name, DataType::Int64, false)]);
    let values = |name| PhysicalPlan::Values {
        schema: schema(name),
        rows: vec![vec![ScalarValue::Int64(1)]],
    };
    let sorted = PhysicalPlan::Sort {
        input: Box::new(values("p")),
        exprs: vec![SortExpr::new(goose_ir::col("p"), true, false)],
    };
    let cte = PhysicalPlan::CteRef {
        id: 1,
        schema: schema("p"),
        partitioning: None,
    };
    let definition = crate::planner::PhysicalCteDef {
        id: 1,
        plan: sorted.clone(),
    };
    let with_cte = |body| PhysicalPlan::WithCtes {
        ctes: vec![definition.clone()],
        body: Box::new(body),
    };
    let r_schema = Schema::new(vec![
        Field::new("p", DataType::Int64, true),
        Field::new("tag", DataType::Int64, false),
        Field::new("n", DataType::Int64, false),
    ]);
    let lit = |n| Expr::Literal(ScalarValue::Int64(n));
    let rollup = PhysicalPlan::HashAgg {
        input: Box::new(PhysicalPlan::Expand {
            input: Box::new(values("p")),
            projections: vec![
                vec![goose_ir::col("p"), lit(0), goose_ir::col("p")],
                vec![
                    Expr::Literal(ScalarValue::Null(DataType::Int64)),
                    lit(1),
                    goose_ir::col("p"),
                ],
            ],
            schema: r_schema.clone(),
        }),
        group_exprs: vec![goose_ir::col("p"), goose_ir::col("tag")],
        aggr_exprs: vec![goose_ir::count_star()],
        mode: HashAggMode::Rollup,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: r_schema,
    };
    let config = ExecutionConfig {
        num_drivers: 1,
        batch_size: 128,
        ..Default::default()
    };
    let catalog = Default::default();
    let budget = 64 << 20;
    for (probe, buffered) in [
        (sorted, true),
        (with_cte(cte), true),
        (rollup, true),
        (with_cte(values("p")), false),
    ] {
        let mut fields = probe.schema().fields;
        fields.extend(schema("b").fields);
        let joined = Schema::new(fields);
        let nominal =
            (probe.schema().nominal_row_bytes() + joined.nominal_row_bytes()) * config.batch_size;
        let join = PhysicalPlan::HashJoin {
            left: Box::new(probe),
            right: Box::new(values("b")),
            build_side: Default::default(),
            join_type: JoinType::Inner,
            on: vec![(goose_ir::col("p"), goose_ir::col("b"))],
            filter: None,
            null_equals_null: vec![],
            schema: joined,
            output_projection: None,
        };
        let cache = crate::engine::CteResults::default();
        let mut ctx = ExecutionContext::local(&config, &catalog)
            .with_memory_pool(crate::MemoryPool::new(budget))
            .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(
                std::env::temp_dir(),
            )));
        ctx.cte_results = Some(&cache);
        let BuiltJoin::Full { table, .. } =
            build_one_join(&join, &Default::default(), None, None, vec![], true, &ctx).unwrap()
        else {
            panic!("small build should stay resident");
        };
        assert_eq!(
            table.build_pool_limit(),
            budget - if buffered { budget / 10 } else { nominal }
        );
        drop(table);
        let (rows, _) = execute_node(&join, &ctx, &mut None).unwrap();
        assert_eq!(rows.iter().map(RowVector::active_rows).sum::<usize>(), 1);
    }
}

#[test]
fn grace_retry_sink_defers_first_output_until_partition_reservations_drop() {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::Relaxed;

    let pool = crate::MemoryPool::new(8192);
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
    let config = crate::ExecutionConfig::default();
    let catalog = HashMap::new();
    let ctx = ExecutionContext::local(&config, &catalog)
        .with_memory_pool(pool.clone())
        .with_spill_runtime(runtime);
    let rows = Arc::new(AtomicUsize::new(0));
    let written = rows.clone();
    let output = PhysicalPullSink::for_output(
        Arc::new(move |batch| {
            written.fetch_add(batch.num_rows, Relaxed);
            Ok(())
        }),
        pool.clone(),
        Arc::default(),
    );
    let kind = PipelineSinkKind::GracePull(&output);
    let mut sink = build_driver_sink(&kind, 0, 2, &ctx, &OperatorMetrics::new_arc()).unwrap();
    let mut table = MemoryReservation::new(Some(pool.clone()), "Grace retry table");
    table.try_grow(pool.limit_bytes()).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = RowVector::new(
        schema,
        vec![Arc::new(goose_vector::Vector::new_constant(
            ScalarValue::Int64(4),
            3,
        ))],
    )
    .unwrap();
    // This is the serial fallback's first batch for an idle first-pass driver.
    apply_steps_and_feed(batch, &[], &mut [], &mut sink, &ctx).unwrap();
    assert_eq!(rows.load(Relaxed), 0);
    drop(table);
    collect_global_sink_result(kind, vec![sink], &ctx).unwrap();
    assert_eq!(rows.load(Relaxed), 3);
    assert_eq!(pool.reserved_bytes(), 0);
}
