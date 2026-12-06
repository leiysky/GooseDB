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

use goose_io::IoMorsel;
use goose_io::ScanPlanStats;
use goose_ir::lit;
use goose_ir::SetOp;
use goose_vector::RowVector;
use LogicalPlan as L;

use super::*;
use crate::config::ExecutionMode;
use crate::Coordinator;

struct Stats(Schema);
impl TableSource for Stats {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn name(&self) -> &str {
        "t"
    }
    fn schema(&self) -> &Schema {
        &self.0
    }
    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        Some(goose_ir::stats::Estimate::Exact {
            value: 1_000_000,
            source: goose_ir::stats::Provenance::Unspecified,
        })
    }
    fn estimated_distinct_count(&self, col: &str) -> Option<u64> {
        (col == "k").then_some(100)
    }
    fn estimated_equality_rows(&self, col: &str, value: &ScalarValue) -> Option<f64> {
        (col == "status" && *value == ScalarValue::Int64(1)).then_some(400_000.)
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(12_000_000)
    }
    fn plan_morsels(
        &self,
        _: Option<&[usize]>,
        _: &[Expr],
        _: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_io::IoError> {
        unreachable!()
    }
    fn read_morsel(
        &self,
        _: &IoMorsel,
        _: usize,
    ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
        unreachable!()
    }
}
fn fields(names: &[&str]) -> Schema {
    Schema::new(
        names
            .iter()
            .map(|n| Field::new(*n, DataType::Int64, false))
            .collect(),
    )
}
#[test]
fn runtime_filter_estimates_use_split_frequencies_and_scan_limits() {
    let schema = fields(&["status"]);
    let source = Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>;
    let catalog = HashMap::from([("t".into(), source)]);
    let mut scan = TableScanSpec::new("t", schema);
    scan.filters.push(goose_ir::binary(
        col("status"),
        goose_ir::BinaryOp::Eq,
        lit(1i64),
    ));
    assert_eq!(
        crate::engine::estimated_scan_rows(&scan, &catalog),
        Some(400_000.)
    );
    let sizes = size::PlanSizer::new_with_stats(&catalog, None);
    assert_eq!(sizes.scan(&scan, &scan.filters).est_rows, 400_000.0);
    let mut extra = scan.filters.clone();
    extra.push(scan.filters[0].clone());
    assert_eq!(sizes.scan(&scan, &extra).est_rows, 400_000.0);
    extra.push(lit(false));
    assert!(sizes.scan(&scan, &extra).est_rows < 400_000.0);
    scan.limit = Some(5);
    assert_eq!(
        crate::engine::estimated_scan_rows(&scan, &catalog),
        Some(5.)
    );
}

fn values(name: &str, ns: &[i64]) -> L {
    L::Values {
        schema: fields(&[name]),
        rows: ns.iter().map(|&n| vec![ScalarValue::Int64(n)]).collect(),
    }
}
fn join(l: L, r: L, kind: JoinType) -> L {
    let ls = l.schema();
    let rs = r.schema();
    let schema = Schema::new(
        ls.fields
            .iter()
            .map(|f| {
                f.clone()
                    .with_nullable(kind == JoinType::Right || f.nullable)
            })
            .chain(rs.fields.iter().cloned())
            .collect(),
    );
    L::Join {
        left: Box::new(l),
        right: Box::new(r),
        join_type: kind,
        on: vec![(col(&ls.field(0).name), col(&rs.field(0).name))],
        filter: None,
        schema,
    }
}
#[test]
fn join_reorder_projects_prune_dead_columns_and_preserve_fallible_evaluation() {
    let input = PhysicalPlan::Values {
        rows: vec![],
        schema: fields(&["a", "b", "c"]),
    };
    let reordered = PhysicalPlan::Project {
        input: Box::new(input),
        exprs: vec![col("b"), col("a"), col("c")],
        schema: fields(&["x", "y", "dead"]),
    };
    let mut projected = PhysicalPlan::Project {
        input: Box::new(reordered),
        exprs: vec![
            col("y"),
            col("dead"),
            goose_ir::cast(col("x"), DataType::Int8),
        ],
        schema: fields(&["kept", "unused", "checked"]),
    };
    prune_join_outputs(
        &mut projected,
        &HashSet::from([fields(&["kept"]).field(0).key()]),
        &HashMap::new(),
    );
    let PhysicalPlan::Project {
        input,
        exprs,
        schema,
    } = projected
    else {
        unreachable!()
    };
    assert!(matches!(*input, PhysicalPlan::Values { .. }));
    assert_eq!(schema, fields(&["kept", "checked"]));
    assert_eq!(
        exprs,
        vec![col("a"), goose_ir::cast(col("b"), DataType::Int8)]
    );
}

#[test]
fn top_n_uses_candidate_heap_for_small_limits_and_columnar_sort_for_large_limits() {
    let schema = fields(&["k", "v"]);
    let catalog = HashMap::from([(
        "t".to_owned(),
        Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let config = ExecutionConfig::default();
    let planner = PhysicalPlanner::new(&config, &catalog);
    let plan = |planner: &PhysicalPlanner, fetch| {
        planner
            .plan(&L::TopN {
                input: Box::new(L::TableScan(TableScanSpec::new("t", schema.clone()))),
                exprs: vec![SortExpr::new(col("v"), false, false)],
                fetch,
            })
            .unwrap()
    };
    assert!(matches!(
        plan(&planner, 16),
        PhysicalPlan::TopN { fetch: 16, .. }
    ));
    assert!(
        matches!(plan(&planner, 500_000), PhysicalPlan::Limit {input, skip: 0, fetch: Some(500_000)} if matches!(*input, PhysicalPlan::Sort {..}))
    );
    let limited = config.with_memory_limit_bytes(Some(256 * 1024 * 1024));
    let planner = PhysicalPlanner::new(&limited, &catalog);
    assert!(matches!(plan(&planner, 500_000), PhysicalPlan::TopN { .. }));
    let known = HashMap::from([(
        "t".to_owned(),
        Arc::new(goose_vector::MemoryTableSource::new(
            "t",
            schema.clone(),
            vec![],
        )) as Arc<dyn TableSource>,
    )]);
    let planner = PhysicalPlanner::new(&limited, &known);
    assert!(matches!(
        plan(&planner, 500_000),
        PhysicalPlan::Limit { .. }
    ));
}

#[test]
fn recursive_size_uses_projected_bytes_domains_and_query_scoped_ctes() {
    let schema = fields(&["k", "v"]);
    let catalog = HashMap::from([(
        "t".to_owned(),
        Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let mut s = size::PlanSizer::new(&catalog);
    let mut spec = TableScanSpec::new("t", schema);
    spec.projection = Some(vec![0]);
    assert_eq!(s.size(&L::TableScan(spec.clone())).est_bytes, 8_000_000);
    let keys = Expr::InList {
        expr: Box::new(col("k")),
        list: vec![lit(1i64), lit(3i64)],
        negated: false,
    };
    spec.filters = vec![
        keys.clone(),
        col("k").gte(lit(1i64)),
        col("k").lte(lit(3i64)),
    ];
    let filtered = L::Filter {
        input: Box::new(L::TableScan(spec)),
        predicate: keys,
    };
    let f = s.size(&filtered);
    assert_eq!(
        (f.est_rows, f.est_bytes, f.base_rows),
        (20_000., 160_000, 1_000_000.)
    );
    let agg = L::Aggregate {
        input: Box::new(filtered),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: fields(&["k"]),
    };
    let cte_ref = L::CteRef {
        id: 7,
        schema: agg.schema(),
    };
    let cte = L::WithCtes {
        ctes: vec![goose_ir::CteDef {
            materialized: false,
            id: 7,
            plan: agg,
        }],
        body: Box::new(cte_ref.clone()),
    };
    assert_eq!(s.size(&cte).est_rows, 2.);
    let top = L::TopN {
        input: Box::new(L::Distinct {
            input: Box::new(cte_ref),
        }),
        exprs: vec![],
        fetch: 1,
    };
    let l = L::Limit {
        input: Box::new(top),
        skip: 0,
        fetch: Some(1),
    };
    let win = L::Window {
        input: Box::new(l),
        window_exprs: vec![],
        partition_limit: None,
        schema: fields(&["k", "w"]),
    };
    assert_eq!(s.size(&win).est_bytes, 16);
    let proj = L::Project {
        input: Box::new(win),
        exprs: vec![col("k")],
        schema: fields(&["k"]),
    };
    let expand = L::Expand {
        input: Box::new(proj),
        projections: vec![vec![col("k")]; 3],
        schema: fields(&["k"]),
    };
    assert_eq!(s.size(&expand).est_rows, 3.);
    let branches = vec![expand.clone(), cte.clone()];
    assert_eq!(
        s.size(&L::Union {
            inputs: branches.clone(),
            all: true,
            schema: cte.schema()
        })
        .est_rows,
        5.
    );
    for (op, expected) in [(SetOp::Except, 3.), (SetOp::Intersect, 2.)] {
        assert_eq!(
            s.size(&L::SetOperation {
                inputs: branches.clone(),
                all: false,
                op,
                schema: cte.schema()
            })
            .est_rows,
            expected
        );
    }
    assert_eq!(
        s.size(&join(expand, cte, JoinType::Cross)).base_rows,
        1_000_000.
    );
}
#[test]
fn symmetric_broadcast_preserves_schema_collisions_and_outer_rows() {
    let catalog = HashMap::new();
    let mut cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 3 });
    cfg.broadcast_threshold_bytes = 8;
    for kind in [JoinType::Inner, JoinType::Right] {
        let mut logical = join(values("k", &[2]), values("k", &[1, 2, 3]), kind);
        if let L::Join { filter, .. } = &mut logical {
            *filter = Some(col("k").eq(lit(2i64)))
        }
        let p = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
        assert_eq!(p.schema(), logical.schema());
        assert!(matches!(&p, PhysicalPlan::Project { .. }));
        assert_eq!(p.display_tree().matches("Broadcast").count(), 1);
        let (batches, _) = Coordinator::execute(&p, &cfg, &catalog).unwrap();
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
            .collect();
        rows.sort_by_key(|r| r[1].clone());
        let pair = |n| {
            vec![
                if n == 2 {
                    ScalarValue::Int64(n)
                } else {
                    ScalarValue::Null(DataType::Int64)
                },
                ScalarValue::Int64(n),
            ]
        };
        assert_eq!(
            rows,
            if kind == JoinType::Right {
                vec![pair(1), pair(2), pair(3)]
            } else {
                vec![pair(2)]
            }
        );
    }
}
#[test]
fn broadcast_requires_cost_asymmetry_and_sees_reduced_subtrees() {
    let source = fields(&["k"]);
    let catalog = HashMap::from([(
        "t".to_owned(),
        Arc::new(Stats(source.clone())) as Arc<dyn TableSource>,
    )]);
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let scan = L::TableScan(TableScanSpec::new("t", source.clone()));
    let planner = PhysicalPlanner::new(&cfg, &catalog);
    let equal = planner
        .plan(&join(scan.clone(), scan.clone(), JoinType::Inner))
        .unwrap();
    assert_eq!(
        equal
            .display_tree()
            .matches("ShuffleExchangeExec: Hash")
            .count(),
        2
    );
    let small = L::Aggregate {
        input: Box::new(scan.clone()),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: source,
    };
    let joined = join(small, values("v", &[3, 5]), JoinType::Inner);
    let joined_schema = joined.schema();
    let p = planner
        .plan(&L::WithCtes {
            ctes: vec![goose_ir::CteDef {
                materialized: false,
                id: 4,
                plan: joined,
            }],
            body: Box::new(join(
                scan,
                L::CteRef {
                    id: 4,
                    schema: joined_schema,
                },
                JoinType::Left,
            )),
        })
        .unwrap();
    let PhysicalPlan::WithCtes { body, .. } = p else {
        panic!("expected WithCtes")
    };
    assert!(
        matches!(*body,PhysicalPlan::HashJoin{left,right,..} if matches!(*left,PhysicalPlan::Scan{..}) && matches!(*right,PhysicalPlan::Exchange{partitioning:Partitioning::Broadcast,..}))
    );
}

#[test]
fn runtime_filters_reach_broadcast_probes_and_equivalent_sibling_builds() {
    use goose_io::write_parquet_file;
    use goose_io::ParquetTableSource;
    use goose_vector::Vector;
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let mut catalog = HashMap::<String, Arc<dyn TableSource>>::new();
    let dir = std::env::temp_dir().join(format!("goose_c2_broadcast_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for name in ["fk", "dk", "sk"] {
        let schema = fields(&[name]);
        let data = (0..512).map(ScalarValue::Int64).collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &data).unwrap(),
            )],
        )
        .unwrap();
        let path = dir.join(format!("{name}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 8).unwrap();
        catalog.insert(
            name.into(),
            Arc::new(ParquetTableSource::open(name, vec![path]).unwrap()),
        );
    }
    let scan_plan = |name: &str| PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, fields(&[name])),
    };
    let selected = PhysicalPlan::Filter {
        input: Box::new(scan_plan("dk")),
        predicate: col("dk").lt(lit(4i64)),
    };
    let inner =
        |left: PhysicalPlan, right: PhysicalPlan, l: &str, r: &str| PhysicalPlan::HashJoin {
            build_side: Default::default(),
            schema: left.schema().merge(&right.schema()),
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            on: vec![(col(l), col(r))],
            null_equals_null: vec![],
            filter: None,
            output_projection: None,
        };
    let first = inner(scan_plan("fk"), selected, "fk", "dk");
    let broadcast = PhysicalPlan::Exchange {
        input: Box::new(first.clone()),
        partitioning: Partitioning::Broadcast,
    };
    let PhysicalPlan::HashJoin { right, .. } = &first else {
        unreachable!()
    };
    assert_eq!(
        cardinality::published_probe_keys(&broadcast, 0, &catalog),
        cardinality::estimated_filter_rows(right, &catalog)
    );
    assert_eq!(
        cardinality::published_probe_keys(&broadcast, 1, &catalog),
        None
    );
    let sibling = PhysicalPlan::Project {
        input: Box::new(scan_plan("sk")),
        exprs: vec![col("sk")],
        schema: fields(&["alias"]),
    };
    for probe in ["fk", "dk"] {
        let plan = inner(first.clone(), sibling.clone(), probe, "alias");
        let (out, prof) =
            Coordinator::execute(&plan, &cfg.clone().with_morsel_size(8), &catalog).unwrap();
        assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 4);
        let tree = prof.format_tree();
        assert!(
            tree.contains("MorselScanExec (sk) [runtime filters: sk"),
            "{tree}"
        );
    }
    let local = cfg.clone().with_morsel_size(8);
    // The upper join constrains a payload of the preceding build, not its join
    // key. Its membership must be applied to that specific scan occurrence.
    let order_schema = fields(&["order_id", "customer_id"]);
    let ids: Vec<_> = (0..512).map(ScalarValue::Int64).collect();
    let customers: Vec<_> = (0..512).map(|i| ScalarValue::Int64(i % 100)).collect();
    let order_batch = RowVector::new(
        Arc::new(order_schema.clone()),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &ids).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Int64, &customers).unwrap()),
        ],
    )
    .unwrap();
    let path = dir.join("orders.parquet");
    write_parquet_file(&path, &order_schema, &[order_batch], 16).unwrap();
    catalog.insert(
        "orders".into(),
        Arc::new(ParquetTableSource::open("orders", vec![path]).unwrap()),
    );
    let orders = PhysicalPlan::Scan {
        spec: TableScanSpec::new("orders", order_schema),
    };
    let fact_orders = inner(scan_plan("fk"), orders, "fk", "order_id");
    let few = col("dk").lt(lit(4i64));
    for (kind, predicate, estimated_small, count, routed) in [
        (JoinType::Inner, few.clone(), true, 24, true),
        (JoinType::Left, few.clone(), true, 512, false),
        // The estimate allows reordering, but 500 of the 512 build rows survive.
        (JoinType::Inner, col("dk").lt(lit(500i64)), true, 512, false),
        // Only four survive, but the estimated union covers over half the input.
        (
            JoinType::Inner,
            few.clone().or(col("dk").lt(lit(2i64))),
            false,
            24,
            false,
        ),
    ] {
        let dimension = PhysicalPlan::Filter {
            input: Box::new(scan_plan("dk")),
            predicate,
        };
        assert_eq!(
            cardinality::estimated_filter_rows(&dimension, &catalog).unwrap() < 256.0,
            estimated_small
        );
        let mut chain = inner(fact_orders.clone(), dimension, "customer_id", "dk");
        if let PhysicalPlan::HashJoin { join_type, .. } = &mut chain {
            *join_type = kind;
        }
        let (out, profile) = Coordinator::execute(&chain, &local, &catalog).unwrap();
        assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), count);
        let tree = profile.format_tree();
        let scan = tree
            .lines()
            .find(|l| l.contains("MorselScanExec (orders)"))
            .unwrap();
        assert_eq!(scan.contains("customer_id exact"), routed, "{tree}");
        let expected_scan_rows = if routed { 24 } else { 512 };
        assert!(
            scan.contains(&format!("rows_out={expected_scan_rows},")),
            "{tree}"
        );
    }
    // The later dimension accepts keys 0..4. A SUM overflow on discarded key
    // 63 must still be reported. A narrower measure admits the same filter.
    for precision in [9, 38] {
        let ty = DataType::Decimal(precision, 0);
        let schema = Schema::new(vec![
            Field::new("product", DataType::Int64, false),
            Field::new("amount", ty.clone(), false),
        ]);
        let products = (0..512)
            .map(|i| ScalarValue::Int64(i % 64))
            .collect::<Vec<_>>();
        let amounts = (0..512)
            .map(|i| {
                let n = if precision == 38 && i == 63 {
                    10_i128.pow(38) - 1
                } else {
                    1
                };
                ScalarValue::Decimal128(n, precision, 0)
            })
            .collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &products).unwrap()),
                Arc::new(Vector::from_scalars(&ty, &amounts).unwrap()),
            ],
        )
        .unwrap();
        let path = dir.join(format!("measure_{precision}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 16).unwrap();
        catalog.insert(
            "measure".into(),
            Arc::new(ParquetTableSource::open("measure", vec![path]).unwrap()),
        );
        let group = PhysicalPlan::HashAgg {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("measure", schema),
            }),
            mode: HashAggMode::Single,
            group_exprs: vec![col("product")],
            aggr_exprs: vec![goose_ir::sum(goose_ir::col_typed(None, "amount", ty))],
            schema: Schema::new(vec![
                Field::new("product", DataType::Int64, false),
                Field::new("total", DataType::Decimal(38, 0), true),
            ]),
            default_key_positions: vec![],
            default_groups: vec![],
        };
        assert_eq!(
            crate::engine::published_group_key(&group, 0, &catalog),
            (precision == 9).then_some(0),
        );
        let having = PhysicalPlan::Filter {
            input: Box::new(group.clone()),
            predicate: col("total").gt(lit(0i64)),
        };
        let probe = inner(scan_plan("fk"), having.clone(), "fk", "product");
        let dimension = PhysicalPlan::Filter {
            input: Box::new(scan_plan("dk")),
            predicate: few.clone(),
        };
        let chain = inner(probe, dimension.clone(), "fk", "dk");
        let result = Coordinator::execute(&chain, &local, &catalog);
        if precision == 38 {
            assert_eq!(result.unwrap_err().code, goose_ir::ErrorCode::Overflow);
        } else {
            let (out, prof) = result.unwrap();
            assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 4);
            let tree = prof.format_tree();
            assert!(
                tree.contains("MorselScanExec (measure) [runtime filters: product exact"),
                "{tree}"
            );
            let elide_dimension = |probe, key| {
                let mut plan = inner(probe, dimension.clone(), key, "dk");
                if let PhysicalPlan::HashJoin {
                    output_projection,
                    schema,
                    ..
                } = &mut plan
                {
                    *output_projection = Some((vec![0], vec![]));
                    *schema = fields(&[key]);
                }
                plan
            };
            let small = PhysicalPlan::Filter {
                input: Box::new(scan_plan("sk")),
                predicate: col("sk").lt(lit(2i64)),
            };
            let seeded = inner(scan_plan("fk"), small, "fk", "sk");
            let plan = elide_dimension(inner(seeded, having.clone(), "fk", "product"), "fk");
            let (rows, profile) = Coordinator::execute(&plan, &local, &catalog).unwrap();
            let mut keys: Vec<_> = rows
                .iter()
                .flat_map(|b| b.active_indices().map(|i| b.get_row(i)))
                .collect();
            keys.sort_by_key(|r| match r[0] {
                ScalarValue::Int64(k) => k,
                _ => unreachable!(),
            });
            assert_eq!(
                keys,
                vec![vec![ScalarValue::Int64(0)], vec![ScalarValue::Int64(1)]]
            );
            let tree = profile.format_tree();
            assert!(tree.contains("elided-exact-rf"), "{tree}");
            assert!(
                tree.lines().any(
                    |line| line.contains("MorselScanExec (dk) [runtime filters: dk")
                        && line.contains("rows_out=2,")
                ),
                "{tree}"
            );

            let raw = Schema::new(vec![Field::new("fk32", DataType::Int32, false)]);
            let values = (0..512).map(ScalarValue::Int32).collect::<Vec<_>>();
            let batch = RowVector::new(
                Arc::new(raw.clone()),
                vec![Arc::new(
                    Vector::from_scalars(&DataType::Int32, &values).unwrap(),
                )],
            )
            .unwrap();
            let path = dir.join("fk32.parquet");
            write_parquet_file(&path, &raw, &[batch], 8).unwrap();
            catalog.insert(
                "fk32".into(),
                Arc::new(ParquetTableSource::open("fk32", vec![path]).unwrap()),
            );
            let wide = PhysicalPlan::Project {
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("fk32", raw),
                }),
                exprs: vec![goose_ir::cast(col("fk32"), DataType::Int64)],
                schema: fields(&["wide"]),
            };
            let plan = elide_dimension(inner(wide, having.clone(), "wide", "product"), "wide");
            let (rows, profile) = Coordinator::execute(&plan, &local, &catalog).unwrap();
            assert_eq!(rows.iter().map(RowVector::active_rows).sum::<usize>(), 4);
            let tree = profile.format_tree();
            assert!(tree.contains("elided-exact-rf"), "{tree}");
            assert!(
                tree.contains("MorselScanExec (fk32) [runtime filters: fk32 exact"),
                "{tree}"
            );
            assert!(
                !tree.contains("MorselScanExec (measure) [runtime filters: product exact"),
                "{tree}"
            );

            let product = goose_ir::col_typed(None, "product", DataType::Int64);
            for (expr, expected) in [
                (
                    goose_ir::binary(
                        lit(1i64),
                        goose_ir::BinaryOp::IntDiv,
                        goose_ir::binary(lit(63i64), goose_ir::BinaryOp::Sub, product.clone()),
                    ),
                    goose_ir::ErrorCode::DivisionByZero,
                ),
                (
                    goose_ir::cast(
                        goose_ir::binary(product, goose_ir::BinaryOp::Mul, lit(3i64)),
                        DataType::Int8,
                    ),
                    goose_ir::ErrorCode::Overflow,
                ),
            ] {
                let checked = PhysicalPlan::Filter {
                    input: Box::new(group.clone()),
                    predicate: expr.gt(lit(0i64)),
                };
                let plan = elide_dimension(inner(scan_plan("fk"), checked, "fk", "product"), "fk");
                let err = Coordinator::execute(&plan, &local, &catalog).unwrap_err();
                assert_eq!(err.code, expected, "{err}");
            }
        }
    }
    for kind in [JoinType::Inner, JoinType::LeftSemi] {
        let mut nested = inner(scan_plan("sk"), scan_plan("dk"), "sk", "dk");
        if let PhysicalPlan::HashJoin {
            join_type,
            output_projection,
            schema,
            ..
        } = &mut nested
        {
            *join_type = kind;
            *output_projection = Some((vec![0], vec![]));
            *schema = fields(&["sk"]);
        }
        let plan = inner(first.clone(), nested.clone(), "fk", "sk");
        let (out, profile) = Coordinator::execute(&plan, &local, &catalog).unwrap();
        assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 4);
        let tree = profile.format_tree();
        assert!(
            tree.lines()
                .any(|line| line.contains("MorselScanExec (sk)") && line.contains("rows_out=4,")),
            "{tree}"
        );

        if let PhysicalPlan::HashJoin { filter, .. } = &mut nested {
            *filter = Some(goose_ir::cast(col("sk"), DataType::Int8).lt(lit(10i8)));
        }
        let plan = inner(first.clone(), nested, "fk", "sk");
        let err = Coordinator::execute(&plan, &local, &catalog).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::Overflow);
    }
    let mut preserved = inner(first.clone(), sibling, "fk", "alias");
    if let PhysicalPlan::HashJoin { join_type, .. } = &mut preserved {
        *join_type = JoinType::Right;
    }
    let (out, _) = Coordinator::execute(&preserved, &local, &catalog).unwrap();
    assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 512);
    // Filtering the sibling to the four matched keys could hide its narrowing
    // cast error on independent build rows.
    let fallible = PhysicalPlan::Project {
        input: Box::new(scan_plan("sk")),
        exprs: vec![col("sk"), goose_ir::cast(col("sk"), DataType::Int8)],
        schema: Schema::new(vec![
            Field::new("alias", DataType::Int64, false),
            Field::new("checked", DataType::Int8, false),
        ]),
    };
    let plan = inner(first, fallible, "fk", "alias");
    assert!(Coordinator::execute(&plan, &local, &catalog).is_err());
    let workers = (0..2)
        .map(|_| {
            crate::WorkerNode::start_with_storage(
                "127.0.0.1:0",
                cfg.clone(),
                goose_io::io_storage_provider(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let cfg = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: workers.iter().map(crate::WorkerNode::addr).collect(),
    });
    let scan = |n: &str| L::TableScan(TableScanSpec::new(n, fields(&[n])));
    for kind in [JoinType::LeftSemi, JoinType::Inner] {
        let reduced = L::Filter {
            input: Box::new(scan("dk")),
            predicate: col("dk").lt(lit(4i64)),
        };
        let mut logical = join(scan("fk"), reduced, kind);
        if let L::Join { schema, .. } = &mut logical {
            if kind == JoinType::LeftSemi {
                *schema = fields(&["fk"])
            }
        }
        let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
        assert!(plan
            .display_tree()
            .contains("ShuffleExchangeExec: Broadcast"));
        let (out, prof) = Coordinator::execute(&plan, &cfg, &catalog).unwrap();
        assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), 4);
        let tree = prof.format_tree();
        assert!(tree.contains("runtime filters: fk"), "{tree}");
        assert_eq!(
            tree.contains("elided-exact-rf"),
            kind == JoinType::LeftSemi,
            "{tree}"
        );
        assert!(prof.aggregate_pruned_row_groups() > 0, "{tree}");
    }
    // A committed dimension exchange filters both equivalent keys below the
    // next exchange, including the sibling scan on the other side of an inner join.
    let exchange = |input: PhysicalPlan, p| PhysicalPlan::Exchange {
        input: Box::new(input),
        partitioning: p,
    };
    let probe = inner(
        scan_plan("fk"),
        exchange(scan_plan("sk"), Partitioning::Broadcast),
        "fk",
        "sk",
    );
    let key = |name| Partitioning::Hash(vec![col(name)], 2);
    let dimension = PhysicalPlan::Filter {
        input: Box::new(scan_plan("dk")),
        // Every residue modulo 64 is present; a residue mask cannot reject any row.
        predicate: goose_ir::binary(
            col("dk").lt(lit(64_i64)),
            goose_ir::BinaryOp::Or,
            col("dk").eq(lit(511_i64)),
        ),
    };
    let nested = inner(
        exchange(probe, key("fk")),
        exchange(dimension, key("dk")),
        "fk",
        "dk",
    );
    let mut no_flip = cfg.clone();
    no_flip.aqe_broadcast_join_threshold_bytes = 0;
    let (out, prof) = Coordinator::execute(&nested, &no_flip, &catalog).unwrap();
    assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 65);
    let mut nodes: Vec<_> = prof.exchange_profiles.values().collect();
    let mut reached = HashSet::new();
    while let Some(node) = nodes.pop() {
        nodes.extend(&node.children);
        if let crate::ProfileOperatorKind::Scan { table_name } = &node.kind {
            if node.rf_meta.applied_producer_join_ids.contains(&0) {
                assert_eq!(
                    node.metrics.rows_out, 65,
                    "exchange membership on {table_name}"
                );
                reached.insert(table_name.as_str());
            }
        }
    }
    assert_eq!(reached, HashSet::from(["fk", "sk"]));
    // A selective preserved input must keep its NULLs, unmatched rows and
    // duplicate payloads. The widely separated keys share a bounded wire bitmap.
    for (name, mut keys) in [
        ("preserved", vec![-1, 0, 1, 1, 8191, 1_000_000, 1_000_001]),
        // 262143 collides with the unmatched preserved key -1.
        ("fact", (0..8192).chain([262143, 1_000_000]).collect()),
    ] {
        let schema = Schema::new(vec![Field::new(name, DataType::Int64, true)]);
        let values = keys
            .drain(..)
            .map(ScalarValue::Int64)
            .chain([ScalarValue::Null(DataType::Int64)])
            .collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &values).unwrap(),
            )],
        )
        .unwrap();
        let path = dir.join(format!("{name}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 512).unwrap();
        catalog.insert(
            name.into(),
            Arc::new(ParquetTableSource::open(name, vec![path]).unwrap()),
        );
    }
    for (kind, null_safe, expected) in [
        (JoinType::LeftSemi, false, 5),
        (JoinType::LeftAnti, false, 3),
        (JoinType::Left, false, 8),
        (JoinType::LeftAnti, true, 2),
    ] {
        let scan = |name: &str| PhysicalPlan::Scan {
            spec: TableScanSpec::new(name, catalog[name].schema().clone()),
        };
        let left = exchange(scan("preserved"), key("preserved"));
        let left = if kind == JoinType::LeftAnti && !null_safe {
            PhysicalPlan::Project {
                schema: left.schema(),
                exprs: vec![col("preserved")],
                input: Box::new(left),
            }
        } else {
            left
        };
        let right = exchange(scan("fact"), key("fact"));
        let schema = if kind == JoinType::Left {
            left.schema().merge(&right.schema())
        } else {
            left.schema()
        };
        let joined = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(left),
            right: Box::new(right),
            join_type: kind,
            on: vec![(col("preserved"), col("fact"))],
            filter: None,
            null_equals_null: vec![null_safe],
            schema,
            output_projection: None,
        };
        let (out, prof) = Coordinator::execute(&joined, &cfg, &catalog).unwrap();
        assert_eq!(
            out.iter().map(RowVector::active_rows).sum::<usize>(),
            expected,
            "{kind:?}"
        );
        let mut nodes = prof.exchange_profiles.values().collect::<Vec<_>>();
        let mut filtered = None;
        while let Some(node) = nodes.pop() {
            nodes.extend(&node.children);
            if matches!(&node.kind,crate::ProfileOperatorKind::Scan{table_name} if table_name=="fact")
                && node.rf_meta.applied_producer_join_ids.contains(&0)
            {
                filtered = Some(node.metrics.rows_out);
            }
        }
        if null_safe {
            assert_eq!(filtered, None);
        } else {
            // A periodic low-bit collision does not pass the hashed filter.
            assert_eq!(filtered, Some(4));
        }
    }
    drop(workers);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn aggregate_window_reuses_hash_but_default_rows_need_the_full_key() {
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;
    let schema = fields(&["a", "b"]);
    let seed_win = WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![col("a")],
        order_by: vec![],
        frame: None,
        filter: None,
        output_name: "seed_rn".into(),
        data_type: DataType::Int64,
    };
    let input = L::Project {
        input: Box::new(L::Window {
            schema: WindowExpr::stage_schema(std::slice::from_ref(&seed_win), None, &schema)
                .unwrap(),
            window_exprs: vec![seed_win],
            input: Box::new(L::Values {
                schema: schema.clone(),
                rows: vec![],
            }),
            partition_limit: None,
        }),
        exprs: vec![col("a"), col("b")],
        schema: schema.clone(),
    };
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 3 });
    let catalog = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);
    for defaults in [
        vec![],
        vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(2)]],
    ] {
        let agg = L::Aggregate {
            input: Box::new(input.clone()),
            group_exprs: vec![col("a"), col("b")],
            aggr_exprs: vec![],
            schema: schema.clone(),
            default_groups: defaults.clone(),
        };
        let win = WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col("a"), col("b")],
            order_by: vec![],
            frame: None,
            filter: None,
            output_name: "rn".into(),
            data_type: DataType::Int64,
        };
        let window = L::Window {
            schema: WindowExpr::stage_schema(std::slice::from_ref(&win), None, &schema).unwrap(),
            window_exprs: vec![win],
            input: Box::new(agg),
            partition_limit: None,
        };
        let p = planner.plan(&window).unwrap();
        assert_eq!(
            p.display_tree()
                .matches("ShuffleExchangeExec: Hash")
                .count(),
            if defaults.is_empty() { 1 } else { 2 }
        );
        let (result, _) = Coordinator::execute(&p, &cfg, &catalog).unwrap();
        assert_eq!(
            result.iter().map(|b| b.num_rows).sum::<usize>(),
            defaults.len()
        );
    }
}

#[test]
fn aligned_small_aggregates_and_cte_references_join_without_replication() {
    let grouped = |name| L::Aggregate {
        input: Box::new(values(name, &[1, 2, 2, 3])),
        group_exprs: vec![col(name)],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: fields(&[name]),
    };
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let catalog = HashMap::new();
    let g = grouped("k");
    let c = L::CteRef {
        id: 5,
        schema: g.schema(),
    };
    for (logical, expected_shuffles) in [
        (join(grouped("a"), grouped("b"), JoinType::Left), 2),
        (
            L::WithCtes {
                ctes: vec![goose_ir::CteDef {
                    materialized: false,
                    id: 5,
                    plan: g,
                }],
                body: Box::new(join(c.clone(), c, JoinType::Inner)),
            },
            1,
        ),
    ] {
        let p = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
        let tree = p.display_tree();
        assert_eq!(
            tree.matches("ShuffleExchangeExec: Hash").count(),
            expected_shuffles,
            "{tree}"
        );
        assert!(!tree.contains("Broadcast"), "{tree}");
        let (out, _) = Coordinator::execute(&p, &cfg, &catalog).unwrap();
        assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), 3);
    }
}

#[test]
fn window_preference_maps_aliases_and_assigns_explicit_default_owners_over_tcp() {
    use goose_io::MemoryTableSource;
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;
    use goose_vector::Vector;

    use crate::WorkerNode;
    let schema = fields(&["v", "k"]);
    let stats = HashMap::from([(
        "t".to_owned(),
        Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        [vec![3, 4, 9], vec![6, 8, 11]]
            .into_iter()
            .map(|values| {
                let vals = values
                    .into_iter()
                    .map(ScalarValue::Int64)
                    .collect::<Vec<_>>();
                Arc::new(Vector::from_scalars(&DataType::Int64, &vals).unwrap())
            })
            .collect(),
    )
    .unwrap();
    for bs in [vec![], vec![batch]] {
        let data = HashMap::from([(
            "t".to_owned(),
            Arc::new(MemoryTableSource::new("t", schema.clone(), bs)) as Arc<dyn TableSource>,
        )]);
        for w in [2, 4] {
            let local = ExecutionConfig::default();
            let workers = (0..w)
                .map(|_| WorkerNode::start("127.0.0.1:0", local.clone()).unwrap())
                .collect::<Vec<_>>();
            let cfg = local
                .clone()
                .with_execution_mode(ExecutionMode::DistributedTcp {
                    worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
                });
            for narrow in [false, true] {
                let mut spec = TableScanSpec::new("t", schema.clone());
                if narrow {
                    spec.filters.push(col("k").eq(lit(6i64)));
                }
                for defaults in [
                    vec![],
                    vec![vec![ScalarValue::Int64(3), ScalarValue::Int64(6)]],
                ] {
                    let agg = L::Aggregate {
                        input: Box::new(L::TableScan(spec.clone())),
                        group_exprs: vec![col("v"), col("k")],
                        aggr_exprs: vec![],
                        schema: schema.clone(),
                        default_groups: defaults,
                    };
                    let projected = fields(&["v", "bucket"]);
                    let proj = L::Project {
                        input: Box::new(agg),
                        exprs: vec![col("v"), col("k").alias("bucket")],
                        schema: projected.clone(),
                    };
                    let win = WindowExpr {
                        func: WindowFunc::Rank,
                        args: vec![],
                        partition_by: vec![col("bucket")],
                        order_by: vec![],
                        frame: None,
                        filter: None,
                        output_name: "rank".into(),
                        data_type: DataType::Int64,
                    };
                    let logical = L::Window {
                        input: Box::new(proj),
                        schema: WindowExpr::stage_schema(
                            std::slice::from_ref(&win),
                            None,
                            &projected,
                        )
                        .unwrap(),
                        window_exprs: vec![win],
                        partition_limit: None,
                    };
                    let p = PhysicalPlanner::new(&cfg, &stats).plan(&logical).unwrap();
                    assert_eq!(
                        p.display_tree()
                            .matches("ShuffleExchangeExec: Hash")
                            .count(),
                        if narrow { 2 } else { 1 },
                        "{}",
                        p.display_tree()
                    );
                    let sorted = |plan: &PhysicalPlan, cfg: &ExecutionConfig| {
                        let (batches, _) = Coordinator::execute(plan, cfg, &data).unwrap();
                        let mut rows = batches
                            .iter()
                            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
                            .collect::<Vec<_>>();
                        rows.sort();
                        rows
                    };
                    let baseline = PhysicalPlanner::new(&local, &stats).plan(&logical).unwrap();
                    assert_eq!(sorted(&p, &cfg), sorted(&baseline, &local));
                }
            }
        }
    }
}

#[test]
fn orients_local_builds_by_outer_cost_and_inner_memory_pressure() {
    struct SizedSource {
        name: String,
        schema: Schema,
        rows: u64,
        bytes: u64,
    }
    impl TableSource for SizedSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            &self.name
        }
        fn schema(&self) -> &Schema {
            &self.schema
        }
        fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
            Some(goose_ir::stats::Estimate::Exact {
                value: self.rows,
                source: goose_ir::stats::Provenance::Unspecified,
            })
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            Some(self.bytes)
        }
        fn plan_morsels(
            &self,
            _: Option<&[usize]>,
            _: &[Expr],
            _: usize,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_io::IoError> {
            unreachable!()
        }
        fn read_morsel(
            &self,
            _: &IoMorsel,
            _: usize,
        ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
            unreachable!()
        }
    }

    let l_schema = fields(&["lk", "lv"]);
    let r_schema = fields(&["rk", "rv"]);
    let mut stats: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    stats.insert(
        "small_l".to_string(),
        Arc::new(SizedSource {
            name: "small_l".into(),
            schema: l_schema.clone(),
            rows: 1_000,
            bytes: 16_000,
        }),
    );
    stats.insert(
        "big_r".to_string(),
        Arc::new(SizedSource {
            name: "big_r".into(),
            schema: r_schema.clone(),
            rows: 100_000,
            bytes: 1_600_000,
        }),
    );
    let mut logical = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new(
            "small_l",
            l_schema.clone(),
        ))),
        right: Box::new(L::TableScan(TableScanSpec::new("big_r", r_schema.clone()))),
        join_type: JoinType::Left,
        on: vec![(col("lk"), col("rk"))],
        filter: None,
        schema: l_schema.merge(&r_schema),
    };
    let cfg = ExecutionConfig::default();
    let plan = PhysicalPlanner::new(&cfg, &stats).plan(&logical).unwrap();
    let tree = plan.display_tree();
    assert!(
        tree.contains("HashJoinExec (Right)"),
        "expected Left -> Right flip when left << right:\n{tree}"
    );
    let L::Join { join_type, .. } = &mut logical else {
        unreachable!()
    };
    *join_type = JoinType::Inner;
    for (limit, key_order) in [(None, "rk = lk"), (Some(1 << 20), "rk = lk")] {
        let cfg = cfg.clone().with_memory_limit_bytes(limit);
        let plan = PhysicalPlanner::new(&cfg, &stats).plan(&logical).unwrap();
        assert_eq!(plan.schema(), logical.schema());
        assert!(
            plan.display_tree().contains(key_order),
            "{}",
            plan.display_tree()
        );
    }
}

#[test]
fn local_filtered_groups_price_the_retained_payload_in_both_orientations() {
    let keys: Vec<_> = (0..200).map(|i| i % 4).collect();
    let groups = L::Filter {
        input: Box::new(L::Aggregate {
            input: Box::new(values("k", &keys)),
            group_exprs: vec![col("k")],
            aggr_exprs: vec![goose_ir::count_star()],
            default_groups: vec![],
            schema: fields(&["k", "n"]),
        }),
        predicate: col("n").gt(lit(1_i64)),
    };
    let catalog = HashMap::new();
    let config = ExecutionConfig::default();
    let planner = PhysicalPlanner::new(&config, &catalog);
    for (width, order) in [(1, "k = d0"), (32, "d0 = k")] {
        let peer = L::Values {
            schema: Schema::new(
                (0..width)
                    .map(|i| Field::new(format!("d{i}"), DataType::Int64, false))
                    .collect(),
            ),
            rows: (0..4).map(|i| vec![ScalarValue::Int64(i); width]).collect(),
        };
        let logical = join(groups.clone(), peer, JoinType::Inner);
        let plan = planner.plan(&logical).unwrap();
        assert_eq!(plan.schema(), logical.schema());
        assert!(
            plan.display_tree().contains(order),
            "{}",
            plan.display_tree()
        );
        let (batches, _) = Coordinator::execute(&plan, &config, &catalog).unwrap();
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
            .collect();
        rows.sort_by_key(|r| r[0].clone());
        assert_eq!(rows.len(), 4);
        for (key, row) in rows.into_iter().enumerate() {
            assert_eq!(row[0], ScalarValue::Int64(key as i64));
            assert_eq!(row[1], ScalarValue::Int64(50));
            assert!(row[2..].iter().all(|v| v == &row[0]));
        }
    }
}

#[test]
fn cold_broadcast_admission_uses_decoded_width_for_variable_projections() {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
    let catalog = HashMap::from([(
        "t".into(),
        Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let spec = TableScanSpec::new("t", schema);
    let cold = size::PlanSizer::new(&catalog).scan(&spec, &[]);
    assert!(cold.est_bytes >= 12_000_000);
    assert!(cold.broadcast_bytes > 64 * 1024 * 1024);
    let batch = RowVector::new(
        Arc::new(spec.schema.clone()),
        vec![Arc::new(goose_vector::Vector::new_constant(
            ScalarValue::Utf8("hot".into()),
            10_000,
        ))],
    )
    .unwrap();
    let expected = batch.column(0).decoded_bytes() as u64;
    let source = goose_vector::MemoryTableSource::new("t", spec.schema.clone(), vec![batch]);
    let resident = HashMap::from([("t".into(), Arc::new(source) as Arc<dyn TableSource>)]);
    assert_eq!(
        size::PlanSizer::new(&resident)
            .scan(&spec, &[])
            .broadcast_bytes,
        expected
    );
}

#[test]
fn catalog_statistics_retain_join_preferences_and_explicit_broadcast_limit() {
    struct Empty;
    impl goose_ir::StatisticsProvider for Empty {
        fn table_stats(&self, _: &str) -> Option<goose_ir::TableStatistics> {
            None
        }
    }
    let catalog = HashMap::new();
    let plan = join(
        values("a", &[1]),
        values("b", &[1, 2, 3, 4]),
        JoinType::Inner,
    );
    let local = ExecutionConfig::default();
    let cold = PhysicalPlanner::new(&local, &catalog).plan(&plan).unwrap();
    let empty = PhysicalPlanner::new_with_stats(&local, &catalog, Some(&Empty))
        .plan(&plan)
        .unwrap();
    assert_eq!(cold.display_tree(), empty.display_tree());
    let mut distributed =
        local.with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 3 });
    distributed.broadcast_threshold_bytes = 7;
    assert!(!PhysicalPlanner::new(&distributed, &catalog)
        .plan(&plan)
        .unwrap()
        .display_tree()
        .contains("Broadcast"));
}

#[test]
fn explain_compares_required_order_and_distributed_join_properties() {
    let catalog = HashMap::new();
    let cfg = ExecutionConfig::default();
    let planner = PhysicalPlanner::new(&cfg, &catalog);
    let keys = vec![SortExpr::new(col("k"), true, false)];
    let inner = L::TopN {
        input: Box::new(values("k", &[4, 1, 2])),
        exprs: keys.clone(),
        fetch: 3,
    };
    let ordered = L::TopN {
        input: Box::new(inner),
        exprs: keys,
        fetch: 1,
    };
    let trace = planner.explain_for_workers(&ordered, 1).unwrap();
    assert!(
        trace.contains("-> OrderedLimit") && trace.contains("-> BoundedHeap"),
        "{trace}"
    );

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);
    let chain = join(
        join(values("a", &[1, 2]), values("b", &[1]), JoinType::Inner),
        values("c", &[1, 2, 3]),
        JoinType::Inner,
    );
    let trace = planner.explain_for_workers(&chain, 4).unwrap();
    assert_eq!(
        trace.matches("join distribution (exchange bytes)").count(),
        2,
        "{trace}"
    );
    assert!(trace.contains("BroadcastRight=") && trace.contains("Repartition="));
}

#[test]
fn grouped_join_compares_parent_key_partition_with_natural_grouping() {
    let schema = fields(&["k", "v"]);
    let catalog = HashMap::from([(
        "t".into(),
        Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let grouped = L::Aggregate {
        input: Box::new(L::TableScan(TableScanSpec::new("t", schema.clone()))),
        group_exprs: vec![col("k"), col("v")],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema,
    };
    let mut cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg.broadcast_threshold_bytes = 0;
    let logical = join(grouped, values("fk", &[1, 2]), JoinType::Inner);
    let explain = PhysicalPlanner::new(&cfg, &catalog)
        .explain_for_workers(&logical, 4)
        .unwrap();
    assert!(explain.contains("-> JoinKeyGrouping"), "{explain}");
    assert_eq!(
        explain.matches("ShuffleExchangeExec: Hash").count(),
        2,
        "{explain}"
    );
}

#[test]
fn physical_order_requires_exposed_key_prefix_and_reestablishes_after_gather() {
    let key = |name: &str, asc, nulls_first| SortExpr::new(col(name), asc, nulls_first);
    let keys = vec![key("a", true, false), key("b", false, true)];
    let base = PhysicalPlan::Values {
        schema: fields(&["a", "b"]),
        rows: vec![],
    };
    let sorted = base.clone().require_order(&keys);
    let mut project = PhysicalPlan::Project {
        input: Box::new(sorted.clone()),
        exprs: vec![col("b"), col("a").alias("x")],
        schema: fields(&["b", "x"]),
    };
    assert!(project.ordered_on(&[key("x", true, false), key("b", false, true)]));
    assert!(project.ordered_on(&[key("x", true, false)]));
    assert!(!project.ordered_on(&[key("b", false, true)]));
    assert!(!project.ordered_on(&[key("x", true, true)]));
    assert!(!project.ordered_on(&[key("x", false, false)]));
    if let PhysicalPlan::Project { exprs, .. } = &mut project {
        exprs[1] = lit(99i64);
    }
    assert!(project.produces_ordered_rows());
    assert!(!project.ordered_on(&[key("b", false, true)]));
    let computed = base.require_order(&[SortExpr::new(lit(8i64), true, false)]);
    assert!(computed.produces_ordered_rows());
    assert!(!computed.ordered_on(&keys));
    let exchange = PhysicalPlan::Exchange {
        input: Box::new(sorted),
        partitioning: Partitioning::Single,
    };
    assert!(!exchange.produces_ordered_rows());
    assert!(matches!(
        exchange.require_order(&keys),
        PhysicalPlan::Sort { .. }
    ));

    let by_k = vec![key("k", false, false)];
    let query = L::Limit {
        input: Box::new(L::TopN {
            input: Box::new(L::Sort {
                input: Box::new(values("k", &[2, 7, 1, 9, 5])),
                exprs: by_k.clone(),
            }),
            exprs: by_k,
            fetch: 3,
        }),
        skip: 1,
        fetch: Some(2),
    };
    for mode in [
        ExecutionMode::Local,
        ExecutionMode::DistributedInProcess { num_workers: 3 },
    ] {
        let cfg = ExecutionConfig::default().with_execution_mode(mode);
        let catalog = HashMap::new();
        let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&query).unwrap();
        let (batches, _) = Coordinator::execute(&plan, &cfg, &catalog).unwrap();
        let result: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
            .collect();
        assert_eq!(
            result,
            vec![vec![ScalarValue::Int64(7)], vec![ScalarValue::Int64(5)]],
            "{}",
            plan.display_tree()
        );
    }
}

#[test]
fn global_topn_costs_and_memory_admission_change_implementations_not_rows() {
    let catalog = HashMap::new();
    let keys = vec![SortExpr::new(col("k"), false, false)];
    let nums = [7, 1, 2, 5, 9, 6, 3, 4, 8];
    for (fetch, memory, winner) in [
        (1, None, "PartialThenGather"),
        (5, None, "GatherThenLimit"),
        (5, Some(8 << 20), "PartialThenGather"),
        (12, Some(8 << 20), "GatherThenLimit"),
    ] {
        let cfg = ExecutionConfig {
            memory_limit_bytes: memory,
            ..ExecutionConfig::default()
                .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 3 })
        };
        let planner = PhysicalPlanner::new(&cfg, &catalog);
        let input = values("k", &nums);
        let query = L::TopN {
            input: Box::new(input),
            exprs: keys.clone(),
            fetch,
        };
        let (plan, choices) = planner.plan_with_choices(&query, 3, true).unwrap();
        let trace = choices.join("\n");
        assert!(
            trace.contains(&format!("-> {winner}"))
                && trace.contains("work=")
                && trace.contains("delivered distribution=Single"),
            "{trace}"
        );
        if memory.is_some() && fetch < nums.len() {
            assert!(trace.contains("GatherThenLimit=ineligible"), "{trace}");
        }
        let (batches, _) = Coordinator::execute(&plan, &cfg, &catalog).unwrap();
        let got: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
            .collect();
        let expected: Vec<_> = (1..=9)
            .rev()
            .take(fetch)
            .map(|k| vec![ScalarValue::Int64(k)])
            .collect();
        assert_eq!(got, expected);
    }
}

#[test]
fn bounded_property_memo_reuses_proofs_and_falls_back_deterministically() {
    let cfg = ExecutionConfig::default();
    let catalog = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);
    let key = SortExpr::new(col("k"), true, false);
    let top = |fetch| L::TopN {
        input: Box::new(values("k", &[4, 9, 2])),
        exprs: vec![key.clone()],
        fetch,
    };
    let mut inputs = vec![top(1), top(1)];
    inputs.extend((2..=18).map(top));
    let query = L::Union {
        inputs,
        all: true,
        schema: fields(&["k"]),
    };
    let (p, trace) = planner.plan_with_choices(&query, 1, true).unwrap();
    let repeated = planner.plan_with_choices(&query, 1, true).unwrap().1;
    assert_eq!(trace, repeated);
    assert_eq!(
        trace
            .iter()
            .filter(|s| s.starts_with("physical memo hit"))
            .count(),
        1
    );
    assert_eq!(
        trace
            .iter()
            .filter(|s| s.starts_with("physical search limit"))
            .count(),
        2
    );
    let (batches, _) = Coordinator::execute(&p, &cfg, &catalog).unwrap();
    let rows: usize = batches.iter().map(|b| b.num_rows).sum();
    assert_eq!(rows, 2 + 2 + 16 * 3);
}

#[test]
fn physical_filter_rows_uses_group_key_ndv_for_final_hash_agg() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert("t".into(), Arc::new(Stats(schema.clone())));
    let scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema.clone()),
    };
    let agg_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("cnt", DataType::Int64, false),
    ]);
    let partial = PhysicalPlan::HashAgg {
        input: Box::new(scan),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![goose_ir::count(col("v"))],
        mode: HashAggMode::Partial,
        schema: agg_schema.clone(),
        default_key_positions: vec![],
        default_groups: vec![],
    };
    let final_agg = PhysicalPlan::HashAgg {
        input: Box::new(partial),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![goose_ir::count(col("v"))],
        mode: HashAggMode::Final,
        schema: agg_schema,
        default_key_positions: vec![],
        default_groups: vec![],
    };
    let est = cardinality::estimated_filter_rows(&final_agg, &catalog).unwrap();
    assert!(
        est <= 150.0,
        "expected grouped Final HashAgg estimate near NDV=100, got {est}"
    );
}
