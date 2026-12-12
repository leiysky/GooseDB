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

use LogicalPlan as L;
use goose_io::IoMorsel;
use goose_io::ScanPlanStats;
use goose_ir::SetOp;
use goose_ir::lit;
use goose_vector::RowVector;

use super::*;
use crate::Coordinator;
use crate::config::ExecutionMode;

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
        cardinality::estimated_scan_rows(&scan, &catalog),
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
    assert_eq!(cardinality::estimated_scan_rows(&scan, &catalog), Some(5.));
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
    use goose_io::ParquetTableSource;
    use goose_io::write_parquet_file;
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
            super::filter_lineage::published_group_key(&group, 0, &catalog),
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
        if let L::Join { schema, .. } = &mut logical
            && kind == JoinType::LeftSemi
        {
            *schema = fields(&["fk"])
        }
        let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
        assert!(
            plan.display_tree()
                .contains("ShuffleExchangeExec: Broadcast")
        );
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
        if let crate::ProfileOperatorKind::Scan { table_name } = &node.kind
            && node.rf_meta.applied_producer_join_ids.contains(&0)
        {
            assert_eq!(
                node.metrics.rows_out, 65,
                "exchange membership on {table_name}"
            );
            reached.insert(table_name.as_str());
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
    assert!(
        !PhysicalPlanner::new(&distributed, &catalog)
            .plan(&plan)
            .unwrap()
            .display_tree()
            .contains("Broadcast")
    );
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

#[test]
fn distinct_set_operations_lower_to_parallel_null_safe_joins_while_bag_ops_stay_setop() {
    use goose_ir::next_column_id;
    let schema = |a: &str, b: &str| {
        Schema::new(vec![
            Field::new(a, DataType::Utf8, true).with_id(next_column_id()),
            Field::new(b, DataType::Int64, true).with_id(next_column_id()),
        ])
    };
    let s1 = schema("l_name", "l_id");
    let s2 = schema("r_name", "r_id");
    let s3 = schema("w_name", "w_id");
    let out1 = schema("l_name", "l_id");
    let out2 = schema("l_name", "l_id");

    let mk_vals = |s: &Schema, rows: &[(&str, i64)]| L::Values {
        schema: s.clone(),
        rows: rows
            .iter()
            .map(|&(k, v)| vec![ScalarValue::Utf8(k.into()), ScalarValue::Int64(v)])
            .collect(),
    };
    let cfg = ExecutionConfig::default();
    let catalog = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    // 1. Chained 3-way EXCEPT/INTERSECT with Distinct inputs (DS87/DS38 shape): must lower to
    //    LeftAnti/LeftSemi HashJoin with null_equals_null=[true, true] and zero extra post-join
    //    Distinct nodes.
    for (op, expected_join) in [
        (SetOp::Except, JoinType::LeftAnti),
        (SetOp::Intersect, JoinType::LeftSemi),
    ] {
        let a = L::Distinct {
            input: Box::new(mk_vals(&s1, &[("a", 1), ("a", 1), ("b", 2), ("c", 3)])),
        };
        let b = L::Distinct {
            input: Box::new(mk_vals(&s2, &[("b", 2), ("b", 2)])),
        };
        let c = L::Distinct {
            input: Box::new(mk_vals(&s3, &[("c", 3), ("c", 3)])),
        };
        let inner = L::SetOperation {
            inputs: vec![a, b],
            op,
            all: false,
            schema: out1.clone(),
        };
        let outer = L::SetOperation {
            inputs: vec![inner, c],
            op,
            all: false,
            schema: out2.clone(),
        };
        let plan = planner.plan(&outer).unwrap();
        let mut joins = 0usize;
        let mut distincts = 0usize;
        let mut setops = 0usize;
        plan.visit(&mut |node| match node {
            PhysicalPlan::HashJoin {
                join_type,
                null_equals_null,
                ..
            } => {
                assert_eq!(*join_type, expected_join);
                assert_eq!(null_equals_null, &[true, true]);
                joins += 1;
            }
            PhysicalPlan::Distinct { .. } => distincts += 1,
            PhysicalPlan::SetOperation { .. } => setops += 1,
            _ => {}
        });
        assert_eq!(setops, 0, "all=false {op:?} must not use SetOperation");
        assert_eq!(joins, 2, "3-way {op:?} should produce 2 parallel joins");
        assert_eq!(
            distincts, 3,
            "provably distinct left inputs must not add post-join Distinct"
        );
    }

    // 2. Non-distinct left input must add a post-join Distinct.
    let non_distinct = L::SetOperation {
        inputs: vec![
            mk_vals(&s1, &[("a", 1), ("a", 1), ("b", 2)]),
            mk_vals(&s2, &[("b", 2)]),
        ],
        op: SetOp::Except,
        all: false,
        schema: out1.clone(),
    };
    let plan = planner.plan(&non_distinct).unwrap();
    let mut distincts = 0usize;
    plan.visit(&mut |node| {
        if matches!(node, PhysicalPlan::Distinct { .. }) {
            distincts += 1;
        }
    });
    assert_eq!(distincts, 1);

    // 3. EXCEPT ALL / INTERSECT ALL (all=true) must stay PhysicalPlan::SetOperation and preserve
    //    exact bag multiplicity.
    for (op, expected_rows) in [(SetOp::Except, 2usize), (SetOp::Intersect, 1usize)] {
        let bag = L::SetOperation {
            inputs: vec![
                mk_vals(&s1, &[("a", 1), ("a", 1), ("b", 2)]),
                mk_vals(&s2, &[("a", 1)]),
            ],
            op,
            all: true,
            schema: out1.clone(),
        };
        let plan = planner.plan(&bag).unwrap();
        assert!(
            matches!(plan, PhysicalPlan::SetOperation { all: true, .. }),
            "{op:?} ALL must keep PhysicalPlan::SetOperation"
        );
        let (batches, _) = Coordinator::execute(&plan, &cfg, &catalog).unwrap();
        let total: usize = batches.iter().map(RowVector::active_rows).sum();
        assert_eq!(total, expected_rows, "{op:?} ALL bag count mismatch");
    }
}

#[test]
fn lowered_set_operations_handle_nulls_duplicates_empty_left_and_all_null_right() {
    use goose_ir::next_column_id;
    let mk_schema = |a: &str, b: &str| {
        Schema::new(vec![
            Field::new(a, DataType::Utf8, true).with_id(next_column_id()),
            Field::new(b, DataType::Int64, true).with_id(next_column_id()),
        ])
    };
    let row = |s: Option<&str>, v: Option<i64>| {
        vec![
            s.map_or(ScalarValue::Null(DataType::Utf8), |x| {
                ScalarValue::Utf8(x.into())
            }),
            v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
        ]
    };
    let collect_sorted = |batches: Vec<RowVector>| {
        let mut out = Vec::new();
        for b in batches {
            let b = b.compact();
            for r in 0..b.num_rows {
                let c0 = match b.column(0).get_scalar(r) {
                    ScalarValue::Null(_) => None,
                    ScalarValue::Utf8(s) => Some(s),
                    other => panic!("unexpected col0 {other:?}"),
                };
                let c1 = match b.column(1).get_scalar(r) {
                    ScalarValue::Null(_) => None,
                    ScalarValue::Int64(v) => Some(v),
                    other => panic!("unexpected col1 {other:?}"),
                };
                out.push((c0, c1));
            }
        }
        out.sort();
        out
    };

    let modes = [
        ExecutionMode::Local,
        ExecutionMode::DistributedInProcess { num_workers: 4 },
    ];
    let catalog = HashMap::new();

    for mode in modes {
        let cfg = ExecutionConfig::default().with_execution_mode(mode);
        let planner = PhysicalPlanner::new(&cfg, &catalog);

        let run_case = |op: SetOp,
                        left_rows: Vec<Vec<ScalarValue>>,
                        right_rows: Vec<Vec<ScalarValue>>,
                        wrap_distinct: bool| {
            let ls = mk_schema("l_k", "l_v");
            let rs = mk_schema("r_k", "r_v");
            let os = mk_schema("l_k", "l_v");
            let mut l = L::Values {
                schema: ls,
                rows: left_rows,
            };
            let mut r = L::Values {
                schema: rs,
                rows: right_rows,
            };
            if wrap_distinct {
                l = L::Distinct { input: Box::new(l) };
                r = L::Distinct { input: Box::new(r) };
            }
            let plan = planner
                .plan(&L::SetOperation {
                    inputs: vec![l, r],
                    op,
                    all: false,
                    schema: os,
                })
                .unwrap();
            let (batches, _) = Coordinator::execute(&plan, &cfg, &catalog).unwrap();
            collect_sorted(batches)
        };

        // Case 1: NULL == NULL, left duplicates, right duplicates (both raw and Distinct-wrapped).
        for wrap in [false, true] {
            let left = vec![
                row(Some("a"), Some(1)),
                row(Some("a"), Some(1)),
                row(Some("a"), None),
                row(Some("a"), None),
                row(None, Some(2)),
                row(None, None),
                row(None, None),
                row(Some("b"), Some(3)),
            ];
            let right = vec![
                row(Some("a"), None),
                row(Some("a"), None),
                row(None, None),
                row(None, None),
                row(Some("c"), Some(9)),
            ];
            assert_eq!(
                run_case(SetOp::Except, left.clone(), right.clone(), wrap),
                vec![
                    (None, Some(2)),
                    (Some("a".into()), Some(1)),
                    (Some("b".into()), Some(3)),
                ],
                "EXCEPT null/dup mismatch (wrap={wrap})"
            );
            assert_eq!(
                run_case(SetOp::Intersect, left, right, wrap),
                vec![(None, None), (Some("a".into()), None)],
                "INTERSECT null/dup mismatch (wrap={wrap})"
            );
        }

        // Case 2: Empty left input.
        let right_nonempty = vec![row(Some("a"), Some(1)), row(None, None)];
        assert!(run_case(SetOp::Except, vec![], right_nonempty.clone(), false).is_empty());
        assert!(run_case(SetOp::Intersect, vec![], right_nonempty, false).is_empty());

        // Case 3: Right side has ONLY all-NULL keys.
        let left_with_null = vec![
            row(Some("x"), Some(1)),
            row(None, Some(1)),
            row(None, None),
            row(None, None),
        ];
        let left_without_all_null = vec![row(Some("x"), Some(1)), row(None, Some(1))];
        let right_all_null = vec![row(None, None), row(None, None)];
        assert_eq!(
            run_case(
                SetOp::Except,
                left_with_null.clone(),
                right_all_null.clone(),
                false
            ),
            vec![(None, Some(1)), (Some("x".into()), Some(1))]
        );
        assert_eq!(
            run_case(
                SetOp::Intersect,
                left_with_null,
                right_all_null.clone(),
                false
            ),
            vec![(None, None)]
        );
        assert!(
            run_case(
                SetOp::Intersect,
                left_without_all_null,
                right_all_null,
                false
            )
            .is_empty()
        );
    }
}

#[test]
fn lowered_set_operations_spill_under_tight_memory_preserving_null_equality() {
    use goose_ir::next_column_id;
    let dir = std::env::temp_dir().join(format!("goose-setop-spill-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let mk_schema = |a: &str, b: &str| {
        Schema::new(vec![
            Field::new(a, DataType::Utf8, true).with_id(next_column_id()),
            Field::new(b, DataType::Int64, true).with_id(next_column_id()),
        ])
    };
    let make_rows = |range: std::ops::Range<i64>, include_nulls: bool| {
        let mut rows: Vec<Vec<ScalarValue>> = range
            .map(|i| {
                vec![
                    ScalarValue::Utf8(format!("payload-{i:06}-{}", "x".repeat(48))),
                    ScalarValue::Int64(i),
                ]
            })
            .collect();
        if include_nulls {
            rows.push(vec![
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Null(DataType::Int64),
            ]);
            rows.push(vec![
                ScalarValue::Utf8("null-right-key".into()),
                ScalarValue::Null(DataType::Int64),
            ]);
        }
        rows
    };

    let cfg = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_memory_limit_bytes(Some(512 * 1024));
    let catalog = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    // Left: 0..2000 + 2 null rows (2002 distinct); Right: 1000..3000 + same 2 null rows (2002
    // rows). EXCEPT => 0..1000 (1000 rows, no null rows); INTERSECT => 1000..2000 + 2 null rows
    // (1002 rows).
    for (op, expected_rows) in [
        (SetOp::Except, make_rows(0..1000, false)),
        (SetOp::Intersect, make_rows(1000..2000, true)),
    ] {
        let ls = mk_schema("lk", "lv");
        let rs = mk_schema("rk", "rv");
        let os = mk_schema("lk", "lv");
        let logical = L::SetOperation {
            inputs: vec![
                L::Distinct {
                    input: Box::new(L::Values {
                        schema: ls,
                        rows: make_rows(0..2000, true),
                    }),
                },
                L::Distinct {
                    input: Box::new(L::Values {
                        schema: rs,
                        rows: make_rows(1000..3000, true),
                    }),
                },
            ],
            op,
            all: false,
            schema: os,
        };
        let plan = planner.plan(&logical).unwrap();
        let spill_rt: Arc<dyn goose_vector::SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(dir.clone()));
        let ctx =
            crate::engine::ExecutionContext::local(&cfg, &catalog).with_spill_runtime(spill_rt);
        let (batches, profile) = crate::engine::execute_physical_plan(&plan, &ctx).unwrap();
        let mut actual: Vec<Vec<ScalarValue>> = Vec::new();
        for b in batches {
            let b = b.compact();
            for r in 0..b.num_rows {
                actual.push(vec![b.column(0).get_scalar(r), b.column(1).get_scalar(r)]);
            }
        }
        let mut expected = expected_rows;
        actual.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        assert_eq!(actual, expected, "spilled {op:?} result rows mismatch");
        assert!(
            profile.aggregate_spilled_bytes() > 0,
            "expected tight 512 KiB pool to exercise Grace spill for {op:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tiny_dimension_join_stays_broadcast_across_worker_widths() {
    let catalog = HashMap::new();
    // 25 rows x 5 rows (nation x region shape): without per-worker repartition
    // overhead, build * (w - 1) exceeds lbytes + rbytes at w = 8.
    let nation = values("k", &(0..25).collect::<Vec<_>>());
    let region = values("k", &[0, 1, 2, 3, 4]);
    let logical = join(nation, region, JoinType::Inner);
    for num_workers in [2, 4, 8, 16, 64] {
        let cfg = ExecutionConfig::default()
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers });
        let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
        let tree = plan.display_tree();
        assert_eq!(
            tree.matches("ShuffleExchangeExec: Broadcast").count(),
            1,
            "expected Broadcast at {num_workers}w:\n{tree}"
        );
        assert_eq!(
            tree.matches("ShuffleExchangeExec: Hash").count(),
            0,
            "unexpected Hash repartition at {num_workers}w:\n{tree}"
        );
    }
    // Disabling broadcast still forces hash repartition.
    let mut no_bcast = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    no_bcast.broadcast_threshold_bytes = 0;
    let plan = PhysicalPlanner::new(&no_bcast, &catalog)
        .plan(&logical)
        .unwrap();
    let tree = plan.display_tree();
    assert_eq!(tree.matches("ShuffleExchangeExec: Broadcast").count(), 0);
    assert_eq!(tree.matches("ShuffleExchangeExec: Hash").count(), 2);
}

struct MockTable {
    name: &'static str,
    schema: Schema,
    rows: u64,
    bytes: u64,
    ndvs: Vec<(&'static str, u64)>,
    eq_rows: Vec<(&'static str, f64)>,
}

impl TableSource for MockTable {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn name(&self) -> &str {
        self.name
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
    fn estimated_distinct_count(&self, col: &str) -> Option<u64> {
        self.ndvs.iter().find(|(c, _)| *c == col).map(|(_, n)| *n)
    }
    fn estimated_equality_rows(&self, col: &str, _: &ScalarValue) -> Option<f64> {
        self.eq_rows
            .iter()
            .find(|(c, _)| *c == col)
            .map(|(_, n)| *n)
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

#[test]
fn filtered_superset_pk_join_does_not_broadcast_while_base_scan_broadcasts() {
    let sales_schema = fields(&["ss_date_sk", "ss_cust_sk", "ss_item_sk"]);
    let date_schema = fields(&["d_date_sk", "d_year"]);
    let cust_schema = fields(&["c_cust_sk", "c_flag"]);
    let item_schema = fields(&["i_item_sk", "i_cat"]);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "sales".into(),
            Arc::new(MockTable {
                name: "sales",
                schema: sales_schema.clone(),
                rows: 288_000_000,
                bytes: 6_900_000_000,
                ndvs: vec![
                    ("ss_date_sk", 1_823),
                    ("ss_cust_sk", 2_000_000),
                    ("ss_item_sk", 204_000),
                ],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
        (
            "date_dim".into(),
            Arc::new(MockTable {
                name: "date_dim",
                schema: date_schema.clone(),
                rows: 73_049,
                bytes: 1_200_000,
                ndvs: vec![("d_date_sk", 73_049), ("d_year", 200)],
                eq_rows: vec![("d_year", 365.0)],
            }) as Arc<dyn TableSource>,
        ),
        (
            "customer".into(),
            Arc::new(MockTable {
                name: "customer",
                schema: cust_schema.clone(),
                rows: 2_000_000,
                bytes: 48_000_000,
                ndvs: vec![("c_cust_sk", 2_000_000)],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
        (
            "item".into(),
            Arc::new(MockTable {
                name: "item",
                schema: item_schema.clone(),
                rows: 204_000,
                bytes: 18_000_000,
                ndvs: vec![("i_item_sk", 204_000)],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
    ]);

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    // (sales JOIN filtered(date_dim)) JOIN customer: sales x date_dim estimates ~57.6M rows
    // (~920 MiB), so only date_dim broadcasts; the outer customer join hash-repartitions.
    let mut date_scan = TableScanSpec::new("date_dim", date_schema.clone());
    date_scan.filters.push(goose_ir::binary(
        col("d_year"),
        goose_ir::BinaryOp::Eq,
        lit(2000i64),
    ));
    let sales_scan = L::TableScan(TableScanSpec::new("sales", sales_schema.clone()));
    let sales_date_schema = Schema::new(
        sales_schema
            .fields
            .iter()
            .chain(date_schema.fields.iter())
            .cloned()
            .collect(),
    );
    let sales_date = L::Join {
        left: Box::new(sales_scan.clone()),
        right: Box::new(L::TableScan(date_scan)),
        join_type: JoinType::Inner,
        on: vec![(col("ss_date_sk"), col("d_date_sk"))],
        filter: None,
        schema: sales_date_schema.clone(),
    };
    let outer_schema = Schema::new(
        sales_date_schema
            .fields
            .iter()
            .chain(cust_schema.fields.iter())
            .cloned()
            .collect(),
    );
    let outer = L::Join {
        left: Box::new(sales_date),
        right: Box::new(L::TableScan(TableScanSpec::new(
            "customer",
            cust_schema.clone(),
        ))),
        join_type: JoinType::Inner,
        on: vec![(col("ss_cust_sk"), col("c_cust_sk"))],
        filter: None,
        schema: outer_schema,
    };
    let plan = planner.plan(&outer).unwrap();
    let tree = plan.display_tree();
    assert_eq!(
        tree.matches("ShuffleExchangeExec: Broadcast").count(),
        1,
        "only date_dim should broadcast, never (sales x date_dim):\n{tree}"
    );
    assert_eq!(
        tree.matches("ShuffleExchangeExec: Hash").count(),
        2,
        "outer customer join should hash-repartition both sides:\n{tree}"
    );

    // Direct 18 MiB base scan (`item`) still broadcasts under the 32 MiB threshold.
    let item_join_schema = Schema::new(
        sales_schema
            .fields
            .iter()
            .chain(item_schema.fields.iter())
            .cloned()
            .collect(),
    );
    let item_join = L::Join {
        left: Box::new(sales_scan),
        right: Box::new(L::TableScan(TableScanSpec::new("item", item_schema))),
        join_type: JoinType::Inner,
        on: vec![(col("ss_item_sk"), col("i_item_sk"))],
        filter: None,
        schema: item_join_schema,
    };
    let item_tree = planner.plan(&item_join).unwrap().display_tree();
    assert_eq!(
        item_tree.matches("ShuffleExchangeExec: Broadcast").count(),
        1,
        "expected 18 MiB base scan `item` to broadcast:\n{item_tree}"
    );
}

#[test]
fn multi_key_join_aligns_on_preferred_high_ndv_subset_and_elides_agg_exchange() {
    let sales_schema = fields(&["ss_ticket", "ss_item", "ss_cust", "ss_year", "ss_qty"]);
    let ret_schema = fields(&["sr_ticket", "sr_item", "sr_year"]);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "sales".into(),
            Arc::new(MockTable {
                name: "sales",
                schema: sales_schema.clone(),
                rows: 100_000_000,
                bytes: 4_000_000_000,
                ndvs: vec![
                    ("ss_ticket", 24_000_000),
                    ("ss_item", 204_000),
                    ("ss_cust", 2_000_000),
                    ("ss_year", 5),
                    ("ss_qty", 100),
                ],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
        (
            "returns".into(),
            Arc::new(MockTable {
                name: "returns",
                schema: ret_schema.clone(),
                rows: 20_000_000,
                bytes: 480_000_000,
                ndvs: vec![
                    ("sr_ticket", 17_000_000),
                    ("sr_item", 204_000),
                    ("sr_year", 5),
                ],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
    ]);

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    // High-NDV shared key `ss_item` (204K >= 64): LeftAnti hashes on `[ss_item]` / `[sr_item]`
    // and downstream Aggregate runs as `HashAggExec (Single)` with zero Partial / Exchange.
    let anti = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new(
            "sales",
            sales_schema.clone(),
        ))),
        right: Box::new(L::TableScan(TableScanSpec::new(
            "returns",
            ret_schema.clone(),
        ))),
        join_type: JoinType::LeftAnti,
        on: vec![
            (col("ss_ticket"), col("sr_ticket")),
            (col("ss_item"), col("sr_item")),
        ],
        filter: None,
        schema: sales_schema.clone(),
    };
    let agg_schema = Schema::new(vec![
        Field::new("ss_year", DataType::Int64, false),
        Field::new("ss_item", DataType::Int64, false),
        Field::new("ss_cust", DataType::Int64, false),
        Field::new("total_qty", DataType::Int64, true),
    ]);
    let agg = L::Aggregate {
        input: Box::new(anti),
        group_exprs: vec![col("ss_year"), col("ss_item"), col("ss_cust")],
        aggr_exprs: vec![Expr::Aggregate {
            func: goose_ir::AggFunc::Sum,
            args: vec![col("ss_qty")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
        }],
        default_groups: vec![],
        schema: agg_schema.clone(),
    };
    let tree = planner.plan(&agg).unwrap().display_tree();
    assert!(
        tree.contains("HashAggExec (Single)"),
        "expected co-located Single HashAgg:\n{tree}"
    );
    assert!(
        !tree.contains("HashAggExec (Partial)"),
        "unexpected Partial HashAgg:\n{tree}"
    );
    assert!(
        tree.contains("ShuffleExchangeExec: Hash([ss_item], 8)")
            && tree.contains("ShuffleExchangeExec: Hash([sr_item], 8)"),
        "expected join to align on high-NDV subset [item]:\n{tree}"
    );

    // Negative guard: low-NDV shared key `ss_year` (NDV=5 < 64) must NOT be chosen as a subset.
    let low_ndv_anti = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new(
            "sales",
            sales_schema.clone(),
        ))),
        right: Box::new(L::TableScan(TableScanSpec::new("returns", ret_schema))),
        join_type: JoinType::LeftAnti,
        on: vec![
            (col("ss_ticket"), col("sr_ticket")),
            (col("ss_year"), col("sr_year")),
        ],
        filter: None,
        schema: sales_schema,
    };
    let low_ndv_agg = L::Aggregate {
        input: Box::new(low_ndv_anti),
        group_exprs: vec![col("ss_year"), col("ss_item"), col("ss_cust")],
        aggr_exprs: vec![Expr::Aggregate {
            func: goose_ir::AggFunc::Sum,
            args: vec![col("ss_qty")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
        }],
        default_groups: vec![],
        schema: agg_schema,
    };
    let low_tree = planner.plan(&low_ndv_agg).unwrap().display_tree();
    assert!(
        low_tree.contains("ShuffleExchangeExec: Hash([ss_ticket, ss_year], 8)"),
        "low-NDV key must not be used as join hash subset:\n{low_tree}"
    );
    assert!(
        low_tree.contains("HashAggExec (Partial)"),
        "expected two-phase agg when join cannot safely align on low-NDV key:\n{low_tree}"
    );
}

#[test]
fn shared_cte_union_infers_join_key_preference_and_colocates_self_join() {
    let sales_schema = Schema::new(vec![
        Field::new("s_cid", DataType::Utf8, false),
        Field::new("s_year", DataType::Int64, false),
        Field::new("s_amt", DataType::Int64, false),
    ]);
    let web_schema = Schema::new(vec![
        Field::new("w_cid", DataType::Utf8, false),
        Field::new("w_year", DataType::Int64, false),
        Field::new("w_amt", DataType::Int64, false),
    ]);
    // Intentionally omit `distinct_estimate` for Utf8 `s_cid` / `w_cid` to exercise
    // the table-row sqrt fallback in `preferred_key_domain`.
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "sales".into(),
            Arc::new(MockTable {
                name: "sales",
                schema: sales_schema.clone(),
                rows: 20_000_000,
                bytes: 800_000_000,
                ndvs: vec![("s_year", 5)],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
        (
            "web".into(),
            Arc::new(MockTable {
                name: "web",
                schema: web_schema.clone(),
                rows: 10_000_000,
                bytes: 400_000_000,
                ndvs: vec![("w_year", 5)],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
    ]);

    let make_branch = |table: &str, sc: &Schema, cid: &str, yr: &str, amt: &str| {
        let out = Schema::new(vec![
            Field::new("cid", DataType::Utf8, false),
            Field::new("yr", DataType::Int64, false),
            Field::new("total", DataType::Int64, true),
        ]);
        L::Aggregate {
            input: Box::new(L::TableScan(TableScanSpec::new(table, sc.clone()))),
            group_exprs: vec![col(cid), col(yr)],
            aggr_exprs: vec![Expr::Aggregate {
                func: goose_ir::AggFunc::Sum,
                args: vec![col(amt)],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
            }],
            default_groups: vec![],
            schema: out,
        }
    };

    let cte_schema = Schema::new(vec![
        Field::new("cid", DataType::Utf8, false),
        Field::new("yr", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
    ]);
    let cte_plan = L::Union {
        inputs: vec![
            make_branch("sales", &sales_schema, "s_cid", "s_year", "s_amt"),
            make_branch("web", &web_schema, "w_cid", "w_year", "w_amt"),
        ],
        all: true,
        schema: cte_schema.clone(),
    };
    let ref_a = L::SubqueryAlias {
        input: Box::new(L::Filter {
            input: Box::new(L::CteRef {
                id: 1,
                schema: cte_schema.clone(),
            }),
            predicate: goose_ir::binary(col("yr"), goose_ir::BinaryOp::Eq, lit(2001i64)),
        }),
        alias: "a".into(),
        schema: cte_schema.with_qualifier("a"),
    };
    let ref_b = L::SubqueryAlias {
        input: Box::new(L::Filter {
            input: Box::new(L::CteRef {
                id: 1,
                schema: cte_schema.clone(),
            }),
            predicate: goose_ir::binary(col("yr"), goose_ir::BinaryOp::Eq, lit(2002i64)),
        }),
        alias: "b".into(),
        schema: cte_schema.with_qualifier("b"),
    };
    let body_schema = Schema::new(
        cte_schema
            .with_qualifier("a")
            .fields
            .into_iter()
            .chain(cte_schema.with_qualifier("b").fields)
            .collect(),
    );
    let logical = L::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            plan: cte_plan,
            materialized: false,
        }],
        body: Box::new(L::Join {
            left: Box::new(ref_a),
            right: Box::new(ref_b),
            join_type: JoinType::Inner,
            on: vec![(col("cid"), col("cid"))],
            filter: None,
            schema: body_schema,
        }),
    };

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
    let tree = plan.display_tree();
    assert_eq!(
        tree.matches("ShuffleExchangeExec: Hash([s_cid], 8)")
            .count()
            + tree
                .matches("ShuffleExchangeExec: Hash([w_cid], 8)")
                .count(),
        2,
        "expected both CTE Union branches to hash on single join key cid:\n{tree}"
    );
    // Body self-join must require zero extra exchanges beyond the 2 inside the CTE.
    assert_eq!(
        tree.matches("ShuffleExchangeExec: Hash").count(),
        2,
        "expected zero exchanges on co-located CTE self-join in Body:\n{tree}"
    );
}

#[test]
fn window_partition_limit_pushes_partial_prefix_before_exchange() {
    let schema = fields(&["cat", "score"]);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "t".into(),
        Arc::new(MockTable {
            name: "t",
            schema: schema.clone(),
            rows: 1_000_000,
            bytes: 16_000_000,
            ndvs: vec![("cat", 10), ("score", 100_000)],
            eq_rows: vec![],
        }) as Arc<dyn TableSource>,
    )]);
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    let rank_expr = goose_ir::WindowExpr {
        func: goose_ir::WindowFunc::Rank,
        args: vec![],
        partition_by: vec![col("cat")],
        order_by: vec![goose_ir::SortExpr::new(col("score"), false, false)],
        frame: None,
        filter: None,
        output_name: "rk".into(),
        data_type: DataType::Int64,
    };
    let out_schema =
        goose_ir::WindowExpr::stage_schema(std::slice::from_ref(&rank_expr), Some(10), &schema)
            .unwrap();
    let scan = L::TableScan(TableScanSpec::new("t", schema.clone()));

    // Positive: bounded ranking window over unpartitioned input pushes WindowExec (Partial).
    let bounded = L::Window {
        input: Box::new(scan.clone()),
        window_exprs: vec![rank_expr.clone()],
        partition_limit: Some(10),
        schema: out_schema.clone(),
    };
    let tree = planner.plan(&bounded).unwrap().display_tree();
    assert!(
        tree.contains("WindowExec (Partial)")
            && tree.contains("ShuffleExchangeExec: Hash([cat], 8)"),
        "expected pre-exchange partial window prefix:\n{tree}"
    );
    assert!(
        tree.find("ShuffleExchangeExec: Hash([cat], 8)").unwrap()
            < tree.find("WindowExec (Partial)").unwrap(),
        "partial window must sit below exchange:\n{tree}"
    );

    // Negative 1: unbounded window must not insert partial window.
    let unbounded = L::Window {
        input: Box::new(scan.clone()),
        window_exprs: vec![rank_expr.clone()],
        partition_limit: None,
        schema: out_schema.clone(),
    };
    let unbounded_tree = planner.plan(&unbounded).unwrap().display_tree();
    assert!(
        !unbounded_tree.contains("WindowExec (Partial)"),
        "unbounded window must not push partial window:\n{unbounded_tree}"
    );

    // Negative 2: mixed rank + aggregate window stage must not push partial window.
    let sum_win = goose_ir::WindowExpr {
        func: goose_ir::WindowFunc::Sum,
        args: vec![col("score")],
        partition_by: vec![col("cat")],
        order_by: vec![goose_ir::SortExpr::new(col("score"), false, false)],
        frame: None,
        filter: None,
        output_name: "running_sum".into(),
        data_type: DataType::Int64,
    };
    let mixed_exprs = vec![rank_expr, sum_win];
    let mixed_schema = goose_ir::WindowExpr::stage_schema(&mixed_exprs, Some(10), &schema).unwrap();
    let mixed = L::Window {
        input: Box::new(scan),
        window_exprs: mixed_exprs,
        partition_limit: Some(10),
        schema: mixed_schema,
    };
    let mixed_tree = planner.plan(&mixed).unwrap().display_tree();
    assert!(
        !mixed_tree.contains("WindowExec (Partial)"),
        "non-rank window stage must not push partial window:\n{mixed_tree}"
    );
}

#[test]
fn distributed_prefix_rollup_splits_lower_rollup_from_upper_final_merge() {
    let base_schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("k2", DataType::Int64, true),
        Field::new("k3", DataType::Int64, true),
        Field::new("k4", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "fact".into(),
        Arc::new(MockTable {
            name: "fact",
            schema: base_schema.clone(),
            rows: 50_000_000,
            bytes: 2_400_000_000,
            ndvs: vec![
                ("k0", 10),
                ("k1", 200),
                ("k2", 2_000),
                ("k3", 50_000),
                ("k4", 500_000),
            ],
            eq_rows: vec![],
        }) as Arc<dyn TableSource>,
    )]);
    let expand_schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("k2", DataType::Int64, true),
        Field::new("k3", DataType::Int64, true),
        Field::new("k4", DataType::Int64, true),
        Field::new("gid", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let null_i64 = Expr::Literal(ScalarValue::Null(DataType::Int64));
    let projections = vec![
        vec![
            col("k0"),
            col("k1"),
            col("k2"),
            col("k3"),
            col("k4"),
            lit(0i64),
            col("v"),
        ],
        vec![
            col("k0"),
            col("k1"),
            col("k2"),
            col("k3"),
            null_i64.clone(),
            lit(1i64),
            col("v"),
        ],
        vec![
            col("k0"),
            col("k1"),
            col("k2"),
            null_i64.clone(),
            null_i64.clone(),
            lit(2i64),
            col("v"),
        ],
        vec![
            col("k0"),
            col("k1"),
            null_i64.clone(),
            null_i64.clone(),
            null_i64.clone(),
            lit(3i64),
            col("v"),
        ],
        vec![
            col("k0"),
            null_i64.clone(),
            null_i64.clone(),
            null_i64.clone(),
            null_i64.clone(),
            lit(4i64),
            col("v"),
        ],
        vec![
            null_i64.clone(),
            null_i64.clone(),
            null_i64.clone(),
            null_i64.clone(),
            null_i64,
            lit(5i64),
            col("v"),
        ],
    ];
    let expand = L::Expand {
        input: Box::new(L::TableScan(TableScanSpec::new("fact", base_schema))),
        projections,
        schema: expand_schema,
    };
    let out_schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("k2", DataType::Int64, true),
        Field::new("k3", DataType::Int64, true),
        Field::new("k4", DataType::Int64, true),
        Field::new("gid", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
    ]);
    let agg = L::Aggregate {
        input: Box::new(expand),
        group_exprs: vec![
            col("k0"),
            col("k1"),
            col("k2"),
            col("k3"),
            col("k4"),
            col("gid"),
        ],
        aggr_exprs: vec![Expr::Aggregate {
            func: goose_ir::AggFunc::Sum,
            args: vec![col("v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
        }],
        default_groups: vec![vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(5),
        ]],
        schema: out_schema.clone(),
    };

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&agg).unwrap();
    let tree = plan.display_tree();
    assert!(
        tree.contains("WithCtesExec")
            && tree.contains("UnionExec")
            && tree.contains("HashAggExec (Rollup):")
            && tree.contains("ExpandExec: 2 grouping sets")
            && tree.contains("ExpandExec: 4 grouping sets")
            && tree.contains("ShuffleExchangeExec: Hash([k0, k1, k2, k3], 8)"),
        "expected balanced split distributed prefix rollup on [k0, k1, k2, k3]:\n{tree}"
    );

    // Wrapping the same ROLLUP in a bounded ranking Window switches to single-pass
    // RollupPrunedPartial with zero SharedCte / Union and co-located Stage-6 Final+Window.
    let win_schema = out_schema.merge(&Schema::new(vec![Field::new("rk", DataType::Int64, false)]));
    let win = L::Window {
        input: Box::new(agg.clone()),
        window_exprs: vec![goose_ir::WindowExpr {
            func: goose_ir::WindowFunc::Rank,
            args: vec![],
            partition_by: vec![col("k0")],
            order_by: vec![SortExpr::new(col("total"), false, false)],
            frame: None,
            filter: None,
            output_name: "rk".into(),
            data_type: DataType::Int64,
        }],
        partition_limit: Some(5),
        schema: win_schema,
    };
    let pruned_plan = PhysicalPlanner::new(&cfg, &catalog).plan(&win).unwrap();
    let pruned_tree = pruned_plan.display_tree();
    assert!(
        !pruned_tree.contains("WithCtesExec")
            && !pruned_tree.contains("CteRefExec")
            && !pruned_tree.contains("UnionExec")
            && !pruned_tree.contains("WindowExec (Partial)")
            && pruned_tree.contains("HashAggExec (RollupPrunedPartial):")
            && pruned_tree.contains("ShuffleExchangeExec: Hash([k0, k1, k2, k3], 8)")
            && pruned_tree.contains("ShuffleExchangeExec: Hash([k0], 8)")
            && pruned_tree.contains("HashAggExec (Final):"),
        "expected single-pass pruned partial rollup without SharedCte:\n{pruned_tree}"
    );

    // If a Project between ROLLUP and Window computes a fallible non-window expression
    // (e.g. `100 / total`), RollupPrunedPartial must NOT prune rows before that Project runs
    // or a division-by-zero on a low-ranked row would be silently swallowed.
    let proj_schema = out_schema.merge(&Schema::new(vec![Field::new(
        "ratio",
        DataType::Int64,
        true,
    )]));
    let fallible_proj = L::Project {
        input: Box::new(agg),
        exprs: vec![
            col("k0"),
            col("k1"),
            col("k2"),
            col("k3"),
            col("k4"),
            col("gid"),
            col("total"),
            goose_ir::binary(
                Expr::Literal(ScalarValue::Int64(100)),
                goose_ir::BinaryOp::Div,
                col("total"),
            ),
        ],
        schema: proj_schema.clone(),
    };
    let fallible_win = L::Window {
        input: Box::new(fallible_proj),
        window_exprs: vec![goose_ir::WindowExpr {
            func: goose_ir::WindowFunc::Rank,
            args: vec![],
            partition_by: vec![col("k0")],
            order_by: vec![SortExpr::new(col("total"), false, false)],
            frame: None,
            filter: None,
            output_name: "rk".into(),
            data_type: DataType::Int64,
        }],
        partition_limit: Some(5),
        schema: proj_schema.merge(&Schema::new(vec![Field::new("rk", DataType::Int64, false)])),
    };
    let fallible_tree = PhysicalPlanner::new(&cfg, &catalog)
        .plan(&fallible_win)
        .unwrap()
        .display_tree();
    assert!(
        !fallible_tree.contains("HashAggExec (RollupPrunedPartial):"),
        "fallible Project above ROLLUP must not fuse into RollupPrunedPartial:\n{fallible_tree}"
    );
}

#[test]
fn distributed_mixed_and_multi_distinct_aggregates_use_three_stage_plan() {
    let table_schema = Schema::new(vec![
        Field::new("grp", DataType::Int64, true),
        Field::new("p0", DataType::Decimal(7, 2), true),
        Field::new("p1", DataType::Decimal(7, 2), true),
        Field::new("tag", DataType::Utf8, true),
    ]);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "t".to_string(),
        Arc::new(MockTable {
            name: "t",
            schema: table_schema.clone(),
            rows: 20_000_000,
            bytes: 1_000_000_000,
            ndvs: vec![("grp", 100), ("p0", 1_000), ("p1", 1_000), ("tag", 500)],
            eq_rows: vec![],
        }) as Arc<dyn TableSource>,
    )]);
    let scan = L::TableScan(TableScanSpec::new("t", table_schema));

    // 1. Global multi-DISTINCT + mixed AVG/COUNT (DS28 shape): must NOT gather raw rows via
    //    `HashAggExec (Single) <- ShuffleExchangeExec: Single`.
    let out_schema = Schema::new(vec![
        Field::new("avg0", DataType::Float64, true),
        Field::new("cnt0", DataType::Int64, false),
        Field::new("cd0", DataType::Int64, false),
        Field::new("cd1", DataType::Int64, false),
        Field::new("cd_tag", DataType::Int64, false),
    ]);
    let agg = L::Aggregate {
        input: Box::new(scan.clone()),
        group_exprs: vec![],
        aggr_exprs: vec![
            Expr::Aggregate {
                func: goose_ir::AggFunc::Avg,
                args: vec![col("p0")],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Float64,
            },
            Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![col("p0")],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
            },
            Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![col("p0")],
                distinct: true,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
            },
            Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![col("p1")],
                distinct: true,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
            },
            Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![col("tag")],
                distinct: true,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
            },
        ],
        default_groups: vec![],
        schema: out_schema,
    };

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&agg).unwrap();
    let tree = plan.display_tree();
    assert!(
        !tree.contains("HashAggExec (Single)")
            && tree.contains("ExpandExec: 4 grouping sets")
            && tree.contains("FilterExec:")
            && tree.contains("HashAggExec (Partial):")
            && tree.contains("ShuffleExchangeExec: Hash(")
            && tree.contains("HashAggExec (Final):")
            && tree.contains("ProjectExec:"),
        "expected three-stage distributed distinct plan without HashAgg(Single):\n{tree}"
    );

    // 2. Grouped mixed DISTINCT + COUNT(*) (with non-empty GROUP BY): no COALESCE wrapper needed,
    //    no HashAgg(Single), final hash partitioned by `grp`.
    let grp_out = Schema::new(vec![
        Field::new("grp", DataType::Int64, true),
        Field::new("cnt_all", DataType::Int64, false),
        Field::new("cd0", DataType::Int64, false),
    ]);
    let grp_agg = L::Aggregate {
        input: Box::new(scan),
        group_exprs: vec![col("grp")],
        aggr_exprs: vec![
            Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
            },
            Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![col("p0")],
                distinct: true,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
            },
        ],
        default_groups: vec![],
        schema: grp_out,
    };
    let grp_plan = PhysicalPlanner::new(&cfg, &catalog).plan(&grp_agg).unwrap();
    let grp_tree = grp_plan.display_tree();
    assert!(
        !grp_tree.contains("HashAggExec (Single)")
            && !grp_tree.contains("ShuffleExchangeExec: Single")
            && grp_tree.contains("ExpandExec: 2 grouping sets")
            && grp_tree.contains("HashAggExec (Partial):")
            && grp_tree.contains("HashAggExec (Final):"),
        "expected grouped three-stage distributed distinct plan:\n{grp_tree}"
    );
}

#[test]
fn small_preserved_semi_join_builds_the_preserved_rows() {
    use goose_io::MemoryTableSource;
    use goose_ir::BinaryOp;
    use goose_vector::Vector;

    use crate::WorkerNode;
    let l_schema = fields(&["lk", "lv"]);
    let r_schema = fields(&["rk", "rv"]);
    let batch = |schema: &Schema, columns: [Vec<i64>; 2]| {
        let columns = columns
            .into_iter()
            .map(|values| {
                let values: Vec<_> = values.into_iter().map(ScalarValue::Int64).collect();
                Arc::new(Vector::from_scalars(&DataType::Int64, &values).unwrap())
            })
            .collect();
        RowVector::new(Arc::new(schema.clone()), columns).unwrap()
    };
    // Each preserved key appears twice. Keys from 300 have no match, and every
    // matched key repeats on the right with values 0 through 6.
    let left = batch(
        &l_schema,
        [(0..1_000).map(|i| i / 2).collect(), (0..1_000).collect()],
    );
    let right = batch(
        &r_schema,
        [
            (0..20_000).map(|i| i % 300).collect(),
            (0..20_000).map(|i| i % 7).collect(),
        ],
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "small_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "small_l",
                l_schema.clone(),
                vec![left],
            )) as Arc<dyn TableSource>,
        ),
        (
            "big_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "big_r",
                r_schema.clone(),
                vec![right],
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let semi = |filter| L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new(
            "small_l",
            l_schema.clone(),
        ))),
        right: Box::new(L::TableScan(TableScanSpec::new("big_r", r_schema.clone()))),
        join_type: JoinType::LeftSemi,
        on: vec![(col("lk"), col("rk"))],
        filter,
        schema: l_schema.clone(),
    };
    let expected = |rows: std::ops::Range<i64>| {
        rows.map(|i| vec![ScalarValue::Int64(i / 2), ScalarValue::Int64(i)])
            .collect::<Vec<_>>()
    };
    let sorted = |plan: &PhysicalPlan, cfg: &ExecutionConfig| {
        let (batches, _) = Coordinator::execute(plan, cfg, &catalog).unwrap();
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| b.active_indices().map(|i| b.get_row(i)).collect::<Vec<_>>())
            .collect();
        rows.sort_by_key(|row| match row[1] {
            ScalarValue::Int64(value) => value,
            _ => i64::MIN,
        });
        rows
    };
    let local = ExecutionConfig::default();
    let workers = (0..2)
        .map(|_| WorkerNode::start("127.0.0.1:0", local.clone()).unwrap())
        .collect::<Vec<_>>();
    let mut distributed = local
        .clone()
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
        });
    // Without a broadcast, both inputs are hash partitioned on the join key.
    distributed.broadcast_threshold_bytes = 0;
    for cfg in [&local, &distributed] {
        let logical = semi(None);
        let plan = PhysicalPlanner::new(cfg, &catalog).plan(&logical).unwrap();
        let tree = plan.display_tree();
        assert!(tree.contains("HashJoinExec (RightSemi)"), "{tree}");
        assert_eq!(plan.schema(), logical.schema());
        assert_eq!(sorted(&plan, cfg), expected(0..600), "{tree}");

        // A residual keeps the original orientation.
        let filter = goose_ir::binary(col("lv"), BinaryOp::Lt, col("rv"));
        let plan = PhysicalPlanner::new(cfg, &catalog)
            .plan(&semi(Some(filter)))
            .unwrap();
        let tree = plan.display_tree();
        assert!(!tree.contains("RightSemi"), "{tree}");
        assert_eq!(sorted(&plan, cfg), expected(0..6), "{tree}");
    }
}

#[test]
fn local_inner_join_flips_wide_right_subtree_onto_narrow_left_build() {
    use goose_io::MemoryTableSource;
    use goose_vector::TableSource;
    use goose_vector::Vector;

    let left_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("ln", DataType::Utf8, false),
    ]);
    let right_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rp1", DataType::Decimal(19, 2), false),
        Field::new("rp2", DataType::Decimal(19, 2), false),
        Field::new("rp3", DataType::Utf8, false),
        Field::new("rp4", DataType::Utf8, false),
        Field::new("rp5", DataType::Date32, false),
    ]);
    let dim_schema = Schema::new(vec![Field::new("dk", DataType::Int64, false)]);

    let make_int_col = |n: usize| {
        Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n as i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        )
    };
    let make_str_col = |n: usize| {
        Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..n)
                    .map(|i| ScalarValue::Utf8(format!("payload_value_{i:06}")))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        )
    };
    let make_dec_col = |n: usize| {
        Arc::new(
            Vector::from_scalars(
                &DataType::Decimal(19, 2),
                &(0..n as i128)
                    .map(|i| ScalarValue::Decimal128(i * 100, 19, 2))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        )
    };
    let make_date_col = |n: usize| {
        Arc::new(
            Vector::from_scalars(
                &DataType::Date32,
                &(0..n as i32)
                    .map(|i| ScalarValue::Date32(10_000 + i))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        )
    };

    let n_left = 1_000usize;
    let n_right = 1_200usize;
    let left_batch = RowVector::new(
        Arc::new(left_schema.clone()),
        vec![make_int_col(n_left), make_str_col(n_left)],
    )
    .unwrap();
    let right_batch = RowVector::new(
        Arc::new(right_schema.clone()),
        vec![
            make_int_col(n_right),
            make_dec_col(n_right),
            make_dec_col(n_right),
            make_str_col(n_right),
            make_str_col(n_right),
            make_date_col(n_right),
        ],
    )
    .unwrap();
    let dim_batch =
        RowVector::new(Arc::new(dim_schema.clone()), vec![make_int_col(n_left)]).unwrap();

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "narrow_t".into(),
        Arc::new(MemoryTableSource::new(
            "narrow_t",
            left_schema.clone(),
            vec![left_batch],
        )),
    );
    catalog.insert(
        "wide_t".into(),
        Arc::new(MemoryTableSource::new(
            "wide_t",
            right_schema.clone(),
            vec![right_batch],
        )),
    );
    catalog.insert(
        "dim_t".into(),
        Arc::new(MemoryTableSource::new(
            "dim_t",
            dim_schema.clone(),
            vec![dim_batch],
        )),
    );

    // Wrap left in a join subtree so scan_build_bytes does not apply; the general
    // inner-join byte-cost flip should still build the narrower left subtree.
    let left_sub = LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "narrow_t",
            left_schema.clone(),
        ))),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "dim_t",
            dim_schema.clone(),
        ))),
        join_type: JoinType::Inner,
        on: vec![(col("lk"), col("dk"))],
        filter: None,
        schema: left_schema.merge(&dim_schema),
    };
    let left_proj = LogicalPlan::Project {
        input: Box::new(left_sub),
        exprs: vec![col("lk"), col("ln")],
        schema: left_schema.clone(),
    };
    let right_sub = LogicalPlan::TableScan(TableScanSpec::new("wide_t", right_schema.clone()));
    let top_schema = left_schema.merge(&right_schema);
    let logical = LogicalPlan::Join {
        left: Box::new(left_proj),
        right: Box::new(right_sub),
        join_type: JoinType::Inner,
        on: vec![(col("lk"), col("rk"))],
        filter: None,
        schema: top_schema.clone(),
    };

    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
    assert_eq!(plan.schema(), top_schema);
    // Flipping wraps the swapped HashJoin in a Project restoring the original column order,
    // with wide_t on the probe (left) side and narrow_t on the build (right) side.
    let PhysicalPlan::Project { input, .. } = &plan else {
        panic!(
            "expected flipped Project over HashJoin, got:\n{}",
            plan.display_tree()
        );
    };
    let PhysicalPlan::HashJoin { left, right, .. } = input.as_ref() else {
        panic!("expected HashJoin, got:\n{}", plan.display_tree());
    };
    assert!(
        left.display_tree().contains("wide_t") && right.display_tree().contains("narrow_t"),
        "expected wide_t on probe and narrow_t on build:\n{}",
        plan.display_tree()
    );
}

fn memory_table(
    name: &str,
    schema: &Schema,
    columns: Vec<Vec<ScalarValue>>,
) -> Arc<dyn TableSource> {
    let columns = schema
        .fields
        .iter()
        .zip(columns)
        .map(|(f, values)| {
            Arc::new(goose_vector::Vector::from_scalars(&f.data_type, &values).unwrap())
        })
        .collect();
    let batch = RowVector::new(Arc::new(schema.clone()), columns).unwrap();
    Arc::new(goose_io::MemoryTableSource::new(
        name,
        schema.clone(),
        vec![batch],
    ))
}

fn sorted_rows(
    plan: &PhysicalPlan,
    cfg: &ExecutionConfig,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Vec<Vec<ScalarValue>> {
    let (batches, _) = Coordinator::execute(plan, cfg, catalog).unwrap();
    let mut rows: Vec<_> = batches
        .iter()
        .flat_map(|b| b.active_indices().map(|i| b.get_row(i)).collect::<Vec<_>>())
        .collect();
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

fn logical_join(
    left: L,
    right: L,
    join_type: JoinType,
    on: Vec<(Expr, Expr)>,
    filter: Option<Expr>,
) -> L {
    let schema = Schema::new(join_type.output_columns(
        left.schema().fields,
        right.schema().fields,
        |f| *f = f.clone().with_nullable(true),
    ));
    L::Join {
        left: Box::new(left),
        right: Box::new(right),
        join_type,
        on,
        filter,
        schema,
    }
}

fn find_hash_join(plan: &PhysicalPlan) -> &PhysicalPlan {
    let mut found = None;
    plan.visit(&mut |p| {
        if found.is_none() && matches!(p, PhysicalPlan::HashJoin { .. }) {
            found = Some(p);
        }
    });
    found.expect("hash join")
}

#[test]
fn int64_float_join_repartitions_on_double_casts_without_false_matches() {
    use crate::WorkerNode;
    const TWO_53: i64 = 1 << 53;
    let l_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, true),
        Field::new("lv", DataType::Int64, false),
    ]);
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Float64, true),
        Field::new("rv", DataType::Int64, false),
    ]);
    let ints = |values: &[i64]| values.iter().map(|&v| ScalarValue::Int64(v)).collect();
    let mut lk: Vec<_> = ints(&[TWO_53, TWO_53 + 1, 3, 0, -(TWO_53 + 1), i64::MAX]);
    lk.push(ScalarValue::Null(DataType::Int64));
    let mut rk: Vec<_> = [
        TWO_53 as f64,
        3.0,
        -0.0,
        -(TWO_53 as f64),
        f64::NAN,
        i64::MAX as f64,
    ]
    .into_iter()
    .map(ScalarValue::Float64)
    .collect();
    rk.push(ScalarValue::Null(DataType::Float64));
    let catalog = HashMap::from([
        (
            "l".to_owned(),
            memory_table("l", &l_schema, vec![lk, ints(&[0, 1, 2, 3, 4, 5, 6])]),
        ),
        (
            "r".to_owned(),
            memory_table(
                "r",
                &r_schema,
                vec![rk, ints(&[10, 11, 12, 13, 14, 15, 16])],
            ),
        ),
    ]);
    let local = ExecutionConfig::default();
    let workers = (0..2)
        .map(|_| WorkerNode::start("127.0.0.1:0", local.clone()).unwrap())
        .collect::<Vec<_>>();
    let mut distributed = local
        .clone()
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
        });
    // Treat both inputs as too large to replicate.
    distributed.broadcast_threshold_bytes = 0;
    let scan = |name: &str, schema: &Schema| L::TableScan(TableScanSpec::new(name, schema.clone()));
    for join_type in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        for flipped in [false, true] {
            let (left, right, on) = if flipped {
                (
                    scan("r", &r_schema),
                    scan("l", &l_schema),
                    (col("rk"), col("lk")),
                )
            } else {
                (
                    scan("l", &l_schema),
                    scan("r", &r_schema),
                    (col("lk"), col("rk")),
                )
            };
            let logical = logical_join(left, right, join_type, vec![on], None);
            let local_plan = PhysicalPlanner::new(&local, &catalog)
                .plan(&logical)
                .unwrap();
            let PhysicalPlan::HashJoin { on, .. } = find_hash_join(&local_plan) else {
                unreachable!()
            };
            assert!(
                on.iter().all(
                    |(l, r)| !matches!(l, Expr::Cast { .. }) && !matches!(r, Expr::Cast { .. })
                ),
                "{}",
                local_plan.display_tree()
            );
            let plan = PhysicalPlanner::new(&distributed, &catalog)
                .plan(&logical)
                .unwrap();
            let tree = plan.display_tree();
            assert_eq!(
                tree.matches("ShuffleExchangeExec: Hash").count(),
                2,
                "{tree}"
            );
            assert!(
                !tree.contains("Broadcast") && !tree.contains("ShuffleExchangeExec: Single"),
                "{tree}"
            );
            let PhysicalPlan::HashJoin { on, filter, .. } = find_hash_join(&plan) else {
                unreachable!()
            };
            assert!(
                on.iter().all(|(l, r)| [l, r].into_iter().all(|e| matches!(
                    e,
                    Expr::Cast {
                        data_type: DataType::Float64,
                        ..
                    }
                ))),
                "{tree}"
            );
            // The uncast keys still decide each match exactly.
            let exact = filter.as_ref().expect("exact key residual").to_string();
            assert!(exact.contains("lk") && exact.contains("rk"), "{tree}");
            let rows = sorted_rows(&plan, &distributed, &catalog);
            assert_eq!(rows, sorted_rows(&local_plan, &local, &catalog), "{tree}");
            if join_type == JoinType::Inner && !flipped {
                // 2^53 + 1 and -(2^53 + 1) round onto 2^53 and -2^53 but never equal them.
                let pair = |k: i64, v: i64, x: f64, w: i64| {
                    vec![
                        ScalarValue::Int64(k),
                        ScalarValue::Int64(v),
                        ScalarValue::Float64(x),
                        ScalarValue::Int64(w),
                    ]
                };
                let mut expected = vec![
                    pair(TWO_53, 0, TWO_53 as f64, 10),
                    pair(3, 2, 3.0, 11),
                    pair(0, 3, -0.0, 12),
                ];
                expected.sort_by_key(|row| format!("{row:?}"));
                assert_eq!(rows, expected, "{tree}");
            }
        }
    }

    // Colliding unqualified column names without ColumnIds must never resolve both sides
    // of the residual filter to slot 0 (`left.k = left.k`), while distinct ColumnIds
    // disambiguate same-named columns and still hash-repartition cleanly.
    let raw_l_schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let raw_r_schema = Schema::new(vec![Field::new("k", DataType::Float64, true)]);
    let id_l_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true).with_id(goose_ir::next_column_id()),
    ]);
    let id_r_schema = Schema::new(vec![
        Field::new("k", DataType::Float64, true).with_id(goose_ir::next_column_id()),
    ]);
    let l_vals = ints(&[TWO_53, TWO_53 + 1, i64::MAX]);
    let r_vals: Vec<_> = [TWO_53 as f64, i64::MAX as f64]
        .into_iter()
        .map(ScalarValue::Float64)
        .collect();
    let same_name_catalog = HashMap::from([
        (
            "raw_l".to_owned(),
            memory_table("raw_l", &raw_l_schema, vec![l_vals.clone()]),
        ),
        (
            "raw_r".to_owned(),
            memory_table("raw_r", &raw_r_schema, vec![r_vals.clone()]),
        ),
        (
            "id_l".to_owned(),
            memory_table("id_l", &id_l_schema, vec![l_vals]),
        ),
        (
            "id_r".to_owned(),
            memory_table("id_r", &id_r_schema, vec![r_vals]),
        ),
    ]);
    let raw_join = logical_join(
        scan("raw_l", &raw_l_schema),
        scan("raw_r", &raw_r_schema),
        JoinType::Inner,
        vec![(col("k"), col("k"))],
        None,
    );
    let raw_local = PhysicalPlanner::new(&local, &same_name_catalog)
        .plan(&raw_join)
        .unwrap();
    let raw_dist = PhysicalPlanner::new(&distributed, &same_name_catalog)
        .plan(&raw_join)
        .unwrap();
    assert_eq!(
        sorted_rows(&raw_dist, &distributed, &same_name_catalog),
        vec![vec![
            ScalarValue::Int64(TWO_53),
            ScalarValue::Float64(TWO_53 as f64),
        ]],
    );
    assert_eq!(
        sorted_rows(&raw_dist, &distributed, &same_name_catalog),
        sorted_rows(&raw_local, &local, &same_name_catalog),
    );

    let id_join = logical_join(
        scan("id_l", &id_l_schema),
        scan("id_r", &id_r_schema),
        JoinType::Inner,
        vec![(col("k"), col("k"))],
        None,
    );
    let id_dist = PhysicalPlanner::new(&distributed, &same_name_catalog)
        .plan(&id_join)
        .unwrap();
    assert_eq!(
        id_dist
            .display_tree()
            .matches("ShuffleExchangeExec: Hash")
            .count(),
        2,
        "{}",
        id_dist.display_tree()
    );
    assert_eq!(
        sorted_rows(&id_dist, &distributed, &same_name_catalog),
        vec![vec![
            ScalarValue::Int64(TWO_53),
            ScalarValue::Float64(TWO_53 as f64),
        ]],
    );
}

#[test]
fn non_equi_joins_broadcast_the_smaller_input() {
    use crate::WorkerNode;
    let s_schema = fields(&["a"]);
    let b_schema = fields(&["b"]);
    let ints = |n: i64| (0..n).map(ScalarValue::Int64).collect();
    let catalog = HashMap::from([
        (
            "small".to_owned(),
            memory_table("small", &s_schema, vec![ints(8)]),
        ),
        (
            "large".to_owned(),
            memory_table("large", &b_schema, vec![ints(400)]),
        ),
    ]);
    let local = ExecutionConfig::default();
    let workers = (0..2)
        .map(|_| WorkerNode::start("127.0.0.1:0", local.clone()).unwrap())
        .collect::<Vec<_>>();
    let mut distributed = local
        .clone()
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
        });
    // Neither input is admissible for a cost-based broadcast.
    distributed.broadcast_threshold_bytes = 0;
    let small = L::TableScan(TableScanSpec::new("small", s_schema));
    let large = L::TableScan(TableScanSpec::new("large", b_schema));
    let lt = || Some(goose_ir::binary(col("a"), goose_ir::BinaryOp::Lt, col("b")));
    let gt = || Some(goose_ir::binary(col("b"), goose_ir::BinaryOp::Gt, col("a")));
    for (join_type, left, right, filter, replicated) in [
        (JoinType::Inner, &small, &large, lt(), Some("small")),
        (JoinType::Inner, &large, &small, gt(), Some("small")),
        (JoinType::Right, &small, &large, lt(), Some("small")),
        (JoinType::Right, &large, &small, gt(), Some("large")),
        (JoinType::Full, &small, &large, lt(), None),
    ] {
        let logical = logical_join(left.clone(), right.clone(), join_type, vec![], filter);
        let plan = PhysicalPlanner::new(&distributed, &catalog)
            .plan(&logical)
            .unwrap();
        let tree = plan.display_tree();
        assert_eq!(plan.schema(), logical.schema());
        let PhysicalPlan::HashJoin { right: build, .. } = find_hash_join(&plan) else {
            unreachable!()
        };
        match replicated {
            Some(table) => {
                assert!(
                    matches!(build.as_ref(), PhysicalPlan::Exchange { partitioning: Partitioning::Broadcast, input, .. }
                        if matches!(input.as_ref(), PhysicalPlan::Scan { spec } if spec.table_name == table)),
                    "{join_type:?} should replicate {table}:\n{tree}"
                );
                assert!(!tree.contains("ShuffleExchangeExec: Single"), "{tree}");
            }
            None => assert_eq!(
                tree.matches("ShuffleExchangeExec: Single").count(),
                2,
                "{tree}"
            ),
        }
        let local_plan = PhysicalPlanner::new(&local, &catalog)
            .plan(&logical)
            .unwrap();
        assert_eq!(
            sorted_rows(&plan, &distributed, &catalog),
            sorted_rows(&local_plan, &local, &catalog),
            "{tree}"
        );
    }
}

#[test]
fn partitioned_sink_hashes_rows_by_partition_columns() {
    use goose_ir::SinkWriteMode;
    let schema = fields(&["p", "v"]);
    let catalog = HashMap::from([(
        "t".to_owned(),
        Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let scan = L::TableScan(TableScanSpec::new("t", schema.clone()));
    let sink = |input: &L, target: &str, format: SinkFormat, partition_by: &[&str]| {
        let mut spec = SinkSpec::new(target, format, SinkWriteMode::Overwrite);
        spec.partition_by = partition_by.iter().map(|c| c.to_string()).collect();
        let plan = PhysicalPlanner::new(&cfg, &catalog)
            .plan(&L::Sink {
                input: Box::new(input.clone()),
                spec,
            })
            .unwrap();
        let PhysicalPlan::Sink { input, .. } = plan else {
            panic!("expected sink root")
        };
        *input
    };
    let hash_slots = |plan: &PhysicalPlan| match plan {
        PhysicalPlan::Exchange {
            partitioning: Partitioning::Hash(keys, 4),
            input,
            ..
        } => Some(
            keys.iter()
                .map(|k| goose_ir::properties::column_slot(k, &input.schema()))
                .collect::<Vec<_>>(),
        ),
        _ => None,
    };
    for format in [SinkFormat::Parquet, SinkFormat::Iceberg, SinkFormat::Goose] {
        let input = sink(&scan, "out/", format.clone(), &["p"]);
        assert_eq!(
            hash_slots(&input),
            Some(vec![Some(0)]),
            "{}",
            input.display_tree()
        );
        let input = sink(&scan, "out/", format, &["v", "p"]);
        assert_eq!(
            hash_slots(&input),
            Some(vec![Some(1), Some(0)]),
            "{}",
            input.display_tree()
        );
    }
    // Unpartitioned, unresolved and memory sinks keep the input layout.
    for (target, format, partition_by) in [
        ("out/", SinkFormat::Parquet, &[][..]),
        ("out/", SinkFormat::Parquet, &["missing"][..]),
        ("out/", SinkFormat::Memory, &["p"][..]),
    ] {
        let input = sink(&scan, target, format, partition_by);
        assert!(
            matches!(input, PhysicalPlan::Scan { .. }),
            "{}",
            input.display_tree()
        );
    }
    // A grouping on the partition column already gives each value a single writer.
    let grouped = L::Aggregate {
        input: Box::new(scan),
        group_exprs: vec![col("p")],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: fields(&["p"]),
    };
    let input = sink(&grouped, "out/", SinkFormat::Parquet, &["p"]);
    let tree = input.display_tree();
    assert!(hash_slots(&input).is_none(), "{tree}");
    assert_eq!(
        tree.matches("ShuffleExchangeExec: Hash").count(),
        1,
        "{tree}"
    );
}

#[test]
fn filtered_distinct_aggregates_plan_in_distributed_phases() {
    let schema = Schema::new(vec![
        Field::new("g", DataType::Int64, true),
        Field::new("x", DataType::Int64, true),
        Field::new("y", DataType::Int64, true),
    ]);
    let column = |values: Vec<Option<i64>>| {
        values
            .into_iter()
            .map(|v| v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
            .collect()
    };
    let n = 600;
    let catalog = HashMap::from([(
        "t".to_owned(),
        memory_table(
            "t",
            &schema,
            vec![
                column((0..n).map(|i| (i % 7 != 0).then_some(i % 5)).collect()),
                column((0..n).map(|i| (i % 11 != 0).then_some(i % 37)).collect()),
                column((0..n).map(|i| (i % 13 != 0).then_some(i % 9 - 4)).collect()),
            ],
        ),
    )]);
    let positive = || {
        Some(Box::new(goose_ir::binary(
            col("y"),
            goose_ir::BinaryOp::Gt,
            lit(0i64),
        )))
    };
    let aggregate = |func, filter: Option<Box<Expr>>| Expr::Aggregate {
        func,
        args: vec![col("x")],
        distinct: true,
        filter,
        order_by: vec![],
        data_type: DataType::Int64,
    };
    let aggr_exprs = vec![
        aggregate(goose_ir::AggFunc::Count, positive()),
        aggregate(goose_ir::AggFunc::Max, positive()),
        aggregate(goose_ir::AggFunc::Count, None),
        aggregate(
            goose_ir::AggFunc::Count,
            Some(Box::new(goose_ir::binary(
                col("y"),
                goose_ir::BinaryOp::Lt,
                lit(0i64),
            ))),
        ),
    ];
    let local = ExecutionConfig::default();
    let distributed = local
        .clone()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    for group_exprs in [vec![], vec![col("g")]] {
        let out = Schema::new(
            group_exprs
                .iter()
                .map(|_| Field::new("g", DataType::Int64, true))
                .chain(
                    (0..aggr_exprs.len())
                        .map(|i| Field::new(format!("a{i}"), DataType::Int64, i % 2 == 1)),
                )
                .collect(),
        );
        let logical = L::Aggregate {
            input: Box::new(L::TableScan(TableScanSpec::new("t", schema.clone()))),
            group_exprs,
            aggr_exprs: aggr_exprs.clone(),
            default_groups: vec![],
            schema: out,
        };
        let plan = PhysicalPlanner::new(&distributed, &catalog)
            .plan(&logical)
            .unwrap();
        let tree = plan.display_tree();
        assert!(
            !tree.contains("HashAggExec (Single)")
                && tree.contains("ExpandExec")
                && tree.contains("HashAggExec (Partial)")
                && tree.contains("HashAggExec (Final)"),
            "{tree}"
        );
        let local_plan = PhysicalPlanner::new(&local, &catalog)
            .plan(&logical)
            .unwrap();
        assert_eq!(
            sorted_rows(&plan, &distributed, &catalog),
            sorted_rows(&local_plan, &local, &catalog),
            "{tree}"
        );
    }
}
