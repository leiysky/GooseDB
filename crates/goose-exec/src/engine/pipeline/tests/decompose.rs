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

//! Grouped membership filters through enclosing lookups.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::config::ExecutionConfig;
use crate::engine::execute_node;
use crate::engine::pipeline::decompose::enclosing_join_may_filter;
use crate::engine::ExecutionContext;
use crate::planner::PhysicalPlan;

#[test]
fn nested_grouped_membership_allows_unfiltered_enclosing_lookup_and_guards_selective() {
    use goose_io::MemoryTableSource;
    use goose_ir::col;
    use goose_ir::BinaryOp;
    use goose_ir::TableScanSpec;

    use crate::engine::HashMap;
    use crate::planner::BuildSide;
    use crate::planner::LeftBuild;

    let fact_schema = Arc::new(Schema::new(vec![Field::new(
        "f_ck",
        DataType::Int64,
        false,
    )]));
    let cust_schema = Arc::new(Schema::new(vec![
        Field::new("c_ck", DataType::Int64, false),
        Field::new("c_nk", DataType::Int64, false),
    ]));
    let nat_schema = Arc::new(Schema::new(vec![
        Field::new("n_nk", DataType::Int64, false),
        Field::new("n_tag", DataType::Int64, false),
    ]));

    // 100 matching customers out of 2,000 total so the grouped-probe membership
    // ratio (100 <= 2000 / 2) triggers filtering when admitted.
    let fact_batch = RowVector::new(
        fact_schema.clone(),
        vec![Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &(0..100i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let cust_batch = RowVector::new(
        cust_schema.clone(),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..2000i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..2000i64)
                        .map(|i| ScalarValue::Int64(i % 5))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    let nat_batch = RowVector::new(
        nat_schema.clone(),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..5i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &(10..15i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    let empty_nat_batch = RowVector::new(
        nat_schema.clone(),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &[]).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Int64, &[]).unwrap()),
        ],
    )
    .unwrap();

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "fact".to_string(),
        Arc::new(MemoryTableSource::new(
            "fact",
            (*fact_schema).clone(),
            vec![fact_batch],
        )),
    );
    catalog.insert(
        "cust".to_string(),
        Arc::new(MemoryTableSource::new(
            "cust",
            (*cust_schema).clone(),
            vec![cust_batch],
        )),
    );
    catalog.insert(
        "nat".to_string(),
        Arc::new(MemoryTableSource::new(
            "nat",
            (*nat_schema).clone(),
            vec![nat_batch],
        )),
    );
    catalog.insert(
        "empty_nat".to_string(),
        Arc::new(MemoryTableSource::new(
            "empty_nat",
            (*nat_schema).clone(),
            vec![empty_nat_batch],
        )),
    );

    let inner_schema = Schema::new(vec![
        Field::new("f_ck", DataType::Int64, false),
        Field::new("c_ck", DataType::Int64, false),
        Field::new("c_nk", DataType::Int64, false),
    ]);
    let outer_schema = Schema::new(vec![
        Field::new("f_ck", DataType::Int64, false),
        Field::new("c_ck", DataType::Int64, false),
        Field::new("c_nk", DataType::Int64, false),
        Field::new("n_nk", DataType::Int64, false),
        Field::new("n_tag", DataType::Int64, false),
    ]);

    let make_plan = |nat_plan: PhysicalPlan, outer_filter: Option<Expr>| {
        let inner = PhysicalPlan::HashJoin {
            build_side: BuildSide::Left(LeftBuild::Membership {
                keys: vec![(0, "c_ck".to_string())],
                base: 2000,
                replay_bytes: 1024,
            }),
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("fact", (*fact_schema).clone()),
            }),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("cust", (*cust_schema).clone()),
            }),
            join_type: JoinType::Inner,
            on: vec![(col("f_ck"), col("c_ck"))],
            filter: None,
            null_equals_null: Vec::new(),
            output_projection: None,
            schema: inner_schema.clone(),
        };
        PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(inner),
            right: Box::new(nat_plan),
            join_type: JoinType::Inner,
            on: vec![(col("c_nk"), col("n_nk"))],
            filter: outer_filter,
            null_equals_null: Vec::new(),
            output_projection: None,
            schema: outer_schema.clone(),
        }
    };

    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let ctx = ExecutionContext::local(&cfg, &catalog);

    // 1. Plain unfiltered dimension lookup above eager grouped-probe join:
    // membership filter is admitted and filters the inner build scan.
    let plan_unfiltered = make_plan(
        PhysicalPlan::Scan {
            spec: TableScanSpec::new("nat", (*nat_schema).clone()),
        },
        None,
    );
    let (out, prof) = execute_node(&plan_unfiltered, &ctx, &mut None).unwrap();
    assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 100);
    let prof_text = format!("{prof:?}");
    assert!(
        prof_text.contains("build scan filtered=true"),
        "unfiltered enclosing lookup should admit inner membership filter: {prof_text}"
    );

    // 2. Empty unfiltered lookup table still produces exact 0-row result.
    let plan_empty = make_plan(
        PhysicalPlan::Scan {
            spec: TableScanSpec::new("empty_nat", (*nat_schema).clone()),
        },
        None,
    );
    let (out_empty, _) = execute_node(&plan_empty, &ctx, &mut None).unwrap();
    assert_eq!(
        out_empty.iter().map(RowVector::active_rows).sum::<usize>(),
        0
    );

    // 3. Selective enclosing join (Filter over right scan, or scan with pushed
    // filters/limit) keeps nested_grouped=true so its selective filter stays
    // on the ordinary pipeline.
    let pred_nk0 = Expr::BinaryExpr {
        left: Box::new(col("n_nk")),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
        data_type: DataType::Boolean,
    };
    let plan_filtered = make_plan(
        PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("nat", (*nat_schema).clone()),
            }),
            predicate: pred_nk0.clone(),
        },
        None,
    );
    let (out_filtered, prof_filtered) = execute_node(&plan_filtered, &ctx, &mut None).unwrap();
    assert_eq!(
        out_filtered
            .iter()
            .map(RowVector::active_rows)
            .sum::<usize>(),
        20
    );
    let prof_filtered_text = format!("{prof_filtered:?}");
    assert!(
        !prof_filtered_text.contains("build scan filtered="),
        "filtered enclosing join must keep nested_grouped guard: {prof_filtered_text}"
    );

    let mut scan_with_filter = TableScanSpec::new("nat", (*nat_schema).clone());
    scan_with_filter.filters.push(pred_nk0);
    assert!(enclosing_join_may_filter(&make_plan(
        PhysicalPlan::Scan {
            spec: scan_with_filter,
        },
        None
    )));
    let mut scan_with_limit = TableScanSpec::new("nat", (*nat_schema).clone());
    scan_with_limit.limit = Some(1);
    assert!(enclosing_join_may_filter(&make_plan(
        PhysicalPlan::Scan {
            spec: scan_with_limit,
        },
        None
    )));

    // 4. Enclosing join with non-equi filter also keeps nested_grouped=true.
    let plan_join_filter = make_plan(
        PhysicalPlan::Scan {
            spec: TableScanSpec::new("nat", (*nat_schema).clone()),
        },
        Some(Expr::BinaryExpr {
            left: Box::new(col("n_tag")),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int64(10))),
            data_type: DataType::Boolean,
        }),
    );
    let (out_jf, prof_jf) = execute_node(&plan_join_filter, &ctx, &mut None).unwrap();
    assert_eq!(out_jf.iter().map(RowVector::active_rows).sum::<usize>(), 20);
    let prof_jf_text = format!("{prof_jf:?}");
    assert!(
        !prof_jf_text.contains("build scan filtered="),
        "enclosing join with filter must keep nested_grouped guard: {prof_jf_text}"
    );
}
