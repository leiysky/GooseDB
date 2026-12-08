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

//! End-to-end filter, sort, top-k, hash aggregate, hash join, arithmetic and CAST over narrow
//! signed and unsigned integers, `Float32`, dates, timestamps, `Binary` and the `Null` type.
//! Every plan runs with one driver and with four drivers over two-row morsels, and the
//! expected rows are written out by hand.

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::execute_physical_plan;
use goose_exec::ExecError;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::PhysicalPlanner;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::cast;
use goose_ir::col_typed;
use goose_ir::count;
use goose_ir::count_star;
use goose_ir::is_not_null;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::max;
use goose_ir::min;
use goose_ir::sum;
use goose_ir::try_cast;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::UnaryOp;
use goose_vector::RowVector;

use crate::common::make_batch;

type Catalog = HashMap<String, Arc<dyn TableSource>>;
type Row = Vec<ScalarValue>;

/// Single-threaded and parallel configurations. Two-row morsels give the parallel run several
/// independent inputs to partition.
fn configs() -> [ExecutionConfig; 2] {
    [
        ExecutionConfig::default().with_num_drivers(1),
        ExecutionConfig::default()
            .with_num_drivers(4)
            .with_batch_size(2)
            .with_morsel_size(2),
    ]
}

fn c(name: &str, data_type: DataType) -> Expr {
    col_typed(None, name, data_type)
}

fn null(data_type: DataType) -> ScalarValue {
    ScalarValue::Null(data_type)
}

fn schema(fields: &[(&str, DataType)]) -> Schema {
    Schema::new(
        fields
            .iter()
            .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
            .collect(),
    )
}

/// Builds a catalog of in-memory tables, each split into two-row batches.
fn catalog(tables: &[(&str, &Schema, Vec<Row>)]) -> Catalog {
    tables
        .iter()
        .map(|(name, schema, rows)| {
            let batches = rows
                .chunks(2)
                .map(|chunk| {
                    let columns = (0..schema.len())
                        .map(|i| chunk.iter().map(|row| row[i].clone()).collect())
                        .collect();
                    make_batch(schema, columns)
                })
                .collect();
            let source = MemoryTableSource::new(*name, (*schema).clone(), batches);
            ((*name).to_owned(), Arc::new(source) as Arc<dyn TableSource>)
        })
        .collect()
}

fn scan(name: &str, schema: &Schema) -> Box<LogicalPlan> {
    Box::new(LogicalPlan::TableScan(TableScanSpec::new(
        name,
        schema.clone(),
    )))
}

fn filter(input: Box<LogicalPlan>, predicate: Expr) -> LogicalPlan {
    LogicalPlan::Filter { input, predicate }
}

fn project(input: Box<LogicalPlan>, exprs: Vec<(Expr, Field)>) -> LogicalPlan {
    let (exprs, fields): (Vec<_>, Vec<_>) = exprs.into_iter().unzip();
    LogicalPlan::Project {
        input,
        exprs,
        schema: Schema::new(fields),
    }
}

fn aggregate(
    input: Box<LogicalPlan>,
    groups: Vec<(Expr, Field)>,
    aggregates: Vec<(Expr, Field)>,
) -> LogicalPlan {
    let (group_exprs, mut fields): (Vec<_>, Vec<_>) = groups.into_iter().unzip();
    let (aggr_exprs, aggr_fields): (Vec<_>, Vec<_>) = aggregates.into_iter().unzip();
    fields.extend(aggr_fields);
    LogicalPlan::Aggregate {
        default_groups: vec![],
        input,
        group_exprs,
        aggr_exprs,
        schema: Schema::new(fields),
    }
}

fn join(
    (left, left_schema): (&str, &Schema),
    (right, right_schema): (&str, &Schema),
    join_type: JoinType,
    on: (Expr, Expr),
) -> LogicalPlan {
    LogicalPlan::Join {
        left: scan(left, left_schema),
        right: scan(right, right_schema),
        join_type,
        on: vec![on],
        filter: None,
        schema: if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
            left_schema.clone()
        } else {
            left_schema.merge(right_schema)
        },
    }
}

fn sort(input: Box<LogicalPlan>, exprs: Vec<SortExpr>) -> LogicalPlan {
    LogicalPlan::Sort { input, exprs }
}

fn top_n(input: Box<LogicalPlan>, exprs: Vec<SortExpr>, fetch: usize) -> LogicalPlan {
    LogicalPlan::TopN {
        input,
        exprs,
        fetch,
    }
}

fn field(name: &str, data_type: DataType, nullable: bool) -> Field {
    Field::new(name, data_type, nullable)
}

fn execute(
    plan: &LogicalPlan,
    catalog: &Catalog,
    config: &ExecutionConfig,
) -> exn::Result<Vec<Row>, ExecError> {
    let physical = PhysicalPlanner::new(config, catalog).plan(plan)?;
    let (batches, _) = execute_physical_plan(&physical, &ExecutionContext::local(config, catalog))?;
    Ok(batches
        .iter()
        .flat_map(|batch: &RowVector| {
            batch
                .active_indices()
                .map(|row| batch.get_row(row))
                .collect::<Vec<_>>()
        })
        .collect())
}

/// Runs an ordered plan in every configuration and requires the exact row sequence.
fn assert_ordered(plan: &LogicalPlan, catalog: &Catalog, expected: &[Row]) {
    for config in configs() {
        let rows = execute(plan, catalog, &config)
            .unwrap_or_else(|e| panic!("drivers={}: {e:?}", config.num_drivers));
        assert_eq!(rows, expected, "drivers={}", config.num_drivers);
    }
}

/// Runs an unordered plan in every configuration and compares rows as a multiset.
fn assert_unordered(plan: &LogicalPlan, catalog: &Catalog, expected: &[Row]) {
    for config in configs() {
        let mut rows = execute(plan, catalog, &config)
            .unwrap_or_else(|e| panic!("drivers={}: {e:?}", config.num_drivers));
        assert_eq!(
            rows.len(),
            expected.len(),
            "drivers={}: {rows:?}",
            config.num_drivers
        );
        for row in expected {
            let position = rows.iter().position(|actual| actual == row);
            let position = position.unwrap_or_else(|| {
                panic!(
                    "drivers={}: missing {row:?} in {rows:?}",
                    config.num_drivers
                )
            });
            rows.swap_remove(position);
        }
    }
}

/// Runs a plan whose `id` column (first output column) identifies the surviving rows.
fn assert_ids(plan: &LogicalPlan, catalog: &Catalog, expected: &[i32]) {
    let rows: Vec<Row> = expected
        .iter()
        .map(|id| vec![ScalarValue::Int32(*id)])
        .collect();
    let projected = project(
        Box::new(plan.clone()),
        vec![(c("id", DataType::Int32), field("id", DataType::Int32, true))],
    );
    assert_unordered(&projected, catalog, &rows);
}

/// Requires the same error code in every configuration.
fn assert_error(plan: &LogicalPlan, catalog: &Catalog, code: ErrorCode) {
    for config in configs() {
        let error = execute(plan, catalog, &config).expect_err("plan must fail");
        assert_eq!(
            error.code, code,
            "drivers={}: {error:?}",
            config.num_drivers
        );
    }
}

fn ids_in_order(rows: &[Row]) -> Vec<i32> {
    rows.iter()
        .map(|row| match row[0] {
            ScalarValue::Int32(id) => id,
            ref other => panic!("unexpected id {other:?}"),
        })
        .collect()
}

/// Sorts by `key` then `id` and checks the resulting id sequence in every configuration.
fn assert_sorted_ids(
    table: (&str, &Schema),
    catalog: &Catalog,
    key: Expr,
    (asc, nulls_first): (bool, bool),
    fetch: Option<usize>,
    expected: &[i32],
) {
    let exprs = || {
        vec![
            SortExpr::new(key.clone(), asc, nulls_first),
            SortExpr::new(c("id", DataType::Int32), true, false),
        ]
    };
    let mut plans = vec![sort(scan(table.0, table.1), exprs())];
    if let Some(fetch) = fetch {
        // The dedicated top-k operator and ORDER BY ... LIMIT k must agree.
        plans = vec![
            top_n(scan(table.0, table.1), exprs(), fetch),
            LogicalPlan::Limit {
                input: Box::new(plans.remove(0)),
                skip: 0,
                fetch: Some(fetch),
            },
        ];
    }
    for plan in &plans {
        for config in configs() {
            let rows = execute(plan, catalog, &config).unwrap();
            assert_eq!(
                ids_in_order(&rows),
                expected,
                "drivers={} asc={asc} nulls_first={nulls_first} fetch={fetch:?}",
                config.num_drivers
            );
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Int8
// ---------------------------------------------------------------------------------------------

fn int8_table() -> (Schema, Catalog) {
    let s = schema(&[("id", DataType::Int32), ("v", DataType::Int8)]);
    let rows = [
        (1, Some(i8::MIN)),
        (2, Some(i8::MAX)),
        (3, Some(0)),
        (4, None),
        (5, Some(-1)),
        (6, Some(1)),
        (7, Some(i8::MAX)),
    ]
    .map(|(id, v)| {
        vec![
            ScalarValue::Int32(id),
            v.map_or(null(DataType::Int8), Into::into),
        ]
    })
    .to_vec();
    let cat = catalog(&[("int8s", &s, rows)]);
    (s, cat)
}

#[test]
fn int8_filters_handle_boundaries_and_nulls() {
    let (s, cat) = int8_table();
    let v = || c("v", DataType::Int8);
    for (predicate, ids) in [
        (v().gt(lit(0i8)), &[2, 6, 7][..]),
        (v().eq(lit(i8::MIN)), &[1]),
        (v().eq(lit(i8::MAX)), &[2, 7]),
        (v().lte(lit(-1i8)), &[1, 5]),
        (v().neq(lit(0i8)), &[1, 2, 5, 6, 7]),
        (is_null(v()), &[4]),
        // NULL never satisfies a comparison, including with a NULL literal.
        (v().eq(lit(null(DataType::Int8))), &[]),
    ] {
        assert_ids(&filter(scan("int8s", &s), predicate), &cat, ids);
    }
}

#[test]
fn int8_sort_and_top_k_use_signed_order() {
    let (s, cat) = int8_table();
    let t = ("int8s", &s);
    let v = || c("v", DataType::Int8);
    assert_sorted_ids(t, &cat, v(), (true, false), None, &[1, 5, 3, 6, 2, 7, 4]);
    assert_sorted_ids(t, &cat, v(), (true, true), None, &[4, 1, 5, 3, 6, 2, 7]);
    assert_sorted_ids(t, &cat, v(), (false, true), None, &[4, 2, 7, 6, 3, 5, 1]);
    assert_sorted_ids(t, &cat, v(), (false, false), None, &[2, 7, 6, 3, 5, 1, 4]);
    assert_sorted_ids(t, &cat, v(), (true, false), Some(2), &[1, 5]);
    assert_sorted_ids(t, &cat, v(), (false, false), Some(3), &[2, 7, 6]);
    assert_sorted_ids(t, &cat, v(), (true, true), Some(1), &[4]);
}

#[test]
fn int8_group_by_widens_sum_to_int64() {
    let (s, cat) = int8_table();
    let v = || c("v", DataType::Int8);
    let grouped = aggregate(
        scan("int8s", &s),
        vec![(v(), field("v", DataType::Int8, true))],
        vec![
            (count_star(), field("n", DataType::Int64, false)),
            (sum(v()), field("s", DataType::Int64, true)),
        ],
    );
    let row = |k: Option<i8>, n: i64, s: Option<i64>| {
        vec![
            k.map_or(null(DataType::Int8), Into::into),
            ScalarValue::Int64(n),
            s.map_or(null(DataType::Int64), ScalarValue::Int64),
        ]
    };
    assert_unordered(
        &grouped,
        &cat,
        &[
            row(Some(i8::MIN), 1, Some(-128)),
            // Two i8::MAX values sum past the Int8 range without overflow.
            row(Some(i8::MAX), 2, Some(254)),
            row(Some(0), 1, Some(0)),
            row(Some(-1), 1, Some(-1)),
            row(Some(1), 1, Some(1)),
            row(None, 1, None),
        ],
    );
    let global = aggregate(
        scan("int8s", &s),
        vec![],
        vec![
            (count(v()), field("n", DataType::Int64, false)),
            (min(v()), field("lo", DataType::Int8, true)),
            (max(v()), field("hi", DataType::Int8, true)),
            (sum(v()), field("s", DataType::Int64, true)),
        ],
    );
    assert_ordered(
        &global,
        &cat,
        &[vec![
            ScalarValue::Int64(6),
            ScalarValue::Int8(i8::MIN),
            ScalarValue::Int8(i8::MAX),
            ScalarValue::Int64(-128 + 127 + 127 - 1 + 1),
        ]],
    );
}

#[test]
fn int8_arithmetic_checks_overflow_in_the_operand_width() {
    let (s, cat) = int8_table();
    let v = || c("v", DataType::Int8);
    let compute = |predicate: Expr, expr: Expr| {
        project(
            Box::new(filter(scan("int8s", &s), predicate)),
            vec![(expr, field("r", DataType::Int8, true))],
        )
    };
    // In-range results keep the Int8 type.
    assert_unordered(
        &compute(v().eq(lit(0i8)), v().add(lit(1i8))),
        &cat,
        &[vec![ScalarValue::Int8(1)]],
    );
    assert_unordered(
        &compute(v().eq(lit(-1i8)), v().mul(lit(2i8))),
        &cat,
        &[vec![ScalarValue::Int8(-2)]],
    );
    // NULL operands propagate without raising an error.
    assert_unordered(
        &compute(is_null(v()), v().add(lit(i8::MAX))),
        &cat,
        &[vec![null(DataType::Int8)]],
    );
    for (predicate, expr) in [
        (v().eq(lit(i8::MAX)), v().add(lit(1i8))),
        (v().eq(lit(i8::MIN)), v().sub(lit(1i8))),
        (v().eq(lit(i8::MIN)), v().mul(lit(-1i8))),
        (v().eq(lit(i8::MIN)), goose_ir::unary(UnaryOp::Neg, v())),
    ] {
        assert_error(&compute(predicate, expr), &cat, ErrorCode::Overflow);
    }
}

#[test]
fn int8_join_keys_skip_nulls_and_match_wider_integers() {
    let (s, cat) = int8_table();
    let wide = schema(&[("w_id", DataType::Int32), ("w", DataType::Int64)]);
    let narrow = schema(&[("n_id", DataType::Int32), ("n", DataType::Int8)]);
    let mut cat = cat;
    cat.extend(catalog(&[
        (
            "wide",
            &wide,
            [
                (10, Some(-128)),
                (11, Some(127)),
                (12, Some(128)),
                (13, None),
                (14, Some(-129)),
                (15, Some(1)),
            ]
            .map(|(id, w)| {
                vec![
                    ScalarValue::Int32(id),
                    w.map_or(null(DataType::Int64), ScalarValue::Int64),
                ]
            })
            .to_vec(),
        ),
        (
            "narrow",
            &narrow,
            [
                (20, Some(127i8)),
                (21, None),
                (22, Some(-1)),
                (23, Some(-1)),
            ]
            .map(|(id, n)| {
                vec![
                    ScalarValue::Int32(id),
                    n.map_or(null(DataType::Int8), Into::into),
                ]
            })
            .to_vec(),
        ),
    ]));
    let pair = |l: i32, r: i32| vec![ScalarValue::Int32(l), ScalarValue::Int32(r)];
    let ids = |plan: LogicalPlan, right: &str| {
        project(
            Box::new(plan),
            vec![
                (c("id", DataType::Int32), field("id", DataType::Int32, true)),
                (
                    c(right, DataType::Int32),
                    field(right, DataType::Int32, true),
                ),
            ],
        )
    };
    // Same-width keys: the NULL key on either side never matches, duplicates multiply.
    let same = join(
        ("int8s", &s),
        ("narrow", &narrow),
        JoinType::Inner,
        (c("v", DataType::Int8), c("n", DataType::Int8)),
    );
    assert_unordered(
        &ids(same, "n_id"),
        &cat,
        &[pair(2, 20), pair(7, 20), pair(5, 22), pair(5, 23)],
    );
    // Int8 probe against an Int64 build compares values, not truncated bit patterns: 128 and
    // -129 match nothing.
    let cross = join(
        ("int8s", &s),
        ("wide", &wide),
        JoinType::Inner,
        (c("v", DataType::Int8), c("w", DataType::Int64)),
    );
    assert_unordered(
        &ids(cross, "w_id"),
        &cat,
        &[pair(1, 10), pair(2, 11), pair(7, 11), pair(6, 15)],
    );
    for (join_type, expected) in [
        (JoinType::LeftSemi, &[1, 2, 6, 7][..]),
        // NOT EXISTS semantics: a NULL probe key has no match and is preserved.
        (JoinType::LeftAnti, &[3, 4, 5]),
    ] {
        let plan = join(
            ("int8s", &s),
            ("wide", &wide),
            join_type,
            (c("v", DataType::Int8), c("w", DataType::Int64)),
        );
        assert_ids(&plan, &cat, expected);
    }
}

#[test]
fn casts_to_int8_round_ties_away_from_zero_and_reject_out_of_range() {
    let s = schema(&[
        ("id", DataType::Int32),
        ("x", DataType::Int64),
        ("f", DataType::Float32),
    ]);
    let rows = [
        (1, 127i64, 2.5f32),
        (2, -128, -2.5),
        (3, 128, 127.4),
        (4, -129, f32::NAN),
        (5, 0, -0.4),
    ]
    .map(|(id, x, f)| vec![ScalarValue::Int32(id), x.into(), f.into()])
    .to_vec();
    let cat = catalog(&[("casts", &s, rows)]);
    let x = || c("x", DataType::Int64);
    let f = || c("f", DataType::Float32);
    let cast_where = |ids: &[i32], expr: Expr| {
        let predicate = Expr::InList {
            expr: Box::new(c("id", DataType::Int32)),
            list: ids.iter().map(|id| lit(*id)).collect(),
            negated: false,
        };
        project(
            Box::new(filter(scan("casts", &s), predicate)),
            vec![
                (c("id", DataType::Int32), field("id", DataType::Int32, true)),
                (expr, field("r", DataType::Int8, true)),
            ],
        )
    };
    let pair = |id: i32, v: Option<i8>| {
        vec![
            ScalarValue::Int32(id),
            v.map_or(null(DataType::Int8), ScalarValue::Int8),
        ]
    };
    assert_unordered(
        &cast_where(&[1, 2, 5], cast(x(), DataType::Int8)),
        &cat,
        &[pair(1, Some(127)), pair(2, Some(-128)), pair(5, Some(0))],
    );
    // Float to integer rounds half away from zero; -0.4 rounds to zero.
    assert_unordered(
        &cast_where(&[1, 2, 3, 5], cast(f(), DataType::Int8)),
        &cat,
        &[
            pair(1, Some(3)),
            pair(2, Some(-3)),
            pair(3, Some(127)),
            pair(5, Some(0)),
        ],
    );
    assert_error(
        &cast_where(&[3], cast(x(), DataType::Int8)),
        &cat,
        ErrorCode::Overflow,
    );
    assert_error(
        &cast_where(&[4], cast(x(), DataType::Int8)),
        &cat,
        ErrorCode::Overflow,
    );
    // TRY_CAST maps the same failures, including a non-finite float, to NULL.
    assert_unordered(
        &cast_where(&[1, 2, 3, 4], try_cast(x(), DataType::Int8)),
        &cat,
        &[
            pair(1, Some(127)),
            pair(2, Some(-128)),
            pair(3, None),
            pair(4, None),
        ],
    );
    assert_unordered(
        &cast_where(&[4], try_cast(f(), DataType::Int8)),
        &cat,
        &[pair(4, None)],
    );
    assert_error(
        &cast_where(&[4], cast(f(), DataType::Int8)),
        &cat,
        ErrorCode::Overflow,
    );
}

// ---------------------------------------------------------------------------------------------
// Unsigned integers
// ---------------------------------------------------------------------------------------------

const ABOVE_I64: u64 = i64::MAX as u64 + 1;

fn unsigned_table() -> (Schema, Catalog) {
    let s = schema(&[
        ("id", DataType::Int32),
        ("u8", DataType::UInt8),
        ("u16", DataType::UInt16),
        ("u32", DataType::UInt32),
        ("u64", DataType::UInt64),
    ]);
    let rows = vec![
        (1, Some(0u8), Some(0u16), Some(0u32), Some(0u64)),
        (
            2,
            Some(u8::MAX),
            Some(u16::MAX),
            Some(u32::MAX),
            Some(u64::MAX),
        ),
        (3, Some(128), Some(32768), Some(1 << 31), Some(ABOVE_I64)),
        (
            4,
            Some(127),
            Some(32767),
            Some(i32::MAX as u32),
            Some(i64::MAX as u64),
        ),
        (5, None, None, None, None),
        (6, Some(1), Some(1), Some(1), Some(1)),
    ]
    .into_iter()
    .map(|(id, a, b, c, d)| {
        vec![
            ScalarValue::Int32(id),
            a.map_or(null(DataType::UInt8), Into::into),
            b.map_or(null(DataType::UInt16), Into::into),
            c.map_or(null(DataType::UInt32), Into::into),
            d.map_or(null(DataType::UInt64), Into::into),
        ]
    })
    .collect();
    let cat = catalog(&[("unsigned", &s, rows)]);
    (s, cat)
}

#[test]
fn unsigned_filters_compare_values_above_the_signed_range() {
    let (s, cat) = unsigned_table();
    let t = |name: &str, data_type: DataType| c(name, data_type);
    for (predicate, ids) in [
        (t("u8", DataType::UInt8).gt(lit(127u8)), &[2, 3][..]),
        (t("u16", DataType::UInt16).gte(lit(32768u16)), &[2, 3]),
        (t("u32", DataType::UInt32).gt(lit(i32::MAX as u32)), &[2, 3]),
        (t("u64", DataType::UInt64).gt(lit(i64::MAX as u64)), &[2, 3]),
        (t("u64", DataType::UInt64).eq(lit(u64::MAX)), &[2]),
        (t("u64", DataType::UInt64).lt(lit(ABOVE_I64)), &[1, 4, 6]),
        (is_null(t("u32", DataType::UInt32)), &[5]),
        (
            Expr::Between {
                expr: Box::new(t("u64", DataType::UInt64)),
                negated: false,
                low: Box::new(lit(1u64)),
                high: Box::new(lit(ABOVE_I64)),
            },
            &[3, 4, 6],
        ),
        (
            Expr::InList {
                expr: Box::new(t("u64", DataType::UInt64)),
                list: vec![lit(u64::MAX), lit(0u64)],
                negated: false,
            },
            &[1, 2],
        ),
    ] {
        assert_ids(&filter(scan("unsigned", &s), predicate), &cat, ids);
    }
}

#[test]
fn unsigned_sort_and_top_k_use_unsigned_order() {
    let (s, cat) = unsigned_table();
    let t = ("unsigned", &s);
    for (name, data_type) in [
        ("u8", DataType::UInt8),
        ("u16", DataType::UInt16),
        ("u32", DataType::UInt32),
        ("u64", DataType::UInt64),
    ] {
        let key = || c(name, data_type.clone());
        assert_sorted_ids(t, &cat, key(), (true, false), None, &[1, 6, 4, 3, 2, 5]);
        assert_sorted_ids(t, &cat, key(), (false, true), None, &[5, 2, 3, 4, 6, 1]);
        assert_sorted_ids(t, &cat, key(), (false, false), Some(2), &[2, 3]);
        assert_sorted_ids(t, &cat, key(), (true, true), Some(3), &[5, 1, 6]);
    }
}

#[test]
fn unsigned_aggregates_widen_sum_and_report_uint64_overflow() {
    let (s, cat) = unsigned_table();
    let plan = aggregate(
        scan("unsigned", &s),
        vec![],
        vec![
            (
                sum(c("u8", DataType::UInt8)),
                field("s8", DataType::UInt64, true),
            ),
            (
                sum(c("u16", DataType::UInt16)),
                field("s16", DataType::UInt64, true),
            ),
            (
                sum(c("u32", DataType::UInt32)),
                field("s32", DataType::UInt64, true),
            ),
            (
                min(c("u64", DataType::UInt64)),
                field("lo", DataType::UInt64, true),
            ),
            (
                max(c("u64", DataType::UInt64)),
                field("hi", DataType::UInt64, true),
            ),
            (
                count(c("u64", DataType::UInt64)),
                field("n", DataType::Int64, false),
            ),
        ],
    );
    assert_ordered(
        &plan,
        &cat,
        &[vec![
            ScalarValue::UInt64(255 + 128 + 127 + 1),
            ScalarValue::UInt64(65535 + 32768 + 32767 + 1),
            ScalarValue::UInt64(u64::from(u32::MAX) + (1 << 31) + i32::MAX as u64 + 1),
            ScalarValue::UInt64(0),
            ScalarValue::UInt64(u64::MAX),
            ScalarValue::Int64(5),
        ]],
    );
    let u64_sum = |predicate: Expr| {
        aggregate(
            Box::new(filter(scan("unsigned", &s), predicate)),
            vec![],
            vec![(
                sum(c("u64", DataType::UInt64)),
                field("s", DataType::UInt64, true),
            )],
        )
    };
    let id_in = |ids: &[i32]| Expr::InList {
        expr: Box::new(c("id", DataType::Int32)),
        list: ids.iter().map(|id| lit(*id)).collect(),
        negated: false,
    };
    // u64::MAX + 0 + NULL fits; i64::MAX + 2^63 = u64::MAX fits exactly.
    assert_ordered(
        &u64_sum(id_in(&[1, 2, 5])),
        &cat,
        &[vec![ScalarValue::UInt64(u64::MAX)]],
    );
    assert_ordered(
        &u64_sum(id_in(&[3, 4])),
        &cat,
        &[vec![ScalarValue::UInt64(u64::MAX)]],
    );
    // One more unit no longer fits in UInt64.
    assert_error(&u64_sum(id_in(&[2, 6])), &cat, ErrorCode::Overflow);
    assert_error(&u64_sum(id_in(&[3, 4, 6])), &cat, ErrorCode::Overflow);
    // A grouped SUM fails when any single group overflows.
    let grouped = aggregate(
        scan("unsigned", &s),
        vec![(
            is_null(c("u8", DataType::UInt8)),
            field("g", DataType::Boolean, false),
        )],
        vec![(
            sum(c("u64", DataType::UInt64)),
            field("s", DataType::UInt64, true),
        )],
    );
    assert_error(&grouped, &cat, ErrorCode::Overflow);
}

#[test]
fn unsigned_group_by_keeps_high_bit_values_distinct() {
    let s = schema(&[("k", DataType::UInt64), ("k32", DataType::UInt32)]);
    let rows = [
        (Some(u64::MAX), Some(u32::MAX)),
        (Some(ABOVE_I64), Some(1 << 31)),
        (Some(i64::MAX as u64), Some(i32::MAX as u32)),
        (Some(u64::MAX), Some(u32::MAX)),
        (None, None),
        (Some(ABOVE_I64), Some(1 << 31)),
        (Some(0), Some(0)),
    ]
    .map(|(a, b)| {
        vec![
            a.map_or(null(DataType::UInt64), ScalarValue::UInt64),
            b.map_or(null(DataType::UInt32), ScalarValue::UInt32),
        ]
    })
    .to_vec();
    let cat = catalog(&[("ukeys", &s, rows)]);
    for (name, data_type, keys) in [
        (
            "k",
            DataType::UInt64,
            [
                ScalarValue::UInt64(u64::MAX),
                ScalarValue::UInt64(ABOVE_I64),
                ScalarValue::UInt64(i64::MAX as u64),
                ScalarValue::UInt64(0),
            ],
        ),
        (
            "k32",
            DataType::UInt32,
            [
                ScalarValue::UInt32(u32::MAX),
                ScalarValue::UInt32(1 << 31),
                ScalarValue::UInt32(i32::MAX as u32),
                ScalarValue::UInt32(0),
            ],
        ),
    ] {
        let plan = aggregate(
            scan("ukeys", &s),
            vec![(
                c(name, data_type.clone()),
                field(name, data_type.clone(), true),
            )],
            vec![(count_star(), field("n", DataType::Int64, false))],
        );
        let [max_key, high, low, zero] = keys;
        assert_unordered(
            &plan,
            &cat,
            &[
                vec![max_key, ScalarValue::Int64(2)],
                vec![high, ScalarValue::Int64(2)],
                vec![low, ScalarValue::Int64(1)],
                vec![zero, ScalarValue::Int64(1)],
                vec![null(data_type), ScalarValue::Int64(1)],
            ],
        );
    }
}

#[test]
fn unsigned_join_keys_match_exactly_across_widths() {
    let (s, cat) = unsigned_table();
    let other = schema(&[("o_id", DataType::Int32), ("o64", DataType::UInt64)]);
    let mut cat = cat;
    cat.extend(catalog(&[(
        "other",
        &other,
        [
            (30, Some(u64::MAX)),
            (31, Some(ABOVE_I64)),
            (32, None),
            (33, Some(u64::from(u32::MAX))),
            (34, Some(u64::from(u32::MAX) + 1)),
            (35, Some(1)),
        ]
        .map(|(id, k)| {
            vec![
                ScalarValue::Int32(id),
                k.map_or(null(DataType::UInt64), ScalarValue::UInt64),
            ]
        })
        .to_vec(),
    )]));
    let pair = |l: i32, r: i32| vec![ScalarValue::Int32(l), ScalarValue::Int32(r)];
    for (key, data_type, expected) in [
        (
            "u64",
            DataType::UInt64,
            vec![pair(2, 30), pair(3, 31), pair(6, 35)],
        ),
        // UInt32 against UInt64: u32::MAX matches, u32::MAX + 1 does not wrap to 0.
        ("u32", DataType::UInt32, vec![pair(2, 33), pair(6, 35)]),
        ("u8", DataType::UInt8, vec![pair(6, 35)]),
    ] {
        let plan = project(
            Box::new(join(
                ("unsigned", &s),
                ("other", &other),
                JoinType::Inner,
                (c(key, data_type), c("o64", DataType::UInt64)),
            )),
            vec![
                (c("id", DataType::Int32), field("id", DataType::Int32, true)),
                (
                    c("o_id", DataType::Int32),
                    field("o_id", DataType::Int32, true),
                ),
            ],
        );
        assert_unordered(&plan, &cat, &expected);
    }
}

#[test]
fn unsigned_arithmetic_and_casts_reject_out_of_range_results() {
    let (s, cat) = unsigned_table();
    let compute = |id: i32, expr: Expr, data_type: DataType| {
        project(
            Box::new(filter(
                scan("unsigned", &s),
                c("id", DataType::Int32).eq(lit(id)),
            )),
            vec![(expr, field("r", data_type, true))],
        )
    };
    let u8c = || c("u8", DataType::UInt8);
    let u64c = || c("u64", DataType::UInt64);
    assert_unordered(
        &compute(4, u8c().add(lit(128u8)), DataType::UInt8),
        &cat,
        &[vec![ScalarValue::UInt8(255)]],
    );
    assert_unordered(
        &compute(3, u64c().sub(lit(1u64)), DataType::UInt64),
        &cat,
        &[vec![ScalarValue::UInt64(i64::MAX as u64)]],
    );
    for (id, expr) in [
        (2, u8c().add(lit(1u8))),
        // Unsigned subtraction below zero is an overflow, not a wrap.
        (1, u8c().sub(lit(1u8))),
        (3, u8c().mul(lit(2u8))),
    ] {
        assert_error(
            &compute(id, expr, DataType::UInt8),
            &cat,
            ErrorCode::Overflow,
        );
    }
    assert_error(
        &compute(2, u64c().add(lit(1u64)), DataType::UInt64),
        &cat,
        ErrorCode::Overflow,
    );
    assert_error(
        &compute(1, u64c().sub(lit(1u64)), DataType::UInt64),
        &cat,
        ErrorCode::Overflow,
    );
    // Casts between signedness preserve the value or fail.
    assert_unordered(
        &compute(4, cast(u64c(), DataType::Int64), DataType::Int64),
        &cat,
        &[vec![ScalarValue::Int64(i64::MAX)]],
    );
    assert_unordered(
        &compute(2, cast(u8c(), DataType::Int32), DataType::Int32),
        &cat,
        &[vec![ScalarValue::Int32(255)]],
    );
    assert_error(
        &compute(3, cast(u64c(), DataType::Int64), DataType::Int64),
        &cat,
        ErrorCode::Overflow,
    );
    assert_error(
        &compute(3, cast(u8c(), DataType::Int8), DataType::Int8),
        &cat,
        ErrorCode::Overflow,
    );
    assert_error(
        &compute(1, cast(lit(-1i64), DataType::UInt64), DataType::UInt64),
        &cat,
        ErrorCode::Overflow,
    );
    assert_unordered(
        &compute(3, try_cast(u64c(), DataType::Int64), DataType::Int64),
        &cat,
        &[vec![null(DataType::Int64)]],
    );
    assert_unordered(
        &compute(
            2,
            cast(c("u32", DataType::UInt32), DataType::UInt64),
            DataType::UInt64,
        ),
        &cat,
        &[vec![ScalarValue::UInt64(u64::from(u32::MAX))]],
    );
}

// ---------------------------------------------------------------------------------------------
// Float32
// ---------------------------------------------------------------------------------------------

fn float32_table() -> (Schema, Catalog) {
    let s = schema(&[("id", DataType::Int32), ("f", DataType::Float32)]);
    let rows = [
        (1, Some(f32::NEG_INFINITY)),
        (2, Some(-1.5)),
        (3, Some(-0.0)),
        (4, Some(0.0)),
        (5, Some(1.5)),
        (6, Some(f32::INFINITY)),
        (7, Some(f32::NAN)),
        (8, None),
        (9, Some(-f32::NAN)),
    ]
    .map(|(id, f)| {
        vec![
            ScalarValue::Int32(id),
            f.map_or(null(DataType::Float32), Into::into),
        ]
    })
    .to_vec();
    let cat = catalog(&[("floats", &s, rows)]);
    (s, cat)
}

#[test]
fn float32_comparisons_treat_nan_as_the_largest_value() {
    let (s, cat) = float32_table();
    let f = || c("f", DataType::Float32);
    for (predicate, ids) in [
        // -0.0 and +0.0 compare equal.
        (f().eq(lit(0.0f32)), &[3, 4][..]),
        (f().eq(lit(-0.0f32)), &[3, 4]),
        (f().lt(lit(0.0f32)), &[1, 2]),
        // Every NaN equals every other NaN and is greater than +Infinity.
        (f().eq(lit(f32::NAN)), &[7, 9]),
        (f().gt(lit(1.0f32)), &[5, 6, 7, 9]),
        (f().gt(lit(f32::INFINITY)), &[7, 9]),
        (f().gte(lit(f32::INFINITY)), &[6, 7, 9]),
        (f().lt(lit(f32::NAN)), &[1, 2, 3, 4, 5, 6]),
        (f().neq(lit(f32::NAN)), &[1, 2, 3, 4, 5, 6]),
        (f().eq(lit(f32::NEG_INFINITY)), &[1]),
        (is_null(f()), &[8]),
        (is_not_null(f()), &[1, 2, 3, 4, 5, 6, 7, 9]),
    ] {
        assert_ids(&filter(scan("floats", &s), predicate), &cat, ids);
    }
}

#[test]
fn float32_sort_and_top_k_place_nan_after_infinity() {
    let (s, cat) = float32_table();
    let t = ("floats", &s);
    let f = || c("f", DataType::Float32);
    // Ties (-0.0/+0.0 and the two NaNs) fall back to the id key.
    assert_sorted_ids(
        t,
        &cat,
        f(),
        (true, false),
        None,
        &[1, 2, 3, 4, 5, 6, 7, 9, 8],
    );
    assert_sorted_ids(
        t,
        &cat,
        f(),
        (true, true),
        None,
        &[8, 1, 2, 3, 4, 5, 6, 7, 9],
    );
    assert_sorted_ids(
        t,
        &cat,
        f(),
        (false, true),
        None,
        &[8, 7, 9, 6, 5, 3, 4, 2, 1],
    );
    assert_sorted_ids(
        t,
        &cat,
        f(),
        (false, false),
        None,
        &[7, 9, 6, 5, 3, 4, 2, 1, 8],
    );
    assert_sorted_ids(t, &cat, f(), (false, false), Some(3), &[7, 9, 6]);
    assert_sorted_ids(t, &cat, f(), (true, false), Some(4), &[1, 2, 3, 4]);
    assert_sorted_ids(t, &cat, f(), (false, true), Some(1), &[8]);
}

#[test]
fn float32_grouping_merges_signed_zeros_and_nans() {
    let (s, cat) = float32_table();
    let f = || c("f", DataType::Float32);
    let plan = aggregate(
        scan("floats", &s),
        vec![(f(), field("f", DataType::Float32, true))],
        vec![(count_star(), field("n", DataType::Int64, false))],
    );
    let group = |f: ScalarValue, n: i64| vec![f, ScalarValue::Int64(n)];
    assert_unordered(
        &plan,
        &cat,
        &[
            group(f32::NEG_INFINITY.into(), 1),
            group((-1.5f32).into(), 1),
            group(0.0f32.into(), 2),
            group(1.5f32.into(), 1),
            group(f32::INFINITY.into(), 1),
            group(f32::NAN.into(), 2),
            group(null(DataType::Float32), 1),
        ],
    );
    // The merged zero group reports +0.0.
    for config in configs() {
        let rows = execute(&plan, &cat, &config).unwrap();
        let zero = rows
            .iter()
            .find_map(|row| match row[0] {
                ScalarValue::Float32(v) if v == 0.0 => Some(v),
                _ => None,
            })
            .unwrap();
        assert!(zero.is_sign_positive(), "drivers={}", config.num_drivers);
    }
    let global = aggregate(
        scan("floats", &s),
        vec![],
        vec![
            (min(f()), field("lo", DataType::Float32, true)),
            (max(f()), field("hi", DataType::Float32, true)),
            (count(f()), field("n", DataType::Int64, false)),
        ],
    );
    assert_ordered(
        &global,
        &cat,
        &[vec![
            f32::NEG_INFINITY.into(),
            f32::NAN.into(),
            ScalarValue::Int64(8),
        ]],
    );
    // SUM(Float32) accumulates in Float64.
    let finite = aggregate(
        Box::new(filter(
            scan("floats", &s),
            Expr::InList {
                expr: Box::new(c("id", DataType::Int32)),
                list: [2, 3, 4, 5, 8].map(lit).to_vec(),
                negated: false,
            },
        )),
        vec![],
        vec![(sum(f()), field("s", DataType::Float64, true))],
    );
    assert_ordered(&finite, &cat, &[vec![ScalarValue::Float64(0.0)]]);
}

#[test]
fn float32_join_matches_signed_zeros_and_nans_but_not_nulls() {
    let (s, cat) = float32_table();
    let build = schema(&[("b_id", DataType::Int32), ("bf", DataType::Float32)]);
    let mut cat = cat;
    cat.extend(catalog(&[(
        "float_build",
        &build,
        [
            (40, Some(0.0f32)),
            (41, Some(f32::NAN)),
            (42, None),
            (43, Some(f32::INFINITY)),
            (44, Some(2.0)),
        ]
        .map(|(id, f)| {
            vec![
                ScalarValue::Int32(id),
                f.map_or(null(DataType::Float32), Into::into),
            ]
        })
        .to_vec(),
    )]));
    let plan = project(
        Box::new(join(
            ("floats", &s),
            ("float_build", &build),
            JoinType::Inner,
            (c("f", DataType::Float32), c("bf", DataType::Float32)),
        )),
        vec![
            (c("id", DataType::Int32), field("id", DataType::Int32, true)),
            (
                c("b_id", DataType::Int32),
                field("b_id", DataType::Int32, true),
            ),
        ],
    );
    let pair = |l: i32, r: i32| vec![ScalarValue::Int32(l), ScalarValue::Int32(r)];
    assert_unordered(
        &plan,
        &cat,
        &[
            pair(3, 40),
            pair(4, 40),
            pair(6, 43),
            pair(7, 41),
            pair(9, 41),
        ],
    );
}

#[test]
fn float32_arithmetic_and_casts() {
    let (s, cat) = float32_table();
    let f = || c("f", DataType::Float32);
    let compute = |ids: &[i32], expr: Expr, data_type: DataType| {
        project(
            Box::new(filter(
                scan("floats", &s),
                Expr::InList {
                    expr: Box::new(c("id", DataType::Int32)),
                    list: ids.iter().map(|id| lit(*id)).collect(),
                    negated: false,
                },
            )),
            vec![
                (c("id", DataType::Int32), field("id", DataType::Int32, true)),
                (expr, field("r", data_type, true)),
            ],
        )
    };
    let row = |id: i32, v: ScalarValue| vec![ScalarValue::Int32(id), v];
    // Float32 arithmetic stays in Float32 and follows IEEE 754 for infinities.
    assert_unordered(
        &compute(&[2, 5, 6, 8], f().mul(lit(2.0f32)), DataType::Float32),
        &cat,
        &[
            row(2, (-3.0f32).into()),
            row(5, 3.0f32.into()),
            row(6, f32::INFINITY.into()),
            row(8, null(DataType::Float32)),
        ],
    );
    // Widening to Float64 is exact.
    assert_unordered(
        &compute(&[2, 6, 7], cast(f(), DataType::Float64), DataType::Float64),
        &cat,
        &[
            row(2, ScalarValue::Float64(-1.5)),
            row(6, ScalarValue::Float64(f64::INFINITY)),
            row(7, ScalarValue::Float64(f64::NAN)),
        ],
    );
    assert_unordered(
        &compute(&[2, 5], cast(f(), DataType::Int32), DataType::Int32),
        &cat,
        &[
            row(2, ScalarValue::Int32(-2)),
            row(5, ScalarValue::Int32(2)),
        ],
    );
    assert_unordered(
        &compute(
            &[1, 6, 7, 8],
            try_cast(f(), DataType::Int64),
            DataType::Int64,
        ),
        &cat,
        &[
            row(1, null(DataType::Int64)),
            row(6, null(DataType::Int64)),
            row(7, null(DataType::Int64)),
            row(8, null(DataType::Int64)),
        ],
    );
    // Non-finite values have no integer representation.
    for id in [1, 6, 7] {
        assert_error(
            &compute(&[id], cast(f(), DataType::Int64), DataType::Int64),
            &cat,
            ErrorCode::Overflow,
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Date32 and TimestampMicros
// ---------------------------------------------------------------------------------------------

/// 0001-01-01 as days since 1970-01-01.
const FIRST_CE_DAY: i32 = -719_162;
const MICROS_PER_DAY: i64 = 86_400_000_000;

fn temporal_table() -> (Schema, Catalog) {
    let s = schema(&[
        ("id", DataType::Int32),
        ("d", DataType::Date32),
        ("ts", DataType::TimestampMicros),
    ]);
    let rows = [
        (
            1,
            Some(FIRST_CE_DAY),
            Some(i64::from(FIRST_CE_DAY) * MICROS_PER_DAY),
        ),
        (2, Some(-1), Some(-1)),
        (3, Some(0), Some(0)),
        (4, Some(1), Some(MICROS_PER_DAY)),
        (5, None, None),
        (6, Some(-1), Some(-MICROS_PER_DAY)),
        (7, Some(-25_567), Some(-25_567 * MICROS_PER_DAY + 1)),
    ]
    .map(|(id, d, ts)| {
        vec![
            ScalarValue::Int32(id),
            d.map_or(null(DataType::Date32), ScalarValue::Date32),
            ts.map_or(
                null(DataType::TimestampMicros),
                ScalarValue::TimestampMicros,
            ),
        ]
    })
    .to_vec();
    let cat = catalog(&[("temporal", &s, rows)]);
    (s, cat)
}

#[test]
fn temporal_filters_before_and_after_the_epoch() {
    let (s, cat) = temporal_table();
    let d = || c("d", DataType::Date32);
    let ts = || c("ts", DataType::TimestampMicros);
    for (predicate, ids) in [
        (d().lt(lit(ScalarValue::Date32(0))), &[1, 2, 6, 7][..]),
        (d().eq(lit(ScalarValue::Date32(-1))), &[2, 6]),
        (
            Expr::Between {
                expr: Box::new(d()),
                negated: false,
                low: Box::new(lit(ScalarValue::Date32(-1))),
                high: Box::new(lit(ScalarValue::Date32(0))),
            },
            &[2, 3, 6],
        ),
        (d().lte(lit(ScalarValue::Date32(FIRST_CE_DAY))), &[1]),
        (is_null(d()), &[5]),
        (ts().lt(lit(ScalarValue::TimestampMicros(0))), &[1, 2, 6, 7]),
        (ts().gte(lit(ScalarValue::TimestampMicros(-1))), &[2, 3, 4]),
        (
            ts().gt(lit(ScalarValue::TimestampMicros(-MICROS_PER_DAY))),
            &[2, 3, 4],
        ),
    ] {
        assert_ids(&filter(scan("temporal", &s), predicate), &cat, ids);
    }
}

#[test]
fn temporal_sort_and_top_k_order_negative_values_first() {
    let (s, cat) = temporal_table();
    let t = ("temporal", &s);
    let d = || c("d", DataType::Date32);
    let ts = || c("ts", DataType::TimestampMicros);
    assert_sorted_ids(t, &cat, d(), (true, false), None, &[1, 7, 2, 6, 3, 4, 5]);
    assert_sorted_ids(t, &cat, d(), (false, true), None, &[5, 4, 3, 2, 6, 7, 1]);
    assert_sorted_ids(t, &cat, d(), (true, true), Some(2), &[5, 1]);
    assert_sorted_ids(t, &cat, ts(), (true, false), None, &[1, 7, 6, 2, 3, 4, 5]);
    assert_sorted_ids(t, &cat, ts(), (false, false), Some(3), &[4, 3, 2]);
}

#[test]
fn temporal_group_by_join_and_extremes() {
    let (s, cat) = temporal_table();
    let d = || c("d", DataType::Date32);
    let grouped = aggregate(
        scan("temporal", &s),
        vec![(d(), field("d", DataType::Date32, true))],
        vec![
            (count_star(), field("n", DataType::Int64, false)),
            (
                min(c("ts", DataType::TimestampMicros)),
                field("first_ts", DataType::TimestampMicros, true),
            ),
        ],
    );
    let group = |d: ScalarValue, n: i64, ts: ScalarValue| vec![d, ScalarValue::Int64(n), ts];
    assert_unordered(
        &grouped,
        &cat,
        &[
            group(
                ScalarValue::Date32(FIRST_CE_DAY),
                1,
                ScalarValue::TimestampMicros(i64::from(FIRST_CE_DAY) * MICROS_PER_DAY),
            ),
            group(
                ScalarValue::Date32(-1),
                2,
                ScalarValue::TimestampMicros(-MICROS_PER_DAY),
            ),
            group(ScalarValue::Date32(0), 1, ScalarValue::TimestampMicros(0)),
            group(
                ScalarValue::Date32(1),
                1,
                ScalarValue::TimestampMicros(MICROS_PER_DAY),
            ),
            group(
                ScalarValue::Date32(-25_567),
                1,
                ScalarValue::TimestampMicros(-25_567 * MICROS_PER_DAY + 1),
            ),
            group(null(DataType::Date32), 1, null(DataType::TimestampMicros)),
        ],
    );
    let extremes = aggregate(
        scan("temporal", &s),
        vec![],
        vec![
            (min(d()), field("lo", DataType::Date32, true)),
            (max(d()), field("hi", DataType::Date32, true)),
            (
                max(c("ts", DataType::TimestampMicros)),
                field("last", DataType::TimestampMicros, true),
            ),
        ],
    );
    assert_ordered(
        &extremes,
        &cat,
        &[vec![
            ScalarValue::Date32(FIRST_CE_DAY),
            ScalarValue::Date32(1),
            ScalarValue::TimestampMicros(MICROS_PER_DAY),
        ]],
    );
    let days = schema(&[("day_id", DataType::Int32), ("day", DataType::Date32)]);
    let mut cat = cat;
    cat.extend(catalog(&[(
        "days",
        &days,
        [
            (50, Some(-1)),
            (51, None),
            (52, Some(FIRST_CE_DAY)),
            (53, Some(2)),
        ]
        .map(|(id, d)| {
            vec![
                ScalarValue::Int32(id),
                d.map_or(null(DataType::Date32), ScalarValue::Date32),
            ]
        })
        .to_vec(),
    )]));
    let joined = project(
        Box::new(join(
            ("temporal", &s),
            ("days", &days),
            JoinType::Inner,
            (d(), c("day", DataType::Date32)),
        )),
        vec![
            (c("id", DataType::Int32), field("id", DataType::Int32, true)),
            (
                c("day_id", DataType::Int32),
                field("day_id", DataType::Int32, true),
            ),
        ],
    );
    let pair = |l: i32, r: i32| vec![ScalarValue::Int32(l), ScalarValue::Int32(r)];
    assert_unordered(&joined, &cat, &[pair(1, 52), pair(2, 50), pair(6, 50)]);
}

#[test]
fn temporal_casts_floor_before_the_epoch() {
    let (s, cat) = temporal_table();
    let compute = |ids: &[i32], expr: Expr, data_type: DataType| {
        project(
            Box::new(filter(
                scan("temporal", &s),
                Expr::InList {
                    expr: Box::new(c("id", DataType::Int32)),
                    list: ids.iter().map(|id| lit(*id)).collect(),
                    negated: false,
                },
            )),
            vec![
                (c("id", DataType::Int32), field("id", DataType::Int32, true)),
                (expr, field("r", data_type, true)),
            ],
        )
    };
    let row = |id: i32, v: ScalarValue| vec![ScalarValue::Int32(id), v];
    // A date becomes midnight UTC.
    assert_unordered(
        &compute(
            &[1, 2, 5],
            cast(c("d", DataType::Date32), DataType::TimestampMicros),
            DataType::TimestampMicros,
        ),
        &cat,
        &[
            row(
                1,
                ScalarValue::TimestampMicros(i64::from(FIRST_CE_DAY) * MICROS_PER_DAY),
            ),
            row(2, ScalarValue::TimestampMicros(-MICROS_PER_DAY)),
            row(5, null(DataType::TimestampMicros)),
        ],
    );
    // One microsecond before the epoch belongs to 1969-12-31, and one microsecond after
    // 1900-01-01 midnight stays on that day.
    assert_unordered(
        &compute(
            &[2, 3, 6, 7],
            cast(c("ts", DataType::TimestampMicros), DataType::Date32),
            DataType::Date32,
        ),
        &cat,
        &[
            row(2, ScalarValue::Date32(-1)),
            row(3, ScalarValue::Date32(0)),
            row(6, ScalarValue::Date32(-1)),
            row(7, ScalarValue::Date32(-25_567)),
        ],
    );
}

// ---------------------------------------------------------------------------------------------
// Binary
// ---------------------------------------------------------------------------------------------

fn binary_table() -> (Schema, Catalog) {
    let s = schema(&[("id", DataType::Int32), ("b", DataType::Binary)]);
    let long_low = vec![0xab; 20];
    let mut long_high = vec![0xab; 19];
    long_high.push(0xac);
    let rows = [
        (1, Some(vec![])),
        (2, Some(vec![0x00])),
        (3, Some(vec![0x00, 0x00])),
        (4, Some(vec![0x01])),
        (5, Some(vec![0xff])),
        (6, None),
        (7, Some(vec![0xff])),
        (8, Some(long_low)),
        (9, Some(long_high)),
    ]
    .map(|(id, b)| {
        vec![
            ScalarValue::Int32(id),
            b.map_or(null(DataType::Binary), ScalarValue::Binary),
        ]
    })
    .to_vec();
    let cat = catalog(&[("bytes", &s, rows)]);
    (s, cat)
}

#[test]
fn binary_filters_compare_unsigned_bytes() {
    let (s, cat) = binary_table();
    let b = || c("b", DataType::Binary);
    let bytes = |v: &[u8]| lit(ScalarValue::Binary(v.to_vec()));
    for (predicate, ids) in [
        (b().eq(bytes(&[0xff])), &[5, 7][..]),
        // The empty value is not NULL.
        (b().eq(bytes(&[])), &[1]),
        (b().gt(bytes(&[0x00])), &[3, 4, 5, 7, 8, 9]),
        (b().lt(bytes(&[0x01])), &[1, 2, 3]),
        (b().eq(bytes(&[0xab; 20])), &[8]),
        (is_null(b()), &[6]),
    ] {
        assert_ids(&filter(scan("bytes", &s), predicate), &cat, ids);
    }
}

#[test]
fn binary_sort_and_top_k_are_lexicographic() {
    let (s, cat) = binary_table();
    let t = ("bytes", &s);
    let b = || c("b", DataType::Binary);
    assert_sorted_ids(
        t,
        &cat,
        b(),
        (true, false),
        None,
        &[1, 2, 3, 4, 8, 9, 5, 7, 6],
    );
    assert_sorted_ids(
        t,
        &cat,
        b(),
        (false, true),
        None,
        &[6, 5, 7, 9, 8, 4, 3, 2, 1],
    );
    assert_sorted_ids(t, &cat, b(), (false, false), Some(3), &[5, 7, 9]);
    assert_sorted_ids(t, &cat, b(), (true, false), Some(2), &[1, 2]);
}

#[test]
fn binary_group_by_and_join_keys() {
    let (s, cat) = binary_table();
    let b = || c("b", DataType::Binary);
    let grouped = aggregate(
        scan("bytes", &s),
        vec![(b(), field("b", DataType::Binary, true))],
        vec![(count_star(), field("n", DataType::Int64, false))],
    );
    let group = |b: Option<Vec<u8>>, n: i64| {
        vec![
            b.map_or(null(DataType::Binary), ScalarValue::Binary),
            ScalarValue::Int64(n),
        ]
    };
    let mut long_high = vec![0xab; 19];
    long_high.push(0xac);
    assert_unordered(
        &grouped,
        &cat,
        &[
            group(Some(vec![]), 1),
            group(Some(vec![0x00]), 1),
            group(Some(vec![0x00, 0x00]), 1),
            group(Some(vec![0x01]), 1),
            group(Some(vec![0xff]), 2),
            group(Some(vec![0xab; 20]), 1),
            group(Some(long_high), 1),
            group(None, 1),
        ],
    );
    let other = schema(&[("o_id", DataType::Int32), ("ob", DataType::Binary)]);
    let mut cat = cat;
    cat.extend(catalog(&[(
        "other_bytes",
        &other,
        [
            (60, Some(vec![0xff])),
            (61, Some(vec![])),
            (62, None),
            (63, Some(vec![0xab; 20])),
            (64, Some(vec![0x00, 0x01])),
        ]
        .map(|(id, b)| {
            vec![
                ScalarValue::Int32(id),
                b.map_or(null(DataType::Binary), ScalarValue::Binary),
            ]
        })
        .to_vec(),
    )]));
    let joined = project(
        Box::new(join(
            ("bytes", &s),
            ("other_bytes", &other),
            JoinType::Inner,
            (b(), c("ob", DataType::Binary)),
        )),
        vec![
            (c("id", DataType::Int32), field("id", DataType::Int32, true)),
            (
                c("o_id", DataType::Int32),
                field("o_id", DataType::Int32, true),
            ),
        ],
    );
    let pair = |l: i32, r: i32| vec![ScalarValue::Int32(l), ScalarValue::Int32(r)];
    assert_unordered(
        &joined,
        &cat,
        &[pair(1, 61), pair(5, 60), pair(7, 60), pair(8, 63)],
    );
}

// ---------------------------------------------------------------------------------------------
// Null type
// ---------------------------------------------------------------------------------------------

#[test]
fn null_typed_columns_filter_group_sort_and_never_join() {
    let s = schema(&[("id", DataType::Int32), ("n", DataType::Null)]);
    let rows: Vec<Row> = (1..=5)
        .map(|id| vec![ScalarValue::Int32(id), null(DataType::Null)])
        .collect();
    let other = schema(&[("o_id", DataType::Int32), ("on", DataType::Null)]);
    let other_rows: Vec<Row> = (10..=11)
        .map(|id| vec![ScalarValue::Int32(id), null(DataType::Null)])
        .collect();
    let cat = catalog(&[("nulls", &s, rows), ("other_nulls", &other, other_rows)]);
    let n = || c("n", DataType::Null);
    assert_ids(
        &filter(scan("nulls", &s), is_null(n())),
        &cat,
        &[1, 2, 3, 4, 5],
    );
    assert_ids(&filter(scan("nulls", &s), is_not_null(n())), &cat, &[]);
    let counts = aggregate(
        scan("nulls", &s),
        vec![],
        vec![
            (count(n()), field("n", DataType::Int64, false)),
            (count_star(), field("rows", DataType::Int64, false)),
        ],
    );
    assert_ordered(
        &counts,
        &cat,
        &[vec![ScalarValue::Int64(0), ScalarValue::Int64(5)]],
    );
    let grouped = aggregate(
        scan("nulls", &s),
        vec![(n(), field("n", DataType::Null, true))],
        vec![(count_star(), field("rows", DataType::Int64, false))],
    );
    assert_unordered(
        &grouped,
        &cat,
        &[vec![null(DataType::Null), ScalarValue::Int64(5)]],
    );
    assert_sorted_ids(
        ("nulls", &s),
        &cat,
        n(),
        (false, true),
        None,
        &[1, 2, 3, 4, 5],
    );
    assert_sorted_ids(("nulls", &s), &cat, n(), (true, false), Some(2), &[1, 2]);
    let joined = join(
        ("nulls", &s),
        ("other_nulls", &other),
        JoinType::Inner,
        (n(), c("on", DataType::Null)),
    );
    assert_unordered(&joined, &cat, &[]);
    let anti = join(
        ("nulls", &s),
        ("other_nulls", &other),
        JoinType::LeftAnti,
        (n(), c("on", DataType::Null)),
    );
    assert_ids(&anti, &cat, &[1, 2, 3, 4, 5]);
}
