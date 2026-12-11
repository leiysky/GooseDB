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

use goose_dataframe::SessionContext;
use goose_ir::DataType;
use goose_ir::ScalarValue;

use crate::parquet_fixture::collect_rows;
use crate::sql_fixture::SqlFixture;

fn assert_scalar(sql: &str, expected: ScalarValue) {
    let batches = SessionContext::new()
        .fixture_query(sql)
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(collect_rows(&batches), vec![vec![expected]], "{sql}");
}

fn join_count(join: &str, predicate: &str) {
    assert_scalar(
        &format!(
            "SELECT COUNT(*) FROM (VALUES (CAST(9007199254740993 AS BIGINT))) l(k)
             {join} (VALUES (CAST(9007199254740992 AS DOUBLE))) r(k) {predicate}"
        ),
        ScalarValue::Int64(0),
    );
}

#[test]
fn exact_join_comparison() {
    join_count("JOIN", "ON l.k = r.k");
}

#[test]
#[ignore = "known bug: NATURAL JOIN rounds mixed numeric keys"]
fn exact_natural_join_comparison() {
    join_count("NATURAL JOIN", "");
}

#[test]
#[ignore = "known bug: USING rounds mixed numeric keys"]
fn exact_using_join_comparison() {
    join_count("JOIN", "USING (k)");
}

#[test]
#[ignore = "known bug: BETWEEN rounds the unsigned operand to DOUBLE"]
fn exact_between_comparison() {
    assert_scalar(
        "SELECT u BETWEEN d AND d FROM (VALUES
         (CAST(9007199254740993 AS UBIGINT), CAST(9007199254740992 AS DOUBLE))) t(u,d)",
        ScalarValue::Boolean(false),
    );
}

#[test]
#[ignore = "known bug: NULLIF rounds the unsigned operand to DOUBLE"]
fn exact_nullif_comparison() {
    assert_scalar(
        "SELECT NULLIF(d,u) FROM (VALUES
         (CAST(9007199254740993 AS UBIGINT), CAST(9007199254740992 AS DOUBLE))) t(u,d)",
        ScalarValue::Float64(9007199254740992.0),
    );
}

#[test]
#[ignore = "known bug: NULLIF overflows while coercing the integer operand"]
fn nullif_decimal_comparison() {
    assert_scalar(
        "SELECT NULLIF(CAST(0.5 AS DECIMAL(38,38)), CAST(1 AS UBIGINT))",
        ScalarValue::Decimal128(5 * 10_i128.pow(37), 38, 38),
    );
}

#[test]
#[ignore = "known bug: group key substitution changes the displayed decimal scale"]
fn grouped_decimal_scale() {
    assert_scalar(
        "SELECT CAST(1.00 AS VARCHAR) FROM (VALUES (1)) t(x) GROUP BY 1.0",
        ScalarValue::Utf8("1.00".into()),
    );
}

#[test]
#[ignore = "known bug: COUNT_IF evaluates rows excluded by FILTER"]
fn filtered_count_if() {
    assert_scalar(
        "SELECT COUNT_IF(10 DIV x > 1) FILTER (WHERE x <> 0) FROM (VALUES (0),(2)) t(x)",
        ScalarValue::Int64(1),
    );
}

#[test]
#[ignore = "known bug: left join evaluates division on rows excluded by the guard"]
fn guarded_outer_join() {
    assert_scalar(
        "SELECT r.k FROM (VALUES (0)) l(d) LEFT JOIN (VALUES (1::BIGINT)) r(k)
         ON l.d <> 0 AND 10 DIV l.d = r.k",
        ScalarValue::Null(DataType::Int64),
    );
}
