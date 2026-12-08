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

//! SQL text splitting, lexing, parsing, and binding against a small fixed catalog.

use std::collections::HashMap;
use std::sync::OnceLock;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_sql::max_positional_parameter;
use goose_sql::parse_context_sql;
use goose_sql::split_sql_prefix;
use goose_sql::split_sql_statement_ranges;
use goose_sql::sql_to_plan;
use goose_sql::strip_leading_sql_comments;
use goose_sql::validate_read_only_sql;
use goose_sql::validate_sql_syntax;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;

/// Statements bound per input; a script of many tiny statements should not dominate a run.
const MAX_STATEMENTS: usize = 8;

struct FuzzCatalog(HashMap<&'static str, Schema>);

impl SchemaProvider for FuzzCatalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.0.get(name.to_ascii_lowercase().as_str()).cloned()
    }
}

fn catalog() -> &'static FuzzCatalog {
    static CATALOG: OnceLock<FuzzCatalog> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let field = |name: &str, data_type| Field::new(name, data_type, true);
        FuzzCatalog(HashMap::from([
            (
                "t",
                Schema::new(vec![
                    field("a", DataType::Int64),
                    field("b", DataType::Utf8),
                    field("c", DataType::Float64),
                    field("d", DataType::Date32),
                    field("e", DataType::Decimal(12, 3)),
                    field("v", DataType::Variant),
                ]),
            ),
            (
                "u",
                Schema::new(vec![
                    field("a", DataType::Int32),
                    field("x", DataType::UInt8),
                    field("ts", DataType::TimestampMicros),
                    field("bin", DataType::Binary),
                ]),
            ),
        ]))
    })
}

/// Treats `data` as (lossily decoded) SQL text and runs every front-end entry point over it.
pub fn fuzz_once(data: &[u8]) {
    let sql = String::from_utf8_lossy(data);
    let sql = sql.as_ref();

    let stripped = strip_leading_sql_comments(sql);
    assert!(
        sql.ends_with(stripped),
        "comment stripping must return a suffix"
    );
    let (_, consumed) = split_sql_prefix(sql, false);
    assert!(
        sql.is_char_boundary(consumed),
        "split prefix ends inside a character"
    );
    let ranges = split_sql_statement_ranges(sql);
    for range in &ranges {
        assert!(range.start <= range.end && range.end <= sql.len());
        assert!(sql.is_char_boundary(range.start) && sql.is_char_boundary(range.end));
    }

    let _ = max_positional_parameter(sql);
    let _ = validate_read_only_sql(sql);
    let _ = parse_context_sql(sql);
    let _ = validate_sql_syntax(sql);
    if let Ok(SqlStatement::Query(plan)) = sql_to_plan(sql, catalog()) {
        let _ = plan.schema();
        let _ = plan.to_string();
    }
    for range in ranges.into_iter().take(MAX_STATEMENTS) {
        let _ = sql_to_plan(&sql[range], catalog());
    }
}

/// Statements covering the query, DDL, DML, and utility grammar.
pub fn corpus() -> Vec<Vec<u8>> {
    [
        "SELECT a, b FROM t WHERE c > 1.5 AND b LIKE 'x%' ORDER BY a DESC NULLS LAST LIMIT 3",
        "SELECT b, COUNT(*), SUM(e) FILTER (WHERE a > 0) FROM t GROUP BY ROLLUP (b) HAVING COUNT(*) > 1",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT * FROM r",
        "SELECT t.a, u.ts FROM t LEFT JOIN u ON t.a = u.a AND u.x IS NOT NULL",
        "SELECT a, ROW_NUMBER() OVER (PARTITION BY b ORDER BY d) FROM t QUALIFY a > 1",
        "SELECT CASE WHEN a IN (1, 2, NULL) THEN 'x' ELSE NULL END, TRY_CAST(b AS INT) FROM t",
        "SELECT v:a.b[0], CAST(v AS VARCHAR), parse_json('{\"k\": [1, 2]}') FROM t",
        "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a) -- trailing",
        "SELECT DATE '2024-02-29' + INTERVAL 1 DAY, date_trunc('month', ts) FROM u",
        "SELECT $1, $2 + 1; /* block */ SELECT 'semi;colon', \"quoted id\" FROM t",
        "CREATE TABLE n AS SELECT * FROM t; INSERT INTO n SELECT * FROM t",
        "CREATE VIEW w AS SELECT a FROM t; DESCRIBE w; EXPLAIN SELECT * FROM w",
        "SELECT substring('日本語🦆', 2, 2), x'00ff', E'\\n', 1e309, -9223372036854775808",
    ]
    .iter()
    .map(|sql| sql.as_bytes().to_vec())
    .collect()
}
