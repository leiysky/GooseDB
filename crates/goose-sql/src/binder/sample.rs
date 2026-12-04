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

use std::fmt::Write;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use super::SqlBinder;
use super::SqlStatement;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::sample::canonical_option;
use crate::syntax::sample::parse_scale_factor;
use crate::syntax::sample::parse_seed;
use crate::syntax::sample::scan_component;
use crate::syntax::sample::ExplainOptions;
use crate::syntax::sample::SampleCall;

pub fn load_sample_result_schema() -> Schema {
    Schema::new(vec![
        Field::new("table_name", DataType::Utf8, false),
        Field::new("rows", DataType::Int64, false),
        Field::new("format", DataType::Utf8, false),
        Field::new("bytes", DataType::Int64, false),
        Field::new("status", DataType::Utf8, false),
    ])
}

impl SqlBinder<'_> {
    pub(super) fn bind_sample_call(
        &mut self,
        call: SampleCall,
    ) -> exn::Result<SqlStatement, SqlError> {
        match call {
            SampleCall::Load(spec) => {
                if let Some(format) = &spec.format {
                    self.validate_registered_format(format)?;
                }
                if let Some(tables) = self.provider.sample_dataset_tables(&spec.dataset)? {
                    if let Some(table) = spec
                        .tables
                        .iter()
                        .flatten()
                        .find(|table| !tables.contains(&table.as_str()))
                    {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "Unknown sample table '{}.{}'",
                            spec.dataset, table
                        )));
                    }
                }
                Ok(SqlStatement::LoadSample(spec))
            }
            SampleCall::Query(call) => {
                let sql = self.provider.sample_query(&call.dataset, call.query_nr)?;
                if !["SELECT", "WITH", "VALUES"]
                    .iter()
                    .any(|word| super::first_word(sql).eq_ignore_ascii_case(word))
                {
                    exn::bail!(SqlError::invalid_sql("Sample query must be a SELECT query"));
                }
                let prior = self.explain_only;
                self.explain_only |= call.explain.is_some_and(|opts| !opts.analyze);
                let previous_dataset = self.sample_fallback_dataset.replace(call.dataset);
                let statement = self.sql_to_statement(sql);
                self.sample_fallback_dataset = previous_dataset;
                self.explain_only = prior;
                let SqlStatement::Query(plan) = statement? else {
                    exn::bail!(SqlError::invalid_sql("Sample query must be a SELECT query"));
                };
                Ok(match call.explain {
                    Some(ExplainOptions { analyze, verbose }) => SqlStatement::Explain {
                        plan,
                        analyze,
                        verbose,
                    },
                    None => SqlStatement::Query(plan),
                })
            }
        }
    }
}

pub(super) fn is_sample_table_function(name: &str) -> bool {
    matches!(
        name,
        "tpch" | "sample" | "tpch_queries" | "sample_datasets" | "sample_queries"
    )
}

fn sample_string_arg(arg: &ast::FunctionArg, key: &str) -> exn::Result<String, SqlError> {
    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast::Expr {
        kind: ast::ExprKind::Value(value),
        ..
    })) = arg
    {
        if let ast::Value::SingleQuotedString(name) = &value.value {
            return scan_component(name, key);
        }
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "Sample {key} requires a string literal"
    )));
}

fn scan_argument(arg: &ast::FunctionArg) -> exn::Result<(Option<&str>, &ast::Expr), SqlError> {
    match arg {
        ast::FunctionArg::Named {
            name,
            arg: ast::FunctionArgExpr::Expr(expr),
            operator: ast::FunctionArgOperator::Equals | ast::FunctionArgOperator::RightArrow,
        } if name.quote_style.is_none() => Ok((Some(&name.value), expr)),
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast::Expr {
            kind:
                ast::ExprKind::BinaryOp {
                    left,
                    op: ast::BinaryOperator::Eq,
                    right,
                },
            ..
        })) => {
            if let ast::ExprKind::Identifier(name) = &left.kind {
                if name.quote_style.is_none() {
                    return Ok((Some(&name.value), right));
                }
            }
            exn::bail!(SqlError::invalid_sql(
                "Expected a sample scan option name before '='"
            ));
        }
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) => Ok((None, expr)),
        _ => exn::bail!(SqlError::invalid_sql("Invalid sample scan argument")),
    }
}

fn scan_number_arg(expr: &ast::Expr, key: &str) -> exn::Result<String, SqlError> {
    let (expr, negative) = match &expr.kind {
        ast::ExprKind::UnaryOp {
            op: ast::UnaryOperator::Plus,
            expr,
        } => (expr.as_ref(), false),
        ast::ExprKind::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } => (expr.as_ref(), true),
        _ => (expr, false),
    };
    if let ast::ExprKind::Value(value) = &expr.kind {
        if let ast::Value::Number(n) = &value.value {
            return Ok(if negative { format!("-{n}") } else { n.clone() });
        }
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "Expected a numeric literal for sample {key}"
    )));
}

pub(super) fn sample_scan_uri(
    func: &str,
    args: &[ast::FunctionArg],
) -> exn::Result<String, SqlError> {
    let (dataset, table, options) = match (func, args) {
        ("tpch_queries" | "sample_datasets" | "sample_queries", []) => {
            return Ok(format!("goose_scan://{func}?"));
        }
        ("sample_queries", [dataset]) => {
            let dataset = sample_string_arg(dataset, "dataset")?;
            return Ok(format!("goose_scan://sample_queries?dataset={dataset}"));
        }
        ("tpch", [table, options @ ..]) => ("tpch".to_owned(), table, options),
        ("sample", [dataset, table, options @ ..]) => {
            (sample_string_arg(dataset, "dataset")?, table, options)
        }
        _ => exn::bail!(SqlError::invalid_sql(format!(
            "Invalid arguments to {func}()"
        ))),
    };

    let table = sample_string_arg(table, "table")?;
    let mut uri = format!("goose_scan://sample?dataset={dataset}&table={table}");
    let mut positional = 0;
    let mut saw_named = false;
    let mut scale_factor = None;
    let mut seed = None;
    for arg in options {
        let (name, expr) = scan_argument(arg)?;
        let key = match name {
            Some(name) => {
                saw_named = true;
                name.to_ascii_lowercase()
            }
            None if saw_named => exn::bail!(SqlError::invalid_sql(
                "Positional sample scan arguments must precede named arguments"
            )),
            None => {
                let positional_key = match positional {
                    0 => "sf",
                    1 => "seed",
                    _ => exn::bail!(SqlError::invalid_sql(
                        "Too many positional sample arguments"
                    )),
                };
                positional += 1;
                positional_key.to_owned()
            }
        };
        let key = canonical_option(&key);
        match key {
            "sf" if scale_factor.is_none() => {
                scale_factor = Some(parse_scale_factor(&scan_number_arg(expr, key)?)?);
            }
            "seed" if seed.is_none() => seed = Some(parse_seed(&scan_number_arg(expr, key)?)?),
            "sf" | "seed" => exn::bail!(SqlError::invalid_sql(format!(
                "Duplicate sample scan option '{key}'"
            ))),
            _ => exn::bail!(SqlError::invalid_sql(format!(
                "Unknown sample scan option '{key}'"
            ))),
        }
    }
    if let Some(scale_factor) = scale_factor {
        write!(uri, "&sf={scale_factor}").expect("writing to a string cannot fail");
    }
    if let Some(seed) = seed {
        write!(uri, "&seed={seed}").expect("writing to a string cannot fail");
    }
    Ok(uri)
}

#[cfg(test)]
mod tests {
    use goose_ir::LogicalPlan;

    use super::*;
    use crate::mutates_temp_tables;
    use crate::sql_to_plan;
    use crate::validate_read_only_sql;
    use crate::validate_sql_syntax;
    use crate::SchemaProvider;

    struct SampleCatalog;

    impl SchemaProvider for SampleCatalog {
        fn table_schema(&self, name: &str) -> Option<Schema> {
            name.starts_with("goose_scan://")
                .then(|| Schema::new(vec![Field::new("sample_column", DataType::Int32, false)]))
        }

        fn sample_query(&self, dataset: &str, nr: i32) -> exn::Result<&'static str, SqlError> {
            match (dataset, nr) {
                ("tpch", 6) | ("telemetry", 1) => Ok("SELECT 7 AS sample_value"),
                _ => exn::bail!(SqlError::invalid_sql("Unknown sample query")),
            }
        }

        fn sample_dataset_tables(
            &self,
            dataset: &str,
        ) -> exn::Result<Option<&'static [&'static str]>, SqlError> {
            match dataset {
                "tpch" => Ok(Some(&["lineitem", "orders"])),
                "telemetry" => Ok(Some(&["events", "sessions", "users"])),
                _ => exn::bail!(SqlError::invalid_sql("Unknown sample dataset")),
            }
        }

        fn has_custom_format(&self, name: &str) -> bool {
            name == "sample_test"
        }
    }

    #[test]
    fn sample_load_parses_keyword_options_and_aliases() {
        let sql = "/* setup */ CaLl load_sample('Telemetry', .02, seed => 18446744073709551615,
            database = Demo, schema => Reporting, tables = ['events', 'users'],
            format = 'sample_test', location = '/data/samples',
            prefix = 'test_', suffix = '_v2', overwrite = TRUE);";
        validate_sql_syntax(sql).unwrap();
        let SqlStatement::LoadSample(spec) = sql_to_plan(sql, &SampleCatalog).unwrap() else {
            panic!("Expected a sample load");
        };
        assert_eq!(spec.dataset, "telemetry");
        assert_eq!(spec.scale_factor, Some(0.02));
        assert_eq!(spec.seed, Some(u64::MAX));
        assert_eq!(spec.catalog.as_deref(), Some("demo"));
        assert_eq!(spec.schema.as_deref(), Some("reporting"));
        assert_eq!(
            spec.tables.as_deref(),
            Some(&["events".to_owned(), "users".to_owned()][..])
        );
        assert_eq!(spec.format.unwrap().as_str(), "sample_test");
        assert_eq!(spec.location.as_deref(), Some("/data/samples"));
        assert_eq!(spec.prefix.as_deref(), Some("test_"));
        assert_eq!(spec.suffix.as_deref(), Some("_v2"));
        assert!(spec.overwrite);
        assert!(!spec.if_not_exists);
        assert!(!spec.temporary);
        assert!(!mutates_temp_tables(sql));

        let SqlStatement::LoadSample(spec) = sql_to_plan(
            r#"CALL dbgen(scale_factor = -0.0, table = 'orders', temporary => true,
                if_not_exists = true, catalog = "Demo", schema = 'Reporting')"#,
            &SampleCatalog,
        )
        .unwrap() else {
            panic!("Expected a sample load");
        };
        assert_eq!(spec.dataset, "tpch");
        assert_eq!(spec.scale_factor.map(f64::to_bits), Some(0.0_f64.to_bits()));
        assert_eq!(spec.catalog.as_deref(), Some("Demo"));
        assert_eq!(spec.schema.as_deref(), Some("Reporting"));
        assert_eq!(spec.tables.unwrap(), ["orders"]);
        assert!(spec.if_not_exists);
        assert!(spec.temporary);
        assert!(mutates_temp_tables("CALL dbgen(temp = true)"));
        assert!(mutates_temp_tables("CALL dbgen(format = 'temp')"));
        assert!(mutates_temp_tables("CALL dbgen(format => 'memory')"));
        assert!(mutates_temp_tables(
            "CALL dbgen(temp = true, format = 'memory')"
        ));
        assert!(!mutates_temp_tables(
            "CALL dbgen(temporary = false, format = 'temp')"
        ));
        assert!(!mutates_temp_tables("CALL dbgen()"));
    }

    #[test]
    fn sample_calls_enforce_syntax_and_read_only_routes() {
        for sql in [
            "CALL dbgen()",
            "CALL DBGEN(sf = 1000)",
            "CALL dbgen(temp = false, format = 'goose')",
            "CALL load_sample('unknown', sf = 0.25)",
        ] {
            assert!(validate_sql_syntax(sql).is_ok(), "{sql}");
            assert!(validate_read_only_sql(sql).is_err(), "{sql}");
        }
        for sql in [
            "CALL something_else(1)",
            "CALL dbgen(sf = -1)",
            "CALL dbgen(sf = 1001)",
            "CALL dbgen(sf = 1e1000)",
            "CALL dbgen(sf = NaN)",
            "CALL dbgen(seed = -1)",
            "CALL dbgen(seed = 18446744073709551616)",
            "CALL dbgen(overwrite = true, if_not_exists = true)",
            "CALL dbgen(temp = true, format = 'goose')",
            "CALL dbgen(temp = false, format = 'memory')",
            "CALL dbgen(format = 'temp', temporary = false)",
            "CALL dbgen(temp = true, location = 'test.goose')",
            "CALL dbgen(format = 'memory', location = 'test.goose')",
            "CALL dbgen(format = 'csv')",
            "CALL dbgen(0.01, scale_factor = 0.02)",
            "CALL dbgen(table = 'orders', tables = 'lineitem')",
            "CALL dbgen(catalog = t, database = t)",
            "CALL dbgen(sf = 0.01, trailing = true)",
            "CALL dbgen(sf = 0.01,)",
            "CALL dbgen(tables = ['lineitem', 'orders'))",
            "CALL dbgen(tables = [])",
            "CALL dbgen(); SELECT 1",
            "CALL dbgen() nonsense",
            "CALL tpch(0)",
            "CALL tpch(1.2)",
            "CALL load_sample('dataset?seed=3')",
            "EXPLAIN CALL dbgen()",
            "EXPLAIN ANALYZE CALL load_sample('market')",
            "EXPLAIN VERBOSE VERBOSE CALL tpch(6)",
        ] {
            assert!(validate_sql_syntax(sql).is_err(), "{sql}");
            assert!(validate_read_only_sql(sql).is_err(), "{sql}");
        }
        for sql in [
            "CALL load_sample('unknown')",
            "CALL dbgen(table = 'not_tpch')",
            "CALL dbgen(format = 'not_registered')",
            "CALL tpch(99)",
        ] {
            validate_sql_syntax(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert!(sql_to_plan(sql, &SampleCatalog).is_err(), "{sql}");
        }
        for sql in [
            "CALL tpch(6)",
            "CALL sample_query('Telemetry', 1)",
            "EXPLAIN VERBOSE ANALYZE CALL tpch(6)",
            "EXPLAIN ANALYZE VERBOSE CALL sample_query('telemetry', 1);",
        ] {
            validate_sql_syntax(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            validate_read_only_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            let plan =
                match sql_to_plan(sql, &SampleCatalog).unwrap_or_else(|e| panic!("{sql}: {e}")) {
                    SqlStatement::Query(plan) => {
                        assert!(sql.starts_with("CALL"));
                        plan
                    }
                    SqlStatement::Explain {
                        plan,
                        analyze: true,
                        verbose: true,
                    } => {
                        assert!(sql.starts_with("EXPLAIN"));
                        plan
                    }
                    _ => panic!("Expected a query or explain plan for {sql}"),
                };
            assert_eq!(plan.schema().field(0).name, "sample_value", "{sql}");
        }
    }

    #[test]
    fn sample_table_functions_create_canonical_scan_uris() {
        for (function, uri) in [
            ("tpch_queries()", "tpch_queries?"),
            ("sample_datasets()", "sample_datasets?"),
            ("sample_queries()", "sample_queries?"),
            ("sample_queries('Market')", "sample_queries?dataset=market"),
            ("tpch('Orders')", "sample?dataset=tpch&table=orders"),
            (
                "tpch('orders', 0.02, 42)",
                "sample?dataset=tpch&table=orders&sf=0.02&seed=42",
            ),
            (
                "tpch('orders', 0.02, seed => 42)",
                "sample?dataset=tpch&table=orders&sf=0.02&seed=42",
            ),
            (
                "tpch('lineitem', sf = 0.1, seed => 18446744073709551615)",
                "sample?dataset=tpch&table=lineitem&sf=0.1&seed=18446744073709551615",
            ),
            (
                "sample('telemetry', 'events', seed = 7, scale_factor => -0.0)",
                "sample?dataset=telemetry&table=events&sf=0&seed=7",
            ),
        ] {
            let sql = format!("SELECT * FROM {function}");
            let SqlStatement::Query(plan) =
                sql_to_plan(&sql, &SampleCatalog).unwrap_or_else(|e| panic!("{sql}: {e}"))
            else {
                panic!("Expected a query plan for {sql}");
            };
            assert!(
                plan.display_tree().contains(&format!("goose_scan://{uri}")),
                "{sql}: {plan:?}"
            );
        }
        for func in [
            "sample_datasets('telemetry')",
            "sample()",
            "sample('telemetry?/seed', 'users')",
            "tpch('orders', sf => -1)",
            "tpch('orders', sf = 1e1000)",
            "tpch('orders', 0.2, sf = 0.1)",
            "tpch('orders', sf => 0.2, scale_factor = 0.1)",
            "tpch('orders', seed => -1)",
            "tpch('orders', seed => 42, 0.02)",
            "sample('telemetry', 'events', seed = 7, 0.05)",
            "tpch('orders', seed := 1)",
            "tpch('orders', unknown => 1)",
        ] {
            let sql = format!("SELECT * FROM {func}");
            assert!(sql_to_plan(&sql, &SampleCatalog).is_err(), "{sql}");
        }
        let SqlStatement::Query(plan) = sql_to_plan(
            "SELECT sample_column FROM tpch('orders') AS s",
            &SampleCatalog,
        )
        .unwrap() else {
            panic!("Expected a projected query plan");
        };
        assert_eq!(plan.schema().field(0).name, "sample_column");
        assert!(matches!(plan, LogicalPlan::Project { .. }));
    }
}
