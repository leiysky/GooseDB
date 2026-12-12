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

use std::path::Path;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_dataframe::SqlOutput;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_vector::RowVector;

use crate::TestUtilError;
use crate::sql_fixture::SqlFixture;

/// Runs declarative `.slt` SQL logic test files supporting:
/// - `statement ok` (including `CREATE TABLE name AS <query>`)
/// - `statement error [code] [message substring]`
/// - `query <types> [rowsort|nosort]` (`B` verifies Binary, `U` verifies unsigned integer)
/// - `query_oracle` (compare to the row interpreter, preserving explicit ordering)
/// - `query_schema` (one `name:type[:null|notnull]` per field, in order)
/// - `plan_logical`, `plan_optimized`, `trace_rbo`, `plan_physical`, `plan_analyzed` (prefix a
///   substring with `! ` to exclude it)
pub fn run_slt_file(ctx: &mut SessionContext, path: &Path) -> exn::Result<(), TestUtilError> {
    let content = std::fs::read_to_string(path).map_err(|e| {
        TestUtilError::internal(format!("Failed to read SLT file {}: {e}", path.display()))
    })?;
    run_slt_str(ctx, &content, &path.display().to_string())
}

pub fn run_slt_str(
    ctx: &mut SessionContext,
    content: &str,
    label: &str,
) -> exn::Result<(), TestUtilError> {
    let lines: Vec<&str> = content.lines().collect();
    let mut i = 0usize;

    while i < lines.len() {
        let line = lines[i].trim();
        if line.is_empty() || line.starts_with('#') {
            i += 1;
            continue;
        }

        let start_line = i + 1;
        let parts: Vec<&str> = line.split_whitespace().collect();
        let directive = parts[0];
        i += 1;

        match directive {
            "statement" | "query_oracle" => {
                let begin = i;
                while i < lines.len() && !lines[i].trim().is_empty() {
                    i += 1;
                }
                let sql = lines[begin..i].join("\n");
                if sql.trim().is_empty() {
                    exn::bail!(TestUtilError::internal(format!(
                        "{label}:{start_line}: missing SQL for {directive}"
                    )));
                }
                if directive == "query_oracle" {
                    crate::fixtures::compare_with_oracle(ctx, &[ctx], &sql).map_err(|err| {
                        err.raise(TestUtilError::internal(format!(
                            "{label}:{start_line}: {sql}"
                        )))
                    })?;
                    continue;
                }
                let expectation = match parts.as_slice() {
                    ["statement", "ok"] => None,
                    ["statement", "error", ..] => {
                        let suffix = line["statement".len()..].trim_start();
                        Some(suffix["error".len()..].trim_start())
                    }
                    _ => exn::bail!(TestUtilError::internal(format!(
                        "{label}:{start_line}: expected 'statement ok' or 'statement error [pattern]', got '{line}'"
                    ))),
                };
                match (expectation, exec_slt_statement(ctx, &sql)) {
                    (None, Err(error)) => {
                        let msg = format!(
                            "{label}:{start_line}: statement ok failed:\nSQL: {sql}\nErr: {error}"
                        );
                        return Err(error.raise(TestUtilError::internal(msg)));
                    }
                    (Some(_), Ok(())) => {
                        exn::bail!(TestUtilError::internal(format!(
                            "{label}:{start_line}: statement error unexpectedly succeeded:\nSQL: {sql}"
                        )));
                    }
                    (Some(pattern), Err(error))
                        if !error_matches(pattern, error.code, &error.message) =>
                    {
                        let msg = format!(
                            "{label}:{start_line}: statement error did not match '{pattern}':\nSQL: {sql}\nActual: {}: {}",
                            error.code, error.message,
                        );
                        return Err(error.raise(TestUtilError::internal(msg)));
                    }
                    _ => {}
                }
            }
            "query" | "query_schema" | "plan_logical" | "plan_optimized" | "trace_rbo"
            | "plan_physical" | "plan_analyzed" => {
                let types_str = parts.get(1).copied().unwrap_or("");
                let sort_mode = parts.get(2).copied().unwrap_or("nosort");
                if directive == "query"
                    && (parts.len() > 3 || !matches!(sort_mode, "nosort" | "rowsort"))
                {
                    exn::bail!(TestUtilError::internal(format!(
                        "{label}:{start_line}: invalid query sort mode in '{line}'"
                    )));
                }
                let mut sql_lines = Vec::new();
                while i < lines.len() && lines[i].trim() != "----" {
                    sql_lines.push(lines[i]);
                    i += 1;
                }
                if i >= lines.len() {
                    return Err(TestUtilError::internal(format!(
                        "{label}:{start_line}: missing '----' separator"
                    ))
                    .into());
                }
                i += 1; // skip ----
                let mut expected_lines = Vec::new();
                while i < lines.len() && !lines[i].trim().is_empty() {
                    expected_lines.push(lines[i].trim().to_string());
                    i += 1;
                }
                let sql = sql_lines.join("\n");
                let df = ctx.fixture_query(&sql).map_err(|e| {
                    let msg = format!("{label}:{start_line}: SQL bind error: {e}\nSQL: {sql}");
                    e.raise(TestUtilError::invalid_sql(msg))
                })?;
                if !matches!(directive, "query" | "query_schema") {
                    if expected_lines.is_empty() {
                        exn::bail!(TestUtilError::internal(format!(
                            "{label}:{start_line}: missing expectations for {directive}"
                        )));
                    }
                    let actual_text = match directive {
                        "plan_analyzed" => df
                            .explain_analyze()
                            .map_err(TestUtilError::from_dataframe)?,
                        "plan_logical" => df.logical_plan().display_tree(),
                        "plan_optimized" => df
                            .optimized_plan()
                            .map_err(TestUtilError::from_dataframe)?
                            .display_tree(),
                        "trace_rbo" => ctx
                            .optimizer()
                            .optimize_with_trace_and_stats(df.logical_plan().clone(), Some(ctx))
                            .map_err(|e| exn::Exn::new(goose_dataframe::DataFrameError::from(e)))
                            .map_err(TestUtilError::from_dataframe)?
                            .format_trace(),
                        "plan_physical" => df
                            .physical_plan()
                            .map_err(TestUtilError::from_dataframe)?
                            .display_tree(),
                        _ => unreachable!(),
                    };
                    for sub in expected_lines {
                        let (needle, forbidden) = match sub.strip_prefix("! ") {
                            Some(needle) => (needle, true),
                            None => (sub.as_str(), false),
                        };
                        if actual_text.contains(needle) == forbidden {
                            let mismatch = if forbidden {
                                "unexpectedly contains"
                            } else {
                                "missing"
                            };
                            return Err(TestUtilError::internal(format!(
                            "{label}:{start_line}: {directive} {mismatch} '{needle}':\nSQL: {sql}\nActual:\n{actual_text}"
                        ))
                        .into());
                        }
                    }
                    continue;
                }
                let schema = Arc::new(df.schema());
                if directive == "query_schema" {
                    let actual: Vec<_> = schema
                        .fields
                        .iter()
                        .map(|field| {
                            let shape = format!("{}:{}", field.name, field.data_type);
                            let nullability = if field.nullable { "null" } else { "notnull" };
                            (shape.clone(), format!("{shape}:{nullability}"))
                        })
                        .collect();
                    if actual.len() != expected_lines.len()
                        || actual
                            .iter()
                            .zip(&expected_lines)
                            .any(|((shape, full), expected)| expected != shape && expected != full)
                    {
                        exn::bail!(TestUtilError::type_mismatch(format!(
                            "{label}:{start_line}: schema mismatch for {sql}\nExpected: {expected_lines:?}\nActual: {actual:?}"
                        )));
                    }
                    continue;
                }
                if types_str.len() != schema.fields.len() {
                    exn::bail!(TestUtilError::type_mismatch(format!(
                        "{label}:{start_line}: query declares {} columns but returns {} for {sql}",
                        types_str.len(),
                        schema.fields.len()
                    )));
                }
                for (index, kind) in types_str.bytes().enumerate() {
                    let expected = match kind {
                        b'B' => "Binary",
                        b'U' => "unsigned integer",
                        _ => continue,
                    };
                    let data_type = schema.fields.get(index).map(|field| &field.data_type);
                    if !data_type.is_some_and(|dt| match kind {
                        b'B' => *dt == DataType::Binary,
                        b'U' => dt.is_unsigned_integer(),
                        _ => unreachable!(),
                    }) {
                        exn::bail!(TestUtilError::type_mismatch(format!(
                            "{label}:{start_line}: result column {} must be {expected}, got {data_type:?}",
                            index + 1,
                        )));
                    }
                }
                let batches = df.collect().map_err(|e| {
                    let msg = format!("{label}:{start_line}: exec error: {e}\nSQL: {sql}");
                    let code = e.code;
                    e.raise(TestUtilError::new(code, msg))
                })?;
                let combined =
                    RowVector::concat(schema, &batches).map_err(TestUtilError::from_vector)?;

                let mut actual_rows = Vec::with_capacity(combined.num_rows);
                for r in 0..combined.num_rows {
                    let row = combined.get_row(r);
                    actual_rows.push(format_slt_row(&row, types_str));
                }
                if sort_mode == "rowsort" {
                    actual_rows.sort_by_cached_key(|row| row.join(" "));
                    expected_lines.sort();
                }
                if actual_rows.len() != expected_lines.len()
                    || !actual_rows
                        .iter()
                        .zip(&expected_lines)
                        .all(|(row, expected)| row_matches(row, expected, types_str))
                {
                    let actual_lines: Vec<_> =
                        actual_rows.iter().map(|row| row.join(" ")).collect();
                    return Err(TestUtilError::internal(format!(
                        "{label}:{start_line}: query mismatch:\nSQL: {sql}\nExpected ({}):\n{}\nActual ({}):\n{}",
                        expected_lines.len(),
                        expected_lines.join("\n"),
                        actual_lines.len(),
                        actual_lines.join("\n"),
                    ))
                    .into());
                }
            }
            other => {
                return Err(TestUtilError::internal(format!(
                    "{label}:{start_line}: unknown SLT directive '{other}'"
                ))
                .into());
            }
        }
    }
    Ok(())
}

fn error_matches(pattern: &str, actual: ErrorCode, message: &str) -> bool {
    let (token, remainder) = pattern
        .split_once(char::is_whitespace)
        .unwrap_or((pattern, ""));
    let token = token.to_ascii_lowercase().replace('_', "");
    let code = if token == "outofmemory" {
        Some(ErrorCode::MemoryLimitExceeded)
    } else {
        (1..=u8::MAX).filter_map(ErrorCode::from_u8).find(|code| {
            code.as_str()
                .bytes()
                .filter(|&b| b != b'_')
                .eq(token.bytes())
        })
    };
    let message = message.to_ascii_lowercase();
    if let Some(expected) = code {
        actual == expected && message.contains(&remainder.trim().to_ascii_lowercase())
    } else {
        let pattern = pattern.to_ascii_lowercase();
        message.contains(&pattern)
    }
}

fn exec_slt_statement(ctx: &mut SessionContext, sql: &str) -> exn::Result<(), TestUtilError> {
    let trimmed = sql.trim().trim_end_matches(';');
    let upper = trimmed.to_ascii_uppercase();
    if upper.starts_with("CREATE TABLE ") {
        let orig_rest = &trimmed["CREATE TABLE ".len()..];
        let mut tokens = orig_rest.splitn(3, char::is_whitespace);
        if let Some(raw_name) = tokens.next() {
            let table_name = raw_name.trim().to_string();
            let after_name = orig_rest[table_name.len()..].trim_start();
            // Fast in-memory CTAS shorthand (`CREATE TABLE <name> AS <query>`) without
            // LOCATION/OPTIONS/USING clauses so declarative `.slt` fixtures need no warehouse dir.
            if after_name.len() >= 2
                && after_name[..2].eq_ignore_ascii_case("AS")
                && after_name[2..].starts_with(char::is_whitespace)
            {
                let after_as = after_name[2..].trim_start();
                let df = ctx
                    .fixture_query(after_as)
                    .map_err(TestUtilError::from_dataframe)?;
                let schema = df.schema();
                let batches = df.collect().map_err(TestUtilError::from_dataframe)?;
                ctx.register_memory(table_name, schema, batches);
                return Ok(());
            }
        }
    }
    match ctx
        .execute_etl_sql(trimmed)
        .map_err(TestUtilError::from_dataframe)?
    {
        SqlOutput::Rows { .. } | SqlOutput::Explain(_) => Ok(()),
    }
}

fn format_slt_row(row: &[ScalarValue], types_str: &str) -> Vec<String> {
    row.iter()
        .enumerate()
        .map(|(idx, sv)| {
            if sv.is_null() {
                "NULL".to_string()
            } else {
                let tc = types_str.as_bytes().get(idx).copied().unwrap_or(b'T');
                match (tc, sv) {
                    (b'R', ScalarValue::Float64(f)) => format!("{f:.4}"),
                    (b'R', ScalarValue::Float32(f)) => format!("{f:.4}"),
                    _ => sv.to_string(),
                }
            }
        })
        .collect()
}

// Keep the actual column boundaries. A text field can contain spaces and numeric-looking
// words, so splitting the whole line could apply the next column's tolerance to text.
fn row_matches(actual: &[String], mut expected: &str, types: &str) -> bool {
    for (index, value) in actual.iter().enumerate() {
        if index != 0 {
            let Some(rest) = expected.strip_prefix(' ') else {
                return false;
            };
            expected = rest;
        }
        if types.as_bytes()[index] == b'R' {
            let token = expected.split(' ').next().unwrap_or_default();
            if token != value {
                let (Ok(a), Ok(e)) = (value.parse::<f64>(), token.parse::<f64>()) else {
                    return false;
                };
                if !a.is_finite() || !e.is_finite() || (a - e).abs() > 1e-3 * e.abs().max(1.0) {
                    return false;
                }
            }
            expected = &expected[token.len()..];
        } else if let Some(rest) = expected.strip_prefix(value) {
            expected = rest;
        } else {
            return false;
        }
    }
    expected.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_real_columns_allow_numeric_tolerance() {
        let row = ["value 1.0001".to_owned(), "2.0001".to_owned()];
        assert!(row_matches(&row, "value 1.0001 2", "TR"));
        assert!(!row_matches(&row, "value 1.0001 2", "TT"));
        assert!(!row_matches(&row, "value 1.0 2.0001", "TR"));
        assert!(!row_matches(&row, "value  1.0001 2", "TR"));
        assert!(!row_matches(&row, "value 1.0001 2 more", "TR"));
    }

    #[test]
    fn nonfinite_reals_require_an_exact_match() {
        assert!(!row_matches(&["1".into()], "inf", "R"));
        assert!(!row_matches(&["-inf".into()], "inf", "R"));
        assert!(row_matches(&["inf".into()], "inf", "R"));
    }

    #[test]
    fn malformed_expectations_cannot_pass_on_empty_results() {
        let mut ctx = SessionContext::new();
        for (input, reason) in [
            ("statement error\n", "missing SQL"),
            ("plan_optimized\nSELECT 1\n----", "missing expectations"),
            (
                "query I sorted\nSELECT 1 WHERE false\n----",
                "invalid query sort mode",
            ),
            ("query II\nSELECT 1 WHERE false\n----", "declares 2 columns"),
        ] {
            let err = run_slt_str(&mut ctx, input, "case").unwrap_err();
            assert!(err.message.contains(reason), "{err}");
        }
    }

    #[test]
    fn statement_error_patterns_accept_codes_aliases_and_substrings() {
        let overflow = ErrorCode::Overflow;
        assert!(error_matches("", overflow, "Arithmetic overflow"));
        assert!(error_matches(
            "OvErFlOw arithmetic",
            overflow,
            "Arithmetic overflow"
        ));
        assert!(error_matches(
            "divider must",
            ErrorCode::DivisionByZero,
            "The divider must be nonzero"
        ));
        assert!(error_matches(
            "OutOfMemory buffer",
            ErrorCode::MemoryLimitExceeded,
            "Buffer budget exceeded"
        ));
        assert!(error_matches(
            "memory_limit_exceeded",
            ErrorCode::MemoryLimitExceeded,
            "Budget"
        ));
        assert!(!error_matches(
            "limit_exceeded",
            ErrorCode::MemoryLimitExceeded,
            "Budget"
        ));
        assert!(!error_matches(
            "Overflow division",
            overflow,
            "Arithmetic overflow"
        ));
        assert!(!error_matches(
            "Overflow",
            ErrorCode::InvalidSql,
            "Arithmetic overflow"
        ));
    }

    #[test]
    fn invalid_statement_directives_and_wrong_errors_fail() {
        let mut ctx = SessionContext::new();
        for directive in ["statement", "statement surprise", "statement ok extra"] {
            let input = format!("{directive}\nSELECT 1");
            assert!(
                run_slt_str(&mut ctx, &input, "test")
                    .unwrap_err()
                    .message
                    .contains("expected 'statement ok'")
            );
        }
        let error =
            run_slt_str(&mut ctx, "statement error Overflow\nSELECT 1 / 0", "test").unwrap_err();
        assert!(error.message.contains("division_by_zero"), "{error}");
        let error = run_slt_str(&mut ctx, "statement error\nSELECT 1", "test").unwrap_err();
        assert!(error.message.contains("unexpectedly succeeded"), "{error}");
    }
}
