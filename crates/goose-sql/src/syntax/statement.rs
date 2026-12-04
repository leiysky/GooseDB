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

use super::ast::Statement;
use super::context;
use super::exploratory;
use super::sample;
use crate::SqlError;

pub(crate) fn parse(sql: &str) -> exn::Result<Statement, SqlError> {
    let input = crate::syntax::SqlInput::new(sql)?;
    let [first, rest @ ..] = input.tokens.as_slice() else {
        return parse_body(&input, &[]);
    };
    if !first.word("EXPLAIN") {
        return parse_body(&input, &input.tokens);
    }
    let mut options = super::ast::ExplainOptions::default();
    let mut body = rest;
    let mut duplicate = false;
    while let Some((token, remaining)) = body.split_first() {
        let flag = if token.word("ANALYZE") {
            &mut options.analyze
        } else if token.word("VERBOSE") {
            &mut options.verbose
        } else {
            break;
        };
        duplicate |= *flag;
        *flag = true;
        body = remaining;
    }
    if body.first().is_some_and(|t| t.word("EXPLAIN")) {
        exn::bail!(SqlError::invalid_sql("Nested EXPLAIN is not supported"));
    }
    if duplicate && body.first().is_some_and(|t| t.word("CALL")) {
        exn::bail!(SqlError::invalid_sql(
            "Duplicate EXPLAIN option before CALL"
        ));
    }
    let statement = parse_body(&input, body)?;
    match &statement {
        Statement::Create(c) if matches!(c.source, super::ddl::CreateSource::Columns(_)) => {
            exn::bail!(SqlError::invalid_sql(
                "EXPLAIN is not supported for empty CREATE TABLE statements"
            ))
        }
        Statement::Sample(sample::SampleCall::Load(_)) => exn::bail!(SqlError::invalid_sql(
            "EXPLAIN cannot be used with sample loads"
        )),
        _ => Ok(Statement::Explain {
            options,
            statement: Box::new(statement),
        }),
    }
}

fn parse_body(
    input: &super::SqlInput<'_>,
    body: &[super::Token<'_>],
) -> exn::Result<Statement, SqlError> {
    let starts = |word| body.first().is_some_and(|t| t.word(word));
    if starts("CALL") {
        return sample::parse_call(body).map(Statement::Sample);
    } else if starts("COPY") {
        return super::ddl::copy_statement(input, body);
    } else if starts("PIVOT") || starts("UNPIVOT") || starts("SUMMARIZE") || starts("WITH") {
        if let Some(stmt) = exploratory::parse_exploratory(input.sql, body)? {
            return Ok(Statement::Exploratory(Box::new(stmt)));
        }
    } else {
        if [
            "CREATE", "DROP", "SHOW", "ATTACH", "DETACH", "USE", "OPTIMIZE", "SET",
        ]
        .into_iter()
        .any(starts)
        {
            if let Some(ctx) = context::context_tokens(input.sql, body)? {
                return Ok(Statement::Context(Box::new(ctx)));
            }
        }
        if starts("CREATE") {
            if let Some(c) = crate::syntax::ddl::parse_create_table(input, body)? {
                return Ok(Statement::Create(Box::new(c)));
            }
        }
        if let Some(table_name) = parse_describe_location_sql(body)? {
            return Ok(Statement::DescribeLocation(table_name));
        }
    }
    super::parser::statement_body(input.sql, body, input.sql.len())
}

/// Keeps a quoted, single-component filename distinct from a catalog identifier.
pub(crate) fn quoted_location(name: &str) -> exn::Result<String, SqlError> {
    let name = name.trim();
    if name.is_empty() {
        exn::bail!(SqlError::invalid_sql(
            "Expected a non-empty quoted path or URI"
        ));
    }
    if name == "-" || name.contains('/') || std::path::Path::new(name).is_absolute() {
        Ok(name.to_owned())
    } else {
        Ok(format!("./{name}"))
    }
}

/// Parses zero-catalog `DESCRIBE '<path_or_uri>'` (and `DESC [TABLE] '<path_or_uri>'`) where the
/// target is a single-quoted string literal rather than a catalog identifier.
fn parse_describe_location_sql(
    mut sig: &[crate::syntax::Token<'_>],
) -> exn::Result<Option<String>, SqlError> {
    use crate::syntax::Kind;
    while sig.last().is_some_and(|t| t.text == ";") {
        sig = &sig[..sig.len() - 1];
    }
    if !sig
        .first()
        .is_some_and(|t| t.word("DESCRIBE") || t.word("DESC"))
    {
        return Ok(None);
    }
    let target = 1 + usize::from(sig.get(1).is_some_and(|t| t.word("TABLE")));
    if let [location] = &sig[target..] {
        if location.kind == Kind::String && location.text.starts_with('\'') {
            return quoted_location(&location.value()).map(Some);
        }
    }
    Ok(None)
}
