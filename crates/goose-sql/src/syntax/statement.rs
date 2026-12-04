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
    let tokens = &input.tokens;
    let mut body = tokens.as_slice();
    if body.first().is_some_and(|t| t.word("EXPLAIN")) {
        body = &body[1..];
        while body
            .first()
            .is_some_and(|t| t.word("VERBOSE") || t.word("ANALYZE"))
        {
            body = &body[1..];
        }
    }
    let starts = |word| body.first().is_some_and(|t| t.word(word));
    if starts("CALL") {
        if let Some(call) = sample::parse_call_sql(&input)? {
            return Ok(Statement::Sample(call));
        }
    } else if starts("COPY") {
        if let Some(copy) = crate::syntax::ddl::parse_custom_etl_sql(&input)? {
            return Ok(copy);
        }
    } else if starts("PIVOT") || starts("UNPIVOT") || starts("SUMMARIZE") || starts("WITH") {
        if let Some(stmt) = exploratory::parse_exploratory(&input)? {
            return Ok(Statement::Exploratory(Box::new(stmt)));
        }
    } else {
        if [
            "CREATE", "DROP", "SHOW", "ATTACH", "DETACH", "USE", "OPTIMIZE", "SET",
        ]
        .into_iter()
        .any(|w| tokens.first().is_some_and(|t| t.word(w)))
        {
            if let Some(ctx) = context::context_tokens(&input)? {
                return Ok(Statement::Context(Box::new(ctx)));
            }
        }
        if starts("CREATE") {
            if let Some(c) = crate::syntax::ddl::parse_create_table(&input)? {
                return Ok(Statement::Create(Box::new(c)));
            }
        }
        if let Some(table_name) = parse_describe_location_sql(tokens)? {
            return Ok(Statement::DescribeLocation(table_name));
        }
    }
    crate::syntax::parser::parse_range(&input, 0..sql.len())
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
