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

use std::collections::BTreeMap;

use goose_ir::SinkFormat;
use goose_ir::SinkOptions;
use goose_ir::SinkWriteMode;

use super::Kind;
use super::Token;
use crate::error::SqlError;
use crate::syntax::ast::ColumnDef;
use crate::syntax::ast::Ident;
use crate::syntax::ast::Query;
use crate::syntax::ast::Statement;
use crate::syntax::options::find_matching_rparen;
use crate::syntax::options::infer_copy_format_from_target;
use crate::syntax::options::parse_partition_list_tokens;
use crate::syntax::options::scalar_option_token;
use crate::syntax::options::token_as_ident;
use crate::syntax::options::token_as_string_or_ident;
use crate::syntax::options::validate_goose_sink;
use crate::syntax::options::ColumnOverride;
use crate::syntax::options::ColumnSetting;
use crate::syntax::options::EtlOptionBuilder;

#[derive(Debug)]
pub(crate) enum CopySource {
    Query(Box<Query>),
    Table { name: String, folded: String },
}

#[derive(Debug)]
pub(crate) struct ParsedCopy {
    pub(crate) source: CopySource,
    pub(crate) target_path: String,
    pub(crate) options: EtlOptionBuilder,
}

#[derive(Debug)]
pub(crate) struct ParsedCopyFrom {
    pub(crate) name: String,
    pub(crate) folded: String,
    pub(crate) location: String,
    pub(crate) format: SinkFormat,
    pub(crate) options: BTreeMap<String, String>,
}

#[derive(Debug)]
pub(crate) enum CreateSource {
    Columns(Vec<ColumnDef>),
    Query(Box<Query>, Option<Vec<ColumnDef>>),
}

#[derive(Debug)]
pub(crate) struct ParsedCreate {
    pub(crate) temporary: bool,
    pub(crate) table_name: String,
    pub(crate) source: CreateSource,
    pub(crate) partition_columns: Vec<ColumnDef>,
    pub(crate) options: EtlOptionBuilder,
    pub(crate) or_replace: bool,
    pub(crate) if_not_exists: bool,
}

pub(super) fn copy_statement(
    input: &super::SqlInput<'_>,
    body: &[super::Token<'_>],
) -> exn::Result<Statement, SqlError> {
    parse_copy(input, body)
}

pub(crate) fn parse_create_table(
    input: &super::SqlInput<'_>,
    body: &[super::Token<'_>],
) -> exn::Result<Option<ParsedCreate>, SqlError> {
    let sql = input.sql;
    let tokens = body;
    let mut idx = 1usize;
    let mut or_replace = false;
    if tokens.get(idx).is_some_and(|t| t.word("OR"))
        && tokens.get(idx + 1).is_some_and(|t| t.word("REPLACE"))
    {
        or_replace = true;
        idx += 2;
    }

    let temporary = tokens
        .get(idx)
        .is_some_and(|token| token.word("TEMP") || token.word("TEMPORARY"));
    idx += usize::from(temporary);
    let mut format_explicit = false;
    let mut format = SinkFormat::Parquet;
    if tokens.get(idx).is_some_and(|t| t.word("EXTERNAL"))
        && tokens.get(idx + 1).is_some_and(|t| t.word("TABLE"))
    {
        exn::bail!(SqlError::invalid_sql(
                "CREATE EXTERNAL TABLE is not supported; use ATTACH, CREATE VIEW, or read_<format>(...)"
            ));
    }
    if tokens.get(idx).is_some_and(|t| t.word("ICEBERG")) {
        format = SinkFormat::Iceberg;
        format_explicit = true;
        idx += 1;
    }
    if !tokens.get(idx).is_some_and(|t| t.word("TABLE")) {
        return Ok(None);
    }
    idx += 1;

    let mut if_not_exists = false;
    if tokens.get(idx).is_some_and(|t| t.word("IF"))
        && tokens.get(idx + 1).is_some_and(|t| t.word("NOT"))
        && tokens.get(idx + 2).is_some_and(|t| t.word("EXISTS"))
    {
        if_not_exists = true;
        idx += 3;
    }

    let Ok((_, table_name)) = parse_compound_ident(tokens, &mut idx) else {
        return Ok(None);
    };
    if table_name.is_empty() {
        exn::bail!(SqlError::invalid_sql(
            "CREATE TABLE requires a non-empty table name"
        ));
    }

    // Optional column list `(<col> <type> [NOT NULL], ...)` for an empty CREATE TABLE.
    let mut declared_columns = None;
    let mut partition_columns = Vec::new();
    let mut column_overrides = Vec::new();
    if tokens.get(idx).is_some_and(|t| t.text == "(") {
        let close = find_matching_rparen(tokens, idx)
            .ok_or_else(|| SqlError::invalid_sql("Unmatched CREATE TABLE column list"))?;
        let columns = &tokens[idx + 1..close];
        let omitted = column_modifiers(columns, &mut column_overrides)?;
        declared_columns = Some(crate::syntax::parser::column_definitions(
            input,
            tokens[idx].span.end..tokens[close].span.start,
            &omitted,
        )?);
        idx = close + 1;
    }

    let mut etl_opts = EtlOptionBuilder {
        column_overrides,
        format,
        format_explicit,
        write_mode: if or_replace {
            SinkWriteMode::Overwrite
        } else {
            SinkWriteMode::ErrorIfExists
        },
        location: None,
        partition_by: Vec::new(),
        options: SinkOptions::default(),
        unknown_options: BTreeMap::new(),
    };

    let clause_start = idx;
    let as_idx = parse_ctas_clauses(
        input,
        tokens,
        &mut idx,
        &mut etl_opts,
        &mut partition_columns,
    )?;
    if temporary {
        if !etl_opts.column_overrides.is_empty() {
            exn::bail!(SqlError::invalid_sql(
                "TEMP tables do not support ENCODING/COMPRESSION"
            ));
        }
        if idx != clause_start || etl_opts.format_explicit {
            exn::bail!(SqlError::invalid_sql(
                "TEMP tables do not support storage or partition options"
            ));
        }
        etl_opts.format = SinkFormat::Memory;
    } else if as_idx.is_none() && !etl_opts.format_explicit {
        etl_opts.format = SinkFormat::Iceberg;
    }
    let Some(as_pos) = as_idx else {
        let Some(schema) = declared_columns else {
            return Ok(None);
        };
        if tokens[idx..].iter().any(|token| token.text != ";") {
            exn::bail!(SqlError::invalid_sql("Expected exactly 1 SQL statement"));
        }
        return Ok(Some(ParsedCreate {
            table_name,
            temporary,
            source: CreateSource::Columns(schema),
            partition_columns,
            options: etl_opts,
            or_replace,
            if_not_exists,
        }));
    };
    let as_tok = tokens[as_pos];
    let query_start = as_tok.span.end;
    let query_sql = sql[query_start..].trim();
    if query_sql.is_empty() {
        exn::bail!(SqlError::invalid_sql(
            "CREATE TABLE ... AS requires a query"
        ));
    }
    let parsed_query = crate::syntax::parser::parse_range(input, query_start..sql.len())?;
    let Statement::Query(q) = parsed_query else {
        exn::bail!(SqlError::invalid_sql(
            "CREATE TABLE ... AS expects a SELECT/VALUES query"
        ));
    };
    Ok(Some(ParsedCreate {
        table_name,
        temporary,
        source: CreateSource::Query(q, declared_columns),
        partition_columns,
        options: etl_opts,
        or_replace,
        if_not_exists,
    }))
}

/// Strip storage modifiers at column-definition depth, leaving types and nullability to the column
/// grammar.
fn column_modifiers(
    tokens: &[Token<'_>],
    options: &mut Vec<ColumnOverride>,
) -> exn::Result<Vec<crate::SourceSpan>, SqlError> {
    let mut omitted = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    let mut idx = 0usize;
    while idx < tokens.len() {
        let token = &tokens[idx];
        if depth == 0 && idx >= start + 2 && token.kind == Kind::Word {
            if let Some(setting) = ColumnSetting::parse(token.text) {
                let Some(value) = tokens
                    .get(idx + 1)
                    .filter(|t| t.is_option_string())
                    .map(|t| t.value())
                else {
                    exn::bail!(SqlError::invalid_sql(
                        "Column ENCODING/COMPRESSION expects a quoted string"
                    ));
                };
                let name = tokens[start];
                if !name.is_identifier() {
                    exn::bail!(SqlError::invalid_sql("Expected column identifier"));
                };
                let column = Ident::with_quote(
                    '"',
                    if name.kind == Kind::Word {
                        name.text.to_ascii_lowercase()
                    } else {
                        name.value()
                    },
                );
                if value.trim().is_empty() {
                    exn::bail!(SqlError::invalid_sql("Empty column write option"));
                }
                options.push(ColumnOverride {
                    column,
                    setting,
                    value: value.trim().to_ascii_lowercase(),
                });
                omitted.push(crate::SourceSpan {
                    start: tokens[idx].span.start,
                    end: tokens[idx + 1].span.end,
                });
                idx += 2;
                continue;
            }
        }
        match token.text {
            "(" => depth += 1,
            ")" => depth = depth.saturating_sub(1),
            "," if depth == 0 => start = idx + 1,
            _ => (),
        }
        idx += 1;
    }
    Ok(omitted)
}

fn parse_copy(
    input: &crate::syntax::SqlInput<'_>,
    tokens: &[Token<'_>],
) -> exn::Result<Statement, SqlError> {
    let sql = input.sql;
    // tokens[0] is COPY
    let mut idx = 1usize;
    if idx >= tokens.len() {
        exn::bail!(SqlError::invalid_sql("COPY statement is incomplete"));
    }

    let source = if tokens[idx].text == "(" {
        let (inner_sql, next_idx) = slice_paren_sql(
            sql,
            tokens,
            idx,
            "Unmatched '(' in COPY (<query>)",
            "Invalid subquery span in COPY statement",
        )?;
        let inner_sql = inner_sql.trim();
        if inner_sql.is_empty() {
            exn::bail!(SqlError::invalid_sql("COPY () requires a non-empty query"));
        }
        let stmt = crate::syntax::parser::parse_range(
            input,
            tokens[idx].span.end..tokens[next_idx - 1].span.start,
        )?;
        let Statement::Query(q) = stmt else {
            exn::bail!(SqlError::invalid_sql(
                "COPY (<query>) expects a SELECT/VALUES query inside parentheses"
            ));
        };
        idx = next_idx;
        CopySource::Query(q)
    } else {
        // COPY <table_name> TO '<path>' ...
        let (name, folded) =
            parse_compound_ident(tokens, &mut idx).map_err(|(after_dot, tok)| {
                let tok = tok.unwrap_or("<eof>");
                if after_dot {
                    SqlError::invalid_sql(format!("Expected identifier after '.', got {tok}"))
                } else {
                    SqlError::invalid_sql(format!(
                        "Expected '(' or table name after COPY, got {tok}"
                    ))
                }
            })?;
        CopySource::Table { name, folded }
    };

    let from = tokens.get(idx).is_some_and(|t| t.word("FROM"));
    if !from && !tokens.get(idx).is_some_and(|t| t.word("TO")) {
        exn::bail!(SqlError::invalid_sql(
            "Expected TO '<path>' or FROM '<path>' in COPY statement"
        ));
    }
    let (direction, role) = if from {
        ("FROM", "source")
    } else {
        ("TO", "target")
    };
    idx += 1;

    let location = match tokens.get(idx) {
        Some(t) if t.is_option_string() && !t.value().trim().is_empty() => t.value(),
        Some(t) if t.is_option_string() => {
            exn::bail!(SqlError::invalid_sql(format!(
                "COPY {role} path cannot be empty"
            )));
        }
        Some(other) => {
            exn::bail!(SqlError::invalid_sql(format!(
                "Expected single-quoted {role} path after {direction}, got {other}"
            )));
        }
        None => {
            exn::bail!(SqlError::invalid_sql(format!(
                "Expected {role} path after COPY ... {direction}"
            )));
        }
    };
    idx += 1;

    if tokens.get(idx).is_some_and(|t| t.word("WITH")) {
        idx += 1;
    }

    let option_tokens = if tokens.get(idx).is_some_and(|t| t.text == "(") {
        let close_idx = find_matching_rparen(tokens, idx)
            .ok_or_else(|| SqlError::invalid_sql("Unmatched '(' in COPY options list"))?;
        let options = &tokens[idx + 1..close_idx];
        idx = close_idx + 1;
        options
    } else {
        &[]
    };

    if tokens.get(idx).is_some_and(|t| t.text == ";") {
        idx += 1;
    }
    if idx < tokens.len() {
        exn::bail!(SqlError::invalid_sql(format!(
            "Unexpected trailing token '{}' in COPY statement",
            tokens[idx]
        )));
    }

    if from {
        let CopySource::Table { name, folded } = source else {
            exn::bail!(SqlError::invalid_sql(
                "COPY FROM requires a destination table"
            ));
        };
        let (format, options) = parse_copy_from_options(option_tokens)?;
        return Ok(Statement::CopyFrom(Box::new(ParsedCopyFrom {
            name,
            folded,
            location,
            format,
            options,
        })));
    }

    let mut etl_opts = EtlOptionBuilder {
        column_overrides: Vec::new(),
        format: infer_copy_format_from_target(&location),
        format_explicit: false,
        write_mode: SinkWriteMode::Overwrite,
        location: None,
        partition_by: Vec::new(),
        options: SinkOptions::default(),
        unknown_options: BTreeMap::new(),
    };
    etl_opts.apply_tokens(option_tokens, "COPY")?;
    etl_opts.finish_format_options("COPY")?;

    if etl_opts.format == SinkFormat::Memory {
        exn::bail!(SqlError::invalid_sql(
            "COPY requires a persistent output format. Use CREATE TEMP TABLE AS for memory"
        ));
    }
    if etl_opts.options.goose_table.is_some() && etl_opts.format != SinkFormat::Goose {
        exn::bail!(SqlError::invalid_sql(
            "COPY TABLE option requires FORMAT GOOSE"
        ));
    }
    validate_goose_sink(
        &etl_opts.format,
        &location,
        &etl_opts.partition_by,
        &etl_opts.options,
    )?;
    Ok(Statement::Copy(Box::new(ParsedCopy {
        source,
        target_path: location,
        options: etl_opts,
    })))
}

fn parse_copy_from_options(
    tokens: &[Token<'_>],
) -> exn::Result<(SinkFormat, BTreeMap<String, String>), SqlError> {
    let mut options = BTreeMap::new();
    if !tokens.is_empty() {
        let len = tokens.len() - usize::from(tokens.last().is_some_and(|t| t.text == ","));
        for pair in tokens[..len].split(|token| token.text == ",") {
            let (key, value) = match pair {
                [key, equals, value] if equals.text == "=" => (key, value),
                [key, value] => (key, value),
                _ => exn::bail!(SqlError::invalid_sql(
                    "COPY FROM options require a name and a scalar value"
                )),
            };
            let name = token_as_ident(key)
                .filter(|name| !name.is_empty())
                .ok_or_else(|| SqlError::invalid_sql("Expected a COPY FROM option name"))?
                .to_ascii_lowercase();
            let value = scalar_option_token(value, &name)?;
            if options.insert(name.clone(), value).is_some() {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Duplicate COPY FROM option '{name}'"
                )));
            }
        }
    }
    let format = options
        .remove("format")
        .ok_or_else(|| SqlError::invalid_sql("COPY FROM requires an explicit custom FORMAT"))?;
    let format = SinkFormat::from_str_or_custom(&format).map_err(SqlError::from)?;
    if format.custom_driver().is_none() {
        exn::bail!(SqlError::invalid_sql("COPY FROM requires a custom FORMAT"));
    }
    Ok((format, options))
}

fn parse_ctas_clauses(
    input: &crate::syntax::SqlInput<'_>,
    tokens: &[Token<'_>],
    idx: &mut usize,
    etl_opts: &mut EtlOptionBuilder,
    partition_columns: &mut Vec<ColumnDef>,
) -> exn::Result<Option<usize>, SqlError> {
    while *idx < tokens.len() {
        if tokens[*idx].text == ";" {
            return Ok(None);
        }
        if tokens[*idx].word("AS") {
            let as_pos = *idx;
            return Ok(Some(as_pos));
        }
        if tokens[*idx].word("LOCATION") {
            *idx += 1;
            match tokens.get(*idx) {
                Some(t) if t.is_option_string() => {
                    etl_opts.location = Some(t.value());
                    *idx += 1;
                }
                other => {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Expected single-quoted path after LOCATION, got {other:?}"
                    )));
                }
            }
        } else if tokens[*idx].word("USING") {
            *idx += 1;
            let val = tokens
                .get(*idx)
                .and_then(token_as_string_or_ident)
                .ok_or_else(|| SqlError::invalid_sql("Expected format after USING"))?;
            etl_opts.set_format(&val)?;
            *idx += 1;
        } else if tokens[*idx].word("STORED") && tokens.get(*idx + 1).is_some_and(|t| t.word("AS"))
        {
            *idx += 2;
            let val = tokens
                .get(*idx)
                .and_then(token_as_string_or_ident)
                .ok_or_else(|| SqlError::invalid_sql("Expected format after STORED AS"))?;
            etl_opts.set_format(&val)?;
            *idx += 1;
        } else if (tokens[*idx].word("PARTITION") || tokens[*idx].word("PARTITIONED"))
            && tokens.get(*idx + 1).is_some_and(|t| t.word("BY"))
        {
            *idx += 2;
            let open = *idx;
            if let Some(close) = find_matching_rparen(tokens, open)
                .filter(|_| tokens.get(open).is_some_and(|t| t.text == "("))
            {
                let inner = &tokens[open + 1..close];
                if inner.get(1).is_some_and(|t| t.text != ",") {
                    let columns = crate::syntax::parser::column_definitions(
                        input,
                        tokens[open].span.end..tokens[close].span.start,
                        &[],
                    )?;
                    etl_opts
                        .partition_by
                        .extend(columns.iter().map(|c| c.name.clone()));
                    partition_columns.extend(columns);
                    *idx = close + 1;
                    continue;
                }
            }
            *idx = parse_partition_list_tokens(tokens, *idx, &mut etl_opts.partition_by)?;
        } else if tokens[*idx].word("OPTIONS")
            || tokens[*idx].word("WITH")
            || tokens[*idx].word("TBLPROPERTIES")
        {
            *idx += 1;
            if !tokens.get(*idx).is_some_and(|t| t.text == "(") {
                exn::bail!(SqlError::invalid_sql(
                    "Expected '(' after OPTIONS/WITH in CREATE TABLE"
                ));
            }
            let close_idx = find_matching_rparen(tokens, *idx)
                .ok_or_else(|| SqlError::invalid_sql("Unmatched '(' in CREATE TABLE options"))?;
            etl_opts.apply_tokens(&tokens[*idx + 1..close_idx], "CREATE TABLE")?;
            *idx = close_idx + 1;
        } else {
            exn::bail!(SqlError::invalid_sql(format!(
                "Unexpected token '{}' in CREATE TABLE header",
                tokens[*idx]
            )));
        }
    }
    Ok(None)
}

fn parse_compound_ident<'a>(
    tokens: &[Token<'a>],
    idx: &mut usize,
) -> std::result::Result<(String, String), (bool, Option<&'a str>)> {
    let mut name = String::new();
    let mut folded = String::new();
    loop {
        let part = tokens.get(*idx);
        let Some(part) = part.filter(|t| t.is_identifier()) else {
            return Err((!name.is_empty(), part.map(|t| t.text)));
        };
        let value = part.value();
        name.push_str(&value);
        let start = folded.len();
        folded.push_str(&value);
        if part.kind == Kind::Word {
            folded[start..].make_ascii_lowercase();
        }
        *idx += 1;
        if !tokens.get(*idx).is_some_and(|t| t.text == ".") {
            break;
        }
        *idx += 1;
        name.push('.');
        folded.push('.');
    }
    Ok((name, folded))
}

fn slice_paren_sql<'a>(
    sql: &'a str,
    tokens: &[Token<'_>],
    open_idx: usize,
    unmatched_msg: &str,
    span_msg: &str,
) -> exn::Result<(&'a str, usize), SqlError> {
    let close_idx = find_matching_rparen(tokens, open_idx)
        .ok_or_else(|| SqlError::invalid_sql(unmatched_msg))?;
    let open_tok = tokens[open_idx];
    let close_tok = tokens[close_idx];
    let start_byte = open_tok.span.end;
    let end_byte = close_tok.span.start;
    if start_byte > end_byte || end_byte > sql.len() {
        exn::bail!(SqlError::invalid_sql(span_msg));
    }
    Ok((sql[start_byte..end_byte].trim(), close_idx + 1))
}
