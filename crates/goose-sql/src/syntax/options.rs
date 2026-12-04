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

use goose_ir::ParquetEncoderProfile;
use goose_ir::SinkFormat;
use goose_ir::SinkOptions;
use goose_ir::SinkWriteMode;

use crate::error::SqlError;
use crate::syntax::ast::{self};
use crate::syntax::command::Token;
use crate::syntax::command::TokenWithSpan;

pub(crate) fn is_word_ci(tok: &Token, expected: &str) -> bool {
    matches!(tok, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(expected))
}

pub(crate) fn token_as_ident(tok: &Token) -> Option<String> {
    match tok {
        Token::Word(w) => Some(w.value.clone()),
        _ => None,
    }
}

pub(crate) fn token_as_string_or_ident(tok: &Token) -> Option<String> {
    match tok {
        Token::String(s) => Some(s.clone()),
        Token::Word(w) => Some(w.value.clone()),
        _ => None,
    }
}

fn partition_identifier(token: &Token) -> Option<ast::Ident> {
    match token {
        Token::Word(word) => Some(match word.quote_style {
            Some(quote) => ast::Ident::with_quote(quote, &word.value),
            None => ast::Ident::new(&word.value),
        }),
        Token::String(value) => Some(ast::Ident::new(value)),
        _ => None,
    }
}

pub(crate) fn parse_partition_list_tokens(
    tokens: &[&TokenWithSpan],
    mut idx: usize,
    out: &mut Vec<ast::Ident>,
) -> exn::Result<usize, SqlError> {
    if tokens
        .get(idx)
        .is_some_and(|t| matches!(t.token, Token::LParen))
    {
        let close_idx = find_matching_rparen(tokens, idx)
            .ok_or_else(|| SqlError::invalid_sql("Unmatched '(' in PARTITION_BY list"))?;
        let inner = &tokens[idx + 1..close_idx];
        let mut i = 0usize;
        while i < inner.len() {
            let col_name = partition_identifier(&inner[i].token).ok_or_else(|| {
                SqlError::invalid_sql(format!(
                    "Expected column name in PARTITION_BY list, got '{}'",
                    inner[i].token
                ))
            })?;
            out.push(col_name);
            i += 1;
            if i < inner.len() {
                if matches!(inner[i].token, Token::Comma) {
                    i += 1;
                } else {
                    return Err(exn::Exn::new(SqlError::invalid_sql(format!(
                        "Expected ',' in PARTITION_BY list, got '{}'",
                        inner[i].token
                    ))));
                }
            }
        }
        return Ok(close_idx + 1);
    }

    match tokens.get(idx).map(|t| &t.token) {
        Some(Token::String(s)) => {
            for part in s.split(',') {
                let trimmed = part.trim();
                if !trimmed.is_empty() {
                    out.push(ast::Ident::new(trimmed));
                }
            }
            idx += 1;
            Ok(idx)
        }
        other => {
            let name = other.and_then(partition_identifier).ok_or_else(|| {
                SqlError::invalid_sql(format!(
                    "Expected column name or (col1, col2) for PARTITION_BY, got {other:?}"
                ))
            })?;
            out.push(name);
            Ok(idx + 1)
        }
    }
}

pub(crate) fn validate_goose_sink(
    format: &SinkFormat,
    target: &str,
    partitions: &[ast::Ident],
    _options: &SinkOptions,
) -> exn::Result<(), SqlError> {
    if *format == SinkFormat::Memory {
        exn::bail!(SqlError::invalid_sql(
            "Use CREATE TEMP TABLE for in-memory tables"
        ));
    }
    if *format == SinkFormat::Goose {
        if !partitions.is_empty() {
            exn::bail!(SqlError::invalid_sql(
                "PARTITIONED BY is unsupported for Goose tables"
            ));
        }
    } else if infer_copy_format_from_target(target) == SinkFormat::Goose {
        exn::bail!(SqlError::invalid_sql(
            "A .goose target requires FORMAT GOOSE. Specify a different LOCATION for other formats"
        ));
    }
    Ok(())
}

pub(crate) fn infer_copy_format_from_target(target_path: &str) -> SinkFormat {
    let clean = target_path
        .trim()
        .trim_end_matches('/')
        .split(['?', '#'])
        .next()
        .unwrap_or("");
    let ext = clean.rsplit('.').next().unwrap_or("");
    if ext.eq_ignore_ascii_case("jsonl") || ext.eq_ignore_ascii_case("ndjson") {
        SinkFormat::Jsonl
    } else if ext.eq_ignore_ascii_case("goose") {
        SinkFormat::Goose
    } else if ext.eq_ignore_ascii_case("csv") {
        SinkFormat::Csv
    } else {
        SinkFormat::Parquet
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ColumnSetting {
    Encoding,
    Compression,
}

impl ColumnSetting {
    pub(crate) fn parse(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("encoding") {
            Some(Self::Encoding)
        } else if name.eq_ignore_ascii_case("compression") {
            Some(Self::Compression)
        } else {
            None
        }
    }
}

#[derive(Debug)]
pub(crate) struct ColumnOverride {
    pub(crate) column: ast::Ident,
    pub(crate) setting: ColumnSetting,
    pub(crate) value: String,
}

#[derive(Debug)]
pub(crate) struct EtlOptionBuilder {
    pub(crate) column_overrides: Vec<ColumnOverride>,
    pub(crate) format: SinkFormat,
    pub(crate) format_explicit: bool,
    pub(crate) write_mode: SinkWriteMode,
    pub(crate) location: Option<String>,
    pub(crate) partition_by: Vec<ast::Ident>,
    pub(crate) options: SinkOptions,
    pub(crate) unknown_options: BTreeMap<String, String>,
}

fn parse_positive_u64_str(raw: &str, opt_name: &str) -> exn::Result<u64, SqlError> {
    let val = raw.trim().parse::<u64>().map_err(|e| {
        SqlError::invalid_sql(format!(
            "Invalid integer for option '{opt_name}': '{raw}' ({e})"
        ))
    })?;
    if val == 0 {
        exn::bail!(SqlError::invalid_sql(format!(
            "Option '{opt_name}' must be > 0"
        )));
    }
    Ok(val)
}

impl EtlOptionBuilder {
    pub(crate) fn set_format(&mut self, format: &str) -> exn::Result<(), SqlError> {
        self.format = SinkFormat::from_str_or_custom(format).map_err(SqlError::from)?;
        self.format_explicit = true;
        Ok(())
    }

    /// Unified ETL option dispatcher shared across `COPY`, `CREATE TABLE AS`, and token-fallback
    /// statements so all sink option names, aliases, and bounds stay strictly in sync.
    fn apply_scalar(&mut self, key: &str, raw: &str, ctx_name: &str) -> exn::Result<(), SqlError> {
        if let Some((prefix, column)) = key.split_once('.') {
            if let Some(setting) = ColumnSetting::parse(prefix) {
                let ident = if let Some(quoted) = column.strip_prefix('"') {
                    let inner = quoted.strip_suffix('"').ok_or_else(|| {
                        SqlError::invalid_sql("Unclosed quoted column option name")
                    })?;
                    let value = inner.replace("\"\"", "\"");
                    if value.replace('"', "\"\"") != inner {
                        exn::bail!(SqlError::invalid_sql("Invalid quoted column option name"));
                    }
                    ast::Ident::with_quote('"', value)
                } else {
                    ast::Ident::new(column)
                };
                if ident.value.is_empty() || raw.trim().is_empty() {
                    exn::bail!(SqlError::invalid_sql(
                        "Column option name and value must be nonempty"
                    ));
                }
                self.column_overrides.push(ColumnOverride {
                    column: ident,
                    setting,
                    value: raw.trim().to_ascii_lowercase(),
                });
                return Ok(());
            }
        }
        let folded = key.to_ascii_lowercase();
        match folded.as_str() {
            "" => exn::bail!(SqlError::invalid_sql(format!(
                "Empty {ctx_name} option name"
            ))),
            "format" => self.set_format(raw)?,
            "table" if ctx_name == "COPY" => {
                if raw.trim().is_empty() {
                    exn::bail!(SqlError::invalid_sql("COPY TABLE requires a nonempty name"));
                }
                self.options.goose_table = Some(raw.to_owned());
            }
            "profile" | "encoder_profile" => {
                self.options.profile =
                    ParquetEncoderProfile::from_str_name(raw).map_err(SqlError::from)?;
            }
            "mode" | "write_mode" => {
                self.write_mode = SinkWriteMode::from_str_name(raw).map_err(SqlError::from)?;
            }
            "overwrite" => {
                self.write_mode = match raw.trim().to_ascii_lowercase().as_str() {
                    "true" | "1" => SinkWriteMode::Overwrite,
                    "false" | "0" => SinkWriteMode::ErrorIfExists,
                    _ => exn::bail!(SqlError::invalid_sql("OVERWRITE expects true or false")),
                };
            }
            "location" | "path" => {
                self.location = Some(raw.to_string());
            }
            "target_row_group_bytes" | "target_stripe_bytes" => {
                self.options.target_row_group_bytes = Some(parse_positive_u64_str(raw, key)?);
            }
            "target_column_chunk_bytes" => {
                self.options.target_column_chunk_bytes =
                    Some(parse_positive_u64_str(raw, "target_column_chunk_bytes")?);
            }
            "max_file_bytes" | "max_file_size_bytes" => {
                self.options.max_file_size_bytes = Some(parse_positive_u64_str(raw, key)?);
            }
            "row_group_rows" | "stripe_rows" => {
                self.options.row_group_rows = Some(
                    usize::try_from(parse_positive_u64_str(raw, key)?).map_err(|_| {
                        SqlError::invalid_sql(format!(
                            "Option '{key}' exceeds addressable row count"
                        ))
                    })?,
                );
            }
            "encoding" => {
                exn::bail!(SqlError::invalid_sql("Table-level 'encoding' is not supported; specify ENCODING per column in CREATE TABLE or via 'encoding.<column>'"));
            }
            "compression" => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    exn::bail!(SqlError::invalid_sql(
                        "Option 'compression' cannot be empty"
                    ));
                }
                self.options.compression = Some(trimmed.to_ascii_lowercase());
            }
            "format_version" | "iceberg_format_version" | "iceberg_version" => {
                let v = parse_positive_u64_str(raw, key)?;
                if v != 2 && v != 3 {
                    return Err(exn::Exn::new(SqlError::invalid_sql(format!(
                        "Unsupported Iceberg format_version '{v}'; expected 2 or 3"
                    ))));
                }
                self.options.format_version = Some(v as u8);
            }
            other => {
                if self
                    .unknown_options
                    .insert(other.to_owned(), raw.to_owned())
                    .is_some()
                {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Duplicate {ctx_name} option '{other}'"
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish_format_options(&mut self, context: &str) -> exn::Result<(), SqlError> {
        if self.format.custom_driver().is_some() {
            self.options.format_options = std::mem::take(&mut self.unknown_options);
        } else if let Some((name, _)) = self.unknown_options.first_key_value() {
            exn::bail!(SqlError::invalid_sql(format!(
                "Unsupported {context} option '{name}'"
            )));
        }
        self.options
            .validate_format_options(&self.format)
            .map_err(SqlError::from)?;
        Ok(())
    }

    pub(crate) fn apply_tokens(
        &mut self,
        tokens: &[&TokenWithSpan],
        ctx_name: &str,
    ) -> exn::Result<(), SqlError> {
        let mut idx = 0usize;
        while idx < tokens.len() {
            let mut key = token_as_string_or_ident(&tokens[idx].token).ok_or_else(|| {
                SqlError::invalid_sql(format!(
                    "Expected option name in {ctx_name} options, got '{}'",
                    tokens[idx].token
                ))
            })?;
            idx += 1;
            if tokens
                .get(idx)
                .is_some_and(|token| token.token == Token::Period)
            {
                let Some(Token::Word(word)) = tokens.get(idx + 1).map(|token| &token.token) else {
                    exn::bail!(SqlError::invalid_sql(
                        "Missing column after dotted option prefix"
                    ));
                };
                key = format!("{key}.{word}");
                idx += 2;
            }
            if !key.contains('.') {
                key.make_ascii_lowercase();
            }

            if key == "overwrite"
                && tokens
                    .get(idx)
                    .is_none_or(|token| matches!(token.token, Token::Comma))
            {
                self.apply_scalar(&key, "true", ctx_name)?;
                idx += usize::from(idx < tokens.len());
                continue;
            }
            if key == "partition" && tokens.get(idx).is_some_and(|t| is_word_ci(&t.token, "BY")) {
                key = "partition_by".to_string();
                idx += 1;
            }
            if tokens
                .get(idx)
                .is_some_and(|t| matches!(t.token, Token::Eq))
            {
                idx += 1;
            }
            if idx >= tokens.len() {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Missing value for {ctx_name} option '{key}'"
                )));
            }

            if key == "partition_by" || key == "partition" {
                idx = parse_partition_list_tokens(tokens, idx, &mut self.partition_by)?;
            } else {
                let raw = scalar_option_token(&tokens[idx].token, &key)?;
                self.apply_scalar(&key, &raw, ctx_name)?;
                idx += 1;
            }

            if idx < tokens.len() {
                if matches!(tokens[idx].token, Token::Comma) {
                    idx += 1;
                } else {
                    return Err(exn::Exn::new(SqlError::invalid_sql(format!(
                        "Expected ',' between {ctx_name} options, got '{}'",
                        tokens[idx].token
                    ))));
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn scalar_option_token(token: &Token, key: &str) -> exn::Result<String, SqlError> {
    match token {
        Token::Number(s) => Ok(s.clone()),
        other => token_as_string_or_ident(other).ok_or_else(|| {
            SqlError::invalid_sql(format!(
                "Option '{key}' expects a literal or identifier, got '{other}'"
            ))
            .into()
        }),
    }
}

pub(crate) fn find_matching_rparen(tokens: &[&TokenWithSpan], open_idx: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (i, tok) in tokens.iter().enumerate().skip(open_idx) {
        match tok.token {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}
