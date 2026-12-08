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

use goose_ir::Field;
use goose_ir::ParquetEncoderProfile;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkOptions;
use goose_ir::SinkWriteMode;

use super::scope::IdentRef;
use crate::syntax::ast;
use crate::syntax::ddl::ColumnOverride;
use crate::syntax::ddl::ColumnSetting;
use crate::syntax::ddl::OptionAtom;
use crate::syntax::ddl::OptionValue;
use crate::syntax::ddl::SqlOption;
use crate::SourceSpan;
use crate::SqlError;

impl EtlOptionBuilder {
    pub(super) fn new(
        format: SinkFormat,
        format_explicit: bool,
        write_mode: SinkWriteMode,
    ) -> Self {
        Self {
            column_overrides: vec![],
            format,
            format_explicit,
            write_mode,
            location: None,
            partition_by: vec![],
            options: SinkOptions::default(),
            unknown_options: BTreeMap::new(),
        }
    }
    pub(crate) fn resolve_columns(&mut self, schema: &Schema) -> exn::Result<(), SqlError> {
        if !self.column_overrides.is_empty()
            && matches!(
                self.format,
                SinkFormat::Csv | SinkFormat::Jsonl | SinkFormat::Memory
            )
        {
            exn::bail!(SqlError::invalid_sql(format!(
                "{} does not support column ENCODING/COMPRESSION",
                self.format
            )));
        }
        for entry in self.column_overrides.drain(..) {
            let value = entry.value.trim().to_ascii_lowercase();
            if entry.column.value.is_empty() || value.is_empty() {
                let mut error =
                    SqlError::invalid_sql("Column option name and value must be nonempty");
                error.span = Some(entry.span);
                exn::bail!(error);
            }
            let name = IdentRef::from(&entry.column);
            let mut matches = schema
                .fields
                .iter()
                .filter(|field| name.matches(&field.name));
            let field = matches.next().ok_or_else(|| {
                SqlError::invalid_sql(format!("Unknown column '{}' in write options", name.value))
            })?;
            if matches.next().is_some() {
                exn::bail!(SqlError::ambiguous_column(format!(
                    "Ambiguous column '{}' in write options",
                    name.value
                )));
            }
            let opts = self
                .options
                .column_options
                .entry(field.name.clone())
                .or_default();
            let slot = match entry.setting {
                ColumnSetting::Encoding => &mut opts.encoding,
                ColumnSetting::Compression => &mut opts.compression,
            };
            if slot.replace(value).is_some() {
                let mut error = SqlError::invalid_sql(format!(
                    "Duplicate column write option for '{}'",
                    field.name
                ));
                error.span = Some(entry.span);
                exn::bail!(error);
            }
        }
        Ok(())
    }
}

fn partition_identifier(value: OptionAtom) -> exn::Result<ast::Ident, SqlError> {
    match value {
        OptionAtom::Identifier(id) => Ok(id),
        OptionAtom::String(name) => Ok(ast::Ident::new(name)),
        OptionAtom::Number(_) => {
            Err(SqlError::invalid_sql("Expected a column name in PARTITION_BY").into())
        }
    }
}

pub(crate) fn resolve_partition_col<'s>(
    name: IdentRef<'_>,
    fields: &'s [Field],
) -> exn::Result<Option<&'s Field>, SqlError> {
    let mut matches = fields.iter().filter(|field| name.matches(&field.name));
    let matched = matches.next();
    if matches.next().is_some() {
        exn::bail!(SqlError::ambiguous_column(format!(
            "Ambiguous PARTITION_BY column '{}'",
            name.value
        )));
    }
    Ok(matched)
}

pub(crate) fn normalize_partition_cols<'a>(
    raw: impl IntoIterator<Item = IdentRef<'a>>,
    schema: &Schema,
) -> exn::Result<Vec<String>, SqlError> {
    let mut out = Vec::new();
    for name in raw {
        let matched = resolve_partition_col(name, &schema.fields)?.ok_or_else(|| {
            let avail: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
            SqlError::invalid_sql(format!(
                "PARTITION_BY column '{}' not found in query output schema [{}]",
                name.value,
                avail.join(", ")
            ))
        })?;
        if !out.contains(&matched.name) {
            out.push(matched.name.clone());
        }
    }
    Ok(out)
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

fn column_setting(name: &str) -> Option<ColumnSetting> {
    if name.eq_ignore_ascii_case("encoding") {
        Some(ColumnSetting::Encoding)
    } else if name.eq_ignore_ascii_case("compression") {
        Some(ColumnSetting::Compression)
    } else {
        None
    }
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
    unknown_options: BTreeMap<String, (String, SourceSpan)>,
}

/// Names the setting a table-level option assigns, so spellings that share a
/// setting count as one option.
fn option_slot(key: &str) -> Option<&'static str> {
    Some(match key.to_ascii_lowercase().as_str() {
        "format" => "format",
        "table" => "table",
        "profile" | "encoder_profile" => "profile",
        "mode" | "write_mode" | "overwrite" => "mode",
        "location" | "path" => "location",
        "target_row_group_bytes" | "target_stripe_bytes" => "target_row_group_bytes",
        "target_column_chunk_bytes" => "target_column_chunk_bytes",
        "max_file_bytes" | "max_file_size_bytes" => "max_file_bytes",
        "row_group_rows" | "stripe_rows" => "row_group_rows",
        "compression" => "compression",
        "format_version" | "iceberg_format_version" | "iceberg_version" => "format_version",
        "partition_by" | "partition" => "partition_by",
        _ => return None,
    })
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

    fn column_option(
        &mut self,
        ident: ast::Ident,
        setting: ColumnSetting,
        raw: &str,
        span: SourceSpan,
    ) -> exn::Result<(), SqlError> {
        if ident.value.is_empty() || raw.trim().is_empty() {
            exn::bail!(SqlError::invalid_sql(
                "Column option name and value must be nonempty"
            ));
        }
        self.column_overrides.push(ColumnOverride {
            column: ident,
            setting,
            value: raw.to_owned(),
            span,
        });
        Ok(())
    }

    fn apply_scalar(
        &mut self,
        key: &str,
        raw: &str,
        ctx_name: &str,
        span: SourceSpan,
    ) -> exn::Result<(), SqlError> {
        if let Some((prefix, column)) = key.split_once('.') {
            if let Some(setting) = column_setting(prefix) {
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
                return self.column_option(ident, setting, raw, span);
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
                if raw.trim().is_empty() {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "{ctx_name} location cannot be empty"
                    )));
                }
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
                    .insert(other.to_owned(), (raw.to_owned(), span))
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
            self.options.format_options = std::mem::take(&mut self.unknown_options)
                .into_iter()
                .map(|(k, (value, _))| (k, value))
                .collect();
        } else if let Some((name, (_, span))) = self.unknown_options.first_key_value() {
            let mut error = SqlError::invalid_sql(format!("Unsupported {context} option '{name}'"));
            error.span = Some(*span);
            exn::bail!(error);
        }
        self.options
            .validate_format_options(&self.format)
            .map_err(SqlError::from)?;
        Ok(())
    }

    pub(super) fn apply(
        &mut self,
        options: Vec<SqlOption>,
        statement: &str,
    ) -> exn::Result<(), SqlError> {
        let mut assigned = std::collections::HashSet::new();
        // A format fixed by the statement itself counts as already assigned.
        if self.format_explicit {
            assigned.insert("format");
        }
        for option in options {
            let key = option.key_text().into_owned();
            if option.member.is_none() {
                if let Some(slot) = option_slot(&key) {
                    if !assigned.insert(slot) {
                        let mut error = SqlError::invalid_sql(format!(
                            "Duplicate {statement} option '{}'",
                            key.to_ascii_lowercase()
                        ));
                        error.span = Some(option.span);
                        exn::bail!(error);
                    }
                }
            }
            let binding = (|| {
                if let (Some(member), Some(setting)) = (option.member, column_setting(&option.key))
                {
                    let OptionValue::Scalar(value) = option.value else {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "Option '{key}' expects a scalar value"
                        )));
                    };
                    return self.column_option(member, setting, &value.into_text(), option.span);
                }
                if key.eq_ignore_ascii_case("partition_by") || key.eq_ignore_ascii_case("partition")
                {
                    match option.value {
                        OptionValue::List(values) => {
                            for value in values {
                                self.partition_by.push(partition_identifier(value)?);
                            }
                        }
                        OptionValue::Scalar(OptionAtom::String(value)) => self.partition_by.extend(
                            value
                                .split(',')
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(ast::Ident::new),
                        ),
                        OptionValue::Scalar(value) => {
                            self.partition_by.push(partition_identifier(value)?)
                        }
                        OptionValue::Flag => {
                            exn::bail!(SqlError::invalid_sql("Expected partition columns"))
                        }
                    }
                    return Ok(());
                }
                match option.value {
                    OptionValue::Scalar(value) => {
                        self.apply_scalar(&key, &value.into_text(), statement, option.span)
                    }
                    OptionValue::Flag if key.eq_ignore_ascii_case("overwrite") => {
                        self.apply_scalar(&key, "true", statement, option.span)
                    }
                    _ => Err(SqlError::invalid_sql(format!(
                        "Option '{key}' expects a scalar value"
                    ))
                    .into()),
                }
            })();
            binding.map_err(|e: exn::Exn<SqlError>| {
                let mut diag = (*e).clone();
                diag.span.get_or_insert(option.span);
                e.raise(diag)
            })?;
        }
        Ok(())
    }
}
