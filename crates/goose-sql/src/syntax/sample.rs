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

use std::collections::HashSet;

use goose_ir::SinkFormat;

use super::Kind;
use super::Token;
use crate::SqlError;
#[derive(Debug, Clone)]
pub struct SampleLoadSpec {
    pub dataset: String,
    pub scale_factor: Option<f64>,
    pub seed: Option<u64>,
    pub overwrite: bool,
    pub if_not_exists: bool,
    pub temporary: bool,
    pub prefix: Option<String>,
    pub suffix: Option<String>,
    pub tables: Option<Vec<String>>,
    pub format: Option<SinkFormat>,
    pub location: Option<String>,
    pub catalog: Option<String>,
    pub schema: Option<String>,
}

#[derive(Debug)]
pub(crate) enum SampleCall {
    Load(Box<SampleLoadSpec>),
    Query(SampleQueryCall),
}

#[derive(Debug)]
pub(crate) struct SampleQueryCall {
    pub(crate) dataset: String,
    pub(crate) query_nr: i32,
}

pub(super) fn parse_call(tokens: &[Token<'_>]) -> exn::Result<SampleCall, SqlError> {
    let tokens = match tokens {
        [body @ .., Token { text: ";", .. }] => body,
        _ => tokens,
    };
    let [_, procedure, Token { text: "(", .. }, args @ .., Token { text: ")", .. }] = tokens else {
        exn::bail!(SqlError::invalid_sql("Expected CALL procedure(...)"));
    };
    if procedure.kind != Kind::Word {
        exn::bail!(SqlError::invalid_sql(
            "Expected an unquoted sample procedure name"
        ));
    }
    let args = split_arguments(args)?;
    let call = match procedure.text.to_ascii_lowercase().as_str() {
        "dbgen" | "load_sample" => {
            let (dataset, options) = if procedure.text.eq_ignore_ascii_case("dbgen") {
                ("tpch".to_owned(), args.as_slice())
            } else {
                let Some((dataset, options)) = args.split_first() else {
                    exn::bail!(SqlError::invalid_sql("LOAD_SAMPLE requires a dataset name"));
                };
                (literal_sample_name(dataset, "dataset")?, options)
            };
            SampleCall::Load(Box::new(parse_load_spec(dataset, options)?))
        }
        "tpch" | "sample_query" => {
            let (dataset, query) =
                match (procedure.text.eq_ignore_ascii_case("tpch"), args.as_slice()) {
                    (true, [query]) => ("tpch".to_owned(), *query),
                    (false, [dataset, query]) => (literal_sample_name(dataset, "dataset")?, *query),
                    _ => exn::bail!(SqlError::invalid_sql(
                        "Expected CALL tpch(query_nr) or CALL sample_query('dataset', query_nr)"
                    )),
                };
            let query_nr = number_token(query, "query_nr")?
                .parse::<i32>()
                .ok()
                .filter(|nr| *nr > 0)
                .ok_or_else(|| {
                    SqlError::invalid_sql("query_nr must be a positive 32-bit integer")
                })?;
            SampleCall::Query(SampleQueryCall { dataset, query_nr })
        }
        _ => exn::bail!(SqlError::invalid_sql("Unknown CALL procedure")),
    };
    Ok(call)
}

fn split_arguments<'a, 's>(tokens: &'a [Token<'s>]) -> exn::Result<Vec<&'a [Token<'s>]>, SqlError> {
    if tokens.is_empty() {
        return Ok(Vec::new());
    }
    let mut args = Vec::new();
    let mut expected = Vec::new();
    let mut start = 0;
    for (index, token) in tokens.iter().enumerate() {
        match token.text {
            "(" => expected.push(")"),
            "[" => expected.push("]"),
            ")" | "]" => {
                if expected.pop() != Some(token.text) {
                    exn::bail!(SqlError::invalid_sql("Unmatched sample argument delimiter"));
                }
            }
            "," if expected.is_empty() => {
                if index == start {
                    exn::bail!(SqlError::invalid_sql("Empty sample argument"));
                }
                args.push(&tokens[start..index]);
                start = index + 1;
            }
            ";" => {
                exn::bail!(SqlError::invalid_sql("Expected a single CALL statement"))
            }
            _ => {}
        }
    }
    if !expected.is_empty() || start == tokens.len() {
        exn::bail!(SqlError::invalid_sql("Incomplete sample argument"));
    }
    args.push(&tokens[start..]);
    Ok(args)
}

fn literal_sample_name(tokens: &[Token], arg: &str) -> exn::Result<String, SqlError> {
    match tokens {
        [t] if t.is_option_string() => scan_component(&t.value(), arg),
        _ => exn::bail!(SqlError::invalid_sql(format!(
            "Expected a string literal for {arg}"
        ))),
    }
}

pub(crate) fn scan_component(value: &str, key: &str) -> exn::Result<String, SqlError> {
    if value.is_empty() || !identifier_component(value) {
        exn::bail!(SqlError::invalid_sql(format!("Invalid sample {key} name")));
    }
    Ok(value.to_ascii_lowercase())
}

fn identifier_component(value: &str) -> bool {
    value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn number_token<'a>(tokens: &'a [Token], key: &str) -> exn::Result<&'a str, SqlError> {
    match tokens {
        [Token {
            kind: Kind::Number,
            text: n,
            ..
        }]
        | [Token { text: "+", .. }, Token {
            kind: Kind::Number,
            text: n,
            ..
        }] => Ok(n),
        _ => exn::bail!(SqlError::invalid_sql(format!(
            "Expected a nonnegative numeric literal for {key}"
        ))),
    }
}

pub(crate) fn parse_scale_factor(raw: &str) -> exn::Result<f64, SqlError> {
    raw.parse::<f64>()
        .ok()
        .filter(|value| (0.0..=1000.0).contains(value))
        .map(|value| if value == 0.0 { 0.0 } else { value })
        .ok_or_else(|| {
            SqlError::invalid_sql("Sample scale factor must be finite and between 0 and 1000")
                .into()
        })
}

fn scale_factor_token(tokens: &[Token]) -> exn::Result<f64, SqlError> {
    // Accept signed zero, which has the same scale as zero.
    if let [Token { text: "-", .. }, Token {
        kind: Kind::Number,
        text: n,
        ..
    }] = tokens
    {
        return parse_scale_factor(&format!("-{n}"));
    }
    parse_scale_factor(number_token(tokens, "sf")?)
}

pub(crate) fn parse_seed(raw: &str) -> exn::Result<u64, SqlError> {
    raw.parse::<u64>()
        .map_err(|_| SqlError::invalid_sql("Sample seed must be an unsigned 64-bit integer").into())
}

fn bool_token(tokens: &[Token], key: &str) -> exn::Result<bool, SqlError> {
    if tokens.len() == 1 {
        if tokens.first().is_some_and(|t| t.word("TRUE")) {
            return Ok(true);
        }
        if tokens.first().is_some_and(|t| t.word("FALSE")) {
            return Ok(false);
        }
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "Expected TRUE or FALSE for {key}"
    )));
}

fn text_token(tokens: &[Token<'_>], key: &str) -> exn::Result<String, SqlError> {
    if let [t] = tokens {
        if let Some(value) = super::options::token_as_string_or_ident(t) {
            return Ok(value);
        }
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "Expected a name or string for {key}"
    )));
}

fn name_option(tokens: &[Token], key: &str, allow_empty: bool) -> exn::Result<String, SqlError> {
    let name = text_token(tokens, key)?;
    if (!allow_empty && name.is_empty()) || !identifier_component(&name) {
        exn::bail!(SqlError::invalid_sql(format!("Invalid sample {key} name")));
    }
    Ok(name)
}

fn qualifier_option(tokens: &[Token], key: &str) -> exn::Result<String, SqlError> {
    let mut name = name_option(tokens, key, false)?;
    if matches!(tokens, [t] if t.kind == Kind::Word) {
        name.make_ascii_lowercase();
    }
    Ok(name)
}

fn parse_tables(mut tokens: &[Token]) -> exn::Result<Vec<String>, SqlError> {
    let mut tables = match tokens {
        [t] if t.is_option_string() => t
            .value()
            .split(',')
            .map(|name| scan_component(name.trim(), "table"))
            .collect::<exn::Result<Vec<_>, _>>()?,
        _ => {
            if tokens.first().is_some_and(|t| t.word("ARRAY")) {
                tokens = &tokens[1..];
                if tokens.first().is_none_or(|t| t.text != "[") {
                    exn::bail!(SqlError::invalid_sql("Expected an array of sample tables"));
                }
            }
            let args = match tokens {
                [Token { text: "(", .. }, inner @ .., Token { text: ")", .. }]
                | [Token { text: "[", .. }, inner @ .., Token { text: "]", .. }] => {
                    split_arguments(inner)?
                }
                _ => vec![tokens],
            };
            args.into_iter()
                .map(|arg| scan_component(&text_token(arg, "table")?, "table"))
                .collect::<exn::Result<Vec<_>, _>>()?
        }
    };
    if tables.is_empty() {
        exn::bail!(SqlError::invalid_sql("Sample table list cannot be empty"));
    }
    let mut seen = HashSet::new();
    tables.retain(|table| seen.insert(table.clone()));
    Ok(tables)
}

pub(crate) fn canonical_option(key: &str) -> &str {
    match key {
        "scale_factor" => "sf",
        "temporary" => "temp",
        "table" => "tables",
        "database" => "catalog",
        _ => key,
    }
}

fn parse_load_spec(dataset: String, options: &[&[Token]]) -> exn::Result<SampleLoadSpec, SqlError> {
    let mut spec = SampleLoadSpec {
        dataset,
        scale_factor: None,
        seed: None,
        overwrite: false,
        if_not_exists: false,
        temporary: false,
        prefix: None,
        suffix: None,
        tables: None,
        format: None,
        location: None,
        catalog: None,
        schema: None,
    };
    let mut seen = HashSet::new();
    for (index, option) in options.iter().enumerate() {
        let (option_name, value) = match option {
            [Token {
                kind: Kind::Word,
                text: name,
                ..
            }, Token {
                text: "=" | "=>", ..
            }, value @ ..] => (name.to_ascii_lowercase(), value),
            _ if index == 0 => ("sf".to_owned(), *option),
            _ => exn::bail!(SqlError::invalid_sql(
                "Expected a sample load option in the form name = value"
            )),
        };
        let key = canonical_option(&option_name);
        if !seen.insert(key.to_owned()) {
            exn::bail!(SqlError::invalid_sql(format!(
                "Duplicate sample load option '{key}'"
            )));
        }
        match key {
            "sf" => spec.scale_factor = Some(scale_factor_token(value)?),
            "seed" => spec.seed = Some(parse_seed(number_token(value, key)?)?),
            "overwrite" => spec.overwrite = bool_token(value, key)?,
            "if_not_exists" => spec.if_not_exists = bool_token(value, key)?,
            "temp" => spec.temporary = bool_token(value, key)?,
            "prefix" => spec.prefix = Some(name_option(value, key, true)?),
            "suffix" => spec.suffix = Some(name_option(value, key, true)?),
            "tables" => spec.tables = Some(parse_tables(value)?),
            "format" => {
                let format = text_token(value, key)?;
                let format = if format.trim().eq_ignore_ascii_case("temp") {
                    SinkFormat::Memory
                } else {
                    SinkFormat::from_str_or_custom(&format).map_err(SqlError::from)?
                };
                if matches!(format, SinkFormat::Csv | SinkFormat::Jsonl) {
                    exn::bail!(SqlError::invalid_sql("Unsupported sample load format"));
                }
                spec.format = Some(format);
            }
            "location" => match value {
                [t] if t.is_option_string() && !t.value().trim().is_empty() => {
                    spec.location = Some(t.value());
                }
                _ => exn::bail!(SqlError::invalid_sql(
                    "LOCATION requires a nonempty string literal"
                )),
            },
            "catalog" => spec.catalog = Some(qualifier_option(value, key)?),
            "schema" => spec.schema = Some(qualifier_option(value, key)?),
            _ => exn::bail!(SqlError::invalid_sql(format!(
                "Unknown sample load option '{key}'"
            ))),
        }
    }
    if spec.overwrite && spec.if_not_exists {
        exn::bail!(SqlError::invalid_sql(
            "Sample load cannot combine overwrite and if_not_exists"
        ));
    }
    let uses_memory = spec.format == Some(SinkFormat::Memory);
    if uses_memory && seen.contains("temp") && !spec.temporary {
        exn::bail!(SqlError::invalid_sql(
            "TEMP = FALSE cannot be combined with a memory format"
        ));
    }
    if (spec.temporary || uses_memory) && spec.location.is_some() {
        exn::bail!(SqlError::invalid_sql(
            "A temporary sample load cannot specify a location"
        ));
    }
    if spec.temporary
        && spec
            .format
            .as_ref()
            .is_some_and(|format| *format != SinkFormat::Memory)
    {
        exn::bail!(SqlError::invalid_sql(
            "A temporary sample load cannot use a durable format"
        ));
    }
    Ok(spec)
}
