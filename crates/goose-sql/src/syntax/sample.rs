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

use crate::syntax::command::Token;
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

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ExplainOptions {
    pub(crate) analyze: bool,
    pub(crate) verbose: bool,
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
    pub(crate) explain: Option<ExplainOptions>,
}

fn is_word(token: Option<&Token>, expected: &str) -> bool {
    matches!(token, Some(Token::Word(word))
        if word.quote_style.is_none() && word.value.eq_ignore_ascii_case(expected))
}

pub(crate) fn parse_call_sql(
    input: &crate::syntax::SqlInput<'_>,
) -> exn::Result<Option<SampleCall>, SqlError> {
    let significant: Vec<_> = crate::syntax::command::spanned(&input.tokens)
        .into_iter()
        .map(|t| t.token)
        .collect();
    let mut tokens = significant.as_slice();
    let mut explain = None;
    if is_word(tokens.first(), "EXPLAIN") {
        tokens = &tokens[1..];
        let mut opts = ExplainOptions::default();
        let mut duplicate = false;
        loop {
            let flag = if is_word(tokens.first(), "ANALYZE") {
                &mut opts.analyze
            } else if is_word(tokens.first(), "VERBOSE") {
                &mut opts.verbose
            } else {
                break;
            };
            duplicate |= *flag;
            *flag = true;
            tokens = &tokens[1..];
        }
        if is_word(tokens.first(), "CALL") && duplicate {
            exn::bail!(SqlError::invalid_sql(
                "Duplicate EXPLAIN option before CALL"
            ));
        }
        explain = Some(opts);
    }
    if !is_word(tokens.first(), "CALL") {
        return Ok(None);
    }
    let tokens = tokens.strip_suffix(&[Token::SemiColon]).unwrap_or(tokens);
    let [_, Token::Word(procedure), Token::LParen, args @ .., Token::RParen] = tokens else {
        exn::bail!(SqlError::invalid_sql("Expected CALL procedure(...)"));
    };
    if procedure.quote_style.is_some() {
        exn::bail!(SqlError::invalid_sql(
            "Expected an unquoted sample procedure name"
        ));
    }
    let args = split_arguments(args)?;
    let call = match procedure.value.to_ascii_lowercase().as_str() {
        "dbgen" | "load_sample" => {
            if explain.is_some() {
                exn::bail!(SqlError::invalid_sql(
                    "EXPLAIN cannot be used with sample loads"
                ));
            }
            let (dataset, options) = if procedure.value.eq_ignore_ascii_case("dbgen") {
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
            let (dataset, query) = match (
                procedure.value.eq_ignore_ascii_case("tpch"),
                args.as_slice(),
            ) {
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
            SampleCall::Query(SampleQueryCall {
                dataset,
                query_nr,
                explain,
            })
        }
        _ => exn::bail!(SqlError::invalid_sql("Unknown CALL procedure")),
    };
    Ok(Some(call))
}

fn split_arguments(tokens: &[Token]) -> exn::Result<Vec<&[Token]>, SqlError> {
    if tokens.is_empty() {
        return Ok(Vec::new());
    }
    let mut args = Vec::new();
    let mut expected = Vec::new();
    let mut start = 0;
    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::LParen => expected.push(Token::RParen),
            Token::LBracket => expected.push(Token::RBracket),
            Token::RParen | Token::RBracket => {
                if expected.pop().as_ref() != Some(token) {
                    exn::bail!(SqlError::invalid_sql("Unmatched sample argument delimiter"));
                }
            }
            Token::Comma if expected.is_empty() => {
                if index == start {
                    exn::bail!(SqlError::invalid_sql("Empty sample argument"));
                }
                args.push(&tokens[start..index]);
                start = index + 1;
            }
            Token::SemiColon => {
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
        [Token::String(name)] => scan_component(name, arg),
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
        [Token::Number(n)] | [Token::Plus, Token::Number(n)] => Ok(n),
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
    if let [Token::Minus, Token::Number(n)] = tokens {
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
        if is_word(tokens.first(), "TRUE") {
            return Ok(true);
        }
        if is_word(tokens.first(), "FALSE") {
            return Ok(false);
        }
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "Expected TRUE or FALSE for {key}"
    )));
}

fn text_token<'a>(tokens: &'a [Token], key: &str) -> exn::Result<&'a str, SqlError> {
    match tokens {
        [Token::String(text)] => Ok(text),
        [Token::Word(word)] => Ok(&word.value),
        _ => exn::bail!(SqlError::invalid_sql(format!(
            "Expected a name or string for {key}"
        ))),
    }
}

fn name_option(tokens: &[Token], key: &str, allow_empty: bool) -> exn::Result<String, SqlError> {
    let name = text_token(tokens, key)?;
    if (!allow_empty && name.is_empty()) || !identifier_component(name) {
        exn::bail!(SqlError::invalid_sql(format!("Invalid sample {key} name")));
    }
    Ok(name.to_owned())
}

fn qualifier_option(tokens: &[Token], key: &str) -> exn::Result<String, SqlError> {
    let mut name = name_option(tokens, key, false)?;
    if matches!(tokens, [Token::Word(word)] if word.quote_style.is_none()) {
        name.make_ascii_lowercase();
    }
    Ok(name)
}

fn parse_tables(mut tokens: &[Token]) -> exn::Result<Vec<String>, SqlError> {
    let mut tables = match tokens {
        [Token::String(names)] => names
            .split(',')
            .map(|name| scan_component(name.trim(), "table"))
            .collect::<exn::Result<Vec<_>, _>>()?,
        _ => {
            if is_word(tokens.first(), "ARRAY") {
                tokens = &tokens[1..];
                if tokens.first() != Some(&Token::LBracket) {
                    exn::bail!(SqlError::invalid_sql("Expected an array of sample tables"));
                }
            }
            let args = match tokens {
                [Token::LParen, inner @ .., Token::RParen]
                | [Token::LBracket, inner @ .., Token::RBracket] => split_arguments(inner)?,
                _ => vec![tokens],
            };
            args.into_iter()
                .map(|arg| scan_component(text_token(arg, "table")?, "table"))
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
            [Token::Word(name), Token::Eq | Token::RArrow, value @ ..]
                if name.quote_style.is_none() =>
            {
                (name.value.to_ascii_lowercase(), value)
            }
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
                    SinkFormat::from_str_or_custom(format).map_err(SqlError::from)?
                };
                if matches!(format, SinkFormat::Csv | SinkFormat::Jsonl) {
                    exn::bail!(SqlError::invalid_sql("Unsupported sample load format"));
                }
                spec.format = Some(format);
            }
            "location" => match value {
                [Token::String(location)] if !location.trim().is_empty() => {
                    spec.location = Some(location.clone());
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
