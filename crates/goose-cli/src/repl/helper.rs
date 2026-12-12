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

//! Multiline validation, completion, history hints and terminal highlighting.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use rustyline::Context;
use rustyline::Helper;
use rustyline::completion::Completer;
use rustyline::completion::Pair;
use rustyline::highlight::CmdKind;
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::hint::HistoryHinter;
use rustyline::validate::Validator;
use serde_json::Value;

use super::commands;
use crate::cli::OutputFormat;

const KEYWORDS: &[&str] = &[
    "ALTER",
    "ANALYZE",
    "AND",
    "AS",
    "ASC",
    "MOUNT",
    "BETWEEN",
    "BY",
    "CALL",
    "CASE",
    "CAST",
    "COPY",
    "CREATE",
    "CROSS",
    "DELETE",
    "DESC",
    "DESCRIBE",
    "UNMOUNT",
    "DISTINCT",
    "DROP",
    "ELSE",
    "END",
    "EXCEPT",
    "EXISTS",
    "EXPLAIN",
    "FALSE",
    "FETCH",
    "FILTER",
    "FIRST",
    "FROM",
    "FULL",
    "GROUP",
    "HAVING",
    "ILIKE",
    "IN",
    "INNER",
    "INSERT",
    "INTERSECT",
    "INTO",
    "IS",
    "JOIN",
    "LAST",
    "LEFT",
    "LIKE",
    "LIMIT",
    "NOT",
    "NULL",
    "NULLS",
    "OFFSET",
    "ON",
    "OPTIMIZE",
    "OR",
    "ORDER",
    "OUTER",
    "OVER",
    "PARTITION",
    "QUALIFY",
    "REPLACE",
    "RIGHT",
    "ROWS",
    "SELECT",
    "SET",
    "SHOW",
    "SUMMARIZE",
    "TABLE",
    "TABLES",
    "THEN",
    "TRUE",
    "TRY_CAST",
    "UNION",
    "UNNEST",
    "UPDATE",
    "USE",
    "USING",
    "VALUES",
    "WHEN",
    "WHERE",
    "WINDOW",
    "WITH",
];

const FUNCTIONS: &[&str] = &[
    "ABS",
    "ANY_VALUE",
    "APPROX_COUNT_DISTINCT",
    "ARG_MAX",
    "ARG_MIN",
    "ARRAY_AGG",
    "ARRAY_LENGTH",
    "AVG",
    "BOOL_AND",
    "BOOL_OR",
    "CEIL",
    "CEILING",
    "COALESCE",
    "CONCAT",
    "CONCAT_WS",
    "CONTAINS",
    "COUNT",
    "CURRENT_DATE",
    "CURRENT_TIMESTAMP",
    "DATEADD",
    "DATE_DIFF",
    "DATE_PART",
    "DATE_TRUNC",
    "DBGEN",
    "DENSE_RANK",
    "ENDS_WITH",
    "EXTRACT",
    "FIRST_VALUE",
    "FLOOR",
    "GENERATE_SERIES",
    "GREATEST",
    "HEX",
    "LAG",
    "LAST_VALUE",
    "LEAD",
    "LEAST",
    "LENGTH",
    "LOAD_SAMPLE",
    "LOWER",
    "LPAD",
    "LTRIM",
    "MAX",
    "MEDIAN",
    "MIN",
    "NOW",
    "NULLIF",
    "OCTET_LENGTH",
    "PARSE_JSON",
    "PERCENTILE_CONT",
    "POWER",
    "RANGE",
    "RANK",
    "READ_GOOSE",
    "READ_CSV",
    "READ_ICEBERG",
    "READ_JSONL",
    "READ_PARQUET",
    "READ_TSV",
    "REGEXP_EXTRACT",
    "REGEXP_LIKE",
    "REGEXP_REPLACE",
    "REPEAT",
    "REPLACE",
    "REVERSE",
    "ROUND",
    "ROW_NUMBER",
    "RPAD",
    "RTRIM",
    "SAMPLE",
    "SAMPLE_DATASETS",
    "SAMPLE_QUERIES",
    "SAMPLE_QUERY",
    "SPLIT_PART",
    "SQRT",
    "STARTS_WITH",
    "STDDEV_SAMP",
    "STRFTIME",
    "STRPOS",
    "STRPTIME",
    "STRING_AGG",
    "SUBSTRING",
    "SUM",
    "TPCH",
    "TPCH_QUERIES",
    "TRIM",
    "TRY_STRPTIME",
    "UNHEX",
    "UPPER",
];

#[derive(Clone, Default)]
pub(crate) struct CatalogSnapshot {
    pub(crate) databases: Vec<String>,
    pub(crate) tables: Vec<String>,
    pub(crate) columns_by_table: BTreeMap<String, Vec<String>>,
    pub(crate) all_columns: Vec<String>,
    short_names: BTreeMap<String, String>,
}

impl CatalogSnapshot {
    pub(crate) fn local(session: &goose_dataframe::Session) -> Self {
        fn ident(part: &str) -> String {
            if part.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
                && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                part.to_owned()
            } else {
                format!("\"{}\"", part.replace('"', "\"\""))
            }
        }
        let metadata = session.catalog_metadata();
        let mut short_names = BTreeMap::new();
        let mut entries = Vec::with_capacity(metadata.tables.len());
        for (parts, schema) in metadata.tables {
            let Some(leaf) = parts.last() else { continue };
            let name = parts
                .iter()
                .map(|part| ident(part))
                .collect::<Vec<_>>()
                .join(".");
            short_names.insert(name.clone(), ident(leaf));
            entries.push((name, schema.fields.into_iter().map(|f| f.name).collect()));
        }
        let mut snapshot = Self::new(metadata.databases, entries);
        snapshot.short_names = short_names;
        snapshot
    }

    pub(crate) fn remote(view: &Value) -> Self {
        let databases = view["catalogs"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(key, _)| key.clone())
            .collect();
        let mut tables: BTreeMap<_, _> = view["tables"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| {
                let name = entry["name"].as_str()?.to_owned();
                let columns = entry["schema_fields"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|field| field["name"].as_str().map(str::to_owned))
                    .collect();
                Some((name, columns))
            })
            .collect();
        let mut short_names = BTreeMap::new();
        for name in view["catalogs"]
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(_, members)| members.as_array())
            .flatten()
            .filter_map(Value::as_str)
        {
            if let std::collections::btree_map::Entry::Vacant(entry) = tables.entry(name.to_owned())
            {
                entry.insert(Vec::new());
                short_names.insert(
                    name.to_owned(),
                    name.rsplit('.').next().unwrap_or(name).to_owned(),
                );
            }
        }
        let mut snapshot = Self::new(databases, tables);
        snapshot.short_names = short_names;
        snapshot
    }

    fn table_completions(&self, prefix: &str) -> Vec<Pair> {
        self.tables
            .iter()
            .filter_map(|name| {
                if starts(name, prefix) {
                    return Some(pair(name.clone()));
                }
                let leaf = self.short_name(name);
                if !starts(leaf, prefix) {
                    return None;
                }
                // Local names retain their catalog and namespace even when the user
                // searches by leaf. The suggested SQL must work in the active workspace.
                let replacement = if self.short_names.contains_key(name) {
                    name
                } else {
                    leaf
                };
                Some(pair(replacement.to_owned()))
            })
            .collect()
    }

    fn short_name<'a>(&'a self, name: &'a str) -> &'a str {
        self.short_names
            .get(name)
            .map(String::as_str)
            .unwrap_or_else(|| name.rsplit_once('.').map_or(name, |(_, short)| short))
    }

    fn new(
        databases: Vec<String>,
        entries: impl IntoIterator<Item = (String, Vec<String>)>,
    ) -> Self {
        let columns_by_table: BTreeMap<_, _> = entries.into_iter().collect();
        let tables = columns_by_table.keys().cloned().collect();
        let all_columns: BTreeSet<_> = columns_by_table.values().flatten().cloned().collect();
        Self {
            databases,
            tables,
            columns_by_table,
            all_columns: all_columns.into_iter().collect(),
            short_names: BTreeMap::new(),
        }
    }
}

pub(super) struct GooseReplHelper<'a> {
    pub(super) editing: std::cell::Cell<bool>,
    catalog: Box<dyn Fn() -> CatalogSnapshot + 'a>,
    hints: HistoryHinter,
    pub(super) hints_enabled: bool,
    pub(super) color: bool,
}

impl<'a> GooseReplHelper<'a> {
    pub(super) fn new(catalog: impl Fn() -> CatalogSnapshot + 'a, color: bool) -> Self {
        Self {
            catalog: Box::new(catalog),
            editing: Default::default(),
            hints: HistoryHinter::new(),
            hints_enabled: true,
            color,
        }
    }
}

impl Helper for GooseReplHelper<'_> {}

impl Hinter for GooseReplHelper<'_> {
    type Hint = String;

    fn hint(&self, line: &str, pos: usize, context: &Context<'_>) -> Option<Self::Hint> {
        self.editing.set(!line.is_empty());
        if self.hints_enabled {
            self.hints.hint(line, pos, context)
        } else {
            None
        }
    }
}

impl Validator for GooseReplHelper<'_> {}

pub(super) fn is_complete(input: &str) -> bool {
    if input.trim().is_empty() || commands::is_meta(input) {
        return true;
    }
    if crate::workspace::is_declaration(input) {
        let end = declaration_prefix(input, false);
        return end > 0 && is_complete(&input[end..]);
    }
    if !tokens(input).any(|(start, end, token)| token == Token::Other && &input[start..end] == ";")
    {
        return false;
    }
    // Readline omits the Enter keystroke that terminates a trailing line comment.
    let entered = format!("{input}\n");
    let (_, offset) = goose_control::split_sql_prefix(&entered, false);
    offset == entered.len()
}

/// Returns the length of the leading run of workspace declarations in `input`, or 0 while
/// one of them is unfinished. The run ends at a top-level `;` followed by text that is not a
/// declaration, so `use db; SELECT 1` submits the declaration and the query separately. At
/// `eof`, an unfinished declaration extends to the end of the input.
pub(super) fn declaration_prefix(input: &str, eof: bool) -> usize {
    let mut start = 0;
    while crate::workspace::is_declaration(&input[start..]) {
        match declaration_end(&input[start..]) {
            Some(end) => start += end,
            None if eof => return input.len(),
            None => return 0,
        }
    }
    start
}

/// Scans one workspace declaration. Returns the offset just past its top-level `;`, the end of
/// the input when every quote and bracket is closed, or `None` while the declaration continues.
fn declaration_end(input: &str) -> Option<usize> {
    let mut chars = input.char_indices().peekable();
    let mut quote = None;
    let mut nesting = 0i32;
    while let Some((at, ch)) = chars.next() {
        match ch {
            '\\' if quote.is_some() => {
                chars.next();
            }
            '"' | '\'' if quote == Some(ch) => quote = None,
            '"' | '\'' if quote.is_none() => quote = Some(ch),
            '#' if quote.is_none() => {
                chars.by_ref().find(|(_, c)| *c == '\n');
            }
            '/' if quote.is_none() && chars.next_if(|(_, c)| *c == '/').is_some() => {
                chars.by_ref().find(|(_, c)| *c == '\n');
            }
            '{' | '[' | '(' if quote.is_none() => nesting += 1,
            '}' | ']' | ')' if quote.is_none() => nesting -= 1,
            ';' if quote.is_none() && nesting <= 0 => return Some(at + 1),
            _ => {}
        }
    }
    (quote.is_none() && nesting <= 0).then_some(input.len())
}

impl Completer for GooseReplHelper<'_> {
    type Candidate = Pair;

    fn complete(
        &self,
        line: &str,
        pos: usize,
        _: &Context<'_>,
    ) -> rustyline::Result<(usize, Vec<Pair>)> {
        Ok(self.candidates(line.get(..pos).unwrap_or(line)))
    }
}

impl GooseReplHelper<'_> {
    fn candidates(&self, before: &str) -> (usize, Vec<Pair>) {
        let trimmed = before.trim_start();
        let leading = before.len() - trimmed.len();
        if !trimmed.contains('\n') && trimmed.starts_with(['.', '\\']) {
            if let Some((command, rest)) = trimmed.split_once(char::is_whitespace) {
                let value = rest.trim_start();
                let offset = before.len() - value.len();
                let command = command.to_ascii_lowercase();
                let command = commands::canonical(&command);
                match command {
                    ".read" | ".once" | ".output" | ".cd" => {
                        let quote = value.chars().next().filter(|ch| matches!(ch, '\'' | '"'));
                        let prefix = quote.map_or(value, |ch| &value[ch.len_utf8()..]);
                        let mut choices = paths(prefix, quote);
                        if command == ".output" && quote.is_none() && starts("stdout", value) {
                            choices.insert(0, pair("stdout".into()));
                        }
                        return (offset + quote.map_or(0, char::len_utf8), choices);
                    }
                    ".mode" => {
                        return (
                            offset,
                            matches(OutputFormat::names().iter().copied(), value, false),
                        );
                    }
                    ".timer" | ".profile" | ".explain" | ".headers" | ".echo" => {
                        return (offset, matches(["on", "off"], value, false));
                    }
                    ".maxrows" => return (offset, matches(["off", "unlimited"], value, false)),
                    ".width" => return (offset, matches(["auto"], value, false)),
                    ".history" => return (offset, matches(["clear"], value, false)),
                    ".help" => {
                        let names = commands::names();
                        return (offset, matches(names, value, false));
                    }
                    ".schema" | ".describe" | ".summarize" | ".tables" => {
                        let catalog = (self.catalog)();
                        let mut choices = if command == ".tables" {
                            matches(
                                catalog.tables.iter().map(|table| catalog.short_name(table)),
                                value,
                                false,
                            )
                        } else {
                            catalog.table_completions(value)
                        };
                        let mut seen = BTreeSet::new();
                        choices.retain(|choice| seen.insert(choice.replacement.clone()));
                        return (offset, choices);
                    }
                    _ => return (offset, Vec::new()),
                }
            }
            return (leading, matches(commands::names(), trimmed, false));
        }

        if let Some(start) = open_string(before) {
            return (start, paths(&before[start..], Some('\'')));
        }
        let start = before
            .char_indices()
            .rev()
            .find(|(_, ch)| !ch.is_alphanumeric() && !matches!(ch, '_' | '.' | '$'))
            .map_or(0, |(i, c)| i + c.len_utf8());
        let prefix = &before[start..];
        let previous = before[..start].split_whitespace().last().unwrap_or("");
        let expect_table = [
            "FROM",
            "JOIN",
            "INTO",
            "TABLE",
            "DESCRIBE",
            "DESC",
            "SUMMARIZE",
            "OPTIMIZE",
            "UNMOUNT",
        ]
        .iter()
        .any(|word| previous.eq_ignore_ascii_case(word));
        let catalog = (self.catalog)();
        if let Some((qualifier, tail)) = prefix.rsplit_once('.') {
            let mut values = BTreeSet::new();
            for (table, columns) in &catalog.columns_by_table {
                if table.eq_ignore_ascii_case(qualifier)
                    || catalog.short_name(table).eq_ignore_ascii_case(qualifier)
                {
                    values.extend(
                        columns
                            .iter()
                            .filter(|column| starts(column, tail))
                            .map(|column| format!("{qualifier}.{column}")),
                    );
                } else if table
                    .get(..qualifier.len())
                    .is_some_and(|name| name.eq_ignore_ascii_case(qualifier))
                    && table
                        .get(qualifier.len()..)
                        .is_some_and(|rest| rest.starts_with('.'))
                    && starts(table, prefix)
                {
                    values.insert(table.clone());
                }
            }
            return (start, values.into_iter().map(pair).collect());
        }
        if previous.eq_ignore_ascii_case("USE") || previous.eq_ignore_ascii_case("UNMOUNT") {
            return (
                start,
                matches(catalog.databases.iter().map(String::as_str), prefix, false),
            );
        }
        let mut result = if expect_table {
            Vec::new()
        } else {
            matches(
                catalog.all_columns.iter().map(String::as_str),
                prefix,
                false,
            )
        };
        result.extend(catalog.table_completions(prefix));
        result.extend(matches(
            KEYWORDS.iter().copied().chain(FUNCTIONS.iter().copied()),
            prefix,
            true,
        ));
        let mut seen = BTreeSet::new();
        result.retain(|item| seen.insert(item.replacement.clone()));
        (start, result)
    }
}

fn pair(replacement: String) -> Pair {
    Pair {
        display: replacement.clone(),
        replacement,
    }
}

fn starts(value: &str, prefix: &str) -> bool {
    value
        .get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
        || (!prefix.is_ascii() && value.to_lowercase().starts_with(&prefix.to_lowercase()))
}

fn matches<'a>(
    values: impl IntoIterator<Item = &'a str>,
    prefix: &str,
    match_case: bool,
) -> Vec<Pair> {
    let lowercase = match_case
        && prefix
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_lowercase);
    values
        .into_iter()
        .filter(|value| starts(value, prefix))
        .map(|value| {
            pair(if lowercase {
                value.to_ascii_lowercase()
            } else {
                value.to_owned()
            })
        })
        .collect()
}

fn paths(prefix: &str, quote: Option<char>) -> Vec<Pair> {
    let (directory, name) = prefix
        .rsplit_once('/')
        .map_or(("", prefix), |(dir, name)| (&prefix[..dir.len() + 1], name));
    let folder = if directory.is_empty() {
        std::path::PathBuf::from(".")
    } else {
        commands::resolve_path(&commands::unescape_path(directory, quote))
    };
    let Ok(entries) = std::fs::read_dir(folder) else {
        return Vec::new();
    };
    let name = commands::unescape_path(name, quote);
    let mut result = Vec::new();
    for entry in entries.flatten() {
        let Ok(filename) = entry.file_name().into_string() else {
            continue;
        };
        if !filename.starts_with(name.as_ref()) || (name.is_empty() && filename.starts_with('.')) {
            continue;
        }
        let candidate = if let Some(quote) = quote {
            filename.replace(quote, &format!("{quote}{quote}"))
        } else {
            filename
        };
        let suffix = if entry.path().is_dir() { "/" } else { "" };
        result.push(pair(format!("{directory}{candidate}{suffix}")));
    }
    result.sort_unstable_by(|a, b| a.display.cmp(&b.display));
    result
}

fn open_string(input: &str) -> Option<usize> {
    tokens(input).last().and_then(|(start, end, token)| {
        (end == input.len() && token == Token::OpenString && input[start..].starts_with('\''))
            .then_some(start + 1)
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Token {
    Word,
    Number,
    String,
    OpenString,
    Comment,
    Other,
}

pub(super) fn tokens(input: &str) -> impl Iterator<Item = (usize, usize, Token)> + '_ {
    let mut pos = 0;
    std::iter::from_fn(move || {
        let start = pos;
        let rest = input.get(pos..)?.as_bytes();
        let first = *rest.first()?;
        let (len, token) = if rest.starts_with(b"--") {
            (
                rest.iter()
                    .position(|&b| matches!(b, b'\n' | b'\r'))
                    .unwrap_or(rest.len()),
                Token::Comment,
            )
        } else if rest.starts_with(b"/*") {
            let mut depth = 1;
            let mut i = 2;
            while i + 1 < rest.len() && depth > 0 {
                match &rest[i..i + 2] {
                    b"/*" => {
                        depth += 1;
                        i += 2;
                    }
                    b"*/" => {
                        depth -= 1;
                        i += 2;
                    }
                    _ => i += 1,
                }
            }
            (if depth == 0 { i } else { rest.len() }, Token::Comment)
        } else if matches!(first, b'\'' | b'"' | b'`') {
            let mut i = 1;
            let mut token = Token::OpenString;
            while i < rest.len() {
                if rest[i] == first {
                    if rest.get(i + 1) == Some(&first) {
                        i += 2;
                        continue;
                    }
                    token = Token::String;
                    i += 1;
                    break;
                }
                i += 1;
            }
            (i, token)
        } else if first.is_ascii_digit() {
            (
                rest.iter()
                    .take_while(|b| b.is_ascii_digit() || **b == b'.')
                    .count(),
                Token::Number,
            )
        } else if input[pos..].starts_with(|ch: char| ch.is_alphanumeric() || ch == '_') {
            let end = input[pos..].find(|ch: char| !ch.is_alphanumeric() && ch != '_');
            (end.unwrap_or(rest.len()), Token::Word)
        } else {
            (input[pos..].chars().next()?.len_utf8(), Token::Other)
        };
        pos += len;
        Some((start, pos, token))
    })
}

pub(crate) fn first_sql_word(input: &str) -> Option<&str> {
    let (start, end, token) = tokens(input).find(|&(start, end, token)| {
        token != Token::Comment && !input[start..end].trim().is_empty()
    })?;
    (token == Token::Word).then(|| &input[start..end])
}

impl Highlighter for GooseReplHelper<'_> {
    fn highlight<'l>(&self, line: &'l str, pos: usize) -> Cow<'l, str> {
        if !self.color || line.is_empty() {
            return Cow::Borrowed(line);
        }
        if line.trim_start().starts_with(['.', '\\']) {
            let start = line.len() - line.trim_start().len();
            let end = line[start..]
                .find(char::is_whitespace)
                .map_or(line.len(), |n| start + n);
            return Cow::Owned(format!(
                "{}\x1b[36m{}\x1b[0m{}",
                &line[..start],
                &line[start..end],
                &line[end..]
            ));
        }
        let brackets = bracket_pair(line, pos);
        let mut out = String::with_capacity(line.len());
        for (start, end, token) in tokens(line) {
            let text = &line[start..end];
            let style = match token {
                Token::Word
                    if KEYWORDS
                        .iter()
                        .chain(FUNCTIONS)
                        .any(|word| text.eq_ignore_ascii_case(word)) =>
                {
                    "\x1b[36m"
                }
                Token::Number => "\x1b[33m",
                Token::String | Token::OpenString => "\x1b[32m",
                Token::Comment => "\x1b[2m",
                Token::Other if brackets.is_some_and(|(a, b)| start == a || start == b) => {
                    "\x1b[1;34m"
                }
                _ => "",
            };
            out.push_str(style);
            out.push_str(text);
            if !style.is_empty() {
                out.push_str("\x1b[0m");
            }
        }
        Cow::Owned(out)
    }

    fn highlight_hint<'h>(&self, hint: &'h str) -> Cow<'h, str> {
        if self.color {
            Cow::Owned(format!("\x1b[2m{hint}\x1b[0m"))
        } else {
            Cow::Borrowed(hint)
        }
    }

    fn highlight_char(&self, _: &str, _: usize, _: CmdKind) -> bool {
        self.color
    }
}

fn bracket_pair(line: &str, cursor: usize) -> Option<(usize, usize)> {
    let brackets = b"()[]{}";
    let focus = [Some(cursor), cursor.checked_sub(1)]
        .into_iter()
        .flatten()
        .find(|&pos| {
            line.as_bytes()
                .get(pos)
                .is_some_and(|b| brackets.contains(b))
        })?;
    let mut stack = Vec::new();
    for (start, end, token) in tokens(line) {
        if token != Token::Other || end != start + 1 {
            continue;
        }
        let byte = line.as_bytes()[start];
        if let Some(kind) = brackets.iter().position(|b| *b == byte) {
            if kind % 2 == 0 {
                stack.push((kind, start));
            } else if let Some((open, at)) = stack.pop()
                && kind == open + 1
                && (at == focus || start == focus)
            {
                return Some((at, start));
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validator_keeps_multiline_sql_until_all_statements_are_complete() {
        assert!(is_complete("set note = '{'"));
        assert!(!is_complete("mount a directory '.' { note = '}'"));
        assert!(is_complete("mount a directory '.' { note = '}' }"));
        for input in [
            "",
            " \t",
            ".tables;",
            "\\dt;",
            "quit;",
            "EXIT",
            "help;",
            "clear",
            ";",
            "/* comment */ ;",
            "-- comment\n; -- trailing comment",
            "SELECT 1; -- ;",
            "SELECT ';';",
            "SELECT 1; /* ; */",
            "SELECT 1; -- ;\n",
            "SELECT\n1; SELECT\n2;",
        ] {
            assert!(is_complete(input), "{input:?}");
        }
        for input in [
            "SELECT ';'",
            "SELECT 1; /* ;",
            "SELECT 1 -- ;",
            "-- step 1; details",
            "/* step 1; details */",
            "SELECT 1; SELECT 'open;",
            "SELECT -- ;\n1",
            "SELECT 1; SELECT",
            "SELECT 1; /* closed */\nSELECT 2",
            ".tables\nSELECT",
        ] {
            assert!(!is_complete(input), "{input:?}");
        }
    }

    fn replacements(helper: &GooseReplHelper<'_>, text: &str) -> Vec<String> {
        helper
            .candidates(text)
            .1
            .into_iter()
            .map(|pair| pair.replacement)
            .collect()
    }

    #[test]
    fn completion_uses_context_case_and_the_live_catalog() {
        let has_table = std::cell::Cell::new(false);
        let helper = GooseReplHelper::new(
            || {
                let mut tables =
                    vec![("Cat.MixedTable".to_owned(), vec!["MixedColumn".to_owned()])];
                if has_table.get() {
                    tables.push(("recent".to_owned(), vec!["NewColumn".to_owned()]));
                }
                CatalogSnapshot::new(vec!["Cat".to_owned()], tables)
            },
            false,
        );
        assert_eq!(replacements(&helper, "sel"), ["select"]);
        assert_eq!(replacements(&helper, "SELECT COAL"), ["COALESCE"]);
        assert_eq!(replacements(&helper, "CALL DBG"), ["DBGEN"]);
        assert_eq!(replacements(&helper, "CALL LOAD_S"), ["LOAD_SAMPLE"]);
        assert_eq!(
            replacements(&helper, "SELECT * FROM TPCH_Q"),
            ["TPCH_QUERIES"]
        );
        assert_eq!(replacements(&helper, "select coal"), ["coalesce"]);
        assert_eq!(
            replacements(&helper, "SELECT * FROM Cat.M"),
            ["Cat.MixedTable"]
        );
        assert_eq!(
            replacements(&helper, "SELECT Cat.MixedTable.mi"),
            ["Cat.MixedTable.MixedColumn"]
        );
        assert_eq!(
            replacements(&helper, "SELECT mixedtable.mi"),
            ["mixedtable.MixedColumn"]
        );
        assert_eq!(replacements(&helper, "SELECT MixedC"), ["MixedColumn"]);
        assert_eq!(replacements(&helper, "\\d Cat"), ["Cat.MixedTable"]);
        assert_eq!(replacements(&helper, "SELECT * FROM Mix"), ["MixedTable"]);
        assert_eq!(replacements(&helper, ".format ma"), ["markdown"]);
        assert_eq!(replacements(&helper, ".timer o"), ["on", "off"]);
        assert_eq!(replacements(&helper, ".history cl"), ["clear"]);
        assert!(replacements(&helper, "SELECT * FROM rece").is_empty());
        has_table.set(true);
        assert_eq!(replacements(&helper, "SELECT * FROM rece"), ["recent"]);
    }

    #[test]
    fn remote_completion_includes_catalog_only_tables() {
        let view =
            serde_json::json!({"tables": [], "catalogs": {"sample": ["sample.tpch.lineitem"]}});
        let helper = GooseReplHelper::new(|| CatalogSnapshot::remote(&view), false);
        for prefix in ["SELECT * FROM lin", "SELECT * FROM sample.tpch.lin"] {
            assert_eq!(replacements(&helper, prefix), ["sample.tpch.lineitem"]);
        }
    }

    #[test]
    fn local_completion_supplies_the_catalog_when_matching_a_table_leaf() {
        let db = goose_dataframe::Database::open(":memory:", Default::default()).unwrap();
        let session = db.session(Default::default()).unwrap();
        session.apply_workspace_dsl("use sample").unwrap();
        let snapshot = CatalogSnapshot::local(&session);
        let helper = GooseReplHelper::new(|| snapshot.clone(), false);
        assert_eq!(
            replacements(&helper, "select * from nat"),
            ["sample.tpch.nation"]
        );
    }

    #[test]
    fn qualified_completion_preserves_the_short_qualifier_across_catalogs() {
        let helper = GooseReplHelper::new(
            || {
                CatalogSnapshot::new(
                    vec!["cat1".into(), "cat2".into()],
                    [
                        ("cat1.orders".into(), vec!["id".into(), "price".into()]),
                        ("cat2.orders".into(), vec!["id".into(), "quantity".into()]),
                    ],
                )
            },
            false,
        );
        assert_eq!(
            replacements(&helper, "SELECT orders."),
            ["orders.id", "orders.price", "orders.quantity"]
        );
    }

    #[test]
    fn first_sql_word_skips_leading_comments() {
        assert_eq!(
            first_sql_word("  -- migration\n /* outer /* inner */ */ CREATE TABLE t AS SELECT 1"),
            Some("CREATE")
        );
        assert_eq!(first_sql_word("/* incomplete CREATE"), None);
        assert_eq!(first_sql_word("'CREATE'"), None);
    }

    #[test]
    fn completion_expands_home_for_sql_strings_and_meta_paths() {
        let home = std::env::temp_dir().join(goose_io::new_run_id());
        std::fs::create_dir_all(home.join("folder")).unwrap();
        std::fs::write(home.join("file.sql"), "SELECT 1;").unwrap();
        let global = goose_ir::GlobalContext::isolated()
            .home_dir(home.clone())
            .build();
        let _context = global.enter();
        let helper = GooseReplHelper::new(CatalogSnapshot::default, false);
        let sql = "SELECT * FROM READ_CSV('~/fi";
        let (start, candidates) = helper.candidates(sql);
        assert_eq!(&sql[start..], "~/fi");
        assert_eq!(candidates[0].replacement, "~/file.sql");
        assert_eq!(replacements(&helper, "\\i ~/fol"), ["~/folder/"]);
        std::fs::create_dir(home.join("it's here")).unwrap();
        std::fs::write(home.join("it's here/test.sql"), "SELECT 2;").unwrap();
        assert_eq!(
            replacements(&helper, ".read '~/it''s here/te"),
            ["~/it''s here/test.sql"]
        );
        assert_eq!(replacements(&helper, ".output stdo"), ["stdout"]);
        std::fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn highlighting_respects_unicode_identifiers_and_disabled_color() {
        let sql = "SELECT (表达select + 1), '🐕' -- comment";
        let cursor = sql.find('(').unwrap();
        let plain = GooseReplHelper::new(CatalogSnapshot::default, false);
        assert_eq!(plain.highlight(sql, cursor), sql);
        let color = GooseReplHelper::new(CatalogSnapshot::default, true);
        let painted = color.highlight(sql, cursor);
        assert!(painted.contains("\x1b[36mSELECT\x1b[0m"));
        assert!(painted.contains("\x1b[1;34m(\x1b[0m表达select"));
        assert!(painted.contains("\x1b[33m1\x1b[0m"));
        assert!(painted.contains("\x1b[32m'🐕'\x1b[0m"));
        assert!(painted.contains("\x1b[2m-- comment\x1b[0m"));
    }
}
