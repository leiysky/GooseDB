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

//! SQL statement framing for scripts and interactive sessions.

use std::ops::Range;

pub fn split_sql_statements(script: &str) -> Vec<String> {
    split_sql_prefix(script, true).0
}

/// The trailing offset retains unfinished SQL when reading a script line by line.
pub fn split_sql_prefix(script: &str, eof: bool) -> (Vec<String>, usize) {
    let (ranges, offset) = split_prefix_ranges(script, eof);
    let statements = ranges
        .into_iter()
        .map(|range| script[range].trim().to_owned())
        .collect();
    (statements, offset)
}

/// Byte ranges of complete SQL statements in the original input.
pub fn split_sql_statement_ranges(script: &str) -> Vec<Range<usize>> {
    split_prefix_ranges(script, true).0
}

fn split_prefix_ranges(script: &str, eof: bool) -> (Vec<Range<usize>>, usize) {
    let bytes = script.as_bytes();
    let mut statements = Vec::new();
    let mut start = 0;
    let mut pos = 0;
    let mut has_sql = false;
    let mut quote = None;
    let mut dollar = None::<&[u8]>;
    let mut line_comment = false;
    let mut escape_string = false;
    let mut block_depth = 0;
    while pos < bytes.len() {
        let b = bytes[pos];
        let next = bytes.get(pos + 1).copied();
        if let Some(delimiter) = dollar {
            if bytes[pos..].starts_with(delimiter) {
                dollar = None;
                pos += delimiter.len();
                continue;
            }
        } else if line_comment {
            line_comment = !matches!(b, b'\n' | b'\r');
        } else if block_depth > 0 {
            if b == b'/' && next == Some(b'*') {
                block_depth += 1;
                pos += 2;
                continue;
            }
            if b == b'*' && next == Some(b'/') {
                block_depth -= 1;
                pos += 2;
                continue;
            }
        } else if let Some(c) = quote {
            if escape_string && b == b'\\' && next.is_some() {
                pos += 2;
                continue;
            }

            if b == c {
                if next == Some(c) {
                    pos += 2;
                    continue;
                }
                quote = None;
            }
        } else {
            match (b, next) {
                (b'-', Some(b'-')) => line_comment = true,
                (b'/', Some(b'*')) => {
                    block_depth = 1;
                    pos += 2;
                    continue;
                }
                (b'\'' | b'"' | b'`', _) => {
                    escape_string = b == b'\''
                        && pos > 0
                        && matches!(bytes[pos - 1], b'e' | b'E')
                        && (pos == 1
                            || script[..pos - 1]
                                .chars()
                                .next_back()
                                .is_some_and(|c| !c.is_alphanumeric() && !matches!(c, '_' | '$')));
                    quote = Some(b);
                    has_sql = true;
                }
                (b'$', _) => {
                    has_sql = true;
                    // A dollar quote tag starts with a letter or underscore, or is empty,
                    // using the lexer's Unicode word rules.
                    let rest = &script[pos + 1..];
                    let tag = rest
                        .char_indices()
                        .find(|(_, c)| !c.is_alphanumeric() && *c != '_')
                        .map_or(rest.len(), |(i, _)| i);
                    if script[..pos]
                        .chars()
                        .next_back()
                        .is_none_or(|c| !c.is_alphanumeric() && !matches!(c, '_' | '$'))
                        && rest[tag..].starts_with('$')
                        && (tag == 0 || rest.starts_with(|c: char| c.is_alphabetic() || c == '_'))
                    {
                        let end = pos + tag + 2;
                        dollar = Some(&bytes[pos..end]);
                        pos = end;
                        continue;
                    }
                }
                (b';', _) => {
                    if has_sql {
                        statements.push(start..pos);
                    }
                    has_sql = false;
                    start = pos + 1;
                }
                (b, _) => has_sql |= !b.is_ascii_whitespace(),
            }
        }
        pos += 1;
    }
    if eof && (has_sql || block_depth > 0) {
        statements.push(start..script.len());
    }
    if !has_sql && block_depth == 0 && !line_comment {
        start = script.len();
    }
    (statements, start)
}

/// Removes whitespace and complete leading comments before protocol keyword dispatch.
pub fn strip_leading_sql_comments(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start();
        if let Some(comment) = sql.strip_prefix("--") {
            sql = comment.find(['\r', '\n']).map_or("", |end| &comment[end..]);
        } else if let Some(comment) = sql.strip_prefix("/*") {
            let bytes = comment.as_bytes();
            let mut depth = 1;
            let mut pos = 0;
            while depth > 0 && pos + 1 < bytes.len() {
                match &bytes[pos..pos + 2] {
                    b"/*" => {
                        depth += 1;
                        pos += 2;
                    }
                    b"*/" => {
                        depth -= 1;
                        pos += 2;
                    }
                    _ => pos += 1,
                }
            }
            if depth != 0 {
                return sql;
            }
            sql = &comment[pos..];
        } else {
            return sql;
        }
    }
}
