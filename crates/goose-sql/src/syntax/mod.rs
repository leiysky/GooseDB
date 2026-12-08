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

//! Lexical grammar shared by SQL parsing and parameter substitution.

pub use goose_ir::SourceSpan;
pub(crate) mod ast;
pub(crate) mod catalog;
pub(crate) mod ddl;
pub(crate) mod exploratory;
pub(crate) mod parser;
pub(crate) mod sample;

use nom::branch::alt;
use nom::bytes::complete::tag;
use nom::bytes::complete::take_while;
use nom::bytes::complete::take_while1;
use nom::character::complete::digit1;
use nom::character::complete::one_of;
use nom::combinator::opt;
use nom::combinator::recognize;
use nom::sequence::pair;
use nom::sequence::preceded;
use nom::IResult;
use nom::Parser;

use crate::SqlError;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Word,
    Identifier,
    String,
    EscapedString,
    NationalString,
    Hex,
    Number,
    Parameter,
    Symbol,
    Trivia,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Token<'a> {
    pub kind: Kind,
    pub text: &'a str,
    pub span: SourceSpan,
}

/// Original source and its significant tokens. Nested queries borrow a range
/// of these tokens, so diagnostics remain relative to the submitted statement.
pub(super) fn grammar_tokens(sql: &str) -> exn::Result<Vec<Token<'_>>, SqlError> {
    let mut tokens = lex(sql)?;
    tokens.retain(|t| t.kind != Kind::Trivia);
    Ok(tokens)
}

impl Token<'_> {
    pub(super) fn word(self, word: &str) -> bool {
        self.kind == Kind::Word && self.text.eq_ignore_ascii_case(word)
    }

    fn is_identifier(self) -> bool {
        matches!(self.kind, Kind::Word | Kind::Identifier)
    }

    // Storage and CALL options accept quoted SQL literals, including E and N forms.
    // Dollar-quoted text belongs to query expressions.
    fn is_option_string(self) -> bool {
        matches!(self.kind, Kind::EscapedString | Kind::NationalString)
            || (self.kind == Kind::String && self.text.starts_with('\''))
    }

    pub(super) fn value(self) -> String {
        if self.kind == Kind::NationalString {
            return self.text[2..self.text.len() - 1].replace("''", "'");
        }
        if self.kind == Kind::EscapedString {
            let mut value = String::new();
            escape_literal(self.text, |c| value.push(c)).expect("validated escape literal");
            return value;
        }
        if self.kind == Kind::Identifier || self.kind == Kind::String {
            if self.text.starts_with('$') {
                let width = self.text[1..].find('$').expect("lexed dollar delimiter") + 2;
                return self.text[width..self.text.len() - width].to_owned();
            }
            let quote = &self.text[..1];
            return self.text[1..self.text.len() - 1].replace(&quote.repeat(2), quote);
        }
        self.text.to_owned()
    }
}

impl std::fmt::Display for Token<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.text)
    }
}

fn word_start(c: char) -> bool {
    c.is_alphabetic() || c == '_'
}
fn word_continue(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '_' | '$')
}

fn number(input: &str) -> IResult<&str, &str> {
    recognize(pair(
        alt((
            recognize(pair(digit1, opt(pair(tag("."), opt(digit1))))),
            recognize(preceded(tag("."), digit1)),
        )),
        opt((one_of("eE"), opt(one_of("+-")), digit1)),
    ))
    .parse(input)
}

fn ordinary(input: &str) -> IResult<&str, Kind> {
    alt((
        take_while1(char::is_whitespace).map(|_: &str| Kind::Trivia),
        recognize(pair(take_while1(word_start), take_while(word_continue))).map(|_| Kind::Word),
        number.map(|_| Kind::Number),
        alt((
            tag("!~*"),
            tag("~*"),
            tag("->>"),
            tag("#>>"),
            tag("<=>"),
            tag("::"),
            tag(":="),
            tag("=>"),
            tag("<="),
            tag(">="),
            tag("<>"),
            tag("!="),
            tag("||"),
            tag("<<"),
            tag(">>"),
            tag("->"),
            tag("#>"),
            tag("!~"),
            tag("//"),
        ))
        .map(|_| Kind::Symbol),
        nom::character::complete::anychar.map(|_| Kind::Symbol),
    ))
    .parse(input)
}

/// Returns the byte length of an E-prefixed string and emits decoded scalars.
/// Scanning and materialization share the same escape rules.
fn escape_literal(input: &str, mut emit: impl FnMut(char)) -> Option<usize> {
    let mut chars = input.get(2..)?.char_indices().peekable();
    while let Some((pos, c)) = chars.next() {
        if c == '\'' {
            if chars.next_if(|&(_, c)| c == '\'').is_some() {
                emit('\'');
                continue;
            }
            return Some(2 + pos + 1);
        }
        if c != '\\' {
            emit(c);
            continue;
        }
        let (_, esc) = chars.next()?;
        let decoded = match esc {
            'n' => '\n',
            'r' => '\r',
            't' => '\t',
            'b' => '\x08',
            'f' => '\x0c',
            'u' | 'U' => {
                let mut n = 0u32;
                for _ in 0..if esc == 'u' { 4 } else { 8 } {
                    n = n.checked_mul(16)? + chars.next()?.1.to_digit(16)?;
                }
                char::from_u32(n)?
            }
            'x' | '0'..='7' => {
                let (radix, limit, mut n) = if esc == 'x' {
                    (16, 2, None)
                } else {
                    (8, 2, esc.to_digit(8))
                };
                for _ in 0..limit {
                    let Some((_, digit)) = chars.next_if(|&(_, c)| c.is_digit(radix)) else {
                        break;
                    };
                    n = Some(n.unwrap_or(0) * radix + digit.to_digit(radix)?);
                }
                // Three octal digits reach 0o777, beyond one byte.
                let byte = u8::try_from(n.unwrap_or(u32::from('x'))).ok()?;
                if !byte.is_ascii() {
                    return None;
                }
                char::from(byte)
            }
            other => other,
        };
        if decoded == '\0' {
            return None;
        }
        emit(decoded);
    }
    None
}

fn quoted(input: &str, quote: char) -> Option<usize> {
    let mut i = quote.len_utf8();
    loop {
        i += input.get(i..)?.find(quote)? + quote.len_utf8();
        if !input[i..].starts_with(quote) {
            return Some(i);
        }
        i += quote.len_utf8();
    }
}

fn block_comment(input: &str) -> Option<usize> {
    let mut depth = 1;
    let mut pos = 2;
    let bytes = input.as_bytes();
    while pos + 1 < bytes.len() {
        match &bytes[pos..pos + 2] {
            b"/*" => {
                depth += 1;
                pos += 2;
            }
            b"*/" => {
                depth -= 1;
                pos += 2;
                if depth == 0 {
                    return Some(pos);
                }
            }
            _ => pos += 1,
        }
    }
    None
}

pub(super) fn lex(sql: &str) -> exn::Result<Vec<Token<'_>>, SqlError> {
    let mut result = Vec::new();
    let mut start = 0;
    while start < sql.len() {
        let input = &sql[start..];
        let fail = |msg| {
            SqlError::invalid_sql(msg).at(
                sql,
                SourceSpan {
                    start,
                    end: sql.len(),
                },
            )
        };
        let (length, kind) = if input.starts_with("--") {
            (
                input.find(['\r', '\n']).unwrap_or(input.len()),
                Kind::Trivia,
            )
        } else if input.starts_with("/*") {
            (
                block_comment(input).ok_or_else(|| fail("Unterminated block comment"))?,
                Kind::Trivia,
            )
        } else if input.starts_with("0x") || input.starts_with("0X") {
            let length = 2 + input[2..]
                .bytes()
                .take_while(|b| b.is_ascii_hexdigit())
                .count();
            if length == 2 {
                return Err(fail("Expected hexadecimal digits").into());
            }
            (length, Kind::Hex)
        } else if input.starts_with("N'") || input.starts_with("n'") {
            let n =
                quoted(&input[1..], '\'').ok_or_else(|| fail("Unterminated national string"))?;
            (1 + n, Kind::NationalString)
        } else if input.starts_with("E'") || input.starts_with("e'") {
            (
                escape_literal(input, |_| {})
                    .ok_or_else(|| fail("Invalid or unterminated escape string"))?,
                Kind::EscapedString,
            )
        } else if let Some(quote) = input
            .chars()
            .next()
            .filter(|q| matches!(q, '\'' | '"' | '`'))
        {
            (
                quoted(input, quote).ok_or_else(|| fail("Unterminated quoted token"))?,
                if quote == '\'' {
                    Kind::String
                } else {
                    Kind::Identifier
                },
            )
        } else if let Some(rest) = input.strip_prefix('$') {
            let name = rest
                .char_indices()
                .find(|(_, c)| !c.is_alphanumeric() && *c != '_')
                .map_or(rest.len(), |(i, _)| i);
            if rest[name..].starts_with('$')
                && (name == 0 || rest.chars().next().is_some_and(word_start))
            {
                let delimiter = &input[..name + 2];
                let content = &input[delimiter.len()..];
                (
                    delimiter.len() * 2
                        + content
                            .find(delimiter)
                            .ok_or_else(|| fail("Unterminated dollar-quoted string"))?,
                    Kind::String,
                )
            } else {
                (
                    name + 1,
                    if name == 0 {
                        Kind::Symbol
                    } else {
                        Kind::Parameter
                    },
                )
            }
        } else {
            let (remaining, kind) = ordinary(input).map_err(|_| fail("Invalid SQL token"))?;
            (input.len() - remaining.len(), kind)
        };
        let end = start + length;
        // `1_000`, `0b1` or `2day` would otherwise read as a number and an alias.
        if matches!(kind, Kind::Number | Kind::Hex) && sql[end..].starts_with(word_continue) {
            let glued = sql[end..]
                .find(|c| !word_continue(c))
                .unwrap_or(sql.len() - end);
            let span = SourceSpan {
                start,
                end: end + glued,
            };
            return Err(SqlError::invalid_sql("Invalid numeric literal")
                .at(sql, span)
                .into());
        }
        result.push(Token {
            kind,
            text: &sql[start..end],
            span: SourceSpan { start, end },
        });
        start = end;
    }
    Ok(result)
}
