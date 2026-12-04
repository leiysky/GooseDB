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

use nom::error::ContextError;
use nom::error::ErrorKind;
use nom::error::ParseError;
use nom::Err;
use nom::Input;
use nom::Needed;
use nom::Parser;

use super::Result;
use super::SourceSpan;
use super::SqlError;
use super::SqlResult;
use super::Token;

/// A copy is a checkpoint on the same borrowed token stream. Each production
/// returns its remaining input, including when parsing a subrange of a script.
#[derive(Clone, Copy, Debug)]
pub(super) struct Grammar<'a> {
    pub(super) tokens: &'a [Token<'a>],
    pub(super) pos: usize,
    pub(super) depth: usize,
    end: usize,
}

pub(super) type Parsed<'a, T> = nom::IResult<Grammar<'a>, T, SyntaxError>;

impl<'a> Input for Grammar<'a> {
    type Item = Token<'a>;
    type Iter = std::iter::Copied<std::slice::Iter<'a, Token<'a>>>;
    type IterIndices = std::iter::Enumerate<Self::Iter>;

    fn input_len(&self) -> usize {
        self.tokens.len() - self.pos
    }
    fn take(&self, count: usize) -> Self {
        let end = self
            .tokens
            .get(self.pos + count)
            .map_or(self.end, |t| t.span.start);
        Self {
            tokens: &self.tokens[..self.pos + count],
            end,
            ..*self
        }
    }
    fn take_from(&self, count: usize) -> Self {
        Self {
            pos: self.pos + count,
            ..*self
        }
    }
    fn take_split(&self, count: usize) -> (Self, Self) {
        (self.take_from(count), self.take(count))
    }
    fn position<P: Fn(Self::Item) -> bool>(&self, predicate: P) -> Option<usize> {
        self.iter_elements().position(predicate)
    }
    fn iter_elements(&self) -> Self::Iter {
        self.tokens[self.pos..].iter().copied()
    }
    fn iter_indices(&self) -> Self::IterIndices {
        self.iter_elements().enumerate()
    }
    fn slice_index(&self, count: usize) -> std::result::Result<usize, Needed> {
        if count <= self.input_len() {
            Ok(count)
        } else {
            Err(Needed::new(count - self.input_len()))
        }
    }
}

#[derive(Debug)]
pub(super) struct SyntaxError {
    span: SourceSpan,
    expected: Vec<&'static str>,
    message: Option<String>,
    context: Vec<&'static str>,
}

impl SyntaxError {
    fn new(i: Grammar<'_>) -> Self {
        Self {
            span: i.peek().map_or(
                SourceSpan {
                    start: i.end,
                    end: i.end,
                },
                |t| t.span,
            ),
            expected: vec![],
            message: None,
            context: vec![],
        }
    }
    pub(super) fn message(i: Grammar<'_>, message: String) -> Self {
        Self {
            message: Some(message),
            ..Self::new(i)
        }
    }
    fn into_sql(self, sql: &str) -> SqlError {
        let mut detail = self.message.unwrap_or_else(|| {
            if self.expected.is_empty() {
                "Unexpected token".to_owned()
            } else {
                format!("Expected {}", self.expected.join(" or "))
            }
        });
        if !self.context.is_empty() {
            detail.push_str(&format!(" while parsing {}", self.context.join(" in ")));
        }
        SqlError::invalid_sql(format!("SQL parse error: {detail}")).at(sql, self.span)
    }
}

impl ParseError<Grammar<'_>> for SyntaxError {
    fn from_error_kind(i: Grammar<'_>, _: ErrorKind) -> Self {
        Self::new(i)
    }
    fn append(_: Grammar<'_>, _: ErrorKind, other: Self) -> Self {
        other
    }
    fn or(mut self, other: Self) -> Self {
        match self.span.start.cmp(&other.span.start) {
            std::cmp::Ordering::Less => other,
            std::cmp::Ordering::Greater => self,
            std::cmp::Ordering::Equal => {
                for token in other.expected {
                    if !self.expected.contains(&token) {
                        self.expected.push(token);
                    }
                }
                self.message = self.message.or(other.message);
                self
            }
        }
    }
}

impl ContextError<Grammar<'_>> for SyntaxError {
    fn add_context(_: Grammar<'_>, ctx: &'static str, mut error: Self) -> Self {
        error.context.push(ctx);
        error
    }
}

pub(super) fn match_text<'a>(word: &'static str) -> impl Fn(Grammar<'a>) -> Parsed<'a, Token<'a>> {
    move |i| match i.peek() {
        Some(t) if i.at(word) => Ok((i.take_from(1), t)),
        _ => Err(Err::Error(SyntaxError {
            expected: vec![word],
            ..SyntaxError::new(i)
        })),
    }
}

pub(super) fn production<'a, T>(
    mut parse: impl FnMut(&mut Grammar<'a>) -> Result<T>,
) -> impl FnMut(Grammar<'a>) -> Parsed<'a, T> {
    move |mut i| {
        let value = parse(&mut i).map_err(Err::Error)?;
        Ok((i, value))
    }
}

impl<'a> Grammar<'a> {
    pub(super) fn accept<T>(
        &mut self,
        mut parser: impl Parser<Self, Output = T, Error = SyntaxError>,
    ) -> Result<T> {
        match parser.parse(*self) {
            Ok((rest, value)) => {
                *self = rest;
                Ok(value)
            }
            Err(Err::Error(e) | Err::Failure(e)) => Err(e),
            Err(Err::Incomplete(_)) => unreachable!("complete SQL input"),
        }
    }
}

pub(super) fn complete<'a, T>(
    sql: &str,
    tokens: &'a [Token<'a>],
    end: usize,
    parser: impl Parser<Grammar<'a>, Output = T, Error = SyntaxError>,
) -> SqlResult<T> {
    let mut i = Grammar {
        tokens,
        pos: 0,
        depth: 0,
        end,
    };
    let value = i.accept(parser).map_err(|e| e.into_sql(sql))?;
    i.finish().map_err(|e| e.into_sql(sql))?;
    Ok(value)
}

pub(super) fn optional_complete<'a, T>(
    sql: &str,
    tokens: &'a [Token<'a>],
    parser: impl Parser<Grammar<'a>, Output = T, Error = SyntaxError>,
) -> SqlResult<Option<T>> {
    let mut i = Grammar {
        tokens,
        pos: 0,
        depth: 0,
        end: sql.len(),
    };
    let value = i
        .accept(nom::combinator::opt(parser))
        .map_err(|e| e.into_sql(sql))?;
    if value.is_some() {
        i.finish().map_err(|e| e.into_sql(sql))?;
    }
    Ok(value)
}

impl Grammar<'_> {
    fn finish(&mut self) -> Result<()> {
        while self.eat(";") {}
        if self.peek().is_some() {
            return Err(self.error("Expected end of statement"));
        }
        Ok(())
    }
}
