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

//! Decoded tokens for command options. The query parser borrows the same
//! lexemes directly; commands need decoded names and literal values.
use std::fmt;

use super::Kind;
use super::SourceSpan;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Word {
    pub value: String,
    pub quote_style: Option<char>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Token {
    Word(Word),
    String(String),
    Number(String),
    LParen,
    RParen,
    LBracket,
    RBracket,
    Comma,
    Period,
    SemiColon,
    Eq,
    RArrow,
    Plus,
    Minus,
    Raw(String),
}

#[derive(Debug)]
pub(crate) struct TokenWithSpan {
    pub token: Token,
    pub span: SourceSpan,
}

pub(crate) fn spanned(tokens: &[super::Token<'_>]) -> Vec<TokenWithSpan> {
    tokens
        .iter()
        .copied()
        .map(|t| {
            let token = match t.kind {
                Kind::Identifier | Kind::Word => Token::Word(Word {
                    value: t.value(),
                    quote_style: (t.kind == Kind::Identifier).then(|| t.text.as_bytes()[0] as char),
                }),
                Kind::String if t.text.starts_with('\'') => Token::String(t.value()),
                Kind::EscapedString | Kind::NationalString => Token::String(t.value()),
                Kind::Number => Token::Number(t.value()),
                _ => match t.text {
                    "(" => Token::LParen,
                    ")" => Token::RParen,
                    "[" => Token::LBracket,
                    "]" => Token::RBracket,
                    "." => Token::Period,
                    "," => Token::Comma,
                    ";" => Token::SemiColon,
                    "=" => Token::Eq,
                    "=>" => Token::RArrow,
                    "+" => Token::Plus,
                    "-" => Token::Minus,
                    raw => Token::Raw(raw.to_owned()),
                },
            };
            TokenWithSpan {
                token,
                span: t.span,
            }
        })
        .collect()
}

impl fmt::Display for Word {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.quote_style {
            Some(q) => write!(
                f,
                "{q}{}{q}",
                self.value.replace(q, &q.to_string().repeat(2))
            ),
            None => f.write_str(&self.value),
        }
    }
}

impl fmt::Display for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Word(word) => return word.fmt(f),
            Self::Raw(value) | Self::Number(value) => value,
            Self::String(value) => return write!(f, "'{}'", value.replace('\'', "''")),
            Self::LParen => "(",
            Self::RParen => ")",
            Self::LBracket => "[",
            Self::RBracket => "]",
            Self::Comma => ",",
            Self::Period => ".",
            Self::SemiColon => ";",
            Self::Eq => "=",
            Self::RArrow => "=>",
            Self::Plus => "+",
            Self::Minus => "-",
        })
    }
}
