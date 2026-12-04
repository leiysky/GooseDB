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

use input::*;
use nom::Parser;
use nom_rule::rule;

use super::Kind;
use super::SourceSpan;
use super::Token;
use crate::syntax::ast::Statement;
use crate::syntax::ast::*;
use crate::SqlError;

mod catalog;
mod exploratory;
mod input;
mod pratt;
mod storage;
use pratt::Precedence;
mod expression;
mod query;
mod statement;

type SqlResult<T> = exn::Result<T, SqlError>;
type Result<T> = std::result::Result<T, SyntaxError>;

// Bound recursive syntax (subqueries, parentheses and prefix operators). Flat
// lists and left-associative operators are consumed in loops.
const MAX_NESTING: usize = 128;

pub(crate) fn parse(sql: &str) -> SqlResult<Statement> {
    let tokens = super::grammar_tokens(sql)?;
    complete(sql, &tokens, sql.len(), statement::statement)
}

pub(crate) fn catalog_command(sql: &str) -> SqlResult<Option<super::catalog::CatalogCommand>> {
    let tokens = super::grammar_tokens(sql)?;
    input::optional_complete(sql, &tokens, catalog::command)
}

impl<'a> Grammar<'a> {
    fn span_from(&self, start: usize) -> SourceSpan {
        SourceSpan {
            start: self.tokens[start].span.start,
            end: self.tokens[self.pos - 1].span.end,
        }
    }
    fn peek(&self) -> Option<Token<'a>> {
        self.tokens.get(self.pos).copied()
    }
    fn at(&self, text: &str) -> bool {
        self.peek().is_some_and(|t| {
            if t.kind == Kind::Word {
                t.word(text)
            } else {
                t.text == text
            }
        })
    }
    fn eat(&mut self, text: &str) -> bool {
        if self.at(text) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn expect(&mut self, text: &str) -> Result<()> {
        if self.eat(text) {
            Ok(())
        } else {
            Err(self.error(&format!("Expected {text}")))
        }
    }
    fn error(&self, message: &str) -> SyntaxError {
        SyntaxError::message(*self, message.to_owned())
    }
    #[stacksafe::stacksafe]
    fn nested<T>(&mut self, parse: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.depth >= MAX_NESTING {
            return Err(self.error("SQL nesting limit exceeded"));
        }
        self.depth += 1;
        let result = parse(self);
        self.depth -= 1;
        result
    }
    fn list<T>(&mut self, mut item: impl FnMut(&mut Self) -> Result<T>) -> Result<Vec<T>> {
        let mut items = vec![item(self)?];
        while self.eat(",") {
            if self.at(")") || self.at("]") {
                break;
            }
            items.push(item(self)?);
        }
        Ok(items)
    }
    fn ident(&mut self) -> Result<Ident> {
        let Some(token) = self.peek().filter(|t| t.is_identifier()) else {
            return Err(self.error("Expected identifier"));
        };
        let span = Some(token.span);
        self.pos += 1;
        Ok(Ident {
            value: token.value(),
            quote_style: (token.kind == Kind::Identifier)
                .then(|| token.text.chars().next().unwrap()),
            span,
        })
    }
    fn name(&mut self) -> Result<Vec<Ident>> {
        let mut names = vec![self.ident()?];
        while self.at(".")
            && self
                .tokens
                .get(self.pos + 1)
                .is_some_and(|t| matches!(t.kind, Kind::Word | Kind::Identifier))
        {
            self.pos += 1;
            names.push(self.ident()?);
        }
        Ok(names)
    }
    fn query_start(&self) -> bool {
        self.at("SELECT") || self.at("WITH") || self.at("VALUES") || self.at("FROM")
    }
}

#[cfg(test)]
mod tests;
