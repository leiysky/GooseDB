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

mod input;
mod pratt;
use pratt::Precedence;
mod expression;
mod query;
mod statement;

type SqlResult<T> = exn::Result<T, SqlError>;
type Result<T> = std::result::Result<T, SyntaxError>;

// Bound recursive syntax (subqueries, parentheses and prefix operators). Flat
// lists and left-associative operators are consumed in loops.
const MAX_NESTING: usize = 128;

#[cfg(test)]
pub(crate) fn parse(sql: &str) -> SqlResult<Statement> {
    super::statement::parse(sql)
}

pub(crate) fn parse_range(
    input: &super::SqlInput<'_>,
    range: std::ops::Range<usize>,
) -> SqlResult<Statement> {
    statement_body(input.sql, input.range(range.clone()), range.end)
}

pub(super) fn statement_body<'a>(
    sql: &'a str,
    tokens: &[Token<'a>],
    end: usize,
) -> SqlResult<Statement> {
    complete(sql, tokens, end, statement::statement)
}

pub(super) fn expression<'a>(sql: &'a str, tokens: &[Token<'a>]) -> SqlResult<Expr> {
    let end = tokens.last().map_or(sql.len(), |t| t.span.end);
    complete(sql, tokens, end, production(Grammar::expr))
}

pub(crate) fn projection_list<'a>(
    sql: &'a str,
    tokens: &[Token<'a>],
) -> SqlResult<Vec<SelectItem>> {
    let end = tokens.last().map_or(sql.len(), |t| t.span.end);
    complete(sql, tokens, end, production(|p| p.list(Grammar::item)))
}

pub(crate) fn exploratory_input<'a>(
    sql: &'a str,
    prefix: &[Token<'a>],
    body: &[Token<'a>],
    full_query: bool,
) -> SqlResult<Box<Query>> {
    let end = body.last().map_or(sql.len(), |t| t.span.end);
    let grammar = if full_query {
        query::query
    } else {
        query::relation_query
    };
    let mut input = complete(sql, body, end, grammar)?;
    if let Some(last) = prefix.last() {
        let with = complete(sql, prefix, last.span.end, query::with_clause)?;
        // An inner WITH has its own name scope and may shadow an outer CTE.
        if input.with.is_some() {
            input = Query {
                with: None,
                body: Box::new(SetExpr::Query(Box::new(input))),
                modifiers: QueryModifiers::default(),
            };
        }
        input.with = Some(with);
    }
    Ok(Box::new(input))
}

pub(crate) fn query_modifiers<'a>(sql: &'a str, tokens: &[Token<'a>]) -> SqlResult<QueryModifiers> {
    complete(
        sql,
        tokens,
        tokens.last().map_or(sql.len(), |t| t.span.end),
        query::modifiers,
    )
}

pub(crate) fn column_definitions(
    input: &super::SqlInput<'_>,
    range: std::ops::Range<usize>,
    omitted: &[SourceSpan],
) -> SqlResult<Vec<ColumnDef>> {
    let mut tokens = input.range(range.clone()).to_vec();
    let mut omitted = omitted.iter().peekable();
    tokens.retain(|token| {
        while omitted
            .peek()
            .is_some_and(|span| span.end <= token.span.start)
        {
            omitted.next();
        }
        omitted
            .peek()
            .is_none_or(|span| token.span.start < span.start)
    });
    complete(
        input.sql,
        &tokens,
        range.end,
        production(|p| {
            p.list(|p| {
                let name = p.ident()?;
                let data_type = p.ty()?;
                let mut nullable = true;
                loop {
                    if p.eat("NOT") {
                        p.expect("NULL")?;
                        nullable = false;
                    } else if p.eat("NULL") {
                        nullable = true;
                    } else {
                        break;
                    }
                }
                Ok(ColumnDef {
                    name,
                    data_type,
                    nullable,
                })
            })
        }),
    )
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
        let Some(token) = self
            .peek()
            .filter(|t| matches!(t.kind, Kind::Word | Kind::Identifier))
        else {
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
mod tests {
    use super::*;

    #[test]
    fn parses_nested_queries_and_quoted_unicode_names() {
        let sql = r#"WITH t AS (SELECT 2 AS "列") SELECT sum("列") OVER () FROM t"#;
        let statement = parse(sql).unwrap();
        let Statement::Query(query) = statement else {
            panic!("expected query")
        };
        assert!(query.with.is_some());
    }

    #[test]
    fn explain_copy_keeps_projection_precedence_and_original_spans() {
        use std::fmt::Write;

        fn tree(out: &mut String, sql: &str, expr: &Expr, depth: usize) {
            let span = expr.span.unwrap();
            let text = &sql[span.start..span.end];
            let indent = "  ".repeat(depth);
            match &expr.kind {
                ExprKind::BinaryOp { left, op, right } => {
                    writeln!(out, "{indent}{op:?} [{}..{}]", span.start, span.end).unwrap();
                    tree(out, sql, left, depth + 1);
                    tree(out, sql, right, depth + 1);
                }
                _ => writeln!(out, "{indent}{text} [{}..{}]", span.start, span.end).unwrap(),
            }
        }

        let sql = r#"EXPLAIN VERBOSE COPY (SELECT "列" + 2 * 3 = 9 OR FALSE) TO 'out.parquet'"#;
        let Statement::Explain { options, statement } = parse(sql).unwrap() else {
            panic!("expected EXPLAIN")
        };
        let Statement::Copy(copy) = *statement else {
            panic!("expected COPY")
        };
        let super::super::ddl::CopySource::Query(query) = copy.source else {
            panic!("expected COPY query")
        };
        let SetExpr::Select(select) = *query.body else {
            panic!("expected SELECT")
        };
        let [SelectItem::UnnamedExpr(expr)] = select.projection.as_slice() else {
            panic!("expected projection")
        };
        let mut out = format!(
            "EXPLAIN analyze={} verbose={}\n  COPY TO {}\n    SELECT\n",
            options.analyze, options.verbose, copy.target_path
        );
        tree(&mut out, sql, expr, 3);
        insta::assert_snapshot!("explain_copy_precedence", out);
    }

    #[test]
    fn syntax_errors_point_into_the_original_statement() {
        use std::fmt::Write;
        let mut out = String::new();
        for sql in [
            "WITH t AS (SELECT '大阪' +\n  ) SELECT * FROM t",
            "COPY (SELECT 'é' +\n ) TO 'result.parquet'",
            "SUMMARIZE (SELECT 'é' AS x) AS t ORDER BY 1 +",
        ] {
            let error = parse(sql).unwrap_err();
            let span = error.span.expect("positioned syntax error");
            writeln!(
                out,
                "{sql}\n{}\nbytes {}..{} {:?}\n",
                *error,
                span.start,
                span.end,
                &sql[span.start..span.end]
            )
            .unwrap();
        }
        insta::assert_snapshot!("nested_errors", out);
    }

    #[test]
    fn escape_literals_preserve_parameters_and_statement_boundaries() {
        let script = r"SELECT E'it\'s ?; 中', E'line\nnext'; SELECT ?";
        let statements = crate::split_sql_statements(script);
        assert_eq!(statements.len(), 2);
        let Statement::Query(query) = parse(&statements[0]).unwrap() else {
            panic!()
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!()
        };
        let values = select
            .projection
            .iter()
            .map(|item| match item {
                SelectItem::UnnamedExpr(Expr {
                    kind: ExprKind::Value(v),
                    ..
                }) => v.clone().into_string().unwrap(),
                _ => panic!(),
            })
            .collect::<Vec<_>>();
        assert_eq!(values, ["it's ?; 中", "line\nnext"]);
        assert_eq!(crate::max_positional_parameter(&statements[0]).unwrap(), 0);
    }

    #[test]
    fn reports_byte_ranges_on_multiline_input() {
        let sql = "SELECT '城市',\n  )";
        let error = parse(sql).unwrap_err();
        let span = error.span.unwrap();
        assert_eq!(&sql[span.start..span.end], ")");
        assert_eq!(span.line_column(sql), Some((2, 3)));
    }
}
