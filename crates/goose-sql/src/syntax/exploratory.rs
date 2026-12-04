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

use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprWithAlias;
use crate::syntax::ast::Query;
use crate::syntax::ast::SelectItem;
use crate::syntax::ast::{self};
use crate::syntax::Kind;
use crate::syntax::Token;
use crate::SqlError;
fn word(token: Option<&Token<'_>>, expected: &str) -> bool {
    token.is_some_and(|t| t.word(expected))
}
pub(crate) type ExplainOptions = Option<(bool, bool)>;

#[derive(Debug)]
pub(crate) enum Exploratory {
    Summary(Box<Query>),
    Pivot {
        input: Box<Query>,
        on: Box<SqlExpr>,
        values: Option<Vec<ExprWithAlias>>,
        aggregate: Box<SqlExpr>,
        groups: Option<Vec<SqlExpr>>,
    },
    Unpivot {
        input: Box<Query>,
        columns: Vec<ExprWithAlias>,
        name: ast::Ident,
        value: ast::Ident,
        include_nulls: bool,
    },
}

impl Exploratory {
    pub(crate) fn input(&self) -> &Query {
        match self {
            Self::Summary(query)
            | Self::Pivot { input: query, .. }
            | Self::Unpivot { input: query, .. } => query,
        }
    }
}

fn top_level(tokens: &[Token<'_>], keyword: &str) -> Option<usize> {
    top_level_where(tokens, |i| word(tokens.get(i), keyword))
}

fn top_level_where(tokens: &[Token<'_>], predicate: impl Fn(usize) -> bool) -> Option<usize> {
    let mut depth = 0usize;
    for (i, token) in tokens.iter().enumerate() {
        if depth == 0 && predicate(i) {
            return Some(i);
        }
        match token.text {
            "(" | "[" => depth += 1,
            ")" | "]" => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    None
}

fn read_expressions(sql: &str, tokens: &[Token<'_>]) -> exn::Result<Vec<ExprWithAlias>, SqlError> {
    let items = crate::syntax::parser::projection_list(sql, tokens)?;
    items
        .into_iter()
        .map(|item| match item {
            SelectItem::UnnamedExpr(expr) => Ok(ExprWithAlias { expr, alias: None }),
            SelectItem::ExprWithAlias { expr, alias } => Ok(ExprWithAlias {
                expr,
                alias: Some(alias),
            }),
            _ => Err(SqlError::invalid_sql("Expected an expression").into()),
        })
        .collect()
}

fn read_expression(sql: &str, tokens: &[Token<'_>]) -> exn::Result<SqlExpr, SqlError> {
    let mut expressions = read_expressions(sql, tokens)?;
    if expressions.len() != 1 || expressions[0].alias.is_some() {
        exn::bail!(SqlError::invalid_sql("Expected one expression"));
    }
    Ok(expressions.pop().expect("one expression").expr)
}

pub(crate) type ParsedExploratory = (Exploratory, ExplainOptions, Option<Box<Query>>);

pub(crate) fn parse_exploratory(
    input: &crate::syntax::SqlInput<'_>,
) -> exn::Result<Option<ParsedExploratory>, SqlError> {
    let sql = input.sql;
    let syntax = &input.tokens;
    let mut start = 0;
    let mut explain = None;
    if word(syntax.first(), "EXPLAIN") {
        start = 1;
        let mut analyze = false;
        let mut verbose = false;
        loop {
            if word(syntax.get(start), "ANALYZE") {
                analyze = true;
            } else if word(syntax.get(start), "VERBOSE") {
                verbose = true;
            } else {
                break;
            }
            start += 1;
        }
        explain = Some((verbose, analyze));
    }
    let prefix_start = start;
    if word(syntax.get(start), "WITH") {
        // Locate the outer body without parsing CTE expressions in a different dialect.
        let body = &syntax[start + 1..];
        let Some(index) = top_level_where(body, |i| {
            i > 0
                && body[i - 1].text == ")"
                && body[i].text != ","
                && [
                    "SELECT",
                    "VALUES",
                    "WITH",
                    "TABLE",
                    "PIVOT",
                    "UNPIVOT",
                    "SUMMARIZE",
                ]
                .iter()
                .any(|kw| word(body.get(i), kw))
        }) else {
            return Ok(None);
        };
        start += 1 + index;
    }
    let prefix = &syntax[prefix_start..start];
    let keyword = syntax.get(start);
    if !["SUMMARIZE", "PIVOT", "UNPIVOT"]
        .iter()
        .any(|kw| word(keyword, kw))
    {
        return Ok(None);
    }
    let rest = &syntax[start + 1..];
    let rest = if rest.last().is_some_and(|t| t.text == ";") {
        &rest[..rest.len() - 1]
    } else {
        rest
    };
    if rest.is_empty() || rest.iter().any(|t| t.text == ";") {
        exn::bail!(SqlError::invalid_sql(
            "Expected a single exploratory statement"
        ));
    }
    let summary_query = word(keyword, "SUMMARIZE")
        && ["SELECT", "WITH", "VALUES"]
            .iter()
            .any(|kw| word(rest.first(), kw));
    // A full query owns its ORDER/LIMIT. In prefix relation syntax, a clause
    // can begin only after an operand, not where a column name is expected.
    let tail_start = if word(keyword, "PIVOT") {
        top_level(rest, "USING")
            .unwrap_or(rest.len())
            .saturating_add(1)
    } else if word(keyword, "UNPIVOT") {
        top_level(rest, "INTO").map_or_else(|| top_level(rest, "ON").unwrap_or(0) + 1, |i| i + 4)
    } else {
        0
    };
    let tail_at = top_level_where(rest, |i| {
        if summary_query || i <= tail_start {
            return false;
        }
        let operand_before = !matches!(rest[i - 1].text, "," | ".")
            && !["BY", "AS", "ON", "USING"]
                .iter()
                .any(|kw| word(rest.get(i - 1), kw));
        operand_before
            && ((word(rest.get(i), "ORDER") && word(rest.get(i + 1), "BY"))
                || ((word(rest.get(i), "LIMIT") || word(rest.get(i), "OFFSET"))
                    && rest.get(i + 1).is_some_and(|t| t.kind == Kind::Number)))
    });
    let (rest, tail) = match tail_at {
        Some(at) => (
            &rest[..at],
            Some(crate::syntax::parser::query_fragment(
                sql,
                &[],
                "SELECT 1",
                &rest[at..],
                "",
            )?),
        ),
        None => (rest, None),
    };
    if word(keyword, "SUMMARIZE") {
        let query = if ["SELECT", "WITH", "VALUES"]
            .iter()
            .any(|kw| word(rest.first(), kw))
        {
            if !prefix.is_empty() && word(rest.first(), "WITH") {
                crate::syntax::parser::query_fragment(
                    sql,
                    prefix,
                    "SELECT * FROM (",
                    rest,
                    ") AS summary_input",
                )?
            } else {
                crate::syntax::parser::query_fragment(sql, prefix, "", rest, "")?
            }
        } else {
            crate::syntax::parser::query_fragment(sql, prefix, "SELECT * FROM", rest, "")?
        };
        return Ok(Some((Exploratory::Summary(query), explain, tail)));
    }
    let on = top_level(rest, "ON")
        .ok_or_else(|| SqlError::invalid_sql("Expected ON after the input relation"))?;
    let input =
        crate::syntax::parser::query_fragment(sql, prefix, "SELECT * FROM", &rest[..on], "")?;
    let column_syntax = &rest[on + 1..];
    if word(keyword, "PIVOT") {
        let using = top_level(column_syntax, "USING")
            .ok_or_else(|| SqlError::invalid_sql("PIVOT requires USING"))?;
        let mut on = &column_syntax[..using];
        let mut values = None;
        if let Some(at) = top_level(on, "IN") {
            let [open, list @ .., close] = &on[at + 1..] else {
                exn::bail!(SqlError::invalid_sql(
                    "PIVOT IN requires a parenthesized list"
                ));
            };
            if open.text != "(" || close.text != ")" {
                exn::bail!(SqlError::invalid_sql(
                    "PIVOT IN requires a parenthesized list"
                ));
            }
            if !(list.len() == 1 && word(list.first(), "ANY")) {
                values = Some(read_expressions(sql, list)?);
            }
            on = &on[..at];
        }
        let on = read_expression(sql, on)?;
        let mut agg = &column_syntax[using + 1..];
        let group_by = top_level_where(agg, |i| {
            word(agg.get(i), "GROUP") && word(agg.get(i + 1), "BY")
        });
        let groups = if let Some(at) = group_by {
            let groups = read_expressions(sql, &agg[at + 2..])?
                .into_iter()
                .map(|e| e.expr)
                .collect();
            agg = &agg[..at];
            Some(groups)
        } else {
            None
        };
        let aggregate = read_expression(sql, agg)?;
        Ok(Some((
            Exploratory::Pivot {
                input,
                on: Box::new(on),
                values,
                aggregate: Box::new(aggregate),
                groups,
            },
            explain,
            tail,
        )))
    } else {
        let into = top_level(column_syntax, "INTO");
        let (mut names, mut include_nulls) =
            ((ast::Ident::new("name"), ast::Ident::new("value")), false);
        let mut columns = column_syntax;
        if let Some(into) = into {
            let opts = &column_syntax[into + 1..];
            if !word(opts.first(), "NAME") || !word(opts.get(2), "VALUE") {
                exn::bail!(SqlError::invalid_sql(
                    "Expected INTO NAME <column> VALUE <column>"
                ));
            }
            let ident = |token: Option<&Token<'_>>| {
                let t = token
                    .filter(|t| matches!(t.kind, Kind::Identifier | Kind::Word))
                    .ok_or_else(|| SqlError::invalid_sql("Invalid UNPIVOT output names"))?;
                Ok::<_, exn::Exn<SqlError>>(ast::Ident {
                    value: t.value(),
                    quote_style: (t.kind == Kind::Identifier)
                        .then(|| t.text.chars().next().unwrap()),
                    span: Some(t.span),
                })
            };
            names = (ident(opts.get(1))?, ident(opts.get(3))?);
            include_nulls = null_clause(&opts[4..])?;
            columns = &column_syntax[..into];
        }
        if columns.len() >= 2 && word(columns.last(), "NULLS") {
            include_nulls = null_clause(&columns[columns.len() - 2..])?;
            columns = &columns[..columns.len() - 2];
        }
        let columns = read_expressions(sql, columns)?;
        Ok(Some((
            Exploratory::Unpivot {
                input,
                columns,
                name: names.0,
                value: names.1,
                include_nulls,
            },
            explain,
            tail,
        )))
    }
}

fn null_clause(tokens: &[Token<'_>]) -> exn::Result<bool, SqlError> {
    if tokens.is_empty() {
        return Ok(false);
    }
    if tokens.len() == 2 && word(tokens.get(1), "NULLS") {
        if word(tokens.first(), "INCLUDE") {
            return Ok(true);
        }
        if word(tokens.first(), "EXCLUDE") {
            return Ok(false);
        }
    }
    Err(SqlError::invalid_sql("Expected INCLUDE NULLS or EXCLUDE NULLS").into())
}
