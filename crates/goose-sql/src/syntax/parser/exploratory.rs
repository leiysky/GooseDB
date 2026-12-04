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

use super::query::with_clause;
use super::*;
use crate::syntax::exploratory::Exploratory;

pub(super) fn starts(i: Grammar<'_>) -> bool {
    i.at("PIVOT") || i.at("UNPIVOT") || i.at("SUMMARIZE")
}

pub(super) fn statement(i: Grammar<'_>) -> Parsed<'_, Statement> {
    // WITH belongs to the statement. Consume its CTEs once, then dispatch on
    // the next token so a JOIN or a nested query can use its own clause names.
    production(|p| {
        p.nested(|p| {
            let with = p.accept(rule! { #with_clause? })?;
            if !starts(*p) {
                let body = p.accept(query::query_body)?;
                return Ok(Statement::Query(Box::new(query::with_scope(with, body))));
            }
            let operation = if p.eat("SUMMARIZE") {
                let input = if p.query_start() {
                    p.accept(query::query)?
                } else {
                    p.accept(query::relation_query)?
                };
                Exploratory::Summary(Box::new(query::with_scope(with, input)))
            } else {
                let pivot = p.eat("PIVOT");
                if !pivot {
                    p.expect("UNPIVOT")?;
                }
                let mut input = p.accept(query::relation_query)?;
                input.modifiers = p.accept(query::modifiers)?;
                let input = Box::new(query::with_scope(with, input));
                p.expect("ON")?;
                if pivot {
                    p.pivot_operation(input)?
                } else {
                    p.unpivot_operation(input)?
                }
            };
            let start = p.pos;
            let tail = p.accept(query::modifiers)?;
            Ok(Statement::Exploratory(Box::new((
                operation,
                (p.pos != start).then_some(tail),
            ))))
        })
    })
    .parse(i)
}

fn expressions_with_alias(i: Grammar<'_>) -> Parsed<'_, Vec<ExprWithAlias>> {
    production(|p| {
        p.list(|p| match p.item()? {
            SelectItem::UnnamedExpr(expr) => Ok(ExprWithAlias { expr, alias: None }),
            SelectItem::ExprWithAlias { expr, alias } => Ok(ExprWithAlias {
                expr,
                alias: Some(alias),
            }),
            _ => Err(p.error("Expected an expression")),
        })
    })(i)
}

impl Grammar<'_> {
    fn pivot_operation(&mut self, input: Box<Query>) -> Result<Exploratory> {
        let on = self.pivot_key()?;
        let any = rule! { "ANY" ~ &")" }.map(|_| None);
        let list = expressions_with_alias.map(Some);
        let values = rule! { "IN" ~ ^"(" ~ ^(#any | #list) ~ ^")" }.map(|(_, _, v, _)| v);
        let groups = rule! { "GROUP" ~ ^"BY" ~ ^#expressions_with_alias }
            .map(|(_, _, items)| items.into_iter().map(|item| item.expr).collect());
        let aggregate = production(Grammar::expr);
        let (values, _, aggregate, groups) =
            self.accept(rule! { #values? ~ ^"USING" ~ ^#aggregate ~ #groups? })?;
        Ok(Exploratory::Pivot {
            input,
            on: Box::new(on),
            values: values.flatten(),
            aggregate: Box::new(aggregate),
            groups,
        })
    }

    fn unpivot_operation(&mut self, input: Box<Query>) -> Result<Exploratory> {
        let columns = self.accept(expressions_with_alias)?;
        let nulls =
            || rule! { ("INCLUDE" | "EXCLUDE") ~ ^"NULLS" }.map(|(mode, _)| mode.word("INCLUDE"));
        let ident = || production(Grammar::ident);
        let names = rule! { "INTO" ~ ^"NAME" ~ ^#ident() ~ ^"VALUE" ~ ^#ident() }
            .map(|(_, _, name, _, value)| (name, value));
        let (before, names) = self.accept(rule! { #nulls()? ~ #names? })?;
        if before.is_some() && (self.at("INCLUDE") || self.at("EXCLUDE")) {
            return Err(self.error("Specify UNPIVOT null handling only once"));
        }
        let (name, value, after) = match names {
            Some((name, value)) => (name, value, self.accept(rule! { #nulls()? })?),
            None => (Ident::new("name"), Ident::new("value"), None),
        };
        Ok(Exploratory::Unpivot {
            input,
            columns,
            name,
            value,
            include_nulls: before.or(after).unwrap_or(false),
        })
    }
}
