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

use super::*;

fn expression(i: Grammar<'_>) -> Parsed<'_, Expr> {
    production(Grammar::expr)(i)
}
fn expressions(i: Grammar<'_>) -> Parsed<'_, Vec<Expr>> {
    production(|p| p.list(Grammar::expr))(i)
}
fn relations(i: Grammar<'_>) -> Parsed<'_, Vec<TableWithJoins>> {
    production(|p| p.list(Grammar::joined))(i)
}
fn cte(i: Grammar<'_>) -> Parsed<'_, Cte> {
    let table_alias = production(|p| p.alias());
    let (rest, (alias, _, hint, _, q, _)) = rule! {
        #table_alias ~ ^"AS" ~ ("NOT"? ~ "MATERIALIZED")? ~ ^"(" ~ ^#query ~ ^")" : "common table expression"
    }
    .parse(i)?;
    Ok((
        rest,
        Cte {
            materialized: hint.map(|(not, _)| not.is_none()),
            alias,
            query: Box::new(q),
        },
    ))
}

pub(super) fn with_clause(i: Grammar<'_>) -> Parsed<'_, With> {
    let tables = production(|p| p.list(|p| p.accept(cte)));
    rule! { "WITH" ~ "RECURSIVE"? ~ ^#tables }
        .map(|(_, recursive, cte_tables)| With {
            recursive: recursive.is_some(),
            cte_tables,
        })
        .parse(i)
}

fn ordering(i: Grammar<'_>) -> Parsed<'_, OrderBy> {
    let options = production(Grammar::order_options);
    let all = rule! {"ALL" ~ #options}.map(|(_, opts)| OrderByKind::All(opts));
    let terms = production(|p| p.clause_list(Grammar::order)).map(OrderByKind::Expressions);
    rule! {"ORDER" ~ ^"BY" ~ ^(#all | #terms)}
        .map(|(_, _, kind)| OrderBy { kind })
        .parse(i)
}

fn fetch_clause(i: Grammar<'_>) -> Parsed<'_, ()> {
    let quantity = rule! { !("ROW" | "ROWS") ~ #expression };
    let ties = rule! {"WITH" ~ ^"TIES"}.map(|_| ());
    let only = rule! {"ONLY"}.map(|_| ());
    rule! {
        "FETCH" ~ ^("FIRST" | "NEXT") ~ #quantity? ~ "PERCENT"?
        ~ ^("ROWS" | "ROW") ~ ^(#ties | #only)
    }
    .map(|_| ())
    .parse(i)
}

fn limits(mut i: Grammar<'_>) -> Parsed<'_, Option<LimitClause>> {
    let mut limit = None;
    let mut offset = None;
    let mut saw_limit = false;
    loop {
        if !saw_limit && i.at("LIMIT") {
            let all = rule! {"ALL"}.map(|_| None);
            let n = expression.map(Some);
            let (rest, (_, value)) = rule! {"LIMIT" ~ ^(#all | #n)}.parse(i)?;
            limit = value;
            i = rest;
            saw_limit = true;
            if limit.is_some() && offset.is_none() && i.at(",") {
                let (rest, (_, count)) = rule! {"," ~ ^#expression}.parse(i)?;
                offset = limit.replace(count);
                i = rest;
            }
        } else if offset.is_none() && i.at("OFFSET") {
            let (rest, (_, value, _)) =
                rule! {"OFFSET" ~ ^#expression ~ ("ROWS" | "ROW")?}.parse(i)?;
            offset = Some(value);
            i = rest;
        } else {
            break;
        }
    }
    Ok((
        i,
        (limit.is_some() || offset.is_some()).then_some(LimitClause { limit, offset }),
    ))
}

pub(super) fn modifiers(i: Grammar<'_>) -> Parsed<'_, QueryModifiers> {
    rule! { #ordering? ~ #limits ~ #fetch_clause? }
        .map(|(order_by, limit_clause, fetch)| QueryModifiers {
            order_by,
            limit_clause,
            fetch: fetch.is_some(),
        })
        .parse(i)
}

pub(super) fn query(i: Grammar<'_>) -> Parsed<'_, Query> {
    production(|p| {
        p.nested(|p| {
            let (with, body) = p.accept(rule! { #with_clause? ~ #query_body : "query" })?;
            Ok(with_scope(with, body))
        })
    })
    .parse(i)
}

pub(super) fn query_body(i: Grammar<'_>) -> Parsed<'_, Query> {
    let body = production(|p| p.set_expr(0));
    rule! { #body ~ #modifiers }
        .map(|(body, modifiers)| Query {
            with: None,
            body: Box::new(body),
            modifiers,
        })
        .parse(i)
}

/// Preserve the inner scope when a full input query declares its own CTEs.
pub(super) fn with_scope(outer: Option<With>, mut query: Query) -> Query {
    let Some(outer) = outer else { return query };
    if query.with.is_some() {
        query = Query {
            with: None,
            body: Box::new(SetExpr::Query(Box::new(query))),
            modifiers: QueryModifiers::default(),
        };
    }
    query.with = Some(outer);
    query
}

/// Relation input to prefix PIVOT, UNPIVOT and SUMMARIZE has an implicit wildcard.
/// Its caller owns ORDER/LIMIT and decides whether they describe the input or output.
pub(super) fn relation_query(i: Grammar<'_>) -> Parsed<'_, Query> {
    production(|p| {
        p.nested(|p| {
            let from = p.accept(relations)?;
            let select =
                p.select_clauses(None, vec![SelectItem::Wildcard(Default::default())], from)?;
            let body = p.set_operations(SetExpr::Select(Box::new(select)), 0)?;
            Ok(Query {
                with: None,
                body: Box::new(body),
                modifiers: QueryModifiers::default(),
            })
        })
    })
    .parse(i)
}

fn distinct(i: Grammar<'_>) -> Parsed<'_, Distinct> {
    let on = rule! {"ON" ~ ^"(" ~ ^#expressions ~ ^")"}.map(|(_, _, v, _)| v);
    let unique = rule! {"DISTINCT" ~ #on?}.map(|(_, v)| v.map_or(Distinct::Rows, Distinct::On));
    let all = rule! {"ALL"}.map(|_| Distinct::All);
    rule! { #unique | #all }.parse(i)
}

fn group_by(i: Grammar<'_>) -> Parsed<'_, GroupByExpr> {
    let all = rule! {"ALL"}.map(|_| GroupByExpr::All);
    let keys = production(|p| p.clause_list(Grammar::group_key)).map(GroupByExpr::Expressions);
    rule! {"GROUP" ~ ^"BY" ~ ^(#all | #keys)}
        .map(|(_, _, v)| v)
        .parse(i)
}

fn window_clause(i: Grammar<'_>) -> Parsed<'_, Vec<NamedWindowDefinition>> {
    let defs = production(|p| {
        p.list(|p| {
            let ident = production(Grammar::ident);
            let window = production(Grammar::window);
            p.accept(rule! {#ident ~ ^"AS" ~ ^#window})
                .map(|(name, _, spec)| NamedWindowDefinition(name, spec))
        })
    });
    rule! {"WINDOW" ~ ^#defs}.map(|(_, defs)| defs).parse(i)
}

fn qualify(i: Grammar<'_>) -> Parsed<'_, Expr> {
    rule! {"QUALIFY" ~ ^#expression}.map(|(_, e)| e).parse(i)
}

impl Grammar<'_> {
    pub(super) fn query(&mut self) -> Result<Query> {
        self.accept(query)
    }
    fn set_expr(&mut self, min: u8) -> Result<SetExpr> {
        let left = if self.eat("SELECT") {
            SetExpr::Select(Box::new(self.select(None)?))
        } else if self.eat("FROM") {
            let from = self.list(Self::joined)?;
            SetExpr::Select(Box::new(self.select(Some(from))?))
        } else if self.eat("VALUES") {
            let rows = self.list(|p| {
                p.expect("(")?;
                let row = p.list(Self::expr)?;
                p.expect(")")?;
                Ok(row)
            })?;
            SetExpr::Values(rows)
        } else if self.eat("(") {
            let q = self.query()?;
            self.expect(")")?;
            SetExpr::Query(Box::new(q))
        } else {
            return Err(self.error("Expected SELECT, VALUES or a subquery"));
        };
        self.set_operations(left, min)
    }

    fn set_operations(&mut self, mut left: SetExpr, min: u8) -> Result<SetExpr> {
        loop {
            let (prec, op) = if self.at("UNION") {
                (1, SetOperator::Union)
            } else if self.at("EXCEPT") {
                (1, SetOperator::Except)
            } else if self.at("INTERSECT") {
                (2, SetOperator::Intersect)
            } else {
                break;
            };
            if prec < min {
                break;
            }
            self.pos += 1;
            let set_quantifier = if self.eat("ALL") {
                SetQuantifier::All
            } else if self.eat("DISTINCT") {
                SetQuantifier::Distinct
            } else {
                SetQuantifier::None
            };
            let set_quantifier = if self.eat("BY") {
                self.expect("NAME")?;
                match set_quantifier {
                    SetQuantifier::All => SetQuantifier::AllByName,
                    SetQuantifier::Distinct => SetQuantifier::DistinctByName,
                    _ => SetQuantifier::ByName,
                }
            } else {
                set_quantifier
            };
            let right = self.set_expr(prec + 1)?;
            left = SetExpr::SetOperation {
                left: Box::new(left),
                op,
                set_quantifier,
                right: Box::new(right),
            };
        }
        Ok(left)
    }
    fn select(&mut self, first_from: Option<Vec<TableWithJoins>>) -> Result<Select> {
        let implicit_star = first_from.is_some() && !self.eat("SELECT");
        let distinct = self.accept(rule! { #distinct? })?;
        let projection = if implicit_star {
            vec![]
        } else {
            self.clause_list(Self::item)?
        };
        let from = match first_from {
            Some(from) => from,
            None => self
                .accept(rule! { ("FROM" ~ ^#relations)? })?
                .map(|(_, tables)| tables)
                .unwrap_or_default(),
        };
        self.select_clauses(distinct, projection, from)
    }

    fn select_clauses(
        &mut self,
        distinct: Option<Distinct>,
        projection: Vec<SelectItem>,
        from: Vec<TableWithJoins>,
    ) -> Result<Select> {
        let filter = rule! { "WHERE" ~ ^#expression }.map(|(_, e)| e);
        let having = rule! { "HAVING" ~ ^#expression }.map(|(_, e)| e);
        let (selection, groups, having) =
            self.accept(rule! { #filter? ~ #group_by? ~ #having? })?;
        let qualify_first =
            rule! { #qualify ~ #window_clause? }.map(|(q, w)| (w.unwrap_or_default(), Some(q)));
        let window_first =
            rule! { #window_clause? ~ #qualify? }.map(|(w, q)| (w.unwrap_or_default(), q));
        let (named_window, qualify) = self.accept(rule! { #qualify_first | #window_first })?;
        Ok(Select {
            projection,
            from,
            selection,
            group_by: groups.unwrap_or_else(|| GroupByExpr::Expressions(vec![])),
            having,
            distinct,
            qualify,
            named_window,
        })
    }
    pub(super) fn item(&mut self) -> Result<SelectItem> {
        if self.eat("*") {
            return Ok(SelectItem::Wildcard(self.wildcard_options()?));
        }
        let name = production(Grammar::name);
        if let Some((names, _, _)) = self.accept(rule! { (#name ~ "." ~ "*")? })? {
            return Ok(SelectItem::QualifiedWildcard(
                names.into(),
                self.wildcard_options()?,
            ));
        }
        let expr = self.expr()?;
        let quoted = |t: Token<'_>| t.kind == Kind::String && t.text.starts_with('\'');
        if self.eat("AS") || self.can_alias() || self.peek().is_some_and(quoted) {
            let alias = if let Some(t) = self.peek().filter(|t| quoted(*t)) {
                self.pos += 1;
                Ident {
                    value: t.value(),
                    quote_style: Some('\''),
                    span: Some(t.span),
                }
            } else {
                self.ident()?
            };
            Ok(SelectItem::ExprWithAlias { expr, alias })
        } else {
            Ok(SelectItem::UnnamedExpr(expr))
        }
    }
    fn wildcard_options(&mut self) -> Result<WildcardAdditionalOptions> {
        let mut opts = WildcardAdditionalOptions::default();
        if self.eat("ILIKE") {
            let t = self
                .peek()
                .filter(|t| t.kind == Kind::String)
                .ok_or_else(|| self.error("Expected ILIKE pattern"))?;
            self.pos += 1;
            opts.opt_ilike = Some(IlikeSelectItem { pattern: t.value() });
        }
        if self.eat("EXCLUDE") {
            opts.opt_exclude = Some(if self.eat("(") {
                let names = self.list(|p| p.name().map(ObjectName::from))?;
                self.expect(")")?;
                ExcludeSelectItem::Multiple(names)
            } else {
                ExcludeSelectItem::Single(self.name()?.into())
            });
        }
        if self.at("EXCEPT")
            && self.tokens.get(self.pos + 1).is_some_and(|t| t.text == "(")
            && self.tokens.get(self.pos + 2).is_some_and(|t| {
                !t.word("SELECT") && !t.word("WITH") && !t.word("VALUES") && t.text != "("
            })
        {
            self.pos += 2;
            let first_element = self.ident()?;
            let mut additional_elements = vec![];
            while self.eat(",") {
                additional_elements.push(self.ident()?);
            }
            self.expect(")")?;
            opts.opt_except = Some(ExceptSelectItem {
                first_element,
                additional_elements,
            });
        }
        if self.eat("REPLACE") {
            self.expect("(")?;
            let items = self.list(|p| {
                let expr = p.expr()?;
                p.eat("AS");
                let column_name = p.ident()?;
                Ok(ReplaceSelectElement { expr, column_name })
            })?;
            self.expect(")")?;
            opts.opt_replace = Some(ReplaceSelectItem { items });
        }
        if self.eat("RENAME") {
            let rename = |p: &mut Self| {
                let ident = p.ident()?;
                p.expect("AS")?;
                Ok(IdentWithAlias {
                    ident,
                    alias: p.ident()?,
                })
            };
            opts.opt_rename = Some(if self.eat("(") {
                let names = self.list(rename)?;
                self.expect(")")?;
                RenameSelectItem::Multiple(names)
            } else {
                RenameSelectItem::Single(rename(self)?)
            });
        }
        Ok(opts)
    }
    pub(super) fn can_alias(&self) -> bool {
        let Some(t) = self.peek() else { return false };
        t.kind == Kind::Identifier
            || (t.kind == Kind::Word
                && ![
                    "AS",
                    "FROM",
                    "WHERE",
                    "GROUP",
                    "HAVING",
                    "QUALIFY",
                    "WINDOW",
                    "ORDER",
                    "LIMIT",
                    "OFFSET",
                    "FETCH",
                    "UNION",
                    "INTERSECT",
                    "EXCEPT",
                    "JOIN",
                    "INNER",
                    "LEFT",
                    "RIGHT",
                    "FULL",
                    "CROSS",
                    "SEMI",
                    "ANTI",
                    "ASOF",
                    "ON",
                    "USING",
                    "TABLESAMPLE",
                    "FOR",
                    "WITH",
                    "INTO",
                    "FILTER",
                    "OVER",
                    "ASC",
                    "DESC",
                    "NULLS",
                    "PARTITION",
                    "SETTINGS",
                    "FORMAT",
                    "MATCH_CONDITION",
                    "PIVOT",
                    "UNPIVOT",
                    "PREWHERE",
                    "LATERAL",
                    "NATURAL",
                    "CLUSTER",
                    "DISTRIBUTE",
                    "SORT",
                    "CONNECT",
                    "RETURNING",
                    "EXCLUDE",
                    "REPLACE",
                    "RENAME",
                    "SELECT",
                    "INCLUDE",
                    "REPEATABLE",
                    "WITHIN",
                    "END",
                    "WHEN",
                    "ELSE",
                    "THEN",
                ]
                .iter()
                .any(|kw| t.word(kw)))
    }
    fn alias(&mut self) -> Result<TableAlias> {
        let name = self.ident()?;
        let columns = if self.eat("(") {
            let cols = self.list(|p| Ok(TableAliasColumnDef { name: p.ident()? }))?;
            self.expect(")")?;
            cols
        } else {
            vec![]
        };
        Ok(TableAlias { name, columns })
    }
    fn opt_alias(&mut self) -> Result<Option<TableAlias>> {
        let explicit = self.eat("AS");
        if explicit || self.can_alias() {
            self.alias().map(Some)
        } else {
            Ok(None)
        }
    }
    fn primary_relation(&mut self) -> Result<TableFactor> {
        let lateral = self.eat("LATERAL");
        if lateral && !self.at("(") && !self.at("UNNEST") {
            return Err(self.error("Expected a lateral subquery or UNNEST"));
        }
        if self.eat("(") {
            if self.query_start() {
                let subquery = Box::new(self.query()?);
                self.expect(")")?;
                return Ok(TableFactor::Derived {
                    lateral,
                    subquery,
                    alias: self.opt_alias()?,
                    sample: None,
                });
            }
            let mut joined = self.nested(Self::joined)?;
            if joined.joins.is_empty()
                && (self.at("UNION") || self.at("INTERSECT") || self.at("EXCEPT"))
            {
                let TableFactor::Derived {
                    subquery,
                    alias: None,
                    sample: None,
                    lateral: false,
                } = joined.relation
                else {
                    return Err(self.error("Expected a query before the set operator"));
                };
                let body = self.set_operations(SetExpr::Query(subquery), 0)?;
                let modifiers = self.accept(modifiers)?;
                self.expect(")")?;
                return Ok(TableFactor::Derived {
                    subquery: Box::new(Query {
                        with: None,
                        body: Box::new(body),
                        modifiers,
                    }),
                    lateral,
                    alias: self.opt_alias()?,
                    sample: None,
                });
            }
            self.expect(")")?;
            let alias = self.opt_alias()?;
            if joined.joins.is_empty() {
                if let TableFactor::Derived { alias: inner, .. } = &mut joined.relation {
                    if inner.is_none() || alias.is_none() {
                        if alias.is_some() {
                            *inner = alias;
                        }
                        return Ok(joined.relation);
                    }
                }
            }
            return Ok(TableFactor::NestedJoin {
                table_with_joins: Box::new(joined),
                alias,
            });
        }
        if self.eat("UNNEST") {
            self.expect("(")?;
            let array_exprs = self.list(Self::expr)?;
            self.expect(")")?;
            let with_ordinality = self.eat("WITH");
            if with_ordinality {
                self.expect("ORDINALITY")?
            }
            let alias = self.opt_alias()?;
            return Ok(TableFactor::Unnest {
                alias,
                array_exprs,
                with_ordinality,
            });
        }
        let mut name: ObjectName = if let Some(t) = self
            .peek()
            .filter(|t| t.kind == Kind::String && t.text.starts_with('\''))
        {
            self.pos += 1;
            Ident::with_quote('\'', t.value()).into()
        } else {
            self.name()?.into()
        };
        let mut args = if self.eat("(") {
            Some(TableFunctionArgs {
                args: if self.eat(")") {
                    vec![]
                } else {
                    let args = self.list(Self::function_argument)?;
                    self.expect(")")?;
                    args
                },
            })
        } else {
            None
        };
        if self.at("VERSION")
            && self.tokens.get(self.pos + 1).is_some_and(|t| t.word("AS"))
            && self.tokens.get(self.pos + 2).is_some_and(|t| t.word("OF"))
        {
            self.pos += 1;
            self.expect("AS")?;
            self.expect("OF")?;
            let id = self
                .value()?
                .filter(
                    |v| matches!(&v.value,Value::Number(s) if s.bytes().all(|b|b.is_ascii_digit())),
                )
                .ok_or_else(|| self.error("Expected an Iceberg snapshot ID"))?;
            let named = |expr| FunctionArg::Unnamed(FunctionArgExpr::Expr(expr));
            if let Some(args) = args.as_mut() {
                if !["read_iceberg", "iceberg_scan"]
                    .iter()
                    .any(|n| name.to_string().eq_ignore_ascii_case(n))
                {
                    return Err(self.error("VERSION AS OF requires Iceberg"));
                }
                args.args.push(named(
                    ExprKind::BinaryOp {
                        left: Box::new(ExprKind::Identifier(Ident::new("snapshot_id")).into()),
                        op: BinaryOperator::Eq,
                        right: Box::new(ExprKind::Value(id).into()),
                    }
                    .into(),
                ));
            } else {
                let mut parts: Vec<_> = name.0;
                let target = if parts.len() == 1 {
                    let part = parts.pop().unwrap();
                    if part.quote_style == Some('\'') {
                        name = Ident::new("read_iceberg").into();
                        ExprKind::Value(Value::SingleQuotedString(part.value).into())
                    } else {
                        name = Ident::new("iceberg_snapshot").into();
                        ExprKind::Identifier(part)
                    }
                } else {
                    name = Ident::new("iceberg_snapshot").into();
                    ExprKind::CompoundIdentifier(parts)
                };
                args = Some(TableFunctionArgs {
                    args: vec![named(target.into()), named(ExprKind::Value(id).into())],
                });
            }
        }
        Ok(TableFactor::Table {
            name,
            args,
            alias: self.opt_alias()?,

            sample: None,
        })
    }
    fn aliased_expr(&mut self) -> Result<ExprWithAlias> {
        let expr = self.expr()?;
        let alias = if self.eat("AS") || self.can_alias() {
            Some(self.ident()?)
        } else {
            None
        };
        Ok(ExprWithAlias { expr, alias })
    }
    fn relation(&mut self) -> Result<TableFactor> {
        let mut relation = self.primary_relation()?;
        if self.eat("TABLESAMPLE") {
            let (alias, sample) = match &mut relation {
                TableFactor::Derived { alias, sample, .. }
                | TableFactor::Table { alias, sample, .. } => (alias, sample),
                _ => return Err(self.error("Expected a table or a subquery before TABLESAMPLE")),
            };
            let name = if self.eat("BERNOULLI") || self.eat("ROW") {
                Some(TableSampleMethod::Bernoulli)
            } else if self.eat("SYSTEM") || self.eat("BLOCK") {
                Some(TableSampleMethod::System)
            } else {
                None
            };
            self.expect("(")?;
            let value = self.expr()?;
            let unit = if self.eat("PERCENT") {
                Some(TableSampleUnit::Percent)
            } else if self.eat("ROWS") {
                Some(TableSampleUnit::Rows)
            } else {
                None
            };
            self.expect(")")?;
            let seed = if self.eat("REPEATABLE") || self.eat("SEED") {
                self.expect("(")?;
                let value = self
                    .value()?
                    .ok_or_else(|| self.error("Expected sample seed"))?;
                self.expect(")")?;
                Some(value)
            } else {
                None
            };
            let spec = Box::new(TableSample {
                name,
                quantity: TableSampleQuantity { value, unit },
                seed,
            });
            if alias.is_none() {
                *alias = self.opt_alias()?;
            }
            *sample = Some(spec);
        }
        while self.at("PIVOT") || self.at("UNPIVOT") {
            let table = Box::new(relation);
            relation = if self.eat("PIVOT") {
                self.expect("(")?;
                let aggregate_functions = self.list(Self::aliased_expr)?;
                self.expect("FOR")?;
                let value_column = vec![self.subexpr(Precedence::Comparison)?];
                self.expect("IN")?;
                self.expect("(")?;
                let value_source = if self.eat("ANY") {
                    let order = if self.eat("ORDER") {
                        self.expect("BY")?;
                        self.list(Self::order)?
                    } else {
                        vec![]
                    };
                    PivotValueSource::Any(order)
                } else if self.query_start() {
                    PivotValueSource::Subquery(Box::new(self.query()?))
                } else {
                    PivotValueSource::List(self.list(Self::aliased_expr)?)
                };
                self.expect(")")?;
                self.expect(")")?;
                TableFactor::Pivot {
                    table,
                    aggregate_functions,
                    value_column,
                    value_source,

                    alias: self.opt_alias()?,
                }
            } else {
                self.expect("UNPIVOT")?;
                let null_inclusion = if self.eat("INCLUDE") {
                    self.expect("NULLS")?;
                    Some(NullInclusion::IncludeNulls)
                } else if self.eat("EXCLUDE") {
                    self.expect("NULLS")?;
                    Some(NullInclusion::ExcludeNulls)
                } else {
                    None
                };
                self.expect("(")?;
                let value = self.expr()?;
                self.expect("FOR")?;
                let name = self.ident()?;
                self.expect("IN")?;
                self.expect("(")?;
                let columns = self.list(Self::aliased_expr)?;
                self.expect(")")?;
                self.expect(")")?;
                TableFactor::Unpivot {
                    table,
                    value,
                    name,
                    columns,
                    null_inclusion,
                    alias: self.opt_alias()?,
                }
            };
        }
        Ok(relation)
    }
    fn asof_join(&mut self) -> Result<Join> {
        let prefixed_left = self.eat("LEFT");
        if prefixed_left {
            self.eat("OUTER");
        }
        self.expect("ASOF")?;
        let left = prefixed_left || self.eat("LEFT");
        let explicit = left || self.eat("INNER");
        if left {
            self.eat("OUTER");
        }
        self.expect("JOIN")?;
        let relation = self.relation()?;
        let condition = if self.eat("MATCH_CONDITION") {
            self.expect("(")?;
            let expr = self.expr()?;
            self.expect(")")?;
            Some(expr)
        } else {
            None
        };
        let on = if self.eat("ON") {
            Some(self.expr()?)
        } else {
            None
        };
        let (match_condition, constraint) = match (condition, on) {
            (Some(condition), on) if !explicit => (
                condition,
                on.map_or(JoinConstraint::None, JoinConstraint::On),
            ),
            (condition, on) => {
                let expr = match (condition, on) {
                    (Some(c), Some(o)) => ExprKind::BinaryOp {
                        left: Box::new(c),
                        op: BinaryOperator::And,
                        right: Box::new(o),
                    }
                    .into(),
                    (Some(c), None) | (None, Some(c)) => c,
                    _ => return Err(self.error("ASOF requires a match condition")),
                };
                (
                    ExprKind::Value(Value::Boolean(left).into()).into(),
                    JoinConstraint::On(expr),
                )
            }
        };
        Ok(Join {
            relation,

            join_operator: JoinOperator::AsOf {
                match_condition,
                constraint,
            },
        })
    }
    fn joined(&mut self) -> Result<TableWithJoins> {
        let relation = self.relation()?;
        let mut joins = vec![];
        loop {
            if self.at("ASOF")
                || self.at("LEFT")
                    && self.tokens[self.pos + 1..]
                        .iter()
                        .take(2)
                        .find(|t| !t.word("OUTER"))
                        .is_some_and(|t| t.word("ASOF"))
            {
                joins.push(self.asof_join()?);
                continue;
            }
            let natural = self.eat("NATURAL");
            let make: fn(JoinConstraint) -> JoinOperator = if self.at("JOIN") {
                JoinOperator::Join
            } else if self.eat("INNER") {
                JoinOperator::Inner
            } else if self.eat("LEFT") {
                if self.eat("SEMI") {
                    JoinOperator::LeftSemi
                } else if self.eat("ANTI") {
                    JoinOperator::LeftAnti
                } else if self.eat("OUTER") {
                    JoinOperator::LeftOuter
                } else {
                    JoinOperator::Left
                }
            } else if self.eat("RIGHT") {
                if self.eat("OUTER") {
                    JoinOperator::RightOuter
                } else {
                    JoinOperator::Right
                }
            } else if self.eat("FULL") {
                self.eat("OUTER");
                JoinOperator::FullOuter
            } else if self.eat("CROSS") {
                JoinOperator::CrossJoin
            } else if self.eat("SEMI") {
                JoinOperator::Semi
            } else if self.eat("ANTI") {
                JoinOperator::Anti
            } else if natural {
                return Err(self.error("Expected JOIN"));
            } else {
                break;
            };
            self.expect("JOIN")?;
            let relation = self.relation()?;
            let constraint = if natural {
                JoinConstraint::Natural
            } else if self.eat("ON") {
                JoinConstraint::On(self.expr()?)
            } else if self.eat("USING") {
                self.expect("(")?;
                let columns = self.list(|p| Ok(p.name()?.into()))?;
                self.expect(")")?;
                JoinConstraint::Using(columns)
            } else {
                JoinConstraint::None
            };
            joins.push(Join {
                relation,

                join_operator: make(constraint),
            });
        }
        Ok(TableWithJoins { relation, joins })
    }
    fn clause_list<T>(&mut self, mut item: impl FnMut(&mut Self) -> Result<T>) -> Result<Vec<T>> {
        let mut items = vec![item(self)?];
        while self.eat(",") {
            if self.peek().is_none()
                || self.at(")")
                || self.at(";")
                || [
                    "FROM",
                    "WHERE",
                    "GROUP",
                    "HAVING",
                    "WINDOW",
                    "QUALIFY",
                    "ORDER",
                    "LIMIT",
                    "OFFSET",
                    "UNION",
                    "EXCEPT",
                    "INTERSECT",
                ]
                .iter()
                .any(|w| self.at(w))
            {
                break;
            }
            items.push(item(self)?);
        }
        Ok(items)
    }
    fn group_key(&mut self) -> Result<Expr> {
        if self.at("(") && self.tokens.get(self.pos + 1).is_some_and(|t| t.text == ")") {
            self.pos += 2;
            return Ok(ExprKind::Tuple(vec![]).into());
        }
        let group = self.at("GROUPING")
            && self
                .tokens
                .get(self.pos + 1)
                .is_some_and(|t| t.word("SETS"));
        if !group && !self.at("ROLLUP") && !self.at("CUBE") {
            return self.expr();
        }
        let cube = self.at("CUBE");
        self.pos += if group { 2 } else { 1 };
        self.expect("(")?;
        let sets = self.list(|p| {
            if p.eat("(") {
                if p.eat(")") {
                    return Ok(vec![]);
                }
                let items = p.list(Self::expr)?;
                p.expect(")")?;
                Ok(items)
            } else {
                Ok(vec![p.expr()?])
            }
        })?;
        self.expect(")")?;
        Ok(if group {
            ExprKind::GroupingSets(sets)
        } else if cube {
            ExprKind::Cube(sets)
        } else {
            ExprKind::Rollup(sets)
        }
        .into())
    }
    pub(super) fn order(&mut self) -> Result<OrderByExpr> {
        let expr = self.expr()?;
        Ok(OrderByExpr {
            expr,
            options: self.order_options()?,
        })
    }
    fn order_options(&mut self) -> Result<OrderByOptions> {
        let sort = if self.eat("DESC") {
            Some(OrderBySort::Desc)
        } else if self.eat("ASC") {
            Some(OrderBySort::Asc)
        } else {
            None
        };
        let nulls_first = if self.eat("NULLS") {
            if self.eat("FIRST") {
                Some(true)
            } else {
                self.expect("LAST")?;
                Some(false)
            }
        } else {
            None
        };
        Ok(OrderByOptions { sort, nulls_first })
    }
}
