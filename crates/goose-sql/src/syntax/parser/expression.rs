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

fn case_expr(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    let expr = production(Grammar::expr);
    let arm =
        rule! { "WHEN" ~ ^#production(Grammar::expr) ~ ^"THEN" ~ ^#production(Grammar::expr) }
            .map(|(_, condition, _, result)| CaseWhen { condition, result });
    let otherwise = rule! { "ELSE" ~ ^#production(Grammar::expr) }.map(|(_, e)| Box::new(e));
    rule! { "CASE" ~ #expr? ~ ^(#arm+) ~ #otherwise? ~ ^"END" : "CASE" }
        .map(|(_, operand, conditions, else_result, _)| ExprKind::Case {
            operand: operand.map(Box::new),
            conditions,
            else_result,
        })
        .parse(i)
}

fn cast_expr(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    rule! { ("CAST" | "TRY_CAST" | "SAFE_CAST") ~ ^"(" ~ ^#production(Grammar::expr) ~ ^"AS" ~ ^#production(Grammar::ty) ~ ^")" : "cast" }
        .map(|(op, _, expr, _, data_type, _)| ExprKind::Cast {
            kind: if op.word("CAST") { CastKind::Cast } else { CastKind::TryCast },
            expr: Box::new(expr), data_type,
        }).parse(i)
}

fn temporal_literal(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    let string = production(|p| {
        if p.peek().is_some_and(|t| {
            matches!(
                t.kind,
                Kind::String | Kind::NationalString | Kind::EscapedString
            )
        }) {
            if let Some(value) = p.value()? {
                return Ok(value);
            }
        }
        Err(p.error("Expected a temporal string literal"))
    });
    rule! { #production(Grammar::ty) ~ #string }
        .map(|(data_type, value)| ExprKind::TypedString(TypedString { data_type, value }))
        .parse(i)
}

impl Grammar<'_> {
    pub(super) fn subscript(&mut self) -> Result<Subscript> {
        let bound = |p: &mut Self| {
            if p.at(":") || p.at("]") {
                Ok(None)
            } else {
                p.expr().map(|e| Some(Box::new(e)))
            }
        };
        let lower_bound = bound(self)?;
        let value = if self.eat(":") {
            let upper_bound = bound(self)?;
            let stride = if self.eat(":") { bound(self)? } else { None };
            Subscript::Slice {
                lower_bound,
                upper_bound,
                stride,
            }
        } else {
            Subscript::Index {
                index: *lower_bound.ok_or_else(|| self.error("Expected an index"))?,
            }
        };
        self.expect("]")?;
        Ok(value)
    }
    pub(super) fn prefix(&mut self) -> Result<ExprKind> {
        let start = self.pos;
        let token = self
            .peek()
            .ok_or_else(|| self.error("Expected an expression"))?;
        if self.eat("NOT") {
            if self.eat("EXISTS") {
                return self.exists(true);
            }
            return Ok(ExprKind::UnaryOp {
                op: UnaryOperator::Not,
                expr: Box::new(self.subexpr(Precedence::And)?),
            });
        }
        if self.eat("EXISTS") {
            return self.exists(false);
        }
        if self.eat("~") {
            return Ok(ExprKind::UnaryOp {
                op: UnaryOperator::BitwiseNot,
                expr: Box::new(self.subexpr(Precedence::Prefix)?),
            });
        }
        if self.at("-") || self.at("+") {
            let minus = self.eat("-");
            if !minus {
                self.pos += 1
            };
            return Ok(ExprKind::UnaryOp {
                op: if minus {
                    UnaryOperator::Minus
                } else {
                    UnaryOperator::Plus
                },
                expr: Box::new(self.subexpr(Precedence::Prefix)?),
            });
        }
        if self.eat("(") {
            if self.query_start() {
                let q = self.query()?;
                self.expect(")")?;
                return Ok(ExprKind::Subquery(Box::new(q)));
            }
            let values = self.list(Self::expr)?;
            self.expect(")")?;
            return Ok(if values.len() == 1 {
                ExprKind::Nested(Box::new(values.into_iter().next().unwrap()))
            } else {
                ExprKind::Tuple(values)
            });
        }
        let named_array =
            self.at("ARRAY") && self.tokens.get(self.pos + 1).is_some_and(|t| t.text == "[");
        if named_array || self.at("[") {
            self.pos += usize::from(named_array) + 1;
            let elem = if self.eat("]") {
                vec![]
            } else {
                let items = self.list(Self::expr)?;
                self.expect("]")?;
                items
            };
            return Ok(ExprKind::Array(elem));
        }
        let call = self.tokens.get(self.pos + 1).is_some_and(|t| t.text == "(");
        if call && self.eat("POSITION") {
            self.expect("(")?;
            let expr = Box::new(self.subexpr(Precedence::Comparison)?);
            self.expect("IN")?;
            let haystack = Box::new(self.expr()?);
            self.expect(")")?;
            return Ok(ExprKind::Position {
                expr,
                r#in: haystack,
            });
        }
        if call && self.eat("TRIM") {
            self.expect("(")?;
            let trim_where = if self.eat("BOTH") {
                Some(TrimWhereField::Both)
            } else if self.eat("LEADING") {
                Some(TrimWhereField::Leading)
            } else if self.eat("TRAILING") {
                Some(TrimWhereField::Trailing)
            } else {
                None
            };
            let first = if self.at("FROM") {
                None
            } else {
                Some(Box::new(self.expr()?))
            };
            let (trim_what, expr) = if self.eat("FROM") {
                (first, Box::new(self.expr()?))
            } else {
                (
                    None,
                    first.ok_or_else(|| self.error("Expected TRIM argument"))?,
                )
            };
            let trim_characters = if self.eat(",") {
                Some(self.list(Self::expr)?)
            } else {
                None
            };
            self.expect(")")?;
            return Ok(ExprKind::Trim {
                expr,
                trim_where,
                trim_what,
                trim_characters,
            });
        }
        if call && (self.at("FLOOR") || self.at("CEIL")) {
            let floor = self.eat("FLOOR");
            if !floor {
                self.pos += 1;
            }
            self.expect("(")?;
            let expr = Box::new(self.expr()?);
            let field = if self.eat("TO") {
                self.date_field()?
            } else {
                DateTimeField::NoDateTime
            };
            self.expect(")")?;
            return Ok(if floor {
                ExprKind::Floor { expr, field }
            } else {
                ExprKind::Ceil { expr, field }
            });
        }
        if self.eat("INTERVAL") {
            let value = Box::new(self.subexpr(Precedence::Prefix)?);
            let leading_field = if self.peek().is_some_and(|t| {
                [
                    "YEAR",
                    "MONTH",
                    "WEEK",
                    "DAY",
                    "HOUR",
                    "MINUTE",
                    "SECOND",
                    "QUARTER",
                    "MILLISECOND",
                    "MICROSECOND",
                    "MILLISECONDS",
                    "MICROSECONDS",
                ]
                .iter()
                .any(|k| t.word(k))
            }) {
                Some(self.date_field()?)
            } else {
                None
            };
            return Ok(ExprKind::Interval(Interval {
                value,
                leading_field,
            }));
        }
        if call && self.eat("EXTRACT") {
            self.expect("(")?;
            let field = self.date_field()?;
            if !self.eat(",") {
                self.expect("FROM")?;
            }
            let expr = Box::new(self.expr()?);
            self.expect(")")?;
            return Ok(ExprKind::Extract { field, expr });
        }
        if call && (self.at("SUBSTRING") || self.at("SUBSTR")) {
            let shorthand = self.eat("SUBSTR");
            if !shorthand {
                self.pos += 1;
            }
            self.expect("(")?;
            let expr = Box::new(self.expr()?);

            let substring_from = if self.eat(",") || self.eat("FROM") {
                Some(Box::new(self.expr()?))
            } else {
                None
            };
            let substring_for = if self.eat(",") || self.eat("FOR") {
                Some(Box::new(self.expr()?))
            } else {
                None
            };
            self.expect(")")?;
            return Ok(ExprKind::Substring {
                expr,
                substring_from,
                substring_for,
            });
        }
        if self.at("CASE") {
            return self.accept(case_expr);
        }
        if self.at("CAST") || self.at("TRY_CAST") || self.at("SAFE_CAST") {
            return self.accept(cast_expr);
        }
        if self.at("DATE") || self.at("TIMESTAMP") {
            if let Some(literal) = self.accept(rule! { #temporal_literal? })? {
                return Ok(literal);
            }
        }
        if let Some(v) = self.value()? {
            return Ok(ExprKind::Value(v));
        }
        if !matches!(token.kind, Kind::Identifier | Kind::Word)
            || [
                "SELECT",
                "FROM",
                "WHERE",
                "JOIN",
                "WHEN",
                "THEN",
                "ELSE",
                "END",
                "AS",
                "LIMIT",
                "GROUP",
                "ORDER",
                "HAVING",
                "UNION",
                "INTERSECT",
                "EXCEPT",
                "DISTINCT",
                "WITH",
                "INTERVAL",
                "OVER",
                "WINDOW",
            ]
            .iter()
            .any(|kw| token.word(kw))
        {
            return Err(self.error("Expected an expression"));
        }
        let names = self.name()?;
        if names.len() == 1
            && !self.at("(")
            && [
                "CURRENT_DATE",
                "CURRENT_TIMESTAMP",
                "USER",
                "CURRENT_USER",
                "CURRENT_TIME",
                "CURRENT_ROLE",
                "CURRENT_CATALOG",
                "SESSION_USER",
                "CURRENT_SCHEMA",
            ]
            .iter()
            .any(|k| token.word(k))
        {
            return Ok(ExprKind::Function(Box::new(Function {
                name: names.into(),
                args: FunctionArguments::None,

                within_group: vec![],
                filter: None,
                null_treatment: None,
                over: None,
                window_name: String::new(),
            })));
        }
        if self.eat("(") {
            let duplicate_treatment = if self.eat("DISTINCT") {
                Some(DuplicateTreatment::Distinct)
            } else if self.eat("ALL") {
                Some(DuplicateTreatment::All)
            } else {
                None
            };
            let mut clauses = vec![];
            let args = if self.eat(")") {
                vec![]
            } else {
                let a = self.list(|p| p.function_argument())?;
                if self.eat("ORDER") {
                    self.expect("BY")?;
                    clauses.push(FunctionArgumentClause::OrderBy(self.list(Self::order)?));
                }
                self.expect(")")?;
                a
            };
            let within_group = if self.eat("WITHIN") {
                self.expect("GROUP")?;
                self.expect("(")?;
                self.expect("ORDER")?;
                self.expect("BY")?;
                let order = self.list(Self::order)?;
                self.expect(")")?;
                order
            } else {
                vec![]
            };
            let filter = if self.eat("FILTER") {
                self.expect("(")?;
                self.expect("WHERE")?;
                let f = self.expr()?;
                self.expect(")")?;
                Some(Box::new(f))
            } else {
                None
            };
            let null_treatment = if self.eat("IGNORE") {
                self.expect("NULLS")?;
                Some(NullTreatment::IgnoreNulls)
            } else if self.eat("RESPECT") {
                self.expect("NULLS")?;
                Some(NullTreatment::RespectNulls)
            } else {
                None
            };
            let over = if self.eat("OVER") {
                Some(self.window()?)
            } else {
                None
            };
            let window_name = if over.is_some() {
                window_output_name(&self.tokens[start..self.pos])
            } else {
                String::new()
            };
            return Ok(ExprKind::Function(Box::new(Function {
                name: names.into(),
                args: FunctionArguments::List(FunctionArgumentList {
                    duplicate_treatment,
                    args,
                    clauses,
                }),

                within_group,
                filter,
                null_treatment,
                over,
                window_name,
            })));
        }
        Ok(if names.len() == 1 {
            ExprKind::Identifier(names.into_iter().next().unwrap())
        } else {
            ExprKind::CompoundIdentifier(names)
        })
    }
    pub(super) fn function_argument(&mut self) -> Result<FunctionArg> {
        if self.eat("*") {
            return Ok(FunctionArg::Unnamed(FunctionArgExpr::Wildcard));
        }
        if self
            .peek()
            .is_some_and(|t| matches!(t.kind, Kind::Word | Kind::Identifier))
            && self
                .tokens
                .get(self.pos + 1)
                .is_some_and(|t| matches!(t.text, "=>" | ":="))
        {
            let name = self.ident()?;
            let operator = if self.eat("=>") {
                FunctionArgOperator::RightArrow
            } else {
                self.expect(":=")?;
                FunctionArgOperator::Assignment
            };
            return Ok(FunctionArg::Named {
                name,
                operator,
                arg: FunctionArgExpr::Expr(self.expr()?),
            });
        }
        Ok(FunctionArg::Unnamed(FunctionArgExpr::Expr(self.expr()?)))
    }
    fn date_field(&mut self) -> Result<DateTimeField> {
        let mut rest = *self;
        let id = rest.ident()?;
        use DateTimeField as D;
        let field = match id.value.to_ascii_uppercase().as_str() {
            "YEAR" => D::Year,
            "MONTH" => D::Month,
            "DAY" => D::Day,
            "WEEK" => D::Week,
            "HOUR" => D::Hour,
            "MINUTE" => D::Minute,
            "SECOND" => D::Second,
            "QUARTER" => D::Quarter,
            "ISOWEEK" => D::IsoWeek,
            "DAYOFYEAR" => D::DayOfYear,
            "DAYOFWEEK" => D::DayOfWeek,
            "MILLISECONDS" => D::Milliseconds,
            "MICROSECONDS" => D::Microseconds,
            "DOW" => D::Dow,
            "ISODOW" => D::Isodow,
            "MILLISECOND" => D::Millisecond,
            "MICROSECOND" => D::Microsecond,
            "DOY" => D::Doy,
            "EPOCH" => D::Epoch,
            _ => {
                return Err(self.error("Expected a date or time field"));
            }
        };
        *self = rest;
        Ok(field)
    }
    pub(super) fn window(&mut self) -> Result<WindowType> {
        if !self.eat("(") {
            return Ok(WindowType::NamedWindow(self.ident()?));
        }
        let window_name = if !self.at("PARTITION")
            && !self.at("ORDER")
            && !self.at("ROWS")
            && !self.at("RANGE")
            && !self.at("GROUPS")
            && !self.at(")")
        {
            Some(self.ident()?)
        } else {
            None
        };
        let partition_by = if self.eat("PARTITION") {
            self.expect("BY")?;
            self.list(Self::expr)?
        } else {
            vec![]
        };
        let order_by = if self.eat("ORDER") {
            self.expect("BY")?;
            self.list(Self::order)?
        } else {
            vec![]
        };
        let units = if self.eat("ROWS") {
            Some(WindowFrameUnits::Rows)
        } else if self.eat("RANGE") {
            Some(WindowFrameUnits::Range)
        } else if self.eat("GROUPS") {
            Some(WindowFrameUnits::Groups)
        } else {
            None
        };
        let window_frame = if let Some(units) = units {
            let between = self.eat("BETWEEN");
            let start_bound = self.bound()?;
            let end_bound = if between {
                self.expect("AND")?;
                Some(self.bound()?)
            } else {
                None
            };
            Some(WindowFrame {
                units,
                start_bound,
                end_bound,
            })
        } else {
            None
        };
        self.expect(")")?;
        Ok(WindowType::WindowSpec(WindowSpec {
            window_name,
            partition_by,
            order_by,
            window_frame,
        }))
    }
    fn bound(&mut self) -> Result<WindowFrameBound> {
        if self.eat("CURRENT") {
            self.expect("ROW")?;
            return Ok(WindowFrameBound::CurrentRow);
        }
        let n = if self.eat("UNBOUNDED") {
            None
        } else {
            Some(Box::new(self.expr()?))
        };
        if self.eat("PRECEDING") {
            Ok(WindowFrameBound::Preceding(n))
        } else {
            self.expect("FOLLOWING")?;
            Ok(WindowFrameBound::Following(n))
        }
    }
    fn exists(&mut self, negated: bool) -> Result<ExprKind> {
        self.expect("(")?;
        let subquery = Box::new(self.query()?);
        self.expect(")")?;
        Ok(ExprKind::Exists { subquery, negated })
    }
    pub(super) fn value(&mut self) -> Result<Option<ValueWithSpan>> {
        let Some(t) = self.peek() else {
            return Ok(None);
        };
        let span = Some(t.span);
        if t.word("X")
            && self.tokens.get(self.pos + 1).is_some_and(|n| {
                n.kind == Kind::String && n.text.starts_with('\'') && n.span.start == t.span.end
            })
        {
            let next = self.tokens[self.pos + 1];
            self.pos += 2;
            return Ok(Some(ValueWithSpan {
                value: Value::HexStringLiteral(next.value()),
                span,
            }));
        }
        if t.text == ":"
            && self
                .tokens
                .get(self.pos + 1)
                .is_some_and(|n| n.kind == Kind::Word)
        {
            let next = self.tokens[self.pos + 1];
            self.pos += 2;
            return Ok(Some(ValueWithSpan {
                value: Value::Placeholder(format!(":{}", next.text)),
                span,
            }));
        }
        let value = match t.kind {
            Kind::Hex => Value::HexStringLiteral(t.text[2..].to_owned()),
            Kind::NationalString => Value::SingleQuotedString(t.value()),
            Kind::EscapedString => Value::EscapedStringLiteral(t.value()),
            Kind::Parameter => Value::Placeholder(t.text.to_owned()),
            Kind::Symbol if t.text == "?" => Value::Placeholder(t.text.to_owned()),
            Kind::String if t.text.starts_with('$') => Value::DollarQuotedString(t.value()),
            Kind::Number => Value::Number(t.text.to_owned()),
            Kind::String if t.text.starts_with('\'') => Value::SingleQuotedString(t.value()),
            Kind::Word if t.word("NULL") => Value::Null,
            Kind::Word if t.word("TRUE") || t.word("FALSE") => Value::Boolean(t.word("TRUE")),
            _ => return Ok(None),
        };
        let span = Some(t.span);
        self.pos += 1;
        Ok(Some(ValueWithSpan { value, span }))
    }
    pub(super) fn ty(&mut self) -> Result<DataType> {
        let start = self.pos;
        let id = self.ident()?;
        let mut name = id.value.to_ascii_uppercase();
        if name == "DOUBLE" && self.eat("PRECISION") {
            name.push_str(" PRECISION");
        } else if name == "CHARACTER" && self.eat("VARYING") {
            name.push_str(" VARYING");
        }
        let (precision, scale) = if self.eat("(") {
            let precision = self.integer()?;
            let scale = if self.eat(",") {
                let neg = self.eat("-");
                let n = i64::try_from(self.integer()?).map_err(|_| self.error("Invalid scale"))?;
                Some(if neg { -n } else { n })
            } else {
                None
            };
            self.expect(")")?;
            (Some(precision), scale)
        } else {
            (None, None)
        };
        let decimal = matches!(name.as_str(), "DECIMAL" | "DEC" | "NUMERIC");
        let integer = matches!(
            name.as_str(),
            "TINYINT" | "SMALLINT" | "MEDIUMINT" | "INT" | "INTEGER" | "BIGINT"
        );
        let single_precision = matches!(
            name.as_str(),
            "TIMESTAMP"
                | "TIME"
                | "CHAR"
                | "CHARACTER"
                | "VARCHAR"
                | "CHARACTER VARYING"
                | "FLOAT"
                | "BINARY"
                | "VARBINARY"
        );
        if (precision.is_some() && !(decimal || integer || single_precision))
            || (scale.is_some() && !decimal)
        {
            return Err(self.error("Invalid type parameters"));
        }
        let unsigned = self.eat("UNSIGNED");
        if unsigned && !integer {
            return Err(self.error("UNSIGNED requires an integer type"));
        }
        let time_zone = if name == "TIMESTAMP" && (self.at("WITH") || self.at("WITHOUT")) {
            let with = self.eat("WITH");
            if !with {
                self.expect("WITHOUT")?;
            }
            self.expect("TIME")?;
            self.expect("ZONE")?;
            Some(with)
        } else {
            None
        };
        Ok(DataType {
            name,
            precision,
            scale,
            unsigned,
            time_zone,
            span: self.span_from(start),
        })
    }
    fn integer(&mut self) -> Result<u64> {
        let n = self
            .peek()
            .and_then(|t| t.text.parse().ok())
            .ok_or_else(|| self.error("Expected unsigned integer"))?;
        self.pos += 1;
        Ok(n)
    }
}

/// The default window output name is part of a query's result schema. Format
/// grammar keywords and punctuation consistently while retaining identifiers and literals.
fn window_output_name(tokens: &[Token<'_>]) -> String {
    const KEYWORDS: &str = "OVER PARTITION BY ORDER ASC DESC NULLS FIRST LAST ROWS RANGE GROUPS BETWEEN AND OR NOT CURRENT ROW PRECEDING FOLLOWING UNBOUNDED DISTINCT FILTER WHERE IGNORE RESPECT WITHIN GROUP CASE WHEN THEN ELSE END IS TRUE FALSE NULL AS";
    let mut out = String::new();
    let mut previous = "";
    for token in tokens {
        let word = KEYWORDS
            .split_ascii_whitespace()
            .find(|kw| token.word(kw))
            .unwrap_or(token.text);
        let attached = matches!(word, "," | ")" | "]" | "." | "::" | "[")
            || matches!(previous, "" | "(" | "[" | "." | "::")
            || (word == "(" && !matches!(previous, "OVER" | "FILTER" | "GROUP" | "BY" | "AS"));
        if !attached {
            out.push(' ');
        }
        out.push_str(word);
        previous = word;
    }
    out
}
