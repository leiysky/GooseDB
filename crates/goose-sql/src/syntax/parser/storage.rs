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
use crate::syntax::ddl::ColumnOverride;
use crate::syntax::ddl::ColumnSetting;
use crate::syntax::ddl::CopySource;
use crate::syntax::ddl::CreateSource;
use crate::syntax::ddl::OptionAtom;
use crate::syntax::ddl::OptionValue;
use crate::syntax::ddl::ParsedCopy;
use crate::syntax::ddl::ParsedCopyFrom;
use crate::syntax::ddl::ParsedCreate;
use crate::syntax::ddl::SqlOption;
use crate::syntax::sample::SampleArgument;

pub(super) fn call(i: Grammar<'_>) -> Parsed<'_, Statement> {
    use crate::syntax::sample::SampleCall;
    use crate::syntax::sample::SampleProcedure;
    let procedure = rule! { "DBGEN" | "LOAD_SAMPLE" | "TPCH" | "SAMPLE_QUERY" }.map(|token| {
        if token.word("DBGEN") {
            SampleProcedure::Dbgen
        } else if token.word("LOAD_SAMPLE") {
            SampleProcedure::LoadSample
        } else if token.word("TPCH") {
            SampleProcedure::Tpch
        } else {
            SampleProcedure::SampleQuery
        }
    });
    let arg = || production(Grammar::sample_argument);
    let args = rule! { !")" ~ ^#arg() ~ ("," ~ ^#arg())* }.map(|(_, first, rest)| {
        std::iter::once(first)
            .chain(rest.into_iter().map(|(_, arg)| arg))
            .collect()
    });
    rule! { "CALL" ~ ^#procedure ~ ^"(" ~ #args? ~ ^")" : "CALL" }
        .map(|(_, procedure, _, args, _)| {
            Statement::Sample(SampleCall {
                procedure,
                arguments: args.unwrap_or_default(),
            })
        })
        .parse(i)
}

pub(super) fn copy(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let query_body = query::query;
    let query = rule! { "(" ~ ^#query_body ~ ^")" }.map(|(_, q, _)| CopySource::Query(Box::new(q)));
    let table = production(Grammar::object_name_parts)
        .map(|(name, folded)| CopySource::Table { name, folded });
    let path = production(Grammar::string_literal);
    let options = optional_options;
    let (rest, (_, source, direction, location, options)) = rule! {
        "COPY" ~ ^(#query | #table) ~ ^("TO" | "FROM") ~ ^#path ~ ^#options : "COPY"
    }
    .parse(i)?;
    if location.value.trim().is_empty() {
        return Err(nom::Err::Failure(i.error("COPY path cannot be empty")));
    }

    if direction.word("TO") {
        Ok((
            rest,
            Statement::Copy(Box::new(ParsedCopy {
                source,
                target_path: location.value,
                options,
            })),
        ))
    } else if let CopySource::Table { name, folded } = source {
        Ok((
            rest,
            Statement::CopyFrom(Box::new(ParsedCopyFrom {
                name,
                folded,
                location: location.value,
                options,
            })),
        ))
    } else {
        Err(nom::Err::Failure(
            i.error("COPY FROM requires a destination table"),
        ))
    }
}

fn optional_options(mut i: Grammar<'_>) -> Parsed<'_, Vec<SqlOption>> {
    if i.eat("WITH") || i.at("(") {
        return nom::combinator::cut(production(Grammar::option_list)).parse(i);
    }
    Ok((i, Vec::new()))
}

pub(super) fn create(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let (rest, (_, replace, temporary, storage, _, if_not_exists)) = rule! {
        "CREATE" ~ ("OR" ~ ^"REPLACE")? ~ ("TEMP" | "TEMPORARY")? ~ ("ICEBERG" | "EXTERNAL")?
        ~ "TABLE" ~ ("IF" ~ ^"NOT" ~ ^"EXISTS")?
    }
    .parse(i)?;
    if storage.is_some_and(|t| t.word("EXTERNAL")) {
        return Err(nom::Err::Failure(i.error("CREATE EXTERNAL TABLE is not supported; use ATTACH, CREATE VIEW, or read_<format>(...)")));
    }
    let iceberg = storage.is_some_and(|t| t.word("ICEBERG"));
    let tail = production(move |p| {
        p.create_body(
            replace.is_some(),
            temporary.is_some(),
            iceberg,
            if_not_exists.is_some(),
        )
    });
    rule! { ^#tail }
        .map(|v| Statement::Create(Box::new(v)))
        .parse(rest)
}

impl<'a> Grammar<'a> {
    fn sample_argument(&mut self) -> Result<SampleArgument> {
        let start = self.pos;
        let mut prefix = *self;
        let name = if prefix.peek().is_some_and(|t| t.kind == Kind::Word) {
            let name = prefix.ident()?.value;
            if prefix.eat("=") || prefix.eat("=>") {
                *self = prefix;
                Some(name)
            } else {
                None
            }
        } else {
            None
        };
        let value = if self.at("[") || self.at("ARRAY") || self.at("(") {
            let close = if self.eat("(") {
                ")"
            } else {
                self.eat("ARRAY");
                self.expect("[")?;
                "]"
            };
            let mut items = Vec::new();
            if !self.at(close) {
                items.push(self.option_atom()?);
                while self.eat(",") {
                    items.push(self.option_atom()?);
                }
            }
            self.expect(close)?;
            OptionValue::List(items)
        } else if self.at("+") || self.at("-") {
            let negative = self.eat("-");
            if !negative {
                self.expect("+")?;
            }
            let n = self
                .peek()
                .filter(|t| t.kind == Kind::Number)
                .ok_or_else(|| self.error("Expected a number after the sign"))?;
            self.pos += 1;
            OptionValue::Scalar(OptionAtom::Number(if negative {
                format!("-{}", n.text)
            } else {
                n.value()
            }))
        } else {
            OptionValue::Scalar(self.option_atom()?)
        };
        Ok(SampleArgument {
            name,
            value,
            span: self.span_from(start),
        })
    }

    fn object_name_parts(&mut self) -> Result<(String, String)> {
        let parts = self.name()?;
        let spelled = parts
            .iter()
            .map(|n| n.value.as_str())
            .collect::<Vec<_>>()
            .join(".");
        let folded = parts
            .iter()
            .map(|n| {
                if n.quote_style.is_some() {
                    n.value.clone()
                } else {
                    n.value.to_ascii_lowercase()
                }
            })
            .collect::<Vec<_>>()
            .join(".");
        Ok((spelled, folded))
    }

    pub(super) fn string_literal(&mut self) -> Result<Ident> {
        let t = self
            .peek()
            .filter(|t| t.is_option_string())
            .ok_or_else(|| self.error("Expected a quoted string"))?;
        self.pos += 1;
        Ok(Ident {
            value: t.value(),
            quote_style: Some('\''),
            span: Some(t.span),
        })
    }

    fn option_atom(&mut self) -> Result<OptionAtom> {
        if self.peek().is_some_and(|t| t.is_option_string()) {
            return self.string_literal().map(|s| OptionAtom::String(s.value));
        }
        if let Some(t) = self.peek().filter(|t| t.kind == Kind::Number) {
            self.pos += 1;
            return Ok(OptionAtom::Number(t.value()));
        }
        self.ident().map(OptionAtom::Identifier)
    }

    fn option_value(&mut self) -> Result<OptionValue> {
        if self.eat("(") {
            let values = if self.at(")") {
                Vec::new()
            } else {
                self.list(Self::option_atom)?
            };
            self.expect(")")?;
            Ok(OptionValue::List(values))
        } else {
            self.option_atom().map(OptionValue::Scalar)
        }
    }

    pub(super) fn option_list(&mut self) -> Result<Vec<SqlOption>> {
        self.expect("(")?;
        if self.eat(")") {
            return Ok(Vec::new());
        }
        let options = self.list(|p| {
            let start = p.pos;
            let mut key = if p.peek().is_some_and(|t| t.is_option_string()) {
                p.string_literal()?.value
            } else {
                p.ident()?.value
            };
            if p.eat(".") {
                let name = p.ident()?;
                key.push('.');
                key.push_str(&name.to_string());
            }
            if key.eq_ignore_ascii_case("partition") && p.eat("BY") {
                key = "partition_by".into();
            }
            let equals = p.eat("=");
            let value = if !equals && (p.at(")") || p.at(",")) {
                OptionValue::Flag
            } else {
                p.option_value()?
            };
            Ok(SqlOption {
                key,
                value,
                span: p.span_from(start),
            })
        })?;
        self.expect(")")?;
        Ok(options)
    }

    fn column_def(
        &mut self,
        name: Ident,
        overrides: &mut Vec<ColumnOverride>,
    ) -> Result<ColumnDef> {
        let data_type = self.ty()?;
        let mut nullable = true;
        loop {
            if self.eat("NOT") {
                self.expect("NULL")?;
                nullable = false;
            } else if self.eat("NULL") {
                nullable = true;
            } else if self.at("ENCODING") || self.at("COMPRESSION") {
                let start = self.pos;
                let setting = if self.eat("ENCODING") {
                    ColumnSetting::Encoding
                } else {
                    self.expect("COMPRESSION")?;
                    ColumnSetting::Compression
                };
                let value = self.string_literal()?.value;
                overrides.push(ColumnOverride {
                    column: name.clone(),
                    setting,
                    value,
                    span: self.span_from(start),
                });
            } else {
                break;
            }
        }
        Ok(ColumnDef {
            name,
            data_type,
            nullable,
        })
    }

    fn create_body(
        &mut self,
        or_replace: bool,
        temporary: bool,
        iceberg: bool,
        if_not_exists: bool,
    ) -> Result<ParsedCreate> {
        let (_, table_name) = self.object_name_parts()?;
        if table_name.is_empty() {
            return Err(self.error("CREATE TABLE requires a non-empty table name"));
        }
        let mut column_overrides = Vec::new();
        let declared = if self.eat("(") {
            let columns = self.list(|p| {
                let name = p.ident()?;
                p.column_def(name, &mut column_overrides)
            })?;
            self.expect(")")?;
            Some(columns)
        } else {
            None
        };
        let storage_start = self.pos;
        let mut options = Vec::new();
        let mut partition_columns = Vec::new();
        loop {
            let start = self.pos;
            if self.eat("OPTIONS") || self.eat("WITH") || self.eat("TBLPROPERTIES") {
                options.extend(self.option_list()?);
                continue;
            }
            let (key, value) = if self.eat("LOCATION") {
                (
                    "location",
                    OptionValue::Scalar(OptionAtom::String(self.string_literal()?.value)),
                )
            } else if self.at("USING") || self.at("STORED") {
                if !self.eat("USING") {
                    self.expect("STORED")?;
                    self.expect("AS")?;
                }
                ("format", OptionValue::Scalar(self.option_atom()?))
            } else if self.eat("PARTITION") || self.eat("PARTITIONED") {
                self.expect("BY")?;
                let value = if self.eat("(") {
                    let mut columns = Vec::new();
                    if !self.at(")") {
                        columns = self.list(|p| {
                            let atom = p.option_atom()?;
                            if !p.at(",") && !p.at(")") {
                                let OptionAtom::Identifier(name) = &atom else {
                                    return Err(p.error(
                                        "Expected a partition column identifier before its type",
                                    ));
                                };
                                partition_columns
                                    .push(p.column_def(name.clone(), &mut column_overrides)?);
                            }
                            Ok(atom)
                        })?;
                    }
                    self.expect(")")?;
                    OptionValue::List(columns)
                } else {
                    self.option_value()?
                };
                ("partition_by", value)
            } else {
                break;
            };
            options.push(SqlOption {
                key: key.into(),
                value,
                span: self.span_from(start),
            });
        }
        let storage_span = (self.pos != storage_start).then(|| self.span_from(storage_start));
        let source = if self.eat("AS") {
            CreateSource::Query(Box::new(self.query()?), declared)
        } else {
            CreateSource::Columns(
                declared.ok_or_else(|| self.error("CREATE TABLE expects columns or AS query"))?,
            )
        };
        Ok(ParsedCreate {
            temporary,
            table_name,
            source,
            partition_columns,
            storage_span,
            options,
            iceberg,
            column_overrides,
            or_replace,
            if_not_exists,
        })
    }
}
