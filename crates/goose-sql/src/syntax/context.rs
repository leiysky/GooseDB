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

use std::collections::BTreeMap;
use std::fmt;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use crate::syntax::Kind;
use crate::syntax::Token;
use crate::SqlError;

pub type ContextOptions = BTreeMap<String, String>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OptimizeKind {
    Auto,
    Table,
    Database,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ContextTarget {
    Name(Vec<String>),
    Location(String),
}

#[derive(Clone)]
pub enum ContextStatement {
    ShowDatabases,
    ShowSchemas {
        database: Option<String>,
    },
    ShowTablesFrom {
        database: String,
        namespace: Option<String>,
    },
    Optimize {
        kind: OptimizeKind,
        target: Option<ContextTarget>,
        options: ContextOptions,
    },
}

impl fmt::Debug for ContextStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ContextStatement([redacted])")
    }
}

impl ContextStatement {
    pub fn allowed_read_only(&self) -> bool {
        !matches!(self, Self::Optimize { .. })
    }

    pub fn result_schema(&self) -> Schema {
        let text = |name| Field::new(name, DataType::Utf8, false);
        let flag = |name| Field::new(name, DataType::Boolean, false);
        let size = |name| Field::new(name, DataType::Int64, false);
        Schema::new(match self {
            Self::ShowDatabases => vec![
                text("name"),
                text("kind"),
                text("source"),
                flag("read_only"),
                flag("is_default"),
            ],
            Self::ShowSchemas { .. } => vec![text("schema_name"), text("catalog_name")],
            Self::ShowTablesFrom { .. } => vec![text("table_name"), text("namespace")],
            Self::Optimize { .. } => vec![
                text("target"),
                text("kind"),
                size("files_before"),
                size("files_after"),
                size("bytes_before"),
                size("bytes_after"),
                flag("dry_run"),
            ],
        })
    }
}

pub fn parse_context_sql(sql: &str) -> exn::Result<Option<ContextStatement>, SqlError> {
    context_tokens(&crate::syntax::SqlInput::new(sql)?)
}

pub(super) fn context_tokens(
    input: &crate::syntax::SqlInput<'_>,
) -> exn::Result<Option<ContextStatement>, SqlError> {
    let sql = input.sql;
    let mut cursor = Cursor {
        tokens: &input.tokens,
        pos: 0,
    };
    parse_context(&mut cursor).map_err(|err| {
        let span = cursor
            .tokens
            .get(cursor.pos)
            .map(|t| t.span)
            .unwrap_or(crate::SourceSpan {
                start: sql.len(),
                end: sql.len(),
            });
        let diagnostic = (*err).clone().at(sql, span);
        err.raise(diagnostic)
    })
}

fn parse_context(cursor: &mut Cursor<'_>) -> exn::Result<Option<ContextStatement>, SqlError> {
    if cursor.eat_word("CREATE") || cursor.eat_word("DROP") {
        if cursor.eat_word("OR") {
            cursor.eat_word("REPLACE");
        }
        cursor.eat_temp();
        if cursor.eat_word("SECRET") {
            exn::bail!(SqlError::invalid_sql("Declare secrets in a workspace"));
        }
        return Ok(None);
    }
    if cursor.eat_word("ATTACH")
        || cursor.eat_word("DETACH")
        || cursor.eat_word("SET")
        || cursor.eat_word("USE")
    {
        exn::bail!(SqlError::invalid_sql(
            "Configure mounts, settings and the current catalog in a workspace"
        ));
    }
    let result = if cursor.eat_word("OPTIMIZE") {
        let kind = if cursor.eat_word("TABLE") {
            OptimizeKind::Table
        } else if cursor.eat_word("DATABASE") {
            OptimizeKind::Database
        } else {
            OptimizeKind::Auto
        };
        let target = match cursor.peek() {
            Some(t) if t.kind == Kind::String && t.text.starts_with('\'') => {
                cursor.pos += 1;
                Some(ContextTarget::Location(t.value()))
            }
            Some(t) if matches!(t.kind, Kind::Word | Kind::Identifier) => {
                Some(ContextTarget::Name(cursor.qualified(3)?))
            }
            _ => None,
        };
        ContextStatement::Optimize {
            kind,
            target,
            options: cursor.options()?,
        }
    } else if cursor.eat_word("SHOW") {
        if cursor.eat_word("SECRETS") {
            exn::bail!(SqlError::invalid_sql(
                "Inspect redacted secrets in the workspace"
            ))
        } else if cursor.eat_word("DATABASES") || cursor.eat_word("CATALOGS") {
            ContextStatement::ShowDatabases
        } else if cursor.eat_word("SCHEMAS") || cursor.eat_word("NAMESPACES") {
            let database = if cursor.eat_word("FROM") || cursor.eat_word("IN") {
                Some(cursor.identifier()?)
            } else {
                None
            };
            ContextStatement::ShowSchemas { database }
        } else if cursor.eat_word("TABLES") && (cursor.eat_word("FROM") || cursor.eat_word("IN")) {
            let (database, namespace) = cursor.database()?;
            ContextStatement::ShowTablesFrom {
                database,
                namespace,
            }
        } else {
            return Ok(None);
        }
    } else {
        return Ok(None);
    };
    while cursor.eat(";") {}
    if cursor.peek().is_some() {
        exn::bail!(SqlError::invalid_sql(
            "Unexpected tokens after the session statement"
        ));
    }
    Ok(Some(result))
}

struct Cursor<'a> {
    tokens: &'a [Token<'a>],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn peek(&self) -> Option<Token<'a>> {
        self.tokens.get(self.pos).copied()
    }

    fn eat(&mut self, token: &str) -> bool {
        if self.peek().is_some_and(|t| t.text == token) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn eat_word(&mut self, word: &str) -> bool {
        if self.peek().is_some_and(|t| t.word(word)) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn eat_temp(&mut self) {
        if !self.eat_word("TEMP") {
            self.eat_word("TEMPORARY");
        }
    }

    fn identifier(&mut self) -> exn::Result<String, SqlError> {
        let Some(token) = self
            .peek()
            .filter(|t| matches!(t.kind, Kind::Word | Kind::Identifier))
        else {
            exn::bail!(SqlError::invalid_sql("Expected a session identifier"));
        };
        let value = token.value();
        if value.is_empty() {
            exn::bail!(SqlError::invalid_sql("Session identifiers cannot be empty"))
        }
        self.pos += 1;
        Ok(if token.kind == Kind::Word {
            value.to_ascii_lowercase()
        } else {
            value
        })
    }

    fn qualified(&mut self, maximum: usize) -> exn::Result<Vec<String>, SqlError> {
        let mut parts = vec![self.identifier()?];
        while self.eat(".") {
            if parts.len() == maximum {
                exn::bail!(SqlError::invalid_sql(
                    "Too many parts in the session identifier"
                ));
            }
            parts.push(self.identifier()?);
        }
        Ok(parts)
    }

    fn database(&mut self) -> exn::Result<(String, Option<String>), SqlError> {
        let mut parts = self.qualified(2)?.into_iter();
        Ok((parts.next().unwrap(), parts.next()))
    }

    fn scalar(&mut self) -> exn::Result<String, SqlError> {
        let Some(token) = self.peek().filter(|t| {
            matches!(
                t.kind,
                Kind::Word | Kind::Number | Kind::String | Kind::Identifier
            )
        }) else {
            exn::bail!(SqlError::invalid_sql(
                "Expected a scalar session option value"
            ))
        };
        self.pos += 1;
        Ok(token.value())
    }

    fn option_value(&mut self) -> exn::Result<String, SqlError> {
        if self.eat("(") {
            let mut values = vec![self.scalar()?];
            while self.eat(",") {
                values.push(self.scalar()?);
            }
            if !self.eat(")") {
                exn::bail!(SqlError::invalid_sql(
                    "Expected a closing option list delimiter"
                ));
            }
            return Ok(values.join(","));
        }
        self.scalar()
    }

    fn options(&mut self) -> exn::Result<ContextOptions, SqlError> {
        let mut options = ContextOptions::new();
        if !self.eat("(") || self.eat(")") {
            return Ok(options);
        }
        loop {
            let key = self.identifier()?.to_ascii_lowercase();
            let has_equals = self.eat("=");
            let value = if !has_equals && self.peek().is_some_and(|t| matches!(t.text, "," | ")")) {
                "true".into()
            } else {
                self.option_value()?
            };
            if options.insert(key, value).is_some() {
                exn::bail!(SqlError::invalid_sql("Duplicate session option"));
            }
            if self.eat(")") {
                break;
            }
            if !self.eat(",") {
                exn::bail!(SqlError::invalid_sql(
                    "Expected a comma or a closing option delimiter"
                ));
            }
        }
        Ok(options)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn show_catalogs_and_schemas() {
        assert!(matches!(
            parse_context_sql("SHOW CATALOGS").unwrap(),
            Some(ContextStatement::ShowDatabases)
        ));
        for (sql, expected) in [
            ("SHOW SCHEMAS", None),
            ("SHOW SCHEMAS IN Sample", Some("sample")),
            ("SHOW NAMESPACES FROM demo", Some("demo")),
        ] {
            let Some(ContextStatement::ShowSchemas { database }) = parse_context_sql(sql).unwrap()
            else {
                panic!("{sql}")
            };
            assert_eq!(database.as_deref(), expected);
            crate::validate_read_only_sql(sql).unwrap();
        }
        assert!(parse_context_sql("SHOW SCHEMAS FROM").is_err());
        assert!(parse_context_sql("SHOW SCHEMAS IN a.b").is_err());
    }

    #[test]
    fn workspace_changes_are_rejected_as_sql() {
        for sql in [
            "CREATE SECRET token (TYPE bearer)",
            "CREATE OR REPLACE TEMP SECRET t",
            "DROP SECRET x",
            "SHOW SECRETS",
            "ATTACH 'db.goose' AS work",
            "DETACH x",
            "USE sample",
            "SET timezone='UTC'",
        ] {
            assert!(parse_context_sql(sql).is_err(), "{sql}");
            assert!(crate::validate_sql_syntax(sql).is_err(), "{sql}");
        }
        assert!(parse_context_sql("SHOW TABLES FROM warehouse.analytics")
            .unwrap()
            .is_some());
        assert!(parse_context_sql(
            "OPTIMIZE TABLE archive.analytics.events (sort_by (id, day), DRY_RUN true)"
        )
        .unwrap()
        .is_some());
        assert!(parse_context_sql("CREATE TABLE t (id INT)")
            .unwrap()
            .is_none());
        assert!(parse_context_sql("DROP SECRET s; SELECT 1").is_err());
        assert!(crate::validate_read_only_sql("SHOW SECRETS").is_err());
        assert!(crate::validate_read_only_sql("ATTACH '/tmp/example'").is_err());
    }
}
