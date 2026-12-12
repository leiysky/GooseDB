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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use crate::SqlError;
use crate::syntax::catalog::CatalogCommand;
pub use crate::syntax::catalog::ContextOptions;
pub use crate::syntax::catalog::ContextStatement;
pub use crate::syntax::catalog::ContextTarget;
pub use crate::syntax::catalog::OptimizeKind;
use crate::syntax::ddl::OptionValue;

impl ContextStatement {
    pub fn allowed_read_only(&self) -> bool {
        matches!(
            self,
            Self::ShowDatabases | Self::ShowSchemas { .. } | Self::ShowTablesFrom { .. }
        )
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
            Self::RegisterTable { .. } => vec![text("table_name"), text("table_uuid")],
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

fn catalog_name(id: crate::syntax::ast::Ident) -> exn::Result<String, SqlError> {
    if id.value.is_empty() {
        exn::bail!(SqlError::invalid_sql("Session identifiers cannot be empty").with_span(id.span));
    }
    Ok(super::declared_name(&id))
}

impl CatalogCommand {
    pub(crate) fn bind(self) -> exn::Result<ContextStatement, SqlError> {
        Ok(match self {
            Self::ShowDatabases => ContextStatement::ShowDatabases,
            Self::ShowSchemas { database } => ContextStatement::ShowSchemas {
                database: database.map(catalog_name).transpose()?,
            },
            Self::ShowTablesFrom {
                database,
                namespace,
            } => ContextStatement::ShowTablesFrom {
                database: catalog_name(database)?,
                namespace: namespace.map(catalog_name).transpose()?,
            },
            Self::RegisterTable { name, location } => ContextStatement::RegisterTable {
                name: name
                    .into_iter()
                    .map(catalog_name)
                    .collect::<exn::Result<_, _>>()?,
                location,
            },
            Self::Optimize {
                kind,
                target,
                options,
            } => {
                let mut map = ContextOptions::new();
                for option in options {
                    let key = option.key_text().to_ascii_lowercase();
                    let value = match option.value {
                        OptionValue::Flag => "true".to_owned(),
                        OptionValue::Scalar(value) => value.into_text(),
                        OptionValue::List(values) => values
                            .into_iter()
                            .map(|v| v.into_text())
                            .collect::<Vec<_>>()
                            .join(","),
                    };
                    if map.insert(key, value).is_some() {
                        exn::bail!(
                            SqlError::invalid_sql("Duplicate session option")
                                .with_span(option.span)
                        );
                    }
                }
                ContextStatement::Optimize {
                    kind,
                    target: match target {
                        Some(ContextTarget::Location(s)) => Some(ContextTarget::Location(s)),
                        Some(ContextTarget::Name(names)) => Some(ContextTarget::Name(
                            names
                                .into_iter()
                                .map(catalog_name)
                                .collect::<exn::Result<_, _>>()?,
                        )),
                        None => None,
                    },
                    options: map,
                }
            }
        })
    }
}

/// Compatibility API for callers that only inspect catalog statements.
pub fn parse_context_sql(sql: &str) -> exn::Result<Option<ContextStatement>, SqlError> {
    crate::syntax::parser::catalog_command(sql)?
        .map(CatalogCommand::bind)
        .transpose()
        .map_err(|e| super::locate_error(sql, e))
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
    fn register_table_preserves_identifier_components_and_requires_write_access() {
        let sql =
            r#"REGISTER TABLE Lake.sales."Events" USING ICEBERG LOCATION 's3://warehouse/data'"#;
        let Some(ContextStatement::RegisterTable { name, location }) =
            parse_context_sql(sql).unwrap()
        else {
            panic!("expected REGISTER TABLE")
        };
        assert_eq!(name, ["lake", "sales", "Events"]);
        assert_eq!(location, "s3://warehouse/data");
        assert!(crate::validate_read_only_sql(sql).is_err());
        assert!(parse_context_sql("REGISTER TABLE t USING ICEBERG LOCATION").is_err());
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
        assert!(
            parse_context_sql("SHOW TABLES FROM warehouse.analytics")
                .unwrap()
                .is_some()
        );
        assert!(
            parse_context_sql(
                "OPTIMIZE TABLE archive.analytics.events (sort_by (id, day), DRY_RUN true)"
            )
            .unwrap()
            .is_some()
        );
        assert!(
            parse_context_sql("CREATE TABLE t (id INT)")
                .unwrap()
                .is_none()
        );
        assert!(parse_context_sql("DROP SECRET s; SELECT 1").is_err());
        assert!(crate::validate_read_only_sql("SHOW SECRETS").is_err());
        assert!(crate::validate_read_only_sql("ATTACH '/tmp/example'").is_err());
    }
}
