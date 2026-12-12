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

mod catalog;
mod etl;
mod etl_options;
mod exploratory;
pub use exploratory::DynamicPivot;
mod expr;
mod grouping;
mod guardrails;
mod sources;
pub use sources::StatementSource;
pub use sources::StatementSources;
pub use sources::statement_sources;
mod join;
mod query;
mod sample;
mod sample_options;
mod scan;
mod scope;
#[cfg(test)]
mod test_support;

pub use catalog::ContextOptions;
pub use catalog::ContextStatement;
pub use catalog::ContextTarget;
pub use catalog::OptimizeKind;
pub use catalog::parse_context_sql;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
pub use guardrails::validate_read_only_sql;
pub use sample::load_sample_result_schema;
pub use sample_options::SampleLoadSpec;
use scope::BindScope;

use crate::error::SqlError;
use crate::syntax::ast::Statement;

type BoundSelect = (LogicalPlan, BindScope);

fn locate_error(sql: &str, err: exn::Exn<SqlError>) -> exn::Exn<SqlError> {
    if err.span.is_none() {
        return err;
    }
    let mut diagnostic = (*err).clone();
    diagnostic.locate(sql);
    err.raise(diagnostic)
}

fn declared_name(name: &crate::syntax::ast::Ident) -> String {
    if name.quote_style.is_some() {
        name.value.clone()
    } else {
        name.value.to_ascii_lowercase()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkTableTarget {
    pub path: String,
    pub format: SinkFormat,
    pub partition_by: Vec<String>,
    pub options: goose_ir::SinkOptions,
}

pub trait SchemaProvider {
    /// Checks permission to read a query source before resolving its schema.
    fn validate_source_read(&self) -> exn::Result<(), SqlError> {
        Ok(())
    }

    fn table_schema(&self, name: &str) -> Option<Schema>;

    /// Returns visible table names for diagnostics, without querying remote services.
    fn candidate_table_names(&self, _scope: &[String]) -> Vec<String> {
        Vec::new()
    }

    fn missing_table_message(&self, name: &str) -> String {
        let mut message = format!("Table '{name}' not found");
        if name.len() <= 128 && !name.contains(['/', '\\', ':']) {
            let parts: Vec<_> = name.split('.').map(str::to_owned).collect();
            let names = self.candidate_table_names(&parts);
            if let Some(candidate) = scope::suggest_name(name, names.iter().map(String::as_str)) {
                message.push_str(&format!(". Did you mean '{candidate}'?"));
            }
        }
        message
    }

    /// Validates mount-level write access before planning a named table mutation.
    fn validate_table_write(&self, _name: &str, _temporary: bool) -> exn::Result<(), SqlError> {
        Ok(())
    }

    /// Returns whether a custom storage driver is registered for SQL reads and writes.
    fn has_custom_format(&self, _name: &str) -> bool {
        false
    }

    /// Returns the SQL for a built-in dataset query.
    fn sample_query(&self, _dataset: &str, _query_nr: i32) -> exn::Result<&'static str, SqlError> {
        exn::bail!(SqlError::invalid_sql(
            "Built-in sample queries are not enabled on this schema provider"
        ));
    }

    /// Returns the built-in dataset's table roster when sample datasets are enabled.
    fn sample_dataset_tables(
        &self,
        _dataset: &str,
    ) -> exn::Result<Option<&'static [&'static str]>, SqlError> {
        Ok(None)
    }

    /// Fallible schema lookup used during SQL binding so ad-hoc remote object-storage URIs
    /// (`SELECT * FROM 's3://...'`) surface real auth/transport errors instead of misreporting
    /// "Table not found".
    fn table_schema_checked(&self, name: &str) -> exn::Result<Option<Schema>, SqlError> {
        Ok(self.table_schema(name))
    }

    /// Checks whether a table exists in the catalog, independently of ad-hoc path reads.
    fn catalog_table_exists(&self, name: &str) -> exn::Result<bool, SqlError> {
        self.table_schema_checked(name)
            .map(|schema| schema.is_some())
    }

    /// Returns the columns that may be addressed by an explicit scan projection.
    fn table_scan_schema_checked(&self, name: &str) -> exn::Result<Option<Schema>, SqlError> {
        self.table_schema_checked(name)
    }

    fn discover_pivot_values(
        &self,
        _plan: LogicalPlan,
    ) -> exn::Result<Vec<goose_ir::ScalarValue>, SqlError> {
        exn::bail!(SqlError::invalid_sql(
            "Dynamic PIVOT requires a query executor"
        ));
    }

    /// Resolves an existing registered table's physical storage target for `INSERT INTO` / `INSERT
    /// OVERWRITE`.
    fn sink_target(&self, _name: &str) -> Option<SinkTableTarget> {
        None
    }

    fn sink_target_checked(&self, name: &str) -> exn::Result<Option<SinkTableTarget>, SqlError> {
        Ok(self.sink_target(name))
    }

    /// Resolves a default storage path for `CREATE [OR REPLACE] TABLE <name> AS <query>` when
    /// `LOCATION` is omitted.
    fn default_table_format(&self) -> Option<SinkFormat> {
        None
    }

    /// Resolves the storage format for an implicit target, including a qualified mount name.
    fn default_table_format_for(&self, _name: &str) -> Option<SinkFormat> {
        self.default_table_format()
    }

    /// Pins the publication authority for a named write to a mounted Iceberg directory.
    fn iceberg_catalog_for_create(
        &self,
        _name: &str,
        _location: &str,
        _format: &SinkFormat,
        _replace: bool,
    ) -> exn::Result<Option<goose_ir::plan::IcebergCatalogWrite>, SqlError> {
        Ok(None)
    }

    fn default_table_location(&self, _name: &str) -> Option<String> {
        None
    }
}

#[derive(Debug, Clone)]
pub enum SqlStatement {
    Context(Box<ContextStatement>),
    Query(LogicalPlan),
    DynamicPivot(Box<DynamicPivot>),
    LoadSample(Box<SampleLoadSpec>),
    Explain {
        plan: LogicalPlan,
        verbose: bool,
        analyze: bool,
    },
    ShowTables,
    DescribeTable {
        table_name: String,
    },
    CreateTable {
        name: String,
        temporary: bool,
        schema: Schema,
        partition_by: Vec<String>,
        location: String,
        format: SinkFormat,
        format_version: u8,
        options: goose_ir::SinkOptions,
        or_replace: bool,
        if_not_exists: bool,
    },
    DropTable {
        name: String,
        temporary: bool,
        if_exists: bool,
        purge: bool,
    },
    NoOp {
        message: String,
    },
}

pub struct SqlBinder<'a> {
    provider: &'a dyn SchemaProvider,
    named_windows: std::collections::HashMap<String, crate::syntax::ast::WindowSpec>,
    ctes: Vec<query::CteScope>,
    alias_counter: std::rc::Rc<std::cell::Cell<usize>>,
    outer_scopes: Vec<BindScope>,
    explain_only: bool,
    sample_fallback_dataset: Option<String>,
    statement_time: std::rc::Rc<std::cell::Cell<Option<i64>>>,
}

impl<'a> SqlBinder<'a> {
    pub fn new(provider: &'a dyn SchemaProvider) -> Self {
        Self {
            provider,
            named_windows: Default::default(),
            ctes: Vec::new(),
            alias_counter: std::rc::Rc::new(std::cell::Cell::new(0)),
            outer_scopes: Vec::new(),
            explain_only: false,
            sample_fallback_dataset: None,
            statement_time: Default::default(),
        }
    }

    fn child_binder(&self) -> Self {
        Self {
            provider: self.provider,
            named_windows: Default::default(),
            ctes: self.ctes.clone(),
            alias_counter: std::rc::Rc::clone(&self.alias_counter),
            outer_scopes: self.outer_scopes.clone(),
            explain_only: self.explain_only,
            sample_fallback_dataset: self.sample_fallback_dataset.clone(),
            statement_time: std::rc::Rc::clone(&self.statement_time),
        }
    }

    fn next_unique_col(&mut self, base: &str) -> String {
        let id = self.alias_counter.get();
        self.alias_counter.set(id + 1);
        format!("__col_{id}_{base}")
    }

    pub fn sql_to_statement(&mut self, sql: &str) -> exn::Result<SqlStatement, SqlError> {
        self.statement_time.set(None);
        self.bind_statement_inner(crate::syntax::parser::parse(sql)?, false)
            .map_err(|error| locate_error(sql, error))
    }

    fn resolve_table_reference(
        &self,
        name: &crate::syntax::ast::ObjectName,
    ) -> exn::Result<String, SqlError> {
        self.resolve_table_reference_parts(
            expr::object_name_str(name),
            scope::fold_unquoted_parts(name),
        )
    }

    fn resolve_table_reference_parts(
        &self,
        exact: String,
        folded: String,
    ) -> exn::Result<String, SqlError> {
        if exact != folded && !self.provider.catalog_table_exists(&exact)? {
            Ok(folded)
        } else {
            Ok(exact)
        }
    }

    fn bind_statement_inner(
        &mut self,
        stmt: Statement,
        explaining: bool,
    ) -> exn::Result<SqlStatement, SqlError> {
        match stmt {
            Statement::Sample(call) => self.bind_sample_call(call),
            Statement::Catalog(command) => Ok(SqlStatement::Context(Box::new(command.bind()?))),
            Statement::DescribeLocation((raw, span)) => {
                let table_name = crate::syntax::quoted_location(&raw).map_err(|e| {
                    let err = (*e).clone().with_span(span);
                    e.raise(err)
                })?;
                Ok(SqlStatement::DescribeTable { table_name })
            }
            Statement::Exploratory(parsed) => {
                let (stmt, tail) = *parsed;
                self.bind_exploratory(stmt, tail)
            }
            Statement::Copy(copy) => self.bind_copy(*copy),
            Statement::CopyFrom(copy) => self.bind_copy_from(*copy),
            Statement::Create(create) => self.bind_create_table(*create, explaining),
            Statement::Query(q) => Ok(SqlStatement::Query(self.bind_query(&q)?)),
            Statement::Insert {
                table,
                columns,
                source,
                overwrite,
            } => Ok(SqlStatement::Query(
                self.bind_insert(&table, &columns, &source, overwrite)?,
            )),
            Statement::ShowTables => Ok(SqlStatement::ShowTables),
            Statement::Describe(table_name) => {
                let name = self.resolve_table_reference(&table_name)?;
                if name.is_empty() {
                    exn::bail!(SqlError::invalid_sql("DESCRIBE requires a table name"));
                }
                Ok(SqlStatement::DescribeTable { table_name: name })
            }
            Statement::Drop {
                names,
                temporary,
                if_exists,
                purge,
            } => self.bind_drop_table(if_exists, &names, purge, temporary),
            Statement::Explain {
                keyword,
                options,
                statement,
            } => {
                match statement.as_ref() {
                    Statement::Sample(call) if call.procedure.writes_tables() => exn::bail!(
                        SqlError::invalid_sql("EXPLAIN cannot be used with sample loads")
                            .with_span(keyword)
                    ),
                    Statement::Create(c)
                        if matches!(c.source, crate::syntax::ddl::CreateSource::Columns(_)) =>
                    {
                        exn::bail!(
                            SqlError::invalid_sql(
                                "EXPLAIN is not supported for empty CREATE TABLE statements"
                            )
                            .with_span(keyword)
                        )
                    }
                    _ => {}
                }
                let prior = self.explain_only;
                self.explain_only |= !options.analyze;
                let inner = self.bind_statement_inner(*statement, true);
                self.explain_only = prior;
                match inner? {
                    SqlStatement::Query(plan) => Ok(SqlStatement::Explain {
                        plan,
                        verbose: options.verbose,
                        analyze: options.analyze,
                    }),
                    SqlStatement::DynamicPivot(mut pivot) => {
                        pivot.explain = Some(options);
                        Ok(SqlStatement::DynamicPivot(pivot))
                    }
                    SqlStatement::Explain { .. } => Err(exn::Exn::new(SqlError::invalid_sql(
                        "Nested EXPLAIN is not supported",
                    ))),
                    _ => Err(exn::Exn::new(SqlError::invalid_sql(
                        "EXPLAIN is only supported for SELECT/VALUES/CTAS/INSERT/COPY statements",
                    ))),
                }
            }
            Statement::Unsupported(message) => Err(SqlError::invalid_sql(message).into()),
        }
    }
}

fn first_word(sql: &str) -> &str {
    crate::strip_leading_sql_comments(sql)
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or_default()
}

/// Checks one statement's grammar without looking up tables or binding parameters.
pub fn validate_sql_syntax(sql: &str) -> exn::Result<(), SqlError> {
    if crate::strip_leading_sql_comments(sql).trim().is_empty() {
        return Ok(());
    }
    crate::syntax::parser::parse(sql).map(drop)
}

/// Returns whether execution would mutate session-local temporary tables.
/// Classification only. The binder reports invalid options when the statement is submitted.
pub fn mutates_temp_tables(sql: &str) -> bool {
    match crate::syntax::parser::parse(sql) {
        Ok(Statement::Sample(call)) => {
            matches!(call.bind(), Ok(sample_options::BoundSampleCall::Load(spec)) if spec.temporary || spec.format == Some(SinkFormat::Memory))
        }
        Ok(Statement::Create(create)) => create.temporary,
        Ok(Statement::Drop { temporary, .. }) => temporary,
        _ => false,
    }
}
