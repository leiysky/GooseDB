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

//! SQL parser and binder lowering queries, CTEs, windows, `ROLLUP`/`CUBE`/`GROUPING SETS`,
//! `VARIANT` expressions, zero-catalog URI/table-function scans, `COPY TO/FROM`, `CTAS`, and
//! catalog DDL through `goose-function::type_check` into typed `goose-ir` plans.

pub mod binder;
pub mod error;
mod parameters;
mod split;
mod syntax;

pub use binder::ContextOptions;
pub use binder::ContextStatement;
pub use binder::ContextTarget;
pub use binder::DynamicPivot;
pub use binder::OptimizeKind;
pub use binder::SampleLoadSpec;
pub use binder::SchemaProvider;
pub use binder::SinkTableTarget;
pub use binder::SqlBinder;
pub use binder::SqlStatement;
pub use binder::StatementSource;
pub use binder::StatementSources;
pub use binder::load_sample_result_schema;
pub use binder::mutates_temp_tables;
pub use binder::parse_context_sql;
pub use binder::statement_sources;
pub use binder::validate_read_only_sql;
pub use binder::validate_sql_syntax;
pub use error::SqlError;
pub use goose_function::temporal::parse_timestamp_literal;
pub use parameters::BoundSql;
pub use parameters::bind_named_literals;
pub use parameters::bind_named_literals_mapped;
pub use parameters::bind_positional_literals;
pub use parameters::max_positional_parameter;
pub use split::split_sql_prefix;
pub use split::split_sql_statement_ranges;
pub use split::split_sql_statements;
pub use split::strip_leading_sql_comments;
pub use syntax::SourceSpan;

pub fn sql_to_plan(
    sql: &str,
    provider: &dyn SchemaProvider,
) -> exn::Result<SqlStatement, SqlError> {
    let mut binder = SqlBinder::new(provider);
    binder.sql_to_statement(sql)
}

#[cfg(test)]
mod tests;
