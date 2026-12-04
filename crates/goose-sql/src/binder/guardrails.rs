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

use crate::error::SqlError;
use crate::syntax::ast::Query;
use crate::syntax::ast::SetExpr;
use crate::syntax::ast::Statement;
pub fn validate_read_only_sql(sql: &str) -> exn::Result<(), SqlError> {
    use super::sample_options::BoundSampleCall;
    let diagnostic = |err: exn::Exn<SqlError>| {
        let mut d = (*err).clone();
        d.locate(sql);
        d.message = format!("Read-only guardrail: {}", d.message);
        err.raise(d)
    };
    let statement = crate::syntax::parser::parse(sql).map_err(diagnostic)?;
    let allowed = match statement {
        Statement::ShowTables | Statement::Describe(_) | Statement::DescribeLocation(_) => true,
        Statement::Sample(call) if call.procedure.writes_tables() => exn::bail!(
            SqlError::invalid_sql("Read-only guardrail: sample loads write tables")
        ),
        Statement::Sample(call) => {
            call.bind().map_err(diagnostic)?;
            true
        }
        Statement::Catalog(c)
            if matches!(
                c.as_ref(),
                crate::syntax::catalog::CatalogCommand::Optimize { .. }
            ) =>
        {
            exn::bail!(SqlError::invalid_sql(
                "Read-only guardrail: session operation cannot be applied"
            ))
        }
        Statement::Catalog(_) => true,
        Statement::Exploratory(p) => is_read_only_query(p.0.input()),
        Statement::Query(q) => is_read_only_query(&q),
        Statement::Explain { statement, .. } => match *statement {
            Statement::Query(q) => is_read_only_query(&q),
            Statement::Sample(call) => {
                matches!(call.bind().map_err(diagnostic)?, BoundSampleCall::Query(_))
            }
            Statement::Exploratory(p) => is_read_only_query(p.0.input()),
            _ => false,
        },
        _ => false,
    };
    if !allowed {
        exn::bail!(SqlError::invalid_sql(
            "Read-only guardrail: expected a query without writes or locks"
        ));
    }
    Ok(())
}

#[stacksafe::stacksafe]
fn is_read_only_query(query: &Query) -> bool {
    query.with.as_ref().is_none_or(|with| {
        with.cte_tables
            .iter()
            .all(|cte| is_read_only_query(&cte.query))
    }) && is_read_only_set_expr(&query.body)
}

#[stacksafe::stacksafe]
fn is_read_only_set_expr(expr: &SetExpr) -> bool {
    match expr {
        SetExpr::Select(_) => true,
        SetExpr::Values(_) => true,
        SetExpr::Query(query) => is_read_only_query(query),
        SetExpr::SetOperation { left, right, .. } => {
            is_read_only_set_expr(left) && is_read_only_set_expr(right)
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::validate_sql_syntax;
    #[test]
    fn from_first_after_query_prefixes() {
        for sql in [
            "EXPLAIN ANALYZE FROM tbl WHERE x = 1",
            "EXPLAIN VERBOSE FROM tbl WHERE x = 1",
            "CREATE TABLE out_table AS FROM tbl WHERE x = 1",
            "WITH c(x) AS (SELECT coalesce((1), 2)) FROM c WHERE x > 0",
        ] {
            validate_sql_syntax(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        }
        assert!(validate_sql_syntax("SELECT (2) FROM a WHERE x IS DISTINCT FROM 3").is_ok());
    }
}
