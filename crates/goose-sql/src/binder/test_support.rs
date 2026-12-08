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

//! Shared fixtures for binder unit tests.

use std::collections::HashMap;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;

use super::SchemaProvider;
use super::SqlStatement;
use crate::sql_to_plan;
use crate::SqlError;

pub(super) struct TestCatalog(HashMap<String, Schema>);

impl SchemaProvider for TestCatalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.0.get(name).cloned()
    }
}

/// Tables `t(a BIGINT NOT NULL, b VARCHAR, c INT)`, `u(k BIGINT NOT NULL, d DOUBLE, b VARCHAR)`,
/// `w(a INT, b VARCHAR NOT NULL, e BOOLEAN)` and `v(x INT)`.
pub(super) fn catalog() -> TestCatalog {
    let table = |fields: &[(&str, DataType, bool)]| {
        Schema::new(
            fields
                .iter()
                .map(|(name, data_type, nullable)| Field::new(*name, data_type.clone(), *nullable))
                .collect(),
        )
    };
    TestCatalog(HashMap::from([
        (
            "t".to_owned(),
            table(&[
                ("a", DataType::Int64, false),
                ("b", DataType::Utf8, true),
                ("c", DataType::Int32, true),
            ]),
        ),
        (
            "u".to_owned(),
            table(&[
                ("k", DataType::Int64, false),
                ("d", DataType::Float64, true),
                ("b", DataType::Utf8, true),
            ]),
        ),
        (
            "w".to_owned(),
            table(&[
                ("a", DataType::Int32, true),
                ("b", DataType::Utf8, false),
                ("e", DataType::Boolean, true),
            ]),
        ),
        ("v".to_owned(), table(&[("x", DataType::Int32, true)])),
    ]))
}

/// Binds a query against [`catalog`] and panics on failure.
pub(super) fn bind(sql: &str) -> LogicalPlan {
    match sql_to_plan(sql, &catalog()) {
        Ok(SqlStatement::Query(plan)) => plan,
        Ok(other) => panic!("{sql}: expected a query, got {other:?}"),
        Err(error) => panic!("{sql}: {error:?}"),
    }
}

/// Binds a statement against [`catalog`] and returns the error it must raise.
pub(super) fn bind_error(sql: &str) -> SqlError {
    match sql_to_plan(sql, &catalog()) {
        Ok(statement) => panic!("{sql}: expected an error, got {statement:?}"),
        Err(error) => (*error).clone(),
    }
}

/// Returns the first node in pre-order that satisfies `predicate`.
pub(super) fn find_plan<'a>(
    plan: &'a LogicalPlan,
    predicate: &dyn Fn(&LogicalPlan) -> bool,
) -> Option<&'a LogicalPlan> {
    if predicate(plan) {
        return Some(plan);
    }
    plan.children()
        .into_iter()
        .find_map(|child| find_plan(child, predicate))
}

/// Name and type of every column an expression references, in visiting order.
pub(super) fn columns(expr: &Expr) -> Vec<(String, DataType)> {
    let mut out = Vec::new();
    expr.any_expr(&mut |e| {
        if let Expr::Column {
            name, data_type, ..
        } = e
        {
            out.push((name.clone(), data_type.clone()));
        }
        false
    });
    out
}
