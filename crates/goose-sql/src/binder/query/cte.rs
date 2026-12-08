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

use std::cell::OnceCell;
use std::collections::HashSet;
use std::rc::Rc;

use goose_ir::CteDef;
use goose_ir::LogicalPlan;
use goose_ir::Schema;

use super::allocate_cte_id;
use crate::binder::declared_name;
use crate::binder::scan::rename_table_columns;
use crate::binder::scope::IdentRef;
use crate::binder::SqlBinder;
use crate::error::SqlError;
use crate::syntax::ast;

struct Definition {
    name: String,
    syntax: ast::Cte,
    bound: OnceCell<Vec<CteDef>>,
}

/// A definition sees earlier siblings and the outer columns visible at its declaration.
#[derive(Clone)]
pub(in crate::binder) struct CteScope {
    definitions: Rc<Vec<Definition>>,
    visible: usize,
    outer_depth: usize,
}

impl SqlBinder<'_> {
    pub(super) fn bind_with(
        &mut self,
        query: &ast::Query,
        ctes: &[ast::Cte],
        sites: super::OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let mut names = HashSet::new();
        let mut defs = Vec::with_capacity(ctes.len());
        for cte in ctes {
            let name = declared_name(&cte.alias.name);
            if !names.insert(name.clone()) {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Duplicate CTE name '{name}'"
                )));
            }
            defs.push(Definition {
                name,
                syntax: cte.clone(),
                bound: OnceCell::new(),
            });
        }
        self.ctes.push(CteScope {
            definitions: Rc::new(defs),
            visible: ctes.len(),
            outer_depth: self.outer_scopes.len(),
        });
        let body = self.bind_query_body(query, sites);
        let scope = self.ctes.pop().expect("active WITH scope");
        let mut body = body?;
        // Only this frame owns its definitions once its consumers have finished binding.
        let defs = Rc::try_unwrap(scope.definitions)
            .unwrap_or_else(|_| unreachable!("WITH frame escaped binding"));
        let mut ctes: Vec<_> = defs
            .into_iter()
            .filter_map(|d| d.bound.into_inner())
            .flatten()
            .collect();
        if ctes.is_empty() {
            return Ok(body);
        }
        if let LogicalPlan::WithCtes {
            ctes: inner,
            body: input,
        } = &mut body
        {
            ctes.append(inner);
            body = input.take();
        }
        Ok(LogicalPlan::WithCtes {
            ctes,
            body: Box::new(body),
        })
    }

    pub(in crate::binder) fn bound_ctes(&self) -> Vec<CteDef> {
        self.ctes
            .iter()
            .flat_map(|scope| scope.definitions[..scope.visible].iter())
            .filter_map(|def| def.bound.get())
            .flatten()
            .cloned()
            .collect()
    }

    #[stacksafe::stacksafe]
    pub(in crate::binder) fn resolve_cte(
        &self,
        name: IdentRef<'_>,
    ) -> exn::Result<Option<(String, u64, Schema)>, SqlError> {
        for (depth, scope) in self.ctes.iter().enumerate().rev() {
            let mut matches = scope.definitions[..scope.visible]
                .iter()
                .enumerate()
                .filter(|(_, def)| name.matches(&def.name));
            let Some((index, def)) = matches.next() else {
                continue;
            };
            if matches.next().is_some() {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Ambiguous CTE name '{}'",
                    name.value
                )));
            }
            if def.bound.get().is_none() {
                let mut child = self.child_binder();
                child.ctes.truncate(depth + 1);
                child.ctes[depth].visible = index;
                child.outer_scopes.truncate(scope.outer_depth);
                let mut plan = child.bind_query(&def.syntax.query)?;
                let mut definitions = Vec::new();
                if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
                    definitions.append(ctes);
                    plan = body.take();
                }
                let plan = rename_table_columns(plan, &def.syntax.alias.columns)?;
                definitions.push(CteDef {
                    materialized: def.syntax.materialized == Some(true),
                    id: allocate_cte_id(),
                    plan,
                });
                def.bound
                    .set(definitions)
                    .expect("bound once per declaration");
            }
            let bound = def.bound.get().unwrap().last().unwrap();
            return Ok(Some((def.name.clone(), bound.id, bound.plan.schema())));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::ErrorCode;

    use super::*;
    use crate::binder::test_support::bind;
    use crate::binder::test_support::bind_error;
    use crate::binder::test_support::find_plan;

    fn definitions(plan: &LogicalPlan) -> &[CteDef] {
        match find_plan(plan, &|p| matches!(p, LogicalPlan::WithCtes { .. })) {
            Some(LogicalPlan::WithCtes { ctes, .. }) => ctes,
            _ => &[],
        }
    }

    fn output_names(plan: &LogicalPlan) -> Vec<String> {
        plan.schema()
            .fields
            .iter()
            .map(|f| f.name.clone())
            .collect()
    }

    #[test]
    fn only_referenced_definitions_are_bound() {
        let plan = bind(
            "WITH unused AS (SELECT x FROM v), y AS (SELECT 1 AS n), \
             z AS (SELECT n + 1 AS m FROM y) SELECT m FROM z",
        );
        let defs = definitions(&plan);
        assert_eq!(defs.len(), 2);
        let mut names: Vec<_> = defs
            .iter()
            .map(|d| d.plan.schema().field(0).name.clone())
            .collect();
        names.sort();
        assert_eq!(names, ["m", "n"]);
        assert_ne!(defs[0].id, defs[1].id);
        assert!(plan.referenced_tables().is_empty());
        // A WITH clause without references leaves the body unwrapped.
        let plan = bind("WITH unused AS (SELECT x FROM v) SELECT a FROM t");
        assert!(definitions(&plan).is_empty());
        assert_eq!(plan.referenced_tables(), ["t"]);
    }

    #[test]
    fn a_definition_sees_earlier_siblings_but_not_itself_or_later_ones() {
        // Inside its own definition, `t` still names the base table.
        let plan = bind("WITH t AS (SELECT a + 1 AS a FROM t) SELECT a FROM t");
        assert_eq!(plan.referenced_tables(), ["t"]);
        assert_eq!(definitions(&plan).len(), 1);
        for sql in [
            "WITH early AS (SELECT * FROM late), late AS (SELECT 1 AS n) SELECT * FROM early",
            "WITH selfref AS (SELECT * FROM selfref) SELECT * FROM selfref",
        ] {
            assert_eq!(bind_error(sql).code, ErrorCode::TableNotFound, "{sql}");
        }
    }

    #[test]
    fn names_fold_unless_quoted_and_inner_scopes_shadow_outer_ones() {
        let error = bind_error("WITH x AS (SELECT 1 AS n), X AS (SELECT 2 AS n) SELECT n FROM x");
        assert_eq!(
            (error.code, error.message.as_str()),
            (ErrorCode::InvalidSql, "Duplicate CTE name 'x'")
        );
        // A quoted name keeps its case, so it is distinct from the folded one.
        let both = r#"WITH "X" AS (SELECT 1 AS n), x AS (SELECT 'two' AS n)"#;
        let plan = bind(&format!(r#"{both} SELECT n FROM "X""#));
        assert_eq!(plan.schema().field(0).data_type, DataType::Int64);
        // An unquoted reference matches both and is ambiguous.
        let error = bind_error(&format!("{both} SELECT n FROM x"));
        assert_eq!(
            (error.code, error.message.as_str()),
            (ErrorCode::InvalidSql, "Ambiguous CTE name 'x'")
        );
        let plan = bind(
            "WITH x AS (SELECT 1 AS n) \
             SELECT * FROM (WITH x AS (SELECT 'inner' AS s) SELECT s FROM x) q",
        );
        assert_eq!(output_names(&plan), ["s"]);
        let plan = bind("WITH x AS (SELECT 1 AS n) SELECT * FROM (SELECT n FROM x) q");
        assert_eq!(output_names(&plan), ["n"]);
    }

    #[test]
    fn column_alias_lists_rename_a_prefix_of_the_output() {
        let plan = bind(r#"WITH x(p, "Q") AS (SELECT a, b, c FROM t) SELECT * FROM x"#);
        assert_eq!(output_names(&plan), ["p", "Q", "c"]);
        let error = bind_error("WITH x(p, q, r, s) AS (SELECT a, b, c FROM t) SELECT * FROM x");
        assert_eq!(
            (error.code, error.message.as_str()),
            (
                ErrorCode::InvalidSql,
                "Column alias list names 4 columns, but the relation has 3"
            )
        );
    }

    #[test]
    fn materialization_hints_are_recorded() {
        for (hint, materialized) in [
            ("MATERIALIZED", true),
            ("NOT MATERIALIZED", false),
            ("", false),
        ] {
            let plan = bind(&format!(
                "WITH x AS {hint} (SELECT a FROM t) SELECT a FROM x"
            ));
            let defs = definitions(&plan);
            assert_eq!(defs.len(), 1, "{hint}");
            assert_eq!(defs[0].materialized, materialized, "{hint}");
        }
    }

    #[test]
    fn recursive_definitions_are_rejected() {
        for sql in [
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 5) \
             SELECT i FROM n",
            "WITH RECURSIVE n AS (SELECT 1 AS i) SELECT i FROM n",
            "SELECT * FROM (WITH RECURSIVE n AS (SELECT 1 AS i) SELECT i FROM n) q",
            "SELECT (WITH RECURSIVE n AS (SELECT 1 AS i) SELECT i FROM n)",
        ] {
            let error = bind_error(sql);
            assert_eq!(
                (error.code, error.message.as_str()),
                (ErrorCode::InvalidSql, "Recursive CTEs are not supported"),
                "{sql}"
            );
        }
    }
}
