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

use std::time::UNIX_EPOCH;

use goose_ir::DataType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::UntypedExpr;

use super::SelectAliases;
use crate::binder::SqlBinder;
use crate::binder::scope::BindScope;
use crate::binder::scope::IdentRef;
use crate::binder::scope::ResolveError;
use crate::binder::scope::ScopeCol;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::Query;

impl SqlBinder<'_> {
    fn find_column(
        &self,
        scope: &BindScope,
        qualifier: Option<&[IdentRef<'_>]>,
        name: IdentRef<'_>,
    ) -> exn::Result<Option<(ScopeCol, usize)>, SqlError> {
        for (depth, level) in std::iter::once(scope)
            .chain(self.outer_scopes.iter().rev())
            .enumerate()
        {
            match level.resolve(qualifier, name) {
                Ok(col) => return Ok(Some((col, depth))),
                Err(ResolveError::Ambiguous(e)) => exn::bail!(SqlError::ambiguous_column(e)),
                Err(ResolveError::NotFound(_))
                    if qualifier
                        .is_some_and(|q| level.cols.iter().any(|c| c.matches_qualifier(q))) =>
                {
                    break;
                }
                Err(ResolveError::NotFound(_)) => {}
            }
        }
        Ok(None)
    }

    pub(super) fn try_resolve_name_untyped(
        &self,
        scope: &BindScope,
        qualifier: Option<&[IdentRef<'_>]>,
        name: IdentRef<'_>,
        aliases: &SelectAliases,
    ) -> exn::Result<Option<UntypedExpr>, SqlError> {
        if let Some((col, depth)) = self.find_column(scope, qualifier, name)? {
            return Ok(Some(scope_column_expr(col, depth)));
        }
        // Aliases contain already-bound expressions, so substitution cannot recurse.
        if qualifier.is_none() {
            let mut matches = aliases.iter().filter(|(alias, _)| name.matches(alias));
            if let Some((_, expr)) = matches.next() {
                if matches.next().is_some() {
                    exn::bail!(SqlError::ambiguous_column(format!(
                        "Ambiguous SELECT alias '{}'",
                        name.value
                    )));
                }
                return Ok(Some(UntypedExpr::from(expr.clone())));
            }
        }
        Ok(None)
    }

    pub(super) fn resolve_name_untyped(
        &self,
        scope: &BindScope,
        qualifier: Option<&[IdentRef<'_>]>,
        name: IdentRef<'_>,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        self.try_resolve_name_untyped(scope, qualifier, name, aliases)?
            .ok_or_else(|| {
                exn::Exn::new(scope.resolve(qualifier, name).unwrap_err().into_sql_error())
            })
    }

    pub(super) fn lower_compound_identifier(
        &self,
        parts: &[ast::Ident],
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        if parts.len() < 2 {
            exn::bail!(SqlError::invalid_sql("Expected a compound identifier"));
        }
        let identifiers = parts.iter().map(IdentRef::from).collect::<Vec<_>>();
        let mut scalar = None;
        for count in (1..=3.min(parts.len() - 1)).rev() {
            if let Some((col, depth)) =
                self.find_column(scope, Some(&identifiers[..count]), identifiers[count])?
            {
                let rest = &parts[count + 1..];
                if rest.is_empty() {
                    return Ok(scope_column_expr(col, depth));
                }
                if col.data_type == DataType::Variant {
                    return Ok(variant_path(scope_column_expr(col, depth), rest));
                }
                scalar = Some(col);
                break;
            }
        }
        if let Some((col, depth)) = self.find_column(scope, None, identifiers[0])? {
            if col.data_type == DataType::Variant {
                return Ok(variant_path(scope_column_expr(col, depth), &parts[1..]));
            }
            if scalar.is_none() {
                scalar = Some(col);
            }
        }
        if let Some(col) = scalar {
            exn::bail!(SqlError::invalid_sql(format!(
                "Dot access requires a VARIANT column, but '{}' has type {}",
                col.orig_name, col.data_type
            )));
        }
        let (name, qualifier) = identifiers.split_last().expect("compound identifier");
        self.resolve_name_untyped(scope, Some(qualifier), *name, aliases)
    }

    pub(super) fn statement_time_micros(&self) -> exn::Result<i64, SqlError> {
        if let Some(value) = self.statement_time.get() {
            return Ok(value);
        }
        let micros = match goose_ir::GlobalContext::current()
            .now_system_time()
            .duration_since(UNIX_EPOCH)
        {
            Ok(duration) => duration.as_micros() as i128,
            Err(before) => -(before.duration().as_nanos().div_ceil(1_000) as i128),
        };
        let value = i64::try_from(micros)
            .map_err(|_| SqlError::overflow("Current UTC timestamp is out of range"))?;
        self.statement_time.set(Some(value));
        Ok(value)
    }

    pub(super) fn bind_expression_query(
        &self,
        query: &Query,
        scope: &BindScope,
        one_column: bool,
    ) -> exn::Result<Box<LogicalPlan>, SqlError> {
        let mut child = self.child_binder();
        child.outer_scopes.push(scope.clone());
        let plan = child.bind_query(query)?;
        if one_column && plan.schema().len() != 1 {
            exn::bail!(SqlError::invalid_sql(
                "Subquery requires exactly one output column"
            ));
        }
        Ok(Box::new(plan))
    }
}

fn scope_column_expr(col: ScopeCol, depth: usize) -> UntypedExpr {
    if depth == 0 {
        UntypedExpr::Column {
            id: col.id,
            qualifier: None,
            name: col.ir_name,
        }
    } else {
        UntypedExpr::OuterColumn {
            id: col.id,
            qualifier: col.qualifier(),
            name: col.ir_name,
            data_type: col.data_type,
            nullable: col.nullable,
            depth,
        }
    }
}

fn variant_path(root: UntypedExpr, fields: &[ast::Ident]) -> UntypedExpr {
    fields
        .iter()
        .fold(root, |expr, field| UntypedExpr::ScalarFunction {
            func: ScalarFunc::VariantGetField,
            args: vec![
                expr,
                UntypedExpr::Literal(ScalarValue::Utf8(field.value.clone())),
            ],
        })
}
