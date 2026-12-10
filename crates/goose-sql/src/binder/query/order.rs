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

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::col_with_id;
use goose_ir::next_column_id;
use goose_ir::transform_expr_up_infallible;
use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::Transformed;

use super::transform::reject_unnest;
use crate::binder::expr::SelectAliases;
use crate::binder::scope::BindScope;
use crate::binder::scope::ScopeCol;
use crate::binder::SqlBinder;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::OrderByKind;
use crate::syntax::ast::SelectItem;
use crate::syntax::ast::Value;

pub(super) enum PlannedOrderKey {
    Slot(usize),
    OutExpr(Expr),
}

pub(super) struct OrderPlan {
    pub(super) keys: Vec<(PlannedOrderKey, bool, bool)>,
    pub(super) prospective_slot_by_id: HashMap<ColumnId, usize>,
    pub(super) visible_len: usize,
}

impl SqlBinder<'_> {
    pub(super) fn plan_select_order(
        &mut self,
        order_by: Option<&ast::OrderBy>,
        distinct: bool,
        projection_ast: &[SelectItem],
        (from_scope, from_schema): (&BindScope, &Schema),
        aliases: &SelectAliases,
        proj_exprs: &mut Vec<Expr>,
    ) -> exn::Result<OrderPlan, SqlError> {
        let visible_len = proj_exprs.len();
        let mut keys = Vec::new();
        let mut prospective_slot_by_id = HashMap::new();

        if let Some((asc, nulls_first)) = order_by.and_then(order_all_options) {
            keys.extend((0..visible_len).map(|i| (PlannedOrderKey::Slot(i), asc, nulls_first)));
            return Ok(OrderPlan {
                keys,
                prospective_slot_by_id,
                visible_len,
            });
        }

        let Some(ast::OrderBy {
            kind: OrderByKind::Expressions(order_exprs),
            ..
        }) = order_by
        else {
            return Ok(OrderPlan {
                keys,
                prospective_slot_by_id,
                visible_len,
            });
        };

        let has_star = projection_ast.iter().any(|item| {
            matches!(
                item,
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
            )
        });
        let prospective_out_scope = build_prospective_scope(
            proj_exprs,
            from_scope,
            from_schema,
            &mut prospective_slot_by_id,
        );

        for oe in order_exprs {
            let (asc, nulls_first) = parse_sort_options(&oe.options);

            // 1. Positional ordinal (`ORDER BY 1`, `ORDER BY 2`, ...)
            if let Some(pos) = parse_order_ordinal(&oe.expr, visible_len)? {
                keys.push((PlannedOrderKey::Slot(pos), asc, nulls_first));
                continue;
            }

            // 2. Unambiguous bare SELECT output alias/column name takes precedence over pre-alias
            //    input expressions (e.g. `SELECT a AS x, -a AS a ORDER BY a`).
            if matches!(&oe.expr.kind, ExprKind::Identifier(_)) {
                if let Some(bound) =
                    self.bind_order_output(&oe.expr, (&prospective_out_scope, from_scope))?
                {
                    if !bound.contains_aggregate()
                        && !bound.contains_window()
                        && !bound.contains_grouping()
                    {
                        keys.push((PlannedOrderKey::OutExpr(bound), asc, nulls_first));
                        continue;
                    }
                }
            }

            // 3. Exact AST match to a visible SELECT item
            let projected = if has_star || matches!(&oe.expr.kind, ExprKind::Value(_)) {
                None
            } else {
                projection_ast.iter().position(|item| match item {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        *e == oe.expr
                    }
                    _ => false,
                })
            };
            if let Some(idx) = projected {
                keys.push((PlannedOrderKey::Slot(idx), asc, nulls_first));
                continue;
            }

            // 4. General expression over visible SELECT outputs (including aliases)
            if let Some(bound) =
                self.bind_order_output(&oe.expr, (&prospective_out_scope, from_scope))?
            {
                if !bound.contains_aggregate()
                    && !bound.contains_window()
                    && !bound.contains_grouping()
                    && !bound.contains_unnest()
                {
                    keys.push((PlannedOrderKey::OutExpr(bound), asc, nulls_first));
                    continue;
                }
            }

            // 5. Hidden ORDER BY key (only allowed without SELECT DISTINCT)
            if !distinct {
                let hidden = self.bind_expr_with_aliases(&oe.expr, from_scope, aliases)?;
                reject_unnest(&hidden, "ORDER BY")?;
                let alias = self.next_unique_col("order");
                let slot = proj_exprs.len();
                proj_exprs.push(hidden.alias(alias));
                keys.push((PlannedOrderKey::Slot(slot), asc, nulls_first));
            } else {
                let ir = self.bind_expr(&oe.expr, &prospective_out_scope)?;
                check_order_expr(ir)?;
                exn::bail!(SqlError::invalid_sql(
                    "Could not resolve ORDER BY expression"
                ));
            }
        }

        Ok(OrderPlan {
            keys,
            prospective_slot_by_id,
            visible_len,
        })
    }

    pub(super) fn apply_planned_order(
        &self,
        mut plan: LogicalPlan,
        mut out_scope: BindScope,
        order: OrderPlan,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        if order.keys.is_empty() {
            return Ok((plan, out_scope));
        }

        let mut sort_exprs = Vec::with_capacity(order.keys.len());
        for (key, asc, nulls_first) in order.keys {
            let ir = match key {
                PlannedOrderKey::Slot(idx) => {
                    let c = &out_scope.cols[idx];
                    col_with_id(c.id, None, &c.ir_name, c.data_type.clone())
                }
                PlannedOrderKey::OutExpr(expr) => {
                    transform_expr_up_infallible(expr, &mut |e| {
                        if let Expr::Column { id, .. } = &e {
                            if let Some(&slot) = order.prospective_slot_by_id.get(id) {
                                let c = &out_scope.cols[slot];
                                return Transformed::yes(col_with_id(
                                    c.id,
                                    None,
                                    &c.ir_name,
                                    c.data_type.clone(),
                                ));
                            }
                        }
                        Transformed::no(e)
                    })
                    .data
                }
            };
            sort_exprs.push(SortExpr::new(check_order_expr(ir)?, asc, nulls_first));
        }
        plan = LogicalPlan::Sort {
            input: Box::new(plan),
            exprs: sort_exprs,
        };

        if out_scope.cols.len() > order.visible_len {
            let full_schema = plan.schema();
            let visible_fields: Vec<Field> = full_schema
                .fields
                .into_iter()
                .take(order.visible_len)
                .collect();
            let exprs: Vec<Expr> = out_scope
                .cols
                .iter()
                .take(order.visible_len)
                .zip(&visible_fields)
                .map(|(c, field)| col_with_id(c.id, None, &c.ir_name, field.data_type.clone()))
                .collect();
            plan = LogicalPlan::Project {
                input: Box::new(plan),
                exprs,
                schema: Schema::new(visible_fields),
            };
            out_scope.cols.truncate(order.visible_len);
        }

        Ok((plan, out_scope))
    }

    pub(in crate::binder) fn bind_order_by(
        &mut self,
        plan: LogicalPlan,
        out_scope: &BindScope,
        order_by: &ast::OrderBy,
    ) -> exn::Result<LogicalPlan, SqlError> {
        if let Some((asc, nulls_first)) = order_all_options(order_by) {
            let exprs = out_scope
                .cols
                .iter()
                .map(|c| {
                    SortExpr::new(
                        col_with_id(c.id, None, &c.ir_name, c.data_type.clone()),
                        asc,
                        nulls_first,
                    )
                })
                .collect();
            return Ok(LogicalPlan::Sort {
                input: Box::new(plan),
                exprs,
            });
        }
        let OrderByKind::Expressions(order_exprs) = &order_by.kind else {
            unreachable!("handled ORDER BY ALL above");
        };

        let mut sort_exprs = Vec::with_capacity(order_exprs.len());
        for oe in order_exprs {
            let (asc, nulls_first) = parse_sort_options(&oe.options);
            let ir = if let Some(pos) = parse_order_ordinal(&oe.expr, out_scope.cols.len())? {
                let c = &out_scope.cols[pos];
                col_with_id(c.id, None, &c.ir_name, c.data_type.clone())
            } else {
                self.bind_expr(&oe.expr, out_scope)?
            };
            sort_exprs.push(SortExpr::new(check_order_expr(ir)?, asc, nulls_first));
        }

        Ok(LogicalPlan::Sort {
            input: Box::new(plan),
            exprs: sort_exprs,
        })
    }

    /// Binds `expr` over the SELECT outputs. A name resolves to an output first, then to
    /// a FROM column and then to an enclosing query. Returns `None` when the expression
    /// reads a FROM column, which the caller binds as a hidden key instead.
    fn bind_order_output(
        &mut self,
        expr: &SqlExpr,
        (out_scope, from_scope): (&BindScope, &BindScope),
    ) -> exn::Result<Option<Expr>, SqlError> {
        if !self.outer_scopes.is_empty() {
            // The FROM columns shadow every enclosing query.
            self.outer_scopes.push(from_scope.clone());
            let shadowed = self.bind_expr(expr, out_scope);
            self.outer_scopes.pop();
            match shadowed {
                Ok(bound) if reads_enclosing_scope(&bound, 1) => return Ok(None),
                Ok(_) => {}
                Err(error) if missing_order_column(&error) => return Ok(None),
                Err(error) => return Err(error),
            }
        }
        match self.bind_expr(expr, out_scope) {
            Ok(bound) => Ok(Some(bound)),
            Err(error) if missing_order_column(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

fn reads_enclosing_scope(expr: &Expr, depth: usize) -> bool {
    expr.any_expr(&mut |e| match e {
        Expr::OuterColumn { depth: d, .. } => *d == depth,
        Expr::ScalarSubquery(plan)
        | Expr::Exists { subquery: plan, .. }
        | Expr::InSubquery { subquery: plan, .. } => {
            let mut names = HashSet::new();
            plan.outer_references(depth + 1, &mut names);
            !names.is_empty()
        }
        _ => false,
    })
}

fn build_prospective_scope(
    proj_exprs: &[Expr],
    from_scope: &BindScope,
    from_schema: &Schema,
    prospective_slot_by_id: &mut HashMap<ColumnId, usize>,
) -> BindScope {
    let mut prospective_cols = Vec::with_capacity(proj_exprs.len());
    let mut repeated_outputs = HashSet::new();
    for (idx, pe) in proj_exprs.iter().enumerate() {
        let temp_id = next_column_id();
        prospective_slot_by_id.insert(temp_id, idx);
        let source_expr = match pe {
            Expr::Alias { expr, .. } => expr.as_ref(),
            expr => expr,
        };
        let label = pe.output_name();
        // A qualified ORDER BY name refers to an input column before a renamed output.
        let shadowed = |src: &ScopeCol| {
            from_scope.cols.iter().any(|c| {
                c.id != src.id
                    && c.qualifier_parts == src.qualifier_parts
                    && c.orig_name.eq_ignore_ascii_case(&label)
            })
        };
        let (qualifier_parts, qualifier_suffixes) = match source_expr {
            Expr::Column { id, name, .. } => {
                let src = if id.is_bound() {
                    from_scope.cols.iter().find(|c| c.id == *id)
                } else {
                    from_scope.cols.iter().find(|c| c.ir_name == *name)
                };
                src.filter(|c| !shadowed(c))
                    .map(|c| (c.qualifier_parts.clone(), c.qualifier_suffixes))
                    .unwrap_or_default()
            }
            _ => (Vec::new(), false),
        };
        if !repeated_outputs.insert((label.clone(), source_expr)) {
            continue;
        }
        prospective_cols.push(ScopeCol {
            id: temp_id,
            qualified_only: false,
            hidden: false,
            qualifier_parts,
            qualifier_suffixes,
            orig_name: label.clone(),
            ir_name: label,
            data_type: pe.get_type(),
            nullable: pe.nullable(from_schema),
        });
    }
    BindScope {
        cols: prospective_cols,
    }
}

fn parse_sort_options(options: &ast::OrderByOptions) -> (bool, bool) {
    let asc = match &options.sort {
        Some(ast::OrderBySort::Desc) => false,
        Some(ast::OrderBySort::Asc) | None => true,
    };
    (asc, options.nulls_first.unwrap_or(false))
}

fn parse_order_ordinal(expr: &SqlExpr, len: usize) -> exn::Result<Option<usize>, SqlError> {
    let ExprKind::Value(v) = &expr.kind else {
        return Ok(None);
    };
    let Value::Number(raw) = &v.value else {
        return Ok(None);
    };
    if !raw.bytes().all(|c| c.is_ascii_digit()) {
        return Ok(None);
    }
    let pos = raw
        .parse::<usize>()
        .ok()
        .and_then(|n| n.checked_sub(1))
        .filter(|&n| n < len)
        .ok_or_else(|| SqlError::invalid_sql("ORDER BY ordinal is outside the SELECT list"))?;
    Ok(Some(pos))
}

fn missing_order_column(error: &SqlError) -> bool {
    error.code == goose_ir::ErrorCode::InvalidSql
        && error.message.starts_with("Column '")
        && error.message.contains(" not found in scope [")
}

fn order_all_options(order: &ast::OrderBy) -> Option<(bool, bool)> {
    match &order.kind {
        OrderByKind::All(options) => Some(parse_sort_options(options)),
        OrderByKind::Expressions(_) => None,
    }
}

fn check_order_expr(expr: Expr) -> exn::Result<Expr, SqlError> {
    reject_unnest(&expr, "ORDER BY")?;
    if expr.contains_grouping() {
        exn::bail!(SqlError::invalid_sql(
            "ORDER BY GROUPING requires a grouped SELECT expression"
        ));
    }
    if expr.contains_window() {
        exn::bail!(SqlError::invalid_sql(
            "ORDER BY window function must be included in the SELECT at this query level"
        ));
    }
    Ok(expr)
}
