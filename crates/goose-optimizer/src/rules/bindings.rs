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

//! Positional column binding and expression identity for optimizer rewrites.
use std::collections::HashMap;

use goose_ir::ColumnId;
use goose_ir::ColumnKey;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::Transformed;
use goose_ir::col_with_id;
use goose_ir::combine_conjunction;
use goose_ir::transform_expr_up_infallible;
use goose_ir::transform_expr_up_opt;
use goose_ir::transform_plan_exprs_opt;

pub(super) fn column_key(e: &Expr) -> Option<ColumnKey> {
    if let Expr::Column { id, name, .. } = e {
        Some(ColumnKey::from_column(*id, name))
    } else {
        None
    }
}

pub(super) fn unalias(e: &Expr) -> &Expr {
    if let Expr::Alias { expr, .. } = e {
        expr
    } else {
        e
    }
}

pub(super) fn expr_has_subquery_or_outer(expr: &Expr) -> bool {
    expr.any_expr(&mut |node| {
        matches!(
            node,
            Expr::Exists { .. }
                | Expr::InSubquery { .. }
                | Expr::ScalarSubquery(_)
                | Expr::OuterColumn { .. }
        )
    })
}

pub(super) fn wrap_filter(input: LogicalPlan, predicates: Vec<Expr>) -> LogicalPlan {
    match combine_conjunction(predicates) {
        Some(predicate) => LogicalPlan::Filter {
            input: Box::new(input),
            predicate,
        },
        None => input,
    }
}

pub(super) fn push_child_filter(child: &mut LogicalPlan, predicates: Vec<Expr>) -> bool {
    let Some(predicate) = combine_conjunction(predicates) else {
        return false;
    };
    let inner = child.take();
    *child = LogicalPlan::Filter {
        input: Box::new(inner),
        predicate,
    };
    true
}

pub(super) fn substitute_by_key(
    expr: Expr,
    replacements: &HashMap<ColumnKey, Expr>,
    fallback_name: bool,
) -> Expr {
    if replacements.is_empty() {
        return expr;
    }
    transform_expr_up_infallible(expr, &mut |e| {
        if let Expr::Column { id, name, .. } = &e {
            let key = ColumnKey::from_column(*id, name);
            let found = replacements.get(&key).or_else(|| {
                fallback_name
                    .then(|| replacements.get(&ColumnKey::Name(name.clone())))
                    .flatten()
            });
            if let Some(replacement) = found {
                return Transformed::yes(replacement.clone());
            }
        }
        Transformed::no(e)
    })
    .data
}

pub(super) use goose_ir::properties::column_slot as slot;

pub(super) fn map_columns(e: &Expr, mut map: impl FnMut(&Expr) -> Option<Expr>) -> Option<Expr> {
    transform_expr_up_opt(e.clone(), &mut |e| match &e {
        Expr::Column { .. } => Some(Transformed::yes(map(&e)?)),
        Expr::OuterColumn { .. }
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::ScalarSubquery(_)
        | Expr::WindowFunction(_) => None,
        _ => Some(Transformed::no(e)),
    })
    .map(|r| r.data)
}

/// Canonicalizes column references to dense positional [`ColumnId`] slots (`1..=N`) with empty
/// display names so structural equality never relies on stringified slot indices.
fn canonical_expr(e: &Expr, s: &Schema) -> Option<Expr> {
    let e = map_columns(e, |c| {
        let idx = slot(c, s)?;
        let pos_id = ColumnId(u32::try_from(idx + 1).ok()?);
        Some(col_with_id(
            pos_id,
            None,
            String::new(),
            s.field(idx).data_type.clone(),
        ))
    })?;
    Some(
        transform_expr_up_infallible(e, &mut |mut e| match &mut e {
            Expr::Alias { expr, .. } => Transformed::yes(expr.take()),
            _ => Transformed::no(e),
        })
        .data,
    )
}

/// Ordering by all input fields makes truncation deterministic even with
/// duplicates: equal ordering tuples have identical observable payloads.
fn orders_full_rows(keys: &[SortExpr], input: &Schema) -> bool {
    (0..input.len()).all(|i| keys.iter().any(|s| slot(&s.expr, input) == Some(i)))
}
/// A structural equality key only. Its columns name positions, not SQL identifiers.
pub(super) fn canonical(p: &LogicalPlan) -> Option<LogicalPlan> {
    use LogicalPlan::*;
    let input_schema = match p {
        TableScan(s) if s.limit.is_none() => {
            let mut full = s.schema.clone();
            for f in &mut full.fields {
                if f.qualifier.is_none() {
                    f.qualifier = Some(s.table_name.clone());
                }
            }
            full
        }
        SubqueryAlias { input, .. } => return canonical(input),
        CteRef { .. } | Values { .. } | EmptyRelation { .. } => return Some(p.clone()),
        WithCtes { .. } => return None,
        TopN { input, exprs, .. } if orders_full_rows(exprs, &input.schema()) => input.schema(),
        Limit { input, .. }
            if matches!(&**input, Values { .. } | EmptyRelation { .. })
                || matches!(&**input,Sort{input,exprs} if orders_full_rows(exprs,&input.schema())) =>
        {
            input.schema()
        }
        Sort { input, .. } => input.schema(),
        Filter { input, .. }
        | Project { input, .. }
        | Aggregate { input, .. }
        | Expand { input, .. }
        | Distinct { input }
        | Window { input, .. } => input.schema(),
        Join { left, right, .. } => left.schema().merge(&right.schema()),
        Union { .. } | SetOperation { .. } => Schema::empty(),
        _ => return None,
    };
    let children = p
        .children()
        .into_iter()
        .map(canonical)
        .collect::<Option<Vec<_>>>()?;
    let mut key = p.with_new_children(children).ok()?;
    if let Join { on, filter, .. } = &mut key {
        let Join { left, right, .. } = p else {
            unreachable!()
        };
        let (ls, rs) = (left.schema(), right.schema());
        for (l, r) in on {
            *l = canonical_expr(l, &ls)?;
            *r = canonical_expr(r, &rs)?;
        }
        if let Some(e) = filter {
            *e = canonical_expr(e, &input_schema)?;
        }
    } else {
        key = transform_plan_exprs_opt(key, &mut |e| {
            canonical_expr(&e, &input_schema).map(Transformed::yes)
        })?
        .data;
    }
    if let Window { window_exprs, .. } = &mut key {
        for (i, w) in window_exprs.iter_mut().enumerate() {
            w.output_name = i.to_string();
        }
    }
    if let TableScan(s) = &mut key {
        for (i, f) in s.schema.fields.iter_mut().enumerate() {
            f.id = Some(ColumnId((i + 1) as u32));
        }
        return Some(key);
    }
    let schema = match &mut key {
        Project { schema, .. }
        | Aggregate { schema, .. }
        | Expand { schema, .. }
        | Window { schema, .. }
        | Join { schema, .. }
        | Union { schema, .. }
        | SetOperation { schema, .. } => schema,
        _ => return Some(key),
    };
    for (i, f) in schema.fields.iter_mut().enumerate() {
        f.id = Some(ColumnId((i + 1) as u32));
        f.name.clear();
    }
    Some(key)
}
pub(super) fn total(e: &Expr, s: &Schema) -> bool {
    goose_function::expr_is_infallible(e, Some(s))
}
