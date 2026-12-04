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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::cast;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::map_expr_children;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;
use goose_ir::transform_plan_up;
use goose_ir::unary;
use goose_ir::ColumnKey;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::WindowExpr;

use super::bind_outer;
use super::conditional;
use super::has_outer;
use super::has_parent_reference;
use super::is_subquery;
use super::project;
use super::restore;
use super::split_correlation_predicates;
use super::substitute;
use super::Kind;
use super::Pulled;
use super::Rewrite;
use crate::rules::bindings::unalias;
use crate::rules::bindings::wrap_filter;

// CASE evaluates arms in order. Drop statically unreachable subqueries before
// lifting them would add an unconditional cardinality check to the input.
fn simplify_case(mut node: Expr) -> Result<Transformed<Expr>, IrError> {
    let Expr::Case {
        operand,
        when_then,
        else_expr,
        data_type,
    } = &mut node
    else {
        return Ok(Transformed::no(node));
    };
    let mut changed = false;
    let mut keep = Vec::new();
    for (when, then) in std::mem::take(when_then) {
        let comparison;
        let guard = if let Some(base) = operand.as_deref() {
            comparison = base.clone().eq(when.clone());
            &comparison
        } else {
            &when
        };
        let guard =
            super::super::constant_folding::fold_expr(guard.clone(), &Schema::empty())?.data;
        match guard {
            Expr::Literal(ScalarValue::Boolean(false) | ScalarValue::Null(_)) => changed = true,
            Expr::Literal(ScalarValue::Boolean(true)) => {
                *else_expr = Some(Box::new(then));
                changed = true;
                break;
            }
            _ => keep.push((when, then)),
        }
    }
    *when_then = keep;
    if when_then.is_empty() {
        let value = else_expr
            .take()
            .map(|v| *v)
            .unwrap_or_else(|| lit(ScalarValue::Null(data_type.clone())));
        return Ok(Transformed::yes(cast(value, data_type.clone())));
    }
    Ok(Transformed {
        data: node,
        transformed: changed,
    })
}

impl Rewrite {
    pub(super) fn plan(&mut self, plan: LogicalPlan) -> Result<LogicalPlan, IrError> {
        transform_plan_up(plan, &mut |mut node| {
            self.reserved
                .extend(node.schema().fields.into_iter().map(|f| f.name));
            let original = node.schema();
            let result = match &mut node {
                LogicalPlan::Join {
                    right, join_type, ..
                } if matches!(
                    join_type,
                    JoinType::Cross | JoinType::Inner | JoinType::Left
                ) && has_parent_reference(right) =>
                {
                    self.lateral(node)?
                }
                LogicalPlan::Filter { input, predicate }
                    if predicate.any_expr(&mut is_subquery) =>
                {
                    let (with, plain): (Vec<_>, _) = split_conjunction(predicate.take())
                        .into_iter()
                        .partition(|e| e.any_expr(&mut is_subquery));
                    let mut base = wrap_filter(input.take(), plain);
                    for mut expr in with {
                        match &mut expr {
                            Expr::Exists { subquery, negated } => {
                                base = self
                                    .attach(
                                        base,
                                        subquery.take(),
                                        Kind::Exists,
                                        *negated,
                                        None,
                                        true,
                                    )?
                                    .0;
                            }
                            Expr::InSubquery {
                                expr,
                                subquery,
                                negated: false,
                            } => {
                                let probe = self.expr(expr.take(), &mut base)?;
                                base = self
                                    .attach(
                                        base,
                                        subquery.take(),
                                        Kind::In,
                                        false,
                                        Some(probe),
                                        true,
                                    )?
                                    .0;
                            }
                            _ => {
                                let rewritten = self.expr(expr, &mut base)?;
                                base = wrap_filter(base, vec![rewritten]);
                            }
                        }
                    }
                    restore(base, original)
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    schema,
                } if exprs.iter().any(|e| e.any_expr(&mut is_subquery)) => {
                    let mut base = input.take();
                    let out = std::mem::take(exprs)
                        .into_iter()
                        .map(|e| self.expr(e, &mut base))
                        .collect::<Result<_, _>>()?;
                    LogicalPlan::Project {
                        input: Box::new(base),
                        exprs: out,
                        schema: std::mem::replace(schema, Schema::empty()),
                    }
                }
                LogicalPlan::Unnest {
                    outer_on,
                    input,
                    exprs,
                    fields,
                } if exprs.iter().any(|e| e.any_expr(&mut is_subquery)) => {
                    let mut base = input.take();
                    let original = base.schema();
                    let mut new_exprs = Vec::with_capacity(exprs.len());
                    for expr in std::mem::take(exprs) {
                        new_exprs.push(self.expr(expr, &mut base)?);
                    }
                    let output = LogicalPlan::Unnest {
                        outer_on: outer_on.clone(),
                        input: Box::new(base),
                        exprs: new_exprs,
                        fields: fields.clone(),
                    };
                    // Correlation and scalar-subquery columns are private to the expansion.
                    let mut schema = original;
                    schema.fields.extend(fields.iter().cloned());
                    LogicalPlan::Project {
                        input: Box::new(output),
                        exprs: schema.fields.iter().map(col_ref).collect(),
                        schema,
                    }
                }
                LogicalPlan::Expand {
                    input,
                    projections,
                    schema,
                } if projections
                    .iter()
                    .flatten()
                    .any(|e| e.any_expr(&mut is_subquery)) =>
                {
                    let mut base = input.take();
                    let mut replacements = HashMap::new();
                    for e in projections
                        .iter_mut()
                        .flatten()
                        .filter(|e| e.any_expr(&mut is_subquery))
                    {
                        if !replacements.contains_key(e) {
                            replacements.insert(e.clone(), self.expr(e.clone(), &mut base)?);
                        }
                        *e = replacements[e].clone();
                    }
                    LogicalPlan::Expand {
                        input: Box::new(base),
                        projections: std::mem::take(projections),
                        schema: std::mem::replace(schema, Schema::empty()),
                    }
                }
                LogicalPlan::Window {
                    input,
                    window_exprs,
                    partition_limit,
                    ..
                } if window_exprs
                    .iter()
                    .flat_map(WindowExpr::expressions)
                    .any(|e| e.any_expr(&mut is_subquery)) =>
                {
                    let mut base = input.take();
                    // Shared partition and order keys must keep the same materialized column
                    // across all functions in this stage, including scalar subqueries.
                    let mut keys = HashMap::<Expr, Expr>::new();
                    for window in window_exprs.iter_mut() {
                        for expr in window.expressions_mut() {
                            if expr.any_expr(&mut is_subquery) {
                                if let Some(rewritten) = keys.get(expr) {
                                    *expr = rewritten.clone();
                                } else {
                                    let rewritten = self.expr(expr.clone(), &mut base)?;
                                    let original = std::mem::replace(expr, rewritten.clone());
                                    keys.insert(original, rewritten);
                                }
                            }
                        }
                    }
                    let base_len = base.schema().len();
                    let orig_win_start = original.len().saturating_sub(window_exprs.len());
                    let mut schema =
                        WindowExpr::stage_schema(window_exprs, *partition_limit, &base.schema())?;
                    for (field, orig_f) in schema
                        .fields
                        .get_mut(base_len..)
                        .ok_or_else(|| IrError::invalid_plan("Invalid window output width"))?
                        .iter_mut()
                        .zip(&original.fields[orig_win_start..])
                    {
                        field.id = orig_f.id;
                    }
                    restore(
                        LogicalPlan::Window {
                            input: Box::new(base),
                            window_exprs: std::mem::take(window_exprs),
                            partition_limit: *partition_limit,
                            schema,
                        },
                        original,
                    )
                }
                LogicalPlan::Aggregate {
                    default_groups,
                    input,
                    group_exprs,
                    aggr_exprs,
                    schema,
                } if group_exprs
                    .iter()
                    .chain(aggr_exprs.iter())
                    .any(|e| e.any_expr(&mut is_subquery)) =>
                {
                    let mut base = input.take();
                    let mut rewrite = |xs: Vec<Expr>| {
                        xs.into_iter()
                            .map(|e| self.expr(e, &mut base))
                            .collect::<Result<Vec<_>, _>>()
                    };
                    let group_exprs = rewrite(std::mem::take(group_exprs))?;
                    let aggr_exprs = rewrite(std::mem::take(aggr_exprs))?;
                    LogicalPlan::Aggregate {
                        default_groups: std::mem::take(default_groups),
                        input: Box::new(base),
                        group_exprs,
                        aggr_exprs,
                        schema: std::mem::replace(schema, Schema::empty()),
                    }
                }
                _ => return Ok(Transformed::no(node)),
            };
            self.changed = true;
            Ok(Transformed::yes(result))
        })
        .map(|r| r.data)
    }

    pub(super) fn expr(&mut self, e: Expr, input: &mut LogicalPlan) -> Result<Expr, IrError> {
        self.guarded_expr(e, input, None)
    }

    fn guard_slot(&mut self, input: &mut LogicalPlan, value: Expr) -> Result<Expr, IrError> {
        let mut schema = input.schema();
        let mut exprs: Vec<_> = schema.fields.iter().map(col_ref).collect();
        let value = value.alias(self.fresh());
        let field = value.to_field(&schema)?.with_id(next_column_id());
        let reference = col_ref(&field);
        schema.fields.push(field);
        exprs.push(value);
        *input = LogicalPlan::Project {
            input: Box::new(input.take()),
            exprs,
            schema,
        };
        Ok(reference)
    }

    #[stacksafe::stacksafe]
    fn guarded_expr(
        &mut self,
        e: Expr,
        input: &mut LogicalPlan,
        guard: Option<&Expr>,
    ) -> Result<Expr, IrError> {
        if !e.any_expr(&mut is_subquery) {
            return Ok(e);
        }
        let mut node = simplify_case(e)?.data;
        if let Expr::Case {
            operand,
            when_then,
            else_expr,
            data_type,
        } = &mut node
        {
            // Each mask is always TRUE or FALSE, including a NULL WHEN result.
            // Materializing it once preserves evaluation order across successive joins.
            let base = if let Some(base) = operand.take() {
                let value = self.guarded_expr(*base, input, guard)?;
                let value = match guard {
                    Some(g) => conditional(
                        g.clone(),
                        value.clone(),
                        lit(ScalarValue::Null(value.get_type())),
                    ),
                    None => value,
                };
                Some(self.guard_slot(input, value)?)
            } else {
                None
            };
            let mut remaining = guard.cloned().unwrap_or_else(|| lit(true));
            let mut arms = Vec::new();
            for (when, then) in std::mem::take(when_then) {
                let when = self.guarded_expr(when, input, Some(&remaining))?;
                let condition = match &base {
                    Some(base) => base.clone().eq(when),
                    None => when,
                };
                let matches = conditional(condition, lit(true), lit(false));
                let selected =
                    self.guard_slot(input, conditional(remaining.clone(), matches, lit(false)))?;
                let then = self.guarded_expr(then, input, Some(&selected))?;
                remaining =
                    self.guard_slot(input, remaining.and(unary(UnaryOp::Not, selected.clone())))?;
                arms.push((selected, then));
            }
            let fallback = else_expr
                .take()
                .map(|e| self.guarded_expr(*e, input, Some(&remaining)).map(Box::new))
                .transpose()?;
            return Ok(Expr::Case {
                operand: None,
                when_then: arms,
                else_expr: fallback,
                data_type: data_type.clone(),
            });
        }
        let mut node = map_expr_children(node, |e| {
            self.guarded_expr(e, input, guard).map(Transformed::yes)
        })?
        .data;
        let (inner, kind, negative, probe) = match &mut node {
            Expr::ScalarSubquery(p) => (p.take(), Kind::Scalar, false, None),
            Expr::Exists { subquery, negated } => (subquery.take(), Kind::Exists, *negated, None),
            Expr::InSubquery {
                expr,
                subquery,
                negated,
            } => (subquery.take(), Kind::In, *negated, Some(expr.take())),
            _ => return Ok(node),
        };
        if kind == Kind::Scalar && guard.is_none() {
            if let Some(value) = self.scalar_window(input, &inner) {
                return Ok(value);
            }
        }
        let (join, value) =
            self.attach_selected(input.take(), inner, kind, negative, probe, (false, guard))?;
        *input = join;
        Ok(value)
    }

    fn lift_subquery_ctes(&mut self, mut plan: LogicalPlan) -> Result<LogicalPlan, IrError> {
        match &mut plan {
            LogicalPlan::WithCtes { ctes, body } => {
                for cte in std::mem::take(ctes) {
                    if cte
                        .plan
                        .any_expr(&mut |e| matches!(e, Expr::OuterColumn { .. }))
                    {
                        return Err(IrError::invalid_sql(
                            "Correlated CTE inside subquery is not supported",
                        ));
                    }
                    let cte_plan = self.plan(cte.plan)?;
                    self.lifted_ctes.push(CteDef {
                        materialized: cte.materialized,
                        id: cte.id,
                        plan: cte_plan,
                    });
                }
                self.changed = true;
                self.lift_subquery_ctes(body.take())
            }
            _ => Ok(plan),
        }
    }

    pub(super) fn attach(
        &mut self,
        left: LogicalPlan,
        inner: LogicalPlan,
        kind: Kind,
        negative: bool,
        probe: Option<Expr>,
        top: bool,
    ) -> Result<(LogicalPlan, Expr), IrError> {
        self.attach_selected(left, inner, kind, negative, probe, (top, None))
    }

    fn attach_selected(
        &mut self,
        mut left: LogicalPlan,
        inner: LogicalPlan,
        kind: Kind,
        negative: bool,
        probe: Option<Expr>,
        usage: (bool, Option<&Expr>),
    ) -> Result<(LogicalPlan, Expr), IrError> {
        let (top, guard) = usage;
        let mut inner = self.lift_subquery_ctes(inner)?;
        // EXISTS observes only row existence. Do not evaluate an unused select-list subquery.
        let inner = match (kind, &mut inner) {
            (Kind::Exists, LogicalPlan::Project { input, .. }) => input.take(),
            _ => inner,
        };
        let inner = self.plan(inner)?;
        let inner = self.lift_subquery_ctes(inner)?;
        let original = inner.schema();
        if kind != Kind::Exists && original.len() != 1 {
            return Err(IrError::invalid_sql(
                "Subquery requires exactly one output column",
            ));
        }
        let out_col = original.fields.first().map(Field::key);
        if let (Kind::Scalar, LogicalPlan::Project { input, exprs, .. }) = (kind, &inner) {
            let [expression] = exprs.as_slice() else {
                return Err(IrError::invalid_plan(
                    "Invalid scalar subquery projection width",
                ));
            };
            if has_outer(unalias(expression))
                || (guard.is_some() && !unalias(expression).is_infallible())
            {
                return self.attach_scalar_correlated_project(
                    left,
                    input,
                    expression.clone(),
                    original.field(0).data_type.clone(),
                    guard,
                );
            }
        }
        let mut outer = HashSet::new();
        inner.outer_references(1, &mut outer);
        let correlated = !outer.is_empty();
        let Pulled {
            mut plan,
            predicates,
            empty,
            valid,
        } = if correlated {
            self.pull_for_outer(&mut left, inner, guard)?
        } else {
            Pulled::plain(match guard {
                Some(mask) => self.guard_evaluation(inner, &mut left, mask)?,
                None => inner,
            })
        };
        if kind == Kind::Exists && !correlated {
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                skip: 0,
                fetch: Some(1),
            };
        }
        let mut fields = plan.schema().fields;
        if kind != Kind::Exists {
            let index = fields
                .iter()
                .position(|f| Some(f.key()) == out_col)
                .ok_or_else(|| IrError::invalid_plan("Missing subquery result column"))?;
            fields.swap(0, index);
        }
        let (mut right, names) = self.rename_subquery_fields(plan, &fields);
        let renamed_predicates = predicates
            .into_iter()
            .map(|pred| substitute(pred, &names))
            .collect::<Result<Vec<_>, _>>()?;
        let (mut keys, mut residual) = split_correlation_predicates(renamed_predicates)?;
        residual.extend(guard.cloned());
        let right_value = out_col.as_ref().and_then(|k| names.get(k)).cloned();
        let (ty, output, mut result) = if let Some(defaults) = empty {
            self.attach_empty_group_defaults(
                &mut right,
                (kind, probe, out_col.as_ref(), right_value),
                (&original, &names),
                defaults,
                valid,
            )?
        } else {
            if let Some(probe) = probe {
                keys.push((
                    probe,
                    right_value.ok_or_else(|| IrError::invalid_plan("Missing IN value"))?,
                ));
            }
            let ty = match (kind, top, negative) {
                (Kind::Exists, true, false) | (Kind::In, true, false) => JoinType::LeftSemi,
                (Kind::Exists, true, true) => JoinType::LeftAnti,
                (Kind::Exists, ..) => JoinType::LeftMark,
                (Kind::In, ..) => JoinType::LeftMarkIn,
                (Kind::Scalar, ..) => JoinType::Single,
            };
            if ty.appends_subquery_value() {
                let field = if ty == JoinType::Single {
                    right.schema().field(0).clone().with_nullable(true)
                } else {
                    Field::new(self.fresh(), DataType::Boolean, ty == JoinType::LeftMarkIn)
                        .with_id(next_column_id())
                };
                let value = col_ref(&field);
                (ty, vec![field], value)
            } else {
                (ty, vec![], lit(true))
            }
        };
        let mut fields = left.schema().fields;
        fields.extend(output);
        let mut join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: ty,
            on: keys,
            filter: combine_conjunction(residual),
            schema: Schema::new(fields),
        };
        if negative && ty != JoinType::LeftAnti {
            result = unary(UnaryOp::Not, result);
        }
        if top && ty == JoinType::Left {
            join = wrap_filter(join, vec![result]);
            result = lit(true);
        }
        Ok((join, result))
    }

    // The projected expression can depend on both scopes. Fetch its inner arguments
    // under the same cardinality check, then evaluate it at the probe row. A
    // separate presence bit distinguishes an empty relation from a single NULL row.
    fn attach_scalar_correlated_project(
        &mut self,
        left: LogicalPlan,
        input: &LogicalPlan,
        expression: Expr,
        out_type: DataType,
        guard: Option<&Expr>,
    ) -> Result<(LogicalPlan, Expr), IrError> {
        let in_schema = input.schema();
        let mut columns = HashSet::new();
        expression.referenced_keys_in(&in_schema, &mut columns);
        let mut base = left;
        let mut replacements = HashMap::new();
        for key in columns.into_iter().collect::<BTreeSet<_>>() {
            let idx = in_schema
                .index_of_key(&key)
                .ok_or_else(|| IrError::invalid_plan("Missing inner subquery column"))?;
            let projected = project(input.clone(), vec![col_ref(in_schema.field(idx))])?;
            let (plan, value) =
                self.attach_selected(base, projected, Kind::Scalar, false, None, (false, guard))?;
            base = plan;
            replacements.insert(key, value);
        }
        let present = project(input.clone(), vec![lit(true)])?;
        let (plan, flag) =
            self.attach_selected(base, present, Kind::Scalar, false, None, (false, guard))?;
        let expression = bind_outer(substitute(expression, &replacements)?)?;
        Ok((
            plan,
            conditional(flag, expression, lit(ScalarValue::Null(out_type))),
        ))
    }

    fn rename_subquery_fields(
        &mut self,
        plan: LogicalPlan,
        fields: &[Field],
    ) -> (LogicalPlan, HashMap<ColumnKey, Expr>) {
        let mut names = HashMap::with_capacity(fields.len());
        let mut proj_exprs = Vec::with_capacity(fields.len());
        let mut proj_fields = Vec::with_capacity(fields.len());
        for f in fields {
            let name = self.fresh();
            let id = next_column_id();
            let out_field = Field::new(&name, f.data_type.clone(), f.nullable).with_id(id);
            names.insert(f.key(), col_ref(&out_field));
            proj_exprs.push(col_ref(f).alias(name));
            proj_fields.push(out_field);
        }
        (
            LogicalPlan::Project {
                input: Box::new(plan),
                exprs: proj_exprs,
                schema: Schema::new(proj_fields),
            },
            names,
        )
    }

    fn attach_empty_group_defaults(
        &mut self,
        right: &mut LogicalPlan,
        (kind, probe, out_col, right_value): (Kind, Option<Expr>, Option<&ColumnKey>, Option<Expr>),
        (original, names): (&Schema, &HashMap<ColumnKey, Expr>),
        defaults: HashMap<ColumnKey, Expr>,
        valid: Option<Expr>,
    ) -> Result<(JoinType, Vec<Field>, Expr), IrError> {
        let present = self.fresh();
        let present_id = next_column_id();
        let mut r_fields = right.schema().fields;
        let mut exprs: Vec<_> = r_fields.iter().map(col_ref).collect();
        let present_field = Field::new(&present, DataType::Boolean, false).with_id(present_id);
        exprs.push(lit(true).alias(&present));
        r_fields.push(present_field.clone());
        *right = LogicalPlan::Project {
            input: Box::new(right.take()),
            exprs,
            schema: Schema::new(r_fields),
        };
        let missing = is_null(col_ref(&present_field));
        let valid = match valid {
            Some(guard) => conditional(
                missing.clone(),
                substitute(guard.clone(), &defaults)?,
                substitute(guard, names)?,
            ),
            None => lit(true),
        };
        let result = if kind == Kind::Exists {
            conditional(valid, lit(true), lit(false))
        } else {
            let name = out_col.expect("scalar/IN subquery always has one output column");
            let fallback = defaults
                .get(name)
                .ok_or_else(|| IrError::invalid_plan("Missing empty-group value"))?
                .clone();
            let value = conditional(missing, fallback, right_value.unwrap());
            match probe {
                Some(probe) => conditional(valid, probe.eq(value), lit(false)),
                None => conditional(
                    valid,
                    value,
                    lit(ScalarValue::Null(original.field(0).data_type.clone())),
                ),
            }
        };
        let output = right
            .schema()
            .fields
            .into_iter()
            .map(|f| f.with_nullable(true))
            .collect::<Vec<_>>();
        Ok((JoinType::Left, output, result))
    }
}
