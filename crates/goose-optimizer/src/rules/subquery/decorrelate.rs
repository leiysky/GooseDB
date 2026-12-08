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

use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::combine_conjunction;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up;
use goose_ir::AggFunc;
use goose_ir::ColumnKey;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use super::bind_outer;
use super::conditional;
use super::correlation_key;
use super::has_outer;
use super::restore;
use super::split_correlation_predicates;
use super::substitute;
use super::Pulled;
use super::Rewrite;
use crate::rules::bindings::wrap_filter;
use crate::rules::predicate_pushdown::factor_common_conjuncts;

type LateralProjection = (LogicalPlan, HashMap<ColumnKey, Expr>);

fn take_lateral_projection(plan: &mut LogicalPlan) -> Result<Option<LateralProjection>, IrError> {
    match plan {
        LogicalPlan::SubqueryAlias { input, .. } => take_lateral_projection(input),
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } if exprs.iter().any(has_outer) => {
            let projection = schema
                .fields
                .iter()
                .zip(std::mem::take(exprs))
                .map(|(field, expr)| Ok((field.key(), bind_outer(expr)?)))
                .collect::<Result<_, IrError>>()?;
            Ok(Some((input.take(), projection)))
        }
        _ => Ok(None),
    }
}

struct LateralContext {
    left: Box<LogicalPlan>,
    left_schema: Schema,
    right_schema: Schema,
    schema: Schema,
    join_type: JoinType,
    on: Vec<(Expr, Expr)>,
    condition: Option<Expr>,
    projection: Option<HashMap<ColumnKey, Expr>>,
}

impl Rewrite {
    pub(super) fn lateral(&mut self, mut node: LogicalPlan) -> Result<LogicalPlan, IrError> {
        let LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            filter: condition,
            schema,
        } = &mut node
        else {
            return Err(IrError::invalid_plan("Expected lateral join"));
        };
        let join_type = *join_type;
        let schema = std::mem::replace(schema, Schema::empty());
        let on = std::mem::take(on);
        let condition = condition.take();
        let mut left = Box::new(left.take());
        let mut right = right.take();
        let left_schema = left.schema();
        let (right, projection) = match take_lateral_projection(&mut right)? {
            Some((input, projection)) => (input, Some(projection)),
            None => (right, None),
        };
        let right_schema = right.schema();
        let pulled = self.pull_for_outer(&mut left, right, None)?;
        let (keys, residual) = split_correlation_predicates(pulled.predicates)?;
        let ctx = LateralContext {
            left,
            left_schema,
            right_schema,
            schema,
            join_type,
            on,
            condition,
            projection,
        };
        if let Some(defaults) = pulled.empty {
            self.lateral_empty_defaults(ctx, pulled.plan, keys, residual, defaults, pulled.valid)
        } else {
            self.lateral_plain(ctx, pulled.plan, keys, residual)
        }
    }

    fn lateral_plain(
        &mut self,
        ctx: LateralContext,
        mut plan: LogicalPlan,
        mut keys: Vec<(Expr, Expr)>,
        mut residual: Vec<Expr>,
    ) -> Result<LogicalPlan, IrError> {
        let LateralContext {
            left,
            left_schema,
            schema,
            join_type,
            mut on,
            condition,
            projection,
            ..
        } = ctx;
        let mut missing = None;
        if let Some(projection) = &projection {
            let filters = on.into_iter().map(|(l, r)| l.eq(r)).chain(condition);
            for filter in filters {
                residual.push(substitute(filter, projection)?);
            }
            if join_type == JoinType::Left {
                let (marked, present) = self.mark_lateral_presence(plan);
                plan = marked;
                missing = Some(is_null(col_ref(&present)));
            }
        } else {
            keys.append(&mut on);
            residual.extend(condition);
        }
        let joined_schema = left_schema.merge(&Schema::new(
            plan.schema()
                .fields
                .into_iter()
                .map(|mut field| {
                    field.nullable |= join_type == JoinType::Left;
                    field
                })
                .collect(),
        ));
        let kind = if join_type == JoinType::Cross && (!keys.is_empty() || !residual.is_empty()) {
            JoinType::Inner
        } else {
            join_type
        };
        let joined = LogicalPlan::Join {
            left,
            right: Box::new(plan),
            join_type: kind,
            on: keys,
            filter: combine_conjunction(residual),
            schema: joined_schema,
        };
        if let Some(projection) = projection {
            let exprs = schema
                .fields
                .iter()
                .map(|field| {
                    let Some(expr) = projection.get(&field.key()) else {
                        return col_ref(field);
                    };
                    missing.as_ref().map_or_else(
                        || expr.clone(),
                        |missing| {
                            conditional(
                                missing.clone(),
                                lit(ScalarValue::Null(field.data_type.clone())),
                                expr.clone(),
                            )
                        },
                    )
                })
                .collect();
            return Ok(LogicalPlan::Project {
                input: Box::new(joined),
                exprs,
                schema,
            });
        }
        Ok(restore(joined, schema))
    }

    // A grouped rewrite may leave no inner row for an outer key. The original global
    // aggregate would still produce one row, with its empty-input values.
    fn lateral_empty_defaults(
        &mut self,
        ctx: LateralContext,
        mut plan: LogicalPlan,
        keys: Vec<(Expr, Expr)>,
        residual: Vec<Expr>,
        defaults: HashMap<ColumnKey, Expr>,
        valid: Option<Expr>,
    ) -> Result<LogicalPlan, IrError> {
        let LateralContext {
            left,
            left_schema,
            right_schema,
            schema,
            join_type,
            on,
            condition,
            projection,
        } = ctx;
        let (marked, present) = self.mark_lateral_presence(plan);
        plan = marked;
        let missing = is_null(col_ref(&present));
        let mut replacements = right_schema
            .fields
            .iter()
            .map(|field| {
                let default = defaults
                    .get(&field.key())
                    .ok_or_else(|| IrError::invalid_plan("Missing lateral empty-group value"))?
                    .clone();
                Ok((
                    field.key(),
                    conditional(missing.clone(), default, col_ref(field)),
                ))
            })
            .collect::<Result<HashMap<_, _>, IrError>>()?;
        if let Some(projection) = projection {
            replacements = projection
                .into_iter()
                .map(|(key, expr)| Ok((key, substitute(expr, &replacements)?)))
                .collect::<Result<_, IrError>>()?;
        }
        let valid = valid
            .map(|test| {
                Ok::<_, IrError>(conditional(
                    missing,
                    substitute(test.clone(), &defaults)?,
                    test,
                ))
            })
            .transpose()?;
        let predicates = on
            .into_iter()
            .map(|(a, b)| a.eq(b))
            .chain(condition)
            .map(|e| substitute(e, &replacements))
            .collect::<Result<Vec<_>, _>>()?;
        let passes = combine_conjunction(predicates.into_iter().chain(valid).collect());
        let mut joined_fields = left_schema.fields;
        joined_fields.extend(
            plan.schema()
                .fields
                .into_iter()
                .map(|f| f.with_nullable(true)),
        );
        let joined = LogicalPlan::Join {
            left,
            right: Box::new(plan),
            join_type: JoinType::Left,
            on: keys,
            filter: combine_conjunction(residual),
            schema: Schema::new(joined_fields),
        };
        let output = if join_type == JoinType::Left {
            joined
        } else {
            wrap_filter(joined, passes.clone().into_iter().collect())
        };
        let exprs = schema
            .fields
            .iter()
            .map(|field| {
                let Some(value) = replacements.get(&field.key()) else {
                    return col_ref(field);
                };
                if join_type == JoinType::Left {
                    if let Some(test) = &passes {
                        return conditional(
                            test.clone(),
                            value.clone(),
                            lit(ScalarValue::Null(field.data_type.clone())),
                        );
                    }
                }
                value.clone()
            })
            .collect();
        Ok(LogicalPlan::Project {
            input: Box::new(output),
            exprs,
            schema,
        })
    }

    pub(super) fn mark_lateral_presence(&mut self, plan: LogicalPlan) -> (LogicalPlan, Field) {
        let present = Field::new(self.fresh(), DataType::Boolean, false).with_id(next_column_id());
        let mut fields = plan.schema().fields;
        let mut exprs: Vec<_> = fields.iter().map(col_ref).collect();
        exprs.push(lit(true).alias(&present.name));
        fields.push(present.clone());
        (
            LogicalPlan::Project {
                input: Box::new(plan),
                exprs,
                schema: Schema::new(fields),
            },
            present,
        )
    }

    pub(super) fn pull(&mut self, mut node: LogicalPlan) -> Result<Pulled, IrError> {
        let mut refs = HashSet::new();
        node.outer_references(1, &mut refs);
        if refs.is_empty() {
            return Ok(Pulled::plain(node));
        }
        match &mut node {
            LogicalPlan::Limit { input, skip, fetch } => {
                self.pull_limit(input.take(), *skip, *fetch)
            }
            LogicalPlan::Filter { input, predicate } => self.pull_filter(input, predicate),
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => self.pull_project(input, exprs, schema),
            LogicalPlan::Aggregate {
                default_groups,
                input,
                group_exprs,
                aggr_exprs,
                schema,
            } => self.pull_aggregate(default_groups, input, group_exprs, aggr_exprs, schema),
            LogicalPlan::Join {
                left,
                right,
                join_type: jt @ (JoinType::Inner | JoinType::Cross),
                on,
                filter: residual,
                ..
            } => self.pull_inner_join(*jt, left, right, on, residual),
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                filter,
                schema,
            } if matches!(
                *join_type,
                JoinType::Left
                    | JoinType::LeftSemi
                    | JoinType::LeftAnti
                    | JoinType::LeftMark
                    | JoinType::LeftMarkIn
                    | JoinType::Single
            ) =>
            {
                self.pull_preserving_join(*join_type, left, right, on, filter, schema)
            }
            LogicalPlan::SubqueryAlias { input, .. } | LogicalPlan::Sort { input, .. } => {
                self.pull(input.take())
            }
            LogicalPlan::WithCtes { ctes, body } => {
                if ctes.iter().any(|c| {
                    c.plan
                        .any_expr(&mut |e| matches!(e, Expr::OuterColumn { .. }))
                }) {
                    return Err(IrError::invalid_sql(
                        "Correlated CTE inside subquery is not supported",
                    ));
                }
                let mut pulled = self.pull(body.take())?;
                pulled.plan = LogicalPlan::WithCtes {
                    ctes: std::mem::take(ctes),
                    body: Box::new(pulled.plan),
                };
                Ok(pulled)
            }
            LogicalPlan::CteRef { .. } => Ok(Pulled::plain(node)),
            LogicalPlan::Distinct { input } => {
                let mut fields = input.schema().fields;
                let mut child = self.pull(input.take())?;
                self.ensure_binding_keys(&mut child)?;
                // Compute each binding key before DISTINCT. Its operands can differ even
                // when two rows have identical visible values for the same outer binding.
                let mut exprs: Vec<_> = fields.iter().map(col_ref).collect();
                let child_schema = child.plan.schema();
                for predicate in &mut child.predicates {
                    let (outer, op, inner) = correlation_key(predicate).ok_or_else(|| {
                        IrError::invalid_plan("Expected a binding key below DISTINCT")
                    })?;
                    let key = inner.alias(self.fresh());
                    let field = key.to_field(&child_schema)?.with_id(next_column_id());
                    *predicate = goose_ir::binary(outer, op, col_ref(&field));
                    fields.push(field);
                    exprs.push(key);
                }
                if let Some(valid) = &child.valid {
                    fields.push(valid.to_field(&child_schema)?);
                    exprs.push(valid.clone());
                }
                child.plan = LogicalPlan::Distinct {
                    input: Box::new(LogicalPlan::Project {
                        input: Box::new(child.plan),
                        exprs,
                        schema: Schema::new(fields),
                    }),
                };
                Ok(child)
            }
            _ => Err(IrError::invalid_sql(
                "Unsupported correlation across this relational operator",
            )),
        }
    }

    fn pull_limit(
        &mut self,
        mut input: LogicalPlan,
        skip: usize,
        fetch: Option<usize>,
    ) -> Result<Pulled, IrError> {
        let empty = |schema| {
            Pulled::plain(LogicalPlan::EmptyRelation {
                schema,
                produce_one_row: false,
            })
        };
        if fetch == Some(0) || skip >= i64::MAX as usize {
            return Ok(empty(input.schema()));
        }
        // Hidden ORDER BY keys are projected away above the sort. Keep the keys
        // through ranking and restore the visible projection after applying the limit.
        if let LogicalPlan::Project {
            input: child,
            exprs,
            schema,
        } = &mut input
        {
            if matches!(&**child, LogicalPlan::Sort { .. }) {
                let mut limit = LogicalPlan::Limit {
                    input: Box::new(child.take()),
                    skip,
                    fetch,
                };
                return self.pull_project(&mut limit, exprs, schema);
            }
        }
        let order_by = match &mut input {
            LogicalPlan::Sort {
                input: child,
                exprs,
            } => {
                let keys = std::mem::take(exprs);
                input = child.take();
                keys
            }
            _ => Vec::new(),
        };
        let mut pulled = self.pull(input)?;
        if pulled.empty.is_some() {
            // A global scalar aggregate supplies at most one row for each outer row.
            return Ok(if skip == 0 {
                pulled
            } else {
                empty(pulled.plan.schema())
            });
        }
        self.ensure_binding_keys(&mut pulled)?;
        let partition_by = pulled
            .predicates
            .iter()
            .map(|expr| {
                correlation_key(expr)
                    .map(|(_, _, inner)| inner)
                    .ok_or_else(|| {
                        IrError::invalid_sql("Correlated LIMIT requires equality correlation keys")
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        if order_by.iter().any(|ord| has_outer(&ord.expr)) {
            return Err(IrError::invalid_sql(
                "Outer references in a correlated LIMIT sort key are unsupported",
            ));
        }
        pulled.plan = self.rank_limit(pulled.plan, partition_by, order_by, skip, fetch)?;
        Ok(pulled)
    }

    pub(super) fn rank_limit(
        &mut self,
        plan: LogicalPlan,
        partition_by: Vec<Expr>,
        order_by: Vec<goose_ir::SortExpr>,
        skip: usize,
        fetch: Option<usize>,
    ) -> Result<LogicalPlan, IrError> {
        let schema = plan.schema();
        if fetch == Some(0) || skip >= i64::MAX as usize {
            return Ok(LogicalPlan::EmptyRelation {
                schema,
                produce_one_row: false,
            });
        }
        let window = goose_ir::WindowExpr {
            func: goose_ir::WindowFunc::RowNumber,
            args: Vec::new(),
            partition_by,
            order_by,
            frame: None,
            filter: None,
            output_name: self.fresh(),
            data_type: DataType::Int64,
        };
        let top = fetch
            .and_then(|n| skip.checked_add(n))
            .filter(|n| *n <= i64::MAX as usize);
        let window_exprs = vec![window];
        let mut ranked_schema = goose_ir::WindowExpr::stage_schema(&window_exprs, top, &schema)?;
        let rank = ranked_schema.fields.last_mut().expect("rank output");
        rank.id = Some(next_column_id());
        let rank = col_ref(rank);
        let mut bounds = Vec::new();
        if skip > 0 {
            bounds.push(rank.clone().gt(lit(skip as i64)));
        }
        if let Some(n) = top {
            bounds.push(rank.lte(lit(n as i64)));
        }
        let ranked = LogicalPlan::Window {
            input: Box::new(plan),
            window_exprs,
            partition_limit: top,
            schema: ranked_schema,
        };
        Ok(restore(wrap_filter(ranked, bounds), schema))
    }

    fn pull_filter(
        &mut self,
        input: &mut LogicalPlan,
        predicate: &mut Expr,
    ) -> Result<Pulled, IrError> {
        let mut child = self.pull(input.take())?;
        let factored = transform_expr_up(predicate.take(), &mut factor_common_conjuncts)?.data;
        let (lift, mut keep): (Vec<_>, Vec<_>) =
            split_conjunction(factored).into_iter().partition(has_outer);
        if child.empty.is_some() && !lift.is_empty() {
            return Err(IrError::invalid_sql(
                "Unsupported correlated predicate above scalar aggregate",
            ));
        }
        child.predicates.extend(lift);
        if self.guarded_domain && !child.predicates.is_empty() {
            let matches = self.join_binding_domain(&mut child)?;
            // These predicates may fail for an inner row that matches no active
            // binding. Keep evaluation above the matching join even after pushdown.
            for predicate in &mut keep {
                if !predicate.is_infallible() {
                    *predicate = conditional(matches.clone(), predicate.take(), lit(false));
                }
            }
        }
        if child.empty.is_some() {
            child.valid = combine_conjunction(child.valid.into_iter().chain(keep).collect());
        } else {
            child.plan = wrap_filter(child.plan, keep);
        }
        Ok(child)
    }

    fn pull_project(
        &mut self,
        input: &mut LogicalPlan,
        exprs: &mut Vec<Expr>,
        schema: &mut Schema,
    ) -> Result<Pulled, IrError> {
        if exprs.iter().any(has_outer) {
            return Err(IrError::invalid_sql(
                "Unsupported outer reference in a subquery projection",
            ));
        }
        let mut exprs = std::mem::take(exprs);
        let mut child = self.pull(input.take())?;
        let child_schema = child.plan.schema();
        let mut required = HashSet::new();
        for p in &child.predicates {
            p.referenced_keys_in(&child_schema, &mut required);
        }
        let mut rename = HashMap::new();
        let mut fields = std::mem::take(&mut schema.fields);
        for key in required.into_iter().collect::<BTreeSet<_>>() {
            let var = self.fresh();
            let src_expr = child_schema
                .index_of_key(&key)
                .map(|idx| col_ref(child_schema.field(idx)))
                .unwrap_or_else(|| match &key {
                    ColumnKey::Id(id) => col_with_id(*id, None, var.clone(), DataType::Null),
                    ColumnKey::Name(n) => col(n),
                });
            let e = src_expr.alias(&var);
            let f = e.to_field(&child_schema)?.with_id(next_column_id());
            rename.insert(key, col_ref(&f));
            fields.push(f);
            exprs.push(e);
        }
        if let Some(guard) = child.valid.take() {
            let key = self.fresh();
            let e = guard.alias(&key);
            let f = e.to_field(&child_schema)?.with_id(next_column_id());
            child.valid = Some(col_ref(&f));
            fields.push(f);
            exprs.push(e);
        }
        if let Some(map) = child.empty.take() {
            child.empty = Some(
                fields
                    .iter()
                    .zip(&exprs)
                    .map(|(f, e)| Ok((f.key(), substitute(e.clone(), &map)?)))
                    .collect::<Result<_, IrError>>()?,
            );
        }
        child.predicates = child
            .predicates
            .into_iter()
            .map(|p| substitute(p, &rename))
            .collect::<Result<_, _>>()?;
        child.plan = LogicalPlan::Project {
            input: Box::new(child.plan),
            exprs,
            schema: Schema::new(fields),
        };
        Ok(child)
    }

    fn pull_aggregate(
        &mut self,
        default_groups: &mut Vec<Vec<ScalarValue>>,
        input: &mut LogicalPlan,
        group_exprs: &mut Vec<Expr>,
        aggr_exprs: &mut Vec<Expr>,
        schema: &mut Schema,
    ) -> Result<Pulled, IrError> {
        let mut child = self.pull(input.take())?;
        if !default_groups.is_empty()
            || child.empty.is_some()
            || group_exprs.iter().chain(aggr_exprs.iter()).any(has_outer)
        {
            return Err(IrError::invalid_sql(
                "Unsupported nested correlated aggregation",
            ));
        }
        let mut group_exprs = std::mem::take(group_exprs);
        let aggr_exprs = std::mem::take(aggr_exprs);
        let global = group_exprs.is_empty();
        let mut fields = std::mem::take(&mut schema.fields);
        let mut keys = Vec::new();
        self.ensure_binding_keys(&mut child)?;
        for pred in child.predicates {
            let (outer, op, inner) = correlation_key(&pred).ok_or_else(|| {
                IrError::invalid_sql("Correlated aggregate requires equality correlation keys")
            })?;
            let key = self.fresh();
            let expr = inner.alias(&key);
            let f = expr
                .to_field(&child.plan.schema())?
                .with_id(next_column_id());
            let key_ref = col_ref(&f);
            fields.insert(group_exprs.len(), f);
            group_exprs.push(expr);
            keys.push(goose_ir::binary(outer, op, key_ref));
        }
        if global {
            let mut defaults = HashMap::new();
            for f in &fields {
                defaults.insert(f.key(), lit(ScalarValue::Null(f.data_type.clone())));
            }
            let agg_start = group_exprs.len();
            for (a, f) in aggr_exprs.iter().zip(fields.iter().skip(agg_start)) {
                if matches!(
                    crate::rules::bindings::unalias(a),
                    Expr::Aggregate {
                        func: AggFunc::Count | AggFunc::ApproxCountDistinct,
                        ..
                    }
                ) {
                    defaults.insert(f.key(), lit(0i64));
                }
            }
            child.empty = Some(defaults);
        }
        child.predicates = keys;
        child.plan = LogicalPlan::Aggregate {
            default_groups: std::mem::take(default_groups),
            input: Box::new(child.plan),
            group_exprs,
            aggr_exprs,
            schema: Schema::new(fields),
        };
        Ok(child)
    }

    fn pull_inner_join(
        &mut self,
        join_type: JoinType,
        left: &mut LogicalPlan,
        right: &mut LogicalPlan,
        on: &mut Vec<(Expr, Expr)>,
        residual: &mut Option<Expr>,
    ) -> Result<Pulled, IrError> {
        let l = self.pull(left.take())?;
        let r = self.pull(right.take())?;
        if l.empty.is_some() || r.empty.is_some() {
            return Err(IrError::invalid_sql(
                "Unsupported correlation through joined global aggregates",
            ));
        }
        let mut lifted = l.predicates;
        lifted.extend(r.predicates);
        let mut keys = Vec::new();
        let mut correlated = false;
        for (a, b) in std::mem::take(on) {
            if has_outer(&a) || has_outer(&b) {
                lifted.push(a.eq(b));
                correlated = true;
            } else {
                keys.push((a, b));
            }
        }
        let (outer, mut local): (Vec<_>, Vec<_>) = residual
            .take()
            .into_iter()
            .flat_map(split_conjunction)
            .partition(has_outer);
        correlated |= !outer.is_empty();
        lifted.extend(outer);
        // Under a binding domain, a fallible residual runs only on rows that match it.
        let deferred = if self.guarded_domain && correlated {
            let (fallible, total): (Vec<_>, Vec<_>) =
                local.into_iter().partition(|p| !p.is_infallible());
            local = total;
            fallible
        } else {
            Vec::new()
        };
        let schema = l.plan.schema().merge(&r.plan.schema());
        let plan = LogicalPlan::Join {
            left: Box::new(l.plan),
            right: Box::new(r.plan),
            join_type,
            on: keys,
            filter: combine_conjunction(local),
            schema,
        };
        let mut pulled = Pulled {
            plan,
            predicates: lifted,
            empty: None,
            valid: None,
        };
        if self.guarded_domain && correlated {
            let matches = self.join_binding_domain(&mut pulled)?;
            let deferred = deferred
                .into_iter()
                .map(|p| conditional(matches.clone(), p, lit(false)))
                .collect();
            pulled.plan = wrap_filter(pulled.plan.take(), deferred);
        }
        Ok(pulled)
    }

    fn pull_preserving_join(
        &mut self,
        join_type: JoinType,
        left: &mut LogicalPlan,
        right: &mut LogicalPlan,
        on: &mut Vec<(Expr, Expr)>,
        filter: &mut Option<Expr>,
        schema: &mut Schema,
    ) -> Result<Pulled, IrError> {
        // A correlation on the preserved input can cross this join. A correlation
        // on its build side would instead change existence or NULL padding.
        let outer = |e: &Expr| matches!(e, Expr::OuterColumn { .. });
        if right.any_expr(&mut |e| outer(e))
            || on.iter().any(|(l, r)| has_outer(l) || has_outer(r))
            || filter.as_ref().is_some_and(has_outer)
        {
            return Err(IrError::invalid_sql(
                "Unsupported correlation on the build side of a preserving join",
            ));
        }
        let old_left = left.schema().len();
        let mut child = self.pull(left.take())?;
        if child.empty.is_some() {
            return Err(IrError::invalid_sql(
                "Unsupported joined correlated global aggregate",
            ));
        }
        let mut fields = child.plan.schema().fields;
        fields.extend(
            std::mem::take(&mut schema.fields)
                .into_iter()
                .skip(old_left),
        );
        child.plan = LogicalPlan::Join {
            left: Box::new(child.plan),
            right: Box::new(right.take()),
            join_type,
            on: std::mem::take(on),
            filter: filter.take(),
            schema: Schema::new(fields),
        };
        Ok(child)
    }
}
