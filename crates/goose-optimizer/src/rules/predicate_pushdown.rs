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

use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::properties::LogicalProperties;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up;
use goose_ir::BinaryOp;
use goose_ir::ColumnKey;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Transformed;

mod offset;

use super::bindings::expr_has_subquery_or_outer;
use super::bindings::push_child_filter;
use super::bindings::unalias;
use super::bindings::wrap_filter;
use super::disjunction::fold_equalities;
use super::disjunction::scan_bounds;
use super::disjunction::side_predicate;
use crate::OptimizerRule;

/// Pushes predicates down through `Project`, `SubqueryAlias`, `Aggregate` (group keys only),
/// `Join` (respecting outer-join semantics and extracting equijoin keys), and into
/// `TableScan.filters`.
pub struct PredicatePushdown;

impl OptimizerRule for PredicatePushdown {
    fn name(&self) -> &'static str {
        "PredicatePushdown"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        self.optimize_with_stats(plan, None)
    }

    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), IrError> {
        let res = push_in_scope(plan, &HashMap::new(), &HashMap::new(), stats)?;
        Ok((res.data, res.transformed))
    }
}

#[stacksafe::stacksafe]
fn push_in_scope(
    mut plan: LogicalPlan,
    scope: &HashMap<u64, LogicalProperties>,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> Result<Transformed<LogicalPlan>, IrError> {
    if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
        let mut scoped = scope.clone();
        let mut definitions = definitions.clone();
        let mut changed = false;
        for def in ctes {
            scoped.remove(&def.id);
            definitions.remove(&def.id);
            let result = push_in_scope(def.plan.take(), &scoped, &definitions, stats)?;
            def.plan = result.data;
            changed |= result.transformed;
            definitions.insert(def.id, &def.plan);
            scoped.insert(def.id, LogicalProperties::in_scope(&def.plan, &scoped));
        }
        let result = push_in_scope(body.take(), &scoped, &definitions, stats)?;
        **body = result.data;
        return Ok(Transformed {
            data: plan,
            transformed: changed || result.transformed,
        });
    }
    let result = push_node(plan, scope, definitions, stats)?;
    let mut children =
        goose_ir::map_plan_children(result.data, |p| push_in_scope(p, scope, definitions, stats))?;
    children.transformed |= result.transformed;
    Ok(children)
}

fn push_node(
    mut node: LogicalPlan,
    scope: &HashMap<u64, LogicalProperties>,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> Result<Transformed<LogicalPlan>, IrError> {
    match &mut node {
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            filter,
            ..
        } if filter
            .as_ref()
            .is_some_and(|p| p.is_infallible() && !expr_has_subquery_or_outer(p)) =>
        {
            // ON controls matching. A one-sided predicate can discard rows only
            // on sides whose unmatched rows would already disappear.
            let (push_left, push_right) = match join_type {
                JoinType::Inner | JoinType::LeftSemi => (true, true),
                JoinType::Left | JoinType::LeftAnti => (false, true),
                JoinType::Right => (true, false),
                _ => return Ok(Transformed::no(node)),
            };
            // An emptied input may also skip the other side's hash keys or input.
            // Preserve errors from both evaluation domains.
            if !on.iter().all(|(l, r)| {
                l.is_infallible() && r.is_infallible() && l.get_type() == r.get_type()
            }) || ![left.as_ref(), right.as_ref()]
                .into_iter()
                .all(|p| LogicalProperties::in_scope(p, scope).infallible)
            {
                return Ok(Transformed::no(node));
            }
            let columns = JoinColumns::new(left, right);
            let (mut l, mut r, mut keep) = (vec![], vec![], vec![]);
            for c in split_conjunction(filter.take().unwrap()) {
                match columns.side(&c) {
                    JoinSide::Left if push_left => l.push(c),
                    JoinSide::Right if push_right => r.push(c),
                    _ => keep.push(c),
                }
            }
            *filter = combine_conjunction(keep);
            let changed = push_child_filter(left, l) | push_child_filter(right, r);
            Ok(Transformed {
                data: node,
                transformed: changed,
            })
        }
        LogicalPlan::Filter { input, predicate } => {
            let schema = input.schema();
            let folded = super::constant_folding::fold_expr(predicate.take(), &schema)?;
            let norm = transform_expr_up(folded.data, &mut |node| {
                if let Expr::BinaryExpr {
                    left,
                    op: BinaryOp::Or,
                    right,
                    ..
                } = &node
                {
                    if let Some(folded) = fold_equalities(left, right, &schema)
                        .or_else(|| goose_ir::stats::merge_closed_ranges(left, right, &schema))
                    {
                        return Ok(Transformed::yes(folded));
                    }
                }
                factor_common_conjuncts(node)
            })?;
            let mut result = push_filter_through(input.take(), norm.data, definitions, stats)?;
            result.transformed |= norm.transformed || folded.transformed;
            Ok(result)
        }
        _ => Ok(Transformed::no(node)),
    }
}

fn build_pushdown_map(
    schema: &goose_ir::Schema,
    exprs: &[Expr],
    input: &goose_ir::Schema,
) -> HashMap<ColumnKey, Expr> {
    let mut seen_keys = HashSet::new();
    let mut duplicate_keys = HashSet::new();
    for field in &schema.fields {
        let key = field.key();
        if !seen_keys.insert(key.clone()) {
            duplicate_keys.insert(key);
        }
    }
    let mut mapping = HashMap::new();
    for (field, expr) in schema.fields.iter().zip(exprs) {
        let key = field.key();
        if duplicate_keys.contains(&key) {
            continue;
        }
        let inner = unalias(expr);
        if matches!(inner, Expr::Column { .. })
            || goose_function::expr_is_infallible(inner, Some(input))
        {
            mapping.insert(key, inner.clone());
        }
    }
    mapping
}

/// Splits conjuncts into those expressible through `mapping` and those kept above.
/// A conjunct that reads a `coarse` key moves only when it cannot tell apart
/// values that the key treats as equal.
fn split_mapped_conjuncts(
    conjuncts: Vec<Expr>,
    schema: &goose_ir::Schema,
    mapping: &HashMap<ColumnKey, Expr>,
    require_nonempty_refs: bool,
    coarse: &HashSet<ColumnKey>,
) -> Result<(Vec<Expr>, Vec<Expr>), IrError> {
    let mut pushable = Vec::new();
    let mut keep = Vec::new();
    for c in conjuncts {
        if expr_has_subquery_or_outer(&c)
            || (!keep.is_empty() && !goose_function::expr_is_infallible(&c, Some(schema)))
        {
            keep.push(c);
            continue;
        }
        let mut refs = HashSet::new();
        c.referenced_keys_in(schema, &mut refs);
        if (!require_nonempty_refs || !refs.is_empty())
            && refs.iter().all(|r| mapping.contains_key(r))
            && (refs.is_disjoint(coarse) || respects_value_equality(&c))
        {
            pushable.push(substitute_columns(c, schema, mapping)?);
        } else {
            keep.push(c);
        }
    }
    Ok((pushable, keep))
}

/// Whether `e` gives one result for all values that compare equal, such as -0.0
/// and 0.0. Comparisons qualify; casts and arithmetic like `1 / x` do not.
fn respects_value_equality(e: &Expr) -> bool {
    match e {
        Expr::Column { .. } | Expr::Literal(_) => true,
        Expr::Alias { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        } => respects_value_equality(expr),
        // Equal numbers convert to equal numbers; text renders -0.0 and 0.0 apart.
        Expr::Cast { expr, data_type } | Expr::TryCast { expr, data_type }
            if data_type.is_numeric() =>
        {
            respects_value_equality(expr)
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() || op.is_distinct_comparison() || op.is_logical() => {
            respects_value_equality(left) && respects_value_equality(right)
        }
        Expr::Between {
            expr, low, high, ..
        } => [expr, low, high]
            .into_iter()
            .all(|e| respects_value_equality(e)),
        Expr::InList { expr, list, .. } => {
            respects_value_equality(expr) && list.iter().all(respects_value_equality)
        }
        _ => false,
    }
}

/// Splits conjuncts into those `movable` below a node and those kept above it. AND
/// evaluates a conjunct only where every earlier one is not FALSE, so a conjunct that
/// can fail moves only while no earlier conjunct stays behind. Subqueries and outer
/// references always stay above.
fn split_ordered(
    conjuncts: Vec<Expr>,
    schema: &goose_ir::Schema,
    mut movable: impl FnMut(&Expr) -> bool,
) -> (Vec<Expr>, Vec<Expr>) {
    let (mut push, mut keep) = (Vec::new(), Vec::new());
    for c in conjuncts {
        if !expr_has_subquery_or_outer(&c)
            && movable(&c)
            && (keep.is_empty() || goose_function::expr_is_infallible(&c, Some(schema)))
        {
            push.push(c);
        } else {
            keep.push(c);
        }
    }
    (push, keep)
}

fn push_filter_through(
    mut input: LogicalPlan,
    predicate: Expr,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> Result<Transformed<LogicalPlan>, IrError> {
    let conjuncts = split_conjunction(predicate.clone());
    match &mut input {
        LogicalPlan::Unnest {
            input: child,
            fields,
            ..
        } => {
            let mut schema = child.schema();
            let keys: HashSet<_> = schema.fields.iter().map(goose_ir::Field::key).collect();
            schema.fields.extend(fields.iter().cloned());
            let (push, keep): (Vec<_>, Vec<_>) = conjuncts.into_iter().partition(|pred| {
                let mut refs = HashSet::new();
                pred.referenced_keys_in(&schema, &mut refs);
                pred.is_infallible() && !refs.is_empty() && refs.is_subset(&keys)
            });
            let changed = push_child_filter(child, push);
            Ok(Transformed {
                data: wrap_filter(input, keep),
                transformed: changed,
            })
        }
        LogicalPlan::Expand {
            input: child,
            projections,
            schema,
        } => {
            let mut map = HashMap::new();
            if let Some(first) = projections.first() {
                for (i, (field, expr)) in schema.fields.iter().zip(first).enumerate() {
                    // A NULL padding expression cannot be pushed. An invariant nullable input
                    // column can: its value, including each real NULL, is
                    // identical in every expanded row.
                    if !matches!(expr, Expr::Literal(_))
                        && projections.iter().all(|p| p.get(i) == Some(expr))
                    {
                        map.insert(field.key(), expr.clone());
                    }
                }
            }
            let (pushed, kept) = split_ordered(conjuncts, schema, |pred| {
                let mut refs = HashSet::new();
                pred.referenced_keys_in(schema, &mut refs);
                !refs.is_empty() && refs.iter().all(|k| map.contains_key(k))
            });
            let pushed = pushed
                .into_iter()
                .map(|pred| substitute_columns(pred, schema, &map))
                .collect::<Result<Vec<_>, _>>()?;
            let changed = push_child_filter(child, pushed);
            Ok(Transformed {
                data: wrap_filter(input, kept),
                transformed: changed,
            })
        }
        LogicalPlan::Window {
            input: child,
            window_exprs,
            schema,
            ..
        } => {
            // A partition limit drops rows, so only an infallible conjunct may see them.
            let (push, keep) = split_ordered(conjuncts, schema, |c| {
                let mut refs = HashSet::new();
                c.referenced_column_keys(&mut refs);
                goose_function::expr_is_infallible(c, Some(schema))
                    && !refs.is_empty()
                    && (respects_value_equality(c)
                        || refs.iter().all(|key| {
                            schema.index_of_key(key).is_some_and(|i| {
                                goose_ir::properties::is_substitutable_eq_type(
                                    &schema.field(i).data_type,
                                )
                            })
                        }))
                    && refs.iter().all(|key| {
                        window_exprs.iter().all(|w| {
                            w.partition_by.iter().any(|e| {
                                matches!(e, Expr::Column { id, name, .. }
                                    if ColumnKey::from_column(*id, name) == *key)
                            })
                        })
                    })
            });
            let changed = push_child_filter(child, push);
            Ok(Transformed {
                data: wrap_filter(input, keep),
                transformed: changed,
            })
        }
        LogicalPlan::Union { inputs, schema, .. }
            if inputs.iter().all(|p| {
                let branch = p.schema();
                branch.len() == schema.len()
                    && schema
                        .fields
                        .iter()
                        .zip(&branch.fields)
                        .enumerate()
                        .all(|(i, (out, f))| {
                            out.data_type == f.data_type
                                && schema.index_of_key(&out.key()) == Some(i)
                                && branch.index_of_key(&f.key()) == Some(i)
                        })
            }) =>
        {
            let (push, keep) = split_ordered(conjuncts, schema, |_| true);
            let Some(pushed) = combine_conjunction(push) else {
                return Ok(Transformed::no(LogicalPlan::Filter {
                    input: Box::new(input),
                    predicate,
                }));
            };
            for branch_plan in inputs.iter_mut() {
                let branch = branch_plan.schema();
                let map = schema
                    .fields
                    .iter()
                    .zip(&branch.fields)
                    .map(|(out, f)| (out.key(), col_ref(f)))
                    .collect();
                let inner = branch_plan.take();
                *branch_plan = LogicalPlan::Filter {
                    predicate: substitute_columns(pushed.clone(), schema, &map)?,
                    input: Box::new(inner),
                };
            }
            Ok(Transformed::yes(wrap_filter(input, keep)))
        }
        LogicalPlan::TableScan(spec) if spec.limit.is_none() => {
            let mut added = false;
            let bounds = conjuncts
                .iter()
                .flat_map(|c| scan_bounds(c, &spec.schema))
                .collect::<Vec<_>>();
            for c in conjuncts.into_iter().chain(bounds) {
                if !spec.filters.contains(&c) {
                    spec.filters.push(c);
                    added = true;
                }
            }
            let filter_node = LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            };
            if added {
                Ok(Transformed::yes(filter_node))
            } else {
                Ok(Transformed::no(filter_node))
            }
        }
        LogicalPlan::Filter {
            input: inner,
            predicate: inner_pred,
        } => {
            let mut merged = split_conjunction(inner_pred.take());
            for c in conjuncts {
                if !merged.contains(&c) {
                    merged.push(c);
                }
            }
            let combined = combine_conjunction(merged).unwrap();
            let res = push_filter_through(inner.take(), combined, definitions, stats)?;
            Ok(Transformed::yes(res.data))
        }
        LogicalPlan::Project {
            input: proj_input,
            exprs,
            schema,
        } => {
            // Keyed by authoritative ColumnKey (ColumnId when bound), so distinct outputs with
            // duplicate display names never block pushdown.
            let mapping = build_pushdown_map(schema, exprs, &proj_input.schema());
            let (pushable, keep) =
                split_mapped_conjuncts(conjuncts, schema, &mapping, false, &HashSet::new())?;
            if !push_child_filter(proj_input, pushable) {
                return Ok(Transformed::no(LogicalPlan::Filter {
                    input: Box::new(input),
                    predicate,
                }));
            }
            Ok(Transformed::yes(wrap_filter(input, keep)))
        }
        LogicalPlan::SubqueryAlias {
            input: sub_input,
            alias,
            ..
        } => {
            let stripped = strip_qualifier(predicate, alias)?;
            push_child_filter(sub_input, vec![stripped]);
            Ok(Transformed::yes(input))
        }
        LogicalPlan::Aggregate {
            default_groups,
            input: agg_input,
            group_exprs,
            schema,
            ..
        } => {
            if group_exprs.is_empty() || !default_groups.is_empty() {
                // Global aggregate: cannot push predicates below aggregate (empty input still
                // yields 1 row).
                return Ok(Transformed::no(LogicalPlan::Filter {
                    input: Box::new(input),
                    predicate,
                }));
            }
            let group_map = build_pushdown_map(schema, group_exprs, &agg_input.schema());
            // Grouping merges -0.0 with 0.0, so aggregates see members a filter could split.
            let coarse = schema
                .fields
                .iter()
                .take(group_exprs.len())
                .filter(|f| !goose_ir::properties::is_substitutable_eq_type(&f.data_type))
                .map(goose_ir::Field::key)
                .collect();
            let (pushable, keep) =
                split_mapped_conjuncts(conjuncts, schema, &group_map, true, &coarse)?;
            if !push_child_filter(agg_input, pushable) {
                return Ok(Transformed::no(LogicalPlan::Filter {
                    input: Box::new(input),
                    predicate,
                }));
            }
            Ok(Transformed::yes(wrap_filter(input, keep)))
        }
        LogicalPlan::AsofJoin {
            left,
            right,
            schema,
            ..
        } => {
            // An unmatched left row may not reach this filter, so a pushed conjunct
            // must not fail on it.
            let columns = JoinColumns::new(left, right);
            let (push_left, keep) = split_ordered(conjuncts, schema, |c| {
                columns.side(c) == JoinSide::Left
                    && goose_function::expr_is_infallible(c, Some(schema))
            });
            if !push_child_filter(left, push_left) {
                return Ok(Transformed::no(LogicalPlan::Filter {
                    input: Box::new(input),
                    predicate,
                }));
            }
            Ok(Transformed::yes(wrap_filter(input, keep)))
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            filter,
            schema,
        } => {
            let columns = JoinColumns::new(left, right);
            let mut push_left = Vec::new();
            let mut push_right = Vec::new();
            let mut keep_above = Vec::new();
            let mut pushed_any = false;

            for c in conjuncts {
                let side = columns.side(&c);
                if side == JoinSide::Both
                    && matches!(
                        c,
                        Expr::BinaryExpr {
                            op: BinaryOp::Or,
                            ..
                        }
                    )
                {
                    if matches!(
                        *join_type,
                        JoinType::Inner | JoinType::Cross | JoinType::Left
                    ) {
                        if let Some(p) =
                            side_predicate(&c, &columns.left, &columns.right, Some(schema))
                        {
                            pushed_any |= push_implied(left, p)?;
                        }
                    }
                    if matches!(
                        *join_type,
                        JoinType::Inner | JoinType::Cross | JoinType::Right
                    ) {
                        if let Some(p) =
                            side_predicate(&c, &columns.right, &columns.left, Some(schema))
                        {
                            pushed_any |= push_implied(right, p)?;
                        }
                    }
                    keep_above.push(c);
                    continue;
                }
                if !goose_function::expr_is_infallible(&c, Some(schema))
                    && !(matches!(*join_type, JoinType::Inner | JoinType::Cross)
                        && offset::safe_equality(&c, left, right, &columns, definitions, stats))
                {
                    keep_above.push(c);
                    continue;
                }
                match (side, *join_type) {
                    (
                        JoinSide::Left,
                        JoinType::Inner
                        | JoinType::Cross
                        | JoinType::Single
                        | JoinType::LeftMark
                        | JoinType::LeftMarkIn
                        | JoinType::Left
                        | JoinType::LeftSemi
                        | JoinType::LeftAnti,
                    ) => push_left.push(c),
                    (JoinSide::Right, JoinType::Inner | JoinType::Cross | JoinType::Right) => {
                        push_right.push(c)
                    }
                    (JoinSide::Both, JoinType::Inner | JoinType::Cross) => {
                        if let Some(keys) = columns.equijoin(&c) {
                            on.push(keys);
                            *join_type = JoinType::Inner;
                        } else {
                            *filter = Some(match filter.take() {
                                Some(prev) => prev.and(c),
                                None => c,
                            });
                        }
                    }
                    _ => {
                        keep_above.push(c);
                        continue;
                    }
                }
                pushed_any = true;
            }

            if !pushed_any {
                return Ok(Transformed::no(LogicalPlan::Filter {
                    input: Box::new(input),
                    predicate,
                }));
            }

            push_child_filter(left, push_left);
            push_child_filter(right, push_right);
            Ok(Transformed::yes(wrap_filter(input, keep_above)))
        }
        LogicalPlan::Sort {
            input: sort_input, ..
        } => {
            push_child_filter(sort_input, vec![predicate]);
            Ok(Transformed::yes(input))
        }
        LogicalPlan::Distinct { input: dist_input } => {
            push_child_filter(dist_input, vec![predicate]);
            Ok(Transformed::yes(input))
        }
        LogicalPlan::WithCtes { body, .. } => {
            push_child_filter(body, vec![predicate]);
            Ok(Transformed::yes(input))
        }
        _ => Ok(Transformed::no(LogicalPlan::Filter {
            input: Box::new(input),
            predicate,
        })),
    }
}

// Normalize the implied filter through the child before testing for change.
// Existing scan predicates and stacked filters deduplicate after alias substitution.
pub(super) fn push_implied(child: &mut LogicalPlan, predicate: Expr) -> Result<bool, IrError> {
    let (plan, _) = PredicatePushdown.optimize(LogicalPlan::Filter {
        input: Box::new(child.clone()),
        predicate,
    })?;
    if plan == *child {
        return Ok(false);
    }
    *child = plan;
    Ok(true)
}

#[derive(PartialEq, Eq)]
enum JoinSide {
    Left,
    Right,
    Both,
    Neither,
}

struct JoinColumns {
    left: HashSet<ColumnKey>,
    right: HashSet<ColumnKey>,
}

impl JoinColumns {
    fn new(left: &LogicalPlan, right: &LogicalPlan) -> Self {
        let keys = |p: &LogicalPlan| p.schema_ref().fields.iter().map(|f| f.key()).collect();
        Self {
            left: keys(left),
            right: keys(right),
        }
    }
    fn side(&self, expr: &Expr) -> JoinSide {
        let mut refs = HashSet::new();
        expr.referenced_column_keys(&mut refs);
        match (
            !refs.is_disjoint(&self.left),
            !refs.is_disjoint(&self.right),
        ) {
            (true, false) if refs.is_subset(&self.left) => JoinSide::Left,
            (false, true) if refs.is_subset(&self.right) => JoinSide::Right,
            (true, true) => JoinSide::Both,
            _ => JoinSide::Neither,
        }
    }
    fn equijoin(&self, expr: &Expr) -> Option<(Expr, Expr)> {
        let Expr::BinaryExpr {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } = expr
        else {
            return None;
        };
        let (l, r) = match (self.side(left), self.side(right)) {
            (JoinSide::Left, JoinSide::Right) => (left, right),
            (JoinSide::Right, JoinSide::Left) => (right, left),
            _ => return None,
        };
        Some(((**l).clone(), (**r).clone()))
    }
}
fn substitute_columns(
    expr: Expr,
    schema: &goose_ir::Schema,
    map: &HashMap<ColumnKey, Expr>,
) -> Result<Expr, IrError> {
    let res = goose_ir::transform_expr_up_infallible(expr, &mut |node| match &node {
        Expr::Column {
            id,
            name,
            qualifier,
            ..
        } => {
            let key = if id.is_bound() {
                ColumnKey::Id(*id)
            } else if let Some(idx) = schema.index_of_column(qualifier.as_deref(), name) {
                schema.field(idx).key()
            } else {
                ColumnKey::Name(name.clone())
            };
            if let Some(replacement) = map.get(&key) {
                Transformed::yes(replacement.clone())
            } else {
                Transformed::no(node)
            }
        }
        _ => Transformed::no(node),
    });
    Ok(res.data)
}

fn strip_qualifier(expr: Expr, alias: &str) -> Result<Expr, IrError> {
    let res = goose_ir::transform_expr_up_infallible(expr, &mut |mut node| match &mut node {
        Expr::Column {
            qualifier: q @ Some(_),
            ..
        } if q.as_deref() == Some(alias) => {
            *q = None;
            Transformed::yes(node)
        }
        _ => Transformed::no(node),
    });
    Ok(res.data)
}

/// Extract common conjuncts so a join key present in every OR arm can become a hash key.
/// SQL AND/OR distribution also holds for UNKNOWN.
///
/// AND evaluates its right operand only where the left is not FALSE, so hoisting a
/// conjunct ahead of the others can evaluate it on rows an arm had already rejected.
/// A shared conjunct moves only when it cannot fail, or when in both arms every
/// conjunct evaluated before it also moves. The hoisted prefix keeps the left arm's
/// order, so `(a <> 0 AND 1 / a > 1) OR (a > 0 AND 1 / a > 1)` stays unchanged.
pub(super) fn factor_common_conjuncts(mut expr: Expr) -> Result<Transformed<Expr>, IrError> {
    let Expr::BinaryExpr {
        left,
        op: BinaryOp::Or,
        right,
        ..
    } = &mut expr
    else {
        return Ok(Transformed::no(expr));
    };
    let lhs = split_conjunction(left.take());
    let mut rhs = split_conjunction(right.take());
    let total = |e: &Expr| e.is_infallible_with(None, true, &goose_function::scalar_is_total, None);
    let mut shared = Vec::new();
    let mut rest = Vec::new();
    for (k, e) in lhs.iter().enumerate() {
        let hoist = rhs.iter().position(|r| r == e).filter(|&i| {
            // An earlier right-arm conjunct moves too when it is infallible and shared.
            total(e)
                || (rest.is_empty()
                    && rhs[..i]
                        .iter()
                        .all(|r| total(r) && lhs[k + 1..].contains(r)))
        });
        match hoist {
            Some(i) => shared.push(rhs.remove(i)),
            None => rest.push(e.clone()),
        }
    }
    if shared.is_empty() {
        return Ok(Transformed::no(
            combine_conjunction(rest)
                .unwrap()
                .or(combine_conjunction(rhs).unwrap()),
        ));
    }
    if let (Some(l), Some(r)) = (combine_conjunction(rest), combine_conjunction(rhs)) {
        shared.push(l.or(r));
    }
    Ok(Transformed::yes(combine_conjunction(shared).unwrap()))
}

#[cfg(test)]
mod tests {
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::col_typed;
    use goose_ir::lit;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;

    use super::*;

    #[test]
    fn only_comparisons_move_below_a_float_grouping_key() {
        let f = col_typed(None, "f", DataType::Float64);
        let text = || Expr::Cast {
            expr: Box::new(f.clone()),
            data_type: DataType::Utf8,
        };
        let wide = Expr::Cast {
            expr: Box::new(f.clone()),
            data_type: DataType::Float64,
        };
        // -0.0 and 0.0 compare equal, so comparisons and numeric casts agree on both.
        for kept in [
            f.clone().eq(lit(0.0f64)),
            f.clone().gt(lit(1.0f64)).or(goose_ir::is_null(f.clone())),
            wide.gt(lit(0i64)),
        ] {
            assert!(respects_value_equality(&kept), "{kept:?}");
        }
        // Text renders the zeros apart and `1 / f` maps them to opposite infinities.
        for split in [
            text().eq(lit("-0")),
            binary(lit(1.0f64), BinaryOp::Div, f.clone()).lt(lit(0.0f64)),
        ] {
            assert!(!respects_value_equality(&split), "{split:?}");
        }
    }

    #[test]
    fn factoring_keeps_fallible_conjuncts_behind_their_guards() {
        let a = col_typed(None, "a", DataType::Int64);
        let ratio = binary(lit(1i64), BinaryOp::Div, a.clone()).gt(lit(1.0f64));
        let positive = a.clone().gt(lit(0i64));
        let negative = a.clone().lt(lit(0i64));

        // `(a <> 0 AND 1 / a > 1) OR (a > 0 AND 1 / a > 1)` must not divide by zero.
        let guarded = a
            .clone()
            .neq(lit(0i64))
            .and(ratio.clone())
            .or(positive.clone().and(ratio.clone()));
        let out = factor_common_conjuncts(guarded.clone()).unwrap();
        assert!(!out.transformed);
        assert_eq!(out.data, guarded);

        // A shared conjunct that leads both arms already runs on every row.
        let leading = ratio
            .clone()
            .and(positive.clone())
            .or(ratio.clone().and(negative.clone()));
        let out = factor_common_conjuncts(leading).unwrap();
        assert!(out.transformed);
        assert_eq!(
            out.data,
            ratio.clone().and(positive.clone().or(negative.clone()))
        );

        // An infallible shared conjunct moves from any position.
        let key = a.clone().eq(lit(7i64));
        let trailing = positive
            .clone()
            .and(key.clone())
            .or(negative.clone().and(key.clone()));
        let out = factor_common_conjuncts(trailing).unwrap();
        assert!(out.transformed);
        assert_eq!(out.data, key.and(positive.or(negative)));
    }

    #[test]
    fn window_pushdown_moves_only_infallible_partition_filters() {
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, false)]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
        let a = col_typed(None, "a", DataType::Int64);
        let window = WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![a.clone()],
            order_by: vec![],
            frame: None,
            filter: None,
            output_name: "rn".into(),
            data_type: DataType::Int64,
        };
        let window_schema =
            WindowExpr::stage_schema(std::slice::from_ref(&window), None, &schema).unwrap();
        let ratio = binary(lit(1i64), BinaryOp::Div, a.clone()).gt(lit(1.0f64));
        let plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Window {
                input: Box::new(scan),
                window_exprs: vec![window],
                partition_limit: Some(1),
                schema: window_schema,
            }),
            predicate: a.gt(lit(1i64)).and(ratio.clone()),
        };
        let (plan, changed) = PredicatePushdown.optimize(plan).unwrap();
        assert!(changed);
        let LogicalPlan::Filter { input, predicate } = &plan else {
            panic!("{}", plan.display_tree())
        };
        assert_eq!(*predicate, ratio);
        assert!(matches!(input.as_ref(), LogicalPlan::Window { .. }));
    }

    #[test]
    fn project_pushdown_treats_try_as_recovering_its_inner_errors() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema));
        let ratio = Expr::Try(Box::new(Expr::BinaryExpr {
            left: Box::new(col("a")),
            op: BinaryOp::IntDiv,
            right: Box::new(col("b")),
            data_type: DataType::Int64,
        }));
        let project = LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![ratio.alias("ratio")],
            schema: Schema::new(vec![Field::new("ratio", DataType::Int64, true)]),
        };
        let filter = LogicalPlan::Filter {
            input: Box::new(project),
            predicate: col("ratio").gt(lit(1i64)),
        };
        let (plan, changed) = PredicatePushdown.optimize(filter).unwrap();
        assert!(changed);
        assert!(matches!(plan, LogicalPlan::Project { .. }));
    }

    #[test]
    fn project_pushdown_guards_duplicates_fallible_exprs_and_outer_columns() {
        let base_schema = Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", base_schema));

        // 1. Duplicate output field names must not be pushed down.
        let dup_proj = LogicalPlan::Project {
            input: Box::new(scan.clone()),
            exprs: vec![col("a").alias("x"), col("b").alias("x")],
            schema: Schema::new(vec![
                Field::new("x", DataType::Int64, false),
                Field::new("x", DataType::Int64, false),
            ]),
        };
        let dup_filter = LogicalPlan::Filter {
            input: Box::new(dup_proj),
            predicate: col("x").gt(lit(5i64)),
        };
        let out = PredicatePushdown.optimize(dup_filter).unwrap().0;
        assert!(matches!(out, LogicalPlan::Filter { .. }));

        // 2. Fallible computed alias (a / b AS ratio) must not be pushed below Project.
        let div_proj = LogicalPlan::Project {
            input: Box::new(scan.clone()),
            exprs: vec![
                col("b"),
                Expr::BinaryExpr {
                    left: Box::new(col("a")),
                    op: BinaryOp::IntDiv,
                    right: Box::new(col("b")),
                    data_type: DataType::Int64,
                }
                .alias("ratio"),
            ],
            schema: Schema::new(vec![
                Field::new("b", DataType::Int64, false),
                Field::new("ratio", DataType::Int64, false),
            ]),
        };
        let div_filter = LogicalPlan::Filter {
            input: Box::new(div_proj),
            predicate: col("ratio").gt(lit(1i64)),
        };
        let out = PredicatePushdown.optimize(div_filter).unwrap().0;
        assert!(matches!(out, LogicalPlan::Filter { .. }));

        // 3. Clean column rename IS pushed below Project.
        let clean_proj = LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![col("a").alias("renamed_a")],
            schema: Schema::new(vec![Field::new("renamed_a", DataType::Int64, false)]),
        };
        let clean_filter = LogicalPlan::Filter {
            input: Box::new(clean_proj),
            predicate: col("renamed_a").gt(lit(10i64)),
        };
        let out = PredicatePushdown.optimize(clean_filter).unwrap().0;
        assert!(matches!(out, LogicalPlan::Project { .. }));
    }
}
