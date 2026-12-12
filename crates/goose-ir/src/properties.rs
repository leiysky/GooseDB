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

//! Proven output properties. Cardinality estimates and statistics are deliberately
//! excluded: these facts may authorize changes to the rows a plan produces.

mod multiplicity;

use std::collections::HashMap;

use crate::DataType;
use crate::Expr;
use crate::LogicalPlan;
use crate::ScalarValue;
use crate::Schema;
use crate::SortExpr;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OrderKey {
    pub slot: usize,
    pub ascending: bool,
    pub nulls_first: bool,
}

/// Bind a column exactly as evaluation does, using authoritative [`crate::ColumnId`] when bound and
/// rejecting ambiguous bare name matches when unbound.
pub fn column_slot(e: &Expr, schema: &Schema) -> Option<usize> {
    let Expr::Column {
        id,
        qualifier,
        name,
        ..
    } = e
    else {
        return None;
    };
    let i = schema.resolve_column(*id, qualifier.as_deref(), name)?;
    if id.is_bound() && schema.fields[i].id == Some(*id) {
        let dup = schema.fields[i + 1..].iter().any(|f| f.id == Some(*id));
        return (!dup).then_some(i);
    }
    let ambiguous = if let Some(q) = qualifier.as_deref() {
        schema.fields[i + 1..].iter().any(|f| {
            (f.qualifier.as_deref() == Some(q) && f.name == *name)
                || f.name
                    .strip_prefix(q)
                    .and_then(|rest| rest.strip_prefix('.'))
                    == Some(name.as_str())
        })
    } else {
        let field = &schema.fields[i].name;
        schema.fields[i + 1..].iter().any(|f| &f.name == field)
    };
    (!ambiguous).then_some(i)
}

/// Bind through aliases only. Computed or ambiguous columns have no direct slot.
pub fn direct_slot(mut expr: &Expr, schema: &Schema) -> Option<usize> {
    while let Expr::Alias { expr: inner, .. } = expr {
        expr = inner;
    }
    column_slot(expr, schema)
}

/// Map input slots to their first representation-preserving projected outputs.
/// Binding proceeds only as far as the requested keys, shared across all proofs.
pub fn projected_slots<'a>(
    exprs: &'a [Expr],
    input: &'a Schema,
    output: &'a Schema,
) -> impl FnMut(usize) -> Option<usize> + 'a {
    let mut positions = None;
    let mut remaining = exprs.iter().zip(&output.fields).enumerate();
    move |wanted| {
        let positions = positions.get_or_insert_with(|| vec![None; input.len()]);
        if positions.get(wanted)?.is_none() {
            for (out, (expr, field)) in remaining.by_ref() {
                if let Some(i) = direct_slot(expr, input)
                    .filter(|&i| input.field(i).data_type == field.data_type)
                {
                    positions[i].get_or_insert(out);
                    if i == wanted {
                        break;
                    }
                }
            }
        }
        positions[wanted]
    }
}

/// Only equal physical types can share a partition or a built key filter.
pub fn equal_slots(left: &Expr, right: &Expr, ls: &Schema, rs: &Schema) -> Option<(usize, usize)> {
    let (l, r) = (direct_slot(left, ls)?, direct_slot(right, rs)?);
    (ls.field(l).data_type == rs.field(r).data_type).then_some((l, r))
}

/// Runtime membership accepts only ordinary equalities. Cardinality and
/// partitioning callers may pass an empty mask to include null-safe pairs.
pub fn equal_key_slots<'a>(
    on: &'a [(Expr, Expr)],
    null_safe: &'a [bool],
    ls: &'a Schema,
    rs: &'a Schema,
) -> impl Iterator<Item = (usize, usize)> + 'a {
    on.iter()
        .enumerate()
        .filter(|(i, _)| null_safe.get(*i) != Some(&true))
        .filter_map(|(_, (l, r))| equal_slots(l, r, ls, rs))
}

/// SQL equality preserves exact representation for these types.
pub fn is_substitutable_eq_type(ty: &DataType) -> bool {
    !ty.is_float() && *ty != DataType::Variant
}

/// Scalar result of an aggregate over exactly one row, when its typed expression
/// preserves the aggregate's NULL and numeric semantics.
pub fn singleton_aggregate_expr(mut agg: &Expr, schema: &Schema) -> Option<Expr> {
    use crate::AggFunc;
    while let Expr::Alias { expr, .. } = agg {
        agg = expr;
    }
    let Expr::Aggregate {
        func,
        args,
        filter: None,
        order_by,
        data_type,
        ..
    } = agg
    else {
        return None;
    };
    if !order_by.is_empty() {
        return None;
    }
    let scalar_input = |e: &Expr| match e {
        Expr::ScalarFunction {
            func: crate::ScalarFunc::Coalesce,
            args,
            ..
        } => {
            args.iter()
                .all(|arg| column_slot(arg, schema).is_some() || matches!(arg, Expr::Literal(_)))
                && e.is_infallible_with(
                    Some(schema),
                    false,
                    &|f| f == crate::ScalarFunc::Coalesce,
                    None,
                )
        }
        _ => column_slot(e, schema).is_some(),
    };
    let value = match (*func, args.as_slice()) {
        (AggFunc::Count, []) => crate::lit(1_i64),
        (AggFunc::Count, [col]) if column_slot(col, schema).is_some() => Expr::Case {
            operand: None,
            when_then: vec![(Expr::IsNull(Box::new(col.clone())), crate::lit(0_i64))],
            else_expr: Some(Box::new(crate::lit(1_i64))),
            data_type: DataType::Int64,
        },
        (AggFunc::Min | AggFunc::Max, [col])
            if column_slot(col, schema).is_some() && is_substitutable_eq_type(data_type) =>
        {
            col.clone()
        }
        (AggFunc::Sum, [col])
            if scalar_input(col)
                && (data_type.is_integer() || matches!(data_type, DataType::Decimal(..))) =>
        {
            crate::cast(col.clone(), data_type.clone())
        }
        _ => return None,
    };
    Some(value)
}

pub fn expression_constant<'a>(
    expr: &'a Expr,
    schema: &Schema,
    constants: &'a HashMap<usize, ScalarValue>,
) -> Option<&'a ScalarValue> {
    let inner = match expr {
        Expr::Alias { expr, .. } => expr.as_ref(),
        other => other,
    };
    let value = match inner {
        Expr::Literal(v) => v,
        _ if constants.is_empty() => return None,
        other => {
            let slot = column_slot(other, schema)?;
            let value = constants.get(&slot)?;
            if value.data_type() != schema.field(slot).data_type {
                return None;
            }
            value
        }
    };
    (!value.is_null() && is_substitutable_eq_type(&value.data_type())).then_some(value)
}

fn project_constants(
    exprs: &[Expr],
    input: &Schema,
    output: &Schema,
    constants: &HashMap<usize, ScalarValue>,
) -> HashMap<usize, ScalarValue> {
    exprs
        .iter()
        .zip(&output.fields)
        .enumerate()
        .filter_map(|(i, (e, f))| {
            let v = expression_constant(e, input, constants)?;
            (f.data_type == v.data_type()).then(|| (i, v.clone()))
        })
        .collect()
}

fn collect_constants(expr: &Expr, schema: &Schema, out: &mut HashMap<usize, ScalarValue>) {
    let Expr::BinaryExpr {
        left, op, right, ..
    } = expr
    else {
        return;
    };
    match op {
        crate::BinaryOp::And => {
            collect_constants(left, schema, out);
            collect_constants(right, schema, out);
        }
        crate::BinaryOp::Eq => {
            for (col, value) in [(left, right), (right, left)] {
                if let (Some(i), Expr::Literal(v)) = (column_slot(col, schema), value.as_ref()) {
                    let ty = &schema.field(i).data_type;
                    if !v.is_null() && v.data_type() == *ty && is_substitutable_eq_type(ty) {
                        out.insert(i, v.clone());
                    }
                }
            }
        }
        _ => {}
    }
}

impl OrderKey {
    pub fn resolve(key: &SortExpr, schema: &Schema) -> Option<Self> {
        Some(Self {
            slot: direct_slot(&key.expr, schema)?,
            ascending: key.asc,
            nulls_first: key.nulls_first,
        })
    }
    /// The longest leading sequence representable as output columns.
    pub fn prefix(keys: &[SortExpr], schema: &Schema) -> Vec<Self> {
        keys.iter()
            .map_while(|key| Self::resolve(key, schema))
            .collect()
    }

    pub fn satisfies(delivered: &[Self], required: &[SortExpr], schema: &Schema) -> bool {
        !required.is_empty()
            && required.len() <= delivered.len()
            && required
                .iter()
                .zip(delivered)
                .all(|(key, delivered)| Self::resolve(key, schema) == Some(*delivered))
    }

    pub fn remap(
        delivered: &[Self],
        mut output_slot: impl FnMut(usize) -> Option<usize>,
    ) -> Vec<Self> {
        delivered
            .iter()
            .map_while(|key| {
                Some(Self {
                    slot: output_slot(key.slot)?,
                    ..*key
                })
            })
            .collect()
    }
}

/// Nonredundant positional keys proven unique within their caller's scope.
/// An empty key proves at most one row. An empty set carries no proof.
#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub struct UniqueKeySet(Vec<Vec<usize>>);

impl UniqueKeySet {
    pub fn one(key: Vec<usize>) -> Self {
        Self(vec![key])
    }

    pub fn iter(&self) -> impl Iterator<Item = &[usize]> {
        self.0.iter().map(Vec::as_slice)
    }

    pub fn unique_on(&self, slots: &[usize]) -> bool {
        self.iter().any(|key| key.iter().all(|i| slots.contains(i)))
    }

    /// Extra grouping expressions cannot merge rows already distinguished by
    /// the direct, typed output slots of a candidate key.
    pub fn unique_on_exprs(&self, exprs: &[Expr], schema: &Schema) -> bool {
        self.iter().any(|key| {
            key.iter()
                .all(|&i| exprs.iter().any(|e| direct_slot(e, schema) == Some(i)))
        })
    }

    pub fn remap(&self, mut position: impl FnMut(usize) -> Option<usize>) -> Self {
        Self(
            self.iter()
                .filter_map(|key| key.iter().copied().map(&mut position).collect())
                .collect(),
        )
    }

    fn canonical(mut keys: Vec<Vec<usize>>, constants: &HashMap<usize, ScalarValue>) -> Self {
        for key in &mut keys {
            key.retain(|i| !constants.contains_key(i));
            key.sort_unstable();
            key.dedup();
        }
        keys.sort_unstable_by(|a, b| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
        let mut set = Self::default();
        for key in keys {
            if !set.unique_on(&key) {
                set.0.push(key);
                // Bound the search on wide joins.
                if set.0.len() == 16 {
                    break;
                }
            }
        }
        set
    }
}

#[derive(Default, Debug, Clone)]
pub struct LogicalProperties {
    pub min_rows: usize,
    pub max_rows: Option<usize>,
    /// All SQL expressions in this subtree are safe on an enlarged evaluation domain.
    pub infallible: bool,
    pub unique_keys: UniqueKeySet,
    /// Non-null, representation-preserving constants keyed by output slot.
    pub constants: HashMap<usize, ScalarValue>,
    /// Longest proven leading order of direct output slots.
    pub ordering: Vec<OrderKey>,
}

impl LogicalProperties {
    pub fn derive(plan: &LogicalPlan) -> Self {
        Self::with_ctes(plan, &HashMap::new())
    }

    pub fn with_ctes(plan: &LogicalPlan, ctes: &HashMap<u64, LogicalPlan>) -> Self {
        Self::derive_in(plan, ctes, &mut HashMap::new())
    }

    pub fn in_scope(plan: &LogicalPlan, scope: &HashMap<u64, Self>) -> Self {
        Self::derive_in(plan, &HashMap::new(), &mut scope.clone())
    }

    #[stacksafe::stacksafe]
    fn derive_in(
        plan: &LogicalPlan,
        ctes: &HashMap<u64, LogicalPlan>,
        scoped: &mut HashMap<u64, Self>,
    ) -> Self {
        match plan {
            LogicalPlan::CteRef { id, .. } => {
                let mut p = if let Some(p) = scoped.get(id) {
                    p.clone()
                } else if let Some(def) = ctes.get(id) {
                    // Unknown for recursive references, including malformed cyclic IR.
                    scoped.insert(*id, Self::default());
                    let p = Self::derive_in(def, ctes, scoped);
                    scoped.remove(id);
                    p
                } else {
                    Self::default()
                };
                // Materialized reads can interleave producer streams.
                p.ordering.clear();
                p
            }
            LogicalPlan::WithCtes { ctes: defs, body } => {
                let mut restore = Vec::with_capacity(defs.len());
                let mut safe = true;
                for def in defs {
                    restore.push((def.id, scoped.insert(def.id, Self::default())));
                    let p = Self::derive_in(&def.plan, ctes, scoped);
                    safe &= p.infallible;
                    scoped.insert(def.id, p);
                }
                let mut p = Self::derive_in(body, ctes, scoped);
                p.infallible &= safe;
                for (id, previous) in restore.into_iter().rev() {
                    if let Some(previous) = previous {
                        scoped.insert(id, previous);
                    } else {
                        scoped.remove(&id);
                    }
                }
                p
            }
            _ => Self::from_children(
                plan,
                plan.children()
                    .into_iter()
                    .map(|p| Self::derive_in(p, ctes, scoped))
                    .collect(),
            ),
        }
    }

    /// Derive one node using facts in child order. CTE references are resolved by the caller.
    fn from_children(plan: &LogicalPlan, children: Vec<Self>) -> Self {
        let safe = children.iter().all(|p| p.infallible) && node_is_infallible(plan);
        let mut facts = Self::from_inputs(plan, children.into_iter());
        facts.infallible = safe;
        facts
    }

    fn from_inputs(plan: &LogicalPlan, mut children: impl Iterator<Item = Self>) -> Self {
        let mut next = || children.next().expect("logical input facts");
        use LogicalPlan::*;
        let exact = |rows| Self {
            min_rows: rows,
            max_rows: Some(rows),
            ..Self::default()
        };
        match plan {
            Values { rows, .. } => exact(rows.len()),
            EmptyRelation {
                produce_one_row, ..
            } => exact(usize::from(*produce_one_row)),
            // Scan limits are hints; the enclosing Limit enforces the bound.
            TableScan(_) => Self::default(),
            CteRef { .. } => Self::default(),
            WithCtes { .. } => children.last().unwrap_or_default(),
            SubqueryAlias { .. } => next(),
            Project {
                input,
                exprs,
                schema: output,
            } => {
                let mut p = next();
                let input_schema = input.schema();
                p.constants = project_constants(exprs, &input_schema, output, &p.constants);
                if p.unique_keys.iter().next().is_some() || !p.ordering.is_empty() {
                    let mut output_slot = projected_slots(exprs, &input_schema, output);
                    p.unique_keys = UniqueKeySet::canonical(
                        p.unique_keys.remap(&mut output_slot).0,
                        &p.constants,
                    );
                    p.ordering = OrderKey::remap(&p.ordering, output_slot);
                }
                p
            }
            Filter { input, predicate } => {
                let mut p = next();
                p.min_rows = 0;
                collect_constants(predicate, &input.schema(), &mut p.constants);
                let keys = p.candidate_keys().map(<[usize]>::to_vec).collect();
                p.set_candidate_keys(keys);
                p
            }
            Sort { input, exprs } | TopN { input, exprs, .. } => {
                let mut p = next();
                let schema = input.schema();
                p.ordering = OrderKey::prefix(exprs, &schema);
                if let TopN { fetch, .. } = plan {
                    p.limit(0, Some(*fetch));
                }
                p
            }
            Limit { skip, fetch, .. } => {
                let mut p = next();
                p.limit(*skip, *fetch);
                p
            }
            Distinct { input } => {
                let p = next();
                Self {
                    min_rows: p.min_rows.min(1),
                    max_rows: p.max_rows,
                    unique_keys: UniqueKeySet::one(
                        (0..input.schema().len())
                            .filter(|i| !p.constants.contains_key(i))
                            .collect(),
                    ),
                    constants: p.constants,
                    ..Self::default()
                }
            }
            Aggregate {
                group_exprs,
                default_groups,
                input,
                schema,
                ..
            } if default_groups.is_empty() => {
                if group_exprs.is_empty() {
                    return exact(1);
                }
                let p = next();
                let constants =
                    project_constants(group_exprs, &input.schema(), schema, &p.constants);
                Self {
                    min_rows: p.min_rows.min(1),
                    max_rows: p.max_rows,
                    unique_keys: UniqueKeySet::one(
                        (0..group_exprs.len())
                            .filter(|i| !constants.contains_key(i))
                            .collect(),
                    ),
                    constants,
                    ..Self::default()
                }
            }
            Join {
                left,
                right,
                join_type,
                on,
                filter,
                ..
            } => multiplicity::join(*join_type, on, filter.as_ref(), left, right, next(), next()),
            Union { all, schema, .. } | SetOperation { all, schema, .. } => {
                let operation = match plan {
                    SetOperation { op, .. } => Some(*op),
                    _ => None,
                };
                multiplicity::set(children, operation, *all, schema)
            }
            AsofJoin { join_type, .. } => {
                let mut p = next();
                p.ordering.clear();
                if *join_type == crate::AsofJoinType::Inner {
                    p.min_rows = 0;
                }
                p
            }
            Window {
                partition_limit, ..
            } => {
                let mut p = next();
                p.ordering.clear();
                if partition_limit == &Some(0) {
                    p.limit(0, Some(0));
                } else if partition_limit.is_some() {
                    p.min_rows = p.min_rows.min(1);
                }
                p
            }
            _ => Self::default(),
        }
    }

    fn limit(&mut self, skip: usize, fetch: Option<usize>) {
        self.min_rows = self
            .min_rows
            .saturating_sub(skip)
            .min(fetch.unwrap_or(usize::MAX));
        let available = self.max_rows.map(|n| n.saturating_sub(skip));
        self.max_rows = match (available, fetch) {
            (Some(a), Some(b)) => Some(a.min(b)),
            _ => available.or(fetch),
        };
    }

    pub fn candidate_keys(&self) -> impl Iterator<Item = &[usize]> {
        self.unique_keys.iter()
    }

    fn set_candidate_keys(&mut self, keys: Vec<Vec<usize>>) {
        self.unique_keys = UniqueKeySet::canonical(keys, &self.constants);
    }

    pub fn unique_on(&self, slots: &[usize]) -> bool {
        self.max_rows.is_some_and(|n| n <= 1) || self.unique_keys.unique_on(slots)
    }

    pub fn ordered_on(&self, keys: &[SortExpr], schema: &Schema) -> bool {
        let mut ordered = self
            .ordering
            .iter()
            .filter(|k| !self.constants.contains_key(&k.slot));
        !keys.is_empty()
            && keys.iter().all(|e| {
                OrderKey::resolve(e, schema).is_some_and(|k| {
                    self.constants.contains_key(&k.slot) || ordered.next() == Some(&k)
                })
            })
    }
}

/// Transform nodes bottom up using proven properties of their inputs. The rewrite must
/// preserve the original result schema, multiplicities and values.
pub fn rewrite_with_properties(
    plan: LogicalPlan,
    rewrite: &mut impl FnMut(
        LogicalPlan,
        &[LogicalProperties],
    ) -> Result<crate::Transformed<LogicalPlan>, crate::IrError>,
) -> Result<crate::Transformed<LogicalPlan>, crate::IrError> {
    #[stacksafe::stacksafe]
    fn visit(
        plan: LogicalPlan,
        scope: &HashMap<u64, LogicalProperties>,
        rewrite: &mut impl FnMut(
            LogicalPlan,
            &[LogicalProperties],
        ) -> Result<crate::Transformed<LogicalPlan>, crate::IrError>,
    ) -> Result<(crate::Transformed<LogicalPlan>, LogicalProperties), crate::IrError> {
        let mut inputs = Vec::new();
        let mut local = if let LogicalPlan::WithCtes { ctes, .. } = &plan {
            Some((
                ctes.iter().map(|c| c.id).collect::<Vec<_>>().into_iter(),
                scope.clone(),
            ))
        } else {
            None
        };
        let children = crate::map_plan_children(plan, |child| {
            let id = local.as_mut().and_then(|(ids, local)| {
                let id = ids.next()?;
                local.remove(&id);
                Some(id)
            });
            let (changed, facts) = visit(
                child,
                local.as_ref().map_or(scope, |(_, scoped)| scoped),
                rewrite,
            )?;
            if let Some((id, (_, local))) = id.zip(local.as_mut()) {
                local.insert(id, facts.clone());
            }
            inputs.push(facts);
            Ok(changed)
        })?;
        let facts = if let LogicalPlan::CteRef { id, .. } = &children.data {
            let mut p = scope.get(id).cloned().unwrap_or_default();
            p.ordering.clear();
            p
        } else {
            LogicalProperties::from_children(&children.data, inputs.clone())
        };
        let mut result = rewrite(children.data, &inputs)?;
        result.transformed |= children.transformed;
        Ok((result, facts))
    }
    visit(plan, &HashMap::new(), rewrite).map(|(plan, _)| plan)
}

/// SQL expression errors are observable when a rewrite changes an evaluation domain.
pub fn evaluation_is_infallible(plan: &LogicalPlan, ctes: &HashMap<u64, LogicalPlan>) -> bool {
    LogicalProperties::with_ctes(plan, ctes).infallible
}

fn node_is_infallible(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(s) => s.filters.iter().all(Expr::is_infallible),
        LogicalPlan::Values { .. }
        | LogicalPlan::EmptyRelation { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::SubqueryAlias { .. }
        | LogicalPlan::Distinct { .. }
        | LogicalPlan::WithCtes { .. } => true,
        LogicalPlan::Filter { predicate, .. } => predicate.is_infallible(),
        LogicalPlan::Project { exprs, .. } => exprs.iter().all(Expr::is_infallible),
        LogicalPlan::Sort { exprs, .. } => exprs.iter().all(|s| s.expr.is_infallible()),
        LogicalPlan::Join {
            left,
            right,
            on,
            filter,
            join_type: crate::JoinType::Inner | crate::JoinType::Cross,
            ..
        } => {
            on.iter().all(|(a, b)| {
                a.is_infallible()
                    && b.is_infallible()
                    && a.data_type(&left.schema())
                        .is_ok_and(|ty| b.data_type(&right.schema()).ok().as_ref() == Some(&ty))
            }) && filter.as_ref().is_none_or(Expr::is_infallible)
        }
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            default_groups,
            ..
        } => {
            default_groups.is_empty()
                && group_exprs.iter().all(Expr::is_infallible)
                && aggr_exprs.iter().all(|e| e == &crate::count_star())
        }
        _ => false,
    }
}

/// Proven value bound for a numeric expression and every intermediate inside it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumericBound {
    /// Closed integer interval `[lo, hi]` with `lo <= hi`.
    Integer(i128, i128),
    /// Maximum absolute decimal coefficient `|coeff| <= max_abs` at `scale`.
    Decimal(i128, i8),
}

pub type ColBound<'a> = &'a dyn Fn(usize) -> Option<NumericBound>;

fn valid_int(lo: i128, hi: i128, ty: &DataType) -> Option<NumericBound> {
    (lo <= hi
        && ScalarValue::from_integer(lo, ty).is_ok()
        && ScalarValue::from_integer(hi, ty).is_ok())
    .then_some(NumericBound::Integer(lo, hi))
}

/// Evaluate a sound numeric bound for `expr` and every intermediate value.
#[stacksafe::stacksafe]
pub fn expr_numeric_bound(
    expr: &Expr,
    schema: &Schema,
    decimal_types: bool,
    col_bound: &impl Fn(usize) -> Option<NumericBound>,
) -> Option<NumericBound> {
    use crate::BinaryOp;
    use crate::decimal;
    let to_dec = |b| match b {
        NumericBound::Decimal(m, s) => Some((m, s)),
        NumericBound::Integer(lo, hi) => Some((lo.checked_abs()?.max(hi.checked_abs()?), 0)),
    };
    match expr {
        Expr::Alias { expr, .. } => expr_numeric_bound(expr, schema, decimal_types, col_bound),
        Expr::Literal(v) => v
            .as_integer()
            .and_then(|n| valid_int(n, n, &v.data_type()))
            .or_else(|| {
                let (c, s) = decimal::coefficient(v)?;
                Some(NumericBound::Decimal(c.checked_abs()?, s))
            }),
        Expr::Column { .. } => {
            let slot = column_slot(expr, schema)?;
            let ty = &schema.field(slot).data_type;
            match col_bound(slot) {
                Some(NumericBound::Integer(lo, hi)) if ty.is_integer() => valid_int(lo, hi, ty),
                Some(b @ NumericBound::Decimal(m, s))
                    if m >= 0 && matches!(decimal::parts(ty), Some((_, ts)) if ts == s) =>
                {
                    Some(b)
                }
                _ => {
                    let (p, s) = decimal_types.then(|| decimal::parts(ty)).flatten()?;
                    Some(NumericBound::Decimal(10_i128.checked_pow(p.into())? - 1, s))
                }
            }
        }
        Expr::Cast { expr, data_type } if data_type.is_integer() => {
            match expr_numeric_bound(expr, schema, decimal_types, col_bound)? {
                NumericBound::Integer(lo, hi) => valid_int(lo, hi, data_type),
                NumericBound::Decimal(..) => None,
            }
        }
        Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul),
            right,
            data_type,
        } => {
            let out_ty = match data_type {
                DataType::Null => expr.data_type(schema).ok()?,
                ty => ty.clone(),
            };
            let lb = expr_numeric_bound(left, schema, decimal_types, col_bound)?;
            let rb = expr_numeric_bound(right, schema, decimal_types, col_bound)?;
            match (lb, rb, &out_ty) {
                (NumericBound::Integer(a_lo, a_hi), NumericBound::Integer(b_lo, b_hi), t)
                    if t.is_integer()
                        && *op != BinaryOp::Mul
                        && left.data_type(schema).ok().as_ref() == Some(t)
                        && right.data_type(schema).ok().as_ref() == Some(t) =>
                {
                    let (lo, hi) = match op {
                        BinaryOp::Add => (a_lo.checked_add(b_lo)?, a_hi.checked_add(b_hi)?),
                        _ => (a_lo.checked_sub(b_hi)?, a_hi.checked_sub(b_lo)?),
                    };
                    valid_int(lo, hi, t)
                }
                (a, b, DataType::Decimal(p, s)) => {
                    let op = if *op == BinaryOp::Sub {
                        BinaryOp::Add
                    } else {
                        *op
                    };
                    Some(NumericBound::Decimal(
                        decimal::fixed_arithmetic(to_dec(a)?, op, to_dec(b)?, *p, *s).ok()?,
                        *s,
                    ))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// Prove that `SUM(input)` into `output` cannot overflow over at most `max_rows` inputs.
pub fn sum_bound(input: &DataType, output: &DataType, max_rows: u64) -> Option<NumericBound> {
    let rows = i128::from(max_rows);
    match (input, output) {
        (_, DataType::Int64) if input.is_signed_integer() => {
            let half = 1_i128 << (input.integer_bits()? - 1);
            valid_int(
                rows.checked_mul(-half)?,
                rows.checked_mul(half - 1)?,
                output,
            )
        }
        (_, DataType::UInt64) if input.is_unsigned_integer() => {
            let max = (1_i128 << input.integer_bits()?) - 1;
            valid_int(0, rows.checked_mul(max)?, output)
        }
        (_, DataType::Decimal(out_p, out_s)) => {
            let (in_mag, scale) = match input {
                DataType::Decimal(p, s) => (10_u128.checked_pow(u32::from(*p))? - 1, *s),
                _ if input.is_signed_integer() => (1_u128 << (input.integer_bits()? - 1), 0),
                _ if input.is_unsigned_integer() => ((1_u128 << input.integer_bits()?) - 1, 0),
                _ => return None,
            };
            let out_mag = (*out_s == scale)
                .then(|| 10_u128.checked_pow(u32::from(*out_p)).map(|v| v - 1))
                .flatten()?;
            let total = u128::from(max_rows).checked_mul(in_mag)?;
            (total <= out_mag).then_some(NumericBound::Decimal(total as i128, *out_s))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DataType;
    use crate::Field;
    use crate::ScalarValue;
    use crate::TableScanSpec;
    use crate::col;
    use crate::lit;

    #[test]
    fn bounds_keys_and_null_order_survive_only_proven_operators() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        let mut scan = TableScanSpec::new("t", schema.clone());
        scan.limit = Some(1);
        assert!(!LogicalProperties::derive(&LogicalPlan::TableScan(scan)).unique_on(&[]));
        let values = LogicalPlan::Values {
            rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(1)]],
            schema: schema.clone(),
        };
        let one = LogicalPlan::Limit {
            input: Box::new(values.clone()),
            skip: 1,
            fetch: Some(1),
        };
        let p = LogicalProperties::derive(&one);
        assert_eq!((p.min_rows, p.max_rows), (1, Some(1)));
        let distinct = LogicalPlan::Distinct {
            input: Box::new(values),
        };
        let sort = LogicalPlan::Sort {
            input: Box::new(distinct),
            exprs: vec![SortExpr::new(col("k"), false, true)],
        };
        let name = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let copy = LogicalPlan::Project {
            input: Box::new(sort.clone()),
            exprs: vec![col("k").alias("v")],
            schema: name.clone(),
        };
        let p = LogicalProperties::derive(&copy);
        assert!(p.unique_on(&[0]));
        assert!(p.ordered_on(&[SortExpr::new(col("v"), false, true)], &name));
        assert!(!p.ordered_on(&[SortExpr::new(col("v"), false, false)], &name));
        let duplicate = LogicalPlan::Project {
            input: Box::new(sort.clone()),
            exprs: vec![
                lit(3_i64),
                col("k").alias("first"),
                col("k").alias("second"),
            ],
            schema: Schema::new(
                ["literal", "first", "second"]
                    .map(|name| Field::new(name, DataType::Int64, true))
                    .into(),
            ),
        };
        let facts = LogicalProperties::derive(&duplicate);
        assert_eq!(facts.candidate_keys().next(), Some([1].as_slice()));
        assert_eq!(facts.ordering[0].slot, 1);
        assert_eq!(facts.constants.get(&0), Some(&ScalarValue::Int64(3)));
        let replaced = LogicalPlan::Project {
            input: Box::new(sort),
            exprs: vec![lit(1i64)],
            schema: name,
        };
        let p = LogicalProperties::derive(&replaced);
        assert!(!p.unique_on(&[0]));
        assert!(p.ordering.is_empty());
    }

    #[test]
    fn numeric_bounds_prove_fitting_and_reject_overflow() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("u", DataType::UInt16, false),
            Field::new("d", DataType::Decimal(38, 2), true),
        ]);
        let a = crate::col_typed(None, "a", DataType::Int32);
        let u = crate::col_typed(None, "u", DataType::UInt16);
        let d = crate::col_typed(None, "d", DataType::Decimal(38, 2));
        let bound_a = |lo, hi| move |slot| (slot == 0).then_some(NumericBound::Integer(lo, hi));

        let expr = (a.clone() + Expr::Literal(ScalarValue::Int32(10)))
            - Expr::Literal(ScalarValue::Int32(3));
        assert_eq!(
            expr_numeric_bound(&expr, &schema, false, &bound_a(-5, 20)),
            Some(NumericBound::Integer(2, 27))
        );
        assert_eq!(
            expr_numeric_bound(
                &(a.clone() + Expr::Literal(ScalarValue::Int32(1))),
                &schema,
                false,
                &bound_a(0, i128::from(i32::MAX)),
            ),
            None
        );
        assert_eq!(
            expr_numeric_bound(
                &(u - Expr::Literal(ScalarValue::UInt16(5))),
                &schema,
                false,
                &|slot| (slot == 1).then_some(NumericBound::Integer(3, 10)),
            ),
            None
        );
        let narrowed = Expr::Cast {
            expr: Box::new(a),
            data_type: DataType::Int16,
        };
        assert_eq!(
            expr_numeric_bound(&narrowed, &schema, false, &bound_a(-100, 100)),
            Some(NumericBound::Integer(-100, 100))
        );
        assert_eq!(
            expr_numeric_bound(
                &narrowed,
                &schema,
                false,
                &bound_a(0, i128::from(i16::MAX) + 1)
            ),
            None
        );

        let scaled = d.clone() * Expr::Literal(ScalarValue::Int32(-5));
        assert_eq!(
            expr_numeric_bound(&scaled, &schema, true, &|slot| {
                (slot == 2).then_some(NumericBound::Decimal(1000, 2))
            }),
            Some(NumericBound::Decimal(5000, 2))
        );
        assert_eq!(expr_numeric_bound(&scaled, &schema, true, &|_| None), None);

        let half = d * Expr::Literal(ScalarValue::Decimal128(5, 1, 1));
        let lookup = |slot: usize| (slot == 2).then_some(NumericBound::Decimal(1_000_000, 2));
        assert!(half.is_infallible_with(
            Some(&schema),
            false,
            &|_| false,
            Some((true, Some(&lookup))),
        ));
        assert!(!half.is_infallible_with(Some(&schema), false, &|_| false, None));

        assert_eq!(
            sum_bound(
                &DataType::Decimal(15, 2),
                &DataType::Decimal(38, 2),
                6_000_000
            ),
            Some(NumericBound::Decimal(5_999_999_999_999_994_000_000, 2))
        );
        assert_eq!(
            sum_bound(&DataType::Decimal(38, 2), &DataType::Decimal(38, 2), 2),
            None
        );
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Int64, 0),
            Some(NumericBound::Integer(0, 0))
        );
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Int64, 1),
            Some(NumericBound::Integer(
                i128::from(i32::MIN),
                i128::from(i32::MAX)
            ))
        );
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Int64, 1_u64 << 32),
            Some(NumericBound::Integer(
                i128::from(i64::MIN),
                i128::from(i32::MAX) * (1_i128 << 32)
            ))
        );
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Int64, (1_u64 << 32) + 1),
            None
        );
        assert_eq!(
            sum_bound(&DataType::Int64, &DataType::Int64, 1),
            Some(NumericBound::Integer(
                i128::from(i64::MIN),
                i128::from(i64::MAX)
            ))
        );
        assert_eq!(sum_bound(&DataType::Int64, &DataType::Int64, 2), None);
        assert_eq!(
            sum_bound(&DataType::UInt32, &DataType::UInt64, 0),
            Some(NumericBound::Integer(0, 0))
        );
        assert_eq!(
            sum_bound(&DataType::UInt32, &DataType::UInt64, 1),
            Some(NumericBound::Integer(0, i128::from(u32::MAX)))
        );
        assert_eq!(
            sum_bound(&DataType::UInt32, &DataType::UInt64, 1 + (1_u64 << 32)),
            Some(NumericBound::Integer(0, i128::from(u64::MAX)))
        );
        assert_eq!(
            sum_bound(&DataType::UInt32, &DataType::UInt64, 2 + (1_u64 << 32)),
            None
        );
        assert_eq!(
            sum_bound(&DataType::UInt64, &DataType::UInt64, 1),
            Some(NumericBound::Integer(0, i128::from(u64::MAX)))
        );
        assert_eq!(sum_bound(&DataType::UInt64, &DataType::UInt64, 2), None);
        assert_eq!(sum_bound(&DataType::Int32, &DataType::UInt64, 1), None);
        assert_eq!(sum_bound(&DataType::UInt32, &DataType::Int64, 1), None);
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Decimal(38, 0), 1_000_000_000),
            Some(NumericBound::Decimal(2_147_483_648_000_000_000, 0))
        );
        assert_eq!(
            sum_bound(&DataType::Float64, &DataType::Decimal(38, 0), 1),
            None
        );
    }
}
