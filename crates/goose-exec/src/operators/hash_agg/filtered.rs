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

//! Keep source row numbers through group lookup. A filtered argument can then
//! update ordinary typed accumulators without scattering CASE results into a vector.
use goose_ir::hash::TableMap;
use goose_vector::SelectivityVector;

use super::shifted_sum::ShiftedSum;
use super::*;
use crate::error::ExecError;
use crate::expr_eval::eval_on_rows;
use crate::expr_eval::filter_with;
use crate::expr_eval::integer::IntegerProgram;
use crate::expr_eval::simple_predicate;

pub(super) enum Argument {
    GlobalSum(Option<i128>),
    Ordinary(Option<Arc<Vector>>),
    Extended {
        selected: Option<SelectivityVector>,
        value: Value,
        extra: Option<Value>,
        order_keys: Vec<Value>,
    },
    Filtered {
        selected: SelectivityVector,
        value: Value,
        zero: Option<ScalarValue>,
    },
}
pub(super) enum Value {
    Column(Arc<Vector>),
    Literal(ScalarValue),
    Compact {
        vector: Arc<Vector>,
        offsets: Vec<usize>,
    },
}

impl Value {
    pub(super) fn scalar_at(&self, row: usize) -> ScalarValue {
        match self {
            Self::Column(v) => v.get_scalar(row),
            Self::Literal(v) => v.clone(),
            Self::Compact { vector, offsets } => vector.get_scalar(offsets[row]),
        }
    }

    pub(super) fn text_at(&self, row: usize) -> Option<&str> {
        let (column, row) = match self {
            Self::Column(v) => v.decoded_row(row)?,
            Self::Literal(ScalarValue::Utf8(text)) => return Some(text),
            Self::Literal(_) => return None,
            Self::Compact { vector, offsets } => vector.decoded_row(offsets[row])?,
        };
        match column {
            Vector::Flat(FlatVector::Utf8 { views, buffers, .. }) => {
                Some(views[row].as_str(buffers))
            }
            Vector::Constant(c) if let ScalarValue::Utf8(s) = &c.value => Some(s),
            _ => None,
        }
    }
}

fn zero(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Int32(0) | ScalarValue::Int64(0) | ScalarValue::Decimal128(0, ..) => true,
        ScalarValue::Float32(x) => *x == 0.0,
        ScalarValue::Float64(x) => *x == 0.0,
        _ => false,
    }
}

impl AggSpec {
    pub(crate) fn conditional(&self) -> Option<(&Expr, &Expr, Option<&ScalarValue>)> {
        if self.distinct
            || !matches!(
                self.func,
                AggFunc::Sum | AggFunc::Count | AggFunc::Avg | AggFunc::Min | AggFunc::Max
            )
        {
            return None;
        }
        let Expr::Case {
            operand: None,
            when_then,
            else_expr,
            ..
        } = self.arg_expr.as_ref()?
        else {
            return None;
        };
        let [(pred, val)] = when_then.as_slice() else {
            return None;
        };
        let other = match else_expr.as_deref() {
            None | Some(Expr::Literal(ScalarValue::Null(_))) => None,
            Some(Expr::Literal(v)) if self.func == AggFunc::Sum && zero(v) => Some(v),
            _ => return None,
        };
        Some((pred, val, other))
    }
}

pub(super) fn strict_selection(
    expr: &Expr,
    batch: &RowVector,
) -> exn::Result<SelectivityVector, ExecError> {
    let selected = batch.selection.as_ref().filter(|s| !s.is_all_selected());
    let rows: Vec<_> = selected
        .into_iter()
        .flat_map(|s| s.iter_selected().map(|r| r as u32))
        .collect();
    let value = if selected.is_some() {
        eval_on_rows(expr, batch, &rows)?
    } else {
        eval_expr(expr, batch)?
    };
    let FlatVector::Boolean { values, nulls, .. } = value.to_flat() else {
        return Ok(SelectivityVector::empty(batch.num_rows));
    };
    let hits = nulls.map_or_else(|| values.clone(), |valid| valid.bitwise_and(&values));
    if selected.is_none() {
        return Ok(SelectivityVector::from_bitmap(hits));
    }
    let mut mask = MutableBitmap::new_all_unset(batch.num_rows);
    for i in hits.iter_set_bits() {
        mask.set(rows[i] as usize);
    }
    Ok(SelectivityVector::from_bitmap(mask.freeze()))
}

fn compact_value(
    expr: &Expr,
    batch: &RowVector,
    selected: &SelectivityVector,
    target: &DataType,
) -> exn::Result<Value, ExecError> {
    let indices: Vec<_> = selected.iter_selected().map(|r| r as u32).collect();
    let mut vector = eval_on_rows(expr, batch, &indices)?;
    if vector.data_type() != *target {
        vector =
            Arc::new(goose_vector::cast_vector(&vector, target).map_err(ExecError::from_vector)?);
    }
    let mut offsets = vec![0; batch.num_rows];
    for (i, &r) in indices.iter().enumerate() {
        offsets[r as usize] = i;
    }
    Ok(Value::Compact { vector, offsets })
}

/// Returns `true` if `expr` cannot fail on `batch.selection` because every fallible
/// sub-expression has already succeeded and been cached on `batch.selection`.
#[stacksafe::stacksafe]
fn is_cached_infallible(expr: &Expr, cache: &[(&Expr, Arc<Vector>)]) -> bool {
    if expr.is_infallible() || cache.iter().any(|(key, _)| *key == expr) {
        return true;
    }
    match expr {
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() || op.is_logical() => {
            is_cached_infallible(left, cache) && is_cached_infallible(right, cache)
        }
        Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr) => is_cached_infallible(expr, cache),
        Expr::Between {
            expr, low, high, ..
        } => {
            is_cached_infallible(expr, cache)
                && is_cached_infallible(low, cache)
                && is_cached_infallible(high, cache)
        }
        Expr::InList { expr, list, .. } => {
            is_cached_infallible(expr, cache) && list.iter().all(|e| is_cached_infallible(e, cache))
        }
        _ => false,
    }
}

/// The cache contains masks on the original active domain. A fallible right
/// conjunct still evaluates only on rows selected by its left conjunct.
#[stacksafe::stacksafe]
fn predicate_mask<'a>(
    expr: &'a Expr,
    batch: &RowVector,
    masks: &mut Vec<(&'a Expr, SelectivityVector)>,
    cache: &mut Vec<(&'a Expr, Arc<Vector>)>,
    specs: &'a [AggSpec],
    earlier: &[Argument],
) -> exn::Result<SelectivityVector, ExecError> {
    if let Some((_, mask)) = masks.iter().find(|(key, _)| *key == expr) {
        return Ok(mask.clone());
    }
    let mask = match expr {
        Expr::BinaryExpr {
            left,
            op: goose_ir::BinaryOp::And,
            right,
            ..
        } => {
            let left = predicate_mask(left, batch, masks, cache, specs, earlier)?;
            if left.active_count() == 0 {
                left
            } else if is_cached_infallible(right, cache) {
                left.intersect(&predicate_mask(right, batch, masks, cache, specs, earlier)?)
            } else {
                let mut evaluate = |e: &'a Expr, active: Option<&SelectivityVector>| {
                    eval_cached_arg(e, batch, active, cache, specs, earlier)
                };
                filter_with(right, batch, Some(&left), &mut evaluate)?
            }
        }
        _ if simple_predicate(expr) => {
            let mut evaluate = |e: &'a Expr, active: Option<&SelectivityVector>| {
                eval_cached_arg(e, batch, active, cache, specs, earlier)
            };
            filter_with(expr, batch, batch.selection.as_ref(), &mut evaluate)?
        }
        _ => strict_selection(expr, batch)?,
    };
    masks.push((expr, mask.clone()));
    Ok(mask)
}

fn eval_cached_arg<'a>(
    e: &'a Expr,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
    cache: &mut Vec<(&'a Expr, Arc<Vector>)>,
    specs: &'a [AggSpec],
    earlier: &[Argument],
) -> exn::Result<Arc<Vector>, ExecError> {
    if let Some((_, value)) = cache.iter().find(|(key, _)| *key == e) {
        return Ok(Arc::clone(value));
    }
    let same_mask = match (active, batch.selection.as_ref()) {
        (None, None) => true,
        (Some(a), Some(b)) => std::ptr::eq(a, b),
        _ => false,
    };
    if !same_mask && !e.is_infallible() {
        return crate::expr_eval::eval_expr_with_active(e, batch, active);
    }
    if matches!(e, Expr::BinaryExpr { .. }) {
        for (spec, arg) in specs.iter().zip(earlier) {
            if let (Some(previous), Argument::Ordinary(Some(v))) = (&spec.arg_expr, arg)
                && crate::expr_eval::same_fixed_point_operand(previous, e)
            {
                return Ok(Arc::clone(v));
            }
        }
    }
    let value = crate::expr_eval::eval_expr_with_active(e, batch, batch.selection.as_ref())?;
    let value = if matches!(value.as_ref(), Vector::Dictionary(_)) {
        Arc::new(Vector::Flat(value.to_flat()))
    } else {
        value
    };
    cache.push((e, Arc::clone(&value)));
    Ok(value)
}

#[derive(Clone)]
enum Program {
    ShiftedSum(ShiftedSum),
    Integer(IntegerProgram),
    // Reuse the finished vector of a previous unfiltered aggregate in this batch.
    Binary {
        left: Option<usize>,
        right: Option<usize>,
    },
}

#[derive(Clone)]
pub(super) struct PreparedArguments {
    source: std::sync::Weak<Vec<AggSpec>>,
    programs: Vec<Option<Program>>,
    fused_decimal: Option<super::fused_decimal::FusedDecimalPlan>,
}

impl PreparedArguments {
    pub(super) fn fused_decimal_plan(
        &self,
        specs: &Arc<Vec<AggSpec>>,
    ) -> Option<&super::fused_decimal::FusedDecimalPlan> {
        (self.source.as_ptr() == Arc::as_ptr(specs))
            .then_some(self.fused_decimal.as_ref())
            .flatten()
    }

    pub(super) fn compile(specs: &Arc<Vec<AggSpec>>, global: bool) -> Option<Self> {
        let mut completed = TableMap::<&Expr, usize>::default();
        let programs: Vec<_> = specs
            .iter()
            .enumerate()
            .map(|(index, spec)| {
                if spec.filter_expr.is_some() || spec.func.is_extended() {
                    return None;
                }
                if global && let Some(sum) = ShiftedSum::compile(spec) {
                    // A subtotal cannot be reused as a materialized binary operand.
                    return Some(Program::ShiftedSum(sum));
                }
                let expr = spec.arg_expr.as_ref()?;
                let Expr::BinaryExpr {
                    op, left, right, ..
                } = expr
                else {
                    return None;
                };
                if !op.is_arithmetic() {
                    return None;
                }
                // Logical expression equality ignores some binding metadata. Check exact
                // operand identity before reusing the candidate found by the hash table.
                let previous = |child: &Expr| {
                    let (prior, index) = completed.get_key_value(child)?;
                    crate::expr_eval::same_fixed_point_operand(prior, child).then_some(*index)
                };
                let (left, right) = (previous(left), previous(right));
                if index + 1 < specs.len() {
                    completed.insert(expr, index);
                }
                if left.is_some() || right.is_some() {
                    return Some(Program::Binary { left, right });
                }
                IntegerProgram::compile(expr).map(Program::Integer)
            })
            .collect();
        let fused_decimal = super::fused_decimal::FusedDecimalPlan::compile(specs);
        (programs.iter().any(Option::is_some) || fused_decimal.is_some()).then(|| Self {
            source: Arc::downgrade(specs),
            programs,
            fused_decimal,
        })
    }
}

pub(super) fn arguments_for_execution(
    specs: &Arc<Vec<AggSpec>>,
    batch: &RowVector,
    prepared: Option<&PreparedArguments>,
    allow_narrow_decimal: bool,
) -> exn::Result<Vec<Argument>, ExecError> {
    // Rebinding for external aggregation replaces the argument list. Arc::make_mut
    // dissociates this weak reference even when there is only one strong owner.
    let programs = prepared
        .filter(|p| p.source.as_ptr() == Arc::as_ptr(specs))
        .map_or(&[][..], |p| p.programs.as_slice());
    arguments_with_programs(specs, batch, programs, allow_narrow_decimal)
}

pub(super) fn arguments(
    specs: &[AggSpec],
    batch: &RowVector,
) -> exn::Result<Vec<Argument>, ExecError> {
    arguments_with_programs(specs, batch, &[], true)
}

fn arguments_with_programs<'a>(
    specs: &'a [AggSpec],
    batch: &RowVector,
    programs: &[Option<Program>],
    allow_narrow_decimal: bool,
) -> exn::Result<Vec<Argument>, ExecError> {
    let mut subtotals = TableMap::default();
    let mut masks = Vec::new();
    let mut cache: Vec<(&Expr, Arc<Vector>)> = Vec::new();
    let mut build = |index: usize,
                     spec: &'a AggSpec,
                     earlier: &[Argument]|
     -> exn::Result<Argument, ExecError> {
        let selected = spec
            .filter_expr
            .as_ref()
            .map(|pred| predicate_mask(pred, batch, &mut masks, &mut cache, specs, earlier))
            .transpose()?;
        // DISTINCT extended aggregates deduplicate the argument tuple, so they need the
        // extra argument and sort keys as well.
        let extended = spec.func.is_extended() && !spec.has_int_centered_stddev_state();
        if extended || selected.is_some() {
            let value = |expr: Option<&Expr>, dt: &DataType| match (expr, &selected) {
                (None, _) => Ok(Value::Literal(ScalarValue::Int64(1))),
                (Some(_), Some(mask)) if mask.active_count() == 0 => {
                    Ok(Value::Literal(ScalarValue::Null(dt.clone())))
                }
                (Some(Expr::Literal(v)), _) => Ok(Value::Literal(v.clone())),
                (Some(expr), Some(mask)) => compact_value(expr, batch, mask, dt),
                (Some(expr), None) => {
                    crate::expr_eval::eval_expr_with_active(expr, batch, batch.selection.as_ref())
                        .map(Value::Column)
                }
            };
            let arg = value(spec.arg_expr.as_ref(), &spec.input_type)?;
            if extended {
                let extra = spec
                    .extra_arg
                    .as_ref()
                    .map(|expr| value(Some(expr), &spec.extra_type))
                    .transpose()?;
                let order_keys = spec
                    .ordering()
                    .iter()
                    .map(|s| value(Some(&s.expr), &s.expr.get_type()))
                    .collect::<exn::Result<_, ExecError>>()?;
                return Ok(Argument::Extended {
                    order_keys,
                    selected,
                    value: arg,
                    extra,
                });
            }
            return Ok(Argument::Filtered {
                selected: selected.unwrap(),
                value: arg,
                zero: None,
            });
        }

        if let Some((pred, expr, other)) = spec.conditional() {
            // A speculative comparison may fail on an inactive row. The ordinary CASE
            // evaluator retries strictly on the active subset and retains its diagnostics.
            let selection = predicate_mask(pred, batch, &mut masks, &mut cache, specs, earlier);
            if let Ok(selected) = selection {
                let hits = selected.active_count();
                let zero = other
                    .filter(|_| hits < batch.active_rows())
                    .map(|v| v.cast_to(&spec.input_type))
                    .transpose()
                    .map_err(ExecError::from)?;
                let value = if hits == 0 {
                    Value::Literal(ScalarValue::Null(spec.input_type.clone()))
                } else if let Expr::Literal(v) = expr {
                    Value::Literal(v.cast_to(&spec.input_type).map_err(ExecError::from)?)
                } else {
                    let reusable = simple_predicate(expr)
                        && expr.data_type(&batch.schema).map_err(ExecError::from)?
                            == spec.input_type;
                    match reusable
                        .then(|| {
                            eval_cached_arg(
                                expr,
                                batch,
                                batch.selection.as_ref(),
                                &mut cache,
                                specs,
                                earlier,
                            )
                        })
                        .transpose()
                    {
                        Ok(Some(v)) => Value::Column(v),
                        _ => compact_value(expr, batch, &selected, &spec.input_type)?,
                    }
                };
                return Ok(Argument::Filtered {
                    selected,
                    value,
                    zero,
                });
            }
        }
        if let Some(expr @ Expr::BinaryExpr { .. }) = &spec.arg_expr
            && let Some((_, value)) = cache
                .iter()
                .find(|(key, _)| crate::expr_eval::same_fixed_point_operand(key, expr))
        {
            return Ok(Argument::Ordinary(Some(Arc::clone(value))));
        }
        match programs.get(index).and_then(Option::as_ref) {
            Some(Program::ShiftedSum(sum)) => {
                if let Some(value) = sum.evaluate(batch, &mut subtotals) {
                    return Ok(Argument::GlobalSum(value));
                }
            }
            Some(Program::Integer(program)) => {
                return Ok(Argument::Ordinary(Some(program.evaluate(batch)?)));
            }
            Some(Program::Binary { left, right }) => {
                let Some(Expr::BinaryExpr {
                    op,
                    left: l,
                    right: r,
                    data_type,
                }) = spec.arg_expr.as_ref()
                else {
                    unreachable!()
                };
                if *op == goose_ir::BinaryOp::Mul && matches!(data_type, DataType::Decimal(..)) {
                    let previous = |index: Option<usize>| match earlier.get(index?)? {
                        Argument::Ordinary(Some(v)) => Some(v.as_ref()),
                        _ => None,
                    };
                    if let Some(v) = crate::expr_eval::adjusted_decimal_product(
                        [l, r],
                        [previous(*left), previous(*right)],
                        data_type,
                        batch,
                        batch.selection.as_ref(),
                    ) {
                        return Ok(Argument::Ordinary(Some(Arc::new(v))));
                    }
                }
                let load = |index: Option<usize>, expr: &Expr| match index {
                    None => eval_expr(expr, batch),
                    Some(index) => match &earlier[index] {
                        Argument::Ordinary(Some(v)) => Ok(Arc::clone(v)),
                        _ => unreachable!("shared unfiltered arithmetic argument"),
                    },
                };
                let (l, r) = (load(*left, l)?, load(*right, r)?);
                let result = goose_function::FuncRegistry::get()
                    .eval_binary(*op, &l, &r, batch.selection.as_ref(), data_type)
                    .map_err(ExecError::from_function)?;
                return Ok(Argument::Ordinary(Some(Arc::new(result))));
            }
            None => {}
        }
        if !spec.distinct
            && spec.order_by.is_empty()
            && let Some(Expr::Column {
                id,
                qualifier,
                name,
                ..
            }) = spec.arg_expr.as_ref()
            && matches!(
                spec.func,
                AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max | AggFunc::Count
            )
            && let Some(idx) = batch.schema.resolve_column(*id, qualifier.as_deref(), name)
        {
            let schema_dt = &batch.schema.field(idx).data_type;
            let col_vec = &batch.columns[idx];
            let is_narrow_dec = matches!(schema_dt, DataType::Decimal(1..=18, _))
                && col_vec.data_type() == DataType::Int64;
            let passthrough_ok = !is_narrow_dec
                || (allow_narrow_decimal
                    && (spec.func == AggFunc::Count
                        || (super::numeric::NumericAcc::new(spec).is_some()
                            && spec.input_type == *schema_dt)));
            if passthrough_ok {
                return Ok(Argument::Ordinary(Some(Arc::clone(col_vec))));
            }
        }
        Ok(Argument::Ordinary(
            spec.arg_expr
                .as_ref()
                .map(|e| eval_expr(e, batch))
                .transpose()?,
        ))
    };
    let mut arguments = Vec::with_capacity(specs.len());
    for (index, spec) in specs.iter().enumerate() {
        arguments.push(build(index, spec, &arguments)?);
    }
    Ok(arguments)
}

/// Candidates only. The vectors must still be identical when both arguments have
/// been evaluated on this batch, including after spill rebinding.
pub(super) fn decimal_pairs(specs: &[AggSpec]) -> Vec<(usize, usize)> {
    if !specs.iter().any(|s| s.func == AggFunc::Avg)
        || !specs.iter().any(|s| s.func == AggFunc::Sum)
    {
        return Vec::new();
    }
    let mut pending = TableMap::<&Expr, usize>::default();
    let mut pairs = Vec::new();
    for (i, spec) in specs.iter().enumerate() {
        if !matches!(spec.func, AggFunc::Sum | AggFunc::Avg)
            || !matches!(spec.input_type, DataType::Decimal(1..=18, _))
            || spec.distinct
            || spec.filter_expr.is_some()
            || !spec.order_by.is_empty()
        {
            continue;
        }
        let Some(column @ Expr::Column { .. }) = &spec.arg_expr else {
            continue;
        };
        if let Some(j) = pending
            .get(column)
            .copied()
            .filter(|&j| specs[j].func != spec.func && specs[j].input_type == spec.input_type)
        {
            pending.remove(column);
            pairs.push(if spec.func == AggFunc::Sum {
                (i, j)
            } else {
                (j, i)
            });
        } else {
            pending.insert(column, i);
        }
    }
    pairs
}

fn update_decimal_pairs(
    accs: &mut ColumnarAccs,
    gids: &[u32],
    rows: &[usize],
    args: &[Argument],
) -> (Vec<bool>, Option<numeric::DecimalGroupCounts>) {
    let mut handled = Vec::new();
    let mut group_counts = None;
    for &(sum, avg) in &accs.decimal_pairs {
        let (Argument::Ordinary(Some(a)), Argument::Ordinary(Some(b))) = (&args[sum], &args[avg])
        else {
            continue;
        };
        if !Arc::ptr_eq(a, b) {
            continue;
        }
        let Vector::Flat(flat) = a.as_ref() else {
            continue;
        };
        let Ok([TypedAccCol::Numeric(sum_col), TypedAccCol::Numeric(avg_col)]) =
            accs.cols.get_disjoint_mut([sum, avg])
        else {
            continue;
        };
        if let Some(counts) = sum_col.update_decimal_pair(avg_col, flat, gids, rows) {
            // With no NULLs, this argument counted every selected group ID.
            if group_counts.is_none() && flat.nulls().is_none() {
                group_counts = Some(counts);
            }
            if handled.is_empty() {
                handled.resize(args.len(), false);
            }
            handled[sum] = true;
            handled[avg] = true;
        }
    }
    (handled, group_counts)
}

pub(super) fn update(
    accs: &mut ColumnarAccs,
    n: usize,
    gids: Option<&[u32]>,
    rows: &[usize],
    args: &[Argument],
) {
    let mut matched = Vec::new();
    let mut groups = Vec::new();
    let (handled, group_counts) = if let Some(gids) = gids.filter(|_| n >= 512) {
        update_decimal_pairs(accs, gids, rows, args)
    } else {
        (Vec::new(), None)
    };
    for (i, arg) in args.iter().enumerate() {
        if handled.get(i) == Some(&true) {
            continue;
        }
        let col = &mut accs.cols[i];
        let spec = &accs.specs[i];
        let (selected, value, zero) = match arg {
            Argument::GlobalSum(subtotal) => {
                debug_assert!(gids.is_none());
                let TypedAccCol::SumI64 { sums, has_val } = col else {
                    unreachable!("signed SUM state")
                };
                if let Some(value) = subtotal {
                    sums[0] = sums[0].saturating_add(*value);
                    has_val[0] = 1;
                }
                continue;
            }
            Argument::Filtered {
                selected,
                value,
                zero,
            } => (selected, value, zero),
            Argument::Extended {
                order_keys,
                selected,
                value,
                extra,
            } => {
                let TypedAccCol::Fallback(slots) = col else {
                    unreachable!()
                };
                for i in 0..n {
                    let row = if rows.is_empty() { i } else { rows[i] };
                    if selected.as_ref().is_some_and(|mask| !mask.is_selected(row)) {
                        continue;
                    }
                    let group = gids.map_or(0, |g| g[i] as usize);
                    if order_keys.is_empty()
                        && let AggSlot::Extended(state) = &mut slots[group]
                    {
                        state.add_input(value, extra.as_ref(), row, &spec.input_type);
                        continue;
                    }
                    slots[group].add_row(
                        value.scalar_at(row),
                        extra.as_ref().map(|v| v.scalar_at(row)),
                        order_keys.iter().map(|k| k.scalar_at(row)).collect(),
                    );
                }
                continue;
            }
            Argument::Ordinary(v) => {
                match (gids, v, &group_counts, col) {
                    (Some(_), None, Some(seen), TypedAccCol::Count(counts))
                        if spec.arg_expr.is_none() =>
                    {
                        for (count, n) in counts.iter_mut().zip(seen) {
                            *count += n;
                        }
                    }
                    (Some(g), _, _, col) => col.update_grouped(spec, g, rows, v.as_deref()),
                    (None, _, _, col) => col.update_global(spec, n, rows, v.as_deref()),
                }
                continue;
            }
        };
        if let TypedAccCol::SumI64 { sums, has_val } = &mut *col {
            if let Some(groups) = gids {
                if selected.is_empty_selection() && zero.is_some() {
                    for &g in groups {
                        has_val[g as usize] = 1;
                    }
                    continue;
                }
                if matches!(
                    value,
                    Value::Literal(ScalarValue::Int64(1) | ScalarValue::Int32(1))
                ) {
                    if zero.is_some() {
                        for &g in groups {
                            has_val[g as usize] = 1;
                        }
                    }
                    if rows.is_empty() {
                        for r in selected.iter_selected() {
                            let g = groups[r] as usize;
                            sums[g] = sums[g].saturating_add(1);
                            has_val[g] = 1;
                        }
                    } else {
                        for (i, &g) in groups.iter().enumerate() {
                            if selected.is_selected(rows[i]) {
                                let g = g as usize;
                                sums[g] = sums[g].saturating_add(1);
                                has_val[g] = 1;
                            }
                        }
                    }
                    continue;
                }
            } else if matches!(
                value,
                Value::Literal(ScalarValue::Int64(1) | ScalarValue::Int32(1))
            ) || (selected.is_empty_selection() && zero.is_some())
            {
                let hits = selected.active_count();
                sums[0] = sums[0].saturating_add(hits as i128);
                has_val[0] |= u8::from(hits > 0 || (n > 0 && zero.is_some()));
                continue;
            }
        }
        matched.clear();
        groups.clear();
        // Exact SUM needs one zero to mark a nonempty ELSE branch. Floating point
        // retains its input order, including signed zero.
        let single_zero = rows.is_empty()
            && gids.is_none()
            && n == selected.len()
            && matches!(
                zero,
                Some(
                    ScalarValue::Int32(0) | ScalarValue::Int64(0) | ScalarValue::Decimal128(0, ..)
                )
            );
        if let Some(zero) = zero
            .as_ref()
            .filter(|_| single_zero && selected.active_count() < n)
        {
            col.add_scalar_at(0, zero);
        }
        let mut visit = |r: usize, g: u32, hit: bool| {
            if !hit {
                if let Some(zero) = zero {
                    col.add_scalar_at(g as usize, zero);
                }
                return;
            }
            match value {
                Value::Literal(v) => {
                    if let (
                        TypedAccCol::SumI64 { sums, has_val },
                        ScalarValue::Int64(1) | ScalarValue::Int32(1),
                    ) = (&mut *col, v)
                    {
                        sums[g as usize] = sums[g as usize].saturating_add(1);
                        has_val[g as usize] = 1;
                    } else {
                        col.add_scalar_at(g as usize, v);
                    }
                }
                Value::Column(_) => {
                    matched.push(r);
                    if gids.is_some() {
                        groups.push(g);
                    }
                }
                Value::Compact { offsets, .. } => {
                    matched.push(offsets[r]);
                    if gids.is_some() {
                        groups.push(g);
                    }
                }
            }
        };
        if rows.is_empty() && (zero.is_none() || single_zero) {
            for r in selected.iter_selected() {
                visit(r, gids.map_or(0, |g| g[r]), true);
            }
        } else {
            for i in 0..n {
                let r = if rows.is_empty() { i } else { rows[i] };
                visit(r, gids.map_or(0, |g| g[i]), selected.is_selected(r));
            }
        }
        if !matched.is_empty() {
            let (Value::Column(vector) | Value::Compact { vector, .. }) = value else {
                unreachable!()
            };
            if gids.is_some() {
                col.update_grouped(spec, &groups, &matched, Some(vector));
            } else {
                col.update_global(spec, matched.len(), &matched, Some(vector));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::BinaryOp;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_vector::SelectivityVector;

    use super::*;
    use crate::operators::tests::scalar_batch;

    #[test]
    fn decimal_sum_and_average_share_selected_rows_and_keep_independent_partial_states() {
        let dt = DataType::Decimal(15, 2);
        let schema = Arc::new(Schema::new(vec![Field::new("v", dt.clone(), true)]));
        let column = goose_ir::col_typed(None, "v", dt.clone());
        let specs = Arc::new(
            [goose_ir::avg(column.clone()), goose_ir::sum(column)]
                .map(|e| AggSpec::from_expr(&e, &schema).unwrap())
                .to_vec(),
        );
        let values = (0..2048)
            .map(|r| {
                if r % 7 == 0 || r % 5 == 0 {
                    ScalarValue::Null(dt.clone())
                } else {
                    ScalarValue::Decimal128(i128::from(1000 - r) * 103, 15, 2)
                }
            })
            .collect::<Vec<_>>();
        let batch = scalar_batch(schema, &[&values]);
        let args = arguments(&specs, &batch).unwrap();
        let rows = (0..2048).step_by(2).collect::<Vec<_>>();
        let groups: Vec<u32> = rows.iter().map(|r| (r % 5) as u32).collect();
        for count in [6, 17] {
            let mut paired = ColumnarAccs::new(specs.clone());
            assert_eq!(paired.decimal_pairs, [(1, 0)]);
            let mut separate = ColumnarAccs::new(specs.clone());
            separate.decimal_pairs.clear();
            for _ in 0..count {
                paired.push_group();
                separate.push_group();
            }
            let (applied, group_counts) = update_decimal_pairs(&mut paired, &groups, &rows, &args);
            assert!(group_counts.is_none());
            assert_eq!(applied, if count == 6 { vec![true, true] } else { vec![] });
            if applied.is_empty() {
                update(&mut paired, groups.len(), Some(&groups), &rows, &args);
            }
            update(&mut separate, groups.len(), Some(&groups), &rows, &args);
            for accs in [&mut paired, &mut separate] {
                update(accs, groups.len(), Some(&groups), &[], &args);
            }
            for mode in [HashAggMode::Single, HashAggMode::Partial] {
                let expected = separate.emit_columns(0, count, mode.clone()).unwrap();
                let actual = paired.emit_columns(0, count, mode).unwrap();
                for (a, b) in actual.iter().zip(expected) {
                    for group in 0..count {
                        assert_eq!(a.get_scalar(group), b.get_scalar(group));
                    }
                }
            }
        }
        let mut filtered = specs.as_ref().clone();
        filtered[1].filter_expr = Some(lit(true));
        assert!(decimal_pairs(&filtered).is_empty());
    }

    #[test]
    fn count_star_reuses_only_the_full_selected_group_population() {
        let dt = DataType::Decimal(15, 2);
        let schema = Arc::new(Schema::new(vec![Field::new("v", dt.clone(), true)]));
        let v = goose_ir::col_typed(None, "v", dt.clone());
        let mut specs = [
            goose_ir::count_star(),
            goose_ir::avg(v.clone()),
            goose_ir::sum(v.clone()),
            goose_ir::count(v),
            goose_ir::count_star(),
        ]
        .map(|expr| AggSpec::from_expr(&expr, &schema).unwrap())
        .to_vec();
        specs[4].filter_expr = Some(lit(false));
        let specs = Arc::new(specs);
        let rows = (0..2048).step_by(2).collect::<Vec<_>>();
        for (nullable, groups) in [(false, 5), (true, 5), (false, 17)] {
            let values = (0..2048)
                .map(|r| {
                    if nullable && r % 3 == 0 {
                        ScalarValue::Null(dt.clone())
                    } else {
                        ScalarValue::Decimal128(i128::from(r), 15, 2)
                    }
                })
                .collect::<Vec<_>>();
            let batch = scalar_batch(schema.clone(), &[&values]);
            let args = arguments(&specs, &batch).unwrap();
            let gids = rows.iter().map(|r| (r % groups) as u32).collect::<Vec<_>>();
            let mut actual = ColumnarAccs::new(specs.clone());
            let mut expected = ColumnarAccs::new(specs.clone());
            expected.decimal_pairs.clear();
            for _ in 0..groups {
                actual.push_group();
                expected.push_group();
            }
            for _ in 0..2 {
                update(&mut actual, rows.len(), Some(&gids), &rows, &args);
                update(&mut expected, rows.len(), Some(&gids), &rows, &args);
            }
            for mode in [HashAggMode::Single, HashAggMode::Partial] {
                let lhs = actual.emit_columns(0, groups, mode.clone()).unwrap();
                let rhs = expected.emit_columns(0, groups, mode).unwrap();
                for (a, b) in lhs.iter().zip(rhs) {
                    for g in 0..groups {
                        assert_eq!(a.get_scalar(g), b.get_scalar(g));
                    }
                }
            }
            let (_, seen) = update_decimal_pairs(&mut actual, &gids, &rows, &args);
            if !nullable && groups == 5 {
                let expected = gids.iter().fold([0u64; 16], |mut tally, &g| {
                    tally[g as usize] += 1;
                    tally
                });
                assert_eq!(seen, Some(expected));
            } else {
                assert!(seen.is_none());
            }
        }
    }

    #[test]
    fn shared_arithmetic_operand_keeps_precision_and_filter_domain() {
        let dt = DataType::Decimal(8, 2);
        let schema = Arc::new(Schema::new(vec![Field::new("v", dt.clone(), true)]));
        let price = goose_ir::col_typed(None, "v", dt.clone());
        let calc = binary(price, BinaryOp::Sub, lit(1));
        let outer = binary(calc.clone(), BinaryOp::Mul, calc.clone());
        let mut specs = Arc::new(
            [calc, outer]
                .map(|e| AggSpec::from_expr(&goose_ir::sum(e), &schema).unwrap())
                .to_vec(),
        );
        let prepared = PreparedArguments::compile(&specs, false).unwrap();
        assert!(matches!(
            prepared.programs[1],
            Some(Program::Binary {
                left: Some(0),
                right: Some(0)
            })
        ));
        let values = [
            ScalarValue::Decimal128(375, 8, 2),
            ScalarValue::Null(dt.clone()),
        ];
        let column = Arc::new(Vector::from_scalars(&dt, &values).unwrap());
        let batch = RowVector::new(schema, vec![column]).unwrap();
        let actual = arguments_for_execution(&specs, &batch, Some(&prepared), true).unwrap();
        let reference = arguments(&specs, &batch).unwrap();
        for (a, b) in actual.iter().zip(&reference) {
            let (Argument::Ordinary(Some(a)), Argument::Ordinary(Some(b))) = (a, b) else {
                panic!("ordinary arithmetic")
            };
            assert_eq!(a.data_type(), b.data_type());
            for row in 0..2 {
                assert_eq!(a.get_scalar(row), b.get_scalar(row));
            }
        }
        Arc::make_mut(&mut specs)[0].filter_expr = Some(lit(false));
        assert!(PreparedArguments::compile(&specs, false).is_none());
    }

    #[test]
    fn conditional_updates_match_case_on_dense_selected_partition_and_empty_groups() {
        for ty in [
            DataType::Int64,
            DataType::Float64,
            DataType::Decimal(18, 2),
            DataType::Decimal(38, 2),
        ] {
            let scalar = |v: i64| ScalarValue::Int64(v).cast_to(&ty).unwrap();
            let null = ScalarValue::Null(ty.clone());
            let vals = vec![
                scalar(42),
                null.clone(),
                scalar(9),
                null.clone(),
                scalar(4),
                scalar(5),
                scalar(8),
            ];
            let flags = [
                Some(true),
                Some(true),
                Some(false),
                Some(true),
                None,
                Some(true),
                Some(false),
            ];
            let schema = Arc::new(Schema::new(vec![
                Field::new("p", DataType::Boolean, true),
                Field::new("v", ty.clone(), true),
            ]));
            let batch = scalar_batch(
                schema.clone(),
                &[
                    &flags.map(|v| {
                        v.map_or(ScalarValue::Null(DataType::Boolean), ScalarValue::Boolean)
                    }),
                    &vals,
                ],
            );
            for selection in [
                None,
                Some(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                    false, true, true, true, true, true, false,
                ]))),
            ] {
                let mut input = batch.clone();
                input.selection = selection;
                for else_val in [None, Some(null.clone()), Some(scalar(0))] {
                    for func in [
                        AggFunc::Count,
                        AggFunc::Sum,
                        AggFunc::Avg,
                        AggFunc::Min,
                        AggFunc::Max,
                    ] {
                        if func != AggFunc::Sum && else_val.as_ref().is_some_and(|v| !v.is_null()) {
                            continue;
                        }
                        for then in [col("v"), lit(1i64)] {
                            let case = Expr::Case {
                                operand: None,
                                when_then: vec![(col("p"), then)],
                                else_expr: else_val.clone().map(|v| Box::new(lit(v))),
                                data_type: DataType::Null,
                            };
                            let spec = AggSpec::from_expr(
                                &Expr::Aggregate {
                                    func,
                                    args: vec![case.clone()],

                                    order_by: Vec::new(),
                                    distinct: false,
                                    filter: None,
                                    data_type: DataType::Null,
                                },
                                &schema,
                            )
                            .unwrap();
                            let specs = Arc::new(vec![spec]);
                            let args = arguments(&specs, &input).unwrap();
                            assert!(matches!(args[0], Argument::Filtered { .. }));
                            let baseline =
                                [Argument::Ordinary(Some(eval_expr(&case, &input).unwrap()))];
                            for global in [false, true] {
                                let mut expected = ColumnarAccs::new(specs.clone());
                                let mut actual = ColumnarAccs::new(specs.clone());
                                for _ in 0..5 {
                                    expected.push_group();
                                    actual.push_group();
                                }
                                let src = [0, 1, 2, 3, 4, 5, 6];
                                let active = src
                                    .iter()
                                    .copied()
                                    .filter(|r| {
                                        input.selection.as_ref().is_none_or(|s| s.is_selected(*r))
                                    })
                                    .collect::<Vec<_>>();
                                let gids = active
                                    .iter()
                                    .map(|r| [3, 0, 1, 2, 2, 3, 1][*r])
                                    .collect::<Vec<_>>();
                                let rows = if input.selection.is_none() {
                                    &[][..]
                                } else {
                                    &active
                                };
                                for (acc, vs) in
                                    [(&mut expected, &baseline[..]), (&mut actual, &args)]
                                {
                                    update(
                                        acc,
                                        active.len(),
                                        (!global).then_some(gids.as_slice()),
                                        rows,
                                        vs,
                                    );
                                }
                                let emit = |acc: &ColumnarAccs| {
                                    let v =
                                        &acc.emit_columns(0, 5, HashAggMode::Single).unwrap()[0];
                                    (0..5).map(|i| v.get_scalar(i)).collect::<Vec<_>>()
                                };
                                assert_eq!(
                                    emit(&actual),
                                    emit(&expected),
                                    "{case} {func:?} {ty:?}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn selected_predicates_skip_inactive_division_and_decimal_overflow() {
        let dt = DataType::Decimal(38, 0);
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", dt.clone(), false),
            Field::new("d", DataType::Int64, false),
        ]));
        let decimal = |v| ScalarValue::Decimal128(v, 38, 0);
        let batch = scalar_batch(
            schema.clone(),
            &[
                &[decimal(10i128.pow(38) - 1), decimal(2)],
                &[0i64.into(), 2i64.into()],
            ],
        );
        for predicate in [
            binary(col("v"), BinaryOp::Add, lit(decimal(1))).eq(lit(decimal(3))),
            binary(lit(4i64), BinaryOp::IntDiv, col("d")).eq(lit(2i64)),
        ] {
            let expr = goose_ir::sum(Expr::Case {
                operand: None,
                when_then: vec![(predicate, lit(1i64))],
                else_expr: None,
                data_type: DataType::Int64,
            });
            let spec = AggSpec::from_expr(&expr, &schema).unwrap();
            let input =
                batch
                    .clone()
                    .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                        false, true,
                    ])));
            let specs = vec![spec];
            let args = arguments(&specs, &input).unwrap();
            let mut acc = ColumnarAccs::new(Arc::new(specs));
            acc.push_group();
            update(&mut acc, 1, None, &[1], &args);
            assert_eq!(
                acc.emit_columns(0, 1, HashAggMode::Single).unwrap()[0].get_scalar(0),
                1i64.into()
            );
        }
    }

    #[test]
    fn conditional_arithmetic_is_lazy_on_errors_and_reuses_the_value_column() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = scalar_batch(schema.clone(), &[&[0i64.into(), 1i64.into(), 2i64.into()]]);
        let expr = |op| binary(col("v"), op, lit(1i64));
        for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul] {
            assert!(simple_predicate(&expr(op)));
        }
        for op in [BinaryOp::IntDiv, BinaryOp::Mod] {
            assert!(!simple_predicate(&expr(op)));
        }
        let arg = |val| {
            goose_ir::sum(Expr::Case {
                operand: None,
                when_then: vec![(expr(BinaryOp::Sub).eq(lit(0i64)), val)],
                else_expr: None,
                data_type: DataType::Int64,
            })
        };
        for ordinary_first in [false, true] {
            let x = binary(goose_ir::col_ref(schema.field(0)), BinaryOp::Add, lit(1i64));
            let mut sums = [arg(x.clone()), goose_ir::sum(x)];
            if ordinary_first {
                sums.swap(0, 1);
            }
            let specs = sums.map(|e| AggSpec::from_expr(&e, &schema).unwrap());
            let inputs = arguments(&specs, &batch).unwrap();
            let (
                Argument::Filtered {
                    value: Value::Column(a),
                    ..
                },
                Argument::Ordinary(Some(b)),
            ) = (
                &inputs[usize::from(ordinary_first)],
                &inputs[usize::from(!ordinary_first)],
            )
            else {
                panic!("expected shared arithmetic")
            };
            assert!(Arc::ptr_eq(a, b));
        }
        let specs = [
            arg(col("v")),
            arg(binary(lit(2i64), BinaryOp::IntDiv, col("v"))),
            arg(col("v")),
        ]
        .iter()
        .map(|e| AggSpec::from_expr(e, &schema).unwrap())
        .collect::<Vec<_>>();
        let inputs = arguments(&specs, &batch).unwrap();
        let (
            Argument::Filtered {
                value: Value::Column(a),
                ..
            },
            Argument::Filtered {
                value: Value::Column(b),
                ..
            },
        ) = (&inputs[0], &inputs[2])
        else {
            panic!()
        };
        assert!(Arc::ptr_eq(a, b));
        let Argument::Filtered {
            value: Value::Compact { vector, .. },
            ..
        } = &inputs[1]
        else {
            panic!()
        };
        assert_eq!(vector.len(), 1);
        assert_eq!(vector.get_scalar(0), 2i64.into());
    }
}

#[cfg(test)]
mod mask_tests {
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::sum;

    use super::*;
    use crate::operators::tests::scalar_batch;
    #[test]
    fn conditional_sums_share_one_payload_and_keep_sparse_group_ids() {
        let dt = DataType::Decimal(10, 2);
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("v", dt.clone(), true),
        ]));
        let names: Vec<ScalarValue> = ["red", "green", "blue", "green", "unlisted", "red"]
            .into_iter()
            .map(Into::into)
            .collect();
        let vals = (0..6)
            .map(|n| {
                if n == 5 {
                    ScalarValue::Null(dt.clone())
                } else {
                    ScalarValue::Decimal128(n + 1, 10, 2)
                }
            })
            .collect::<Vec<_>>();
        let batch = scalar_batch(schema.clone(), &[&names, &vals]).with_selection(
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                true, false, true, true, true, true,
            ])),
        );
        let specs = Arc::new(
            ["red", "green", "blue"]
                .map(|k| {
                    AggSpec::from_expr(
                        &sum(Expr::Case {
                            operand: None,
                            when_then: vec![(col("s").eq(lit(k)), col("v"))],
                            else_expr: None,
                            data_type: dt.clone(),
                        }),
                        &schema,
                    )
                    .unwrap()
                })
                .to_vec(),
        );

        let routed = arguments(&specs, &batch).unwrap();
        assert!(matches!(routed[0], Argument::Filtered { .. }));
        let ordinary = specs
            .iter()
            .map(|s| {
                Argument::Ordinary(Some(
                    eval_expr(s.arg_expr.as_ref().unwrap(), &batch).unwrap(),
                ))
            })
            .collect::<Vec<_>>();
        let run = |args: &[Argument]| {
            let mut acc = ColumnarAccs::new(specs.clone());
            for _ in 0..3 {
                acc.push_group();
            }
            update(&mut acc, 3, Some(&[1, 0, 1]), &[0, 3, 5], args);
            update(&mut acc, 2, Some(&[2, 2]), &[2, 4], args);
            acc.emit_columns(0, 3, HashAggMode::Single).unwrap()
        };
        let scalars = |cols: Vec<Arc<Vector>>| -> Vec<Vec<ScalarValue>> {
            cols.into_iter()
                .map(|c| (0..c.len()).map(|i| c.get_scalar(i)).collect())
                .collect()
        };
        assert_eq!(scalars(run(&routed)), scalars(run(&ordinary)));
    }
    #[test]
    fn equality_masks_respect_selection_nulls_and_duplicate_consumers() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let values = vec![
            "x".into(),
            "y".into(),
            "z".into(),
            ScalarValue::Null(DataType::Utf8),
            "y".into(),
            "other".into(),
        ];
        let batch = scalar_batch(schema.clone(), &[&values]).with_selection(
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                true, false, true, true, true, true,
            ])),
        );
        let specs = ["x", "y", "z", "y"].map(|k| {
            AggSpec::from_expr(
                &sum(Expr::Case {
                    operand: None,
                    when_then: vec![(lit(k).eq(col("s")), lit(1i64))],
                    else_expr: None,
                    data_type: DataType::Int64,
                }),
                &schema,
            )
            .unwrap()
        });

        let args = arguments(&specs, &batch).unwrap();
        for (arg, want) in args.iter().zip([0, 4, 2, 4]) {
            let Argument::Filtered { selected, .. } = arg else {
                panic!()
            };
            assert_eq!(selected.iter_selected().collect::<Vec<_>>(), vec![want]);
        }
    }

    #[test]
    fn int_ranges_share_expression_and_match_ordinary_case() {
        use goose_ir::BinaryOp;
        use goose_ir::binary;

        let schema = Arc::new(Schema::new(vec![
            Field::new("ship", DataType::Int32, true),
            Field::new("sold", DataType::Int32, true),
        ]));
        let ship = [
            ScalarValue::Int32(20),
            ScalarValue::Int32(45),
            ScalarValue::Int32(75),
            ScalarValue::Int32(110),
            ScalarValue::Int32(180),
            ScalarValue::Null(DataType::Int32),
            ScalarValue::Int32(30),
        ];
        let sold = [
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
        ];
        let batch = scalar_batch(schema.clone(), &[&ship, &sold]);
        let diff = binary(col("ship"), BinaryOp::Sub, col("sold"));
        let mk_case = |pred: Expr, else_zero: bool| {
            sum(Expr::Case {
                operand: None,
                when_then: vec![(pred, lit(1i64))],
                else_expr: else_zero.then(|| Box::new(lit(0i64))),
                data_type: DataType::Int64,
            })
        };
        let preds = [
            binary(diff.clone(), BinaryOp::LtEq, lit(30i32)),
            binary(
                binary(diff.clone(), BinaryOp::Gt, lit(30i32)),
                BinaryOp::And,
                binary(diff.clone(), BinaryOp::LtEq, lit(60i32)),
            ),
            binary(
                binary(diff.clone(), BinaryOp::Gt, lit(60i32)),
                BinaryOp::And,
                binary(diff.clone(), BinaryOp::LtEq, lit(90i32)),
            ),
            binary(
                binary(diff.clone(), BinaryOp::Gt, lit(90i32)),
                BinaryOp::And,
                binary(diff.clone(), BinaryOp::LtEq, lit(120i32)),
            ),
            binary(diff, BinaryOp::Gt, lit(120i32)),
        ];
        for else_zero in [true, false] {
            let specs = Arc::new(
                preds
                    .iter()
                    .map(|p| AggSpec::from_expr(&mk_case(p.clone(), else_zero), &schema).unwrap())
                    .collect::<Vec<_>>(),
            );

            let routed = arguments(&specs, &batch).unwrap();
            assert!(matches!(routed[0], Argument::Filtered { .. }));
            let ordinary = specs
                .iter()
                .map(|s| {
                    Argument::Ordinary(Some(
                        eval_expr(s.arg_expr.as_ref().unwrap(), &batch).unwrap(),
                    ))
                })
                .collect::<Vec<_>>();
            for global in [false, true] {
                let run = |args: &[Argument]| {
                    let mut acc = ColumnarAccs::new(specs.clone());
                    for _ in 0..3 {
                        acc.push_group();
                    }
                    let gids = [0u32, 0, 1, 1, 0, 2, 0];
                    update(&mut acc, 7, (!global).then_some(&gids), &[], args);
                    acc.emit_columns(0, 3, HashAggMode::Single).unwrap()
                };
                let scalars = |cols: Vec<Arc<Vector>>| -> Vec<Vec<ScalarValue>> {
                    cols.into_iter()
                        .map(|c| (0..c.len()).map(|i| c.get_scalar(i)).collect())
                        .collect()
                };
                assert_eq!(scalars(run(&routed)), scalars(run(&ordinary)));
            }
        }
    }

    #[test]
    fn filtered_batch_int_ranges_skip_inactive_overflow_and_handle_empty_buckets() {
        use goose_ir::BinaryOp;
        use goose_ir::binary;

        let schema = Arc::new(Schema::new(vec![
            Field::new("ship", DataType::Int32, true),
            Field::new("sold", DataType::Int32, true),
            Field::new("denom", DataType::Int32, true),
        ]));
        // Row 1 is INACTIVE and would overflow `i32::MIN - 1` if evaluated outside
        // `batch.selection`. Row 3 has `denom = 0` (active), guarded by `denom != 0`.
        let ship = [
            ScalarValue::Int32(20),
            ScalarValue::Int32(i32::MIN),
            ScalarValue::Int32(45),
            ScalarValue::Int32(75),
            ScalarValue::Null(DataType::Int32),
        ];
        let sold = [
            ScalarValue::Int32(0),
            ScalarValue::Int32(1),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
        ];
        let denom = [
            ScalarValue::Int32(2),
            ScalarValue::Int32(0),
            ScalarValue::Int32(5),
            ScalarValue::Int32(0),
            ScalarValue::Int32(1),
        ];
        let batch = scalar_batch(schema.clone(), &[&ship, &sold, &denom]).with_selection(
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true, true, true])),
        );
        let diff = binary(col("ship"), BinaryOp::Sub, col("sold"));
        let mk_case = |pred: Expr, else_zero: bool| {
            sum(Expr::Case {
                operand: None,
                when_then: vec![(pred, lit(1i64))],
                else_expr: else_zero.then(|| Box::new(lit(0i64))),
                data_type: DataType::Int64,
            })
        };
        let preds = [
            binary(diff.clone(), BinaryOp::LtEq, lit(30i32)),
            binary(
                binary(diff.clone(), BinaryOp::Gt, lit(30i32)),
                BinaryOp::And,
                binary(diff.clone(), BinaryOp::LtEq, lit(60i32)),
            ),
            // Empty bucket (0 hits) with `ELSE 0` must still mark `has_val = 1`.
            binary(diff, BinaryOp::Gt, lit(120i32)),
            // Guarded division on active rows must NOT cache or fail on row 3 (`denom = 0`).
            binary(
                binary(col("denom"), BinaryOp::NotEq, lit(0i32)),
                BinaryOp::And,
                binary(
                    binary(lit(10i32), BinaryOp::IntDiv, col("denom")),
                    BinaryOp::GtEq,
                    lit(2i32),
                ),
            ),
        ];
        let specs = Arc::new(
            preds
                .iter()
                .map(|p| AggSpec::from_expr(&mk_case(p.clone(), true), &schema).unwrap())
                .collect::<Vec<_>>(),
        );
        let routed = arguments(&specs, &batch).unwrap();
        assert!(
            routed
                .iter()
                .all(|a| matches!(a, Argument::Filtered { .. }))
        );
        let active_rows = [0usize, 2, 3, 4];
        let gids = [0u32, 0, 1, 2];
        let mut acc = ColumnarAccs::new(specs.clone());
        for _ in 0..3 {
            acc.push_group();
        }
        update(
            &mut acc,
            active_rows.len(),
            Some(&gids),
            &active_rows,
            &routed,
        );
        let got: Vec<Vec<ScalarValue>> = acc
            .emit_columns(0, 3, HashAggMode::Single)
            .unwrap()
            .into_iter()
            .map(|c| (0..c.len()).map(|i| c.get_scalar(i)).collect())
            .collect();
        // Bucket 0 (<=30): row 0 -> group 0 = 1, group 1 = 0, group 2 = 0
        // Bucket 1 (31..60): row 2 -> group 0 = 1, group 1 = 0, group 2 = 0
        // Bucket 2 (>120, empty): all groups = 0 (not NULL!)
        // Bucket 3 (denom != 0 AND 10/denom >= 2): row 0 (10/2=5), row 2 (10/5=2), row 4 (10/1=10)
        //   -> group 0 = 2, group 1 = 0, group 2 = 1
        assert_eq!(
            got,
            vec![
                vec![1i64.into(), 0i64.into(), 0i64.into()],
                vec![1i64.into(), 0i64.into(), 0i64.into()],
                vec![0i64.into(), 0i64.into(), 0i64.into()],
                vec![2i64.into(), 0i64.into(), 1i64.into()],
            ]
        );
    }
}
