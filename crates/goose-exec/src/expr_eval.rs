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

mod conditional;
pub(crate) mod integer;
use std::sync::Arc;

pub(crate) use conditional::eval_on_rows;
pub(crate) use conditional::simple_predicate;
use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
#[cfg(test)]
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_between_selection;
use goose_vector::eval_cmp_selection_with_active;
use goose_vector::eval_is_null;
use goose_vector::select_boolean;
use stacksafe::stacksafe;

use crate::error::ExecError;

/// Exact identity for eager integer and decimal arithmetic within one batch and active mask.
/// Logical expression equality also equates some differently typed expressions
/// and can ignore the name used to resolve a bound column against fields without IDs.
#[stacksafe]
pub(crate) fn same_fixed_point_operand(left: &Expr, right: &Expr) -> bool {
    let fixed = |dt: &DataType| dt.is_integer() || matches!(dt, DataType::Decimal(..));
    match (left, right) {
        (
            Expr::BinaryExpr {
                left: ll,
                op: lo,
                right: lr,
                data_type: lt,
            },
            Expr::BinaryExpr {
                left: rl,
                op: ro,
                right: rr,
                data_type: rt,
            },
        ) => {
            lo == ro
                && lo.is_arithmetic()
                && fixed(lt)
                && lt == rt
                && same_fixed_point_operand(ll, rl)
                && same_fixed_point_operand(lr, rr)
        }
        (
            Expr::Column {
                id: li,
                qualifier: lq,
                name: ln,
                data_type: lt,
            },
            Expr::Column {
                id: ri,
                qualifier: rq,
                name: rn,
                data_type: rt,
            },
        ) => li == ri && lq == rq && ln == rn && lt == rt && fixed(lt),
        (Expr::Literal(l), Expr::Literal(r)) => {
            fixed(&l.data_type()) && l.data_type() == r.data_type() && l == r
        }
        _ => false,
    }
}

/// Reuse a completed operand when aggregate argument preparation has already
/// materialized it. Only plain column reads and a literal may otherwise be fused.
pub(crate) fn adjusted_decimal_product(
    operands: [&Expr; 2],
    previous: [Option<&Vector>; 2],
    output: &DataType,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
) -> Option<Vector> {
    let column = |expr: &Expr| {
        let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = expr
        else {
            return None;
        };
        let index = batch
            .schema
            .resolve_column(*id, qualifier.as_deref(), name)?;
        Some(batch.columns[index].as_ref())
    };
    let try_operand = |i: usize| {
        if previous[i].is_some() {
            return None;
        }
        let Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub),
            right,
            data_type,
        } = operands[i]
        else {
            return None;
        };
        let (input, literal, left_constant) = match (left.as_ref(), right.as_ref()) {
            (Expr::Literal(k), x) => (column(x)?, k, true),
            (x, Expr::Literal(k)) => (column(x)?, k, false),
            _ => return None,
        };
        let factor = previous[1 - i].or_else(|| column(operands[1 - i]))?;
        goose_vector::kernels::try_adjusted_decimal_product_selected(
            factor,
            input,
            literal,
            (*op, left_constant),
            data_type,
            output,
            active.and_then(SelectivityVector::bitmap),
        )
    };
    try_operand(0).or_else(|| try_operand(1))
}

/// Evaluates an expression directly into a `Vector`.
pub fn eval_expr(expr: &Expr, batch: &RowVector) -> exn::Result<Arc<Vector>, ExecError> {
    eval_expr_with_active(expr, batch, batch.selection.as_ref())
}

/// Evaluates an expression directly into a `Vector`, propagating an optional active-row
/// [`SelectivityVector`] into `goose-function`'s active-lane-aware vectorization combinators.
#[stacksafe]
pub fn eval_expr_with_active(
    expr: &Expr,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Arc<Vector>, ExecError> {
    let n = batch.num_rows;
    let reg = FuncRegistry::get();
    match expr {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => {
            let idx = batch
                .schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .ok_or_else(|| {
                    ExecError::invalid_sql(format!(
                        "Column '{name}' not found in batch schema {}",
                        batch.schema
                    ))
                })?;
            let col = &batch.columns[idx];
            if let DataType::Decimal(precision, scale) = batch.schema.field(idx).data_type {
                match col.as_ref() {
                    Vector::Flat(FlatVector::Int64 { values, nulls }) => {
                        let widened = goose_vector::AlignedBuffer::from_fn(values.len(), |i| {
                            i128::from(values[i])
                        });
                        return Ok(Arc::new(Vector::Flat(FlatVector::Decimal128 {
                            values: widened,
                            precision,
                            scale,
                            nulls: nulls.clone(),
                        })));
                    }
                    Vector::Dictionary(dict) => {
                        if let Vector::Flat(FlatVector::Int64 { values, nulls }) =
                            dict.values.as_ref()
                        {
                            let widened = goose_vector::AlignedBuffer::from_fn(values.len(), |i| {
                                i128::from(values[i])
                            });
                            return Ok(Arc::new(Vector::Dictionary(
                                goose_vector::DictionaryVector {
                                    indices: dict.indices.clone(),
                                    values: Arc::new(Vector::Flat(FlatVector::Decimal128 {
                                        values: widened,
                                        precision,
                                        scale,
                                        nulls: nulls.clone(),
                                    })),
                                    nulls: dict.nulls.clone(),
                                },
                            )));
                        }
                    }
                    Vector::Constant(c) => match c.value {
                        ScalarValue::Int64(v) => {
                            return Ok(Arc::new(Vector::new_constant(
                                ScalarValue::Decimal128(i128::from(v), precision, scale),
                                c.len,
                            )));
                        }
                        ScalarValue::Null(DataType::Int64) => {
                            return Ok(Arc::new(Vector::new_constant(
                                ScalarValue::Null(DataType::Decimal(precision, scale)),
                                c.len,
                            )));
                        }
                        _ => {}
                    },
                    _ => {}
                }
            }
            Ok(Arc::clone(col))
        }
        Expr::Literal(sv) => Ok(Arc::new(Vector::new_constant(sv.clone(), n))),
        Expr::Alias { expr, .. } => eval_expr_with_active(expr, batch, active),
        Expr::Cast { expr, data_type } => {
            let v = eval_expr_with_active(expr, batch, active)?;
            Ok(Arc::new(
                reg.eval_cast(&v, active, data_type)
                    .map_err(ExecError::from_function)?,
            ))
        }
        Expr::TryCast { expr, data_type } => {
            let v = eval_expr_with_active(expr, batch, active)?;
            Ok(Arc::new(
                reg.eval_try_cast(&v, active, data_type)
                    .map_err(ExecError::from_function)?,
            ))
        }
        Expr::Try(inner) => eval_try(inner, batch, active),
        Expr::UnaryExpr {
            op,
            expr,
            data_type,
        } => {
            let v = eval_expr_with_active(expr, batch, active)?;
            let out_dt = if *data_type != DataType::Null {
                data_type.clone()
            } else {
                v.data_type()
            };
            Ok(Arc::new(
                reg.eval_unary(*op, &v, active, &out_dt)
                    .map_err(ExecError::from_function)?,
            ))
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            if *op == BinaryOp::Mul
                && matches!(data_type, DataType::Decimal(..))
                && let Some(v) =
                    adjusted_decimal_product([left, right], [None, None], data_type, batch, active)
            {
                return Ok(Arc::new(v));
            }
            let lv = eval_expr_with_active(left, batch, active)?;
            let rv = if matches!(op, BinaryOp::And | BinaryOp::Or)
                && !goose_function::expr_is_infallible(right, Some(&batch.schema))
            {
                // TRUE determines OR; FALSE determines AND. A NULL left value
                // determines neither, so its right value is still evaluated.
                let settled = select_boolean(&lv, *op == BinaryOp::Or, active)
                    .map_err(ExecError::from_vector)?;
                let remaining = active
                    .unwrap_or(&SelectivityVector::all(n))
                    .difference(&settled);
                eval_expr_with_active(right, batch, Some(&remaining))?
            } else if matches!(
                (&**left, &**right),
                (Expr::BinaryExpr { .. }, Expr::BinaryExpr { .. })
            ) && same_fixed_point_operand(left, right)
            {
                Arc::clone(&lv)
            } else {
                eval_expr_with_active(right, batch, active)?
            };
            Ok(Arc::new(
                reg.eval_binary(*op, &lv, &rv, active, data_type)
                    .map_err(ExecError::from_function)?,
            ))
        }
        Expr::IsNull(inner) => {
            let v = eval_expr_with_active(inner, batch, active)?;
            Ok(Arc::new(eval_is_null(&v, false)))
        }
        Expr::IsNotNull(inner) => {
            let v = eval_expr_with_active(inner, batch, active)?;
            Ok(Arc::new(eval_is_null(&v, true)))
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let v = eval_expr_with_active(expr, batch, active)?;
            let lo = eval_expr_with_active(low, batch, active)?;
            let hi = eval_expr_with_active(high, batch, active)?;
            let ge = reg
                .eval_binary(BinaryOp::GtEq, &v, &lo, active, &DataType::Boolean)
                .map_err(ExecError::from_function)?;
            let le = reg
                .eval_binary(BinaryOp::LtEq, &v, &hi, active, &DataType::Boolean)
                .map_err(ExecError::from_function)?;
            let between = reg
                .eval_binary(BinaryOp::And, &ge, &le, active, &DataType::Boolean)
                .map_err(ExecError::from_function)?;
            if *negated {
                Ok(Arc::new(
                    reg.eval_unary(UnaryOp::Not, &between, active, &DataType::Boolean)
                        .map_err(ExecError::from_function)?,
                ))
            } else {
                Ok(Arc::new(between))
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let v = eval_expr_with_active(expr, batch, active)?;
            if let Some(out) = conditional::literal_in(&v, list, *negated) {
                return Ok(Arc::new(out));
            }
            let mut item_vecs = Vec::with_capacity(list.len());
            for item in list {
                item_vecs.push(eval_expr_with_active(item, batch, active)?);
            }
            let mut scalars = Vec::with_capacity(n);
            for r in 0..n {
                if active.is_some_and(|s| !s.is_selected(r)) {
                    scalars.push(ScalarValue::Null(DataType::Boolean));
                    continue;
                }
                let sv = v.get_scalar(r);
                if sv.is_null() {
                    scalars.push(ScalarValue::Null(DataType::Boolean));
                    continue;
                }
                let mut found = false;
                let mut saw_null = false;
                for iv in &item_vecs {
                    let item_sv = iv.get_scalar(r);
                    if item_sv.is_null() {
                        saw_null = true;
                    } else if sv.sql_partial_cmp(&item_sv).is_some_and(|o| o.is_eq()) {
                        found = true;
                        break;
                    }
                }
                if found {
                    scalars.push(ScalarValue::Boolean(!*negated));
                } else if saw_null {
                    scalars.push(ScalarValue::Null(DataType::Boolean));
                } else {
                    scalars.push(ScalarValue::Boolean(*negated));
                }
            }
            Ok(Arc::new(
                Vector::from_scalars(&DataType::Boolean, &scalars)
                    .map_err(ExecError::from_vector)?,
            ))
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            data_type,
        } => {
            let target = if *data_type != DataType::Null {
                data_type.clone()
            } else {
                expr.data_type(&batch.schema).map_err(ExecError::from)?
            };
            let masked_batch;
            let case_batch = match active {
                Some(sel) => {
                    let selected = batch
                        .selection
                        .as_ref()
                        .map_or_else(|| sel.clone(), |existing| existing.intersect(sel));
                    masked_batch = batch.clone().with_selection(selected);
                    &masked_batch
                }
                _ => batch,
            };
            if let (None, [(when, then)]) = (operand, when_then.as_slice())
                && let Some(out) =
                    conditional::simple_case(case_batch, &target, when, then, else_expr.as_deref())?
            {
                return Ok(out);
            }
            conditional::case(
                case_batch,
                &target,
                operand.as_deref(),
                when_then,
                else_expr.as_deref(),
            )
        }
        Expr::ScalarFunction {
            func,
            args,
            data_type,
        } => {
            let dt = if *data_type != DataType::Null {
                data_type.clone()
            } else {
                expr.data_type(&batch.schema).map_err(ExecError::from)?
            };
            if matches!(
                func,
                ScalarFunc::VariantGetField | ScalarFunc::VariantGetFieldStr
            ) && matches!(
                args.first(),
                Some(Expr::ScalarFunction {
                    func: ScalarFunc::VariantGetField,
                    ..
                })
            ) && let Some((root, fields, text)) = expr.exact_variant_path()
                && fields.len() > 1
            {
                let input = eval_expr_with_active(root, batch, active)?;
                return goose_function::variant::eval_variant_field_path(
                    &input, &fields, text, active,
                )
                .map(Arc::new)
                .map_err(ExecError::from_function);
            }
            if let (
                ScalarFunc::Like,
                [
                    Expr::ScalarFunction {
                        func: ScalarFunc::Lower,
                        args: lower_args,
                        ..
                    },
                    Expr::Literal(ScalarValue::Utf8(pattern)),
                ],
            ) = (func, args.as_slice())
                && let [source] = lower_args.as_slice()
            {
                let input = eval_expr_with_active(source, batch, active)?;
                if let Some(text) = input.downcast::<goose_vector::Utf8Type>() {
                    return goose_function::string::match_literal_like(
                        &text, pattern, true, active,
                    )
                    .map(Arc::new)
                    .map_err(ExecError::from_function);
                }
            }
            let mut arg_vecs = Vec::with_capacity(args.len());
            if *func == ScalarFunc::Coalesce && args.iter().skip(1).any(|a| !a.is_infallible()) {
                let domain = active.or(batch.selection.as_ref());
                let mut remaining = domain.cloned().unwrap_or_else(|| SelectivityVector::all(n));
                for arg in args {
                    if remaining.active_count() == 0 {
                        break;
                    }
                    let values = eval_expr_with_active(arg, batch, Some(&remaining))?;
                    let valid = values.null_bitmap();
                    arg_vecs.push(values);
                    let Some(valid) = valid else {
                        break;
                    };
                    let nulls = valid.bitwise_not();
                    remaining = SelectivityVector::from_bitmap(
                        remaining
                            .bitmap()
                            .map_or_else(|| nulls.clone(), |mask| mask.bitwise_and(&nulls)),
                    );
                }
                if arg_vecs.is_empty() {
                    return Ok(Arc::new(Vector::new_null(dt, n)));
                }
            } else {
                for a in args {
                    arg_vecs.push(eval_expr_with_active(a, batch, active)?);
                }
            }
            let refs: Vec<&Vector> = arg_vecs.iter().map(Arc::as_ref).collect();
            Ok(Arc::new(
                reg.eval_scalar(*func, &refs, active, &dt, n)
                    .map_err(ExecError::from_function)?,
            ))
        }
        other => Err(exn::Exn::new(ExecError::invalid_sql(format!(
            "Unsupported expression in eval_expr: {other}"
        )))),
    }
}

/// Evaluates a predicate directly into a `SelectivityVector`, short-circuiting `AND`
/// and evaluating comparisons without intermediate Boolean allocations.
pub fn eval_filter(expr: &Expr, batch: &RowVector) -> exn::Result<SelectivityVector, ExecError> {
    eval_filter_with_active(expr, batch, batch.selection.as_ref())
}

/// Evaluates a predicate while propagating an optional active-row `SelectivityVector`
/// so subsequent `AND` conjuncts skip 64-row blocks that were already filtered out.
pub fn eval_filter_with_active(
    expr: &Expr,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, ExecError> {
    filter_with(expr, batch, active, &mut |e, active| {
        eval_expr_with_active(e, batch, active)
    })
}

fn eval_try(
    expr: &Expr,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Arc<Vector>, ExecError> {
    let both;
    let active = match (batch.selection.as_ref(), active) {
        (Some(batch_mask), Some(mask)) if !std::ptr::eq(batch_mask, mask) => {
            both = batch_mask.intersect(mask);
            Some(&both)
        }
        (batch_mask, mask) => mask.or(batch_mask),
    };
    let data_type = expr.data_type(&batch.schema).map_err(ExecError::from)?;
    let len = batch.num_rows;
    if active.is_some_and(SelectivityVector::is_empty_selection) || len == 0 {
        return Ok(Arc::new(Vector::new_null(data_type, len)));
    }
    match eval_expr_with_active(expr, batch, active) {
        Ok(vector) => Ok(vector),
        Err(error) if error.code.is_try_recoverable() => {
            let rows = active.map_or_else(
                || SelectivityVector::all(len).to_indices(),
                SelectivityVector::to_indices,
            );
            gather_try_result(expr, batch, data_type, &rows)
        }
        Err(error) => Err(error),
    }
}

fn gather_try_result(
    expr: &Expr,
    batch: &RowVector,
    data_type: DataType,
    rows: &[u32],
) -> exn::Result<Arc<Vector>, ExecError> {
    fn fill(
        expr: &Expr,
        batch: &RowVector,
        rows: &[u32],
        out: &mut [ScalarValue],
        deadline: goose_vector::QueryDeadline,
        known_failed: bool,
    ) -> exn::Result<(), ExecError> {
        if deadline.remaining_ms() == Some(0) {
            exn::bail!(ExecError::cancelled("Query deadline exceeded"));
        }
        if !known_failed {
            match eval_on_rows(expr, batch, rows) {
                Ok(values) => {
                    for (idx, &row) in rows.iter().enumerate() {
                        out[row as usize] = values.get_scalar(idx);
                    }
                    return Ok(());
                }
                Err(error) if error.code.is_try_recoverable() => {}
                Err(error) => return Err(error),
            }
        }
        if rows.len() > 1 {
            let (left, right) = rows.split_at(rows.len() / 2);
            fill(expr, batch, left, out, deadline, false)?;
            fill(expr, batch, right, out, deadline, false)?;
        }
        Ok(())
    }

    let deadline = goose_vector::QueryDeadline::current();
    let mut out = vec![ScalarValue::Null(data_type.clone()); batch.num_rows];
    fill(
        expr,
        batch,
        rows,
        &mut out,
        deadline,
        rows.len() == batch.num_rows,
    )?;
    Vector::from_scalars(&data_type, &out)
        .map(Arc::new)
        .map_err(ExecError::from_vector)
}

#[stacksafe]
/// Returns `true` when evaluating `expr` through `eval_expr_with_active(..., active)`
/// never triggers a runtime error on unselected rows.
#[stacksafe]
fn active_safe_arith_value(expr: &Expr, schema: &goose_ir::Schema) -> bool {
    match expr {
        Expr::Column { .. } | Expr::Literal(_) => true,
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_arithmetic() => {
            // `arith::eval_binary` masks unselected lanes to NULL before executing
            // checked arithmetic, division, modulo, or decimal overflow checks.
            active_safe_arith_value(left, schema) && active_safe_arith_value(right, schema)
        }
        _ => goose_function::expr_is_infallible(expr, Some(schema)),
    }
}

/// Returns `true` when `filter_with` can evaluate `expr` directly on `active` without
/// cloning and compacting the whole `RowVector` batch first.
fn active_safe_filter_expr(expr: &Expr, schema: &goose_ir::Schema) -> bool {
    match expr {
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() || op.is_distinct_comparison() => {
            let ty = |e: &Expr| e.data_type(schema).ok();
            let untyped_null =
                |e: &Expr| matches!(e, Expr::Literal(ScalarValue::Null(DataType::Null)));
            let cmp_total = match (ty(left), ty(right)) {
                (Some(a), Some(b)) => {
                    a == b
                        || (a.is_numeric() && b.is_numeric())
                        || untyped_null(left)
                        || untyped_null(right)
                }
                _ => false,
            };
            cmp_total
                && active_safe_arith_value(left, schema)
                && active_safe_arith_value(right, schema)
        }
        _ => false,
    }
}

#[stacksafe]
pub(crate) fn filter_with<'a>(
    expr: &'a Expr,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
    value: &mut impl FnMut(&'a Expr, Option<&SelectivityVector>) -> exn::Result<Arc<Vector>, ExecError>,
) -> exn::Result<SelectivityVector, ExecError> {
    let n = batch.num_rows;
    if n == 0 {
        return Ok(SelectivityVector::all(0));
    }
    if let Expr::InList {
        expr: input,
        list,
        negated,
    } = expr
        && let Some(selected) =
            conditional::short_prefix_in_filter(input, list, *negated, batch, active)
    {
        return Ok(selected);
    }
    if let Some(act) = active {
        if act.active_count() == 0 {
            return Ok(SelectivityVector::empty(n));
        }
        if !matches!(
            expr,
            Expr::BinaryExpr {
                op: BinaryOp::And | BinaryOp::Or,
                ..
            }
        ) && act.active_count() < n
            && !goose_function::expr_is_infallible(expr, Some(&batch.schema))
            && !active_safe_filter_expr(expr, &batch.schema)
        {
            let compact = batch.clone().with_selection(act.clone()).compact();
            let sub_sel = eval_filter_with_active(expr, &compact, None)?;
            let mut mb = MutableBitmap::new_all_unset(n);
            let active_rows = act.to_indices();
            for c_row in sub_sel.iter_selected() {
                mb.set(active_rows[c_row] as usize);
            }
            return Ok(SelectivityVector::from_bitmap(mb.freeze()));
        }
    }
    match expr {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            let s1 = filter_with(left, batch, active, value)?;
            if s1.active_count() == 0 {
                return Ok(s1);
            }
            filter_with(right, batch, Some(&s1), value)
        }
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } => {
            let s1 = filter_with(left, batch, active, value)?;
            if s1.is_empty_selection() {
                return filter_with(right, batch, active, value);
            }
            let remaining = active.unwrap_or(&SelectivityVector::all(n)).difference(&s1);
            if remaining.is_empty_selection() {
                return Ok(s1);
            }
            let s2 = filter_with(right, batch, Some(&remaining), value)?;
            Ok(s1.union(&s2))
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_distinct_comparison() => {
            let lv = value(left, active)?;
            let rv = value(right, active)?;
            goose_function::cmp::eval_distinct_selection(*op, &lv, &rv, active)
                .map_err(ExecError::from_function)
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() => {
            let lv = value(left, active)?;
            let rv = value(right, active)?;
            eval_cmp_selection_with_active(&lv, *op, &rv, active).map_err(ExecError::from_vector)
        }
        Expr::Between {
            expr: inner,
            negated: false,
            low,
            high,
        } => {
            let v = value(inner, active)?;
            if let (Expr::Literal(lo), Expr::Literal(hi)) = (low.as_ref(), high.as_ref()) {
                return eval_between_selection(&v, lo, hi, active).map_err(ExecError::from_vector);
            }
            let lo = value(low, active)?;
            let hi = value(high, active)?;
            let s1 = eval_cmp_selection_with_active(&v, BinaryOp::GtEq, &lo, active)
                .map_err(ExecError::from_vector)?;
            if s1.active_count() == 0 {
                return Ok(s1);
            }
            eval_cmp_selection_with_active(&v, BinaryOp::LtEq, &hi, Some(&s1))
                .map_err(ExecError::from_vector)
        }
        _ => {
            let vec = value(expr, active)?;
            select_boolean(&vec, true, active).map_err(ExecError::from_vector)
        }
    }
}

#[cfg(test)]
mod arithmetic_tests {
    use super::*;

    #[test]
    fn adjusted_decimal_product_preserves_bound_types_and_fallback_errors() {
        let dt = DataType::Decimal(18, 2);
        let schema = Arc::new(Schema::new(vec![
            goose_ir::Field::new("v", dt.clone(), true),
            goose_ir::Field::new("m", DataType::Decimal(36, 1), true),
        ]));
        let dec = |p, s, values: &[Option<i128>]| {
            let dt = DataType::Decimal(p, s);
            let values = values
                .iter()
                .map(|v| {
                    v.map_or_else(
                        || ScalarValue::Null(dt.clone()),
                        |v| ScalarValue::Decimal128(v, p, s),
                    )
                })
                .collect::<Vec<_>>();
            Arc::new(Vector::from_scalars(&dt, &values).unwrap())
        };
        let batch = |inputs: &[Option<i128>], factors: &[Option<i128>]| {
            RowVector::new(
                schema.clone(),
                vec![dec(18, 2, inputs), dec(36, 1, factors)],
            )
            .unwrap()
        };
        let col = goose_ir::col_typed(None, "v", dt.clone());
        let multiplier = goose_ir::col_typed(None, "m", DataType::Decimal(36, 1));
        let binary = |left: Expr, op, right: Expr, data_type| Expr::BinaryExpr {
            left: Box::new(left),
            op,
            right: Box::new(right),
            data_type,
        };
        let lit = goose_ir::lit(1i64);
        let intermediate = DataType::Decimal(5, 2);
        let output = DataType::Decimal(36, 3);
        let dense = batch(
            &[Some(19), Some(-192), Some(37)],
            &[Some(600), Some(1_i128 << 70), Some(-900)],
        );
        for (op, left_constant) in [
            (BinaryOp::Add, true),
            (BinaryOp::Add, false),
            (BinaryOp::Sub, true),
            (BinaryOp::Sub, false),
        ] {
            let (l, r) = if left_constant {
                (&lit, &col)
            } else {
                (&col, &lit)
            };
            let adjustment = binary(l.clone(), op, r.clone(), intermediate.clone());
            let a = eval_expr(&adjustment, &dense).unwrap();
            let expected = FuncRegistry::get()
                .eval_binary(BinaryOp::Mul, &a, &dense.columns[1], None, &output)
                .unwrap();
            for operands in [[&adjustment, &multiplier], [&multiplier, &adjustment]] {
                let result =
                    adjusted_decimal_product(operands, [None, None], &output, &dense, None)
                        .unwrap();
                assert_eq!(result.data_type(), output);
                for row in 0..dense.num_rows {
                    assert_eq!(result.get_scalar(row), expected.get_scalar(row));
                }
            }
            // A prior aggregate's materialized factor may stand in for a compound expression.
            let reused = adjusted_decimal_product(
                [&adjustment, &adjustment],
                [Some(&dense.columns[1]), None],
                &output,
                &dense,
                None,
            )
            .unwrap();
            assert_eq!(reused.get_scalar(1), expected.get_scalar(1));
        }
        let adjustment = binary(col, BinaryOp::Add, lit, intermediate);
        let outer = binary(
            multiplier.clone(),
            BinaryOp::Mul,
            adjustment.clone(),
            output.clone(),
        );
        let invalid = batch(&[Some(1), Some(99_999)], &[Some(1_i128 << 100), None]);
        assert!(
            adjusted_decimal_product(
                [&multiplier, &adjustment],
                [None, None],
                &output,
                &invalid,
                None
            )
            .is_none()
        );
        let error = eval_expr(&outer, &invalid).unwrap_err();
        let expected = eval_expr(&adjustment, &invalid).unwrap_err();
        assert_eq!(error.to_string(), expected.to_string());
        // The first outer product overflows, but the ordinary inner kernel scans
        // the full batch first and reports its second-row overflow instead.
        let precedence = batch(&[Some(1), Some(99_999)], &[Some(10_i128.pow(35)), Some(1)]);
        let outer_error = eval_expr(&outer, &precedence).unwrap_err();
        let inner_error = eval_expr(&adjustment, &precedence).unwrap_err();
        assert_eq!(outer_error.to_string(), inner_error.to_string());
        let mask = SelectivityVector::from_bitmap(goose_vector::Bitmap::from_bools(&[true, false]));
        let result = eval_expr_with_active(&outer, &invalid, Some(&mask)).unwrap();
        assert_eq!(
            result.get_scalar(0),
            ScalarValue::Decimal128((1_i128 << 100) * 101, 36, 3)
        );
        assert!(result.get_scalar(1).is_null());
        // Exercise the batched narrow path and its checked fallback with a dead overflow.
        for last in [19, i128::MAX] {
            let mut inputs = vec![Some(-19); 64];
            inputs[63] = Some(last);
            let data = batch(&inputs, &[Some(-600); 64]);
            let mut keep = vec![true; 64];
            keep[63] = false;
            let mask = SelectivityVector::from_bitmap(goose_vector::Bitmap::from_bools(&keep));
            let fused = adjusted_decimal_product(
                [&multiplier, &adjustment],
                [None, None],
                &output,
                &data,
                Some(&mask),
            )
            .unwrap();
            assert_eq!(fused.get_scalar(5), ScalarValue::Decimal128(-48_600, 36, 3));
            assert!(fused.get_scalar(63).is_null());
        }
        let overflow = batch(&[Some(99_999)], &[Some(0)]);
        assert!(
            adjusted_decimal_product(
                [&multiplier, &adjustment],
                [None, None],
                &output,
                &overflow,
                None
            )
            .is_none()
        );
        assert!(eval_expr(&outer, &overflow).is_err());
        let rounded = DataType::Decimal(30, 2);
        assert!(
            adjusted_decimal_product(
                [&adjustment, &multiplier],
                [None, None],
                &rounded,
                &dense,
                None
            )
            .is_none()
        );
        let inner = eval_expr(&adjustment, &dense).unwrap();
        let expected = FuncRegistry::get()
            .eval_binary(BinaryOp::Mul, &inner, &dense.columns[1], None, &rounded)
            .unwrap();
        let actual = eval_expr(
            &binary(adjustment, BinaryOp::Mul, multiplier, rounded),
            &dense,
        )
        .unwrap();
        for row in 0..dense.num_rows {
            assert_eq!(actual.get_scalar(row), expected.get_scalar(row));
        }
    }

    #[test]
    fn repeated_operands_respect_names_in_schemas_without_ids() {
        let schema = Arc::new(Schema::new(vec![
            goose_ir::Field::new("a", DataType::Int64, false),
            goose_ir::Field::new("b", DataType::Int64, false),
        ]));
        let batch = RowVector::new(
            schema,
            vec![
                Arc::new(Vector::new_constant(ScalarValue::Int64(1), 1)),
                Arc::new(Vector::new_constant(ScalarValue::Int64(8), 1)),
            ],
        )
        .unwrap();
        let term = |name| {
            goose_ir::binary(
                goose_ir::col_with_id(goose_ir::ColumnId(1), None, name, DataType::Int64),
                BinaryOp::Mul,
                goose_ir::lit(3_i64),
            )
        };
        let left = term("a");
        let right = term("b");
        assert_eq!(left, right);
        assert!(same_fixed_point_operand(&left, &left));
        assert!(!same_fixed_point_operand(&left, &right));
        let expr = goose_ir::binary(left, BinaryOp::Add, right);
        assert_eq!(
            eval_expr(&expr, &batch).unwrap().get_scalar(0),
            ScalarValue::Int64(27)
        );
    }
}

#[cfg(test)]
mod case_tests {
    use goose_vector::Bitmap;

    #[test]
    fn filter_or_only_evaluates_unresolved_active_rows() {
        let ty = DataType::Int64;
        let schema = Arc::new(Schema::new(vec![Field::new("n", ty.clone(), true)]));
        let values = Vector::from_scalars(
            &ty,
            &[
                ScalarValue::Int64(0),
                ScalarValue::Int64(4),
                ScalarValue::Int64(2),
                ScalarValue::Null(ty.clone()),
                ScalarValue::Int64(0),
            ],
        )
        .unwrap();
        let active =
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, true, true, false]));
        let left = col("n").eq(lit(0i64));
        let quotient = goose_ir::binary(lit(8i64), BinaryOp::IntDiv, col("n")).eq(lit(4i64));
        let predicate = goose_ir::binary(left.clone(), BinaryOp::Or, quotient.clone());
        let batch = RowVector::new(schema, vec![Arc::new(values)])
            .unwrap()
            .with_selection(active);
        assert_eq!(
            eval_filter(&predicate, &batch).unwrap().to_indices(),
            vec![0, 2]
        );
        let projected = eval_expr(&predicate, &batch).unwrap();
        assert_eq!(
            (0..5).map(|r| projected.get_scalar(r)).collect::<Vec<_>>(),
            vec![
                ScalarValue::Boolean(true),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(true),
                ScalarValue::Null(DataType::Boolean),
                ScalarValue::Null(DataType::Boolean),
            ]
        );
        let guarded = goose_ir::binary(col("n").neq(lit(0i64)), BinaryOp::And, quotient.clone());
        let projected = eval_expr(&guarded, &batch).unwrap();
        assert_eq!(projected.get_scalar(0), ScalarValue::Boolean(false));
        assert!(projected.is_null(3));
        // An UNKNOWN left side is still eligible when the right side is TRUE.
        let with_null = goose_ir::binary(left, BinaryOp::Or, Expr::IsNull(Box::new(col("n"))));
        assert_eq!(
            eval_filter(&with_null, &batch).unwrap().to_indices(),
            vec![0, 3]
        );
        // If left does not claim zero, the right-hand error must remain visible.
        let unguarded = goose_ir::binary(col("n").eq(lit(1i64)), BinaryOp::Or, quotient);
        assert_eq!(
            eval_filter(&unguarded, &batch).unwrap_err().code,
            goose_ir::ErrorCode::DivisionByZero
        );
    }

    #[test]
    fn and_and_case_respect_the_narrower_selection() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let values =
            Vector::from_scalars(&DataType::Int64, &[0, 2, 4].map(ScalarValue::Int64)).unwrap();
        let mut selected = MutableBitmap::with_capacity(3);
        for bit in [true, true, false] {
            selected.push(bit);
        }
        let batch = RowVector::new(schema, vec![Arc::new(values)])
            .unwrap()
            .with_selection(SelectivityVector::from_bitmap(selected.freeze()));
        let denominator = col("n");
        let quotient = goose_ir::binary(lit(8i64), BinaryOp::IntDiv, denominator.clone());
        let predicate = goose_ir::binary(
            denominator.eq(lit(2i64)),
            BinaryOp::And,
            quotient.clone().eq(lit(4i64)),
        );
        assert_eq!(
            eval_filter(&predicate, &batch).unwrap().to_indices(),
            vec![1]
        );

        let mut only_two = MutableBitmap::with_capacity(3);
        for bit in [false, true, true] {
            only_two.push(bit);
        }
        let result = eval_expr_with_active(
            &Expr::Case {
                operand: None,
                when_then: vec![(lit(true), quotient)],
                else_expr: None,
                data_type: DataType::Int64,
            },
            &batch,
            Some(&SelectivityVector::from_bitmap(only_two.freeze())),
        )
        .unwrap();
        assert_eq!(result.get_scalar(1), ScalarValue::Int64(4));
        assert!(result.is_null(0));
        assert!(result.is_null(2));
    }

    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::col;
    use goose_ir::lit;

    use super::*;
    #[test]
    fn try_bisects_value_errors_and_leaves_invalid_schema_errors_visible() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let values = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(0),
                ScalarValue::Int64(2),
                ScalarValue::Int64(0),
                ScalarValue::Int64(4),
            ],
        )
        .unwrap();
        let batch = RowVector::new(schema, vec![Arc::new(values)]).unwrap();
        let expr = Expr::Try(Box::new(goose_ir::binary(
            lit(8i64),
            BinaryOp::IntDiv,
            col("n"),
        )));
        let result = eval_expr(&expr, &batch).unwrap();
        assert_eq!(
            (0..4).map(|i| result.get_scalar(i)).collect::<Vec<_>>(),
            vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(4),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(2),
            ]
        );
        let mut selected = MutableBitmap::new_all_unset(4);
        selected.set(1);
        selected.set(3);
        let result = eval_expr_with_active(
            &expr,
            &batch,
            Some(&SelectivityVector::from_bitmap(selected.freeze())),
        )
        .unwrap();
        assert_eq!(result.get_scalar(1), ScalarValue::Int64(4));
        assert_eq!(result.get_scalar(3), ScalarValue::Int64(2));
        let invalid = Expr::Try(Box::new(goose_ir::binary(
            lit(8i64),
            BinaryOp::IntDiv,
            col("missing"),
        )));
        assert!(
            eval_expr(&invalid, &batch)
                .unwrap_err()
                .message
                .contains("missing")
        );
    }

    #[test]
    fn try_intersects_selection_and_stops_recovery_on_expired_deadline() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let values = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(2),
                ScalarValue::Int64(4),
                ScalarValue::Int64(0),
            ],
        )
        .unwrap();
        let mask = |indices: &[usize]| {
            let mut bitmap = MutableBitmap::new_all_unset(3);
            for &index in indices {
                bitmap.set(index);
            }
            SelectivityVector::from_bitmap(bitmap.freeze())
        };
        let batch = RowVector::new(schema, vec![Arc::new(values)])
            .unwrap()
            .with_selection(mask(&[1, 2]));
        let expr = Expr::Try(Box::new(goose_ir::binary(
            lit(8i64),
            BinaryOp::IntDiv,
            col("n"),
        )));
        let result = eval_expr_with_active(&expr, &batch, Some(&mask(&[0, 1]))).unwrap();
        assert!(result.is_null(0));
        assert_eq!(result.get_scalar(1), ScalarValue::Int64(2));
        assert!(result.is_null(2));

        let full_batch = batch.clone().with_selection(SelectivityVector::all(3));
        let result = eval_expr(&expr, &full_batch).unwrap();
        assert_eq!(result.get_scalar(0), ScalarValue::Int64(4));
        assert_eq!(result.get_scalar(1), ScalarValue::Int64(2));
        assert!(result.is_null(2));

        let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
        for batch in [&batch, &full_batch] {
            let error = eval_expr(&expr, batch).unwrap_err();
            assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        }
    }
}
