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

//! Two-phase expression type-checker: `UntypedExpr -> type_check -> Expr`.
//!
//! Responsibilities:
//! 1. Resolve column types from `schema` and stamp every typed [`Expr`] node so [`Expr::get_type`]
//!    is O(1) and infallible.
//! 2. Validate function/operator arity & types against [`FuncRegistry`].
//! 3. Materialize explicit [`Expr::Cast`] nodes across all constructs (`BinaryExpr` including
//!    `Decimal`, `Between`, `InList`, `Case`, `Coalesce`, `NullIf`, `ScalarFunction`, `Aggregate`,
//!    `WindowFunction`).
//! 4. Preserve lossless literal narrowing (e.g. `Int32 col = 1_i64` -> `1_i32`, `Date32 col =
//!    '1998-01-01'` -> `Date32(...)`) so Parquet pushdown & zone-map pruning stay intact.

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::UnaryOp;
use goose_ir::UntypedExpr;
use goose_ir::WindowExpr;
use stacksafe::stacksafe;

use crate::common_type::common_type;
use crate::common_type::TypeInput;
use crate::error::FunctionError;
use crate::registry::FuncRegistry;

#[derive(Clone, Copy)]
struct InputSite {
    span: Option<goose_ir::SourceSpan>,
    literal: bool,
}

impl InputSite {
    fn of(expr: &UntypedExpr) -> Self {
        match expr {
            UntypedExpr::Located { span, expr } => Self {
                span: Some(*span),
                literal: matches!(expr.as_ref(), UntypedExpr::Literal(_)),
            },
            _ => Self {
                span: None,
                literal: matches!(expr, UntypedExpr::Literal(_)),
            },
        }
    }

    fn input(self, expr: &Expr) -> TypeInput<'_> {
        TypeInput::expression(expr, self.span, self.literal)
    }
}

fn check_cast_node(
    inner_expr: UntypedExpr,
    data_type: &mut DataType,
    schema: &Schema,
    try_cast: bool,
) -> exn::Result<Expr, FunctionError> {
    let dt = std::mem::replace(data_type, DataType::Null);
    if let DataType::Decimal(p, s) = dt {
        goose_ir::decimal::decimal_type(p.into(), s.into()).map_err(FunctionError::from_ir)?;
    }
    let inner = type_check(inner_expr, schema)?;
    if inner.get_type() == dt {
        return Ok(inner);
    }
    let inner = Box::new(inner);
    Ok(if try_cast {
        Expr::TryCast {
            expr: inner,
            data_type: dt,
        }
    } else {
        Expr::Cast {
            expr: inner,
            data_type: dt,
        }
    })
}

/// Checks that TRY cannot enclose operations evaluated outside the scalar kernel.
pub fn validate_try_operand(expr: &UntypedExpr) -> exn::Result<(), FunctionError> {
    if expr.any_expr(&mut |node| {
        matches!(
            node,
            UntypedExpr::Aggregate { .. }
                | UntypedExpr::WindowFunction(_)
                | UntypedExpr::Grouping(_)
                | UntypedExpr::ScalarFunction {
                    func: ScalarFunc::Unnest,
                    ..
                }
                | UntypedExpr::ScalarSubquery(_)
                | UntypedExpr::InSubquery { .. }
                | UntypedExpr::Exists { .. }
                | UntypedExpr::Wildcard { .. }
        )
    }) {
        exn::bail!(FunctionError::invalid_sql(
            "TRY requires a scalar expression"
        ));
    }
    Ok(())
}

/// Type-checks a phase-1 [`UntypedExpr`] against `schema`, returning a fully-typed [`Expr`]
/// with explicit [`Expr::Cast`] nodes and O(1) infallible [`Expr::get_type`].
#[stacksafe]
pub fn type_check(mut expr: UntypedExpr, schema: &Schema) -> exn::Result<Expr, FunctionError> {
    let reg = FuncRegistry::get();
    match &mut expr {
        UntypedExpr::Located { expr, span } => type_check(expr.take(), schema).map_err(|err| {
            if err.span.is_some() {
                return err;
            }
            let mut diagnostic = (*err).clone();
            diagnostic.span = Some(*span);
            err.raise(diagnostic)
        }),
        UntypedExpr::Grouping(args) => {
            let mut typed = Vec::with_capacity(args.len());
            for a in std::mem::take(args) {
                typed.push(type_check(a, schema)?);
            }
            Ok(Expr::Grouping(typed))
        }
        UntypedExpr::WindowFunction(w) => {
            let mut args = Vec::with_capacity(w.args.len());
            for a in std::mem::take(&mut w.args) {
                args.push(type_check(a, schema)?);
            }
            if w.func == goose_ir::WindowFunc::Avg {
                widen_integer_average(&mut args);
            }
            let mut partition_by = Vec::with_capacity(w.partition_by.len());
            for p in std::mem::take(&mut w.partition_by) {
                partition_by.push(type_check(p, schema)?);
            }
            let mut order_by = Vec::with_capacity(w.order_by.len());
            for s in std::mem::take(&mut w.order_by) {
                order_by.push(SortExpr::new(
                    type_check(s.expr, schema)?,
                    s.asc,
                    s.nulls_first,
                ));
            }
            if let Some(frame) = w.frame {
                frame.validate().map_err(FunctionError::from_ir)?;
            }
            if w.func.is_offset() {
                if let Some(offset) = args.get_mut(1) {
                    *offset = coerce_to(offset.clone(), &DataType::Int64);
                    if matches!(reg.eval_constant_expr(offset), Some(ScalarValue::Int64(n)) if n < 0)
                    {
                        exn::bail!(FunctionError::invalid_sql(
                            "Window offset must be non-negative"
                        ));
                    }
                }
                if args.len() == 3 {
                    let dt = common_super_type(
                        [args[0].get_type(), args[2].get_type()],
                        "window value and default",
                    )?;
                    args[0] = coerce_to(args[0].clone(), &dt);
                    args[2] = coerce_to(args[2].clone(), &dt);
                }
            }
            let filter = w
                .filter
                .take()
                .map(|expr| {
                    if w.func.aggregate().is_none() {
                        exn::bail!(FunctionError::invalid_sql(
                            "FILTER is only supported on aggregate window functions"
                        ));
                    }
                    check_aggregate_filter(*expr, schema)
                })
                .transpose()?;
            let arg_types: Vec<DataType> = args.iter().map(Expr::get_type).collect();
            let desc = reg.window(w.func).ok_or_else(|| {
                FunctionError::invalid_sql(format!("Unsupported window function {:?}", w.func))
            })?;
            let data_type = desc.resolve_return_type(&arg_types)?;
            Ok(Expr::WindowFunction(Box::new(WindowExpr {
                func: w.func,
                args,
                partition_by,
                order_by,
                frame: w.frame,
                filter,
                output_name: std::mem::take(&mut w.output_name),
                data_type,
            })))
        }
        UntypedExpr::OuterColumn {
            id,
            qualifier,
            name,
            data_type,
            nullable,
            depth,
        } => Ok(Expr::OuterColumn {
            id: *id,
            qualifier: qualifier.take(),
            name: std::mem::take(name),
            data_type: std::mem::replace(data_type, DataType::Null),
            nullable: *nullable,
            depth: *depth,
        }),
        UntypedExpr::ScalarSubquery(plan) => {
            if plan.schema().len() != 1 {
                exn::bail!(FunctionError::invalid_sql(
                    "Scalar subquery requires one column"
                ));
            }
            Ok(Expr::ScalarSubquery(Box::new(plan.take())))
        }
        UntypedExpr::Exists { subquery, negated } => Ok(Expr::Exists {
            subquery: Box::new(subquery.take()),
            negated: *negated,
        }),
        UntypedExpr::InSubquery {
            comparison,
            expr,
            subquery,
            negated,
        } => {
            let site = InputSite::of(expr);
            let typed_expr = type_check(expr.take(), schema)?;
            let right = subquery.schema();
            if right.len() != 1 {
                exn::bail!(FunctionError::invalid_sql(
                    "Subquery requires exactly one output column"
                ));
            }
            let Expr::BinaryExpr {
                left: probe,
                right: value,
                ..
            } = &mut check_binary(
                typed_expr,
                *comparison,
                goose_ir::col_ref(right.field(0)),
                [
                    site,
                    InputSite {
                        span: None,
                        literal: false,
                    },
                ],
            )?
            else {
                unreachable!("comparison produces a binary expression")
            };
            let field = right.field(0);
            let mut plan = subquery.take();
            if value.get_type() != field.data_type {
                let name = field.name.clone();
                let output = goose_ir::Field::new(&name, value.get_type(), field.nullable)
                    .with_id(goose_ir::next_column_id());
                plan = goose_ir::LogicalPlan::Project {
                    input: Box::new(plan),
                    exprs: vec![value.take().alias(name)],
                    schema: Schema::new(vec![output]),
                };
            }
            Ok(Expr::InSubquery {
                comparison: *comparison,
                expr: Box::new(probe.take()),
                subquery: Box::new(plan),
                negated: *negated,
            })
        }
        UntypedExpr::Column {
            id,
            qualifier,
            name,
        } => {
            let idx = schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .ok_or_else(|| {
                    let full = match qualifier {
                        Some(q) => format!("{q}.{name}"),
                        None => name.clone(),
                    };
                    FunctionError::column_not_found(format!(
                        "Column '{full}' not found in schema: [{}]",
                        schema
                            .fields
                            .iter()
                            .map(|f| f.name.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ))
                })?;
            let field = schema.field(idx);
            let resolved_id = if id.is_bound() {
                *id
            } else {
                field.column_id()
            };
            Ok(Expr::Column {
                id: resolved_id,
                qualifier: qualifier.take(),
                name: std::mem::take(name),
                data_type: field.data_type.clone(),
            })
        }
        UntypedExpr::Literal(v) => Ok(Expr::Literal(std::mem::replace(
            v,
            ScalarValue::Null(DataType::Null),
        ))),
        UntypedExpr::BinaryExpr { left, op, right } => {
            let sites = [InputSite::of(left), InputSite::of(right)];
            let l = type_check(left.take(), schema)?;
            let r = type_check(right.take(), schema)?;
            check_binary(l, *op, r, sites)
        }
        UntypedExpr::UnaryExpr { op, expr } => {
            let inner = type_check(expr.take(), schema)?;
            let dt = match *op {
                UnaryOp::Not => {
                    let t = inner.get_type();
                    if t != DataType::Boolean && t != DataType::Null {
                        exn::bail!(FunctionError::type_mismatch(format!(
                            "NOT expects Boolean, got {t}"
                        )));
                    }
                    DataType::Boolean
                }
                UnaryOp::BitNot => {
                    let t = inner.get_type();
                    if t != DataType::Null && !t.is_integer() {
                        exn::bail!(FunctionError::type_mismatch(
                            "Bitwise NOT requires an integer"
                        ));
                    }
                    t
                }
                UnaryOp::Neg => {
                    let t = inner.get_type();
                    if t != DataType::Null && (!t.is_numeric() || t.is_unsigned_integer()) {
                        exn::bail!(FunctionError::type_mismatch(format!(
                            "Negation not supported on {t}"
                        )));
                    }
                    t
                }
            };
            Ok(Expr::UnaryExpr {
                op: *op,
                expr: Box::new(inner),
                data_type: dt,
            })
        }
        UntypedExpr::Cast { expr, data_type } => {
            check_cast_node(expr.take(), data_type, schema, false)
        }
        UntypedExpr::TryCast { expr, data_type } => {
            check_cast_node(expr.take(), data_type, schema, true)
        }
        UntypedExpr::Try(expr) => {
            validate_try_operand(expr)?;
            Ok(Expr::Try(Box::new(type_check(expr.take(), schema)?)))
        }
        UntypedExpr::Alias { expr, name } => {
            let inner = type_check(expr.take(), schema)?;
            Ok(Expr::Alias {
                expr: Box::new(inner),
                name: std::mem::take(name),
            })
        }
        UntypedExpr::Aggregate {
            order_by,
            func,
            args,
            distinct,
            filter,
        } => {
            let mut typed = Vec::with_capacity(args.len());
            for a in std::mem::take(args) {
                typed.push(type_check(a, schema)?);
            }
            if *distinct && func.is_extended() && *func != goose_ir::AggFunc::StddevSampCentered {
                exn::bail!(FunctionError::invalid_sql(format!(
                    "DISTINCT is not supported for {func}"
                )));
            }
            if *func == goose_ir::AggFunc::Avg {
                widen_u64_average(&mut typed);
            }
            if *func == goose_ir::AggFunc::StringAgg {
                typed = typed
                    .into_iter()
                    .map(|arg| coerce_to(arg, &DataType::Utf8))
                    .collect();
            }
            if matches!(
                func,
                goose_ir::AggFunc::PercentileCont | goose_ir::AggFunc::PercentileDisc
            ) && typed.len() == 2
            {
                let ty = typed[1].get_type();
                if !ty.is_numeric() && ty != DataType::Null {
                    exn::bail!(FunctionError::invalid_sql(
                        "The quantile must be a numeric constant"
                    ));
                }
                let quantile = coerce_to(typed[1].clone(), &DataType::Float64);
                typed[1] = Expr::Literal(match reg.eval_constant_expr(&quantile) {
                    Some(ScalarValue::Null(_)) => ScalarValue::Null(DataType::Float64),
                    Some(ScalarValue::Float64(q)) if (0.0..=1.0).contains(&q) => {
                        ScalarValue::Float64(q)
                    }
                    Some(ScalarValue::Float64(_)) => exn::bail!(FunctionError::invalid_sql(
                        "The quantile must be between zero and one"
                    )),
                    _ => exn::bail!(FunctionError::invalid_sql(
                        "The quantile must be a numeric constant"
                    )),
                });
            }
            if *func == goose_ir::AggFunc::ApproxCountDistinct && typed.len() == 2 {
                if !typed[1].get_type().is_numeric() {
                    exn::bail!(FunctionError::invalid_sql(
                        "Approximate distinct error must be a numeric constant"
                    ));
                }
                let error = coerce_to(typed[1].clone(), &DataType::Float64);
                let Some(ScalarValue::Float64(error)) = reg.eval_constant_expr(&error) else {
                    exn::bail!(FunctionError::invalid_sql(
                        "Approximate distinct error must be a numeric constant"
                    ));
                };
                if crate::aggr::approx_distinct_precision(error).is_none() {
                    exn::bail!(FunctionError::invalid_sql(
                        "Approximate distinct error must be between 0.0040625 and 0.26"
                    ));
                }
                typed[1] = Expr::Literal(ScalarValue::Float64(error));
            }
            let filter = filter
                .take()
                .map(|expr| check_aggregate_filter(*expr, schema))
                .transpose()?;
            let arg_types: Vec<DataType> = typed.iter().map(Expr::get_type).collect();
            let desc = reg.aggregate(*func).ok_or_else(|| {
                FunctionError::invalid_sql(format!("Unsupported aggregate function {func}"))
            })?;
            let data_type = desc.resolve_return_type(&arg_types)?;
            if !order_by.is_empty() && (*distinct || !func.accepts_order_by()) {
                exn::bail!(FunctionError::invalid_sql(
                    "ORDER BY requires a non-distinct collection aggregate"
                ));
            }
            let order_by = std::mem::take(order_by)
                .into_iter()
                .map(|s| {
                    let expr = type_check(s.expr, schema)?;
                    if expr.contains_aggregate()
                        || expr.contains_window()
                        || expr.contains_grouping()
                    {
                        exn::bail!(FunctionError::invalid_sql(
                            "Aggregate ORDER BY cannot contain aggregates or windows"
                        ));
                    }
                    Ok(SortExpr::new(expr, s.asc, s.nulls_first))
                })
                .collect::<exn::Result<Vec<_>, FunctionError>>()?;
            if !func.valid_ordered_set(&typed, &order_by) {
                exn::bail!(FunctionError::invalid_sql(format!(
                    "{func} requires a single WITHIN GROUP order key"
                )));
            }
            let func = if *func == goose_ir::AggFunc::StddevSamp
                && arg_types
                    .first()
                    .is_some_and(|ty| ty.is_integer() || matches!(ty, DataType::Decimal(_, _)))
            {
                goose_ir::AggFunc::StddevSampCentered
            } else {
                *func
            };
            Ok(Expr::Aggregate {
                func,
                args: typed,
                order_by,
                distinct: *distinct,
                filter,
                data_type,
            })
        }
        UntypedExpr::ScalarFunction { func, args } => {
            let sites = if reg
                .scalar(*func)
                .is_some_and(|entry| entry.needs_argument_spans())
            {
                args.iter().map(InputSite::of).collect()
            } else {
                Vec::new()
            };
            let mut typed = Vec::with_capacity(args.len());
            for a in std::mem::take(args) {
                typed.push(type_check(a, schema)?);
            }
            check_scalar_function(*func, typed, &sites)
        }
        UntypedExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            let comparison_sites = operand.as_deref().map(|op| {
                std::iter::once(InputSite::of(op))
                    .chain(when_then.iter().map(|(w, _)| InputSite::of(w)))
                    .collect::<Vec<_>>()
            });
            let sites = when_then
                .iter()
                .map(|(_, t)| InputSite::of(t))
                .chain(else_expr.as_deref().map(InputSite::of))
                .collect::<Vec<_>>();
            let op = match operand.take() {
                Some(mut o) => Some(type_check(o.take(), schema)?),
                None => None,
            };
            let mut wt = Vec::with_capacity(when_then.len());
            for (w, t) in std::mem::take(when_then) {
                wt.push((type_check(w, schema)?, type_check(t, schema)?));
            }
            let el = match else_expr.take() {
                Some(mut e) => Some(type_check(e.take(), schema)?),
                None => None,
            };
            check_case(op, wt, el, comparison_sites.as_deref(), &sites)
        }
        UntypedExpr::IsNull(inner) => Ok(Expr::IsNull(Box::new(type_check(inner.take(), schema)?))),
        UntypedExpr::IsNotNull(inner) => {
            Ok(Expr::IsNotNull(Box::new(type_check(inner.take(), schema)?)))
        }
        UntypedExpr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let v = type_check(expr.take(), schema)?;
            let lo = type_check(low.take(), schema)?;
            let hi = type_check(high.take(), schema)?;
            check_between(v, *negated, lo, hi)
        }
        UntypedExpr::InList {
            expr,
            list,
            negated,
        } => {
            let sites = std::iter::once(InputSite::of(expr))
                .chain(list.iter().map(InputSite::of))
                .collect::<Vec<_>>();
            let lhs = type_check(expr.take(), schema)?;
            let mut items = Vec::with_capacity(list.len());
            for item in std::mem::take(list) {
                items.push(type_check(item, schema)?);
            }
            check_in_list(lhs, items, *negated, &sites)
        }
        UntypedExpr::Wildcard { qualifier } => Ok(Expr::Wildcard {
            qualifier: qualifier.take(),
        }),
    }
}

/// Convenience helper for DataFrame/builder callers that already hold an [`Expr`] tree:
/// converts to [`UntypedExpr`] and runs full [`type_check`].
pub fn type_check_expr(expr: Expr, schema: &Schema) -> exn::Result<Expr, FunctionError> {
    type_check(UntypedExpr::from(expr), schema)
}

/// Attempts lossless literal narrowing so `col = lit` predicates avoid wrapping the column
/// in a `Cast` and stay eligible for Parquet pushdown and zone-map pruning.
fn try_coerce_literal(expr: &Expr, target: &DataType) -> Option<Expr> {
    let Expr::Literal(sv) = expr else {
        return None;
    };
    crate::common_type::coerce_literal(sv, target).map(Expr::Literal)
}

/// Inserts an explicit [`Expr::Cast`] (or narrows a literal losslessly) when `expr`'s type
/// differs from `target`.
pub fn coerce_to(expr: Expr, target: &DataType) -> Expr {
    let from = expr.get_type();
    if &from == target || *target == DataType::Null {
        return expr;
    }
    if from == DataType::Null {
        return match expr {
            Expr::Literal(ScalarValue::Null(_)) => Expr::Literal(ScalarValue::Null(target.clone())),
            other => Expr::Cast {
                expr: Box::new(other),
                data_type: target.clone(),
            },
        };
    }
    if let Some(coerced_lit) = try_coerce_literal(&expr, target) {
        return coerced_lit;
    }
    Expr::Cast {
        expr: Box::new(expr),
        data_type: target.clone(),
    }
}

// The decimal accumulator sums exactly before the final division. Precision 20
// holds every signed and unsigned integer accepted by AVG.
fn widen_integer_average(args: &mut [Expr]) {
    if let [arg] = args {
        if arg.get_type().is_integer() {
            *arg = coerce_to(arg.clone(), &DataType::Decimal(20, 0));
        }
    }
}

// Signed integers (Int8..Int64) and UInt8..UInt32 sum into i128 without overflow
// for up to u64::MAX rows, so only UInt64 needs Decimal(20, 0) widening in HashAgg.
fn widen_u64_average(args: &mut [Expr]) {
    if let [arg] = args {
        if arg.get_type() == DataType::UInt64 {
            *arg = coerce_to(arg.clone(), &DataType::Decimal(20, 0));
        }
    }
}

fn check_aggregate_filter(
    expr: UntypedExpr,
    schema: &Schema,
) -> exn::Result<Box<Expr>, FunctionError> {
    let expr = type_check(expr, schema)?;
    if !matches!(expr.get_type(), DataType::Boolean | DataType::Null)
        || expr.contains_aggregate()
        || expr.contains_window()
        || expr.contains_grouping()
    {
        exn::bail!(FunctionError::invalid_sql(
            "FILTER expects a Boolean predicate without aggregate, window, or GROUPING functions"
        ));
    }
    Ok(Box::new(coerce_to(expr, &DataType::Boolean)))
}

fn common_super_type(
    types: impl IntoIterator<Item = DataType>,
    context: &str,
) -> exn::Result<DataType, FunctionError> {
    common_super_type_at(types.into_iter().map(|ty| (ty, None)), context)
}

fn common_super_type_at(
    types: impl IntoIterator<Item = (DataType, Option<goose_ir::SourceSpan>)>,
    context: &str,
) -> exn::Result<DataType, FunctionError> {
    let mut out = DataType::Null;
    let mut previous: Option<(goose_ir::SourceSpan, DataType)> = None;
    for (t, span) in types {
        if t == DataType::Null {
            continue;
        }
        out = if out == DataType::Null {
            t.clone()
        } else {
            DataType::super_type(&out, &t).ok_or_else(|| {
                let mut error = FunctionError::type_mismatch(format!(
                    "Incompatible types in {context}: {out} and {t}"
                ));
                error.span = span;
                if let Some((site, ty)) = &previous {
                    error.related_span = Some(*site);
                    error.conflicting_types = Some(Box::new([t.clone(), ty.clone()]));
                }
                error.diagnostic = Some(goose_ir::TypeDiagnostic::NoCommonType);
                error
            })?
        };
        previous = span.map(|site| (site, t));
    }
    Ok(out)
}

/// Returns `true` when mixed types should keep their native representation for exact comparison
/// rather than casting to a common supertype that loses precision (`Int64` + float) or overflows
/// (`Decimal` + integer).
fn preserves_exact_cmp(types: &[DataType]) -> bool {
    let has_i64 = types.contains(&DataType::Int64);
    let has_float = types.iter().any(DataType::is_float);
    let has_decimal = types.iter().any(|t| matches!(t, DataType::Decimal(..)));
    (has_i64 && has_float && !has_decimal) || (has_decimal && !has_float)
}

fn widen_float32_for_exact_cmp(expr: Expr) -> Expr {
    if expr.get_type() == DataType::Float32 {
        coerce_to(expr, &DataType::Float64)
    } else {
        expr
    }
}

fn check_binary(
    l: Expr,
    op: BinaryOp,
    r: Expr,
    sites: [InputSite; 2],
) -> exn::Result<Expr, FunctionError> {
    let lt = l.get_type();
    let rt = r.get_type();

    if op.is_logical() {
        if lt != DataType::Boolean && lt != DataType::Null {
            exn::bail!(FunctionError::type_mismatch(format!(
                "{op} expects Boolean, got {lt}"
            )));
        }
        if rt != DataType::Boolean && rt != DataType::Null {
            exn::bail!(FunctionError::type_mismatch(format!(
                "{op} expects Boolean, got {rt}"
            )));
        }
        return Ok(Expr::BinaryExpr {
            left: Box::new(coerce_to(l, &DataType::Boolean)),
            op,
            right: Box::new(coerce_to(r, &DataType::Boolean)),
            data_type: DataType::Boolean,
        });
    }

    if op.is_arithmetic() || op.is_bitwise() {
        // Date arithmetic rewrites (shared by SQL & DataFrame):
        // - DATE +/- INT -> DATEADD('day', +/-n, date)
        // - INT + DATE   -> DATEADD('day', n, date)
        // - DATE - DATE  -> CAST(l AS BIGINT) - CAST(r AS BIGINT)
        if matches!(op, BinaryOp::Add | BinaryOp::Sub) {
            if lt == DataType::Date32 && rt.is_integer() {
                let count_i64 = coerce_to(r, &DataType::Int64);
                let n = if op == BinaryOp::Sub {
                    Expr::UnaryExpr {
                        op: UnaryOp::Neg,
                        expr: Box::new(count_i64),
                        data_type: DataType::Int64,
                    }
                } else {
                    count_i64
                };
                return Ok(Expr::ScalarFunction {
                    func: ScalarFunc::DateAdd,
                    args: vec![Expr::Literal(ScalarValue::Utf8("day".into())), n, l],
                    data_type: DataType::Date32,
                });
            }
            if op == BinaryOp::Add && lt.is_integer() && rt == DataType::Date32 {
                let count_i64 = coerce_to(l, &DataType::Int64);
                return Ok(Expr::ScalarFunction {
                    func: ScalarFunc::DateAdd,
                    args: vec![Expr::Literal(ScalarValue::Utf8("day".into())), count_i64, r],
                    data_type: DataType::Date32,
                });
            }
            if lt == DataType::Date32 && rt == DataType::Date32 && op == BinaryOp::Sub {
                return Ok(Expr::BinaryExpr {
                    left: Box::new(coerce_to(l, &DataType::Int64)),
                    op: BinaryOp::Sub,
                    right: Box::new(coerce_to(r, &DataType::Int64)),
                    data_type: DataType::Int64,
                });
            }
        }
        if lt.is_numeric() && rt.is_numeric() && lt.is_float() != rt.is_float() {
            if matches!(
                op,
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div
            ) {
                // Approximate arithmetic uses DOUBLE even when the float operand is REAL.
                return Ok(Expr::BinaryExpr {
                    left: Box::new(coerce_to(l, &DataType::Float64)),
                    op,
                    right: Box::new(coerce_to(r, &DataType::Float64)),
                    data_type: DataType::Float64,
                });
            }
            let exact = usize::from(lt.is_float());
            let types = [lt, rt];
            let mut error = FunctionError::type_mismatch(format!(
                "Cannot implicitly convert {} to {} for {op}. Use an explicit CAST.",
                types[exact],
                types[1 - exact]
            ));
            error.diagnostic = Some(goose_ir::TypeDiagnostic::LossyCastRequired);
            error.span = sites[exact].span;
            error.related_span = sites[1 - exact].span;
            error.conflicting_types =
                Some(Box::new([types[exact].clone(), types[1 - exact].clone()]));
            exn::bail!(error);
        }
        if lt == DataType::Null || rt == DataType::Null {
            let non_null = if lt == DataType::Null { &rt } else { &lt };
            let valid = *non_null == DataType::Null
                || non_null.is_numeric()
                || (*non_null == DataType::Date32 && matches!(op, BinaryOp::Add | BinaryOp::Sub));
            if !valid {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "Cannot apply binary op {op:?} to {lt:?} and {rt:?}"
                )));
            }
        }
        let result_type = goose_ir::decimal::arithmetic_type(&lt, op, &rt).ok_or_else(|| {
            FunctionError::type_mismatch(format!(
                "Cannot apply binary op {op:?} to {lt:?} and {rt:?}"
            ))
        })?;
        // Keep the integer input types for division. The kernel distinguishes
        // integer zero from IEEE floating-point zero even when the output is DOUBLE.
        if lt == DataType::Null
            || rt == DataType::Null
            || (goose_ir::decimal::parts(&lt).is_some()
                && goose_ir::decimal::parts(&rt).is_some()
                && matches!(op, BinaryOp::Div | BinaryOp::IntDiv))
        {
            return Ok(Expr::BinaryExpr {
                left: Box::new(l),
                op,
                right: Box::new(r),
                data_type: result_type,
            });
        }
        // Decimal fixed-point arithmetic:
        // - A float mix produces Float64 -> explicitly cast both sides to Float64.
        // - Decimal op Int -> explicitly cast Int side to Decimal(10|19, 0) (preserving exact
        //   scale/precision derivation).
        if matches!(result_type, DataType::Decimal(..))
            || matches!(lt, DataType::Decimal(..))
            || matches!(rt, DataType::Decimal(..))
        {
            if result_type == DataType::Float64 {
                return Ok(Expr::BinaryExpr {
                    left: Box::new(coerce_to(l, &DataType::Float64)),
                    op,
                    right: Box::new(coerce_to(r, &DataType::Float64)),
                    data_type: DataType::Float64,
                });
            }
            let l_dec = if matches!(lt, DataType::Decimal(..)) {
                l
            } else if let Some((p, s)) = goose_ir::decimal::parts(&lt) {
                coerce_to(l, &DataType::Decimal(p, s))
            } else {
                l
            };
            let r_dec = if matches!(rt, DataType::Decimal(..)) {
                r
            } else if let Some((p, s)) = goose_ir::decimal::parts(&rt) {
                coerce_to(r, &DataType::Decimal(p, s))
            } else {
                r
            };
            return Ok(Expr::BinaryExpr {
                left: Box::new(l_dec),
                op,
                right: Box::new(r_dec),
                data_type: result_type,
            });
        }

        // Non-decimal arithmetic: cast operands to common result_type.
        let (lc, rc) = if lt == rt {
            (l, r)
        } else {
            (coerce_to(l, &result_type), coerce_to(r, &result_type))
        };
        return Ok(Expr::BinaryExpr {
            left: Box::new(lc),
            op,
            right: Box::new(rc),
            data_type: result_type,
        });
    }

    // Comparison operators (=, !=, <, <=, >, >=)
    if lt == rt || lt == DataType::Null || rt == DataType::Null {
        return Ok(Expr::BinaryExpr {
            left: Box::new(l),
            op,
            right: Box::new(r),
            data_type: DataType::Boolean,
        });
    }

    // Preserve exact Int64 vs Float64 comparison (f64 loses precision for |k| > 2^53).
    if matches!(
        (&lt, &rt),
        (
            DataType::Int64 | DataType::UInt64,
            DataType::Float64 | DataType::Float32
        ) | (
            DataType::Float64 | DataType::Float32,
            DataType::Int64 | DataType::UInt64
        )
    ) {
        let l = if lt == DataType::Float32 {
            coerce_to(l, &DataType::Float64)
        } else {
            l
        };
        let r = if rt == DataType::Float32 {
            coerce_to(r, &DataType::Float64)
        } else {
            r
        };
        return Ok(Expr::BinaryExpr {
            left: Box::new(l),
            op,
            right: Box::new(r),
            data_type: DataType::Boolean,
        });
    }

    // Prefer lossless literal narrowing to the column's exact type (keeps Parquet pruning &
    // SIMD comparison fast paths intact).
    if let Some(coerced_r) = try_coerce_literal(&r, &lt) {
        return Ok(Expr::BinaryExpr {
            left: Box::new(l),
            op,
            right: Box::new(coerced_r),
            data_type: DataType::Boolean,
        });
    }
    if let Some(coerced_l) = try_coerce_literal(&l, &rt) {
        return Ok(Expr::BinaryExpr {
            left: Box::new(coerced_l),
            op,
            right: Box::new(r),
            data_type: DataType::Boolean,
        });
    }

    // Decimal comparisons: if both are decimal or decimal + int, keep exact decimal comparison
    // unless mixed with float (where float64 cast is explicit), or cast non-matching column to
    // common super_type when neither is a literal.
    if matches!(lt, DataType::Decimal(..)) || matches!(rt, DataType::Decimal(..)) {
        if lt.is_float() || rt.is_float() {
            return Ok(Expr::BinaryExpr {
                left: Box::new(coerce_to(l, &DataType::Float64)),
                op,
                right: Box::new(coerce_to(r, &DataType::Float64)),
                data_type: DataType::Boolean,
            });
        }
        // Comparing two Decimal/Int expressions: if casting to super_type would overflow precision
        // or wrap a Decimal column unnecessarily, only cast non-Decimal int to Decimal(10/19,0).
        if matches!(lt, DataType::Decimal(..)) && rt.is_integer() {
            if let Some((p, s)) = goose_ir::decimal::parts(&rt) {
                return Ok(Expr::BinaryExpr {
                    left: Box::new(l),
                    op,
                    right: Box::new(coerce_to(r, &DataType::Decimal(p, s))),
                    data_type: DataType::Boolean,
                });
            }
        }
        if matches!(rt, DataType::Decimal(..)) && lt.is_integer() {
            if let Some((p, s)) = goose_ir::decimal::parts(&lt) {
                return Ok(Expr::BinaryExpr {
                    left: Box::new(coerce_to(l, &DataType::Decimal(p, s))),
                    op,
                    right: Box::new(r),
                    data_type: DataType::Boolean,
                });
            }
        }
        return Ok(Expr::BinaryExpr {
            left: Box::new(l),
            op,
            right: Box::new(r),
            data_type: DataType::Boolean,
        });
    }

    let common = DataType::super_type(&lt, &rt).ok_or_else(|| {
        FunctionError::type_mismatch(format!("Cannot compare {lt} and {rt} with {op}"))
    })?;
    Ok(Expr::BinaryExpr {
        left: Box::new(coerce_to(l, &common)),
        op,
        right: Box::new(coerce_to(r, &common)),
        data_type: DataType::Boolean,
    })
}

fn check_between(
    expr: Expr,
    negated: bool,
    low: Expr,
    high: Expr,
) -> exn::Result<Expr, FunctionError> {
    let et = expr.get_type();
    let lt = low.get_type();
    let ht = high.get_type();

    // Fast path: narrow both bounds losslessly to the column's exact type.
    if et != DataType::Null {
        let lo_fit = if lt == et || lt == DataType::Null {
            Some(low.clone())
        } else {
            try_coerce_literal(&low, &et)
        };
        let hi_fit = if ht == et || ht == DataType::Null {
            Some(high.clone())
        } else {
            try_coerce_literal(&high, &et)
        };
        if let (Some(lo), Some(hi)) = (lo_fit, hi_fit) {
            return Ok(Expr::Between {
                expr: Box::new(expr),
                negated,
                low: Box::new(lo),
                high: Box::new(hi),
            });
        }
    }

    let all_types = [et.clone(), lt.clone(), ht.clone()];
    let common = common_super_type(all_types.iter().cloned(), "BETWEEN")?;
    if preserves_exact_cmp(&all_types) {
        return Ok(Expr::Between {
            expr: Box::new(widen_float32_for_exact_cmp(expr)),
            negated,
            low: Box::new(widen_float32_for_exact_cmp(low)),
            high: Box::new(widen_float32_for_exact_cmp(high)),
        });
    }
    Ok(Expr::Between {
        expr: Box::new(coerce_to(expr, &common)),
        negated,
        low: Box::new(coerce_to(low, &common)),
        high: Box::new(coerce_to(high, &common)),
    })
}

fn check_in_list(
    lhs: Expr,
    list: Vec<Expr>,
    negated: bool,
    sites: &[InputSite],
) -> exn::Result<Expr, FunctionError> {
    let inputs = sites
        .iter()
        .zip(std::iter::once(&lhs).chain(&list))
        .map(|(site, e)| site.input(e))
        .collect::<Vec<_>>();
    let common = common_type(&inputs, "IN")?;
    let lhs = coerce_to(lhs, &common);
    let list = list.into_iter().map(|e| coerce_to(e, &common)).collect();
    Ok(Expr::InList {
        expr: Box::new(lhs),
        list,
        negated,
    })
}

fn check_case(
    mut operand: Option<Expr>,
    mut when_then: Vec<(Expr, Expr)>,
    mut else_expr: Option<Expr>,
    comparison_sites: Option<&[InputSite]>,
    result_sites: &[InputSite],
) -> exn::Result<Expr, FunctionError> {
    if let (Some(op), Some(sites)) = (operand.take(), comparison_sites) {
        let inputs = sites
            .iter()
            .zip(std::iter::once(&op).chain(when_then.iter().map(|(w, _)| w)))
            .map(|(site, expr)| site.input(expr))
            .collect::<Vec<_>>();
        let target = common_type(&inputs, "CASE operand and WHEN values")?;
        operand = Some(coerce_to(op, &target));
        for (w, _) in &mut when_then {
            coerce_in_place(w, &target);
        }
    } else {
        for (c, _) in &when_then {
            let ct = c.get_type();
            if ct != DataType::Boolean && ct != DataType::Null {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "CASE WHEN condition expects Boolean, got {ct}"
                )));
            }
        }
    }

    let results = when_then.iter().map(|(_, t)| t).chain(else_expr.iter());
    let inputs = result_sites
        .iter()
        .zip(results)
        .map(|(site, e)| site.input(e))
        .collect::<Vec<_>>();
    let res_common = common_type(&inputs, "CASE")?;
    when_then = when_then
        .into_iter()
        .map(|(c, t)| (c, coerce_to(t, &res_common)))
        .collect();
    else_expr = else_expr.map(|el| coerce_to(el, &res_common));

    Ok(Expr::Case {
        operand: operand.map(Box::new),
        when_then,
        else_expr: else_expr.map(Box::new),
        data_type: res_common,
    })
}

fn coerce_in_place(slot: &mut Expr, target: &DataType) {
    let from = slot.get_type();
    if &from != target && *target != DataType::Null {
        let expr = slot.take();
        *slot = coerce_to(expr, target);
    }
}

fn coerce_temporal(arg: Expr) -> Expr {
    if matches!(
        arg.get_type(),
        DataType::Date32 | DataType::TimestampMicros | DataType::Null
    ) {
        arg
    } else if let Expr::Literal(ScalarValue::Utf8(text)) = &arg {
        if let Ok(days) = goose_ir::parse_date32(text) {
            Expr::Literal(ScalarValue::Date32(days))
        } else if let Some(micros) = crate::temporal::parse_timestamp_literal(text) {
            Expr::Literal(ScalarValue::TimestampMicros(micros))
        } else {
            coerce_to(arg, &DataType::Date32)
        }
    } else {
        coerce_to(arg, &DataType::Date32)
    }
}

fn coerce_temporal_in_place(slot: &mut Expr) {
    if !matches!(
        slot.get_type(),
        DataType::Date32 | DataType::TimestampMicros | DataType::Null
    ) {
        let expr = slot.take();
        *slot = coerce_temporal(expr);
    }
}

fn check_scalar_function(
    func: ScalarFunc,
    mut args: Vec<Expr>,
    sites: &[InputSite],
) -> exn::Result<Expr, FunctionError> {
    let reg = FuncRegistry::get();
    let entry = reg.scalar(func).ok_or_else(|| {
        FunctionError::invalid_sql(format!("Unsupported scalar function: {func}"))
    })?;
    if args.len() < entry.sig.min_args || entry.sig.max_args.is_some_and(|m| args.len() > m) {
        exn::bail!(FunctionError::invalid_sql(format!(
            "Function {} received {} arguments",
            entry.sig.name,
            args.len()
        )));
    }

    use crate::registry::ArgumentType;
    use crate::registry::ScalarArguments;
    match entry.arguments {
        ScalarArguments::Coerce(types) => {
            for (i, arg) in args.iter_mut().enumerate() {
                let kind = types[i.min(types.len() - 1)];
                let target = match kind {
                    ArgumentType::Temporal => {
                        coerce_temporal_in_place(arg);
                        continue;
                    }
                    ArgumentType::Text => DataType::Utf8,
                    ArgumentType::BigInt => DataType::Int64,
                    ArgumentType::Double => DataType::Float64,
                    _ if arg.get_type() == DataType::Null => continue,
                    ArgumentType::TextUnlessBinary if arg.get_type() == DataType::Binary => {
                        continue
                    }
                    ArgumentType::TextUnlessBinary | ArgumentType::NullableText => DataType::Utf8,
                    ArgumentType::NullableBigInt => DataType::Int64,
                    ArgumentType::NullableDate => DataType::Date32,
                    ArgumentType::NullableVariant => DataType::Variant,
                };
                coerce_in_place(arg, &target);
            }
        }
        ScalarArguments::Any => {}
        ScalarArguments::StringConcat => {
            for (index, arg) in args.iter().enumerate() {
                let ty = arg.get_type();
                if matches!(ty, DataType::Utf8 | DataType::Null) {
                    continue;
                }
                let other = 1 - index;
                let (id, help) = if ty == DataType::Variant {
                    (
                        goose_ir::TypeDiagnostic::VariantExtractionRequired,
                        "Extract the string with ->> or use an explicit CAST to VARCHAR",
                    )
                } else {
                    (
                        goose_ir::TypeDiagnostic::ExplicitCastRequired,
                        "Use an explicit CAST to VARCHAR",
                    )
                };
                let mut error = FunctionError::type_mismatch(format!(
                    "String concatenation (||) requires VARCHAR, got {ty}. {help}."
                ));
                error.diagnostic = Some(id);
                error.span = sites[index].span;
                error.related_span = sites[other].span;
                error.conflicting_types = Some(Box::new([ty, args[other].get_type()]));
                exn::bail!(error);
            }
            for arg in &mut args {
                coerce_in_place(arg, &DataType::Utf8);
            }
        }
        ScalarArguments::Overloads {
            signatures,
            null_defaults,
        } => {
            let types: Vec<_> = args.iter().map(Expr::get_type).collect();
            let signature =
                crate::overload::resolve(entry.sig.name, &types, signatures, null_defaults)
                    .map_err(|mut error| {
                        let index = if error.diagnostic
                            == Some(goose_ir::TypeDiagnostic::NoMatchingSignature)
                        {
                            types.iter().enumerate().position(|(i, arg)| {
                                *arg != DataType::Null
                                    && !signatures.iter().any(|params| {
                                        params.get(i).is_some_and(|p| arg.widens_to(p))
                                    })
                            })
                        } else {
                            types.iter().position(|arg| *arg == DataType::Null)
                        };
                        error.span = index.and_then(|i| sites.get(i)?.span);
                        error
                    })?;
            for (arg, target) in args.iter_mut().zip(signature) {
                coerce_in_place(arg, target);
            }
        }
        ScalarArguments::Numeric | ScalarArguments::Round => {
            let dt = args[0].get_type();
            if dt != DataType::Null && !dt.is_numeric() {
                let message = match func {
                    ScalarFunc::Abs => format!("ABS not supported on {dt}"),
                    ScalarFunc::Round => format!("ROUND expects a numeric argument, got {dt}"),
                    _ => format!("{func} expects a numeric argument"),
                };
                exn::bail!(FunctionError::type_mismatch(message));
            }
            if func == ScalarFunc::Round
                && args.get(1).is_some_and(|e| e.get_type() != DataType::Null)
            {
                coerce_in_place(&mut args[1], &DataType::Int64);
            }
        }
        ScalarArguments::Common => {
            let inputs = sites
                .iter()
                .zip(&args)
                .map(|(site, e)| site.input(e))
                .collect::<Vec<_>>();
            let dt = common_type(&inputs, entry.sig.name)?;
            args = args.into_iter().map(|a| coerce_to(a, &dt)).collect();
        }
        ScalarArguments::NullIf => {
            let t0 = args[0].get_type();
            let t1 = args[1].get_type();
            if t0 != DataType::Null && t1 != DataType::Null && t0 != t1 {
                let common = common_super_type([t0.clone(), t1.clone()], "NULLIF")?;
                // Preserve exact Int64/Float or Decimal/Int comparisons.
                if common == t0 && !preserves_exact_cmp(&[t0.clone(), t1]) {
                    coerce_in_place(&mut args[1], &t0);
                }
            }
        }
        ScalarArguments::JsonScalar => {
            if !matches!(
                args[0].get_type(),
                DataType::Utf8 | DataType::Variant | DataType::Null
            ) || !matches!(args[1].get_type(), DataType::Utf8 | DataType::Null)
            {
                exn::bail!(FunctionError::type_mismatch(
                    "JSON_EXTRACT_SCALAR expects JSON text or Variant and a UTF-8 path"
                ));
            }
        }
        ScalarArguments::Series => {
            for arg in &mut args {
                let ty = arg.get_type();
                if !ty.is_integer() && ty != DataType::Null {
                    exn::bail!(FunctionError::type_mismatch(
                        "GENERATE_SERIES expects integer arguments"
                    ));
                }
                coerce_in_place(arg, &DataType::Int64);
            }
        }
        ScalarArguments::Array => {
            if !matches!(args[0].get_type(), DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(
                    "UNNEST expects a VARIANT array"
                ));
            }
        }
        ScalarArguments::ParseJson => {
            if !matches!(args[0].get_type(), DataType::Variant | DataType::Null) {
                coerce_in_place(&mut args[0], &DataType::Utf8);
            }
        }
        ScalarArguments::Priority => {
            if args.iter().any(|a| a.get_type() != DataType::Int64) {
                exn::bail!(FunctionError::type_mismatch(
                    "Sampling priority requires integer arguments"
                ));
            }
        }
        ScalarArguments::Subscript => {
            if !matches!(
                args[0].get_type(),
                DataType::Variant | DataType::Utf8 | DataType::Null
            ) {
                exn::bail!(FunctionError::type_mismatch(
                    "Subscript requires a Variant or JSON text"
                ));
            }
            if func == ScalarFunc::ArrayElement && args[1].get_type() == DataType::Utf8 {
                return Ok(goose_ir::scalar_fn(ScalarFunc::VariantGetField, args));
            }
            for a in &args[1..] {
                let ty = a.get_type();
                if !ty.is_integer() && ty != DataType::Null {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "Array subscript requires an integer, got {ty}"
                    )));
                }
            }
        }
        ScalarArguments::Map => {
            if args
                .iter()
                .any(|arg| !matches!(arg.get_type(), DataType::Variant | DataType::Null))
            {
                exn::bail!(FunctionError::type_mismatch(
                    "MAP requires key and value arrays"
                ));
            }
        }
    }
    Ok(goose_ir::scalar_fn(func, args))
}

#[cfg(test)]
mod tests {
    use goose_ir::AggFunc;
    use goose_ir::ColumnId;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::TypeDiagnostic;
    use goose_ir::UntypedSortExpr;
    use goose_ir::UntypedWindowExpr;
    use goose_ir::WindowFunc;

    use super::*;

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("i8", DataType::Int8, true),
            Field::new("i32", DataType::Int32, true),
            Field::new("i64", DataType::Int64, true),
            Field::new("u64", DataType::UInt64, true),
            Field::new("f32", DataType::Float32, true),
            Field::new("f64", DataType::Float64, true),
            Field::new("dec", DataType::Decimal(10, 2), true),
            Field::new("s", DataType::Utf8, true),
            Field::new("b", DataType::Boolean, true),
            Field::new("d", DataType::Date32, true),
            Field::new("bin", DataType::Binary, true),
        ])
    }

    fn col(name: &str) -> UntypedExpr {
        UntypedExpr::Column {
            id: ColumnId::UNBOUND,
            qualifier: None,
            name: name.into(),
        }
    }

    fn lit(value: ScalarValue) -> UntypedExpr {
        UntypedExpr::Literal(value)
    }

    fn null() -> UntypedExpr {
        lit(ScalarValue::Null(DataType::Null))
    }

    fn binary(left: UntypedExpr, op: BinaryOp, right: UntypedExpr) -> UntypedExpr {
        UntypedExpr::BinaryExpr {
            left: Box::new(left),
            op,
            right: Box::new(right),
        }
    }

    fn unary(op: UnaryOp, expr: UntypedExpr) -> UntypedExpr {
        UntypedExpr::UnaryExpr {
            op,
            expr: Box::new(expr),
        }
    }

    fn aggregate(func: AggFunc, args: Vec<UntypedExpr>) -> UntypedExpr {
        UntypedExpr::Aggregate {
            func,
            args,
            order_by: Vec::new(),
            distinct: false,
            filter: None,
        }
    }

    fn window(func: WindowFunc, args: Vec<UntypedExpr>) -> UntypedExpr {
        UntypedExpr::WindowFunction(Box::new(UntypedWindowExpr {
            func,
            args,
            partition_by: Vec::new(),
            order_by: Vec::new(),
            frame: None,
            filter: None,
            output_name: "w".into(),
        }))
    }

    fn check(expr: UntypedExpr) -> Result<Expr, ErrorCode> {
        type_check(expr, &schema()).map_err(|err| err.code)
    }

    fn result_type(expr: UntypedExpr) -> Result<DataType, ErrorCode> {
        check(expr).map(|expr| expr.get_type())
    }

    fn is_column(expr: &Expr, expected: &str) -> bool {
        matches!(expr, Expr::Column { name, .. } if name == expected)
    }

    fn is_cast_to(expr: &Expr, target: &DataType) -> bool {
        matches!(expr, Expr::Cast { data_type, .. } if data_type == target)
    }

    fn operands(expr: &Expr) -> (&Expr, &Expr) {
        let Expr::BinaryExpr { left, right, .. } = expr else {
            panic!("expected a binary expression, got {expr:?}");
        };
        (left, right)
    }

    #[test]
    fn unary_and_logical_operators_validate_operand_types() {
        let cases = [
            (unary(UnaryOp::Not, col("b")), Ok(DataType::Boolean)),
            (unary(UnaryOp::Not, null()), Ok(DataType::Boolean)),
            (
                unary(UnaryOp::Not, col("i64")),
                Err(ErrorCode::TypeMismatch),
            ),
            (unary(UnaryOp::Not, col("s")), Err(ErrorCode::TypeMismatch)),
            (unary(UnaryOp::BitNot, col("i8")), Ok(DataType::Int8)),
            (unary(UnaryOp::BitNot, col("u64")), Ok(DataType::UInt64)),
            (unary(UnaryOp::BitNot, null()), Ok(DataType::Null)),
            (
                unary(UnaryOp::BitNot, col("f64")),
                Err(ErrorCode::TypeMismatch),
            ),
            (
                unary(UnaryOp::BitNot, col("dec")),
                Err(ErrorCode::TypeMismatch),
            ),
            (unary(UnaryOp::Neg, col("i8")), Ok(DataType::Int8)),
            (unary(UnaryOp::Neg, col("f32")), Ok(DataType::Float32)),
            (
                unary(UnaryOp::Neg, col("dec")),
                Ok(DataType::Decimal(10, 2)),
            ),
            (unary(UnaryOp::Neg, null()), Ok(DataType::Null)),
            (
                unary(UnaryOp::Neg, col("u64")),
                Err(ErrorCode::TypeMismatch),
            ),
            (unary(UnaryOp::Neg, col("s")), Err(ErrorCode::TypeMismatch)),
            (unary(UnaryOp::Neg, col("d")), Err(ErrorCode::TypeMismatch)),
            (
                binary(col("b"), BinaryOp::Or, col("i64")),
                Err(ErrorCode::TypeMismatch),
            ),
            (
                binary(col("s"), BinaryOp::And, col("b")),
                Err(ErrorCode::TypeMismatch),
            ),
            (binary(null(), BinaryOp::Or, null()), Ok(DataType::Boolean)),
        ];
        for (expr, expected) in cases {
            let label = format!("{expr:?}");
            assert_eq!(result_type(expr), expected, "{label}");
        }
        // A NULL operand of a logical operator becomes a typed BOOLEAN NULL.
        let checked = check(binary(col("b"), BinaryOp::And, null())).unwrap();
        let (left, right) = operands(&checked);
        assert!(is_column(left, "b"));
        assert_eq!(right, &Expr::Literal(ScalarValue::Null(DataType::Boolean)));
        assert_eq!(check(col("missing")).unwrap_err(), ErrorCode::InvalidSql);
    }

    #[test]
    fn arithmetic_types_follow_operand_families_and_date_rewrites() {
        let cases = [
            (
                binary(col("i8"), BinaryOp::Add, col("i32")),
                Ok(DataType::Int32),
            ),
            (
                binary(col("i64"), BinaryOp::Add, col("u64")),
                Ok(DataType::Decimal(20, 0)),
            ),
            (
                binary(col("i32"), BinaryOp::Div, col("i32")),
                Ok(DataType::Float64),
            ),
            (
                binary(col("i32"), BinaryOp::IntDiv, col("i64")),
                Ok(DataType::Int64),
            ),
            (
                binary(col("dec"), BinaryOp::Mul, col("dec")),
                Ok(DataType::Decimal(21, 4)),
            ),
            (
                binary(col("dec"), BinaryOp::Add, col("i32")),
                Ok(DataType::Decimal(13, 2)),
            ),
            (
                binary(col("dec"), BinaryOp::Add, col("f64")),
                Ok(DataType::Float64),
            ),
            (
                binary(col("i64"), BinaryOp::Sub, col("f32")),
                Ok(DataType::Float64),
            ),
            (
                binary(null(), BinaryOp::Add, col("i32")),
                Ok(DataType::Int32),
            ),
            (
                binary(col("d"), BinaryOp::Add, null()),
                Ok(DataType::Date32),
            ),
            (
                binary(col("d"), BinaryOp::Sub, col("d")),
                Ok(DataType::Int64),
            ),
            (
                binary(col("d"), BinaryOp::Add, col("i8")),
                Ok(DataType::Date32),
            ),
            (
                binary(col("i64"), BinaryOp::Add, col("d")),
                Ok(DataType::Date32),
            ),
            (
                binary(col("i8"), BinaryOp::BitAnd, col("i32")),
                Ok(DataType::Int32),
            ),
            (
                binary(col("i64"), BinaryOp::Mod, col("f64")),
                Err(ErrorCode::TypeMismatch),
            ),
            (
                binary(col("d"), BinaryOp::Mul, col("i32")),
                Err(ErrorCode::TypeMismatch),
            ),
            (
                binary(col("d"), BinaryOp::Add, col("f64")),
                Err(ErrorCode::TypeMismatch),
            ),
            (
                binary(col("i32"), BinaryOp::Sub, col("d")),
                Err(ErrorCode::TypeMismatch),
            ),
            (
                binary(null(), BinaryOp::Add, col("s")),
                Err(ErrorCode::TypeMismatch),
            ),
            (
                binary(col("s"), BinaryOp::Add, col("i64")),
                Err(ErrorCode::TypeMismatch),
            ),
            (
                binary(col("f64"), BinaryOp::BitOr, col("f64")),
                Err(ErrorCode::TypeMismatch),
            ),
        ];
        for (expr, expected) in cases {
            let label = format!("{expr:?}");
            assert_eq!(result_type(expr), expected, "{label}");
        }

        // Mixing exact and approximate operands outside + - * / names the lossy conversion.
        for (left, right) in [("i64", "f64"), ("f64", "i64")] {
            let err =
                type_check(binary(col(left), BinaryOp::Mod, col(right)), &schema()).unwrap_err();
            assert_eq!(err.diagnostic, Some(TypeDiagnostic::LossyCastRequired));
            assert_eq!(
                err.conflicting_types.as_deref(),
                Some(&[DataType::Int64, DataType::Float64])
            );
        }

        // Integer division keeps both integer inputs so the kernel can detect a zero divisor.
        let checked = check(binary(col("i8"), BinaryOp::Div, col("i64"))).unwrap();
        let (left, right) = operands(&checked);
        assert!(is_column(left, "i8") && is_column(right, "i64"));
        // DATE - INTEGER becomes DATEADD('day', -n, date).
        let checked = check(binary(col("d"), BinaryOp::Sub, col("i8"))).unwrap();
        let Expr::ScalarFunction {
            func: ScalarFunc::DateAdd,
            args,
            ..
        } = &checked
        else {
            panic!("expected DATEADD, got {checked:?}");
        };
        assert_eq!(args[0], Expr::Literal(ScalarValue::Utf8("day".into())));
        assert!(matches!(
            &args[1],
            Expr::UnaryExpr { op: UnaryOp::Neg, expr, data_type: DataType::Int64 }
                if is_cast_to(expr, &DataType::Int64)
        ));
        assert!(is_column(&args[2], "d"));
    }

    #[test]
    fn comparisons_narrow_literals_and_keep_exact_mixed_operands() {
        // A literal that fits the column type is narrowed instead of casting the column.
        let checked = check(binary(col("i32"), BinaryOp::Eq, lit(ScalarValue::Int64(1)))).unwrap();
        let (left, right) = operands(&checked);
        assert!(is_column(left, "i32"));
        assert_eq!(right, &Expr::Literal(ScalarValue::Int32(1)));
        let checked = check(binary(
            lit(ScalarValue::Int64(1 << 40)),
            BinaryOp::Lt,
            col("i32"),
        ))
        .unwrap();
        let (left, right) = operands(&checked);
        assert_eq!(left, &Expr::Literal(ScalarValue::Int64(1 << 40)));
        assert!(is_cast_to(right, &DataType::Int64));
        let checked = check(binary(col("d"), BinaryOp::GtEq, lit("2000-02-29".into()))).unwrap();
        assert_eq!(
            operands(&checked).1,
            &Expr::Literal(ScalarValue::Date32(11_016))
        );
        // 1900 is not a leap year, so the literal cannot be narrowed at bind time.
        let checked = check(binary(col("d"), BinaryOp::GtEq, lit("1900-02-29".into()))).unwrap();
        assert!(is_cast_to(operands(&checked).1, &DataType::Date32));

        // BIGINT against floating point compares exactly without a lossy cast.
        let checked = check(binary(col("i64"), BinaryOp::Eq, col("f64"))).unwrap();
        let (left, right) = operands(&checked);
        assert!(is_column(left, "i64") && is_column(right, "f64"));
        let checked = check(binary(col("f32"), BinaryOp::Lt, col("u64"))).unwrap();
        let (left, right) = operands(&checked);
        assert!(is_cast_to(left, &DataType::Float64) && is_column(right, "u64"));
        // Signed and unsigned 64-bit columns meet in a 20-digit decimal.
        let checked = check(binary(col("u64"), BinaryOp::Eq, col("i64"))).unwrap();
        let (left, right) = operands(&checked);
        assert!(is_cast_to(left, &DataType::Decimal(20, 0)));
        assert!(is_cast_to(right, &DataType::Decimal(20, 0)));
        // A decimal column stays exact against an integer column.
        let checked = check(binary(col("dec"), BinaryOp::Gt, col("i32"))).unwrap();
        let (left, right) = operands(&checked);
        assert!(is_column(left, "dec") && is_cast_to(right, &DataType::Decimal(10, 0)));

        for (left, right) in [("s", "i64"), ("b", "i64"), ("bin", "s"), ("d", "f64")] {
            assert_eq!(
                result_type(binary(col(left), BinaryOp::Eq, col(right))),
                Err(ErrorCode::TypeMismatch),
                "{left} = {right}"
            );
        }
        assert_eq!(
            result_type(binary(null(), BinaryOp::NotEq, col("s"))),
            Ok(DataType::Boolean)
        );
    }

    #[test]
    fn casts_try_case_and_between_reject_invalid_shapes() {
        let cast = |data_type| UntypedExpr::Cast {
            expr: Box::new(col("i64")),
            data_type,
        };
        assert_eq!(
            result_type(cast(DataType::Decimal(39, 0))),
            Err(ErrorCode::InvalidSql)
        );
        assert_eq!(
            result_type(cast(DataType::Decimal(5, 6))),
            Err(ErrorCode::InvalidSql)
        );
        assert_eq!(
            result_type(cast(DataType::Decimal(0, 0))),
            Err(ErrorCode::InvalidSql)
        );
        // Casting to the input type adds no node.
        assert!(is_column(&check(cast(DataType::Int64)).unwrap(), "i64"));
        let try_cast = check(UntypedExpr::TryCast {
            expr: Box::new(col("s")),
            data_type: DataType::Int64,
        })
        .unwrap();
        assert!(matches!(
            try_cast,
            Expr::TryCast {
                data_type: DataType::Int64,
                ..
            }
        ));

        let try_expr = |inner| UntypedExpr::Try(Box::new(inner));
        assert_eq!(
            result_type(try_expr(aggregate(AggFunc::Sum, vec![col("i64")]))),
            Err(ErrorCode::InvalidSql)
        );
        assert_eq!(
            result_type(try_expr(binary(
                col("i64"),
                BinaryOp::Add,
                lit(ScalarValue::Int64(1))
            ))),
            Ok(DataType::Int64)
        );

        let case = UntypedExpr::Case {
            operand: None,
            when_then: vec![(col("i64"), col("s"))],
            else_expr: None,
        };
        assert_eq!(result_type(case), Err(ErrorCode::TypeMismatch));
        let case = UntypedExpr::Case {
            operand: None,
            when_then: vec![(null(), col("i8")), (col("b"), col("i32"))],
            else_expr: Some(Box::new(null())),
        };
        assert_eq!(result_type(case), Ok(DataType::Int32));

        let between = |expr, low, high| UntypedExpr::Between {
            expr: Box::new(expr),
            negated: false,
            low: Box::new(low),
            high: Box::new(high),
        };
        let checked = check(between(
            col("i32"),
            lit(ScalarValue::Int64(-1)),
            lit(ScalarValue::Int64(10)),
        ))
        .unwrap();
        let Expr::Between {
            expr, low, high, ..
        } = &checked
        else {
            panic!("expected BETWEEN, got {checked:?}");
        };
        assert!(is_column(expr, "i32"));
        assert_eq!(**low, Expr::Literal(ScalarValue::Int32(-1)));
        assert_eq!(**high, Expr::Literal(ScalarValue::Int32(10)));
        let checked = check(between(col("i64"), col("f32"), col("f64"))).unwrap();
        let Expr::Between {
            expr, low, high, ..
        } = &checked
        else {
            panic!("expected BETWEEN, got {checked:?}");
        };
        assert!(is_column(expr, "i64"));
        assert!(is_cast_to(low, &DataType::Float64));
        assert!(is_column(high, "f64"));
        let err = type_check(between(col("i8"), col("s"), col("s")), &schema()).unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch);
        assert_eq!(err.diagnostic, Some(TypeDiagnostic::NoCommonType));
    }

    #[test]
    fn aggregates_windows_and_functions_validate_arguments() {
        let cases = [
            (
                aggregate(AggFunc::Sum, vec![col("s")]),
                Err(ErrorCode::TypeMismatch),
            ),
            (
                aggregate(AggFunc::Sum, vec![col("i8")]),
                Ok(DataType::Int64),
            ),
            (
                aggregate(AggFunc::Avg, vec![col("u64")]),
                Ok(DataType::Float64),
            ),
            (aggregate(AggFunc::Min, vec![col("s")]), Ok(DataType::Utf8)),
            (aggregate(AggFunc::Count, vec![]), Ok(DataType::Int64)),
            (
                aggregate(
                    AggFunc::PercentileCont,
                    vec![col("f64"), lit(ScalarValue::Float64(1.5))],
                ),
                Err(ErrorCode::InvalidSql),
            ),
            (
                aggregate(
                    AggFunc::PercentileCont,
                    vec![col("f64"), lit(ScalarValue::Float64(f64::NAN))],
                ),
                Err(ErrorCode::InvalidSql),
            ),
            (
                aggregate(AggFunc::PercentileCont, vec![col("f64"), col("s")]),
                Err(ErrorCode::InvalidSql),
            ),
            (
                aggregate(
                    AggFunc::PercentileCont,
                    vec![col("i32"), lit(ScalarValue::Int64(1))],
                ),
                Ok(DataType::Float64),
            ),
            (
                aggregate(AggFunc::PercentileCont, vec![col("i32"), null()]),
                Ok(DataType::Float64),
            ),
            (
                aggregate(
                    AggFunc::ApproxCountDistinct,
                    vec![col("s"), lit(ScalarValue::Float64(0.5))],
                ),
                Err(ErrorCode::InvalidSql),
            ),
            (
                aggregate(
                    AggFunc::ApproxCountDistinct,
                    vec![col("s"), lit(ScalarValue::Float64(0.0325))],
                ),
                Ok(DataType::Int64),
            ),
            (
                window(WindowFunc::RowNumber, vec![col("i64")]),
                Err(ErrorCode::InvalidSql),
            ),
            (
                window(
                    WindowFunc::Lag,
                    vec![col("i64"), lit(ScalarValue::Int64(-1))],
                ),
                Err(ErrorCode::InvalidSql),
            ),
            (
                window(
                    WindowFunc::Lag,
                    vec![col("i32"), lit(ScalarValue::Int64(1)), col("i64")],
                ),
                Ok(DataType::Int64),
            ),
            (
                window(WindowFunc::Sum, vec![col("s")]),
                Err(ErrorCode::TypeMismatch),
            ),
            (
                UntypedExpr::ScalarFunction {
                    func: ScalarFunc::GenerateSeries,
                    args: vec![col("i64")],
                },
                Err(ErrorCode::InvalidSql),
            ),
            (
                UntypedExpr::ScalarFunction {
                    func: ScalarFunc::GenerateSeries,
                    args: vec![col("f64"), col("i64")],
                },
                Err(ErrorCode::TypeMismatch),
            ),
            (
                UntypedExpr::ScalarFunction {
                    func: ScalarFunc::Abs,
                    args: vec![col("s")],
                },
                Err(ErrorCode::TypeMismatch),
            ),
        ];
        for (expr, expected) in cases {
            let label = format!("{expr:?}");
            assert_eq!(result_type(expr), expected, "{label}");
        }

        // AVG over UInt64 accumulates exactly in a 20-digit decimal.
        let checked = check(aggregate(AggFunc::Avg, vec![col("u64")])).unwrap();
        let Expr::Aggregate { args, .. } = &checked else {
            panic!("expected an aggregate");
        };
        assert!(is_cast_to(&args[0], &DataType::Decimal(20, 0)));
        // Exact inputs use the centered sample standard deviation.
        for (column, func) in [
            ("i64", AggFunc::StddevSampCentered),
            ("dec", AggFunc::StddevSampCentered),
            ("f64", AggFunc::StddevSamp),
        ] {
            let checked = check(aggregate(AggFunc::StddevSamp, vec![col(column)])).unwrap();
            assert!(
                matches!(checked, Expr::Aggregate { func: f, .. } if f == func),
                "{column}"
            );
        }

        let with = |distinct, filter: Option<UntypedExpr>, order_by: Vec<UntypedSortExpr>| {
            UntypedExpr::Aggregate {
                func: AggFunc::VarPop,
                args: vec![col("f64")],
                order_by,
                distinct,
                filter: filter.map(Box::new),
            }
        };
        let order_by = || {
            vec![UntypedSortExpr {
                expr: col("i64"),
                asc: true,
                nulls_first: false,
            }]
        };
        assert_eq!(
            result_type(with(true, None, Vec::new())),
            Err(ErrorCode::InvalidSql)
        );
        assert_eq!(
            result_type(with(false, Some(col("i64")), Vec::new())),
            Err(ErrorCode::InvalidSql)
        );
        assert_eq!(
            result_type(with(false, Some(col("b")), Vec::new())),
            Ok(DataType::Float64)
        );
        assert_eq!(
            result_type(with(false, None, order_by())),
            Err(ErrorCode::InvalidSql)
        );
    }
}
