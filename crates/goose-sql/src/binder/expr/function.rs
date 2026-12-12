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

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::UntypedExpr;
use goose_ir::UntypedSortExpr;
use goose_ir::UntypedWindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFrameBound;
use goose_ir::WindowFrameUnits;
use goose_ir::WindowFunc;

use super::SelectAliases;
use super::ensure_arity_untyped;
use super::object_name_str;
use crate::binder::SqlBinder;
use crate::binder::scope::BindScope;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::DuplicateTreatment;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::Function;
use crate::syntax::ast::FunctionArg;
use crate::syntax::ast::FunctionArgExpr;
use crate::syntax::ast::FunctionArguments;
use crate::syntax::ast::Value;

impl SqlBinder<'_> {
    pub(super) fn lower_function(
        &self,
        func: &Function,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let fname = object_name_str(&func.name).to_ascii_uppercase();
        let count_if = fname == "COUNT_IF";
        let aggregate = if count_if {
            Some(AggFunc::Count)
        } else {
            aggregate_func_kind(&fname)
        };
        if func.filter.is_some() && aggregate.is_none() && func.over.is_none() {
            exn::bail!(SqlError::invalid_sql(format!(
                "FILTER on {fname} is not supported"
            )));
        }
        if (!func.within_group.is_empty()
            && !matches!(
                fname.as_str(),
                "PERCENTILE_CONT" | "MODE" | "PERCENTILE_DISC"
            ))
            || func.null_treatment.is_some()
        {
            exn::bail!(SqlError::invalid_sql(format!(
                "Unsupported modifiers on {fname}"
            )));
        }
        if matches!(func.args, FunctionArguments::None)
            && func.over.is_none()
            && let [part] = func.name.0.as_slice()
            && part.quote_style.is_none()
        {
            let ident = part;
            if let Some(expr) = self.try_resolve_name_untyped(scope, None, ident.into(), aliases)? {
                return Ok(expr);
            }
        }
        let (args_list, distinct) = match &func.args {
            FunctionArguments::None => (&[][..], false),
            FunctionArguments::List(al) => {
                let ordered_collection =
                    matches!(aggregate, Some(AggFunc::ArrayAgg | AggFunc::StringAgg))
                        && func.over.is_none()
                        && matches!(
                            al.clauses.as_slice(),
                            [ast::FunctionArgumentClause::OrderBy(_)]
                        );
                if !al.clauses.is_empty() && !ordered_collection {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Unsupported argument clause on {fname}"
                    )));
                }
                if al.duplicate_treatment.is_some() && aggregate.is_none() {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "ALL/DISTINCT on scalar function {fname} is not supported"
                    )));
                }
                (
                    al.args.as_slice(),
                    al.duplicate_treatment == Some(DuplicateTreatment::Distinct),
                )
            }
        };

        let unquoted = matches!(func.name.0.as_slice(), [part] if part.quote_style.is_none());
        if fname == "TRY" && unquoted {
            if func.over.is_some() || args_list.len() != 1 {
                exn::bail!(SqlError::invalid_sql(
                    "TRY requires one unmodified expression"
                ));
            }
            let mut args = self.lower_fn_args(args_list, scope, aliases)?;
            let expr = args.remove(0);
            goose_function::check::validate_try_operand(&expr).map_err(SqlError::from_function)?;
            return Ok(UntypedExpr::Try(Box::new(expr)));
        }

        if fname == "GROUPING" && unquoted {
            if func.over.is_some() || distinct || !(1..=63).contains(&args_list.len()) {
                exn::bail!(SqlError::invalid_sql(
                    "GROUPING requires 1 through 63 unmodified arguments"
                ));
            }
            return Ok(UntypedExpr::Grouping(
                self.lower_fn_args(args_list, scope, aliases)?,
            ));
        }
        if count_if {
            return self.lower_count_if(func, (args_list, distinct), (scope, aliases));
        }
        if let Some(over) = &func.over {
            return self.lower_window_function(
                func,
                &fname,
                (args_list, distinct),
                over,
                (scope, aliases),
            );
        }
        if let Some(kind) = aggregate {
            return self.lower_aggregate_function(
                func,
                &fname,
                kind,
                (args_list, distinct),
                (scope, aliases),
            );
        }
        self.lower_scalar_function(&fname, args_list, (scope, aliases))
    }

    /// `COUNT_IF(p)` is `COUNT(*) FILTER (WHERE p)`: it counts the rows where `p` is true.
    /// An explicit FILTER selects rows before the argument can raise an error.
    /// Both aggregate and window forms count only rows where both predicates are true.
    fn lower_count_if(
        &self,
        func: &Function,
        (args_list, distinct): (&[FunctionArg], bool),
        (scope, aliases): (&BindScope, &SelectAliases),
    ) -> exn::Result<UntypedExpr, SqlError> {
        let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = args_list else {
            exn::bail!(SqlError::invalid_sql(
                "COUNT_IF expects one Boolean argument"
            ));
        };
        if distinct {
            exn::bail!(SqlError::invalid_sql("COUNT_IF does not accept DISTINCT"));
        }
        let predicate = Self::locate_operand(self.lower_expr(arg, scope, aliases)?, arg);
        let checked = goose_function::type_check(predicate.clone(), &scope.schema())
            .map_err(SqlError::from_function)?;
        let found = checked.get_type();
        if !matches!(found, DataType::Boolean | DataType::Null) {
            exn::bail!(
                SqlError::type_mismatch(format!(
                    "COUNT_IF expects a Boolean argument, got {found}"
                ))
                .with_span(arg.span)
            );
        }
        let star = [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)];
        let mut count = match &func.over {
            Some(over) => {
                self.lower_window_function(func, "COUNT", (&star, false), over, (scope, aliases))?
            }
            None => self.lower_aggregate_function(
                func,
                "COUNT",
                AggFunc::Count,
                (&star, false),
                (scope, aliases),
            )?,
        };
        let filter = match &mut count {
            UntypedExpr::Aggregate { filter, .. } => filter,
            UntypedExpr::WindowFunction(window) => &mut window.filter,
            _ => unreachable!("COUNT lowers to an aggregate or a window function"),
        };
        *filter = Some(Box::new(match filter.take() {
            None => predicate,
            // Keep simple predicates eligible for the ordinary conjunction fast path.
            Some(narrowed) if checked.is_infallible() => UntypedExpr::BinaryExpr {
                left: narrowed,
                op: BinaryOp::And,
                right: Box::new(predicate),
            },
            // FILTER accepts only TRUE. AND would still evaluate its right side
            // on NULL, including arguments that can fail on the excluded rows.
            Some(narrowed) => UntypedExpr::Case {
                operand: None,
                when_then: vec![(*narrowed, predicate)],
                else_expr: Some(Box::new(UntypedExpr::Literal(ScalarValue::Boolean(false)))),
            },
        }));
        Ok(count)
    }

    fn lower_window_function(
        &self,
        func: &Function,
        fname: &str,
        (args_list, distinct): (&[FunctionArg], bool),
        over: &ast::WindowType,
        (scope, aliases): (&BindScope, &SelectAliases),
    ) -> exn::Result<UntypedExpr, SqlError> {
        if distinct {
            exn::bail!(SqlError::invalid_sql(
                "DISTINCT inside a window is not supported"
            ));
        }
        let inherited;
        let spec = match over {
            ast::WindowType::NamedWindow(name) => lookup_window(&self.named_windows, name)?,
            ast::WindowType::WindowSpec(spec) if spec.window_name.is_some() => {
                inherited = extend_window(&self.named_windows, spec)?;
                &inherited
            }
            ast::WindowType::WindowSpec(spec) => spec,
        };
        let kind = window_func_kind(fname)
            .ok_or_else(|| SqlError::invalid_sql(format!("Unsupported window function {fname}")))?;
        let mut args = self.lower_fn_args(args_list, scope, aliases)?;
        if !kind.is_value() {
            ensure_arity_untyped(fname, &args, usize::from(kind.aggregate().is_some()))?;
        }
        if args
            .iter()
            .any(|arg| matches!(arg, UntypedExpr::Wildcard { .. }) && kind != WindowFunc::Count)
        {
            exn::bail!(SqlError::invalid_sql(
                "Only COUNT(*) accepts a wildcard argument"
            ));
        }
        if kind == WindowFunc::Count
            && matches!(args.as_slice(), [UntypedExpr::Wildcard { qualifier: None }])
        {
            args.clear();
        }
        let partition_by = spec
            .partition_by
            .iter()
            .map(|e| self.lower_expr(e, scope, aliases))
            .collect::<Result<Vec<_>, _>>()?;
        let mut order_by = Vec::with_capacity(spec.order_by.len());
        for s in &spec.order_by {
            order_by.push(UntypedSortExpr {
                expr: self.lower_expr(&s.expr, scope, aliases)?,
                asc: !matches!(s.options.sort, Some(ast::OrderBySort::Desc)),
                nulls_first: s.options.nulls_first.unwrap_or(false),
            });
        }
        let frame = spec
            .window_frame
            .as_ref()
            .map(bind_window_frame)
            .transpose()?;
        let filter = func
            .filter
            .as_ref()
            .map(|p| self.lower_expr(p, scope, aliases).map(Box::new))
            .transpose()?;
        let w = UntypedWindowExpr {
            func: kind,
            args,
            partition_by,
            order_by,
            frame,
            filter,
            output_name: func.window_name.clone(),
        };
        if w.args
            .iter()
            .chain(&w.partition_by)
            .chain(w.order_by.iter().map(|s| &s.expr))
            .any(untyped_contains_window)
        {
            exn::bail!(SqlError::invalid_sql(
                "Nested window functions are not supported"
            ));
        }
        Ok(UntypedExpr::WindowFunction(Box::new(w)))
    }

    fn lower_aggregate_function(
        &self,
        func: &Function,
        fname: &str,
        kind: AggFunc,
        (args_list, distinct): (&[FunctionArg], bool),
        (scope, aliases): (&BindScope, &SelectAliases),
    ) -> exn::Result<UntypedExpr, SqlError> {
        if kind == AggFunc::Count && args_list.is_empty() {
            exn::bail!(SqlError::invalid_sql("COUNT expects one argument or *"));
        }
        let mut args = self.lower_fn_args(args_list, scope, aliases)?;
        if kind == AggFunc::Count
            && !distinct
            && matches!(args.as_slice(), [UntypedExpr::Wildcard { qualifier: None }])
        {
            args.clear();
        }
        if args
            .iter()
            .any(|expr| matches!(expr, UntypedExpr::Wildcard { .. }))
        {
            exn::bail!(SqlError::invalid_sql(
                "Only COUNT(*) accepts a wildcard argument"
            ));
        }
        let mut order_by = Vec::new();
        if matches!(fname, "PERCENTILE_CONT" | "PERCENTILE_DISC" | "MODE") {
            let [sort] = func.within_group.as_slice() else {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{fname} requires a single WITHIN GROUP order key"
                )));
            };
            let key = self.lower_expr(&sort.expr, scope, aliases)?;
            let desc = matches!(sort.options.sort, Some(ast::OrderBySort::Desc));
            if fname != "PERCENTILE_CONT" {
                order_by.push(UntypedSortExpr {
                    expr: key.clone(),
                    asc: !desc,
                    nulls_first: sort.options.nulls_first.unwrap_or(false),
                });
            }
            if fname == "MODE" {
                ensure_arity_untyped(fname, &args, 0)?;
                args = vec![key];
            } else {
                let [quantile]: [UntypedExpr; 1] = args
                    .try_into()
                    .map_err(|_| SqlError::invalid_sql(format!("{fname} expects one quantile")))?;
                let quantile = if desc && fname == "PERCENTILE_CONT" {
                    UntypedExpr::BinaryExpr {
                        left: Box::new(UntypedExpr::Literal(ScalarValue::Float64(1.0))),
                        op: BinaryOp::Sub,
                        right: Box::new(quantile),
                    }
                } else {
                    quantile
                };
                args = vec![key, quantile];
            }
        }
        let filter = func
            .filter
            .as_ref()
            .map(|p| self.lower_expr(p, scope, aliases).map(Box::new))
            .transpose()?;
        let clauses = match &func.args {
            FunctionArguments::List(list) => list.clauses.as_slice(),
            _ => &[],
        };
        if let [ast::FunctionArgumentClause::OrderBy(keys)] = clauses {
            for key in keys {
                order_by.push(UntypedSortExpr {
                    expr: self.lower_expr(&key.expr, scope, aliases)?,
                    asc: !matches!(key.options.sort, Some(ast::OrderBySort::Desc)),
                    nulls_first: key.options.nulls_first.unwrap_or(false),
                });
            }
        }
        Ok(UntypedExpr::Aggregate {
            func: kind,
            order_by,
            args,
            distinct,
            filter,
        })
    }

    fn lower_scalar_function(
        &self,
        fname: &str,
        args_list: &[FunctionArg],
        (scope, aliases): (&BindScope, &SelectAliases),
    ) -> exn::Result<UntypedExpr, SqlError> {
        if matches!(fname, "NOW" | "CURRENT_TIMESTAMP" | "CURRENT_DATE") {
            ensure_arity_untyped(fname, &self.lower_fn_args(args_list, scope, aliases)?, 0)?;
            let time = self.statement_time_micros()?;
            return Ok(UntypedExpr::Literal(if fname == "CURRENT_DATE" {
                let day = time.div_euclid(goose_function::temporal::MICROS_PER_DAY);
                ScalarValue::Date32(
                    i32::try_from(day)
                        .map_err(|_| SqlError::overflow("Current UTC date is out of range"))?,
                )
            } else {
                ScalarValue::TimestampMicros(time)
            }));
        }
        if matches!(fname, "DATE_BIN" | "TIME_BUCKET") {
            let [
                FunctionArg::Unnamed(FunctionArgExpr::Expr(interval)),
                tail @ ..,
            ] = args_list
            else {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{fname} requires an INTERVAL as its first argument"
                )));
            };
            if !(1..=2).contains(&tail.len()) {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Invalid number of arguments to {fname}"
                )));
            }
            let (unit, count) = self
                .additive_operand(interval, scope, aliases)?
                .into_width()
                .ok_or_else(|| {
                    SqlError::invalid_sql(format!("{fname} requires an interval width"))
                })?
                .into_parts()?;
            let mut args = vec![UntypedExpr::Literal(ScalarValue::Utf8(unit)), count];
            args.extend(self.lower_fn_args(tail, scope, aliases)?);
            if fname == "DATE_BIN" && tail.len() == 1 {
                args.push(UntypedExpr::Literal(ScalarValue::TimestampMicros(0)));
            }
            return Ok(UntypedExpr::ScalarFunction {
                func: if fname == "DATE_BIN" {
                    ScalarFunc::DateBin
                } else {
                    ScalarFunc::TimeBucket
                },
                args,
            });
        }
        let spec = scalar_function_spec(fname);
        if matches!(spec, Some((ScalarFunc::DateAdd, _)))
            && let [
                FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr {
                    kind: ExprKind::Identifier(unit),
                    ..
                })),
                tail @ ..,
            ] = args_list
            && unit.quote_style.is_none()
            && goose_ir::types::TemporalUnit::parse(&unit.value).is_some()
        {
            let mut args = vec![UntypedExpr::Literal(ScalarValue::Utf8(unit.value.clone()))];
            args.extend(self.lower_fn_args(tail, scope, aliases)?);
            return Ok(UntypedExpr::ScalarFunction {
                func: ScalarFunc::DateAdd,
                args,
            });
        }
        let mut bound_args = self.lower_fn_args(args_list, scope, aliases)?;
        if fname == "IF"
            || spec
                .and_then(|(func, _)| goose_function::FuncRegistry::get().scalar(func))
                .is_some_and(|entry| entry.needs_argument_spans())
        {
            for (arg, source) in bound_args.iter_mut().zip(args_list) {
                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = source {
                    *arg = Self::locate_operand(arg.take(), expr);
                }
            }
        }
        match fname {
            "DATE_PART"
                if matches!(
                    bound_args.first(),
                    Some(UntypedExpr::Literal(ScalarValue::Utf8(unit)))
                        if unit.trim().eq_ignore_ascii_case("epoch")
                ) =>
            {
                ensure_arity_untyped(fname, &bound_args, 2)?;
                Ok(UntypedExpr::ScalarFunction {
                    func: ScalarFunc::ExtractEpoch,
                    args: bound_args.into_iter().skip(1).collect(),
                })
            }
            "IF" => {
                let [cond, then_expr, else_expr]: [UntypedExpr; 3] = bound_args
                    .try_into()
                    .map_err(|_| SqlError::invalid_sql("IF expects three arguments"))?;
                Ok(UntypedExpr::Case {
                    operand: None,
                    when_then: vec![(cond, then_expr)],
                    else_expr: Some(Box::new(else_expr)),
                })
            }
            "MOD" => {
                let [left, right]: [UntypedExpr; 2] = bound_args
                    .try_into()
                    .map_err(|_| SqlError::invalid_sql("MOD expects two arguments"))?;
                Ok(UntypedExpr::BinaryExpr {
                    left: Box::new(left),
                    op: BinaryOp::Mod,
                    right: Box::new(right),
                })
            }
            "ROUND" if (1..=2).contains(&bound_args.len()) => Ok(UntypedExpr::ScalarFunction {
                func: ScalarFunc::Round,
                args: bound_args,
            }),
            "SUBSTR" | "SUBSTRING" if (2..=3).contains(&bound_args.len()) => {
                Ok(UntypedExpr::ScalarFunction {
                    func: ScalarFunc::Substring,
                    args: bound_args,
                })
            }
            _ => {
                let Some((func, arity)) = spec else {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Unsupported SQL function: {fname}"
                    )));
                };
                if let Some(expected) = arity {
                    ensure_arity_untyped(fname, &bound_args, expected)?;
                }
                Ok(UntypedExpr::ScalarFunction {
                    func,
                    args: bound_args,
                })
            }
        }
    }

    fn lower_fn_args(
        &self,
        args: &[FunctionArg],
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<Vec<UntypedExpr>, SqlError> {
        let mut out = Vec::with_capacity(args.len());
        for a in args {
            match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => {
                    out.push(self.lower_expr(e, scope, aliases)?);
                }
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                    out.push(UntypedExpr::Wildcard { qualifier: None });
                }
                _ => {
                    exn::bail!(SqlError::invalid_sql("Unsupported function argument"));
                }
            }
        }
        Ok(out)
    }
}

fn aggregate_func_kind(name: &str) -> Option<AggFunc> {
    Some(match name {
        "COUNT" => AggFunc::Count,
        "SUM" => AggFunc::Sum,
        "AVG" => AggFunc::Avg,
        "MIN" => AggFunc::Min,
        "MAX" => AggFunc::Max,
        "STDDEV_POP" => AggFunc::StddevPop,
        "VAR_SAMP" | "VARIANCE" => AggFunc::VarSamp,
        "VAR_POP" => AggFunc::VarPop,
        "CORR" => AggFunc::Corr,
        "COVAR_POP" => AggFunc::CovarPop,
        "COVAR_SAMP" => AggFunc::CovarSamp,
        "STDDEV" | "STDDEV_SAMP" => AggFunc::StddevSamp,
        "ANY_VALUE" => AggFunc::AnyValue,
        "BOOL_AND" | "EVERY" => AggFunc::BoolAnd,
        "BOOL_OR" => AggFunc::BoolOr,
        "ARG_MAX" | "MAX_BY" => AggFunc::ArgMax,
        "ARG_MIN" | "MIN_BY" => AggFunc::ArgMin,
        "STRING_AGG" | "LISTAGG" => AggFunc::StringAgg,
        "ARRAY_AGG" | "LIST" => AggFunc::ArrayAgg,
        "APPROX_COUNT_DISTINCT" | "APPROX_DISTINCT" => AggFunc::ApproxCountDistinct,
        "MEDIAN" => AggFunc::Median,
        "MODE" => AggFunc::Mode,
        "PERCENTILE_DISC" => AggFunc::PercentileDisc,
        "PERCENTILE_CONT" | "QUANTILE_CONT" => AggFunc::PercentileCont,
        _ => return None,
    })
}

fn window_func_kind(name: &str) -> Option<WindowFunc> {
    Some(match name {
        "RANK" => WindowFunc::Rank,
        "DENSE_RANK" => WindowFunc::DenseRank,
        "ROW_NUMBER" => WindowFunc::RowNumber,
        "LAG" => WindowFunc::Lag,
        "LEAD" => WindowFunc::Lead,
        "FIRST_VALUE" => WindowFunc::FirstValue,
        "LAST_VALUE" => WindowFunc::LastValue,
        "COUNT" => WindowFunc::Count,
        "SUM" => WindowFunc::Sum,
        "AVG" => WindowFunc::Avg,
        "MIN" => WindowFunc::Min,
        "MAX" => WindowFunc::Max,
        _ => return None,
    })
}

fn scalar_function_spec(name: &str) -> Option<(ScalarFunc, Option<usize>)> {
    use ScalarFunc::*;

    let canonical = match name {
        "DATE_ADD" => "DATEADD",
        "DATE_DIFF" => "DATEDIFF",
        "INSTR" => "STRPOS",
        "REGEXP_LIKE" => "REGEXP_MATCHES",
        "STR_SPLIT" | "STRING_TO_ARRAY" => "STRING_SPLIT",
        "LIST_EXTRACT" => "ARRAY_ELEMENT",
        "LIST_SLICE" => "ARRAY_SLICE",
        "CEILING" => "CEIL",
        "POW" => "POWER",
        "CHAR_LENGTH" => "LENGTH",
        "STRLEN" => "OCTET_LENGTH",
        other => other,
    };
    let func = ScalarFunc::from_name(canonical)?;
    let arity = match func {
        // These are internal or handled by dedicated syntax above.
        ExtractYear | Substring | ConcatStrict | Like | Round | ExtractMonth | ExtractDay
        | SamplePriority | MakeArray | DateBin | TimeBucket | ExtractEpoch => return None,
        FromUnixtime | Upper | Lower | Length | OctetLength | Hex | Unhex | Abs | ParseJson
        | TryParseJson | ToJson | VariantTypeof | ArrayLength | ObjectKeys | IsNullValue => Some(1),
        DateParse | JsonExtractScalar | ArrayElement | MakeMap | NullIf | VariantGet
        | VariantGetStr | VariantGetField | VariantGetFieldStr | JsonExtract
        | JsonExtractString => Some(2),
        ArraySlice => Some(3),
        _ => None,
    };
    Some((func, arity))
}

fn untyped_contains_window(expr: &UntypedExpr) -> bool {
    expr.any_expr(&mut |e| matches!(e, UntypedExpr::WindowFunction(_)))
}

fn bind_window_frame(frame: &ast::WindowFrame) -> exn::Result<WindowFrame, SqlError> {
    let units = match frame.units {
        ast::WindowFrameUnits::Rows => WindowFrameUnits::Rows,
        ast::WindowFrameUnits::Range => WindowFrameUnits::Range,
        ast::WindowFrameUnits::Groups => {
            exn::bail!(SqlError::invalid_sql(
                "GROUPS window frames are not supported"
            ));
        }
    };
    fn bound(b: &ast::WindowFrameBound) -> exn::Result<WindowFrameBound, SqlError> {
        use ast::WindowFrameBound as B;
        let offset = |e: &SqlExpr| match &e.kind {
            ExprKind::Value(v) if matches!(&v.value, Value::Number(_)) => {
                v.value.to_string().parse::<u64>().map_err(|_| {
                    exn::Exn::new(SqlError::invalid_sql(
                        "Window offset requires an unsigned integer",
                    ))
                })
            }
            _ => Err(exn::Exn::new(SqlError::invalid_sql(
                "Window offset requires an unsigned integer",
            ))),
        };
        Ok(match b {
            B::CurrentRow => WindowFrameBound::CurrentRow,
            B::Preceding(None) => WindowFrameBound::UnboundedPreceding,
            B::Following(None) => WindowFrameBound::UnboundedFollowing,
            B::Preceding(Some(e)) => WindowFrameBound::Preceding(offset(e)?),
            B::Following(Some(e)) => WindowFrameBound::Following(offset(e)?),
        })
    }
    let frame = WindowFrame {
        units,
        start: bound(&frame.start_bound)?,
        end: frame
            .end_bound
            .as_ref()
            .map(bound)
            .transpose()?
            .unwrap_or(WindowFrameBound::CurrentRow),
    };
    frame.validate().map_err(SqlError::from)?;
    Ok(frame)
}

type NamedWindows = std::collections::HashMap<String, ast::WindowSpec>;

fn lookup_window<'a>(
    windows: &'a NamedWindows,
    name: &ast::Ident,
) -> exn::Result<&'a ast::WindowSpec, SqlError> {
    windows
        .get(&crate::binder::declared_name(name))
        .ok_or_else(|| SqlError::invalid_sql(format!("Unknown window '{name}'")).into())
}

fn extend_window(
    windows: &NamedWindows,
    spec: &ast::WindowSpec,
) -> exn::Result<ast::WindowSpec, SqlError> {
    let Some(name) = &spec.window_name else {
        return Ok(spec.clone());
    };
    let parent = lookup_window(windows, name)?;
    if !spec.partition_by.is_empty()
        || !spec.order_by.is_empty() && !parent.order_by.is_empty()
        || parent.window_frame.is_some()
    {
        exn::bail!(SqlError::invalid_sql(format!(
            "Cannot override clauses of window '{name}'"
        )));
    }
    let mut result = parent.clone();
    if !spec.order_by.is_empty() {
        result.order_by.clone_from(&spec.order_by);
    }
    result.window_frame.clone_from(&spec.window_frame);
    Ok(result)
}

pub(in crate::binder) fn resolve_named_windows(
    defs: &[ast::NamedWindowDefinition],
) -> exn::Result<NamedWindows, SqlError> {
    let mut definitions = std::collections::HashMap::new();
    let mut windows = NamedWindows::new();
    for ast::NamedWindowDefinition(name, body) in defs {
        if definitions
            .insert(crate::binder::declared_name(name), body)
            .is_some()
        {
            exn::bail!(SqlError::invalid_sql(format!("Duplicate window '{name}'")));
        }
    }
    for ast::NamedWindowDefinition(name, _) in defs {
        let mut current = crate::binder::declared_name(name);
        let mut chain = Vec::new();
        let mut visiting = std::collections::HashSet::new();
        while !windows.contains_key(&current) {
            if !visiting.insert(current.clone()) {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Cyclic window reference '{current}'"
                )));
            }
            let body = definitions
                .get(&current)
                .ok_or_else(|| SqlError::invalid_sql(format!("Unknown window '{current}'")))?;
            let parent = match body {
                ast::WindowType::WindowSpec(spec) => spec.window_name.as_ref(),
                ast::WindowType::NamedWindow(parent) => Some(parent),
            };
            chain.push((current, *body));
            let Some(parent) = parent else { break };
            current = crate::binder::declared_name(parent);
        }
        for (name, body) in chain.into_iter().rev() {
            let spec = match body {
                ast::WindowType::WindowSpec(spec) => extend_window(&windows, spec)?,
                ast::WindowType::NamedWindow(parent) => lookup_window(&windows, parent)?.clone(),
            };
            windows.insert(name, spec);
        }
    }
    Ok(windows)
}

#[cfg(test)]
mod tests {
    use goose_ir::ErrorCode;
    use goose_ir::Expr;
    use goose_ir::LogicalPlan;

    use super::*;
    use crate::binder::test_support::bind;
    use crate::binder::test_support::bind_error;
    use crate::binder::test_support::find_plan;

    /// Aggregate and window expressions of the first plan node that has any, as text.
    fn calls(sql: &str) -> Vec<String> {
        let plan = bind(sql);
        let node = find_plan(&plan, &|p| {
            matches!(
                p,
                LogicalPlan::Aggregate { .. } | LogicalPlan::Window { .. }
            )
        })
        .unwrap_or_else(|| panic!("{sql}: no aggregate or window in {plan:?}"));
        match node {
            LogicalPlan::Aggregate { aggr_exprs, .. } => {
                aggr_exprs.iter().map(Expr::to_string).collect()
            }
            LogicalPlan::Window { window_exprs, .. } => {
                window_exprs.iter().map(ToString::to_string).collect()
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn count_if_binds_as_a_filtered_count_star() {
        for (count_if, filtered) in [
            (
                "SELECT COUNT_IF(e) FROM w",
                "SELECT COUNT(*) FILTER (WHERE e) FROM w",
            ),
            (
                "SELECT b, count_if(a > 1) FROM w GROUP BY b",
                "SELECT b, COUNT(*) FILTER (WHERE a > 1) FROM w GROUP BY b",
            ),
            // A FILTER clause narrows the counted rows to both predicates.
            (
                "SELECT Count_If(a > 1) FILTER (WHERE e) FROM w",
                "SELECT COUNT(*) FILTER (WHERE e AND a > 1) FROM w",
            ),
            (
                "SELECT COUNT_IF(NULL) FROM w",
                "SELECT COUNT(*) FILTER (WHERE NULL) FROM w",
            ),
            (
                "SELECT COUNT_IF(e) OVER (PARTITION BY b ORDER BY a) FROM w",
                "SELECT COUNT(*) FILTER (WHERE e) OVER (PARTITION BY b ORDER BY a) FROM w",
            ),
            (
                "SELECT COUNT_IF(a > 1) FILTER (WHERE e) OVER () FROM w",
                "SELECT COUNT(*) FILTER (WHERE e AND a > 1) OVER () FROM w",
            ),
        ] {
            assert_eq!(calls(count_if), calls(filtered), "{count_if}");
        }
        // The same call in SELECT and HAVING is one aggregate, which returns BIGINT.
        let sql = "SELECT b, COUNT_IF(e) AS n FROM w GROUP BY b HAVING COUNT_IF(e) > 0";
        assert_eq!(calls(sql).len(), 1, "{sql}");
        assert_eq!(bind(sql).schema().field(1).data_type, DataType::Int64);
    }

    #[test]
    fn count_if_rejects_invalid_calls() {
        for (sql, code, message) in [
            (
                "SELECT COUNT_IF(a) FROM w",
                ErrorCode::TypeMismatch,
                "COUNT_IF expects a Boolean argument, got Int32",
            ),
            (
                "SELECT COUNT_IF() FROM w",
                ErrorCode::InvalidSql,
                "COUNT_IF expects one Boolean argument",
            ),
            (
                "SELECT COUNT_IF(e, e) FROM w",
                ErrorCode::InvalidSql,
                "COUNT_IF expects one Boolean argument",
            ),
            (
                "SELECT COUNT_IF(*) FROM w",
                ErrorCode::InvalidSql,
                "COUNT_IF expects one Boolean argument",
            ),
            (
                "SELECT COUNT_IF(DISTINCT e) FROM w",
                ErrorCode::InvalidSql,
                "COUNT_IF does not accept DISTINCT",
            ),
            (
                "SELECT COUNT_IF(e ORDER BY a) FROM w",
                ErrorCode::InvalidSql,
                "Unsupported argument clause on COUNT_IF",
            ),
            (
                "SELECT COUNT_IF(e) FILTER (WHERE a) FROM w",
                ErrorCode::TypeMismatch,
                "AND expects Boolean, got Int32",
            ),
        ] {
            let error = bind_error(sql);
            assert_eq!(
                (error.code, error.message.as_str()),
                (code, message),
                "{sql}"
            );
        }
        // The diagnostic points at the argument.
        let sql = "SELECT COUNT_IF(a + 1) FROM w";
        let span = bind_error(sql).span.expect("located");
        assert_eq!(&sql[span.start..span.end], "a + 1");
        for sql in [
            "SELECT COUNT_IF(COUNT(*) > 0) FROM w",
            "SELECT COUNT_IF(ROW_NUMBER() OVER () > 1) FROM w",
        ] {
            let error = bind_error(sql);
            assert!(
                error.message.contains("FILTER expects a Boolean predicate"),
                "{sql}: {error}"
            );
        }
    }
}
