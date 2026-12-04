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

use std::collections::BTreeMap;
use std::collections::HashSet;

use goose_ir::col_ref;
use goose_ir::next_column_id;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::TableScanSpec;

use super::declared_name;
use super::expr::object_name_str;
use super::expr::SelectAliases;
use super::query::reject_unnest;
use super::sample;
use super::scope::fold_unquoted_parts;
use super::scope::ident_parts;
use super::scope::BindScope;
use super::scope::IdentRef;
use super::scope::ScopeCol;
use super::SchemaProvider;
use super::SqlBinder;
use crate::error::SqlError;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::TableFactor;
use crate::syntax::ast::Value;
use crate::syntax::ast::{self};

impl SqlBinder<'_> {
    fn resolve_cte(
        &self,
        name: IdentRef<'_>,
    ) -> exn::Result<Option<(String, u64, Schema)>, SqlError> {
        for scope in self.ctes.iter().rev() {
            if name.quoted {
                if let Some((stored, (id, schema))) = scope.get_key_value(name.value) {
                    return Ok(Some((stored.clone(), *id, schema.clone())));
                }
            } else {
                let mut matches = scope.iter().filter(|(stored, _)| name.matches(stored));
                if let Some((stored, (id, schema))) = matches.next() {
                    if matches.next().is_some() {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "Ambiguous CTE name '{}'",
                            name.value
                        )));
                    }
                    return Ok(Some((stored.clone(), *id, schema.clone())));
                }
            }
        }
        Ok(None)
    }

    fn range_scan_uri(
        &self,
        kind: &str,
        args: &[ast::FunctionArg],
    ) -> exn::Result<String, SqlError> {
        if args.is_empty() || args.len() > 3 {
            exn::bail!(SqlError::invalid_sql(format!(
                "{kind}() requires one to three arguments"
            )));
        }
        let args = args
            .iter()
            .map(|arg| match arg {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) => Ok(expr),
                _ => Err(SqlError::invalid_sql(format!(
                    "{kind}() requires positional scalar arguments"
                ))),
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let scope = BindScope::default();
        let registry = goose_function::FuncRegistry::get();
        let scalar = |expr| -> exn::Result<ScalarValue, SqlError> {
            let bound = self.bind_expr(expr, &scope)?;
            registry.eval_constant_expr(&bound).ok_or_else(|| {
                SqlError::invalid_sql(format!("{kind}() requires constant arguments")).into()
            })
        };
        let (left, right) = if args.len() == 1 {
            (None, scalar(args[0])?)
        } else {
            (Some(scalar(args[0])?), scalar(args[1])?)
        };
        let is_timestamp = |value: &ScalarValue| {
            matches!(
                value,
                ScalarValue::TimestampMicros(_) | ScalarValue::Date32(_)
            )
        };
        let temporal = is_timestamp(&right) || left.as_ref().is_some_and(is_timestamp);
        let ty = if temporal {
            DataType::TimestampMicros
        } else {
            DataType::Int64
        };
        let endpoint = |value: ScalarValue| -> exn::Result<i64, SqlError> {
            if (temporal && !is_timestamp(&value))
                || (!temporal && !matches!(value, ScalarValue::Int32(_) | ScalarValue::Int64(_)))
            {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{kind}() requires matching integer or timestamp bounds"
                )));
            }
            match value.cast_to(&ty).map_err(SqlError::from)? {
                ScalarValue::Int64(n) | ScalarValue::TimestampMicros(n) => Ok(n),
                _ => unreachable!("checked range endpoint type"),
            }
        };
        let start = left.map(endpoint).transpose()?.unwrap_or(0);
        let stop = endpoint(right)?;
        let (step, unit) = if temporal {
            let interval = match args.get(2).map(|expr| &expr.kind) {
                None => None,
                Some(ExprKind::Interval(interval)) => Some((interval, false)),
                Some(ExprKind::UnaryOp {
                    op: ast::UnaryOperator::Minus,
                    expr,
                }) if matches!(&expr.kind, ExprKind::Interval(_)) => {
                    let ExprKind::Interval(interval) = &expr.kind else {
                        unreachable!()
                    };
                    Some((interval, true))
                }
                Some(_) => exn::bail!(SqlError::invalid_sql(
                    "Timestamp range step must be an INTERVAL"
                )),
            };
            if let Some((interval, negative)) = interval {
                let (unit, quantity) = self
                    .lower_interval(interval, &scope, &SelectAliases::new())?
                    .into_parts()?;
                if goose_ir::types::TemporalUnit::parse(&unit).is_none() {
                    exn::bail!(SqlError::invalid_sql("Unsupported range interval unit"));
                }
                let quantity = goose_function::type_check(quantity, &Schema::empty())
                    .map_err(SqlError::from_function)?;
                let Some(ScalarValue::Int64(mut step)) = registry.eval_constant_expr(&quantity)
                else {
                    exn::bail!(SqlError::invalid_sql(
                        "Range interval requires a constant integer quantity"
                    ));
                };
                if negative {
                    step = step.checked_neg().ok_or_else(|| {
                        SqlError::invalid_sql("Range interval quantity overflows BIGINT")
                    })?;
                }
                (step, Some(unit.to_ascii_lowercase()))
            } else {
                (1, Some("day".into()))
            }
        } else {
            (
                args.get(2)
                    .map(|expr| scalar(expr).and_then(endpoint))
                    .transpose()?
                    .unwrap_or(1),
                None,
            )
        };
        if step == 0 {
            exn::bail!(SqlError::invalid_sql("Range step must be nonzero"));
        }
        let mut uri = format!("goose_scan://{kind}?start={start}&stop={stop}&step={step}");
        if let Some(unit) = unit {
            uri.push_str("&unit=");
            uri.push_str(&unit);
        }
        Ok(uri)
    }

    pub(super) fn unnest_field(&mut self, input: &Schema) -> Field {
        loop {
            let name = self.next_unique_col("unnest");
            if input.index_of(&name).is_none() {
                return Field::new(name, DataType::Variant, true).with_id(next_column_id());
            }
        }
    }

    pub(super) fn bind_table_unnest(
        &mut self,
        plan: LogicalPlan,
        scope: BindScope,
        factor: &TableFactor,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        self.bind_unnest_join(plan, scope, factor, false, None)
    }

    pub(super) fn bind_unnest_join(
        &mut self,
        plan: LogicalPlan,
        mut scope: BindScope,
        factor: &TableFactor,
        outer: bool,
        on: Option<&SqlExpr>,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        let (array_exprs, alias, with_ordinality) = match factor {
            TableFactor::Unnest {
                array_exprs,
                alias,
                with_ordinality,
            } => (
                array_exprs.iter().collect::<Vec<_>>(),
                alias,
                with_ordinality,
            ),
            _ => exn::bail!(SqlError::internal("Expected UNNEST table factor")),
        };
        let columns = alias.as_ref().map_or(&[][..], |a| a.columns.as_slice());
        let outputs = array_exprs.len() + usize::from(*with_ordinality);
        if columns.len() > outputs {
            exn::bail!(SqlError::invalid_sql("Invalid UNNEST column aliases"));
        }
        let qualifier = alias
            .as_ref()
            .map_or_else(|| "unnest".into(), |a| declared_name(&a.name));
        let schema = plan.schema();
        let mut exprs = Vec::with_capacity(array_exprs.len());
        let mut fields = Vec::with_capacity(array_exprs.len());
        for expr in array_exprs {
            let expr = self.bind_expr(expr, &scope)?;
            reject_unnest(&expr, "UNNEST arguments")?;
            if expr.contains_aggregate() || expr.contains_window() || expr.contains_grouping() {
                exn::bail!(SqlError::invalid_sql(
                    "UNNEST arguments cannot use aggregate, window or grouping functions"
                ));
            }
            exprs.push(expr);
        }
        for i in 0..outputs {
            let ordinal = i == exprs.len();
            let mut f = self.unnest_field(&schema);
            if ordinal {
                f.data_type = DataType::Int64;
                f.nullable = outer;
            }
            let name = columns
                .get(i)
                .map(|c| declared_name(&c.name))
                .unwrap_or_else(|| {
                    if ordinal {
                        "ordinality".into()
                    } else if exprs.len() == 1 {
                        "unnest".into()
                    } else {
                        format!("unnest{}", i + 1)
                    }
                });
            scope.cols.push(ScopeCol {
                id: f.column_id(),
                qualified_only: false,
                hidden: false,
                qualifier_parts: vec![qualifier.clone()],
                qualifier_suffixes: false,
                orig_name: name,
                ir_name: f.name.clone(),
                data_type: f.data_type.clone(),
                nullable: f.nullable,
            });
            fields.push(f);
        }
        let predicate = on.map(|on| self.bind_expr(on, &scope)).transpose()?;
        if let Some(on) = &predicate {
            reject_unnest(on, "JOIN ON")?;
            if !matches!(on.get_type(), DataType::Boolean | DataType::Null)
                || on.contains_window()
                || on.contains_grouping()
                || on.contains_aggregate()
            {
                exn::bail!(SqlError::invalid_sql(
                    "UNNEST join condition requires a scalar boolean"
                ));
            }
        }
        let mut filter = predicate;
        let outer_on = outer.then(|| {
            filter
                .take()
                .unwrap_or(goose_ir::Expr::Literal(ScalarValue::Boolean(true)))
        });
        goose_ir::plan::validate_unnest(&schema, &exprs, &fields, outer_on.as_ref())
            .map_err(SqlError::from)?;
        let plan = LogicalPlan::Unnest {
            input: Box::new(plan),
            exprs,
            fields,
            outer_on,
        };
        let plan = if let Some(predicate) = filter {
            LogicalPlan::Filter {
                input: Box::new(plan),
                predicate,
            }
        } else {
            plan
        };
        Ok((plan, scope))
    }

    fn bind_source_scan(
        &self,
        name: String,
        visible_len: usize,
        alias: Option<&ast::TableAlias>,
        qualifier: String,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        let schema = self
            .provider
            .table_scan_schema_checked(&name)?
            .ok_or_else(|| SqlError::table_not_found(self.provider.missing_table_message(&name)))?
            .with_global_ids();
        let aliases = alias.map_or(&[][..], |a| a.columns.as_slice());
        if aliases.len() > visible_len {
            exn::bail!(SqlError::invalid_sql("Invalid column alias list"));
        }
        let scan = LogicalPlan::TableScan(TableScanSpec::new(name, schema));
        let scan = rename_table_columns(scan, aliases)?;
        let schema = scan.schema();
        let (plan, qualifier) = if let Some(alias) = alias {
            let name = declared_name(&alias.name);
            (
                LogicalPlan::SubqueryAlias {
                    input: Box::new(scan),
                    schema: schema.with_qualifier(&name),
                    alias: name.clone(),
                },
                name,
            )
        } else {
            (scan, qualifier)
        };
        Ok((
            plan,
            BindScope::from_scan_schema(Some(qualifier), &schema, visible_len),
        ))
    }

    fn table_sample(
        &mut self,
        input: LogicalPlan,
        sample: &ast::TableSample,
    ) -> exn::Result<LogicalPlan, SqlError> {
        use goose_ir::binary;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        use goose_ir::BinaryOp;
        use goose_ir::ScalarFunc;
        use goose_ir::SortExpr;
        use goose_ir::WindowExpr;
        use goose_ir::WindowFunc;
        let block = match sample.name {
            Some(ast::TableSampleMethod::System) => 32_i64,
            _ => 1,
        };
        let seed = sample
            .seed
            .as_ref()
            .map(|seed| match &seed.value {
                Value::Number(s) => s
                    .parse::<u64>()
                    .map(|v| v as i64)
                    .map_err(|_| SqlError::invalid_sql("Sample seed must be an integer")),
                _ => Err(SqlError::invalid_sql("Sample seed must be an integer")),
            })
            .transpose()?
            .unwrap_or_else(|| {
                let id = self.alias_counter.get();
                self.alias_counter.set(id + 1);
                id as i64
            });
        let quantity = &sample.quantity;
        let ExprKind::Value(literal) = &quantity.value.kind else {
            exn::bail!(SqlError::invalid_sql(
                "Sample size must be a nonnegative number"
            ));
        };
        let Value::Number(value) = &literal.value else {
            exn::bail!(SqlError::invalid_sql("Sample size must be a number"));
        };
        let (limit, threshold) = if matches!(quantity.unit, Some(ast::TableSampleUnit::Rows)) {
            (
                Some(value.parse::<usize>().map_err(|_| {
                    SqlError::invalid_sql("Sample row count must be a nonnegative integer")
                })?),
                None,
            )
        } else {
            let pct = value
                .parse::<f64>()
                .map_err(|_| SqlError::invalid_sql("Invalid sample percentage"))?;
            if !(0.0..=100.0).contains(&pct) {
                exn::bail!(SqlError::invalid_sql(
                    "Sample percentage must be between 0 and 100"
                ));
            }
            if pct == 100.0 {
                return Ok(input);
            }
            let cut = ((pct / 100.0 * (u64::MAX as f64)) as u64 ^ (1_u64 << 63)) as i64;
            (None, Some(cut))
        };
        if limit == Some(0) || threshold == Some(i64::MIN) {
            return Ok(LogicalPlan::Limit {
                input: Box::new(input),
                skip: 0,
                fetch: Some(0),
            });
        }
        let original = input.schema();
        let visible: Vec<_> = original.fields.iter().map(col_ref).collect();
        let ordinal = loop {
            let name = self.next_unique_col("sample_ordinal");
            if original.index_of(&name).is_none() {
                break Field::new(name, DataType::Int64, false).with_id(next_column_id());
            }
        };
        // The execution pipeline numbers physical input rows without sorting or
        // reading payload columns that the outer query did not request.
        let mut schema = original.clone();
        schema.fields.push(ordinal.clone());
        let window = WindowExpr {
            func: WindowFunc::RowNumber,
            args: Vec::new(),
            partition_by: Vec::new(),
            order_by: Vec::new(),
            filter: None,
            frame: None,
            output_name: ordinal.name.clone(),
            data_type: DataType::Int64,
        };
        let numbered = LogicalPlan::Window {
            input: Box::new(input),
            window_exprs: vec![window],
            partition_limit: None,
            schema,
        };
        let rank = scalar_fn(
            ScalarFunc::SamplePriority,
            vec![col_ref(&ordinal), lit(block), lit(seed)],
        );
        let sampled = if let Some(fetch) = limit {
            let mut keys = vec![SortExpr::new(rank, true, false)];
            if block > 1 {
                keys.push(SortExpr::new(
                    scalar_fn(
                        ScalarFunc::SamplePriority,
                        vec![col_ref(&ordinal), lit(1i64), lit(seed)],
                    ),
                    true,
                    false,
                ));
            }
            keys.push(SortExpr::new(col_ref(&ordinal), true, false));
            LogicalPlan::TopN {
                input: Box::new(numbered),
                exprs: keys,
                fetch,
            }
        } else {
            LogicalPlan::Filter {
                input: Box::new(numbered),
                predicate: binary(
                    rank,
                    BinaryOp::Lt,
                    lit(threshold.expect("percentage cutoff")),
                ),
            }
        };
        Ok(LogicalPlan::Project {
            input: Box::new(sampled),
            exprs: visible,
            schema: original,
        })
    }

    pub(super) fn bind_table_factor(
        &mut self,
        factor: &TableFactor,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        if let TableFactor::Table {
            name,
            args,
            alias,
            sample,
            version: Some(id),
        } = factor
        {
            use crate::syntax::ast::BinaryOperator;
            use crate::syntax::ast::ExprKind;
            use crate::syntax::ast::FunctionArg;
            use crate::syntax::ast::FunctionArgExpr;
            use crate::syntax::ast::Ident;
            use crate::syntax::ast::TableFunctionArgs;
            use crate::syntax::ast::Value;
            let mut name = name.clone();
            let mut args = args.clone();
            let number = ExprKind::Value(id.clone()).into();
            let positional = |expr| FunctionArg::Unnamed(FunctionArgExpr::Expr(expr));
            if let Some(args) = args.as_mut() {
                if !["read_iceberg", "iceberg_scan"]
                    .iter()
                    .any(|n| name.to_string().eq_ignore_ascii_case(n))
                {
                    exn::bail!(
                        SqlError::invalid_sql("VERSION AS OF requires Iceberg").with_span(id.span)
                    );
                }
                args.args.push(positional(
                    ExprKind::BinaryOp {
                        left: Box::new(ExprKind::Identifier(Ident::new("snapshot_id")).into()),
                        op: BinaryOperator::Eq,
                        right: Box::new(number),
                    }
                    .into(),
                ));
            } else {
                let (function, target) = match name.0.as_slice() {
                    [part] if part.quote_style == Some('\'') => (
                        "read_iceberg",
                        ExprKind::Value(Value::SingleQuotedString(part.value.clone()).into()),
                    ),
                    [part] => ("iceberg_snapshot", ExprKind::Identifier(part.clone())),
                    _ => ("iceberg_snapshot", ExprKind::CompoundIdentifier(name.0)),
                };
                name = Ident::new(function).into();
                args = Some(TableFunctionArgs {
                    args: vec![positional(target.into()), positional(number)],
                });
            }
            return self.bind_table_factor(&TableFactor::Table {
                name,
                args,
                alias: alias.clone(),
                sample: sample.clone(),
                version: None,
            });
        }
        if matches!(
            factor,
            TableFactor::Table {
                sample: Some(_),
                ..
            } | TableFactor::Derived {
                sample: Some(_),
                ..
            }
        ) {
            let mut input = factor.clone();
            let sample = match &mut input {
                TableFactor::Table { sample, .. } | TableFactor::Derived { sample, .. } => {
                    sample.take().expect("sampled relation")
                }
                _ => unreachable!(),
            };
            let (plan, scope) = self.bind_table_factor(&input)?;
            return Ok((self.table_sample(plan, &sample)?, scope));
        }
        match factor {
            factor if super::join::is_unnest(factor) => self.bind_table_unnest(
                LogicalPlan::EmptyRelation {
                    produce_one_row: true,
                    schema: Schema::empty(),
                },
                BindScope::default(),
                factor,
            ),
            TableFactor::Table {
                name,
                alias,
                args: Some(table_args),
                sample: None,
                ..
            } => {
                self.provider.validate_source_read()?;
                let func_name = object_name_str(name).to_ascii_lowercase();
                if func_name == "iceberg_snapshot" {
                    let [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(table)), ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(id))] =
                        table_args.args.as_slice()
                    else {
                        exn::bail!(SqlError::invalid_sql("Expected a table and snapshot ID"));
                    };
                    let name: ast::ObjectName = match &table.kind {
                        ExprKind::Identifier(id) => id.clone().into(),
                        ExprKind::CompoundIdentifier(parts) => parts.clone().into(),
                        _ => exn::bail!(SqlError::invalid_sql("Expected an Iceberg table name")),
                    };
                    if let [part] = ident_parts(&name).as_slice() {
                        if self.resolve_cte(*part)?.is_some() {
                            exn::bail!(SqlError::invalid_sql(
                                "VERSION AS OF requires an Iceberg table"
                            ));
                        }
                    }
                    let table = self.resolve_table_reference(&name)?;
                    let id = extract_table_fn_int_arg(id, &func_name, "snapshot_id")?;
                    let uri = format!(
                        "goose_scan://iceberg_snapshot?uri={}&snapshot_id={id}",
                        percent_encode_scan_param(&table)
                    );
                    let schema = self.provider.table_schema_checked(&uri)?.ok_or_else(|| {
                        SqlError::table_not_found(self.provider.missing_table_message(&table))
                    })?;
                    return self.bind_source_scan(
                        uri,
                        schema.len(),
                        alias.as_ref(),
                        name.0.last().map(declared_name).unwrap_or(table),
                    );
                }
                let is_range = matches!(func_name.as_str(), "range" | "generate_series");
                let is_sample = sample::is_sample_table_function(&func_name);
                let canonical_uri = if is_range || is_sample {
                    if !matches!(ident_parts(name).as_slice(), [part] if !part.quoted) {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "Unsupported table function '{name}'"
                        )));
                    }
                    if is_range {
                        self.range_scan_uri(&func_name, &table_args.args)?
                    } else {
                        sample::sample_scan_uri(&func_name, &table_args.args)?
                    }
                } else {
                    build_table_function_scan_uri(self.provider, &func_name, &table_args.args)?
                };
                let schema = self
                    .provider
                    .table_schema_checked(&canonical_uri)?
                    .ok_or_else(|| {
                        SqlError::table_not_found(format!(
                            "Table function '{func_name}' could not resolve source '{canonical_uri}'"
                        ))
                    })?;
                self.bind_source_scan(canonical_uri, schema.len(), alias.as_ref(), func_name)
            }
            TableFactor::Table {
                name,
                alias,
                args: None,
                sample: None,
                ..
            } => {
                let raw_name = object_name_str(name);
                if matches!(name.0.as_slice(), [part] if part.quote_style == Some('\'')) {
                    self.provider.validate_source_read()?;
                    let location = crate::syntax::quoted_location(&raw_name)?;
                    let schema =
                        self.provider
                            .table_schema_checked(&location)?
                            .ok_or_else(|| {
                                SqlError::table_not_found(format!("Table '{raw_name}' not found"))
                            })?;
                    return self.bind_source_scan(location, schema.len(), alias.as_ref(), raw_name);
                }
                let parts = ident_parts(name);
                let lower = fold_unquoted_parts(name);
                let alias_str = alias.as_ref().map(|a| declared_name(&a.name));

                let cte = if let [part] = parts.as_slice() {
                    self.resolve_cte(*part)?
                } else {
                    None
                };
                if let Some((cte_name, cte_id, cte_schema)) = cte {
                    let cte_ref = LogicalPlan::CteRef {
                        id: cte_id,
                        schema: cte_schema,
                    };
                    let cte_plan = rename_table_columns(
                        cte_ref,
                        alias.as_ref().map_or(&[][..], |a| a.columns.as_slice()),
                    )?;
                    let schema = cte_plan.schema();
                    let qual = alias_str.clone().or(Some(cte_name));
                    let plan = if let Some(al) = alias_str {
                        LogicalPlan::SubqueryAlias {
                            input: Box::new(cte_plan),
                            schema: schema.with_qualifier(&al),
                            alias: al,
                        }
                    } else {
                        cte_plan
                    };
                    return Ok((plan, BindScope::from_schema(qual, &schema)));
                }

                self.provider.validate_source_read()?;
                let (resolved_name, schema) = if let Some(s) =
                    self.provider.table_schema_checked(&raw_name)?
                {
                    (raw_name.clone(), s)
                } else if let Some(s) = (lower != raw_name)
                    .then(|| self.provider.table_schema_checked(&lower))
                    .transpose()?
                    .flatten()
                {
                    (lower, s)
                } else {
                    let missing = || {
                        let path_literal = name.0.iter().any(|part| part.quote_style == Some('\''));
                        SqlError::table_not_found(if path_literal {
                            format!("Table '{raw_name}' not found")
                        } else {
                            self.provider.missing_table_message(&raw_name)
                        })
                    };
                    let dataset = self
                        .sample_fallback_dataset
                        .as_deref()
                        .filter(|_| parts.len() == 1)
                        .ok_or_else(missing)?;
                    if !self
                        .provider
                        .sample_dataset_tables(dataset)?
                        .is_some_and(|tables| tables.contains(&lower.as_str()))
                    {
                        exn::bail!(missing());
                    }
                    let name = format!("sample.{dataset}.{lower}");
                    let schema = self
                        .provider
                        .table_schema_checked(&name)?
                        .ok_or_else(missing)?;
                    return self.bind_source_scan(name, schema.len(), alias.as_ref(), lower);
                };
                let folded = resolved_name != raw_name;
                let (plan, mut scope) = self.bind_source_scan(
                    resolved_name.clone(),
                    schema.len(),
                    alias.as_ref(),
                    resolved_name,
                )?;
                if alias.is_none() && parts.len() > 1 {
                    let qualifiers = parts
                        .iter()
                        .map(|part| {
                            if folded && !part.quoted {
                                part.value.to_ascii_lowercase()
                            } else {
                                part.value.to_owned()
                            }
                        })
                        .collect::<Vec<_>>();
                    for col in &mut scope.cols {
                        col.qualifier_parts.clone_from(&qualifiers);
                        col.qualifier_suffixes = true;
                    }
                }
                Ok((plan, scope))
            }
            TableFactor::Derived {
                subquery,
                alias,
                sample: None,
                ..
            } => {
                let sub_plan = rename_table_columns(
                    self.bind_query(subquery)?,
                    alias.as_ref().map_or(&[][..], |a| a.columns.as_slice()),
                )?;
                let schema = sub_plan.schema();
                let alias_str = alias.as_ref().map(|a| declared_name(&a.name));
                let plan = if let Some(al) = &alias_str {
                    LogicalPlan::SubqueryAlias {
                        input: Box::new(sub_plan),
                        alias: al.clone(),
                        schema: schema.with_qualifier(al),
                    }
                } else {
                    sub_plan
                };
                Ok((plan, BindScope::from_schema(alias_str, &schema)))
            }
            TableFactor::Pivot { table, alias, .. } | TableFactor::Unpivot { table, alias, .. } => {
                let (plan, scope) = self.bind_table_factor(table)?;
                let plan = if matches!(factor, TableFactor::Pivot { .. }) {
                    self.bind_native_pivot(plan, &scope, factor)?
                } else {
                    self.bind_native_unpivot(plan, &scope, factor)?
                };
                let plan = rename_table_columns(
                    plan,
                    alias.as_ref().map_or(&[], |a| a.columns.as_slice()),
                )?;
                let schema = plan.schema();
                let qualifier = alias.as_ref().map(|a| declared_name(&a.name));
                let plan = if let Some(alias) = &qualifier {
                    LogicalPlan::SubqueryAlias {
                        input: Box::new(plan),
                        schema: schema.with_qualifier(alias),
                        alias: alias.clone(),
                    }
                } else {
                    plan
                };
                Ok((plan, BindScope::from_schema(qualifier, &schema)))
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias: None,
            } => self.bind_table_with_joins(table_with_joins),
            _ => Err(exn::Exn::new(SqlError::invalid_sql(
                "Unsupported FROM table factor",
            ))),
        }
    }
}

fn percent_encode_scan_param(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' | b':' => {
                out.push(b as char);
            }
            _ => {
                out.push_str(&format!("%{b:02X}"));
            }
        }
    }
    out
}

fn extract_table_fn_string_arg(expr: &SqlExpr, func_name: &str) -> exn::Result<String, SqlError> {
    match &expr.kind {
        ExprKind::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => {
                if s.trim().is_empty() {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "{func_name}() requires a non-empty path or URI string"
                    )));
                }
                Ok(s.clone())
            }
            _ => Err(exn::Exn::new(SqlError::invalid_sql(format!(
                "{func_name}() expected a string literal path/URI"
            )))),
        },
        _ => Err(exn::Exn::new(SqlError::invalid_sql(format!(
            "{func_name}() expected a string literal path/URI"
        )))),
    }
}

fn extract_table_fn_int_arg(
    expr: &SqlExpr,
    func_name: &str,
    arg_name: &str,
) -> exn::Result<i64, SqlError> {
    match &expr.kind {
        ExprKind::Value(v) => match &v.value {
            Value::Number(n) => n.parse::<i64>().map_err(|e| {
                exn::Exn::new(SqlError::invalid_sql(format!(
                    "{func_name}() invalid integer for {arg_name}: '{n}' ({e})"
                )))
            }),
            _ => Err(exn::Exn::new(SqlError::invalid_sql(format!(
                "{func_name}() expected integer for {arg_name}"
            )))),
        },
        ExprKind::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr: inner,
        } => {
            if let ExprKind::Value(value) = &inner.kind {
                if let Value::Number(raw) = &value.value {
                    return format!("-{raw}").parse::<i64>().map_err(|error| {
                        let message = format!(
                            "{func_name}() invalid integer for {arg_name}: '-{raw}' ({error})"
                        );
                        let code = if matches!(
                            error.kind(),
                            std::num::IntErrorKind::PosOverflow
                                | std::num::IntErrorKind::NegOverflow
                        ) {
                            goose_ir::ErrorCode::Overflow
                        } else {
                            goose_ir::ErrorCode::InvalidSql
                        };
                        SqlError::new(code, message).into()
                    });
                }
            }
            extract_table_fn_int_arg(inner, func_name, arg_name)?
                .checked_neg()
                .ok_or_else(|| {
                    SqlError::overflow(format!("{func_name}() integer {arg_name} is out of range"))
                        .into()
                })
        }
        _ => Err(exn::Exn::new(SqlError::invalid_sql(format!(
            "{func_name}() expected integer for {arg_name}"
        )))),
    }
}

fn text_option_string<'a>(expr: &'a SqlExpr, key: &str) -> exn::Result<&'a str, SqlError> {
    if let ExprKind::Value(v) = &expr.kind {
        if let Value::SingleQuotedString(s) = &v.value {
            return Ok(s);
        }
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "'{key}' requires a string literal"
    )))
}

pub(super) fn custom_scan_uri(
    driver: &str,
    location: &str,
    options: &BTreeMap<String, String>,
) -> exn::Result<String, SqlError> {
    if options.contains_key("uri") || options.contains_key("") {
        exn::bail!(SqlError::invalid_sql("Invalid custom scan option name"));
    }
    let mut out = format!(
        "goose_scan://{driver}?uri={}",
        percent_encode_scan_param(location)
    );
    for (name, value) in options {
        out.push('&');
        out.push_str(&percent_encode_scan_param(name));
        out.push('=');
        out.push_str(&percent_encode_scan_param(value));
    }
    Ok(out)
}

fn build_table_function_scan_uri(
    provider: &dyn SchemaProvider,
    func_name: &str,
    args: &[ast::FunctionArg],
) -> exn::Result<String, SqlError> {
    let mut custom = false;
    let kind = match func_name {
        "read_parquet" => "parquet",
        "read_goose" => "goose",
        "read_json" | "read_ndjson" | "read_jsonl" => "jsonl",
        "read_csv" => "csv",
        "read_tsv" => "tsv",
        "iceberg_scan" | "read_iceberg" => "iceberg",
        other => {
            let driver = other.strip_prefix("read_").filter(|driver| {
                SinkFormat::from_str_or_custom(driver)
                    .is_ok_and(|format| format.custom_driver() == Some(*driver))
                    && provider.has_custom_format(driver)
            });
            let Some(driver) = driver else {
                let suggestion = super::scope::suggest_name(
                    other,
                    [
                        "read_parquet",
                        "read_goose",
                        "read_json",
                        "read_ndjson",
                        "read_jsonl",
                        "read_csv",
                        "read_tsv",
                        "iceberg_scan",
                        "read_iceberg",
                        "range",
                        "generate_series",
                        "tpch",
                        "sample",
                        "tpch_queries",
                        "sample_datasets",
                        "sample_queries",
                    ],
                );
                let mut message = format!("Unsupported table function '{other}'");
                if let Some(name) = suggestion {
                    message.push_str(&format!(". Did you mean '{name}'?"));
                }
                exn::bail!(SqlError::invalid_sql(message));
            };
            custom = true;
            driver
        }
    };

    if args.is_empty() {
        exn::bail!(SqlError::invalid_sql(format!(
            "{func_name}() requires at least one path or URI argument"
        )));
    }

    let mut uri: Option<String> = None;
    let mut snapshot_id: Option<i64> = None;
    let mut positional_idx = 0usize;
    let mut options = Vec::new();
    let mut custom_options = BTreeMap::new();
    let mut seen = HashSet::new();
    for arg in args {
        let (name, expr) = match arg {
            ast::FunctionArg::Named {
                name,
                arg: ast::FunctionArgExpr::Expr(expr),
                ..
            } => (Some(name.value.as_str()), expr),
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(SqlExpr {
                kind:
                    ExprKind::BinaryOp {
                        left,
                        op: ast::BinaryOperator::Eq,
                        right,
                    },
                ..
            })) => {
                let name = match &left.kind {
                    ExprKind::Identifier(id) => id.value.as_str(),
                    ExprKind::Value(v) if matches!(v.value, Value::Null) => "null",
                    _ => exn::bail!(SqlError::invalid_sql("Expected an option name before '='")),
                };
                (Some(name), right.as_ref())
            }
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) => (None, expr),
            _ => exn::bail!(SqlError::invalid_sql(format!(
                "{func_name}() received an unsupported argument"
            ))),
        };
        let name = if let Some(name) = name {
            name.to_ascii_lowercase()
        } else {
            positional_idx += 1;
            match (positional_idx, kind) {
                (1, _) => "uri",
                (2, "goose") => "table",
                (2, "iceberg") => "snapshot_id",
                _ => exn::bail!(SqlError::invalid_sql(format!(
                    "{func_name}() received unexpected positional argument #{positional_idx}"
                ))),
            }
            .to_owned()
        };
        let key = match (custom, name.as_str()) {
            (false, "sep") => "delim",
            (false, "null") => "nullstr",
            (false, "path" | "location") => "uri",
            (false, "snapshot") => "snapshot_id",
            (_, key) => key,
        };
        if !seen.insert(key.to_owned()) {
            exn::bail!(SqlError::invalid_sql(format!(
                "Duplicate {func_name}() option '{key}'"
            )));
        }
        match (kind, key) {
            (_, "uri") => uri = Some(extract_table_fn_string_arg(expr, func_name)?),
            _ if custom => {
                custom_options.insert(key.to_owned(), text_option_string(expr, key)?.to_owned());
            }
            ("goose", "table") => options.push((
                key.to_owned(),
                extract_table_fn_string_arg(expr, func_name)?,
            )),
            ("iceberg", "snapshot_id") => {
                snapshot_id = Some(extract_table_fn_int_arg(expr, func_name, key)?)
            }
            ("csv" | "tsv", "sample_size") => {
                let count = extract_table_fn_int_arg(expr, func_name, key)?;
                if count <= 0 {
                    exn::bail!(SqlError::invalid_sql(
                        "sample_size requires a positive integer"
                    ));
                }
                options.push((key.to_owned(), count.to_string()));
            }
            ("csv" | "tsv", "quote" | "delim" | "escape") => {
                let raw = text_option_string(expr, key)?;
                let value = if raw == r"\\" {
                    "\\"
                } else if key == "delim" && raw == r"\t" {
                    "\t"
                } else {
                    raw
                };
                if value.len() != 1 {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "'{key}' requires a single-byte string"
                    )));
                }
                options.push((key.to_owned(), value.to_owned()));
            }
            ("csv" | "tsv" | "jsonl", "ignore_errors")
            | ("csv" | "tsv", "header" | "all_varchar" | "null_padding")
            | ("parquet" | "csv" | "tsv" | "jsonl", "filename") => {
                let ExprKind::Value(v) = &expr.kind else {
                    exn::bail!(SqlError::invalid_sql(format!("'{key}' requires a boolean")));
                };
                let Value::Boolean(value) = &v.value else {
                    exn::bail!(SqlError::invalid_sql(format!("'{key}' requires a boolean")));
                };
                options.push((key.to_owned(), value.to_string()));
            }
            ("csv" | "tsv", "nullstr") => {
                let values = match &expr.kind {
                    ExprKind::Array(array) => array.as_slice(),
                    ExprKind::Tuple(values) => values,
                    _ => std::slice::from_ref(expr),
                };
                for value in values {
                    options.push((key.to_owned(), text_option_string(value, key)?.to_owned()));
                }
            }
            _ => exn::bail!(SqlError::invalid_sql(format!(
                "{func_name}() does not support named argument '{key}'"
            ))),
        }
    }
    let uri = uri.ok_or_else(|| {
        SqlError::invalid_sql(format!("{func_name}() requires a path or URI argument"))
    })?;
    if custom {
        return custom_scan_uri(kind, &uri, &custom_options);
    }
    let mut out = format!(
        "goose_scan://{kind}?uri={}",
        percent_encode_scan_param(&uri)
    );
    if let Some(s) = snapshot_id {
        out.push_str(&format!("&snapshot_id={s}"));
    }
    for (key, value) in options {
        out.push_str(&format!("&{key}={}", percent_encode_scan_param(&value)));
    }
    Ok(out)
}

pub(super) fn rename_table_columns(
    plan: LogicalPlan,
    names: &[ast::TableAliasColumnDef],
) -> exn::Result<LogicalPlan, SqlError> {
    if names.is_empty() {
        return Ok(plan);
    }
    let input = plan.schema();
    if names.len() > input.len() {
        exn::bail!(SqlError::invalid_sql("Invalid column alias list"));
    }
    let mut fields = input.fields.clone();
    let mut exprs = Vec::with_capacity(fields.len());
    for (i, f) in fields.iter_mut().enumerate() {
        let expr = col_ref(f);
        if let Some(alias) = names.get(i) {
            f.name = declared_name(&alias.name);
            f.id = Some(next_column_id());
            exprs.push(expr.alias(&f.name));
        } else {
            exprs.push(expr);
        }
    }
    Ok(LogicalPlan::Project {
        input: Box::new(plan),
        exprs,
        schema: Schema::new(fields),
    })
}
