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

use std::collections::HashSet;

use goose_ir::binary;
use goose_ir::cast;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnKey;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;

use super::declared_name;
use super::query::allocate_cte_id;
use super::scope::BindScope;
use super::SqlBinder;
use super::SqlStatement;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::ExprWithAlias;
use crate::syntax::ast::Query;
use crate::syntax::ast::{self};
use crate::syntax::exploratory::ExplainOptions;
use crate::syntax::exploratory::Exploratory;
use crate::SqlError;

const PIVOT_MAX_VALUES: usize = 1024;
fn query_statement(plan: LogicalPlan, explain: ExplainOptions) -> SqlStatement {
    if let Some((verbose, analyze)) = explain {
        SqlStatement::Explain {
            plan,
            verbose,
            analyze,
        }
    } else {
        SqlStatement::Query(plan)
    }
}

#[derive(Debug, Clone)]
pub struct DynamicPivot {
    input: LogicalPlan,
    on: Expr,
    aggregate: Expr,
    groups: Vec<Expr>,
    explain: ExplainOptions,
}

impl DynamicPivot {
    /// A bounded, ordered set of candidate output columns, materialized before binding the result.
    pub fn discovery_plan(&self) -> LogicalPlan {
        let field = Field::new("pivot_value", self.on.get_type(), false).with_id(next_column_id());
        let input = LogicalPlan::Filter {
            input: Box::new(self.input.clone()),
            predicate: goose_ir::is_not_null(self.on.clone()),
        };
        let input = LogicalPlan::Project {
            input: Box::new(input),
            exprs: vec![self.on.clone().alias(&field.name)],
            schema: Schema::new(vec![field.clone()]),
        };
        let input = LogicalPlan::Sort {
            input: Box::new(LogicalPlan::Distinct {
                input: Box::new(input),
            }),
            exprs: vec![SortExpr {
                expr: col_ref(&field),
                asc: true,
                nulls_first: false,
            }],
        };
        LogicalPlan::Limit {
            input: Box::new(input),
            skip: 0,
            fetch: Some(PIVOT_MAX_VALUES + 1),
        }
    }

    pub fn resolve(self, values: Vec<ScalarValue>) -> exn::Result<SqlStatement, SqlError> {
        let values = values
            .into_iter()
            .map(|scalar| (lit(scalar), None))
            .collect();
        let explain = self.explain;
        Ok(query_statement(self.plan(values)?, explain))
    }

    fn template_plan(self) -> exn::Result<LogicalPlan, SqlError> {
        // The actual pivot columns are only known after execution. The template
        // keeps the grouping and aggregate visible without discovering values.
        aggregate_plan(
            self.input,
            self.groups,
            vec![self.aggregate.alias("pivot_value")],
        )
    }

    fn plan(self, values: Vec<(Expr, Option<ast::Ident>)>) -> exn::Result<LogicalPlan, SqlError> {
        if values.is_empty() && self.groups.is_empty() {
            return Ok(LogicalPlan::EmptyRelation {
                schema: Schema::empty(),
                produce_one_row: false,
            });
        }
        if values.len() > PIVOT_MAX_VALUES {
            exn::bail!(SqlError::invalid_sql(format!(
                "PIVOT exceeds {PIVOT_MAX_VALUES} distinct columns"
            )));
        }
        let mut used = self
            .groups
            .iter()
            .map(Expr::output_name)
            .collect::<HashSet<_>>();
        let mut outputs = Vec::new();
        for (value, alias) in values {
            let label = alias
                .as_ref()
                .map(declared_name)
                .unwrap_or_else(|| match &value {
                    Expr::Literal(scalar) => scalar.to_string(),
                    e => e.output_name(),
                });
            let mut name = label.clone();
            let mut suffix = 1;
            while used.contains(&name) {
                name = format!("{label}_{suffix}");
                suffix += 1;
            }
            used.insert(name.clone());
            let is_null = matches!(&value, Expr::Literal(value) if value.is_null());
            let value = goose_function::check::coerce_to(value, &self.on.get_type());
            let mut expr = self.aggregate.clone();
            if let Expr::Aggregate { filter, .. } = &mut expr {
                let predicate = if is_null {
                    goose_ir::is_null(self.on.clone())
                } else {
                    self.on.clone().eq(value)
                };
                *filter = Some(Box::new(filter.take().map_or(predicate.clone(), |prior| {
                    binary(*prior, BinaryOp::And, predicate)
                })));
            }
            outputs.push(expr.alias(name));
        }
        aggregate_plan(self.input, self.groups, outputs)
    }
}

fn aggregate_plan(
    input: LogicalPlan,
    groups: Vec<Expr>,
    aggregates: Vec<Expr>,
) -> exn::Result<LogicalPlan, SqlError> {
    let input_schema = input.schema();
    let mut fields = Vec::new();
    for expr in groups.iter().chain(&aggregates) {
        let field = expr.to_field(&input_schema).map_err(SqlError::from)?;
        fields.push(field.with_id(next_column_id()));
    }
    Ok(LogicalPlan::Aggregate {
        input: Box::new(input),
        group_exprs: groups,
        aggr_exprs: aggregates,
        default_groups: vec![],
        schema: Schema::new(fields),
    })
}

impl SqlBinder<'_> {
    pub(super) fn bind_exploratory(
        &mut self,
        stmt: Exploratory,
        explain: ExplainOptions,
        tail: Option<Box<Query>>,
    ) -> exn::Result<SqlStatement, SqlError> {
        let prior = self.explain_only;
        self.explain_only |= explain.is_some_and(|(_, analyze)| !analyze);
        let input = self.bind_query(stmt.input());
        self.explain_only = prior;
        let input = input?;
        let scope = BindScope::from_schema(None, &input.schema());
        let mut plan = match stmt {
            Exploratory::Summary(_) => summarize(input)?,
            Exploratory::Unpivot {
                columns,
                name,
                value,
                include_nulls,
                ..
            } => self.unpivot(input, &scope, &columns, name, value, include_nulls)?,
            Exploratory::Pivot {
                on,
                values,
                aggregate,
                groups,
                ..
            } => {
                let mut pivot = self.pivot(input, &scope, &on, &aggregate, groups.as_deref())?;
                pivot.explain = explain;
                if let Some(values) = values {
                    let values = self.pivot_values(&values)?;
                    pivot.plan(values)?
                } else if explain.is_some_and(|(_, analyze)| !analyze) {
                    pivot.template_plan()?
                } else if tail.is_some() {
                    let values = self.discover_pivot(&pivot)?;
                    pivot.plan(values)?
                } else {
                    return Ok(SqlStatement::DynamicPivot(Box::new(pivot)));
                }
            }
        };
        if let Some(tail) = tail {
            Self::validate_query_modifiers(&tail)?;
            if let Some(order) = &tail.order_by {
                let scope = BindScope::from_schema(None, &plan.schema());
                plan = self.bind_order_by(plan, &scope, order)?;
            }
            plan = Self::apply_limit(plan, tail.limit_clause.as_ref())?;
        }
        Ok(query_statement(plan, explain))
    }

    fn discover_pivot(
        &self,
        pivot: &DynamicPivot,
    ) -> exn::Result<Vec<(Expr, Option<ast::Ident>)>, SqlError> {
        let mut plan = pivot.discovery_plan();
        if !self.cte_defs.is_empty() {
            plan = LogicalPlan::WithCtes {
                ctes: self.cte_defs.clone(),
                body: Box::new(plan),
            };
        }
        Ok(self
            .provider
            .discover_pivot_values(plan)?
            .into_iter()
            .map(|v| (lit(v), None))
            .collect())
    }

    fn pivot(
        &self,
        input: LogicalPlan,
        scope: &BindScope,
        on: &SqlExpr,
        aggregate: &SqlExpr,
        groups: Option<&[SqlExpr]>,
    ) -> exn::Result<DynamicPivot, SqlError> {
        let on = self.bind_expr(on, scope)?;
        let aggregate = self.bind_expr(aggregate, scope)?;
        if !matches!(aggregate, Expr::Aggregate { .. }) {
            exn::bail!(SqlError::invalid_sql(
                "PIVOT USING must be an aggregate function"
            ));
        }
        validate_exploratory_key(&on)?;
        let groups = if let Some(groups) = groups {
            groups
                .iter()
                .map(|key| self.bind_expr(key, scope))
                .collect::<exn::Result<Vec<_>, _>>()?
        } else {
            let mut used = HashSet::new();
            on.referenced_column_keys(&mut used);
            aggregate.referenced_column_keys(&mut used);
            Self::exploratory_columns(scope, &used)
                .iter()
                .map(col_ref)
                .collect()
        };
        for key in &groups {
            validate_exploratory_key(key)?;
        }
        Ok(DynamicPivot {
            input,
            on,
            aggregate,
            groups,
            explain: None,
        })
    }

    fn pivot_values(
        &self,
        values: &[ExprWithAlias],
    ) -> exn::Result<Vec<(Expr, Option<ast::Ident>)>, SqlError> {
        values
            .iter()
            .map(|value| {
                let expr = self.bind_expr(&value.expr, &BindScope::default())?;
                validate_exploratory_key(&expr)?;
                let mut references = HashSet::new();
                expr.referenced_column_keys(&mut references);
                if !references.is_empty()
                    || expr.any_expr(&mut |e| {
                        matches!(
                            e,
                            Expr::OuterColumn { .. }
                                | Expr::ScalarSubquery { .. }
                                | Expr::Exists { .. }
                                | Expr::InSubquery { .. }
                        )
                    })
                {
                    exn::bail!(SqlError::invalid_sql("PIVOT IN requires constant values"));
                }
                Ok((expr, value.alias.clone()))
            })
            .collect()
    }

    pub(super) fn bind_native_pivot(
        &self,
        input: LogicalPlan,
        scope: &BindScope,
        factor: &ast::TableFactor,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let ast::TableFactor::Pivot {
            aggregate_functions,
            value_column,
            value_source,
            ..
        } = factor
        else {
            exn::bail!(SqlError::invalid_sql("Expected PIVOT"));
        };
        let ([aggregate], [on]) = (aggregate_functions.as_slice(), value_column.as_slice()) else {
            exn::bail!(SqlError::invalid_sql(
                "PIVOT requires one pivot expression and one aggregate"
            ));
        };
        let pivot = self.pivot(input, scope, on, &aggregate.expr, None)?;
        let mut values = match value_source {
            ast::PivotValueSource::List(values) => self.pivot_values(values)?,
            ast::PivotValueSource::Any(order) if order.is_empty() && self.explain_only => {
                return pivot.template_plan();
            }
            ast::PivotValueSource::Any(order) if order.is_empty() => self.discover_pivot(&pivot)?,
            _ => exn::bail!(SqlError::invalid_sql(
                "PIVOT requires a literal list or ANY"
            )),
        };
        if let Some(alias) = &aggregate.alias {
            let suffix = declared_name(alias);
            for (value, name) in &mut values {
                let label = name
                    .as_ref()
                    .map_or_else(|| value.output_name(), declared_name);
                // A composed label is already normalized and may contain case-sensitive data.
                *name = Some(ast::Ident::with_quote('"', format!("{label}_{suffix}")));
            }
        }
        pivot.plan(values)
    }

    pub(super) fn bind_native_unpivot(
        &self,
        input: LogicalPlan,
        scope: &BindScope,
        factor: &ast::TableFactor,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let ast::TableFactor::Unpivot {
            columns,
            name,
            value,
            null_inclusion,
            ..
        } = factor
        else {
            exn::bail!(SqlError::invalid_sql("Expected UNPIVOT"));
        };
        let ExprKind::Identifier(value) = &value.kind else {
            exn::bail!(SqlError::invalid_sql(
                "Expected an UNPIVOT value column name"
            ));
        };
        self.unpivot(
            input,
            scope,
            columns,
            name.clone(),
            value.clone(),
            matches!(null_inclusion, Some(ast::NullInclusion::IncludeNulls)),
        )
    }

    fn exploratory_columns(scope: &BindScope, exclude: &HashSet<ColumnKey>) -> Vec<Field> {
        scope
            .cols
            .iter()
            .filter(|col| !col.hidden && !col.qualified_only)
            .map(|col| {
                Field::new(&col.ir_name, col.data_type.clone(), col.nullable).with_id(col.id)
            })
            .filter(|f| !exclude.contains(&f.key()))
            .collect()
    }

    fn unpivot(
        &self,
        input: LogicalPlan,
        scope: &BindScope,
        columns: &[ExprWithAlias],
        name: ast::Ident,
        value: ast::Ident,
        include_nulls: bool,
    ) -> exn::Result<LogicalPlan, SqlError> {
        if columns.is_empty() {
            exn::bail!(SqlError::invalid_sql("UNPIVOT requires input columns"));
        }
        let mut removed = HashSet::new();
        let mut ty = DataType::Null;
        let mut expressions = Vec::with_capacity(columns.len());
        for item in columns {
            let expr = self.bind_expr(&item.expr, scope)?;
            validate_exploratory_key(&expr)?;
            expr.referenced_column_keys(&mut removed);
            ty = DataType::super_type(&ty, &expr.get_type()).unwrap_or(DataType::Utf8);
            let label = item
                .alias
                .as_ref()
                .map_or_else(|| expr.output_name(), declared_name);
            expressions.push((label, expr));
        }
        let mut fields = Self::exploratory_columns(scope, &removed);
        let name = declared_name(&name);
        let value = declared_name(&value);
        if name == value || fields.iter().any(|f| f.name == name || f.name == value) {
            exn::bail!(SqlError::invalid_sql(
                "UNPIVOT output names must be distinct"
            ));
        }
        let projection = fields.iter().map(col_ref).collect::<Vec<_>>();
        let name = Field::new(name, DataType::Utf8, false).with_id(next_column_id());
        let value = Field::new(value, ty.clone(), true).with_id(next_column_id());
        fields.extend([name.clone(), value.clone()]);
        let projections = expressions
            .into_iter()
            .map(|(label, expr)| {
                let mut row = projection.clone();
                row.push(lit(label).alias(&name.name));
                row.push(goose_function::check::coerce_to(expr, &ty).alias(&value.name));
                row
            })
            .collect();
        let expanded = LogicalPlan::Expand {
            input: Box::new(input),
            projections,
            schema: Schema::new(fields),
        };
        Ok(if include_nulls {
            expanded
        } else {
            LogicalPlan::Filter {
                input: Box::new(expanded),
                predicate: goose_ir::is_not_null(col_ref(&value)),
            }
        })
    }
}

fn validate_exploratory_key(expr: &Expr) -> exn::Result<(), SqlError> {
    if expr.contains_window()
        || expr.contains_aggregate()
        || expr.contains_grouping()
        || expr.contains_unnest()
    {
        exn::bail!(SqlError::invalid_sql(
            "Expected a scalar exploratory expression"
        ));
    }
    Ok(())
}

fn summary_agg(func: AggFunc, args: Vec<Expr>, data_type: DataType, label: &str) -> Expr {
    Expr::Aggregate {
        func,
        args,

        order_by: Vec::new(),
        distinct: false,
        filter: None,
        data_type,
    }
    .alias(label)
}

fn summarize(input: LogicalPlan) -> exn::Result<LogicalPlan, SqlError> {
    let columns = input.schema();
    let defs = [
        ("column_name", DataType::Utf8, false),
        ("column_type", DataType::Utf8, false),
        ("min", DataType::Utf8, true),
        ("max", DataType::Utf8, true),
        ("approx_unique", DataType::Int64, false),
        ("avg", DataType::Float64, true),
        ("std", DataType::Float64, true),
        ("q25", DataType::Float64, true),
        ("q50", DataType::Float64, true),
        ("q75", DataType::Float64, true),
        ("count", DataType::Int64, false),
        ("null_percentage", DataType::Float64, true),
    ];
    let schema = Schema::new(
        defs.into_iter()
            .map(|(label, ty, nullable)| Field::new(label, ty, nullable).with_id(next_column_id()))
            .collect(),
    );
    if columns.is_empty() {
        return Ok(LogicalPlan::EmptyRelation {
            schema,
            produce_one_row: false,
        });
    }
    let mut aggs = vec![summary_agg(
        AggFunc::Count,
        vec![],
        DataType::Int64,
        "count",
    )];
    let mut slots = Vec::with_capacity(columns.len());
    for (i, field) in columns.fields.iter().enumerate() {
        let x = col_ref(field);
        let at = aggs.len();
        for (func, ty, label) in [
            (AggFunc::Count, DataType::Int64, "count"),
            (AggFunc::ApproxCountDistinct, DataType::Int64, "unique"),
            (AggFunc::Min, field.data_type.clone(), "min"),
            (AggFunc::Max, field.data_type.clone(), "max"),
        ] {
            aggs.push(summary_agg(
                func,
                vec![x.clone()],
                ty,
                &format!("{label}_{i}"),
            ));
        }
        let numeric = field.data_type.is_numeric();
        if numeric {
            let x = cast(x, DataType::Float64);
            for (func, args, label) in [
                (AggFunc::Avg, vec![x.clone()], "avg"),
                (AggFunc::StddevSamp, vec![x.clone()], "std"),
                (AggFunc::PercentileCont, vec![x.clone(), lit(0.25)], "q25"),
                (AggFunc::Median, vec![x.clone()], "q50"),
                (AggFunc::PercentileCont, vec![x, lit(0.75)], "q75"),
            ] {
                aggs.push(summary_agg(
                    func,
                    args,
                    DataType::Float64,
                    &format!("{label}_{i}"),
                ));
            }
        }
        slots.push((at, numeric));
    }
    let aggregate = aggregate_plan(input, vec![], aggs)?;
    let aggr_schema = aggregate.schema();
    let id = allocate_cte_id();
    let mut inputs = Vec::with_capacity(columns.len());
    for (column, (at, numeric)) in columns.fields.iter().zip(slots) {
        let read = |pos| col_ref(aggr_schema.field(pos));
        let count = read(0);
        let nulls = cast(
            binary(count.clone(), BinaryOp::Sub, read(at)),
            DataType::Float64,
        );
        let percent = binary(
            binary(nulls, BinaryOp::Mul, lit(100.0)),
            BinaryOp::Div,
            cast(count.clone(), DataType::Float64),
        );
        let percent = Expr::Case {
            operand: None,
            when_then: vec![(
                count.clone().eq(lit(0i64)),
                lit(ScalarValue::Null(DataType::Float64)),
            )],
            else_expr: Some(Box::new(percent)),
            data_type: DataType::Float64,
        };
        let mut exprs = vec![
            lit(column.name.clone()),
            lit(column.data_type.to_string()),
            cast(read(at + 2), DataType::Utf8),
            cast(read(at + 3), DataType::Utf8),
            read(at + 1),
        ];
        exprs.extend((at + 4..at + 9).map(|idx| {
            if numeric {
                read(idx)
            } else {
                lit(ScalarValue::Null(DataType::Float64))
            }
        }));
        exprs.extend([count, percent]);
        let exprs = exprs
            .into_iter()
            .zip(&schema.fields)
            .map(|(e, f)| e.alias(&f.name))
            .collect();
        inputs.push(LogicalPlan::Project {
            input: Box::new(LogicalPlan::CteRef {
                id,
                schema: aggr_schema.clone(),
            }),
            exprs,
            schema: schema.clone(),
        });
    }
    Ok(LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id,
            plan: aggregate,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs,
            all: true,
            schema,
        }),
    })
}
