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

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;

use stacksafe::stacksafe;

use crate::expr::AggFunc;
use crate::expr::BinaryOp;
use crate::expr::Expr;
use crate::expr::ScalarFunc;
use crate::expr::UnaryOp;
use crate::plan::AsofMatchOp;
use crate::plan::JoinType;
use crate::plan::LogicalPlan;
use crate::plan::ParquetEncoderProfile;
use crate::plan::Partitioning;
use crate::plan::SinkFormat;
use crate::plan::SinkWriteMode;
use crate::plan::SortExpr;
use crate::types::DataType;
use crate::types::Schema;

// Formatting expressions can recursively format a subquery. Its references
// must use the same labels as the enclosing tree, including outer CTEs.
thread_local! {
    static CTE_LABELS: RefCell<Option<HashMap<u64, u64>>> = const { RefCell::new(None) };
}

/// Share presentation labels for the duration of a synchronous plan render.
pub fn with_cte_labels<T>(render: impl FnOnce() -> T) -> T {
    if CTE_LABELS.with_borrow(Option::is_some) {
        return render();
    }
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            CTE_LABELS.set(None);
        }
    }
    CTE_LABELS.set(Some(HashMap::new()));
    let _reset = Reset;
    render()
}

/// Number CTEs by first appearance in a displayed tree. Outside a tree
/// render, expression names retain the bound ID used to distinguish subqueries.
pub fn cte_label(id: u64) -> u64 {
    CTE_LABELS.with_borrow_mut(|labels| {
        let Some(labels) = labels else { return id };
        let next = labels.len() as u64 + 1;
        *labels.entry(id).or_insert(next)
    })
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DataType::Boolean => write!(f, "Boolean"),
            DataType::Int32 => write!(f, "Int32"),
            DataType::Int64 => write!(f, "Int64"),
            DataType::Float32 => write!(f, "Float32"),
            DataType::Decimal(p, s) => write!(f, "Decimal({p},{s})"),
            DataType::Float64 => write!(f, "Float64"),
            DataType::Utf8 => write!(f, "Utf8"),
            DataType::Date32 => write!(f, "Date32"),
            DataType::TimestampMicros => write!(f, "TimestampMicros"),
            DataType::Variant => write!(f, "Variant"),
            DataType::Null => write!(f, "Null"),
            DataType::Int8 => f.write_str("Int8"),
            DataType::Int16 => f.write_str("Int16"),
            DataType::UInt8 => f.write_str("UInt8"),
            DataType::UInt16 => f.write_str("UInt16"),
            DataType::UInt32 => f.write_str("UInt32"),
            DataType::UInt64 => f.write_str("UInt64"),
            DataType::Binary => f.write_str("Binary"),
        }
    }
}

impl fmt::Display for Schema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cols: Vec<String> = self
            .fields
            .iter()
            .map(|c| format!("{}: {}", c.name, c.data_type))
            .collect();
        write!(f, "[{}]", cols.join(", "))
    }
}

impl fmt::Display for BinaryOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            BinaryOp::Add => "+",
            BinaryOp::Sub => "-",
            BinaryOp::Mul => "*",
            BinaryOp::Div => "/",
            BinaryOp::IntDiv => "DIV",
            BinaryOp::Mod => "%",
            BinaryOp::Eq => "=",
            BinaryOp::NotEq => "!=",
            BinaryOp::Lt => "<",
            BinaryOp::LtEq => "<=",
            BinaryOp::Gt => ">",
            BinaryOp::GtEq => ">=",
            BinaryOp::And => "AND",
            BinaryOp::Or => "OR",
            BinaryOp::BitAnd => "&",
            BinaryOp::BitOr => "|",
            BinaryOp::BitXor => "^",
            BinaryOp::ShiftLeft => "<<",
            BinaryOp::ShiftRight => ">>",
            BinaryOp::IsDistinctFrom => "IS DISTINCT FROM",
            BinaryOp::IsNotDistinctFrom => "IS NOT DISTINCT FROM",
        };
        write!(f, "{s}")
    }
}

impl fmt::Display for UnaryOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UnaryOp::Not => write!(f, "NOT "),
            UnaryOp::Neg => write!(f, "-"),
            UnaryOp::BitNot => f.write_str("~"),
        }
    }
}

impl fmt::Display for AggFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            AggFunc::Count => "COUNT",
            AggFunc::Sum => "SUM",
            AggFunc::Min => "MIN",
            AggFunc::Max => "MAX",
            AggFunc::Avg => "AVG",
            AggFunc::StddevPop => "STDDEV_POP",
            AggFunc::VarSamp => "VAR_SAMP",
            AggFunc::VarPop => "VAR_POP",
            AggFunc::Corr => "CORR",
            AggFunc::CovarPop => "COVAR_POP",
            AggFunc::CovarSamp => "COVAR_SAMP",
            AggFunc::StddevSamp | AggFunc::StddevSampCentered => "STDDEV_SAMP",
            AggFunc::AnyValue => "ANY_VALUE",
            AggFunc::BoolAnd => "BOOL_AND",
            AggFunc::BoolOr => "BOOL_OR",
            AggFunc::ArgMax => "ARG_MAX",
            AggFunc::ArgMin => "ARG_MIN",
            AggFunc::StringAgg => "STRING_AGG",
            AggFunc::ArrayAgg => "ARRAY_AGG",
            AggFunc::ApproxCountDistinct => "APPROX_COUNT_DISTINCT",
            AggFunc::Median => "MEDIAN",
            AggFunc::Mode => "MODE",
            AggFunc::PercentileDisc => "PERCENTILE_DISC",
            AggFunc::PercentileCont => "PERCENTILE_CONT",
        };
        write!(f, "{s}")
    }
}

impl fmt::Display for ScalarFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl fmt::Display for Expr {
    #[stacksafe]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Expr::OuterColumn {
                qualifier,
                name,
                depth,
                ..
            } => write!(
                f,
                "outer[{depth}].{}{name}",
                qualifier
                    .as_ref()
                    .map(|q| format!("{q}."))
                    .unwrap_or_default()
            ),
            Expr::Grouping(args) => write!(
                f,
                "GROUPING({})",
                args.iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Expr::WindowFunction(w) => f.write_str(&w.output_name),
            Expr::ScalarSubquery(p) => write!(f, "scalar({})", p.format_tree().trim()),
            Expr::Exists { subquery, negated } => write!(
                f,
                "{}EXISTS({})",
                if *negated { "NOT " } else { "" },
                subquery.format_tree().trim()
            ),
            Expr::InSubquery {
                expr,
                subquery,
                comparison,
                negated,
            } if *comparison != BinaryOp::Eq => {
                if *negated {
                    write!(f, "NOT (")?;
                }
                write!(
                    f,
                    "{expr} {comparison} ANY ({})",
                    subquery.format_tree().trim()
                )?;
                if *negated {
                    write!(f, ")")?;
                }
                Ok(())
            }
            Expr::InSubquery {
                comparison: _,
                expr,
                subquery,
                negated,
            } => write!(
                f,
                "{expr} {}IN ({})",
                if *negated { "NOT " } else { "" },
                subquery.format_tree().trim()
            ),
            Expr::Column {
                qualifier, name, ..
            } => match qualifier {
                Some(q) => write!(f, "{q}.{name}"),
                None => write!(f, "{name}"),
            },
            Expr::Literal(v) => match v {
                crate::types::ScalarValue::Utf8(s) => write!(f, "'{s}'"),
                crate::types::ScalarValue::Date32(_) => write!(f, "DATE '{v}'"),
                other => write!(f, "{other}"),
            },
            Expr::BinaryExpr {
                left, op, right, ..
            } => write!(f, "({left} {op} {right})"),
            Expr::UnaryExpr { op, expr, .. } => write!(f, "{op}{expr}"),
            Expr::Cast { expr, data_type } => write!(f, "CAST({expr} AS {data_type})"),
            Expr::TryCast { expr, data_type } => write!(f, "TRY_CAST({expr} AS {data_type})"),
            Expr::Try(expr) => write!(f, "TRY({expr})"),
            Expr::Alias { expr, name } => write!(f, "{expr} AS {name}"),
            Expr::Aggregate {
                func,
                args,
                distinct,
                order_by,
                filter,
                ..
            } => {
                if args.is_empty() {
                    write!(f, "{func}(*)")?
                } else {
                    let arg_s: Vec<String> = args.iter().map(|a| a.to_string()).collect();
                    let d = if *distinct { "DISTINCT " } else { "" };
                    write!(f, "{func}({d}{}", arg_s.join(", "))?;
                    if !order_by.is_empty() {
                        write!(f, " ORDER BY ")?;
                        for (i, key) in order_by.iter().enumerate() {
                            if i > 0 {
                                write!(f, ", ")?;
                            }
                            write!(
                                f,
                                "{} {} NULLS {}",
                                key.expr,
                                if key.asc { "ASC" } else { "DESC" },
                                if key.nulls_first { "FIRST" } else { "LAST" }
                            )?;
                        }
                    }
                    write!(f, ")")?
                }
                if let Some(predicate) = filter {
                    write!(f, " FILTER (WHERE {predicate})")?;
                }
                Ok(())
            }
            Expr::ScalarFunction { func, args, .. } => {
                let arg_s: Vec<String> = args.iter().map(|a| a.to_string()).collect();
                write!(f, "{func}({})", arg_s.join(", "))
            }
            Expr::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                write!(f, "CASE")?;
                if let Some(op) = operand {
                    write!(f, " {op}")?;
                }
                for (w, t) in when_then {
                    write!(f, " WHEN {w} THEN {t}")?;
                }
                if let Some(el) = else_expr {
                    write!(f, " ELSE {el}")?;
                }
                write!(f, " END")
            }
            Expr::IsNull(e) => write!(f, "({e} IS NULL)"),
            Expr::IsNotNull(e) => write!(f, "({e} IS NOT NULL)"),
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let not_s = if *negated { " NOT" } else { "" };
                write!(f, "({expr}{not_s} BETWEEN {low} AND {high})")
            }
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let not_s = if *negated { " NOT" } else { "" };
                let items: Vec<String> = list.iter().map(|e| e.to_string()).collect();
                write!(f, "({expr}{not_s} IN ({}))", items.join(", "))
            }
            Expr::Wildcard { qualifier } => match qualifier {
                Some(q) => write!(f, "{q}.*"),
                None => write!(f, "*"),
            },
        }
    }
}

impl fmt::Display for AsofMatchOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            AsofMatchOp::GtEq => ">=",
            AsofMatchOp::Gt => ">",
            AsofMatchOp::LtEq => "<=",
            AsofMatchOp::Lt => "<",
        })
    }
}

impl fmt::Display for JoinType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            JoinType::Inner => "Inner",
            JoinType::Left => "Left",
            JoinType::Full => "Full",
            JoinType::LeftMark => "LeftMark",
            JoinType::LeftMarkIn => "LeftMarkIn",
            JoinType::Single => "Single",
            JoinType::Right => "Right",
            JoinType::Cross => "Cross",
            JoinType::LeftSemi => "LeftSemi",
            JoinType::LeftAnti => "LeftAnti",
            JoinType::RightSemi => "RightSemi",
        };
        write!(f, "{s}")
    }
}

impl fmt::Display for SortExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let dir = if self.asc { "ASC" } else { "DESC" };
        let nulls = if self.nulls_first {
            "NULLS FIRST"
        } else {
            "NULLS LAST"
        };
        write!(f, "{} {dir} {nulls}", self.expr)
    }
}

impl fmt::Display for Partitioning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Partitioning::Single => write!(f, "Single"),
            Partitioning::RoundRobin(n) => write!(f, "RoundRobin({n})"),
            Partitioning::Hash(exprs, n) => {
                let ks: Vec<String> = exprs.iter().map(|e| e.to_string()).collect();
                write!(f, "Hash([{}], {n})", ks.join(", "))
            }
            Partitioning::Broadcast => write!(f, "Broadcast"),
        }
    }
}

impl fmt::Display for SinkFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            SinkFormat::Parquet => "Parquet",
            SinkFormat::Iceberg => "Iceberg",
            SinkFormat::Jsonl => "Jsonl",
            SinkFormat::Csv => "Csv",
            SinkFormat::Goose => "Goose",
            SinkFormat::Memory => "Memory",
            SinkFormat::Custom(driver) => driver,
        };
        write!(f, "{s}")
    }
}

impl fmt::Display for SinkWriteMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            SinkWriteMode::Overwrite => "Overwrite",
            SinkWriteMode::Append => "Append",
            SinkWriteMode::ErrorIfExists => "ErrorIfExists",
        };
        write!(f, "{s}")
    }
}

impl fmt::Display for ParquetEncoderProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            ParquetEncoderProfile::FastQuery => "FastQuery",
            ParquetEncoderProfile::Balanced => "Balanced",
            ParquetEncoderProfile::CompactArchive => "CompactArchive",
        };
        write!(f, "{s}")
    }
}

impl LogicalPlan {
    pub fn display_tree(&self) -> String {
        with_cte_labels(|| self.format_tree())
    }

    fn format_tree(&self) -> String {
        let mut out = String::new();
        self.format_node(0, &mut out);
        out
    }

    #[stacksafe]
    fn format_node(&self, indent: usize, out: &mut String) {
        let pad = "  ".repeat(indent);
        match self {
            LogicalPlan::TableScan(spec) => {
                let proj = match &spec.projection {
                    Some(idxs) => {
                        let names: Vec<&str> = idxs
                            .iter()
                            .filter_map(|&i| spec.schema.fields.get(i).map(|f| f.name.as_str()))
                            .collect();
                        format!("projection=[{}]", names.join(", "))
                    }
                    None => "projection=[*]".to_string(),
                };
                let flts = if spec.filters.is_empty() {
                    String::new()
                } else {
                    let s: Vec<String> = spec.filters.iter().map(|e| e.to_string()).collect();
                    format!(", filters=[{}]", s.join(", "))
                };
                let lim = match spec.limit {
                    Some(n) => format!(", limit={n}"),
                    None => String::new(),
                };
                out.push_str(&format!(
                    "{pad}TableScan: {} {proj}{flts}{lim}\n",
                    spec.table_name
                ));
            }
            LogicalPlan::Filter { input, predicate } => {
                out.push_str(&format!("{pad}Filter: {predicate}\n"));
                input.format_node(indent + 1, out);
            }
            LogicalPlan::Project { input, exprs, .. } => {
                let es: Vec<String> = exprs.iter().map(|e| e.to_string()).collect();
                out.push_str(&format!("{pad}Project: [{}]\n", es.join(", ")));
                input.format_node(indent + 1, out);
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                aggr_exprs,
                ..
            } => {
                let gs: Vec<String> = group_exprs.iter().map(|e| e.to_string()).collect();
                let aggregates: Vec<String> = aggr_exprs.iter().map(|e| e.to_string()).collect();
                out.push_str(&format!(
                    "{pad}Aggregate: groupBy=[[{}]], aggr=[[{}]]\n",
                    gs.join(", "),
                    aggregates.join(", ")
                ));
                input.format_node(indent + 1, out);
            }
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                filter,
                ..
            } => {
                let ons: Vec<String> = on.iter().map(|(l, r)| format!("{l} = {r}")).collect();
                let flt = match filter {
                    Some(e) => format!(", filter={e}"),
                    None => String::new(),
                };
                out.push_str(&format!(
                    "{pad}Join ({join_type}): on=[{}]{flt}\n",
                    ons.join(", ")
                ));
                left.format_node(indent + 1, out);
                right.format_node(indent + 1, out);
            }
            LogicalPlan::AsofJoin {
                left,
                right,
                join_type,
                on,
                left_time,
                right_time,
                match_op,
                ..
            } => {
                let ons: Vec<String> = on.iter().map(|(l, r)| format!("{l} = {r}")).collect();
                out.push_str(&format!(
                    "{pad}AsofJoin ({join_type:?}): on=[{}], match={left_time} {match_op} {right_time}\n",
                    ons.join(", ")
                ));
                left.format_node(indent + 1, out);
                right.format_node(indent + 1, out);
            }
            LogicalPlan::Sort { input, exprs } => {
                let es: Vec<String> = exprs.iter().map(|e| e.to_string()).collect();
                out.push_str(&format!("{pad}Sort: [{}]\n", es.join(", ")));
                input.format_node(indent + 1, out);
            }
            LogicalPlan::Limit { input, skip, fetch } => {
                out.push_str(&format!("{pad}Limit: skip={skip}, fetch={fetch:?}\n"));
                input.format_node(indent + 1, out);
            }
            LogicalPlan::TopN {
                input,
                exprs,
                fetch,
            } => {
                let es: Vec<String> = exprs.iter().map(|e| e.to_string()).collect();
                out.push_str(&format!(
                    "{pad}TopN: fetch={fetch}, sort=[{}]\n",
                    es.join(", ")
                ));
                input.format_node(indent + 1, out);
            }
            LogicalPlan::Distinct { input } => {
                out.push_str(&format!("{pad}Distinct\n"));
                input.format_node(indent + 1, out);
            }
            LogicalPlan::SetOperation {
                inputs, op, all, ..
            } => {
                out.push_str(&format!("{pad}{op:?} (all={all})\n"));
                for inp in inputs {
                    inp.format_node(indent + 1, out);
                }
            }
            LogicalPlan::Union { inputs, all, .. } => {
                out.push_str(&format!("{pad}Union (all={all})\n"));
                for inp in inputs {
                    inp.format_node(indent + 1, out);
                }
            }
            LogicalPlan::Unnest {
                outer_on,
                input,
                exprs,
                fields,
            } => {
                let arrays = exprs
                    .iter()
                    .zip(fields)
                    .map(|(e, f)| format!("{e} AS {}", f.name))
                    .collect::<Vec<_>>();
                let ord = fields
                    .get(exprs.len())
                    .map(|f| format!(" WITH ORDINALITY AS {}", f.name))
                    .unwrap_or_default();
                let join = outer_on
                    .as_ref()
                    .map(|on| format!(" LEFT ON {on}"))
                    .unwrap_or_default();
                out.push_str(&format!("{pad}Unnest: {}{ord}{join}\n", arrays.join(", ")));
                input.format_node(indent + 1, out);
            }
            LogicalPlan::Expand {
                input,
                projections,
                schema,
            } => {
                out.push_str(&format!(
                    "{pad}Expand: {} grouping sets, {schema}\n",
                    projections.len()
                ));
                input.format_node(indent + 1, out);
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                partition_limit,
                ..
            } => {
                let exprs = window_exprs
                    .iter()
                    .map(|w| format!("{w} AS {}", w.output_name))
                    .collect::<Vec<_>>()
                    .join(", ");
                out.push_str(&format!(
                    "{pad}Window: [{exprs}], partition_limit={partition_limit:?}\n"
                ));
                input.format_node(indent + 1, out);
            }
            LogicalPlan::WithCtes { ctes, body } => {
                out.push_str(&format!("{pad}WithCtes\n"));
                let child_pad = "  ".repeat(indent + 1);
                for cte in ctes {
                    out.push_str(&format!("{child_pad}CTE {}:\n", cte_label(cte.id)));
                    cte.plan.format_node(indent + 2, out);
                }
                out.push_str(&format!("{child_pad}Body:\n"));
                body.format_node(indent + 2, out);
            }
            LogicalPlan::CteRef { id, .. } => {
                out.push_str(&format!("{pad}CteRef {}\n", cte_label(*id)));
            }
            LogicalPlan::SubqueryAlias { input, alias, .. } => {
                out.push_str(&format!("{pad}SubqueryAlias: {alias}\n"));
                input.format_node(indent + 1, out);
            }
            LogicalPlan::Values { rows, schema } => {
                out.push_str(&format!(
                    "{pad}Values: {} rows, schema={schema}\n",
                    rows.len()
                ));
            }
            LogicalPlan::EmptyRelation {
                produce_one_row,
                schema,
            } => {
                out.push_str(&format!(
                    "{pad}EmptyRelation: produce_one_row={produce_one_row}, schema={schema}\n"
                ));
            }
            LogicalPlan::Sink { input, spec } => {
                let tbl = match &spec.table_name {
                    Some(t) => format!(", table={t}"),
                    None => String::new(),
                };
                let parts = if spec.partition_by.is_empty() {
                    String::new()
                } else {
                    format!(", partition_by=[{}]", spec.partition_by.join(", "))
                };
                let comp = match &spec.options.compression {
                    Some(c) => format!(", compression={c}"),
                    None => String::new(),
                };
                let encoding = if spec.options.column_options.is_empty() {
                    String::new()
                } else {
                    let entries = spec
                        .options
                        .column_options
                        .iter()
                        .map(|(name, opts)| {
                            format!(
                                "{name}: {}/{}",
                                opts.encoding.as_deref().unwrap_or("auto"),
                                opts.compression.as_deref().unwrap_or("default")
                            )
                        })
                        .collect::<Vec<_>>();
                    format!(", col_options={{{}}}", entries.join(", "))
                };
                let options = if spec.options.format_options.is_empty() {
                    String::new()
                } else {
                    format!(
                        ", format_options={:?}",
                        spec.options.format_options.keys().collect::<Vec<_>>()
                    )
                };
                let ver = match spec.format {
                    SinkFormat::Iceberg => {
                        format!(
                            ", format_version={}",
                            spec.options.effective_iceberg_format_version()
                        )
                    }
                    SinkFormat::Parquet
                    | SinkFormat::Jsonl
                    | SinkFormat::Csv
                    | SinkFormat::Goose
                    | SinkFormat::Memory
                    | SinkFormat::Custom(_) => String::new(),
                };
                out.push_str(&format!(
                    "{pad}Sink: target='{}', format={}, mode={}, profile={}{ver}{tbl}{parts}{comp}{encoding}{options}\n",
                    spec.target_path, spec.format, spec.write_mode, spec.options.profile
                ));
                input.format_node(indent + 1, out);
            }
        }
    }
}

impl fmt::Display for LogicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.display_tree())
    }
}
