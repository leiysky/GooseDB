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

use crate::AggFunc;
use crate::DataType;
use crate::Expr;
use crate::Field;
use crate::IrError;
use crate::Schema;
use crate::SortExpr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WindowFunc {
    RowNumber,
    Rank,
    DenseRank,
    Sum,
    Avg,
    Min,
    Max,
    Count,
    Lag,
    Lead,
    FirstValue,
    LastValue,
}

impl WindowFunc {
    pub fn is_offset(self) -> bool {
        matches!(self, Self::Lag | Self::Lead)
    }

    pub fn is_value(self) -> bool {
        self.is_offset() || matches!(self, Self::FirstValue | Self::LastValue)
    }

    pub fn is_rank(self) -> bool {
        matches!(self, Self::RowNumber | Self::Rank | Self::DenseRank)
    }

    pub fn aggregate(self) -> Option<AggFunc> {
        Some(match self {
            Self::RowNumber
            | Self::Rank
            | Self::DenseRank
            | Self::Lag
            | Self::Lead
            | Self::FirstValue
            | Self::LastValue => return None,
            Self::Sum => AggFunc::Sum,
            Self::Avg => AggFunc::Avg,
            Self::Min => AggFunc::Min,
            Self::Max => AggFunc::Max,
            Self::Count => AggFunc::Count,
        })
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WindowFrameUnits {
    Rows,
    Range,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WindowFrameBound {
    UnboundedPreceding,
    Preceding(u64),
    CurrentRow,
    Following(u64),
    UnboundedFollowing,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WindowFrame {
    pub units: WindowFrameUnits,
    pub start: WindowFrameBound,
    pub end: WindowFrameBound,
}
impl WindowFrame {
    pub fn validate(&self) -> Result<(), IrError> {
        use WindowFrameBound::*;
        if self.units == WindowFrameUnits::Range
            && [self.start, self.end]
                .iter()
                .any(|b| matches!(b, Preceding(_) | Following(_)))
        {
            return Err(IrError::invalid_sql(
                "Offsets in RANGE window frames are not supported",
            ));
        }
        if matches!(
            (self.start, self.end),
            (UnboundedFollowing, _)
                | (_, UnboundedPreceding)
                | (Following(_), CurrentRow | Preceding(_))
                | (CurrentRow, Preceding(_))
        ) {
            return Err(IrError::invalid_sql("Invalid window frame endpoints"));
        }
        Ok(())
    }
}
use std::hash::Hash;
use std::hash::Hasher;

#[derive(Debug, Clone)]
pub struct WindowExpr {
    pub func: WindowFunc,
    pub args: Vec<Expr>,
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<SortExpr>,
    pub frame: Option<WindowFrame>,
    pub filter: Option<Box<Expr>>,
    pub output_name: String,
    pub data_type: DataType,
}

impl PartialEq for WindowExpr {
    fn eq(&self, other: &Self) -> bool {
        self.func == other.func
            && self.args == other.args
            && self.partition_by == other.partition_by
            && self.order_by == other.order_by
            && self.frame == other.frame
            && self.filter == other.filter
            && self.output_name == other.output_name
    }
}

impl Eq for WindowExpr {}

impl Hash for WindowExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.func.hash(state);
        self.args.hash(state);
        self.partition_by.hash(state);
        self.order_by.hash(state);
        self.frame.hash(state);
        self.filter.hash(state);
        self.output_name.hash(state);
    }
}

impl WindowExpr {
    pub fn get_type(&self) -> DataType {
        if self.data_type != DataType::Null {
            return self.data_type.clone();
        }
        match self.func {
            WindowFunc::RowNumber
            | WindowFunc::Rank
            | WindowFunc::DenseRank
            | WindowFunc::Count => DataType::Int64,
            WindowFunc::Avg => DataType::Float64,
            WindowFunc::Sum => match self.args.first().map(Expr::get_type) {
                Some(DataType::Decimal(_, s)) => DataType::Decimal(38, s),
                Some(dt) if dt.is_signed_integer() => DataType::Int64,
                Some(dt) if dt.is_unsigned_integer() => DataType::UInt64,
                Some(DataType::Float32 | DataType::Float64) => DataType::Float64,
                Some(other) => other,
                None => DataType::Null,
            },
            WindowFunc::Min
            | WindowFunc::Max
            | WindowFunc::Lag
            | WindowFunc::Lead
            | WindowFunc::FirstValue
            | WindowFunc::LastValue => self
                .args
                .first()
                .map(Expr::get_type)
                .unwrap_or(DataType::Null),
        }
    }
    /// A shared bound must retain every row admitted by any ranking function.
    /// RANGE aggregates also require every peer of the final retained row.
    pub fn prefix_function<'a>(windows: impl IntoIterator<Item = &'a Self>) -> Option<WindowFunc> {
        let mut rank = None;
        let mut peers = false;
        for w in windows {
            match w.func {
                f if f.is_value() => return None,
                WindowFunc::DenseRank => rank = Some(WindowFunc::DenseRank),
                WindowFunc::Rank if rank != Some(WindowFunc::DenseRank) => {
                    rank = Some(WindowFunc::Rank)
                }
                WindowFunc::RowNumber if rank.is_none() => rank = Some(WindowFunc::RowNumber),
                f if f.aggregate().is_some() => {
                    peers |= w.frame.is_none_or(|f| f.units == WindowFrameUnits::Range)
                }
                _ => {}
            }
        }
        rank.map(|r| {
            if peers && r != WindowFunc::DenseRank {
                WindowFunc::Rank
            } else {
                r
            }
        })
    }
    pub fn supports_prefix(windows: &[Self]) -> bool {
        windows.iter().any(|w| w.func.is_rank())
            && windows.iter().all(|w| {
                w.func.is_rank()
                    || (w.func.aggregate().is_some()
                        && w.frame.is_none_or(|f| {
                            matches!(
                                f.end,
                                WindowFrameBound::CurrentRow | WindowFrameBound::Preceding(_)
                            )
                        }))
            })
    }
    pub fn stage_schema(
        windows: &[Self],
        limit: Option<usize>,
        input: &Schema,
    ) -> Result<Schema, IrError> {
        let first = windows
            .first()
            .ok_or_else(|| IrError::invalid_plan("Empty window stage"))?;
        if limit.is_some() && !Self::supports_prefix(windows) {
            return Err(IrError::invalid_plan(
                "Partitioned Top-N requires ranking and prefix frames",
            ));
        }
        let mut schema = input.clone();
        for w in windows {
            if w.partition_by != first.partition_by || w.order_by != first.order_by {
                return Err(IrError::invalid_plan(
                    "Window stage requires identical partition and sort keys",
                ));
            }
            if schema.index_of(&w.output_name).is_some() {
                return Err(IrError::invalid_plan(format!(
                    "Duplicate window output {}",
                    w.output_name
                )));
            }
            schema.fields.push(w.field(input)?);
        }
        Ok(schema)
    }
    pub fn expressions(&self) -> impl Iterator<Item = &Expr> {
        self.args
            .iter()
            .chain(&self.partition_by)
            .chain(self.order_by.iter().map(|s| &s.expr))
            .chain(self.filter.as_deref())
    }
    pub fn expressions_mut(&mut self) -> impl Iterator<Item = &mut Expr> {
        self.args
            .iter_mut()
            .chain(&mut self.partition_by)
            .chain(self.order_by.iter_mut().map(|s| &mut s.expr))
            .chain(self.filter.as_deref_mut())
    }
    pub fn field(&self, schema: &Schema) -> Result<Field, IrError> {
        if let Some(frame) = self.frame {
            frame.validate()?;
        }
        for key in &self.partition_by {
            key.data_type(schema)?;
        }
        for key in &self.order_by {
            key.expr.data_type(schema)?;
        }
        if let Some(filter) = &self.filter
            && (self.func.aggregate().is_none() || filter.data_type(schema)? != DataType::Boolean)
        {
            return Err(IrError::invalid_sql(
                "Window FILTER requires a Boolean predicate and aggregate",
            ));
        }
        if self.func.is_value() {
            let valid = if self.func.is_offset() {
                (1..=3).contains(&self.args.len())
            } else {
                self.args.len() == 1
            };
            if !valid {
                return Err(IrError::invalid_sql(format!(
                    "Invalid argument count for {:?}",
                    self.func
                )));
            }
            let dt = self.args[0].data_type(schema)?;
            for arg in self.args.iter().skip(1) {
                arg.data_type(schema)?;
            }
            return Ok(Field::new(&self.output_name, dt, true));
        }
        let arg = match self.args.as_slice() {
            [] if self.func.aggregate().is_none() || self.func == WindowFunc::Count => None,
            [arg] if self.func.aggregate().is_some() => Some(arg.data_type(schema)?),
            _ => {
                return Err(IrError::invalid_sql(format!(
                    "Invalid argument count for {:?}",
                    self.func
                )));
            }
        };
        let dt = match (self.func, arg) {
            (WindowFunc::Sum, Some(DataType::Decimal(_, s))) => DataType::Decimal(38, s),
            (WindowFunc::Sum, Some(dt)) if dt.is_signed_integer() => DataType::Int64,
            (WindowFunc::Sum, Some(dt)) if dt.is_unsigned_integer() => DataType::UInt64,
            (WindowFunc::Sum, Some(DataType::Float32 | DataType::Float64)) => DataType::Float64,
            (WindowFunc::Avg, Some(dt)) if dt.is_numeric() || dt == DataType::Null => {
                DataType::Float64
            }
            (WindowFunc::Sum, Some(DataType::Null)) => DataType::Null,
            (WindowFunc::Min | WindowFunc::Max, Some(dt)) => dt,
            (
                WindowFunc::RowNumber
                | WindowFunc::Rank
                | WindowFunc::DenseRank
                | WindowFunc::Count,
                _,
            ) => DataType::Int64,
            (func, arg) => {
                return Err(IrError::type_mismatch(format!(
                    "Unsupported window argument {arg:?} for {func:?}"
                )));
            }
        };
        Ok(Field::new(
            &self.output_name,
            dt,
            self.func.aggregate().is_some() && self.func != WindowFunc::Count,
        ))
    }
}

impl std::fmt::Display for WindowFrameBound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CurrentRow => f.write_str("CURRENT ROW"),
            Self::UnboundedPreceding => f.write_str("UNBOUNDED PRECEDING"),
            Self::UnboundedFollowing => f.write_str("UNBOUNDED FOLLOWING"),
            Self::Preceding(n) => write!(f, "{n} PRECEDING"),
            Self::Following(n) => write!(f, "{n} FOLLOWING"),
        }
    }
}
impl std::fmt::Display for WindowExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fn list<T: std::fmt::Display>(items: &[T]) -> String {
            items
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        }
        let func = match self.func {
            WindowFunc::RowNumber => "ROW_NUMBER",
            WindowFunc::Rank => "RANK",
            WindowFunc::DenseRank => "DENSE_RANK",
            WindowFunc::Sum => "SUM",
            WindowFunc::Avg => "AVG",
            WindowFunc::Min => "MIN",
            WindowFunc::Max => "MAX",
            WindowFunc::Count => "COUNT",
            WindowFunc::Lag => "LAG",
            WindowFunc::Lead => "LEAD",
            WindowFunc::FirstValue => "FIRST_VALUE",
            WindowFunc::LastValue => "LAST_VALUE",
        };
        let args = if self.func == WindowFunc::Count && self.args.is_empty() {
            "*".to_owned()
        } else {
            list(&self.args)
        };
        let mut clauses = Vec::new();
        if !self.partition_by.is_empty() {
            clauses.push(format!("PARTITION BY {}", list(&self.partition_by)));
        }
        if !self.order_by.is_empty() {
            clauses.push(format!("ORDER BY {}", list(&self.order_by)));
        }
        if let Some(frame) = self.frame {
            let units = match frame.units {
                WindowFrameUnits::Rows => "ROWS",
                WindowFrameUnits::Range => "RANGE",
            };
            clauses.push(format!("{units} BETWEEN {} AND {}", frame.start, frame.end));
        }
        write!(f, "{func}({args})")?;
        if let Some(predicate) = &self.filter {
            write!(f, " FILTER (WHERE {predicate})")?;
        }
        write!(f, " OVER ({})", clauses.join(" "))
    }
}
