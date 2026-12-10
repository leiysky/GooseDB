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

use crate::expr::Expr;
use crate::types::ColumnId;
use crate::types::DataType;
use crate::types::Field;
use crate::types::ScalarValue;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    IntDiv,
    Mod,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    And,
    Or,
    BitAnd,
    BitOr,
    BitXor,
    ShiftLeft,
    ShiftRight,
    IsDistinctFrom,
    IsNotDistinctFrom,
}

impl BinaryOp {
    pub fn is_comparison(self) -> bool {
        matches!(
            self,
            BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
        )
    }

    pub fn is_distinct_comparison(self) -> bool {
        matches!(self, Self::IsDistinctFrom | Self::IsNotDistinctFrom)
    }

    pub fn is_arithmetic(self) -> bool {
        matches!(
            self,
            BinaryOp::Add
                | BinaryOp::Sub
                | BinaryOp::Mul
                | BinaryOp::Div
                | BinaryOp::IntDiv
                | BinaryOp::Mod
        )
    }

    pub fn is_bitwise(self) -> bool {
        matches!(
            self,
            Self::BitAnd | Self::BitOr | Self::BitXor | Self::ShiftLeft | Self::ShiftRight
        )
    }

    pub fn is_logical(self) -> bool {
        matches!(self, BinaryOp::And | BinaryOp::Or)
    }

    pub fn flip_comparison(self) -> Option<BinaryOp> {
        match self {
            BinaryOp::Eq => Some(BinaryOp::Eq),
            BinaryOp::NotEq => Some(BinaryOp::NotEq),
            BinaryOp::Lt => Some(BinaryOp::Gt),
            BinaryOp::LtEq => Some(BinaryOp::GtEq),
            BinaryOp::Gt => Some(BinaryOp::Lt),
            BinaryOp::GtEq => Some(BinaryOp::LtEq),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnaryOp {
    Not,
    Neg,
    BitNot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggFunc {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    StddevSamp,
    /// STDDEV_SAMP with exact numeric origins in the partial state.
    StddevSampCentered,
    StddevPop,
    VarSamp,
    VarPop,
    Corr,
    CovarPop,
    CovarSamp,

    AnyValue,
    BoolAnd,
    BoolOr,
    ArgMax,
    ArgMin,
    StringAgg,
    ArrayAgg,
    ApproxCountDistinct,
    Median,
    PercentileCont,
    PercentileDisc,
    Mode,
}

impl AggFunc {
    pub fn accepts_order_by(self) -> bool {
        matches!(
            self,
            Self::ArrayAgg | Self::StringAgg | Self::Mode | Self::PercentileDisc
        )
    }

    pub fn uses_moments(self) -> bool {
        matches!(
            self,
            Self::StddevSampCentered
                | Self::StddevPop
                | Self::VarSamp
                | Self::VarPop
                | Self::Corr
                | Self::CovarPop
                | Self::CovarSamp
        )
    }
    pub fn uses_pairs(self) -> bool {
        matches!(self, Self::Corr | Self::CovarPop | Self::CovarSamp)
    }
    /// Ordered-set aggregates operate on exactly their WITHIN GROUP sort key.
    pub fn valid_ordered_set(self, args: &[Expr], order: &[crate::SortExpr]) -> bool {
        let argc = match self {
            Self::Mode => 1,
            Self::PercentileDisc => 2,
            _ => return true,
        };
        args.len() == argc && matches!(order, [sort] if sort.expr == args[0])
    }

    pub fn is_holistic(self) -> bool {
        matches!(
            self,
            Self::Median | Self::PercentileCont | Self::PercentileDisc | Self::Mode
        )
    }

    pub fn is_extended(self) -> bool {
        !matches!(
            self,
            Self::Count | Self::Sum | Self::Min | Self::Max | Self::Avg | Self::StddevSamp
        )
    }

    pub fn partial_width(self) -> usize {
        if matches!(self, Self::ArgMax | Self::ArgMin | Self::StringAgg) {
            2
        } else {
            1
        }
    }
}

macro_rules! scalar_functions {
    ($($variant:ident => $name:literal),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum ScalarFunc { $($variant),+ }

        impl ScalarFunc {
            /// Every scalar function, in declaration order.
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            pub const fn name(self) -> &'static str {
                match self { $(Self::$variant => $name),+ }
            }

            /// Looks up a canonical IR name, including internal functions.
            pub fn from_name(name: &str) -> Option<Self> {
                match name { $($name => Some(Self::$variant),)+ _ => None }
            }
        }
    };
}

scalar_functions! {
    Upper => "UPPER",
    Lower => "LOWER",
    Length => "LENGTH",
    Abs => "ABS",
    Coalesce => "COALESCE",
    ExtractYear => "EXTRACT_YEAR",
    Substring => "SUBSTRING",
    Concat => "CONCAT",
    ConcatStrict => "||",
    Like => "LIKE",
    Round => "ROUND",
    NullIf => "NULLIF",
    DateAdd => "DATEADD",
    ExtractMonth => "EXTRACT_MONTH",
    ExtractDay => "EXTRACT_DAY",
    ParseJson => "PARSE_JSON",
    TryParseJson => "TRY_PARSE_JSON",
    ToJson => "TO_JSON",
    VariantGet => "VARIANT_GET",
    VariantGetStr => "VARIANT_GET_STR",
    VariantGetField => "VARIANT_GET_FIELD",
    VariantGetFieldStr => "VARIANT_GET_FIELD_STR",
    JsonExtract => "JSON_EXTRACT",
    JsonExtractString => "JSON_EXTRACT_STRING",
    DateParse => "DATE_PARSE",
    FromUnixtime => "FROM_UNIXTIME",
    JsonExtractScalar => "JSON_EXTRACT_SCALAR",
    VariantTypeof => "VARIANT_TYPEOF",
    SamplePriority => "SAMPLE_PRIORITY",
    MakeArray => "MAKE_ARRAY",
    MakeMap => "MAP",
    ArrayElement => "ARRAY_ELEMENT",
    ArraySlice => "ARRAY_SLICE",
    StringSplit => "STRING_SPLIT",
    GenerateSeries => "GENERATE_SERIES",
    Range => "RANGE",
    TypeOf => "TYPEOF",
    DateBin => "DATE_BIN",
    TimeBucket => "TIME_BUCKET",
    ArrayLength => "ARRAY_LENGTH",
    ObjectKeys => "OBJECT_KEYS",
    IsNullValue => "IS_NULL_VALUE",
    DateTrunc => "DATE_TRUNC",
    DateDiff => "DATEDIFF",
    DatePart => "DATE_PART",
    ExtractEpoch => "EXTRACT_EPOCH",
    Strftime => "STRFTIME",
    Strptime => "STRPTIME",
    TryStrptime => "TRY_STRPTIME",
    Trim => "TRIM",
    Ltrim => "LTRIM",
    Rtrim => "RTRIM",
    Replace => "REPLACE",
    SplitPart => "SPLIT_PART",
    StartsWith => "STARTS_WITH",
    EndsWith => "ENDS_WITH",
    Contains => "CONTAINS",
    Strpos => "STRPOS",
    Lpad => "LPAD",
    Rpad => "RPAD",
    Reverse => "REVERSE",
    Left => "LEFT",
    Right => "RIGHT",
    Repeat => "REPEAT",
    ConcatWs => "CONCAT_WS",
    RegexpMatches => "REGEXP_MATCHES",
    RegexpExtract => "REGEXP_EXTRACT",
    RegexpReplace => "REGEXP_REPLACE",
    Floor => "FLOOR",
    Ceil => "CEIL",
    Trunc => "TRUNC",
    Power => "POWER",
    Sqrt => "SQRT",
    Exp => "EXP",
    Ln => "LN",
    Log10 => "LOG10",
    Log2 => "LOG2",
    Sign => "SIGN",
    Greatest => "GREATEST",
    Least => "LEAST",
    Unnest => "UNNEST",
    OctetLength => "OCTET_LENGTH",
    Hex => "HEX",
    Unhex => "UNHEX",
}

macro_rules! expr_bin_methods {
    ($($method:ident => $op:ident),* $(,)?) => {
        impl Expr {
            $(
                pub fn $method(self, other: Expr) -> Expr {
                    binary(self, BinaryOp::$op, other)
                }
            )*
        }
    };
}

macro_rules! expr_arith_ops {
    ($($method:ident, $Trait:ident => $op:ident);* $(;)?) => {
        #[expect(
            clippy::should_implement_trait,
            reason = "Fluent expression builders also implement all five std::ops traits below"
        )]
        impl Expr {
            $(
                pub fn $method(self, other: Expr) -> Expr {
                    binary(self, BinaryOp::$op, other)
                }
            )*
        }

        $(
            impl std::ops::$Trait for Expr {
                type Output = Expr;
                fn $method(self, rhs: Expr) -> Expr {
                    Expr::$method(self, rhs)
                }
            }
        )*
    };
}

impl Expr {
    /// Wraps this expression with an output alias.
    pub fn alias(self, name: impl Into<String>) -> Expr {
        Expr::Alias {
            expr: Box::new(self),
            name: name.into(),
        }
    }
}

expr_bin_methods! {
    eq => Eq,
    neq => NotEq,
    lt => Lt,
    lte => LtEq,
    gt => Gt,
    gte => GtEq,
    and => And,
    or => Or,
}

expr_arith_ops! {
    add, Add => Add;
    sub, Sub => Sub;
    mul, Mul => Mul;
    div, Div => Div;
    rem, Rem => Mod;
}

impl std::ops::Neg for Expr {
    type Output = Expr;
    fn neg(self) -> Expr {
        unary(UnaryOp::Neg, self)
    }
}

pub fn col(name: impl Into<String>) -> Expr {
    col_with_id(ColumnId::UNBOUND, None, name, DataType::Null)
}

pub fn col_typed(qualifier: Option<String>, name: impl Into<String>, data_type: DataType) -> Expr {
    col_with_id(ColumnId::UNBOUND, qualifier, name, data_type)
}

pub fn col_with_id(
    id: ColumnId,
    qualifier: Option<String>,
    name: impl Into<String>,
    data_type: DataType,
) -> Expr {
    Expr::Column {
        id,
        qualifier,
        name: name.into(),
        data_type,
    }
}

pub fn col_ref(field: &Field) -> Expr {
    col_with_id(
        field.column_id(),
        None,
        field.name.clone(),
        field.data_type.clone(),
    )
}

pub fn qualified_col(qualifier: impl Into<String>, name: impl Into<String>) -> Expr {
    col_with_id(
        ColumnId::UNBOUND,
        Some(qualifier.into()),
        name,
        DataType::Null,
    )
}

pub fn lit(val: impl Into<ScalarValue>) -> Expr {
    Expr::Literal(val.into())
}

pub fn binary(left: Expr, op: BinaryOp, right: Expr) -> Expr {
    let data_type = if op.is_comparison() || op.is_logical() || op.is_distinct_comparison() {
        DataType::Boolean
    } else {
        let lt = left.get_type();
        let rt = right.get_type();
        if lt != DataType::Null && rt != DataType::Null {
            crate::decimal::arithmetic_type(&lt, op, &rt).unwrap_or(DataType::Null)
        } else {
            DataType::Null
        }
    };
    Expr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
        data_type,
    }
}

pub fn unary(op: UnaryOp, expr: Expr) -> Expr {
    let data_type = match op {
        UnaryOp::Not => DataType::Boolean,
        UnaryOp::Neg | UnaryOp::BitNot => expr.get_type(),
    };
    Expr::UnaryExpr {
        op,
        expr: Box::new(expr),
        data_type,
    }
}

pub fn cast(expr: Expr, data_type: DataType) -> Expr {
    Expr::Cast {
        expr: Box::new(expr),
        data_type,
    }
}

pub fn try_cast(expr: Expr, data_type: DataType) -> Expr {
    Expr::TryCast {
        expr: Box::new(expr),
        data_type,
    }
}

pub fn alias(expr: Expr, name: impl Into<String>) -> Expr {
    Expr::Alias {
        expr: Box::new(expr),
        name: name.into(),
    }
}

fn agg_expr(func: AggFunc, args: Vec<Expr>, distinct: bool, data_type: DataType) -> Expr {
    Expr::Aggregate {
        func,
        args,
        order_by: Vec::new(),
        distinct,
        filter: None,
        data_type,
    }
}

pub(super) fn sum_output_type(arg_type: DataType) -> DataType {
    match arg_type {
        DataType::Decimal(_, s) => DataType::Decimal(38, s),
        dt if dt.is_signed_integer() => DataType::Int64,
        dt if dt.is_unsigned_integer() => DataType::UInt64,
        DataType::Float32 | DataType::Float64 => DataType::Float64,
        other => other,
    }
}

pub fn sum(expr: Expr) -> Expr {
    let data_type = sum_output_type(expr.get_type());
    agg_expr(AggFunc::Sum, vec![expr], false, data_type)
}

pub fn count(expr: Expr) -> Expr {
    agg_expr(AggFunc::Count, vec![expr], false, DataType::Int64)
}

pub fn count_distinct(expr: Expr) -> Expr {
    agg_expr(AggFunc::Count, vec![expr], true, DataType::Int64)
}

pub fn count_star() -> Expr {
    agg_expr(AggFunc::Count, vec![], false, DataType::Int64)
}

pub fn min(expr: Expr) -> Expr {
    let data_type = expr.get_type();
    agg_expr(AggFunc::Min, vec![expr], false, data_type)
}

pub fn max(expr: Expr) -> Expr {
    let data_type = expr.get_type();
    agg_expr(AggFunc::Max, vec![expr], false, data_type)
}

pub fn avg(expr: Expr) -> Expr {
    agg_expr(AggFunc::Avg, vec![expr], false, DataType::Float64)
}

fn temporal_unit_output(unit: Option<&Expr>, input: DataType) -> DataType {
    if input == DataType::Date32
        && matches!(
            unit,
            Some(Expr::Literal(ScalarValue::Utf8(s)))
                if crate::types::TemporalUnit::parse(s)
                    .is_some_and(crate::types::TemporalUnit::is_calendar)
        )
    {
        DataType::Date32
    } else {
        DataType::TimestampMicros
    }
}

pub(super) fn round_decimal_scale(args: &[Expr], s: i8) -> i8 {
    match args.get(1) {
        None => 0,
        Some(Expr::Literal(ScalarValue::Int64(n))) => (*n).clamp(0, i64::from(s)) as i8,
        Some(Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr,
            ..
        }) if matches!(expr.as_ref(), Expr::Literal(ScalarValue::Int64(_))) => 0,
        _ => s,
    }
}

pub(super) fn scalar_result_type(func: ScalarFunc, args: &[Expr]) -> DataType {
    match func {
        ScalarFunc::Upper
        | ScalarFunc::Lower
        | ScalarFunc::Substring
        | ScalarFunc::Concat
        | ScalarFunc::ConcatStrict
        | ScalarFunc::ToJson
        | ScalarFunc::VariantGetStr
        | ScalarFunc::VariantGetFieldStr
        | ScalarFunc::JsonExtractString
        | ScalarFunc::JsonExtractScalar
        | ScalarFunc::VariantTypeof
        | ScalarFunc::Strftime
        | ScalarFunc::Trim
        | ScalarFunc::Ltrim
        | ScalarFunc::Rtrim
        | ScalarFunc::Replace
        | ScalarFunc::SplitPart
        | ScalarFunc::Lpad
        | ScalarFunc::Rpad
        | ScalarFunc::Left
        | ScalarFunc::Right
        | ScalarFunc::Reverse
        | ScalarFunc::Repeat
        | ScalarFunc::ConcatWs
        | ScalarFunc::RegexpExtract
        | ScalarFunc::RegexpReplace
        | ScalarFunc::TypeOf
        | ScalarFunc::Hex => DataType::Utf8,
        ScalarFunc::Unhex => DataType::Binary,
        ScalarFunc::Unnest
        | ScalarFunc::ParseJson
        | ScalarFunc::TryParseJson
        | ScalarFunc::VariantGet
        | ScalarFunc::VariantGetField
        | ScalarFunc::JsonExtract
        | ScalarFunc::ArrayElement
        | ScalarFunc::ArraySlice
        | ScalarFunc::StringSplit
        | ScalarFunc::GenerateSeries
        | ScalarFunc::Range
        | ScalarFunc::MakeMap
        | ScalarFunc::MakeArray
        | ScalarFunc::ObjectKeys => DataType::Variant,
        ScalarFunc::SamplePriority
        | ScalarFunc::ArrayLength
        | ScalarFunc::DateDiff
        | ScalarFunc::DatePart
        | ScalarFunc::Strpos => DataType::Int64,
        ScalarFunc::Length
        | ScalarFunc::OctetLength
        | ScalarFunc::ExtractYear
        | ScalarFunc::ExtractMonth
        | ScalarFunc::ExtractDay
        | ScalarFunc::Sign => DataType::Int32,
        ScalarFunc::Like
        | ScalarFunc::IsNullValue
        | ScalarFunc::StartsWith
        | ScalarFunc::EndsWith
        | ScalarFunc::Contains
        | ScalarFunc::RegexpMatches => DataType::Boolean,
        ScalarFunc::ExtractEpoch
        | ScalarFunc::Power
        | ScalarFunc::Sqrt
        | ScalarFunc::Exp
        | ScalarFunc::Ln
        | ScalarFunc::Log10
        | ScalarFunc::Log2 => DataType::Float64,
        ScalarFunc::Strptime
        | ScalarFunc::TryStrptime
        | ScalarFunc::DateParse
        | ScalarFunc::FromUnixtime => DataType::TimestampMicros,
        ScalarFunc::DateBin => DataType::TimestampMicros,
        ScalarFunc::TimeBucket
            if args
                .get(3)
                .is_some_and(|origin| origin.get_type() == DataType::TimestampMicros) =>
        {
            DataType::TimestampMicros
        }
        ScalarFunc::TimeBucket => temporal_unit_output(
            args.first(),
            args.get(2).map_or(DataType::Null, Expr::get_type),
        ),
        ScalarFunc::DateAdd | ScalarFunc::DateTrunc => {
            let input = if func == ScalarFunc::DateAdd { 2 } else { 1 };
            temporal_unit_output(
                args.first(),
                args.get(input).map_or(DataType::Null, Expr::get_type),
            )
        }
        ScalarFunc::Abs | ScalarFunc::NullIf => {
            args.first().map(Expr::get_type).unwrap_or(DataType::Null)
        }
        ScalarFunc::Floor | ScalarFunc::Ceil | ScalarFunc::Trunc => {
            match args.first().map(Expr::get_type) {
                Some(DataType::Decimal(p, _)) => DataType::Decimal(p, 0),
                Some(dt) => dt,
                None => DataType::Null,
            }
        }
        ScalarFunc::Greatest | ScalarFunc::Least => args
            .iter()
            .map(Expr::get_type)
            .find(|t| *t != DataType::Null)
            .unwrap_or(DataType::Null),
        ScalarFunc::Round => match args.first().map(Expr::get_type) {
            Some(DataType::Decimal(p, s)) => DataType::Decimal(p, round_decimal_scale(args, s)),
            Some(dt) => dt,
            None => DataType::Null,
        },
        ScalarFunc::Coalesce => {
            let mut out = DataType::Null;
            for a in args {
                let t = a.get_type();
                if t != DataType::Null {
                    out = if out == DataType::Null {
                        t
                    } else {
                        DataType::super_type(&out, &t).unwrap_or(DataType::Null)
                    };
                }
            }
            out
        }
    }
}

pub fn scalar_fn(func: ScalarFunc, args: Vec<Expr>) -> Expr {
    Expr::ScalarFunction {
        data_type: scalar_result_type(func, &args),
        func,
        args,
    }
}

pub fn is_null(expr: Expr) -> Expr {
    Expr::IsNull(Box::new(expr))
}

pub fn is_not_null(expr: Expr) -> Expr {
    Expr::IsNotNull(Box::new(expr))
}

pub fn split_conjunction(expr: Expr) -> Vec<Expr> {
    let mut out = Vec::new();
    #[stacksafe::stacksafe]
    fn go(mut e: Expr, out: &mut Vec<Expr>) {
        match &mut e {
            Expr::BinaryExpr {
                left,
                op: BinaryOp::And,
                right,
                ..
            } => {
                let l = left.take();
                let r = right.take();
                go(l, out);
                go(r, out);
            }
            _ => out.push(e),
        }
    }
    go(expr, &mut out);
    out
}

pub fn combine_conjunction(exprs: Vec<Expr>) -> Option<Expr> {
    exprs.into_iter().reduce(|acc, e| acc.and(e))
}

macro_rules! scalar_from {
    ($($ty:ty => $variant:ident),* $(,)?) => {
        $(
            impl From<$ty> for ScalarValue {
                fn from(v: $ty) -> Self {
                    ScalarValue::$variant(v)
                }
            }
        )*
    };
}

scalar_from! {
    bool => Boolean,
    i32 => Int32,
    i64 => Int64,
    i8 => Int8,
    i16 => Int16,
    u8 => UInt8,
    u16 => UInt16,
    u32 => UInt32,
    u64 => UInt64,
    Vec<u8> => Binary,
    f32 => Float32,
    f64 => Float64,
    String => Utf8,
}

impl From<&str> for ScalarValue {
    fn from(v: &str) -> Self {
        ScalarValue::Utf8(v.to_string())
    }
}
