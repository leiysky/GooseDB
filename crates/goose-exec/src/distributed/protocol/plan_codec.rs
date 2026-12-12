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

use goose_ir::AggFunc;
use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ParquetEncoderProfile;
use goose_ir::Partitioning;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SetOp;
use goose_ir::SinkFormat;
use goose_ir::SinkOptions;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::UnaryOp;
use goose_ir::WindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFrameBound;
use goose_ir::WindowFrameUnits;
use goose_ir::WindowFunc;

use super::buf::BufReader;
use super::buf::BufWriter;
use super::wire::KeyRange;
use crate::ProfileHashAggMode;
use crate::ProfileOperatorKind;
use crate::ProfileRuntimeFilterMeta;
use crate::distributed::DistributedError;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::MetricsSnapshot;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalCteDef;
use crate::planner::PhysicalPlan;

macro_rules! tagged_codec {
    ($enc:ident, $dec:ident, $ty:path, $label:expr, { $($tag:expr => $variant:path),+ $(,)? }) => {
        fn $enc(value: &$ty) -> u8 {
            match value {
                $($variant => $tag,)+
            }
        }
        fn $dec(tag: u8) -> exn::Result<$ty, DistributedError> {
            match tag {
                $($tag => Ok($variant),)+
                other => Err(exn::Exn::new(DistributedError::data_corruption(format!(
                    "Unknown {} tag {other}",
                    $label
                )))),
            }
        }
    };
}

tagged_codec!(encode_binary_op, decode_binary_op, BinaryOp, "BinaryOp", {
    0 => BinaryOp::Add,
    1 => BinaryOp::Sub,
    2 => BinaryOp::Mul,
    3 => BinaryOp::Div,
    4 => BinaryOp::Mod,
    5 => BinaryOp::Eq,
    6 => BinaryOp::NotEq,
    7 => BinaryOp::Lt,
    8 => BinaryOp::LtEq,
    9 => BinaryOp::Gt,
    10 => BinaryOp::GtEq,
    11 => BinaryOp::And,
    12 => BinaryOp::Or,
    13 => BinaryOp::BitAnd,
    14 => BinaryOp::BitOr,
    15 => BinaryOp::BitXor,
    16 => BinaryOp::ShiftLeft,
    17 => BinaryOp::ShiftRight,
    18 => BinaryOp::IsDistinctFrom,
    19 => BinaryOp::IsNotDistinctFrom,
    20 => BinaryOp::IntDiv,
});

tagged_codec!(encode_unary_op, decode_unary_op, UnaryOp, "UnaryOp", {
    0 => UnaryOp::Not,
    1 => UnaryOp::Neg,
    2 => UnaryOp::BitNot,
});

tagged_codec!(encode_asof_join_type, decode_asof_join_type, AsofJoinType, "AsofJoinType", {
    0 => AsofJoinType::Inner,
    1 => AsofJoinType::Left,
});

tagged_codec!(encode_asof_match_op, decode_asof_match_op, AsofMatchOp, "AsofMatchOp", {
    0 => AsofMatchOp::GtEq,
    1 => AsofMatchOp::Gt,
    2 => AsofMatchOp::LtEq,
    3 => AsofMatchOp::Lt,
});

tagged_codec!(encode_agg_func, decode_agg_func, AggFunc, "AggFunc", {
    0 => AggFunc::Count,
    1 => AggFunc::Sum,
    2 => AggFunc::Min,
    3 => AggFunc::Max,
    4 => AggFunc::Avg,
    5 => AggFunc::StddevSamp,
    6 => AggFunc::AnyValue,
    7 => AggFunc::BoolAnd,
    8 => AggFunc::BoolOr,
    9 => AggFunc::ArgMax,
    10 => AggFunc::ArgMin,
    11 => AggFunc::StringAgg,
    12 => AggFunc::ArrayAgg,
    13 => AggFunc::ApproxCountDistinct,
    14 => AggFunc::Median,
    15 => AggFunc::PercentileCont,
    22 => AggFunc::Mode,
    23 => AggFunc::PercentileDisc,
    24 => AggFunc::StddevSampCentered,
    16 => AggFunc::StddevPop,
    17 => AggFunc::VarSamp,
    18 => AggFunc::VarPop,
    19 => AggFunc::Corr,
    20 => AggFunc::CovarPop,
    21 => AggFunc::CovarSamp,

});

tagged_codec!(encode_scalar_func, decode_scalar_func, ScalarFunc, "ScalarFunc", {
    0 => ScalarFunc::Upper,
    1 => ScalarFunc::Lower,
    2 => ScalarFunc::Length,
    3 => ScalarFunc::Abs,
    4 => ScalarFunc::Coalesce,
    5 => ScalarFunc::ExtractYear,
    6 => ScalarFunc::Substring,
    7 => ScalarFunc::Concat,
    8 => ScalarFunc::ConcatStrict,
    9 => ScalarFunc::Like,
    10 => ScalarFunc::Round,
    11 => ScalarFunc::NullIf,
    12 => ScalarFunc::DateAdd,
    13 => ScalarFunc::ExtractMonth,
    14 => ScalarFunc::ExtractDay,
    15 => ScalarFunc::ParseJson,
    16 => ScalarFunc::TryParseJson,
    17 => ScalarFunc::ToJson,
    18 => ScalarFunc::VariantGet,
    19 => ScalarFunc::VariantGetStr,
    20 => ScalarFunc::VariantGetField,
    21 => ScalarFunc::VariantGetFieldStr,
    22 => ScalarFunc::JsonExtract,
    23 => ScalarFunc::JsonExtractString,
    24 => ScalarFunc::VariantTypeof,
    25 => ScalarFunc::ArrayLength,
    26 => ScalarFunc::ObjectKeys,
    27 => ScalarFunc::IsNullValue,
    28 => ScalarFunc::DateTrunc,
    29 => ScalarFunc::DateDiff,
    30 => ScalarFunc::DatePart,
    31 => ScalarFunc::ExtractEpoch,
    32 => ScalarFunc::Strftime,
    33 => ScalarFunc::Strptime,
    34 => ScalarFunc::TryStrptime,
    35 => ScalarFunc::Trim,
    36 => ScalarFunc::Ltrim,
    37 => ScalarFunc::Rtrim,
    38 => ScalarFunc::Replace,
    39 => ScalarFunc::SplitPart,
    40 => ScalarFunc::StartsWith,
    41 => ScalarFunc::EndsWith,
    42 => ScalarFunc::Contains,
    43 => ScalarFunc::Strpos,
    44 => ScalarFunc::Lpad,
    45 => ScalarFunc::Rpad,
    46 => ScalarFunc::Reverse,
    47 => ScalarFunc::Repeat,
    48 => ScalarFunc::ConcatWs,
    49 => ScalarFunc::RegexpMatches,
    50 => ScalarFunc::RegexpExtract,
    51 => ScalarFunc::RegexpReplace,
    52 => ScalarFunc::Floor,
    53 => ScalarFunc::Ceil,
    54 => ScalarFunc::Power,
    55 => ScalarFunc::Sqrt,
    56 => ScalarFunc::Exp,
    57 => ScalarFunc::Ln,
    58 => ScalarFunc::Log10,
    59 => ScalarFunc::Log2,
    60 => ScalarFunc::Sign,
    61 => ScalarFunc::Greatest,
    62 => ScalarFunc::Least,
    63 => ScalarFunc::Unnest,
    64 => ScalarFunc::OctetLength,
    65 => ScalarFunc::Hex,
    66 => ScalarFunc::Unhex,
    67 => ScalarFunc::DateParse,
    68 => ScalarFunc::FromUnixtime,
    69 => ScalarFunc::JsonExtractScalar,
    70 => ScalarFunc::MakeArray,
    71 => ScalarFunc::SamplePriority,
    72 => ScalarFunc::ArrayElement,
    73 => ScalarFunc::ArraySlice,
    74 => ScalarFunc::StringSplit,
    75 => ScalarFunc::GenerateSeries,
    76 => ScalarFunc::TypeOf,
    77 => ScalarFunc::DateBin,
    78 => ScalarFunc::TimeBucket,
    79 => ScalarFunc::Range,
    80 => ScalarFunc::MakeMap,
    81 => ScalarFunc::Trunc,
    82 => ScalarFunc::Left,
    83 => ScalarFunc::Right,
});

tagged_codec!(encode_window_func, decode_window_func, WindowFunc, "window function", {
    0 => WindowFunc::RowNumber,
    1 => WindowFunc::Rank,
    2 => WindowFunc::DenseRank,
    3 => WindowFunc::Sum,
    4 => WindowFunc::Avg,
    5 => WindowFunc::Min,
    6 => WindowFunc::Max,
    7 => WindowFunc::Count,
    8 => WindowFunc::Lag,
    9 => WindowFunc::Lead,
    10 => WindowFunc::FirstValue,
    11 => WindowFunc::LastValue,
});

tagged_codec!(encode_join_type, decode_join_type, JoinType, "JoinType", {
    0 => JoinType::Inner,
    1 => JoinType::Left,
    2 => JoinType::Right,
    3 => JoinType::Cross,
    4 => JoinType::LeftSemi,
    5 => JoinType::LeftAnti,
    6 => JoinType::Full,
    7 => JoinType::LeftMark,
    8 => JoinType::LeftMarkIn,
    9 => JoinType::Single,
    10 => JoinType::RightSemi,
});

tagged_codec!(encode_sink_write_mode, decode_sink_write_mode, SinkWriteMode, "SinkWriteMode", {
    0 => SinkWriteMode::Overwrite,
    1 => SinkWriteMode::Append,
    2 => SinkWriteMode::ErrorIfExists,
});

tagged_codec!(
    encode_parquet_profile,
    decode_parquet_profile,
    ParquetEncoderProfile,
    "ParquetEncoderProfile",
    {
        0 => ParquetEncoderProfile::FastQuery,
        1 => ParquetEncoderProfile::Balanced,
        2 => ParquetEncoderProfile::CompactArchive,
    }
);

pub fn encode_datatype(w: &mut BufWriter, dt: &DataType) {
    let tag = match dt {
        DataType::Boolean => 0,
        DataType::Int32 => 1,
        DataType::Int64 => 2,
        DataType::Float32 => 3,
        DataType::Float64 => 4,
        DataType::Utf8 => 5,
        DataType::Date32 => 6,
        DataType::TimestampMicros => 7,
        DataType::Decimal(p, s) => {
            w.buf.extend_from_slice(&[9, *p, *s as u8]);
            return;
        }
        DataType::Variant => 10,
        DataType::Int8 => 11,
        DataType::Int16 => 12,
        DataType::UInt8 => 13,
        DataType::UInt16 => 14,
        DataType::UInt32 => 15,
        DataType::UInt64 => 16,
        DataType::Binary => 17,
        DataType::Null => 8,
    };
    w.u8(tag);
}

pub fn decode_datatype(r: &mut BufReader) -> exn::Result<DataType, DistributedError> {
    match r.u8()? {
        0 => Ok(DataType::Boolean),
        1 => Ok(DataType::Int32),
        2 => Ok(DataType::Int64),
        3 => Ok(DataType::Float32),
        4 => Ok(DataType::Float64),
        5 => Ok(DataType::Utf8),
        6 => Ok(DataType::Date32),
        7 => Ok(DataType::TimestampMicros),
        9 => goose_ir::decimal::decimal_type(r.u8()?.into(), r.u8()?.into())
            .map_err(|e| exn::Exn::new(DistributedError::data_corruption(e.to_string()))),
        10 => Ok(DataType::Variant),
        11 => Ok(DataType::Int8),
        12 => Ok(DataType::Int16),
        13 => Ok(DataType::UInt8),
        14 => Ok(DataType::UInt16),
        15 => Ok(DataType::UInt32),
        16 => Ok(DataType::UInt64),
        17 => Ok(DataType::Binary),
        8 => Ok(DataType::Null),
        t => Err(exn::Exn::new(DistributedError::data_corruption(format!(
            "Unknown DataType tag {t}"
        )))),
    }
}

pub fn encode_schema(w: &mut BufWriter, s: &Schema) {
    w.write_slice(&s.fields, |w, f| {
        w.str(&f.name);
        encode_datatype(w, &f.data_type);
        w.bool(f.nullable);
        w.write_opt(f.id, |w, id| w.u32(id.0));
        w.opt_str(f.qualifier.as_deref());
    });
}

pub fn decode_schema(r: &mut BufReader) -> exn::Result<Schema, DistributedError> {
    let fields = r.read_vec(|r| {
        let name = r.str()?;
        let dt = decode_datatype(r)?;
        let nullable = r.bool()?;
        let mut field = Field::new(name, dt, nullable);
        if let Some(id) = r.read_opt(BufReader::u32)? {
            field = field.with_id(goose_ir::ColumnId(id));
        }
        if let Some(qualifier) = r.opt_str()? {
            field = field.with_qualifier(qualifier);
        }
        Ok(field)
    })?;
    Ok(Schema::new(fields))
}

pub fn encode_scalar(w: &mut BufWriter, sv: &ScalarValue) {
    match sv {
        ScalarValue::Decimal128(v, p, s) => {
            w.buf.extend_from_slice(&[9, *p, *s as u8]);
            w.buf.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::Boolean(v) => {
            w.u8(0);
            w.bool(*v);
        }
        ScalarValue::Int32(v) => {
            w.u8(1);
            w.i32(*v);
        }
        ScalarValue::Int64(v) => {
            w.u8(2);
            w.i64(*v);
        }
        ScalarValue::Float32(v) => {
            w.u8(3);
            w.f32(*v);
        }
        ScalarValue::Float64(v) => {
            w.u8(4);
            w.f64(*v);
        }
        ScalarValue::Utf8(v) => {
            w.u8(5);
            w.str(v);
        }
        ScalarValue::Date32(v) => {
            w.u8(6);
            w.i32(*v);
        }
        ScalarValue::TimestampMicros(v) => {
            w.u8(7);
            w.i64(*v);
        }
        ScalarValue::Null(dt) => {
            w.u8(8);
            encode_datatype(w, dt);
        }
        ScalarValue::Int8(v) => {
            w.u8(11);
            w.u8(*v as u8);
        }
        ScalarValue::Int16(v) => {
            w.u8(12);
            w.u16(*v as u16);
        }
        ScalarValue::UInt8(v) => {
            w.u8(13);
            w.u8(*v);
        }
        ScalarValue::UInt16(v) => {
            w.u8(14);
            w.u16(*v);
        }
        ScalarValue::UInt32(v) => {
            w.u8(15);
            w.u32(*v);
        }
        ScalarValue::UInt64(v) => {
            w.u8(16);
            w.u64(*v);
        }
        ScalarValue::Binary(v) => {
            w.u8(17);
            w.bytes(v);
        }
        ScalarValue::Variant(v) => {
            w.u8(10);
            w.bytes(v.as_bytes());
        }
    }
}

pub fn decode_scalar(r: &mut BufReader) -> exn::Result<ScalarValue, DistributedError> {
    match r.u8()? {
        0 => Ok(ScalarValue::Boolean(r.bool()?)),
        1 => Ok(ScalarValue::Int32(r.i32()?)),
        2 => Ok(ScalarValue::Int64(r.i64()?)),
        3 => Ok(ScalarValue::Float32(r.f32()?)),
        4 => Ok(ScalarValue::Float64(r.f64()?)),
        5 => Ok(ScalarValue::Utf8(r.str()?)),
        6 => Ok(ScalarValue::Date32(r.i32()?)),
        7 => Ok(ScalarValue::TimestampMicros(r.i64()?)),
        9 => {
            let p = r.u8()?;
            let s = r.u8()? as i8;
            goose_ir::decimal::checked(i128::from_le_bytes(r.take(16)?.try_into().unwrap()), p, s)
                .map_err(|e| exn::Exn::new(DistributedError::data_corruption(e.to_string())))
        }
        11 => Ok(ScalarValue::Int8(r.u8()? as i8)),
        12 => Ok(ScalarValue::Int16(r.u16()? as i16)),
        13 => Ok(ScalarValue::UInt8(r.u8()?)),
        14 => Ok(ScalarValue::UInt16(r.u16()?)),
        15 => Ok(ScalarValue::UInt32(r.u32()?)),
        16 => Ok(ScalarValue::UInt64(r.u64()?)),
        17 => Ok(ScalarValue::Binary(r.bytes()?)),
        10 => {
            let len = r.u32()? as usize;
            let bytes = r.take(len)?;
            let val = goose_ir::VariantValue::from_bytes(bytes)
                .map_err(|e| exn::Exn::new(DistributedError::data_corruption(e.to_string())))?;
            val.as_ref()
                .validate_deep()
                .map_err(|e| exn::Exn::new(DistributedError::data_corruption(e.to_string())))?;
            Ok(ScalarValue::Variant(val))
        }
        8 => Ok(ScalarValue::Null(decode_datatype(r)?)),
        t => Err(exn::Exn::new(DistributedError::data_corruption(format!(
            "Unknown scalar tag {t}"
        )))),
    }
}

#[stacksafe::stacksafe]
pub fn encode_expr(w: &mut BufWriter, e: &Expr) {
    match e {
        Expr::Column {
            id,
            qualifier,
            name,
            data_type,
        } => {
            w.u8(0);
            w.u32(id.0);
            w.opt_str(qualifier.as_deref());
            w.str(name);
            encode_datatype(w, data_type);
        }
        Expr::Literal(sv) => {
            w.u8(1);
            encode_scalar(w, sv);
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            w.u8(2);
            encode_expr(w, left);
            w.u8(encode_binary_op(op));
            encode_expr(w, right);
            encode_datatype(w, data_type);
        }
        Expr::UnaryExpr {
            op,
            expr,
            data_type,
        } => {
            w.u8(3);
            w.u8(encode_unary_op(op));
            encode_expr(w, expr);
            encode_datatype(w, data_type);
        }
        Expr::Cast { expr, data_type } => {
            w.u8(4);
            encode_expr(w, expr);
            encode_datatype(w, data_type);
        }
        Expr::TryCast { expr, data_type } => {
            w.u8(14);
            encode_expr(w, expr);
            encode_datatype(w, data_type);
        }
        Expr::Try(expr) => {
            w.u8(15);
            encode_expr(w, expr);
        }
        Expr::Alias { expr, name } => {
            w.u8(5);
            encode_expr(w, expr);
            w.str(name);
        }
        Expr::Aggregate {
            order_by,
            func,
            args,
            distinct,
            filter,
            data_type,
        } => {
            w.u8(6);
            w.u8(encode_agg_func(func)
                | if filter.is_some() { 0x80 } else { 0 }
                | if order_by.is_empty() { 0 } else { 0x40 });
            w.bool(*distinct);
            w.write_slice(args, encode_expr);
            encode_datatype(w, data_type);
            if let Some(predicate) = filter {
                encode_expr(w, predicate);
            }
            if !order_by.is_empty() {
                encode_sort_exprs(w, order_by);
            }
        }
        Expr::ScalarFunction {
            func,
            args,
            data_type,
        } => {
            w.u8(7);
            w.u8(encode_scalar_func(func));
            w.write_slice(args, encode_expr);
            encode_datatype(w, data_type);
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            data_type,
        } => {
            w.u8(8);
            w.write_opt(operand.as_deref(), encode_expr);
            w.write_slice(when_then, |w, (we, te)| {
                encode_expr(w, we);
                encode_expr(w, te);
            });
            w.write_opt(else_expr.as_deref(), encode_expr);
            encode_datatype(w, data_type);
        }
        Expr::IsNull(e) => {
            w.u8(9);
            encode_expr(w, e);
        }
        Expr::IsNotNull(e) => {
            w.u8(10);
            encode_expr(w, e);
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            w.u8(11);
            encode_expr(w, expr);
            w.bool(*negated);
            encode_expr(w, low);
            encode_expr(w, high);
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            w.u8(12);
            encode_expr(w, expr);
            w.bool(*negated);
            w.write_slice(list, encode_expr);
        }
        // The physical planner rejects subqueries that could not be decorrelated.
        Expr::OuterColumn { .. }
        | Expr::Grouping(_)
        | Expr::WindowFunction(_)
        | Expr::ScalarSubquery(_)
        | Expr::InSubquery { .. }
        | Expr::Exists { .. } => w.u8(255),
        Expr::Wildcard { qualifier } => {
            w.u8(13);
            w.opt_str(qualifier.as_deref());
        }
    }
}

/// Every recursive codec entry grows the stack on demand. The nesting limit bounds how deep a
/// peer can recurse, but each level of the plan decoder needs a large frame in unoptimized
/// builds, so a plan at the limit would otherwise overflow an RPC thread's stack.
#[stacksafe::stacksafe]
pub fn decode_expr(r: &mut BufReader) -> exn::Result<Expr, DistributedError> {
    r.descend(decode_expr_body)
}

fn decode_expr_body(r: &mut BufReader) -> exn::Result<Expr, DistributedError> {
    match r.u8()? {
        0 => Ok(Expr::Column {
            id: goose_ir::ColumnId(r.u32()?),
            qualifier: r.opt_str()?,
            name: r.str()?,
            data_type: decode_datatype(r)?,
        }),
        1 => Ok(Expr::Literal(decode_scalar(r)?)),
        2 => {
            let left = decode_expr(r)?;
            let op = decode_binary_op(r.u8()?)?;
            let right = decode_expr(r)?;
            let data_type = decode_datatype(r)?;
            Ok(Expr::BinaryExpr {
                left: Box::new(left),
                op,
                right: Box::new(right),
                data_type,
            })
        }
        3 => Ok(Expr::UnaryExpr {
            op: decode_unary_op(r.u8()?)?,
            expr: Box::new(decode_expr(r)?),
            data_type: decode_datatype(r)?,
        }),
        4 => Ok(Expr::Cast {
            expr: Box::new(decode_expr(r)?),
            data_type: decode_datatype(r)?,
        }),
        5 => Ok(Expr::Alias {
            expr: Box::new(decode_expr(r)?),
            name: r.str()?,
        }),
        6 => {
            let raw = r.u8()?;
            let func = decode_agg_func(raw & 0x3f)?;
            let distinct = r.bool()?;
            let args = r.read_vec(decode_expr)?;
            let data_type = decode_datatype(r)?;
            let filter = if raw & 0x80 != 0 {
                Some(Box::new(decode_expr(r)?))
            } else {
                None
            };
            if raw & 0x40 != 0 && (distinct || !func.accepts_order_by()) {
                exn::bail!(DistributedError::data_corruption(
                    "Invalid ordered aggregate"
                ));
            }
            let order_by = if raw & 0x40 != 0 {
                decode_sort_exprs(r)?
            } else {
                Vec::new()
            };
            if !func.valid_ordered_set(&args, &order_by) {
                exn::bail!(DistributedError::data_corruption(
                    "Invalid ordered-set aggregate"
                ));
            }
            Ok(Expr::Aggregate {
                order_by,
                func,
                args,
                distinct,
                filter,
                data_type,
            })
        }
        7 => Ok(Expr::ScalarFunction {
            func: decode_scalar_func(r.u8()?)?,
            args: r.read_vec(decode_expr)?,
            data_type: decode_datatype(r)?,
        }),
        8 => Ok(Expr::Case {
            operand: r.read_opt(|r| Ok(Box::new(decode_expr(r)?)))?,
            when_then: r.read_vec(|r| Ok((decode_expr(r)?, decode_expr(r)?)))?,
            else_expr: r.read_opt(|r| Ok(Box::new(decode_expr(r)?)))?,
            data_type: decode_datatype(r)?,
        }),
        9 => Ok(Expr::IsNull(Box::new(decode_expr(r)?))),
        10 => Ok(Expr::IsNotNull(Box::new(decode_expr(r)?))),
        11 => Ok(Expr::Between {
            expr: Box::new(decode_expr(r)?),
            negated: r.bool()?,
            low: Box::new(decode_expr(r)?),
            high: Box::new(decode_expr(r)?),
        }),
        12 => Ok(Expr::InList {
            expr: Box::new(decode_expr(r)?),
            negated: r.bool()?,
            list: r.read_vec(decode_expr)?,
        }),
        13 => Ok(Expr::Wildcard {
            qualifier: r.opt_str()?,
        }),
        14 => Ok(Expr::TryCast {
            expr: Box::new(decode_expr(r)?),
            data_type: decode_datatype(r)?,
        }),
        15 => Ok(Expr::Try(Box::new(decode_expr(r)?))),
        255 => Err(exn::Exn::new(DistributedError::data_corruption(
            "Unresolved subquery in physical expression",
        ))),
        t => Err(exn::Exn::new(DistributedError::data_corruption(format!(
            "Unknown Expr tag {t}"
        )))),
    }
}

pub fn encode_partitioning(w: &mut BufWriter, p: &Partitioning) {
    match p {
        Partitioning::Single => w.u8(0),
        Partitioning::RoundRobin(n) => {
            w.u8(1);
            w.u32(*n as u32);
        }
        Partitioning::Hash(exprs, n) => {
            w.u8(2);
            w.write_slice(exprs, encode_expr);
            w.u32(*n as u32);
        }
        Partitioning::Broadcast => w.u8(3),
    }
}

pub fn decode_partitioning(r: &mut BufReader) -> exn::Result<Partitioning, DistributedError> {
    match r.u8()? {
        0 => Ok(Partitioning::Single),
        1 => Ok(Partitioning::RoundRobin(r.u32()? as usize)),
        2 => {
            let exprs = r.read_vec(decode_expr)?;
            let n = r.u32()? as usize;
            Ok(Partitioning::Hash(exprs, n))
        }
        3 => Ok(Partitioning::Broadcast),
        t => Err(exn::Exn::new(DistributedError::data_corruption(format!(
            "Unknown Partitioning tag {t}"
        )))),
    }
}

fn encode_sort_exprs(w: &mut BufWriter, exprs: &[SortExpr]) {
    w.write_slice(exprs, |w, s| {
        encode_expr(w, &s.expr);
        w.bool(s.asc);
        w.bool(s.nulls_first);
    });
}

fn decode_sort_exprs(r: &mut BufReader) -> exn::Result<Vec<SortExpr>, DistributedError> {
    r.read_vec(|r| Ok(SortExpr::new(decode_expr(r)?, r.bool()?, r.bool()?)))
}

fn encode_window(w: &mut BufWriter, e: &WindowExpr) {
    let tag = encode_window_func(&e.func);
    w.u8(tag | if e.filter.is_some() { 0x80 } else { 0 });
    w.str(&e.output_name);
    for exprs in [&e.args, &e.partition_by] {
        w.write_slice(exprs, encode_expr);
    }
    encode_sort_exprs(w, &e.order_by);
    w.write_opt(e.frame, |w, f| {
        w.bool(f.units == WindowFrameUnits::Rows);
        for b in [f.start, f.end] {
            match b {
                WindowFrameBound::UnboundedPreceding => w.u8(0),
                WindowFrameBound::Preceding(n) => {
                    w.u8(1);
                    w.u64(n);
                }
                WindowFrameBound::CurrentRow => w.u8(2),
                WindowFrameBound::Following(n) => {
                    w.u8(3);
                    w.u64(n);
                }
                WindowFrameBound::UnboundedFollowing => w.u8(4),
            }
        }
    });
    encode_datatype(w, &e.data_type);
    if let Some(predicate) = &e.filter {
        encode_expr(w, predicate);
    }
}

fn decode_window(r: &mut BufReader) -> exn::Result<WindowExpr, DistributedError> {
    let raw = r.u8()?;
    let func = decode_window_func(raw & 0x7f)?;
    let output_name = r.str()?;
    let args = r.read_vec(decode_expr)?;
    let partition_by = r.read_vec(decode_expr)?;
    let order_by = decode_sort_exprs(r)?;
    let frame = r.read_opt(|r| {
        let units = if r.bool()? {
            WindowFrameUnits::Rows
        } else {
            WindowFrameUnits::Range
        };
        let mut bound = || {
            Ok::<_, exn::Exn<DistributedError>>(match r.u8()? {
                0 => WindowFrameBound::UnboundedPreceding,
                1 => WindowFrameBound::Preceding(r.u64()?),
                2 => WindowFrameBound::CurrentRow,
                3 => WindowFrameBound::Following(r.u64()?),
                4 => WindowFrameBound::UnboundedFollowing,
                t => {
                    return Err(exn::Exn::new(DistributedError::data_corruption(format!(
                        "Unknown window bound tag {t}"
                    ))));
                }
            })
        };
        Ok(WindowFrame {
            units,
            start: bound()?,
            end: bound()?,
        })
    })?;
    let data_type = decode_datatype(r)?;
    let filter = if raw & 0x80 != 0 {
        Some(Box::new(decode_expr(r)?))
    } else {
        None
    };
    Ok(WindowExpr {
        func,
        output_name,
        args,
        partition_by,
        order_by,
        frame,
        filter,
        data_type,
    })
}

/// Scan memberships are bounded like the exchange summaries they come from:
/// one per column, at most `MAX_FILTER_KEYS`, sharing `MAX_WORDS` words.
fn decode_scan_key_sets(
    r: &mut BufReader<'_>,
    schema: &Schema,
) -> exn::Result<Vec<goose_ir::ScanKeySet>, DistributedError> {
    let invalid = || DistributedError::data_corruption("Invalid integer scan membership");
    let n = r.collection_len()?;
    if n > KeyRange::MAX_FILTER_KEYS {
        return Err(invalid().into());
    }
    let mut sets: Vec<goose_ir::ScanKeySet> = Vec::with_capacity(n);
    let mut total_words = 0usize;
    for _ in 0..n {
        let slot = r.u32()? as usize;
        let base = r.i64()?;
        let max = r.i64()?;
        let is_bloom = r.bool()?;
        let words = super::wire::read_key_words(r)?;
        let span = KeyRange::word_count(base, max);
        let len = words.len() as u64;
        total_words = total_words.saturating_add(words.len());
        let shape = if is_bloom {
            len.is_power_of_two()
        } else {
            len == span || len < span && len.is_power_of_two()
        };
        if base > max
            || base & 63 != 0
            || !shape
            || total_words > KeyRange::MAX_WORDS
            || sets.iter().any(|set| set.slot == slot)
            || !schema.fields.get(slot).is_some_and(|f| match f.data_type {
                DataType::Int32 => i32::try_from(base).is_ok() && i32::try_from(max).is_ok(),
                DataType::Int64 => true,
                _ => false,
            })
        {
            return Err(invalid().into());
        }
        sets.push(goose_ir::ScanKeySet {
            slot,
            base,
            max,
            is_bloom,
            words: std::sync::Arc::new(words),
        });
    }
    Ok(sets)
}

#[stacksafe::stacksafe]
pub fn encode_physical_plan(w: &mut BufWriter, plan: &PhysicalPlan) {
    match plan {
        PhysicalPlan::Scan { spec } => {
            w.u8(0);
            w.str(&spec.table_name);
            encode_schema(w, &spec.schema);
            w.write_opt(spec.projection.as_deref(), |w, idxs| {
                w.write_slice(idxs, |w, &i| w.u32(i as u32));
            });
            w.write_slice(&spec.filters, encode_expr);
            w.opt_u64(spec.limit.map(|l| l as u64));
            w.write_slice(&spec.key_sets, |w, set| {
                w.u32(set.slot as u32);
                w.i64(set.base);
                w.i64(set.max);
                w.bool(set.is_bloom);
                w.write_slice(&set.words, |w, word| w.u64(*word));
            });
        }
        PhysicalPlan::Values { schema, rows } => {
            w.u8(1);
            encode_schema(w, schema);
            w.write_slice(rows, |w, r| w.write_slice(r, encode_scalar));
        }
        PhysicalPlan::EmptyRelation {
            produce_one_row,
            schema,
        } => {
            w.u8(2);
            w.bool(*produce_one_row);
            encode_schema(w, schema);
        }
        PhysicalPlan::Filter { input, predicate } => {
            w.u8(3);
            encode_physical_plan(w, input);
            encode_expr(w, predicate);
        }
        PhysicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            w.u8(4);
            encode_physical_plan(w, input);
            w.write_slice(exprs, encode_expr);
            encode_schema(w, schema);
        }
        PhysicalPlan::Unnest {
            outer_on,
            input,
            exprs,
            fields,
        } => {
            w.u8(23);
            encode_physical_plan(w, input);
            encode_schema(w, &Schema::new(fields.clone()));
            w.write_slice(exprs, encode_expr);
            w.write_opt(outer_on.as_ref(), encode_expr);
        }
        PhysicalPlan::Expand {
            input,
            projections,
            schema,
        } => {
            w.u8(18);
            encode_physical_plan(w, input);
            encode_schema(w, schema);
            w.write_slice(projections, |w, set| w.write_slice(set, encode_expr));
        }
        PhysicalPlan::HashAgg {
            default_key_positions,
            default_groups,
            input,
            group_exprs,
            aggr_exprs,
            mode,
            schema,
        } => {
            w.u8(5);
            w.write_slice(default_key_positions, |w, &i| w.u32(i as u32));
            w.write_slice(default_groups, |w, key| w.write_slice(key, encode_scalar));
            encode_physical_plan(w, input);
            w.write_slice(group_exprs, encode_expr);
            w.write_slice(aggr_exprs, encode_expr);
            w.u8(match mode {
                HashAggMode::Single => 0,
                HashAggMode::Partial => 1,
                HashAggMode::Final => 2,
                HashAggMode::Rollup => 3,
                HashAggMode::RollupPartial(_) => 4,
                HashAggMode::RollupPrunedPartial(_) => 5,
            });
            match mode {
                HashAggMode::RollupPartial(types) => {
                    w.write_slice(types, encode_datatype);
                }
                HashAggMode::RollupPrunedPartial(spec) => {
                    encode_schema(w, &spec.final_schema);
                    w.u64(spec.complete_levels as u64);
                    w.u64(spec.partition_limit as u64);
                    w.write_slice(&spec.window_exprs, encode_window);
                }
                _ => {}
            }
            encode_schema(w, schema);
        }
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            on,
            null_equals_null,
            filter,
            schema,
            output_projection,
            ..
        } => {
            w.u8(6);
            encode_physical_plan(w, left);
            encode_physical_plan(w, right);
            w.u8(encode_join_type(join_type));
            w.write_slice(on, |w, (l, r)| {
                encode_expr(w, l);
                encode_expr(w, r);
            });
            w.write_opt(filter.as_ref(), encode_expr);
            encode_schema(w, schema);
            w.write_opt(output_projection.as_ref(), |w, (l_idxs, r_idxs)| {
                w.write_slice(l_idxs, |w, &idx| w.u32(idx as u32));
                w.write_slice(r_idxs, |w, &idx| w.u32(idx as u32));
            });
            w.write_slice(null_equals_null, |w, &flag| w.bool(flag));
        }
        PhysicalPlan::AsofJoin {
            left,
            right,
            join_type,
            on,
            left_time,
            right_time,
            match_op,
            schema,
            output_projection,
        } => {
            w.u8(24);
            encode_physical_plan(w, left);
            encode_physical_plan(w, right);
            w.u8(encode_asof_join_type(join_type));
            w.u8(encode_asof_match_op(match_op));
            w.write_slice(on, |w, (l, r)| {
                encode_expr(w, l);
                encode_expr(w, r);
            });
            encode_expr(w, left_time);
            encode_expr(w, right_time);
            encode_schema(w, schema);
            w.write_opt(output_projection.as_ref(), |w, (l_idxs, r_idxs)| {
                w.write_slice(l_idxs, |w, &idx| w.u32(idx as u32));
                w.write_slice(r_idxs, |w, &idx| w.u32(idx as u32));
            });
        }
        PhysicalPlan::Sort { input, exprs } => {
            w.u8(7);
            encode_physical_plan(w, input);
            encode_sort_exprs(w, exprs);
        }
        PhysicalPlan::TopN {
            input,
            exprs,
            fetch,
        } => {
            w.u8(8);
            encode_physical_plan(w, input);
            encode_sort_exprs(w, exprs);
            w.u64(*fetch as u64);
        }
        PhysicalPlan::Limit { input, skip, fetch } => {
            w.u8(9);
            encode_physical_plan(w, input);
            w.u64(*skip as u64);
            w.opt_u64(fetch.map(|f| f as u64));
        }
        PhysicalPlan::Distinct { input, partial } => {
            w.u8(10);
            w.bool(*partial);
            encode_physical_plan(w, input);
        }
        PhysicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            partial,
            schema,
        } => {
            w.u8(16);
            encode_physical_plan(w, input);
            w.opt_u64(partition_limit.map(|k| k as u64));
            w.bool(*partial);
            w.write_slice(window_exprs, encode_window);
            encode_schema(w, schema);
        }
        PhysicalPlan::OrderedProducer { input } => {
            w.u8(27);
            encode_physical_plan(w, input);
        }
        PhysicalPlan::WithCtes { ctes, body } => {
            w.u8(17);
            w.write_slice(ctes, |w, cte| {
                w.u64(cte.id);
                encode_physical_plan(w, &cte.plan);
            });
            encode_physical_plan(w, body);
        }
        PhysicalPlan::CteRef {
            id,
            schema,
            partitioning,
        } => {
            w.u8(22);
            w.u64(*id);
            encode_schema(w, schema);
            w.write_opt(partitioning.as_ref(), encode_partitioning);
        }
        PhysicalPlan::SetOperation {
            inputs,
            op,
            all,
            schema,
        } => {
            w.u8(15);
            w.u8(match op {
                SetOp::Intersect => 0,
                SetOp::Except => 1,
            });
            w.bool(*all);
            w.write_slice(inputs, encode_physical_plan);
            encode_schema(w, schema);
        }
        PhysicalPlan::Union { inputs, schema } => {
            w.u8(11);
            w.write_slice(inputs, encode_physical_plan);
            encode_schema(w, schema);
        }
        PhysicalPlan::Exchange {
            input,
            partitioning,
        } => {
            w.u8(12);
            encode_physical_plan(w, input);
            encode_partitioning(w, partitioning);
        }
        PhysicalPlan::ExchangeSource {
            has_filter_or_reduction,
            estimated_base_rows,
            exchange_id,
            schema,
        } => {
            w.u8(20);
            w.bool(*has_filter_or_reduction);
            w.opt_u64(*estimated_base_rows);
            w.u64(*exchange_id);
            encode_schema(w, schema);
        }
        PhysicalPlan::Sink { input, spec } => {
            w.u8(14);
            encode_physical_plan(w, input);
            encode_sink_spec(w, spec);
        }
    }
}

const SINK_FORMAT_CUSTOM_TAG: u8 = 7;
const SINK_CATALOG_OPTION: u8 = 0x20;
const SINK_FORMAT_OPTIONS_OPTION: u8 = 0x40;
const SINK_COLUMN_OPTIONS_OPTION: u8 = 0x80;

pub fn encode_sink_spec(w: &mut BufWriter, spec: &SinkSpec) {
    w.str(&spec.target_path);
    w.opt_str(spec.table_name.as_deref());
    let mut tag = match spec.format {
        SinkFormat::Parquet => 0,
        SinkFormat::Iceberg => 1,
        SinkFormat::Jsonl => 3,
        SinkFormat::Csv => 4,
        SinkFormat::Goose => 5,
        SinkFormat::Memory => 6,
        SinkFormat::Custom(_) => SINK_FORMAT_CUSTOM_TAG,
    };
    if spec.options.iceberg_catalog.is_some() {
        tag |= SINK_CATALOG_OPTION;
    }
    if !spec.options.column_options.is_empty() {
        tag |= SINK_COLUMN_OPTIONS_OPTION;
    }
    if !spec.options.format_options.is_empty() {
        tag |= SINK_FORMAT_OPTIONS_OPTION;
    }
    w.u8(tag);
    if let Some(driver) = spec.format.custom_driver() {
        w.str(driver);
    }
    w.u8(encode_sink_write_mode(&spec.write_mode));
    w.write_slice(&spec.partition_by, |w, col| w.str(col));
    w.u8(encode_parquet_profile(&spec.options.profile));
    w.opt_u64(spec.options.target_row_group_bytes);
    w.opt_u64(spec.options.target_column_chunk_bytes);
    w.opt_u64(spec.options.max_file_size_bytes);
    w.opt_u64(spec.options.row_group_rows.map(|v| v as u64));
    w.opt_str(spec.options.compression.as_deref());
    w.write_opt(spec.options.format_version, BufWriter::u8);
    if let Some(catalog) = &spec.options.iceberg_catalog {
        w.str(&catalog.warehouse);
        w.write_slice(&catalog.namespace, |w, s| w.str(s));
        w.str(&catalog.name);
        w.write_opt(catalog.base.as_ref(), |w, (id, metadata)| {
            w.str(id);
            w.str(metadata);
        });
    }
    if spec.format == SinkFormat::Goose {
        w.opt_str(spec.options.goose_table.as_deref());
    }
    if !spec.options.column_options.is_empty() {
        w.u32(spec.options.column_options.len() as u32);
        for (name, options) in &spec.options.column_options {
            w.str(name);
            w.opt_str(options.encoding.as_deref());
            w.opt_str(options.compression.as_deref());
        }
    }
    if !spec.options.format_options.is_empty() {
        w.u32(spec.options.format_options.len() as u32);
        for (key, value) in &spec.options.format_options {
            w.str(key);
            w.str(value);
        }
    }
}

pub fn decode_sink_spec(r: &mut BufReader) -> exn::Result<SinkSpec, DistributedError> {
    let target_path = r.str()?;
    let table_name = r.opt_str()?;
    let tag = r.u8()?;
    let format = match tag
        & !(SINK_COLUMN_OPTIONS_OPTION | SINK_FORMAT_OPTIONS_OPTION | SINK_CATALOG_OPTION)
    {
        0 => SinkFormat::Parquet,
        1 => SinkFormat::Iceberg,
        3 => SinkFormat::Jsonl,
        4 => SinkFormat::Csv,
        5 => SinkFormat::Goose,
        6 => SinkFormat::Memory,
        SINK_FORMAT_CUSTOM_TAG => {
            let len = r.u32()? as usize;
            if !(1..=64).contains(&len) {
                exn::bail!(DistributedError::data_corruption(
                    "Invalid custom sink format name length"
                ));
            }
            let name = std::str::from_utf8(r.take(len)?).map_err(|_| {
                DistributedError::data_corruption("Invalid custom sink format name")
            })?;
            SinkFormat::from_str_or_custom(name)
                .ok()
                .filter(|format| format.custom_driver() == Some(name))
                .ok_or_else(|| {
                    DistributedError::data_corruption("Invalid custom sink format name")
                })?
        }
        value => exn::bail!(DistributedError::data_corruption(format!(
            "Unknown SinkFormat tag {value}"
        ))),
    };
    let write_mode = decode_sink_write_mode(r.u8()?)?;
    let partition_by = r.read_vec(BufReader::str)?;
    let profile = decode_parquet_profile(r.u8()?)?;
    let target_row_group_bytes = r.opt_u64()?;
    let target_column_chunk_bytes = r.opt_u64()?;
    let max_file_size_bytes = r.opt_u64()?;
    let row_group_rows = r.opt_u64()?.map(|v| v as usize);
    let compression = r.opt_str()?;
    let format_version = r.read_opt(BufReader::u8)?;
    let iceberg_catalog = if tag & SINK_CATALOG_OPTION != 0 {
        if format != SinkFormat::Iceberg {
            exn::bail!(DistributedError::data_corruption(
                "Catalog publication requires an Iceberg sink"
            ));
        }
        Some(goose_ir::plan::IcebergCatalogWrite {
            warehouse: r.str()?,
            namespace: r.read_vec(BufReader::str)?,
            name: r.str()?,
            base: r.read_opt(|r| Ok((r.str()?, r.str()?)))?,
        })
    } else {
        None
    };
    let goose_table = if format == SinkFormat::Goose {
        r.opt_str()?
    } else {
        None
    };
    let mut column_options = BTreeMap::new();
    if tag & SINK_COLUMN_OPTIONS_OPTION != 0 {
        let count = r.collection_len()?;
        // The smallest entry has two length prefixes, two presence flags and two bytes of text.
        if !(1..=4096).contains(&count) || count > r.remaining() / 12 {
            exn::bail!(DistributedError::data_corruption(
                "Invalid sink column option count"
            ));
        }
        let mut budget = 1024 * 1024;
        for _ in 0..count {
            let name = decode_sink_format_option(r, 1..=1024, &mut budget)?;
            let mut read_value =
                |r: &mut BufReader| decode_sink_format_option(r, 1..=128, &mut budget);
            let encoding = r.read_opt(&mut read_value)?;
            let compression = r.read_opt(read_value)?;
            if encoding.is_none() && compression.is_none() {
                exn::bail!(DistributedError::data_corruption(
                    "Empty sink column options"
                ));
            }
            if column_options
                .insert(
                    name,
                    goose_ir::ColumnWriteOptions {
                        encoding,
                        compression,
                    },
                )
                .is_some()
            {
                exn::bail!(DistributedError::data_corruption(
                    "Duplicate sink column options"
                ));
            }
        }
    }
    let mut format_options = BTreeMap::new();
    if tag & SINK_FORMAT_OPTIONS_OPTION != 0 {
        if format.custom_driver().is_none() {
            exn::bail!(DistributedError::data_corruption(
                "Format options require a custom sink format"
            ));
        }
        let count = r.collection_len()?;
        if !(1..=SinkOptions::MAX_FORMAT_OPTIONS).contains(&count)
            || count > r.remaining() / (2 * size_of::<u32>())
        {
            exn::bail!(DistributedError::data_corruption(
                "Invalid sink format option count"
            ));
        }
        let mut remaining_bytes = SinkOptions::MAX_FORMAT_OPTION_TOTAL_BYTES;
        for _ in 0..count {
            let key = decode_sink_format_option(
                r,
                1..=SinkOptions::MAX_FORMAT_OPTION_KEY_BYTES,
                &mut remaining_bytes,
            )?;
            let value = decode_sink_format_option(
                r,
                0..=SinkOptions::MAX_FORMAT_OPTION_VALUE_BYTES,
                &mut remaining_bytes,
            )?;
            if format_options.insert(key, value).is_some() {
                exn::bail!(DistributedError::data_corruption(
                    "Duplicate sink format option"
                ));
            }
        }
    }
    Ok(SinkSpec {
        target_path,
        table_name,
        format,
        write_mode,
        partition_by,
        options: SinkOptions {
            profile,
            target_row_group_bytes,
            target_column_chunk_bytes,
            max_file_size_bytes,
            row_group_rows,
            compression,
            column_options,
            goose_table,
            iceberg_catalog,
            format_version,
            format_options,
        },
    })
}

fn decode_sink_format_option(
    r: &mut BufReader,
    allowed_len: std::ops::RangeInclusive<usize>,
    remaining_bytes: &mut usize,
) -> exn::Result<String, DistributedError> {
    let len = r.u32()? as usize;
    if !allowed_len.contains(&len) || len > *remaining_bytes {
        exn::bail!(DistributedError::data_corruption(
            "Invalid sink format option byte length"
        ));
    }
    let value = std::str::from_utf8(r.take(len)?)
        .map_err(|_| DistributedError::data_corruption("Invalid UTF-8 in sink format option"))?;
    *remaining_bytes -= len;
    Ok(value.to_owned())
}

#[stacksafe::stacksafe]
pub fn decode_physical_plan(r: &mut BufReader) -> exn::Result<PhysicalPlan, DistributedError> {
    r.descend(decode_physical_plan_body)
}

fn decode_physical_plan_body(r: &mut BufReader) -> exn::Result<PhysicalPlan, DistributedError> {
    match r.u8()? {
        0 => {
            let table_name = r.str()?;
            let schema = decode_schema(r)?;
            let projection = r.read_opt(|r| {
                r.read_vec(|r| {
                    let idx = r.u32()? as usize;
                    if idx >= schema.len() {
                        return Err(exn::Exn::new(DistributedError::data_corruption(format!(
                            "Invalid TableScan projection index {idx} for schema of width {}",
                            schema.len()
                        ))));
                    }
                    Ok(idx)
                })
            })?;
            let filters = r.read_vec(decode_expr)?;
            let limit = r.opt_u64()?.map(|l| l as usize);
            let key_sets = decode_scan_key_sets(r, &schema)?;
            Ok(PhysicalPlan::Scan {
                spec: TableScanSpec {
                    key_sets,
                    table_name,
                    schema,
                    projection,
                    filters,
                    limit,
                },
            })
        }
        1 => Ok(PhysicalPlan::Values {
            schema: decode_schema(r)?,
            rows: r.read_vec(|r| r.read_vec(decode_scalar))?,
        }),
        2 => Ok(PhysicalPlan::EmptyRelation {
            produce_one_row: r.bool()?,
            schema: decode_schema(r)?,
        }),
        3 => Ok(PhysicalPlan::Filter {
            input: Box::new(decode_physical_plan(r)?),
            predicate: decode_expr(r)?,
        }),
        4 => Ok(PhysicalPlan::Project {
            input: Box::new(decode_physical_plan(r)?),
            exprs: r.read_vec(decode_expr)?,
            schema: decode_schema(r)?,
        }),
        23 => {
            let input = Box::new(decode_physical_plan(r)?);
            let fields = decode_schema(r)?.fields;
            let exprs = r.read_vec(decode_expr)?;
            let outer_on = r.read_opt(decode_expr)?;
            goose_ir::plan::validate_unnest(&input.schema(), &exprs, &fields, outer_on.as_ref())
                .map_err(|e| DistributedError::data_corruption(e.to_string()))?;
            Ok(PhysicalPlan::Unnest {
                outer_on,
                input,
                exprs,
                fields,
            })
        }
        18 => {
            let input = Box::new(decode_physical_plan(r)?);
            let schema = decode_schema(r)?;
            let projections = r.read_vec(|r| r.read_vec(decode_expr))?;
            goose_ir::plan::validate_expand_schema(&input.schema(), &projections, &schema)
                .map_err(|e| DistributedError::data_corruption(e.to_string()))?;
            Ok(PhysicalPlan::Expand {
                input,
                projections,
                schema,
            })
        }
        5 => {
            let default_key_positions = r.read_vec(|r| Ok(r.u32()? as usize))?;
            let default_groups = r.read_vec(|r| r.read_vec(decode_scalar))?;
            let input = Box::new(decode_physical_plan(r)?);
            let group_exprs = r.read_vec(decode_expr)?;
            let aggr_exprs = r.read_vec(decode_expr)?;
            let mode = match r.u8()? {
                0 => HashAggMode::Single,
                1 => HashAggMode::Partial,
                2 => HashAggMode::Final,
                3 => HashAggMode::Rollup,
                4 => {
                    let n = r.collection_len()?;
                    if n != aggr_exprs.len() {
                        return Err(exn::Exn::new(DistributedError::data_corruption(
                            "Rollup result type count mismatch",
                        )));
                    }
                    HashAggMode::RollupPartial(
                        (0..n)
                            .map(|_| decode_datatype(r))
                            .collect::<Result<Vec<_>, _>>()?,
                    )
                }
                5 => {
                    let final_schema = decode_schema(r)?;
                    if final_schema.len() != group_exprs.len() + aggr_exprs.len() {
                        return Err(exn::Exn::new(DistributedError::data_corruption(
                            "Pruned rollup final schema column count mismatch",
                        )));
                    }
                    let complete_levels = usize::try_from(r.u64()?).map_err(|_| {
                        DistributedError::data_corruption("Pruned rollup complete_levels overflow")
                    })?;
                    let partition_limit = usize::try_from(r.u64()?).map_err(|_| {
                        DistributedError::data_corruption("Pruned rollup partition_limit overflow")
                    })?;
                    let window_exprs = r.read_vec(decode_window)?;
                    if complete_levels == 0
                        || partition_limit == 0
                        || window_exprs.is_empty()
                        || !window_exprs.iter().all(|w| {
                            w.func.is_rank() && !w.order_by.is_empty() && w.filter.is_none()
                        })
                        || WindowExpr::prefix_function(&window_exprs).is_none()
                    {
                        return Err(exn::Exn::new(DistributedError::data_corruption(
                            "Invalid pruned partial rollup window specification",
                        )));
                    }
                    HashAggMode::RollupPrunedPartial(Box::new(
                        crate::operators::hash_agg::RollupPruneSpec {
                            final_schema,
                            complete_levels,
                            window_exprs,
                            partition_limit,
                        },
                    ))
                }
                t => {
                    return Err(exn::Exn::new(DistributedError::data_corruption(format!(
                        "Unknown HashAggMode tag {t}"
                    ))));
                }
            };
            let schema = decode_schema(r)?;
            goose_ir::plan::validate_default_groups(
                &default_groups,
                &group_exprs,
                &input.schema(),
                &schema,
            )
            .map_err(|e| DistributedError::data_corruption(e.to_string()))?;
            if matches!(
                mode,
                HashAggMode::Rollup
                    | HashAggMode::RollupPartial(_)
                    | HashAggMode::RollupPrunedPartial(_)
            ) && !matches!(
                input.as_ref(),
                PhysicalPlan::Expand { projections, .. }
                    if crate::operators::hash_agg::rollup::prefix_chain(projections, group_exprs.len())
                        && match &mode {
                            HashAggMode::RollupPrunedPartial(spec) => {
                                spec.complete_levels < projections.len()
                                    && schema.len() >= group_exprs.len()
                                    && spec.final_schema.fields[..group_exprs.len()]
                                        .iter()
                                        .zip(&schema.fields[..group_exprs.len()])
                                        .all(|(a, b)| a.data_type == b.data_type)
                            }
                            _ => true,
                        }
            ) {
                return Err(exn::Exn::new(DistributedError::data_corruption(
                    "Invalid prefix rollup layout",
                )));
            }
            if !default_groups.is_empty()
                && matches!(
                    mode,
                    HashAggMode::Partial
                        | HashAggMode::RollupPartial(_)
                        | HashAggMode::RollupPrunedPartial(_)
                )
            {
                return Err(exn::Exn::new(DistributedError::data_corruption(
                    "Partial aggregate cannot synthesize default groups",
                )));
            }
            if default_key_positions
                .iter()
                .any(|i| *i >= group_exprs.len())
            {
                return Err(exn::Exn::new(DistributedError::data_corruption(
                    "Default group hash key out of bounds",
                )));
            }
            Ok(PhysicalPlan::HashAgg {
                default_key_positions,
                default_groups,
                input,
                group_exprs,
                aggr_exprs,
                mode,
                schema,
            })
        }
        6 => {
            let left = Box::new(decode_physical_plan(r)?);
            let right = Box::new(decode_physical_plan(r)?);
            let join_type = decode_join_type(r.u8()?)?;
            let on = r.read_vec(|r| Ok((decode_expr(r)?, decode_expr(r)?)))?;
            let filter = r.read_opt(decode_expr)?;
            let schema = decode_schema(r)?;
            let output_projection = r.read_opt(|r| {
                let l_idxs = r.read_vec(|r| Ok(r.u32()? as usize))?;
                let r_idxs = r.read_vec(|r| Ok(r.u32()? as usize))?;
                Ok((l_idxs, r_idxs))
            })?;
            let null_equals_null = r.read_vec(BufReader::bool)?;
            if !null_equals_null.is_empty() && null_equals_null.len() != on.len() {
                exn::bail!(DistributedError::data_corruption(
                    "Invalid null-safe hash join keys"
                ));
            }
            Ok(PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left,
                right,
                join_type,
                on,
                filter,
                schema,
                output_projection,
                null_equals_null,
            })
        }
        24 => {
            let left = Box::new(decode_physical_plan(r)?);
            let right = Box::new(decode_physical_plan(r)?);
            let join_type = decode_asof_join_type(r.u8()?)?;
            let match_op = decode_asof_match_op(r.u8()?)?;
            let on = r.read_vec(|r| Ok((decode_expr(r)?, decode_expr(r)?)))?;
            let left_time = decode_expr(r)?;
            let right_time = decode_expr(r)?;
            let schema = decode_schema(r)?;
            let output_projection = r.read_opt(|r| {
                let l_idxs = r.read_vec(|r| Ok(r.u32()? as usize))?;
                let r_idxs = r.read_vec(|r| Ok(r.u32()? as usize))?;
                Ok((l_idxs, r_idxs))
            })?;
            let mut left_schema = left.schema();
            let mut right_schema = right.schema();
            if let Some((left, right)) = &output_projection {
                left_schema = left_schema
                    .project(left)
                    .map_err(|err| DistributedError::data_corruption(err.to_string()))?;
                right_schema = right_schema
                    .project(right)
                    .map_err(|err| DistributedError::data_corruption(err.to_string()))?;
            }
            let expected = left_schema.fields.iter().chain(&right_schema.fields);
            if schema.len() != left_schema.len() + right_schema.len()
                || schema
                    .fields
                    .iter()
                    .zip(expected)
                    .enumerate()
                    .any(|(index, (field, source))| {
                        field.data_type != source.data_type
                            || (join_type == AsofJoinType::Left
                                && index >= left_schema.len()
                                && !field.nullable)
                    })
            {
                exn::bail!(DistributedError::data_corruption(
                    "Invalid ASOF output schema"
                ));
            }
            Ok(PhysicalPlan::AsofJoin {
                left,
                right,
                join_type,
                on,
                left_time,
                right_time,
                match_op,
                schema,
                output_projection,
            })
        }
        7 => Ok(PhysicalPlan::Sort {
            input: Box::new(decode_physical_plan(r)?),
            exprs: decode_sort_exprs(r)?,
        }),
        8 => Ok(PhysicalPlan::TopN {
            input: Box::new(decode_physical_plan(r)?),
            exprs: decode_sort_exprs(r)?,
            fetch: r.u64()? as usize,
        }),
        9 => Ok(PhysicalPlan::Limit {
            input: Box::new(decode_physical_plan(r)?),
            skip: r.u64()? as usize,
            fetch: r.opt_u64()?.map(|f| f as usize),
        }),
        10 => Ok(PhysicalPlan::Distinct {
            partial: r.bool()?,
            input: Box::new(decode_physical_plan(r)?),
        }),
        11 => Ok(PhysicalPlan::Union {
            inputs: r.read_vec(decode_physical_plan)?,
            schema: decode_schema(r)?,
        }),
        12 => Ok(PhysicalPlan::Exchange {
            input: Box::new(decode_physical_plan(r)?),
            partitioning: decode_partitioning(r)?,
        }),
        13 => Ok(PhysicalPlan::ExchangeSource {
            exchange_id: r.u64()?,
            schema: decode_schema(r)?,
            has_filter_or_reduction: false,
            estimated_base_rows: None,
        }),
        20 => Ok(PhysicalPlan::ExchangeSource {
            has_filter_or_reduction: r.bool()?,
            estimated_base_rows: r.opt_u64()?,
            exchange_id: r.u64()?,
            schema: decode_schema(r)?,
        }),
        14 => Ok(PhysicalPlan::Sink {
            input: Box::new(decode_physical_plan(r)?),
            spec: decode_sink_spec(r)?,
        }),
        15 => {
            let op = match r.u8()? {
                0 => SetOp::Intersect,
                1 => SetOp::Except,
                _ => {
                    return Err(exn::Exn::new(DistributedError::data_corruption(
                        "Invalid set operation",
                    )));
                }
            };
            let all = r.bool()?;
            if r.collection_len()? != 2 {
                return Err(exn::Exn::new(DistributedError::data_corruption(
                    "Set operation needs two inputs",
                )));
            }
            Ok(PhysicalPlan::SetOperation {
                op,
                all,
                inputs: vec![decode_physical_plan(r)?, decode_physical_plan(r)?],
                schema: decode_schema(r)?,
            })
        }
        16 => {
            let input = Box::new(decode_physical_plan(r)?);
            let partition_limit = r
                .opt_u64()?
                .map(|limit| {
                    usize::try_from(limit).map_err(|_| {
                        DistributedError::data_corruption("Window limit exceeds usize")
                    })
                })
                .transpose()?;
            let partial = r.bool()?;
            let window_exprs = r.read_vec(decode_window)?;
            if partial
                && (partition_limit.is_none_or(|k| k == 0)
                    || window_exprs.is_empty()
                    || !window_exprs
                        .iter()
                        .all(|w| w.func.is_rank() && !w.order_by.is_empty() && w.filter.is_none()))
            {
                return Err(exn::Exn::new(DistributedError::data_corruption(
                    "Partial Window requires a non-zero partition_limit and ordered unfiltered ranking functions",
                )));
            }
            let schema = decode_schema(r)?;
            let expected =
                WindowExpr::stage_schema(&window_exprs, partition_limit, &input.schema())
                    .map_err(|e| DistributedError::data_corruption(e.to_string()))?;
            if schema.len() != expected.len()
                || schema
                    .fields
                    .iter()
                    .zip(&expected.fields)
                    .any(|(a, b)| a.data_type != b.data_type)
            {
                return Err(exn::Exn::new(DistributedError::data_corruption(
                    "Window schema does not match stage window expressions",
                )));
            }
            Ok(PhysicalPlan::Window {
                input,
                window_exprs,
                partition_limit,
                partial,
                schema,
            })
        }
        17 => Ok(PhysicalPlan::WithCtes {
            ctes: r.read_vec(|r| {
                Ok(PhysicalCteDef {
                    id: r.u64()?,
                    plan: decode_physical_plan(r)?,
                })
            })?,
            body: Box::new(decode_physical_plan(r)?),
        }),
        27 => Ok(PhysicalPlan::OrderedProducer {
            input: Box::new(decode_physical_plan(r)?),
        }),
        22 => Ok(PhysicalPlan::CteRef {
            id: r.u64()?,
            schema: decode_schema(r)?,
            partitioning: r.read_opt(decode_partitioning)?,
        }),
        t => Err(exn::Exn::new(DistributedError::data_corruption(format!(
            "Unknown PhysicalPlan tag {t}"
        )))),
    }
}

#[stacksafe::stacksafe]
pub fn encode_profile_node(w: &mut BufWriter, p: &ExecutionProfileNode) {
    w.str(&p.operator);
    match p.kind {
        ProfileOperatorKind::Scan { ref table_name } => {
            w.u8(0);
            w.str(table_name);
        }
        ProfileOperatorKind::Filter => w.u8(1),
        ProfileOperatorKind::Project => w.u8(2),
        ProfileOperatorKind::HashJoin => w.u8(3),
        ProfileOperatorKind::AsofJoin => w.u8(28),
        ProfileOperatorKind::HashAgg(ProfileHashAggMode::Single) => w.u8(4),
        ProfileOperatorKind::HashAgg(ProfileHashAggMode::Partial) => w.u8(5),
        ProfileOperatorKind::HashAgg(ProfileHashAggMode::Final) => w.u8(6),
        ProfileOperatorKind::HashAgg(ProfileHashAggMode::CascadingRollup) => w.u8(7),
        ProfileOperatorKind::Distinct { partial: false } => w.u8(8),
        ProfileOperatorKind::Distinct { partial: true } => w.u8(9),
        ProfileOperatorKind::Sort => w.u8(10),
        ProfileOperatorKind::TopN => w.u8(11),
        ProfileOperatorKind::Limit => w.u8(12),
        ProfileOperatorKind::Window => w.u8(13),
        ProfileOperatorKind::Expand => w.u8(14),
        ProfileOperatorKind::Unnest => w.u8(27),
        ProfileOperatorKind::Union => w.u8(15),
        ProfileOperatorKind::Intersect => w.u8(16),
        ProfileOperatorKind::Except => w.u8(17),
        ProfileOperatorKind::ExchangeSource { exchange_id } => {
            w.u8(18);
            w.u64(exchange_id);
        }
        ProfileOperatorKind::ShuffleExchange => w.u8(19),
        ProfileOperatorKind::RuntimeFilter => w.u8(20),
        ProfileOperatorKind::MaterializeCte { id } => {
            w.u8(21);
            w.opt_u64(id);
        }
        ProfileOperatorKind::CteScan { id } => {
            w.u8(22);
            w.opt_u64(id);
        }
        ProfileOperatorKind::Sink => w.u8(23),
        ProfileOperatorKind::Values => w.u8(24),
        ProfileOperatorKind::EmptyRelation => w.u8(25),
        ProfileOperatorKind::Other => w.u8(26),
    }
    w.u64(p.rf_meta.join_id);
    w.bool(p.rf_meta.elided_exact_rf);
    w.write_slice(&p.rf_meta.applied_producer_join_ids, |w, &id| w.u64(id));

    w.u64(p.metrics.wall_time_ns);
    w.u64(p.metrics.rows_in);
    w.u64(p.metrics.rows_out);
    w.u64(p.metrics.batches_in);
    w.u64(p.metrics.batches_out);
    w.u64(p.metrics.morsels_processed);
    w.u64(p.metrics.output_bytes);
    w.u64(p.metrics.bytes_scanned);
    w.u64(p.metrics.pruned_row_groups);
    w.u64(p.metrics.pruned_files);
    w.u64(p.metrics.spilled_bytes);
    w.u64(p.metrics.spill_files);
    let scan = &p.metrics.scan_timing;
    w.bool(scan.recorded());
    if scan.recorded() {
        w.u64(scan.planned_row_groups);
        w.u64(scan.read_intervals);
        w.u64(scan.cpu_samples);
        w.u64(scan.unavailable_samples);
        w.u64(scan.sampled_cpu_ns);
        w.u64(scan.sampled_wall_ns);
        w.u64(scan.claim_calls);
        w.u64(scan.claim_ns);
    }
    let reads = &p.metrics.fragment_reads;
    let present = reads.recorded();
    w.bool(present);
    if present {
        w.u64(reads.get_requests);
        w.u64(reads.get_bytes);
        w.u64(reads.get_ns);
        w.u64(reads.stat_requests);
        w.u64(reads.stat_ns);
        w.u64(reads.parquet_footers.opens);
        w.u64(reads.parquet_footers.ranges);
        w.u64(reads.parquet_footers.bytes);
    }
    w.write_slice(&p.children, encode_profile_node);
}

#[stacksafe::stacksafe]
pub fn decode_profile_node(
    r: &mut BufReader,
) -> exn::Result<ExecutionProfileNode, DistributedError> {
    r.descend(decode_profile_node_body)
}

fn decode_profile_node_body(
    r: &mut BufReader,
) -> exn::Result<ExecutionProfileNode, DistributedError> {
    let operator = r.str()?;
    let kind = match r.u8()? {
        0 => ProfileOperatorKind::Scan {
            table_name: r.str()?,
        },
        1 => ProfileOperatorKind::Filter,
        2 => ProfileOperatorKind::Project,
        3 => ProfileOperatorKind::HashJoin,
        28 => ProfileOperatorKind::AsofJoin,
        4 => ProfileOperatorKind::HashAgg(ProfileHashAggMode::Single),
        5 => ProfileOperatorKind::HashAgg(ProfileHashAggMode::Partial),
        6 => ProfileOperatorKind::HashAgg(ProfileHashAggMode::Final),
        7 => ProfileOperatorKind::HashAgg(ProfileHashAggMode::CascadingRollup),
        8 => ProfileOperatorKind::Distinct { partial: false },
        9 => ProfileOperatorKind::Distinct { partial: true },
        10 => ProfileOperatorKind::Sort,
        11 => ProfileOperatorKind::TopN,
        12 => ProfileOperatorKind::Limit,
        13 => ProfileOperatorKind::Window,
        14 => ProfileOperatorKind::Expand,
        27 => ProfileOperatorKind::Unnest,
        15 => ProfileOperatorKind::Union,
        16 => ProfileOperatorKind::Intersect,
        17 => ProfileOperatorKind::Except,
        18 => ProfileOperatorKind::ExchangeSource {
            exchange_id: r.u64()?,
        },
        19 => ProfileOperatorKind::ShuffleExchange,
        20 => ProfileOperatorKind::RuntimeFilter,
        21 => ProfileOperatorKind::MaterializeCte {
            id: r.read_opt(BufReader::u64)?,
        },
        22 => ProfileOperatorKind::CteScan {
            id: r.read_opt(BufReader::u64)?,
        },
        23 => ProfileOperatorKind::Sink,
        24 => ProfileOperatorKind::Values,
        25 => ProfileOperatorKind::EmptyRelation,
        26 => ProfileOperatorKind::Other,
        n => exn::bail!(DistributedError::data_corruption(format!(
            "Unknown profile kind {n}"
        ))),
    };
    let rf_meta = ProfileRuntimeFilterMeta {
        join_id: r.u64()?,
        elided_exact_rf: r.bool()?,
        applied_producer_join_ids: r.read_vec(BufReader::u64)?,
    };

    let metrics = MetricsSnapshot {
        local_operator_ids: Vec::new(),
        incomplete_local_cost: true,
        wall_time_ns: r.u64()?,
        rows_in: r.u64()?,
        rows_out: r.u64()?,
        batches_in: r.u64()?,
        batches_out: r.u64()?,
        morsels_processed: r.u64()?,
        bytes_in: 0,
        output_bytes: r.u64()?,
        bytes_scanned: r.u64()?,
        pruned_row_groups: r.u64()?,
        pruned_files: r.u64()?,
        spilled_bytes: r.u64()?,
        spill_files: r.u64()?,
        scan_timing: if r.bool()? {
            crate::ScanTiming {
                planned_row_groups: r.u64()?,
                read_intervals: r.u64()?,
                cpu_samples: r.u64()?,
                unavailable_samples: r.u64()?,
                sampled_cpu_ns: r.u64()?,
                sampled_wall_ns: r.u64()?,
                claim_calls: r.u64()?,
                claim_ns: r.u64()?,
            }
        } else {
            Default::default()
        },
        fragment_reads: if r.bool()? {
            goose_vector::FragmentReads {
                get_requests: r.u64()?,
                get_bytes: r.u64()?,
                get_ns: r.u64()?,
                stat_requests: r.u64()?,
                stat_ns: r.u64()?,
                parquet_footers: goose_vector::FooterReads {
                    opens: r.u64()?,
                    ranges: r.u64()?,
                    bytes: r.u64()?,
                },
            }
        } else {
            Default::default()
        },
    };
    let children = r.read_vec(decode_profile_node)?;
    Ok(ExecutionProfileNode {
        kind,
        rf_meta,
        operator,
        metrics,
        children,
    })
}
