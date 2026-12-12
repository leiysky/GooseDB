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
        let err = type_check(binary(col(left), BinaryOp::Mod, col(right)), &schema()).unwrap_err();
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
    for key in ["i64", "u64"] {
        let checked = check(between(col(key), col("f32"), col("f64"))).unwrap();
        let Expr::Between {
            expr, low, high, ..
        } = &checked
        else {
            panic!("expected BETWEEN, got {checked:?}");
        };
        assert!(is_column(expr, key));
        assert!(is_cast_to(low, &DataType::Float64));
        assert!(is_column(high, "f64"));
    }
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
