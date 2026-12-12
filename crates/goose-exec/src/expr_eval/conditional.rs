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

use std::hash::Hash;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::hash::TableSet;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

use super::eval_expr;
use crate::error::ExecError;

fn membership<T: Eq + Hash>(
    items: Vec<T>,
    len: usize,
    validity: Option<&Bitmap>,
    at: impl Fn(usize) -> T,
    has_null: bool,
    negated: bool,
) -> Vector {
    let mut values = MutableBitmap::with_capacity(len);
    let mut valid = MutableBitmap::with_capacity(len);
    let mut scan = |contains: &dyn Fn(&T) -> bool| {
        for row in 0..len {
            let present = validity.is_none_or(|v| v.is_set(row));
            let found = present && contains(&at(row));
            values.push(found != negated);
            valid.push(present && (found || !has_null));
        }
    };
    if items.len() <= 4 {
        scan(&|v| items.contains(v));
    } else {
        let set: TableSet<_> = items.into_iter().collect();
        scan(&|v| set.contains(v));
    }
    Vector::Flat(FlatVector::Boolean {
        values: values.freeze(),
        nulls: (validity.is_some() || has_null).then(|| valid.freeze()),
        len,
    })
}

/// When every literal is exactly K Unicode scalars and the same number of bytes,
/// SUBSTRING(text, 1, K) equals a literal iff text starts with its bytes. Up to
/// four bytes are already present in both inline and out-of-line StringViews.
pub(super) fn short_prefix_in_filter(
    input: &Expr,
    list: &[Expr],
    negated: bool,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
) -> Option<SelectivityVector> {
    let Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::Substring,
        args,
        ..
    } = input
    else {
        return None;
    };
    let [
        Expr::Column {
            id,
            name,
            qualifier,
            data_type: DataType::Utf8,
        },
        start,
        length,
    ] = args.as_slice()
    else {
        return None;
    };
    let integer = |arg: &Expr| match arg {
        Expr::Literal(ScalarValue::Int64(n)) => Some(*n),
        Expr::Literal(ScalarValue::Int32(n)) => Some(i64::from(*n)),
        _ => None,
    };
    let length = integer(length)?;
    if integer(start)? != 1 || !(1..=4).contains(&length) {
        return None;
    }
    let mut bytes = 0;
    let mut keys = Vec::new();
    let mut has_null = false;
    for item in list {
        match item {
            Expr::Literal(ScalarValue::Utf8(s))
                if s.len() <= 4
                    && s.chars().count() == length as usize
                    && (bytes == 0 || bytes == s.len()) =>
            {
                bytes = s.len();
                let mut word = [0u8; 4];
                word[..bytes].copy_from_slice(s.as_bytes());
                keys.push(u32::from_le_bytes(word));
            }
            Expr::Literal(v) if v.is_null() => has_null = true,
            _ => return None,
        }
    }
    if keys.is_empty() {
        return None;
    }
    let column = batch
        .schema
        .resolve_column(*id, qualifier.as_deref(), name)?;
    let (values, dict) = match batch.columns[column].as_ref() {
        Vector::Flat(flat) => (flat, None),
        Vector::Dictionary(d) => match d.values.as_ref() {
            Vector::Flat(flat) => (flat, Some(d)),
            _ => return None,
        },
        _ => return None,
    };
    let FlatVector::Utf8 { views, nulls, .. } = values else {
        return None;
    };
    if negated && has_null {
        return Some(SelectivityVector::empty(batch.num_rows));
    }
    keys.sort_unstable();
    let word_mask = u32::MAX >> (8 * (4 - bytes));
    let mut selected = MutableBitmap::new_all_unset(batch.num_rows);
    let mut check = |row| {
        let mut index = row;
        if let Some(d) = dict {
            if d.nulls.as_ref().is_some_and(|mask| !mask.is_set(row)) {
                return;
            }
            index = d.indices[row] as usize;
        }
        if nulls.as_ref().is_some_and(|mask| !mask.is_set(index)) {
            return;
        }
        let view = &views[index];
        let found = view.len >= bytes as u32
            && keys
                .binary_search(&(view.prefix_u32_le() & word_mask))
                .is_ok();
        if found != negated {
            selected.set(row);
        }
    };
    if let Some(active) = active {
        active.iter_selected().for_each(&mut check);
    } else {
        (0..batch.num_rows).for_each(check);
    }
    Some(SelectivityVector::from_bitmap(selected.freeze()))
}

pub(super) fn literal_in(input: &Vector, list: &[Expr], negated: bool) -> Option<Vector> {
    let mut items = Vec::with_capacity(list.len());
    let mut has_null = false;
    for expr in list {
        let Expr::Literal(value) = expr else {
            return None;
        };
        if value.is_null() {
            has_null = true;
        } else {
            items.push(value);
        }
    }
    let target = input.data_type();
    if target == DataType::Null {
        return Some(Vector::new_null(DataType::Boolean, input.len()));
    }
    let flat = input.to_flat();
    let valid = flat.nulls();
    let len = flat.len();
    // Only coerce between exact numeric types, and only if the converted literal
    // compares equal to the original (e.g. 1.5 cannot become the integer 1).
    let exact = |v: &ScalarValue| {
        goose_ir::decimal::coefficient(v)?;
        let cast = v.cast_to(&target).ok()?;
        v.sql_partial_cmp(&cast)?.is_eq().then_some(cast)
    };
    macro_rules! numeric {
        ($values:expr, $pattern:pat => $v:expr) => {{
            let keys = items
                .into_iter()
                .map(|x| match exact(x)? {
                    $pattern => Some($v),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            membership(
                keys,
                len,
                valid,
                |r| $values.as_slice()[r],
                has_null,
                negated,
            )
        }};
    }
    macro_rules! typed {
        ($pattern:pat => $key:expr, $at:expr) => {{
            let keys = items
                .into_iter()
                .map(|item| match item {
                    $pattern => Some($key),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            membership(keys, len, valid, $at, has_null, negated)
        }};
    }
    Some(match &flat {
        FlatVector::Int32 { values, .. } => numeric!(values, ScalarValue::Int32(v) => v),
        FlatVector::Int8 { values, .. } => numeric!(values, ScalarValue::Int8(v) => v),
        FlatVector::Int16 { values, .. } => numeric!(values, ScalarValue::Int16(v) => v),
        FlatVector::UInt8 { values, .. } => numeric!(values, ScalarValue::UInt8(v) => v),
        FlatVector::UInt16 { values, .. } => numeric!(values, ScalarValue::UInt16(v) => v),
        FlatVector::UInt32 { values, .. } => numeric!(values, ScalarValue::UInt32(v) => v),
        FlatVector::UInt64 { values, .. } => numeric!(values, ScalarValue::UInt64(v) => v),
        FlatVector::Int64 { values, .. } => numeric!(values, ScalarValue::Int64(v) => v),
        FlatVector::Decimal128 { values, .. } => {
            numeric!(values, ScalarValue::Decimal128(v,..) => v)
        }
        FlatVector::Boolean { values, .. } => {
            typed!(ScalarValue::Boolean(v) => *v, |r|values.is_set(r))
        }
        FlatVector::Date32 { values, .. } => typed!(ScalarValue::Date32(v) => *v, |r|values[r]),
        FlatVector::TimestampMicros { values, .. } => {
            typed!(ScalarValue::TimestampMicros(v) => *v, |r|values[r])
        }
        FlatVector::Float32 { values, .. } => {
            typed!(ScalarValue::Float32(v) => goose_ir::types::canonical_f32_bits(*v), |r| goose_ir::types::canonical_f32_bits(values[r]))
        }
        FlatVector::Float64 { values, .. } => {
            typed!(ScalarValue::Float64(v) => goose_ir::types::canonical_f64_bits(*v), |r| goose_ir::types::canonical_f64_bits(values[r]))
        }
        FlatVector::Utf8 { views, buffers, .. } => {
            typed!(ScalarValue::Utf8(s) => s.as_bytes(), |r: usize| views[r].as_bytes(buffers))
        }
        FlatVector::Binary { views, buffers, .. } => {
            typed!(ScalarValue::Binary(s) => s.as_slice(), |r: usize| views[r].0.as_bytes(buffers))
        }
        FlatVector::Variant { slices, arena, .. } => {
            typed!(ScalarValue::Variant(s) => s.as_ref(), |r: usize| slices[r].as_variant(arena.as_slice()))
        }
    })
}

// These expressions can be evaluated speculatively on a masked batch. A type-dependent
// comparison error still falls back to evaluation on selected rows only.
#[stacksafe::stacksafe]
pub(crate) fn simple_predicate(expr: &Expr) -> bool {
    match expr {
        Expr::Column { .. } | Expr::Literal(_) => true,
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison()
            || op.is_logical()
            || matches!(
                op,
                goose_ir::BinaryOp::Add | goose_ir::BinaryOp::Sub | goose_ir::BinaryOp::Mul
            ) =>
        {
            simple_predicate(left) && simple_predicate(right)
        }
        Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr) => simple_predicate(expr),
        Expr::Between {
            expr, low, high, ..
        } => simple_predicate(expr) && simple_predicate(low) && simple_predicate(high),
        Expr::InList { expr, list, .. } => {
            simple_predicate(expr) && list.iter().all(|e| matches!(e, Expr::Literal(_)))
        }
        _ => false,
    }
}

pub(super) fn simple_case(
    batch: &RowVector,
    target: &DataType,
    when: &Expr,
    then: &Expr,
    otherwise: Option<&Expr>,
) -> exn::Result<Option<Arc<Vector>>, ExecError> {
    let active = batch.selection.as_ref().and_then(|s| s.bitmap());
    if active.is_some_and(|a| !a.any_set()) {
        return Ok(Some(Arc::new(Vector::new_null(
            target.clone(),
            batch.num_rows,
        ))));
    }
    if !simple_predicate(when) || batch.num_rows == 0 || *target == DataType::Null {
        return Ok(None);
    }
    let other = match otherwise {
        None => ScalarValue::Null(target.clone()),
        Some(Expr::Literal(v)) => match v.cast_to(target) {
            Ok(v) => v,
            Err(_) => return Ok(None),
        },
        _ => return Ok(None),
    };
    let value = match then {
        Expr::Column { .. }
            if then.data_type(&batch.schema).map_err(ExecError::from)? == *target =>
        {
            eval_expr(then, batch)?
        }
        Expr::Literal(v) => match v.cast_to(target) {
            Ok(v) => Arc::new(Vector::new_constant(v, batch.num_rows)),
            Err(_) => return Ok(None),
        },
        _ => return Ok(None),
    };
    let selected = match super::eval_filter_with_active(when, batch, batch.selection.as_ref()) {
        Ok(v) => v,
        Err(_) => return Ok(None),
    };
    if active.is_none() {
        if selected.is_all_selected() {
            return Ok(Some(value));
        }
        if selected.is_empty_selection() {
            return Ok(Some(Arc::new(Vector::new_constant(other, batch.num_rows))));
        }
    }
    if other.is_null() {
        // The filter already intersected the condition with the batch selection.
        let result = value
            .as_ref()
            .clone()
            .with_active_rows(selected.bitmap())
            .map_err(ExecError::from_vector)?;
        return Ok(Some(Arc::new(result)));
    }
    let mask = selected.into_bitmap();
    let mut result = value.to_flat();
    let len = batch.num_rows;
    let validity = result.nulls().map(|n| n.bitwise_or(&mask.bitwise_not()));
    let validity = match (validity, active) {
        (Some(valid), Some(a)) => Some(valid.bitwise_and(a)),
        (None, Some(a)) => Some(a.clone()),
        (valid, None) => valid,
    };
    macro_rules! select_values {
        ($values:expr, $fallback:expr) => {{
            let mut out = MutableBuffer::with_capacity(len);
            for (r, &v) in $values.as_slice().iter().enumerate() {
                out.push(if mask.is_set(r) { v } else { $fallback });
            }
            *$values = out.freeze();
        }};
    }
    goose_vector::match_primitive_types!(|Kind, Prim|
        match (&mut result, other) {
            #((FlatVector::Kind { values, .. }, ScalarValue::Kind(v)) => select_values!(values, v),)*
            (FlatVector::Decimal128 { values, .. }, ScalarValue::Decimal128(v, ..)) => {
                select_values!(values, v)
            }
            (FlatVector::Boolean { values, .. }, ScalarValue::Boolean(v)) => {
                *values = if v {
                    values.bitwise_or(&mask.bitwise_not())
                } else {
                    values.bitwise_and(&mask)
                };
            }
            (FlatVector::Utf8 { views, buffers, .. }, ScalarValue::Utf8(v)) => {
                let mut out = StringViewBuilder::with_capacity(len);
                for r in 0..len {
                    if validity.as_ref().is_some_and(|n| !n.is_set(r)) {
                        out.append_null();
                    } else {
                        out.append_str(if mask.is_set(r) {
                            views[r].as_str(buffers)
                        } else {
                            &v
                        });
                    }
                }
                return Ok(Some(Arc::new(Vector::Flat(out.finish()))));
            }
            (FlatVector::Binary { views, buffers, .. }, ScalarValue::Binary(v)) => {
                let mut out = goose_vector::BinaryViewBuilder::with_capacity(len);
                for r in 0..len {
                    if validity.as_ref().is_some_and(|n| !n.is_set(r)) {
                        out.append_null();
                    } else {
                        out.try_append(if mask.is_set(r) {
                            views[r].0.as_bytes(buffers)
                        } else {
                            &v
                        })
                        .map_err(ExecError::from_vector)?;
                    }
                }
                return Ok(Some(Arc::new(Vector::Flat(out.finish()))));
            }
            _ => return Ok(None),
        }
    );
    Ok(Some(Arc::new(Vector::Flat(result.with_validity(validity)))))
}

/// Branch vectors are evaluated only on their selected rows. Keep a position map
/// so the final typed gather restores the original order, including inactive rows.
pub(crate) fn eval_on_rows(
    expr: &Expr,
    batch: &RowVector,
    rows: &[u32],
) -> exn::Result<Arc<Vector>, ExecError> {
    if rows.len() == batch.num_rows {
        eval_expr(expr, batch)
    } else {
        match expr {
            Expr::Literal(v) => Ok(Arc::new(Vector::new_constant(v.clone(), rows.len()))),
            Expr::Column { .. } => Ok(Arc::new(eval_expr(expr, batch)?.take(rows))),
            _ => {
                // Bind against the original schema before narrowing. In particular,
                // a quoted field name can contain a dot of its own.
                let mut columns = Vec::new();
                expr.any_expr(&mut |e| {
                    if let Expr::Column {
                        id,
                        qualifier,
                        name,
                        ..
                    } = e
                        && let Some(i) =
                            batch.schema.resolve_column(*id, qualifier.as_deref(), name)
                        && !columns.contains(&i)
                    {
                        columns.push(i);
                    }
                    false
                });
                columns.sort_unstable();
                let subset = RowVector::new_with_rows(
                    Arc::new(batch.schema.project(&columns).map_err(ExecError::from)?),
                    columns
                        .iter()
                        .map(|&i| Arc::new(batch.column(i).take(rows)))
                        .collect(),
                    rows.len(),
                )
                .map_err(ExecError::from_vector)?;
                eval_expr(expr, &subset)
            }
        }
    }
}

pub(super) fn case(
    batch: &RowVector,
    target: &DataType,
    operand: Option<&Expr>,
    branches: &[(Expr, Expr)],
    otherwise: Option<&Expr>,
) -> exn::Result<Arc<Vector>, ExecError> {
    let n = batch.num_rows;
    let mut remaining = batch
        .selection
        .as_ref()
        .map_or_else(|| Bitmap::new_all_set(n), |s| s.clone().into_bitmap());
    let eval = |expr: &Expr, rows: &[u32]| eval_on_rows(expr, batch, rows);
    let indices = |bits: &Bitmap| bits.iter_set_bits().map(|r| r as u32).collect::<Vec<_>>();
    let mut base = match operand {
        Some(e) if remaining.any_set() => Some(eval(e, &indices(&remaining))?),
        _ => None,
    };
    let mut order = vec![u32::MAX; n];
    let mut parts = Vec::new();
    let mut written = 0;
    let mut assign = |value: &Expr, rows: &[u32]| -> exn::Result<(), ExecError> {
        if rows.is_empty() {
            return Ok(());
        }
        let v = eval(value, rows)?;
        let v = if v.data_type() == *target {
            v
        } else {
            Arc::new(goose_vector::cast_vector(&v, target).map_err(ExecError::from_vector)?)
        };
        for &r in rows {
            order[r as usize] = written;
            written += 1;
        }
        parts.push(v);
        Ok(())
    };
    for (when, then) in branches {
        if !remaining.any_set() {
            break;
        }
        let pending = indices(&remaining);
        let value = eval(when, &pending)?;
        let mut matched = Vec::new();
        let mut rest = MutableBitmap::new_all_unset(n);
        let mut base_rest = Vec::new();
        let comparison = base
            .as_ref()
            .and_then(|v| {
                goose_vector::eval_cmp_selection_with_active(
                    v,
                    goose_ir::BinaryOp::Eq,
                    &value,
                    None,
                )
                .ok()
            })
            .map(|s| s.into_bitmap());
        let bools = if base.is_none() {
            Some(value.to_flat())
        } else {
            None
        };
        for (i, &row) in pending.iter().enumerate() {
            let yes = match (&comparison, &bools) {
                (Some(mask), _) => mask.is_set(i),
                (_, Some(FlatVector::Boolean { values, nulls, .. })) => {
                    values.is_set(i) && nulls.as_ref().is_none_or(|n| n.is_set(i))
                }
                _ => base.as_ref().is_some_and(|v| {
                    v.get_scalar(i)
                        .sql_partial_cmp(&value.get_scalar(i))
                        .is_some_and(|o| o.is_eq())
                }),
            };
            if !yes {
                rest.set(row as usize);
            }
            if yes {
                matched.push(row);
            } else if base.is_some() {
                base_rest.push(i as u32);
            }
        }
        assign(then, &matched)?;
        remaining = rest.freeze();
        if let Some(v) = &mut base
            && !matched.is_empty()
            && !base_rest.is_empty()
        {
            *v = Arc::new(v.take(&base_rest));
        }
    }
    if let Some(value) = otherwise {
        assign(value, &indices(&remaining))?;
    }
    if parts.is_empty() {
        return Ok(Arc::new(Vector::new_null(target.clone(), n)));
    }
    if parts.len() == 1 && written as usize == n {
        return Ok(parts.pop().unwrap());
    }
    if written as usize != n {
        parts.push(Arc::new(Vector::new_null(target.clone(), 1)));
        for v in &mut order {
            if *v == u32::MAX {
                *v = written;
            }
        }
    }
    let vectors: Vec<_> = parts.iter().map(Arc::as_ref).collect();
    Ok(Arc::new(
        Vector::concat(target, &vectors)
            .map_err(ExecError::from_vector)?
            .take(&order),
    ))
}

#[cfg(test)]
mod tests {
    use goose_ir::BinaryOp;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_vector::SelectivityVector;

    use super::*;

    #[test]
    fn short_prefix_filters_agree_with_scalar_membership_on_flat_and_dictionary_text() {
        use goose_vector::AlignedBuffer;
        use goose_vector::DictionaryVector;
        let dt = DataType::Utf8;
        let substring = |start: i64, length: i64| Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::Substring,
            args: vec![
                goose_ir::col_typed(None, "s", dt.clone()),
                lit(start),
                lit(length),
            ],
            data_type: dt.clone(),
        };
        let data = [
            "",
            "a",
            "a\0",
            "ab",
            "a😀",
            "é",
            "Éb",
            "éa grows beyond inline",
            "e\u{301}",
            "éé",
            "😀 suffix",
            "abcd and long suffix",
            "%anything",
            "_literal",
        ];
        let mut data = data
            .into_iter()
            .map(|s| ScalarValue::Utf8(s.into()))
            .collect::<Vec<_>>();
        data.push(ScalarValue::Null(dt.clone()));
        let flat = Arc::new(Vector::from_scalars(&dt, &data).unwrap());
        let len = data.len();
        let codes = (0..len).rev().map(|i| i as u32).collect::<Vec<_>>();
        let dictionary = Arc::new(Vector::Dictionary(DictionaryVector {
            values: flat.clone(),
            indices: AlignedBuffer::from_slice(&codes),
            nulls: Some(Bitmap::from_bools(
                &(0..len).map(|i| i != 5).collect::<Vec<_>>(),
            )),
        }));
        let schema = Arc::new(Schema::new(vec![Field::new("s", dt.clone(), true)]));
        for input in [flat, dictionary] {
            let batch = RowVector::new(schema.clone(), vec![input]).unwrap();
            let active = SelectivityVector::from_bitmap(Bitmap::from_bools(
                &(0..len).map(|i| i % 3 != 0).collect::<Vec<_>>(),
            ));
            for (k, literals) in [
                (2, vec!["ab", "a\0"]),
                (1, vec!["é", "É"]),
                (2, vec!["éa", "Éb"]),
                (1, vec!["😀"]),
                (4, vec!["abcd"]),
                (1, vec!["%", "_"]),
            ] {
                for negated in [false, true] {
                    for has_null in [false, true] {
                        let mut list: Vec<_> = literals.iter().map(|&s| lit(s)).collect();
                        if has_null {
                            list.push(lit(ScalarValue::Null(dt.clone())));
                        }
                        let input = substring(1, k);
                        let predicate = Expr::InList {
                            expr: Box::new(input.clone()),
                            list: list.clone(),
                            negated,
                        };
                        for mask in [None, Some(&active)] {
                            let expected =
                                super::super::eval_expr_with_active(&predicate, &batch, mask)
                                    .unwrap();
                            let expected =
                                goose_vector::select_boolean(&expected, true, mask).unwrap();
                            assert_eq!(
                                short_prefix_in_filter(&input, &list, negated, &batch, mask)
                                    .unwrap(),
                                expected
                            );
                        }
                    }
                }
            }
            for (start, k, items) in [
                (0, 2, vec!["ab"]),
                (-1, 1, vec!["a"]),
                (1, -1, vec!["a"]),
                (1, 2, vec!["a"]),
                (1, 2, vec!["ab", "éa"]),
                (1, 1, vec!["e\u{301}"]),
                (1, 5, vec!["abcde"]),
            ] {
                let list = items.into_iter().map(lit).collect::<Vec<_>>();
                assert!(
                    short_prefix_in_filter(&substring(start, k), &list, false, &batch, None)
                        .is_none()
                );
            }
        }
    }
    #[test]
    fn masked_case_binds_qualified_columns_with_dots_before_gathering() {
        let ty = DataType::Int64;
        let schema = Arc::new(Schema::new(vec![
            Field::new("q.a.b", ty.clone(), false),
            Field::new("a.b", ty.clone(), false),
        ]));
        let values =
            |a: i64, b: i64| Arc::new(Vector::from_scalars(&ty, &[a.into(), b.into()]).unwrap());
        let batch = RowVector::new(schema, vec![values(0, 2), values(9, 9)]).unwrap();
        let column = goose_ir::qualified_col("q", "a.b");
        let expr = Expr::Case {
            operand: None,
            when_then: vec![
                (column.clone().eq(lit(0i64)), lit(-1i64)),
                (
                    lit(true),
                    goose_ir::binary(lit(6i64), BinaryOp::IntDiv, column),
                ),
            ],
            else_expr: None,
            data_type: DataType::Int64,
        };
        let value = eval_expr(&expr, &batch).unwrap();
        assert_eq!(
            [value.get_scalar(0), value.get_scalar(1)],
            [(-1i64).into(), 3i64.into()]
        );
    }

    #[test]
    fn native_literal_membership_matches_predicate_equality_for_each_type() {
        use ScalarValue::*;
        for (a, b, miss) in [
            (Boolean(true), Boolean(false), Boolean(true)),
            (Date32(-4), Date32(0), Date32(3)),
            (TimestampMicros(-1), TimestampMicros(9), TimestampMicros(12)),
            (Float32(-0.), Float32(f32::NAN), Float32(3.)),
            (
                Float64(-0.),
                Float64(f64::from_bits(0xfff8000000000001)),
                Float64(3.),
            ),
        ] {
            let ty = a.data_type();
            let positive_zero = match &a {
                Float32(_) => Float32(0.),
                Float64(_) => Float64(0.),
                _ => a.clone(),
            };
            let values = [positive_zero, b.clone(), miss, Null(ty.clone())];
            let keys = [a, b, Null(ty.clone())];
            let items: Vec<_> = keys.iter().cloned().map(lit).collect();
            for negate in [false, true] {
                let output =
                    literal_in(&Vector::from_scalars(&ty, &values).unwrap(), &items, negate)
                        .unwrap();
                for (r, v) in values.iter().enumerate() {
                    let found = keys
                        .iter()
                        .any(|k| k.sql_partial_cmp(v).is_some_and(|o| o.is_eq()));
                    let expected = if found {
                        Boolean(!negate)
                    } else {
                        Null(DataType::Boolean)
                    };
                    assert_eq!(output.get_scalar(r), expected);
                }
            }
        }
    }

    #[test]
    fn selected_case_masks_inactive_rows_and_skips_their_errors() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
        let null = ScalarValue::Null(DataType::Int64);
        let vals = vec![0i64.into(), 1i64.into(), 2i64.into(), null.clone()];
        let batch = RowVector::new(
            schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &vals).unwrap(),
            )],
        )
        .unwrap()
        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            false, true, true, true,
        ])));
        let safe = col("v").eq(lit(1i64));
        let guarded = goose_ir::binary(lit(4i64), BinaryOp::IntDiv, col("v")).eq(lit(4i64));
        for predicate in [safe, guarded] {
            for otherwise in [Some(lit(7i64)), None] {
                let miss = otherwise
                    .as_ref()
                    .map_or_else(|| null.clone(), |_| 7i64.into());
                let expr = Expr::Case {
                    operand: None,
                    when_then: vec![(predicate.clone(), col("v"))],
                    else_expr: otherwise.map(Box::new),
                    data_type: DataType::Int64,
                };
                let result = eval_expr(&expr, &batch).unwrap();
                assert_eq!(
                    (0..4).map(|i| result.get_scalar(i)).collect::<Vec<_>>(),
                    [null.clone(), 1i64.into(), miss.clone(), miss]
                );
            }
        }
    }

    #[test]
    fn literal_in_preserves_unknown_and_rejects_lossy_casts() {
        let input = Vector::from_scalars(
            &DataType::Int32,
            &[1i32.into(), 2i32.into(), ScalarValue::Null(DataType::Int32)],
        )
        .unwrap();
        let null = ScalarValue::Null(DataType::Boolean);
        for negated in [false, true] {
            let list = [lit(1i64), lit(ScalarValue::Null(DataType::Int64))];
            let result = literal_in(&input, &list, negated).unwrap();
            assert_eq!(
                (0..3).map(|i| result.get_scalar(i)).collect::<Vec<_>>(),
                [(!negated).into(), null.clone(), null.clone()]
            );
        }
        assert!(literal_in(&input, &[lit(ScalarValue::Decimal128(15, 2, 1))], false).is_none());
        let longs = ["alpha_longer_than_inline", "missing_long_literal"];
        let strings = Vector::from_scalars(
            &DataType::Utf8,
            &longs
                .iter()
                .map(|v| ScalarValue::Utf8(v.to_string()))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let list = ["a", "b", "c", "d", longs[0]].map(lit);
        let v = literal_in(&strings, &list, false).unwrap();
        assert_eq!(
            [v.get_scalar(0), v.get_scalar(1)],
            [true.into(), false.into()]
        );
    }
}
