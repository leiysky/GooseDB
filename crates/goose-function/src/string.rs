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

//! String scalar functions (`UPPER`, `LOWER`, `LENGTH`, `SUBSTRING`, `CONCAT`, `||`, `LIKE`).

use std::fmt::Write as _;

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::ConcreteFlatVector;
use goose_vector::ConcreteFlatVectorBuilder;
use goose_vector::ConcreteVector;
use goose_vector::FlatVector;
use goose_vector::Int64Type;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Utf8Type;
use goose_vector::Vector;
use goose_vector::concrete::BooleanBuilder;

pub use self::like::LiteralLikeMatcher;
pub(crate) use self::like::LiteralPattern;
use self::like::eval_like_pattern;
use self::like::like_escape;
pub use self::like::match_literal_like;
use crate::error::FunctionError;

mod like;

pub fn eval_upper_lower(
    arg: &Vector,
    upper: bool,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    goose_vector::kernels::eval_string_upper_lower_with_active(
        arg,
        upper,
        active.and_then(SelectivityVector::bitmap),
    )
    .map_err(FunctionError::from_vector)
}

pub fn eval_length(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if arg.data_type() == DataType::Binary {
        return eval_octet_length(arg, active);
    }
    goose_vector::kernels::eval_string_length_with_active(
        arg,
        active.and_then(SelectivityVector::bitmap),
    )
    .map_err(FunctionError::from_vector)
}

pub fn eval_octet_length(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    goose_vector::kernels::eval_octet_length(arg, active.and_then(SelectivityVector::bitmap))
        .map_err(FunctionError::from_vector)
}

fn hex_bytes(bytes: &[u8], out: &mut String) -> exn::Result<(), FunctionError> {
    const DIGITS: &[u8; 16] = b"0123456789ABCDEF";
    let capacity = bytes
        .len()
        .checked_mul(2)
        .filter(|n| u32::try_from(*n).is_ok())
        .ok_or_else(|| FunctionError::overflow("Hex result exceeds string size limit"))?;
    out.try_reserve(capacity)
        .map_err(|_| FunctionError::overflow("Could not reserve hex result"))?;
    for &byte in bytes {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    Ok(())
}

pub fn eval_hex(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    if len == 0
        || arg.data_type() == DataType::Null
        || active.is_some_and(SelectivityVector::is_empty_selection)
    {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    let constant = matches!(arg, Vector::Constant(_));
    let input = if constant {
        arg.slice(0, 1)
    } else {
        arg.clone()
    };
    let source = input.try_to_flat().map_err(FunctionError::from_vector)?;
    let active = if constant {
        None
    } else {
        active.and_then(SelectivityVector::bitmap)
    };
    let valid = source.nulls();
    let mut result = StringViewBuilder::with_capacity(input.len());
    let mut scratch = String::new();
    macro_rules! rows {
        (|$i:ident| $write:expr) => {
            for $i in 0..input.len() {
                if active.is_none_or(|m| m.is_set($i)) && valid.is_none_or(|m| m.is_set($i)) {
                    scratch.clear();
                    $write;
                    result
                        .try_append_str(&scratch)
                        .map_err(FunctionError::from_vector)?;
                } else {
                    result.append_null();
                }
            }
        };
    }
    macro_rules! integer {
        ($($variant:ident),+) => {
            match &source {
                $(FlatVector::$variant { values, .. } => {
                    rows!(|i| {
                        let value = i128::from(values[i]);
                        if value < 0 {
                            write!(&mut scratch, "{:X}", value as i64 as u64).expect("write to String");
                        } else {
                            write!(&mut scratch, "{value:X}").expect("write to String");
                        }
                    });
                })+
                FlatVector::Utf8 { views, buffers, .. } => rows!(|i| hex_bytes(views[i].as_bytes(buffers), &mut scratch)?),
                FlatVector::Binary { views, buffers, .. } => rows!(|i| hex_bytes(views[i].0.as_bytes(buffers), &mut scratch)?),
                _ => exn::bail!(FunctionError::type_mismatch("Expected text, binary, or integer")),
            }
        };
    }
    integer!(Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64);
    let result = Vector::Flat(result.finish());
    Ok(if constant {
        Vector::new_constant(result.get_scalar(0), len)
    } else {
        result
    })
}

pub fn eval_unhex(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    if len == 0
        || arg.data_type() == DataType::Null
        || active.is_some_and(SelectivityVector::is_empty_selection)
    {
        return Ok(Vector::new_null(DataType::Binary, len));
    }
    let text = arg
        .downcast::<Utf8Type>()
        .ok_or_else(|| FunctionError::type_mismatch("UNHEX expects text"))?;
    let mut bytes = Vec::new();
    if let ConcreteVector::Const { value, .. } = &text {
        return if let Some(value) = value {
            goose_ir::types::decode_hex_into(value, &mut bytes).map_err(FunctionError::from_ir)?;
            Ok(Vector::new_constant(ScalarValue::Binary(bytes), len))
        } else {
            Ok(Vector::new_null(DataType::Binary, len))
        };
    }
    let active = active.and_then(SelectivityVector::bitmap);
    let mut output = BinaryViewBuilder::with_capacity(len);
    for row in 0..len {
        if let Some(value) = active
            .is_none_or(|m| m.is_set(row))
            .then(|| text.get(row))
            .flatten()
        {
            goose_ir::types::decode_hex_into(value, &mut bytes).map_err(FunctionError::from_ir)?;
            output
                .try_append(&bytes)
                .map_err(FunctionError::from_vector)?;
        } else {
            output.append_null();
        }
    }
    Ok(Vector::Flat(output.finish()))
}

/// Return the suffix after skipping Unicode scalar values. A prefix entirely
/// made of ASCII has identical byte and character offsets.
fn skip_chars(text: &str, count: usize) -> &str {
    if count >= text.len() {
        ""
    } else if text.as_bytes()[..count].is_ascii() {
        &text[count..]
    } else {
        text.char_indices()
            .nth(count)
            .map_or("", |(at, _)| &text[at..])
    }
}

fn edge_slice(text: &str, count: i64, left: bool) -> &str {
    let n = usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX);
    let boundary = if left == (count >= 0) {
        text.len() - skip_chars(text, n).len()
    } else if n == 0 {
        text.len()
    } else {
        text.char_indices().rev().nth(n - 1).map_or(0, |(at, _)| at)
    };
    if left {
        &text[..boundary]
    } else {
        &text[boundary..]
    }
}

fn substring_slice(text: &str, offset: i64, length: Option<i64>) -> &str {
    let start = if offset < 0 {
        text.chars().count() as i128 + i128::from(offset)
    } else {
        i128::from(offset) - 1
    };
    // Positions and lengths may independently reach the i64 limits. Use i128
    // for endpoints and clamp to the byte length, an upper bound on characters.
    let clamp = |index: i128| index.clamp(0, text.len() as i128) as usize;
    let Some(length) = length else {
        return skip_chars(text, clamp(start));
    };
    let other = start + i128::from(length);
    let lo = clamp(start.min(other));
    let hi = clamp(start.max(other));
    let tail = skip_chars(text, lo);
    &tail[..tail.len() - skip_chars(tail, hi - lo).len()]
}

fn scalar_i64(v: &ScalarValue) -> exn::Result<i64, FunctionError> {
    match v
        .cast_to(&DataType::Int64)
        .map_err(FunctionError::from_ir)?
    {
        ScalarValue::Int64(n) => Ok(n),
        _ => exn::bail!(FunctionError::type_mismatch("Expected integer")),
    }
}

fn trim_text<'a>(text: &'a str, trim_chars: Option<&str>, func: ScalarFunc) -> &'a str {
    let predicate =
        |ch: char| trim_chars.map_or_else(|| ch.is_whitespace(), |set| set.contains(ch));
    match func {
        ScalarFunc::Ltrim => text.trim_start_matches(predicate),
        ScalarFunc::Rtrim => text.trim_end_matches(predicate),
        _ => text.trim_matches(predicate),
    }
}

fn eval_string_scalar(
    func: ScalarFunc,
    args: &[ScalarValue],
    out: &DataType,
) -> exn::Result<ScalarValue, FunctionError> {
    if func == ScalarFunc::Concat {
        return concat_values(args.iter().filter(|value| !value.is_null()));
    }
    if let (ScalarFunc::ConcatWs, [sep, values @ ..]) = (func, args) {
        let ScalarValue::Utf8(sep) = sep else {
            return Ok(ScalarValue::Null(DataType::Utf8));
        };
        let mut result = String::new();
        let mut first = true;
        for value in values.iter().filter_map(|v| match v {
            ScalarValue::Utf8(s) => Some(s.as_str()),
            _ => None,
        }) {
            if !first {
                push_bounded(&mut result, sep)?;
            }
            push_bounded(&mut result, value)?;
            first = false;
        }
        return Ok(ScalarValue::Utf8(result));
    }
    if args.iter().any(ScalarValue::is_null) {
        return Ok(ScalarValue::Null(out.clone()));
    }
    match (func, args) {
        (ScalarFunc::ConcatStrict, [_, _]) => concat_values(args),
        (ScalarFunc::Left | ScalarFunc::Right, [ScalarValue::Utf8(s), count]) => {
            let result = edge_slice(s, scalar_i64(count)?, func == ScalarFunc::Left);
            Ok(ScalarValue::Utf8(result.to_owned()))
        }
        (ScalarFunc::Substring, [ScalarValue::Utf8(s), start, ..])
            if args.len() == 2 || args.len() == 3 =>
        {
            let offset = scalar_i64(start)?;
            let length = args.get(2).map(scalar_i64).transpose()?;
            Ok(ScalarValue::Utf8(
                substring_slice(s, offset, length).to_owned(),
            ))
        }
        (ScalarFunc::Like, [ScalarValue::Utf8(s), ScalarValue::Utf8(pattern), ..]) => {
            let esc = match args.get(2) {
                Some(ScalarValue::Utf8(e)) => like_escape(e)?,
                None => None,
                _ => exn::bail!(FunctionError::type_mismatch("LIKE ESCAPE expects a string")),
            };
            Ok(ScalarValue::Boolean(eval_like_pattern(s, pattern, esc)?))
        }
        (
            ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim,
            [ScalarValue::Utf8(s), tail @ ..],
        ) => {
            let trim_chars = tail.first().and_then(|v| match v {
                ScalarValue::Utf8(s) => Some(s.as_str()),
                _ => None,
            });
            Ok(ScalarValue::Utf8(trim_text(s, trim_chars, func).to_owned()))
        }
        (
            ScalarFunc::Replace,
            [
                ScalarValue::Utf8(s),
                ScalarValue::Utf8(from),
                ScalarValue::Utf8(to),
            ],
        ) => {
            if from.is_empty() {
                return Ok(ScalarValue::Utf8(s.clone()));
            }
            let mut result = String::new();
            let mut end = 0;
            for (at, matched) in s.match_indices(from.as_str()) {
                push_bounded(&mut result, &s[end..at])?;
                push_bounded(&mut result, to)?;
                end = at + matched.len();
            }
            push_bounded(&mut result, &s[end..])?;
            Ok(ScalarValue::Utf8(result))
        }
        (
            ScalarFunc::SplitPart,
            [
                ScalarValue::Utf8(s),
                ScalarValue::Utf8(delim),
                ScalarValue::Int64(index),
            ],
        ) => {
            let part = if delim.is_empty() {
                if matches!(index, -1 | 1) {
                    s.as_str()
                } else {
                    ""
                }
            } else if *index < 0 {
                usize::try_from(index.unsigned_abs() - 1)
                    .ok()
                    .and_then(|i| s.split(delim).count().checked_sub(i + 1))
                    .and_then(|i| s.split(delim).nth(i))
                    .unwrap_or("")
            } else if *index > 0 {
                usize::try_from(index - 1)
                    .ok()
                    .and_then(|i| s.split(delim).nth(i))
                    .unwrap_or("")
            } else {
                ""
            };
            Ok(ScalarValue::Utf8(part.to_owned()))
        }
        (ScalarFunc::StartsWith, [ScalarValue::Utf8(s), ScalarValue::Utf8(search)]) => {
            Ok(ScalarValue::Boolean(s.starts_with(search)))
        }
        (ScalarFunc::EndsWith, [ScalarValue::Utf8(s), ScalarValue::Utf8(search)]) => {
            Ok(ScalarValue::Boolean(s.ends_with(search)))
        }
        (ScalarFunc::Contains, [ScalarValue::Utf8(s), ScalarValue::Utf8(search)]) => {
            Ok(ScalarValue::Boolean(s.contains(search)))
        }
        (ScalarFunc::Strpos, [ScalarValue::Utf8(s), ScalarValue::Utf8(search)]) => {
            let index = s
                .find(search)
                .map_or(0, |at| s[..at].chars().count() as i64 + 1);
            Ok(ScalarValue::Int64(index))
        }
        (ScalarFunc::Reverse, [ScalarValue::Utf8(s)]) => {
            Ok(ScalarValue::Utf8(s.chars().rev().collect()))
        }
        (ScalarFunc::Repeat, [ScalarValue::Utf8(s), ScalarValue::Int64(n)]) => {
            let n = usize::try_from((*n).max(0)).map_err(|_| string_overflow())?;
            if s.len().checked_mul(n).is_none_or(|n| n > MAX_STRING_BYTES) {
                exn::bail!(string_overflow());
            }
            Ok(ScalarValue::Utf8(s.repeat(n)))
        }
        (
            ScalarFunc::Lpad | ScalarFunc::Rpad,
            [ScalarValue::Utf8(s), ScalarValue::Int64(n), tail @ ..],
        ) => {
            let n = usize::try_from((*n).max(0)).map_err(|_| string_overflow())?;
            let pad = match tail {
                [ScalarValue::Utf8(pad)] => pad.as_str(),
                _ => " ",
            };
            Ok(ScalarValue::Utf8(pad_to(
                s,
                n,
                pad,
                func == ScalarFunc::Lpad,
            )?))
        }
        _ => exn::bail!(FunctionError::invalid_sql(format!(
            "Invalid arguments for {func}"
        ))),
    }
}

fn valid_rows(nulls: &Option<Bitmap>, active: Option<&SelectivityVector>) -> Option<Bitmap> {
    match (nulls, active.and_then(SelectivityVector::bitmap)) {
        (Some(valid), Some(selected)) => Some(valid.bitwise_and(selected)),
        (None, selected) => selected.cloned(),
        (valid, None) => valid.clone(),
    }
}

// Storage predicates consume the flat hit bitmap directly. A NULL or
// unselected row must have both its hit bit and its validity bit cleared.
pub(crate) fn match_text(
    input: &ConcreteVector<Utf8Type>,
    active: Option<&SelectivityVector>,
    mut matcher: impl FnMut(&str) -> exn::Result<bool, FunctionError>,
) -> exn::Result<Vector, FunctionError> {
    let len = input.len();
    if let ConcreteVector::Const { value, .. } = input {
        let mut nulls = active.and_then(SelectivityVector::bitmap).cloned();
        let hit = match value {
            Some(text) => {
                len > 0 && active.is_none_or(|a| !a.is_empty_selection()) && matcher(text)?
            }
            None => {
                nulls = Some(Bitmap::new_all_unset(len));
                false
            }
        };
        let values = if hit {
            nulls.clone().unwrap_or_else(|| Bitmap::new_all_set(len))
        } else {
            Bitmap::new_all_unset(len)
        };
        return Ok(Vector::Flat(FlatVector::Boolean { values, nulls, len }));
    }
    if let ConcreteVector::Flat(flat) = input {
        let nulls = valid_rows(&flat.nulls, active);
        let mut bits = MutableBitmap::new_all_unset(len);
        let evaluate = |row: usize| -> exn::Result<(), FunctionError> {
            if matcher(flat.views[row].as_str(&flat.buffers))? {
                bits.set(row);
            }
            Ok(())
        };
        if let Some(valid) = &nulls {
            valid.iter_set_bits().try_for_each(evaluate)?;
        } else {
            (0..len).try_for_each(evaluate)?;
        }
        return Ok(Vector::Flat(FlatVector::Boolean {
            values: bits.freeze(),
            nulls,
            len,
        }));
    }
    let mut out = BooleanBuilder::with_capacity(len);
    let dictionary = match input {
        ConcreteVector::Dictionary {
            values,
            indices,
            nulls,
        } if values.len() < len => Some((values, indices, nulls)),
        _ => None,
    };
    if let Some((values, indices, nulls)) = dictionary {
        // Evaluate only referenced codes on active rows, retaining lazy error semantics.
        let mut cache = vec![None; values.len()];
        for (row, &code) in indices.as_slice().iter().enumerate() {
            if active.is_some_and(|a| !a.is_selected(row))
                || nulls.as_ref().is_some_and(|m| !m.is_set(row))
            {
                out.append_null();
            } else {
                let entry = &mut cache[code as usize];
                if entry.is_none() {
                    *entry = Some(values.get(code as usize).map(&mut matcher).transpose()?);
                }
                out.append_option(entry.expect("evaluated code"));
            }
        }
    } else {
        for row in 0..len {
            out.append_option(if active.is_none_or(|a| a.is_selected(row)) {
                input.get(row).map(&mut matcher).transpose()?
            } else {
                None
            });
        }
    }
    Ok(Vector::Flat(out.finish().upcast()))
}

fn eval_typed_text(
    func: ScalarFunc,
    inputs: &[ConcreteVector<Utf8Type>],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if func == ScalarFunc::Like
        && let [
            input,
            ConcreteVector::Const {
                value: Some(pattern),
                ..
            },
            rest @ ..,
        ] = inputs
    {
        match rest {
            [] => return match_literal_like(input, pattern, false, active),
            [
                ConcreteVector::Const {
                    value: Some(escape),
                    ..
                },
            ] => {
                return like::match_escaped_like(input, pattern, escape, active);
            }
            _ => {}
        }
    }
    let active = active.and_then(SelectivityVector::bitmap);
    let in_scope = |row| active.is_none_or(|a| a.is_set(row));
    match func {
        ScalarFunc::StartsWith | ScalarFunc::EndsWith | ScalarFunc::Contains | ScalarFunc::Like => {
            let mut out = BooleanBuilder::with_capacity(len);
            for row in 0..len {
                let values_at_row = if in_scope(row) {
                    inputs[0].get(row).zip(inputs[1].get(row))
                } else {
                    None
                };
                let result = match values_at_row {
                    Some((text, search)) => match func {
                        ScalarFunc::StartsWith => {
                            Some(text.as_bytes().starts_with(search.as_bytes()))
                        }
                        ScalarFunc::EndsWith => Some(text.as_bytes().ends_with(search.as_bytes())),
                        ScalarFunc::Contains => Some(text.contains(search)),
                        ScalarFunc::Like => match inputs.get(2) {
                            Some(escape) => escape
                                .get(row)
                                .map(|e| eval_like_pattern(text, search, like_escape(e)?))
                                .transpose()?,
                            None => Some(eval_like_pattern(text, search, None)?),
                        },
                        _ => unreachable!("boolean text function"),
                    },
                    None => None,
                };
                out.append_option(result);
            }
            Ok(Vector::Flat(out.finish().upcast()))
        }
        ScalarFunc::Concat | ScalarFunc::ConcatStrict => {
            let mut output = StringViewBuilder::with_capacity(len);
            let mut scratch = String::new();
            for row in 0..len {
                if !in_scope(row)
                    || (func == ScalarFunc::ConcatStrict
                        && inputs.iter().any(|arg| arg.is_null(row)))
                {
                    output.append_null();
                    continue;
                }
                scratch.clear();
                for value in inputs.iter().filter_map(|arg| arg.get(row)) {
                    push_bounded(&mut scratch, value)?;
                }
                output
                    .try_append_str(&scratch)
                    .map_err(FunctionError::from_vector)?;
            }
            Ok(Vector::Flat(output.finish()))
        }
        ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim => {
            let mut output = StringViewBuilder::with_capacity(len);
            for row in 0..len {
                if !in_scope(row) {
                    output.append_null();
                    continue;
                }
                let text = inputs[0].get(row);
                let trim = inputs.get(1).map(|chars| chars.get(row));
                if let (Some(text), None | Some(Some(_))) = (text, trim) {
                    output
                        .try_append_str(trim_text(text, trim.flatten(), func))
                        .map_err(FunctionError::from_vector)?;
                } else {
                    output.append_null();
                }
            }
            Ok(Vector::Flat(output.finish()))
        }
        _ => unreachable!("typed text function"),
    }
}

fn eval_substring(
    text: &ConcreteVector<Utf8Type>,
    start: &ConcreteVector<Int64Type>,
    length: Option<ConcreteVector<Int64Type>>,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let mut out = StringViewBuilder::with_capacity(text.len());
    for row in 0..text.len() {
        if active.is_some_and(|mask| !mask.is_selected(row)) {
            out.append_null();
            continue;
        }
        let length = length.as_ref().map(|v| v.get(row));
        if let (Some(text), Some(start), None | Some(Some(_))) =
            (text.get(row), start.get(row), length)
        {
            out.try_append_str(substring_slice(
                text,
                start.0,
                length.flatten().map(|n| n.0),
            ))
            .map_err(FunctionError::from_vector)?;
        } else {
            out.append_null();
        }
    }
    Ok(Vector::Flat(out.finish()))
}

pub fn eval_generic_string_func(
    func: ScalarFunc,
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if func == ScalarFunc::Substring
        && (2..=3).contains(&args.len())
        && args.iter().any(|arg| !matches!(arg, Vector::Constant(_)))
    {
        let length = match args.get(2) {
            Some(arg) => arg.downcast::<Int64Type>().map(Some),
            None => Some(None),
        };
        if let (Some(text), Some(start), Some(length)) = (
            args[0].downcast::<Utf8Type>(),
            args[1].downcast::<Int64Type>(),
            length,
        ) {
            return eval_substring(&text, &start, length, active);
        }
    }
    let typed_arity = match func {
        ScalarFunc::StartsWith
        | ScalarFunc::EndsWith
        | ScalarFunc::Contains
        | ScalarFunc::ConcatStrict => args.len() == 2,
        ScalarFunc::Like => (2..=3).contains(&args.len()),
        ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim => (1..=2).contains(&args.len()),
        ScalarFunc::Concat => true,
        _ => false,
    };
    if typed_arity && args.iter().any(|arg| !matches!(arg, Vector::Constant(_))) {
        let inputs: Option<Vec<_>> = args
            .iter()
            .map(|arg| {
                if arg.data_type() == DataType::Null {
                    Some(ConcreteVector::Const {
                        value: None,
                        len,
                        meta: (),
                    })
                } else {
                    arg.downcast::<Utf8Type>()
                }
            })
            .collect();
        if let Some(inputs) = inputs {
            return eval_typed_text(func, &inputs, active, len);
        }
    }
    crate::vectorize::eval_masked_scalar(args, active, out_type, len, |row| {
        eval_string_scalar(func, row, out_type)
    })
}

pub(crate) use goose_vector::MAX_STRING_BYTES;

fn concat_values<'a>(
    values: impl IntoIterator<Item = &'a ScalarValue>,
) -> exn::Result<ScalarValue, FunctionError> {
    use std::fmt::Write;
    let mut out = BoundedString(String::new());
    for value in values {
        write!(&mut out, "{value}").map_err(|_| string_overflow())?;
    }
    Ok(ScalarValue::Utf8(out.0))
}

struct BoundedString(String);

impl std::fmt::Write for BoundedString {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        push_bounded(&mut self.0, text).map_err(|_| std::fmt::Error)
    }
}

pub(crate) fn string_overflow() -> FunctionError {
    FunctionError::overflow("String result exceeds 16 MiB")
}

pub(crate) fn push_bounded(out: &mut String, s: &str) -> exn::Result<(), FunctionError> {
    if out.len().saturating_add(s.len()) > MAX_STRING_BYTES {
        exn::bail!(string_overflow());
    }
    out.try_reserve(s.len())
        .map_err(|_| FunctionError::overflow("Could not reserve string result"))?;
    out.push_str(s);
    Ok(())
}

fn pad_to(s: &str, length: usize, pad: &str, left: bool) -> exn::Result<String, FunctionError> {
    let mut actual = 0;
    let mut end = s.len();
    for (index, _) in s.char_indices() {
        if actual == length {
            end = index;
            break;
        }
        actual += 1;
    }
    let missing = length - actual;
    let pad_count = pad.chars().count();
    if missing == 0 || pad_count == 0 {
        if end > MAX_STRING_BYTES {
            exn::bail!(string_overflow());
        }
        return Ok(s[..end].to_owned());
    }
    let repeats = missing / pad_count;
    let remainder = pad
        .char_indices()
        .nth(missing % pad_count)
        .map_or(pad.len(), |(i, _)| i);
    let bytes = repeats
        .checked_mul(pad.len())
        .and_then(|n| n.checked_add(remainder))
        .and_then(|n| n.checked_add(end))
        .filter(|&n| n <= MAX_STRING_BYTES)
        .ok_or_else(string_overflow)?;
    let mut out = String::with_capacity(bytes);
    if !left {
        out.push_str(s);
    }
    for _ in 0..repeats {
        out.push_str(pad);
    }
    out.push_str(&pad[..remainder]);
    if left {
        out.push_str(s);
    }
    Ok(out)
}

#[cfg(test)]
mod typed_text_tests {
    use super::*;

    #[test]
    fn substring_counts_unicode_scalars_and_clamps_both_endpoints() {
        let indices = [i64::MIN, -8, -4, -1, 0, 1, 2, 5, 17, i64::MAX];
        for text in ["", "123456789", "🫛éa李", "abc😊e\u{301}é123456789"] {
            let chars: Vec<_> = text.chars().collect();
            let n = chars.len() as i128;
            for start in indices {
                for length in std::iter::once(None).chain(indices.map(Some)) {
                    let pos = if start < 0 {
                        n + i128::from(start)
                    } else {
                        i128::from(start) - 1
                    };
                    let end = length.map_or(n, |len| pos + i128::from(len));
                    let lo = pos.min(end).clamp(0, n) as usize;
                    let hi = pos.max(end).clamp(0, n) as usize;
                    let expected: String = chars[lo..hi].iter().collect();
                    assert_eq!(
                        substring_slice(text, start, length),
                        expected,
                        "{text:?}, {start}, {length:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn substring_propagates_dictionary_nulls_arguments_and_selection() {
        use goose_vector::AlignedBuffer;
        use goose_vector::Bitmap;
        use goose_vector::DictionaryVector;
        let text = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("é字符😀".into()),
                ScalarValue::Null(DataType::Utf8),
            ],
        )
        .unwrap();
        let text = Vector::Dictionary(DictionaryVector {
            values: std::sync::Arc::new(text),
            indices: AlignedBuffer::from_slice(&[0u32, 1, 0, 0, 0]),
            nulls: Some(Bitmap::from_bools(&[true, true, false, true, true])),
        });
        let length = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(2),
                ScalarValue::Int64(1),
                ScalarValue::Int64(1),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(-1),
            ],
        )
        .unwrap();
        let start = Vector::new_constant(ScalarValue::Int64(2), 5);
        let mask =
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, true, true, false]));
        let eval = |args: &[&Vector]| {
            eval_generic_string_func(ScalarFunc::Substring, args, Some(&mask), &DataType::Utf8, 5)
                .unwrap()
        };
        let out = eval(&[&text, &start, &length]);
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8("字符".into()));
        assert!((1..5).all(|i| out.is_null(i)));
        let text = Vector::new_constant(ScalarValue::Utf8("βxyz".into()), 5);
        let out = eval(&[&text, &start]);
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8("xyz".into()));
        assert!(out.is_null(4));
        let narrow = Vector::new_constant(ScalarValue::Int32(2), 5);
        let coerced = eval(&[&text, &narrow]);
        assert_eq!(coerced.get_scalar(0), out.get_scalar(0));
        assert!(coerced.is_null(4));
    }

    #[test]
    fn text_and_binary_kernels_use_unicode_rules_and_skip_inactive_errors() {
        let strings = ["ascii", "Straße", "ΟΣ", "é"];
        let text = Vector::from_scalars(
            &DataType::Utf8,
            &strings.map(|s| ScalarValue::Utf8(s.to_owned())),
        )
        .unwrap();
        let upper = eval_upper_lower(&text, true, None).unwrap();
        let lower = eval_upper_lower(&text, false, None).unwrap();
        assert_eq!(upper.get_scalar(1), ScalarValue::Utf8("STRASSE".to_owned()));
        assert_eq!(lower.get_scalar(2), ScalarValue::Utf8("ος".to_owned()));
        let lengths = eval_length(&text, None).unwrap();
        let octets = eval_octet_length(&text, None).unwrap();
        assert_eq!(lengths.get_scalar(1), ScalarValue::Int32(6));
        assert_eq!(octets.get_scalar(1), ScalarValue::Int32(7));
        let pattern = Vector::new_constant(ScalarValue::Utf8("%ß%".to_owned()), strings.len());
        let like = eval_generic_string_func(
            ScalarFunc::Like,
            &[&text, &pattern],
            None,
            &DataType::Boolean,
            strings.len(),
        )
        .unwrap();
        assert_eq!(like.get_scalar(1), ScalarValue::Boolean(true));
        assert_eq!(like.get_scalar(0), ScalarValue::Boolean(false));
        let masked = SelectivityVector::from_bitmap(goose_vector::Bitmap::from_bools(&[
            false, false, false, true,
        ]));
        let hex = eval_hex(&text, Some(&masked)).unwrap();
        assert_eq!(hex.get_scalar(3), ScalarValue::Utf8("C3A9".to_owned()));
        assert!(hex.is_null(0));
        let decode = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("zz".to_owned()),
                ScalarValue::Utf8("x".to_owned()),
                ScalarValue::Utf8("EF".to_owned()),
                ScalarValue::Utf8("C3a9".to_owned()),
            ],
        )
        .unwrap();
        let binary = eval_unhex(&decode, Some(&masked)).unwrap();
        assert_eq!(binary.get_scalar(3), ScalarValue::Binary(vec![0xc3, 0xa9]));
        assert!(binary.is_null(0));
    }
}
