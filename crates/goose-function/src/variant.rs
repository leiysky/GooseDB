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

//! Vectorized semi-structured `Variant` & JSON scalar kernels.

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::variant::PathSegment;
use goose_ir::variant::VariantBuilder;
use goose_ir::variant::VariantPath;
use goose_ir::variant::VariantRef;
use goose_ir::variant::parse_json;
use goose_ir::variant::parse_json_into;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Utf8Type;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::error::FunctionError;

pub(crate) fn eval_map(
    keys: &Vector,
    values: &Vector,
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let mut output = VariantVectorBuilder::with_capacity(len);
    let mut builder = VariantBuilder::new();
    let mut scratch = String::new();
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row)) || keys.is_null(row) || values.is_null(row) {
            output.append_null();
            continue;
        }
        let (Some(VariantRef::Array(keys)), Some(VariantRef::Array(values))) =
            (keys.variant_at(row), values.variant_at(row))
        else {
            // The type checker admits any VARIANT; a non-array value is a data error.
            exn::bail!(FunctionError::invalid_sql(
                "MAP requires key and value arrays"
            ));
        };
        if keys.len() != values.len() {
            exn::bail!(FunctionError::invalid_sql(
                "MAP key and value arrays must have the same length"
            ));
        }
        builder.clear();
        builder.begin_object();
        for (key, value) in keys.iter().zip(values.iter()) {
            let name = match key {
                VariantRef::Array(_) | VariantRef::Object(_) => None,
                _ => key.display_text(&mut scratch),
            }
            .ok_or_else(|| FunctionError::invalid_sql("MAP keys must be non-null scalars"))?;
            builder.add_string(name).map_err(FunctionError::from_ir)?;
            builder.add_value(value).map_err(FunctionError::from_ir)?;
        }
        if builder
            .end_object_with_key_count()
            .map_err(FunctionError::from_ir)?
            != keys.len()
        {
            exn::bail!(FunctionError::invalid_sql(
                "MAP contains duplicate object keys"
            ));
        }
        output
            .try_append_builder(&mut builder)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(output.finish()))
}

pub(crate) fn eval_make_array(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let mut out = VariantVectorBuilder::with_capacity(len);
    let mut builder = VariantBuilder::new();
    for row in 0..len {
        if active.is_some_and(|mask| !mask.is_selected(row)) {
            out.append_null();
            continue;
        }
        builder.clear();
        builder.begin_array();
        for arg in args {
            // Borrow variable-width payloads directly from the input column.
            match arg.decoded_row(row) {
                None => {
                    builder.add_json_null();
                    continue;
                }
                Some((Vector::Constant(c), _)) => builder.add_scalar(&c.value),
                Some((Vector::Flat(FlatVector::Utf8 { views, buffers, .. }), i)) => {
                    builder.add_string(views[i].as_str(buffers))
                }
                Some((Vector::Flat(FlatVector::Binary { views, buffers, .. }), i)) => {
                    builder.add_binary(views[i].0.as_bytes(buffers))
                }
                Some((Vector::Flat(FlatVector::Variant { slices, arena, .. }), i)) => {
                    builder.add_value(slices[i].as_variant(arena.as_slice()))
                }
                Some((v, i)) => builder.add_scalar(&v.get_scalar(i)),
            }
            .map_err(FunctionError::from_ir)?;
        }
        builder.end_array().map_err(FunctionError::from_ir)?;
        out.try_append_builder(&mut builder)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(out.finish()))
}

pub(crate) fn eval_string_split(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    _: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0
        || active.is_some_and(SelectivityVector::is_empty_selection)
        || args.iter().any(|arg| arg.data_type() == DataType::Null)
    {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    let strings = |v: &Vector| {
        v.downcast::<Utf8Type>()
            .ok_or_else(|| FunctionError::type_mismatch("STRING_SPLIT expects strings"))
    };
    let texts = strings(args[0])?;
    let delimiters = strings(args[1])?;
    let mut out = VariantVectorBuilder::with_capacity(len);
    let mut builder = VariantBuilder::new();
    for row in 0..len {
        if active.is_some_and(|m| !m.is_selected(row)) {
            out.append_null();
            continue;
        }
        let Some((text, delimiter)) = texts.get(row).zip(delimiters.get(row)) else {
            out.append_null();
            continue;
        };
        builder.clear();
        builder.begin_array();
        // Array trailer and root entry take sixteen bytes. Each string also needs
        // its four-byte length and an eight-byte array entry.
        let mut encoded = 16usize;
        let mut push = |part: &str| -> exn::Result<(), FunctionError> {
            encoded = encoded.saturating_add(12).saturating_add(part.len());
            if encoded > goose_vector::MAX_STRING_BYTES {
                exn::bail!(FunctionError::overflow(
                    "STRING_SPLIT exceeds scalar array size limit"
                ));
            }
            builder.add_string(part).map_err(FunctionError::from_ir)?;
            Ok(())
        };
        if delimiter.is_empty() {
            for ch in text.chars() {
                push(ch.encode_utf8(&mut [0; 4]))?;
            }
        } else {
            for part in text.split(delimiter) {
                push(part)?;
            }
        }
        builder.end_array().map_err(FunctionError::from_ir)?;
        out.try_append_builder(&mut builder)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(out.finish()))
}

pub(crate) fn eval_series(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
    inclusive: bool,
) -> exn::Result<Vector, FunctionError> {
    let mut out = VariantVectorBuilder::with_capacity(len);
    let mut builder = VariantBuilder::new();
    for row in 0..len {
        if active.is_some_and(|mask| !mask.is_selected(row))
            || args.iter().any(|arg| arg.is_null(row))
        {
            out.append_null();
            continue;
        }
        let integer = |v: &Vector| {
            v.get_scalar(row)
                .as_integer()
                .ok_or_else(|| FunctionError::type_mismatch("GENERATE_SERIES expects integers"))
        };
        let start = integer(args[0])?;
        let stop = integer(args[1])?;
        let step = args.get(2).map(|v| integer(v)).transpose()?.unwrap_or(1);
        if step == 0 {
            exn::bail!(FunctionError::invalid_sql(
                "GENERATE_SERIES step must be nonzero"
            ));
        }
        let count = if (step > 0 && stop >= start) || (step < 0 && stop <= start) {
            (stop - start).abs().div_euclid(step.abs())
                + i128::from(inclusive || (stop - start) % step != 0)
        } else {
            0
        };
        // Each signed integer needs up to eight payload bytes and an eight-byte entry.
        if count > ((goose_vector::MAX_STRING_BYTES - 16) / 16) as i128 {
            exn::bail!(FunctionError::overflow(
                "GENERATE_SERIES exceeds scalar array size limit"
            ));
        }
        builder.clear();
        builder.begin_array();
        for k in 0..count {
            let value = i64::try_from(start + k * step).map_err(|_| {
                FunctionError::overflow("GENERATE_SERIES value is out of range for BIGINT")
            })?;
            builder.add_i64(value);
        }
        builder.end_array().map_err(FunctionError::from_ir)?;
        out.try_append_builder(&mut builder)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(out.finish()))
}

/// `PARSE_JSON(str)` (`strict = true`) and `TRY_PARSE_JSON(str)` (`strict = false`).
pub fn eval_parse_json(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    strict: bool,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    if len == 0 || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    if arg.data_type() == DataType::Variant {
        return Ok(arg.clone());
    }
    if arg.data_type() == DataType::Null {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    if let Vector::Constant(c) = arg {
        if c.value.is_null() {
            return Ok(Vector::new_null(DataType::Variant, len));
        }
        let ScalarValue::Utf8(s) = &c.value else {
            exn::bail!(FunctionError::type_mismatch(format!(
                "PARSE_JSON expects Utf8, got {}",
                c.value.data_type()
            )));
        };
        return match parse_json(s) {
            Ok(v) => Ok(Vector::new_constant(ScalarValue::Variant(v), len)),
            Err(e) if strict => Err(FunctionError::from_ir(e).into()),
            Err(_) => Ok(Vector::new_null(DataType::Variant, len)),
        };
    }

    let flat = arg.to_flat();
    let FlatVector::Utf8 {
        views,
        buffers,
        nulls,
    } = &flat
    else {
        exn::bail!(FunctionError::type_mismatch(format!(
            "PARSE_JSON expects Utf8, got {}",
            flat.data_type()
        )));
    };
    let mut out = VariantVectorBuilder::with_capacity(len);
    let mut vb = VariantBuilder::new();
    for (i, view) in views.as_slice().iter().enumerate() {
        if active.is_some_and(|s| !s.is_selected(i)) || nulls.as_ref().is_some_and(|n| !n.is_set(i))
        {
            out.append_null();
            continue;
        }
        let s = view.as_str(buffers);
        vb.clear();
        match parse_json_into(s, &mut vb) {
            Ok(()) => out
                .try_append_builder(&mut vb)
                .map_err(FunctionError::from_vector)?,
            Err(e) if strict => return Err(FunctionError::from_ir(e).into()),
            Err(_) => {
                vb.clear();
                out.append_null();
            }
        }
    }
    Ok(Vector::Flat(out.finish()))
}

/// `TO_JSON(variant_or_scalar)` -> UTF-8 JSON text (`JsonNull` -> `"null"`, SQL `NULL` -> SQL
/// `NULL`).
pub fn eval_to_json(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    if len == 0 || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    if arg.data_type() == DataType::Null {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    if let Vector::Constant(c) = arg {
        if c.value.is_null() {
            return Ok(Vector::new_null(DataType::Utf8, len));
        }
        let json = scalar_to_json_str(&c.value)?;
        return Ok(Vector::new_constant(ScalarValue::Utf8(json), len));
    }
    let flat = arg.to_flat();
    let mut out = StringViewBuilder::with_capacity(len);
    if let FlatVector::Variant {
        slices,
        arena,
        nulls,
    } = &flat
    {
        let arena_s = arena.as_slice();
        let mut scratch = String::new();
        for (i, slice) in slices.as_slice().iter().enumerate() {
            if active.is_some_and(|s| !s.is_selected(i))
                || nulls.as_ref().is_some_and(|n| !n.is_set(i))
            {
                out.append_null();
                continue;
            }
            scratch.clear();
            goose_ir::variant::write_variant_json(slice.as_variant(arena_s), &mut scratch);
            out.try_append_str(&scratch)
                .map_err(FunctionError::from_vector)?;
        }
    } else {
        for i in 0..len {
            if active.is_some_and(|s| !s.is_selected(i)) || flat.is_null(i) {
                out.append_null();
                continue;
            }
            let s = scalar_to_json_str(&flat.get_scalar(i))?;
            out.try_append_str(&s).map_err(FunctionError::from_vector)?;
        }
    }
    Ok(Vector::Flat(out.finish()))
}

fn scalar_to_json_str(sv: &ScalarValue) -> exn::Result<String, FunctionError> {
    if let ScalarValue::Variant(v) = sv {
        return Ok(v.to_json_string());
    }
    let casted = sv
        .cast_to(&DataType::Variant)
        .map_err(FunctionError::from_ir)?;
    match casted {
        ScalarValue::Variant(v) => Ok(v.to_json_string()),
        _ => unreachable!(),
    }
}

/// Numeric SQL subscripts are one-based. Negative bounds count back from the end.
pub(crate) fn eval_subscript(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    _: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let parsed;
    let src = if args[0].data_type() == DataType::Utf8 {
        parsed = eval_parse_json(args[0], active, true)?;
        &parsed
    } else {
        args[0]
    };
    let mut out = VariantVectorBuilder::with_capacity(len);
    let mut builder = VariantBuilder::new();
    for row in 0..len {
        if active.is_some_and(|mask| !mask.is_selected(row)) {
            out.append_null();
            continue;
        }
        let Some(array) = src.variant_at(row).and_then(|v| v.as_array()) else {
            out.append_null();
            continue;
        };
        let n = array.len() as i128;
        let position = |arg: &Vector| {
            arg.get_scalar(row)
                .as_integer()
                .map(|x| if x < 0 { n + x + 1 } else { x })
        };
        let Some(lo) = position(args[1]) else {
            out.append_null();
            continue;
        };
        if let Some(end) = args.get(2) {
            let Some(hi) = position(end) else {
                out.append_null();
                continue;
            };
            builder.clear();
            builder.begin_array();
            for index in (lo - 1).clamp(0, n)..hi.clamp(0, n) {
                builder
                    .add_value(array.get(index as usize).expect("bounded array index"))
                    .map_err(FunctionError::from_ir)?;
            }
            builder.end_array().map_err(FunctionError::from_ir)?;
            out.try_append_builder(&mut builder)
                .map_err(FunctionError::from_vector)?;
        } else if let Some(value) = usize::try_from(lo - 1).ok().and_then(|i| array.get(i)) {
            builder.clear();
            builder.add_value(value).map_err(FunctionError::from_ir)?;
            out.try_append_builder(&mut builder)
                .map_err(FunctionError::from_vector)?;
        } else {
            out.append_null();
        }
    }
    Ok(Vector::Flat(out.finish()))
}

enum LookupKey<'a> {
    ExactField(&'a str),
    Index(i64),
    ParsedPath(&'a VariantPath),
    DynamicPath(&'a str),
}

fn eval_path<'a>(mut cur: VariantRef<'a>, path: &VariantPath) -> Option<VariantRef<'a>> {
    for seg in path.segments() {
        cur = match seg {
            PathSegment::Field(k) => cur.get_field(k)?,
            PathSegment::Index(i) => cur.get_index(*i)?,
        };
    }
    Some(cur)
}

/// Reads scalar JSON text or Variant values using a strict rooted path.
pub fn eval_json_extract_scalar(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    _out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0
        || active.is_some_and(|select| select.active_count() == 0)
        || args.iter().any(|arg| arg.data_type() == DataType::Null)
    {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    let paths = args[1]
        .downcast::<Utf8Type>()
        .ok_or_else(|| FunctionError::type_mismatch("JSON_EXTRACT_SCALAR expects a UTF-8 path"))?;
    let texts = match args[0].data_type() {
        DataType::Utf8 => Some(
            args[0]
                .downcast::<Utf8Type>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected UTF-8 JSON input"))?,
        ),
        DataType::Variant => None,
        _ => exn::bail!(FunctionError::type_mismatch(
            "JSON_EXTRACT_SCALAR expects JSON text or Variant"
        )),
    };
    let mut last_path = None::<(&str, VariantPath)>;
    let mut builder = VariantBuilder::new();
    let mut bytes = Vec::new();
    let mut scratch = String::new();
    let constant = args.iter().all(|v| matches!(v, Vector::Constant(_)));
    let rows = if constant { 1 } else { len };
    let mut out = StringViewBuilder::with_capacity(rows);
    for row in 0..rows {
        if !constant && active.is_some_and(|s| !s.is_selected(row)) {
            out.append_null();
            continue;
        }
        let Some(path) = paths.get(row) else {
            out.append_null();
            continue;
        };
        let value = if let Some(texts) = &texts {
            let Some(text) = texts.get(row) else {
                out.append_null();
                continue;
            };
            builder.clear();
            bytes.clear();
            parse_json_into(text, &mut builder).map_err(FunctionError::from_ir)?;
            builder
                .finish_append_to(&mut bytes)
                .map_err(FunctionError::from_ir)?;
            VariantRef::from_trusted_bytes(&bytes)
        } else {
            let Some(value) = args[0].variant_at(row) else {
                out.append_null();
                continue;
            };
            value
        };
        if last_path.as_ref().is_none_or(|(key, _)| *key != path) {
            last_path = Some((
                path,
                VariantPath::parse_strict_json_path(path).map_err(FunctionError::from_ir)?,
            ));
        }
        let (_, parsed) = last_path.as_ref().expect("path cached");
        match eval_path(value, parsed) {
            None | Some(VariantRef::Object(_) | VariantRef::Array(_) | VariantRef::JsonNull) => {
                out.append_null()
            }
            Some(v) => out
                .try_append_str(v.display_text(&mut scratch).expect("non-null scalar"))
                .map_err(FunctionError::from_vector)?,
        }
    }
    let result = Vector::Flat(out.finish());
    if constant {
        return Vector::new_constant(result.get_scalar(0), len)
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }
    Ok(result)
}

fn eval_lookup<'a>(v: VariantRef<'a>, key: LookupKey<'_>) -> Option<VariantRef<'a>> {
    match key {
        LookupKey::ExactField(k) => v.get_field(k),
        LookupKey::Index(idx) => v.get_index(idx),
        LookupKey::ParsedPath(path) => eval_path(v, path),
        LookupKey::DynamicPath(s) => {
            let path = VariantPath::parse(s).ok()?;
            eval_path(v, &path)
        }
    }
}

/// Evaluates `VARIANT_GET`, `VARIANT_GET_STR`, `VARIANT_GET_FIELD`, `VARIANT_GET_FIELD_STR`,
/// `JSON_EXTRACT`, and `JSON_EXTRACT_STRING`.
pub fn eval_variant_get(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    as_str: bool,
    exact_field: bool,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let out_dt = if as_str {
        DataType::Utf8
    } else {
        DataType::Variant
    };
    if len == 0 || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(out_dt, len));
    }
    let target = args[0];
    let key_vec = args[1];

    if target.data_type() == DataType::Null {
        return Ok(Vector::new_null(out_dt, len));
    }
    let src = variant_input(target, active)?;
    let src = src.as_ref();

    if key_vec.data_type() == DataType::Null {
        return Ok(Vector::new_null(out_dt, len));
    }

    // Pre-parse constant key/path once per batch.
    enum ConstKey {
        Null,
        ExactField(String),
        Index(i64),
        Path(Option<VariantPath>),
    }

    let const_key = if let Vector::Constant(c) = key_vec {
        Some(if c.value.is_null() {
            ConstKey::Null
        } else {
            match &c.value {
                ScalarValue::Utf8(s) => {
                    if exact_field {
                        ConstKey::ExactField(s.clone())
                    } else {
                        ConstKey::Path(VariantPath::parse(s).ok())
                    }
                }
                ScalarValue::Int32(i) => ConstKey::Index(i64::from(*i)),
                ScalarValue::Int64(i) => ConstKey::Index(*i),
                other => exn::bail!(FunctionError::type_mismatch(format!(
                    "Variant key must be Utf8 or integer, got {}",
                    other.data_type()
                ))),
            }
        })
    } else {
        None
    };

    if matches!(const_key, Some(ConstKey::Null)) {
        return Ok(Vector::new_null(out_dt, len));
    }
    if matches!(const_key, Some(ConstKey::Path(None))) {
        return Ok(Vector::new_null(out_dt, len));
    }

    // Constant-source + constant-key fast path.
    if let (Vector::Constant(sc), Some(ck)) = (src, &const_key) {
        if sc.value.is_null() {
            return Ok(Vector::new_null(out_dt, len));
        }
        let ScalarValue::Variant(vv) = &sc.value else {
            unreachable!()
        };
        let found = match ck {
            ConstKey::Null | ConstKey::Path(None) => None,
            ConstKey::ExactField(k) => eval_lookup(vv.as_ref(), LookupKey::ExactField(k)),
            ConstKey::Index(i) => eval_lookup(vv.as_ref(), LookupKey::Index(*i)),
            ConstKey::Path(Some(p)) => eval_lookup(vv.as_ref(), LookupKey::ParsedPath(p)),
        };
        return Ok(constant_lookup(found, as_str, len));
    }

    let src_flat = src.to_flat();
    let FlatVector::Variant {
        slices,
        arena,
        nulls: src_nulls,
    } = &src_flat
    else {
        unreachable!()
    };
    let key_flat = const_key.is_none().then(|| key_vec.to_flat());
    let lookup = |i: usize| {
        if active.is_some_and(|s| !s.is_selected(i))
            || src_nulls.as_ref().is_some_and(|n| !n.is_set(i))
        {
            return Ok(None);
        }
        let value = slices[i].as_variant(arena.as_slice());
        Ok(match &const_key {
            Some(ConstKey::ExactField(k)) => eval_lookup(value, LookupKey::ExactField(k)),
            Some(ConstKey::Index(idx)) => eval_lookup(value, LookupKey::Index(*idx)),
            Some(ConstKey::Path(Some(p))) => eval_lookup(value, LookupKey::ParsedPath(p)),
            Some(ConstKey::Null | ConstKey::Path(None)) => None,
            None => return lookup_dynamic(value, key_flat.as_ref().unwrap(), i, exact_field),
        })
    };

    collect_lookup(slices.len(), as_str, lookup)
}

fn constant_lookup(found: Option<VariantRef<'_>>, text: bool, len: usize) -> Vector {
    let value = if text {
        found
            .and_then(|v| v.to_display_string())
            .map(ScalarValue::Utf8)
            .unwrap_or(ScalarValue::Null(DataType::Utf8))
    } else {
        found
            .map(|v| ScalarValue::Variant(v.to_owned()))
            .unwrap_or(ScalarValue::Null(DataType::Variant))
    };
    Vector::new_constant(value, len)
}

fn variant_input<'a>(
    src: &'a Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<std::borrow::Cow<'a, Vector>, FunctionError> {
    match src.data_type() {
        DataType::Variant | DataType::Null => Ok(std::borrow::Cow::Borrowed(src)),
        DataType::Utf8 => Ok(std::borrow::Cow::Owned(eval_parse_json(src, active, true)?)),
        dt => exn::bail!(FunctionError::type_mismatch(format!(
            "Variant extraction expects Variant or Utf8, got {dt}"
        ))),
    }
}

/// Walk all literal field names within the input arena and materialize only the final value.
pub fn eval_variant_field_path(
    src: &Vector,
    fields: &[impl AsRef<str>],
    text: bool,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = src.len();
    if len == 0 || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(constant_lookup(None, text, len));
    }
    let src = variant_input(src, active)?;
    let src = src.as_ref();
    let lookup = |row| {
        src.variant_at(row).and_then(|root| {
            fields
                .iter()
                .try_fold(root, |v, key| v.get_field(key.as_ref()))
        })
    };
    if matches!(src, Vector::Constant(_)) {
        return Ok(constant_lookup(lookup(0), text, len));
    }
    collect_lookup(len, text, |i| {
        Ok(if active.is_none_or(|s| s.is_selected(i)) {
            lookup(i)
        } else {
            None
        })
    })
}

fn collect_lookup<'a>(
    len: usize,
    as_str: bool,
    lookup: impl Fn(usize) -> exn::Result<Option<VariantRef<'a>>, FunctionError>,
) -> exn::Result<Vector, FunctionError> {
    if as_str {
        let mut out = StringViewBuilder::with_capacity(len);
        let mut scratch = String::new();
        for i in 0..len {
            match lookup(i)?.and_then(|v| v.display_text(&mut scratch)) {
                Some(text) => out
                    .try_append_str(text)
                    .map_err(FunctionError::from_vector)?,
                None => out.append_null(),
            }
        }
        Ok(Vector::Flat(out.finish()))
    } else {
        let mut out = VariantVectorBuilder::with_capacity(len);
        let mut vb = VariantBuilder::new();
        for i in 0..len {
            match lookup(i)? {
                Some(v) => {
                    vb.clear();
                    vb.add_value(v).map_err(FunctionError::from_ir)?;
                    out.try_append_builder(&mut vb)
                        .map_err(FunctionError::from_vector)?;
                }
                None => out.append_null(),
            }
        }
        Ok(Vector::Flat(out.finish()))
    }
}

fn lookup_dynamic<'a>(
    vref: VariantRef<'a>,
    key_flat: &FlatVector,
    row: usize,
    exact_field: bool,
) -> exn::Result<Option<VariantRef<'a>>, FunctionError> {
    if key_flat.is_null(row) {
        return Ok(None);
    }
    match key_flat {
        FlatVector::Utf8 { views, buffers, .. } => {
            let s = views[row].as_str(buffers);
            if exact_field {
                Ok(eval_lookup(vref, LookupKey::ExactField(s)))
            } else {
                Ok(eval_lookup(vref, LookupKey::DynamicPath(s)))
            }
        }
        FlatVector::Int32 { values, .. } => {
            Ok(eval_lookup(vref, LookupKey::Index(i64::from(values[row]))))
        }
        FlatVector::Int64 { values, .. } => Ok(eval_lookup(vref, LookupKey::Index(values[row]))),
        other => exn::bail!(FunctionError::type_mismatch(format!(
            "Variant key must be Utf8 or integer, got {}",
            other.data_type()
        ))),
    }
}

enum VariantSource<'a> {
    Const(&'a goose_ir::VariantValue),
    Flat(FlatVector),
}

fn prepare_variant_unary<'a>(
    arg: &'a Vector,
    active: Option<&SelectivityVector>,
    out_dt: &DataType,
    fn_name: &str,
) -> exn::Result<Result<VariantSource<'a>, Vector>, FunctionError> {
    let len = arg.len();
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || arg.data_type() == DataType::Null
    {
        return Ok(Err(Vector::new_null(out_dt.clone(), len)));
    }
    if let Vector::Constant(c) = arg {
        if c.value.is_null() {
            return Ok(Err(Vector::new_null(out_dt.clone(), len)));
        }
        let ScalarValue::Variant(v) = &c.value else {
            exn::bail!(FunctionError::type_mismatch(format!(
                "{fn_name} expects Variant, got {}",
                c.value.data_type()
            )));
        };
        return Ok(Ok(VariantSource::Const(v)));
    }
    let flat = arg.to_flat();
    if !matches!(flat, FlatVector::Variant { .. }) {
        exn::bail!(FunctionError::type_mismatch(format!(
            "{fn_name} expects Variant, got {}",
            flat.data_type()
        )));
    }
    Ok(Ok(VariantSource::Flat(flat)))
}

/// `VARIANT_TYPEOF(v)` -> UTF-8 runtime type tag name.
pub fn eval_variant_typeof(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    let src = match prepare_variant_unary(arg, active, &DataType::Utf8, "VARIANT_TYPEOF")? {
        Ok(src) => src,
        Err(v) => return Ok(v),
    };
    match src {
        VariantSource::Const(v) => Ok(Vector::new_constant(
            ScalarValue::Utf8(v.as_ref().type_name().to_string()),
            len,
        )),
        VariantSource::Flat(FlatVector::Variant {
            slices,
            arena,
            nulls,
        }) => {
            let arena_s = arena.as_slice();
            let mut out = StringViewBuilder::with_capacity(len);
            for (i, slice) in slices.as_slice().iter().enumerate() {
                if active.is_some_and(|s| !s.is_selected(i))
                    || nulls.as_ref().is_some_and(|n| !n.is_set(i))
                {
                    out.append_null();
                } else {
                    out.try_append_str(slice.as_variant(arena_s).type_name())
                        .map_err(FunctionError::from_vector)?;
                }
            }
            Ok(Vector::Flat(out.finish()))
        }
        VariantSource::Flat(_) => unreachable!(),
    }
}

/// `ARRAY_LENGTH(v)` -> `Int64` element count for Variant arrays, SQL `NULL` otherwise.
pub fn eval_array_length(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    let src = match prepare_variant_unary(arg, active, &DataType::Int64, "ARRAY_LENGTH")? {
        Ok(src) => src,
        Err(v) => return Ok(v),
    };
    match src {
        VariantSource::Const(v) => {
            let scalar = match v.as_ref() {
                VariantRef::Array(a) => ScalarValue::Int64(a.len() as i64),
                _ => ScalarValue::Null(DataType::Int64),
            };
            Ok(Vector::new_constant(scalar, len))
        }
        VariantSource::Flat(FlatVector::Variant {
            slices,
            arena,
            nulls,
        }) => {
            let arena_s = arena.as_slice();
            let mut vals = MutableBuffer::<i64>::with_capacity(len);
            let mut out_nulls = MutableBitmap::with_capacity(len);
            let mut has_nulls = false;
            for (i, slice) in slices.as_slice().iter().enumerate() {
                if active.is_some_and(|s| !s.is_selected(i))
                    || nulls.as_ref().is_some_and(|n| !n.is_set(i))
                {
                    has_nulls = true;
                    vals.push(0);
                    out_nulls.push(false);
                } else if let VariantRef::Array(a) = slice.as_variant(arena_s) {
                    vals.push(a.len() as i64);
                    out_nulls.push(true);
                } else {
                    has_nulls = true;
                    vals.push(0);
                    out_nulls.push(false);
                }
            }
            Ok(Vector::Flat(FlatVector::Int64 {
                values: vals.freeze(),
                nulls: has_nulls.then(|| out_nulls.freeze()),
            }))
        }
        VariantSource::Flat(_) => unreachable!(),
    }
}

fn build_object_keys_array<'a>(
    keys: impl IntoIterator<Item = &'a str>,
    vb: &mut VariantBuilder,
) -> exn::Result<(), FunctionError> {
    vb.clear();
    vb.begin_array();
    for k in keys {
        vb.add_string(k).map_err(FunctionError::from_ir)?;
    }
    vb.end_array().map_err(FunctionError::from_ir)?;
    Ok(())
}

/// `OBJECT_KEYS(v)` -> `Variant` array of sorted UTF-8 object keys, SQL `NULL` for non-objects.
pub fn eval_object_keys(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    let src = match prepare_variant_unary(arg, active, &DataType::Variant, "OBJECT_KEYS")? {
        Ok(src) => src,
        Err(v) => return Ok(v),
    };
    match src {
        VariantSource::Const(v) => {
            let scalar = match v.as_ref() {
                VariantRef::Object(obj) => {
                    let mut vb = VariantBuilder::new();
                    build_object_keys_array(obj.iter().map(|(k, _)| k), &mut vb)?;
                    ScalarValue::Variant(vb.finish().map_err(FunctionError::from_ir)?)
                }
                _ => ScalarValue::Null(DataType::Variant),
            };
            Ok(Vector::new_constant(scalar, len))
        }
        VariantSource::Flat(FlatVector::Variant {
            slices,
            arena,
            nulls,
        }) => {
            let arena_s = arena.as_slice();
            let mut out = VariantVectorBuilder::with_capacity(len);
            let mut vb = VariantBuilder::new();
            for (i, slice) in slices.as_slice().iter().enumerate() {
                if active.is_some_and(|s| !s.is_selected(i))
                    || nulls.as_ref().is_some_and(|n| !n.is_set(i))
                {
                    out.append_null();
                } else if let VariantRef::Object(obj) = slice.as_variant(arena_s) {
                    build_object_keys_array(obj.iter().map(|(k, _)| k), &mut vb)?;
                    out.try_append_builder(&mut vb)
                        .map_err(FunctionError::from_vector)?;
                } else {
                    out.append_null();
                }
            }
            Ok(Vector::Flat(out.finish()))
        }
        VariantSource::Flat(_) => unreachable!(),
    }
}

/// `IS_NULL_VALUE(v)` -> `true` for JSON `null` (`VariantRef::JsonNull`), `false` for non-null
/// Variant values, SQL `NULL` for SQL `NULL`.
pub fn eval_is_null_value(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    let src = match prepare_variant_unary(arg, active, &DataType::Boolean, "IS_NULL_VALUE")? {
        Ok(src) => src,
        Err(v) => return Ok(v),
    };
    match src {
        VariantSource::Const(v) => Ok(Vector::new_constant(
            ScalarValue::Boolean(v.as_ref().is_json_null()),
            len,
        )),
        VariantSource::Flat(FlatVector::Variant {
            slices,
            arena,
            nulls,
        }) => {
            let arena_s = arena.as_slice();
            let mut vals = MutableBitmap::with_capacity(len);
            let mut out_nulls = MutableBitmap::with_capacity(len);
            let mut has_nulls = false;
            for (i, slice) in slices.as_slice().iter().enumerate() {
                if active.is_some_and(|s| !s.is_selected(i))
                    || nulls.as_ref().is_some_and(|n| !n.is_set(i))
                {
                    has_nulls = true;
                    vals.push(false);
                    out_nulls.push(false);
                } else {
                    vals.push(slice.as_variant(arena_s).is_json_null());
                    out_nulls.push(true);
                }
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: vals.freeze(),
                nulls: has_nulls.then(|| out_nulls.freeze()),
                len,
            }))
        }
        VariantSource::Flat(_) => unreachable!(),
    }
}

#[cfg(test)]
mod scalar_json_tests {
    use super::*;

    #[test]
    fn masked_scalar_extraction_preserves_lanes_and_skips_invalid_input() {
        let json =
            Vector::from_scalars(&DataType::Utf8, &[r#"{"x":17}"#.into(), "malformed".into()])
                .unwrap();
        let path = Vector::new_constant("$.x".into(), 2);
        let selected =
            SelectivityVector::from_bitmap(goose_vector::Bitmap::from_bools(&[true, false]));
        let args = [&json, &path];
        let output = eval_json_extract_scalar(&args, Some(&selected), &DataType::Utf8, 2).unwrap();
        assert_eq!(output.get_scalar(0), "17".into());
        assert!(output.is_null(1));
        assert!(eval_json_extract_scalar(&args, None, &DataType::Utf8, 2).is_err());
    }

    #[test]
    fn series_rejects_values_beyond_bigint() {
        let start = Vector::new_constant(ScalarValue::UInt64(u64::MAX - 1), 1);
        let stop = Vector::new_constant(ScalarValue::UInt64(u64::MAX), 1);
        assert!(eval_series(&[&start, &stop], None, 1, true).is_err());
        let start = Vector::new_constant(ScalarValue::Int64(i64::MAX - 1), 1);
        let stop = Vector::new_constant(ScalarValue::Int64(i64::MAX), 1);
        assert!(eval_series(&[&start, &stop], None, 1, true).is_ok());
    }

    /// Runs one series row; `Ok(None)` is a NULL row.
    fn series(
        args: &[ScalarValue],
        inclusive: bool,
    ) -> Result<Option<Vec<i64>>, goose_ir::ErrorCode> {
        let vectors: Vec<Vector> = args
            .iter()
            .map(|value| Vector::new_constant(value.clone(), 1))
            .collect();
        let refs: Vec<&Vector> = vectors.iter().collect();
        let out = eval_series(&refs, None, 1, inclusive).map_err(|err| err.code)?;
        Ok(out.variant_at(0).map(|value| {
            let VariantRef::Array(items) = value else {
                panic!("expected an array, got {value:?}");
            };
            items
                .iter()
                .map(|item| match item {
                    VariantRef::Int(v) => v,
                    other => panic!("expected an integer, got {other:?}"),
                })
                .collect()
        }))
    }

    #[test]
    fn series_steps_cover_empty_negative_and_boundary_ranges() {
        let int = ScalarValue::Int64;
        let (min, max) = (i64::MIN, i64::MAX);
        // (arguments, GENERATE_SERIES result, RANGE result)
        let cases: [(Vec<ScalarValue>, Vec<i64>, Vec<i64>); 11] = [
            (vec![int(1), int(5)], vec![1, 2, 3, 4, 5], vec![1, 2, 3, 4]),
            (
                vec![int(1), int(10), int(3)],
                vec![1, 4, 7, 10],
                vec![1, 4, 7],
            ),
            (vec![int(1), int(9), int(3)], vec![1, 4, 7], vec![1, 4, 7]),
            (vec![int(5), int(1), int(-2)], vec![5, 3, 1], vec![5, 3]),
            (vec![int(5), int(5)], vec![5], vec![]),
            (vec![int(5), int(1)], vec![], vec![]),
            (vec![int(1), int(5), int(-1)], vec![], vec![]),
            (
                vec![int(min), int(min + 2)],
                vec![min, min + 1, min + 2],
                vec![min, min + 1],
            ),
            (
                vec![int(max - 2), int(max), int(2)],
                vec![max - 2, max],
                vec![max - 2],
            ),
            (
                vec![int(min), int(max), int(max)],
                vec![min, -1, max - 1],
                vec![min, -1, max - 1],
            ),
            (
                vec![int(max), int(min), int(min)],
                vec![max, -1],
                vec![max, -1],
            ),
        ];
        for (args, inclusive, exclusive) in cases {
            assert_eq!(series(&args, true), Ok(Some(inclusive)), "{args:?}");
            assert_eq!(series(&args, false), Ok(Some(exclusive)), "{args:?}");
        }
        // Mixed integer widths and signedness share one exact domain.
        assert_eq!(
            series(&[ScalarValue::Int8(-2), ScalarValue::UInt64(2)], true),
            Ok(Some(vec![-2, -1, 0, 1, 2]))
        );
        // A NULL argument yields a NULL row rather than an empty array.
        assert_eq!(
            series(&[int(1), ScalarValue::Null(DataType::Int64)], true),
            Ok(None)
        );
        for inclusive in [true, false] {
            assert_eq!(
                series(&[int(1), int(1), int(0)], inclusive),
                Err(goose_ir::ErrorCode::InvalidSql)
            );
            for args in [vec![int(0), int(max)], vec![int(min), int(max), int(1)]] {
                assert_eq!(
                    series(&args, inclusive),
                    Err(goose_ir::ErrorCode::Overflow),
                    "{args:?}"
                );
            }
        }
    }
}
