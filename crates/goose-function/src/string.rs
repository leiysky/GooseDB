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
use goose_vector::ConcreteVector;
use goose_vector::FlatVector;
use goose_vector::Int64Type;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Utf8Type;
use goose_vector::Vector;

use crate::error::FunctionError;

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

enum LikePattern<'a> {
    Exact(&'a str),
    Prefix(&'a str),
    Suffix(&'a str),
    Contains(&'a str),
    Ordered {
        prefix: &'a str,
        middle: &'a str,
        suffix: &'a str,
    },
    General(&'a str, Option<char>),
}

impl<'a> LikePattern<'a> {
    fn new(pattern: &'a str, escape: Option<char>) -> Self {
        if escape.is_some() || pattern.contains('_') {
            return Self::General(pattern, escape);
        }
        let value = pattern.trim_matches('%');
        if value.contains('%') {
            let (prefix, rest) = pattern
                .split_once('%')
                .expect("pattern contains a wildcard");
            let (middle, suffix) = rest.rsplit_once('%').unwrap_or(("", rest));
            return Self::Ordered {
                prefix,
                middle,
                suffix,
            };
        }
        match (pattern.starts_with('%'), pattern.ends_with('%')) {
            (true, true) => Self::Contains(value),
            (false, true) => Self::Prefix(value),
            (true, false) => Self::Suffix(value),
            (false, false) => Self::Exact(value),
        }
    }

    // A match on the search literal is sufficient for Contains. Other patterns
    // still require all of their literals in order and both anchors.
    fn confirm(&self, text: &str) -> bool {
        match self {
            LikePattern::Contains(_) => true,
            LikePattern::Ordered {
                prefix,
                middle,
                suffix,
            } => ordered_like(text, prefix, middle, suffix),
            _ => unreachable!("search literal is installed only for substring patterns"),
        }
    }

    fn matches(&self, text: &str, scratch: &mut LikeScratch) -> exn::Result<bool, FunctionError> {
        Ok(match self {
            Self::Exact(pattern) => text.as_bytes() == pattern.as_bytes(),
            Self::Prefix(pattern) => text.as_bytes().starts_with(pattern.as_bytes()),
            Self::Suffix(pattern) => text.as_bytes().ends_with(pattern.as_bytes()),
            Self::Contains(pattern) => text.contains(pattern),
            Self::Ordered {
                prefix,
                middle,
                suffix,
            } => ordered_like(text, prefix, middle, suffix),
            Self::General(pattern, escape) => scratch.matches(text, pattern, *escape)?,
        })
    }
}

fn ordered_like(text: &str, prefix: &str, middle: &str, suffix: &str) -> bool {
    let Some(mut rest) = text
        .strip_prefix(prefix)
        .and_then(|s| s.strip_suffix(suffix))
    else {
        return false;
    };
    // The earliest occurrence leaves the most input for the remaining literals.
    for literal in middle.split('%').filter(|part| !part.is_empty()) {
        let Some((_, tail)) = rest.split_once(literal) else {
            return false;
        };
        rest = tail;
    }
    true
}

#[derive(Default)]
struct LikeScratch {
    text: Vec<char>,
    state: Vec<bool>,
}

impl LikeScratch {
    fn matches(
        &mut self,
        text: &str,
        pattern: &str,
        escape: Option<char>,
    ) -> exn::Result<bool, FunctionError> {
        self.text.clear();
        self.text.extend(text.chars());
        self.state.clear();
        self.state.resize(self.text.len() + 1, false);
        self.state[0] = true;
        let mut chars = pattern.chars();
        while let Some(c) = chars.next() {
            if Some(c) != escape && c == '%' {
                for i in 1..self.state.len() {
                    self.state[i] |= self.state[i - 1];
                }
            } else {
                let escaped = Some(c) == escape;
                let c = if escaped {
                    chars
                        .next()
                        .ok_or_else(|| FunctionError::invalid_sql("Trailing LIKE escape"))?
                } else {
                    c
                };
                for i in (1..self.state.len()).rev() {
                    self.state[i] =
                        self.state[i - 1] && ((!escaped && c == '_') || c == self.text[i - 1]);
                }
                self.state[0] = false;
            }
        }
        Ok(self.state[self.text.len()])
    }
}

fn like_escape(escape: &str) -> exn::Result<Option<char>, FunctionError> {
    let mut chars = escape.chars();
    let first = chars.next();
    if chars.next().is_some() {
        exn::bail!(FunctionError::invalid_sql(
            "LIKE ESCAPE expects one character"
        ));
    }
    Ok(first)
}

fn eval_like_pattern(
    text: &str,
    pattern: &str,
    escape: Option<char>,
) -> exn::Result<bool, FunctionError> {
    LikePattern::new(pattern, escape).matches(text, &mut LikeScratch::default())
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
                Some(ScalarValue::Utf8(e)) => {
                    let mut chars = e.chars();
                    let c = chars.next();
                    if chars.next().is_some() {
                        exn::bail!(FunctionError::invalid_sql(
                            "LIKE ESCAPE expects one character"
                        ));
                    }
                    c
                }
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

pub(crate) fn match_text(
    input: &ConcreteVector<Utf8Type>,
    active: Option<&SelectivityVector>,
    mut matcher: impl FnMut(&str) -> exn::Result<bool, FunctionError>,
) -> exn::Result<Vector, FunctionError> {
    let len = input.len();
    let mut bits = MutableBitmap::with_capacity(len);
    let mut valid = MutableBitmap::with_capacity(len);
    let mut nullable = false;
    let mut append = |result: Option<bool>| {
        nullable |= result.is_none();
        valid.push(result.is_some());
        bits.push(result.unwrap_or(false));
    };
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
                append(None);
            } else {
                let entry = &mut cache[code as usize];
                if entry.is_none() {
                    *entry = Some(values.get(code as usize).map(&mut matcher).transpose()?);
                }
                append(entry.expect("evaluated code"));
            }
        }
    } else {
        for row in 0..len {
            append(if active.is_none_or(|a| a.is_selected(row)) {
                input.get(row).map(&mut matcher).transpose()?
            } else {
                None
            });
        }
    }
    Ok(Vector::Flat(FlatVector::Boolean {
        values: bits.freeze(),
        nulls: nullable.then(|| valid.freeze()),
        len,
    }))
}

/// A literal SQL pattern compiled once for a vector or a storage dictionary.
pub struct LiteralLikeMatcher<'a> {
    pattern: LikePattern<'a>,
    substring: Option<std::sync::Arc<regex::bytes::Regex>>,
    scratch: LikeScratch,
}

fn slab_hits<'s>(
    search: &'s regex::bytes::Regex,
    slab: &'s [u8],
) -> impl FnMut(usize, usize) -> Option<bool> + 's {
    let mut hit = search.find(slab);
    move |start, end| {
        // A hit in a gap can overlap a valid hit at the start of the next string.
        if hit.is_some_and(|m| m.start() < start) {
            hit = search.find_at(slab, start);
        }
        let m = hit?;
        if m.start() >= end {
            return Some(false);
        }
        hit = search.find_at(slab, end);
        Some(m.end() <= end)
    }
}

// SQL literals repeat across batches and dictionaries. Keep just the last
// bounded literal on each worker; the matcher carries its own wildcard state.
fn literal_search(needle: &str) -> Option<std::sync::Arc<regex::bytes::Regex>> {
    type Search = (String, std::sync::Arc<regex::bytes::Regex>);
    thread_local! {
        static LAST: std::cell::RefCell<Option<Search>> = const { std::cell::RefCell::new(None) };
    }
    LAST.with_borrow_mut(|last| {
        if let Some((key, re)) = last
            && key == needle
        {
            return Some(re.clone());
        }
        let re = std::sync::Arc::new(regex::bytes::Regex::new(&regex::escape(needle)).ok()?);
        *last = Some((needle.to_owned(), re.clone()));
        Some(re)
    })
}

impl<'a> LiteralLikeMatcher<'a> {
    pub fn new(pattern: &'a str, rows: usize) -> Self {
        let pattern = LikePattern::new(pattern, None);
        let needle = match &pattern {
            LikePattern::Contains(lit) => Some(*lit),
            LikePattern::Ordered {
                prefix,
                middle,
                suffix,
            } => middle
                .split('%')
                .chain([*prefix, *suffix])
                .filter(|s| (2..=256).contains(&s.len()))
                .max_by_key(|s| s.len()),
            _ => None,
        };
        let substring = needle
            .filter(|s| rows >= 64 && (2..=256).contains(&s.len()))
            .and_then(literal_search);
        Self {
            pattern,
            substring,
            scratch: LikeScratch::default(),
        }
    }

    /// Match successive non-overlapping strings in one slab. Each text must be the
    /// slice of `slab` starting at the supplied offset.
    pub fn slab_matcher<'s>(
        &'s mut self,
        slab: &'s [u8],
    ) -> impl FnMut(usize, &str) -> exn::Result<bool, FunctionError> + 's + use<'s, 'a> {
        let mut hits = self.substring.as_ref().map(|s| slab_hits(s, slab));
        let pattern = &self.pattern;
        let scratch = &mut self.scratch;
        move |start, text| match &mut hits {
            Some(hit) => {
                Ok(hit(start, start + text.len()).unwrap_or(false) && pattern.confirm(text))
            }
            None => pattern.matches(text, scratch),
        }
    }

    fn match_flat(&self, flat: &goose_vector::Utf8FlatVector) -> Option<Vector> {
        if let LikePattern::Suffix(suffix) = self.pattern {
            let needle = suffix.as_bytes();
            let mut bits = MutableBitmap::new_all_unset(flat.views.len());
            for (row, view) in flat.views.iter().enumerate() {
                if view.len as usize >= needle.len()
                    && flat.nulls.as_ref().is_none_or(|v| v.is_set(row))
                    && view.as_bytes(&flat.buffers).ends_with(needle)
                {
                    bits.set(row);
                }
            }
            return Some(Vector::Flat(FlatVector::Boolean {
                values: bits.freeze(),
                nulls: flat.nulls.clone(),
                len: flat.views.len(),
            }));
        }
        if let LikePattern::Prefix(prefix) = self.pattern {
            let needle = prefix.as_bytes();
            let n = needle.len().min(4);
            let mut word = [0; 4];
            word[..n].copy_from_slice(&needle[..n]);
            let word = u32::from_le_bytes(word);
            // Prefix patterns always have a nonempty literal (a lone '%' is Contains).
            let mask = u32::MAX >> ((4 - n) * 8);
            let views = flat.views.as_slice();
            let mut bits = MutableBitmap::new_all_unset(views.len());
            for (i, view) in views.iter().enumerate() {
                if view.len as usize >= needle.len()
                    && (view.prefix_u32_le() & mask) == word
                    && (needle.len() <= 4
                        || (flat.nulls.as_ref().is_none_or(|v| v.is_set(i))
                            && view.as_bytes(&flat.buffers)[4..].starts_with(&needle[4..])))
                {
                    bits.set(i);
                }
            }
            return Some(Vector::Flat(FlatVector::Boolean {
                values: bits.freeze(),
                nulls: flat.nulls.clone(),
                len: views.len(),
            }));
        }
        let search = self.substring.as_ref()?;
        let views = flat.views.as_slice();
        let mut bits = MutableBitmap::new_all_unset(views.len());
        let mut first = 0;
        while first < views.len() {
            let view = &views[first];
            if flat
                .nulls
                .as_ref()
                .is_some_and(|valid| !valid.is_set(first))
            {
                first += 1;
                continue;
            }
            let scalar = |row: usize| {
                let text = views[row].as_str(&flat.buffers);
                search.is_match(text.as_bytes()) && self.pattern.confirm(text)
            };
            if view.is_inline() {
                if scalar(first) {
                    bits.set(first);
                }
                first += 1;
                continue;
            }
            let (buffer, base) = view.out_of_line_loc();
            let mut end = base as usize + view.len as usize;
            let mut last = first + 1;
            // Flat views can share slabs across batches. Search only neighboring
            // physical spans; dictionaries, gaps, and reordered rows remain bounded.
            while let Some(next) = views.get(last) {
                if next.is_inline() || flat.nulls.as_ref().is_some_and(|valid| !valid.is_set(last))
                {
                    break;
                }
                let (next_buffer, pos) = next.out_of_line_loc();
                let pos = pos as usize;
                if next_buffer != buffer
                    || pos < end
                    || pos - end > size_of::<goose_vector::StringView>()
                {
                    break;
                }
                end = pos + next.len as usize;
                last += 1;
            }
            if last == first + 1 {
                if scalar(first) {
                    bits.set(first);
                }
            } else {
                let slab = flat.buffers[buffer as usize].get(base as usize..end)?;
                let mut hits = slab_hits(search, slab);
                for (i, view) in views[first..last].iter().enumerate() {
                    let row = first + i;
                    let start = (view.out_of_line_loc().1 - base) as usize;
                    let stop = start + view.len as usize;
                    match hits(start, stop) {
                        Some(true) if self.pattern.confirm(view.as_str(&flat.buffers)) => {
                            bits.set(row)
                        }
                        None => break,
                        _ => {}
                    }
                }
            }
            first = last;
        }
        Some(Vector::Flat(FlatVector::Boolean {
            values: bits.freeze(),
            nulls: flat.nulls.clone(),
            len: views.len(),
        }))
    }

    pub fn matches(&mut self, text: &str) -> exn::Result<bool, FunctionError> {
        if let Some(search) = &self.substring {
            return Ok(search.is_match(text.as_bytes()) && self.pattern.confirm(text));
        }
        self.pattern.matches(text, &mut self.scratch)
    }
}

pub fn match_literal_like(
    input: &ConcreteVector<Utf8Type>,
    pattern: &str,
    lowercase: bool,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let mut matcher = LiteralLikeMatcher::new(pattern, input.len());
    if !lowercase
        && active.is_none_or(|v| v.active_count() >= input.len().div_ceil(2))
        && let ConcreteVector::Flat(flat) = input
        && let Some(result) = matcher.match_flat(flat)
    {
        return result
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }
    let mut text_buffer = String::new();
    match_text(input, active, |s| {
        if lowercase {
            goose_vector::kernels::write_string_case(s, false, &mut text_buffer)
                .map_err(FunctionError::from_vector)?;
            matcher.matches(&text_buffer)
        } else {
            matcher.matches(s)
        }
    })
}

fn eval_typed_text(
    func: ScalarFunc,
    inputs: &[ConcreteVector<Utf8Type>],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if let (
        ScalarFunc::Like,
        [
            input,
            ConcreteVector::Const {
                value: Some(pattern),
                ..
            },
        ],
    ) = (func, inputs)
    {
        return match_literal_like(input, pattern, false, active);
    }
    let active = active.and_then(SelectivityVector::bitmap);
    let in_scope = |row| active.is_none_or(|a| a.is_set(row));
    match func {
        ScalarFunc::StartsWith | ScalarFunc::EndsWith | ScalarFunc::Contains | ScalarFunc::Like => {
            let mut values = MutableBitmap::with_capacity(len);
            let mut validity = MutableBitmap::with_capacity(len);
            let mut any_null = false;
            let mut like_scratch = LikeScratch::default();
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
                        ScalarFunc::Like => {
                            if let Some(escape) = inputs.get(2) {
                                match escape.get(row) {
                                    Some(escape) => Some(
                                        LikePattern::new(search, like_escape(escape)?)
                                            .matches(text, &mut like_scratch)?,
                                    ),
                                    None => None,
                                }
                            } else {
                                Some(
                                    LikePattern::new(search, None)
                                        .matches(text, &mut like_scratch)?,
                                )
                            }
                        }
                        _ => unreachable!("boolean text function"),
                    },
                    None => None,
                };
                any_null |= result.is_none();
                validity.push(result.is_some());
                values.push(result.unwrap_or(false));
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: values.freeze(),
                nulls: any_null.then(|| validity.freeze()),
                len,
            }))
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
    fn ordered_like_prefilter_keeps_boundaries_order_and_unicode() {
        let samples = [
            "begin-special-🫛-requests-end",
            "begin-requests-special-end",
            "begin-special-requests-wrong",
            "first-long-row-requ",
            "ests-special-finish",
            "begin-special requests requests-end",
            "begin-long-abcdef-end",
        ];
        let mut builder = StringViewBuilder::with_capacity(70);
        for text in samples.iter().cycle().take(70) {
            builder.try_append_str(text).unwrap();
        }
        let source = Vector::Flat(builder.finish())
            .downcast::<Utf8Type>()
            .unwrap();
        for pattern in [
            "%special%requests%",
            "begin%special%requests%end",
            "%🫛%requests%",
            "%requests%requests%",
            "begin%a%end",
        ] {
            let vector = match_literal_like(&source, pattern, false, None).unwrap();
            let mut scratch = LikeScratch::default();
            for (row, text) in samples.iter().cycle().take(70).enumerate() {
                assert_eq!(
                    vector.get_scalar(row),
                    ScalarValue::Boolean(scratch.matches(text, pattern, None).unwrap()),
                    "{text:?} LIKE {pattern:?}"
                );
            }
        }
    }

    #[test]
    fn bulk_literal_like_handles_gaps_inline_slabs_reordering_and_nulls() {
        use goose_vector::AlignedBuffer;
        use goose_vector::Bitmap;
        use goose_vector::StringBuffer;
        use goose_vector::StringView;
        use goose_vector::Utf8FlatVector;
        let texts = [
            "ends with letter a",
            "aa begins this line",
            "absent",
            "text 🫛 before end",
            "unrelated text row",
        ];
        let mut buffers = vec![Vec::new(), Vec::new()];
        let mut views = Vec::new();
        for (i, text) in texts.iter().enumerate() {
            if text.len() <= StringView::INLINE_MAX {
                views.push(StringView::new_inline(text.as_bytes()));
            } else {
                let b = usize::from(i >= 3);
                // The first 'aa' hit can straddle a gap. Its overlap at the beginning
                // of the next string must remain eligible.
                buffers[b].extend_from_slice(b"aa");
                views.push(
                    StringView::try_new_out_of_line(
                        text.as_bytes(),
                        b as u32,
                        buffers[b].len() as u32,
                    )
                    .unwrap(),
                );
                buffers[b].extend_from_slice(text.as_bytes());
            }
        }
        let order = [0, 1, 2, 3, 4, 1, 0, 4, 3];
        let flat = Utf8FlatVector {
            views: AlignedBuffer::from_slice(&order.map(|i| views[i])),
            buffers: std::sync::Arc::new(buffers.into_iter().map(StringBuffer::from).collect()),
            nulls: Some(Bitmap::from_bools(&[
                true, true, true, true, true, false, true, true, true,
            ])),
        };
        for pat in [
            "%aa%",
            "%a%line%",
            "text%🫛%end",
            "%aaa%",
            "%row%",
            "%line",
            "%🫛 before end",
            "%aa%aa%",
            "a%",
            "aa%",
            "text%",
            "text 🫛%",
            "text before%",
            "absent%",
            "absentx%",
            "%🫛%",
        ] {
            let result = LiteralLikeMatcher::new(pat, 64).match_flat(&flat).unwrap();
            let active: Vec<_> = (0..order.len()).map(|i| i % 3 != 0).collect();
            let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&active));
            let masked =
                match_literal_like(&ConcreteVector::Flat(flat.clone()), pat, false, Some(&mask))
                    .unwrap();
            let mut oracle = LikeScratch::default();
            for (row, &src) in order.iter().enumerate() {
                let expected = if row == 5 {
                    ScalarValue::Null(DataType::Boolean)
                } else {
                    ScalarValue::Boolean(oracle.matches(texts[src], pat, None).unwrap())
                };
                assert_eq!(result.get_scalar(row), expected, "row {row}, pattern {pat}");
                if active[row] {
                    assert_eq!(masked.get_scalar(row), expected, "row {row}, pattern {pat}");
                } else {
                    assert!(masked.is_null(row));
                }
            }
        }
    }

    #[test]
    fn substring_search_restarts_at_row_boundaries() {
        let texts = [
            "long first value tes",
            "test appears in this value",
            "long third value tes",
            "together in the fourth value",
        ];
        let mut builder = StringViewBuilder::with_capacity(texts.len());
        for text in texts {
            builder.append_str(text);
        }
        let FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } = builder.finish()
        else {
            unreachable!()
        };
        let flat = goose_vector::Utf8FlatVector {
            views,
            buffers,
            nulls,
        };
        let matches = LiteralLikeMatcher::new("%test%", 64)
            .match_flat(&flat)
            .unwrap();
        for (i, text) in texts.iter().enumerate() {
            assert_eq!(
                matches.get_scalar(i),
                ScalarValue::Boolean(text.contains("test"))
            );
        }
    }

    #[test]
    fn percent_separated_literals_agree_with_general_like() {
        let mut reference = LikeScratch::default();
        let mut scratch = LikeScratch::default();
        for pattern in [
            "a%a",
            "aa%aa",
            "a%%a%",
            "%a%%a",
            "%a%b%a%",
            "%猫%%雪",
            "猫%雪%",
        ] {
            for text in [
                "",
                "a",
                "aa",
                "aaa",
                "aaaa",
                "baab",
                "aba",
                "a雪b猫a",
                "猫雪",
                "猫🐈雪",
                "雪猫",
            ] {
                assert_eq!(
                    LikePattern::new(pattern, None)
                        .matches(text, &mut scratch)
                        .unwrap(),
                    reference.matches(text, pattern, None).unwrap(),
                    "{text:?} LIKE {pattern:?}"
                );
            }
        }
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
