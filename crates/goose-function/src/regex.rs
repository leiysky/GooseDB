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

//! Bounded regular expressions with selection-aware lazy compilation.

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Utf8Type;
use goose_vector::Vector;
use regex::CaptureLocations;
use regex::Regex;
use regex::RegexBuilder;

use crate::error::FunctionError;
use crate::string::push_bounded;
use crate::vectorize::eval_masked_scalar;

const MAX_PATTERN_BYTES: usize = 4096;
const MAX_PROGRAM_BYTES: usize = 2 * 1024 * 1024;

struct Program {
    regex: Regex,
    global: bool,
    locations: Option<CaptureLocations>,
}

impl Program {
    fn compile(pattern: &str, flags: &str, replacement: bool) -> exn::Result<Self, FunctionError> {
        if pattern.len() > MAX_PATTERN_BYTES || flags.len() > 16 {
            exn::bail!(FunctionError::invalid_sql(
                "Regex pattern or flags exceed size limit"
            ));
        }
        let mut insensitive = false;
        let mut global = false;
        for flag in flags.chars() {
            match flag {
                'i' => insensitive = true,
                'c' => insensitive = false,
                'g' if replacement => global = true,
                _ => exn::bail!(FunctionError::invalid_sql("Unsupported regex flag")),
            }
        }
        let regex = RegexBuilder::new(pattern)
            .case_insensitive(insensitive)
            .nest_limit(64)
            .size_limit(MAX_PROGRAM_BYTES)
            .dfa_size_limit(MAX_PROGRAM_BYTES)
            .build()
            .map_err(|e| FunctionError::invalid_sql(format!("Invalid regular expression: {e}")))?;
        Ok(Self {
            regex,
            global,
            locations: None,
        })
    }

    fn get<'a>(
        slot: &'a mut Option<Self>,
        pattern: &str,
        flags: &str,
        replacement: bool,
    ) -> exn::Result<&'a mut Self, FunctionError> {
        Ok(match slot {
            Some(program) => program,
            None => slot.insert(Self::compile(pattern, flags, replacement)?),
        })
    }

    fn capture_ranges<'a>(
        &mut self,
        text: &'a str,
    ) -> Option<(regex::Match<'a>, &CaptureLocations)> {
        let locs = self
            .locations
            .get_or_insert_with(|| self.regex.capture_locations());
        self.regex.captures_read(locs, text).map(|m| (m, &*locs))
    }

    fn replace_into(
        &mut self,
        text: &str,
        replacement: &str,
        out: &mut String,
    ) -> exn::Result<(), FunctionError> {
        out.clear();
        let mut copied = 0;
        if self.global {
            for captures in self.regex.captures_iter(text) {
                let matched = captures.get(0).expect("regex must include whole match");
                push_bounded(out, &text[copied..matched.start()])?;
                append_replacement(out, replacement, |i| captures.get(i).map(|m| m.as_str()))?;
                copied = matched.end();
            }
        } else if let Some((matched, ranges)) = self.capture_ranges(text) {
            push_bounded(out, &text[..matched.start()])?;
            append_replacement(out, replacement, |i| {
                ranges.get(i).map(|(a, b)| &text[a..b])
            })?;
            copied = matched.end();
        }
        push_bounded(out, &text[copied..])
    }
}

fn append_replacement<'a>(
    out: &mut String,
    mut replacement: &str,
    group: impl Fn(usize) -> Option<&'a str>,
) -> exn::Result<(), FunctionError> {
    while let Some(i) = replacement.find(['$', '\\']) {
        push_bounded(out, &replacement[..i])?;
        replacement = &replacement[i..];
        let introducer = replacement.as_bytes()[0];
        match replacement.as_bytes().get(1) {
            Some(d @ b'0'..=b'9') => {
                if let Some(value) = group(usize::from(*d - b'0')) {
                    push_bounded(out, value)?;
                }
                replacement = &replacement[2..];
            }
            Some(&escaped) if escaped == introducer => {
                push_bounded(out, &replacement[..1])?;
                replacement = &replacement[2..];
            }
            _ => {
                push_bounded(out, &replacement[..1])?;
                replacement = &replacement[1..];
            }
        }
    }
    push_bounded(out, replacement)
}

enum TextOp<'a> {
    Extract(usize),
    Replace(&'a str),
}

impl<'a> TextOp<'a> {
    fn from_arg(func: ScalarFunc, arg: Option<&'a ScalarValue>) -> Option<Self> {
        match (func, arg) {
            (ScalarFunc::RegexpExtract, Some(ScalarValue::Int64(n))) => {
                Some(Self::Extract(usize::try_from(*n).unwrap_or(usize::MAX)))
            }
            (ScalarFunc::RegexpExtract, _) => Some(Self::Extract(0)),
            (ScalarFunc::RegexpReplace, Some(ScalarValue::Utf8(repl))) => Some(Self::Replace(repl)),
            _ => None,
        }
    }

    fn apply<'s>(
        &self,
        program: &mut Program,
        text: &'s str,
        scratch: &'s mut String,
    ) -> exn::Result<&'s str, FunctionError> {
        Ok(match *self {
            Self::Extract(0) => program.regex.find(text).map_or("", |m| m.as_str()),
            Self::Extract(group) => program
                .capture_ranges(text)
                .and_then(|(_, locations)| locations.get(group))
                .map_or("", |(a, b)| &text[a..b]),
            Self::Replace(replacement) => {
                program.replace_into(text, replacement, scratch)?;
                scratch
            }
        })
    }

    fn eval(
        &self,
        input: &Vector,
        active: Option<&SelectivityVector>,
        pattern: &str,
        flags: &str,
    ) -> exn::Result<Vector, FunctionError> {
        let active = active.and_then(SelectivityVector::bitmap);
        if let Vector::Dictionary(d) = input
            && d.values.len() < input.len()
        {
            // Inactive and unreferenced codes must not trigger replacement overflow.
            let (valid, used) = d.active_codes(active);
            let values = self.eval_rows(&d.values, Some(&used), pattern, flags)?;
            return Ok(Vector::Dictionary(DictionaryVector {
                indices: d.indices.clone(),
                values: std::sync::Arc::new(values),
                nulls: valid,
            }));
        }
        self.eval_rows(input, active, pattern, flags)
    }

    fn eval_rows(
        &self,
        source: &Vector,
        mask: Option<&Bitmap>,
        pattern: &str,
        flags: &str,
    ) -> exn::Result<Vector, FunctionError> {
        let text = source
            .downcast::<Utf8Type>()
            .ok_or_else(|| FunctionError::type_mismatch("Expected regex input text"))?;
        let mut output = StringViewBuilder::with_capacity(source.len());
        let mut compiled = None;
        let mut scratch = String::new();
        for row in 0..source.len() {
            let Some(value) = mask
                .is_none_or(|m| m.is_set(row))
                .then(|| text.get(row))
                .flatten()
            else {
                output.append_null();
                continue;
            };
            let program = Program::get(
                &mut compiled,
                pattern,
                flags,
                matches!(self, Self::Replace(_)),
            )?;
            output
                .try_append_str(self.apply(program, value, &mut scratch)?)
                .map_err(FunctionError::from_vector)?;
        }
        Ok(Vector::Flat(output.finish()))
    }
}

pub(crate) fn eval_regex(
    func: ScalarFunc,
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let flags_idx = if func == ScalarFunc::RegexpMatches {
        2
    } else {
        3
    };
    let literal = |i: usize| match args.get(i) {
        Some(Vector::Constant(c)) => Some(&c.value),
        _ => None,
    };
    if len == 0
        || active.is_some_and(SelectivityVector::is_empty_selection)
        || args
            .iter()
            .any(|v| matches!(v, Vector::Constant(c) if c.value.is_null()))
    {
        return Ok(Vector::new_null(out_type.clone(), len));
    }
    let flags = match literal(flags_idx) {
        Some(ScalarValue::Utf8(s)) => Some(s.as_str()),
        None if args.len() <= flags_idx => Some(""),
        _ => None,
    };
    if let (Some(ScalarValue::Utf8(pattern)), Some(flags)) = (literal(1), flags) {
        if func == ScalarFunc::RegexpMatches
            && let Some(text) = args[0].downcast::<Utf8Type>()
        {
            let mut compiled = None;
            return crate::string::match_text(&text, active, |s| {
                let p = Program::get(&mut compiled, pattern, flags, false)?;
                Ok(p.regex.is_match(s))
            });
        }
        // The scalar path already folds all-constant batches to one value.
        if !matches!(args[0], Vector::Constant(_))
            && args[0].data_type() == DataType::Utf8
            && (args.len() == 2 || literal(2).is_some())
            && let Some(op) = TextOp::from_arg(func, literal(2))
        {
            return op.eval(args[0], active, pattern, flags);
        }
    }
    let cacheable = literal(1).is_some() && flags.is_some();
    let mut cached = None;
    let mut scratch = String::new();
    eval_masked_scalar(args, active, out_type, len, |row| {
        if row.iter().any(ScalarValue::is_null) {
            return Ok(ScalarValue::Null(out_type.clone()));
        }
        let [
            ScalarValue::Utf8(text),
            ScalarValue::Utf8(pattern),
            rest @ ..,
        ] = row
        else {
            exn::bail!(FunctionError::type_mismatch(
                "Expected strings for regex matching"
            ));
        };
        let flags = match row.get(flags_idx) {
            Some(ScalarValue::Utf8(flags)) => flags,
            _ => "",
        };
        let mut dynamic = None;
        let slot = if cacheable { &mut cached } else { &mut dynamic };
        let program = Program::get(slot, pattern, flags, func == ScalarFunc::RegexpReplace)?;
        if func == ScalarFunc::RegexpMatches {
            return Ok(ScalarValue::Boolean(program.regex.is_match(text)));
        }
        let op = TextOp::from_arg(func, rest.first())
            .ok_or_else(|| FunctionError::type_mismatch("Invalid regex arguments"))?;
        Ok(ScalarValue::Utf8(
            op.apply(program, text, &mut scratch)?.to_owned(),
        ))
    })
}

#[cfg(test)]
mod tests {
    use goose_vector::AlignedBuffer;

    use super::*;

    #[test]
    fn fixed_regex_respects_dictionary_and_selection_nulls() {
        let string = |s: &str| ScalarValue::Utf8(s.to_owned());
        let values = Vector::from_scalars(
            &DataType::Utf8,
            &[
                string("中17"),
                ScalarValue::Null(DataType::Utf8),
                string("none"),
            ],
        )
        .unwrap();
        let text = Vector::Dictionary(DictionaryVector {
            values: std::sync::Arc::new(values),
            indices: AlignedBuffer::from_slice(&[0, 1, 0, 2, 0, 2, 0]),
            nulls: Some(Bitmap::from_bools(&[
                true, true, true, true, false, true, true,
            ])),
        });
        let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            true, true, false, true, true, false, true,
        ]));
        let pattern = Vector::new_constant(string(r"(\d+)"), text.len());
        for (func, arg, expected, unmatched) in [
            (ScalarFunc::RegexpExtract, ScalarValue::Int64(1), "17", ""),
            (ScalarFunc::RegexpExtract, ScalarValue::Int64(-1), "", ""),
            (ScalarFunc::RegexpReplace, string("<$1>"), "中<17>", "none"),
        ] {
            let arg = Vector::new_constant(arg, text.len());
            let got = eval_regex(
                func,
                &[&text, &pattern, &arg],
                Some(&mask),
                &DataType::Utf8,
                text.len(),
            )
            .unwrap();
            assert!(matches!(got, Vector::Dictionary(_)));
            assert_eq!(got.get_scalar(0), string(expected));
            assert_eq!(got.get_scalar(6), string(expected));
            assert_eq!(got.get_scalar(3), string(unmatched));
            assert!([1, 2, 4, 5].into_iter().all(|row| got.is_null(row)));
        }

        let invalid = Vector::new_constant(string("["), text.len());
        let null_only = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            false, true, false, false, true, false, false,
        ]));
        let args = [&text, &invalid];
        let eval = |sel| {
            eval_regex(
                ScalarFunc::RegexpExtract,
                &args,
                Some(sel),
                &DataType::Utf8,
                text.len(),
            )
        };
        let output = eval(&null_only).unwrap();
        assert!((0..output.len()).all(|i| output.is_null(i)));
        assert!(eval(&mask).is_err());
    }
}
