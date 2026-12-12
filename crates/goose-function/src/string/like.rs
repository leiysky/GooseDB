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

//! SQL wildcards and literal searches over UTF-8 views and storage slabs.

use goose_vector::Bitmap;
use goose_vector::ConcreteVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::StringView;
use goose_vector::Utf8FlatVector;
use goose_vector::Utf8Type;
use goose_vector::Vector;

use super::match_text;
use super::valid_rows;
use crate::error::FunctionError;

#[derive(Clone, Copy)]
pub(crate) enum LiteralPattern<'a> {
    Exact(&'a str),
    Prefix(&'a str),
    Suffix(&'a str),
    Contains(&'a str),
}

impl<'a> LiteralPattern<'a> {
    fn parse(pattern: &'a str) -> Option<Self> {
        let value = pattern.trim_matches('%');
        if value.contains(['%', '_']) {
            return None;
        }
        Some(match (pattern.starts_with('%'), pattern.ends_with('%')) {
            (true, true) => Self::Contains(value),
            (false, true) => Self::Prefix(value),
            (true, false) => Self::Suffix(value),
            (false, false) => Self::Exact(value),
        })
    }

    pub(crate) fn matches(self, text: &str) -> bool {
        match self {
            Self::Exact(s) => text == s,
            Self::Prefix(s) => text.starts_with(s),
            Self::Suffix(s) => text.ends_with(s),
            Self::Contains(s) => text.contains(s),
        }
    }

    pub(crate) fn eval(
        self,
        input: &ConcreteVector<Utf8Type>,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vector, FunctionError> {
        LiteralLikeMatcher::build(Pattern::Literal(self), input.len()).eval(input, false, active)
    }
}

#[derive(Clone, Copy)]
enum Token<'a> {
    Literal(&'a str),
    One,
    Many,
}

// A quoted character starts a literal, even when the escape itself is '%' or '_'.
// Validate the end before matching so an early mismatch cannot hide a bad escape.
fn tokens(mut pattern: &str, escape: Option<char>) -> impl Iterator<Item = Token<'_>> + Clone {
    std::iter::from_fn(move || {
        let first = pattern.chars().next()?;
        let quoted = Some(first) == escape;
        if quoted {
            pattern = &pattern[first.len_utf8()..];
        } else if first == '%' || first == '_' {
            pattern = &pattern[1..];
            return Some(if first == '%' {
                Token::Many
            } else {
                Token::One
            });
        }
        let start = if quoted {
            pattern.chars().next()?.len_utf8()
        } else {
            first.len_utf8()
        };
        let end = pattern[start..]
            .find(|c| c == '%' || c == '_' || Some(c) == escape)
            .map_or(pattern.len(), |i| start + i);
        let (literal, tail) = pattern.split_at(end);
        pattern = tail;
        Some(Token::Literal(literal))
    })
}

// Only the latest '%' needs a retry point. Once a fixed-width run matches,
// moving it later cannot leave more space for the rest of the pattern.
fn wildcard_match<'a>(
    mut text: &str,
    mut steps: impl Iterator<Item = Token<'a>> + Clone,
    mut first_hit: Option<usize>,
) -> bool {
    let mut retry = None;
    let mut seek = false;
    loop {
        let before = steps.clone();
        match steps.next() {
            Some(Token::Many) => {
                retry = None;
                seek = true;
                continue;
            }
            Some(Token::One) => {
                // %_ and _% accept the same strings.
                let Some(ch) = text.chars().next() else {
                    return false;
                };
                text = &text[ch.len_utf8()..];
                continue;
            }
            Some(Token::Literal(s)) if seek => {
                if steps.clone().next().is_none() {
                    return text.ends_with(s);
                }
                let Some(pos) = first_hit.take().or_else(|| text.find(s)) else {
                    return false;
                };
                // Retain overlapping occurrences at the next character boundary.
                retry = Some((&text[pos + s.chars().next().unwrap().len_utf8()..], before));
                text = &text[pos + s.len()..];
                seek = false;
                continue;
            }
            Some(Token::Literal(s)) => {
                if let Some(rest) = text.strip_prefix(s) {
                    text = rest;
                    continue;
                }
            }
            None if seek || text.is_empty() => return true,
            None => {}
        }
        let Some((tail, restart)) = retry.take() else {
            return false;
        };
        text = tail;
        steps = restart;
        seek = true;
    }
}

enum Pattern<'a> {
    Literal(LiteralPattern<'a>),
    Compiled(Vec<Token<'a>>),
    Streaming(&'a str, Option<char>),
}

impl<'a> Pattern<'a> {
    fn parse(pattern: &'a str, escape: Option<char>) -> Self {
        if escape.is_none_or(|c| !pattern.contains(c))
            && let Some(literal) = LiteralPattern::parse(pattern)
        {
            return Self::Literal(literal);
        }
        Self::Streaming(pattern, escape)
    }

    fn matches(&self, text: &str) -> bool {
        match self {
            Self::Literal(literal) => literal.matches(text),
            Self::Compiled(steps) => wildcard_match(text, steps.iter().copied(), None),
            Self::Streaming(pattern, escape) => {
                wildcard_match(text, tokens(pattern, *escape), None)
            }
        }
    }

    // The slab search already located the first literal after the leading '%'.
    fn confirm(&self, text: &str, start: usize) -> bool {
        match self {
            Self::Literal(LiteralPattern::Contains(_)) => true,
            Self::Compiled(steps) => wildcard_match(text, steps.iter().copied(), Some(start)),
            _ => unreachable!("only leading substring searches use slab hits"),
        }
    }
}

pub(super) fn like_escape(escape: &str) -> exn::Result<Option<char>, FunctionError> {
    let mut chars = escape.chars();
    let first = chars.next();
    if chars.next().is_some() {
        exn::bail!(FunctionError::invalid_sql(
            "LIKE ESCAPE expects one character"
        ));
    }
    Ok(first)
}

fn validate_escape(pattern: &str, escape: Option<char>) -> exn::Result<(), FunctionError> {
    if let Some(c) = escape
        && !pattern
            .chars()
            .rev()
            .take_while(|&ch| ch == c)
            .count()
            .is_multiple_of(2)
    {
        exn::bail!(FunctionError::invalid_sql("Trailing LIKE escape"));
    }
    Ok(())
}

pub(super) fn eval_like_pattern(
    text: &str,
    pattern: &str,
    escape: Option<char>,
) -> exn::Result<bool, FunctionError> {
    validate_escape(pattern, escape)?;
    Ok(Pattern::parse(pattern, escape).matches(text))
}

/// A literal SQL pattern compiled once for a vector or a storage dictionary.
pub struct LiteralLikeMatcher<'a> {
    pattern: Pattern<'a>,
    substring: Option<std::sync::Arc<regex::bytes::Regex>>,
}

fn slab_hits<'s>(
    search: &'s regex::bytes::Regex,
    slab: &'s [u8],
) -> impl FnMut(usize, usize) -> Option<regex::bytes::Match<'s>> + 's {
    let mut hit = search.find(slab);
    move |start, end| {
        // A hit in a gap can overlap a valid hit at the start of the next string.
        if hit.is_some_and(|m| m.start() < start) {
            hit = search.find_at(slab, start);
        }
        let m = hit?;
        if m.start() < end {
            hit = search.find_at(slab, end);
        }
        Some(m)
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

fn match_views(flat: &Utf8FlatVector, matches: impl Fn(&StringView) -> bool) -> Bitmap {
    let mut bits = MutableBitmap::new_all_unset(flat.views.len());
    for (i, view) in flat.views.iter().enumerate() {
        if flat.nulls.as_ref().is_none_or(|valid| valid.is_set(i)) && matches(view) {
            bits.set(i);
        }
    }
    bits.freeze()
}

// Every view carries its first four bytes. Reject mismatches before fetching
// an out-of-line string or interpreting any remaining wildcard tokens.
fn match_prefix(
    flat: &Utf8FlatVector,
    prefix: &str,
    confirm: impl Fn(&StringView) -> bool,
) -> Bitmap {
    let needle = prefix.as_bytes();
    let n = needle.len().min(4);
    let mut word = [0; 4];
    word[..n].copy_from_slice(&needle[..n]);
    let word = u32::from_le_bytes(word);
    let mask = if n == 0 { 0 } else { u32::MAX >> ((4 - n) * 8) };
    match_views(flat, |view| {
        view.len as usize >= needle.len()
            && (view.prefix_u32_le() & mask) == word
            && (needle.len() <= 4 || view.as_bytes(&flat.buffers)[4..].starts_with(&needle[4..]))
            && confirm(view)
    })
}

impl<'a> LiteralLikeMatcher<'a> {
    pub fn new(pattern: &'a str, rows: usize) -> Self {
        Self::build(Pattern::parse(pattern, None), rows)
    }

    fn build(mut pattern: Pattern<'a>, rows: usize) -> Self {
        // Limit token storage even when a pattern comes from a very large SQL value.
        // Longer patterns use the same matcher over the original string.
        const MAX_TOKENS: usize = 256;
        if let Pattern::Streaming(source, escape) = pattern
            && rows > 1
        {
            let mut iter = tokens(source, escape);
            let steps: Vec<_> = iter.by_ref().take(MAX_TOKENS).collect();
            if iter.next().is_none() {
                pattern = Pattern::Compiled(steps);
            }
        }
        let needle = match &pattern {
            Pattern::Literal(LiteralPattern::Contains(lit)) => Some(*lit),
            Pattern::Compiled(steps) => match steps.as_slice() {
                [Token::Many, Token::Literal(first), ..] => Some(*first),
                _ => None,
            },
            _ => None,
        };
        let substring = needle
            .filter(|s| rows >= 64 && (2..=256).contains(&s.len()))
            .and_then(literal_search);
        Self { pattern, substring }
    }

    /// Match successive non-overlapping strings in one slab. Each text must be the
    /// slice of `slab` starting at the supplied offset.
    pub fn slab_matcher<'s>(
        &'s mut self,
        slab: &'s [u8],
    ) -> impl FnMut(usize, &str) -> exn::Result<bool, FunctionError> + 's + use<'s, 'a> {
        let mut hits = self.substring.as_ref().map(|s| slab_hits(s, slab));
        let pattern = &self.pattern;
        move |start, text| match &mut hits {
            Some(hit) => {
                let end = start + text.len();
                Ok(hit(start, end)
                    .is_some_and(|m| m.end() <= end && pattern.confirm(text, m.start() - start)))
            }
            None => Ok(pattern.matches(text)),
        }
    }

    fn match_flat(&self, flat: &Utf8FlatVector) -> Option<Vector> {
        let len = flat.views.len();
        let values = match &self.pattern {
            Pattern::Literal(LiteralPattern::Contains("")) => flat
                .nulls
                .clone()
                .unwrap_or_else(|| Bitmap::new_all_set(len)),
            Pattern::Literal(LiteralPattern::Suffix(s)) => match_views(flat, |view| {
                view.as_bytes(&flat.buffers).ends_with(s.as_bytes())
            }),
            Pattern::Literal(LiteralPattern::Prefix(s)) => match_prefix(flat, s, |_| true),
            Pattern::Literal(LiteralPattern::Exact(s)) => {
                match_prefix(flat, s, |view| view.len as usize == s.len())
            }
            Pattern::Compiled(steps)
                if let [Token::Literal(first), rest @ ..] = steps.as_slice() =>
            {
                match_prefix(flat, first, |view| {
                    let text = view.as_str(&flat.buffers);
                    wildcard_match(&text[first.len()..], rest.iter().copied(), None)
                })
            }
            _ => match &self.substring {
                Some(search) => self.match_slabs(flat, search)?,
                None => match_views(flat, |view| {
                    self.pattern.matches(view.as_str(&flat.buffers))
                }),
            },
        };
        Some(Vector::Flat(FlatVector::Boolean {
            values,
            nulls: flat.nulls.clone(),
            len,
        }))
    }

    fn match_slabs(&self, flat: &Utf8FlatVector, search: &regex::bytes::Regex) -> Option<Bitmap> {
        let views = flat.views.as_slice();
        let mut bits = MutableBitmap::new_all_unset(views.len());
        // A complete literal hit needs no UTF-8 decoding or wildcard confirmation.
        let contains = matches!(self.pattern, Pattern::Literal(LiteralPattern::Contains(_)));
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
                let view = &views[row];
                if contains {
                    return search.is_match(view.as_bytes(&flat.buffers));
                }
                search
                    .find(view.as_bytes(&flat.buffers))
                    .is_some_and(|m| self.pattern.confirm(view.as_str(&flat.buffers), m.start()))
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
                        Some(m)
                            if m.end() <= stop
                                && (contains
                                    || self.pattern.confirm(
                                        view.as_str(&flat.buffers),
                                        m.start() - start,
                                    )) =>
                        {
                            bits.set(row)
                        }
                        None => break,
                        _ => {}
                    }
                }
            }
            first = last;
        }
        Some(bits.freeze())
    }

    pub fn matches(&mut self, text: &str) -> exn::Result<bool, FunctionError> {
        if let Some(search) = &self.substring {
            return Ok(search
                .find(text.as_bytes())
                .is_some_and(|m| self.pattern.confirm(text, m.start())));
        }
        Ok(self.pattern.matches(text))
    }
}

pub fn match_literal_like(
    input: &ConcreteVector<Utf8Type>,
    pattern: &str,
    lowercase: bool,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    LiteralLikeMatcher::new(pattern, input.len()).eval(input, lowercase, active)
}

pub(super) fn match_escaped_like(
    input: &ConcreteVector<Utf8Type>,
    pattern: &str,
    escape: &str,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    // Report an invalid escape only if a selected non-null value needs it.
    let parsed = like_escape(escape).and_then(|c| {
        validate_escape(pattern, c)?;
        Ok(c)
    });
    match parsed {
        Ok(c) => LiteralLikeMatcher::build(Pattern::parse(pattern, c), input.len())
            .eval(input, false, active),
        Err(_) => match_text(input, active, |s| {
            eval_like_pattern(s, pattern, like_escape(escape)?)
        }),
    }
}

impl LiteralLikeMatcher<'_> {
    fn eval(
        mut self,
        input: &ConcreteVector<Utf8Type>,
        lowercase: bool,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vector, FunctionError> {
        if !lowercase
            && active.is_none_or(|v| v.active_count() >= input.len().div_ceil(2))
            && let ConcreteVector::Flat(flat) = input
        {
            let masked;
            let flat = if active.and_then(SelectivityVector::bitmap).is_some() {
                masked = Utf8FlatVector {
                    nulls: valid_rows(&flat.nulls, active),
                    ..flat.clone()
                };
                &masked
            } else {
                flat
            };
            if let Some(result) = self.match_flat(flat) {
                return Ok(result);
            }
        }
        let mut text_buffer = String::new();
        match_text(input, active, |s| {
            if lowercase {
                goose_vector::kernels::write_string_case(s, false, &mut text_buffer)
                    .map_err(FunctionError::from_vector)?;
                self.matches(&text_buffer)
            } else {
                self.matches(s)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::ScalarValue;
    use goose_vector::StringViewBuilder;

    use super::*;

    // Independent dynamic programming oracle for differential tests.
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

    #[test]
    fn storage_hit_bits_exclude_null_and_unselected_rows() {
        let selected =
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true, true]));
        let value = ScalarValue::Utf8("hello".into());
        let flat = Vector::from_scalars(
            &DataType::Utf8,
            &[
                value.clone(),
                value.clone(),
                ScalarValue::Null(DataType::Utf8),
                value.clone(),
            ],
        )
        .unwrap();
        let constant = Vector::new_constant(value, 4);
        for input in [&constant, &flat] {
            let text = input.downcast::<Utf8Type>().unwrap();
            for pattern in ["%", "he%", "hello", "_el%", "%ell%"] {
                let result = match_literal_like(&text, pattern, false, Some(&selected)).unwrap();
                let Vector::Flat(FlatVector::Boolean { values, nulls, .. }) = result else {
                    panic!("expected a flat hit mask");
                };
                let expected = Bitmap::from_bools(&[true, false, !input.is_null(2), true]);
                assert_eq!(values, expected);
                assert_eq!(nulls.unwrap(), expected);
            }
        }
    }

    #[test]
    fn streaming_and_compiled_wildcards_agree_with_oracle() {
        let mut reference = LikeScratch::default();
        // Short patterns exercise adjacent, escaped and overlapping wildcards.
        let alphabet = ['a', '雪', '%', '_', '!'];
        for n in 0..=5 {
            for mut code in 0..alphabet.len().pow(n) {
                let pattern: String = (0..n)
                    .map(|_| {
                        let c = alphabet[code % alphabet.len()];
                        code /= alphabet.len();
                        c
                    })
                    .collect();
                for escape in [None, Some('!'), Some('%'), Some('_'), Some('雪')] {
                    let valid = reference.matches("", &pattern, escape).is_ok();
                    assert_eq!(
                        validate_escape(&pattern, escape).is_ok(),
                        valid,
                        "{pattern:?} {escape:?}"
                    );
                    if !valid {
                        continue;
                    }
                    let streaming = Pattern::parse(&pattern, escape);
                    let mut compiled =
                        LiteralLikeMatcher::build(Pattern::parse(&pattern, escape), 8);
                    for text in [
                        "",
                        "a",
                        "雪",
                        "!",
                        "%",
                        "_",
                        "aaaa",
                        "a雪",
                        "雪a",
                        "a!%",
                        "a_b",
                        "雪\n🦀",
                        "aaa雪a",
                    ] {
                        let expected = reference.matches(text, &pattern, escape).unwrap();
                        assert_eq!(
                            streaming.matches(text),
                            expected,
                            "{text:?} {pattern:?} {escape:?}"
                        );
                        assert_eq!(
                            compiled.matches(text).unwrap(),
                            expected,
                            "{text:?} {pattern:?} {escape:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn large_patterns_keep_the_streaming_matcher() {
        let pattern = "_%".repeat(1024);
        let mut matcher = LiteralLikeMatcher::new(&pattern, 100);
        assert!(matches!(matcher.pattern, Pattern::Streaming(..)));
        assert!(matcher.matches(&"雪".repeat(1024)).unwrap());
        assert!(!matcher.matches(&"雪".repeat(1023)).unwrap());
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
            "a long overlap aaa雪b",
            "aa雪c---later aa🦀b",
            "aa_---aab---aaab",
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
            "%aa_b%",
            "%aa_b",
            "%aa_%",
            "%aa_雪%",
            "begin_pecial%",
            "a long overlap aaa雪b",
            "",
            "%",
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
                    eval_like_pattern(text, pattern, None).unwrap(),
                    reference.matches(text, pattern, None).unwrap(),
                    "{text:?} LIKE {pattern:?}"
                );
            }
        }
    }
}
