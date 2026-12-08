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

//! JSONPath / dot-bracket path parsing and navigation over [`super::VariantRef`].

use crate::error::IrError;

/// One navigation step in a [`VariantPath`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PathSegment {
    Field(String),
    Index(i64),
}

/// Parsed path supporting JSONPath (`$.a.b[0]`, `$['a.b'][0]`, `$`), bare dot/bracket notation
/// (`a.b[0]`), single key (`key`), and negative array indices (`-1`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VariantPath {
    segments: Vec<PathSegment>,
}

impl VariantPath {
    pub fn parse(input: &str) -> Result<Self, IrError> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            return Err(IrError::invalid_sql("Variant path must not be empty"));
        }
        if trimmed == "$" {
            return Ok(Self {
                segments: Vec::new(),
            });
        }
        let bytes = trimmed.as_bytes();
        let mut i = 0usize;
        if bytes[0] == b'$' {
            i = 1;
            if i < bytes.len() && bytes[i] == b'.' {
                i += 1;
                if i == bytes.len() {
                    return Err(IrError::invalid_sql(format!(
                        "Trailing '.' in variant path '{input}'"
                    )));
                }
            } else if i < bytes.len() && bytes[i] != b'[' {
                return Err(IrError::invalid_sql(format!(
                    "Expected '.' or '[' after '$' in variant path '{input}'"
                )));
            }
        }

        let mut segments = Vec::new();
        while i < bytes.len() {
            match bytes[i] {
                b'.' => {
                    i += 1;
                    if i >= bytes.len() {
                        return Err(IrError::invalid_sql(format!(
                            "Trailing '.' in variant path '{input}'"
                        )));
                    }
                    if bytes[i] == b'[' {
                        continue;
                    }
                    let start = i;
                    while i < bytes.len() && bytes[i] != b'.' && bytes[i] != b'[' {
                        i += 1;
                    }
                    if start == i {
                        return Err(IrError::invalid_sql(format!(
                            "Empty field segment in variant path '{input}'"
                        )));
                    }
                    segments.push(PathSegment::Field(trimmed[start..i].to_owned()));
                }
                b'[' => {
                    i += 1;
                    if i >= bytes.len() {
                        return Err(IrError::invalid_sql(format!(
                            "Unterminated '[' in variant path '{input}'"
                        )));
                    }
                    if bytes[i] == b'\'' || bytes[i] == b'"' {
                        let quote = bytes[i];
                        i += 1;
                        let mut field = String::new();
                        let mut closed = false;
                        while i < bytes.len() {
                            let b = bytes[i];
                            if b == b'\\' && i + 1 < bytes.len() {
                                let mut rest = &trimmed[i + 1..];
                                field.push(lenient_escape(&mut rest).ok_or_else(|| {
                                    IrError::invalid_sql(format!(
                                        "Invalid escape in variant path '{input}'"
                                    ))
                                })?);
                                i = trimmed.len() - rest.len();
                                continue;
                            }
                            if b == quote {
                                i += 1;
                                closed = true;
                                break;
                            }
                            let ch = trimmed[i..].chars().next().unwrap();
                            field.push(ch);
                            i += ch.len_utf8();
                        }
                        if !closed || i >= bytes.len() || bytes[i] != b']' {
                            return Err(IrError::invalid_sql(format!(
                                "Unterminated quoted key in variant path '{input}'"
                            )));
                        }
                        i += 1;
                        segments.push(PathSegment::Field(field));
                    } else {
                        let start = i;
                        while i < bytes.len() && bytes[i] != b']' {
                            i += 1;
                        }
                        if i >= bytes.len() {
                            return Err(IrError::invalid_sql(format!(
                                "Unterminated '[' in variant path '{input}'"
                            )));
                        }
                        let raw_idx = trimmed[start..i].trim();
                        let idx = raw_idx.parse::<i64>().map_err(|_| {
                            IrError::invalid_sql(format!(
                                "Invalid array index '{raw_idx}' in variant path '{input}'"
                            ))
                        })?;
                        i += 1;
                        segments.push(PathSegment::Index(idx));
                    }
                }
                // A bare key may begin the path. After `]` a segment must start with `.` or `[`.
                _ if i > 0 && bytes[i - 1] == b']' => {
                    return Err(IrError::invalid_sql(format!(
                        "Expected '.' or '[' after ']' in variant path '{input}'"
                    )));
                }
                _ => {
                    let start = i;
                    while i < bytes.len() && bytes[i] != b'.' && bytes[i] != b'[' {
                        i += 1;
                    }
                    segments.push(PathSegment::Field(trimmed[start..i].to_owned()));
                }
            }
        }
        Ok(Self { segments })
    }

    /// Parses a rooted sequence of literal object fields and zero-based array indexes.
    /// Bracketed field names can use either single or double quotes.
    pub fn parse_strict_json_path(input: &str) -> Result<Self, IrError> {
        let invalid = || IrError::invalid_sql("Invalid scalar JSON path");
        let mut remaining = input.strip_prefix('$').ok_or_else(invalid)?;
        let mut segments = Vec::new();
        while !remaining.is_empty() {
            if let Some(field) = remaining.strip_prefix('.') {
                let mut chars = field.char_indices();
                let (_, first) = chars.next().ok_or_else(invalid)?;
                if !first.is_alphabetic() && first != '_' {
                    return Err(invalid());
                }
                let end = chars
                    .find(|(_, ch)| !ch.is_alphanumeric() && *ch != '_')
                    .map_or(field.len(), |(offset, _)| offset);
                segments.push(PathSegment::Field(field[..end].to_owned()));
                remaining = &field[end..];
            } else if let Some(bracket) = remaining.strip_prefix('[') {
                if let Some(quote @ ('\'' | '"')) = bracket.chars().next() {
                    let (field, rest) =
                        strict_quoted_field(&bracket[1..], quote).ok_or_else(invalid)?;
                    segments.push(PathSegment::Field(field));
                    remaining = rest;
                } else {
                    let end = bracket.bytes().take_while(u8::is_ascii_digit).count();
                    let index = bracket[..end].parse().map_err(|_| invalid())?;
                    remaining = bracket[end..].strip_prefix(']').ok_or_else(invalid)?;
                    segments.push(PathSegment::Index(index));
                }
            } else {
                return Err(invalid());
            }
        }
        Ok(Self { segments })
    }

    pub fn segments(&self) -> &[PathSegment] {
        &self.segments
    }
}

fn strict_quoted_field(mut remaining: &str, quote: char) -> Option<(String, &str)> {
    let mut field = String::new();
    while let Some(ch) = remaining.chars().next() {
        remaining = &remaining[ch.len_utf8()..];
        match ch {
            ch if ch == quote => return Some((field, remaining.strip_prefix(']')?)),
            '\\' => {
                let escaped = remaining.chars().next()?;
                remaining = &remaining[escaped.len_utf8()..];
                match escaped {
                    '\'' if quote == '\'' => field.push(escaped),
                    '\\' | '"' | '/' => field.push(escaped),
                    'b' => field.push('\x08'),
                    'f' => field.push('\x0c'),
                    'n' => field.push('\n'),
                    'r' => field.push('\r'),
                    't' => field.push('\t'),
                    'u' => field.push(strict_unicode(&mut remaining)?),
                    _ => return None,
                }
            }
            ch if ch.is_control() => return None,
            ch => field.push(ch),
        }
    }
    None
}

/// Decodes one escape after `\` in a quoted key of [`VariantPath::parse`]. JSON escapes
/// decode as in object keys, so `$["a\nb"]` and `$["\u00e9"]` name the keys a parsed
/// document stores. Any other character stands for itself, as in `\'` and `\.`.
fn lenient_escape(remaining: &mut &str) -> Option<char> {
    let escaped = remaining.chars().next()?;
    *remaining = &remaining[escaped.len_utf8()..];
    Some(match escaped {
        'b' => '\x08',
        'f' => '\x0c',
        'n' => '\n',
        'r' => '\r',
        't' => '\t',
        'u' => strict_unicode(remaining)?,
        other => other,
    })
}

fn strict_unicode(remaining: &mut &str) -> Option<char> {
    fn hex4(text: &mut &str) -> Option<u32> {
        let digits = text.get(..4)?;
        if !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        *text = &text[4..];
        u32::from_str_radix(digits, 16).ok()
    }
    let first = hex4(remaining)?;
    if (0xd800..=0xdbff).contains(&first) {
        *remaining = remaining.strip_prefix("\\u")?;
        let last = hex4(remaining)?;
        if !(0xdc00..=0xdfff).contains(&last) {
            return None;
        }
        return char::from_u32(0x1_0000 + ((first - 0xd800) << 10) + (last - 0xdc00));
    }
    char::from_u32(first)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_paths_accept_double_quoted_and_mixed_literal_keys() {
        let path = VariantPath::parse_strict_json_path(
            r#"$["a.b"]["a\"b"][0]['single']["it's"]["\uD83D\uDE80"]"#,
        )
        .unwrap();
        assert_eq!(
            path.segments(),
            &[
                PathSegment::Field("a.b".into()),
                PathSegment::Field("a\"b".into()),
                PathSegment::Index(0),
                PathSegment::Field("single".into()),
                PathSegment::Field("it's".into()),
                PathSegment::Field("🚀".into()),
            ],
        );
        for invalid in [
            r#"$["x']"#,
            r#"$["bad\q"]"#,
            r#"$["bad\uD800"]"#,
            r#"$["x" ]"#,
        ] {
            assert!(
                VariantPath::parse_strict_json_path(invalid).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn strict_path_rejects_ambiguous_segments_and_decodes_quoted_keys() {
        let parsed =
            VariantPath::parse_strict_json_path(r"$['a.b']['it\'s \\'][12].緑['\uD83D\uDE80']")
                .unwrap();
        assert_eq!(
            parsed.segments(),
            &[
                PathSegment::Field("a.b".into()),
                PathSegment::Field("it's \\".into()),
                PathSegment::Index(12),
                PathSegment::Field("緑".into()),
                PathSegment::Field("🚀".into()),
            ]
        );
        for invalid in [
            "a.b",
            "$a",
            "$.",
            "$..x",
            "$.[0]",
            "$.*",
            "$[ * ]",
            "$[-1]",
            "$[+1]",
            "$[0]at",
            "$[9223372036854775808]",
            "$['bad\\q']",
            "$['bad\\uD800']",
            "$.a-b",
            "$.has space",
            " $",
        ] {
            assert!(
                VariantPath::parse_strict_json_path(invalid).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn lenient_quoted_keys_decode_json_escapes() {
        let field = |text: &str| PathSegment::Field(text.into());
        for (input, key) in [
            (r#"$["\u00e9"]"#, "\u{e9}"),
            (r#"$['a\nb']"#, "a\nb"),
            (r#"$["\b\f\r\t"]"#, "\x08\x0c\r\t"),
            (r#"$["\uD83E\uDD80"]"#, "\u{1f980}"),
            (r#"$["a\"b"]"#, "a\"b"),
            (r#"$['it\'s']"#, "it's"),
            (r#"$["\\\/"]"#, "\\/"),
            (r#"$['a\.b']"#, "a.b"),
        ] {
            assert_eq!(
                VariantPath::parse(input).unwrap().segments(),
                &[field(key)],
                "{input}"
            );
        }
        for invalid in [
            r#"$["\uD800"]"#,
            r#"$["\uDC00"]"#,
            r#"$["\u12"]"#,
            r#"$["\uZZZZ"]"#,
        ] {
            assert!(VariantPath::parse(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn lenient_paths_require_a_separator_after_a_bracket() {
        for invalid in ["$['a']b", "$[0]a", "a[0]b", r#"$["a"]x.y"#] {
            assert!(VariantPath::parse(invalid).is_err(), "{invalid}");
        }
        assert_eq!(
            VariantPath::parse("a[0]['b'].c").unwrap().segments(),
            &[
                PathSegment::Field("a".into()),
                PathSegment::Index(0),
                PathSegment::Field("b".into()),
                PathSegment::Field("c".into()),
            ]
        );
    }
}
