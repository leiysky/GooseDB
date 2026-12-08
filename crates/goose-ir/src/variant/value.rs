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

//! Zero-copy [`VariantRef`], [`ArrayRef`], [`ObjectRef`], owned [`VariantValue`], and canonical
//! `Eq`/`Ord`/`Hash` semantics.

use std::cmp::Ordering;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;

use stacksafe::stacksafe;

use super::builder::VariantBuilder;
use super::entry::Entry;
use super::json::write_variant_json;
use super::path::PathSegment;
use super::path::VariantPath;
use crate::error::IrError;
use crate::types::write_date32;

/// Self-contained owned binary `Variant` buffer whose trailing 8 bytes store the root [`Entry`].
#[derive(Clone)]
pub struct VariantValue {
    bytes: Box<[u8]>,
}

impl VariantValue {
    /// Validates and wraps a trailer-rooted byte buffer into a [`VariantValue`].
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, IrError> {
        if u32::try_from(bytes.len()).is_err() {
            return Err(IrError::overflow("Variant exceeds 32-bit size limit"));
        }
        let v = VariantRef::from_bytes(bytes)?;
        v.validate_deep()?;
        Ok(Self {
            bytes: bytes.to_vec().into_boxed_slice(),
        })
    }

    /// Wraps bytes produced internally by [`VariantBuilder`].
    #[inline]
    pub(crate) fn from_trusted_bytes(bytes: Box<[u8]>) -> Self {
        debug_assert!(bytes.len() >= 8);
        Self { bytes }
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    #[inline]
    pub fn as_ref(&self) -> VariantRef<'_> {
        VariantRef::from_trusted_bytes(&self.bytes)
    }

    pub fn json_null() -> Self {
        let mut b = VariantBuilder::with_capacity(8);
        b.add_json_null();
        b.finish().expect("fixed-width Variant value")
    }

    pub fn boolean(v: bool) -> Self {
        let mut b = VariantBuilder::with_capacity(8);
        b.add_bool(v);
        b.finish().expect("fixed-width Variant value")
    }

    pub fn int(v: i64) -> Self {
        let mut b = VariantBuilder::with_capacity(16);
        b.add_i64(v);
        b.finish().expect("fixed-width Variant value")
    }

    pub fn uint(v: u64) -> Self {
        let mut b = VariantBuilder::with_capacity(16);
        b.add_u64(v);
        b.finish().expect("fixed-width Variant value")
    }

    pub fn float(v: f64) -> Self {
        let mut b = VariantBuilder::with_capacity(16);
        b.add_f64(v);
        b.finish().expect("fixed-width Variant value")
    }

    /// Builds a decimal `Variant` from a typed decimal whose scale and precision are already
    /// valid.
    ///
    /// # Panics
    /// Panics when the scale lies outside `0..=38` or the coefficient has more than 38 digits;
    /// use [`Self::try_decimal128`] for unchecked input.
    pub fn decimal128(v: i128, scale: i8) -> Self {
        Self::try_decimal128(v, scale).expect("decimal Variant requires a valid scale and digits")
    }

    /// Builds a decimal `Variant`, rejecting a scale outside `0..=38` or a coefficient with more
    /// than 38 digits.
    pub fn try_decimal128(v: i128, scale: i8) -> Result<Self, IrError> {
        crate::decimal::check_unbounded(v, scale)?;
        let mut b = VariantBuilder::with_capacity(25);
        b.add_decimal128(v, scale);
        b.finish()
    }

    pub fn date32(days: i32) -> Self {
        let mut b = VariantBuilder::with_capacity(12);
        b.add_date32(days);
        b.finish().expect("fixed-width Variant value")
    }

    pub fn timestamp_micros(us: i64) -> Self {
        let mut b = VariantBuilder::with_capacity(16);
        b.add_timestamp_micros(us);
        b.finish().expect("fixed-width Variant value")
    }

    pub fn string(s: &str) -> Result<Self, IrError> {
        let mut b = VariantBuilder::new();
        b.add_string(s)?;
        b.finish()
    }

    pub fn binary(bytes: &[u8]) -> Result<Self, IrError> {
        let mut b = VariantBuilder::new();
        b.add_binary(bytes)?;
        b.finish()
    }

    pub fn to_json_string(&self) -> String {
        self.as_ref().to_json_string()
    }

    /// Keeps numeric timestamp values in JSON used by existing protocols and persisted keys.
    pub fn to_json_with_numeric_timestamps(&self) -> String {
        let mut out = String::new();
        super::json::write_json_with_timestamp_mode(self.as_ref(), &mut out, true)
            .expect("write to String");
        out
    }
}

impl fmt::Debug for VariantValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Variant({})", self.to_json_string())
    }
}

impl fmt::Display for VariantValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        super::json::write_variant_json_to(self.as_ref(), f)
    }
}

impl PartialEq for VariantValue {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_ref() == other.as_ref()
    }
}

impl Eq for VariantValue {}

impl PartialOrd for VariantValue {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for VariantValue {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_ref().cmp(&other.as_ref())
    }
}

impl Hash for VariantValue {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_ref().hash(state);
    }
}

/// Zero-copy view over a binary `Variant` value.
#[derive(Clone, Copy)]
pub enum VariantRef<'a> {
    JsonNull,
    Boolean(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Decimal(i128, i8),
    Date32(i32),
    TimestampMicros(i64),
    String(&'a str),
    Binary(&'a [u8]),
    Array(ArrayRef<'a>),
    Object(ObjectRef<'a>),
}

impl<'a> VariantRef<'a> {
    /// Validates the trailer root entry and immediate bounds in O(1) zero-copy.
    pub fn from_bytes(bytes: &'a [u8]) -> Result<Self, IrError> {
        if bytes.len() < 8 {
            return Err(IrError::invalid_sql(format!(
                "Truncated variant buffer: expected at least 8 bytes, got {}",
                bytes.len()
            )));
        }
        let body_len = bytes.len() - 8;
        let root = Entry::from_slice(&bytes[body_len..]).expect("8-byte trailer");
        Self::decode_entry(&bytes[..body_len], root)
    }

    /// Decodes a previously validated trailer-rooted buffer.
    #[inline]
    pub fn from_trusted_bytes(bytes: &'a [u8]) -> Self {
        Self::from_bytes(bytes).expect("trusted variant bytes must be valid")
    }

    /// Recursively validates all nested entries, bounds, UTF-8 strings, and sorted object keys.
    pub fn validate_deep(&self) -> Result<(), IrError> {
        let mut budget = match *self {
            Self::Array(arr) => arr.data.len(),
            Self::Object(obj) => obj.data.len(),
            _ => return Ok(()),
        };
        self.validate_with_budget(&mut budget)
    }

    #[stacksafe]
    fn validate_with_budget(&self, budget: &mut usize) -> Result<(), IrError> {
        match *self {
            Self::Array(arr) => {
                let len = arr.len();
                let payload = arr.payload(len);
                for i in 0..len {
                    Self::decode_for_validation(payload, arr.entry_at(len, i), budget)?
                        .validate_with_budget(budget)?;
                }
            }
            Self::Object(obj) => {
                let len = obj.len();
                let payload = obj.payload(len);
                let mut prev: Option<&str> = None;
                for i in 0..len {
                    let (key, value) = obj.pair_at(len, i);
                    let VariantRef::String(k) = Self::decode_for_validation(payload, key, budget)?
                    else {
                        return Err(IrError::invalid_sql("Variant object key must be a string"));
                    };
                    if prev.is_some_and(|p| k <= p) {
                        return Err(IrError::invalid_sql(
                            "Variant object keys must be strictly sorted and unique",
                        ));
                    }
                    prev = Some(k);
                    Self::decode_for_validation(payload, value, budget)?
                        .validate_with_budget(budget)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn decode_for_validation(
        data: &'a [u8],
        entry: Entry,
        budget: &mut usize,
    ) -> Result<Self, IrError> {
        // Charge variable-width data before inspecting it so shared payloads cannot
        // multiply the amount of validation work.
        let bytes = if matches!(entry.tag(), Entry::TAG_STRING | Entry::TAG_BINARY) {
            let header = data
                .get(entry.offset()..)
                .and_then(|tail| tail.first_chunk::<4>())
                .ok_or_else(|| IrError::invalid_sql("Variant payload out of bounds"))?;
            u32::from_le_bytes(*header) as usize
        } else {
            0
        };
        *budget = budget
            .checked_sub(bytes.saturating_add(1))
            .ok_or_else(|| IrError::invalid_sql("Variant exceeds validation budget"))?;
        Self::decode_entry(data, entry)
    }

    pub(crate) fn decode_entry(data: &'a [u8], entry: Entry) -> Result<Self, IrError> {
        let off = entry.offset();
        let need = |n: usize| -> Result<&'a [u8], IrError> {
            let end = off
                .checked_add(n)
                .ok_or_else(|| IrError::invalid_sql("Variant offset overflow"))?;
            data.get(off..end)
                .ok_or_else(|| IrError::invalid_sql("Variant payload out of bounds"))
        };
        match entry.tag() {
            Entry::TAG_JSON_NULL => Ok(Self::JsonNull),
            Entry::TAG_FALSE => Ok(Self::Boolean(false)),
            Entry::TAG_TRUE => Ok(Self::Boolean(true)),
            Entry::TAG_INT8 => Ok(Self::Int((need(1)?[0] as i8) as i64)),
            Entry::TAG_INT16 => Ok(Self::Int(
                i16::from_le_bytes(need(2)?.try_into().unwrap()) as i64
            )),
            Entry::TAG_INT32 => Ok(Self::Int(
                i32::from_le_bytes(need(4)?.try_into().unwrap()) as i64
            )),
            Entry::TAG_INT64 => Ok(Self::Int(i64::from_le_bytes(need(8)?.try_into().unwrap()))),
            Entry::TAG_UINT8 => Ok(Self::UInt(need(1)?[0] as u64)),
            Entry::TAG_UINT16 => Ok(Self::UInt(
                u16::from_le_bytes(need(2)?.try_into().unwrap()) as u64
            )),
            Entry::TAG_UINT32 => Ok(Self::UInt(
                u32::from_le_bytes(need(4)?.try_into().unwrap()) as u64
            )),
            Entry::TAG_UINT64 => Ok(Self::UInt(u64::from_le_bytes(need(8)?.try_into().unwrap()))),
            Entry::TAG_FLOAT32 => Ok(Self::Float(
                f32::from_le_bytes(need(4)?.try_into().unwrap()) as f64,
            )),
            Entry::TAG_FLOAT64 => Ok(Self::Float(f64::from_le_bytes(
                need(8)?.try_into().unwrap(),
            ))),
            Entry::TAG_DECIMAL128 => {
                let raw = need(17)?;
                let scale = raw[0] as i8;
                let value = i128::from_le_bytes(raw[1..17].try_into().unwrap());
                crate::decimal::check_unbounded(value, scale).map_err(|e| {
                    IrError::invalid_sql(format!("Invalid Variant decimal payload: {e}"))
                })?;
                Ok(Self::Decimal(value, scale))
            }
            Entry::TAG_DATE32 => Ok(Self::Date32(i32::from_le_bytes(
                need(4)?.try_into().unwrap(),
            ))),
            Entry::TAG_TIMESTAMP_MICROS => Ok(Self::TimestampMicros(i64::from_le_bytes(
                need(8)?.try_into().unwrap(),
            ))),
            Entry::TAG_STRING => {
                let len = u32::from_le_bytes(need(4)?.try_into().unwrap()) as usize;
                let start = off + 4;
                let end = start
                    .checked_add(len)
                    .ok_or_else(|| IrError::invalid_sql("Variant string length overflow"))?;
                let slice = data
                    .get(start..end)
                    .ok_or_else(|| IrError::invalid_sql("Variant string out of bounds"))?;
                let s = std::str::from_utf8(slice)
                    .map_err(|_| IrError::invalid_sql("Variant string contains invalid UTF-8"))?;
                Ok(Self::String(s))
            }
            Entry::TAG_BINARY => {
                let len = u32::from_le_bytes(need(4)?.try_into().unwrap()) as usize;
                let start = off + 4;
                let end = start
                    .checked_add(len)
                    .ok_or_else(|| IrError::invalid_sql("Variant binary length overflow"))?;
                let slice = data
                    .get(start..end)
                    .ok_or_else(|| IrError::invalid_sql("Variant binary out of bounds"))?;
                Ok(Self::Binary(slice))
            }
            Entry::TAG_ARRAY => Ok(Self::Array(ArrayRef::from_slice_checked(data, off)?)),
            Entry::TAG_OBJECT => Ok(Self::Object(ObjectRef::from_slice_checked(data, off)?)),
            tag => Err(IrError::invalid_sql(format!(
                "Unknown variant tag 0x{tag:02x}"
            ))),
        }
    }

    #[inline]
    pub fn kind_rank(&self) -> u8 {
        match self {
            Self::JsonNull => 0,
            Self::Boolean(_) => 1,
            Self::Int(_) | Self::UInt(_) | Self::Float(_) | Self::Decimal(..) => 2,
            Self::Date32(_) => 3,
            Self::TimestampMicros(_) => 4,
            Self::String(_) => 5,
            Self::Binary(_) => 6,
            Self::Array(_) => 7,
            Self::Object(_) => 8,
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Self::JsonNull => "null",
            Self::Boolean(_) => "boolean",
            Self::Int(_) | Self::UInt(_) => "integer",
            Self::Float(_) => "float",
            Self::Decimal(..) => "decimal",
            Self::Date32(_) => "date",
            Self::TimestampMicros(_) => "timestamp",
            Self::String(_) => "varchar",
            Self::Binary(_) => "binary",
            Self::Array(_) => "array",
            Self::Object(_) => "object",
        }
    }

    #[inline]
    pub fn is_json_null(&self) -> bool {
        matches!(self, Self::JsonNull)
    }

    #[inline]
    pub fn as_str(&self) -> Option<&'a str> {
        match self {
            Self::String(s) => Some(s),
            _ => None,
        }
    }

    #[inline]
    pub fn as_array(&self) -> Option<ArrayRef<'a>> {
        match self {
            Self::Array(a) => Some(*a),
            _ => None,
        }
    }

    #[inline]
    pub fn as_object(&self) -> Option<ObjectRef<'a>> {
        match self {
            Self::Object(o) => Some(*o),
            _ => None,
        }
    }

    /// Upper bound on bytes needed to encode this value in a standalone buffer.
    pub fn encoded_size_upper_bound(self) -> usize {
        let payload = match self {
            Self::String(s) => s.len(),
            Self::Binary(s) => s.len(),
            Self::Array(a) => a.as_slice().len(),
            Self::Object(o) => o.as_slice().len(),
            _ => 0,
        };
        payload.saturating_add(32)
    }

    /// Literal object key lookup (never parses dots or brackets).
    #[inline]
    pub fn get_field(&self, key: &str) -> Option<VariantRef<'a>> {
        match self {
            Self::Object(obj) => obj.get(key),
            _ => None,
        }
    }

    /// Array index lookup supporting negative indices (`-1` = last element).
    #[inline]
    pub fn get_index(&self, idx: i64) -> Option<VariantRef<'a>> {
        let Self::Array(arr) = self else {
            return None;
        };
        let len = arr.len() as i64;
        let resolved = if idx < 0 { len.checked_add(idx)? } else { idx };
        if resolved < 0 || resolved >= len {
            return None;
        }
        arr.get(resolved as usize)
    }

    /// Navigates a parsed [`VariantPath`]. Returns `None` if any step misses or hits a wrong type.
    pub fn navigate(&self, path: &VariantPath) -> Option<VariantRef<'a>> {
        let mut cur = *self;
        for seg in path.segments() {
            cur = match seg {
                PathSegment::Field(k) => cur.get_field(k)?,
                PathSegment::Index(i) => cur.get_index(*i)?,
            };
        }
        Some(cur)
    }

    pub fn to_owned(&self) -> VariantValue {
        let mut b = VariantBuilder::new();
        b.add_value(*self).expect("validated Variant payload");
        b.finish().expect("validated Variant value")
    }

    pub fn write_json(&self, out: &mut String) {
        write_variant_json(*self, out);
    }

    pub fn to_json_string(&self) -> String {
        let mut out = String::new();
        self.write_json(&mut out);
        out
    }

    /// Formats this variant as text for `->>` / `VARIANT_GET_STR` / `CAST(v AS VARCHAR)`:
    /// - `JsonNull` -> `None` (SQL `NULL`)
    /// - `String` -> unquoted text
    /// - Scalar -> SQL string formatting
    /// - `Array` / `Object` -> compact JSON string
    pub fn to_display_string(&self) -> Option<String> {
        let mut text = String::new();
        self.write_display(&mut text).then_some(text)
    }

    /// Borrows unquoted strings from the source arena and formats other values
    /// into storage the vector caller can reuse for the next row.
    pub fn display_text<'b>(&self, scratch: &'b mut String) -> Option<&'b str>
    where
        'a: 'b,
    {
        if let Self::String(s) = *self {
            return Some(s);
        }
        scratch.clear();
        self.write_display(scratch).then_some(scratch.as_str())
    }

    fn write_display(&self, out: &mut String) -> bool {
        use std::fmt::Write;
        match *self {
            Self::JsonNull => return false,
            Self::String(s) => out.push_str(s),
            Self::Boolean(b) => out.push_str(if b { "true" } else { "false" }),
            Self::Int(v) => write!(out, "{v}").expect("String write"),
            Self::UInt(v) => write!(out, "{v}").expect("String write"),
            Self::Float(v) => write!(out, "{v}").expect("String write"),
            Self::Decimal(v, s) => crate::decimal::write_decimal(v, s, out).expect("String write"),
            Self::Date32(d) => write_date32(d, out).expect("String write"),
            Self::TimestampMicros(us) => {
                crate::write_timestamp_micros(us, out).expect("String write")
            }
            Self::Binary(bytes) => {
                for b in bytes {
                    write!(out, "{b:02x}").expect("String write");
                }
            }
            Self::Array(_) | Self::Object(_) => self.write_json(out),
        }
        true
    }

    /// Formats scalar values as unquoted text and returns no text for null or containers.
    pub fn to_scalar_string(&self) -> Option<String> {
        match self {
            Self::Array(_) | Self::Object(_) => None,
            _ => self.to_display_string(),
        }
    }

    fn as_canonical_num(&self) -> Option<CanonicalNum> {
        match *self {
            Self::Int(v) => Some(CanonicalNum::from_i128(i128::from(v))),
            Self::UInt(v) => Some(CanonicalNum::from_i128(i128::from(v))),
            Self::Float(v) => Some(CanonicalNum::from_f64(v)),
            Self::Decimal(v, s) => Some(CanonicalNum::from_decimal(v, s)),
            _ => None,
        }
    }
}

impl fmt::Debug for VariantRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_json_string())
    }
}

impl fmt::Display for VariantRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_json_string())
    }
}

impl PartialEq for VariantRef<'_> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for VariantRef<'_> {}

impl PartialOrd for VariantRef<'_> {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for VariantRef<'_> {
    #[stacksafe]
    fn cmp(&self, other: &Self) -> Ordering {
        if let (Some(a), Some(b)) = (self.as_canonical_num(), other.as_canonical_num()) {
            return a.cmp(&b);
        }
        match (*self, *other) {
            (Self::JsonNull, Self::JsonNull) => Ordering::Equal,
            (Self::Boolean(a), Self::Boolean(b)) => a.cmp(&b),
            (Self::Date32(a), Self::Date32(b)) => a.cmp(&b),
            (Self::TimestampMicros(a), Self::TimestampMicros(b)) => a.cmp(&b),
            (Self::String(a), Self::String(b)) => a.cmp(b),
            (Self::Binary(a), Self::Binary(b)) => a.cmp(b),
            (Self::Array(a), Self::Array(b)) => a.cmp(&b),
            (Self::Object(a), Self::Object(b)) => a.cmp(&b),
            (a, b) => a.kind_rank().cmp(&b.kind_rank()),
        }
    }
}

impl Hash for VariantRef<'_> {
    #[stacksafe]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.kind_rank().hash(state);
        if let Some(num) = self.as_canonical_num() {
            num.hash(state);
            return;
        }
        match *self {
            Self::JsonNull => {}
            Self::Boolean(v) => v.hash(state),
            Self::Date32(v) => v.hash(state),
            Self::TimestampMicros(v) => v.hash(state),
            Self::String(s) => s.hash(state),
            Self::Binary(b) => b.hash(state),
            Self::Array(arr) => {
                arr.len().hash(state);
                for elem in arr.iter() {
                    elem.hash(state);
                }
            }
            Self::Object(obj) => {
                obj.len().hash(state);
                for (k, v) in obj.iter() {
                    k.hash(state);
                    v.hash(state);
                }
            }
            Self::Int(_) | Self::UInt(_) | Self::Float(_) | Self::Decimal(..) => unreachable!(),
        }
    }
}

/// Zero-copy suffix-indexed array slice:
/// `| payloads ... | entries: [Entry; len] | len: u32 LE | total_byte_size: u32 LE |`.
#[derive(Clone, Copy)]
pub struct ArrayRef<'a> {
    data: &'a [u8],
}

impl<'a> ArrayRef<'a> {
    pub(crate) fn from_slice_checked(parent: &'a [u8], end: usize) -> Result<Self, IrError> {
        if end < 8 || end > parent.len() {
            return Err(IrError::invalid_sql("Variant array end out of bounds"));
        }
        let len = u32::from_le_bytes(parent[end - 8..end - 4].try_into().unwrap()) as usize;
        let total_size = u32::from_le_bytes(parent[end - 4..end].try_into().unwrap()) as usize;
        let entries_bytes = len
            .checked_mul(8)
            .and_then(|n| n.checked_add(8))
            .ok_or_else(|| IrError::invalid_sql("Variant array size overflow"))?;
        if total_size < entries_bytes || total_size > end {
            return Err(IrError::invalid_sql(
                "Variant array byte_size inconsistent with length/bounds",
            ));
        }
        Ok(Self {
            data: &parent[end - total_size..end],
        })
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &'a [u8] {
        self.data
    }

    #[inline]
    pub fn len(&self) -> usize {
        u32::from_le_bytes(
            self.data[self.data.len() - 8..self.data.len() - 4]
                .try_into()
                .unwrap(),
        ) as usize
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn payload(&self, len: usize) -> &'a [u8] {
        &self.data[..self.data.len() - 8 - 8 * len]
    }

    #[inline]
    fn entry_at(&self, len: usize, index: usize) -> Entry {
        let off = self.data.len() - 8 - 8 * (len - index);
        Entry::from_slice(&self.data[off..off + 8]).expect("8-byte entry")
    }

    #[inline]
    pub fn get_checked(&self, index: usize) -> Result<VariantRef<'a>, IrError> {
        let len = self.len();
        if index >= len {
            return Err(IrError::invalid_sql("Variant array index out of bounds"));
        }
        VariantRef::decode_entry(self.payload(len), self.entry_at(len, index))
    }

    #[inline]
    pub fn get(&self, index: usize) -> Option<VariantRef<'a>> {
        if index >= self.len() {
            return None;
        }
        self.get_checked(index).ok()
    }

    pub fn iter(&self) -> ArrayIter<'a> {
        ArrayIter {
            arr: *self,
            idx: 0,
            len: self.len(),
        }
    }
}

pub struct ArrayIter<'a> {
    arr: ArrayRef<'a>,
    idx: usize,
    len: usize,
}

impl<'a> Iterator for ArrayIter<'a> {
    type Item = VariantRef<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.idx >= self.len {
            return None;
        }
        let item = self.arr.get(self.idx)?;
        self.idx += 1;
        Some(item)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.len.saturating_sub(self.idx);
        (rem, Some(rem))
    }
}

impl ExactSizeIterator for ArrayIter<'_> {}

impl PartialEq for ArrayRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for ArrayRef<'_> {}

impl PartialOrd for ArrayRef<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ArrayRef<'_> {
    #[stacksafe]
    fn cmp(&self, other: &Self) -> Ordering {
        self.iter().cmp(other.iter())
    }
}

/// Zero-copy suffix-indexed sorted object slice:
/// `| payloads ... | pairs: [(key_entry, val_entry); len] | len: u32 LE | total_byte_size: u32 LE
/// |`.
#[derive(Clone, Copy)]
pub struct ObjectRef<'a> {
    data: &'a [u8],
}

impl<'a> ObjectRef<'a> {
    pub(crate) fn from_slice_checked(parent: &'a [u8], end: usize) -> Result<Self, IrError> {
        if end < 8 || end > parent.len() {
            return Err(IrError::invalid_sql("Variant object end out of bounds"));
        }
        let len = u32::from_le_bytes(parent[end - 8..end - 4].try_into().unwrap()) as usize;
        let total_size = u32::from_le_bytes(parent[end - 4..end].try_into().unwrap()) as usize;
        let entries_bytes = len
            .checked_mul(16)
            .and_then(|n| n.checked_add(8))
            .ok_or_else(|| IrError::invalid_sql("Variant object size overflow"))?;
        if total_size < entries_bytes || total_size > end {
            return Err(IrError::invalid_sql(
                "Variant object byte_size inconsistent with length/bounds",
            ));
        }
        Ok(Self {
            data: &parent[end - total_size..end],
        })
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &'a [u8] {
        self.data
    }

    #[inline]
    pub fn len(&self) -> usize {
        u32::from_le_bytes(
            self.data[self.data.len() - 8..self.data.len() - 4]
                .try_into()
                .unwrap(),
        ) as usize
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn payload(&self, len: usize) -> &'a [u8] {
        &self.data[..self.data.len() - 8 - 16 * len]
    }

    #[inline]
    fn pair_at(&self, len: usize, index: usize) -> (Entry, Entry) {
        let base = self.data.len() - 8 - 16 * len + 16 * index;
        let k = Entry::from_slice(&self.data[base..base + 8]).expect("key entry");
        let v = Entry::from_slice(&self.data[base + 8..base + 16]).expect("val entry");
        (k, v)
    }

    #[inline]
    fn key_at_checked(&self, len: usize, index: usize) -> Result<&'a str, IrError> {
        let (k, _) = self.pair_at(len, index);
        match VariantRef::decode_entry(self.payload(len), k)? {
            VariantRef::String(s) => Ok(s),
            _ => Err(IrError::invalid_sql("Variant object key must be a string")),
        }
    }

    pub fn get_entry_checked(&self, index: usize) -> Result<(&'a str, VariantRef<'a>), IrError> {
        let len = self.len();
        if index >= len {
            return Err(IrError::invalid_sql("Variant object index out of bounds"));
        }
        let (k, v) = self.pair_at(len, index);
        let key = match VariantRef::decode_entry(self.payload(len), k)? {
            VariantRef::String(s) => s,
            _ => return Err(IrError::invalid_sql("Variant object key must be a string")),
        };
        let val = VariantRef::decode_entry(self.payload(len), v)?;
        Ok((key, val))
    }

    /// O(log N) binary search lookup (linear scan for `len <= 8`).
    pub fn get(&self, key: &str) -> Option<VariantRef<'a>> {
        let len = self.len();
        if len == 0 {
            return None;
        }
        if len <= 8 {
            for i in 0..len {
                let k = self.key_at_checked(len, i).ok()?;
                match k.cmp(key) {
                    Ordering::Equal => {
                        let (_, v) = self.pair_at(len, i);
                        return VariantRef::decode_entry(self.payload(len), v).ok();
                    }
                    Ordering::Greater => return None,
                    Ordering::Less => {}
                }
            }
            return None;
        }
        let mut lo = 0usize;
        let mut hi = len;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let k = self.key_at_checked(len, mid).ok()?;
            match k.cmp(key) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => {
                    let (_, v) = self.pair_at(len, mid);
                    return VariantRef::decode_entry(self.payload(len), v).ok();
                }
            }
        }
        None
    }

    #[inline]
    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    pub fn iter(&self) -> ObjectIter<'a> {
        ObjectIter {
            obj: *self,
            idx: 0,
            len: self.len(),
        }
    }
}

pub struct ObjectIter<'a> {
    obj: ObjectRef<'a>,
    idx: usize,
    len: usize,
}

impl<'a> Iterator for ObjectIter<'a> {
    type Item = (&'a str, VariantRef<'a>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.idx >= self.len {
            return None;
        }
        let item = self.obj.get_entry_checked(self.idx).ok()?;
        self.idx += 1;
        Some(item)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.len.saturating_sub(self.idx);
        (rem, Some(rem))
    }
}

impl ExactSizeIterator for ObjectIter<'_> {}

impl PartialEq for ObjectRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for ObjectRef<'_> {}

impl PartialOrd for ObjectRef<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ObjectRef<'_> {
    #[stacksafe]
    fn cmp(&self, other: &Self) -> Ordering {
        self.iter().cmp(other.iter())
    }
}

// ---------------------------------------------------------------------------
// Canonical Numeric Equality, Total Ordering & Hashing (`a == b => hash(a) == hash(b)`)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum CanonicalNum {
    NegInf,
    Int(i128),
    /// Finite non-integer `f64` (or `|f| >= 2^127`), with `-0.0` already folded into `Int(0)`.
    Float(f64),
    /// Normalized `(v, s)` with `s > 0`, `v != 0`, `v % 10 != 0`, and NOT equal to any exact
    /// `f64`.
    Decimal(i128, i8),
    PosInf,
    NaN,
}

impl CanonicalNum {
    #[inline]
    fn from_i128(v: i128) -> Self {
        Self::Int(v)
    }

    #[inline]
    fn from_f64(v: f64) -> Self {
        if v.is_nan() {
            return Self::NaN;
        }
        if v.is_infinite() {
            return if v.is_sign_negative() {
                Self::NegInf
            } else {
                Self::PosInf
            };
        }
        if v == 0.0 {
            return Self::Int(0);
        }
        // `i128::MIN` (-2^127) and `2^127` are exact powers of 2 in f64.
        const MIN_I128_F64: f64 = -170_141_183_460_469_231_731_687_303_715_884_105_728.0;
        const TWO_127_F64: f64 = 170_141_183_460_469_231_731_687_303_715_884_105_728.0;
        if v.fract() == 0.0 && (MIN_I128_F64..TWO_127_F64).contains(&v) {
            return Self::Int(v as i128);
        }
        Self::Float(v)
    }

    fn from_decimal(v: i128, s: i8) -> Self {
        let (nv, ns) = crate::decimal::normalize(v, s);
        if ns <= 0 {
            if let Some(p10) = 10i128.checked_pow((-ns) as u32) {
                if let Some(exact) = nv.checked_mul(p10) {
                    return Self::Int(exact);
                }
            }
            return Self::Float((nv as f64) * 10f64.powi(-i32::from(ns)));
        }
        // `ns > 0`, `nv % 10 != 0`. Check if `nv / 10^ns` is an exact IEEE-754 `f64`.
        if let Some(f) = decimal_to_exact_f64(nv, ns) {
            return Self::Float(f);
        }
        Self::Decimal(nv, ns)
    }
}

fn decimal_to_exact_f64(nv: i128, ns: i8) -> Option<f64> {
    let p5 = 5i128.checked_pow(ns as u32)?;
    if nv % p5 != 0 {
        return None;
    }
    let num = nv / p5;
    let abs_num = num.unsigned_abs();
    let tz = abs_num.trailing_zeros();
    let odd_mant = abs_num >> tz;
    if odd_mant >= (1u128 << 53) {
        return None;
    }
    let exp = -i32::from(ns) + (tz as i32);
    if !(-1074..=971).contains(&exp) {
        return None;
    }
    let f = (odd_mant as f64) * 2.0_f64.powi(exp);
    if !f.is_finite() {
        return None;
    }
    Some(if nv < 0 { -f } else { f })
}

impl Hash for CanonicalNum {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        match *self {
            Self::NegInf => 0u8.hash(state),
            Self::Int(v) => {
                1u8.hash(state);
                v.hash(state);
            }
            Self::Float(v) => {
                2u8.hash(state);
                v.to_bits().hash(state);
            }
            Self::Decimal(v, s) => {
                3u8.hash(state);
                v.hash(state);
                s.hash(state);
            }
            Self::PosInf => 4u8.hash(state),
            Self::NaN => 5u8.hash(state),
        }
    }
}

impl PartialEq for CanonicalNum {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for CanonicalNum {}

impl PartialOrd for CanonicalNum {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CanonicalNum {
    fn cmp(&self, other: &Self) -> Ordering {
        use CanonicalNum::*;
        match (*self, *other) {
            (NaN, NaN) | (NegInf, NegInf) | (PosInf, PosInf) => Ordering::Equal,
            (NaN, _) => Ordering::Greater,
            (_, NaN) => Ordering::Less,
            (NegInf, _) => Ordering::Less,
            (_, NegInf) => Ordering::Greater,
            (PosInf, _) => Ordering::Greater,
            (_, PosInf) => Ordering::Less,
            (Int(a), Int(b)) => a.cmp(&b),
            (Float(a), Float(b)) => a.total_cmp(&b),
            (Decimal(a, s), Decimal(b, t)) => crate::decimal::compare(a, s, b, t),
            (Int(a), Float(b)) => cmp_i128_f64(a, b),
            (Float(a), Int(b)) => cmp_i128_f64(b, a).reverse(),
            (Int(a), Decimal(b, s)) => crate::decimal::compare(a, 0, b, s),
            (Decimal(a, s), Int(b)) => crate::decimal::compare(a, s, b, 0),
            (Decimal(v, s), Float(f)) => cmp_decimal_f64(v, s, f),
            (Float(f), Decimal(v, s)) => cmp_decimal_f64(v, s, f).reverse(),
        }
    }
}

fn cmp_i128_f64(a: i128, b: f64) -> Ordering {
    const MIN_I128_F64: f64 = -170_141_183_460_469_231_731_687_303_715_884_105_728.0;
    const TWO_127_F64: f64 = 170_141_183_460_469_231_731_687_303_715_884_105_728.0;
    if b < MIN_I128_F64 {
        return Ordering::Greater;
    }
    if b >= TWO_127_F64 {
        return Ordering::Less;
    }
    let trunc = b.trunc() as i128;
    match a.cmp(&trunc) {
        Ordering::Equal => 0.0_f64.total_cmp(&b.fract()),
        ord => ord,
    }
}

/// Exact comparison between a normalized non-dyadic decimal `v / 10^s` (`s > 0`, `v != 0`) and a
/// finite non-integer `f64`.
fn cmp_decimal_f64(v: i128, s: i8, f: f64) -> Ordering {
    let v_neg = v < 0;
    let f_neg = f < 0.0;
    if v_neg != f_neg {
        return if v_neg {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    // Compare absolute values `|v| / 10^s` vs `|f|`, then flip if both negative.
    let abs_ord = cmp_pos_decimal_f64(v.unsigned_abs(), s as u32, f.abs());
    if v_neg {
        abs_ord.reverse()
    } else {
        abs_ord
    }
}

fn cmp_pos_decimal_f64(abs_v: u128, scale: u32, abs_f: f64) -> Ordering {
    // Decompose positive finite `abs_f` into `mant * 2^exp` (`1 <= mant < 2^53`).
    let bits = abs_f.to_bits();
    let raw_exp = ((bits >> 52) & 0x7ff) as i32;
    let frac = bits & ((1u64 << 52) - 1);
    let (mant, exp): (u64, i32) = if raw_exp == 0 {
        (frac, -1074)
    } else {
        (frac | (1u64 << 52), raw_exp - 1023 - 52)
    };

    // Fast magnitude bounds: `abs_v < 2^128` and `10^scale <= 10^38 < 2^127`,
    // so `abs_v / 10^scale` lies in `(2^-127, 2^128)`.
    let f_msb = exp + (63 - mant.leading_zeros() as i32);
    if f_msb >= 128 {
        return Ordering::Less;
    }
    if f_msb < -130 {
        return Ordering::Greater;
    }

    // Compare exact `abs_v * 2^(-exp)` vs `mant * 10^scale` (shifting the negative power to the
    // opposite side so both sides are exact unsigned integers in `[u64; 5]`, up to 320 bits!).
    let Some(p10) = 10u128.checked_pow(scale) else {
        // `scale > 38` is tiny (< 10^-38 < 2^-126); approximate cleanly via f64.
        let dec_f = (abs_v as f64) / 10f64.powi(scale as i32);
        return dec_f.total_cmp(&abs_f);
    };
    let mut lhs = u320_from_u128(abs_v);
    let mut rhs = u320_mul_u128_u64(p10, mant);
    if exp >= 0 {
        u320_shl_assign(&mut rhs, exp as u32);
    } else {
        u320_shl_assign(&mut lhs, (-exp) as u32);
    }
    u320_cmp(&lhs, &rhs)
}

#[inline]
fn u320_from_u128(v: u128) -> [u64; 5] {
    [v as u64, (v >> 64) as u64, 0, 0, 0]
}

#[inline]
fn u320_mul_u128_u64(a: u128, b: u64) -> [u64; 5] {
    let lo = (a as u64) as u128 * (b as u128);
    let hi = (a >> 64) * (b as u128) + (lo >> 64);
    [lo as u64, hi as u64, (hi >> 64) as u64, 0, 0]
}

fn u320_shl_assign(limbs: &mut [u64; 5], shift: u32) {
    let word_shift = (shift / 64) as usize;
    let bit_shift = shift % 64;
    if word_shift >= 5 {
        *limbs = [0; 5];
        return;
    }
    if word_shift > 0 {
        for i in (word_shift..5).rev() {
            limbs[i] = limbs[i - word_shift];
        }
        for limb in limbs.iter_mut().take(word_shift) {
            *limb = 0;
        }
    }
    if bit_shift > 0 {
        let mut carry = 0u64;
        for limb in limbs.iter_mut() {
            let next_carry = *limb >> (64 - bit_shift);
            *limb = (*limb << bit_shift) | carry;
            carry = next_carry;
        }
    }
}

#[inline]
fn u320_cmp(a: &[u64; 5], b: &[u64; 5]) -> Ordering {
    for i in (0..5).rev() {
        match a[i].cmp(&b[i]) {
            Ordering::Equal => {}
            ord => return ord,
        }
    }
    Ordering::Equal
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;
    use std::collections::hash_map::DefaultHasher;
    use std::hash::Hash;
    use std::hash::Hasher;

    use super::Entry;
    use super::VariantBuilder;
    use super::VariantRef;
    use super::VariantValue;
    use crate::variant::parse_json;
    use crate::ErrorCode;

    #[test]
    fn validation_budget_counts_nodes_and_text_bytes() {
        let value = crate::variant::parse_json(r#"{"x":["text",null]}"#).unwrap();
        let value = value.as_ref();
        let mut exact_budget = 9;
        value.validate_with_budget(&mut exact_budget).unwrap();
        assert_eq!(exact_budget, 0);
        assert!(value.validate_with_budget(&mut 8).is_err());
        value.validate_deep().unwrap();
    }

    fn decimal_bytes(value: i128, scale: i8, nested: bool) -> Vec<u8> {
        let mut builder = super::VariantBuilder::new();
        if nested {
            builder.begin_array();
        }
        builder.add_decimal128(value, scale);
        if nested {
            builder.end_array().unwrap();
        }
        builder.finish_into_vec().unwrap()
    }

    #[test]
    fn decimal_payloads_reject_invalid_scale_and_digits() {
        let max = 10i128.pow(38) - 1;
        for (value, scale) in [(0, 0), (-12_345, 2), (max, 38), (-max, 0)] {
            let decoded = super::VariantValue::from_bytes(&decimal_bytes(value, scale, false));
            assert_eq!(
                decoded.unwrap(),
                super::VariantValue::decimal128(value, scale)
            );
            let nested = super::VariantValue::from_bytes(&decimal_bytes(value, scale, true));
            let nested = nested.unwrap();
            let super::VariantRef::Array(items) = nested.as_ref() else {
                panic!("expected an array");
            };
            assert!(matches!(
                items.iter().next(),
                Some(super::VariantRef::Decimal(v, s)) if v == value && s == scale
            ));
            let built = super::VariantValue::try_decimal128(value, scale).unwrap();
            assert!(matches!(
                built.as_ref(),
                super::VariantRef::Decimal(v, s) if v == value && s == scale
            ));
        }
        let invalid = [
            (1, -128),
            (1, -1),
            (1, 39),
            (1, 127),
            (max + 1, 0),
            (-(max + 1), 2),
            (i128::MIN, 0),
            (i128::MAX, 38),
        ];
        for (value, scale) in invalid {
            assert!(super::VariantValue::try_decimal128(value, scale).is_err());
            let root = decimal_bytes(value, scale, false);
            assert!(super::VariantRef::from_bytes(&root).is_err());
            assert!(super::VariantValue::from_bytes(&root).is_err());
            let nested = decimal_bytes(value, scale, true);
            let array = super::VariantRef::from_bytes(&nested).unwrap();
            assert!(array.validate_deep().is_err());
            assert!(super::VariantValue::from_bytes(&nested).is_err());
        }
    }

    fn hash_of(value: &VariantValue) -> u64 {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    fn with_root(body: &[u8], root: Entry) -> Vec<u8> {
        let mut bytes = body.to_vec();
        bytes.extend_from_slice(root.as_bytes());
        bytes
    }

    /// Hand-assembles an object whose pairs keep the given order, each value an `Int8`.
    fn object_bytes(pairs: &[(&[u8], i8)]) -> Vec<u8> {
        let mut body = Vec::new();
        let mut entries = Vec::new();
        for (key, value) in pairs {
            entries.push(Entry::string(body.len()));
            body.extend_from_slice(&(key.len() as u32).to_le_bytes());
            body.extend_from_slice(key);
            entries.push(Entry::i8(body.len()));
            body.push(*value as u8);
        }
        for entry in &entries {
            body.extend_from_slice(entry.as_bytes());
        }
        body.extend_from_slice(&(pairs.len() as u32).to_le_bytes());
        let total = body.len() + 4;
        body.extend_from_slice(&(total as u32).to_le_bytes());
        let root = Entry::object(body.len());
        with_root(&body, root)
    }

    fn assert_rejected(bytes: &[u8]) {
        let err = VariantValue::from_bytes(bytes).expect_err("malformed Variant must be rejected");
        assert_eq!(err.code(), ErrorCode::InvalidSql, "{err}");
    }

    #[test]
    fn scalar_round_trips_use_the_narrowest_encoding() {
        let signed: [(i64, usize); 13] = [
            (0, 1),
            (-128, 1),
            (127, 1),
            (-129, 2),
            (128, 2),
            (i16::MIN.into(), 2),
            (i16::MAX.into(), 2),
            (32_768, 4),
            (i32::MIN.into(), 4),
            (i32::MAX.into(), 4),
            (i64::from(i32::MAX) + 1, 8),
            (i64::MIN, 8),
            (i64::MAX, 8),
        ];
        for (v, width) in signed {
            let value = VariantValue::int(v);
            assert_eq!(value.as_bytes().len(), width + 8, "{v}");
            let decoded = VariantValue::from_bytes(value.as_bytes()).unwrap();
            assert!(
                matches!(decoded.as_ref(), VariantRef::Int(x) if x == v),
                "{v}"
            );
        }
        let unsigned: [(u64, usize); 8] = [
            (0, 1),
            (255, 1),
            (256, 2),
            (65_535, 2),
            (65_536, 4),
            (u32::MAX.into(), 4),
            (u64::from(u32::MAX) + 1, 8),
            (u64::MAX, 8),
        ];
        for (v, width) in unsigned {
            let value = VariantValue::uint(v);
            assert_eq!(value.as_bytes().len(), width + 8, "{v}");
            let decoded = VariantValue::from_bytes(value.as_bytes()).unwrap();
            assert!(
                matches!(decoded.as_ref(), VariantRef::UInt(x) if x == v),
                "{v}"
            );
        }
        // Floats narrow to four bytes only when the `f32` round trip is exact. Negative zero
        // is stored as positive zero and every NaN payload as the canonical NaN.
        let floats: [(f64, usize, u64); 8] = [
            (1.5, 4, 1.5f64.to_bits()),
            (-0.0, 4, 0),
            (f64::INFINITY, 4, f64::INFINITY.to_bits()),
            (f64::NEG_INFINITY, 4, f64::NEG_INFINITY.to_bits()),
            (0.1, 8, 0.1f64.to_bits()),
            (f64::MAX, 8, f64::MAX.to_bits()),
            (f64::MIN_POSITIVE, 8, f64::MIN_POSITIVE.to_bits()),
            (
                -f64::MIN_POSITIVE / 4.0,
                8,
                (-f64::MIN_POSITIVE / 4.0).to_bits(),
            ),
        ];
        for (v, width, bits) in floats {
            let value = VariantValue::float(v);
            assert_eq!(value.as_bytes().len(), width + 8, "{v}");
            let decoded = VariantValue::from_bytes(value.as_bytes()).unwrap();
            assert!(
                matches!(decoded.as_ref(), VariantRef::Float(x) if x.to_bits() == bits),
                "{v}"
            );
        }
        for nan in [f64::NAN, -f64::NAN, f64::from_bits(0x7ff0_0000_0000_0001)] {
            let value = VariantValue::float(nan);
            assert_eq!(value.as_bytes().len(), 4 + 8);
            assert_eq!(&value.as_bytes()[..4], &f32::NAN.to_bits().to_le_bytes());
        }
        for days in [i32::MIN, -719_163, 0, 2_932_896, i32::MAX] {
            let decoded = VariantValue::from_bytes(VariantValue::date32(days).as_bytes()).unwrap();
            assert!(matches!(decoded.as_ref(), VariantRef::Date32(d) if d == days));
        }
        for micros in [i64::MIN, -1, 0, i64::MAX] {
            let value = VariantValue::timestamp_micros(micros);
            let decoded = VariantValue::from_bytes(value.as_bytes()).unwrap();
            assert!(matches!(decoded.as_ref(), VariantRef::TimestampMicros(t) if t == micros));
        }
        for text in ["", "a", "\u{e9}\u{6c34}"] {
            let decoded =
                VariantValue::from_bytes(VariantValue::string(text).unwrap().as_bytes()).unwrap();
            assert_eq!(decoded.as_ref().as_str(), Some(text));
        }
        for bytes in [&[][..], &[0x00, 0xff][..]] {
            let decoded =
                VariantValue::from_bytes(VariantValue::binary(bytes).unwrap().as_bytes()).unwrap();
            assert!(matches!(decoded.as_ref(), VariantRef::Binary(b) if b == bytes));
        }
    }

    #[test]
    fn numeric_kinds_compare_and_hash_by_exact_value() {
        let max = 10i128.pow(38) - 1;
        let equal_groups = [
            vec![
                VariantValue::int(0),
                VariantValue::uint(0),
                VariantValue::float(0.0),
                VariantValue::float(-0.0),
                VariantValue::decimal128(0, 0),
                VariantValue::decimal128(0, 38),
            ],
            vec![
                VariantValue::int(i64::MAX),
                VariantValue::uint(i64::MAX as u64),
                VariantValue::decimal128(i128::from(i64::MAX) * 10, 1),
            ],
            vec![
                VariantValue::uint(1 << 63),
                VariantValue::float(9_223_372_036_854_775_808.0),
                VariantValue::decimal128(1 << 63, 0),
            ],
            vec![
                VariantValue::float(-0.5),
                VariantValue::decimal128(-5, 1),
                VariantValue::decimal128(-50_000, 5),
            ],
            vec![
                VariantValue::float(f64::NAN),
                VariantValue::float(-f64::NAN),
                VariantValue::float(f64::from_bits(0x7ff0_0000_0000_0001)),
            ],
        ];
        for group in &equal_groups {
            for a in group {
                for b in group {
                    assert_eq!(a, b);
                    assert_eq!(a.cmp(b), Ordering::Equal);
                    assert_eq!(hash_of(a), hash_of(b), "{a:?} and {b:?}");
                }
            }
        }
        // `i64::MAX` is not equal to `2^63` even though it rounds to that `f64`.
        assert_eq!(
            VariantValue::int(i64::MAX).cmp(&VariantValue::float(9_223_372_036_854_775_808.0)),
            Ordering::Less
        );
        let ascending = [
            VariantValue::float(f64::NEG_INFINITY),
            VariantValue::float(-f64::MAX),
            VariantValue::decimal128(-max, 0),
            VariantValue::int(i64::MIN),
            VariantValue::int(-1),
            VariantValue::float(-0.5),
            VariantValue::int(0),
            VariantValue::decimal128(1, 38),
            VariantValue::decimal128(1, 1),
            VariantValue::float(0.1),
            VariantValue::uint(1),
            VariantValue::int(i64::MAX),
            VariantValue::uint(1 << 63),
            VariantValue::uint(u64::MAX),
            VariantValue::float(18_446_744_073_709_551_616.0),
            VariantValue::decimal128(max, 0),
            VariantValue::float(f64::MAX),
            VariantValue::float(f64::INFINITY),
            VariantValue::float(f64::NAN),
        ];
        for pair in ascending.windows(2) {
            assert_eq!(pair[0].cmp(&pair[1]), Ordering::Less, "{pair:?}");
            assert_eq!(pair[1].cmp(&pair[0]), Ordering::Greater, "{pair:?}");
            assert_ne!(pair[0], pair[1]);
        }
    }

    #[test]
    fn kinds_order_by_rank_and_containers_compare_lexicographically() {
        let json = |text: &str| parse_json(text).unwrap();
        let ascending = [
            VariantValue::json_null(),
            VariantValue::boolean(false),
            VariantValue::boolean(true),
            VariantValue::float(f64::NAN),
            VariantValue::date32(i32::MIN),
            VariantValue::date32(i32::MAX),
            VariantValue::timestamp_micros(i64::MIN),
            VariantValue::timestamp_micros(i64::MAX),
            VariantValue::string("").unwrap(),
            VariantValue::string("Z").unwrap(),
            VariantValue::string("a").unwrap(),
            VariantValue::string("\u{e9}").unwrap(),
            VariantValue::binary(&[]).unwrap(),
            VariantValue::binary(&[0x00]).unwrap(),
            VariantValue::binary(&[0xff]).unwrap(),
            json("[]"),
            json("[null]"),
            json("[1, 2]"),
            json("[1, 2, 3]"),
            json("[1, 3]"),
            json("{}"),
            json(r#"{"a": 1}"#),
            json(r#"{"a": 1, "b": 0}"#),
            json(r#"{"b": 0}"#),
        ];
        for pair in ascending.windows(2) {
            assert_eq!(pair[0].cmp(&pair[1]), Ordering::Less, "{pair:?}");
            assert_ne!(pair[0], pair[1]);
        }
        // Dates and timestamps never equal the integer with the same payload.
        assert_ne!(VariantValue::date32(0), VariantValue::int(0));
        assert_ne!(VariantValue::timestamp_micros(0), VariantValue::int(0));

        // Nested numbers compare by value regardless of their encoded widths.
        let parsed = json(r#"[1, {"k": [2.0, -0.0]}]"#);
        let mut builder = VariantBuilder::new();
        builder.begin_array();
        builder.add_u64(1);
        builder.begin_object();
        builder.add_string("k").unwrap();
        builder.begin_array();
        builder.add_decimal128(20, 1);
        builder.add_i64(0);
        builder.end_array().unwrap();
        builder.end_object().unwrap();
        builder.end_array().unwrap();
        let built = builder.finish().unwrap();
        assert_eq!(parsed, built);
        assert_eq!(hash_of(&parsed), hash_of(&built));
        let decoded = VariantValue::from_bytes(built.as_bytes()).unwrap();
        assert_eq!(decoded, parsed);
    }

    #[test]
    fn duplicate_object_keys_keep_the_last_value_and_compact_the_payload() {
        let mut dup = VariantBuilder::new();
        dup.begin_object();
        dup.add_string("k").unwrap();
        dup.add_string("a long value that is discarded").unwrap();
        dup.add_string("a").unwrap();
        dup.begin_array();
        dup.add_i64(1);
        dup.end_array().unwrap();
        dup.add_string("k").unwrap();
        dup.add_string("new").unwrap();
        dup.end_object().unwrap();
        let dup = dup.finish().unwrap();

        let mut plain = VariantBuilder::new();
        plain.begin_object();
        plain.add_string("a").unwrap();
        plain.begin_array();
        plain.add_i64(1);
        plain.end_array().unwrap();
        plain.add_string("k").unwrap();
        plain.add_string("new").unwrap();
        plain.end_object().unwrap();
        let plain = plain.finish().unwrap();

        assert_eq!(dup.as_bytes(), plain.as_bytes());
        let decoded = VariantValue::from_bytes(dup.as_bytes()).unwrap();
        let object = decoded.as_ref().as_object().unwrap();
        assert_eq!(object.len(), 2);
        assert_eq!(object.get("k"), Some(VariantRef::String("new")));
        assert_eq!(decoded.to_json_string(), r#"{"a":[1],"k":"new"}"#);
    }

    #[test]
    fn truncated_buffers_and_bad_scalar_entries_are_rejected() {
        for len in 0..8 {
            let bytes = vec![0u8; len];
            assert!(VariantRef::from_bytes(&bytes).is_err());
            assert_rejected(&bytes);
        }
        let malformed = [
            // Unknown tags.
            with_root(&[], Entry::new(0x12, 0)),
            with_root(&[], Entry::new(0x22, 0)),
            with_root(&[], Entry::new(0xff, 0)),
            // Fixed-width payloads past the end of the body.
            with_root(&[], Entry::i8(0)),
            with_root(&[1, 2, 3], Entry::i64(0)),
            with_root(&[1, 2, 3, 4], Entry::u32(1)),
            with_root(&[0; 4], Entry::i8(Entry::LEN_MASK as usize)),
            with_root(&[0; 16], Entry::decimal128(0)),
            with_root(&[0; 7], Entry::timestamp_micros(0)),
            // Strings and binaries with truncated headers or lengths past the end.
            with_root(&[1, 0], Entry::string(0)),
            with_root(&[5, 0, 0, 0, b'a'], Entry::string(0)),
            with_root(&[0xff, 0xff, 0xff, 0xff], Entry::string(0)),
            with_root(&[2, 0, 0, 0, 0], Entry::binary(0)),
            // Invalid UTF-8: a bad continuation, a lone continuation, and a surrogate.
            with_root(&[2, 0, 0, 0, 0xc3, 0x28], Entry::string(0)),
            with_root(&[1, 0, 0, 0, 0x80], Entry::string(0)),
            with_root(&[3, 0, 0, 0, 0xed, 0xa0, 0x80], Entry::string(0)),
        ];
        for bytes in &malformed {
            assert!(VariantRef::from_bytes(bytes).is_err(), "{bytes:?}");
            assert_rejected(bytes);
        }
        // A well-formed body with a valid entry still decodes.
        let valid = with_root(&[2, 0, 0, 0, b'o', b'k'], Entry::string(0));
        assert_eq!(
            VariantValue::from_bytes(&valid).unwrap().as_ref().as_str(),
            Some("ok")
        );
    }

    #[test]
    fn malformed_containers_are_rejected_by_deep_validation() {
        let header = |len: u32, total: u32| {
            let mut body = len.to_le_bytes().to_vec();
            body.extend_from_slice(&total.to_le_bytes());
            body
        };
        // Container headers that fail the constant-time root checks.
        for bytes in [
            with_root(&header(0, 8), Entry::array(4)),
            with_root(&header(0, 8), Entry::array(100)),
            with_root(&header(1, 8), Entry::array(8)),
            with_root(&header(0, 9), Entry::array(8)),
            with_root(&header(u32::MAX, 8), Entry::array(8)),
            with_root(&header(1, 16), Entry::object(8)),
            with_root(&header(0, 9), Entry::object(8)),
        ] {
            assert!(VariantRef::from_bytes(&bytes).is_err(), "{bytes:?}");
            assert_rejected(&bytes);
        }
        let empty = VariantValue::from_bytes(&with_root(&header(0, 8), Entry::array(8))).unwrap();
        assert_eq!(empty, parse_json("[]").unwrap());

        // An element entry pointing past the payload passes the root check only.
        let mut body = Entry::i64(100).as_bytes().to_vec();
        body.extend_from_slice(&header(1, 16));
        let bytes = with_root(&body, Entry::array(16));
        let root = VariantRef::from_bytes(&bytes).unwrap();
        let VariantRef::Array(array) = root else {
            panic!("expected an array");
        };
        assert!(array.get(0).is_none());
        assert!(array.get_checked(0).is_err());
        assert!(root.validate_deep().is_err());
        assert_rejected(&bytes);

        // Invalid UTF-8 nested inside a container.
        let mut builder = VariantBuilder::new();
        builder.begin_array();
        builder.add_string("ok").unwrap();
        builder.end_array().unwrap();
        let mut bytes = builder.finish_into_vec().unwrap();
        let at = bytes.windows(2).position(|w| w == b"ok").unwrap();
        bytes[at..at + 2].copy_from_slice(&[0xff, 0xfe]);
        assert!(VariantRef::from_bytes(&bytes).is_ok());
        assert_rejected(&bytes);

        // Hand-assembled objects: sorted unique keys are accepted, anything else is not.
        let sorted = object_bytes(&[(&b"a"[..], 1), (&b"b"[..], 2)]);
        assert_eq!(
            VariantValue::from_bytes(&sorted).unwrap(),
            parse_json(r#"{"a": 1, "b": 2}"#).unwrap()
        );
        for pairs in [
            &[(&b"b"[..], 1), (&b"a"[..], 2)][..],
            &[(&b"a"[..], 1), (&b"a"[..], 2)][..],
            &[(&b"a"[..], 1), (&b"\xff"[..], 2)][..],
        ] {
            let bytes = object_bytes(pairs);
            let root = VariantRef::from_bytes(&bytes).unwrap();
            assert!(root.validate_deep().is_err(), "{pairs:?}");
            assert_rejected(&bytes);
        }
        // A key entry that is not a string.
        let mut bytes = object_bytes(&[(&b"a"[..], 1)]);
        bytes[6..14].copy_from_slice(Entry::i8(0).as_bytes());
        assert!(VariantRef::from_bytes(&bytes).is_ok());
        assert_rejected(&bytes);
    }
}
