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

//! A layout describes one collision-free concatenation of typed values and NULL tags.
//! Both drivers and exchanged partitions retain ordinary columns for output and merge.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum IntEnc {
    /// `Int64`/`TimestampMicros` known in `[0, 2^8 - 1]` — occupies 8 value bits.
    U8,
    /// `Int64`/`TimestampMicros` known in `[0, 2^16 - 1]` — occupies 16 value bits.
    U16,
    /// `Int64`/`TimestampMicros` known in `[0, 2^31 - 1]` — occupies 31 value bits.
    U31,
    /// `Int64`/`TimestampMicros` known in `[i32::MIN, i32::MAX]` — occupies 32 value bits.
    I32,
    Full,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct FieldBits {
    offset: u32,
    null_bit: Option<u32>,
    enc: IntEnc,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Layout {
    fields: Vec<FieldBits>,
    bits: u32,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct U192([u64; 3]);

impl U192 {
    #[inline]
    fn to_le_bytes(self) -> [u8; 24] {
        let mut out = [0u8; 24];
        out[0..8].copy_from_slice(&self.0[0].to_le_bytes());
        out[8..16].copy_from_slice(&self.0[1].to_le_bytes());
        out[16..24].copy_from_slice(&self.0[2].to_le_bytes());
        out
    }
}

impl std::ops::BitOrAssign for U192 {
    #[inline]
    fn bitor_assign(&mut self, rhs: Self) {
        self.0[0] |= rhs.0[0];
        self.0[1] |= rhs.0[1];
        self.0[2] |= rhs.0[2];
    }
}

pub(super) enum Words {
    Small(Vec<u64>),
    Large(Vec<u128>),
    Wide(Vec<U192>),
}

pub(super) struct Packed {
    layout: Layout,
    words: Words,
}

#[inline]
fn i64_slice_enc(values: &[i64], nulls: Option<&Bitmap>) -> IntEnc {
    match nulls {
        None => {
            let mut bits = 0u64;
            for &v in values {
                bits |= v as u64;
            }
            if bits < (1u64 << 8) {
                return IntEnc::U8;
            }
            if bits < (1u64 << 16) {
                return IntEnc::U16;
            }
            if bits < (1u64 << 31) {
                return IntEnc::U31;
            }
            let mut diff_i32 = 0i64;
            for &v in values {
                diff_i32 |= v ^ (v as i32 as i64);
            }
            if diff_i32 == 0 {
                IntEnc::I32
            } else {
                IntEnc::Full
            }
        }
        Some(bm) if bm.all_set() => i64_slice_enc(values, None),
        Some(bm) => {
            let mut bits = 0u64;
            let mut i32_ok = true;
            for (r, &v) in values.iter().enumerate() {
                if bm.is_set(r) {
                    bits |= v as u64;
                    if (v as i32 as i64) != v {
                        i32_ok = false;
                        break;
                    }
                }
            }
            if !i32_ok {
                IntEnc::Full
            } else if bits < (1u64 << 8) {
                IntEnc::U8
            } else if bits < (1u64 << 16) {
                IntEnc::U16
            } else if bits < (1u64 << 31) {
                IntEnc::U31
            } else {
                IntEnc::I32
            }
        }
    }
}

#[inline]
pub(super) fn int_enc_from_bits(or_bits: u64, i32_ok: bool) -> IntEnc {
    if or_bits < (1u64 << 8) {
        IntEnc::U8
    } else if or_bits < (1u64 << 16) {
        IntEnc::U16
    } else if or_bits < (1u64 << 31) {
        IntEnc::U31
    } else if i32_ok {
        IntEnc::I32
    } else {
        IntEnc::Full
    }
}

#[inline]
pub(super) fn i64_scalar_enc(v: i64) -> IntEnc {
    let u = v as u64;
    if u < (1u64 << 8) {
        IntEnc::U8
    } else if u < (1u64 << 16) {
        IntEnc::U16
    } else if u < (1u64 << 31) {
        IntEnc::U31
    } else if (v as i32 as i64) == v {
        IntEnc::I32
    } else {
        IntEnc::Full
    }
}

#[inline]
pub(super) fn widen_enc(a: IntEnc, b: IntEnc) -> IntEnc {
    a.max(b)
}

// Three bytes and their length fit in 26 bits. Normalize unused inline
// padding so equal strings or binary values have one packed representation.
pub(super) fn inline_word(view: goose_vector::StringView) -> u32 {
    let mask = (1 << (view.len * 8)) - 1;
    (view.len << 24) | (view.prefix_u32_le() & mask)
}

impl Layout {
    /// Schema-determined packed layout reserving one null bit per key column so
    /// packed words and hashes remain invariant across batches, drivers and spills.
    /// Restricts 2-column schemas to <= 64 bits so 2-column Int32 pairs keep the
    /// narrower u64 layout and pair hash path when non-null.
    pub(super) fn static_fixed(types: &[DataType]) -> Option<Self> {
        if types.len() < 2 {
            return None;
        }
        let max_bits = if types.len() >= 3 { 192 } else { 128 };
        let mut fields = Vec::with_capacity(types.len());
        let mut bits = 0u32;
        let mut min_dynamic_bits = 0u32;
        for ty in types {
            let (width, min_width) = match ty {
                DataType::Boolean => (1, 1),
                DataType::Int8 | DataType::UInt8 => (8, 8),
                DataType::Int16 | DataType::UInt16 => (16, 16),
                DataType::Int32 | DataType::UInt32 | DataType::Date32 | DataType::Float32 => {
                    (32, 32)
                }
                DataType::Int64 | DataType::TimestampMicros => (64, 8),
                DataType::UInt64 | DataType::Float64 => (64, 64),
                DataType::Decimal(..) => (128, 128),
                _ => return None,
            };
            let offset = bits;
            bits += width;
            min_dynamic_bits += min_width;
            let null_bit = Some(bits);
            bits += 1;
            if bits > max_bits {
                return None;
            }
            fields.push(FieldBits {
                offset,
                null_bit,
                enc: IntEnc::Full,
            });
        }
        if types.len() == 2 && bits > 64 {
            return None;
        }
        // Only emit a >128-bit static layout when even dynamically narrowed non-null
        // keys cannot fit in 128 bits (`Words::Large`). Otherwise defer to dynamic
        // `Layout::new` so narrow `Int64` keys stay on the 128-bit `Words::Large` path.
        if bits > 128 && min_dynamic_bits <= 128 {
            return None;
        }
        Some(Self { fields, bits })
    }

    pub(super) fn hash_readers_row(&self, readers: &[KeyColReader<'_>], row: usize) -> u64 {
        if self.bits > 128 {
            let mut word = U192::default();
            for (&field, reader) in self.fields.iter().zip(readers) {
                debug_assert!(matches!(field.enc, IntEnc::Full));
                word |= match reader.word(row) {
                    Some(bits) => U192::shifted(bits, field.offset),
                    None => U192::shifted(1, field.null_bit.expect("static layout has null bits")),
                };
            }
            return goose_ir::hash::hash_bytes(&word.to_le_bytes());
        }
        let mut word = 0u128;
        for (&field, reader) in self.fields.iter().zip(readers) {
            debug_assert!(matches!(field.enc, IntEnc::Full));
            word |= match reader.word(row) {
                Some(bits) => bits << field.offset,
                None => 1u128 << field.null_bit.expect("static layout has null bits"),
            };
        }
        self.hash_word(word)
    }

    pub(super) fn hash_input_row(&self, columns: &[Arc<Vector>], row: usize) -> u64 {
        if self.bits > 128 {
            let mut word = U192::default();
            for (&field, column) in self.fields.iter().zip(columns) {
                debug_assert!(matches!(field.enc, IntEnc::Full));
                let (reader, pos) = KeyColReader::cell(column, row);
                word |= match reader.word(pos) {
                    Some(bits) => U192::shifted(bits, field.offset),
                    None => U192::shifted(1, field.null_bit.expect("static layout has null bits")),
                };
            }
            return goose_ir::hash::hash_bytes(&word.to_le_bytes());
        }
        let mut word = 0u128;
        for (&field, column) in self.fields.iter().zip(columns) {
            debug_assert!(matches!(field.enc, IntEnc::Full));
            let (reader, pos) = KeyColReader::cell(column, row);
            word |= match reader.word(pos) {
                Some(bits) => bits << field.offset,
                None => 1u128 << field.null_bit.expect("static layout has null bits"),
            };
        }
        self.hash_word(word)
    }

    #[inline]
    fn hash_word(&self, word: u128) -> u64 {
        if self.bits <= 64 {
            goose_ir::hash::hash_u64(word as u64)
        } else {
            goose_ir::hash::hash_bytes(&word.to_le_bytes())
        }
    }

    fn new(
        types: &[DataType],
        readers: &[KeyColReader<'_>],
        tables: &[GenericAggTable],
        mut fields: Vec<FieldBits>,
    ) -> Option<Self> {
        fields.clear();
        let mut bits = 0;
        for (i, (ty, reader)) in types.iter().zip(readers).enumerate() {
            let (width, enc) = match ty {
                DataType::Boolean => (1, IntEnc::Full),
                DataType::Int8 | DataType::UInt8 => (8, IntEnc::Full),
                DataType::Int16 | DataType::UInt16 => (16, IntEnc::Full),
                DataType::UInt32 => (32, IntEnc::Full),
                DataType::UInt64 => (64, IntEnc::Full),
                DataType::Int32 | DataType::Date32 | DataType::Float32 => (32, IntEnc::Full),
                DataType::Float64 => (64, IntEnc::Full),
                DataType::Int64 | DataType::TimestampMicros => {
                    let mut enc = match reader {
                        KeyColReader::I64 { values, nulls } => i64_slice_enc(values, *nulls),
                        KeyColReader::Const(
                            ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v),
                        ) => i64_scalar_enc(*v),
                        KeyColReader::Const(ScalarValue::Null(_)) => IntEnc::U8,
                        _ => IntEnc::Full,
                    };
                    for t in tables {
                        if let StoredKeyCol::Fixed {
                            or_bits, i32_ok, ..
                        } = &t.keys.key_cols[i]
                        {
                            enc = widen_enc(enc, int_enc_from_bits(*or_bits, *i32_ok));
                        }
                    }
                    let w = match enc {
                        IntEnc::U8 => 8,
                        IntEnc::U16 => 16,
                        IntEnc::U31 => 31,
                        IntEnc::I32 => 32,
                        IntEnc::Full => 64,
                    };
                    (w, enc)
                }
                DataType::Decimal(..) => (128, IntEnc::Full),
                DataType::Utf8 | DataType::Binary => {
                    let fits = match reader {
                        KeyColReader::Utf8 { views, .. } => views.iter().all(|v| v.len <= 3),
                        KeyColReader::Const(ScalarValue::Utf8(s)) => s.len() <= 3,
                        KeyColReader::Const(ScalarValue::Binary(s)) => s.len() <= 3,
                        KeyColReader::Const(ScalarValue::Null(_)) => true,
                        _ => false,
                    };
                    // An unpacked insertion may have introduced an arbitrary byte
                    // string. Keep the generic probe until all groups have a proof.
                    if !fits
                        || tables
                            .iter()
                            .any(|t| t.keys.packed.as_ref().map_or(0, Packed::len) != t.num_groups)
                    {
                        return None;
                    }
                    (26, IntEnc::Full)
                }
                DataType::Variant | DataType::Null => return None,
            };
            let mut nullable = match reader {
                KeyColReader::Const(v) => v.is_null(),
                KeyColReader::Integer(flat) => flat.nulls().is_some_and(|b| !b.all_set()),
                KeyColReader::Boolean { nulls, .. }
                | KeyColReader::I32 { nulls, .. }
                | KeyColReader::I64 { nulls, .. }
                | KeyColReader::Decimal { nulls, .. }
                | KeyColReader::F32 { nulls, .. }
                | KeyColReader::F64 { nulls, .. } => nulls.is_some_and(|b| !b.all_set()),
                KeyColReader::Utf8 { nulls, .. } => nulls.is_some_and(|b| !b.all_set()),
                KeyColReader::Variant { .. } => return None,
            };
            nullable |= tables.iter().any(|t| match &t.keys.key_cols[i] {
                StoredKeyCol::Fixed { values, .. } => values.has_null(),
                StoredKeyCol::Bytes { has_null, .. } => *has_null,
            });
            let max_bits = if types.len() >= 3 { 192 } else { 128 };
            let offset = bits;
            bits += width;
            let null_bit = nullable.then_some(bits);
            bits += u32::from(nullable);
            if bits > max_bits {
                return None;
            }
            fields.push(FieldBits {
                offset,
                null_bit,
                enc,
            });
        }
        // Only narrow signed 64-bit keys to U8/U16 when doing so actually fits the
        // layout into a smaller word tier (`<= 64` vs `> 64`, or `<= 128` vs unpacked).
        // Otherwise promote U8/U16 to U31 up front so high-cardinality streams never
        // trigger mid-partition layout widening and key refills for zero tier gain.
        let mut u31_bits = 0u32;
        let mut has_narrow = false;
        for (i, field) in fields.iter().enumerate() {
            let cur_end = field
                .null_bit
                .unwrap_or_else(|| fields.get(i + 1).map_or(bits, |f| f.offset));
            let cur_w = cur_end - field.offset;
            let w = if matches!(field.enc, IntEnc::U8 | IntEnc::U16) {
                has_narrow = true;
                31
            } else {
                cur_w
            };
            u31_bits += w + u32::from(field.null_bit.is_some());
        }
        if has_narrow && ((bits <= 64 && u31_bits <= 64) || (bits > 64 && u31_bits <= 128)) {
            let mut next_bits = 0u32;
            let field_count = fields.len();
            for i in 0..field_count {
                let cur_end = fields[i]
                    .null_bit
                    .unwrap_or_else(|| fields.get(i + 1).map_or(bits, |f| f.offset));
                let cur_w = cur_end - fields[i].offset;
                let has_null = fields[i].null_bit.is_some();
                let (w, enc) = if matches!(fields[i].enc, IntEnc::U8 | IntEnc::U16) {
                    (31, IntEnc::U31)
                } else {
                    (cur_w, fields[i].enc)
                };
                let offset = next_bits;
                next_bits += w;
                let null_bit = has_null.then_some(next_bits);
                next_bits += u32::from(has_null);
                fields[i] = FieldBits {
                    offset,
                    null_bit,
                    enc,
                };
            }
            bits = next_bits;
        }
        Some(Self { fields, bits })
    }
}

trait Word: Copy + Eq + Default + std::ops::BitOrAssign {
    fn shifted(v: u128, shift: u32) -> Self;
    fn bit_set(self, bit: u32) -> bool;
    fn extract(self, offset: u32, width: u32) -> u128;
}

impl Word for u64 {
    #[inline]
    fn shifted(v: u128, shift: u32) -> Self {
        (v as u64) << shift
    }
    #[inline]
    fn bit_set(self, bit: u32) -> bool {
        self & (1u64 << bit) != 0
    }
    #[inline]
    fn extract(self, offset: u32, width: u32) -> u128 {
        let mask = u64::MAX >> (64 - width);
        u128::from((self >> offset) & mask)
    }
}
impl Word for u128 {
    #[inline]
    fn shifted(v: u128, shift: u32) -> Self {
        v << shift
    }
    #[inline]
    fn bit_set(self, bit: u32) -> bool {
        self & (1u128 << bit) != 0
    }
    #[inline]
    fn extract(self, offset: u32, width: u32) -> u128 {
        let mask = u128::MAX >> (128 - width);
        (self >> offset) & mask
    }
}
impl Word for U192 {
    #[inline]
    fn shifted(v: u128, shift: u32) -> Self {
        let lo = v as u64;
        let hi = (v >> 64) as u64;
        let word_idx = (shift / 64) as usize;
        let bit_off = shift % 64;
        let mut out = [0u64; 3];
        if word_idx < 3 {
            out[word_idx] |= lo << bit_off;
            if bit_off > 0 && word_idx + 1 < 3 {
                out[word_idx + 1] |= lo >> (64 - bit_off);
            }
            if hi != 0 && word_idx + 1 < 3 {
                out[word_idx + 1] |= hi << bit_off;
                if bit_off > 0 && word_idx + 2 < 3 {
                    out[word_idx + 2] |= hi >> (64 - bit_off);
                }
            }
        }
        Self(out)
    }
    #[inline]
    fn bit_set(self, bit: u32) -> bool {
        (self.0[(bit / 64) as usize] >> (bit % 64)) & 1 != 0
    }
    #[inline]
    fn extract(self, offset: u32, width: u32) -> u128 {
        let w = (offset / 64) as usize;
        let b = offset % 64;
        let lo = if b == 0 {
            self.0[w]
        } else {
            let hi_part = if w + 1 < 3 {
                self.0[w + 1] << (64 - b)
            } else {
                0
            };
            (self.0[w] >> b) | hi_part
        };
        let hi = if width <= 64 {
            0u64
        } else if b == 0 {
            if w + 1 < 3 {
                self.0[w + 1]
            } else {
                0
            }
        } else {
            let mid = if w + 1 < 3 { self.0[w + 1] >> b } else { 0 };
            let top = if w + 2 < 3 {
                self.0[w + 2] << (64 - b)
            } else {
                0
            };
            mid | top
        };
        let raw = u128::from(lo) | (u128::from(hi) << 64);
        if width >= 128 {
            raw
        } else {
            raw & ((1u128 << width) - 1)
        }
    }
}

fn encode<T: Word>(out: &mut [T], field: FieldBits, reader: &KeyColReader<'_>) {
    #[inline]
    fn column<T: Word>(
        out: &mut [T],
        field: FieldBits,
        valid: Option<&Bitmap>,
        at: impl Fn(usize) -> u128,
    ) {
        if let (Some(bit), Some(valid)) = (field.null_bit, valid) {
            let null = T::shifted(1, bit);
            for (r, key) in out.iter_mut().enumerate() {
                *key |= if valid.is_set(r) {
                    T::shifted(at(r), field.offset)
                } else {
                    null
                };
            }
        } else {
            for (r, key) in out.iter_mut().enumerate() {
                *key |= T::shifted(at(r), field.offset);
            }
        }
    }
    match reader {
        KeyColReader::I32 { values, nulls } => {
            column(out, field, *nulls, |r| values[r] as u32 as u128)
        }
        KeyColReader::I64 { values, nulls } => match field.enc {
            IntEnc::U8 | IntEnc::U16 | IntEnc::U31 | IntEnc::Full => {
                column(out, field, *nulls, |r| values[r] as u64 as u128)
            }
            IntEnc::I32 => column(out, field, *nulls, |r| values[r] as i32 as u32 as u128),
        },
        KeyColReader::Boolean { values, nulls } => {
            column(out, field, *nulls, |r| u128::from(values.is_set(r)))
        }
        KeyColReader::F32 { values, nulls } => {
            column(out, field, *nulls, |r| canonical_f32_bits(values[r]).into())
        }
        KeyColReader::F64 { values, nulls } => {
            column(out, field, *nulls, |r| canonical_f64_bits(values[r]).into())
        }
        KeyColReader::Decimal { values, nulls } => {
            column(out, field, *nulls, |r| values[r] as u128)
        }
        KeyColReader::Integer(flat) => {
            super::table::narrow_keys!(flat, |bits, valid| column(out, field, valid, |r| {
                u128::from(bits(r))
            }));
        }
        KeyColReader::Utf8 { views, nulls, .. } => {
            column(out, field, *nulls, |r| u128::from(inline_word(views[r])))
        }
        KeyColReader::Const(v) => {
            let bits = match v {
                ScalarValue::Boolean(v) => u128::from(*v),
                ScalarValue::Int32(v) | ScalarValue::Date32(v) => *v as u32 as u128,
                ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => match field.enc {
                    IntEnc::U8 | IntEnc::U16 | IntEnc::U31 | IntEnc::Full => *v as u64 as u128,
                    IntEnc::I32 => *v as i32 as u32 as u128,
                },
                ScalarValue::Float32(v) => canonical_f32_bits(*v).into(),
                ScalarValue::Float64(v) => canonical_f64_bits(*v).into(),
                ScalarValue::Decimal128(v, ..) => *v as u128,
                ScalarValue::Null(_) => 0,
                ScalarValue::Int8(_)
                | ScalarValue::Int16(_)
                | ScalarValue::UInt8(_)
                | ScalarValue::UInt16(_)
                | ScalarValue::UInt32(_)
                | ScalarValue::UInt64(_) => u128::from(scalar_integer_bits(v)),
                ScalarValue::Utf8(s) => u128::from(inline_word(
                    goose_vector::StringView::new_inline(s.as_bytes()),
                )),
                ScalarValue::Binary(b) => {
                    u128::from(inline_word(goose_vector::StringView::new_inline(b)))
                }
                ScalarValue::Variant(_) => unreachable!(),
            };
            let lane = if v.is_null() {
                T::shifted(1, field.null_bit.unwrap())
            } else {
                T::shifted(bits, field.offset)
            };
            for key in out {
                *key |= lane;
            }
        }
        KeyColReader::Variant { .. } => unreachable!(),
    }
}

impl Packed {
    pub(super) fn allocated_bytes(&self) -> usize {
        self.layout.fields.capacity() * size_of::<FieldBits>()
            + match &self.words {
                Words::Small(words) => words.capacity() * size_of::<u64>(),
                Words::Large(words) => words.capacity() * size_of::<u128>(),
                Words::Wide(words) => words.capacity() * size_of::<U192>(),
            }
    }

    pub(super) fn empty_static(layout: Layout) -> Self {
        Self::empty(layout)
    }

    fn empty(layout: Layout) -> Self {
        let words = if layout.bits <= 64 {
            Words::Small(vec![])
        } else if layout.bits <= 128 {
            Words::Large(vec![])
        } else {
            Words::Wide(vec![])
        };
        Self { layout, words }
    }
    fn append(&mut self, n: usize, readers: &[KeyColReader<'_>]) {
        fn append<T: Word>(
            words: &mut Vec<T>,
            layout: &Layout,
            n: usize,
            readers: &[KeyColReader<'_>],
        ) {
            let start = words.len();
            words.resize(start + n, T::default());
            for (&field, reader) in layout.fields.iter().zip(readers) {
                encode(&mut words[start..], field, reader);
            }
        }
        match &mut self.words {
            Words::Small(v) => append(v, &self.layout, n, readers),
            Words::Large(v) => append(v, &self.layout, n, readers),
            Words::Wide(v) => append(v, &self.layout, n, readers),
        }
    }
    pub(super) fn compatible(&self, other: &Self) -> bool {
        self.layout == other.layout
    }
    pub(super) fn empty_like(&self) -> Self {
        Self::empty(self.layout.clone())
    }
    pub(super) fn len(&self) -> usize {
        match &self.words {
            Words::Small(w) => w.len(),
            Words::Large(w) => w.len(),
            Words::Wide(w) => w.len(),
        }
    }
    pub(super) fn reserve(&mut self, extra: usize) {
        match &mut self.words {
            Words::Small(w) => w.reserve(extra),
            Words::Large(w) => w.reserve(extra),
            Words::Wide(w) => w.reserve(extra),
        }
    }
    pub(super) fn equal(&self, i: usize, other: &Self, j: usize) -> bool {
        match (&self.words, &other.words) {
            (Words::Small(a), Words::Small(b)) => a[i] == b[j],
            (Words::Large(a), Words::Large(b)) => a[i] == b[j],
            (Words::Wide(a), Words::Wide(b)) => a[i] == b[j],
            _ => unreachable!(),
        }
    }
    pub(super) fn push_from(&mut self, other: &Self, i: usize) {
        match (&mut self.words, &other.words) {
            (Words::Small(a), Words::Small(b)) => a.push(b[i]),
            (Words::Large(a), Words::Large(b)) => a.push(b[i]),
            (Words::Wide(a), Words::Wide(b)) => a.push(b[i]),
            _ => unreachable!(),
        }
    }
    fn reuse_or_empty(layout: Layout, words: Option<Words>) -> Self {
        let kind = if layout.bits <= 64 {
            0u8
        } else if layout.bits <= 128 {
            1u8
        } else {
            2u8
        };
        match (words, kind) {
            (Some(Words::Small(mut v)), 0) => {
                v.clear();
                Self {
                    layout,
                    words: Words::Small(v),
                }
            }
            (Some(Words::Large(mut v)), 1) => {
                v.clear();
                Self {
                    layout,
                    words: Words::Large(v),
                }
            }
            (Some(Words::Wide(mut v)), 2) => {
                v.clear();
                Self {
                    layout,
                    words: Words::Wide(v),
                }
            }
            _ => Self::empty(layout),
        }
    }
    pub(super) fn batch_static(
        layout: Layout,
        readers: &[KeyColReader<'_>],
        n: usize,
        scratch: Option<Self>,
    ) -> Self {
        let mut batch = Self::reuse_or_empty(layout, scratch.map(|s| s.words));
        batch.append(n, readers);
        batch
    }
    pub(super) fn fill_hashes(&self, hashes: &mut Vec<u64>) {
        match &self.words {
            Words::Small(words) => {
                hashes.resize(words.len(), 0);
                for (dst, &word) in hashes.iter_mut().zip(words.iter()) {
                    *dst = goose_ir::hash::hash_u64(word);
                }
            }
            Words::Large(words) => {
                hashes.resize(words.len(), 0);
                for (dst, &word) in hashes.iter_mut().zip(words.iter()) {
                    *dst = goose_ir::hash::hash_bytes(&word.to_le_bytes());
                }
            }
            Words::Wide(words) => {
                hashes.resize(words.len(), 0);
                for (dst, &word) in hashes.iter_mut().zip(words.iter()) {
                    *dst = goose_ir::hash::hash_bytes(&word.to_le_bytes());
                }
            }
        }
    }
    pub(super) fn batch(
        tables: &[GenericAggTable],
        readers: &[KeyColReader<'_>],
        n: usize,
        scratch: Option<Self>,
    ) -> Option<Self> {
        let types = &tables.first()?.keys.key_types;
        if let Some(layout) = Layout::static_fixed(types) {
            return Some(Self::batch_static(layout, readers, n, scratch));
        }
        let (fields, words) = scratch
            .map(|s| (s.layout.fields, Some(s.words)))
            .unwrap_or_default();
        let layout = Layout::new(types, readers, tables, fields)?;
        let mut batch = Self::reuse_or_empty(layout, words);
        batch.append(n, readers);
        Some(batch)
    }
}

pub(super) fn fill_static_hashes(
    types: &[DataType],
    key_vecs: &[Arc<Vector>],
    hashes: &mut Vec<u64>,
) -> bool {
    let mut scratch = None;
    fill_static_hashes_with_scratch(types, key_vecs, hashes, &mut scratch)
}

pub(super) fn fill_static_hashes_with_scratch(
    types: &[DataType],
    key_vecs: &[Arc<Vector>],
    hashes: &mut Vec<u64>,
    scratch: &mut Option<Packed>,
) -> bool {
    let Some(layout) = Layout::static_fixed(types) else {
        return false;
    };
    let n = key_vecs.first().map_or(0, |v| v.len());
    let resolved: Vec<ResolvedKeyVec<'_>> = key_vecs
        .iter()
        .map(|kv| ResolvedKeyVec::from_vector(kv.as_ref()))
        .collect();
    let readers: Vec<KeyColReader<'_>> = resolved.iter().map(ResolvedKeyVec::as_reader).collect();
    let batch = Packed::batch_static(layout, &readers, n, scratch.take());
    batch.fill_hashes(hashes);
    *scratch = Some(batch);
    true
}

impl GenericAggTable {
    pub(super) fn probe_batch(
        &mut self,
        batch: Option<&Packed>,
        readers: &[KeyColReader<'_>],
        hashes: &[u64],
        rows: &[usize],
        gids: &mut Vec<u32>,
    ) {
        let Some(batch) = batch else {
            probe::batch(self, readers, hashes, rows, gids);
            return;
        };
        let mut cache = self
            .keys
            .packed
            .take()
            .filter(|p| p.layout == batch.layout)
            .unwrap_or_else(|| Packed::empty(batch.layout.clone()));
        // Re-encode existing keys directly when widening the layout. Inline words
        // need no backing slab even if the input batch also carried external views.
        fn refill<T: Word>(
            stored: &mut Vec<T>,
            groups: usize,
            cols: &[StoredKeyCol],
            layout: &Layout,
        ) {
            let start = stored.len();
            stored.resize(groups, T::default());
            for (col, field) in cols.iter().zip(&layout.fields) {
                for (row, key) in (start..groups).zip(&mut stored[start..]) {
                    let value = match col {
                        StoredKeyCol::Fixed { values, .. } => values.word(row),
                        StoredKeyCol::Bytes {
                            views,
                            has_null,
                            nulls,
                            ..
                        } => (!*has_null || nulls[row] == 0)
                            .then(|| u128::from(inline_word(views[row]))),
                    };
                    *key |= match value {
                        Some(bits) => T::shifted(
                            if matches!(field.enc, IntEnc::I32) {
                                bits as u32 as u128
                            } else {
                                bits
                            },
                            field.offset,
                        ),
                        None => T::shifted(1, field.null_bit.expect("nullable stored key")),
                    };
                }
            }
        }
        if cache.len() < self.num_groups {
            match &mut cache.words {
                Words::Small(v) => refill(v, self.num_groups, &self.keys.key_cols, &cache.layout),
                Words::Large(v) => refill(v, self.num_groups, &self.keys.key_cols, &cache.layout),
                Words::Wide(v) => refill(v, self.num_groups, &self.keys.key_cols, &cache.layout),
            }
        }
        match (&mut cache.words, &batch.words) {
            (Words::Small(stored), Words::Small(keys)) => {
                self.probe_words(stored, keys, &batch.layout, hashes, rows, gids)
            }
            (Words::Large(stored), Words::Large(keys)) => {
                self.probe_words(stored, keys, &batch.layout, hashes, rows, gids)
            }
            (Words::Wide(stored), Words::Wide(keys)) => {
                self.probe_words(stored, keys, &batch.layout, hashes, rows, gids)
            }
            _ => unreachable!(),
        }
        self.keys.packed = Some(cache);
    }
    fn probe_words<T: Word>(
        &mut self,
        stored: &mut Vec<T>,
        keys: &[T],
        layout: &Layout,
        hashes: &[u64],
        rows: &[usize],
        gids: &mut Vec<u32>,
    ) {
        let previous = stored.len();
        let mut probe = |r: usize| {
            let h = hashes[r];
            let slot_key = Self::slot_key(h);
            let key = keys[r];
            let mask = self.slots.len() - 1;
            let mut idx = slot_key as usize & mask;
            loop {
                let gid = self.slots[idx];
                if gid == u32::MAX {
                    if (self.num_groups + 1) * 10 >= self.slots.len() * 7 {
                        self.rehash();
                        let mask = self.slots.len() - 1;
                        idx = slot_key as usize & mask;
                        while self.slots[idx] != u32::MAX {
                            idx = (idx + 1) & mask;
                        }
                    }
                    gids.push(self.insert_group_at(idx, h));
                    stored.push(key);
                    break;
                }
                if stored[gid as usize] == key {
                    gids.push(gid);
                    break;
                }
                idx = (idx + 1) & mask;
            }
        };
        if rows.is_empty() {
            for r in 0..hashes.len() {
                probe(r);
            }
        } else {
            for &r in rows {
                probe(r);
            }
        }
        // Packed equality is complete, so all new groups can be materialized
        // one column at a time after probing without reading the source again.
        let new = &stored[previous..];
        if new.is_empty() {
            return;
        }
        for (i, (&field, column)) in layout
            .fields
            .iter()
            .zip(&mut self.keys.key_cols)
            .enumerate()
        {
            let end = field
                .null_bit
                .unwrap_or_else(|| layout.fields.get(i + 1).map_or(layout.bits, |f| f.offset));
            let width = end - field.offset;
            let words = new.iter().map(|&word| {
                if field.null_bit.is_some_and(|bit| word.bit_set(bit)) {
                    return None;
                }
                let mut key = word.extract(field.offset, width);
                if field.enc == IntEnc::I32 {
                    key = u128::from(key as i32 as i64 as u64);
                }
                Some(key)
            });
            match column {
                StoredKeyCol::Fixed {
                    values,
                    signed64,
                    or_bits,
                    i32_ok,
                } => {
                    if *signed64 {
                        match field.enc {
                            IntEnc::U8 => *or_bits |= 0xFF,
                            IntEnc::U16 => *or_bits |= 0xFFFF,
                            IntEnc::U31 => *or_bits |= (1u64 << 31) - 1,
                            IntEnc::I32 => *or_bits |= 1u64 << 31,
                            IntEnc::Full => {
                                *or_bits = u64::MAX;
                                *i32_ok = false;
                            }
                        }
                    }
                    values.extend_words(words);
                }
                StoredKeyCol::Bytes {
                    views,
                    nulls,
                    has_null,
                    ..
                } => {
                    views.reserve(words.len());
                    for key in words {
                        super::table::push_null_flag(nulls, has_null, views.len(), key.is_none());
                        let v = key.unwrap_or_default() as u32;
                        views.push(goose_vector::StringView::new_inline(
                            &v.to_le_bytes()[..(v >> 24) as usize],
                        ));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn packed_and_mixed_probes_preserve_nulls_collisions_and_float_equivalence() {
        use DataType::*;
        let scalar = |ty: &DataType, r: usize| match ty {
            Boolean => ScalarValue::Boolean(r.is_multiple_of(2)),
            Int32 => ScalarValue::Int32(r as i32 % 3 - 2),
            Int64 => ScalarValue::Int64(r as i64 % 3 - 2),
            Date32 => ScalarValue::Date32(r as i32 % 3 - 2),
            TimestampMicros => ScalarValue::TimestampMicros(r as i64 % 3 - 2),
            Float32 => {
                ScalarValue::Float32([0., -0., f32::NAN, f32::from_bits(0xff800001), -3.][r % 5])
            }
            Float64 => ScalarValue::Float64(
                [0., -0., f64::NAN, f64::from_bits(0xfff0000000000001), -3.][r % 5],
            ),
            Decimal(p, s) => ScalarValue::Decimal128((r as i128 % 3 - 2) * 10i128.pow(37), *p, *s),
            Utf8 => ScalarValue::Utf8(["short", "a long out-of-line string"][r % 2].into()),
            Variant => ScalarValue::Variant(
                goose_ir::variant::parse_json([r#"{"a":1}"#, r#"{"b":[2,3]}"#][r % 2]).unwrap(),
            ),
            Binary => ScalarValue::Binary(vec![0xff; r % 3 * 13]),
            Int8 | Int16 | UInt8 | UInt16 | UInt32 | UInt64 => {
                ScalarValue::from_integer((r % 3) as i128, ty).unwrap()
            }
            Null => unreachable!(),
        };
        for (types, width) in [
            (vec![Int32, Date32], 64),
            (vec![Int32, Int64], 64),
            (vec![TimestampMicros, Float64], 128),
            (vec![Int32, Float32, Int32, Date32], 128),
            (
                vec![UInt8, UInt8, UInt16, UInt32, Int32, Int32, Int32, UInt16],
                192,
            ),
            (vec![UInt16, UInt16, UInt8, UInt8, Decimal(7, 2)], 192),
            (vec![Boolean, Int32], 64),
            (vec![Int8, Int16, UInt8, UInt16], 64),
            (vec![UInt32, UInt64], 128),
            (vec![Binary, UInt64], 128),
            (vec![Decimal(38, 0)], 128),
            (vec![Utf8, Boolean, Utf8, Float64], 128),
        ] {
            let mut table = GenericAggTable::new(types.clone(), Arc::new(vec![]), 16);
            let mut reference = HashMap::new();
            for batch_idx in 0..3 {
                let cols = types
                    .iter()
                    .enumerate()
                    .map(|(c, ty)| {
                        let vals = (0..257)
                            .map(|r| {
                                if batch_idx == 1 && (r + c) % 7 == 0 {
                                    ScalarValue::Null(ty.clone())
                                } else if batch_idx == 0 && *ty == Utf8 {
                                    ScalarValue::Utf8(["", "a", "a\0", "雪"][r % 4].into())
                                } else if batch_idx == 0 && *ty == Binary {
                                    ScalarValue::Binary(vec![0xff; r % 4])
                                } else {
                                    scalar(ty, r)
                                }
                            })
                            .collect::<Vec<_>>();
                        Vector::from_scalars(ty, &vals).unwrap()
                    })
                    .collect::<Vec<_>>();
                let resolved = cols
                    .iter()
                    .map(ResolvedKeyVec::from_vector)
                    .collect::<Vec<_>>();
                let readers = resolved
                    .iter()
                    .map(ResolvedKeyVec::as_reader)
                    .collect::<Vec<_>>();
                let packed = Packed::batch(std::slice::from_ref(&table), &readers, 257, None);
                if batch_idx == 0 {
                    let size = packed.as_ref().map_or(0, |v| match v.words {
                        Words::Small(_) => 64,
                        Words::Large(_) => 128,
                        Words::Wide(_) => 192,
                    });
                    assert_eq!(size, width);
                }
                let hashes = vec![17; 257]; // Force every unequal key to share the same hash tag.
                let mut gids = vec![];
                let rows = (0..257)
                    .rev()
                    .filter(|r| batch_idx != 2 || r % 3 == 0)
                    .collect::<Vec<_>>();
                table.probe_batch(packed.as_ref(), &readers, &hashes, &rows, &mut gids);
                for (gid, r) in gids.into_iter().zip(rows) {
                    let tuple = cols.iter().map(|c| c.get_scalar(r)).collect::<Vec<_>>();
                    let next = reference.len() as u32;
                    assert_eq!(gid, *reference.entry(tuple).or_insert(next));
                }
            }
        }
    }

    #[test]
    fn adaptive_int64_packing_handles_nullable_pairs_triples_and_widening() {
        use DataType::Int64;
        // Pair of nullable Int64s with positive U31 keys packs into 64 bits (Small),
        // widens to 128 bits (Large) when negative I32 keys arrive, and seamlessly falls back
        // to unpacked probe when full 64-bit values + nulls exceed 128 bits.
        let mut table = GenericAggTable::new(vec![Int64, Int64], Arc::new(vec![]), 16);
        let mut reference = HashMap::new();
        type PairBatch = (Vec<(Option<i64>, Option<i64>)>, Option<usize>);
        let batches: Vec<PairBatch> = vec![
            (
                vec![
                    (Some(10), Some(2001)),
                    (None, Some(2001)),
                    (Some(10), Some(2002)),
                ],
                Some(64),
            ),
            (
                vec![
                    (Some(-5), Some(-2001)),
                    (Some(10), Some(2001)),
                    (None, Some(2001)),
                ],
                Some(128),
            ),
            (
                vec![
                    (Some(i64::MAX), Some(i64::MIN)),
                    (Some(-5), Some(2001)),
                    (None, Some(2001)),
                ],
                None,
            ),
        ];
        for (rows_data, expected_bits) in batches {
            let c0 = Vector::from_scalars(
                &Int64,
                &rows_data
                    .iter()
                    .map(|(a, _)| a.map_or(ScalarValue::Null(Int64), ScalarValue::Int64))
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            let c1 = Vector::from_scalars(
                &Int64,
                &rows_data
                    .iter()
                    .map(|(_, b)| b.map_or(ScalarValue::Null(Int64), ScalarValue::Int64))
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            let cols = [c0, c1];
            let resolved: Vec<_> = cols.iter().map(ResolvedKeyVec::from_vector).collect();
            let readers: Vec<_> = resolved.iter().map(ResolvedKeyVec::as_reader).collect();
            let packed = Packed::batch(
                std::slice::from_ref(&table),
                &readers,
                rows_data.len(),
                None,
            );
            let actual_bits = packed.as_ref().map(|p| match p.words {
                Words::Small(_) => 64,
                Words::Large(_) => 128,
                Words::Wide(_) => 192,
            });
            assert_eq!(actual_bits, expected_bits);
            let hashes = vec![99; rows_data.len()];
            let mut gids = Vec::new();
            table.probe_batch(packed.as_ref(), &readers, &hashes, &[], &mut gids);
            for (gid, key) in gids.into_iter().zip(rows_data) {
                let next = reference.len() as u32;
                assert_eq!(gid, *reference.entry(key).or_insert(next));
            }
        }

        // Triple of small/medium Int64s (U16 + U8 + nullable U31 = 56 bits) packs into u64.
        let mut triple = GenericAggTable::new(vec![Int64, Int64, Int64], Arc::new(vec![]), 16);
        let cols = [
            Vector::from_scalars(
                &Int64,
                &[ScalarValue::Int64(2000), ScalarValue::Int64(2000)],
            )
            .unwrap(),
            Vector::from_scalars(&Int64, &[ScalarValue::Int64(42), ScalarValue::Int64(42)])
                .unwrap(),
            Vector::from_scalars(
                &Int64,
                &[ScalarValue::Null(Int64), ScalarValue::Int64(1_500_000)],
            )
            .unwrap(),
        ];
        let resolved: Vec<_> = cols.iter().map(ResolvedKeyVec::from_vector).collect();
        let readers: Vec<_> = resolved.iter().map(ResolvedKeyVec::as_reader).collect();
        let packed = Packed::batch(std::slice::from_ref(&triple), &readers, 2, None);
        assert!(matches!(
            packed.as_ref().map(|p| &p.words),
            Some(Words::Small(_))
        ));
        let mut gids = Vec::new();
        triple.probe_batch(packed.as_ref(), &readers, &[7, 7], &[], &mut gids);
        assert_eq!(gids, vec![0, 1]);

        // Widening the first two columns to U31 promotes the triple smoothly to u128
        // while still matching previously stored U16/U8 keys.
        let wide_cols = [
            Vector::from_scalars(
                &Int64,
                &[ScalarValue::Int64(2000), ScalarValue::Int64(100_000)],
            )
            .unwrap(),
            Vector::from_scalars(
                &Int64,
                &[ScalarValue::Int64(42), ScalarValue::Int64(100_000)],
            )
            .unwrap(),
            Vector::from_scalars(
                &Int64,
                &[ScalarValue::Int64(1_500_000), ScalarValue::Int64(1_500_000)],
            )
            .unwrap(),
        ];
        let wide_res: Vec<_> = wide_cols.iter().map(ResolvedKeyVec::from_vector).collect();
        let wide_readers: Vec<_> = wide_res.iter().map(ResolvedKeyVec::as_reader).collect();
        let wide_packed = Packed::batch(std::slice::from_ref(&triple), &wide_readers, 2, None);
        assert!(matches!(
            wide_packed.as_ref().map(|p| &p.words),
            Some(Words::Large(_))
        ));
        gids.clear();
        triple.probe_batch(wide_packed.as_ref(), &wide_readers, &[7, 7], &[], &mut gids);
        assert_eq!(gids, vec![1, 2]);

        // 5-column Int64 key with narrow domains (U16 + U31 + U8 + U8 + U16 = 79 bits)
        // packs into u128 instead of falling back to unpacked generic probing.
        let mut five = GenericAggTable::new(vec![Int64; 5], Arc::new(vec![]), 16);
        let five_cols = [
            Vector::from_scalars(
                &Int64,
                &[ScalarValue::Int64(2001), ScalarValue::Int64(2001)],
            )
            .unwrap(),
            Vector::from_scalars(
                &Int64,
                &[
                    ScalarValue::Int64(10_001_001),
                    ScalarValue::Int64(10_001_001),
                ],
            )
            .unwrap(),
            Vector::from_scalars(&Int64, &[ScalarValue::Int64(5), ScalarValue::Int64(6)]).unwrap(),
            Vector::from_scalars(&Int64, &[ScalarValue::Int64(3), ScalarValue::Int64(3)]).unwrap(),
            Vector::from_scalars(&Int64, &[ScalarValue::Int64(420), ScalarValue::Int64(420)])
                .unwrap(),
        ];
        let five_res: Vec<_> = five_cols.iter().map(ResolvedKeyVec::from_vector).collect();
        let five_readers: Vec<_> = five_res.iter().map(ResolvedKeyVec::as_reader).collect();
        let five_packed = Packed::batch(std::slice::from_ref(&five), &five_readers, 2, None);
        assert!(matches!(
            five_packed.as_ref().map(|p| &p.words),
            Some(Words::Large(_))
        ));
        gids.clear();
        five.probe_batch(
            five_packed.as_ref(),
            &five_readers,
            &[11, 12],
            &[],
            &mut gids,
        );
        assert_eq!(gids, vec![0, 1]);

        // 2-column Int64 pair with small values already fits in Words::Small under U31,
        // so it must promote directly to U31 and keep an identical layout when larger
        // U31 values arrive (no mid-partition refill).
        let mut pair = GenericAggTable::new(vec![Int64, Int64], Arc::new(vec![]), 16);
        let small_pair = [
            Vector::from_scalars(&Int64, &[ScalarValue::Int64(1), ScalarValue::Int64(2)]).unwrap(),
            Vector::from_scalars(&Int64, &[ScalarValue::Int64(10), ScalarValue::Int64(20)])
                .unwrap(),
        ];
        let sp_res: Vec<_> = small_pair.iter().map(ResolvedKeyVec::from_vector).collect();
        let sp_readers: Vec<_> = sp_res.iter().map(ResolvedKeyVec::as_reader).collect();
        let sp_packed = Packed::batch(std::slice::from_ref(&pair), &sp_readers, 2, None).unwrap();
        assert!(matches!(sp_packed.words, Words::Small(_)));
        assert!(sp_packed.layout.fields[0].enc == IntEnc::U31);
        assert!(sp_packed.layout.fields[1].enc == IntEnc::U31);
        gids.clear();
        pair.probe_batch(Some(&sp_packed), &sp_readers, &[1, 2], &[], &mut gids);
        let big_pair = [
            Vector::from_scalars(&Int64, &[ScalarValue::Int64(500_000)]).unwrap(),
            Vector::from_scalars(&Int64, &[ScalarValue::Int64(900_000)]).unwrap(),
        ];
        let bp_res: Vec<_> = big_pair.iter().map(ResolvedKeyVec::from_vector).collect();
        let bp_readers: Vec<_> = bp_res.iter().map(ResolvedKeyVec::as_reader).collect();
        let bp_packed = Packed::batch(std::slice::from_ref(&pair), &bp_readers, 1, None).unwrap();
        assert!(bp_packed.layout == sp_packed.layout);
    }

    #[test]
    fn static_packed_hashes_stay_invariant_across_null_encodings() {
        use DataType::*;
        // 2-column Int32 stays on dynamic u64 / pair-hash path.
        assert!(Layout::static_fixed(&[Int32, Int32]).is_none());
        // 2-column narrow pair <= 64 bits and 5-column narrow+Int32 <= 128 bits qualify.
        assert!(Layout::static_fixed(&[UInt8, Int32]).is_some());
        let types = [UInt8, UInt16, UInt8, Int32, Int32];
        assert!(Layout::static_fixed(&types).is_some());
        // Narrowable Int64 schemas that exceed 128 static bits (e.g. DS57/DS47) must
        // defer to dynamic `Layout::new` (`Words::Large`), while schemas whose minimum
        // dynamic width still exceeds 128 bits qualify for 192-bit static `Words::Wide`.
        assert!(Layout::static_fixed(&[UInt8, UInt16, UInt8, Int64, Int64]).is_none());
        assert!(Layout::static_fixed(&[UInt8, UInt16, UInt8, UInt8, Int64, Int64]).is_none());
        let wide_fixed = Layout::static_fixed(&[Int32, Int32, Int32, Int32, Int32]).unwrap();
        assert!(wide_fixed.bits > 128 && wide_fixed.bits <= 192);

        // Same non-null row with nulls=None vs nulls=Some(mixed) vs Constant must hash identically.
        let batch_no_nulls = vec![
            Arc::new(Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(3)]).unwrap()),
            Arc::new(Vector::from_scalars(&UInt16, &[ScalarValue::UInt16(711)]).unwrap()),
            Arc::new(Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(2)]).unwrap()),
            Arc::new(Vector::from_scalars(&Int32, &[ScalarValue::Int32(1999)]).unwrap()),
            Arc::new(Vector::from_scalars(&Int32, &[ScalarValue::Int32(12)]).unwrap()),
        ];
        let batch_mixed = vec![
            Arc::new(
                Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(3), ScalarValue::Null(UInt8)])
                    .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &UInt16,
                    &[ScalarValue::UInt16(711), ScalarValue::Null(UInt16)],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(2), ScalarValue::UInt8(0)])
                    .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(&Int32, &[ScalarValue::Int32(1999), ScalarValue::Int32(0)])
                    .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(&Int32, &[ScalarValue::Int32(12), ScalarValue::Int32(0)])
                    .unwrap(),
            ),
        ];
        let batch_const_null = vec![
            Arc::new(Vector::new_constant(ScalarValue::Null(UInt8), 1)),
            Arc::new(Vector::new_constant(ScalarValue::Null(UInt16), 1)),
            Arc::new(Vector::new_constant(ScalarValue::UInt8(0), 1)),
            Arc::new(Vector::new_constant(ScalarValue::Int32(0), 1)),
            Arc::new(Vector::new_constant(ScalarValue::Int32(0), 1)),
        ];
        let mut h_no_nulls = Vec::new();
        let mut h_mixed = Vec::new();
        let mut h_const = Vec::new();
        assert!(fill_static_hashes(&types, &batch_no_nulls, &mut h_no_nulls));
        assert!(fill_static_hashes(&types, &batch_mixed, &mut h_mixed));
        assert!(fill_static_hashes(&types, &batch_const_null, &mut h_const));
        assert_eq!(h_no_nulls[0], h_mixed[0]);
        assert_eq!(h_mixed[1], h_const[0]);
        assert_ne!(h_no_nulls[0], h_mixed[1]);

        let layout = Layout::static_fixed(&types).unwrap();
        assert_eq!(layout.hash_input_row(&batch_no_nulls, 0), h_no_nulls[0]);
        assert_eq!(layout.hash_input_row(&batch_mixed, 0), h_mixed[0]);
        assert_eq!(layout.hash_input_row(&batch_mixed, 1), h_mixed[1]);
        assert_eq!(layout.hash_input_row(&batch_const_null, 0), h_const[0]);

        let dict_col0 = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&[0, 1]),
            values: Arc::new(
                Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(3), ScalarValue::Null(UInt8)])
                    .unwrap(),
            ),
            nulls: None,
        }));
        let batch_dict = vec![
            dict_col0,
            batch_mixed[1].clone(),
            batch_mixed[2].clone(),
            batch_mixed[3].clone(),
            batch_mixed[4].clone(),
        ];
        assert_eq!(layout.hash_input_row(&batch_dict, 0), h_mixed[0]);
        assert_eq!(layout.hash_input_row(&batch_dict, 1), h_mixed[1]);

        // Also verify <= 64-bit u64 static layout parity between batch, readers, and input_row.
        let narrow_types = [UInt8, Int16];
        let narrow_layout = Layout::static_fixed(&narrow_types).unwrap();
        let narrow_batch = vec![
            Arc::new(
                Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(7), ScalarValue::Null(UInt8)])
                    .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(&Int16, &[ScalarValue::Int16(-12), ScalarValue::Int16(42)])
                    .unwrap(),
            ),
        ];
        let mut narrow_hashes = Vec::new();
        assert!(fill_static_hashes(
            &narrow_types,
            &narrow_batch,
            &mut narrow_hashes
        ));
        let resolved: Vec<ResolvedKeyVec<'_>> = narrow_batch
            .iter()
            .map(|kv| ResolvedKeyVec::from_vector(kv.as_ref()))
            .collect();
        let readers: Vec<KeyColReader<'_>> =
            resolved.iter().map(ResolvedKeyVec::as_reader).collect();
        for (row, &expected) in narrow_hashes.iter().enumerate() {
            assert_eq!(narrow_layout.hash_input_row(&narrow_batch, row), expected);
            assert_eq!(narrow_layout.hash_readers_row(&readers, row), expected);
        }
    }

    #[test]
    fn dictionary_pairs_and_flat_batches_share_static_packed_hashes() {
        use DataType::*;
        let key_types = vec![UInt8, Int16];
        let mut table = GenericAggTable::new(key_types.clone(), Arc::new(vec![]), 16);
        let left_vals = Arc::new(
            Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(1), ScalarValue::UInt8(2)]).unwrap(),
        );
        let right_vals = Arc::new(
            Vector::from_scalars(&Int16, &[ScalarValue::Int16(10), ScalarValue::Int16(-20)])
                .unwrap(),
        );
        let n = 64usize;
        let left_indices: Vec<u32> = (0..n).map(|i| (i % 2) as u32).collect();
        let right_indices: Vec<u32> = (0..n).map(|i| ((i / 2) % 2) as u32).collect();
        let dict_keys = vec![
            Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                indices: goose_vector::AlignedBuffer::from_slice(&left_indices),
                values: left_vals,
                nulls: None,
            })),
            Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                indices: goose_vector::AlignedBuffer::from_slice(&right_indices),
                values: right_vals,
                nulls: None,
            })),
        ];
        let mut gids = Vec::new();
        assert!(table
            .dictionary_pairs(&dict_keys, &[], n, &mut gids)
            .is_some());
        assert_eq!(table.num_groups, 4);

        let flat_keys = [
            Arc::new(
                Vector::from_scalars(
                    &UInt8,
                    &[
                        ScalarValue::UInt8(1),
                        ScalarValue::UInt8(2),
                        ScalarValue::UInt8(1),
                        ScalarValue::UInt8(2),
                    ],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &Int16,
                    &[
                        ScalarValue::Int16(10),
                        ScalarValue::Int16(10),
                        ScalarValue::Int16(-20),
                        ScalarValue::Int16(-20),
                    ],
                )
                .unwrap(),
            ),
        ];
        let resolved: Vec<ResolvedKeyVec<'_>> = flat_keys
            .iter()
            .map(|kv| ResolvedKeyVec::from_vector(kv.as_ref()))
            .collect();
        let readers: Vec<KeyColReader<'_>> =
            resolved.iter().map(ResolvedKeyVec::as_reader).collect();
        let layout = Layout::static_fixed(&key_types).unwrap();
        let batch = Packed::batch_static(layout, &readers, 4, None);
        let mut hashes = Vec::new();
        batch.fill_hashes(&mut hashes);
        gids.clear();
        table.probe_batch(Some(&batch), &readers, &hashes, &[], &mut gids);
        assert_eq!(table.num_groups, 4);
    }
}
