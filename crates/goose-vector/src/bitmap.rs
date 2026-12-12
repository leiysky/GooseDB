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

use crate::buffer::AlignedBuffer;
use crate::buffer::MutableBuffer;

/// Bitpacked u64 bitmap where bit `1` indicates valid / true / selected,
/// and bit `0` indicates null / false / filtered out.
#[derive(Clone, Debug)]
pub struct Bitmap {
    words: AlignedBuffer<u64>,
    bit_offset: usize,
    len: usize,
}

impl PartialEq for Bitmap {
    fn eq(&self, other: &Self) -> bool {
        if self.len != other.len {
            return false;
        }
        (0..self.num_words()).all(|i| self.get_word(i) == other.get_word(i))
    }
}

impl Eq for Bitmap {}

/// Intersect two validity masks. A missing mask means every lane is valid.
pub(crate) fn combine_nulls(a: Option<&Bitmap>, b: Option<&Bitmap>) -> Option<Bitmap> {
    match (a, b) {
        (None, None) => None,
        (Some(x), None) => Some(x.clone()),
        (None, Some(y)) => Some(y.clone()),
        (Some(x), Some(y)) => Some(x.bitwise_and(y)),
    }
}

impl Bitmap {
    pub fn empty() -> Self {
        Self {
            words: AlignedBuffer::empty(),
            bit_offset: 0,
            len: 0,
        }
    }

    pub fn new_all_set(len: usize) -> Self {
        if len == 0 {
            return Self::empty();
        }
        let num_words = len.div_ceil(64);
        let mut mb = MutableBuffer::filled(u64::MAX, num_words);
        let rem = len % 64;
        if rem != 0 {
            mb.as_mut_slice()[num_words - 1] = (1u64 << rem) - 1;
        }
        Self {
            words: mb.freeze(),
            bit_offset: 0,
            len,
        }
    }

    pub fn new_all_unset(len: usize) -> Self {
        if len == 0 {
            return Self::empty();
        }
        let num_words = len.div_ceil(64);
        let mb = MutableBuffer::zeroed(num_words);
        Self {
            words: mb.freeze(),
            bit_offset: 0,
            len,
        }
    }

    pub fn from_bools(bools: &[bool]) -> Self {
        let mut mb = MutableBitmap::with_capacity(bools.len());
        for &b in bools {
            mb.push(b);
        }
        mb.freeze()
    }

    pub fn visit_allocation(&self, visit: &mut impl FnMut(usize, usize)) {
        self.visit_backing::<false>(visit);
    }

    pub(crate) fn visit_backing<const EXCLUSIVE: bool>(
        &self,
        visit: &mut impl FnMut(usize, usize),
    ) {
        self.words.visit_backing::<EXCLUSIVE>(visit);
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn is_set(&self, idx: usize) -> bool {
        debug_assert!(idx < self.len);
        let abs = self.bit_offset + idx;
        let word = self.words[abs >> 6];
        ((word >> (abs & 63)) & 1) != 0
    }

    /// Returns the `word_idx`-th 64-bit word starting at `bit_offset`,
    /// with unused bits above `self.len` masked to zero.
    #[inline]
    pub fn get_word(&self, word_idx: usize) -> u64 {
        let num_words = self.len.div_ceil(64);
        debug_assert!(word_idx < num_words);
        let start_bit = self.bit_offset + word_idx * 64;
        let base_word_idx = start_bit >> 6;
        let shift = start_bit & 63;

        let mut word = if shift == 0 {
            self.words[base_word_idx]
        } else {
            let low = self.words[base_word_idx] >> shift;
            let high = if base_word_idx + 1 < self.words.len() {
                self.words[base_word_idx + 1] << (64 - shift)
            } else {
                0
            };
            low | high
        };

        if word_idx + 1 == num_words {
            let rem = self.len % 64;
            if rem != 0 {
                word &= (1u64 << rem) - 1;
            }
        }
        word
    }

    pub fn num_words(&self) -> usize {
        self.len.div_ceil(64)
    }

    pub fn count_ones(&self) -> usize {
        let nw = self.num_words();
        let mut total = 0usize;
        for i in 0..nw {
            total += self.get_word(i).count_ones() as usize;
        }
        total
    }

    pub fn all_set(&self) -> bool {
        let nw = self.num_words();
        if nw == 0 {
            return true;
        }
        for i in 0..nw - 1 {
            if self.get_word(i) != u64::MAX {
                return false;
            }
        }
        let rem = self.len % 64;
        let expected = if rem == 0 {
            u64::MAX
        } else {
            (1u64 << rem) - 1
        };
        self.get_word(nw - 1) == expected
    }

    pub fn any_set(&self) -> bool {
        for i in 0..self.num_words() {
            if self.get_word(i) != 0 {
                return true;
            }
        }
        false
    }

    pub fn slice(&self, offset: usize, len: usize) -> Self {
        assert!(
            offset.saturating_add(len) <= self.len,
            "Bitmap::slice({offset}, {len}) out of bounds for len {}",
            self.len
        );
        if len == 0 {
            return Self::empty();
        }
        Self {
            words: self.words.clone(),
            bit_offset: self.bit_offset + offset,
            len,
        }
    }

    fn combine_words(&self, other: &Self, op: impl Fn(u64, u64) -> u64) -> Self {
        assert_eq!(self.len, other.len);
        let mut out = MutableBuffer::with_capacity(self.num_words());
        for i in 0..self.num_words() {
            out.push(op(self.get_word(i), other.get_word(i)));
        }
        Self::from_raw_words(out.freeze(), self.len)
    }

    pub fn bitwise_and(&self, other: &Self) -> Self {
        self.combine_words(other, |a, b| a & b)
    }

    pub fn bitwise_or(&self, other: &Self) -> Self {
        self.combine_words(other, |a, b| a | b)
    }

    pub fn bitwise_not(&self) -> Self {
        let nw = self.num_words();
        let mut out = MutableBuffer::with_capacity(nw);
        for i in 0..nw {
            let mut w = !self.get_word(i);
            if i + 1 == nw {
                let rem = self.len % 64;
                if rem != 0 {
                    w &= (1u64 << rem) - 1;
                }
            }
            out.push(w);
        }
        Self {
            words: out.freeze(),
            bit_offset: 0,
            len: self.len,
        }
    }

    pub fn take(&self, indices: &[u32]) -> Self {
        let mut words = MutableBuffer::with_capacity(indices.len().div_ceil(64));
        for chunk in indices.chunks(64) {
            let mut bits = 0u64;
            for (i, &idx) in chunk.iter().enumerate() {
                bits |= u64::from(self.is_set(idx as usize)) << i;
            }
            words.push(bits);
        }
        Self::from_raw_words(words.freeze(), indices.len())
    }

    pub fn iter_set_bits(&self) -> SetBitIter<'_> {
        let nw = self.num_words();
        let current_word = if nw > 0 { self.get_word(0) } else { 0 };
        SetBitIter {
            bitmap: self,
            word_idx: 0,
            num_words: nw,
            current_word,
        }
    }

    pub fn to_aligned_words(&self) -> AlignedBuffer<u64> {
        if self.bit_offset.is_multiple_of(64) && self.len > 0 {
            let word_start = self.bit_offset >> 6;
            let nw = self.num_words();
            let rem = self.len % 64;
            if rem == 0 {
                return self.words.slice(word_start, nw);
            }
        }
        let nw = self.num_words();
        let mut mb = MutableBuffer::with_capacity(nw);
        for i in 0..nw {
            mb.push(self.get_word(i));
        }
        mb.freeze()
    }

    pub fn from_raw_words(words: AlignedBuffer<u64>, len: usize) -> Self {
        Self {
            words,
            bit_offset: 0,
            len,
        }
    }
}

pub struct SetBitIter<'a> {
    bitmap: &'a Bitmap,
    word_idx: usize,
    num_words: usize,
    current_word: u64,
}

impl<'a> Iterator for SetBitIter<'a> {
    type Item = usize;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        while self.current_word == 0 {
            self.word_idx += 1;
            if self.word_idx >= self.num_words {
                return None;
            }
            self.current_word = self.bitmap.get_word(self.word_idx);
        }
        let tz = self.current_word.trailing_zeros() as usize;
        self.current_word &= self.current_word - 1;
        Some((self.word_idx << 6) + tz)
    }
}

pub struct MutableBitmap {
    words: MutableBuffer<u64>,
    len: usize,
}

impl MutableBitmap {
    pub fn allocated_bytes(&self) -> usize {
        self.words.capacity() * std::mem::size_of::<u64>()
    }

    pub fn new() -> Self {
        Self {
            words: MutableBuffer::new(),
            len: 0,
        }
    }

    pub fn with_capacity(num_bits: usize) -> Self {
        Self {
            words: MutableBuffer::with_capacity(num_bits.div_ceil(64)),
            len: 0,
        }
    }

    pub fn new_all_set(len: usize) -> Self {
        if len == 0 {
            return Self::new();
        }
        let nw = len.div_ceil(64);
        let mut words = MutableBuffer::filled(u64::MAX, nw);
        let rem = len % 64;
        if rem != 0 {
            words.as_mut_slice()[nw - 1] = (1u64 << rem) - 1;
        }
        Self { words, len }
    }

    pub fn new_all_unset(len: usize) -> Self {
        if len == 0 {
            return Self::new();
        }
        let nw = len.div_ceil(64);
        Self {
            words: MutableBuffer::zeroed(nw),
            len,
        }
    }

    #[inline]
    pub fn is_set(&self, row: usize) -> bool {
        assert!(row < self.len);
        self.words.as_slice()[row / 64] & (1u64 << (row % 64)) != 0
    }

    pub fn truncate(&mut self, len: usize) {
        if len >= self.len {
            return;
        }
        self.words.resize(len.div_ceil(64), 0);
        if !len.is_multiple_of(64) {
            self.words.as_mut_slice()[len / 64] &= (1u64 << (len % 64)) - 1;
        }
        self.len = len;
    }

    #[inline]
    pub fn push(&mut self, val: bool) {
        let bit_pos = self.len & 63;
        if bit_pos == 0 {
            self.words.push(0);
        }
        if val {
            let last = self.words.len() - 1;
            self.words.as_mut_slice()[last] |= 1u64 << bit_pos;
        }
        self.len += 1;
    }

    /// Append the lowest `count` bits (`1..=64`) of `bits` (upper bits must be zero).
    #[inline]
    pub fn append_bits(&mut self, bits: u64, count: usize) {
        debug_assert!(count <= 64);
        if count == 0 {
            return;
        }
        let bits = if count == 64 {
            bits
        } else {
            bits & ((1u64 << count) - 1)
        };
        let offset = self.len & 63;
        if offset == 0 {
            self.words.push(bits);
        } else {
            let last = self.words.len() - 1;
            self.words.as_mut_slice()[last] |= bits << offset;
            if count > 64 - offset {
                self.words.push(bits >> (64 - offset));
            }
        }
        self.len += count;
    }

    /// Append an arbitrary bitmap slice, or an all-valid range.
    pub fn append_range(&mut self, source: Option<&Bitmap>, len: usize) {
        debug_assert!(source.is_none_or(|b| b.len() == len));
        for i in 0..len.div_ceil(64) {
            let count = (len - i * 64).min(64);
            let bits = source.map_or_else(|| u64::MAX >> (64 - count), |b| b.get_word(i));
            self.append_bits(bits, count);
        }
    }

    #[inline]
    pub fn set(&mut self, idx: usize) {
        debug_assert!(idx < self.len);
        self.words.as_mut_slice()[idx >> 6] |= 1u64 << (idx & 63);
    }

    #[inline]
    pub fn unset(&mut self, idx: usize) {
        debug_assert!(idx < self.len);
        self.words.as_mut_slice()[idx >> 6] &= !(1u64 << (idx & 63));
    }

    #[inline]
    pub fn set_val(&mut self, idx: usize, val: bool) {
        if val {
            self.set(idx);
        } else {
            self.unset(idx);
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn freeze(self) -> Bitmap {
        Bitmap {
            words: self.words.freeze(),
            bit_offset: 0,
            len: self.len,
        }
    }
}

impl Default for MutableBitmap {
    fn default() -> Self {
        Self::new()
    }
}

/// Selectivity vector tracking active row positions without physical data compaction.
/// `bits == None` means all `len` rows are active (zero memory & branch overhead).
#[derive(Clone, Debug)]
pub struct SelectivityVector {
    len: usize,
    bits: Option<Bitmap>,
}

impl PartialEq for SelectivityVector {
    fn eq(&self, other: &Self) -> bool {
        if self.len != other.len {
            return false;
        }
        if self.len == 0 {
            return true;
        }
        match (&self.bits, &other.bits) {
            (None, None) => true,
            (Some(a), Some(b)) => a == b,
            (Some(b), None) | (None, Some(b)) => b.all_set(),
        }
    }
}

impl Eq for SelectivityVector {}

impl SelectivityVector {
    pub fn all(len: usize) -> Self {
        Self { len, bits: None }
    }

    pub fn empty(len: usize) -> Self {
        if len == 0 {
            Self { len: 0, bits: None }
        } else {
            Self {
                len,
                bits: Some(Bitmap::new_all_unset(len)),
            }
        }
    }

    pub fn from_bitmap(bitmap: Bitmap) -> Self {
        let len = bitmap.len();
        if bitmap.all_set() {
            Self { len, bits: None }
        } else {
            Self {
                len,
                bits: Some(bitmap),
            }
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn is_all_selected(&self) -> bool {
        self.bits.is_none()
    }

    pub fn is_empty_selection(&self) -> bool {
        match &self.bits {
            None => self.len == 0,
            Some(b) => !b.any_set(),
        }
    }

    pub fn active_count(&self) -> usize {
        match &self.bits {
            None => self.len,
            Some(b) => b.count_ones(),
        }
    }

    #[inline]
    pub fn is_selected(&self, row: usize) -> bool {
        debug_assert!(row < self.len);
        match &self.bits {
            None => true,
            Some(b) => b.is_set(row),
        }
    }

    pub fn bitmap(&self) -> Option<&Bitmap> {
        self.bits.as_ref()
    }

    pub fn as_bitmap(&self) -> Option<&Bitmap> {
        self.bits.as_ref()
    }

    pub fn into_bitmap(self) -> Bitmap {
        match self.bits {
            None => Bitmap::new_all_set(self.len),
            Some(b) => b,
        }
    }

    pub fn intersect(&self, other: &Self) -> Self {
        assert_eq!(self.len, other.len);
        match (&self.bits, &other.bits) {
            (None, None) => Self::all(self.len),
            (None, Some(_)) => other.clone(),
            (Some(_), None) => self.clone(),
            (Some(a), Some(b)) => Self::from_bitmap(a.bitwise_and(b)),
        }
    }

    /// Physical positions selected by `self` that have not been selected by `other`.
    pub fn difference(&self, other: &Self) -> Self {
        assert_eq!(self.len, other.len);
        match (&self.bits, &other.bits) {
            (_, None) => Self::empty(self.len),
            (None, Some(b)) => Self::from_bitmap(b.bitwise_not()),
            (Some(a), Some(b)) => Self::from_bitmap(a.combine_words(b, |a, b| a & !b)),
        }
    }

    pub fn union(&self, other: &Self) -> Self {
        assert_eq!(self.len, other.len);
        match (&self.bits, &other.bits) {
            (None, _) | (_, None) => Self::all(self.len),
            (Some(a), Some(b)) => Self::from_bitmap(a.bitwise_or(b)),
        }
    }

    pub fn slice(&self, offset: usize, len: usize) -> Self {
        assert!(offset.saturating_add(len) <= self.len);
        match &self.bits {
            None => Self::all(len),
            Some(b) => Self::from_bitmap(b.slice(offset, len)),
        }
    }

    pub fn to_indices(&self) -> Vec<u32> {
        match &self.bits {
            None => (0..self.len as u32).collect(),
            Some(b) => b.iter_set_bits().map(|i| i as u32).collect(),
        }
    }

    pub fn iter_selected(&self) -> SelectedIter<'_> {
        match &self.bits {
            None => SelectedIter::Range(0..self.len),
            Some(b) => SelectedIter::Bits(b.iter_set_bits()),
        }
    }
}

pub enum SelectedIter<'a> {
    Range(std::ops::Range<usize>),
    Bits(SetBitIter<'a>),
}

impl<'a> Iterator for SelectedIter<'a> {
    type Item = usize;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            SelectedIter::Range(r) => r.next(),
            SelectedIter::Bits(b) => b.next(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::buffer::AlignedBuffer;
    use crate::vector::DictionaryVector;
    use crate::vector::FlatVector;
    use crate::vector::Vector;

    #[test]
    fn mutable_bitmap_append_bits_matches_push_across_word_boundaries() {
        let mut expected = MutableBitmap::new();
        let mut actual = MutableBitmap::new();
        let chunks = [
            (0b10110u64, 5usize),
            (u64::MAX, 64),
            (0u64, 17),
            (0xAAAA_5555_1234_5678u64, 63),
            (0xFFFF_FFFF_FFFF_FFFFu64, 3),
            (0b1u64, 1),
            (0u64, 0),
        ];
        for (bits, count) in chunks {
            for b in 0..count {
                expected.push((bits >> b) & 1 != 0);
            }
            actual.append_bits(bits, count);
        }
        let exp = expected.freeze();
        let act = actual.freeze();
        assert_eq!(act.len(), exp.len());
        for i in 0..exp.len() {
            assert_eq!(act.is_set(i), exp.is_set(i), "bit mismatch at {i}");
        }
    }

    #[test]
    fn nullable_dictionary_try_to_flat_fast_and_oob_null_fallback_agree() {
        let values = Arc::new(Vector::Flat(FlatVector::Int32 {
            values: AlignedBuffer::from_slice(&[10, 20, 30]),
            nulls: None,
        }));
        let nulls = Bitmap::from_bools(&[true, false, true, false]);
        // Fast path: null slots hold in-bounds index 0
        let fast = Vector::Dictionary(DictionaryVector {
            values: values.clone(),
            indices: AlignedBuffer::from_slice(&[2, 0, 1, 0]),
            nulls: Some(nulls.clone()),
        })
        .try_to_flat()
        .unwrap();
        // Fallback path: null slots hold out-of-bounds sentinel u32::MAX
        let fallback = Vector::Dictionary(DictionaryVector {
            values,
            indices: AlignedBuffer::from_slice(&[2, u32::MAX, 1, 999]),
            nulls: Some(nulls),
        })
        .try_to_flat()
        .unwrap();
        let fast_v = Vector::Flat(fast);
        let fallback_v = Vector::Flat(fallback);
        assert_eq!(fast_v.len(), 4);
        for i in 0..4 {
            assert_eq!(fast_v.get_scalar(i), fallback_v.get_scalar(i));
        }
    }
}
