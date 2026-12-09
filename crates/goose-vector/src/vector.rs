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

pub mod flat;
pub mod string_view;

use std::sync::Arc;

pub(crate) use flat::take_aligned;
pub use flat::FlatVector;
use goose_ir::hash::TableMap;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantBuilder;
use goose_ir::VariantRef;
use string_view::checked_vector_u32;
pub use string_view::BinaryView;
pub use string_view::BinaryViewBuilder;
pub use string_view::StringBuffer;
pub use string_view::StringView;
pub use string_view::StringViewBuilder;

use crate::bitmap::Bitmap;
use crate::bitmap::MutableBitmap;
use crate::buffer::AlignedBuffer;
use crate::buffer::MutableBuffer;
use crate::VectorError;

/// 8-byte `(offset, len)` pointer into a flat `Variant` binary arena.
#[repr(C)]
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct VariantSlice {
    pub offset: u32,
    pub len: u32,
}

impl VariantSlice {
    #[inline]
    pub fn as_bytes<'a>(&self, arena: &'a [u8]) -> &'a [u8] {
        let start = self.offset as usize;
        let end = start + self.len as usize;
        &arena[start..end]
    }

    #[inline]
    pub fn as_variant<'a>(&self, arena: &'a [u8]) -> VariantRef<'a> {
        VariantRef::from_bytes(self.as_bytes(arena))
            .expect("VariantSlice bytes must be valid Variant binary")
    }
}

/// Columnar arena builder for `FlatVector::Variant`.
pub struct VariantVectorBuilder {
    slices: MutableBuffer<VariantSlice>,
    arena: Vec<u8>,
    nulls: MutableBitmap,
    has_nulls: bool,
}

impl VariantVectorBuilder {
    pub fn allocated_bytes(&self) -> usize {
        self.slices.capacity() * std::mem::size_of::<VariantSlice>()
            + self.nulls.allocated_bytes()
            + self.arena.capacity()
    }

    pub fn with_capacity(num_items: usize) -> Self {
        Self::with_capacity_and_bytes(num_items, num_items.saturating_mul(16))
    }

    pub fn with_capacity_and_bytes(num_items: usize, arena_bytes: usize) -> Self {
        Self {
            slices: MutableBuffer::with_capacity(num_items),
            arena: Vec::with_capacity(arena_bytes),
            nulls: MutableBitmap::with_capacity(num_items),
            has_nulls: false,
        }
    }

    pub fn append_variant_bytes(&mut self, bytes: &[u8]) {
        self.try_append_variant_bytes(bytes)
            .expect("validated Variant arena")
    }

    pub fn try_append_variant_bytes(&mut self, bytes: &[u8]) -> exn::Result<(), VectorError> {
        let offset = checked_vector_u32(self.arena.len(), "Variant arena")?;
        let len = checked_vector_u32(bytes.len(), "Variant payload")?;
        offset
            .checked_add(len)
            .ok_or_else(|| VectorError::overflow("Variant arena exceeds 32-bit size limit"))?;
        self.arena
            .try_reserve(bytes.len())
            .map_err(|_| VectorError::overflow("Could not reserve Variant arena"))?;
        self.arena.extend_from_slice(bytes);
        self.slices.push(VariantSlice { offset, len });
        self.nulls.push(true);
        Ok(())
    }

    pub fn append_variant(&mut self, value: VariantRef<'_>) {
        self.try_append_variant(value)
            .expect("validated Variant arena")
    }

    pub fn try_append_variant(&mut self, value: VariantRef<'_>) -> exn::Result<(), VectorError> {
        let mut builder = VariantBuilder::new();
        builder.add_value(value).map_err(VectorError::from)?;
        self.try_append_builder(&mut builder)
    }

    pub fn append_value(&mut self, value: &goose_ir::VariantValue) {
        self.append_variant_bytes(value.as_bytes())
    }

    pub fn append_builder(&mut self, builder: &mut VariantBuilder) {
        self.try_append_builder(builder)
            .expect("validated Variant arena")
    }

    /// Finalizes a reusable builder directly into the vector arena.
    pub fn try_append_builder(
        &mut self,
        builder: &mut VariantBuilder,
    ) -> exn::Result<(), VectorError> {
        let offset = checked_vector_u32(self.arena.len(), "Variant arena")?;
        let initial = self.arena.len();
        let result = builder
            .finish_append_to(&mut self.arena)
            .map_err(|error| exn::Exn::new(VectorError::from(error)))
            .and_then(|written| {
                let len = checked_vector_u32(written, "Variant payload")?;
                offset.checked_add(len).ok_or_else(|| {
                    VectorError::overflow("Variant arena exceeds 32-bit size limit")
                })?;
                Ok(len)
            });
        let len = match result {
            Ok(len) => len,
            Err(error) => {
                self.arena.truncate(initial);
                return Err(error);
            }
        };
        self.slices.push(VariantSlice { offset, len });
        self.nulls.push(true);
        Ok(())
    }

    #[inline]
    pub fn append_null(&mut self) {
        self.has_nulls = true;
        self.slices.push(VariantSlice::default());
        self.nulls.push(false);
    }

    pub fn truncate(&mut self, len: usize) {
        if len >= self.slices.len() {
            return;
        }
        // Empty slices represent SQL NULL and carry no arena offset.
        if let Some(first) = self.slices.as_slice()[len..].iter().find(|s| s.len != 0) {
            self.arena.truncate(first.offset as usize);
        }
        self.slices.resize(len, VariantSlice::default());
        self.nulls.truncate(len);
    }

    pub fn finish(self) -> FlatVector {
        let nulls = if self.has_nulls {
            Some(self.nulls.freeze())
        } else {
            None
        };
        FlatVector::Variant {
            slices: self.slices.freeze(),
            arena: AlignedBuffer::from_slice(&self.arena),
            nulls,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ConstantVector {
    pub value: ScalarValue,
    pub len: usize,
}

impl ConstantVector {
    /// Returns true when both constants have the exact same logical type and bit-identical value
    /// (preserving `-0.0` vs `+0.0` and distinct `NaN` payloads on floating-point values).
    #[inline]
    pub fn same_value(&self, other: &Self) -> bool {
        match (&self.value, &other.value) {
            (ScalarValue::Float32(a), ScalarValue::Float32(b)) => a.to_bits() == b.to_bits(),
            (ScalarValue::Float64(a), ScalarValue::Float64(b)) => a.to_bits() == b.to_bits(),
            (ScalarValue::Decimal128(a, pa, sa), ScalarValue::Decimal128(b, pb, sb)) => {
                a == b && pa == pb && sa == sb
            }
            _ => self.value == other.value,
        }
    }
}

#[derive(Clone, Debug)]
pub struct DictionaryVector {
    pub indices: AlignedBuffer<u32>,
    pub values: Arc<Vector>,
    pub nulls: Option<Bitmap>,
}

impl DictionaryVector {
    /// Return the valid output lanes and the codes referenced by those lanes.
    pub fn active_codes(&self, active: Option<&Bitmap>) -> (Option<Bitmap>, Bitmap) {
        let valid = crate::kernels::combine_nulls(self.nulls.as_ref(), active);
        let mut used = MutableBitmap::new_all_unset(self.values.len());
        for (row, &code) in self.indices.as_slice().iter().enumerate() {
            if valid.as_ref().is_none_or(|mask| mask.is_set(row)) {
                used.set(code as usize);
            }
        }
        (valid, used.freeze())
    }
}

/// Column vector with flat, constant, or dictionary encoding.
#[derive(Clone, Debug)]
pub enum Vector {
    Flat(FlatVector),
    Constant(ConstantVector),
    Dictionary(DictionaryVector),
}

impl Vector {
    /// Resolve dictionary indices and validity without materializing the column.
    /// A non-null row points into the underlying flat or constant vector.
    pub fn decoded_row(&self, mut row: usize) -> Option<(&Vector, usize)> {
        let mut source = self;
        while let Vector::Dictionary(dict) = source {
            if dict.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
                return None;
            }
            row = dict.indices[row] as usize;
            source = &dict.values;
        }
        (!source.is_null(row)).then_some((source, row))
    }

    /// Borrows a Variant value, returning `None` for SQL NULL or a non-Variant vector.
    pub fn variant_at(&self, row: usize) -> Option<VariantRef<'_>> {
        match self.decoded_row(row)? {
            (Vector::Constant(c), _) => match &c.value {
                ScalarValue::Variant(v) => Some(v.as_ref()),
                _ => None,
            },
            (Vector::Flat(FlatVector::Variant { slices, arena, .. }), i) => {
                Some(slices[i].as_variant(arena.as_slice()))
            }
            _ => None,
        }
    }

    /// Visits the backing allocations retained by this vector.
    pub fn visit_allocations(&self, visit: &mut impl FnMut(usize, usize)) {
        self.visit_backing::<false>(visit);
    }

    pub(crate) fn visit_backing<const EXCLUSIVE: bool>(
        &self,
        visit: &mut impl FnMut(usize, usize),
    ) {
        visit(
            std::ptr::from_ref(self) as usize,
            std::mem::size_of::<Vector>(),
        );
        match self {
            Vector::Constant(c) => match &c.value {
                ScalarValue::Utf8(s) => {
                    if s.capacity() > 0 {
                        visit(s.as_ptr() as usize, s.capacity());
                    }
                }
                ScalarValue::Binary(b) => {
                    if b.capacity() > 0 {
                        visit(b.as_ptr() as usize, b.capacity());
                    }
                }
                ScalarValue::Variant(v) if !EXCLUSIVE => {
                    let b = v.as_bytes();
                    if !b.is_empty() {
                        visit(b.as_ptr() as usize, b.len());
                    }
                }
                _ => {}
            },
            Vector::Dictionary(d) => {
                d.indices.visit_backing::<EXCLUSIVE>(visit);
                if let Some(n) = &d.nulls {
                    n.visit_backing::<EXCLUSIVE>(visit);
                }
                if !EXCLUSIVE || Arc::strong_count(&d.values) == 1 {
                    d.values.visit_backing::<EXCLUSIVE>(visit);
                }
            }
            Vector::Flat(f) => f.visit_backing::<EXCLUSIVE>(visit),
        }
    }

    /// Size of all logical values after decoding, excluding unused backing storage.
    pub fn decoded_bytes(&self) -> usize {
        self.decoded_bytes_for(0..self.len(), None, self.len())
    }

    pub fn decoded_bytes_for(
        &self,
        range: std::ops::Range<usize>,
        selection: Option<&crate::bitmap::SelectivityVector>,
        rows: usize,
    ) -> usize {
        let validity = if self.may_have_nulls() {
            rows.div_ceil(8)
        } else {
            0
        };
        let dt = self.data_type();
        let data = match dt {
            goose_ir::DataType::Boolean => rows.div_ceil(8),
            goose_ir::DataType::Null => 0,
            goose_ir::DataType::Utf8 | goose_ir::DataType::Binary | goose_ir::DataType::Variant => {
                let descriptor = if dt != goose_ir::DataType::Variant {
                    16
                } else {
                    8
                };
                rows * descriptor + self.payload_bytes_for(range, selection, rows)
            }
            _ => rows * dt.nominal_byte_width(),
        };
        data + validity
    }

    // An out-of-line value must fit in a single payload buffer. Views, indices
    // and validity bitmaps do not contribute to the length of a value.
    fn may_have_payload_over(&self, limit: usize) -> bool {
        match self {
            Self::Flat(FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. }) => {
                buffers.iter().any(|buf| buf.as_slice().len() > limit)
            }
            Self::Flat(FlatVector::Variant { arena, .. }) => arena.len() > limit,
            Self::Dictionary(d) => d.values.may_have_payload_over(limit),
            Self::Constant(_) => self.out_of_line_bytes(0) > limit,
            _ => false,
        }
    }

    pub(crate) fn payload_bytes_for(
        &self,
        range: std::ops::Range<usize>,
        selection: Option<&crate::SelectivityVector>,
        rows: usize,
    ) -> usize {
        if matches!(self, Self::Constant(_)) {
            return self.out_of_line_bytes(0).saturating_mul(rows);
        }
        if !self.may_have_payload_over(0) {
            return 0;
        }
        let eff_selection = selection.filter(|sel| !sel.is_all_selected());
        if eff_selection.is_none() {
            match self {
                Self::Flat(FlatVector::Utf8 {
                    views, nulls: None, ..
                }) => {
                    return views.as_slice()[range].iter().fold(0usize, |acc, v| {
                        let n = if v.is_inline() { 0 } else { v.len as usize };
                        acc.saturating_add(n)
                    });
                }
                Self::Flat(FlatVector::Utf8 {
                    views,
                    nulls: Some(bm),
                    ..
                }) => {
                    let slice = &views.as_slice()[range.clone()];
                    let valid = bm.slice(range.start, range.len());
                    let mut total = 0usize;
                    for w in 0..valid.num_words() {
                        let mut bits = valid.get_word(w);
                        if bits == 0 {
                            continue;
                        }
                        let base = w * 64;
                        if bits == u64::MAX {
                            for v in &slice[base..base + 64] {
                                let n = if v.is_inline() { 0 } else { v.len as usize };
                                total = total.saturating_add(n);
                            }
                        } else {
                            while bits != 0 {
                                let tz = bits.trailing_zeros() as usize;
                                bits &= bits - 1;
                                let v = &slice[base + tz];
                                let n = if v.is_inline() { 0 } else { v.len as usize };
                                total = total.saturating_add(n);
                            }
                        }
                    }
                    return total;
                }
                Self::Flat(FlatVector::Binary {
                    views, nulls: None, ..
                }) => {
                    return views.as_slice()[range].iter().fold(0usize, |acc, v| {
                        let n = if v.0.is_inline() { 0 } else { v.0.len as usize };
                        acc.saturating_add(n)
                    });
                }
                Self::Flat(FlatVector::Variant {
                    slices,
                    nulls: None,
                    ..
                }) => {
                    return slices.as_slice()[range]
                        .iter()
                        .fold(0usize, |acc, s| acc.saturating_add(s.len as usize));
                }
                Self::Dictionary(d) if d.nulls.is_none() => {
                    if let Self::Flat(FlatVector::Utf8 {
                        views, nulls: None, ..
                    }) = d.values.as_ref()
                    {
                        let vs = views.as_slice();
                        return d.indices.as_slice()[range]
                            .iter()
                            .fold(0usize, |acc, &idx| {
                                let v = &vs[idx as usize];
                                let n = if v.is_inline() { 0 } else { v.len as usize };
                                acc.saturating_add(n)
                            });
                    }
                }
                _ => {}
            }
        } else if let Some(sel) = eff_selection {
            if range.len() == self.len() {
                match self {
                    Self::Flat(FlatVector::Utf8 {
                        views, nulls: None, ..
                    }) => {
                        let vs = views.as_slice();
                        let mut total = 0usize;
                        for row in sel.iter_selected() {
                            let v = &vs[row];
                            let n = if v.is_inline() { 0 } else { v.len as usize };
                            total = total.saturating_add(n);
                        }
                        return total;
                    }
                    Self::Dictionary(d) if d.nulls.is_none() => {
                        if let Self::Flat(FlatVector::Utf8 {
                            views, nulls: None, ..
                        }) = d.values.as_ref()
                        {
                            let vs = views.as_slice();
                            let idx_slice = d.indices.as_slice();
                            let mut total = 0usize;
                            for row in sel.iter_selected() {
                                let v = &vs[idx_slice[row] as usize];
                                let n = if v.is_inline() { 0 } else { v.len as usize };
                                total = total.saturating_add(n);
                            }
                            return total;
                        }
                    }
                    _ => {}
                }
            }
        }
        let add = |bytes: usize, row| bytes.saturating_add(self.out_of_line_bytes(row));
        match eff_selection {
            Some(sel) if range.len() == self.len() => sel.iter_selected().fold(0, add),
            Some(sel) => sel
                .iter_selected()
                .filter(|i| range.contains(i))
                .fold(0, add),
            None => range.fold(0, add),
        }
    }

    /// Finds an active variable-width value that individually exceeds a byte limit.
    /// A view cannot span allocations, so a small backing store needs no row scan.
    pub fn oversized_payload(
        &self,
        limit: usize,
        active: Option<&crate::SelectivityVector>,
    ) -> exn::Result<Option<usize>, VectorError> {
        if active.is_some_and(|rows| rows.len() != self.len()) {
            exn::bail!(VectorError::internal("Selection and value lengths differ"));
        }
        if !self.may_have_payload_over(limit) {
            return Ok(None);
        }
        let all = crate::SelectivityVector::all(self.len());
        Ok(active
            .unwrap_or(&all)
            .iter_selected()
            .map(|r| self.out_of_line_bytes(r))
            .find(|&n| n > limit))
    }

    pub(crate) fn out_of_line_bytes(&self, i: usize) -> usize {
        if self.is_null(i) {
            return 0;
        }
        match self {
            Vector::Flat(FlatVector::Utf8 { views, .. }) => {
                let view = &views[i];
                if view.is_inline() {
                    0
                } else {
                    view.len as usize
                }
            }
            Vector::Flat(FlatVector::Binary { views, .. }) => {
                let view = &views[i].0;
                if view.is_inline() {
                    0
                } else {
                    view.len as usize
                }
            }
            Vector::Flat(FlatVector::Variant { slices, .. }) => slices[i].len as usize,
            Vector::Dictionary(d) => d.values.out_of_line_bytes(d.indices[i] as usize),
            Vector::Constant(c) => match &c.value {
                ScalarValue::Utf8(s) if s.len() > crate::vector::StringView::INLINE_MAX => s.len(),
                ScalarValue::Binary(b) if b.len() > crate::vector::StringView::INLINE_MAX => {
                    b.len()
                }
                ScalarValue::Variant(v) => v.as_bytes().len(),
                _ => 0,
            },
            _ => 0,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Vector::Flat(f) => f.len(),
            Vector::Constant(c) => c.len,
            Vector::Dictionary(d) => d.indices.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn data_type(&self) -> DataType {
        match self {
            Vector::Flat(f) => f.data_type(),
            Vector::Constant(c) => c.value.data_type(),
            Vector::Dictionary(d) => d.values.data_type(),
        }
    }

    #[inline]
    pub fn is_null(&self, row: usize) -> bool {
        match self {
            Vector::Flat(f) => f.is_null(row),
            Vector::Constant(c) => c.value.is_null(),
            Vector::Dictionary(d) => {
                if let Some(n) = &d.nulls {
                    if !n.is_set(row) {
                        return true;
                    }
                }
                d.values.is_null(d.indices[row] as usize)
            }
        }
    }

    pub fn may_have_nulls(&self) -> bool {
        match self {
            Vector::Flat(f) => f.nulls().is_some(),
            Vector::Constant(c) => c.value.is_null(),
            Vector::Dictionary(d) => d.nulls.is_some() || d.values.may_have_nulls(),
        }
    }

    pub fn null_bitmap(&self) -> Option<Bitmap> {
        match self {
            Vector::Flat(f) => f.nulls().cloned(),
            Vector::Constant(c) => {
                if c.value.is_null() {
                    Some(Bitmap::new_all_unset(c.len))
                } else {
                    None
                }
            }
            Vector::Dictionary(_) => {
                let mut mb = MutableBitmap::with_capacity(self.len());
                let mut has_null = false;
                for i in 0..self.len() {
                    let is_null = self.is_null(i);
                    has_null |= is_null;
                    mb.push(!is_null);
                }
                if has_null {
                    Some(mb.freeze())
                } else {
                    None
                }
            }
        }
    }

    pub fn get_scalar(&self, row: usize) -> ScalarValue {
        match self {
            Vector::Flat(f) => f.get_scalar(row),
            Vector::Constant(c) => c.value.clone(),
            Vector::Dictionary(d) => {
                if let Some(n) = &d.nulls {
                    if !n.is_set(row) {
                        return ScalarValue::Null(self.data_type());
                    }
                }
                d.values.get_scalar(d.indices[row] as usize)
            }
        }
    }

    pub fn slice(&self, offset: usize, len: usize) -> Self {
        match self {
            Vector::Flat(f) => Vector::Flat(f.slice(offset, len)),
            Vector::Constant(c) => {
                assert!(offset.saturating_add(len) <= c.len);
                Vector::Constant(ConstantVector {
                    value: c.value.clone(),
                    len,
                })
            }
            Vector::Dictionary(d) => Vector::Dictionary(DictionaryVector {
                indices: d.indices.slice(offset, len),
                values: Arc::clone(&d.values),
                nulls: d.nulls.as_ref().map(|n| n.slice(offset, len)),
            }),
        }
    }

    pub fn take(&self, indices: &[u32]) -> Self {
        self.take_impl(indices, true)
    }

    /// Gather rows without repacking UTF-8 string slabs or Variant arenas (for streaming batches).
    pub fn take_shared(&self, indices: &[u32]) -> Self {
        self.take_impl(indices, false)
    }

    fn take_impl(&self, indices: &[u32], repack: bool) -> Self {
        match self {
            Vector::Flat(f) => Vector::Flat(f.take_impl(indices, repack)),
            Vector::Constant(c) => {
                assert!(
                    indices.iter().all(|&i| (i as usize) < c.len),
                    "Constant gather index out of bounds"
                );
                Vector::Constant(ConstantVector {
                    value: c.value.clone(),
                    len: indices.len(),
                })
            }
            Vector::Dictionary(d) => {
                // Preserve dictionary encoding by composing indices instead of eagerly flattening.
                let composed_indices = take_aligned(&d.indices, indices);
                let composed_nulls = d.nulls.as_ref().map(|n| n.take(indices));
                Vector::Dictionary(DictionaryVector {
                    indices: composed_indices,
                    values: Arc::clone(&d.values),
                    nulls: composed_nulls,
                })
            }
        }
    }

    /// Repacks sparse UTF-8 string slabs or Variant arenas when present, returning `None` when
    /// already compact.
    pub fn repack_sparse_slabs_opt(&self) -> Option<Self> {
        match self {
            Vector::Flat(
                f @ (FlatVector::Utf8 { .. }
                | FlatVector::Binary { .. }
                | FlatVector::Variant { .. }),
            ) => f.repack_sparse_slabs_opt().map(Vector::Flat),
            Vector::Dictionary(d) => {
                // Repacking a shared dictionary values slab cannot free the original slab
                // (other batches still hold an Arc to it) and would re-scan the entire
                // dictionary per batch while breaking Arc sharing.
                if Arc::strong_count(&d.values) > 1 {
                    return None;
                }
                d.values.repack_sparse_slabs_opt().map(|values| {
                    Vector::Dictionary(DictionaryVector {
                        indices: d.indices.clone(),
                        values: Arc::new(values),
                        nulls: d.nulls.clone(),
                    })
                })
            }
            _ => None,
        }
    }

    /// Repacks sparse out-of-line UTF-8 slabs when present.
    pub fn repack_sparse_slabs(&self) -> Self {
        self.repack_sparse_slabs_opt()
            .unwrap_or_else(|| self.clone())
    }

    pub fn to_flat(&self) -> FlatVector {
        self.try_to_flat().expect("validated vector payload")
    }

    pub fn try_to_flat(&self) -> exn::Result<FlatVector, VectorError> {
        self.try_to_flat_impl(true)
    }

    /// Flattens the vector while sharing underlying variable-width string/variant buffers
    /// instead of repacking them (useful when the flattened vector is immediately serialized).
    pub fn try_to_flat_shared(&self) -> exn::Result<FlatVector, VectorError> {
        self.try_to_flat_impl(false)
    }

    fn try_to_flat_impl(&self, repack: bool) -> exn::Result<FlatVector, VectorError> {
        let flat = match self {
            Vector::Flat(f) => f.clone(),
            Vector::Constant(c) => {
                let len = c.len;
                let dt = c.value.data_type();
                if c.value.is_null() {
                    let nulls = Some(Bitmap::new_all_unset(len));
                    return Ok(macroweave::splice!(
                        (Kind, Zero) in [
                            (Int32, 0i32),
                            (Int8, 0i8),
                            (Int16, 0i16),
                            (UInt8, 0u8),
                            (UInt16, 0u16),
                            (UInt32, 0u32),
                            (UInt64, 0u64),
                            (Int64, 0i64),
                            (Float32, 0.0f32),
                            (Float64, 0.0f64),
                            (Date32, 0i32),
                            (TimestampMicros, 0i64),
                        ] {
                            match dt {
                                DataType::Boolean => FlatVector::Boolean {
                                    values: Bitmap::new_all_unset(len),
                                    nulls,
                                    len,
                                },
                                #(
                                    DataType::Kind => FlatVector::Kind {
                                        values: AlignedBuffer::new_filled(Zero, len),
                                        nulls,
                                    },
                                )*
                                DataType::Decimal(precision, scale) => FlatVector::Decimal128 {
                                    values: AlignedBuffer::new_filled(0, len),
                                    precision,
                                    scale,
                                    nulls,
                                },
                                DataType::Utf8 | DataType::Null => FlatVector::Utf8 {
                                    views: AlignedBuffer::new_filled(StringView::default(), len),
                                    buffers: Arc::new(Vec::new()),
                                    nulls,
                                },
                                DataType::Binary => FlatVector::Binary {
                                    views: AlignedBuffer::new_filled(BinaryView::default(), len),
                                    buffers: Arc::new(Vec::new()),
                                    nulls,
                                },
                                DataType::Variant => FlatVector::Variant {
                                    slices: AlignedBuffer::new_filled(VariantSlice::default(), len),
                                    arena: AlignedBuffer::empty(),
                                    nulls,
                                },
                            }
                        }
                    ));
                }
                macroweave::splice!(
                    Var in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64, Date32, TimestampMicros] {
                        match &c.value {
                            ScalarValue::Boolean(v) => FlatVector::Boolean {
                                values: if *v {
                                    Bitmap::new_all_set(len)
                                } else {
                                    Bitmap::new_all_unset(len)
                                },
                                nulls: None,
                                len,
                            },
                            #(
                                ScalarValue::Var(v) => FlatVector::Var {
                                    values: AlignedBuffer::new_filled(*v, len),
                                    nulls: None,
                                },
                            )*
                            ScalarValue::Decimal128(v, p, s) => FlatVector::Decimal128 {
                                values: AlignedBuffer::new_filled(*v, len),
                                precision: *p,
                                scale: *s,
                                nulls: None,
                            },
                            ScalarValue::Utf8(s) => {
                                let bytes = s.as_bytes();
                                let (view, buffers) = if bytes.len() <= StringView::INLINE_MAX {
                                    (StringView::new_inline(bytes), Vec::new())
                                } else {
                                    (
                                        StringView::try_new_out_of_line(bytes, 0, 0)?,
                                        vec![StringBuffer::from(bytes.to_vec())],
                                    )
                                };
                                FlatVector::Utf8 {
                                    views: AlignedBuffer::new_filled(view, len),
                                    buffers: Arc::new(buffers),
                                    nulls: None,
                                }
                            }
                            ScalarValue::Binary(bytes) => {
                                let (view, buffers) = if bytes.len() <= StringView::INLINE_MAX {
                                    (StringView::new_inline(bytes), Vec::new())
                                } else {
                                    (
                                        StringView::try_new_out_of_line(bytes, 0, 0)?,
                                        vec![StringBuffer::from(bytes.to_vec())],
                                    )
                                };
                                FlatVector::Binary {
                                    views: AlignedBuffer::new_filled(BinaryView(view), len),
                                    buffers: Arc::new(buffers),
                                    nulls: None,
                                }
                            }
                            ScalarValue::Variant(v) => {
                                let bytes = v.as_bytes();
                                let slice = VariantSlice {
                                    offset: 0,
                                    len: checked_vector_u32(bytes.len(), "Variant payload")?,
                                };
                                FlatVector::Variant {
                                    slices: AlignedBuffer::new_filled(slice, len),
                                    arena: AlignedBuffer::from_slice(bytes),
                                    nulls: None,
                                }
                            }
                            ScalarValue::Null(_) => unreachable!(),
                        }
                    }
                )
            }
            Vector::Dictionary(d) => {
                // Compose indices before materializing. A small selection from a
                // nested dictionary need only flatten the values it references.
                let len = d.indices.len();
                if let Some(dict_nulls) = &d.nulls {
                    if d.values.is_empty() {
                        if dict_nulls.count_ones() != 0 {
                            exn::bail!(VectorError::data_corruption(
                                "Dictionary has non-null rows with empty values"
                            ));
                        }
                        return Vector::new_null(d.values.data_type(), len).try_to_flat();
                    }
                    let values_len = d.values.len();
                    let raw_indices = d.indices.as_slice();
                    let mut taken = if raw_indices.iter().all(|&idx| (idx as usize) < values_len) {
                        d.values
                            .take_impl(raw_indices, repack)
                            .try_to_flat_impl(repack)?
                    } else {
                        let mut safe_indices = Vec::with_capacity(len);
                        for (i, &idx) in raw_indices.iter().enumerate() {
                            if dict_nulls.is_set(i) {
                                safe_indices.push(idx);
                            } else {
                                safe_indices.push(0);
                            }
                        }
                        d.values
                            .take_impl(&safe_indices, repack)
                            .try_to_flat_impl(repack)?
                    };
                    let merged_nulls = Some(match taken.nulls() {
                        Some(inner_n) => inner_n.bitwise_and(dict_nulls),
                        None => dict_nulls.clone(),
                    });
                    taken = taken.with_validity(merged_nulls);
                    taken
                } else {
                    d.values
                        .take_impl(d.indices.as_slice(), repack)
                        .try_to_flat_impl(repack)?
                }
            }
        };
        Ok(flat)
    }

    /// Returns a vector with the same physical row positions and logical type.
    /// A row is valid only when selected and already valid. Flat payloads and
    /// dictionary owners/codes are shared; masking a broadcast stores its value once.
    pub fn with_active_rows(self, active: Option<&Bitmap>) -> exn::Result<Self, VectorError> {
        let Some(mask) = active else { return Ok(self) };
        let len = self.len();
        if mask.len() != len {
            exn::bail!(VectorError::internal(format!(
                "Active mask has {} rows for a vector of length {len}",
                mask.len()
            )));
        }
        if mask.all_set() {
            return Ok(self);
        }
        if !mask.any_set() {
            return Ok(Self::new_null(self.data_type(), len));
        }
        Ok(match self {
            Self::Flat(flat) => {
                let valid = crate::kernels::combine_nulls(flat.nulls(), Some(mask));
                Self::Flat(flat.with_validity(valid))
            }
            Self::Dictionary(mut dict) => {
                dict.nulls = crate::kernels::combine_nulls(dict.nulls.as_ref(), Some(mask));
                Self::Dictionary(dict)
            }
            Self::Constant(c) if c.value.is_null() => Self::Constant(c),
            Self::Constant(c) => Self::Dictionary(DictionaryVector {
                values: Arc::new(Self::new_constant(c.value, 1)),
                indices: AlignedBuffer::new_filled(0, len),
                nulls: Some(mask.clone()),
            }),
        })
    }

    pub fn new_constant(value: ScalarValue, len: usize) -> Self {
        Vector::Constant(ConstantVector { value, len })
    }

    pub fn new_null(data_type: DataType, len: usize) -> Self {
        Vector::Constant(ConstantVector {
            value: ScalarValue::Null(data_type),
            len,
        })
    }

    pub fn from_scalars(
        data_type: &DataType,
        scalars: &[ScalarValue],
    ) -> exn::Result<Self, VectorError> {
        // A materialized input already knows its payload length. Reserving these slabs
        // exactly avoids charging unused capacity to a subsequent bounded operator.
        let bytes = match data_type {
            DataType::Utf8 => scalars
                .iter()
                .filter_map(|s| match s {
                    ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => Some(s.len()),
                    _ => None,
                })
                .sum(),
            DataType::Binary => scalars
                .iter()
                .filter_map(|s| match s {
                    ScalarValue::Binary(s) if s.len() > StringView::INLINE_MAX => Some(s.len()),
                    _ => None,
                })
                .sum(),
            _ => 0,
        };
        let mut builder = crate::ColumnBuilder::with_byte_capacity(
            data_type,
            scalars.len(),
            bytes.min(1024 * 1024),
        );
        for scalar in scalars {
            builder.append_scalar(scalar)?;
        }
        Ok(builder.finish())
    }

    /// Concat multiple vectors of the same DataType, preserving an identical `Vector::Constant`
    /// or a shared `Vector::Dictionary` when every non-empty input qualifies.
    pub fn concat(data_type: &DataType, vectors: &[&Vector]) -> exn::Result<Vector, VectorError> {
        let total_len: usize = vectors.iter().map(|v| v.len()).sum();
        if total_len == 0 {
            return Ok(Vector::new_null(data_type.clone(), 0));
        }
        // Fast path: when all non-empty inputs are Constant vectors with the exact same
        // type and bit-identical scalar value, return a single Constant vector without allocating.
        let mut shared_const: Option<&ConstantVector> = None;
        let mut all_same_const = true;
        for v in vectors {
            if v.is_empty() {
                if v.data_type() != *data_type {
                    all_same_const = false;
                    break;
                }
                continue;
            }
            match *v {
                Vector::Constant(c) if v.data_type() == *data_type => match shared_const {
                    None => shared_const = Some(c),
                    Some(first) if first.same_value(c) => {}
                    Some(_) => {
                        all_same_const = false;
                        break;
                    }
                },
                _ => {
                    all_same_const = false;
                    break;
                }
            }
        }
        if all_same_const {
            if let Some(first) = shared_const {
                return Ok(Vector::new_constant(first.value.clone(), total_len));
            }
        }
        // Fast path: when all non-empty inputs are Dictionary vectors sharing the exact same
        // `Arc<Vector>` values allocation (and matching `data_type`), concatenate only indices
        // and outer nulls instead of flattening strings/values.
        let mut shared_dict_values: Option<&Arc<Vector>> = None;
        let mut all_shared_dict = true;
        for v in vectors {
            if v.is_empty() {
                if v.data_type() != *data_type {
                    all_shared_dict = false;
                    break;
                }
                continue;
            }
            match *v {
                Vector::Dictionary(d) if d.values.data_type() == *data_type => {
                    match shared_dict_values {
                        None => shared_dict_values = Some(&d.values),
                        Some(first) if Arc::ptr_eq(first, &d.values) => {}
                        Some(_) => {
                            all_shared_dict = false;
                            break;
                        }
                    }
                }
                _ => {
                    all_shared_dict = false;
                    break;
                }
            }
        }
        if all_shared_dict {
            if let Some(shared_values) = shared_dict_values {
                let dict_len = shared_values.len();
                let mut out_indices = MutableBuffer::<u32>::with_capacity(total_len);
                let any_outer_null = vectors.iter().any(|v| {
                    matches!(
                        v,
                        Vector::Dictionary(d) if !d.indices.is_empty() && d.nulls.is_some()
                    )
                });
                let mut out_nulls = any_outer_null.then(|| MutableBitmap::with_capacity(total_len));
                for v in vectors {
                    if v.is_empty() {
                        continue;
                    }
                    let Vector::Dictionary(d) = *v else {
                        unreachable!("checked shared dictionary fast path");
                    };
                    let indices = d.indices.as_slice();
                    let outer_nulls = d.nulls.as_ref();
                    for (row, &idx) in indices.iter().enumerate() {
                        if (idx as usize) >= dict_len && outer_nulls.is_none_or(|bm| bm.is_set(row))
                        {
                            exn::bail!(VectorError::data_corruption(
                                "Dictionary index out of bounds during concat"
                            ));
                        }
                    }
                    out_indices.extend_from_slice(indices);
                    if let Some(nmb) = &mut out_nulls {
                        nmb.append_range(outer_nulls, indices.len());
                    }
                }
                return Ok(Vector::Dictionary(DictionaryVector {
                    indices: out_indices.freeze(),
                    values: Arc::clone(shared_values),
                    nulls: out_nulls.map(|b| b.freeze()),
                }));
            }
        }
        let any_null = vectors.iter().any(|v| v.may_have_nulls());
        let mut nulls_mb = if any_null {
            Some(MutableBitmap::with_capacity(total_len))
        } else {
            None
        };

        macro_rules! concat_prim {
            ($variant:ident, $ty:ty $(, $field:ident=$extra:expr)*) => {{
                let mut out = MutableBuffer::<$ty>::with_capacity(total_len);
                for v in vectors {
                    let flat = v.to_flat();
                    if let FlatVector::$variant { values, nulls, .. } = flat {
                        if v.data_type() != *data_type {
                            exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                        }
                        out.extend_from_slice(values.as_slice());
                        if let Some(nmb) = &mut nulls_mb {
                            nmb.append_range(nulls.as_ref(), values.len());
                        }
                    } else {
                        exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                    }
                }
                FlatVector::$variant {
                    values: out.freeze(),
                    $($field:$extra,)*
                    nulls: nulls_mb.map(|b| b.freeze()),
                }
            }};
        }

        let flat = match data_type {
            DataType::Boolean => {
                let mut out = MutableBitmap::with_capacity(total_len);
                for v in vectors {
                    let flat = v.to_flat();
                    if let FlatVector::Boolean { values, nulls, len } = flat {
                        out.append_range(Some(&values), len);
                        if let Some(nmb) = &mut nulls_mb {
                            nmb.append_range(nulls.as_ref(), len);
                        }
                    } else {
                        exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                    }
                }
                FlatVector::Boolean {
                    values: out.freeze(),
                    nulls: nulls_mb.map(|b| b.freeze()),
                    len: total_len,
                }
            }
            DataType::Int32 => concat_prim!(Int32, i32),
            DataType::Int8 => concat_prim!(Int8, i8),
            DataType::Int16 => concat_prim!(Int16, i16),
            DataType::UInt8 => concat_prim!(UInt8, u8),
            DataType::UInt16 => concat_prim!(UInt16, u16),
            DataType::UInt32 => concat_prim!(UInt32, u32),
            DataType::UInt64 => concat_prim!(UInt64, u64),
            DataType::Int64 => concat_prim!(Int64, i64),
            DataType::Float32 => concat_prim!(Float32, f32),
            DataType::Decimal(p, s) => concat_prim!(Decimal128, i128, precision = *p, scale = *s),
            DataType::Float64 => concat_prim!(Float64, f64),
            DataType::Date32 => concat_prim!(Date32, i32),
            DataType::TimestampMicros => concat_prim!(TimestampMicros, i64),
            DataType::Utf8 => {
                let mut out = MutableBuffer::with_capacity(total_len);
                let mut backing = Vec::new();
                let mut known = TableMap::default();
                let map_buffers = |buffers: &[StringBuffer],
                                   backing: &mut Vec<StringBuffer>,
                                   known: &mut TableMap<(usize, usize), u32>|
                 -> exn::Result<Vec<u32>, VectorError> {
                    let mut mapping = Vec::with_capacity(buffers.len());
                    for buf in buffers {
                        let id = match known.entry(buf.identity_key()) {
                            std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                            std::collections::hash_map::Entry::Vacant(e) => {
                                let id = u32::try_from(backing.len()).map_err(|_| {
                                    VectorError::overflow("Too many UTF-8 backing buffers")
                                })?;
                                backing.push(buf.clone());
                                *e.insert(id)
                            }
                        };
                        mapping.push(id);
                    }
                    Ok(mapping)
                };
                for v in vectors {
                    if let Vector::Dictionary(d) = *v {
                        if let Vector::Flat(FlatVector::Utf8 {
                            views: dict_views,
                            buffers,
                            nulls: val_nulls,
                        }) = d.values.as_ref()
                        {
                            let mapping = map_buffers(buffers, &mut backing, &mut known)?;
                            let identity =
                                mapping.iter().enumerate().all(|(i, &j)| i == j as usize);
                            let dict_slice = dict_views.as_slice();
                            let indices = d.indices.as_slice();
                            let outer_nulls = d.nulls.as_ref();
                            let inner_nulls = val_nulls.as_ref();
                            for (row, &idx) in indices.iter().enumerate() {
                                let outer_valid = outer_nulls.is_none_or(|bm| bm.is_set(row));
                                let i = idx as usize;
                                if !outer_valid {
                                    if let Some(nmb) = &mut nulls_mb {
                                        nmb.push(false);
                                    }
                                    out.push(StringView::default());
                                    continue;
                                }
                                if i >= dict_slice.len() {
                                    exn::bail!(VectorError::data_corruption(
                                        "Dictionary index out of bounds during concat"
                                    ));
                                }
                                let inner_valid = inner_nulls.is_none_or(|bm| bm.is_set(i));
                                if let Some(nmb) = &mut nulls_mb {
                                    nmb.push(inner_valid);
                                }
                                if !inner_valid {
                                    out.push(StringView::default());
                                    continue;
                                }
                                let mut view = dict_slice[i];
                                if !identity && !view.is_inline() {
                                    let (id, _) = view.out_of_line_loc();
                                    view.set_buf_idx(mapping[id as usize]);
                                }
                                out.push(view);
                            }
                            continue;
                        }
                    }
                    let FlatVector::Utf8 {
                        views,
                        buffers,
                        nulls,
                    } = v.to_flat()
                    else {
                        exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                    };
                    if let Some(nmb) = &mut nulls_mb {
                        nmb.append_range(nulls.as_ref(), views.len());
                    }
                    let mapping = map_buffers(&buffers, &mut backing, &mut known)?;
                    if mapping.iter().enumerate().all(|(i, &j)| i == j as usize) {
                        out.extend_from_slice(views.as_slice());
                    } else {
                        for mut view in views.as_slice().iter().copied() {
                            if !view.is_inline() {
                                let (id, _) = view.out_of_line_loc();
                                view.set_buf_idx(mapping[id as usize]);
                            }
                            out.push(view);
                        }
                    }
                }
                FlatVector::Utf8 {
                    views: out.freeze(),
                    buffers: Arc::new(backing),
                    nulls: nulls_mb.map(|b| b.freeze()),
                }
            }
            DataType::Binary => {
                let mut out = MutableBuffer::with_capacity(total_len);
                let mut backing = Vec::new();
                let mut known = TableMap::default();
                for v in vectors {
                    let FlatVector::Binary {
                        views,
                        buffers,
                        nulls,
                    } = v.try_to_flat()?
                    else {
                        exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                    };
                    if let Some(nmb) = &mut nulls_mb {
                        nmb.append_range(nulls.as_ref(), views.len());
                    }
                    let mut mapping = Vec::with_capacity(buffers.len());
                    for buf in buffers.iter() {
                        let id = match known.entry(buf.identity_key()) {
                            std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                            std::collections::hash_map::Entry::Vacant(e) => {
                                let id = u32::try_from(backing.len()).map_err(|_| {
                                    VectorError::overflow("Too many Binary backing buffers")
                                })?;
                                backing.push(buf.clone());
                                *e.insert(id)
                            }
                        };
                        mapping.push(id);
                    }
                    if mapping.iter().enumerate().all(|(i, &j)| i == j as usize) {
                        out.extend_from_slice(views.as_slice());
                    } else {
                        for mut view in views.as_slice().iter().copied() {
                            if !view.0.is_inline() {
                                let (id, _) = view.0.out_of_line_loc();
                                view.0.set_buf_idx(mapping[id as usize]);
                            }
                            out.push(view);
                        }
                    }
                }
                FlatVector::Binary {
                    views: out.freeze(),
                    buffers: Arc::new(backing),
                    nulls: nulls_mb.map(|b| b.freeze()),
                }
            }
            DataType::Variant => {
                let mut builder = VariantVectorBuilder::with_capacity(total_len);
                for v in vectors {
                    let FlatVector::Variant {
                        slices,
                        arena,
                        nulls,
                    } = v.to_flat()
                    else {
                        exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                    };
                    let arena_bytes = arena.as_slice();
                    for (i, slice) in slices.as_slice().iter().enumerate() {
                        if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                            builder.append_null();
                        } else {
                            builder.try_append_variant_bytes(slice.as_bytes(arena_bytes))?;
                        }
                    }
                }
                builder.finish()
            }
            DataType::Null => return Ok(Vector::new_null(DataType::Null, total_len)),
        };
        Ok(Vector::Flat(flat))
    }
}

impl PartialEq for Vector {
    fn eq(&self, other: &Self) -> bool {
        if self.data_type() != other.data_type() || self.len() != other.len() {
            return false;
        }
        (0..self.len()).all(|i| self.get_scalar(i) == other.get_scalar(i))
    }
}

impl Eq for Vector {}

#[cfg(test)]
mod concat_tests {
    use super::*;

    #[test]
    fn flattening_a_constant_utf8_column_shares_one_payload() {
        let text = "payload over the inline limit";
        let vector = Vector::new_constant(ScalarValue::Utf8(text.into()), 512);
        let FlatVector::Utf8 { views, buffers, .. } = vector.try_to_flat().unwrap() else {
            panic!("expected a UTF-8 vector");
        };
        assert_eq!(buffers.len(), 1);
        assert_eq!(buffers[0].as_slice(), text.as_bytes());
        assert_eq!(views[511].as_bytes(&buffers), text.as_bytes());
    }

    #[test]
    fn checked_utf8_and_arena_offsets_reject_overflow() {
        assert!(StringView::try_new_out_of_line(b"thirteen bytes", 0, u32::MAX).is_err());
        let invalid = StringView::new_inline(&[0xff]);
        assert!(invalid.try_as_str(&[]).is_err());
        #[cfg(target_pointer_width = "64")]
        assert!(checked_vector_u32(u32::MAX as usize + 1, "arena").is_err());
    }

    #[test]
    fn concat_sliced_views_and_validity_across_unaligned_boundaries() {
        let values = (0..143)
            .map(|i| {
                if i % 5 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("long non-inline string {i}"))
                }
            })
            .collect::<Vec<_>>();
        let a = Vector::from_scalars(&DataType::Utf8, &values).unwrap();
        let b = Vector::from_scalars(&DataType::Utf8, &values).unwrap();
        let parts = [b.slice(63, 67), a.slice(2, 70), b.slice(128, 15)];
        let out = Vector::concat(&DataType::Utf8, &parts.iter().collect::<Vec<_>>()).unwrap();
        let expected = values[63..130]
            .iter()
            .chain(&values[2..72])
            .chain(&values[128..143]);
        for (i, v) in expected.enumerate() {
            assert_eq!(out.get_scalar(i), *v);
        }
    }

    #[test]
    fn concat_rejects_boolean_type_mismatch() {
        let b = Vector::from_scalars(&DataType::Boolean, &[ScalarValue::Boolean(true)]).unwrap();
        let i = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap();
        let err = Vector::concat(&DataType::Boolean, &[&b, &i]).unwrap_err();
        assert!(err.message.contains("Type mismatch"));
    }

    #[test]
    fn concat_utf8_dictionary_preserves_nulls_and_dedups_shared_buffers() {
        let labels = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("inline".into()),
                    ScalarValue::Utf8("out_of_line_shared_dictionary_payload_alpha".into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("out_of_line_shared_dictionary_payload_beta".into()),
                ],
            )
            .unwrap(),
        );
        let d1 = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[1u32, 999, 2, 0]),
            values: Arc::clone(&labels),
            nulls: Some(Bitmap::from_bools(&[true, false, true, true])),
        });
        let d2 = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[3u32, 1]),
            values: Arc::clone(&labels),
            nulls: None,
        });
        let flat = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("separate_flat_out_of_line_payload_gamma".into()),
                ScalarValue::Null(DataType::Utf8),
            ],
        )
        .unwrap();
        let c_null = Vector::new_constant(ScalarValue::Null(DataType::Utf8), 2);

        // Shared dictionary skips per-batch sparse-slab repacking.
        assert!(d1.repack_sparse_slabs_opt().is_none());

        let out = Vector::concat(&DataType::Utf8, &[&d1, &flat, &d2, &c_null]).unwrap();
        let expected = [
            ScalarValue::Utf8("out_of_line_shared_dictionary_payload_alpha".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("inline".into()),
            ScalarValue::Utf8("separate_flat_out_of_line_payload_gamma".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("out_of_line_shared_dictionary_payload_beta".into()),
            ScalarValue::Utf8("out_of_line_shared_dictionary_payload_alpha".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Null(DataType::Utf8),
        ];
        assert_eq!(out.len(), expected.len());
        for (i, exp) in expected.iter().enumerate() {
            assert_eq!(out.get_scalar(i), *exp, "mismatch at row {i}");
        }
        // `d1` and `d2` must share a single backing buffer entry (plus 1 for `flat` = 2 total).
        let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = &out else {
            panic!("expected flat Utf8 concat result");
        };
        assert_eq!(buffers.len(), 2);

        // An OOB index on a valid (non-null) row must fail with DataCorruption.
        let bad = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[999u32]),
            values: Arc::clone(&labels),
            nulls: None,
        });
        assert!(Vector::concat(&DataType::Utf8, &[&bad]).is_err());
    }

    #[test]
    fn concat_preserves_shared_dictionary_without_flattening() {
        let labels = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("inline".into()),
                    ScalarValue::Utf8("out_of_line_shared_dictionary_payload_alpha".into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("out_of_line_shared_dictionary_payload_beta".into()),
                ],
            )
            .unwrap(),
        );
        let d1 = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[1u32, 999, 2]),
            values: Arc::clone(&labels),
            nulls: Some(Bitmap::from_bools(&[true, false, true])),
        });
        let d2 = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[3u32, 0]),
            values: Arc::clone(&labels),
            nulls: None,
        });
        let empty = Vector::new_null(DataType::Utf8, 0);

        let out = Vector::concat(&DataType::Utf8, &[&d1, &empty, &d2]).unwrap();
        let Vector::Dictionary(dict) = &out else {
            panic!("expected shared dictionary concat to preserve Dictionary encoding");
        };
        assert!(Arc::ptr_eq(&dict.values, &labels));
        let expected = [
            ScalarValue::Utf8("out_of_line_shared_dictionary_payload_alpha".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("out_of_line_shared_dictionary_payload_beta".into()),
            ScalarValue::Utf8("inline".into()),
        ];
        assert_eq!(out.len(), expected.len());
        for (i, exp) in expected.iter().enumerate() {
            assert_eq!(out.get_scalar(i), *exp, "mismatch at row {i}");
        }

        // Different `Arc` dictionary values must fall back to flat concat.
        let other_labels = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[ScalarValue::Utf8(
                    "different_arc_dictionary_payload_gamma".into(),
                )],
            )
            .unwrap(),
        );
        let d_other = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0u32]),
            values: other_labels,
            nulls: None,
        });
        let flat = Vector::concat(&DataType::Utf8, &[&d2, &d_other]).unwrap();
        assert!(matches!(flat, Vector::Flat(FlatVector::Utf8 { .. })));
        assert_eq!(flat.len(), 3);
        assert_eq!(
            flat.get_scalar(2),
            ScalarValue::Utf8("different_arc_dictionary_payload_gamma".into())
        );

        // Non-null OOB index in shared-dict fast path must still return DataCorruption.
        let bad = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[999u32]),
            values: Arc::clone(&labels),
            nulls: None,
        });
        assert!(Vector::concat(&DataType::Utf8, &[&d2, &bad]).is_err());
    }

    #[test]
    fn concat_preserves_identical_constants_and_flattens_distinct_or_signed_zero() {
        let dt = DataType::Decimal(38, 0);
        let c1 = Vector::new_constant(ScalarValue::Decimal128(0, 38, 0), 3);
        let c2 = Vector::new_constant(ScalarValue::Decimal128(0, 38, 0), 5);
        let empty = Vector::new_null(dt.clone(), 0);
        let out = Vector::concat(&dt, &[&c1, &empty, &c2]).unwrap();
        assert!(matches!(
            &out,
            Vector::Constant(c) if c.value == ScalarValue::Decimal128(0, 38, 0) && c.len == 8
        ));

        // Distinct scalar values must flatten.
        let c3 = Vector::new_constant(ScalarValue::Decimal128(1, 38, 0), 2);
        let flat = Vector::concat(&dt, &[&c1, &c3]).unwrap();
        assert!(matches!(flat, Vector::Flat(FlatVector::Decimal128 { .. })));
        assert_eq!(flat.len(), 5);
        assert_eq!(flat.get_scalar(0), ScalarValue::Decimal128(0, 38, 0));
        assert_eq!(flat.get_scalar(4), ScalarValue::Decimal128(1, 38, 0));

        // Signed zeros (-0.0 vs +0.0) must not collapse into one constant.
        let neg_z = Vector::new_constant(ScalarValue::Float64(-0.0), 2);
        let pos_z = Vector::new_constant(ScalarValue::Float64(0.0), 2);
        let f_out = Vector::concat(&DataType::Float64, &[&neg_z, &pos_z]).unwrap();
        let Vector::Flat(FlatVector::Float64 { values, .. }) = f_out else {
            panic!("expected signed-zero constant concat to flatten");
        };
        assert_eq!(values[0].to_bits(), (-0.0f64).to_bits());
        assert_eq!(values[2].to_bits(), (0.0f64).to_bits());
    }
}
