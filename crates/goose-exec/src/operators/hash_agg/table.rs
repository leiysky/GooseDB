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

use std::sync::Arc;
use std::sync::Weak;

use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_ir::variant::VariantRef;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryView;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::VariantSlice;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use super::packed;
use super::probe;
use super::slot::AggSpec;
use super::slot::ColumnarAccs;
use super::slot::HashAggMode;
use crate::memory_pool::SharedSlabs;

// Small recurring input slabs may be adopted before their distinct-key density is known.
const MAX_ADOPTED_INPUT_SLAB_BYTES: usize = 16 * 1024 * 1024;
const MAX_ADOPTED_INPUT_GROUPS: usize = 4;

#[inline(always)]
pub(super) fn push_null_flag(
    nulls: &mut Vec<u8>,
    has_null: &mut bool,
    prev_len: usize,
    is_null: bool,
) {
    if is_null {
        if !*has_null {
            nulls.resize(prev_len, 0);
            *has_null = true;
        }
        nulls.push(1);
    } else if *has_null {
        nulls.push(0);
    }
}

pub(super) fn build_nulls_from_u8(nulls: &[u8], has_null: bool) -> Option<Bitmap> {
    if !has_null || nulls.iter().all(|&x| x == 0) {
        return None;
    }
    let mut bm = MutableBitmap::with_capacity(nulls.len());
    for &x in nulls {
        bm.push(x == 0);
    }
    Some(bm.freeze())
}

fn null_group_bitmap(null_group: Option<u32>, start: usize, len: usize) -> Option<Bitmap> {
    null_group
        .map(|g| g as usize)
        .filter(|g| (start..start + len).contains(g))
        .map(|g| {
            let mut bits = MutableBitmap::new_all_set(len);
            bits.unset(g - start);
            bits.freeze()
        })
}

#[derive(Default)]
pub(super) struct StringArena {
    pub(super) buffers: Vec<StringBuffer>,
    pub(super) tail: Vec<u8>,
    /// Shared input `Arc<Vec<StringBuffer>>` groups adopted zero-copy from
    /// repeated upstream batches. Holding the `Arc` pins its identity against
    /// allocator ABA reuse while the inner `StringBuffer`s are already retained
    /// in `self.buffers`.
    pub(super) adopted_inputs: Vec<(Arc<Vec<StringBuffer>>, u32)>,
    /// Weak handle to the last seen input `Arc<Vec<StringBuffer>>`. Using `Weak`
    /// prevents retaining dropped transient morsel buffers while guaranteeing
    /// that a freed-and-reused heap address can never spoof a shared `Arc`.
    last_input_arc: Option<Weak<Vec<StringBuffer>>>,
    copied_input_bytes: usize,
    // Once distinct inserts justify retaining this batch, the rest of its
    // out-of-line keys can point directly into the original buffers.
    adopt_after: Option<usize>,
    retained_input_bytes: usize,
    slab_index: goose_ir::hash::TableMap<(usize, usize), u32>,
    indexed: usize,
    active_batch: Option<(Arc<Vec<StringBuffer>>, u32)>,
}

impl StringArena {
    fn allocated_bytes(&self, slabs: &mut SharedSlabs) -> usize {
        let buckets = if self.slab_index.capacity() == 0 {
            0
        } else {
            self.slab_index.capacity().next_power_of_two()
                * (size_of::<((usize, usize), u32)>() + 1)
                + 16
        };
        let mut bytes = buckets
            + self.tail.capacity()
            + self.buffers.capacity() * size_of::<StringBuffer>()
            + self.adopted_inputs.capacity() * size_of::<(Arc<Vec<StringBuffer>>, u32)>();
        for input in self
            .adopted_inputs
            .iter()
            .chain(self.active_batch.iter())
            .map(|(arc, _)| arc)
        {
            let size =
                size_of::<Vec<StringBuffer>>() + input.capacity() * size_of::<StringBuffer>();
            if slabs
                .insert((Arc::as_ptr(input) as usize, size), size)
                .is_none()
            {
                bytes += size;
            }
        }
        for buffer in &self.buffers {
            buffer.visit_allocation(&mut |id, size| {
                if slabs.insert((id, size), size).is_none() {
                    bytes += size;
                }
            });
        }
        bytes
    }

    pub(super) fn seal(&mut self) {
        if !self.tail.is_empty() {
            self.buffers
                .push(StringBuffer::Owned(Arc::new(std::mem::take(
                    &mut self.tail,
                ))));
        }
    }

    /// Adopts `source.buffers` and returns `(base_buf_idx, prev_len_for_rollback)`.
    /// If `source.buffers` already appears contiguously in `self.buffers`, reuses
    /// that existing slice without duplicating handles or sealing `self.tail`.
    fn adopt(&mut self, source: &Self) -> (u32, usize) {
        debug_assert!(source.tail.is_empty());
        let prev_len = self.buffers.len();
        if source.buffers.is_empty() {
            return (0, prev_len);
        }
        if let Some(pos) = self.find_contiguous_slice(&source.buffers) {
            return (pos, prev_len);
        }
        self.seal();
        let prev_len = self.buffers.len();
        let base = u32::try_from(prev_len).expect("too many string buffers");
        self.buffers.extend_from_slice(&source.buffers);
        (base, prev_len)
    }

    fn find_contiguous_slice(&mut self, slice: &[StringBuffer]) -> Option<u32> {
        if slice.len() > self.buffers.len() {
            return None;
        }
        if self.buffers.len() >= 16 && !slice.is_empty() {
            for (idx, buffer) in self.buffers.iter().enumerate().skip(self.indexed) {
                self.slab_index
                    .entry(buffer.identity_key())
                    .or_insert(idx as u32);
            }
            self.indexed = self.buffers.len();
            let first = *self.slab_index.get(&slice[0].identity_key())?;
            if self.buffers[first as usize..]
                .iter()
                .take(slice.len())
                .map(StringBuffer::identity_key)
                .eq(slice.iter().map(StringBuffer::identity_key))
            {
                return Some(first);
            }
        }
        self.buffers
            .windows(slice.len())
            .position(|w| {
                w.iter()
                    .zip(slice)
                    .all(|(a, b)| a.identity_key() == b.identity_key())
            })
            .map(|pos| u32::try_from(pos).expect("too many string buffers"))
    }

    fn rollback_adoption(&mut self, len: usize) {
        self.buffers.truncate(len);
        if self.indexed > len {
            self.slab_index.retain(|_, index| (*index as usize) < len);
            self.indexed = len;
        }
    }

    fn adopt_for_split(&mut self, source: &Self) -> u32 {
        let (base, _) = self.adopt(source);
        for (arc, src_base) in &source.adopted_inputs {
            if self.adopted_inputs.len() < MAX_ADOPTED_INPUT_GROUPS {
                let rebased = src_base.checked_add(base).expect("too many string buffers");
                self.adopted_inputs.push((Arc::clone(arc), rebased));
            }
        }
        base
    }

    /// Prepares zero-copy adoption for a batch's backing `Arc<Vec<StringBuffer>>`.
    /// Called once per batch (not per row). Returns `Some(base)` when out-of-line
    /// views from `input_buffers` can be stored via `rebase(view, base)` with zero
    /// byte copies.
    pub(super) fn headroom(pool: Option<&crate::MemoryPool>) -> usize {
        pool.filter(|p| p.is_bounded())
            .map_or(usize::MAX, |p| p.available_bytes() / 4)
    }

    pub(super) fn prepare_shared_input(
        &mut self,
        input_buffers: &Arc<Vec<StringBuffer>>,
        large_slab_headroom: usize,
    ) -> Option<u32> {
        self.adopt_after = None;
        self.active_batch = None;
        if input_buffers.is_empty() {
            return None;
        }
        let cached_base = self
            .adopted_inputs
            .iter()
            .find_map(|(arc, base)| Arc::ptr_eq(arc, input_buffers).then_some(*base));
        if let Some(base) = cached_base.or_else(|| self.find_contiguous_slice(input_buffers)) {
            self.active_batch = Some((input_buffers.clone(), base));
            return Some(base);
        }
        let repeated = self
            .last_input_arc
            .as_ref()
            .is_some_and(|prev| std::ptr::eq(prev.as_ptr(), Arc::as_ptr(input_buffers)));
        if !repeated {
            self.last_input_arc = Some(Arc::downgrade(input_buffers));
            self.copied_input_bytes = 0;
        }
        if large_slab_headroom == 0 {
            return None;
        }
        let mut bytes = 0usize;
        for buffer in input_buffers.iter() {
            buffer.visit_allocation(&mut |_, n| bytes = bytes.saturating_add(n));
        }
        if bytes > large_slab_headroom
            || self.retained_input_bytes.saturating_add(bytes)
                > large_slab_headroom.saturating_mul(2)
        {
            return None;
        }
        if large_slab_headroom == usize::MAX
            && bytes <= MAX_ADOPTED_INPUT_SLAB_BYTES
            && self.adopted_inputs.len() < MAX_ADOPTED_INPUT_GROUPS
        {
            return repeated.then(|| self.adopt_batch(input_buffers, bytes));
        }
        let density = if large_slab_headroom == usize::MAX {
            4
        } else {
            2
        };
        let threshold = bytes.div_ceil(density);
        if self.copied_input_bytes >= threshold {
            return Some(self.adopt_batch(input_buffers, bytes));
        }
        self.adopt_after = Some(threshold);
        None
    }

    fn adopt_batch(&mut self, input: &Arc<Vec<StringBuffer>>, bytes: usize) -> u32 {
        self.seal();
        let base = u32::try_from(self.buffers.len()).expect("too many string buffers");
        self.buffers.extend_from_slice(input);
        if self.adopted_inputs.len() < MAX_ADOPTED_INPUT_GROUPS {
            self.adopted_inputs.push((input.clone(), base));
        }
        self.retained_input_bytes = self.retained_input_bytes.saturating_add(bytes);
        self.active_batch = Some((input.clone(), base));
        self.adopt_after = None;
        base
    }

    pub(super) fn finish(&mut self) -> Arc<Vec<StringBuffer>> {
        self.seal();
        self.adopted_inputs.clear();
        self.retained_input_bytes = 0;
        self.adopt_after = None;
        self.slab_index = Default::default();
        self.indexed = 0;
        self.last_input_arc = None;
        self.copied_input_bytes = 0;
        self.active_batch = None;
        Arc::new(std::mem::take(&mut self.buffers))
    }
}

#[inline]
pub(super) fn rebase(mut view: StringView, base: u32) -> StringView {
    if !view.is_inline() {
        let index = view
            .out_of_line_loc()
            .0
            .checked_add(base)
            .expect("too many string buffers");
        view.set_buf_idx(index);
    }
    view
}

#[inline]
pub(super) fn eq_stored_str_view(
    stored: StringView,
    arena: &StringArena,
    input: StringView,
    buffers: &[StringBuffer],
) -> bool {
    if stored.len != input.len {
        return false;
    }
    if stored.is_inline() {
        stored.eq_inline(&input)
    } else if stored.prefix_bytes() != input.prefix_bytes() {
        false
    } else {
        let a = stored_view_bytes(&stored, arena);
        let b = input.as_bytes(buffers);
        a.as_ptr() == b.as_ptr() || a == b
    }
}

#[inline]
pub(super) fn stored_variant<'a>(view: &'a StringView, arena: &'a StringArena) -> VariantRef<'a> {
    VariantRef::from_bytes(stored_view_bytes(view, arena))
        .expect("stored group key contains valid Variant bytes")
}

#[inline]
fn stored_view_bytes<'a>(view: &'a StringView, arena: &'a StringArena) -> &'a [u8] {
    if view.is_inline() {
        return view.as_bytes(&[]);
    }
    let (idx, off) = view.out_of_line_loc();
    let bytes: &[u8] = if idx as usize == arena.buffers.len() {
        &arena.tail
    } else {
        arena.buffers[idx as usize].as_slice()
    };
    &bytes[off as usize..off as usize + view.len as usize]
}

#[inline]
pub(super) fn store_str_view_with_base(
    input: StringView,
    buffers: &[StringBuffer],
    adopted_base: Option<u32>,
    arena: &mut StringArena,
) -> StringView {
    if input.is_inline() {
        input
    } else if let Some(base) = adopted_base {
        rebase(input, base)
    } else {
        if let Some((active, base)) = &arena.active_batch {
            if std::ptr::eq(active.as_slice(), buffers) {
                return rebase(input, *base);
            }
        }
        if arena
            .adopt_after
            .is_some_and(|min| arena.copied_input_bytes >= min)
        {
            if let Some(active) = arena.last_input_arc.as_ref().and_then(Weak::upgrade) {
                if std::ptr::eq(active.as_slice(), buffers) {
                    let mut bytes = 0usize;
                    for slab in active.iter() {
                        slab.visit_allocation(&mut |_, n| bytes = bytes.saturating_add(n));
                    }
                    return rebase(input, arena.adopt_batch(&active, bytes));
                }
            }
        }
        arena.copied_input_bytes = arena.copied_input_bytes.saturating_add(input.len as usize);
        store_str_bytes(input.as_bytes(buffers), arena)
    }
}

#[inline]
fn store_str_bytes(bytes: &[u8], arena: &mut StringArena) -> StringView {
    if bytes.len() <= StringView::INLINE_MAX {
        return StringView::new_inline(bytes);
    }
    if !arena.tail.is_empty() && arena.tail.len().saturating_add(bytes.len()) > 1024 * 1024 {
        arena.seal();
    }
    let view = StringView::new_out_of_line(
        bytes,
        u32::try_from(arena.buffers.len()).unwrap(),
        arena.tail.len() as u32,
    );
    arena.tail.extend_from_slice(bytes);
    view
}

// ============================================================================
// Multi-Column Zero-Copy Columnar Key Columns
// ============================================================================

pub(super) enum ResolvedKeyVec<'a> {
    Borrowed(&'a FlatVector),
    Owned(FlatVector),
    Const(&'a ScalarValue),
}

impl<'a> ResolvedKeyVec<'a> {
    pub(super) fn from_vector(v: &'a Vector) -> Self {
        match v {
            Vector::Flat(f) => Self::Borrowed(f),
            Vector::Dictionary(_) => Self::Owned(v.to_flat()),
            Vector::Constant(c) => Self::Const(&c.value),
        }
    }

    pub(super) fn as_reader(&self) -> KeyColReader<'_> {
        match self {
            Self::Borrowed(f) => KeyColReader::from_flat(f),
            Self::Owned(f) => KeyColReader::from_flat(f),
            Self::Const(sv) => KeyColReader::Const(sv),
        }
    }
}

/// Dispatch once per column, keeping the key's physical width inside inner loops.
macro_rules! narrow_keys {
    ($flat:expr, |$bits:ident, $valid:ident| $work:expr) => {{
        macro_rules! typed {
            ($values:expr, $nulls:expr, $unsigned:ty) => {{
                let $valid = $nulls.as_ref();
                let $bits = |row: usize| $values[row] as $unsigned as u64;
                $work
            }};
        }
        match $flat {
            FlatVector::Int8 { values, nulls } => typed!(values, nulls, u8),
            FlatVector::UInt8 { values, nulls } => typed!(values, nulls, u8),
            FlatVector::Int16 { values, nulls } => typed!(values, nulls, u16),
            FlatVector::UInt16 { values, nulls } => typed!(values, nulls, u16),
            FlatVector::UInt32 { values, nulls } => typed!(values, nulls, u32),
            FlatVector::UInt64 { values, nulls } => typed!(values, nulls, u64),
            _ => unreachable!("expected narrow or unsigned grouping key"),
        }
    }};
}
pub(super) use narrow_keys;

pub(super) fn integer_bits(flat: &FlatVector, row: usize) -> u64 {
    narrow_keys!(flat, |bits, _valid| bits(row))
}

pub(super) fn scalar_integer_bits(value: &ScalarValue) -> u64 {
    match value {
        ScalarValue::Int8(v) => *v as u8 as u64,
        ScalarValue::Int16(v) => *v as u16 as u64,
        ScalarValue::UInt8(v) => (*v).into(),
        ScalarValue::UInt16(v) => (*v).into(),
        ScalarValue::UInt32(v) => (*v).into(),
        ScalarValue::UInt64(v) => *v,
        _ => 0,
    }
}

pub(crate) enum KeyColReader<'a> {
    Integer(&'a FlatVector),
    Boolean {
        values: &'a Bitmap,
        nulls: Option<&'a Bitmap>,
    },
    I32 {
        values: &'a [i32],
        nulls: Option<&'a Bitmap>,
    },
    I64 {
        values: &'a [i64],
        nulls: Option<&'a Bitmap>,
    },
    F32 {
        values: &'a [f32],
        nulls: Option<&'a Bitmap>,
    },
    F64 {
        values: &'a [f64],
        nulls: Option<&'a Bitmap>,
    },
    Utf8 {
        views: &'a [StringView],
        buffers: &'a Arc<Vec<StringBuffer>>,
        nulls: Option<&'a Bitmap>,
    },
    Variant {
        slices: &'a [VariantSlice],
        arena: &'a [u8],
        nulls: Option<&'a Bitmap>,
    },
    Decimal {
        values: &'a [i128],
        nulls: Option<&'a Bitmap>,
    },
    Const(&'a ScalarValue),
}

impl<'a> KeyColReader<'a> {
    /// Return the borrowed cell's reader and physical index, including outer dictionary NULLs.
    pub(super) fn cell(column: &'a Vector, row: usize) -> (Self, usize) {
        match column.decoded_row(row) {
            Some((Vector::Flat(f), i)) => (Self::from_flat(f), i),
            Some((Vector::Constant(c), i)) => (Self::Const(&c.value), i),
            None => (Self::Const(&ScalarValue::Null(DataType::Null)), 0),
            Some((Vector::Dictionary(_), _)) => unreachable!("decoded row"),
        }
    }

    pub(super) fn from_flat(flat: &'a FlatVector) -> Self {
        match flat {
            FlatVector::Int8 { .. }
            | FlatVector::Int16 { .. }
            | FlatVector::UInt8 { .. }
            | FlatVector::UInt16 { .. }
            | FlatVector::UInt32 { .. }
            | FlatVector::UInt64 { .. } => Self::Integer(flat),
            FlatVector::Decimal128 { values, nulls, .. } => Self::Decimal {
                values: values.as_slice(),
                nulls: nulls.as_ref(),
            },
            FlatVector::Boolean { values, nulls, .. } => Self::Boolean {
                values,
                nulls: nulls.as_ref(),
            },
            FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
                Self::I32 {
                    values: values.as_slice(),
                    nulls: nulls.as_ref(),
                }
            }
            FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
                Self::I64 {
                    values: values.as_slice(),
                    nulls: nulls.as_ref(),
                }
            }
            FlatVector::Float32 { values, nulls } => Self::F32 {
                values: values.as_slice(),
                nulls: nulls.as_ref(),
            },
            FlatVector::Float64 { values, nulls } => Self::F64 {
                values: values.as_slice(),
                nulls: nulls.as_ref(),
            },
            FlatVector::Utf8 {
                views,
                buffers,
                nulls,
            } => Self::Utf8 {
                views: views.as_slice(),
                buffers,
                nulls: nulls.as_ref(),
            },
            FlatVector::Binary {
                views,
                buffers,
                nulls,
            } => Self::Utf8 {
                views: BinaryView::byte_views(views),
                buffers,
                nulls: nulls.as_ref(),
            },
            FlatVector::Variant {
                slices,
                arena,
                nulls,
            } => Self::Variant {
                slices: slices.as_slice(),
                arena: arena.as_slice(),
                nulls: nulls.as_ref(),
            },
        }
    }
}

pub(super) enum StoredKeyCol {
    Fixed {
        values: goose_vector::FixedColumnBuilder,
        /// Bitwise OR of all non-null signed 64-bit keys seen so far; branchless
        /// proof of `U8` (`<= 0xFF`), `U16` (`<= 0xFFFF`), or `U31` (`< 2^31`).
        or_bits: u64,
        /// Whether all non-null signed 64-bit keys fit in signed `i32`.
        i32_ok: bool,
        signed64: bool,
    },
    Bytes {
        dt: DataType,
        views: Vec<StringView>,
        arena: StringArena,
        nulls: Vec<u8>,
        has_null: bool,
    },
}

fn scalar_key_word(value: &ScalarValue) -> Option<u128> {
    Some(match value {
        ScalarValue::Null(_) => return None,
        ScalarValue::Boolean(v) => u128::from(*v),
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => u128::from(*v as u32),
        ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => u128::from(*v as u64),
        ScalarValue::Float32(v) => u128::from(canonical_f32_bits(*v)),
        ScalarValue::Float64(v) => u128::from(canonical_f64_bits(*v)),
        ScalarValue::Decimal128(v, ..) => *v as u128,
        _ => u128::from(scalar_integer_bits(value)),
    })
}

impl KeyColReader<'_> {
    #[inline(always)]
    pub(super) fn word(&self, row: usize) -> Option<u128> {
        macro_rules! valid {
            ($nulls:expr,$value:expr) => {
                $nulls.is_none_or(|b| b.is_set(row)).then(|| $value)
            };
        }
        match self {
            Self::Integer(flat) => valid!(flat.nulls(), u128::from(integer_bits(flat, row))),
            Self::Boolean { values, nulls } => valid!(nulls, u128::from(values.is_set(row))),
            Self::I32 { values, nulls } => valid!(nulls, u128::from(values[row] as u32)),
            Self::I64 { values, nulls } => valid!(nulls, u128::from(values[row] as u64)),
            Self::F32 { values, nulls } => {
                valid!(nulls, u128::from(canonical_f32_bits(values[row])))
            }
            Self::F64 { values, nulls } => {
                valid!(nulls, u128::from(canonical_f64_bits(values[row])))
            }
            Self::Decimal { values, nulls } => valid!(nulls, values[row] as u128),
            Self::Const(v) => scalar_key_word(v),
            _ => unreachable!("variable-width key has no fixed word"),
        }
    }
}

impl StoredKeyCol {
    fn new(dt: &DataType) -> Self {
        if let Some(values) = goose_vector::FixedColumnBuilder::with_capacity(dt, 0) {
            Self::Fixed {
                values,
                or_bits: 0,
                i32_ok: true,
                signed64: matches!(dt, DataType::Int64 | DataType::TimestampMicros),
            }
        } else {
            Self::Bytes {
                dt: dt.clone(),
                views: Vec::new(),
                arena: StringArena::default(),
                nulls: Vec::new(),
                has_null: false,
            }
        }
    }

    fn reserve(&mut self, extra: usize) {
        match self {
            Self::Fixed { values, .. } => values.reserve(extra),
            Self::Bytes {
                views,
                nulls,
                has_null,
                ..
            } => {
                views.reserve(extra);
                if *has_null {
                    nulls.reserve(extra);
                }
            }
        }
    }

    #[inline]
    fn push_word(&mut self, value: Option<u128>) {
        let Self::Fixed {
            values,
            signed64,
            or_bits,
            i32_ok,
        } = self
        else {
            unreachable!()
        };
        if let Some(v) = value {
            let bits = v as u64;
            *or_bits |= bits;
            if *signed64 && bits >= 1 << 31 {
                let sv = bits as i64;
                *i32_ok &= sv == i64::from(sv as i32);
            }
        }
        values.push(value);
    }
    #[inline(always)]
    pub(super) fn eq_reader(&self, gid: usize, reader: &KeyColReader<'_>, row: usize) -> bool {
        probe::matches(self, reader, gid, row)
    }
    pub(super) fn eq_scalar(&self, gid: usize, sv: &ScalarValue) -> bool {
        match self {
            Self::Fixed { values, .. } => values.word(gid) == scalar_key_word(sv),
            Self::Bytes {
                views,
                arena,
                nulls,
                has_null,
                ..
            } => {
                if *has_null && nulls[gid] != 0 {
                    return sv.is_null();
                }
                match sv {
                    ScalarValue::Utf8(s) => stored_view_bytes(&views[gid], arena) == s.as_bytes(),
                    ScalarValue::Binary(b) => stored_view_bytes(&views[gid], arena) == b,
                    ScalarValue::Variant(v) => stored_variant(&views[gid], arena) == v.as_ref(),
                    _ => false,
                }
            }
        }
    }
    #[inline]
    pub(super) fn push_from_reader(&mut self, reader: &KeyColReader<'_>, row: usize) {
        match self {
            Self::Fixed { .. } => self.push_word(reader.word(row)),
            Self::Bytes {
                views,
                arena,
                nulls,
                has_null,
                ..
            } => {
                let view = match reader {
                    KeyColReader::Utf8 {
                        views: src,
                        buffers,
                        nulls,
                    } => nulls
                        .is_none_or(|b| b.is_set(row))
                        .then(|| store_str_view_with_base(src[row], buffers, None, arena)),
                    KeyColReader::Variant {
                        slices,
                        arena: bytes,
                        nulls,
                    } => nulls
                        .is_none_or(|b| b.is_set(row))
                        .then(|| store_str_bytes(slices[row].as_bytes(bytes), arena)),
                    KeyColReader::Const(v) => match v {
                        ScalarValue::Utf8(s) => Some(store_str_bytes(s.as_bytes(), arena)),
                        ScalarValue::Binary(b) => Some(store_str_bytes(b, arena)),
                        ScalarValue::Variant(v) => Some(store_str_bytes(v.as_bytes(), arena)),
                        _ => None,
                    },
                    _ => unreachable!(),
                };
                push_null_flag(nulls, has_null, views.len(), view.is_none());
                views.push(view.unwrap_or_default());
            }
        }
    }
    fn eq_stored(&self, gid: usize, other: &Self, o_gid: usize) -> bool {
        match (self, other) {
            (Self::Fixed { values: a, .. }, Self::Fixed { values: b, .. }) => {
                a.word(gid) == b.word(o_gid)
            }
            (
                Self::Bytes {
                    dt,
                    views: va,
                    arena: aa,
                    nulls: na,
                    has_null: ha,
                    ..
                },
                Self::Bytes {
                    views: vb,
                    arena: ab,
                    nulls: nb,
                    has_null: hb,
                    ..
                },
            ) => {
                let an = *ha && na[gid] != 0;
                let bn = *hb && nb[o_gid] != 0;
                if an || bn {
                    return an == bn;
                }
                if *dt == DataType::Variant {
                    return stored_variant(&va[gid], aa) == stored_variant(&vb[o_gid], ab);
                }
                let sa = va[gid];
                let sb = vb[o_gid];
                if sa.len != sb.len || sa.prefix_bytes() != sb.prefix_bytes() {
                    return false;
                }
                if sa.is_inline() {
                    sa.eq_inline(&sb)
                } else {
                    let a = stored_view_bytes(&sa, aa);
                    let b = stored_view_bytes(&sb, ab);
                    a.as_ptr() == b.as_ptr() || a == b
                }
            }
            _ => false,
        }
    }

    fn push_from_stored(&mut self, other: &Self, o_gid: usize, base: u32) {
        match (self, other) {
            (dest @ Self::Fixed { .. }, Self::Fixed { values, .. }) => {
                dest.push_word(values.word(o_gid))
            }
            (
                Self::Bytes {
                    views: va,
                    nulls: na,
                    has_null: ha,
                    ..
                },
                Self::Bytes {
                    views: vb,
                    nulls: nb,
                    has_null: hb,
                    ..
                },
            ) => {
                push_null_flag(na, ha, va.len(), *hb && nb[o_gid] != 0);
                va.push(rebase(vb[o_gid], base));
            }
            _ => unreachable!(),
        }
    }

    pub(super) fn emit_slice(
        &self,
        start: usize,
        len: usize,
        backing: &Arc<Vec<StringBuffer>>,
    ) -> Vector {
        let end = start + len;
        let nulls_for = |n: &[u8], has_null| {
            if has_null {
                build_nulls_from_u8(&n[start..end], true)
            } else {
                None
            }
        };
        match self {
            Self::Fixed { values, .. } => values.slice(start, len),
            Self::Bytes {
                dt,
                views,
                arena,
                nulls,
                has_null,
                ..
            } => {
                debug_assert!(arena.tail.is_empty() && arena.buffers.is_empty());
                let nulls = nulls_for(nulls, *has_null);
                let buffers = Arc::clone(backing);
                let slice = &views[start..end];
                if *dt == DataType::Variant {
                    let mut builder = VariantVectorBuilder::with_capacity(len);
                    for (row, view) in slice.iter().enumerate() {
                        if nulls.as_ref().is_some_and(|b| !b.is_set(row)) {
                            builder.append_null();
                        } else {
                            builder.append_variant_bytes(view.as_bytes(&buffers));
                        }
                    }
                    Vector::Flat(builder.finish())
                } else if *dt == DataType::Binary {
                    let mut views = MutableBuffer::with_capacity(len);
                    for &view in slice {
                        views.push(BinaryView(view));
                    }
                    Vector::Flat(FlatVector::Binary {
                        views: views.freeze(),
                        buffers,
                        nulls,
                    })
                } else {
                    Vector::Flat(FlatVector::Utf8 {
                        views: AlignedBuffer::from_slice(slice),
                        buffers,
                        nulls,
                    })
                }
            }
        }
    }
}

// ============================================================================
// Monomorphized Generic AggHashTable<K: GroupKeyStore>
// ============================================================================

pub(crate) trait GroupKeyStore: Send + Sync + Sized {
    type Config: Clone + Send + Sync;
    type EmitBacking;
    type MergeCtx;

    // Variable-width and composite keys cache their full hash. Integral keys can
    // reconstruct it from the stored value when merging or resizing the table.
    const CACHE_HASH: bool = true;
    const TAG_SLOTS: bool = false;
    /// Derive the probe start and slot tag from [`slot_hash`], so keys sharing
    /// exchange-bucket low bits or radix-partition high bits still spread out.
    const MIX_SLOTS: bool = true;
    /// Verify a hash match while counting new groups before a slot replacement.
    fn equals_input(&self, group: usize, columns: &[Arc<Vector>], row: usize) -> bool;
    fn static_packed_layout(&self) -> Option<super::packed::Layout> {
        None
    }
    const SEPARATE_NULL: bool = false;
    fn hash_at(&self, hashes: &[u64], group: usize) -> u64 {
        hashes[group]
    }

    fn new_store(cfg: &Self::Config) -> Self;
    fn config(&self) -> Self::Config;
    fn reserve(&mut self, extra: usize);
    fn null_group(&self) -> Option<u32> {
        None
    }
    fn find_or_insert_null(
        &mut self,
        _num_groups: &mut usize,
        _hashes: &mut Vec<u64>,
        _accs: &mut ColumnarAccs,
    ) -> u32 {
        unreachable!("null_group not used for this GroupKeyStore")
    }
    fn prepare_merge(
        &mut self,
        other: &mut Self,
        self_groups: usize,
        other_groups: usize,
    ) -> Self::MergeCtx;
    fn prepare_split_targets(
        &mut self,
        targets: &mut [AggHashTable<Self>],
        self_groups: usize,
    ) -> Vec<Self::MergeCtx>;
    fn eq_stored(&self, gid: usize, other: &Self, o_gid: usize, ctx: &Self::MergeCtx) -> bool;
    fn push_from_stored(&mut self, other: &Self, o_gid: usize, ctx: &Self::MergeCtx);
    fn finish_merge(&mut self, before: usize, after: usize, other: &Self, ctx: Self::MergeCtx);
    fn prepare_emit(&mut self) -> Self::EmitBacking;
    fn emit_keys(&self, start: usize, len: usize, backing: &Self::EmitBacking) -> Vec<Arc<Vector>>;
    fn allocated_key_bytes(&self, slabs: &mut SharedSlabs) -> usize;
}

/// Slot entries hold `u32` group IDs and `u32::MAX` marks an empty slot, so one
/// table assigns at most `u32::MAX` groups (IDs `0..u32::MAX`).
pub(crate) const MAX_GROUPS: usize = u32::MAX as usize;

/// Rejects a batch that could assign the empty-slot sentinel as a group ID.
/// `additional` is an upper bound on the groups the batch can insert.
pub(crate) fn check_group_capacity(
    num_groups: usize,
    additional: usize,
) -> exn::Result<(), crate::error::ExecError> {
    if num_groups.saturating_add(additional) > MAX_GROUPS {
        exn::bail!(crate::error::ExecError::new(
            goose_ir::ErrorCode::QuotaExceeded,
            format!(
                "Hash aggregation table holds {num_groups} groups; {additional} more would exceed \
                 the per-table limit of {MAX_GROUPS}"
            ),
        ));
    }
    Ok(())
}

/// Assigns the next dense group ID. Fallible batch entry points call
/// [`check_group_capacity`] first, so this never reaches the empty-slot sentinel.
#[inline(always)]
fn next_group_id(num_groups: &mut usize) -> u32 {
    let gid = u32::try_from(*num_groups)
        .ok()
        .filter(|&gid| gid != u32::MAX)
        .expect("group capacity is checked before insertion");
    *num_groups += 1;
    gid
}

/// Group hashes also route rows to exchange buckets (their low bits) and to radix
/// partitions (their high bits), so one table can receive keys that share both.
/// Folding the halves and multiplying carries every hash bit into the high
/// product bits that select the probe start, leaving the low ones for the tag.
#[inline(always)]
pub(super) fn slot_hash(hash: u64) -> u64 {
    (hash ^ (hash >> 32))
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .rotate_right(32)
}

pub(crate) struct AggHashTable<K: GroupKeyStore> {
    pub(super) slots: Vec<u32>,
    pub(super) hashes: Vec<u64>,
    pub(crate) num_groups: usize,
    pub(super) rehash_count: u64,
    pub(super) keys: K,
    pub(super) accs: ColumnarAccs,
}

impl<K: GroupKeyStore> AggHashTable<K> {
    pub(crate) fn approx_memory_bytes(&self) -> usize {
        let mut seen = SharedSlabs::default();
        self.approx_memory_bytes_dedup(&mut seen)
    }

    pub(crate) fn approx_memory_bytes_dedup(&self, seen_slabs: &mut SharedSlabs) -> usize {
        let slots_bytes = self
            .slots
            .capacity()
            .saturating_mul(std::mem::size_of::<u32>());
        let hashes_bytes = self
            .hashes
            .capacity()
            .saturating_mul(std::mem::size_of::<u64>());
        let keys_bytes = self.keys.allocated_key_bytes(seen_slabs);
        let accs_bytes = self.accs.approx_memory_bytes();
        slots_bytes
            .saturating_add(hashes_bytes)
            .saturating_add(keys_bytes)
            .saturating_add(accs_bytes)
    }

    pub(super) fn with_config(cfg: &K::Config, specs: Arc<Vec<AggSpec>>, init_cap: usize) -> Self {
        let cap = init_cap.max(16).next_power_of_two();
        Self {
            slots: vec![u32::MAX; cap],
            hashes: Vec::new(),
            num_groups: 0,
            rehash_count: 0,
            keys: K::new_store(cfg),
            accs: ColumnarAccs::grouped(specs),
        }
    }

    /// The value whose low bits select a group's home slot. Every probe and
    /// rehash of this table must derive both slot and tag from it.
    #[inline(always)]
    pub(super) fn slot_key(hash: u64) -> u64 {
        if K::MIX_SLOTS {
            slot_hash(hash)
        } else {
            hash
        }
    }

    // A group id always fits the current bucket mask at the table's load
    // factor. String keys use its remaining bits to reject a probe before
    // touching the out-of-line group hash or string descriptor.
    #[inline]
    fn slot_bits(mask: usize, key: u64) -> (u32, u32) {
        let ids = if K::TAG_SLOTS { mask as u32 } else { u32::MAX };
        (ids, (key >> 32) as u32 & !ids)
    }

    fn indexed_groups(&self) -> usize {
        self.num_groups - usize::from(self.keys.null_group().is_some())
    }

    /// See [`check_group_capacity`].
    pub(super) fn check_group_capacity(
        &self,
        additional: usize,
    ) -> exn::Result<(), crate::error::ExecError> {
        check_group_capacity(self.num_groups, additional)
    }

    pub(super) fn needs_slots(&self, additional: usize) -> bool {
        (self.indexed_groups() + additional) * 10 >= self.slots.len() * 7
    }

    pub(super) fn slot_target(&self, additional: usize) -> usize {
        ((self.indexed_groups() + additional) * 10 / 7 + 1).next_power_of_two()
    }

    pub(super) fn admit_groups(
        &mut self,
        additional: usize,
        charge: &mut crate::memory_pool::MemoryReservation,
    ) -> exn::Result<(), crate::error::ExecError> {
        self.check_group_capacity(additional)?;
        let target = self.slot_target(additional);
        if target > self.slots.len() {
            self.grow_slots(target, charge)?;
        }
        Ok(())
    }

    pub(super) fn contains_key(&self, hash: u64, matches: impl Fn(usize) -> bool) -> bool {
        let mask = self.slots.len() - 1;
        let key = Self::slot_key(hash);
        let (ids, tag) = Self::slot_bits(mask, key);
        let mut slot = key as usize & mask;
        loop {
            let entry = self.slots[slot];
            if entry == u32::MAX {
                return false;
            }
            let gid = (entry & ids) as usize;
            if entry & !ids == tag && (!K::CACHE_HASH || self.hashes[gid] == hash) && matches(gid) {
                return true;
            }
            slot = (slot + 1) & mask;
        }
    }

    fn grow_slots(
        &mut self,
        target: usize,
        retained: &mut crate::memory_pool::MemoryReservation,
    ) -> exn::Result<(), crate::error::ExecError> {
        let old_bytes = size_of_val(self.slots.as_slice());
        retained.try_grow(target * size_of::<u32>())?;
        self.rehash_to(target);
        retained.shrink(old_bytes);
        Ok(())
    }

    pub(super) fn rehash(&mut self) {
        self.rehash_to(self.slots.len() * 2);
    }

    fn rehash_to(&mut self, new_cap: usize) {
        self.rehash_count = self.rehash_count.saturating_add(1);
        let mask = new_cap - 1;
        let mut slots = vec![u32::MAX; new_cap];
        for group in 0..self.num_groups {
            if self.keys.null_group() == Some(group as u32) {
                continue;
            }
            let key = Self::slot_key(self.keys.hash_at(&self.hashes, group));
            let mut idx = key as usize & mask;
            while slots[idx] != u32::MAX {
                idx = (idx + 1) & mask;
            }
            slots[idx] = group as u32 | Self::slot_bits(mask, key).1;
        }
        self.slots = slots;
    }

    #[inline(always)]
    fn find_or_insert_by(
        &mut self,
        hash: u64,
        mut matches: impl FnMut(usize, &Self) -> bool,
        insert_key: impl FnOnce(&mut K),
    ) -> u32 {
        let mask = self.slots.len() - 1;
        let key = Self::slot_key(hash);
        let (ids, tag) = Self::slot_bits(mask, key);
        let mut idx = (key as usize) & mask;
        loop {
            let entry = self.slots[idx];
            if entry == u32::MAX {
                if self.needs_slots(1) {
                    self.rehash();
                    let new_mask = self.slots.len() - 1;
                    idx = (key as usize) & new_mask;
                    while self.slots[idx] != u32::MAX {
                        idx = (idx + 1) & new_mask;
                    }
                }
                let gid = next_group_id(&mut self.num_groups);
                insert_key(&mut self.keys);
                if K::CACHE_HASH {
                    self.hashes.push(hash);
                }
                self.accs.push_group();
                self.slots[idx] = gid | Self::slot_bits(self.slots.len() - 1, key).1;
                return gid;
            }
            let gid = entry & ids;
            if entry & !ids == tag && matches(gid as usize, self) {
                return gid;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline]
    fn find_or_insert_stored(
        &mut self,
        other: &K,
        o_gid: usize,
        hash: u64,
        ctx: &K::MergeCtx,
    ) -> u32 {
        if other.null_group() == Some(o_gid as u32) {
            return self.keys.find_or_insert_null(
                &mut self.num_groups,
                &mut self.hashes,
                &mut self.accs,
            );
        }
        self.find_or_insert_by(
            hash,
            |gid, table| {
                (!K::CACHE_HASH || table.hashes[gid] == hash)
                    && table.keys.eq_stored(gid, other, o_gid, ctx)
            },
            |keys| keys.push_from_stored(other, o_gid, ctx),
        )
    }

    pub(super) fn reserve_for_additional(&mut self, extra: usize) {
        if extra == 0 {
            return;
        }
        let target = ((self.num_groups + extra) * 10 / 7 + 1).next_power_of_two();
        if target > self.slots.len() {
            if self.num_groups == 0 {
                self.slots = vec![u32::MAX; target];
            } else {
                self.rehash_to(target);
            }
        }
        self.reserve_payload(extra);
    }

    fn reserve_payload(&mut self, extra: usize) {
        if K::CACHE_HASH {
            self.hashes.reserve(extra);
        }
        self.keys.reserve(extra);
        self.accs.reserve(extra);
    }

    pub(super) fn merge_from(
        &mut self,
        other: &mut Self,
        retained: &mut crate::memory_pool::MemoryReservation,
    ) -> exn::Result<(), crate::error::ExecError> {
        self.check_group_capacity(other.num_groups)?;
        let before = self.num_groups;
        let extra = other.num_groups.min(self.num_groups.max(64) / 2);
        let ctx = self
            .keys
            .prepare_merge(&mut other.keys, self.num_groups, other.num_groups);
        if retained.pool().is_some() {
            if self.needs_slots(other.num_groups) {
                // A donor has one row per group. Count misses before applying any partial states.
                let misses = (0..other.num_groups)
                    .filter(|&gid| {
                        if other.keys.null_group() == Some(gid as u32) {
                            return false;
                        }
                        let hash = other.keys.hash_at(&other.hashes, gid);
                        !self.contains_key(hash, |group| {
                            self.keys.eq_stored(group, &other.keys, gid, &ctx)
                        })
                    })
                    .count();
                if let Err(error) = self.admit_groups(misses, retained) {
                    self.keys.finish_merge(before, before, &other.keys, ctx);
                    return Err(error);
                }
            }
            self.reserve_payload(extra);
        } else {
            self.reserve_for_additional(extra);
        }
        for o_gid in 0..other.num_groups {
            let t_gid = self.find_or_insert_stored(
                &other.keys,
                o_gid,
                other.keys.hash_at(&other.hashes, o_gid),
                &ctx,
            );
            self.accs
                .merge_group_from(t_gid as usize, &other.accs, o_gid);
        }
        self.keys
            .finish_merge(before, self.num_groups, &other.keys, ctx);
        Ok(())
    }

    pub(super) fn split_into_partitions_nonempty(
        mut self,
        num_partitions: usize,
    ) -> Vec<(usize, Self)> {
        if self.num_groups == 0 {
            return Vec::new();
        }
        let p_mask = num_partitions - 1;
        let mut counts = vec![0usize; num_partitions];
        let null_group = self.keys.null_group();
        for o_gid in 0..self.num_groups {
            let p = if null_group == Some(o_gid as u32) {
                0
            } else {
                let h = self.keys.hash_at(&self.hashes, o_gid);
                ((h >> 48) as usize) & p_mask
            };
            counts[p] += 1;
        }
        let cfg = self.keys.config();
        let mut bucket_to_dense = vec![u32::MAX; num_partitions];
        let mut buckets = Vec::new();
        let mut parts = Vec::new();
        for (p, &count) in counts.iter().enumerate() {
            if count == 0 {
                continue;
            }
            let init_cap = (count * 10 / 7 + 1).next_power_of_two().max(16);
            bucket_to_dense[p] = parts.len() as u32;
            buckets.push(p);
            parts.push(Self::with_config(
                &cfg,
                Arc::clone(&self.accs.specs),
                init_cap,
            ));
        }
        let ctxs = self.keys.prepare_split_targets(&mut parts, self.num_groups);
        for o_gid in 0..self.num_groups {
            let h = self.keys.hash_at(&self.hashes, o_gid);
            let p = if null_group == Some(o_gid as u32) {
                0
            } else {
                ((h >> 48) as usize) & p_mask
            };
            let d = bucket_to_dense[p] as usize;
            let t_gid = parts[d].find_or_insert_stored(&self.keys, o_gid, h, &ctxs[d]);
            parts[d]
                .accs
                .merge_group_from(t_gid as usize, &self.accs, o_gid);
        }
        buckets.into_iter().zip(parts).collect()
    }

    pub(super) fn split_into_partitions(mut self, num_partitions: usize) -> Vec<Self> {
        let p_mask = num_partitions - 1;
        let cfg = self.keys.config();
        let per_part = (self.num_groups / num_partitions).max(16);
        let init_cap = (per_part * 10 / 7 + 1).next_power_of_two();
        let mut parts: Vec<Self> = (0..num_partitions)
            .map(|_| Self::with_config(&cfg, Arc::clone(&self.accs.specs), init_cap))
            .collect();
        let ctxs = self.keys.prepare_split_targets(&mut parts, self.num_groups);
        for o_gid in 0..self.num_groups {
            let h = self.keys.hash_at(&self.hashes, o_gid);
            let p = if self.keys.null_group() == Some(o_gid as u32) {
                0
            } else {
                ((h >> 48) as usize) & p_mask
            };
            let t_gid = parts[p].find_or_insert_stored(&self.keys, o_gid, h, &ctxs[p]);
            parts[p]
                .accs
                .merge_group_from(t_gid as usize, &self.accs, o_gid);
        }
        parts
    }

    /// Splits a single partition from an `old_partitions`-way table into
    /// `factor = new_partitions / old_partitions` finer sub-partitions using the next
    /// `log2(factor)` hash bits above `old_partitions - 1`.
    /// Each entry in partition `p` maps to sub-partition `sub` at global index `p + sub *
    /// old_partitions`, which is bit-identical to `((h >> 48) as usize) & (new_partitions -
    /// 1)`.
    pub(super) fn split_into_sub_partitions(
        mut self,
        old_partitions: usize,
        new_partitions: usize,
    ) -> Vec<Self> {
        debug_assert!(old_partitions.is_power_of_two());
        debug_assert!(new_partitions.is_power_of_two() && new_partitions > old_partitions);
        let factor = new_partitions / old_partitions;
        let shift = old_partitions.trailing_zeros();
        let sub_mask = factor - 1;
        let cfg = self.keys.config();
        if self.num_groups == 0 {
            return (0..factor)
                .map(|_| Self::with_config(&cfg, Arc::clone(&self.accs.specs), 16))
                .collect();
        }
        let per_part = (self.num_groups / factor).max(16);
        let init_cap = (per_part * 10 / 7 + 1).next_power_of_two();
        let mut parts: Vec<Self> = (0..factor)
            .map(|_| Self::with_config(&cfg, Arc::clone(&self.accs.specs), init_cap))
            .collect();
        let ctxs = self.keys.prepare_split_targets(&mut parts, self.num_groups);
        let null_group = self.keys.null_group();
        for o_gid in 0..self.num_groups {
            let h = self.keys.hash_at(&self.hashes, o_gid);
            let sub = if null_group == Some(o_gid as u32) {
                0
            } else {
                (((h >> 48) as usize) >> shift) & sub_mask
            };
            let t_gid = parts[sub].find_or_insert_stored(&self.keys, o_gid, h, &ctxs[sub]);
            parts[sub]
                .accs
                .merge_group_from(t_gid as usize, &self.accs, o_gid);
        }
        parts
    }

    pub(super) fn emit_batches_with(
        mut self,
        output_schema: &Arc<Schema>,
        mode: &HashAggMode,
        batch_size: usize,
        mut on_batch: impl FnMut(RowVector) -> exn::Result<(), crate::error::ExecError>,
    ) -> exn::Result<(), crate::error::ExecError> {
        let total = self.num_groups;
        if total == 0 {
            return Ok(());
        }
        let b_size = batch_size.max(1);
        let backing = self.keys.prepare_emit();
        let mut start = 0usize;
        while start < total {
            let len = (total - start).min(b_size);
            let mut cols = self.keys.emit_keys(start, len, &backing);
            cols.extend(self.accs.emit_columns(start, len, mode.clone())?);
            on_batch(
                RowVector::new_with_rows(Arc::clone(output_schema), cols, len)
                    .map_err(crate::error::ExecError::from_vector)?,
            )?;
            start += len;
        }
        Ok(())
    }

    pub(super) fn emit_batches(
        self,
        output_schema: &Arc<Schema>,
        mode: &HashAggMode,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, crate::error::ExecError> {
        self.emit_final_batches(output_schema, mode, batch_size, None)
    }

    pub(super) fn emit_final_batches(
        self,
        output_schema: &Arc<Schema>,
        mode: &HashAggMode,
        batch_size: usize,
        sink: Option<super::FinalGroupSink<'_>>,
    ) -> exn::Result<Vec<RowVector>, crate::error::ExecError> {
        let mut out = Vec::new();
        self.emit_batches_with(output_schema, mode, batch_size, |batch| {
            if let Some(consume) = sink {
                out.extend(consume(batch)?);
            } else {
                out.push(batch);
            }
            Ok(())
        })?;
        Ok(out)
    }
}

// ---- I64KeyStore -----------------------------------------------------------

pub(crate) struct I64KeyStore {
    key_type: DataType,
    keys: Vec<i64>,
    index_origin: i64,
    index: Vec<u32>,
    next_index_check: usize,
    null_group: Option<u32>,
}

impl I64KeyStore {
    fn refresh_index(&mut self) {
        let n = self.keys.len();
        if n < self.next_index_check {
            return;
        }
        self.next_index_check = n.saturating_mul(2);
        let mut bounds = None;
        let max_width = super::adaptive::TARGET_LOCAL_L2_BYTES / size_of::<u32>();
        for (g, &k) in self.keys.iter().enumerate() {
            if Some(g as u32) != self.null_group {
                let (lo, hi) = bounds.map_or((k, k), |(lo, hi): (i64, i64)| (lo.min(k), hi.max(k)));
                // Keys are append-only. Once their span exceeds the absolute
                // budget, no subsequent row can make this table dense enough.
                if hi.abs_diff(lo) >= max_width as u64 {
                    self.next_index_check = usize::MAX;
                    return;
                }
                bounds = Some((lo, hi));
            }
        }
        let Some((lo, hi)) = bounds else { return };
        let width = hi.abs_diff(lo) + 1;
        // A direct probe is useful when a small observed domain (including a
        // hash partition's share of it) fits the local table's cache budget.
        if width > n as u64 * 8 {
            return;
        }
        self.index.clear();
        self.index.resize(width as usize, u32::MAX);
        self.index_origin = lo;
        for (g, &k) in self.keys.iter().enumerate() {
            if Some(g as u32) != self.null_group {
                self.index[k.wrapping_sub(lo) as usize] = g as u32;
            }
        }
    }
    #[inline]
    fn index_slot(&self, key: i64) -> usize {
        usize::try_from(key.wrapping_sub(self.index_origin) as u64).unwrap_or(usize::MAX)
    }

    fn push_key(&mut self, key: i64) {
        let slot = self.index_slot(key);
        if let Some(g) = self.index.get_mut(slot) {
            *g = self.keys.len() as u32;
        }
        self.keys.push(key);
    }
}

impl GroupKeyStore for I64KeyStore {
    const SEPARATE_NULL: bool = true;
    fn equals_input(&self, group: usize, columns: &[Arc<Vector>], row: usize) -> bool {
        let (reader, row) = KeyColReader::cell(&columns[0], row);
        let bits = reader.word(row).expect("non-null integral key");
        let key = match self.key_type {
            DataType::Int8 => i64::from(bits as i8),
            DataType::Int16 => i64::from(bits as i16),
            DataType::Int32 | DataType::Date32 => i64::from(bits as i32),
            _ => bits as i64,
        };
        self.keys[group] == key
    }
    type Config = DataType;
    type EmitBacking = ();
    type MergeCtx = ();

    const CACHE_HASH: bool = false;
    fn hash_at(&self, _: &[u64], group: usize) -> u64 {
        goose_ir::hash::hash_u64(self.keys[group] as u64)
    }
    fn new_store(cfg: &DataType) -> Self {
        Self {
            key_type: cfg.clone(),
            keys: Vec::new(),
            index_origin: 0,
            index: Vec::new(),
            next_index_check: 64,
            null_group: None,
        }
    }

    fn allocated_key_bytes(&self, _slabs: &mut SharedSlabs) -> usize {
        self.keys.capacity() * size_of::<i64>() + self.index.capacity() * size_of::<u32>()
    }

    fn config(&self) -> DataType {
        self.key_type.clone()
    }

    fn reserve(&mut self, extra: usize) {
        self.keys.reserve(extra);
    }

    fn null_group(&self) -> Option<u32> {
        self.null_group
    }

    fn find_or_insert_null(
        &mut self,
        num_groups: &mut usize,
        _: &mut Vec<u64>,
        accs: &mut ColumnarAccs,
    ) -> u32 {
        if let Some(gid) = self.null_group {
            return gid;
        }
        let gid = next_group_id(num_groups);
        self.keys.push(0);
        accs.push_group();
        self.null_group = Some(gid);
        gid
    }

    fn prepare_merge(&mut self, _other: &mut Self, _sg: usize, _og: usize) {}

    fn prepare_split_targets(&mut self, targets: &mut [AggHashTable<Self>], _sg: usize) -> Vec<()> {
        vec![(); targets.len()]
    }

    #[inline]
    fn eq_stored(&self, gid: usize, other: &Self, o_gid: usize, _ctx: &()) -> bool {
        self.keys[gid] == other.keys[o_gid]
    }

    #[inline]
    fn push_from_stored(&mut self, other: &Self, o_gid: usize, _ctx: &()) {
        self.push_key(other.keys[o_gid]);
    }

    fn finish_merge(&mut self, _before: usize, _after: usize, _other: &Self, _ctx: ()) {}

    fn prepare_emit(&mut self) {}

    fn emit_keys(&self, start: usize, len: usize, _backing: &()) -> Vec<Arc<Vector>> {
        let keys = &self.keys[start..start + len];
        let nulls = null_group_bitmap(self.null_group, start, len);
        macro_rules! typed {
            ($variant:ident,$physical:ty) => {{
                let mut values = MutableBuffer::with_capacity(len);
                for &key in keys {
                    values.push(key as $physical);
                }
                FlatVector::$variant {
                    values: values.freeze(),
                    nulls,
                }
            }};
        }
        let flat = match self.key_type {
            DataType::Int8 => typed!(Int8, i8),
            DataType::Int16 => typed!(Int16, i16),
            DataType::Int32 => typed!(Int32, i32),
            DataType::Int64 => FlatVector::Int64 {
                values: AlignedBuffer::from_slice(keys),
                nulls,
            },
            DataType::UInt8 => typed!(UInt8, u8),
            DataType::UInt16 => typed!(UInt16, u16),
            DataType::UInt32 => typed!(UInt32, u32),
            DataType::UInt64 => typed!(UInt64, u64),
            DataType::Date32 => typed!(Date32, i32),
            DataType::TimestampMicros => FlatVector::TimestampMicros {
                values: AlignedBuffer::from_slice(keys),
                nulls,
            },
            _ => unreachable!("expected integral group key"),
        };
        vec![Arc::new(Vector::Flat(flat))]
    }
}

pub(super) fn integral_group_key(dt: &DataType) -> bool {
    dt.is_integer() || matches!(dt, DataType::Date32 | DataType::TimestampMicros)
}

pub(crate) type I64AggTable = AggHashTable<I64KeyStore>;

/// Inputs with a run of equal grouping keys share a lookup, including NULL.
/// Only IDs are reused. The accumulator still receives an ID for each active
/// row, in its original order. Nonadjacent occurrences use the table.
pub(super) fn integer_group_ids<K: Copy + Eq>(
    rows: impl ExactSizeIterator<Item = usize> + Clone,
    key: impl Fn(usize) -> K,
    mut lookup: impl FnMut(usize, K) -> u32,
    out: &mut Vec<u32>,
) {
    out.clear();
    out.reserve(rows.len());
    // Keep the ordinary probe loop for independent keys. A prefix sample chooses
    // the cheaper lookup path; actual key equality always determines reuse.
    let clustered =
        rows.len() >= 32 && crate::operators::has_clustered_prefix(rows.clone().map(&key));
    if !clustered {
        out.extend(rows.map(|r| lookup(r, key(r))));
        return;
    }
    let mut prev = None;
    let mut id = 0;
    for r in rows {
        let k = key(r);
        if prev != Some(k) {
            id = lookup(r, k);
            prev = Some(k);
        }
        out.push(id);
    }
}

impl I64AggTable {
    /// A cold key, including one further down a collision chain, can use the
    /// ordinary batch probe. The fast path only updates a known group's state.
    pub(super) fn primary_group(&self, key: i64, hash: u64) -> Option<usize> {
        let home = Self::slot_key(hash) as usize & (self.slots.len() - 1);
        let group = *self.slots.get(home)? as usize;
        (self.keys.keys.get(group) == Some(&key)).then_some(group)
    }

    pub(super) fn probe_integer_batch(
        &mut self,
        flat: &FlatVector,
        hashes: Option<&[u64]>,
        selected: &[usize],
        out: &mut Vec<u32>,
    ) {
        fn probe(
            table: &mut I64AggTable,
            key: impl Fn(usize) -> i64,
            valid: Option<&Bitmap>,
            hashes: Option<&[u64]>,
            rows: impl ExactSizeIterator<Item = usize> + Clone,
            out: &mut Vec<u32>,
        ) {
            // Partition routing already hashes every selected key. In a local
            // table or a compact radix piece, hash only keys that need a lookup.
            let hash = |r: usize, k: i64| {
                hashes.map_or_else(|| goose_ir::hash::hash_u64(k as u64), |h| h[r])
            };
            table.keys.refresh_index();
            if !table.keys.index.is_empty() {
                out.clear();
                out.reserve(rows.len());
                for r in rows {
                    let k = key(r);
                    let idx = table.keys.index_slot(k);
                    out.push(if valid.is_some_and(|b| !b.is_set(r)) {
                        table.find_or_insert_null()
                    } else if let Some(&g) = table.keys.index.get(idx).filter(|&&g| g != u32::MAX) {
                        g
                    } else {
                        table.find_or_insert(k, hash(r, k))
                    });
                }
                return;
            }
            if let Some(valid) = valid {
                integer_group_ids(
                    rows,
                    |r| valid.is_set(r).then(|| key(r)),
                    |r, k| match k {
                        Some(k) => table.find_or_insert(k, hash(r, k)),
                        None => table.find_or_insert_null(),
                    },
                    out,
                );
            } else {
                integer_group_ids(rows, key, |r, k| table.find_or_insert(k, hash(r, k)), out);
            }
        }
        macro_rules! typed {
            ($values:expr,$nulls:expr) => {{
                let keys = $values.as_slice();
                let valid = $nulls.as_ref();
                if selected.is_empty() {
                    probe(self, |r| keys[r] as i64, valid, hashes, 0..keys.len(), out);
                } else {
                    probe(
                        self,
                        |r| keys[r] as i64,
                        valid,
                        hashes,
                        selected.iter().copied(),
                        out,
                    );
                }
            }};
        }
        match flat {
            FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
                typed!(values, nulls)
            }
            FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
                typed!(values, nulls)
            }
            FlatVector::Int8 { values, nulls } => typed!(values, nulls),
            FlatVector::Int16 { values, nulls } => typed!(values, nulls),
            FlatVector::UInt8 { values, nulls } => typed!(values, nulls),
            FlatVector::UInt16 { values, nulls } => typed!(values, nulls),
            FlatVector::UInt32 { values, nulls } => typed!(values, nulls),
            FlatVector::UInt64 { values, nulls } => typed!(values, nulls),
            _ => unreachable!("integer group table received a noninteger key"),
        }
    }

    #[inline]
    pub(super) fn find_or_insert(&mut self, key: i64, hash: u64) -> u32 {
        self.find_or_insert_by(
            hash,
            |e, tbl| tbl.keys.keys[e] == key,
            |keys| keys.push_key(key),
        )
    }

    #[inline]
    pub(super) fn find_or_insert_null(&mut self) -> u32 {
        self.keys
            .find_or_insert_null(&mut self.num_groups, &mut self.hashes, &mut self.accs)
    }
}

// ---- Utf8KeyStore ----------------------------------------------------------

pub(crate) struct Utf8KeyStore {
    /// Identity of the dictionary whose hashes and group IDs occupy local probe scratch.
    pub(super) dictionary: Weak<Vector>,
    pub(super) views: Vec<StringView>,
    pub(super) arena: StringArena,
    null_group: Option<u32>,
}

impl GroupKeyStore for Utf8KeyStore {
    const SEPARATE_NULL: bool = true;
    fn equals_input(&self, group: usize, columns: &[Arc<Vector>], row: usize) -> bool {
        let (reader, row) = KeyColReader::cell(&columns[0], row);
        match &reader {
            KeyColReader::Utf8 { views, buffers, .. } => {
                eq_stored_str_view(self.views[group], &self.arena, views[row], buffers)
            }
            KeyColReader::Const(ScalarValue::Utf8(s)) => {
                stored_view_bytes(&self.views[group], &self.arena) == s.as_bytes()
            }
            _ => unreachable!("Utf8 table requires a non-null Utf8 key"),
        }
    }
    const TAG_SLOTS: bool = true;

    type Config = ();
    type EmitBacking = Arc<Vec<StringBuffer>>;
    type MergeCtx = (u32, usize);

    fn new_store(_cfg: &()) -> Self {
        Self {
            dictionary: Weak::new(),
            views: Vec::new(),
            arena: StringArena::default(),
            null_group: None,
        }
    }

    fn allocated_key_bytes(&self, slabs: &mut SharedSlabs) -> usize {
        self.views.capacity() * size_of::<StringView>() + self.arena.allocated_bytes(slabs)
    }

    fn config(&self) {}

    fn reserve(&mut self, extra: usize) {
        self.views.reserve(extra);
    }

    fn null_group(&self) -> Option<u32> {
        self.null_group
    }

    fn find_or_insert_null(
        &mut self,
        num_groups: &mut usize,
        hashes: &mut Vec<u64>,
        accs: &mut ColumnarAccs,
    ) -> u32 {
        if let Some(gid) = self.null_group {
            return gid;
        }
        let gid = next_group_id(num_groups);
        self.views.push(StringView::default());
        hashes.push(0);
        accs.push_group();
        self.null_group = Some(gid);
        gid
    }

    fn prepare_merge(&mut self, other: &mut Self, _sg: usize, _og: usize) -> (u32, usize) {
        other.arena.seal();
        self.arena.adopt(&other.arena)
    }

    fn prepare_split_targets(
        &mut self,
        targets: &mut [AggHashTable<Self>],
        _sg: usize,
    ) -> Vec<(u32, usize)> {
        self.arena.seal();
        targets
            .iter_mut()
            .map(|p| {
                let prev = p.keys.arena.buffers.len();
                (p.keys.arena.adopt_for_split(&self.arena), prev)
            })
            .collect()
    }

    #[inline]
    fn eq_stored(&self, gid: usize, other: &Self, o_gid: usize, _ctx: &(u32, usize)) -> bool {
        let sa = self.views[gid];
        let sb = other.views[o_gid];
        if sa.len != sb.len || sa.prefix_bytes() != sb.prefix_bytes() {
            return false;
        }
        if sa.is_inline() {
            sa.eq_inline(&sb)
        } else {
            let a = stored_view_bytes(&sa, &self.arena);
            let b = stored_view_bytes(&sb, &other.arena);
            a.as_ptr() == b.as_ptr() || a == b
        }
    }

    #[inline]
    fn push_from_stored(&mut self, other: &Self, o_gid: usize, &(base, _): &(u32, usize)) {
        self.views.push(rebase(other.views[o_gid], base));
    }

    fn finish_merge(
        &mut self,
        before: usize,
        after: usize,
        _other: &Self,
        (_base, prev_len): (u32, usize),
    ) {
        if after == before {
            self.arena.rollback_adoption(prev_len);
        }
    }

    fn prepare_emit(&mut self) -> Arc<Vec<StringBuffer>> {
        self.arena.finish()
    }

    fn emit_keys(
        &self,
        start: usize,
        len: usize,
        backing: &Arc<Vec<StringBuffer>>,
    ) -> Vec<Arc<Vector>> {
        let nulls = null_group_bitmap(self.null_group, start, len);
        vec![Arc::new(Vector::Flat(FlatVector::Utf8 {
            views: AlignedBuffer::from_slice(&self.views[start..start + len]),
            buffers: Arc::clone(backing),
            nulls,
        }))]
    }
}

pub(crate) type Utf8AggTable = AggHashTable<Utf8KeyStore>;

impl Utf8AggTable {
    #[cfg(test)]
    pub(super) fn new(specs: Arc<Vec<AggSpec>>, init_cap: usize) -> Self {
        Self::with_config(&(), specs, init_cap)
    }

    /// Resolve a dense batch against a small established set of inline keys. A
    /// collision, new key, or external value falls back to the ordinary hash table.
    pub(super) fn try_inline_groups(&self, input: &[StringView], groups: &mut Vec<u32>) -> bool {
        const SLOTS: usize = 64;
        if self.num_groups == 0 || self.num_groups > SLOTS / 2 || input.len() < SLOTS {
            return false;
        }
        let slot = |v: StringView| {
            let tail = v.payload_u64_le();
            let tag = v.prefix_u32_le() ^ tail as u32 ^ (tail >> 32) as u32;
            goose_ir::hash::hash_u64(u64::from(tag)) as usize & (SLOTS - 1)
        };
        let mut cache = [(StringView::default(), u32::MAX); SLOTS];
        for (group, &view) in self.keys.views.iter().enumerate() {
            if self.keys.null_group == Some(group as u32) {
                continue;
            }
            let entry = &mut cache[slot(view)];
            if !view.is_inline() || entry.1 != u32::MAX {
                return false;
            }
            *entry = (view, group as u32);
        }
        groups.clear();
        groups.reserve(input.len());
        for &view in input {
            let (stored, group) = cache[slot(view)];
            if group == u32::MAX || stored.len != view.len || !stored.eq_inline(&view) {
                return false;
            }
            groups.push(group);
        }
        true
    }

    #[cfg(test)]
    #[inline]
    pub(super) fn find_or_insert_view(
        &mut self,
        input: StringView,
        input_buffers: &[StringBuffer],
        hash: u64,
    ) -> u32 {
        self.find_or_insert_view_with_base(input, input_buffers, None, hash)
    }

    #[inline]
    pub(super) fn find_or_insert_view_with_base(
        &mut self,
        input: StringView,
        input_buffers: &[StringBuffer],
        adopted_base: Option<u32>,
        hash: u64,
    ) -> u32 {
        self.find_or_insert_by(
            hash,
            |e, tbl| {
                tbl.hashes[e] == hash
                    && eq_stored_str_view(tbl.keys.views[e], &tbl.keys.arena, input, input_buffers)
            },
            |keys| {
                let stored =
                    store_str_view_with_base(input, input_buffers, adopted_base, &mut keys.arena);
                keys.views.push(stored);
            },
        )
    }

    #[inline]
    pub(super) fn find_or_insert_null(&mut self) -> u32 {
        self.keys
            .find_or_insert_null(&mut self.num_groups, &mut self.hashes, &mut self.accs)
    }

    pub(super) fn probe_utf8_batch(
        &mut self,
        flat: &FlatVector,
        hashes: &[u64],
        selected: Option<&[usize]>,
        check_nulls: bool,
        headroom: usize,
        out: &mut Vec<u32>,
    ) {
        #[inline(always)]
        fn probe(
            table: &mut Utf8AggTable,
            buffers: &[StringBuffer],
            nulls: Option<&Bitmap>,
            hashes: &[u64],
            base: Option<u32>,
            rows: impl ExactSizeIterator<Item = (usize, StringView)>,
            out: &mut Vec<u32>,
        ) {
            out.clear();
            out.reserve(rows.len());
            match nulls {
                None => {
                    for (r, v) in rows {
                        out.push(table.find_or_insert_view_with_base(v, buffers, base, hashes[r]));
                    }
                }
                Some(bm) => {
                    for (r, v) in rows {
                        out.push(if bm.is_set(r) {
                            table.find_or_insert_view_with_base(v, buffers, base, hashes[r])
                        } else {
                            table.find_or_insert_null()
                        });
                    }
                }
            }
        }
        let FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } = flat
        else {
            unreachable!()
        };
        let views = views.as_slice();
        let nulls = nulls.as_ref().filter(|_| check_nulls);
        let base = self.keys.arena.prepare_shared_input(buffers, headroom);
        match selected {
            None => probe(
                self,
                buffers,
                nulls,
                hashes,
                base,
                views.iter().copied().enumerate(),
                out,
            ),
            Some(rows) => probe(
                self,
                buffers,
                nulls,
                hashes,
                base,
                rows.iter().map(|&r| (r, views[r])),
                out,
            ),
        }
    }
}

// ---- RowKeyStore (multi-column + packed fixed-width fast path) -------------

pub(crate) struct RowKeyStore {
    pub(super) dictionaries: [Weak<Vector>; 2],
    pub(super) pair_groups: Vec<u32>,
    pub(super) short_pairs: Option<Box<super::probe::ShortPairs>>,
    pub(super) key_cols: Vec<StoredKeyCol>,
    pub(super) key_types: Vec<DataType>,
    pub(super) compare_order: Vec<usize>,
    pub(super) packed: Option<packed::Packed>,
    pub(super) batch_scratch: Option<packed::Packed>,
}

impl RowKeyStore {
    fn adopt_keys(&mut self, other: &mut Self) -> (Vec<u32>, Vec<usize>) {
        let mut bases = Vec::with_capacity(self.key_cols.len());
        let mut prev_lens = Vec::with_capacity(self.key_cols.len());
        for (dst, src) in self.key_cols.iter_mut().zip(&mut other.key_cols) {
            match (dst, src) {
                (StoredKeyCol::Bytes { arena: a, .. }, StoredKeyCol::Bytes { arena: b, .. }) => {
                    b.seal();
                    let (base, prev_len) = a.adopt(b);
                    bases.push(base);
                    prev_lens.push(prev_len);
                }
                _ => {
                    bases.push(0);
                    prev_lens.push(0);
                }
            }
        }
        (bases, prev_lens)
    }

    fn adopt_keys_for_split(&mut self, other: &mut Self) -> Vec<u32> {
        self.key_cols
            .iter_mut()
            .zip(&mut other.key_cols)
            .map(|(dst, src)| match (dst, src) {
                (StoredKeyCol::Bytes { arena: a, .. }, StoredKeyCol::Bytes { arena: b, .. }) => {
                    b.seal();
                    a.adopt_for_split(b)
                }
                _ => 0,
            })
            .collect()
    }

    pub(super) fn prepare_batch_readers(&mut self, readers: &[KeyColReader<'_>], headroom: usize) {
        for (col, reader) in self.key_cols.iter_mut().zip(readers) {
            if let (StoredKeyCol::Bytes { arena, .. }, KeyColReader::Utf8 { buffers, .. }) =
                (col, reader)
            {
                arena.prepare_shared_input(buffers, headroom);
            }
        }
    }
}

pub(crate) struct RowMergeCtx {
    bases: Vec<u32>,
    prev_lens: Vec<usize>,
    packed: bool,
}

impl GroupKeyStore for RowKeyStore {
    fn equals_input(&self, group: usize, columns: &[Arc<Vector>], row: usize) -> bool {
        self.compare_order.iter().all(|&i| {
            let (reader, pos) = KeyColReader::cell(&columns[i], row);
            self.key_cols[i].eq_reader(group, &reader, pos)
        })
    }
    fn static_packed_layout(&self) -> Option<super::packed::Layout> {
        super::packed::Layout::static_fixed(&self.key_types)
    }
    type Config = Vec<DataType>;
    type EmitBacking = Vec<Arc<Vec<StringBuffer>>>;
    type MergeCtx = RowMergeCtx;

    fn new_store(key_types: &Vec<DataType>) -> Self {
        let mut compare_order: Vec<_> = (0..key_types.len()).collect();
        compare_order.sort_by_key(|&i| matches!(key_types[i], DataType::Utf8 | DataType::Variant));
        let key_cols = key_types.iter().map(StoredKeyCol::new).collect();
        Self {
            dictionaries: Default::default(),
            pair_groups: Vec::new(),
            short_pairs: None,
            key_cols,
            key_types: key_types.clone(),
            compare_order,
            packed: None,
            batch_scratch: None,
        }
    }

    fn allocated_key_bytes(&self, slabs: &mut SharedSlabs) -> usize {
        let column_bytes = self
            .key_cols
            .iter()
            .map(|col| match col {
                StoredKeyCol::Fixed { values, .. } => values.allocated_bytes(),
                StoredKeyCol::Bytes {
                    views,
                    arena,
                    nulls,
                    ..
                } => {
                    views.capacity() * size_of::<StringView>()
                        + arena.allocated_bytes(slabs)
                        + nulls.capacity()
                }
            })
            .sum::<usize>();
        column_bytes
            + self.short_pairs.as_deref().map_or(0, size_of_val)
            + self.pair_groups.capacity() * size_of::<u32>()
            + self
                .packed
                .iter()
                .chain(&self.batch_scratch)
                .map(packed::Packed::allocated_bytes)
                .sum::<usize>()
    }

    fn config(&self) -> Vec<DataType> {
        self.key_types.clone()
    }

    fn reserve(&mut self, extra: usize) {
        for col in &mut self.key_cols {
            col.reserve(extra);
        }
        if let Some(p) = &mut self.packed {
            p.reserve(extra);
        }
    }

    fn prepare_merge(
        &mut self,
        other: &mut Self,
        self_groups: usize,
        other_groups: usize,
    ) -> RowMergeCtx {
        let (bases, prev_lens) = self.adopt_keys(other);
        let packed = self
            .packed
            .as_ref()
            .zip(other.packed.as_ref())
            .is_some_and(|(a, b)| {
                a.compatible(b) && a.len() == self_groups && b.len() == other_groups
            });
        RowMergeCtx {
            bases,
            prev_lens,
            packed,
        }
    }

    fn prepare_split_targets(
        &mut self,
        targets: &mut [AggHashTable<Self>],
        self_groups: usize,
    ) -> Vec<RowMergeCtx> {
        let packed_ref = self.packed.as_ref().filter(|p| p.len() == self_groups);
        for part in targets.iter_mut() {
            part.keys.packed = packed_ref.map(packed::Packed::empty_like);
        }
        let packed = packed_ref.is_some();
        targets
            .iter_mut()
            .map(|p| RowMergeCtx {
                bases: p.keys.adopt_keys_for_split(self),
                prev_lens: Vec::new(),
                packed,
            })
            .collect()
    }

    #[inline]
    fn eq_stored(&self, gid: usize, other: &Self, o_gid: usize, ctx: &RowMergeCtx) -> bool {
        if ctx.packed {
            return self
                .packed
                .as_ref()
                .unwrap()
                .equal(gid, other.packed.as_ref().unwrap(), o_gid);
        }
        self.compare_order
            .iter()
            .all(|&i| self.key_cols[i].eq_stored(gid, &other.key_cols[i], o_gid))
    }

    #[inline]
    fn push_from_stored(&mut self, other: &Self, o_gid: usize, ctx: &RowMergeCtx) {
        for ((dst_col, src_col), &base) in self
            .key_cols
            .iter_mut()
            .zip(&other.key_cols)
            .zip(&ctx.bases)
        {
            dst_col.push_from_stored(src_col, o_gid, base);
        }
        if ctx.packed {
            self.packed
                .as_mut()
                .unwrap()
                .push_from(other.packed.as_ref().unwrap(), o_gid);
        }
    }

    fn finish_merge(&mut self, before: usize, after: usize, _other: &Self, ctx: RowMergeCtx) {
        if after == before {
            for (dst, prev_len) in self.key_cols.iter_mut().zip(ctx.prev_lens) {
                if let StoredKeyCol::Bytes { arena: dst, .. } = dst {
                    dst.rollback_adoption(prev_len);
                }
            }
        }
    }

    fn prepare_emit(&mut self) -> Vec<Arc<Vec<StringBuffer>>> {
        let empty = Arc::new(Vec::new());
        self.key_cols
            .iter_mut()
            .map(|col| match col {
                StoredKeyCol::Bytes { arena, .. } => arena.finish(),
                _ => Arc::clone(&empty),
            })
            .collect()
    }

    fn emit_keys(
        &self,
        start: usize,
        len: usize,
        backing: &Vec<Arc<Vec<StringBuffer>>>,
    ) -> Vec<Arc<Vector>> {
        self.key_cols
            .iter()
            .zip(backing)
            .map(|(col, bufs)| Arc::new(col.emit_slice(start, len, bufs)))
            .collect()
    }
}

pub(crate) type GenericAggTable = AggHashTable<RowKeyStore>;

impl GenericAggTable {
    #[cfg(test)]
    pub(super) fn new(key_types: Vec<DataType>, specs: Arc<Vec<AggSpec>>, init_cap: usize) -> Self {
        Self::with_config(&key_types, specs, init_cap)
    }

    pub(crate) fn for_set(schema: &Schema) -> Self {
        Self::with_config(
            &schema
                .fields
                .iter()
                .map(|f| f.data_type.clone())
                .collect::<Vec<_>>(),
            Arc::new(vec![]),
            16,
        )
    }

    pub(crate) fn visit_set_keys<const INSERT: bool>(
        &mut self,
        batch: &RowVector,
        rows: &[u32],
        hashes: &[u64],
        mut visit: impl FnMut(u32, Option<usize>),
    ) {
        let keys: Vec<_> = batch
            .columns
            .iter()
            .map(|v| ResolvedKeyVec::from_vector(v))
            .collect();
        let readers: Vec<_> = keys.iter().map(ResolvedKeyVec::as_reader).collect();
        for &row in rows {
            let r = row as usize;
            let group = if INSERT {
                Some(self.find_or_insert_row(&readers, r, hashes[r]) as usize)
            } else {
                let slot = self.probe_slot(&readers, r, hashes[r]);
                let gid = self.slots[slot];
                (gid != u32::MAX).then_some(gid as usize)
            };
            visit(row, group);
        }
    }

    /// On repeated generic composite-key probes, let the index grow one
    /// capacity class ahead of the ordinary 70% insertion threshold.
    /// Charge the entire replacement while the old array is still live.
    /// Leave the net growth in the retained driver charge until state reconciliation.
    /// A denied reservation leaves the ordinary insertion policy in effect.
    pub(super) fn reserve_probe_slots(
        &mut self,
        retained: Option<&mut crate::memory_pool::MemoryReservation>,
    ) {
        if self.num_groups < self.slots.len().saturating_mul(7).div_ceil(20) {
            return;
        }
        let Some(retained) = retained else {
            return;
        };
        let _ = self.grow_slots(self.slots.len() * 2, retained);
    }

    #[inline(always)]
    fn row_eq_readers(&self, gid: usize, readers: &[KeyColReader<'_>], row: usize) -> bool {
        self.keys
            .compare_order
            .iter()
            .all(|&i| self.keys.key_cols[i].eq_reader(gid, &readers[i], row))
    }

    #[inline(always)]
    pub(super) fn find_or_insert_row(
        &mut self,
        readers: &[KeyColReader<'_>],
        row: usize,
        hash: u64,
    ) -> u32 {
        let mut slot = self.probe_slot(readers, row, hash);
        if self.slots[slot] != u32::MAX {
            return self.slots[slot];
        }
        if self.needs_slots(1) {
            self.rehash();
            slot = self.probe_slot(readers, row, hash);
        }
        self.insert_row_at(slot, readers, row, hash)
    }

    #[inline]
    pub(super) fn insert_row_at(
        &mut self,
        slot: usize,
        readers: &[KeyColReader<'_>],
        row: usize,
        hash: u64,
    ) -> u32 {
        for (col, r) in self.keys.key_cols.iter_mut().zip(readers) {
            col.push_from_reader(r, row);
        }
        self.insert_group_at(slot, hash)
    }

    #[inline]
    pub(super) fn insert_group_at(&mut self, slot: usize, hash: u64) -> u32 {
        let gid = next_group_id(&mut self.num_groups);
        self.hashes.push(hash);
        self.accs.push_group();
        self.slots[slot] = gid;
        gid
    }

    #[inline]
    pub(super) fn probe_slot(&self, readers: &[KeyColReader<'_>], row: usize, hash: u64) -> usize {
        let mask = self.slots.len() - 1;
        let mut idx = (Self::slot_key(hash) as usize) & mask;
        loop {
            let entry = self.slots[idx];
            if entry == u32::MAX
                || (self.hashes[entry as usize] == hash
                    && self.row_eq_readers(entry as usize, readers, row))
            {
                return idx;
            }
            idx = (idx + 1) & mask;
        }
    }
}

#[cfg(test)]
mod large_slab_tests {
    use super::*;

    #[test]
    fn substantial_first_batch_reuses_a_large_slab_after_observed_inserts() {
        let size = MAX_ADOPTED_INPUT_SLAB_BYTES * 2;
        let bytes = Arc::new(vec![b'a'; size]);
        let input = Arc::new(vec![StringBuffer::Owned(bytes.clone())]);
        let mut arena = StringArena::default();
        assert!(arena.prepare_shared_input(&input, usize::MAX).is_none());
        let first = StringView::new_out_of_line(&bytes[..size / 4], 0, 0);
        let copied = store_str_view_with_base(first, &input, None, &mut arena);
        let next = StringView::new_out_of_line(&bytes[size / 4..], 0, (size / 4) as u32);
        let reused = store_str_view_with_base(next, &input, None, &mut arena);
        assert_ne!(stored_view_bytes(&copied, &arena).as_ptr(), bytes.as_ptr());
        assert_eq!(
            stored_view_bytes(&reused, &arena).as_ptr(),
            bytes[size / 4..].as_ptr()
        );

        let mut copied = StringArena::default();
        let text = vec![b'b'; 600 * 1024];
        let a = store_str_bytes(&text, &mut copied);
        let b = store_str_bytes(&text, &mut copied);
        assert_ne!(a.out_of_line_loc().0, b.out_of_line_loc().0);
        assert_eq!(
            stored_view_bytes(&a, &copied),
            stored_view_bytes(&b, &copied)
        );
    }

    #[test]
    fn large_recurring_slab_adoption_requires_live_keys_and_headroom() {
        let size = MAX_ADOPTED_INPUT_SLAB_BYTES + 4096;
        let bytes = Arc::new(vec![b'x'; size]);
        let input = Arc::new(vec![StringBuffer::Owned(bytes.clone())]);
        let mut arena = StringArena::default();
        assert!(arena.prepare_shared_input(&input, usize::MAX).is_none());
        assert!(arena.prepare_shared_input(&input, usize::MAX).is_none());
        let first = StringView::new_out_of_line(&bytes[..size / 2], 0, 0);
        let copied = store_str_view_with_base(first, &input, None, &mut arena);
        assert!(arena.prepare_shared_input(&input, size - 1).is_none());
        let base = arena.prepare_shared_input(&input, size).unwrap();
        let last = StringView::new_out_of_line(&bytes[size / 2..], 0, (size / 2) as u32);
        let retained = store_str_view_with_base(last, &input, Some(base), &mut arena);
        assert_eq!(stored_view_bytes(&copied, &arena), &bytes[..size / 2]);
        assert_eq!(
            stored_view_bytes(&retained, &arena).as_ptr(),
            bytes[size / 2..].as_ptr()
        );
        let unrelated = Arc::new(vec![StringBuffer::Owned(Arc::new(vec![0; size]))]);
        assert!(arena.prepare_shared_input(&unrelated, usize::MAX).is_none());
        assert!(arena.prepare_shared_input(&unrelated, usize::MAX).is_none());
    }
}

#[cfg(test)]
mod group_id_tests {
    use super::*;

    #[test]
    fn group_capacity_rejects_the_empty_slot_sentinel_before_insertion() {
        assert!(check_group_capacity(MAX_GROUPS - 1, 1).is_ok());
        let error = check_group_capacity(MAX_GROUPS - 1, 2).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::QuotaExceeded);
        assert!(check_group_capacity(MAX_GROUPS, 1).is_err());
        assert!(check_group_capacity(usize::MAX, usize::MAX).is_err());

        let mut groups = MAX_GROUPS - 1;
        assert_eq!(next_group_id(&mut groups), u32::MAX - 1);
        assert_eq!(groups, MAX_GROUPS);
        let mut full = MAX_GROUPS;
        let insert = std::panic::catch_unwind(move || next_group_id(&mut full));
        assert!(insert.is_err(), "group u32::MAX must never be assigned");
    }
}

#[cfg(test)]
mod slot_hash_tests {
    use super::*;

    /// Mean distance from each group's home slot to the slot holding it.
    fn mean_probe_length<K: GroupKeyStore>(
        table: &AggHashTable<K>,
        hash: impl Fn(usize) -> u64,
    ) -> f64 {
        let mask = table.slots.len() - 1;
        let ids = if K::TAG_SLOTS { mask as u32 } else { u32::MAX };
        let mut total = 0;
        for (slot, &entry) in table.slots.iter().enumerate() {
            if entry != u32::MAX {
                let home =
                    AggHashTable::<K>::slot_key(hash((entry & ids) as usize)) as usize & mask;
                total += slot.wrapping_sub(home) & mask;
            }
        }
        total as f64 / table.num_groups as f64
    }

    #[test]
    fn keys_sharing_exchange_bucket_bits_spread_across_home_slots() {
        // A 64-bucket exchange routes on the low six hash bits, so one worker
        // can receive only keys that agree on them.
        let keys: Vec<i64> = (0..)
            .filter(|&k: &i64| goose_ir::hash::hash_u64(k as u64) & 63 == 0)
            .take(10_000)
            .collect();
        let mut table = I64AggTable::with_config(&DataType::Int64, Arc::new(vec![]), 16);
        for (gid, &k) in keys.iter().enumerate() {
            let hash = goose_ir::hash::hash_u64(k as u64);
            assert_eq!(table.find_or_insert(k, hash), gid as u32);
        }
        for (gid, &k) in keys.iter().enumerate() {
            let hash = goose_ir::hash::hash_u64(k as u64);
            assert_eq!(table.find_or_insert(k, hash), gid as u32);
        }
        assert_eq!(table.num_groups, keys.len());
        let mask = table.slots.len() - 1;
        let homes: goose_ir::hash::TableSet<usize> = keys
            .iter()
            .map(|&k| slot_hash(goose_ir::hash::hash_u64(k as u64)) as usize & mask)
            .collect();
        // The raw low bits would leave at most one home slot in 64 reachable.
        assert!(
            homes.len() > keys.len() / 2,
            "{} distinct homes",
            homes.len()
        );
        let mean = mean_probe_length(&table, |gid| goose_ir::hash::hash_u64(keys[gid] as u64));
        assert!(mean < 2.0, "mean probe length {mean}");

        // String keys also derive their slot tags from the mixed hash.
        let mut strings = Utf8AggTable::new(Arc::new(vec![]), 16);
        let names: Vec<String> = (0..).map(|i| format!("key-{i}")).take(4096).collect();
        let hash = |gid: usize| goose_ir::hash::hash_u64(gid as u64) << 6;
        for _ in 0..2 {
            for (gid, name) in names.iter().enumerate() {
                let view = StringView::new_inline(name.as_bytes());
                let found = strings.find_or_insert_view(view, &[], hash(gid));
                assert_eq!(found, gid as u32);
            }
        }
        assert!(mean_probe_length(&strings, hash) < 2.0);
    }
}
