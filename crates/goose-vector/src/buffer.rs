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

use std::alloc::Layout;
use std::alloc::alloc;
use std::alloc::alloc_zeroed;
use std::alloc::dealloc;
use std::alloc::handle_alloc_error;
use std::ops::Deref;
use std::ops::DerefMut;
use std::ptr::NonNull;
use std::sync::Arc;

pub const CACHE_LINE_ALIGN: usize = 64;

struct RawAligned<T: Copy> {
    ptr: NonNull<T>,
    cap: usize,
    layout: Layout,
}

// SAFETY: `RawAligned<T>` owns its heap allocation exclusively (shared only via `Arc` once frozen)
// and transfers/shares `T` values subject to `T: Send`/`T: Sync`.
unsafe impl<T: Copy + Send> Send for RawAligned<T> {}
unsafe impl<T: Copy + Sync> Sync for RawAligned<T> {}

impl<T: Copy> RawAligned<T> {
    fn layout_for(cap: usize) -> Option<Layout> {
        let elem_size = std::mem::size_of::<T>();
        if cap == 0 || elem_size == 0 {
            return None;
        }
        let size = cap
            .checked_mul(elem_size)
            .expect("AlignedBuffer size overflow");
        let align = CACHE_LINE_ALIGN.max(std::mem::align_of::<T>());
        Some(Layout::from_size_align(size, align).expect("Invalid AlignedBuffer layout"))
    }

    fn alloc(cap: usize) -> Self {
        match Self::layout_for(cap) {
            None => Self {
                ptr: NonNull::dangling(),
                cap,
                layout: Layout::new::<u8>(),
            },
            Some(layout) => {
                // SAFETY: `layout` has non-zero size (`cap > 0` and `size_of::<T>() > 0`) and
                // valid power-of-two alignment from `Layout::from_size_align`.
                let raw = unsafe { alloc(layout) };
                let ptr = NonNull::new(raw as *mut T).unwrap_or_else(|| handle_alloc_error(layout));
                Self { ptr, cap, layout }
            }
        }
    }

    fn alloc_zeroed(cap: usize) -> Self {
        match Self::layout_for(cap) {
            None => Self {
                ptr: NonNull::dangling(),
                cap,
                layout: Layout::new::<u8>(),
            },
            Some(layout) => {
                // SAFETY: `layout` has non-zero size and valid power-of-two alignment.
                let raw = unsafe { alloc_zeroed(layout) };
                let ptr = NonNull::new(raw as *mut T).unwrap_or_else(|| handle_alloc_error(layout));
                Self { ptr, cap, layout }
            }
        }
    }
}

impl<T: Copy> Drop for RawAligned<T> {
    fn drop(&mut self) {
        if self.cap > 0 && std::mem::size_of::<T>() > 0 {
            // SAFETY: `self.ptr` was allocated by `std::alloc::alloc(self.layout)` with the exact
            // same layout, and `T: Copy` requires no per-element destructors.
            unsafe {
                dealloc(self.ptr.as_ptr() as *mut u8, self.layout);
            }
        }
    }
}

/// Mutable 64-byte-aligned byte slab that can be populated directly (e.g., via `lz4_flex`
/// decompression or frame encoding) and frozen into an immutable [`AlignedSlab`] with zero copy.
pub struct MutableAlignedSlab {
    raw: RawAligned<u8>,
    len: usize,
}

impl From<MutableBuffer<u8>> for MutableAlignedSlab {
    fn from(bytes: MutableBuffer<u8>) -> Self {
        Self {
            raw: bytes.raw,
            len: bytes.len,
        }
    }
}

impl MutableAlignedSlab {
    pub fn zeroed(len: usize) -> Self {
        Self {
            raw: RawAligned::alloc_zeroed(len),
            len,
        }
    }

    pub fn from_slice(src: &[u8]) -> Self {
        if src.is_empty() {
            return Self::zeroed(0);
        }
        let raw = RawAligned::<u8>::alloc(src.len());
        // SAFETY: `raw` owns `src.len()` uninitialized bytes disjoint from `src`.
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), raw.ptr.as_ptr(), src.len());
        }
        Self {
            raw,
            len: src.len(),
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn as_slice(&self) -> &[u8] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `self.len <= self.raw.cap` and bytes `[0..self.len]` are initialized.
        unsafe { std::slice::from_raw_parts(self.raw.ptr.as_ptr(), self.len) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        if self.len == 0 {
            return &mut [];
        }
        // SAFETY: `&mut self` guarantees exclusive access and bytes `[0..self.len]` are
        // initialized.
        unsafe { std::slice::from_raw_parts_mut(self.raw.ptr.as_ptr(), self.len) }
    }

    pub fn freeze(self) -> AlignedSlab {
        AlignedSlab {
            raw: Arc::new(self.raw),
            len: self.len,
        }
    }
}

/// Immutable, reference-counted 64-byte-aligned byte slab supporting zero-copy mounting of
/// multiple typed [`AlignedBuffer<T>`] columns from a single `GooseFrame`.
#[derive(Clone)]
pub struct AlignedSlab {
    raw: Arc<RawAligned<u8>>,
    len: usize,
}

impl AlignedSlab {
    pub fn empty() -> Self {
        Self {
            raw: Arc::new(RawAligned::alloc(0)),
            len: 0,
        }
    }

    pub fn from_slice(src: &[u8]) -> Self {
        MutableAlignedSlab::from_slice(src).freeze()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn as_ptr(&self) -> *const u8 {
        if self.len == 0 {
            NonNull::<u8>::dangling().as_ptr()
        } else {
            self.raw.ptr.as_ptr()
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `self.len <= self.raw.cap` and bytes `[0..self.len]` are initialized.
        unsafe { std::slice::from_raw_parts(self.raw.ptr.as_ptr(), self.len) }
    }

    pub fn visit_allocation(&self, visit: &mut impl FnMut(usize, usize)) {
        if self.raw.cap != 0 {
            visit(self.raw.ptr.as_ptr() as usize, self.raw.cap);
        }
    }
}

impl Deref for AlignedSlab {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl std::fmt::Debug for AlignedSlab {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlignedSlab")
            .field("ptr", &self.as_ptr())
            .field("len", &self.len)
            .finish()
    }
}

enum BufferBacking<T: Copy> {
    Owned(Arc<RawAligned<T>>),
    SharedSlab(Arc<RawAligned<u8>>),
}

impl<T: Copy> Clone for BufferBacking<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Owned(raw) => Self::Owned(Arc::clone(raw)),
            Self::SharedSlab(slab) => Self::SharedSlab(Arc::clone(slab)),
        }
    }
}

/// 64-byte aligned, reference-counted immutable buffer supporting O(1) zero-copy slicing and
/// zero-copy mounting from a shared [`AlignedSlab`].
#[derive(Clone)]
pub struct AlignedBuffer<T: Copy + Default + Send + Sync + 'static> {
    backing: BufferBacking<T>,
    ptr: NonNull<T>,
    len: usize,
}

// SAFETY: `AlignedBuffer<T>` is immutable once created and holds an `Arc` to either
// `RawAligned<T>` or `RawAligned<u8>` covering `ptr..ptr + len`; `T: Send + Sync`.
unsafe impl<T: Copy + Default + Send + Sync + 'static> Send for AlignedBuffer<T> {}
unsafe impl<T: Copy + Default + Send + Sync + 'static> Sync for AlignedBuffer<T> {}

impl<T: Copy + Default + Send + Sync + 'static> AlignedBuffer<T> {
    pub fn empty() -> Self {
        Self {
            backing: BufferBacking::Owned(Arc::new(RawAligned::alloc(0))),
            ptr: NonNull::dangling(),
            len: 0,
        }
    }

    /// Mounts a typed slice directly from a shared 64-byte-aligned [`AlignedSlab`] with zero
    /// payload copy.
    ///
    /// An empty or zero-sized result does not retain `slab`.
    ///
    /// # Panics
    /// Panics when `align_of::<T>()` exceeds [`CACHE_LINE_ALIGN`], `byte_offset` is not
    /// 64-byte aligned, or the byte range lies outside `slab`.
    ///
    /// # Safety
    /// Every bit pattern in `slab[byte_offset..byte_offset + len * size_of::<T>()]` must be a
    /// valid `T` value.
    pub unsafe fn from_shared_slab(slab: &AlignedSlab, byte_offset: usize, len: usize) -> Self {
        let align = std::mem::align_of::<T>();
        // The slab base only guarantees cache-line alignment.
        assert!(
            align <= CACHE_LINE_ALIGN,
            "AlignedBuffer::from_shared_slab element alignment {align} exceeds {CACHE_LINE_ALIGN}"
        );
        if len == 0 {
            return Self::empty();
        }
        let elem_size = std::mem::size_of::<T>();
        if elem_size == 0 {
            // Zero-sized values occupy no slab bytes, so a dangling pointer suffices.
            return Self {
                backing: BufferBacking::Owned(Arc::new(RawAligned::alloc(0))),
                ptr: NonNull::dangling(),
                len,
            };
        }
        assert_eq!(
            byte_offset % CACHE_LINE_ALIGN,
            0,
            "AlignedBuffer::from_shared_slab byte_offset {byte_offset} is not {CACHE_LINE_ALIGN}-byte aligned"
        );
        let byte_len = len
            .checked_mul(elem_size)
            .expect("AlignedBuffer::from_shared_slab byte length overflow");
        let end = byte_offset
            .checked_add(byte_len)
            .expect("AlignedBuffer::from_shared_slab end overflow");
        assert!(
            end <= slab.len,
            "AlignedBuffer::from_shared_slab [{byte_offset}..{end}) out of bounds for slab len {}",
            slab.len
        );
        // SAFETY: `end <= slab.len` and `byte_len > 0`, so `byte_offset` lies inside the live
        // non-empty slab allocation.
        let base = unsafe { slab.raw.ptr.as_ptr().add(byte_offset) };
        assert_eq!(
            base as usize % align,
            0,
            "AlignedBuffer::from_shared_slab pointer is not {align}-byte aligned"
        );
        // SAFETY: `base` is derived from the non-null slab pointer and is aligned for `T`.
        let ptr = unsafe { NonNull::new_unchecked(base.cast::<T>()) };
        Self {
            backing: BufferBacking::SharedSlab(Arc::clone(&slab.raw)),
            ptr,
            len,
        }
    }

    pub fn from_slice(src: &[T]) -> Self {
        if src.is_empty() {
            return Self::empty();
        }
        let mut mb = MutableBuffer::with_capacity(src.len());
        mb.extend_from_slice(src);
        mb.freeze()
    }

    /// Gathers elements from `src` at `indices` into a freshly allocated 64-byte aligned buffer
    /// without per-element capacity checks or zero-initialization.
    ///
    /// Panics if an index is outside the source slice.
    #[inline]
    pub fn from_take(src: &[T], indices: &[u32]) -> Self {
        // For compact dictionaries (<= 64 entries), validate the maximum index once
        // (vectorizable max reduction) and gather from a power-of-two stack LUT so
        // the inner loop has zero per-element bounds checks and stays L1-resident.
        if indices.len() >= 32 && !src.is_empty() && src.len() <= 64 {
            let max = indices.iter().copied().max().unwrap_or(0) as usize;
            assert!(
                max < src.len(),
                "index out of bounds: the len is {} but the index is {}",
                src.len(),
                max
            );
            if src.len() <= 16 {
                let mut lut = [T::default(); 16];
                lut[..src.len()].copy_from_slice(src);
                return Self::from_fn(indices.len(), |i| lut[(indices[i] as usize) & 15]);
            }
            let mut lut = [T::default(); 64];
            lut[..src.len()].copy_from_slice(src);
            return Self::from_fn(indices.len(), |i| lut[(indices[i] as usize) & 63]);
        }
        Self::from_fn(indices.len(), |i| src[indices[i] as usize])
    }

    /// Initializes each position in the aligned allocation exactly once.
    #[inline]
    pub fn from_fn(len: usize, mut value_at: impl FnMut(usize) -> T) -> Self {
        Self::try_from_fn(len, |i| Some(value_at(i))).expect("infallible buffer initializer")
    }

    /// Initializes exactly once per position, dropping the allocation if initialization stops.
    #[inline]
    pub fn try_from_fn(len: usize, mut value_at: impl FnMut(usize) -> Option<T>) -> Option<Self> {
        if len == 0 {
            return Some(Self::empty());
        }
        let raw = RawAligned::<T>::alloc(len);
        let dst = raw.ptr.as_ptr();
        for i in 0..len {
            let val = value_at(i)?;
            // SAFETY: each i is within capacity. For zero-sized T the aligned
            // dangling pointer is valid for zero-sized writes.
            unsafe { dst.add(i).write(val) };
        }
        let ptr = raw.ptr;
        Some(Self {
            backing: BufferBacking::Owned(Arc::new(raw)),
            ptr,
            len,
        })
    }

    pub fn new_filled(val: T, len: usize) -> Self {
        if len == 0 {
            return Self::empty();
        }
        let mut mb = MutableBuffer::with_capacity(len);
        mb.resize(len, val);
        mb.freeze()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn as_slice(&self) -> &[T] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `self.ptr..self.ptr + self.len` lies within the live immutable backing and
        // every element is initialized.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    /// Zero-copy slice in O(1).
    ///
    /// The underlying base allocation remains 64-byte cache-line aligned, while the sliced view
    /// starts at element `offset` (aligned to `align_of::<T>()`, not necessarily 64 bytes).
    pub fn slice(&self, offset: usize, len: usize) -> Self {
        assert!(
            offset.saturating_add(len) <= self.len,
            "AlignedBuffer::slice({offset}, {len}) out of bounds for len {}",
            self.len
        );
        if len == 0 {
            // An empty view must not keep the parent allocation alive.
            return Self::empty();
        }
        // SAFETY: `offset + len <= self.len` and `len > 0`, so `self.ptr.add(offset)` is valid and
        // non-null within the same allocation.
        let ptr = unsafe { NonNull::new_unchecked(self.ptr.as_ptr().add(offset)) };
        Self {
            backing: self.backing.clone(),
            ptr,
            len,
        }
    }

    pub fn visit_allocation(&self, visit: &mut impl FnMut(usize, usize)) {
        self.visit_backing::<false>(visit);
    }

    pub(crate) fn visit_backing<const EXCLUSIVE: bool>(
        &self,
        visit: &mut impl FnMut(usize, usize),
    ) {
        match &self.backing {
            BufferBacking::Owned(raw) => {
                let elem_size = std::mem::size_of::<T>();
                if raw.cap != 0 && elem_size != 0 && (!EXCLUSIVE || Arc::strong_count(raw) == 1) {
                    visit(raw.ptr.as_ptr() as usize, raw.cap * elem_size);
                }
            }
            BufferBacking::SharedSlab(slab) => {
                if slab.cap != 0 && (!EXCLUSIVE || Arc::strong_count(slab) == 1) {
                    visit(slab.ptr.as_ptr() as usize, slab.cap);
                }
            }
        }
    }

    pub fn as_ptr(&self) -> *const T {
        if self.len == 0 {
            NonNull::<T>::dangling().as_ptr()
        } else {
            self.ptr.as_ptr()
        }
    }
}

impl AlignedBuffer<u8> {
    /// Safe zero-copy byte-slice mount from a shared 64-byte-aligned [`AlignedSlab`].
    pub fn from_shared_slab_bytes(slab: &AlignedSlab, byte_offset: usize, len: usize) -> Self {
        // SAFETY: every byte pattern is a valid `u8`.
        unsafe { Self::from_shared_slab(slab, byte_offset, len) }
    }
}

impl<T: Copy + Default + Send + Sync + 'static> Deref for AlignedBuffer<T> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl<T: Copy + Default + Send + Sync + PartialEq + 'static> PartialEq for AlignedBuffer<T> {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<T: Copy + Default + Send + Sync + std::fmt::Debug + 'static> std::fmt::Debug
    for AlignedBuffer<T>
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.as_slice().iter()).finish()
    }
}

impl<T: Copy + Default + Send + Sync + 'static> From<Vec<T>> for AlignedBuffer<T> {
    fn from(v: Vec<T>) -> Self {
        Self::from_slice(&v)
    }
}

/// 64-byte aligned mutable buffer builder that freezes into an `AlignedBuffer<T>`.
pub struct MutableBuffer<T: Copy + Default + Send + Sync + 'static> {
    raw: RawAligned<T>,
    len: usize,
}

impl<T: Copy + Default + Send + Sync + 'static> MutableBuffer<T> {
    pub fn new() -> Self {
        Self {
            raw: RawAligned::alloc(0),
            len: 0,
        }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            raw: RawAligned::alloc(cap),
            len: 0,
        }
    }

    /// Initializes each slot to the type's default value. For numeric types,
    /// this is zero. Arbitrary types need a valid value in every slot.
    pub fn zeroed(len: usize) -> Self {
        Self::filled(T::default(), len)
    }

    pub fn filled(val: T, len: usize) -> Self {
        let mut buf = Self::with_capacity(len);
        buf.resize(len, val);
        buf
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn capacity(&self) -> usize {
        self.raw.cap
    }

    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        let needed = self.len.checked_add(additional).expect("capacity overflow");
        if needed <= self.raw.cap {
            return;
        }
        self.reserve_slow(needed);
    }

    #[cold]
    #[inline(never)]
    fn reserve_slow(&mut self, needed: usize) {
        let new_cap = self.raw.cap.max(8).saturating_mul(2).max(needed);
        let new_raw = RawAligned::alloc(new_cap);
        if self.len > 0 && std::mem::size_of::<T>() > 0 {
            // SAFETY: `self.len <= self.raw.cap` and `self.len <= new_cap`, and the old and new
            // allocations are disjoint.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    self.raw.ptr.as_ptr(),
                    new_raw.ptr.as_ptr(),
                    self.len,
                );
            }
        }
        self.raw = new_raw;
    }

    #[inline]
    pub fn push(&mut self, value: T) {
        if self.len == self.raw.cap {
            self.reserve_slow(self.len.checked_add(1).expect("capacity overflow"));
        }
        if std::mem::size_of::<T>() > 0 {
            // SAFETY: `self.len < self.raw.cap` after `reserve_slow`.
            unsafe {
                self.raw.ptr.as_ptr().add(self.len).write(value);
            }
        }
        self.len += 1;
    }

    #[inline]
    pub fn extend_from_slice(&mut self, slice: &[T]) {
        if slice.is_empty() {
            return;
        }
        self.reserve(slice.len());
        if std::mem::size_of::<T>() > 0 {
            // SAFETY: `reserve` ensures `self.len + slice.len() <= self.raw.cap`, and `slice`
            // cannot alias `&mut self`'s heap allocation.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    slice.as_ptr(),
                    self.raw.ptr.as_ptr().add(self.len),
                    slice.len(),
                );
            }
        }
        self.len += slice.len();
    }

    pub fn resize(&mut self, new_len: usize, val: T) {
        if new_len > self.len {
            let add = new_len - self.len;
            self.reserve(add);
            let dst = self.raw.ptr.as_ptr();
            for i in self.len..new_len {
                // SAFETY: reserve made room for each slot. Write into the
                // uninitialized allocation before exposing an initialized slice.
                unsafe { dst.add(i).write(val) };
            }
        }
        self.len = new_len;
    }

    pub fn as_slice(&self) -> &[T] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `self.len <= self.raw.cap` and elements `[0..self.len]` are initialized.
        unsafe { std::slice::from_raw_parts(self.raw.ptr.as_ptr(), self.len) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [T] {
        if self.len == 0 {
            return &mut [];
        }
        // SAFETY: `&mut self` guarantees exclusive access and elements `[0..self.len]` are
        // initialized.
        unsafe { std::slice::from_raw_parts_mut(self.raw.ptr.as_ptr(), self.len) }
    }

    pub fn freeze(self) -> AlignedBuffer<T> {
        let ptr = if self.len == 0 {
            NonNull::dangling()
        } else {
            self.raw.ptr
        };
        AlignedBuffer {
            backing: BufferBacking::Owned(Arc::new(self.raw)),
            ptr,
            len: self.len,
        }
    }
}

// Only integer and IEEE floating-point types accept arbitrary input bit patterns.
macro_rules! extend_le_bytes {
    ($ty:ty, $width:literal) => {
        impl MutableBuffer<$ty> {
            /// Appends little-endian values from a potentially unaligned byte stream.
            pub fn extend_from_le_bytes(&mut self, bytes: &[u8]) {
                let (values, tail) = bytes.as_chunks::<$width>();
                assert!(tail.is_empty(), "partial numeric value");
                self.reserve(values.len());
                #[cfg(target_endian = "little")]
                {
                    // SAFETY: reserve guarantees writable space for every copied byte. The
                    // byte slice cannot overlap our exclusive allocation, and all bit patterns
                    // are valid for this numeric type in native little-endian order.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            bytes.as_ptr(),
                            self.raw.ptr.as_ptr().add(self.len).cast::<u8>(),
                            bytes.len(),
                        );
                    }
                    self.len += values.len();
                }
                #[cfg(target_endian = "big")]
                for value in values {
                    self.push(<$ty>::from_le_bytes(*value));
                }
            }
        }
    };
}
extend_le_bytes!(i32, 4);
extend_le_bytes!(i64, 8);
extend_le_bytes!(f32, 4);
extend_le_bytes!(f64, 8);

impl<T: Copy + Default + Send + Sync + 'static> Default for MutableBuffer<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Copy + Default + Send + Sync + 'static> Deref for MutableBuffer<T> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl<T: Copy + Default + Send + Sync + 'static> DerefMut for MutableBuffer<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allocations<T: Copy + Default + Send + Sync + 'static>(buf: &AlignedBuffer<T>) -> usize {
        let mut count = 0;
        buf.visit_allocation(&mut |_, _| count += 1);
        count
    }

    #[test]
    fn shared_slab_mounts_typed_values_and_releases_empty_views() {
        let words: Vec<u8> = (0u64..24).flat_map(u64::to_le_bytes).collect();
        let slab = AlignedSlab::from_slice(&words);
        // SAFETY: Every bit pattern is a valid `u64`.
        let values = unsafe { AlignedBuffer::<u64>::from_shared_slab(&slab, 64, 16) };
        assert_eq!(values.as_slice(), (8u64..24).collect::<Vec<_>>());
        assert_eq!(values.as_ptr() as usize % CACHE_LINE_ALIGN, 0);
        assert_eq!(Arc::strong_count(&slab.raw), 2);

        let empty = values.slice(16, 0);
        let middle = values.slice(3, 2);
        assert_eq!(middle.as_slice(), [11, 12]);
        assert!(empty.is_empty());
        assert_eq!(allocations(&empty), 0);
        drop(values);
        drop(middle);
        assert_eq!(Arc::strong_count(&slab.raw), 1);

        let owned = AlignedBuffer::from_slice(&[1u32, 2, 3]);
        let empty = owned.slice(1, 0);
        assert_eq!(allocations(&empty), 0);
        assert_eq!(allocations(&owned), 1);

        let none = AlignedBuffer::<u8>::from_shared_slab_bytes(&slab, 192, 0);
        assert!(none.is_empty());
        assert_eq!(Arc::strong_count(&slab.raw), 1);
    }

    #[test]
    fn shared_slab_zero_sized_values_do_not_retain_the_slab() {
        let slab = AlignedSlab::from_slice(&[7; 8]);
        // SAFETY: `()` has a single valid value and occupies no bytes.
        let units = unsafe { AlignedBuffer::<()>::from_shared_slab(&slab, 3, 1000) };
        assert_eq!(units.len(), 1000);
        assert_eq!(units.as_slice().len(), 1000);
        assert_eq!(allocations(&units), 0);
        assert_eq!(Arc::strong_count(&slab.raw), 1);
        assert_eq!(units.slice(10, 5).len(), 5);
    }

    #[test]
    fn shared_slab_rejects_over_aligned_and_misplaced_values() {
        #[derive(Clone, Copy)]
        #[repr(C, align(128))]
        struct Wide([u8; 128]);
        impl Default for Wide {
            fn default() -> Self {
                Self([0; 128])
            }
        }
        let slab = AlignedSlab::from_slice(&[0; 512]);
        for len in [0, 1] {
            let wide = std::panic::catch_unwind(|| {
                // SAFETY: Every byte pattern is a valid `Wide`; the call must panic first.
                unsafe { AlignedBuffer::<Wide>::from_shared_slab(&slab, 128, len) }
            });
            assert!(wide.is_err());
        }
        for (offset, len) in [(8, 1), (64, 64), (usize::MAX - 63, 1)] {
            let mount = std::panic::catch_unwind(|| {
                // SAFETY: Every bit pattern is a valid `u64`; the call must panic first.
                unsafe { AlignedBuffer::<u64>::from_shared_slab(&slab, offset, len) }
            });
            assert!(mount.is_err(), "offset={offset} len={len}");
        }
        assert_eq!(Arc::strong_count(&slab.raw), 1);
    }

    #[test]
    fn little_endian_value_append_preserves_bits_on_unaligned_input() {
        let bits = [0x8000_0000u32, 0x7fc0_1234, 0x7f80_0000];
        let mut source = vec![0];
        source.extend(bits.iter().flat_map(|v| v.to_le_bytes()));
        let mut floats = MutableBuffer::<f32>::new();
        floats.push(1.0);
        floats.extend_from_le_bytes(&source[1..]);
        assert_eq!(floats[0], 1.0);
        assert_eq!(
            floats[1..].iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            bits
        );
        let mut integers = MutableBuffer::<i64>::new();
        for v in [i64::MIN, -1, 0, i64::MAX] {
            integers.extend_from_le_bytes(&v.to_le_bytes());
        }
        assert_eq!(integers.as_slice(), &[i64::MIN, -1, 0, i64::MAX]);
    }

    #[test]
    fn gather_preserves_order_duplicates_alignment_and_lifetime() {
        let source = AlignedBuffer::from_slice(&[10i64, 20, 30]);
        let sliced = source.slice(1, 2);
        let gathered = AlignedBuffer::from_take(&sliced, &[1, 0, 1]);
        drop(sliced);
        drop(source);
        assert_eq!(gathered.as_slice(), &[30, 20, 30]);
        assert_eq!(gathered.as_ptr() as usize % CACHE_LINE_ALIGN, 0);
        assert!(AlignedBuffer::<i64>::from_take(&[], &[]).is_empty());
    }

    #[test]
    fn gather_checks_bounds_for_ordinary_and_zero_sized_values() {
        assert!(std::panic::catch_unwind(|| AlignedBuffer::from_take(&[10u32], &[0, 1])).is_err());
        assert!(std::panic::catch_unwind(|| AlignedBuffer::from_take(&[()], &[0, 1])).is_err());
        assert_eq!(AlignedBuffer::from_take(&[(), ()], &[1, 0, 1]).len(), 3);
    }

    #[test]
    fn aligned_initialization_stops_on_the_first_missing_value() {
        let mut seen = Vec::new();
        let out = AlignedBuffer::try_from_fn(5, |i| {
            seen.push(i);
            (i != 2).then_some(i)
        });
        assert!(out.is_none());
        assert_eq!(seen, [0, 1, 2]);
        assert!(
            AlignedBuffer::<u64>::try_from_fn(0, |_| unreachable!())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn mutable_initialization_uses_valid_generic_values() {
        let mut buffer = MutableBuffer::<&str>::zeroed(2);
        assert_eq!(buffer.as_slice(), &["", ""]);
        buffer.resize(5, "new");
        assert_eq!(buffer.freeze().as_slice(), &["", "", "new", "new", "new"]);
    }

    #[test]
    fn from_take_small_dict_lut_matches_scalar_and_checks_bounds() {
        for dict_len in [1usize, 2, 3, 11, 16, 17, 50, 64, 65] {
            let dict: Vec<i128> = (0..dict_len).map(|i| (i as i128) * 100 - 500).collect();
            let indices: Vec<u32> = (0..129).map(|i| ((i * 7 + 3) % dict_len) as u32).collect();
            let out = AlignedBuffer::from_take(&dict, &indices);
            let expected: Vec<i128> = indices.iter().map(|&idx| dict[idx as usize]).collect();
            assert_eq!(out.as_slice(), expected.as_slice(), "dict_len={dict_len}");

            let mut oob = indices.clone();
            oob[64] = dict_len as u32;
            assert!(
                std::panic::catch_unwind(|| AlignedBuffer::from_take(&dict, &oob)).is_err(),
                "expected OOB panic for dict_len={dict_len}"
            );
        }
    }
}
