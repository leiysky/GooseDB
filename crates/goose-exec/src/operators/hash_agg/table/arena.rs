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

//! Zero-copy input slab adoption and 1 MiB tail-page string/variant arena for hash aggregation.

use super::*;

#[derive(Default)]
pub(in super::super) struct StringArena {
    pub(in super::super) buffers: Vec<StringBuffer>,
    pub(in super::super) tail: Vec<u8>,
    /// Shared input `Arc<Vec<StringBuffer>>` groups adopted zero-copy from
    /// repeated upstream batches. Holding the `Arc` pins its identity against
    /// allocator ABA reuse while the inner `StringBuffer`s are already retained
    /// in `self.buffers`.
    pub(in super::super) adopted_inputs: Vec<(Arc<Vec<StringBuffer>>, u32)>,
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
    pub(super) fn allocated_bytes(&self, slabs: &mut SharedSlabs) -> usize {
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

    pub(in super::super) fn seal(&mut self) {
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
    pub(super) fn adopt(&mut self, source: &Self) -> (u32, usize) {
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

    pub(super) fn rollback_adoption(&mut self, len: usize) {
        self.buffers.truncate(len);
        if self.indexed > len {
            self.slab_index.retain(|_, index| (*index as usize) < len);
            self.indexed = len;
        }
    }

    pub(super) fn adopt_for_split(&mut self, source: &Self) -> u32 {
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
    pub(in super::super) fn headroom(pool: Option<&crate::MemoryPool>) -> usize {
        pool.filter(|p| p.is_bounded())
            .map_or(usize::MAX, |p| p.available_bytes() / 4)
    }

    pub(in super::super) fn prepare_shared_input(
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

    pub(in super::super) fn finish(&mut self) -> Arc<Vec<StringBuffer>> {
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
pub(in super::super) fn rebase(mut view: StringView, base: u32) -> StringView {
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
pub(in super::super) fn eq_stored_str_view(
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
pub(in super::super) fn stored_variant<'a>(
    view: &'a StringView,
    arena: &'a StringArena,
) -> VariantRef<'a> {
    VariantRef::from_bytes(stored_view_bytes(view, arena))
        .expect("stored group key contains valid Variant bytes")
}

#[inline]
pub(super) fn stored_view_bytes<'a>(view: &'a StringView, arena: &'a StringArena) -> &'a [u8] {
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
pub(in super::super) fn store_str_view_with_base(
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
pub(super) fn store_str_bytes(bytes: &[u8], arena: &mut StringArena) -> StringView {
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
