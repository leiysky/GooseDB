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

use std::ops::Range;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::ScalarValue;
use goose_vector::runtime_filter::probe_mask_for_hash;
use goose_vector::runtime_filter::CompressedBitsetPlan;
use goose_vector::runtime_filter::RangeBlock;
use goose_vector::BloomFilter;
use goose_vector::RuntimeFilter;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use super::*;
use crate::pool::MorselThreadPool;

pub(super) enum IntKeySource<'a> {
    Flat(&'a FlatVector),
    Vector(&'a Vector),
}

pub(super) struct IntKeyChunk<'a> {
    pub(super) source: IntKeySource<'a>,
    pub(super) sel: Option<&'a SelectivityVector>,
    pub(super) range: Range<usize>,
}

impl<'a> IntKeyChunk<'a> {
    pub(super) fn new(
        source: IntKeySource<'a>,
        sel: Option<&'a SelectivityVector>,
        range: Range<usize>,
    ) -> Self {
        Self { source, sel, range }
    }
}

#[inline]
fn visit_rows(
    sel: Option<&SelectivityVector>,
    range: Range<usize>,
    mut step: impl FnMut(usize) -> Option<bool>,
) -> Option<bool> {
    if let Some(s) = sel {
        for r in s.iter_selected() {
            if !step(r)? {
                return Some(false);
            }
        }
    } else {
        for r in range {
            if !step(r)? {
                return Some(false);
            }
        }
    }
    Some(true)
}

#[inline]
fn visit_int_flat(
    flat: &FlatVector,
    indices: Option<&[u32]>,
    outer_nulls: Option<&Bitmap>,
    sel: Option<&SelectivityVector>,
    range: Range<usize>,
    narrow: bool,
    mut f: impl FnMut(i64) -> bool,
) -> Option<bool> {
    macro_rules! scan {
        ($slice:expr, $nulls:expr, $conv:expr) => {{
            let nulls = $nulls.as_ref();
            visit_rows(sel, range, |row| {
                if outer_nulls.is_some_and(|bm| !bm.is_set(row)) {
                    return Some(true);
                }
                let i = indices.map_or(row, |ix| ix[row] as usize);
                if nulls.is_some_and(|bm| !bm.is_set(i)) {
                    return Some(true);
                }
                let v: i64 = $conv($slice[i])?;
                Some((narrow && i32::try_from(v).is_err()) || f(v))
            })
        }};
    }
    match flat {
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            scan!(values.as_slice(), nulls, |v| Some(i64::from(v)))
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            scan!(values.as_slice(), nulls, Some)
        }
        FlatVector::Decimal128 { values, nulls, .. } => {
            scan!(values.as_slice(), nulls, |v| i64::try_from(v).ok())
        }
        _ => None,
    }
}

fn scalar_as_int(value: &ScalarValue) -> Option<Option<i64>> {
    if value.is_null() {
        return Some(None);
    }
    let v = match value {
        ScalarValue::Int32(x) | ScalarValue::Date32(x) => i64::from(*x),
        ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => *x,
        ScalarValue::Decimal128(x, ..) => i64::try_from(*x).ok()?,
        _ => return None,
    };
    Some(Some(v))
}

#[inline]
pub(super) fn visit_int_chunk(
    chunk: &IntKeyChunk<'_>,
    narrow: bool,
    mut f: impl FnMut(i64) -> bool,
) -> Option<bool> {
    match chunk.source {
        IntKeySource::Flat(flat) | IntKeySource::Vector(Vector::Flat(flat)) => {
            visit_int_flat(flat, None, None, chunk.sel, chunk.range.clone(), narrow, f)
        }
        IntKeySource::Vector(Vector::Constant(c)) => {
            let Some(v) = scalar_as_int(&c.value)? else {
                return Some(true);
            };
            if narrow && i32::try_from(v).is_err() {
                return Some(true);
            }
            let count = chunk
                .sel
                .map_or(chunk.range.len(), SelectivityVector::active_count);
            Some((0..count).all(|_| f(v)))
        }
        IntKeySource::Vector(Vector::Dictionary(dict)) => match dict.values.as_ref() {
            Vector::Flat(vals) => visit_int_flat(
                vals,
                Some(dict.indices.as_slice()),
                dict.nulls.as_ref(),
                chunk.sel,
                chunk.range.clone(),
                narrow,
                f,
            ),
            other => {
                let (indices, nulls) = (dict.indices.as_slice(), dict.nulls.as_ref());
                visit_rows(chunk.sel, chunk.range.clone(), |row| {
                    if nulls.is_some_and(|bm| !bm.is_set(row)) {
                        return Some(true);
                    }
                    let Some(v) = scalar_as_int(&other.get_scalar(indices[row] as usize))? else {
                        return Some(true);
                    };
                    Some((narrow && i32::try_from(v).is_err()) || f(v))
                })
            }
        },
    }
}

#[inline]
pub(super) fn fill_exact_bitset_chunk(
    bits: &mut [u64],
    chunk: &IntKeyChunk<'_>,
    (lo, hi): (i64, i64),
    narrow: bool,
    unique: bool,
) -> bool {
    let span = hi.abs_diff(lo);
    visit_int_chunk(chunk, narrow, |v| {
        let off = (v as u64).wrapping_sub(lo as u64);
        if off > span {
            return false;
        }
        let word = &mut bits[(off >> 6) as usize];
        let bit = 1u64 << (off & 63);
        if unique && (*word & bit) != 0 {
            return false;
        }
        *word |= bit;
        true
    }) == Some(true)
}

pub(super) fn fill_exact_bitset_chunks(
    chunks: &[IntKeyChunk<'_>],
    bounds: (i64, i64),
    narrow: bool,
    unique: bool,
    parallel: bool,
    local_merge: Option<(usize, Option<&Arc<MemoryPool>>)>,
) -> Option<Vec<u64>> {
    let (lo, hi) = bounds;
    let span = hi.abs_diff(lo);
    let words = (usize::try_from(span).ok()? + 1).div_ceil(64);
    if !parallel || chunks.len() <= 1 {
        let mut bits = vec![0u64; words];
        return chunks
            .iter()
            .all(|c| fill_exact_bitset_chunk(&mut bits, c, bounds, narrow, unique))
            .then_some(bits);
    }
    if !unique {
        if let Some((budget, pool)) = local_merge {
            let scratch_bytes = words.saturating_mul(chunks.len()).saturating_mul(8);
            let mut scratch = MemoryReservation::new(pool.cloned(), "RuntimeFilterScratch");
            if scratch_bytes <= budget && scratch.try_grow(scratch_bytes).is_ok() {
                let locals = MorselThreadPool::global().map(chunks.len(), chunks.len(), |w| {
                    let mut bits = vec![0u64; words];
                    fill_exact_bitset_chunk(&mut bits, &chunks[w], bounds, narrow, false)
                        .then_some(bits)
                });
                let mut bits = vec![0u64; words];
                for local in locals {
                    for (out, v) in bits.iter_mut().zip(local?) {
                        *out |= v;
                    }
                }
                return Some(bits);
            }
        }
    }
    let mut bits = vec![0u64; words];
    let atomics = AtomicU64::from_mut_slice(&mut bits);
    let failed = AtomicBool::new(false);
    MorselThreadPool::global().scope(chunks.len(), &|ci| {
        if failed.load(Ordering::Relaxed) {
            return;
        }
        let ok = visit_int_chunk(&chunks[ci], narrow, |v| {
            let off = (v as u64).wrapping_sub(lo as u64);
            if off > span {
                return false;
            }
            let bit = 1u64 << (off & 63);
            let slot = &atomics[(off >> 6) as usize];
            if !unique && (slot.load(Ordering::Relaxed) & bit) != 0 {
                return true;
            }
            let prev = slot.fetch_or(bit, Ordering::Relaxed);
            !unique || (prev & bit) == 0
        });
        if ok != Some(true) {
            failed.store(true, Ordering::Relaxed);
        }
    });
    (!failed.load(Ordering::Relaxed)).then_some(bits)
}

fn fill_bloom_words(
    chunks: &[IntKeyChunk<'_>],
    narrow: bool,
    parallel: bool,
    num_blocks: usize,
    map_key: impl Fn(i64) -> Option<(usize, u64)> + Sync,
) -> Option<Vec<u64>> {
    if !parallel || chunks.len() <= 1 {
        let mut words = vec![0u64; num_blocks];
        for chunk in chunks {
            let ok = visit_int_chunk(chunk, narrow, |v| {
                let Some((idx, mask)) = map_key(v) else {
                    return false;
                };
                words[idx] |= mask;
                true
            });
            if ok != Some(true) {
                return None;
            }
        }
        return Some(words);
    }
    let mut words = vec![0u64; num_blocks];
    let atomics = AtomicU64::from_mut_slice(&mut words);
    let failed = AtomicBool::new(false);
    MorselThreadPool::global().scope(chunks.len(), &|ci| {
        if failed.load(Ordering::Relaxed) {
            return;
        }
        let ok = visit_int_chunk(&chunks[ci], narrow, |v| {
            let Some((idx, mask)) = map_key(v) else {
                return false;
            };
            let slot = &atomics[idx];
            if (slot.load(Ordering::Relaxed) & mask) != mask {
                slot.fetch_or(mask, Ordering::Relaxed);
            }
            true
        });
        if ok != Some(true) {
            failed.store(true, Ordering::Relaxed);
        }
    });
    (!failed.load(Ordering::Relaxed)).then_some(words)
}

pub(super) fn fill_int_bloom_chunks(
    chunks: &[IntKeyChunk<'_>],
    bounds: (i64, i64),
    narrow: bool,
    expected_keys: usize,
    parallel: bool,
) -> Option<BloomFilter> {
    let (lo, hi) = bounds;
    let num_blocks = BloomFilter::block_count_for(expected_keys);
    if let Some(rb) = RangeBlock::try_new(lo, hi, num_blocks) {
        let words = fill_bloom_words(chunks, narrow, parallel, num_blocks, |v| {
            let idx = rb.block_index(v)?;
            let mask = probe_mask_for_hash(goose_ir::hash::hash_u64(v as u64));
            Some((idx, mask))
        })?;
        if BloomFilter::range_blocks_healthy(&words) {
            return Some(BloomFilter::from_built_blocks(words, Some(rb)));
        }
    }
    let mask_idx = num_blocks - 1;
    let words = fill_bloom_words(chunks, narrow, parallel, num_blocks, |v| {
        let h = goose_ir::hash::hash_u64(v as u64);
        Some(((h as usize) & mask_idx, probe_mask_for_hash(h)))
    })?;
    Some(BloomFilter::from_built_blocks(words, None))
}

/// A small exact set for low-cardinality columns promotes to 1024 HyperLogLog registers.
struct DistinctSketch {
    exact: [u64; 32],
    len: usize,
    registers: [u8; 1024],
}

impl DistinctSketch {
    fn new() -> Self {
        Self {
            exact: [0; 32],
            len: 0,
            registers: [0; 1024],
        }
    }
    fn add(&mut self, hash: u64) {
        if self.len <= 32 {
            if self.exact[..self.len].contains(&hash) {
                return;
            }
            if self.len < 32 {
                self.exact[self.len] = hash;
                self.len += 1;
                return;
            }
            self.len += 1;
            for old in self.exact {
                self.update(old);
            }
        }
        self.update(hash);
    }
    fn update(&mut self, h: u64) {
        let register = &mut self.registers[h as usize & 1023];
        *register = (*register).max(((h >> 10).leading_zeros() - 10 + 1) as u8);
    }
    fn merge(&mut self, other: &Self) {
        if other.len <= 32 {
            for &h in &other.exact[..other.len] {
                self.add(h);
            }
            return;
        }
        if self.len <= 32 {
            for i in 0..self.len {
                self.update(self.exact[i]);
            }
            self.len = 33;
        }
        for (dst, &src) in self.registers.iter_mut().zip(&other.registers) {
            *dst = (*dst).max(src);
        }
    }
    fn count(&self) -> usize {
        if self.len <= 32 {
            return self.len;
        }
        let zeros = self.registers.iter().filter(|&&r| r == 0).count();
        let raw = 0.7205 * 1024.0 * 1024.0
            / self
                .registers
                .iter()
                .map(|&r| 2f64.powi(-i32::from(r)))
                .sum::<f64>();
        if raw < 2560. && zeros != 0 {
            (1024. * (1024. / zeros as f64).ln()).ceil() as usize
        } else {
            raw.ceil() as usize
        }
    }
}

fn sketch_int_domain(key: &FlatVector, narrow: bool, drivers: usize) -> Option<(i64, i64, usize)> {
    let len = key.len();
    let workers = MorselThreadPool::effective_workers(len, 8, drivers);
    if workers <= 1 {
        let mut sketch = DistinctSketch::new();
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        let full = IntKeyChunk::new(IntKeySource::Flat(key), None, 0..len);
        visit_int_chunk(&full, narrow, |v| {
            lo = lo.min(v);
            hi = hi.max(v);
            sketch.add(goose_ir::hash::hash_u64(v as u64));
            true
        })?;
        return Some((lo, hi, sketch.count()));
    }
    let chunk = len.div_ceil(workers);
    let parts = MorselThreadPool::global().map(workers, workers, |w| {
        let start = w * chunk;
        let end = (start + chunk).min(len);
        let mut sketch = DistinctSketch::new();
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        if start < end {
            let slice = IntKeyChunk::new(IntKeySource::Flat(key), None, start..end);
            visit_int_chunk(&slice, narrow, |v| {
                lo = lo.min(v);
                hi = hi.max(v);
                sketch.add(goose_ir::hash::hash_u64(v as u64));
                true
            })?;
        }
        Some((lo, hi, sketch))
    });
    let mut sketch = DistinctSketch::new();
    let (mut lo, mut hi) = (i64::MAX, i64::MIN);
    for part in parts {
        let (p_lo, p_hi, p_sketch) = part?;
        lo = lo.min(p_lo);
        hi = hi.max(p_hi);
        sketch.merge(&p_sketch);
    }
    Some((lo, hi, sketch.count()))
}

fn sketch_utf8_domain<'a>(
    views: &'a [goose_vector::StringView],
    buffers: &'a [goose_vector::StringBuffer],
    nulls: Option<&goose_vector::Bitmap>,
    drivers: usize,
) -> (Option<&'a str>, Option<&'a str>, usize) {
    let len = views.len();
    let workers = MorselThreadPool::effective_workers(len, 16, drivers);
    if workers <= 1 {
        let mut sketch = DistinctSketch::new();
        let mut min = None::<&str>;
        let mut max = None::<&str>;
        for (i, view) in views.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(i)) {
                let v = view.as_str(buffers);
                sketch.add(goose_ir::hash::hash_bytes(v.as_bytes()));
                min = Some(min.map_or(v, |m| m.min(v)));
                max = Some(max.map_or(v, |m| m.max(v)));
            }
        }
        return (min, max, sketch.count());
    }
    let chunk = len.div_ceil(workers);
    let parts = MorselThreadPool::global().map(workers, workers, |w| {
        let start = w * chunk;
        let end = (start + chunk).min(len);
        let mut sketch = DistinctSketch::new();
        let mut min = None::<&str>;
        let mut max = None::<&str>;
        for (offset, view) in views[start..end].iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(start + offset)) {
                let v = view.as_str(buffers);
                sketch.add(goose_ir::hash::hash_bytes(v.as_bytes()));
                min = Some(min.map_or(v, |m| m.min(v)));
                max = Some(max.map_or(v, |m| m.max(v)));
            }
        }
        (min, max, sketch)
    });
    let mut sketch = DistinctSketch::new();
    let mut min = None::<&str>;
    let mut max = None::<&str>;
    for (p_min, p_max, p_sketch) in parts {
        if let Some(v) = p_min {
            min = Some(min.map_or(v, |m| m.min(v)));
        }
        if let Some(v) = p_max {
            max = Some(max.map_or(v, |m| m.max(v)));
        }
        sketch.merge(&p_sketch);
    }
    (min, max, sketch.count())
}

impl HashJoinTable {
    pub fn build_runtime_filter_at(
        &self,
        index: usize,
        name: &str,
        target: &DataType,
        sel: f64,
    ) -> Option<RuntimeFilter> {
        if !matches!(
            self.join_type,
            JoinType::Inner | JoinType::LeftSemi | JoinType::Right | JoinType::RightSemi
        ) {
            return None;
        }
        let Some(table) = &self.index else {
            return Some(RuntimeFilter::empty_for_type(name, target));
        };
        if table.is_null_safe_key(index) {
            return None;
        }
        if table.is_empty_storage() {
            return Some(RuntimeFilter::empty_for_type(name, target));
        }
        if index == 0 {
            if let Some((min, max, dt, words)) = table.int_bitset_rf() {
                let compatible = matches!(
                    (dt, target),
                    (
                        DataType::Int32 | DataType::Int64,
                        DataType::Int32 | DataType::Int64
                    ) | (DataType::Date32, DataType::Date32)
                        | (DataType::TimestampMicros, DataType::TimestampMicros)
                );
                if !compatible {
                    return None;
                }
                let narrow = matches!(target, DataType::Int32 | DataType::Date32);
                if narrow && (i32::try_from(min).is_err() || i32::try_from(max).is_err()) {
                    return None;
                }
                return RuntimeFilter::from_int_domain(
                    name,
                    target,
                    min,
                    max,
                    Some(Arc::clone(words).into()),
                    sel,
                );
            }
        }
        let key = table.keys.get(index)?;
        let mut reservation = self.rf_reservation.lock();
        let remaining = self.rf_memory_budget.saturating_sub(reservation.bytes());
        let remaining = self
            .rf_pool
            .as_ref()
            .map_or(remaining, |pool| remaining.min(pool.available_bytes()));
        let mut claim = |bytes: usize| bytes <= remaining && reservation.try_grow(bytes).is_ok();
        if let (
            DataType::Utf8,
            FlatVector::Utf8 {
                views,
                buffers,
                nulls,
            },
        ) = (target, key)
        {
            let strings = || {
                (0..views.len())
                    .filter(|&i| nulls.as_ref().is_none_or(|b| b.is_set(i)))
                    .map(|i| views[i].as_str(buffers))
            };
            let (min, max, distinct) =
                sketch_utf8_domain(views, buffers, nulls.as_ref(), self.drivers);
            if distinct == 0 {
                return Some(RuntimeFilter::empty(name));
            }
            let bytes = BloomFilter::estimated_bytes(distinct)
                .saturating_add(min?.len())
                .saturating_add(max?.len());
            return claim(bytes).then(|| {
                RuntimeFilter::from_str_keys_with_distinct(name, strings(), distinct)
                    .with_selectivity(sel)
            });
        }
        if matches!(target, DataType::Binary)
            || (target.is_integer() && !matches!(target, DataType::Int32 | DataType::Int64))
        {
            let filter = RuntimeFilter::from_key_vectors(name, target, std::slice::from_ref(key))?;
            return claim(filter.allocated_bytes()).then(|| filter.with_selectivity(sel));
        }
        let narrow = matches!(target, DataType::Int32 | DataType::Date32);
        match (&key.data_type(), target) {
            (DataType::Int32 | DataType::Int64, DataType::Int32 | DataType::Int64)
            | (DataType::Date32, DataType::Date32)
            | (DataType::TimestampMicros, DataType::TimestampMicros) => {}
            (DataType::Decimal(_, s), DataType::Decimal(_, t)) if s == t => {}
            _ => return None,
        }
        let direct = (!matches!(key, FlatVector::Decimal128 { .. }))
            .then(|| table.direct_domain())
            .flatten()
            .filter(|&(lo, hi, _)| {
                !narrow || (i32::try_from(lo).is_ok() && i32::try_from(hi).is_ok())
            });
        let (lo, hi, distinct) = if let Some(d) = direct {
            d
        } else {
            sketch_int_domain(key, narrow, self.drivers)?
        };
        if lo > hi {
            return Some(RuntimeFilter::empty_for_type(name, target));
        }
        let span = i128::from(hi) - i128::from(lo);
        let range = RuntimeFilter::from_int_domain(name, target, lo, hi, None, sel)?;
        let bloom_bytes = BloomFilter::estimated_bytes(distinct);
        // A large, nearly full bitmap on an unfiltered build makes the probe decode its
        // key for little pruning. Keep compact exact filters when the Bloom does not fit.
        let max_exact_bytes = if sel >= super::RF_MAX_SELECTIVITY
            && bloom_bytes > remaining
            && distinct as i128 * 4 >= (span + 1) * 3
        {
            remaining.min(64 * 1024)
        } else {
            remaining
        };
        if goose_vector::exact_bitset_allowed_with_budget(span, distinct, max_exact_bytes) {
            let words = (usize::try_from(span).ok()? + 1).div_ceil(64);
            if claim(words * 8) {
                let workers = MorselThreadPool::effective_workers(key.len(), 8, self.drivers);
                let chunk = key.len().div_ceil(workers);
                let chunks: Vec<_> = (0..workers)
                    .map(|w| {
                        IntKeyChunk::new(
                            IntKeySource::Flat(key),
                            None,
                            w * chunk..((w + 1) * chunk).min(key.len()),
                        )
                    })
                    .collect();
                let bits = fill_exact_bitset_chunks(
                    &chunks,
                    (lo, hi),
                    narrow,
                    false,
                    workers > 1,
                    Some((remaining.saturating_sub(words * 8), self.rf_pool.as_ref())),
                )?;
                return RuntimeFilter::from_int_domain(
                    name,
                    target,
                    lo,
                    hi,
                    Some(bits.into()),
                    sel,
                );
            }
        }
        let value = |i: usize| {
            scalar_as_int(&key.get_scalar(i))
                .flatten()
                .filter(|&v| !narrow || i32::try_from(v).is_ok())
        };
        if let Some(plan) = CompressedBitsetPlan::new(span, key.len(), distinct, max_exact_bytes)
            .filter(|plan| sel < super::RF_MAX_SELECTIVITY && claim(plan.max_bytes()))
        {
            let reserved = plan.max_bytes();
            let offsets = (0..key.len())
                .filter_map(value)
                .map(|v| (v as u64).wrapping_sub(lo as u64));
            let Some(bits) = plan.build(offsets) else {
                reservation.shrink(reserved);
                return Some(range);
            };
            reservation.shrink(reserved - bits.allocated_bytes());
            return RuntimeFilter::from_int_domain(name, target, lo, hi, Some(bits), sel);
        }
        // A selective build can still reject ~90%+ of probe rows down to ~6 bits per
        // distinct key. When the default Bloom exceeds `remaining`, step down to the largest
        // power-of-two block count within budget as long as >= 6 bits/key remain.
        let bloom_capacity = if bloom_bytes > remaining && sel < super::RF_MAX_SELECTIVITY {
            let max_pow2_bytes = if remaining >= 8 {
                1usize << remaining.ilog2()
            } else {
                0
            };
            let max_blocks = max_pow2_bytes / 8;
            // BloomFilter::estimated_bytes(cap) allocates `(cap / 4).max(64).next_power_of_two() *
            // 8`. Keep at least 6 bits per distinct key so the false-positive rate stays <= ~10%.
            if max_blocks >= 64 && max_blocks.saturating_mul(64) >= distinct.saturating_mul(6) {
                max_blocks.saturating_mul(4).min(distinct)
            } else {
                distinct.div_ceil(2)
            }
        } else {
            distinct
        };
        let bloom_bytes = BloomFilter::estimated_bytes(bloom_capacity);
        if claim(bloom_bytes) {
            let bytes = if matches!(target, DataType::Int32 | DataType::Int64) {
                BloomFilter::metadata_key_bytes(key.len(), bloom_capacity)
            } else {
                BloomFilter::sparse_key_bytes(key.len())
            };
            let sparse_bytes = if bytes != 0 && bytes <= remaining - bloom_bytes && claim(bytes) {
                bytes
            } else {
                0
            };
            if sparse_bytes > 0 {
                range.with_integer_bloom_budget(
                    (0..key.len()).filter_map(value),
                    bloom_capacity,
                    sparse_bytes,
                )
            } else {
                let workers = MorselThreadPool::effective_workers(key.len(), 8, self.drivers);
                let chunk = key.len().div_ceil(workers);
                let chunks: Vec<_> = (0..workers)
                    .map(|w| {
                        IntKeyChunk::new(
                            IntKeySource::Flat(key),
                            None,
                            w * chunk..((w + 1) * chunk).min(key.len()),
                        )
                    })
                    .collect();
                match fill_int_bloom_chunks(&chunks, (lo, hi), narrow, bloom_capacity, workers > 1)
                {
                    Some(bloom) => range.with_bloom(bloom),
                    None => (sel < super::RF_MAX_SELECTIVITY).then_some(range),
                }
            }
        } else {
            (sel < super::RF_MAX_SELECTIVITY).then_some(range)
        }
    }
}

#[cfg(test)]
mod sketch_tests {
    use super::*;

    #[test]
    fn parallel_distinct_sketch_matches_sequential_exact_mixed_and_hll() {
        for total_unique in [0usize, 1, 16, 32, 33, 64, 5_000] {
            let hashes: Vec<u64> = (0..total_unique * 3)
                .map(|i| goose_ir::hash::hash_u64((i % total_unique.max(1)) as u64))
                .collect();
            let mut seq = DistinctSketch::new();
            for &h in &hashes {
                seq.add(h);
            }
            for parts in [2usize, 3, 7] {
                let mut merged = DistinctSketch::new();
                let chunk = hashes.len().div_ceil(parts).max(1);
                for slice in hashes.chunks(chunk) {
                    let mut local = DistinctSketch::new();
                    for &h in slice {
                        local.add(h);
                    }
                    merged.merge(&local);
                }
                assert_eq!(
                    merged.count(),
                    seq.count(),
                    "unique={total_unique} parts={parts}"
                );
            }
        }
    }

    #[test]
    fn parallel_sketch_domains_match_serial_int_and_utf8() {
        // Large Int64 vector (> 65,536 rows so effective_workers > 1) with NULLs and duplicates.
        let n = 80_000usize;
        let vals: Vec<i64> = (0..n).map(|i| ((i * 37) % 12_345) as i64 - 500).collect();
        let nulls =
            goose_vector::Bitmap::from_bools(&(0..n).map(|i| i % 13 != 0).collect::<Vec<_>>());
        let key = FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from(vals),
            nulls: Some(nulls),
        };
        for narrow in [false, true] {
            assert_eq!(
                sketch_int_domain(&key, narrow, 4),
                sketch_int_domain(&key, narrow, 1),
                "narrow={narrow}"
            );
        }

        // Large Utf8 vector (> 65,536 rows) with NULLs and duplicates.
        let strs: Vec<ScalarValue> = (0..n)
            .map(|i| {
                if i % 11 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("k-{:05}", (i * 19) % 4_000))
                }
            })
            .collect();
        let utf8 = Vector::from_scalars(&DataType::Utf8, &strs)
            .unwrap()
            .to_flat();
        let FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } = &utf8
        else {
            unreachable!()
        };
        assert_eq!(
            sketch_utf8_domain(views, buffers, nulls.as_ref(), 4),
            sketch_utf8_domain(views, buffers, nulls.as_ref(), 1)
        );
    }

    #[test]
    fn parallel_int_bloom_uses_range_blocks_for_uniform_keys_and_falls_back_on_skew() {
        // 1. Uniform 64K keys across [1, 4_000_000]: 16,384 blocks (128 KiB >= 32 KiB).
        let n = 64_000usize;
        let uniform_vals: Vec<i64> = (0..n).map(|i| 1 + (i as i64) * 60).collect();
        let uniform_key = FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from(uniform_vals.clone()),
            nulls: None,
        };
        let bounds = (1_i64, *uniform_vals.last().unwrap());
        let serial_chunks = vec![IntKeyChunk::new(
            IntKeySource::Flat(&uniform_key),
            None,
            0..n,
        )];
        let chunk_sz = n / 4;
        let par_chunks: Vec<_> = (0..4)
            .map(|w| {
                IntKeyChunk::new(
                    IntKeySource::Flat(&uniform_key),
                    None,
                    w * chunk_sz..(w + 1) * chunk_sz,
                )
            })
            .collect();
        let bf_ser = fill_int_bloom_chunks(&serial_chunks, bounds, false, n, false).unwrap();
        let bf_par = fill_int_bloom_chunks(&par_chunks, bounds, false, n, true).unwrap();
        assert_eq!(bf_ser, bf_par);
        assert!(bf_par.range_block().is_some());
        for &v in &uniform_vals {
            assert!(bf_par.might_contain_i64(v));
        }
        assert!(!bf_par.might_contain_i64(0));
        assert!(!bf_par.might_contain_i64(bounds.1 + 1));
        let fps: usize = (0..n)
            .filter(|&i| bf_par.might_contain_i64(2 + (i as i64) * 60))
            .count();
        assert!(fps < n * 2 / 100, "unexpected uniform FP count: {fps}/{n}");

        // 2. Skewed keys (64K keys packed in [0, 64K) plus one distant outlier at 1e9):
        // skew guard must reject range blocking and fall back to hashed blocks cleanly.
        let mut skewed_vals: Vec<i64> = (0..n as i64).collect();
        skewed_vals[n - 1] = 1_000_000_000;
        let skewed_key = FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from(skewed_vals.clone()),
            nulls: None,
        };
        let skewed_chunks: Vec<_> = (0..4)
            .map(|w| {
                IntKeyChunk::new(
                    IntKeySource::Flat(&skewed_key),
                    None,
                    w * chunk_sz..(w + 1) * chunk_sz,
                )
            })
            .collect();
        let bf_skew =
            fill_int_bloom_chunks(&skewed_chunks, (0, 1_000_000_000), false, n, true).unwrap();
        assert!(bf_skew.range_block().is_none());
        for &v in &skewed_vals {
            assert!(bf_skew.might_contain_i64(v));
        }
        let skew_fps: usize = (n as i64..(2 * n) as i64)
            .filter(|&v| bf_skew.might_contain_i64(v))
            .count();
        assert!(
            skew_fps < n * 2 / 100,
            "unexpected skewed FP count: {skew_fps}/{n}"
        );
    }
}
