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

//! Probabilistic membership tests and their optional complete list of pruning keys.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::hash::hash_u64;

// Each block has 64 bits. Four expected keys per block targets 16 bits per key;
// sparse_key_bytes uses the 512-byte minimum for tiny lists. Budgeted lists may use up to 8 KiB.
const TARGET_KEYS_PER_BLOCK: usize = 4;
const MIN_BLOCKS: usize = 64;
const MAX_METADATA_KEY_BYTES: usize = 8 * 1024;
// Select the block with low hash bits and its three probes with disjoint high six-bit slices.
const PROBE_SHIFTS: [u32; 3] = [46, 52, 58];
// Engage range-blocked locality mapping once the Bloom filter exceeds L1D (4,096 * 8 = 32 KiB).
pub const RANGE_BLOCK_MIN_BLOCKS: usize = 4_096;
// Per-block popcount threshold above which a 64-bit word is considered overloaded
// ((44/64)^3 ~= 32.5% block false-positive rate, versus ~11-20 bits set on uniform filters).
const RANGE_BLOCK_OVERLOAD_BITS: u32 = 44;

/// Monotonic fixed-point range mapping `[min, min + span] -> 0..num_blocks`
/// via one 64x64->128 high-multiply (`(off * scale) >> 64`).
/// Preserves L1/L2 cache locality for sorted or clustered integer keys while
/// keeping three independent hashed bit probes inside each 64-bit block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeBlock {
    min: i64,
    span: u64,
    scale: u64,
}

impl RangeBlock {
    /// Returns a range mapping when `num_blocks >= RANGE_BLOCK_MIN_BLOCKS` and
    /// `span >= num_blocks`, guaranteeing `scale` fits in `u64` and every offset
    /// in `0..=span` maps strictly inside `0..num_blocks`.
    #[inline]
    pub fn try_new(min: i64, max: i64, num_blocks: usize) -> Option<Self> {
        if min > max || num_blocks < RANGE_BLOCK_MIN_BLOCKS {
            return None;
        }
        let span = max.abs_diff(min);
        if span < num_blocks as u64 {
            return None;
        }
        let scale = (((num_blocks as u128) << 64) / (u128::from(span) + 1)) as u64;
        Some(Self { min, span, scale })
    }

    #[inline(always)]
    pub fn block_index(self, key: i64) -> Option<usize> {
        let off = (key as u64).wrapping_sub(self.min as u64);
        if off > self.span {
            return None;
        }
        Some((((u128::from(off)) * (u128::from(self.scale))) >> 64) as usize)
    }
}

#[inline(always)]
pub fn probe_mask_for_hash(hash: u64) -> u64 {
    let bit = |shift| 1u64 << ((hash >> shift) & u64::from(u64::BITS - 1));
    let [first, second, third] = PROBE_SHIFTS;
    bit(first) | bit(second) | bit(third)
}

#[inline]
fn probe_mask(hash: u64) -> u64 {
    probe_mask_for_hash(hash)
}

/// Cache-friendly 64-bit register-blocked Bloom filter (3 probes per 64-bit word).
#[derive(Debug, Clone, PartialEq)]
pub struct BloomFilter {
    blocks: Vec<u64>,
    shared_blocks: Option<Arc<Vec<u64>>>,
    mask: usize,
    range_block: Option<RangeBlock>,
    // Complete integer key set, when small enough to prune gaps in file metadata.
    sparse_keys: Vec<i64>,
}

impl BloomFilter {
    fn block_count(expected_keys: usize) -> usize {
        (expected_keys / TARGET_KEYS_PER_BLOCK)
            .max(MIN_BLOCKS)
            .next_power_of_two()
    }

    /// Returns the allocation size in bytes for a Bloom filter sized to `expected_keys`.
    #[inline]
    pub fn estimated_bytes(expected_keys: usize) -> usize {
        let num_blocks = Self::block_count(expected_keys);
        num_blocks.saturating_mul(std::mem::size_of::<u64>())
    }

    /// Size limit for tiny literal lists and convenience builders without a metadata budget.
    pub fn sparse_key_bytes(rows: usize) -> usize {
        let bytes = rows.saturating_mul(size_of::<i64>());
        if bytes <= Self::estimated_bytes(0) {
            bytes
        } else {
            0
        }
    }

    /// Keep metadata pruning keys within 8 KiB and the joint Bloom allocation
    /// within four times the standalone Bloom size.
    pub fn metadata_key_bytes(rows: usize, distinct: usize) -> usize {
        let bytes = rows.saturating_mul(size_of::<i64>());
        let bloom = Self::estimated_bytes(distinct);
        if bytes <= MAX_METADATA_KEY_BYTES
            && bytes.saturating_add(bloom)
                <= bloom.saturating_mul(super::EXACT_FILTER_BUDGET_MULTIPLIER)
        {
            bytes
        } else {
            0
        }
    }

    pub fn block_count_for(expected_keys: usize) -> usize {
        Self::block_count(expected_keys)
    }

    /// Returns true when a range-blocked Bloom array has not suffered skew-induced
    /// block saturation (at most 10% of populated blocks exceed 44/64 set bits).
    pub fn range_blocks_healthy(blocks: &[u64]) -> bool {
        let mut non_empty = 0usize;
        let mut overloaded = 0usize;
        for &word in blocks {
            if word != 0 {
                non_empty += 1;
                if word.count_ones() > RANGE_BLOCK_OVERLOAD_BITS {
                    overloaded += 1;
                }
            }
        }
        overloaded.saturating_mul(10) <= non_empty
    }

    pub fn from_built_blocks(blocks: Vec<u64>, range_block: Option<RangeBlock>) -> Self {
        assert!(blocks.len().is_power_of_two());
        Self {
            mask: blocks.len() - 1,
            blocks,
            shared_blocks: None,
            range_block,
            sparse_keys: Vec::new(),
        }
    }

    pub fn with_expected_keys(expected_keys: usize) -> Self {
        let num_blocks = Self::block_count(expected_keys);
        Self {
            blocks: vec![0u64; num_blocks],
            shared_blocks: None,
            mask: num_blocks - 1,
            range_block: None,
            sparse_keys: Vec::new(),
        }
    }

    /// Shared blocks received from an exchange, without retaining a second copy.
    pub fn from_blocks(words: Arc<Vec<u64>>) -> Self {
        assert!(words.len().is_power_of_two());
        Self {
            mask: words.len() - 1,
            blocks: Vec::new(),
            shared_blocks: Some(words),
            range_block: None,
            sparse_keys: Vec::new(),
        }
    }

    /// Block index and probe bits of `hash` in a ring of `len` (a power of two) words.
    #[inline(always)]
    fn block_probe(len: usize, hash: u64) -> (usize, u64) {
        ((hash as usize) & (len - 1), probe_mask(hash))
    }

    pub fn insert_block_hash(blocks: &mut [u64], hash: u64) {
        let (i, m) = Self::block_probe(blocks.len(), hash);
        blocks[i] |= m;
    }

    /// Concurrent form of [`Self::insert_block_hash`] with the same bit layout.
    /// Reads first so duplicate keys do not contend for the cache line.
    #[inline]
    pub fn insert_block_hash_atomic(blocks: &[AtomicU64], hash: u64) {
        let (i, m) = Self::block_probe(blocks.len(), hash);
        let slot = &blocks[i];
        if slot.load(Ordering::Relaxed) & m != m {
            slot.fetch_or(m, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn insert_hash(&mut self, h: u64) {
        debug_assert!(
            self.range_block.is_none(),
            "cannot insert hashed keys into a range-blocked BloomFilter"
        );
        if let Some(blocks) = self.shared_blocks.take() {
            self.blocks = Arc::unwrap_or_clone(blocks);
        }
        Self::insert_block_hash(&mut self.blocks, h);
    }

    #[inline]
    pub fn range_block(&self) -> Option<RangeBlock> {
        self.range_block
    }

    #[inline]
    pub fn blocks_slice(&self) -> &[u64] {
        self.blocks().as_slice()
    }

    #[inline]
    pub fn might_contain_hash(&self, h: u64) -> bool {
        debug_assert!(
            self.range_block.is_none(),
            "range-blocked BloomFilter must be probed via might_contain_i64"
        );
        let idx = (h as usize) & self.mask;
        let m = probe_mask(h);
        (self.blocks()[idx] & m) == m
    }

    #[inline]
    pub fn might_contain_i64(&self, key: i64) -> bool {
        let h = hash_u64(key as u64);
        let idx = if let Some(rb) = self.range_block {
            let Some(idx) = rb.block_index(key) else {
                return false;
            };
            idx
        } else {
            (h as usize) & self.mask
        };
        let m = probe_mask(h);
        (self.blocks()[idx] & m) == m
    }

    pub(super) fn from_integer_keys(
        keys: impl Iterator<Item = i64>,
        distinct: usize,
        sparse_bytes: usize,
    ) -> Self {
        let mut filter = BloomFilter::with_expected_keys(distinct);
        let retain = keys.size_hint().1.is_some_and(|n| {
            let bytes = BloomFilter::metadata_key_bytes(n, distinct);
            bytes != 0 && bytes <= sparse_bytes
        });
        if retain {
            filter
                .sparse_keys
                .reserve_exact(keys.size_hint().1.unwrap());
        }
        for key in keys {
            filter.insert_hash(hash_u64(key as u64));
            if retain {
                filter.sparse_keys.push(key);
            }
        }
        filter.sparse_keys.sort_unstable();
        filter.sparse_keys.dedup();
        filter
    }

    pub(super) fn sorted_keys(&self) -> &[i64] {
        &self.sparse_keys
    }

    pub(super) fn allocated_bytes(&self) -> usize {
        self.blocks().capacity() * size_of::<u64>() + self.sparse_keys.capacity() * size_of::<i64>()
    }

    fn blocks(&self) -> &Vec<u64> {
        self.shared_blocks.as_deref().unwrap_or(&self.blocks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_filters_keep_the_block_selector_independent_of_the_probes() {
        // With 262144 blocks, low-bit probes overlap the 18-bit block selector.
        // Insert even integer keys and probe the disjoint odd half of the same domain.
        const KEYS: u64 = 1_000_000;
        let mut filter = BloomFilter::with_expected_keys(KEYS as usize);
        for key in 0..KEYS {
            filter.insert_hash(hash_u64(2 * key));
        }
        let mut false_positives = 0;
        for key in 0..KEYS {
            assert!(filter.might_contain_hash(hash_u64(2 * key)));
            false_positives += usize::from(filter.might_contain_hash(hash_u64(2 * key + 1)));
        }
        // A three-probe blocked filter at this load admits about one percent.
        assert!(
            false_positives < KEYS as usize * 15 / 1000,
            "{false_positives}"
        );
    }

    #[test]
    fn range_block_maps_endpoints_and_extremes_within_bounds() {
        assert!(RangeBlock::try_new(0, 1_000_000, 1024).is_none());
        assert!(RangeBlock::try_new(100, 50, RANGE_BLOCK_MIN_BLOCKS).is_none());
        assert!(RangeBlock::try_new(0, 100, RANGE_BLOCK_MIN_BLOCKS).is_none());

        for (min, max, blocks) in [
            (1_i64, 600_000_000_i64, 1 << 21),
            (-1_000_000_i64, 1_000_000_i64, RANGE_BLOCK_MIN_BLOCKS),
            (i64::MIN, i64::MAX, 1 << 16),
        ] {
            let rb = RangeBlock::try_new(min, max, blocks).unwrap();
            let lo_idx = rb.block_index(min).unwrap();
            let hi_idx = rb.block_index(max).unwrap();
            assert_eq!(lo_idx, 0);
            assert!(hi_idx < blocks);
            assert!(hi_idx >= blocks - 2, "hi_idx={hi_idx} blocks={blocks}");
            let mid = min.midpoint(max);
            let mid_idx = rb.block_index(mid).unwrap();
            assert!(lo_idx <= mid_idx && mid_idx <= hi_idx);
            if min > i64::MIN {
                assert!(rb.block_index(min - 1).is_none());
            }
            if max < i64::MAX {
                assert!(rb.block_index(max + 1).is_none());
            }
        }
    }

    #[test]
    fn range_blocks_healthy_accepts_uniform_and_rejects_skewed() {
        let uniform = vec![0x0000_0FFF_u64; RANGE_BLOCK_MIN_BLOCKS];
        assert!(BloomFilter::range_blocks_healthy(&uniform));

        let mut skewed = vec![0u64; RANGE_BLOCK_MIN_BLOCKS];
        skewed[0] = u64::MAX;
        skewed[RANGE_BLOCK_MIN_BLOCKS - 1] = 0x7;
        assert!(!BloomFilter::range_blocks_healthy(&skewed));
    }
}
