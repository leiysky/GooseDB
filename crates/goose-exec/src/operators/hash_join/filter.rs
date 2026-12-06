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

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_vector::runtime_filter::CompressedBitsetPlan;
use goose_vector::BloomFilter;
use goose_vector::RuntimeFilter;

use super::*;
use crate::pool::MorselThreadPool;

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

impl HashJoinTable {
    pub(super) fn filter_for_key(
        &self,
        index: usize,
        name: &str,
        target: &DataType,
        sel: f64,
    ) -> Option<RuntimeFilter> {
        if !matches!(
            self.join_type,
            JoinType::Inner | JoinType::LeftSemi | JoinType::Right
        ) {
            return None;
        }
        let Some(table) = &self.index else {
            return Some(RuntimeFilter::empty(name));
        };
        if table.is_null_safe_key(index) {
            return None;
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
            let mut sketch = DistinctSketch::new();
            let mut min = None::<&str>;
            let mut max = None::<&str>;
            for v in strings() {
                sketch.add(goose_ir::hash::hash_bytes(v.as_bytes()));
                min = Some(min.map_or(v, |m| m.min(v)));
                max = Some(max.map_or(v, |m| m.max(v)));
            }
            let distinct = sketch.count();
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
        let value = |i: usize| -> Option<i64> {
            if key.is_null(i) {
                return None;
            }
            let v = match key {
                FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                    i64::from(values[i])
                }
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                    values[i]
                }
                FlatVector::Decimal128 { values, .. } => i64::try_from(values[i]).ok()?,
                _ => return None,
            };
            (!narrow || i32::try_from(v).is_ok()).then_some(v)
        };
        // An unrepresentable decimal could equal a probe value. Suppress this optional filter.
        if let FlatVector::Decimal128 { values, .. } = key {
            if (0..key.len()).any(|i| !key.is_null(i) && i64::try_from(values[i]).is_err()) {
                return None;
            }
        }
        let direct = table.direct_domain().filter(|&(lo, hi, _)| {
            !narrow || (i32::try_from(lo).is_ok() && i32::try_from(hi).is_ok())
        });
        let (lo, hi, distinct) = direct.unwrap_or_else(|| {
            let mut sketch = DistinctSketch::new();
            let (mut lo, mut hi) = (i64::MAX, i64::MIN);
            for v in (0..key.len()).filter_map(value) {
                lo = lo.min(v);
                hi = hi.max(v);
                sketch.add(goose_ir::hash::hash_u64(v as u64));
            }
            (lo, hi, sketch.count())
        });
        if lo > hi {
            return Some(RuntimeFilter::empty(name));
        }
        let span = i128::from(hi) - i128::from(lo);
        let range = if narrow {
            RuntimeFilter::from_i32_range(name, lo as i32, hi as i32, sel)
        } else {
            RuntimeFilter::from_i64_range(name, lo, hi, sel)
        };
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
                let fill = |worker: usize, bits: &mut [u64]| {
                    for v in
                        (worker * chunk..((worker + 1) * chunk).min(key.len())).filter_map(value)
                    {
                        let bit = (v as u64).wrapping_sub(lo as u64) as usize;
                        bits[bit / 64] |= 1 << (bit % 64);
                    }
                };
                let mut scratch =
                    MemoryReservation::new(self.rf_pool.clone(), "RuntimeFilterScratch");
                let bits = if workers == 1 {
                    let mut bits = vec![0; words];
                    fill(0, &mut bits);
                    bits
                } else if words.saturating_mul(workers).saturating_mul(8)
                    <= remaining.saturating_sub(words * 8)
                    && scratch
                        .try_grow(words.saturating_mul(workers).saturating_mul(8))
                        .is_ok()
                {
                    let locals = MorselThreadPool::global().map(workers, workers, |w| {
                        let mut bits = vec![0; words];
                        fill(w, &mut bits);
                        bits
                    });
                    let mut bits = vec![0; words];
                    for local in locals {
                        for (out, v) in bits.iter_mut().zip(local) {
                            *out |= v;
                        }
                    }
                    bits
                } else {
                    let bits = (0..words).map(|_| AtomicU64::new(0)).collect::<Vec<_>>();
                    MorselThreadPool::global().scope(workers, &|w| {
                        for v in (w * chunk..((w + 1) * chunk).min(key.len())).filter_map(value) {
                            let bit = (v as u64).wrapping_sub(lo as u64) as usize;
                            bits[bit / 64].fetch_or(1 << (bit % 64), Ordering::Relaxed);
                        }
                    });
                    bits.into_iter().map(AtomicU64::into_inner).collect()
                };
                return Some(if narrow {
                    RuntimeFilter::from_exact_i32_bitset(name, lo as i32, hi as i32, bits, sel)
                } else {
                    RuntimeFilter::from_exact_i64_bitset(name, lo, hi, bits, sel)
                });
            }
        }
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
            return Some(if narrow {
                RuntimeFilter::from_exact_i32_bitset(name, lo as i32, hi as i32, bits, sel)
            } else {
                RuntimeFilter::from_exact_i64_bitset(name, lo, hi, bits, sel)
            });
        }
        // A selective build can still reject most probe rows at twice the usual
        // load (about eight bits per distinct key). Insert every build key and
        // keep the range fallback if even this smaller filter is too expensive.
        let bloom_capacity = if bloom_bytes > remaining && sel < super::RF_MAX_SELECTIVITY {
            distinct.div_ceil(2)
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
            range.with_integer_bloom_budget(
                (0..key.len()).filter_map(value),
                bloom_capacity,
                sparse_bytes,
            )
        } else {
            (sel < super::RF_MAX_SELECTIVITY).then_some(range)
        }
    }
}
