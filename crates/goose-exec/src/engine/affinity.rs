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

//! Stage-local bounded-load rendezvous placement for immutable scan ranges.
use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::hash::hash_u64;
use goose_vector::IoMorsel;
use goose_vector::TableSource;
use parking_lot::Mutex;

use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::ExecError;

pub(crate) type TailClaimFn =
    Box<dyn Fn(u32, u32, u32) -> exn::Result<Vec<u32>, ExecError> + Send + Sync>;

pub(crate) struct ScanTailPool {
    scan_id: u32,
    tail_total: u32,
    exhausted: std::sync::atomic::AtomicBool,
    claim_lock: Mutex<()>,
    groups: Mutex<Vec<Vec<IoMorsel>>>,
    source: Arc<dyn TableSource>,
    claim_fn: Arc<TailClaimFn>,
}

impl ScanTailPool {
    pub(crate) fn claim_next_batch(
        &self,
        max_groups: u32,
    ) -> exn::Result<Vec<IoMorsel>, ExecError> {
        use std::sync::atomic::Ordering;
        if self.tail_total == 0 || self.exhausted.load(Ordering::Acquire) {
            return Ok(Vec::new());
        }
        // Serialize remote RPCs across drivers without holding the morsel slot vector lock.
        let _rpc_turn = self.claim_lock.lock();
        if self.exhausted.load(Ordering::Acquire) {
            return Ok(Vec::new());
        }
        let indices = (self.claim_fn)(self.scan_id, self.tail_total, max_groups.max(1))?;
        if indices.is_empty() {
            self.exhausted.store(true, Ordering::Release);
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        {
            let mut guard = self.groups.lock();
            for idx in indices {
                if let Some(slot) = guard.get_mut(idx as usize) {
                    out.append(slot);
                }
            }
        }
        if !out.is_empty() {
            self.source.arm_morsels(&out);
        }
        Ok(out)
    }
}

pub(crate) struct StageTailRuntime {
    scan_ordinals: Mutex<HashMap<usize, u32>>,
    claim_fn: Arc<TailClaimFn>,
    pools: Mutex<Vec<(usize, Arc<ScanTailPool>)>>,
}

impl StageTailRuntime {
    pub(crate) fn new(scan_ordinals: HashMap<usize, u32>, claim_fn: TailClaimFn) -> Self {
        Self {
            scan_ordinals: Mutex::new(scan_ordinals),
            claim_fn: Arc::new(claim_fn),
            pools: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn claim_scan_id(&self, spec_ptr: usize) -> Option<u32> {
        self.scan_ordinals.lock().remove(&spec_ptr)
    }

    pub(crate) fn register_pool(
        &self,
        key: usize,
        scan_id: u32,
        groups: Vec<Vec<IoMorsel>>,
        source: Arc<dyn TableSource>,
    ) {
        let Ok(tail_total) = u32::try_from(groups.len()) else {
            return;
        };
        if tail_total == 0 {
            return;
        }
        let pool = Arc::new(ScanTailPool {
            scan_id,
            tail_total,
            exhausted: std::sync::atomic::AtomicBool::new(false),
            claim_lock: Mutex::new(()),
            groups: Mutex::new(groups),
            source,
            claim_fn: Arc::clone(&self.claim_fn),
        });
        self.pools.lock().push((key, pool));
    }

    pub(crate) fn take_pool(&self, key: usize) -> Option<Arc<ScanTailPool>> {
        let mut guard = self.pools.lock();
        let pos = guard.iter().position(|&(k, _)| k == key)?;
        Some(guard.swap_remove(pos).1)
    }
}

pub(crate) fn path_hash(path: &str) -> u64 {
    goose_ir::hash::hash_bytes(path.as_bytes())
}

fn key(split: &IoMorsel, subdivide: bool) -> Option<u64> {
    let (object, range) = split.locality_key()?;
    let unit = hash_u64(path_hash(object) ^ hash_u64(range));
    if let IoMorsel::Custom(m) = split {
        if subdivide {
            return Some(hash_u64(unit ^ m.locality_offset()));
        }
    }
    Some(unit)
}

pub(super) struct Placements {
    ranges: Vec<(u64, u128)>,
    subdivide: bool,
    _charge: MemoryReservation,
}

impl Placements {
    pub(super) fn inventory(
        splits: &[IoMorsel],
        row_bytes: usize,
        workers: usize,
        stable_offsets: bool,
        pool: Option<Arc<MemoryPool>>,
    ) -> exn::Result<Option<Self>, ExecError> {
        let mut charge = MemoryReservation::new(pool, "Scan affinity");
        charge.try_resize(
            splits
                .len()
                .saturating_mul(size_of::<(u64, u128)>())
                .saturating_add(workers.saturating_mul(size_of::<u128>())),
        )?;
        let mut ranges = Vec::with_capacity(splits.len());
        let mut subdivide = false;
        loop {
            for split in splits {
                let IoMorsel::Custom(m) = split else {
                    return Ok(None);
                };
                let Some(range) = key(split, subdivide) else {
                    return Ok(None);
                };
                let bytes = m
                    .estimated_storage_bytes()
                    .unwrap_or_else(|| m.estimated_rows().saturating_mul(row_bytes) as u64);
                ranges.push((range, u128::from(bytes.max(1))));
            }
            ranges.sort_unstable_by_key(|&(key, _)| key);
            ranges.dedup_by(|next, first| {
                if next.0 != first.0 {
                    return false;
                }
                first.1 += next.1;
                true
            });
            if !stable_offsets || subdivide || ranges.len() >= workers || splits.len() < workers {
                break;
            }
            ranges.clear();
            subdivide = true;
        }
        Ok(Some(Self {
            ranges,
            subdivide,
            _charge: charge,
        }))
    }

    /// Assigns the largest `95%` of storage bytes via `5%`-slack bounded-load rendezvous hashing
    /// and, when `enable_tail` is true and at least `2 * ring.len()` distinct ranges exist, holds
    /// back the smallest ranges up to `5%` of total bytes (Winsorized LPT tail) in canonical key
    /// order so fast workers can claim them dynamically at end-of-stage.
    pub(super) fn retain_with_tail(
        mut self,
        splits: &mut Vec<IoMorsel>,
        ring: &[u64],
        shard: usize,
        shared_cache: bool,
        enable_tail: bool,
    ) -> exn::Result<Vec<Vec<IoMorsel>>, ExecError> {
        const TAIL_ASSIGNED_FLAG: u128 = 1_u128 << 64;
        let tail_count = if enable_tail && !shared_cache && self.ranges.len() >= ring.len() * 2 {
            let total: u128 = self.ranges.iter().map(|&(_, w)| w).sum();
            let tail_budget = total / 20;
            if tail_budget > 0 {
                let mut by_size: Vec<usize> = (0..self.ranges.len()).collect();
                by_size.sort_unstable_by_key(|&i| (self.ranges[i].1, self.ranges[i].0));
                let max_tail = self.ranges.len().saturating_sub(ring.len());
                let mut acc = 0_u128;
                let mut chosen = Vec::new();
                for idx in by_size {
                    if chosen.len() >= max_tail {
                        break;
                    }
                    let w = self.ranges[idx].1;
                    if acc.saturating_add(w) > tail_budget {
                        break;
                    }
                    acc += w;
                    chosen.push(idx);
                }
                // Canonicalize tail ordinal order by storage range key so every worker derives
                // identical `0..K` tail slots regardless of tie order.
                chosen.sort_unstable_by_key(|&i| self.ranges[i].0);
                if chosen.is_empty() {
                    assign(&mut self.ranges, ring, shared_cache);
                    0
                } else {
                    let mut is_tail = vec![false; self.ranges.len()];
                    for (tail_ord, &idx) in chosen.iter().enumerate() {
                        is_tail[idx] = true;
                        self.ranges[idx].1 = TAIL_ASSIGNED_FLAG | (tail_ord as u128);
                    }
                    let mut static_ranges: Vec<(u64, u128)> = self
                        .ranges
                        .iter()
                        .enumerate()
                        .filter(|&(i, _)| !is_tail[i])
                        .map(|(_, &pair)| pair)
                        .collect();
                    assign_with_slack(&mut static_ranges, ring, shared_cache, true);
                    static_ranges.sort_unstable_by_key(|&(k, _)| k);
                    for (i, pair) in self.ranges.iter_mut().enumerate() {
                        if !is_tail[i] {
                            let pos = static_ranges
                                .binary_search_by_key(&pair.0, |&(k, _)| k)
                                .expect("static range key present");
                            pair.1 = static_ranges[pos].1;
                        }
                    }
                    chosen.len()
                }
            } else {
                assign(&mut self.ranges, ring, shared_cache);
                0
            }
        } else {
            assign(&mut self.ranges, ring, shared_cache);
            0
        };
        self.ranges.sort_unstable_by_key(|&(key, _)| key);
        let mut tail_groups: Vec<Vec<IoMorsel>> = (0..tail_count).map(|_| Vec::new()).collect();
        let mut static_kept = Vec::with_capacity(splits.len());
        let mut unknown = false;
        for s in splits.drain(..) {
            let tag = key(&s, self.subdivide)
                .and_then(|k| self.ranges.binary_search_by_key(&k, |&(rk, _)| rk).ok())
                .map(|idx| self.ranges[idx].1);
            match tag {
                None => unknown = true,
                Some(v) if (v & TAIL_ASSIGNED_FLAG) != 0 => {
                    let ord = (v & !TAIL_ASSIGNED_FLAG) as usize;
                    tail_groups[ord].push(s);
                }
                Some(owner) if owner == shard as u128 => {
                    static_kept.push(s);
                }
                Some(_) => {}
            }
        }
        *splits = static_kept;
        if unknown {
            exn::bail!(ExecError::internal(
                "Filtered scan range is absent from the shared affinity inventory"
            ));
        }
        Ok(tail_groups)
    }
}

/// Reuse each range's byte-weight slot for its assigned worker once priced.
fn assign(ranges: &mut [(u64, u128)], ring: &[u64], shared_cache: bool) {
    assign_with_slack(ranges, ring, shared_cache, false);
}

fn assign_with_slack(
    ranges: &mut [(u64, u128)],
    ring: &[u64],
    shared_cache: bool,
    tight_5pct_slack: bool,
) {
    let total: u128 = ranges.iter().map(|&(_, w)| w).sum();
    // With a shared cache, assign each group to the lightest worker. Separate
    // disks allow 25% slack to keep ranges on their rendezvous owners, or 5%
    // slack when paired with a 5% Winsorized dynamic tail (`1.05 * 0.95 <= 1.0`).
    let ceiling = if shared_cache {
        0
    } else if tight_5pct_slack {
        (total * 21).div_ceil(20 * ring.len() as u128)
    } else {
        (total * 5).div_ceil(4 * ring.len() as u128)
    };
    ranges.sort_unstable_by_key(|&(k, w)| (std::cmp::Reverse(w), k));
    let mut load = vec![0_u128; ring.len()];
    for (key, weight) in ranges {
        let bytes = *weight;
        // If no worker can accept an indivisible range, minimize the overflow.
        let owner = (0..ring.len())
            .min_by_key(|&i| {
                let overflow = (load[i] + bytes).saturating_sub(ceiling);
                (
                    overflow,
                    std::cmp::Reverse(hash_u64(*key ^ ring[i])),
                    std::cmp::Reverse(ring[i]),
                )
            })
            .expect("a distributed scan has workers");
        load[owner] += bytes;
        *weight = owner as u128;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn placement(
        weights: &[(u64, u128)],
        ring: &[u64],
        shared_cache: bool,
    ) -> (HashMap<u64, u64>, Vec<u128>) {
        let mut ranges = weights.to_vec();
        assign(&mut ranges, ring, shared_cache);
        let assigned: HashMap<_, _> = ranges
            .into_iter()
            .map(|(key, slot)| (key, ring[slot as usize]))
            .collect();
        let mut load = vec![0; ring.len()];
        for (key, bytes) in weights {
            load[ring.iter().position(|id| *id == assigned[key]).unwrap()] += *bytes;
        }
        (assigned, load)
    }

    #[test]
    fn shared_page_cache_balances_large_and_small_ranges_across_worker_orders() {
        let ranges = [(3, 1), (8, 1), (1, 7), (5, 5), (6, 1), (7, 1)];
        let (owners, load) = placement(&ranges, &[19, 31], true);
        assert_eq!(load, [8, 8]);
        assert_eq!(owners, placement(&ranges, &[31, 19], true).0);
    }

    #[test]
    fn range_affinity_is_byte_bounded_and_restores_the_same_cache_owners() {
        let workers = [31, 26, 19, 63];
        let equal: Vec<_> = (0..1024).map(|i| (i, 4096)).collect();
        let (ids, load) = placement(&equal, &workers, false);
        assert!(load.iter().all(|n| *n <= 1_310_720));
        let mut reversed = equal.clone();
        reversed.reverse();
        assert_eq!(ids, placement(&reversed, &[63, 19, 26, 31], false).0);
        let survivors = placement(&equal, &workers[1..], false).0;
        assert!(ids
            .iter()
            .all(|(key, id)| *id == workers[0] || survivors[key] == *id));
        let mixed: Vec<_> = (0..128).map(|i| (i, 1 + u128::from(i).pow(2))).collect();
        let total: u128 = mixed.iter().map(|(_, bytes)| *bytes).sum();
        assert!(placement(&mixed, &workers, false)
            .1
            .iter()
            .all(|n| *n <= (5 * total).div_ceil(16)));
        let (_, load) = placement(&[(7, 9999), (8, 1), (9, 1)], &workers, false);
        assert_eq!(*load.iter().max().unwrap(), 9999);
    }

    #[test]
    fn winsorized_5pct_tail_holds_smallest_ranges_and_covers_all_splits_once() {
        #[derive(Debug)]
        struct TestSplit {
            id: usize,
            file: String,
            bytes: u64,
        }
        impl goose_vector::CustomMorsel for TestSplit {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn estimated_rows(&self) -> usize {
                100
            }
            fn estimated_storage_bytes(&self) -> Option<u64> {
                Some(self.bytes)
            }
            fn planned_scan_bytes(&self) -> Option<u64> {
                Some(self.bytes)
            }
            fn locality_key(&self) -> Option<&str> {
                Some(&self.file)
            }
        }

        let ring = [101_u64, 203, 307, 409];
        // 100 files with sizes 100..=199 KiB (total 14,950 KiB; 5% budget = 747 KiB => 7 smallest
        // files of 100..=106 KiB totaling 721 KiB <= 747 KiB).
        let make_splits = || -> Vec<IoMorsel> {
            (0..100)
                .map(|i| {
                    IoMorsel::Custom(Arc::new(TestSplit {
                        id: i,
                        file: format!("s3://bucket/part-{i:04}.parquet"),
                        bytes: (100 + i as u64) * 1024,
                    }))
                })
                .collect()
        };
        let split_id = |m: &IoMorsel| match m {
            IoMorsel::Custom(c) => c.as_any().downcast_ref::<TestSplit>().unwrap().id,
            _ => unreachable!(),
        };

        let mut static_union = Vec::new();
        let mut reference_tail: Option<Vec<Vec<usize>>> = None;
        for shard in 0..ring.len() {
            let mut splits = make_splits();
            let inv = Placements::inventory(&splits, 16, ring.len(), false, None)
                .unwrap()
                .unwrap();
            let tail = inv
                .retain_with_tail(&mut splits, &ring, shard, false, true)
                .unwrap();
            let tail_ids: Vec<Vec<usize>> = tail
                .iter()
                .map(|g| g.iter().map(split_id).collect())
                .collect();
            assert_eq!(tail_ids.len(), 7);
            for ids in &tail_ids {
                assert_eq!(ids.len(), 1);
                assert!(
                    ids[0] < 7,
                    "only the 7 smallest files belong in the 5% tail"
                );
            }
            if let Some(ref prev) = reference_tail {
                assert_eq!(
                    &tail_ids, prev,
                    "canonical tail order must match across shards"
                );
            } else {
                reference_tail = Some(tail_ids);
            }
            let shard_bytes: u64 = splits.iter().filter_map(|m| m.planned_scan_bytes()).sum();
            // Even the heaviest static shard stays strictly below 100% of ideal 1/4 total bytes
            // (`1.05 * 0.95 = 0.9975 < 1.0`).
            assert!(shard_bytes <= (14_950 * 1024) / 4);
            static_union.extend(splits.iter().map(split_id));
        }
        let mut all_ids = static_union;
        for group in reference_tail.unwrap() {
            all_ids.extend(group);
        }
        all_ids.sort_unstable();
        assert_eq!(all_ids, (0..100).collect::<Vec<_>>());
    }
}
