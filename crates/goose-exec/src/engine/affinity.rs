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
use std::sync::Arc;

use goose_ir::hash::hash_u64;
use goose_vector::IoMorsel;

use crate::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

pub(crate) fn path_hash(path: &str) -> u64 {
    goose_ir::hash::hash_bytes(path.as_bytes())
}

fn key(split: &IoMorsel, subdivide: bool) -> Option<u64> {
    let (object, range) = split.locality_key()?;
    let unit = hash_u64(path_hash(object) ^ hash_u64(range));
    if let IoMorsel::Custom(m) = split
        && subdivide
    {
        return Some(hash_u64(unit ^ m.locality_offset()));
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

    pub(super) fn retain(
        mut self,
        splits: &mut Vec<IoMorsel>,
        ring: &[u64],
        shard: usize,
        shared_cache: bool,
    ) -> exn::Result<(), ExecError> {
        assign(&mut self.ranges, ring, shared_cache);
        self.ranges.sort_unstable_by_key(|&(key, _)| key);
        let mut unknown = false;
        splits.retain(|s| {
            let owner = key(s, self.subdivide)
                .and_then(|key| self.ranges.binary_search_by_key(&key, |&(k, _)| k).ok())
                .map(|idx| self.ranges[idx].1);
            unknown |= owner.is_none();
            owner == Some(shard as u128)
        });
        if unknown {
            exn::bail!(ExecError::internal(
                "Filtered scan range is absent from the shared affinity inventory"
            ));
        }
        Ok(())
    }
}

/// Reuse each range's byte-weight slot for its assigned worker once priced.
fn assign(ranges: &mut [(u64, u128)], ring: &[u64], shared_cache: bool) {
    let total: u128 = ranges.iter().map(|&(_, w)| w).sum();
    // With a shared cache, assign each group to the lightest worker. Separate
    // disks allow 25% slack to keep ranges on their rendezvous owners.
    let ceiling = if shared_cache {
        0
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
        assert!(
            ids.iter()
                .all(|(key, id)| *id == workers[0] || survivors[key] == *id)
        );
        let mixed: Vec<_> = (0..128).map(|i| (i, 1 + u128::from(i).pow(2))).collect();
        let total: u128 = mixed.iter().map(|(_, bytes)| *bytes).sum();
        assert!(
            placement(&mixed, &workers, false)
                .1
                .iter()
                .all(|n| *n <= (5 * total).div_ceil(16))
        );
        let (_, load) = placement(&[(7, 9999), (8, 1), (9, 1)], &workers, false);
        assert_eq!(*load.iter().max().unwrap(), 9999);
    }
}
