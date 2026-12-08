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

//! Bounded physical-property estimates for distributed inner-join enumeration.
//! These estimates select an equivalent logical tree; execution still proves
//! both input distributions and inserts exchanges in the physical planner.
use super::*;

// At most 32 edges, each contributing at most two distinct column slots.
type HashKeys = u64;

#[derive(Clone, Copy)]
struct Witness {
    hash: HashKeys,
    traffic: f64,
    left_set: usize,
    left_variant: usize,
    right_variant: usize,
}

impl Witness {
    const EMPTY: Self = Self {
        hash: 0,
        traffic: f64::INFINITY,
        left_set: 0,
        left_variant: 0,
        right_variant: 0,
    };
}

fn retain<const N: usize>(front: &mut [Witness; N], candidate: Witness, local: bool) {
    if !candidate.traffic.is_finite() {
        return;
    }
    if local {
        let old = &mut front[0];
        if candidate.traffic < old.traffic
            || (candidate.traffic == old.traffic && candidate.left_set < old.left_set)
        {
            *old = candidate;
        }
        return;
    }
    if let Some(i) = front
        .iter()
        .position(|w| w.traffic.is_finite() && w.hash == candidate.hash)
    {
        if candidate.traffic >= front[i].traffic {
            return;
        }
        front[i..].rotate_left(1);
        front[N - 1] = Witness::EMPTY;
    }
    // Subset witnesses are referenced by index only after its frontier is complete.
    if let Some(i) = front.iter().position(|w| {
        candidate
            .traffic
            .total_cmp(&w.traffic)
            .then(candidate.hash.cmp(&w.hash))
            .then(candidate.left_set.cmp(&w.left_set))
            .is_lt()
    }) {
        front[i..].rotate_right(1);
        front[i] = candidate;
    }
}

/// Estimate which input layout survives the pairwise physical join choice. Actual
/// worker routing is never inferred from this estimate.
fn estimated_delivery(
    left: HashKeys,
    right: HashKeys,
    lk: HashKeys,
    rk: HashKeys,
    left_bytes: u64,
    right_bytes: u64,
    network: JoinReorder,
) -> (HashKeys, u64) {
    let left_aligned = left & lk != 0;
    let right_aligned = right & rk != 0;
    let repart = (if left_aligned { 0 } else { left_bytes }).saturating_add(if right_aligned {
        0
    } else {
        right_bytes
    });
    // Inner-join equality makes both names usable only after this join.
    let mut delivered = lk | rk;
    if left_aligned {
        delivered |= left;
    }
    if right_aligned {
        delivered |= right;
    }
    let repart_cost = goose_ir::stats::repartition_exchange_cost(
        repart,
        network.broadcast_threshold,
        network.workers,
    );
    let broadcast = |build, probe| {
        goose_ir::stats::broadcast_exchange_cost(
            build,
            probe,
            Some(repart_cost),
            network.broadcast_threshold,
            network.workers,
        )
    };
    let right_bcast = broadcast(right_bytes, left_bytes);
    let left_bcast = broadcast(left_bytes, right_bytes);
    if let Some(b) = right_bcast.filter(|&b| b <= repart_cost && left_bcast.is_none_or(|l| b <= l))
    {
        (if left_aligned { delivered } else { left }, b)
    } else if let Some(b) = left_bcast.filter(|&b| b <= repart_cost) {
        (if right_aligned { delivered } else { right }, b)
    } else {
        (delivered, repart)
    }
}

fn recover<const N: usize>(set: usize, variant: usize, subsets: &[[Witness; N]]) -> JoinTree {
    if set.is_power_of_two() {
        return JoinTree::Leaf(set.trailing_zeros() as usize);
    }
    let w = subsets[set][variant];
    JoinTree::join(
        recover(w.left_set, w.left_variant, subsets),
        recover(set ^ w.left_set, w.right_variant, subsets),
    )
}

type KeyPair = ((usize, HashKeys), (usize, HashKeys));

pub(super) struct Layout {
    keys: Vec<KeyPair>,
    bytes: Vec<u64>,
    row_width: f64,
    pool: JoinReorder,
}

impl Layout {
    pub(super) fn new(
        leaves: &[LogicalPlan],
        edges: &[EquiEdge],
        rows: &[f64],
        pool: JoinReorder,
    ) -> Option<Self> {
        // Bound crossing-edge work as well as subset count and witnesses per subset.
        if edges.len() > 32 {
            return None;
        }
        let schemas: Vec<_> = leaves.iter().map(LogicalPlan::schema).collect();
        // A coercion can rehash a key; do not assign it the source slot's distribution.
        let slots: Vec<_> = edges
            .iter()
            .map(|e| {
                let ls = &schemas[e.left_leaf];
                let rs = &schemas[e.right_leaf];
                let a = goose_ir::properties::column_slot(&e.left_expr, ls)?;
                let b = goose_ir::properties::column_slot(&e.right_expr, rs)?;
                (ls.field(a).data_type == rs.field(b).data_type)
                    .then_some(((e.left_leaf, a), (e.right_leaf, b)))
            })
            .collect::<Option<_>>()?;
        // With unknown leaf layouts a hash can matter to an ancestor only when a
        // later edge uses the same output slot. Otherwise retain the row-cost plan.
        let mut seen = HashSet::new();
        if !slots
            .iter()
            .flat_map(|&(a, b)| [a, b])
            .any(|key| !seen.insert(key))
        {
            return None;
        }
        let mut indices = HashMap::new();
        let mut bit = |slot| {
            let next = indices.len();
            1u64 << *indices.entry(slot).or_insert(next)
        };
        let keys: Vec<_> = slots
            .iter()
            .map(|&(a, b)| ((a.0, bit(a)), (b.0, bit(b))))
            .collect();
        let mut widths = vec![0usize; rows.len()];
        let mut bytes = vec![0u64; rows.len()];
        // The existing build/probe work model is in rows. A typical leaf row width
        // puts it in the same byte units as estimated exchange traffic.
        let row_width = (schemas.iter().map(Schema::nominal_row_bytes).sum::<usize>()
            / leaves.len())
        .max(1) as f64;
        for set in 1..rows.len() {
            let leaf = set.trailing_zeros() as usize;
            widths[set] = widths[set & (set - 1)].saturating_add(schemas[leaf].nominal_row_bytes());
            bytes[set] = (rows[set] * widths[set] as f64).ceil() as u64;
        }
        Some(Self {
            keys,
            bytes,
            row_width,
            pool,
        })
    }
}

/// The same connected-subset search uses one row-cost witness on a single worker
/// and bounded hash-delivery alternatives when all equivalent bases can price traffic.
pub(super) fn search<const N: usize>(
    neighbors: &[usize],
    rows: &[f64],
    layout: Option<&Layout>,
) -> Option<(JoinTree, f64)> {
    let keys = layout.map_or(&[][..], |layout| &layout.keys);
    let row_width = layout.map_or(1., |layout| layout.row_width);
    let mut front = vec![[Witness::EMPTY; N]; rows.len()];
    for set in 1..rows.len() {
        if set.is_power_of_two() {
            front[set][0].traffic = 0.;
            continue;
        }
        let inside = |leaf| set & (1usize << leaf) != 0;
        let future = keys
            .iter()
            .filter_map(|&(a, b)| match (inside(a.0), inside(b.0)) {
                (true, false) => Some(a.1),
                (false, true) => Some(b.1),
                _ => None,
            })
            .fold(0, |mask, bit| mask | bit);
        let mut winners = [Witness::EMPTY; N];
        for (left, right) in connected_splits(set, neighbors) {
            if front[left][0].traffic.is_finite() && front[right][0].traffic.is_finite() {
                let mut crossing = keys.iter().filter_map(|&(a, b)| {
                    if !inside(a.0) || !inside(b.0) {
                        return None;
                    }
                    match (left & (1 << a.0) != 0, left & (1 << b.0) != 0) {
                        (true, false) => Some((a.1, b.1)),
                        (false, true) => Some((b.1, a.1)),
                        _ => None,
                    }
                });
                let pair = crossing.next().filter(|_| crossing.next().is_none());
                let work = join_work(rows, left, right) * row_width;
                for (li, l) in front[left]
                    .iter()
                    .take_while(|w| w.traffic.is_finite())
                    .enumerate()
                {
                    for (ri, r) in front[right]
                        .iter()
                        .take_while(|w| w.traffic.is_finite())
                        .enumerate()
                    {
                        let (lk, rk) = pair.unwrap_or_default();
                        let (hash, net) = layout.map_or((0, 0), |layout| {
                            estimated_delivery(
                                l.hash,
                                r.hash,
                                lk,
                                rk,
                                layout.bytes[left],
                                layout.bytes[right],
                                layout.pool,
                            )
                        });
                        retain(
                            &mut winners,
                            Witness {
                                hash: hash & future,
                                traffic: l.traffic + r.traffic + work + net as f64,
                                left_set: left,
                                left_variant: li,
                                right_variant: ri,
                            },
                            layout.is_none(),
                        );
                    }
                }
            }
        }
        front[set] = winners;
    }
    let best = front.last()?.first().filter(|w| w.traffic.is_finite())?;
    Some((recover(rows.len() - 1, 0, &front), best.traffic))
}

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::TableScanSpec;

    use super::*;

    #[test]
    fn an_inner_join_delivers_hash_keys_from_both_sides() {
        let network = JoinReorder {
            workers: 3,
            broadcast_threshold: 0,
        };
        let (ab, first_cost) = estimated_delivery(0, 0, 1, 2, 800, 600, network);
        assert_eq!((ab, first_cost), (3, 1400));
        // Join the third input on B's key after repartitioning the first pair on A = B.
        assert_eq!(
            estimated_delivery(ab, 0, 2, 4, 1000, 700, network),
            (7, 700)
        );
        // A different key on B still needs to repartition both inputs.
        assert_eq!(
            estimated_delivery(ab, 0, 8, 4, 1000, 700, network),
            (12, 1700)
        );
    }

    #[test]
    fn additional_witness_can_save_a_later_repartition_under_the_same_cost_model() {
        let scans = [
            ("f", vec!["x", "y"]),
            ("a", vec!["a"]),
            ("b", vec!["b"]),
            ("c", vec!["c"]),
        ];
        let leaves: Vec<_> = scans
            .into_iter()
            .map(|(name, cols)| {
                LogicalPlan::TableScan(TableScanSpec::new(
                    name,
                    Schema::new(
                        cols.into_iter()
                            .map(|column| Field::new(column, DataType::Int64, true))
                            .collect(),
                    ),
                ))
            })
            .collect();
        let edges: Vec<_> = [(1, "x", "a"), (2, "y", "b"), (3, "x", "c")]
            .into_iter()
            .map(|(i, l, r)| EquiEdge {
                left_leaf: 0,
                right_leaf: i,
                left_expr: col(l),
                right_expr: col(r),
            })
            .collect();
        let ests: Vec<_> = [4., 4., 4., 10.]
            .into_iter()
            .map(|n| CardinalityEstimate {
                est_rows: n,
                base_rows: n,
            })
            .collect();
        let (neighbors, rows) = subset_estimates(&ests, &edges);
        let network = JoinReorder {
            workers: 3,
            broadcast_threshold: 0,
        };
        let layout = Layout::new(&leaves, &edges, &rows, network).unwrap();
        let one = search::<1>(&neighbors, &rows, Some(&layout)).unwrap().1;
        let multi = search::<4>(&neighbors, &rows, Some(&layout)).unwrap().1;
        assert!(multi < one);
        assert_eq!(multi, 994.);
        assert_eq!(
            search::<4>(&neighbors, &rows, Some(&layout)).unwrap().1,
            multi
        );
    }
}
