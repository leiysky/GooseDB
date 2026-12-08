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

use goose_vector::FlatVector;

use crate::operators::ordering::column_comparator;

/// Rows of each SQL partition occupy a contiguous span. Collision chains use
/// representative input rows, independently of the final scatter positions.
pub(super) fn groups(
    rows: Vec<u32>,
    hashes: &[u64],
    keys: &[FlatVector],
) -> (Vec<u32>, Vec<usize>) {
    if keys.is_empty() {
        let n = rows.len();
        return (rows, vec![0, n]);
    }
    const EMPTY: u32 = u32::MAX;
    let comparisons: Vec<_> = keys
        .iter()
        .map(|key| column_comparator(key, true, true))
        .collect();
    let equal = |a: u32, b: u32| {
        comparisons
            .iter()
            .all(|compare| compare(a as usize, b as usize).is_eq())
    };
    let mut heads = goose_ir::hash::TableMap::<u64, u32>::default();
    let mut groups = Vec::<(u32, u32, u32)>::new();
    let mut ids = Vec::with_capacity(rows.len());
    for &row in &rows {
        let hash = hashes[row as usize];
        let head = heads.get(&hash).copied().unwrap_or(EMPTY);
        let mut current = head;
        let id = loop {
            if current == EMPTY {
                let id = groups.len() as u32;
                groups.push((row, head, 0));
                heads.insert(hash, id);
                break id;
            }
            let idx = current as usize;
            if equal(groups[idx].0, row) {
                break current;
            }
            current = groups[idx].1;
        };
        groups[id as usize].2 += 1;
        ids.push(id);
    }
    drop(heads);
    let mut offsets = Vec::with_capacity(groups.len() + 1);
    offsets.push(0);
    for (_, _, count) in groups {
        offsets.push(offsets.last().unwrap() + count as usize);
    }
    let mut cursor = offsets[..offsets.len() - 1].to_vec();
    let mut grouped = vec![0u32; rows.len()];
    for (row, id) in rows.into_iter().zip(ids) {
        let slot = &mut cursor[id as usize];
        grouped[*slot] = row;
        *slot += 1;
    }
    (grouped, offsets)
}
