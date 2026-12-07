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
    rows: Vec<usize>,
    hash_of: impl Fn(usize) -> u64,
    keys: &[FlatVector],
) -> (Vec<usize>, Vec<usize>) {
    if keys.is_empty() {
        let n = rows.len();
        return (rows, vec![0, n]);
    }
    let comparisons: Vec<_> = keys
        .iter()
        .map(|key| column_comparator(key, true, true))
        .collect();
    let equal = |a, b| comparisons.iter().all(|compare| compare(a, b).is_eq());
    let mut heads = goose_ir::hash::TableMap::<u64, usize>::default();
    let mut groups = Vec::<(usize, Option<usize>, usize)>::new();
    let mut ids = Vec::with_capacity(rows.len());
    for &row in &rows {
        let hash = hash_of(row);
        let head = heads.get(&hash).copied();
        let mut current = head;
        let id = loop {
            match current {
                Some(i) if equal(groups[i].0, row) => break i,
                Some(i) => current = groups[i].1,
                None => {
                    let id = groups.len();
                    groups.push((row, head, 0));
                    heads.insert(hash, id);
                    break id;
                }
            }
        };
        groups[id].2 += 1;
        ids.push(id);
    }
    let mut offsets = Vec::with_capacity(groups.len() + 1);
    offsets.push(0);
    for (_, _, count) in groups {
        offsets.push(offsets.last().unwrap() + count);
    }
    let mut cursor = offsets[..offsets.len() - 1].to_vec();
    let mut grouped = vec![0; rows.len()];
    for (row, id) in rows.into_iter().zip(ids) {
        grouped[cursor[id]] = row;
        cursor[id] += 1;
    }
    (grouped, offsets)
}
