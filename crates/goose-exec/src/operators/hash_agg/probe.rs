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

//! Probe several occupied buckets together. Dispatch the typed equality operation
//! once per column per block, then recheck misses against the current table so
//! duplicates first inserted within this block see their group.
use goose_vector::StringView;

use super::*;

pub(super) fn batch(
    table: &mut GenericAggTable,
    readers: &[KeyColReader<'_>],
    hashes: &[u64],
    selected: &[usize],
    out: &mut Vec<u32>,
) {
    const BLOCK: usize = 128;
    let mut rows = [0; BLOCK];
    let mut candidates = [u32::MAX; BLOCK];
    let n = if selected.is_empty() {
        hashes.len()
    } else {
        selected.len()
    };
    for base in (0..n).step_by(BLOCK) {
        let count = BLOCK.min(n - base);
        let rows = &mut rows[..count];
        let groups = &mut candidates[..count];
        let mask = table.slots.len() - 1;
        let mut hits = false;
        for (j, (r, g)) in rows.iter_mut().zip(groups.iter_mut()).enumerate() {
            *r = if selected.is_empty() {
                base + j
            } else {
                selected[base + j]
            };
            let h = hashes[*r];
            let home = GenericAggTable::slot_key(h) as usize & mask;
            *g = u32::MAX;
            for slot in [home, (home + 1) & mask] {
                let entry = table.slots[slot];
                if entry == u32::MAX {
                    break;
                }
                if table.hashes[entry as usize] == h {
                    *g = entry;
                    hits = true;
                    break;
                }
            }
        }
        if hits {
            for &i in &table.keys.compare_order {
                compare(&table.keys.key_cols[i], &readers[i], Block { groups, rows });
            }
        }
        for (&group, &r) in groups.iter().zip(rows.iter()) {
            out.push(if group != u32::MAX {
                group
            } else {
                table.find_or_insert_row(readers, r, hashes[r])
            });
        }
    }
}

// Monomorphize the same typed comparison for a collision-chain lookup or an
// entire block. A one-row probe never enters the vector candidate loop.
trait Candidates {
    type Result;
    fn retain(self, equal: impl Fn(usize, usize) -> bool) -> Self::Result;
}
struct Block<'a> {
    groups: &'a mut [u32],
    rows: &'a [usize],
}
impl Candidates for Block<'_> {
    type Result = ();
    #[inline(always)]
    fn retain(self, equal: impl Fn(usize, usize) -> bool) {
        for (g, &r) in self.groups.iter_mut().zip(self.rows) {
            if *g != u32::MAX && !equal(*g as usize, r) {
                *g = u32::MAX;
            }
        }
    }
}
impl Candidates for (usize, usize) {
    type Result = bool;
    #[inline(always)]
    fn retain(self, equal: impl Fn(usize, usize) -> bool) -> bool {
        equal(self.0, self.1)
    }
}
#[inline(always)]
pub(super) fn matches(
    col: &StoredKeyCol,
    reader: &KeyColReader<'_>,
    gid: usize,
    row: usize,
) -> bool {
    compare(col, reader, (gid, row))
}
#[inline(always)]
fn compare<C: Candidates>(
    col: &StoredKeyCol,
    reader: &KeyColReader<'_>,
    candidates: C,
) -> C::Result {
    macro_rules! fixed {
        ($stored:expr,$nulls:expr,$valid:expr,$eq:expr) => {{
            if !$stored && $valid.is_none() {
                candidates.retain($eq)
            } else {
                candidates.retain(|g, r| {
                    let a = *$stored && $nulls[g] != 0;
                    let b = $valid.is_some_and(|v| !v.is_set(r));
                    a == b && (a || ($eq)(g, r))
                })
            }
        }};
    }
    match (col, reader) {
        (StoredKeyCol::Fixed { values, .. }, reader) => {
            use goose_vector::FixedColumnRef as Fixed;
            let (stored, stored_valid) = values.view();
            macro_rules! check {
                ($src:expr, $eq:expr) => {{
                    if stored_valid.is_none() && $src.is_none() {
                        candidates.retain($eq)
                    } else {
                        candidates.retain(|g, r| {
                            let left = stored_valid.is_none_or(|b| b.is_set(g));
                            let right = $src.is_none_or(|b| b.is_set(r));
                            left == right && (!left || ($eq)(g, r))
                        })
                    }
                }};
            }
            match (stored, reader) {
                (Fixed::Null, _) => candidates.retain(|_, _| true),
                (Fixed::Boolean(a), KeyColReader::Boolean { values: b, nulls }) => {
                    check!(nulls, |g, r| a.is_set(g) == b.is_set(r))
                }
                (Fixed::Int32(a) | Fixed::Date32(a), KeyColReader::I32 { values: b, nulls }) => {
                    check!(nulls, |g: usize, r: usize| a[g] == b[r])
                }
                (
                    Fixed::Int64(a) | Fixed::TimestampMicros(a),
                    KeyColReader::I64 { values: b, nulls },
                ) => check!(nulls, |g: usize, r: usize| a[g] == b[r]),
                (Fixed::Float32(a), KeyColReader::F32 { values: b, nulls }) => {
                    check!(nulls, |g: usize, r: usize| a[g].to_bits()
                        == canonical_f32_bits(b[r]))
                }
                (Fixed::Float64(a), KeyColReader::F64 { values: b, nulls }) => {
                    check!(nulls, |g: usize, r: usize| a[g].to_bits()
                        == canonical_f64_bits(b[r]))
                }
                (Fixed::Decimal(a), KeyColReader::Decimal { values: b, nulls }) => {
                    check!(nulls, |g: usize, r: usize| a[g] == b[r])
                }
                (_, _) => candidates.retain(|g, r| values.word(g) == reader.word(r)),
            }
        }
        (
            StoredKeyCol::Bytes {
                views,
                arena,
                nulls,
                has_null,
                ..
            },
            KeyColReader::Utf8 {
                views: src,
                buffers,
                nulls: valid,
            },
        ) => fixed!(has_null, nulls, valid, |g: usize, r: usize| {
            eq_stored_str_view(views[g], arena, src[r], buffers.as_slice())
        }),
        (
            StoredKeyCol::Bytes {
                views,
                arena: stored,
                nulls,
                has_null,
                ..
            },
            KeyColReader::Variant {
                slices,
                arena,
                nulls: valid,
            },
        ) => fixed!(has_null, nulls, valid, |g: usize, r: usize| {
            super::table::stored_variant(&views[g], stored) == slices[r].as_variant(arena)
        }),
        (_, KeyColReader::Const(v)) => candidates.retain(|g, _| col.eq_scalar(g, v)),

        _ => candidates.retain(|_, _| false),
    }
}

/// Null has a separate code from every short UTF-8 or binary value.
fn short_word(view: StringView, valid: bool) -> Option<u32> {
    if !valid {
        Some(u32::MAX)
    } else {
        (view.len <= 3).then(|| super::packed::inline_word(view))
    }
}

/// Group IDs are append-only for the lifetime of this key store.
pub(super) struct ShortPairs {
    keys: [u64; 16],
    // One-based group IDs leave zero as the empty-slot marker.
    slots: [u8; 64],
    len: usize,
}

impl ShortPairs {
    fn slot(key: u64) -> usize {
        goose_ir::hash::hash_u64(key) as usize & 63
    }

    fn insert(&mut self, key: u64) {
        let mut slot = Self::slot(key);
        while self.slots[slot] != 0 {
            slot = (slot + 1) & 63;
        }
        self.keys[self.len] = key;
        self.len += 1;
        self.slots[slot] = self.len as u8;
    }

    fn find(&self, key: u64) -> Option<u32> {
        let mut slot = Self::slot(key);
        loop {
            let group = self.slots[slot].checked_sub(1)?;
            if self.keys[group as usize] == key {
                return Some(group.into());
            }
            slot = (slot + 1) & 63;
        }
    }
}

impl GenericAggTable {
    /// Probe each observed pair of codes once when the joint dictionary fits
    /// in a small lookup table. Real values still determine group identity.
    pub(super) fn dictionary_pairs(
        &mut self,
        keys: &[Arc<Vector>],
        rows: &[usize],
        count: usize,
        gids: &mut Vec<u32>,
    ) -> Option<()> {
        const SLOTS: usize = 64;
        let [left, right] = keys else { return None };
        let (Vector::Dictionary(left), Vector::Dictionary(right)) = (left.as_ref(), right.as_ref())
        else {
            return None;
        };
        let width = right.values.len();
        let pairs = left.values.len().checked_mul(width)?;
        if count < SLOTS || pairs > SLOTS || left.nulls.is_some() || right.nulls.is_some() {
            return None;
        }
        let values = [left, right].map(|d| &d.values);
        if self
            .keys
            .dictionaries
            .iter()
            .zip(values)
            .all(|(old, new)| old.upgrade().is_some_and(|old| Arc::ptr_eq(&old, new)))
        {
            let pair_groups = &self.keys.pair_groups[..pairs];
            let left_idx = left.indices.as_slice();
            let right_idx = right.indices.as_slice();
            gids.clear();
            gids.reserve(count);
            let mut saw_missing = 0u32;
            if rows.is_empty() {
                for (&l, &r) in left_idx[..count].iter().zip(&right_idx[..count]) {
                    let gid = pair_groups[l as usize * width + r as usize];
                    saw_missing |= u32::from(gid == u32::MAX);
                    gids.push(gid);
                }
            } else {
                for &row in rows {
                    let gid = pair_groups[left_idx[row] as usize * width + right_idx[row] as usize];
                    saw_missing |= u32::from(gid == u32::MAX);
                    gids.push(gid);
                }
            }
            if saw_missing == 0 {
                return Some(());
            }
        } else {
            self.keys.dictionaries = values.map(Arc::downgrade);
            self.keys.pair_groups.clear();
            self.keys.pair_groups.resize(pairs, u32::MAX);
        }

        let mut seen = [u32::MAX; SLOTS];
        let mut codes = [[0; SLOTS]; 2];
        let mut used = 0;
        let mut position = |r: usize| {
            let (l, r) = (left.indices[r], right.indices[r]);
            let entry = &mut seen[l as usize * width + r as usize];
            if *entry == u32::MAX {
                codes[0][used] = l;
                codes[1][used] = r;
                *entry = used as u32;
                used += 1;
            }
            *entry
        };
        gids.clear();
        if rows.is_empty() {
            gids.extend((0..count).map(position));
        } else {
            gids.extend(rows.iter().copied().map(&mut position));
        }

        let unique = [0, 1].map(|i| values[i].take_shared(&codes[i][..used]));
        let resolved = unique.each_ref().map(ResolvedKeyVec::from_vector);
        let readers = resolved.each_ref().map(ResolvedKeyVec::as_reader);
        self.keys.prepare_batch_readers(&readers, 0);
        let mut hashes = [0; SLOTS];
        if let Some(layout) = super::packed::Layout::static_fixed(&self.keys.key_types) {
            for (i, dst) in hashes[..used].iter_mut().enumerate() {
                *dst = layout.hash_readers_row(&readers, i);
            }
        } else {
            for (i, key) in unique.iter().enumerate() {
                goose_vector::hash_key_column(key, &mut hashes[..used], i, unique.len());
            }
        }
        for (i, hash) in hashes[..used].iter().enumerate() {
            seen[i] = self.find_or_insert_row(&readers, i, *hash);
            let slot = codes[0][i] as usize * width + codes[1][i] as usize;
            self.keys.pair_groups[slot] = seen[i];
        }
        for gid in gids {
            *gid = seen[*gid as usize];
        }
        Some(())
    }

    /// Try an exact dictionary of *established* composite groups. An unseen pair
    /// or longer value sends the entire batch to the ordinary insertion path.
    pub(super) fn short_pair_groups(
        &mut self,
        readers: &[KeyColReader<'_>],
        rows: &[usize],
        count: usize,
        gids: &mut Vec<u32>,
    ) -> Option<()> {
        const SLOTS: usize = 64;
        if self.num_groups == 0 || self.num_groups > SLOTS / 4 || count < SLOTS {
            return None;
        }
        let [
            KeyColReader::Utf8 {
                views: left,
                nulls: left_valid,
                ..
            },
            KeyColReader::Utf8 {
                views: right,
                nulls: right_valid,
                ..
            },
        ] = readers
        else {
            return None;
        };
        let [
            StoredKeyCol::Bytes {
                views: stored_left,
                nulls: left_null,
                ..
            },
            StoredKeyCol::Bytes {
                views: stored_right,
                nulls: right_null,
                ..
            },
        ] = self.keys.key_cols.as_slice()
        else {
            return None;
        };
        let cache = self.keys.short_pairs.get_or_insert_with(|| {
            Box::new(ShortPairs {
                keys: [0; 16],
                slots: [0; SLOTS],
                len: 0,
            })
        });
        let pair = |x: u32, y: u32| u64::from(x) << 32 | u64::from(y);
        while cache.len < self.num_groups {
            let g = cache.len;
            cache.insert(pair(
                short_word(stored_left[g], left_null.is_empty() || left_null[g] == 0)?,
                short_word(stored_right[g], right_null.is_empty() || right_null[g] == 0)?,
            ));
        }
        gids.clear();
        gids.reserve(count);
        let mut visit = |row: usize, left_present, right_present| {
            let key = pair(
                short_word(left[row], left_present)?,
                short_word(right[row], right_present)?,
            );
            gids.push(cache.find(key)?);
            Some(())
        };
        let valid = left_valid.is_none() && right_valid.is_none();
        let mut lookup = |r: usize| {
            if valid {
                visit(r, true, true)
            } else {
                visit(
                    r,
                    left_valid.is_none_or(|v| v.is_set(r)),
                    right_valid.is_none_or(|v| v.is_set(r)),
                )
            }
        };
        if rows.is_empty() {
            (0..count).try_for_each(lookup)
        } else {
            rows.iter().try_for_each(|&r| lookup(r))
        }
    }
}
