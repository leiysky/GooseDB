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

use std::sync::atomic::Ordering;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::HashJoinTable;
use super::NULL_ROW_SENTINEL;
use crate::error::ExecError;
use crate::pool::MorselThreadPool;

pub(super) struct AssembleSpec<'a> {
    pub(super) probe_is_identity: bool,
    pub(super) output_schema: &'a Arc<Schema>,
    pub(super) left_only: bool,
    pub(super) can_have_null_build: bool,
    pub(super) output_projection: Option<&'a (Vec<usize>, Vec<usize>)>,
    pub(super) right_col_map: Option<&'a [usize]>,
}

#[inline]
fn take_vector(v: &Vector, rows: &[u32], share_slabs: bool) -> Vector {
    if share_slabs {
        v.take_shared(rows)
    } else {
        v.take(rows)
    }
}

/// Resolve requested physical columns before gathering either side. Missing
/// sides can synthesize nulls without allocating or taking an input vector.
pub(super) fn projected_batch(
    schema: &Arc<Schema>,
    rows: usize,
    projection: Option<&(Vec<usize>, Vec<usize>)>,
    left_width: usize,
    right_width: Option<usize>,
    left: impl FnMut(usize) -> Arc<Vector>,
    right: impl FnMut(usize) -> Arc<Vector>,
) -> exn::Result<RowVector, ExecError> {
    let mut columns = Vec::with_capacity(schema.len());
    match projection {
        Some((l, r)) => {
            columns.extend(l.iter().copied().map(left));
            if right_width.is_some() {
                columns.extend(r.iter().copied().map(right));
            }
        }
        None => {
            columns.extend((0..left_width).map(left));
            columns.extend((0..right_width.unwrap_or(0)).map(right));
        }
    }
    RowVector::new_with_rows(Arc::clone(schema), columns, rows).map_err(ExecError::from_vector)
}

pub(super) fn assemble_join_batch(
    probe: &RowVector,
    build: &RowVector,
    probe_indices: &[u32],
    build_indices: &[u32],
    spec: &AssembleSpec<'_>,
) -> exn::Result<RowVector, ExecError> {
    let n = if spec.probe_is_identity {
        probe.num_rows
    } else {
        probe_indices.len()
    };
    // Streaming join batches (n >= 128) share build/probe UTF-8 string slabs and Variant arenas
    // without per-batch repacking; retaining operators call `RowVector::compact()` to repack.
    let share_slabs = n >= 128;
    let gather =
        (!spec.left_only && spec.can_have_null_build && build_indices.contains(&NULL_ROW_SENTINEL))
            .then(|| NullableGather::new(build_indices));
    let right_map = spec.output_projection.and(spec.right_col_map);
    projected_batch(
        spec.output_schema,
        n,
        spec.output_projection,
        probe.columns.len(),
        (!spec.left_only).then_some(build.columns.len()),
        |i| {
            let c = &probe.columns[i];
            if spec.probe_is_identity {
                Arc::clone(c)
            } else {
                Arc::new(take_vector(c, probe_indices, share_slabs))
            }
        },
        |i| {
            let slot = right_map.map_or(i, |map| map[i]);
            let c = &build.columns[slot];
            Arc::new(match &gather {
                Some(g) => g.take_with_sharing(c, &build.schema.field(slot).data_type, share_slabs),
                None => take_vector(c, build_indices, share_slabs),
            })
        },
    )
}

struct NullableGather {
    indices: Vec<u32>,
    valid: Bitmap,
    all_null: bool,
}

impl NullableGather {
    fn new(rows: &[u32]) -> Self {
        let mut valid = MutableBitmap::with_capacity(rows.len());
        let mut all_null = true;
        let indices = rows
            .iter()
            .map(|&r| {
                let keep = r != NULL_ROW_SENTINEL;
                all_null &= !keep;
                valid.push(keep);
                if keep {
                    r
                } else {
                    0
                }
            })
            .collect();
        Self {
            indices,
            valid: valid.freeze(),
            all_null,
        }
    }

    fn take(&self, v: &Vector, dt: &DataType) -> Vector {
        self.take_impl(v, dt, true)
    }

    fn take_with_sharing(&self, v: &Vector, dt: &DataType, share_slabs: bool) -> Vector {
        self.take_impl(v, dt, !share_slabs)
    }

    fn take_impl(&self, v: &Vector, dt: &DataType, repack: bool) -> Vector {
        if self.all_null || v.is_empty() || *dt == DataType::Null || v.data_type() == DataType::Null
        {
            return Vector::new_null(dt.clone(), self.indices.len());
        }
        if let Vector::Dictionary(dict) = v {
            let indices = self
                .indices
                .iter()
                .enumerate()
                .map(|(i, &r)| {
                    if !self.valid.is_set(i)
                        || dict.nulls.as_ref().is_some_and(|n| !n.is_set(r as usize))
                    {
                        NULL_ROW_SENTINEL
                    } else {
                        dict.indices[r as usize]
                    }
                })
                .collect::<Vec<_>>();
            return Self::new(&indices).take_impl(&dict.values, dt, repack);
        }
        let flat = take_vector(v, &self.indices, !repack).to_flat();
        let valid = flat
            .nulls()
            .map_or_else(|| self.valid.clone(), |n| n.bitwise_and(&self.valid));
        Vector::Flat(flat.with_validity(Some(valid)))
    }
}

pub(crate) fn take_with_null_sentinel(v: &Vector, rows: &[u32], dt: &DataType) -> Vector {
    NullableGather::new(rows).take(v, dt)
}

impl HashJoinTable {
    /// Resolve the group's verified unique anchor once for every deferred column.
    pub(crate) fn unique_build_rows(&self, keys: &Vector) -> Vec<u32> {
        let key = keys.to_flat();
        let (mut narrow, mut wide) = (Vec::new(), Vec::new());
        let probe = self
            .index
            .as_ref()
            .expect("verified unique build index")
            .probe(
                std::slice::from_ref(&key),
                key.len(),
                (&mut narrow, &mut wide),
            );
        (0..key.len())
            .map(|row| {
                let mut found = NULL_ROW_SENTINEL;
                probe.visit(row, |i| {
                    found = i;
                    false
                });
                found
            })
            .collect()
    }

    pub(crate) fn gather_build_rows(&self, rows: &[u32], original_col: usize) -> Arc<Vector> {
        let slot = self
            .right_col_map
            .as_deref()
            .map_or(original_col, |m| m[original_col]);
        let col = &self.build_batch.columns[slot];
        let share = rows.len() >= 128;
        Arc::new(if rows.contains(&NULL_ROW_SENTINEL) {
            NullableGather::new(rows).take_with_sharing(
                col,
                &self.build_batch.schema.field(slot).data_type,
                share,
            )
        } else {
            take_vector(col, rows, share)
        })
    }

    /// Gather bounded waves in build-row order, so a streaming sink can release
    /// or spill a wave before materializing more unmatched payload. A right semi
    /// join emits its matched build rows instead.
    pub(crate) fn for_each_unmatched_right(
        &self,
        probe_schema: &Schema,
        output_schema: &Arc<Schema>,
        output_projection: Option<&(Vec<usize>, Vec<usize>)>,
        batch_size: usize,
        check: impl Fn() -> exn::Result<(), ExecError> + Sync,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        if !super::emits_build_after_probe(self.join_type) {
            return Ok(());
        }
        let rows = self.matched_build.len();
        let size = batch_size.max(1);
        let count = rows.div_ceil(size);
        let workers = MorselThreadPool::effective_workers(rows, 8, self.drivers);
        for start in (0..count).step_by(workers) {
            check()?;
            let n = workers.min(count - start);
            let gather = |i: usize| {
                let offset = (start + i) * size;
                self.unmatched_right_batch(
                    offset..(offset + size).min(rows),
                    probe_schema,
                    output_schema,
                    output_projection,
                )
            };
            if n == 1 {
                if let Some(batch) = gather(0)? {
                    emit(batch)?;
                }
            } else {
                for batch in MorselThreadPool::global().map(n, n, gather) {
                    if let Some(batch) = batch? {
                        emit(batch)?;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn unmatched_right_batch(
        &self,
        rows: std::ops::Range<usize>,
        probe_schema: &Schema,
        output_schema: &Arc<Schema>,
        output_projection: Option<&(Vec<usize>, Vec<usize>)>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        // A right semi join outputs only build columns, from the rows that matched.
        let semi = self.join_type == JoinType::RightSemi;
        let unmatched: Vec<_> = rows
            .filter(|&r| self.matched_build[r].load(Ordering::Relaxed) == semi)
            .map(|r| r as u32)
            .collect();
        if unmatched.is_empty() {
            return Ok(None);
        }
        let map = output_projection.and(self.right_col_map.as_deref());
        let combined = projected_batch(
            output_schema,
            unmatched.len(),
            output_projection,
            if semi { 0 } else { probe_schema.len() },
            Some(self.build_batch.columns.len()),
            |i| {
                Arc::new(Vector::new_null(
                    probe_schema.field(i).data_type.clone(),
                    unmatched.len(),
                ))
            },
            |i| Arc::new(self.build_batch.columns[map.map_or(i, |m| m[i])].take(&unmatched)),
        )?;
        self.metrics.add_rows_out(unmatched.len() as u64);
        Ok(Some(combined))
    }
}
