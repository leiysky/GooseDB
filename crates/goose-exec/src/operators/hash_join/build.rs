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

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::hash::TableMap;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::BloomFilter;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;
use goose_vector::EXACT_BITSET_MAX_SPAN;
use parking_lot::Mutex;

use super::direct_memory_budget_from_pool;
use super::filter::fill_exact_bitset_chunks;
use super::filter::visit_int_chunk;
use super::filter::IntKeyChunk;
use super::filter::IntKeySource;
use super::lookup::Lookup;
use super::rf_memory_budget_from_pool;
use super::HashJoinTable;
use super::RF_DEFAULT_SELECTIVITY;
use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::memory_pool::estimate_batches_bytes;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::pool::MorselThreadPool;

type BuildKeyStats = exn::Result<Option<(Option<Arc<Vector>>, i64, i64, usize)>, ExecError>;

fn partition_row_groups(
    lens: &[usize],
    total_rows: usize,
    workers: usize,
) -> Vec<(usize, usize, usize)> {
    let target = total_rows.div_ceil(workers);
    let mut groups: Vec<(usize, usize, usize)> = Vec::with_capacity(workers);
    let mut g_start = 0usize;
    let mut g_rows = 0usize;
    for (i, &len) in lens.iter().enumerate() {
        g_rows += len;
        if g_rows >= target && groups.len() + 1 < workers && i + 1 < lens.len() {
            groups.push((g_start, i + 1, g_rows));
            g_start = i + 1;
            g_rows = 0;
        }
    }
    if g_start < lens.len() {
        groups.push((g_start, lens.len(), g_rows));
    }
    groups
}

fn parallel_copy_slices<T: Copy + Default + Send + Sync + 'static>(
    slices: &[&[T]],
    total_rows: usize,
    drivers: usize,
) -> MutableBuffer<T> {
    let mut out = MutableBuffer::<T>::zeroed(total_rows);
    if total_rows == 0 {
        return out;
    }
    let pool = MorselThreadPool::global();
    let eff_drivers =
        MorselThreadPool::effective_workers(total_rows, std::mem::size_of::<T>().max(4), drivers);
    let workers = eff_drivers.min(slices.len()).max(1);
    if workers <= 1 {
        let dst = out.as_mut_slice();
        let mut off = 0usize;
        for s in slices {
            dst[off..off + s.len()].copy_from_slice(s);
            off += s.len();
        }
        return out;
    }

    // Partition slices into `workers` contiguous groups so each worker owns a disjoint `&mut [T]`.
    let lens: Vec<usize> = slices.iter().map(|s| s.len()).collect();
    let groups = partition_row_groups(&lens, total_rows, workers);

    let mut rem: &mut [T] = out.as_mut_slice();
    let mut dst_chunks: Vec<Mutex<&mut [T]>> = Vec::with_capacity(groups.len());
    for &(_, _, rows) in &groups {
        let (head, tail) = rem.split_at_mut(rows);
        dst_chunks.push(Mutex::new(head));
        rem = tail;
    }

    pool.scope(groups.len(), &|gid| {
        let (s_start, s_end, _) = groups[gid];
        let mut dst = dst_chunks[gid].lock();
        let mut off = 0usize;
        for s in &slices[s_start..s_end] {
            dst[off..off + s.len()].copy_from_slice(s);
            off += s.len();
        }
    });
    out
}

enum PreparedUtf8Chunk<'a> {
    Flat {
        views: &'a [StringView],
        nulls: Option<&'a Bitmap>,
        mapping: Vec<u32>,
        identity: bool,
    },
    Dict {
        values: &'a [StringView],
        val_nulls: Option<&'a Bitmap>,
        indices: &'a [u32],
        dict_nulls: Option<&'a Bitmap>,
        mapping: Vec<u32>,
        identity: bool,
    },
    Const {
        view: Option<StringView>,
        len: usize,
    },
}

/// Parallel concatenation for `DataType::Utf8` columns combining `Flat` (inline or out-of-line,
/// nullable or non-null), `Dictionary(Flat(Utf8))`, and `Constant` inputs while preserving exact
/// row order, bit-identical null bitmaps, and `StringBuffer` deduplication. Returns `Ok(None)` for
/// rare shapes (nested dictionaries, empty-value dictionaries, or sparse >64 KiB dictionary slabs)
/// so the caller falls back to `Vector::concat`.
fn concat_utf8_parallel(
    col_vecs: &[&Vector],
    total_rows: usize,
    drivers: usize,
) -> exn::Result<Option<Vector>, ExecError> {
    const SPARSE_DICT_SLAB_LIMIT: usize = 64 * 1024;
    let eff_drivers =
        MorselThreadPool::effective_workers(total_rows, std::mem::size_of::<StringView>(), drivers);
    let workers = eff_drivers.min(col_vecs.len()).max(1);
    if workers <= 1 || total_rows == 0 {
        return Ok(None);
    }

    let mut backing: Vec<StringBuffer> = Vec::new();
    let mut known: TableMap<(usize, usize), u32> = TableMap::default();
    let mut register_buffers =
        |buffers: &[StringBuffer]| -> exn::Result<(Vec<u32>, bool), ExecError> {
            let mut mapping = Vec::with_capacity(buffers.len());
            let mut identity = true;
            for (i, buf) in buffers.iter().enumerate() {
                let id = match known.entry(buf.identity_key()) {
                    std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                    std::collections::hash_map::Entry::Vacant(e) => {
                        let id = u32::try_from(backing.len()).map_err(|_| {
                            ExecError::overflow(
                                "Too many UTF-8 backing buffers during build concat",
                            )
                        })?;
                        backing.push(buf.clone());
                        *e.insert(id)
                    }
                };
                if id as usize != i {
                    identity = false;
                }
                mapping.push(id);
            }
            Ok((mapping, identity))
        };

    let mut prepared: Vec<PreparedUtf8Chunk<'_>> = Vec::with_capacity(col_vecs.len());
    let mut lens: Vec<usize> = Vec::with_capacity(col_vecs.len());
    for &v in col_vecs {
        match v {
            Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                nulls,
            }) => {
                let (mapping, identity) = register_buffers(buffers)?;
                lens.push(views.len());
                prepared.push(PreparedUtf8Chunk::Flat {
                    views: views.as_slice(),
                    nulls: nulls.as_ref(),
                    mapping,
                    identity,
                });
            }
            Vector::Dictionary(dict) => {
                let Vector::Flat(FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls: val_nulls,
                }) = dict.values.as_ref()
                else {
                    return Ok(None);
                };
                if !dict.indices.is_empty() && views.is_empty() {
                    return Ok(None);
                }
                let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
                if slab_bytes > SPARSE_DICT_SLAB_LIMIT && dict.indices.len() < views.len() {
                    return Ok(None);
                }
                let (mapping, identity) = register_buffers(buffers)?;
                lens.push(dict.indices.len());
                prepared.push(PreparedUtf8Chunk::Dict {
                    values: views.as_slice(),
                    val_nulls: val_nulls.as_ref(),
                    indices: dict.indices.as_slice(),
                    dict_nulls: dict.nulls.as_ref(),
                    mapping,
                    identity,
                });
            }
            Vector::Constant(cv) => {
                let view = if cv.value.is_null() {
                    None
                } else if let ScalarValue::Utf8(s) = &cv.value {
                    let bytes = s.as_bytes();
                    if bytes.len() <= StringView::INLINE_MAX {
                        Some(StringView::new_inline(bytes))
                    } else {
                        let buf = StringBuffer::from(bytes.to_vec());
                        let (mapping, _) = register_buffers(std::slice::from_ref(&buf))?;
                        Some(
                            StringView::try_new_out_of_line(bytes, mapping[0], 0)
                                .map_err(ExecError::from_vector)?,
                        )
                    }
                } else {
                    return Ok(None);
                };
                lens.push(cv.len);
                prepared.push(PreparedUtf8Chunk::Const { view, len: cv.len });
            }
            _ => return Ok(None),
        }
    }

    let _phase = goose_ir::timeline::phase("parallel utf8 build copy");
    let any_null = col_vecs.iter().any(|v| v.may_have_nulls());
    let groups = partition_row_groups(&lens, total_rows, workers);

    let mut out = MutableBuffer::<StringView>::zeroed(total_rows);
    let mut rem: &mut [StringView] = out.as_mut_slice();
    let mut dst_chunks: Vec<Mutex<&mut [StringView]>> = Vec::with_capacity(groups.len());
    let mut null_chunks: Vec<Mutex<Option<Bitmap>>> = Vec::with_capacity(groups.len());
    for &(_, _, rows) in &groups {
        let (head, tail) = rem.split_at_mut(rows);
        dst_chunks.push(Mutex::new(head));
        null_chunks.push(Mutex::new(None));
        rem = tail;
    }

    MorselThreadPool::global().scope(groups.len(), &|gid| {
        let (s_start, s_end, rows) = groups[gid];
        let mut dst = dst_chunks[gid].lock();
        let mut local_nulls = any_null.then(|| MutableBitmap::with_capacity(rows));
        let mut off = 0usize;
        for chunk in &prepared[s_start..s_end] {
            match chunk {
                PreparedUtf8Chunk::Flat {
                    views,
                    nulls,
                    mapping,
                    identity,
                } => {
                    let n = views.len();
                    if *identity {
                        dst[off..off + n].copy_from_slice(views);
                    } else {
                        for (d, &v) in dst[off..off + n].iter_mut().zip(views.iter()) {
                            let mut view = v;
                            if !view.is_inline() {
                                let (id, _) = view.out_of_line_loc();
                                view.set_buf_idx(mapping[id as usize]);
                            }
                            *d = view;
                        }
                    }
                    if let Some(nmb) = &mut local_nulls {
                        nmb.append_range(*nulls, n);
                    }
                    off += n;
                }
                PreparedUtf8Chunk::Dict {
                    values,
                    val_nulls,
                    indices,
                    dict_nulls,
                    mapping,
                    identity,
                } => {
                    let n = indices.len();
                    if dict_nulls.is_none() && val_nulls.is_none() {
                        if *identity {
                            for (d, &idx) in dst[off..off + n].iter_mut().zip(indices.iter()) {
                                *d = values[idx as usize];
                            }
                        } else {
                            for (d, &idx) in dst[off..off + n].iter_mut().zip(indices.iter()) {
                                let mut view = values[idx as usize];
                                if !view.is_inline() {
                                    let (id, _) = view.out_of_line_loc();
                                    view.set_buf_idx(mapping[id as usize]);
                                }
                                *d = view;
                            }
                        }
                        if let Some(nmb) = &mut local_nulls {
                            nmb.append_range(None, n);
                        }
                    } else {
                        for (r, (d, &idx)) in
                            dst[off..off + n].iter_mut().zip(indices.iter()).enumerate()
                        {
                            let outer_valid = dict_nulls.is_none_or(|bm| bm.is_set(r));
                            let valid =
                                outer_valid && val_nulls.is_none_or(|bm| bm.is_set(idx as usize));
                            if valid {
                                let mut view = values[idx as usize];
                                if !*identity && !view.is_inline() {
                                    let (id, _) = view.out_of_line_loc();
                                    view.set_buf_idx(mapping[id as usize]);
                                }
                                *d = view;
                            } else {
                                *d = StringView::default();
                            }
                            if let Some(nmb) = &mut local_nulls {
                                nmb.push(valid);
                            }
                        }
                    }
                    off += n;
                }
                PreparedUtf8Chunk::Const { view, len } => {
                    let n = *len;
                    dst[off..off + n].fill(view.unwrap_or_default());
                    if let Some(nmb) = &mut local_nulls {
                        if view.is_some() {
                            nmb.append_range(None, n);
                        } else {
                            let all_unset = Bitmap::new_all_unset(n);
                            nmb.append_range(Some(&all_unset), n);
                        }
                    }
                    off += n;
                }
            }
        }
        if let Some(nmb) = local_nulls {
            *null_chunks[gid].lock() = Some(nmb.freeze());
        }
    });

    let nulls = any_null.then(|| {
        let mut out_nulls = MutableBitmap::with_capacity(total_rows);
        for chunk in null_chunks {
            if let Some(bm) = chunk.into_inner() {
                out_nulls.append_range(Some(&bm), bm.len());
            }
        }
        out_nulls.freeze()
    });

    Ok(Some(Vector::Flat(FlatVector::Utf8 {
        views: out.freeze(),
        buffers: Arc::new(backing),
        nulls,
    })))
}

fn supports_within_column_parallel(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::TimestampMicros
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal(..)
            | DataType::Utf8
    )
}

fn concat_column_fast(
    dt: &DataType,
    col_vecs: &[&Vector],
    total_rows: usize,
    drivers: usize,
) -> exn::Result<Vector, ExecError> {
    if col_vecs.len() >= 2 && MorselThreadPool::effective_workers(total_rows, 8, drivers) > 1 {
        if col_vecs.iter().any(|v| v.data_type() != *dt) {
            return Err(exn::Exn::new(ExecError::type_mismatch(
                "Type mismatch during hash join column concat",
            )));
        }
        macro_rules! primitive {
            ($variant:ident $(, $field:ident = $value:expr)*) => {{
                let mut slices = Vec::with_capacity(col_vecs.len());
                let mut nullable = false;
                for v in col_vecs {
                    if let Vector::Flat(FlatVector::$variant { values, nulls, .. }) = v {
                        nullable |= nulls.is_some();
                        slices.push(values.as_slice());
                    } else {
                        return Vector::concat(dt, col_vecs).map_err(ExecError::from_vector);
                    }
                }
                let nulls = nullable.then(|| {
                    let mut out = MutableBitmap::with_capacity(total_rows);
                    for v in col_vecs {
                        if let Vector::Flat(FlatVector::$variant { nulls, .. }) = v {
                            out.append_range(nulls.as_ref(), v.len());
                        }
                    }
                    out.freeze()
                });
                let values = parallel_copy_slices(&slices, total_rows, drivers).freeze();
                return Ok(Vector::Flat(FlatVector::$variant { values, nulls, $($field: $value,)* }));
            }}
        }
        match dt {
            DataType::Int32 => primitive!(Int32),
            DataType::Int64 => primitive!(Int64),
            DataType::Date32 => primitive!(Date32),
            DataType::TimestampMicros => primitive!(TimestampMicros),
            DataType::Float32 => primitive!(Float32),
            DataType::Float64 => primitive!(Float64),
            DataType::Decimal(p, s) => primitive!(Decimal128, precision = *p, scale = *s),
            DataType::Utf8 => {
                if let Some(vec) = concat_utf8_parallel(col_vecs, total_rows, drivers)? {
                    return Ok(vec);
                }
            }
            _ => {}
        }
    }
    Vector::concat(dt, col_vecs).map_err(ExecError::from_vector)
}

fn compact_batches_fast(batches: Vec<RowVector>, drivers: usize) -> Vec<RowVector> {
    let total_raw: usize = batches.iter().map(|b| b.num_rows).sum();
    let needs_compact = batches.iter().any(|b| b.selection.is_some());
    if !needs_compact {
        return batches.into_iter().filter(|b| b.num_rows > 0).collect();
    }
    let workers = MorselThreadPool::effective_workers(total_raw, 8, drivers);
    if workers <= 1 || batches.len() < 4 {
        return batches
            .into_iter()
            .map(RowVector::into_compact)
            .filter(|b| b.num_rows > 0)
            .collect();
    }
    // Move each batch out of its slot before compacting so uncompacted backing buffers
    // are released as each worker finishes rather than remaining pinned until the whole map ends.
    let slots: Vec<Mutex<Option<RowVector>>> =
        batches.into_iter().map(|b| Mutex::new(Some(b))).collect();
    MorselThreadPool::global()
        .map(slots.len(), workers, |i| {
            slots[i]
                .lock()
                .take()
                .expect("each batch slot visited once")
                .into_compact()
        })
        .into_iter()
        .filter(|b| b.num_rows > 0)
        .collect()
}

fn concat_projected_columns_owned(
    col_vecs: &mut [Vec<Arc<Vector>>],
    out_schema: Arc<Schema>,
    orig_cols: &[usize],
    num_batches: usize,
    total_rows: usize,
    drivers: usize,
) -> exn::Result<RowVector, ExecError> {
    let workers = MorselThreadPool::effective_workers(total_rows, 8, drivers).min(orig_cols.len());
    // Prefer full within-column parallelism across all `drivers` when there are enough batches and
    // every column type supports `concat_column_fast` (saturating all cores even for 2-7 column
    // tables with mixed Flat/Dictionary inputs without multiplying dictionary workspaces). This
    // also frees each column's input buffers immediately after concatenation so peak memory adds
    // only one column in flight instead of duplicating the entire build table.
    let all_within_parallel = (0..orig_cols.len())
        .all(|slot| supports_within_column_parallel(&out_schema.field(slot).data_type));
    let use_column_parallel = workers > 1
        && (!all_within_parallel || num_batches < workers)
        && orig_cols.iter().all(|&col| {
            col_vecs[col]
                .iter()
                .all(|v| matches!(v.as_ref(), Vector::Flat(_)))
        });
    let cols = if use_column_parallel {
        let slots: Vec<Mutex<Vec<Arc<Vector>>>> = orig_cols
            .iter()
            .map(|&col| Mutex::new(std::mem::take(&mut col_vecs[col])))
            .collect();
        MorselThreadPool::global()
            .map(orig_cols.len(), workers, |slot| {
                let dt = &out_schema.field(slot).data_type;
                let inputs = std::mem::take(&mut *slots[slot].lock());
                let refs: Vec<&Vector> = inputs.iter().map(Arc::as_ref).collect();
                let out = concat_column_fast(dt, &refs, total_rows, 1).map(Arc::new);
                drop(refs);
                drop(inputs);
                out
            })
            .into_iter()
            .collect::<exn::Result<_, _>>()?
    } else {
        let col_drivers = if MorselThreadPool::effective_workers(total_rows, 8, drivers) > 1 {
            drivers
        } else {
            1
        };
        let mut cols = Vec::with_capacity(orig_cols.len());
        for (slot, &orig) in orig_cols.iter().enumerate() {
            let dt = &out_schema.field(slot).data_type;
            let inputs = std::mem::take(&mut col_vecs[orig]);
            let refs: Vec<&Vector> = inputs.iter().map(Arc::as_ref).collect();
            let out = concat_column_fast(dt, &refs, total_rows, col_drivers).map(Arc::new)?;
            drop(refs);
            drop(inputs);
            cols.push(out);
        }
        cols
    };
    RowVector::new_with_rows(out_schema, cols, total_rows).map_err(ExecError::from_vector)
}

struct RightOutputPlan {
    kept_orig: Vec<usize>,
    right_col_map: Option<Vec<usize>>,
    kept_schema: Arc<Schema>,
}

fn plan_right_output_columns(
    build_schema: &Arc<Schema>,
    right_output_indices: Option<&[usize]>,
) -> exn::Result<RightOutputPlan, ExecError> {
    let Some(r_idxs) = right_output_indices else {
        let all_cols: Vec<usize> = (0..build_schema.len()).collect();
        return Ok(RightOutputPlan {
            kept_orig: all_cols,
            right_col_map: None,
            kept_schema: Arc::clone(build_schema),
        });
    };
    let mut slot_map = vec![usize::MAX; build_schema.len()];
    let mut kept_orig = Vec::new();
    for &orig in r_idxs {
        if orig < build_schema.len() && slot_map[orig] == usize::MAX {
            slot_map[orig] = kept_orig.len();
            kept_orig.push(orig);
        }
    }
    let kept_schema = Arc::new(build_schema.project(&kept_orig).map_err(ExecError::from)?);
    Ok(RightOutputPlan {
        kept_orig,
        right_col_map: Some(slot_map),
        kept_schema,
    })
}

fn transpose_needed_columns(
    compacted: Vec<RowVector>,
    num_cols: usize,
    kept_orig: &[usize],
    extra_key_cols: &[usize],
) -> Vec<Vec<Arc<Vector>>> {
    let num_batches = compacted.len();
    let mut needed = vec![false; num_cols];
    for &c in kept_orig {
        needed[c] = true;
    }
    for &c in extra_key_cols {
        needed[c] = true;
    }
    let mut col_vecs: Vec<Vec<Arc<Vector>>> = (0..num_cols)
        .map(|c| {
            if needed[c] {
                Vec::with_capacity(num_batches)
            } else {
                Vec::new()
            }
        })
        .collect();
    for batch in compacted {
        for (c, vec) in batch.columns.into_iter().enumerate() {
            if needed[c] {
                col_vecs[c].push(vec);
            }
        }
    }
    col_vecs
}

#[cfg(test)]
fn build_pruned_right_batch(
    compacted: &[RowVector],
    build_schema: &Arc<Schema>,
    right_output_indices: Option<&[usize]>,
    drivers: usize,
) -> exn::Result<(RowVector, Option<Vec<usize>>, usize), ExecError> {
    let total_rows = compacted.iter().try_fold(0usize, |rows, batch| {
        rows.checked_add(batch.num_rows)
            .ok_or_else(|| ExecError::overflow("Hash join build row count overflow"))
    })?;
    if total_rows > super::EMPTY_BUCKET as usize {
        return Err(exn::Exn::new(ExecError::overflow(
            "Hash join build has too many rows for its row IDs",
        )));
    }
    let RightOutputPlan {
        kept_orig,
        right_col_map,
        kept_schema,
    } = plan_right_output_columns(build_schema, right_output_indices)?;
    let num_batches = compacted.len();
    let build_batch = if total_rows == 0 {
        RowVector::empty(kept_schema)
    } else if kept_orig.is_empty() {
        RowVector::new_with_rows(kept_schema, vec![], total_rows).map_err(ExecError::from_vector)?
    } else if num_batches == 1 {
        let cols: Vec<Arc<Vector>> = kept_orig
            .iter()
            .map(|&ci| Arc::clone(&compacted[0].columns[ci]))
            .collect();
        RowVector::new_with_rows(kept_schema, cols, total_rows).map_err(ExecError::from_vector)?
    } else {
        let mut col_vecs =
            transpose_needed_columns(compacted.to_vec(), build_schema.len(), &kept_orig, &[]);
        concat_projected_columns_owned(
            &mut col_vecs,
            kept_schema,
            &kept_orig,
            num_batches,
            total_rows,
            drivers,
        )?
    };
    Ok((build_batch, right_col_map, total_rows))
}

fn try_build_typed_exact_rf(
    batches: &[RowVector],
    build_key_expr: &Expr,
    join_type: JoinType,
    probe_col: (&str, &DataType),
    estimated_selectivity: f64,
    metrics: &Arc<OperatorMetrics>,
    charge: &mut MemoryReservation,
) -> exn::Result<Option<RuntimeFilter>, ExecError> {
    let (probe_col_name, probe_col_type) = probe_col;
    let start = Instant::now();
    let rows = batches.iter().map(RowVector::active_rows).sum::<usize>();
    let budget = rf_memory_budget_from_pool(charge.pool());
    if BloomFilter::estimated_bytes(rows) > budget {
        return Ok(None);
    }
    let scratch = rows.saturating_mul(16);
    let max_filter = BloomFilter::estimated_bytes(rows)
        .saturating_mul(4)
        .max(8192)
        .min(((EXACT_BITSET_MAX_SPAN as usize) + 1).div_ceil(8))
        .min(budget);
    if charge
        .try_resize(scratch.saturating_add(max_filter))
        .is_err()
    {
        return Ok(None);
    }
    let vectors = batches
        .iter()
        .filter(|b| b.active_rows() > 0)
        .map(|b| eval_expr(build_key_expr, &b.compact()).map(|v| v.to_flat()))
        .collect::<Result<Vec<_>, _>>()?;
    let Some(rf) = RuntimeFilter::from_key_vectors_with_budget(
        probe_col_name,
        probe_col_type,
        &vectors,
        budget,
    )
    .filter(RuntimeFilter::is_exact) else {
        let _ = charge.try_resize(0);
        return Ok(None);
    };
    if join_type == JoinType::Inner {
        let valid = vectors
            .iter()
            .map(|v| v.nulls().map_or(v.len(), Bitmap::count_ones))
            .sum::<usize>();
        let distinct = match &rf.kind {
            RuntimeFilterKind::Empty => 0,
            RuntimeFilterKind::Int64 {
                exact_bitset: Some(set),
                ..
            } => set.cardinality(),
            _ => {
                let _ = charge.try_resize(0);
                return Ok(None);
            }
        };
        if valid != distinct {
            let _ = charge.try_resize(0);
            return Ok(None);
        }
    }
    metrics.add_rows_in(rows as u64);
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    charge.try_resize(rf.allocated_bytes())?;
    Ok(Some(rf.with_selectivity(estimated_selectivity)))
}

/// Builds an existence-only exact integer bitset lookup for residual-free `LeftSemi` /
/// `LeftAnti` joins directly from incoming build batches, bypassing `compact_batches_fast`,
/// `build_pruned_right_batch`, `concat_column_fast`, and hash bucket/chain allocation.
/// Returns `Ok(None)` when the key is not a supported integer type or its domain is too
/// sparse for a compact bitset, allowing the caller to fall back to the general hash table.
#[expect(
    clippy::too_many_arguments,
    reason = "Constructs HashJoinTable directly when the existence-only bitset path succeeds"
)]
fn try_build_existence_int_bitset(
    batches: &[RowVector],
    build_schema: &Arc<Schema>,
    build_key_expr: &Expr,
    join_type: JoinType,
    drivers: usize,
    max_direct_bytes: usize,
    input_bytes: usize,
    flow_build_bytes: u64,
    rf_memory_budget: usize,
    memory_pool: &Option<Arc<MemoryPool>>,
    metrics: &Arc<OperatorMetrics>,
    reservation: &mut BuildCharge<'_>,
    t0: Instant,
) -> exn::Result<Option<HashJoinTable>, ExecError> {
    let Ok(key_dt) = build_key_expr.data_type(build_schema) else {
        return Ok(None);
    };
    if !matches!(
        key_dt,
        DataType::Int32 | DataType::Date32 | DataType::Int64 | DataType::TimestampMicros
    ) {
        return Ok(None);
    }
    let total_active: usize = batches.iter().map(RowVector::active_rows).sum();
    if total_active == 0 {
        return Ok(None);
    }

    let eval_batch_minmax = |b: &RowVector| -> BuildKeyStats {
        if b.active_rows() == 0 {
            return Ok(Some((None, i64::MAX, i64::MIN, 0)));
        }
        let kv = eval_expr(build_key_expr, b)?;
        if kv.data_type() != key_dt {
            return Ok(None);
        }
        let (mut lo, mut hi, mut cnt) = (i64::MAX, i64::MIN, 0usize);
        let chunk = IntKeyChunk::new(
            IntKeySource::Vector(kv.as_ref()),
            b.selection.as_ref(),
            0..b.num_rows,
        );
        if visit_int_chunk(&chunk, false, |v| {
            lo = lo.min(v);
            hi = hi.max(v);
            cnt += 1;
            true
        })
        .is_none()
        {
            return Ok(None);
        }
        Ok(Some((Some(kv), lo, hi, cnt)))
    };

    let use_parallel_scan =
        batches.len() >= 2 && MorselThreadPool::effective_workers(total_active, 8, drivers) > 1;
    let batch_stats: Vec<BuildKeyStats> = if use_parallel_scan {
        MorselThreadPool::global().map(batches.len(), drivers.min(batches.len()), |bi| {
            eval_batch_minmax(&batches[bi])
        })
    } else {
        batches.iter().map(eval_batch_minmax).collect()
    };

    let mut eval_keys = Vec::with_capacity(batches.len());
    let mut min_k = i64::MAX;
    let mut max_k = i64::MIN;
    let mut valid_cnt = 0usize;
    for (bi, stat) in batch_stats.into_iter().enumerate() {
        let Some((kv, lo, hi, cnt)) = stat? else {
            return Ok(None);
        };
        if cnt > 0 {
            min_k = min_k.min(lo);
            max_k = max_k.max(hi);
            valid_cnt += cnt;
            eval_keys.push((
                kv.expect("non-empty batch key"),
                batches[bi].selection.clone(),
            ));
        }
    }

    let empty_batch = RowVector::empty(Arc::new(Schema::empty()));
    let placeholder_res = MemoryReservation::new(None, "Placeholder");
    if valid_cnt == 0 {
        if flow_build_bytes != 0 {
            metrics.add_bytes_in(flow_build_bytes);
        }
        metrics.add_rows_in(total_active as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        return Ok(Some(HashJoinTable {
            build_batch: empty_batch,
            right_col_map: None,
            index: Some(Lookup::empty_existence(total_active)),
            rf_reservation: Mutex::new(MemoryReservation::new(
                memory_pool.clone(),
                "RuntimeFilter",
            )),
            rf_pool: memory_pool.clone(),
            build_key_col: None,
            matched_build: Vec::new(),
            drivers,
            rf_memory_budget,
            join_type,
            metrics: Arc::clone(metrics),
            _reservation: placeholder_res,
        }));
    }

    let span = min_k.abs_diff(max_k);
    // An existence bitset is 1 bit/key (32x denser than Direct u32 slots and ~200x denser than
    // a chained DomainU64 hash table), so allow up to 1 GiB when the memory pool permits.
    const MAX_EXISTENCE_BITSET_BYTES: usize = 1024 * 1024 * 1024;
    let max_bitset_bytes = max_direct_bytes.min(MAX_EXISTENCE_BITSET_BYTES);
    let max_words = max_bitset_bytes / 8;
    if max_words == 0 || span / 64 >= max_words as u64 {
        return Ok(None);
    }
    let num_words = (span / 64 + 1) as usize;
    let bitset_bytes = num_words.saturating_mul(8);
    // Keep bitsets compact relative to raw key storage; sparse domains fall back to hashing.
    let density_cap = valid_cnt.saturating_mul(8).max(4096);
    if bitset_bytes > max_bitset_bytes || bitset_bytes > density_cap {
        return Ok(None);
    }

    reservation.resize(input_bytes.saturating_add(bitset_bytes))?;
    let parallel_fill = use_parallel_scan && eval_keys.len() >= 2 && valid_cnt >= 16_384;

    let chunks: Vec<_> = eval_keys
        .iter()
        .map(|(kv, sel)| {
            IntKeyChunk::new(IntKeySource::Vector(kv.as_ref()), sel.as_ref(), 0..kv.len())
        })
        .collect();
    let Some(words) =
        fill_exact_bitset_chunks(&chunks, (min_k, max_k), false, false, parallel_fill, None)
    else {
        let _ = reservation.resize(input_bytes);
        return Ok(None);
    };

    if flow_build_bytes != 0 {
        metrics.add_bytes_in(flow_build_bytes);
    }
    metrics.add_rows_in(total_active as u64);
    metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok(Some(HashJoinTable {
        build_batch: empty_batch,
        right_col_map: None,
        index: Some(Lookup::from_int_bitset(
            min_k,
            max_k,
            key_dt,
            Arc::new(words),
            total_active,
        )),
        rf_reservation: Mutex::new(MemoryReservation::new(memory_pool.clone(), "RuntimeFilter")),
        rf_pool: memory_pool.clone(),
        build_key_col: None,
        matched_build: Vec::new(),
        drivers,
        rf_memory_budget,
        join_type,
        metrics: Arc::clone(metrics),
        _reservation: placeholder_res,
    }))
}

/// Borrows a collector's charge while attempting to build an index. Keeping the
/// loan reserved until success makes rollback atomic even under parallel builds.
struct BuildCharge<'a> {
    reservation: Option<MemoryReservation>,
    lender: Option<&'a mut MemoryReservation>,
    loan_bytes: usize,
}

impl<'a> BuildCharge<'a> {
    fn new(
        pool: Option<Arc<MemoryPool>>,
        mut lender: Option<&'a mut MemoryReservation>,
        input_bytes: usize,
    ) -> exn::Result<Self, ExecError> {
        let mut reservation = MemoryReservation::new(pool, "HashJoinBuild");
        let loan_bytes = if let Some(lender) = lender.as_deref_mut() {
            let loan = lender.bytes().min(input_bytes);
            reservation.take_charge(lender, input_bytes)?;
            loan
        } else {
            reservation.try_grow(input_bytes)?;
            0
        };
        Ok(Self {
            reservation: Some(reservation),
            lender,
            loan_bytes,
        })
    }

    fn bytes(&self) -> usize {
        self.reservation.as_ref().expect("build charge").bytes()
    }

    fn resize(&mut self, bytes: usize) -> exn::Result<(), ExecError> {
        self.reservation
            .as_mut()
            .expect("build charge")
            .try_resize(bytes.max(self.loan_bytes))
    }

    fn finish(mut self, bytes: usize) -> exn::Result<MemoryReservation, ExecError> {
        self.resize(bytes)?;
        self.lender = None;
        let mut reservation = self.reservation.take().expect("build charge");
        reservation.shrink(reservation.bytes().saturating_sub(bytes));
        Ok(reservation)
    }
}

impl Drop for BuildCharge<'_> {
    fn drop(&mut self) {
        if let Some(lender) = self.lender.take() {
            lender
                .take_charge(
                    self.reservation.as_mut().expect("build charge"),
                    self.loan_bytes,
                )
                .expect("restoring a held input charge cannot require new memory");
        }
    }
}

impl HashJoinTable {
    #[cfg(test)]
    pub fn build(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
    ) -> exn::Result<Self, ExecError> {
        Self::build_with_drivers(
            batches,
            build_schema,
            build_key_exprs,
            join_type,
            right_output_indices,
            metrics,
            MorselThreadPool::global().num_workers(),
        )
    }

    #[cfg(test)]
    pub(crate) fn build_with_drivers(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
        drivers: usize,
    ) -> exn::Result<Self, ExecError> {
        Self::build_with_drivers_and_pool(
            batches,
            build_schema,
            build_key_exprs,
            join_type,
            right_output_indices,
            metrics,
            drivers,
            None,
            &[],
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors HashJoinTable::build_with_drivers plus the optional query MemoryPool"
    )]
    pub(crate) fn build_with_drivers_and_pool(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
        drivers: usize,
        memory_pool: Option<Arc<MemoryPool>>,
        null_equals_null: &[bool],
    ) -> exn::Result<Self, ExecError> {
        Self::build_with_input_charge(
            batches,
            build_schema,
            build_key_exprs,
            join_type,
            right_output_indices,
            metrics,
            drivers,
            memory_pool,
            None,
            null_equals_null,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Transfer the previous build-side charge into the join table"
    )]
    pub(crate) fn build_with_input_charge(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
        drivers: usize,
        memory_pool: Option<Arc<MemoryPool>>,
        input_charge: Option<&mut MemoryReservation>,
        null_equals_null: &[bool],
    ) -> exn::Result<Self, ExecError> {
        let drivers = drivers.max(1).min(MorselThreadPool::global().num_workers());
        let t0 = Instant::now();
        if join_type.appends_subquery_value() {
            return Err(exn::Exn::new(ExecError::internal(
                "Scalar and mark joins require the subquery join executor",
            )));
        }
        let rf_memory_budget = rf_memory_budget_from_pool(memory_pool.as_ref());
        let max_direct_bytes = direct_memory_budget_from_pool(memory_pool.as_ref());
        let flow_build_bytes = if crate::flow::is_active() {
            batches
                .iter()
                .map(|b| b.decoded_bytes() as u64)
                .sum::<u64>()
        } else {
            0
        };
        let input_bytes = estimate_batches_bytes(&batches);
        let mut reservation = BuildCharge::new(memory_pool.clone(), input_charge, input_bytes)?;
        if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti)
            && right_output_indices == Some(&[])
            && build_key_exprs.len() == 1
            && !null_equals_null.first().copied().unwrap_or(false)
        {
            if let Some(table) = try_build_existence_int_bitset(
                &batches,
                &build_schema,
                &build_key_exprs[0],
                join_type,
                drivers,
                max_direct_bytes,
                input_bytes,
                flow_build_bytes,
                rf_memory_budget,
                &memory_pool,
                &metrics,
                &mut reservation,
                t0,
            )? {
                let final_bytes = table.index.as_ref().map_or(0, Lookup::approx_memory_bytes);
                drop(batches);
                let final_res = reservation.finish(final_bytes)?;
                return Ok(Self {
                    _reservation: final_res,
                    ..table
                });
            }
        }
        // Compaction keeps exactly the active rows. Count them first so an input
        // beyond the row-ID range fails before it is copied; a spilled partition
        // treats this overflow as a signal to split its build into chunks.
        let n = batches.iter().try_fold(0usize, |rows, batch| {
            rows.checked_add(batch.active_rows())
                .ok_or_else(|| ExecError::overflow("Hash join build row count overflow"))
        })?;
        // u32::MAX is the chain terminator and must never identify a row.
        if n > super::EMPTY_BUCKET as usize {
            return Err(exn::Exn::new(ExecError::overflow(
                "Hash join build has too many rows for its row IDs",
            )));
        }
        let compacted = {
            let _phase = goose_ir::timeline::phase("compact input");
            compact_batches_fast(batches, drivers)
        };

        let key_ordinal = |key: &Expr| {
            let expr = match key {
                Expr::Alias { expr, .. } => expr.as_ref(),
                other => other,
            };
            if let Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = expr
            {
                build_schema.resolve_column(*id, qualifier.as_deref(), name)
            } else {
                None
            }
        };
        let build_key_col = match build_key_exprs {
            [key] => key_ordinal(key),
            _ => None,
        };
        let RightOutputPlan {
            kept_orig,
            right_col_map,
            kept_schema,
        } = plan_right_output_columns(&build_schema, right_output_indices)?;

        let needs_keys = n > 0 && join_type != JoinType::Cross;
        let key_ordinals: Vec<Option<usize>> = if needs_keys {
            build_key_exprs.iter().map(key_ordinal).collect()
        } else {
            Vec::new()
        };

        // Pre-evaluate only non-column key expressions (rare) before draining `compacted`
        // column-by-column. Bare-column keys either reuse `build_batch` or drain directly
        // from `col_vecs` without keeping the full `compacted` table alive.
        let mut pre_eval_keys: Vec<Option<Arc<Vector>>> = vec![None; key_ordinals.len()];
        if needs_keys && key_ordinals.iter().any(Option::is_none) {
            let _keys_phase = goose_ir::timeline::phase("evaluate build keys");
            let pool = MorselThreadPool::global();
            let key_drivers = MorselThreadPool::effective_workers(n, 8, drivers);
            for (ki, ke) in build_key_exprs.iter().enumerate() {
                if key_ordinals[ki].is_some() {
                    continue;
                }
                let vec = if compacted.len() == 1 {
                    eval_expr(ke, &compacted[0])?
                } else {
                    let parts = pool
                        .map(compacted.len(), key_drivers, |i| {
                            eval_expr(ke, &compacted[i])
                        })
                        .into_iter()
                        .collect::<Result<Vec<_>, _>>()?;
                    let dt = parts[0].data_type();
                    let refs: Vec<&Vector> = parts.iter().map(|v| v.as_ref()).collect();
                    Arc::new(concat_column_fast(&dt, &refs, n, drivers)?)
                };
                pre_eval_keys[ki] = Some(vec);
            }
        }

        // Bare-column build keys not retained in `build_batch` (pruned from output).
        let mut extra_key_cols: Vec<usize> = Vec::new();
        for &ord in &key_ordinals {
            if let Some(orig) = ord {
                let in_output = right_col_map
                    .as_ref()
                    .map_or(orig < build_schema.len(), |map| map[orig] != usize::MAX);
                if !in_output && !extra_key_cols.contains(&orig) {
                    extra_key_cols.push(orig);
                }
            }
        }

        let num_batches = compacted.len();
        let (build_batch, extra_key_map) = if n == 0 {
            drop(compacted);
            (RowVector::empty(kept_schema), TableMap::default())
        } else if num_batches == 1 {
            let single = compacted.into_iter().next().expect("single batch");
            let build_batch = if right_col_map.is_none() {
                single.clone()
            } else if kept_orig.is_empty() {
                RowVector::new_with_rows(kept_schema, vec![], n).map_err(ExecError::from_vector)?
            } else {
                let cols: Vec<Arc<Vector>> = kept_orig
                    .iter()
                    .map(|&ci| Arc::clone(&single.columns[ci]))
                    .collect();
                RowVector::new_with_rows(kept_schema, cols, n).map_err(ExecError::from_vector)?
            };
            let mut extra =
                TableMap::with_capacity_and_hasher(extra_key_cols.len(), Default::default());
            for orig in extra_key_cols {
                extra.insert(orig, Arc::clone(&single.columns[orig]));
            }
            (build_batch, extra)
        } else {
            // Consume `compacted` into independent column vectors, immediately dropping unused
            // columns, then drain each output and pruned-key column one at a time so input
            // buffers are freed column-by-column instead of holding two full table copies.
            let mut col_vecs = transpose_needed_columns(
                compacted,
                build_schema.len(),
                &kept_orig,
                &extra_key_cols,
            );
            let build_batch = {
                let _phase = goose_ir::timeline::phase("copy build columns");
                if kept_orig.is_empty() {
                    RowVector::new_with_rows(kept_schema, vec![], n)
                        .map_err(ExecError::from_vector)?
                } else {
                    concat_projected_columns_owned(
                        &mut col_vecs,
                        kept_schema,
                        &kept_orig,
                        num_batches,
                        n,
                        drivers,
                    )?
                }
            };
            let mut extra =
                TableMap::with_capacity_and_hasher(extra_key_cols.len(), Default::default());
            if !extra_key_cols.is_empty() {
                let _keys_phase = goose_ir::timeline::phase("evaluate build keys");
                let key_drivers = if MorselThreadPool::effective_workers(n, 8, drivers) > 1 {
                    drivers
                } else {
                    1
                };
                for orig in extra_key_cols {
                    let dt = &build_schema.field(orig).data_type;
                    let inputs = std::mem::take(&mut col_vecs[orig]);
                    let refs: Vec<&Vector> = inputs.iter().map(Arc::as_ref).collect();
                    let out = Arc::new(concat_column_fast(dt, &refs, n, key_drivers)?);
                    drop(refs);
                    drop(inputs);
                    extra.insert(orig, out);
                }
            }
            drop(col_vecs);
            (build_batch, extra)
        };

        let matched_bytes = if super::emits_build_after_probe(join_type) {
            n
        } else {
            0
        };
        let payload_bytes = build_batch
            .approx_memory_bytes()
            .saturating_add(matched_bytes);
        reservation.resize(payload_bytes.max(reservation.bytes()))?;

        let matched_build = if super::emits_build_after_probe(join_type) {
            (0..n).map(|_| AtomicBool::new(false)).collect()
        } else {
            Vec::new()
        };

        if !needs_keys {
            let reservation = reservation.finish(payload_bytes)?;
            if flow_build_bytes != 0 {
                metrics.add_bytes_in(flow_build_bytes);
            }
            metrics.add_rows_in(n as u64);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Self {
                build_batch,
                right_col_map,
                index: None,
                rf_reservation: Mutex::new(MemoryReservation::new(
                    memory_pool.clone(),
                    "RuntimeFilter",
                )),
                rf_pool: memory_pool,
                build_key_col: None,
                matched_build,
                drivers,
                rf_memory_budget,
                join_type,
                metrics,
                _reservation: reservation,
            });
        }

        let mut build_keys = Vec::with_capacity(build_key_exprs.len());
        for (ki, ord) in key_ordinals.into_iter().enumerate() {
            if let Some(vec) = pre_eval_keys[ki].take() {
                build_keys.push(vec);
            } else {
                let orig = ord.expect("column key ordinal");
                let slot = right_col_map.as_ref().map_or(orig, |map| map[orig]);
                if let Some(col) = build_batch.columns.get(slot) {
                    build_keys.push(Arc::clone(col));
                } else {
                    let col = extra_key_map
                        .get(&orig)
                        .expect("pruned key column concatenated");
                    build_keys.push(Arc::clone(col));
                }
            }
        }
        drop(extra_key_map);
        let lookup = {
            let _phase = goose_ir::timeline::phase("construct lookup");
            Lookup::build_reserved(
                build_keys.into_iter().map(|v| v.to_flat()).collect(),
                n,
                drivers,
                max_direct_bytes,
                null_equals_null,
                |bytes| reservation.resize(payload_bytes.saturating_add(bytes)),
            )?
        };
        let index = (!lookup.is_all_null_single_int()).then_some(lookup);
        let total_table_bytes = build_batch
            .approx_memory_bytes()
            .saturating_add(matched_bytes)
            .saturating_add(index.as_ref().map_or(0, Lookup::approx_memory_bytes));
        let reservation = reservation.finish(total_table_bytes)?;
        if flow_build_bytes != 0 {
            metrics.add_bytes_in(flow_build_bytes);
        }
        metrics.add_rows_in(n as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(Self {
            build_batch,
            right_col_map,
            rf_reservation: Mutex::new(MemoryReservation::new(
                memory_pool.clone(),
                "RuntimeFilter",
            )),
            rf_pool: memory_pool,
            build_key_col,
            index,
            matched_build,
            drivers,
            rf_memory_budget,
            join_type,
            metrics,
            _reservation: reservation,
        })
    }

    /// Releases raw build key buffers no longer referenced by probe for `probe_types`
    /// (`Empty`, or `Direct`/`DomainU64`/`DomainU128` when probe types use the encoded
    /// fast path) and shrinks the pool charge. Must only be called after runtime filters
    /// for this join have been built.
    pub(crate) fn release_redundant_keys(&mut self, probe_types: &[DataType]) {
        let Some(index) = &mut self.index else {
            return;
        };
        if !index.release_redundant_keys(probe_types) {
            return;
        }
        let next = self
            .build_batch
            .approx_memory_bytes()
            .saturating_add(self.matched_build.len())
            .saturating_add(index.approx_memory_bytes());
        let cur = self._reservation.bytes();
        self._reservation.shrink(cur.saturating_sub(next));
    }

    /// O(1) structural check returning `(original_right_key_col, key_data_type)` when this table
    /// uses a single-integer lookup layout eligible for [`Self::unique_integer_key_col`].
    pub(crate) fn single_integer_key_col(&self) -> Option<(usize, DataType)> {
        let col = self.build_key_col?;
        let dt = self.index.as_ref()?.single_integer_type()?;
        Some((col, dt))
    }

    /// Returns `(original_right_key_col, key_data_type)` when this table is backed by a
    /// runtime-verified unique integer key, proving every build column is
    /// functionally determined by the join key.
    pub(crate) fn unique_integer_key_col(&self) -> Option<(usize, DataType)> {
        let col = self.build_key_col?;
        let dt = self.index.as_ref()?.unique_integer_type()?;
        Some((col, dt))
    }

    #[cfg(test)]
    pub(crate) fn unique_single_int_checked(&self) -> bool {
        self.index
            .as_ref()
            .is_some_and(super::lookup::Lookup::unique_single_int_checked)
    }

    /// Attempts to build ONLY an exact bitset (or empty) `RuntimeFilter` for an Inner or LeftSemi
    /// equijoin without allocating `buckets`, `next`, or concatenating `build_batch`.
    ///
    /// For `JoinType::Inner`, strictly verifies key uniqueness (returning `Ok(None)` immediately
    /// on any duplicate key so caller falls back to full hash table build).
    #[cfg(test)]
    pub(super) fn try_build_exact_rf_only(
        batches: &[RowVector],
        build_key_expr: &Expr,
        join_type: JoinType,
        probe_col_name: &str,
        probe_col_type: &DataType,
        estimated_selectivity: f64,
        metrics: &Arc<OperatorMetrics>,
    ) -> exn::Result<Option<RuntimeFilter>, ExecError> {
        let mut charge = MemoryReservation::new(None, "RuntimeFilter");
        Self::try_build_reserved_exact_rf(
            batches,
            build_key_expr,
            join_type,
            probe_col_name,
            probe_col_type,
            estimated_selectivity,
            metrics,
            &mut charge,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "The elision proof shares the join's runtime-filter reservation"
    )]
    pub(crate) fn try_build_reserved_exact_rf(
        batches: &[RowVector],
        build_key_expr: &Expr,
        join_type: JoinType,
        probe_col_name: &str,
        probe_col_type: &DataType,
        estimated_selectivity: f64,
        metrics: &Arc<OperatorMetrics>,
        charge: &mut MemoryReservation,
    ) -> exn::Result<Option<RuntimeFilter>, ExecError> {
        if matches!(join_type, JoinType::Inner | JoinType::LeftSemi)
            && matches!(
                probe_col_type,
                DataType::TimestampMicros | DataType::Decimal(..)
            )
        {
            return try_build_typed_exact_rf(
                batches,
                build_key_expr,
                join_type,
                (probe_col_name, probe_col_type),
                estimated_selectivity,
                metrics,
                charge,
            );
        }
        if !matches!(join_type, JoinType::Inner | JoinType::LeftSemi)
            || !matches!(
                probe_col_type,
                DataType::Int32 | DataType::Date32 | DataType::Int64
            )
        {
            return Ok(None);
        }

        let t0 = Instant::now();
        let total_active: usize = batches.iter().map(|b| b.active_rows()).sum();
        if total_active == 0 {
            metrics.add_rows_in(0);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Some(RuntimeFilter::empty(probe_col_name)));
        }

        let probe_is_i32 = matches!(probe_col_type, DataType::Int32 | DataType::Date32);
        let check_unique = join_type == JoinType::Inner;

        let eval_batch_minmax = |b: &RowVector| -> BuildKeyStats {
            if b.active_rows() == 0 {
                return Ok(Some((None, i64::MAX, i64::MIN, 0)));
            }
            let kv = eval_expr(build_key_expr, b)?;
            if (kv.data_type() == DataType::Date32) != (*probe_col_type == DataType::Date32)
                || !matches!(
                    kv.data_type(),
                    DataType::Int32 | DataType::Date32 | DataType::Int64
                )
            {
                return Ok(None);
            }
            let (mut lo, mut hi, mut cnt) = (i64::MAX, i64::MIN, 0usize);
            let chunk = IntKeyChunk::new(
                IntKeySource::Vector(kv.as_ref()),
                b.selection.as_ref(),
                0..b.num_rows,
            );
            if visit_int_chunk(&chunk, probe_is_i32, |v| {
                lo = lo.min(v);
                hi = hi.max(v);
                cnt += 1;
                true
            })
            .is_none()
            {
                return Ok(None);
            }
            Ok(Some((Some(kv), lo, hi, cnt)))
        };

        let use_parallel = batches.len() >= 2
            && MorselThreadPool::effective_workers(
                total_active,
                8,
                MorselThreadPool::global().num_workers(),
            ) > 1;
        let batch_stats: Vec<BuildKeyStats> = if use_parallel {
            MorselThreadPool::global().map(
                batches.len(),
                MorselThreadPool::global().num_workers(),
                |bi| eval_batch_minmax(&batches[bi]),
            )
        } else {
            batches.iter().map(eval_batch_minmax).collect()
        };

        let mut eval_keys = Vec::with_capacity(batches.len());
        let mut min_k = i64::MAX;
        let mut max_k = i64::MIN;
        let mut valid_cnt = 0usize;
        for (bi, stat) in batch_stats.into_iter().enumerate() {
            let Some((kv, lo, hi, cnt)) = stat? else {
                return Ok(None);
            };
            if cnt > 0 {
                min_k = min_k.min(lo);
                max_k = max_k.max(hi);
                valid_cnt += cnt;
                eval_keys.push((
                    kv.expect("non-empty batch key"),
                    batches[bi].selection.clone(),
                ));
            }
        }

        if valid_cnt == 0 {
            metrics.add_rows_in(total_active as u64);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Some(RuntimeFilter::empty(probe_col_name)));
        }

        let span = (max_k as i128) - (min_k as i128);
        let budget = rf_memory_budget_from_pool(charge.pool());
        if !goose_vector::exact_bitset_allowed_with_budget(span, valid_cnt, budget) {
            // Elision replaces the entire lookup. Its buckets and row links alone
            // can cost more than an exact bitmap on a moderately sparse key.
            // If the bucket count overflows, no lookup savings can be credited.
            let lookup_bytes = super::hash_bucket_count(valid_cnt).ok().map_or(0, |slots| {
                slots
                    .saturating_add(valid_cnt)
                    .saturating_mul(size_of::<u32>())
            });
            if (span + 1 + 63) / 64 * 8 > budget.min(lookup_bytes) as i128 {
                return Ok(None);
            }
        }

        let num_words = ((span as usize) + 1).div_ceil(64);
        if charge.try_resize(num_words.saturating_mul(8)).is_err() {
            return Ok(None);
        }
        let chunks: Vec<_> = eval_keys
            .iter()
            .map(|(kv, sel)| {
                IntKeyChunk::new(IntKeySource::Vector(kv.as_ref()), sel.as_ref(), 0..kv.len())
            })
            .collect();
        let Some(bitset) = fill_exact_bitset_chunks(
            &chunks,
            (min_k, max_k),
            probe_is_i32,
            check_unique,
            use_parallel,
            None,
        ) else {
            let _ = charge.try_resize(0);
            return Ok(None);
        };
        let Some(rf) = RuntimeFilter::from_int_domain(
            probe_col_name,
            probe_col_type,
            min_k,
            max_k,
            Some(bitset.into()),
            estimated_selectivity,
        ) else {
            let _ = charge.try_resize(0);
            return Ok(None);
        };
        metrics.add_rows_in(total_active as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(Some(rf))
    }

    #[cfg(test)]
    pub(super) fn build_runtime_filter(
        &self,
        probe_col_name: &str,
        probe_col_type: &DataType,
        estimated_selectivity: f64,
    ) -> Option<RuntimeFilter> {
        self.build_runtime_filter_at(0, probe_col_name, probe_col_type, estimated_selectivity)
    }

    /// Builds an advisory min/max range runtime filter for a probe column constrained by a
    /// normalized residual inequality `probe_col <op> build_col` (`Lt`, `LtEq`, `Gt`, `GtEq`).
    pub(crate) fn build_residual_bound_rf(
        &self,
        build_col_idx: usize,
        op: BinaryOp,
        probe_col_name: &str,
        probe_col_type: &DataType,
    ) -> Option<RuntimeFilter> {
        if !matches!(
            self.join_type,
            JoinType::Inner | JoinType::LeftSemi | JoinType::Right | JoinType::RightSemi
        ) || !matches!(
            op,
            BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
        ) {
            return None;
        }
        let phys_idx = match &self.right_col_map {
            Some(map) => *map.get(build_col_idx)?,
            None => build_col_idx,
        };
        let col = self.build_batch.columns.get(phys_idx)?;
        let n = self.build_batch.num_rows;
        if n == 0 {
            return Some(RuntimeFilter::empty(probe_col_name));
        }

        let col_dt = col.data_type();
        let probe_is_i32 = match (probe_col_type, &col_dt) {
            (DataType::Int32, DataType::Int32 | DataType::Int64)
            | (DataType::Date32, DataType::Date32) => true,
            (DataType::Int64, DataType::Int32 | DataType::Int64)
            | (DataType::TimestampMicros, DataType::TimestampMicros) => false,
            _ => return None,
        };

        let scan_bounds = |start: usize, end: usize| -> (i64, i64, usize) {
            let (mut min_b, mut max_b, mut cnt) = (i64::MAX, i64::MIN, 0usize);
            let chunk = IntKeyChunk::new(IntKeySource::Vector(col.as_ref()), None, start..end);
            visit_int_chunk(&chunk, false, |v| {
                min_b = min_b.min(v);
                max_b = max_b.max(v);
                cnt += 1;
                true
            });
            (min_b, max_b, cnt)
        };

        let bound_workers = MorselThreadPool::effective_workers(n, 8, self.drivers);
        let (min_b, max_b, valid_cnt) = if bound_workers > 1 {
            let chunk = n.div_ceil(bound_workers);
            let tasks = n.div_ceil(chunk);
            let parts = MorselThreadPool::global().map(tasks, bound_workers, |tid| {
                let start = tid * chunk;
                let end = (start + chunk).min(n);
                scan_bounds(start, end)
            });
            parts.into_iter().fold(
                (i64::MAX, i64::MIN, 0usize),
                |(lo, hi, c), (plo, phi, pc)| {
                    if pc == 0 {
                        (lo, hi, c)
                    } else {
                        (lo.min(plo), hi.max(phi), c + pc)
                    }
                },
            )
        } else {
            scan_bounds(0, n)
        };

        if valid_cnt == 0 {
            return Some(RuntimeFilter::empty(probe_col_name));
        }

        let (dom_min, dom_max) = if probe_is_i32 {
            (i32::MIN as i128, i32::MAX as i128)
        } else {
            (i64::MIN as i128, i64::MAX as i128)
        };
        let (lo_128, hi_128) = match op {
            BinaryOp::Lt => (dom_min, (max_b as i128) - 1),
            BinaryOp::LtEq => (dom_min, max_b as i128),
            BinaryOp::Gt => ((min_b as i128) + 1, dom_max),
            BinaryOp::GtEq => (min_b as i128, dom_max),
            _ => return None,
        };
        let lo = lo_128.max(dom_min);
        let hi = hi_128.min(dom_max);
        if lo > hi {
            return Some(RuntimeFilter::empty(probe_col_name));
        }
        if lo == dom_min && hi == dom_max {
            return None;
        }
        RuntimeFilter::from_int_domain(
            probe_col_name,
            probe_col_type,
            lo as i64,
            hi as i64,
            None,
            RF_DEFAULT_SELECTIVITY,
        )
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::Field;
    use goose_vector::AlignedBuffer;
    use goose_vector::DictionaryVector;
    use goose_vector::StringViewBuilder;

    use super::*;

    fn assert_vectors_bit_identical(actual: &Vector, expected: &Vector) {
        assert_eq!(actual.len(), expected.len());
        assert_eq!(actual.data_type(), expected.data_type());
        let (Vector::Flat(a_flat), Vector::Flat(e_flat)) = (actual, expected) else {
            panic!("expected flat vectors");
        };
        match (a_flat.nulls(), e_flat.nulls()) {
            (None, None) => {}
            (Some(a_bm), Some(e_bm)) => {
                assert_eq!(a_bm.len(), e_bm.len());
                for i in 0..a_bm.len() {
                    assert_eq!(
                        a_bm.is_set(i),
                        e_bm.is_set(i),
                        "null bit mismatch at row {i}"
                    );
                }
            }
            (a, e) => panic!("null bitmap presence mismatch: actual={a:?}, expected={e:?}"),
        }
        for i in 0..actual.len() {
            assert_eq!(
                actual.get_scalar(i),
                expected.get_scalar(i),
                "scalar value mismatch at row {i}"
            );
        }
    }

    fn make_utf8_batch(rows: &[Option<&str>]) -> Vector {
        let mut builder = StringViewBuilder::with_capacity(rows.len());
        for row in rows {
            match row {
                Some(s) => builder.append_str(s),
                None => builder.append_null(),
            }
        }
        Vector::Flat(builder.finish())
    }

    #[test]
    fn parallel_utf8_build_copy_matches_serial_bit_for_bit_on_mixed_ool_dict_and_nulls() {
        // Shared out-of-line dictionary values (including an inner NULL at code 2).
        let dict_vals = Arc::new(make_utf8_batch(&[
            Some("short"),
            Some("dictionary_out_of_line_payload_alpha_0001"),
            None,
            Some("dictionary_out_of_line_payload_beta_0002"),
            Some("x"),
        ]));

        // Build >40 batches totaling >120k rows with unaligned lengths so parallel bitmap stitching
        // crosses arbitrary non-word bit offsets and exercises all workers.
        let mut col_batches: Vec<Vector> = Vec::new();
        let unaligned_lens = [
            13usize, 67, 1, 257, 4093, 64, 129, 0, 311, 513, 4096, 1021, 77, 17, 4099, 2053,
        ];
        for cycle in 0..8usize {
            for (k, &len) in unaligned_lens.iter().enumerate() {
                let kind = (cycle * 7 + k) % 6;
                let vec = match kind {
                    // 0: Nullable Flat Utf8 mixing inline + out-of-line + NULLs.
                    0 => {
                        let mut builder = StringViewBuilder::with_capacity(len);
                        for r in 0..len {
                            if (r + k) % 7 == 0 {
                                builder.append_null();
                            } else if r % 3 == 0 {
                                builder.append_str(&format!(
                                    "flat_ool_cycle{cycle}_batch{k}_row{r:06}"
                                ));
                            } else {
                                builder.append_str(&format!("in_{}", r % 99));
                            }
                        }
                        Vector::Flat(builder.finish())
                    }
                    // 1: Non-null Flat Utf8 with out-of-line strings.
                    1 => {
                        let mut builder = StringViewBuilder::with_capacity(len);
                        for r in 0..len {
                            builder.append_str(&format!("nonnull_ool_c{cycle}_b{k}_r{r:06}"));
                        }
                        Vector::Flat(builder.finish())
                    }
                    // 2: Nullable Dictionary(Flat(Utf8)) with BOTH outer dict_nulls (and garbage
                    //    index on null lanes!) and inner val_nulls (code 2).
                    2 => {
                        let mut idx = MutableBuffer::<u32>::with_capacity(len);
                        let mut nmb = MutableBitmap::with_capacity(len);
                        for r in 0..len {
                            if (r + cycle) % 5 == 0 {
                                // Intentionally write an out-of-bounds code on an outer-NULL lane
                                // to verify NULL short-circuiting never reads `values[idx]`.
                                idx.push(999_999);
                                nmb.push(false);
                            } else {
                                idx.push(((r + k) % 5) as u32);
                                nmb.push(true);
                            }
                        }
                        Vector::Dictionary(DictionaryVector {
                            values: Arc::clone(&dict_vals),
                            indices: idx.freeze(),
                            nulls: Some(nmb.freeze()),
                        })
                    }
                    // 3: Non-null outer Dictionary referencing nullable values (inner NULL code 2).
                    3 => {
                        let mut idx = MutableBuffer::<u32>::with_capacity(len);
                        for r in 0..len {
                            idx.push(((r + cycle) % 5) as u32);
                        }
                        Vector::Dictionary(DictionaryVector {
                            values: Arc::clone(&dict_vals),
                            indices: idx.freeze(),
                            nulls: None,
                        })
                    }
                    // 4: Constant out-of-line Utf8.
                    4 => Vector::new_constant(
                        ScalarValue::Utf8(format!(
                            "constant_out_of_line_string_cycle_{cycle}_batch_{k}"
                        )),
                        len,
                    ),
                    // 5: Constant NULL Utf8.
                    _ => Vector::new_null(DataType::Utf8, len),
                };
                col_batches.push(vec);
            }
        }

        let refs: Vec<&Vector> = col_batches.iter().collect();
        let total_rows: usize = refs.iter().map(|v| v.len()).sum();
        assert!(total_rows > 120_000);

        let parallel = concat_utf8_parallel(&refs, total_rows, 16)
            .expect("parallel utf8 concat")
            .expect("parallel path should engage");
        let serial = Vector::concat(&DataType::Utf8, &refs).expect("serial concat");
        assert_vectors_bit_identical(&parallel, &serial);

        // End-to-end `build_pruned_right_batch` comparison (drivers=16 vs drivers=1) with mixed
        // Int32 + nullable out-of-line/dict Utf8 + non-null inline/dict Utf8 columns.
        let schema = Arc::new(Schema::new(vec![
            Field::new("sk", DataType::Int32, false),
            Field::new("mixed_utf8", DataType::Utf8, true),
            Field::new("nonnull_utf8", DataType::Utf8, false),
        ]));
        let nonnull_dict_vals = Arc::new(make_utf8_batch(&[
            Some("US"),
            Some("CANADA_LONG_COUNTRY_NAME"),
            Some("GERMANY_LONG_COUNTRY_NAME"),
        ]));
        let mut row_batches = Vec::new();
        let mut next_sk = 0i32;
        for (i, utf8_col) in col_batches.into_iter().enumerate() {
            let n = utf8_col.len();
            if n == 0 {
                continue;
            }
            let sks: Vec<i32> = (next_sk..next_sk + n as i32).collect();
            next_sk += n as i32;
            let sk_vec = Arc::new(Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&sks),
                nulls: None,
            }));
            let nn_vec = if i % 2 == 0 {
                let idxs: Vec<u32> = (0..n).map(|r| ((r + i) % 3) as u32).collect();
                Arc::new(Vector::Dictionary(DictionaryVector {
                    values: Arc::clone(&nonnull_dict_vals),
                    indices: AlignedBuffer::from_slice(&idxs),
                    nulls: None,
                }))
            } else {
                let mut b = StringViewBuilder::with_capacity(n);
                for r in 0..n {
                    b.append_str(&format!("country_long_val_{}_{}", i % 5, r % 7));
                }
                Arc::new(Vector::Flat(b.finish()))
            };
            row_batches.push(
                RowVector::new_with_rows(
                    Arc::clone(&schema),
                    vec![sk_vec, Arc::new(utf8_col), nn_vec],
                    n,
                )
                .expect("row batch"),
            );
        }

        let (par_batch, _, par_rows) =
            build_pruned_right_batch(&row_batches, &schema, None, 16).expect("parallel build");
        let (ser_batch, _, ser_rows) =
            build_pruned_right_batch(&row_batches, &schema, None, 1).expect("serial build");
        assert_eq!(par_rows, ser_rows);
        assert_eq!(par_batch.columns.len(), ser_batch.columns.len());
        for col_idx in 0..par_batch.columns.len() {
            assert_vectors_bit_identical(
                par_batch.columns[col_idx].as_ref(),
                ser_batch.columns[col_idx].as_ref(),
            );
        }
        // Verify non-null column keeps `nulls == None` on both paths.
        assert!(matches!(
            par_batch.columns[2].as_ref(),
            Vector::Flat(FlatVector::Utf8 { nulls: None, .. })
        ));
    }

    #[test]
    fn sparse_large_dict_slab_falls_back_to_repacking_concat() {
        let mut b = StringViewBuilder::with_capacity(4_000);
        for i in 0..4_000 {
            b.append_str(&format!("very_long_sparse_dictionary_entry_{i:06}_padding"));
        }
        let dict_vals = Arc::new(Vector::Flat(b.finish()));
        let make_sparse = || {
            Vector::Dictionary(DictionaryVector {
                values: Arc::clone(&dict_vals),
                indices: AlignedBuffer::from_slice(&[0u32, 1, 2]),
                nulls: None,
            })
        };
        let batches: Vec<Vector> = (0..10_000).map(|_| make_sparse()).collect();
        let refs: Vec<&Vector> = batches.iter().collect();
        let total_rows: usize = refs.iter().map(|v| v.len()).sum();
        assert!(
            concat_utf8_parallel(&refs, total_rows, 16)
                .expect("ok")
                .is_none(),
            "sparse >64 KiB dictionary slab must fall back to repacking concat"
        );
    }
}
