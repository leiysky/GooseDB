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

use super::*;

/// Fused dense RLE/Bit-Packing unpack + branchless dictionary pass-bitmap filter
/// (`valid_bm.is_none()`, `active_in.is_none()`), avoiding materializing a 524 KB `rle_buf`
/// and eliminating branch mispredictions on medium-selectivity predicates.
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
pub(super) fn filter_rle_dict_dense(
    data: &[u8],
    bit_width: u8,
    total_rows: usize,
    local_start: usize,
    local_end: usize,
    base_m: u32,
    dict_pass_words: &[u64],
    dict_len: usize,
    out_active: &mut Vec<u32>,
    mut kept_dict_ids: Option<&mut Vec<u32>>,
) -> exn::Result<(), IoError> {
    if local_start >= local_end {
        return Ok(());
    }
    if bit_width == 0 {
        check_dict_id(0, dict_len)?;
        if dict_word_is_set(dict_pass_words, dict_len, 0) {
            let n = local_end - local_start;
            out_active.reserve(n);
            for rel in 0..n {
                out_active.push(base_m + rel as u32);
            }
            if let Some(ids) = kept_dict_ids.as_deref_mut() {
                ids.resize(ids.len() + n, 0);
            }
        }
        return Ok(());
    }
    let bw = bit_width as usize;
    if bw > 32 {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Invalid RLE bit_width {bit_width}"
        ))));
    }

    let mask: u64 = if bw == 32 {
        u32::MAX as u64
    } else {
        (1u64 << bw) - 1
    };
    let byte_width = bw.div_ceil(8);
    let mut pos = 0usize;
    let mut run_row = 0usize;

    while run_row < local_end && run_row < total_rows {
        let header = read_varint_u64(data, &mut pos)?;
        if (header & 1) == 0 {
            let run_len = usize::try_from(header >> 1)
                .map_err(|_| IoError::data_corruption("RLE run length overflow"))?
                .min(total_rows - run_row);
            if pos + byte_width > data.len() {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Unexpected EOF reading Parquet RLE repeated value",
                )));
            }
            let mut val_u32 = 0u32;
            for i in 0..byte_width {
                val_u32 |= (data[pos + i] as u32) << (8 * i);
            }
            val_u32 &= mask as u32;
            pos += byte_width;

            let run_end = run_row + run_len;
            let ov_lo = run_row.max(local_start);
            let ov_hi = run_end.min(local_end);
            if ov_lo < ov_hi {
                check_dict_id(val_u32, dict_len)?;
            }
            if ov_lo < ov_hi && dict_word_is_set(dict_pass_words, dict_len, val_u32) {
                let n = ov_hi - ov_lo;
                out_active.reserve(n);
                let m0 = base_m + (ov_lo - local_start) as u32;
                for k in 0..n {
                    out_active.push(m0 + k as u32);
                }
                if let Some(ids) = kept_dict_ids.as_deref_mut() {
                    ids.resize(ids.len() + n, val_u32);
                }
            }
            run_row = run_end;
        } else {
            let num_groups = usize::try_from(header >> 1)
                .map_err(|_| IoError::data_corruption("RLE group count overflow"))?;
            if num_groups == 0 {
                continue;
            }
            let (run_rows, packed_end) = bitpacked_run_bounds(num_groups, bw, pos)?;
            let run_len = run_rows.min(total_rows - run_row);
            let run_end = run_row + run_len;

            if run_end <= local_start {
                pos = packed_end;
                run_row = run_end;
                continue;
            }
            if pos > data.len() {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Unexpected EOF reading Parquet bit-packed run",
                )));
            }

            let ov_lo = run_row.max(local_start);
            let ov_hi = run_end.min(local_end);
            let g_start = (ov_lo - run_row) / 8;
            let g_end = (ov_hi - run_row).div_ceil(8).min(num_groups);
            let run_slice = &data[pos..packed_end.min(data.len())];
            let safe_g_end = (run_slice.len() / bw).min(g_end);

            if g_start < safe_g_end {
                trait DictIdSink {
                    fn stage(&mut self, slot: usize, id: u32);
                    fn flush_batch(&mut self, n: usize);
                }
                struct DiscardIds;
                impl DictIdSink for DiscardIds {
                    #[inline(always)]
                    fn stage(&mut self, _slot: usize, _id: u32) {}
                    #[inline(always)]
                    fn flush_batch(&mut self, _n: usize) {}
                }
                struct CollectIds<'a>(&'a mut Vec<u32>, [u32; 64]);
                impl DictIdSink for CollectIds<'_> {
                    #[inline(always)]
                    fn stage(&mut self, slot: usize, id: u32) {
                        self.1[slot] = id;
                    }
                    #[inline(always)]
                    fn flush_batch(&mut self, n: usize) {
                        self.0.extend_from_slice(&self.1[..n]);
                    }
                }
                fn run_groups<const CBW: usize>(
                    run_slice: &[u8],
                    run_row: usize,
                    local_start: usize,
                    local_end: usize,
                    g_start: usize,
                    safe_g_end: usize,
                    base_m: u32,
                    dict_len: usize,
                    dict_pass_words: &[u64],
                    out_active: &mut Vec<u32>,
                    mut id_sink: impl DictIdSink,
                ) -> exn::Result<(), IoError> {
                    let mut tmp_m = [0u32; 64];
                    let mut n = 0usize;
                    for g in g_start..safe_g_end {
                        let vals = unpack8_const::<CBW>(&run_slice[g * CBW..]);
                        let grp_row = run_row + g * 8;
                        if grp_row >= local_start && grp_row + 8 <= local_end {
                            check_dict_ids_8(&vals, dict_len)?;
                            let m0 = base_m + (grp_row - local_start) as u32;
                            for (k, &id) in vals.iter().enumerate() {
                                let hit =
                                    usize::from(dict_word_is_set_checked(dict_pass_words, id));
                                tmp_m[n] = m0 + k as u32;
                                id_sink.stage(n, id);
                                n += hit;
                            }
                            if n > 56 {
                                out_active.extend_from_slice(&tmp_m[..n]);
                                id_sink.flush_batch(n);
                                n = 0;
                            }
                        } else {
                            if n > 0 {
                                out_active.extend_from_slice(&tmp_m[..n]);
                                id_sink.flush_batch(n);
                                n = 0;
                            }
                            for (k, &id) in vals.iter().enumerate() {
                                let r = grp_row + k;
                                if r < local_start || r >= local_end {
                                    continue;
                                }
                                check_dict_id(id, dict_len)?;
                                if dict_word_is_set(dict_pass_words, dict_len, id) {
                                    out_active.push(base_m + (r - local_start) as u32);
                                    id_sink.stage(0, id);
                                    id_sink.flush_batch(1);
                                }
                            }
                        }
                    }
                    if n > 0 {
                        out_active.extend_from_slice(&tmp_m[..n]);
                        id_sink.flush_batch(n);
                    }
                    Ok(())
                }

                dispatch_bw!(bw, |CBW| {
                    if let Some(ids) = kept_dict_ids.as_deref_mut() {
                        run_groups::<CBW>(
                            run_slice,
                            run_row,
                            local_start,
                            local_end,
                            g_start,
                            safe_g_end,
                            base_m,
                            dict_len,
                            dict_pass_words,
                            out_active,
                            CollectIds(ids, [0u32; 64]),
                        )?;
                    } else {
                        run_groups::<CBW>(
                            run_slice,
                            run_row,
                            local_start,
                            local_end,
                            g_start,
                            safe_g_end,
                            base_m,
                            dict_len,
                            dict_pass_words,
                            out_active,
                            DiscardIds,
                        )?;
                    }
                });
            }
            if safe_g_end < g_end {
                let tail_start = (run_row + safe_g_end * 8).max(ov_lo);
                for r in tail_start..ov_hi {
                    let id = extract_bitpacked_single(run_slice, r - run_row, bw, mask)?;
                    check_dict_id(id, dict_len)?;
                    if dict_word_is_set(dict_pass_words, dict_len, id) {
                        out_active.push(base_m + (r - local_start) as u32);
                        if let Some(ids) = kept_dict_ids.as_deref_mut() {
                            ids.push(id);
                        }
                    }
                }
            }

            pos = packed_end;
            run_row = run_end;
        }
    }

    Ok(())
}

macro_rules! dispatch_int_compiled {
    ($c:expr, $s:expr, $pred_ty:ident, $rf_bitset:ident, $hash_expr:expr, $on_false:expr, $run:ident) => {
        match $c {
            $pred_ty::AlwaysFalse => $on_false,
            $pred_ty::AlwaysTrue => $run!($s, |_| true),
            $pred_ty::SingleRfBitset { min, span, bitset } => {
                let (min, span, bitset) = (*min, *span, *bitset);
                $run!($s, move |v| $rf_bitset(v, min, span, bitset))
            }
            $pred_ty::SingleRfBloom { min, max, bloom } => {
                let (min, max, bloom) = (*min, *max, *bloom);
                $run!($s, move |v| {
                    v >= min && v <= max && bloom.might_contain_hash(hash_u64($hash_expr(v)))
                })
            }
            $pred_ty::SingleBetween { lo, hi } => {
                let (lo, hi) = (*lo, *hi);
                $run!($s, move |v| v >= lo && v <= hi)
            }
            $pred_ty::SingleCmp { op, lit } => {
                let (op, lit) = (*op, *lit);
                $run!($s, move |v| cmp_ord(v, op, lit))
            }
            $pred_ty::Multi(atoms) => $run!($s, |v| atoms.iter().all(|a| a.matches(v))),
        }
    };
}

macro_rules! dispatch_float_compiled {
    ($c:expr, $s:expr, $key:path, $on_false:expr, $run:ident) => {
        match $c {
            CompiledFloat::AlwaysFalse => $on_false,
            CompiledFloat::AlwaysTrue => $run!($s, |_| true),
            CompiledFloat::SingleBetween { lo, hi } => {
                let (lo, hi) = (*lo, *hi);
                $run!($s, move |v| (lo..=hi).contains(&$key(v)))
            }
            CompiledFloat::SingleCmp { op, lit } => {
                let (op, lit) = (*op, *lit);
                $run!($s, move |v| cmp_ord($key(v), op, lit))
            }
            CompiledFloat::Multi(atoms) => $run!($s, |v| atoms.iter().all(|a| a.matches($key(v)))),
        }
    };
}

macro_rules! dispatch_compiled_preds {
    ($compiled:expr, $sink:expr, $on_false:expr, $run:ident) => {
        match ($compiled, $sink) {
            (CompiledPreds::I32(c), TypedSink::I32(s)) => dispatch_int_compiled!(
                c,
                s,
                CompiledI32,
                rf_bitset_i32,
                |v: i32| v as i64 as u64,
                $on_false,
                $run
            ),
            (CompiledPreds::I64(c), TypedSink::I64(s)) => dispatch_int_compiled!(
                c,
                s,
                CompiledI64,
                rf_bitset_i64,
                |v: i64| v as u64,
                $on_false,
                $run
            ),
            (CompiledPreds::F32(c), TypedSink::F32(s)) => {
                dispatch_float_compiled!(c, s, goose_vector::OrderedF32, $on_false, $run)
            }
            (CompiledPreds::F64(c), TypedSink::F64(s)) => {
                dispatch_float_compiled!(c, s, goose_vector::OrderedF64, $on_false, $run)
            }
            _ => unreachable!(),
        }
    };
}

/// Filters a non-null fixed-width PLAIN page directly from `values_buf` into `(out_active, sink)`.
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
fn filter_plain_page_in_place(
    compiled: &CompiledPreds<'_>,
    values_buf: &[u8],
    morsel_start: usize,
    page_row_base: usize,
    local_start: usize,
    local_end: usize,
    ov_start: usize,
    act_slice: Option<&[u32]>,
    out_active: &mut Vec<u32>,
    sink: &mut TypedSink,
) {
    #[expect(
        clippy::too_many_arguments,
        reason = "Monomorphized PLAIN loop splits discard vs collect at compile time"
    )]
    #[inline]
    fn run_plain_impl<T: FixedLe, const DISCARD: bool>(
        values_buf: &[u8],
        morsel_start: usize,
        page_row_base: usize,
        local_start: usize,
        local_end: usize,
        ov_start: usize,
        act_slice: Option<&[u32]>,
        out_active: &mut Vec<u32>,
        sink: &mut BufferedSink<T>,
        mut pred: impl FnMut(T) -> bool,
    ) {
        let sz = T::SIZE;
        let mut m_buf = [0u32; 64];
        let mut v_buf = [T::default(); 64];
        let mut n = 0usize;
        if let Some(act) = act_slice {
            for &m_row in act {
                let p_row = (morsel_start + m_row as usize) - page_row_base;
                let off = p_row * sz;
                let v = T::from_le_slice(&values_buf[off..off + sz]);
                let hit = usize::from(pred(v));
                m_buf[n] = m_row;
                if !DISCARD {
                    v_buf[n] = v;
                }
                n += hit;
                if n == 64 {
                    out_active.extend_from_slice(&m_buf);
                    if !DISCARD {
                        sink.extend_slice(&v_buf);
                    }
                    n = 0;
                }
            }
        } else {
            let base_m = (ov_start - morsel_start) as u32;
            let slice = &values_buf[local_start * sz..local_end * sz];
            for (rel, chunk) in slice.chunks_exact(sz).enumerate() {
                let v = T::from_le_slice(chunk);
                let hit = usize::from(pred(v));
                m_buf[n] = base_m + rel as u32;
                if !DISCARD {
                    v_buf[n] = v;
                }
                n += hit;
                if n == 64 {
                    out_active.extend_from_slice(&m_buf);
                    if !DISCARD {
                        sink.extend_slice(&v_buf);
                    }
                    n = 0;
                }
            }
        }
        if n > 0 {
            out_active.extend_from_slice(&m_buf[..n]);
            if !DISCARD {
                sink.extend_slice(&v_buf[..n]);
            }
        }
    }

    #[inline]
    fn run_plain<T: FixedLe>(
        values_buf: &[u8],
        morsel_start: usize,
        page_row_base: usize,
        local_start: usize,
        local_end: usize,
        ov_start: usize,
        act_slice: Option<&[u32]>,
        out_active: &mut Vec<u32>,
        sink: &mut BufferedSink<T>,
        pred: impl FnMut(T) -> bool,
    ) {
        if sink.discard {
            run_plain_impl::<T, true>(
                values_buf,
                morsel_start,
                page_row_base,
                local_start,
                local_end,
                ov_start,
                act_slice,
                out_active,
                sink,
                pred,
            );
        } else {
            run_plain_impl::<T, false>(
                values_buf,
                morsel_start,
                page_row_base,
                local_start,
                local_end,
                ov_start,
                act_slice,
                out_active,
                sink,
                pred,
            );
        }
    }

    macro_rules! call_plain {
        ($s:expr, $pred:expr) => {
            run_plain(
                values_buf,
                morsel_start,
                page_row_base,
                local_start,
                local_end,
                ov_start,
                act_slice,
                out_active,
                $s,
                $pred,
            )
        };
    }

    dispatch_compiled_preds!(compiled, sink, {}, call_plain);
}

/// Evaluates `compiled` directly against `raw_dict_buf` for ONLY the active rows in a non-null
/// RLE_DICTIONARY page (skipping full-dictionary decode AND full-dictionary predicate evaluation!).
/// Uses `O(|act_slice|)` sparse bit-packed random access when `act_slice.len() * 4 < page_rows`.
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
fn filter_rle_raw_dict_lazy_active(
    compiled: &CompiledPreds<'_>,
    raw_dict_buf: &[u8],
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    morsel_start: usize,
    page_row_base: usize,
    act_slice: &[u32],
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    sink: &mut TypedSink,
) -> exn::Result<(), IoError> {
    #[expect(
        clippy::too_many_arguments,
        reason = "The decoder passes parallel predicate and selection buffers to its hot path"
    )]
    fn run_lazy<T: FixedLe>(
        raw_dict_buf: &[u8],
        rle_data: &[u8],
        bit_width: u8,
        non_null_count: usize,
        morsel_start: usize,
        page_row_base: usize,
        act_slice: &[u32],
        rle_buf: &mut Vec<u32>,
        out_active: &mut Vec<u32>,
        sink: &mut BufferedSink<T>,
        mut pred: impl FnMut(T) -> bool,
    ) -> exn::Result<(), IoError> {
        let mut m_buf = [0u32; 64];
        let mut v_buf = [T::default(); 64];
        let mut n = 0usize;

        if act_slice.len().saturating_mul(4) < non_null_count {
            visit_rle_sparse(
                rle_data,
                bit_width,
                non_null_count,
                morsel_start,
                page_row_base,
                act_slice,
                raw_dict_buf.len() / T::SIZE,
                |m_row, dict_id| {
                    let v = T::read_at(raw_dict_buf, dict_id as usize);
                    let hit = usize::from(pred(v));
                    m_buf[n] = m_row;
                    v_buf[n] = v;
                    n += hit;
                    if n == 64 {
                        out_active.extend_from_slice(&m_buf);
                        sink.extend_slice(&v_buf);
                        n = 0;
                    }
                },
            )?;
        } else {
            decode_dict_ids(
                rle_data,
                bit_width,
                non_null_count,
                raw_dict_buf.len() / T::SIZE,
                rle_buf,
            )?;
            for &m_row in act_slice {
                let p_row = (morsel_start + m_row as usize) - page_row_base;
                let dict_id = rle_buf[p_row];
                let v = T::read_at(raw_dict_buf, dict_id as usize);
                let hit = usize::from(pred(v));
                m_buf[n] = m_row;
                v_buf[n] = v;
                n += hit;
                if n == 64 {
                    out_active.extend_from_slice(&m_buf);
                    sink.extend_slice(&v_buf);
                    n = 0;
                }
            }
        }
        if n > 0 {
            out_active.extend_from_slice(&m_buf[..n]);
            sink.extend_slice(&v_buf[..n]);
        }
        Ok(())
    }

    macro_rules! call_lazy {
        ($s:expr, $pred:expr) => {
            run_lazy(
                raw_dict_buf,
                rle_data,
                bit_width,
                non_null_count,
                morsel_start,
                page_row_base,
                act_slice,
                rle_buf,
                out_active,
                $s,
                $pred,
            )
        };
    }

    dispatch_compiled_preds!(compiled, sink, Ok(()), call_lazy)
}

#[expect(
    clippy::too_many_arguments,
    reason = "Shared sparse/dense RLE active-row dictionary filter loop"
)]
fn filter_rle_active_with(
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    morsel_start: usize,
    page_row_base: usize,
    act_slice: &[u32],
    dict_len: usize,
    rle_buf: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    mut kept_dict_ids: Option<&mut Vec<u32>>,
    mut pass: impl FnMut(u32) -> bool,
) -> exn::Result<(), IoError> {
    let mut rows = [0u32; 64];
    let mut ids = [0u32; 64];
    let mut used = 0;
    let mut emit = |m_row, id| {
        rows[used] = m_row;
        if kept_dict_ids.is_some() {
            ids[used] = id;
        }
        used += usize::from(pass(id));
        if used == rows.len() {
            out_active.extend_from_slice(&rows);
            if let Some(kept) = kept_dict_ids.as_deref_mut() {
                kept.extend_from_slice(&ids);
            }
            used = 0;
        }
    };
    if act_slice.len().saturating_mul(2) < non_null_count {
        visit_rle_sparse(
            rle_data,
            bit_width,
            non_null_count,
            morsel_start,
            page_row_base,
            act_slice,
            dict_len,
            emit,
        )?;
    } else {
        decode_dict_ids(rle_data, bit_width, non_null_count, dict_len, rle_buf)?;
        for &m_row in act_slice {
            let p_row = (morsel_start + m_row as usize) - page_row_base;
            emit(m_row, rle_buf[p_row]);
        }
    }
    out_active.extend_from_slice(&rows[..used]);
    if let Some(kept) = kept_dict_ids {
        kept.extend_from_slice(&ids[..used]);
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "Shared nullable RLE dictionary active/dense filter loop"
)]
fn filter_rle_nullable_with(
    bm: &Bitmap,
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    dict_len: usize,
    local_start: usize,
    local_end: usize,
    ov_start: usize,
    morsel_start: usize,
    page_active: Option<&[u32]>,
    rle_buf: &mut Vec<u32>,
    val_idx_scratch: &mut Vec<u32>,
    out_active: &mut Vec<u32>,
    mut kept_dict_ids: Option<&mut Vec<u32>>,
    mut pass: impl FnMut(u32) -> bool,
) -> exn::Result<(), IoError> {
    decode_dict_ids(rle_data, bit_width, non_null_count, dict_len, rle_buf)?;
    let mut val_cursor = if local_start > 0 {
        bm.slice(0, local_start).count_ones()
    } else {
        0
    };
    let valid = bm.slice(local_start, local_end - local_start);
    let base = (ov_start - morsel_start) as u32;
    let mut emit_match = |m_row: u32, dict_id: u32| {
        if dict_id != u32::MAX && pass(dict_id) {
            out_active.push(m_row);
            if let Some(ids) = kept_dict_ids.as_deref_mut() {
                ids.push(dict_id);
            }
        }
    };
    if let Some(rows) = page_active {
        val_idx_scratch.clear();
        val_idx_scratch.resize(valid.len(), u32::MAX);
        for rel in valid.iter_set_bits() {
            val_idx_scratch[rel] = rle_buf[val_cursor];
            val_cursor += 1;
        }
        for &row in rows {
            emit_match(row, val_idx_scratch[(row - base) as usize]);
        }
    } else {
        for (rel, &id) in valid.iter_set_bits().zip(&rle_buf[val_cursor..]) {
            emit_match(base + rel as u32, id);
        }
    }
    Ok(())
}

/// Evaluates all predicates of one filter stage natively on a single column chunk over morsel
/// window `[morsel_start .. morsel_start + morsel_rows)`.
/// Returns:
/// - `Ok(None)` if this column chunk uses an unsupported encoding (caller falls back to
///   `ColumnReader`),
/// - `Ok(Some((surviving_morsel_rows, cached_column_opt)))` otherwise.
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
pub fn filter_column_morsel(
    pread: &PreadFile,
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    active_in: Option<&[u32]>,
    preds: &[EarlyPredicate],
    keep_values: bool,
) -> exn::Result<FilteredColumn, IoError> {
    filter_column_morsel_with_loader(
        rg_meta,
        col_idx,
        dt,
        morsel_start,
        morsel_rows,
        active_in,
        preds,
        keep_values,
        |start, len| pread.read_column_chunk(start, len),
    )
}

/// Evaluates all predicates of one filter stage natively on a single column chunk provided by
/// `load_chunk` (either local `PreadFile`, prefetched `ColumnChunkSlice`, or async `ObjectStore`).
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
pub fn filter_column_morsel_with_loader<F>(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    active_in: Option<&[u32]>,
    preds: &[EarlyPredicate],
    keep_values: bool,
    load_chunk: F,
) -> exn::Result<FilteredColumn, IoError>
where
    F: FnOnce(u64, usize) -> exn::Result<ColumnChunkSlice, IoError>,
{
    if morsel_rows == 0 {
        return Ok(Some((Vec::new(), None)));
    }
    let morsel_end = morsel_start
        .checked_add(morsel_rows)
        .ok_or_else(|| IoError::data_corruption("Parquet morsel row range overflow"))?;
    let col_meta = rg_meta.column(col_idx);
    if !supports_native_col(rg_meta, col_idx, dt) {
        return Ok(None);
    }
    let max_def = col_meta.column_descr().max_def_level();

    let compiled = crate::parquet_reader::is_direct_fixed_storage(col_meta.column_descr(), dt)
        .then(|| CompiledPreds::compile(dt, preds))
        .flatten();
    if compiled
        .as_ref()
        .is_some_and(CompiledPreds::is_always_false)
    {
        return Ok(Some((Vec::new(), None)));
    }
    if let Some(act) = active_in {
        if act.is_empty() {
            return Ok(Some((Vec::new(), None)));
        }
    }

    let chunk_slice = load_column_chunk_slice(col_meta, load_chunk)?;
    filter_column_morsel_from_chunk(
        chunk_slice,
        rg_meta,
        col_meta,
        max_def,
        dt,
        morsel_start,
        morsel_rows,
        morsel_end,
        active_in,
        compiled,
        preds,
        keep_values,
    )
}

pub(crate) fn dictionary_may_match(
    col_meta: &ColumnChunkMetaData,
    dt: &DataType,
    preds: &[EarlyPredicate],
    bytes: &[u8],
) -> exn::Result<bool, IoError> {
    // Dictionary-only probing cannot answer IS NULL on nullable columns.
    if !is_all_dictionary_encoded(col_meta)
        || preds.iter().any(|p| matches!(p, EarlyPredicate::IsNull))
    {
        return Ok(true);
    }
    let mut scanner = FastPageScanner::new(bytes);
    let raw = match scanner.next_page() {
        Ok(Some(raw)) => raw,
        _ => return Ok(true),
    };
    let RawPageKind::Dictionary { num_values } = raw.kind else {
        return Ok(true);
    };
    let mut guard = ScratchGuard::acquire();
    if !matches!(
        col_meta.compression(),
        Compression::UNCOMPRESSED | Compression::SNAPPY | Compression::ZSTD(_)
    ) {
        return Ok(true);
    }
    let data = decompress_raw_page(
        col_meta.compression(),
        raw.compressed,
        raw.uncompressed_size,
        true,
        0,
        &mut guard.0.dict_buf,
    )?;
    if col_meta.column_type() == PhysicalType::BYTE_ARRAY {
        if let Some(pass) =
            super::dictionary_bytes::eval_plain_bytes(dt, preds, data, num_values, None)?
        {
            return Ok(pass.active_count() != 0);
        }
    }
    let vec = decode_plain_values(data, num_values, dt, col_meta)?;
    Ok(eval_early_predicates(preds, &vec, None)?.active_count() != 0)
}

fn unsigned_equality_storage(
    dt: &DataType,
    predicates: &[EarlyPredicate],
) -> Option<(DataType, Vec<EarlyPredicate>)> {
    let storage = match dt {
        DataType::UInt32 => DataType::Int32,
        DataType::UInt64 => DataType::Int64,
        _ => return None,
    };
    let bits = |literal: &ScalarValue| match (literal, dt) {
        (ScalarValue::UInt32(value), DataType::UInt32) => Some(ScalarValue::Int32(*value as i32)),
        (ScalarValue::UInt64(value), DataType::UInt64) => Some(ScalarValue::Int64(*value as i64)),
        _ => None,
    };
    // Bit casts preserve equality, but signed order is different above the sign bit.
    // Narrower physical declarations still require their full width validation.
    let physical = predicates
        .iter()
        .map(|predicate| {
            Some(match predicate {
                EarlyPredicate::Cmp {
                    op: op @ (BinaryOp::Eq | BinaryOp::NotEq),
                    lit,
                } => EarlyPredicate::Cmp {
                    op: *op,
                    lit: bits(lit)?,
                },
                EarlyPredicate::InSet(values) => {
                    EarlyPredicate::InSet(values.iter().map(bits).collect::<Option<Vec<_>>>()?)
                }
                EarlyPredicate::IsNull | EarlyPredicate::IsNotNull => predicate.clone(),
                _ => return None,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    Some((storage, physical))
}

fn non_fixed_dictionary<'a>(
    col_meta: &ColumnChunkMetaData,
    dt: &DataType,
    preds: &[EarlyPredicate],
    compressed: &'a [u8],
    raw: &[u8],
    values: usize,
    keep_values: bool,
) -> exn::Result<(DictionaryValues<'a>, SelectivityVector), IoError> {
    if col_meta.column_type() == PhysicalType::BYTE_ARRAY {
        let mut offsets = Vec::new();
        if let Some(pass) = super::dictionary_bytes::eval_plain_bytes(
            dt,
            preds,
            raw,
            values,
            keep_values.then_some(&mut offsets),
        )? {
            let values = if keep_values {
                let buf = if col_meta.compression() == Compression::UNCOMPRESSED {
                    DictBytes::Chunk(compressed)
                } else {
                    DictBytes::Scratch(raw.len())
                };
                DictionaryValues::Bytes { buf, offsets }
            } else {
                DictionaryValues::Omitted
            };
            return Ok((values, pass));
        }
    }
    let vector = decode_plain_values(raw, values, dt, col_meta)?;
    let pass = eval_early_predicates(preds, &vector, None)?;
    let values = if keep_values {
        DictionaryValues::Vector(Arc::new(vector))
    } else {
        DictionaryValues::Omitted
    };
    Ok((values, pass))
}

#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes parallel predicate and selection buffers to its hot path"
)]
fn filter_column_morsel_from_chunk(
    chunk_slice: ColumnChunkSlice,
    rg_meta: &RowGroupMetaData,
    col_meta: &ColumnChunkMetaData,
    max_def: i16,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    morsel_end: usize,
    active_in: Option<&[u32]>,
    compiled: Option<CompiledPreds>,
    preds: &[EarlyPredicate],
    keep_values: bool,
) -> exn::Result<FilteredColumn, IoError> {
    let nulls = preds.iter().any(|p| matches!(p, EarlyPredicate::IsNull));
    let non_nulls = preds.iter().any(|p| matches!(p, EarlyPredicate::IsNotNull));
    if nulls && !preds.iter().all(|p| matches!(p, EarlyPredicate::IsNull)) {
        return Ok(Some((vec![], None)));
    }
    let validity_only =
        nulls || non_nulls && preds.iter().all(|p| matches!(p, EarlyPredicate::IsNotNull));
    if non_nulls && !validity_only {
        // All remaining comparison and membership predicates reject NULL.
        let rest = preds
            .iter()
            .filter(|p| !matches!(p, EarlyPredicate::IsNotNull))
            .cloned()
            .collect::<Vec<_>>();
        return filter_column_morsel_from_chunk(
            chunk_slice,
            rg_meta,
            col_meta,
            max_def,
            dt,
            morsel_start,
            morsel_rows,
            morsel_end,
            active_in,
            crate::parquet_reader::is_direct_fixed_storage(col_meta.column_descr(), dt)
                .then(|| CompiledPreds::compile(dt, &rest))
                .flatten(),
            &rest,
            keep_values,
        );
    }
    if let DataType::Decimal(p, s) = dt {
        if let Some(storage) = decimal::storage(col_meta) {
            if let Some(physical) = decimal::predicates(preds, dt, &storage) {
                let compiled = CompiledPreds::compile(&storage, &physical);
                let Some((rows, cache)) = filter_column_morsel_from_chunk(
                    chunk_slice,
                    rg_meta,
                    col_meta,
                    max_def,
                    &storage,
                    morsel_start,
                    morsel_rows,
                    morsel_end,
                    active_in,
                    compiled,
                    &physical,
                    keep_values,
                )?
                else {
                    return Ok(None);
                };
                let cache = cache
                    .map(|c| decimal::widen_cached(c, &rows, &storage, *p, *s))
                    .transpose()?;
                return Ok(Some((rows, cache)));
            }
        }
    }
    if let Some((storage, physical)) = unsigned_equality_storage(dt, preds) {
        let Some((rows, cache)) = filter_column_morsel_from_chunk(
            chunk_slice,
            rg_meta,
            col_meta,
            max_def,
            &storage,
            morsel_start,
            morsel_rows,
            morsel_end,
            active_in,
            CompiledPreds::compile(&storage, &physical),
            &physical,
            keep_values,
        )?
        else {
            return Ok(None);
        };
        let cache = cache
            .map(|cached| {
                let vector = cached.narrow_to(&rows, &storage)?;
                Ok::<_, exn::Exn<IoError>>(CachedFilterCol::Values {
                    active_rows: rows.clone(),
                    vec: decode_parquet_integer(vector, dt)?,
                })
            })
            .transpose()?;
        return Ok(Some((rows, cache)));
    }
    let all_dict_only = is_all_dictionary_encoded(col_meta);
    let dict_mode = if validity_only {
        DictMode::Skip
    } else if active_in.is_none() && all_dict_only {
        DictMode::Eager
    } else {
        DictMode::Defer
    };
    let Some(mut cursor) = ChunkPageCursor::new(
        &chunk_slice,
        rg_meta,
        col_meta,
        morsel_start,
        morsel_start..morsel_end,
        active_in,
        dict_mode,
    )?
    else {
        return Ok(None);
    };
    let compression = cursor.compression();
    let mut scratch_guard = ScratchGuard::acquire();
    let scratch = &mut scratch_guard.0;

    let mut dict_state = FilterDictState::None;
    let init_cap = match active_in {
        Some(a) => a.len(),
        None => {
            let est_sel = preds
                .iter()
                .filter_map(|p| match p {
                    EarlyPredicate::Runtime(rf) => Some(rf.estimated_selectivity),
                    _ => None,
                })
                .fold(1.0f64, f64::min);
            if est_sel < 0.99 {
                let est = ((morsel_rows as f64) * est_sel * 1.15).round() as usize;
                est.clamp(morsel_rows.min(4096), morsel_rows)
            } else {
                morsel_rows.min(65_536)
            }
        }
    };
    let mut out_active = Vec::with_capacity(init_cap);
    let mut kept_dict_ids: Vec<u32> = Vec::new();
    let mut typed_sink: Option<TypedSink> = None;
    let mut plain_pieces: Vec<Vector> = Vec::new();

    struct FilterDictCfg<'c> {
        compression: Compression,
        col_meta: &'c ColumnChunkMetaData,
        dt: &'c DataType,
        compiled: Option<&'c CompiledPreds<'c>>,
        preds: &'c [EarlyPredicate],
        keep_values: bool,
    }
    fn materialize_dict<'a>(
        pd: PendingDict<'a>,
        cfg: &FilterDictCfg<'_>,
        scratch: &mut DecoderScratch,
        lazy_active: Option<&[u32]>,
        short_circuit_empty: bool,
    ) -> exn::Result<Option<FilterDictState<'a>>, IoError> {
        let dict_slice = decompress_raw_page(
            cfg.compression,
            pd.compressed,
            pd.uncompressed_size,
            true,
            0,
            &mut scratch.dict_buf,
        )?;
        let nv = pd.num_values;
        if let Some(comp) = cfg.compiled {
            let buf =
                validate_raw_fixed_dict(pd.compressed, dict_slice, nv, cfg.compression, cfg.dt)?;
            let lazy = lazy_active.is_some_and(|act| act.len().saturating_mul(2) < nv);
            let pass_count = if lazy {
                None
            } else {
                let pass_cnt =
                    eval_compiled_on_raw_dict(comp, dict_slice, nv, &mut scratch.dict_pass_words);
                if pass_cnt == 0 && short_circuit_empty {
                    return Ok(None);
                }
                Some(pass_cnt)
            };
            Ok(Some(FilterDictState::RawFixed {
                buf,
                num_values: nv,
                pass_count,
            }))
        } else {
            let (values, d_sel) = non_fixed_dictionary(
                cfg.col_meta,
                cfg.dt,
                cfg.preds,
                pd.compressed,
                dict_slice,
                nv,
                cfg.keep_values,
            )?;
            if d_sel.active_count() == 0 && short_circuit_empty {
                return Ok(None);
            }
            Ok(Some(FilterDictState::Decoded {
                values,
                pass: d_sel,
            }))
        }
    }
    let dict_cfg = FilterDictCfg {
        compression,
        col_meta,
        dt,
        compiled: compiled.as_ref(),
        preds,
        keep_values,
    };
    let ensure_pass_count = |pass_count: &mut Option<usize>,
                             comp: &CompiledPreds,
                             raw_buf: &[u8],
                             dict_nv: usize,
                             dict_pass_words: &mut Vec<u64>|
     -> usize {
        *pass_count.get_or_insert_with(|| {
            eval_compiled_on_raw_dict(comp, raw_buf, dict_nv, dict_pass_words)
        })
    };
    let flush_kept_dict = |kept_dict_ids: &mut Vec<u32>,
                           dict_state: &FilterDictState<'_>,
                           dict_buf: &[u8],
                           plain_pieces: &mut Vec<Vector>|
     -> exn::Result<(), IoError> {
        if kept_dict_ids.is_empty() {
            return Ok(());
        }
        match dict_state {
            FilterDictState::Decoded { values, .. } => {
                plain_pieces.push(values.take(kept_dict_ids, dt, dict_buf)?);
            }
            FilterDictState::RawFixed { buf, .. } => {
                let mut sink = TypedSink::with_capacity(dt, kept_dict_ids.len()).unwrap();
                sink.push_raw_dict_ids(buf.as_slice(dict_buf), kept_dict_ids);
                plain_pieces.push(sink.finish(None, dt));
            }
            FilterDictState::None => {}
        }
        kept_dict_ids.clear();
        Ok(())
    };

    loop {
        let page = match cursor.next_step()? {
            PageStep::Done => break,
            PageStep::Fallback => return Ok(None),
            PageStep::EagerDict(pd) => {
                let Some(state) = materialize_dict(pd, &dict_cfg, scratch, None, true)? else {
                    return Ok(Some((Vec::new(), None)));
                };
                dict_state = state;
                continue;
            }
            PageStep::Data(page) => page,
        };
        let page_row_base = page.page_row_base;
        let ov_start = page.ov_start;
        let ov_end = page.ov_end;
        let local_start = page.local_start;
        let local_end = page.local_end;
        let page_active = page.non_dense_active(morsel_start);

        if matches!(
            page.page_enc,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        ) {
            if let Some(pd) = cursor.take_pending_dict() {
                let Some(state) =
                    materialize_dict(pd, &dict_cfg, scratch, active_in, all_dict_only)?
                else {
                    return Ok(Some((Vec::new(), None)));
                };
                dict_state = state;
            }
        }

        let page_bytes = decompress_raw_page(
            compression,
            page.raw.compressed,
            page.raw.uncompressed_size,
            page.is_comp,
            page.v2_prefix,
            &mut scratch.page_buf,
        )?;
        let Some(parsed) = page.parse(page_bytes, max_def, &mut scratch.def_scratch)? else {
            return Ok(None);
        };

        if validity_only {
            let lo = (ov_start - morsel_start) as u32;
            let hi = (ov_end - morsel_start) as u32;
            let valid = |row: u32| {
                parsed
                    .valid_bm
                    .as_ref()
                    .is_none_or(|bm| bm.is_set(morsel_start + row as usize - page_row_base))
            };
            if let Some(rows) = page_active {
                out_active.extend(rows.iter().copied().filter(|&r| valid(r) != nulls));
            } else if let Some(bm) = &parsed.valid_bm {
                let slice = bm.slice(local_start, local_end - local_start);
                for word in 0..slice.num_words() {
                    let mut bits = slice.get_word(word);
                    if nulls {
                        bits = !bits;
                    }
                    let remaining = (slice.len() - word * 64).min(64);
                    bits &= u64::MAX >> (64 - remaining);
                    while bits != 0 {
                        out_active.push(lo + (word * 64 + bits.trailing_zeros() as usize) as u32);
                        bits &= bits - 1;
                    }
                }
            } else if !nulls {
                out_active.extend(lo..hi);
            }
            continue;
        }
        match parsed.encoding {
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                if parsed.non_null_count == 0 {
                    continue;
                }
                if parsed.values_buf.is_empty() {
                    return Err(exn::Exn::new(IoError::data_corruption(
                        "Empty RLE_DICTIONARY data page",
                    )));
                }
                let bit_width = parsed.values_buf[0];
                let rle_data = &parsed.values_buf[1..];

                match &mut dict_state {
                    FilterDictState::None => return Ok(None),
                    FilterDictState::RawFixed {
                        buf: raw_buf_ref,
                        num_values: dict_nv,
                        pass_count,
                    } => {
                        let raw_buf = raw_buf_ref.as_slice(&scratch.dict_buf);
                        let comp = compiled.as_ref().unwrap();
                        let dict_len = *dict_nv;
                        match &parsed.valid_bm {
                            None => {
                                if let Some(act_slice) = page_active {
                                    if pass_count.is_none() && plain_pieces.is_empty() {
                                        // Lazy sparse path: evaluate predicate ONLY on active rows,
                                        // writing surviving values directly into `typed_sink` (or
                                        // discarding).
                                        if typed_sink.is_none() {
                                            typed_sink = TypedSink::with_capacity_or_discard(
                                                dt,
                                                init_cap,
                                                keep_values,
                                            );
                                        }
                                        let sink = typed_sink.as_mut().unwrap();
                                        filter_rle_raw_dict_lazy_active(
                                            comp,
                                            raw_buf,
                                            rle_data,
                                            bit_width,
                                            parsed.non_null_count,
                                            morsel_start,
                                            page_row_base,
                                            act_slice,
                                            &mut scratch.rle_buf,
                                            &mut out_active,
                                            sink,
                                        )?;
                                    } else {
                                        if ensure_pass_count(
                                            pass_count,
                                            comp,
                                            raw_buf,
                                            dict_len,
                                            &mut scratch.dict_pass_words,
                                        ) == 0
                                        {
                                            continue;
                                        }
                                        filter_rle_active_with(
                                            rle_data,
                                            bit_width,
                                            parsed.non_null_count,
                                            morsel_start,
                                            page_row_base,
                                            act_slice,
                                            dict_len,
                                            &mut scratch.rle_buf,
                                            &mut out_active,
                                            keep_values.then_some(&mut kept_dict_ids),
                                            |dict_id| {
                                                dict_word_is_set(
                                                    &scratch.dict_pass_words,
                                                    dict_len,
                                                    dict_id,
                                                )
                                            },
                                        )?;
                                    }
                                } else {
                                    if ensure_pass_count(
                                        pass_count,
                                        comp,
                                        raw_buf,
                                        dict_len,
                                        &mut scratch.dict_pass_words,
                                    ) == 0
                                    {
                                        continue;
                                    }
                                    let base_m = (ov_start - morsel_start) as u32;
                                    filter_rle_dict_dense(
                                        rle_data,
                                        bit_width,
                                        parsed.non_null_count,
                                        local_start,
                                        local_end,
                                        base_m,
                                        &scratch.dict_pass_words,
                                        dict_len,
                                        &mut out_active,
                                        keep_values.then_some(&mut kept_dict_ids),
                                    )?;
                                }
                            }
                            Some(bm) => {
                                if ensure_pass_count(
                                    pass_count,
                                    comp,
                                    raw_buf,
                                    dict_len,
                                    &mut scratch.dict_pass_words,
                                ) == 0
                                {
                                    continue;
                                }
                                filter_rle_nullable_with(
                                    bm,
                                    rle_data,
                                    bit_width,
                                    parsed.non_null_count,
                                    dict_len,
                                    local_start,
                                    local_end,
                                    ov_start,
                                    morsel_start,
                                    page_active,
                                    &mut scratch.rle_buf,
                                    &mut scratch.val_idx_scratch,
                                    &mut out_active,
                                    keep_values.then_some(&mut kept_dict_ids),
                                    |dict_id| {
                                        dict_word_is_set(
                                            &scratch.dict_pass_words,
                                            dict_len,
                                            dict_id,
                                        )
                                    },
                                )?;
                            }
                        }
                    }
                    FilterDictState::Decoded { pass: d_sel, .. } => {
                        let count = d_sel.active_count();
                        if count == 0 {
                            continue;
                        }
                        let all = count == d_sel.len();
                        let single = if count == 1 {
                            d_sel.as_bitmap().and_then(|b| b.iter_set_bits().next())
                        } else {
                            None
                        };
                        let selected = |id: u32| {
                            all || single.map_or_else(
                                || d_sel.is_selected(id as usize),
                                |value| value == id as usize,
                            )
                        };
                        match &parsed.valid_bm {
                            None => {
                                if let Some(act_slice) = page_active {
                                    filter_rle_active_with(
                                        rle_data,
                                        bit_width,
                                        parsed.non_null_count,
                                        morsel_start,
                                        page_row_base,
                                        act_slice,
                                        d_sel.len(),
                                        &mut scratch.rle_buf,
                                        &mut out_active,
                                        keep_values.then_some(&mut kept_dict_ids),
                                        selected,
                                    )?;
                                } else {
                                    let base_m = (ov_start - morsel_start) as u32;
                                    if let Some(bm) = d_sel.as_bitmap() {
                                        let nw = bm.num_words();
                                        scratch.dict_pass_words.clear();
                                        scratch.dict_pass_words.reserve(nw);
                                        for w in 0..nw {
                                            scratch.dict_pass_words.push(bm.get_word(w));
                                        }
                                        filter_rle_dict_dense(
                                            rle_data,
                                            bit_width,
                                            parsed.non_null_count,
                                            local_start,
                                            local_end,
                                            base_m,
                                            &scratch.dict_pass_words,
                                            d_sel.len(),
                                            &mut out_active,
                                            keep_values.then_some(&mut kept_dict_ids),
                                        )?;
                                    } else {
                                        decode_dict_ids(
                                            rle_data,
                                            bit_width,
                                            parsed.non_null_count,
                                            d_sel.len(),
                                            &mut scratch.rle_buf,
                                        )?;
                                        for (rel, &dict_id) in scratch.rle_buf
                                            [local_start..local_end]
                                            .iter()
                                            .enumerate()
                                        {
                                            if selected(dict_id) {
                                                out_active.push(base_m + rel as u32);
                                                if keep_values {
                                                    kept_dict_ids.push(dict_id);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            Some(bm) => {
                                filter_rle_nullable_with(
                                    bm,
                                    rle_data,
                                    bit_width,
                                    parsed.non_null_count,
                                    d_sel.len(),
                                    local_start,
                                    local_end,
                                    ov_start,
                                    morsel_start,
                                    page_active,
                                    &mut scratch.rle_buf,
                                    &mut scratch.val_idx_scratch,
                                    &mut out_active,
                                    keep_values.then_some(&mut kept_dict_ids),
                                    selected,
                                )?;
                            }
                        }
                    }
                }
                if !kept_dict_ids.is_empty() {
                    if let (Some(sink), FilterDictState::RawFixed { buf, .. }) =
                        (&mut typed_sink, &dict_state)
                    {
                        sink.push_raw_dict_ids(buf.as_slice(&scratch.dict_buf), &kept_dict_ids);
                        kept_dict_ids.clear();
                    } else if !plain_pieces.is_empty() {
                        flush_kept_dict(
                            &mut kept_dict_ids,
                            &dict_state,
                            &scratch.dict_buf,
                            &mut plain_pieces,
                        )?;
                    }
                }
            }
            Encoding::PLAIN | Encoding::RLE
                if parsed.encoding == Encoding::PLAIN || *dt == DataType::Boolean =>
            {
                if parsed.encoding == Encoding::PLAIN
                    && !keep_values
                    && page_active.is_none()
                    && parsed.valid_bm.is_none()
                {
                    if let Some(pass) = super::dictionary_bytes::eval_plain_bytes(
                        dt,
                        preds,
                        parsed.values_buf,
                        parsed.page_rows,
                        None,
                    )? {
                        out_active.extend(
                            pass.iter_selected()
                                .skip_while(|&i| i < local_start)
                                .take_while(|&i| i < local_end)
                                .map(|i| (page_row_base + i - morsel_start) as u32),
                        );
                        continue;
                    }
                }
                if parsed.encoding == Encoding::PLAIN
                    && compiled
                        .as_ref()
                        .is_some_and(|_| parsed.valid_bm.is_none() && plain_pieces.is_empty())
                {
                    let predicate = compiled.as_ref().unwrap();
                    check_plain_fixed_len(parsed.values_buf, parsed.non_null_count, dt)?;

                    if keep_values && !kept_dict_ids.is_empty() {
                        if typed_sink.is_none() {
                            typed_sink =
                                TypedSink::with_capacity(dt, kept_dict_ids.len().max(init_cap));
                        }
                        if let FilterDictState::RawFixed { buf, .. } = &dict_state {
                            typed_sink
                                .as_mut()
                                .unwrap()
                                .push_raw_dict_ids(buf.as_slice(&scratch.dict_buf), &kept_dict_ids);
                        }
                        kept_dict_ids.clear();
                    }

                    if typed_sink.is_none() {
                        typed_sink = TypedSink::with_capacity_or_discard(dt, init_cap, keep_values);
                    }
                    filter_plain_page_in_place(
                        predicate,
                        parsed.values_buf,
                        morsel_start,
                        page_row_base,
                        local_start,
                        local_end,
                        ov_start,
                        page_active,
                        &mut out_active,
                        typed_sink.as_mut().unwrap(),
                    );
                } else {
                    if keep_values {
                        flush_typed_sink(&mut typed_sink, &mut plain_pieces, dt);
                        flush_kept_dict(
                            &mut kept_dict_ids,
                            &dict_state,
                            &scratch.dict_buf,
                            &mut plain_pieces,
                        )?;
                    }

                    let full_page_vec =
                        decode_plain_or_rle_page(&parsed, dt, col_meta, &mut scratch.rle_buf)?;
                    let slice_len = local_end - local_start;
                    let ov_vec = full_page_vec.slice(local_start, slice_len);

                    let init_sel = page_active.map(|rows| {
                        let lo_m = (ov_start - morsel_start) as u32;
                        let mut mb = MutableBitmap::new_all_unset(slice_len);
                        for &m_row in rows {
                            mb.set((m_row - lo_m) as usize);
                        }
                        SelectivityVector::from_bitmap(mb.freeze())
                    });

                    let passed_sel = eval_early_predicates(preds, &ov_vec, init_sel.as_ref())?;
                    if passed_sel.active_count() > 0 {
                        let local_indices = passed_sel.to_indices();
                        let base_m = (ov_start - morsel_start) as u32;
                        for &li in &local_indices {
                            out_active.push(base_m + li);
                        }
                        if keep_values {
                            plain_pieces.push(ov_vec.take(&local_indices));
                        }
                    }
                }
            }
            _ => return Ok(None),
        }
    }

    let expected_end = if cursor.has_indexed_rows() {
        active_in
            .and_then(|rows| rows.last())
            .map_or(morsel_end, |&row| morsel_start + row as usize + 1)
    } else {
        morsel_end
    };
    if cursor.page_row_base() < expected_end {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Parquet column ended before the requested morsel",
        )));
    }
    if !keep_values || out_active.is_empty() {
        return Ok(Some((out_active, None)));
    }

    if validity_only {
        let cache = nulls.then(|| CachedFilterCol::Values {
            active_rows: out_active.clone(),
            vec: Vector::new_null(dt.clone(), out_active.len()),
        });
        return Ok(Some((out_active, cache)));
    }
    let cached = if let Some(sink) = typed_sink {
        Some(CachedFilterCol::Values {
            active_rows: out_active.clone(),
            vec: sink.finish(None, dt),
        })
    } else if plain_pieces.is_empty() {
        match dict_state {
            FilterDictState::RawFixed { buf, .. } => {
                let raw_slice = buf.as_slice(&scratch.dict_buf);
                let elem_sz = fixed_elem_size(dt);
                // If dictionary is compact, copy small dict bytes and defer materialization;
                // if dictionary is large (> surviving payload), materialize only surviving
                // values directly so we never clone a 1 MiB dictionary.
                if raw_slice.len() <= kept_dict_ids.len().saturating_mul(elem_sz) {
                    Some(CachedFilterCol::RawFixedDict {
                        active_rows: out_active.clone(),
                        raw_buf: Bytes::copy_from_slice(raw_slice),
                        dict_ids: kept_dict_ids,
                    })
                } else {
                    let mut sink = TypedSink::with_capacity(dt, kept_dict_ids.len()).unwrap();
                    sink.push_raw_dict_ids(raw_slice, &kept_dict_ids);
                    Some(CachedFilterCol::Values {
                        active_rows: out_active.clone(),
                        vec: sink.finish(None, dt),
                    })
                }
            }
            FilterDictState::Decoded {
                values: DictionaryValues::Vector(dict_vec),
                ..
            } => Some(CachedFilterCol::Dict {
                active_rows: out_active.clone(),
                dict_vec,
                dict_ids: kept_dict_ids,
            }),
            FilterDictState::Decoded { values, .. } => Some(CachedFilterCol::Values {
                active_rows: out_active.clone(),
                vec: values.take(&kept_dict_ids, dt, &scratch.dict_buf)?,
            }),
            FilterDictState::None => None,
        }
    } else {
        Some(CachedFilterCol::Values {
            active_rows: out_active.clone(),
            vec: concat_pieces(plain_pieces, dt)?,
        })
    };

    Ok(Some((out_active, cached)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_and_dense_active_dictionary_stages_preserve_order_and_validate_ids() {
        let mut packed = vec![33]; // 16 bit-packed groups of 8 IDs.
        packed.extend([0b1110_0100; 32]); // 0, 1, 2, 3, repeatedly.
        for stride in [1, 2, 3, 8] {
            let active = (0..128).step_by(stride).collect::<Vec<u32>>();
            let mut rows = vec![11];
            let mut ids = vec![3];
            filter_rle_active_with(
                &packed,
                2,
                128,
                0,
                0,
                &active,
                4,
                &mut Vec::new(),
                &mut rows,
                Some(&mut ids),
                |id| id != 1,
            )
            .unwrap();
            let expected = active
                .iter()
                .copied()
                .filter(|row| row % 4 != 1)
                .collect::<Vec<_>>();
            assert_eq!(rows[1..], expected);
            assert_eq!(
                ids[1..],
                expected.iter().map(|row| row % 4).collect::<Vec<_>>()
            );
        }
        for step in [1, 4] {
            let active = (3..128).step_by(step).collect::<Vec<_>>();
            assert!(filter_rle_active_with(
                &packed,
                2,
                128,
                0,
                0,
                &active,
                3,
                &mut Vec::new(),
                &mut Vec::new(),
                None,
                |_| true
            )
            .is_err());
        }
    }
}
