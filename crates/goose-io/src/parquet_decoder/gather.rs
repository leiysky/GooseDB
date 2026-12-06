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

use super::rle_bitpack::append_dense_dict_ids;
use super::*;

/// Fused dense RLE/Bit-Packing unpack + raw fixed-width dictionary gather (`valid_bm.is_none()`,
/// `active_rows.is_none()`), writing directly into `sink` without touching `rle_buf`.
pub(super) fn gather_rle_raw_dict_dense<T: FixedLe>(
    data: &[u8],
    bit_width: u8,
    total_rows: usize,
    local_start: usize,
    local_end: usize,
    raw_buf: &[u8],
    sink: &mut BufferedSink<T>,
) -> exn::Result<(), IoError> {
    if local_start >= local_end {
        return Ok(());
    }
    let dict_len = raw_buf.len() / T::SIZE;
    if bit_width == 0 {
        let v = T::read_at(raw_buf, check_dict_id(0, dict_len)?);
        for _ in local_start..local_end {
            sink.push(v);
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
                let v = T::read_at(raw_buf, check_dict_id(val_u32, dict_len)?);
                for _ in ov_lo..ov_hi {
                    sink.push(v);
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
                dispatch_bw!(bw, |CBW| {
                    for g in g_start..safe_g_end {
                        let vals = unpack8_const::<CBW>(&run_slice[g * CBW..]);
                        let grp_row = run_row + g * 8;
                        if grp_row >= local_start && grp_row + 8 <= local_end {
                            check_dict_ids_8(&vals, dict_len)?;
                            for &id in &vals {
                                sink.push(T::read_at(raw_buf, id as usize));
                            }
                        } else {
                            for (k, &id) in vals.iter().enumerate() {
                                let r = grp_row + k;
                                if r >= local_start && r < local_end {
                                    sink.push(T::read_at(raw_buf, check_dict_id(id, dict_len)?));
                                }
                            }
                        }
                    }
                });
            }
            if safe_g_end < g_end {
                let tail_start = (run_row + safe_g_end * 8).max(ov_lo);
                for r in tail_start..ov_hi {
                    let id = extract_bitpacked_single(run_slice, r - run_row, bw, mask)?;
                    sink.push(T::read_at(raw_buf, check_dict_id(id, dict_len)?));
                }
            }

            pos = packed_end;
            run_row = run_end;
        }
    }

    Ok(())
}

// ============================================================================
// Definition levels & PLAIN page decoders
// ============================================================================

/// Helper to push a slice of active rows from raw fixed-width PLAIN or raw fixed-width
/// RLE_DICTIONARY directly into a `TypedSink`.
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes the row window and parallel output buffers explicitly"
)]
fn gather_rle_raw_dict_page_typed(
    raw_dict_buf: &[u8],
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    morsel_start: usize,
    page_row_base: usize,
    local_start: usize,
    local_end: usize,
    act_slice: Option<&[u32]>,
    rle_buf: &mut Vec<u32>,
    sink: &mut TypedSink,
) -> exn::Result<(), IoError> {
    #[expect(
        clippy::too_many_arguments,
        reason = "The decoder passes the row window and parallel output buffers explicitly"
    )]
    fn run_gather<T: FixedLe>(
        raw_dict_buf: &[u8],
        rle_data: &[u8],
        bit_width: u8,
        non_null_count: usize,
        morsel_start: usize,
        page_row_base: usize,
        local_start: usize,
        local_end: usize,
        act_slice: Option<&[u32]>,
        rle_buf: &mut Vec<u32>,
        sink: &mut BufferedSink<T>,
    ) -> exn::Result<(), IoError> {
        if let Some(act) = act_slice.filter(|rows| rows.len() != non_null_count) {
            if act.is_empty() {
                return Ok(());
            }
            if act.len().saturating_mul(4) < non_null_count {
                visit_rle_sparse(
                    rle_data,
                    bit_width,
                    non_null_count,
                    morsel_start,
                    page_row_base,
                    act,
                    raw_dict_buf.len() / T::SIZE,
                    |_m_row, dict_id| {
                        sink.push(T::read_at(raw_dict_buf, dict_id as usize));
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
                for &m_row in act {
                    let p_row = (morsel_start + m_row as usize) - page_row_base;
                    sink.push(T::read_at(raw_dict_buf, rle_buf[p_row] as usize));
                }
            }
        } else {
            gather_rle_raw_dict_dense(
                rle_data,
                bit_width,
                non_null_count,
                local_start,
                local_end,
                raw_dict_buf,
                sink,
            )?;
        }
        Ok(())
    }

    macro_rules! dispatch_sink {
        ($s:ident => $body:expr) => {
            match sink {
                TypedSink::I32($s) => $body,
                TypedSink::I64($s) => $body,
                TypedSink::F32($s) => $body,
                TypedSink::F64($s) => $body,
            }
        };
    }
    dispatch_sink!(s => run_gather(
        raw_dict_buf,
        rle_data,
        bit_width,
        non_null_count,
        morsel_start,
        page_row_base,
        local_start,
        local_end,
        act_slice,
        rle_buf,
        s,
    ))
}

fn gather_plain_page_typed(
    values_buf: &[u8],
    morsel_start: usize,
    page_row_base: usize,
    local_start: usize,
    local_end: usize,
    act_slice: Option<&[u32]>,
    sink: &mut TypedSink,
) {
    fn run_plain_gather<T: FixedLe>(
        values_buf: &[u8],
        morsel_start: usize,
        page_row_base: usize,
        local_start: usize,
        local_end: usize,
        act_slice: Option<&[u32]>,
        sink: &mut BufferedSink<T>,
    ) {
        if let Some(act) = act_slice {
            for &m_row in act {
                let p_row = (morsel_start + m_row as usize) - page_row_base;
                sink.push(T::read_at(values_buf, p_row));
            }
        } else {
            let count = local_end - local_start;
            let sz = T::SIZE;
            sink.extend_from_raw_le(&values_buf[local_start * sz..local_end * sz], count);
        }
    }

    macro_rules! dispatch_sink {
        ($s:ident => $body:expr) => {
            match sink {
                TypedSink::I32($s) => $body,
                TypedSink::I64($s) => $body,
                TypedSink::F32($s) => $body,
                TypedSink::F64($s) => $body,
            }
        };
    }
    dispatch_sink!(s => run_plain_gather(
        values_buf,
        morsel_start,
        page_row_base,
        local_start,
        local_end,
        act_slice,
        s,
    ));
}

// ============================================================================
// Native column-chunk filter & payload gather
// ============================================================================

/// Gathers ONLY the surviving `active_rows` (or dense `0..morsel_rows` when `active_rows == None`)
/// from a column chunk using a single pooled `pread` and page skipping.
pub fn gather_payload_column(
    pread: &PreadFile,
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    active_rows: Option<&[u32]>,
) -> exn::Result<Option<Vector>, IoError> {
    gather_payload_column_with_loader(
        rg_meta,
        col_idx,
        dt,
        morsel_start,
        morsel_rows,
        active_rows,
        |start, len| pread.read_column_chunk(start, len),
    )
}

/// Gathers ONLY the surviving `active_rows` (or dense `0..morsel_rows` when `active_rows == None`)
/// from a column chunk provided by `load_chunk` (local `PreadFile`, prefetched `ColumnChunkSlice`,
/// or `ObjectStore`).
pub fn gather_payload_column_with_loader<F>(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    active_rows: Option<&[u32]>,
    load_chunk: F,
) -> exn::Result<Option<Vector>, IoError>
where
    F: FnOnce(u64, usize) -> exn::Result<ColumnChunkSlice, IoError>,
{
    if let Some(act) = active_rows {
        let Some(&last) = act.last() else {
            return Ok(Some(Vector::new_null(dt.clone(), 0)));
        };
        if last as usize >= morsel_rows {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Parquet payload selection exceeds morsel row count",
            )));
        }
    }
    if morsel_rows == 0 {
        return Ok(Some(Vector::new_null(dt.clone(), 0)));
    }

    let col_meta = rg_meta.column(col_idx);
    if !supports_native_col(rg_meta, col_idx, dt) {
        return Ok(None);
    }
    let max_def = col_meta.column_descr().max_def_level();

    let chunk_slice = load_column_chunk_slice(col_meta, load_chunk)?;
    gather_payload_column_from_chunk(
        chunk_slice,
        rg_meta,
        col_meta,
        max_def,
        dt,
        morsel_start,
        morsel_rows,
        active_rows,
    )
}

/// Materialize a contiguous interval using the page validity bitmap directly.
/// Dictionary IDs have already been checked and are packed across valid rows only.
fn dense_nullable_dictionary<T: FixedLe>(
    raw: &[u8],
    ids: &[u32],
    validity: &Bitmap,
    start: usize,
    len: usize,
    dt: &DataType,
) -> Vector {
    let mut cursor = if start == 0 {
        0
    } else {
        validity.slice(0, start).count_ones()
    };
    let valid = validity.slice(start, len);
    let mut values = MutableBuffer::<T>::zeroed(len);
    for (word, out) in values.as_mut_slice().chunks_mut(64).enumerate() {
        let mut mask = valid.get_word(word);
        if mask.count_ones() as usize == out.len() {
            for (dst, &id) in out.iter_mut().zip(&ids[cursor..]) {
                *dst = T::read_at(raw, id as usize);
            }
            cursor += out.len();
        } else {
            while mask != 0 {
                out[mask.trailing_zeros() as usize] = T::read_at(raw, ids[cursor] as usize);
                cursor += 1;
                mask &= mask - 1;
            }
        }
    }
    T::wrap_flat(values.freeze(), Some(valid), dt)
}

fn valid_word_offsets(valid: &Bitmap, offsets: &mut Vec<u32>) {
    offsets.clear();
    let mut count = 0;
    for w in 0..valid.num_words() {
        offsets.push(count);
        count += valid.get_word(w).count_ones();
    }
}

#[inline]
fn physical_value_at(valid: &Bitmap, offsets: &[u32], row: usize) -> Option<u32> {
    let word = valid.get_word(row / 64);
    let bit = 1u64 << (row % 64);
    (word & bit != 0).then(|| offsets[row / 64] + (word & (bit - 1)).count_ones())
}

// Convert sorted logical row positions to the packed non-NULL value stream.
// Only selected dictionary IDs have to be unpacked from a sparse page.
#[expect(
    clippy::too_many_arguments,
    reason = "The kernel borrows independent page slices, row bounds and reusable output buffers"
)]
fn sparse_nullable_ids(
    valid: &Bitmap,
    rows: &[u32],
    morsel_start: usize,
    page_start: usize,
    rle: &[u8],
    width: u8,
    count: usize,
    dict_len: usize,
    offsets: &mut Vec<u32>,
    ids: &mut Vec<u32>,
) -> exn::Result<Bitmap, IoError> {
    valid_word_offsets(valid, offsets);
    let mut wanted = Vec::with_capacity(rows.len());
    let mut validity = MutableBitmap::with_capacity(rows.len());
    for &r in rows {
        let index = physical_value_at(valid, offsets, morsel_start + r as usize - page_start);
        if let Some(i) = index {
            wanted.push(i);
        }
        validity.push(index.is_some());
    }
    ids.clear();
    visit_rle_sparse(rle, width, count, 0, 0, &wanted, dict_len, |_, id| {
        ids.push(id)
    })?;
    if ids.len() != wanted.len() {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Incomplete sparse Parquet dictionary IDs",
        )));
    }
    Ok(validity.freeze())
}

#[expect(
    clippy::too_many_arguments,
    reason = "The gather kernel shares page buffers and selection bounds with the caller"
)]
fn selected_nullable_dictionary<T: FixedLe>(
    raw: &[u8],
    ids: &[u32],
    valid: &Bitmap,
    selected: &[u32],
    morsel_start: usize,
    page_start: usize,
    dt: &DataType,
    prefix: &mut Vec<u32>,
) -> Vector {
    valid_word_offsets(valid, prefix);
    let mut out = MutableBuffer::<T>::zeroed(selected.len());
    let mut words = MutableBuffer::<u64>::with_capacity(selected.len().div_ceil(64));
    let mut all_valid = true;
    for (targets, dest) in selected.chunks(64).zip(out.as_mut_slice().chunks_mut(64)) {
        let mut flags = 0;
        for (i, (&target, slot)) in targets.iter().zip(dest).enumerate() {
            let r = morsel_start + target as usize - page_start;
            if let Some(offset) = physical_value_at(valid, prefix, r) {
                *slot = T::read_at(raw, ids[offset as usize] as usize);
                flags |= 1u64 << i;
            } else {
                all_valid = false;
            }
        }
        words.push(flags);
    }
    let nulls = (!all_valid).then(|| Bitmap::from_raw_words(words.freeze(), selected.len()));
    T::wrap_flat(out.freeze(), nulls, dt)
}

#[expect(
    clippy::too_many_arguments,
    reason = "The chunk decoder accepts borrowed metadata, selections and scratch independently"
)]
fn gather_payload_column_from_chunk(
    chunk_slice: ColumnChunkSlice,
    rg_meta: &RowGroupMetaData,
    col_meta: &ColumnChunkMetaData,
    max_def: i16,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    active_rows: Option<&[u32]>,
) -> exn::Result<Option<Vector>, IoError> {
    if let Some(storage) = parquet_integer_storage(dt) {
        return gather_payload_column_from_chunk(
            chunk_slice,
            rg_meta,
            col_meta,
            max_def,
            &storage,
            morsel_start,
            morsel_rows,
            active_rows,
        )?
        .map(|vector| decode_parquet_integer(vector, dt))
        .transpose();
    }
    let compression = col_meta.compression();
    if !matches!(
        compression,
        Compression::UNCOMPRESSED | Compression::SNAPPY | Compression::ZSTD(_)
    ) {
        return Ok(None);
    }
    let row_group_rows = usize::try_from(rg_meta.num_rows())
        .map_err(|_| IoError::data_corruption("Invalid Parquet row group size"))?;
    let chunk_bytes: &[u8] = chunk_slice.data().as_ref();
    let mut scanner = FastPageScanner::new(chunk_bytes);
    let mut indexed_rows = chunk_slice.indexed_rows().map(<[_]>::iter);

    let morsel_end = morsel_start
        .checked_add(morsel_rows)
        .ok_or_else(|| IoError::data_corruption("Parquet morsel row range overflow"))?;
    let target_start = match active_rows {
        Some(act) => morsel_start + act[0] as usize,
        None => morsel_start,
    };
    let target_end = match active_rows {
        Some(act) => morsel_start + act[act.len() - 1] as usize + 1,
        None => morsel_end,
    };
    let expected_out = active_rows.map_or(morsel_rows, |a| a.len());
    let is_fixed = crate::parquet_reader::is_direct_fixed_storage(col_meta.column_descr(), dt);

    let mut scratch_guard = ScratchGuard::acquire();
    let scratch = &mut scratch_guard.0;

    let mut pending_dict: Option<PendingDict<'_>> = None;
    let mut dict_state = GatherDictState::None;
    let mut typed_sink: Option<TypedSink> = None;
    let mut gathered_dict_ids = MutableBuffer::<u32>::new();
    let mut null_flags: Option<MutableBitmap> = None;
    let mut emitted_so_far = 0usize;
    let mut plain_pieces: Vec<Vector> = Vec::new();
    let mut page_row_base = 0usize;

    loop {
        if page_row_base >= target_end {
            break;
        }
        let raw_page = match scanner.next_page() {
            Ok(Some(p)) => p,
            Ok(None) => break,
            Err(FastPageError::Fallback) => return Ok(None),
            Err(FastPageError::Invalid(e)) => {
                return Err(exn::Exn::new(IoError::data_corruption(e)));
            }
        };

        match raw_page.kind {
            RawPageKind::Index => continue,
            RawPageKind::Dictionary { num_values } => {
                if !matches!(dict_state, GatherDictState::None) || pending_dict.is_some() {
                    return Err(exn::Exn::new(IoError::data_corruption(
                        "Multiple Parquet dictionary pages in one column chunk",
                    )));
                }
                // Defer dictionary decompression until a non-skipped RLE_DICTIONARY page is
                // reached!
                pending_dict = Some(PendingDict {
                    compressed: raw_page.compressed,
                    uncompressed_size: raw_page.uncompressed_size,
                    num_values,
                });
                continue;
            }
            RawPageKind::DataV1 {
                num_values: p_rows, ..
            }
            | RawPageKind::DataV2 {
                num_values: p_rows, ..
            } => {
                if let Some(pages) = &mut indexed_rows {
                    let rows = pages
                        .next()
                        .filter(|rows| rows.len() == p_rows)
                        .ok_or_else(|| {
                            IoError::data_corruption("Parquet OffsetIndex row count mismatch")
                        })?;
                    page_row_base = rows.start;
                }
                let p_end = page_row_base
                    .checked_add(p_rows)
                    .filter(|&end| end <= row_group_rows)
                    .ok_or_else(|| {
                        IoError::data_corruption("Parquet page rows exceed the row group size")
                    })?;
                let mut can_skip = p_end <= target_start;
                if !can_skip {
                    if let Some(act) = active_rows {
                        let lo_m = (target_start.max(page_row_base) - morsel_start) as u32;
                        let hi_m = (target_end.min(p_end) - morsel_start) as u32;
                        let idx_lo = act.partition_point(|&r| r < lo_m);
                        if idx_lo >= act.len() || act[idx_lo] >= hi_m {
                            can_skip = true;
                        }
                    }
                }
                if can_skip {
                    page_row_base = p_end;
                    continue;
                }
            }
        }

        let (is_comp, v2_prefix, page_enc) = match raw_page.kind {
            RawPageKind::DataV1 { encoding, .. } => (true, 0usize, encoding),
            RawPageKind::DataV2 {
                encoding,
                def_levels_byte_len,
                rep_levels_byte_len,
                is_compressed,
                ..
            } => (
                is_compressed,
                def_levels_byte_len + rep_levels_byte_len,
                encoding,
            ),
            _ => unreachable!(),
        };

        if matches!(
            page_enc,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        ) {
            if let Some(pd) = pending_dict.take() {
                let decimal = match dt {
                    DataType::Decimal(p, s) => {
                        decimal::storage(col_meta).map(|storage| (storage, *p, *s))
                    }
                    _ => None,
                };
                let gather_integer = |storage: DataType, p, s| {
                    gather_payload_column_from_chunk(
                        chunk_slice.clone(),
                        rg_meta,
                        col_meta,
                        max_def,
                        &storage,
                        morsel_start,
                        morsel_rows,
                        active_rows,
                    )?
                    .map(|v| decimal::widen(v, p, s))
                    .transpose()
                };
                if let Some((storage, precision, scale)) = &decimal {
                    if pd.num_values > expected_out / 4 {
                        drop(scratch_guard);
                        return gather_integer(storage.clone(), *precision, *scale);
                    }
                }
                let dict_slice = decompress_raw_page(
                    compression,
                    pd.compressed,
                    pd.uncompressed_size,
                    true,
                    0,
                    &mut scratch.dict_buf,
                )?;
                let nv = pd.num_values;
                if is_fixed {
                    let need = nv.checked_mul(fixed_elem_size(dt)).ok_or_else(|| {
                        IoError::data_corruption("Parquet dictionary size overflow")
                    })?;
                    if dict_slice.len() < need {
                        return Err(exn::Exn::new(IoError::data_corruption(format!(
                            "Truncated DictionaryPage buffer: {} < {need}",
                            dict_slice.len()
                        ))));
                    }
                    let buf = if compression == Compression::UNCOMPRESSED {
                        DictBytes::Chunk(&pd.compressed[..need])
                    } else {
                        DictBytes::Scratch(need)
                    };
                    dict_state = GatherDictState::RawFixed(buf);
                } else if let Some((storage, precision, scale)) = decimal {
                    // Widen each distinct coefficient once. If an unused entry exceeds
                    // precision, the physical path still validates just the selected values.
                    if let Ok(values) = decimal::plain(dict_slice, nv, col_meta, precision, scale) {
                        dict_state = GatherDictState::Decoded(
                            DictionaryValues::Vector(Arc::new(values)),
                            nv,
                        );
                    } else {
                        drop(scratch_guard);
                        return gather_integer(storage, precision, scale);
                    }
                } else {
                    let sparse_offsets = if active_rows.is_some()
                        && expected_out.saturating_mul(2) < nv
                        && col_meta.column_type() == PhysicalType::BYTE_ARRAY
                        && matches!(dt, DataType::Utf8 | DataType::Binary)
                    {
                        super::dictionary_bytes::payload_offsets(
                            dict_slice,
                            nv,
                            *dt == DataType::Utf8,
                            expected_out,
                        )?
                    } else {
                        None
                    };
                    let values = if let Some(offsets) = sparse_offsets {
                        let buf = if compression == Compression::UNCOMPRESSED {
                            DictBytes::Chunk(pd.compressed)
                        } else {
                            DictBytes::Scratch(dict_slice.len())
                        };
                        DictionaryValues::Bytes { buf, offsets }
                    } else {
                        DictionaryValues::Vector(Arc::new(decode_plain_values(
                            dict_slice, nv, dt, col_meta,
                        )?))
                    };
                    dict_state = GatherDictState::Decoded(values, nv);
                }
            }
        }

        let page_bytes = decompress_raw_page(
            compression,
            raw_page.compressed,
            raw_page.uncompressed_size,
            is_comp,
            v2_prefix,
            &mut scratch.page_buf,
        )?;
        let Some(parsed) = parse_raw_data_page(
            &raw_page.kind,
            page_bytes,
            max_def,
            &mut scratch.def_scratch,
        )?
        else {
            return Ok(None);
        };
        let page_end = page_row_base + parsed.page_rows;
        if page_end <= target_start {
            page_row_base = page_end;
            continue;
        }
        if page_row_base >= target_end {
            break;
        }

        let ov_start = target_start.max(page_row_base);
        let ov_end = target_end.min(page_end);
        let local_start = ov_start - page_row_base;
        let local_end = ov_end - page_row_base;

        match parsed.encoding {
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                let (bit_width, rle_data) = match parsed.values_buf.split_first() {
                    Some((&width, data)) => (width, data),
                    None if parsed.non_null_count == 0 => (0, &[][..]),
                    None => {
                        return Err(exn::Exn::new(IoError::data_corruption(
                            "Empty RLE_DICTIONARY data page",
                        )))
                    }
                };

                match &dict_state {
                    GatherDictState::None => return Ok(None),
                    GatherDictState::RawFixed(raw_buf_ref) => {
                        let raw_buf = raw_buf_ref.as_slice(&scratch.dict_buf);
                        if parsed.valid_bm.is_none()
                            && plain_pieces.is_empty()
                            && null_flags.is_none()
                        {
                            // Zero-copy raw-dict direct gather into a single `TypedSink`!
                            let act_slice = if let Some(act) = active_rows {
                                let lo_m = (ov_start - morsel_start) as u32;
                                let hi_m = (ov_end - morsel_start) as u32;
                                let s_pos = act.partition_point(|&r| r < lo_m);
                                let e_pos = act.partition_point(|&r| r < hi_m);
                                if s_pos == e_pos {
                                    page_row_base = page_end;
                                    continue;
                                }
                                Some(&act[s_pos..e_pos])
                            } else {
                                None
                            };
                            if typed_sink.is_none() {
                                typed_sink = TypedSink::with_capacity(dt, expected_out);
                            }
                            let sink = typed_sink.as_mut().unwrap();
                            gather_rle_raw_dict_page_typed(
                                raw_buf,
                                rle_data,
                                bit_width,
                                parsed.non_null_count,
                                morsel_start,
                                page_row_base,
                                local_start,
                                local_end,
                                act_slice,
                                &mut scratch.rle_buf,
                                sink,
                            )?;
                            emitted_so_far = sink.len();
                        } else {
                            // Nullable or mixed fallback page with RawFixed dictionary
                            if let Some(sink) = typed_sink.take() {
                                if sink.len() > 0 {
                                    plain_pieces.push(sink.finish(None, dt));
                                }
                            }
                            let selected = active_rows.map(|act| {
                                let lo = act
                                    .partition_point(|&r| (r as usize) < ov_start - morsel_start);
                                let hi =
                                    act.partition_point(|&r| (r as usize) < ov_end - morsel_start);
                                &act[lo..hi]
                            });
                            let sparse_valid = match (&parsed.valid_bm, selected) {
                                (Some(valid), Some(rows))
                                    if rows.len().saturating_mul(8) < parsed.non_null_count =>
                                {
                                    Some(sparse_nullable_ids(
                                        valid,
                                        rows,
                                        morsel_start,
                                        page_row_base,
                                        rle_data,
                                        bit_width,
                                        parsed.non_null_count,
                                        raw_buf.len() / fixed_elem_size(dt),
                                        &mut scratch.val_idx_scratch,
                                        &mut scratch.rle_buf,
                                    )?)
                                }
                                _ => {
                                    decode_dict_ids(
                                        rle_data,
                                        bit_width,
                                        parsed.non_null_count,
                                        raw_buf.len() / fixed_elem_size(dt),
                                        &mut scratch.rle_buf,
                                    )?;
                                    None
                                }
                            };
                            if let Some(valid) = &parsed.valid_bm {
                                let len = selected.map_or(local_end - local_start, |s| s.len());
                                macro_rules! materialize {
                                    ($ty:ty) => {
                                        match (&sparse_valid, selected) {
                                            (Some(v), _) => dense_nullable_dictionary::<$ty>(
                                                raw_buf,
                                                &scratch.rle_buf,
                                                v,
                                                0,
                                                len,
                                                dt,
                                            ),
                                            (_, Some(rows)) => selected_nullable_dictionary::<$ty>(
                                                raw_buf,
                                                &scratch.rle_buf,
                                                valid,
                                                rows,
                                                morsel_start,
                                                page_row_base,
                                                dt,
                                                &mut scratch.val_idx_scratch,
                                            ),
                                            (_, None) => dense_nullable_dictionary::<$ty>(
                                                raw_buf,
                                                &scratch.rle_buf,
                                                valid,
                                                local_start,
                                                len,
                                                dt,
                                            ),
                                        }
                                    };
                                }
                                let piece = match dt {
                                    DataType::Int32 | DataType::Date32 => materialize!(i32),
                                    DataType::Int64 | DataType::TimestampMicros => {
                                        materialize!(i64)
                                    }
                                    DataType::Float32 => materialize!(f32),
                                    DataType::Float64 => materialize!(f64),
                                    _ => unreachable!("raw fixed dictionary type"),
                                };
                                emitted_so_far += len;
                                plain_pieces.push(piece);
                                page_row_base = page_end;
                                continue;
                            }
                            let mut seg_sink = TypedSink::with_capacity(
                                dt,
                                active_rows.map_or(local_end - local_start, |a| a.len()),
                            )
                            .unwrap();
                            if let Some(act) = active_rows {
                                let lo_m = (ov_start - morsel_start) as u32;
                                let hi_m = (ov_end - morsel_start) as u32;
                                let s_pos = act.partition_point(|&r| r < lo_m);
                                let e_pos = act.partition_point(|&r| r < hi_m);
                                for &m_row in &act[s_pos..e_pos] {
                                    let p_row = (morsel_start + m_row as usize) - page_row_base;
                                    seg_sink.push_raw_dict_ids(raw_buf, &[scratch.rle_buf[p_row]]);
                                }
                            } else {
                                seg_sink.push_raw_dict_ids(
                                    raw_buf,
                                    &scratch.rle_buf[local_start..local_end],
                                );
                            }

                            if seg_sink.len() > 0 {
                                emitted_so_far += seg_sink.len();
                                plain_pieces.push(seg_sink.finish(None, dt));
                            }
                        }
                    }
                    GatherDictState::Decoded(_, 0) => {
                        if parsed.non_null_count != 0 {
                            return Err(exn::Exn::new(IoError::data_corruption(
                                "Non-NULL values reference an empty Parquet dictionary",
                            )));
                        }
                        let count = match active_rows {
                            Some(active) => {
                                let lo = (ov_start - morsel_start) as u32;
                                let hi = (ov_end - morsel_start) as u32;
                                active.partition_point(|&r| r < hi)
                                    - active.partition_point(|&r| r < lo)
                            }
                            None => local_end - local_start,
                        };
                        emitted_so_far += count;
                        plain_pieces.push(Vector::new_null(dt.clone(), count));
                    }
                    GatherDictState::Decoded(_, dict_len) => {
                        let selected = active_rows.map(|rows| {
                            let lo =
                                rows.partition_point(|&r| (r as usize) < ov_start - morsel_start);
                            let hi =
                                rows.partition_point(|&r| (r as usize) < ov_end - morsel_start);
                            &rows[lo..hi]
                        });
                        // Selected rows are unique, ordered, and already clipped to this page
                        // window.
                        let selected =
                            selected.filter(|rows| rows.len() != local_end - local_start);
                        let count = selected.map_or(local_end - local_start, <[u32]>::len);
                        if gathered_dict_ids.capacity() == 0 {
                            gathered_dict_ids.reserve(expected_out);
                        }
                        if let Some(mask) = &parsed.valid_bm {
                            decode_dict_ids(
                                rle_data,
                                bit_width,
                                parsed.non_null_count,
                                *dict_len,
                                &mut scratch.rle_buf,
                            )?;
                            let validity = null_flags.get_or_insert_with(|| {
                                MutableBitmap::new_all_set(gathered_dict_ids.len())
                            });
                            let mut append = |offset: Option<u32>| {
                                gathered_dict_ids
                                    .push(offset.map_or(0, |i| scratch.rle_buf[i as usize]));
                                validity.push(offset.is_some());
                            };
                            if let Some(rows) = selected {
                                valid_word_offsets(mask, &mut scratch.val_idx_scratch);
                                for &r in rows {
                                    let row = morsel_start + r as usize - page_row_base;
                                    append(physical_value_at(mask, &scratch.val_idx_scratch, row));
                                }
                            } else {
                                let mut next = mask.slice(0, local_start).count_ones() as u32;
                                for r in local_start..local_end {
                                    let valid = mask.is_set(r);
                                    append(valid.then_some(next));
                                    next += u32::from(valid);
                                }
                            }
                        } else {
                            if let Some(rows) = selected
                                .filter(|s| s.len().saturating_mul(4) < parsed.non_null_count)
                            {
                                visit_rle_sparse(
                                    rle_data,
                                    bit_width,
                                    parsed.non_null_count,
                                    morsel_start,
                                    page_row_base,
                                    rows,
                                    *dict_len,
                                    |_, id| gathered_dict_ids.push(id),
                                )?;
                            } else if let Some(rows) = selected.filter(|s| {
                                s.len() >= parsed.non_null_count - parsed.non_null_count / 4
                            }) {
                                append_dense_dict_ids(
                                    rle_data,
                                    bit_width,
                                    parsed.non_null_count,
                                    *dict_len,
                                    rows,
                                    morsel_start,
                                    page_row_base,
                                    &mut gathered_dict_ids,
                                )?;
                            } else {
                                decode_dict_ids(
                                    rle_data,
                                    bit_width,
                                    parsed.non_null_count,
                                    *dict_len,
                                    &mut scratch.rle_buf,
                                )?;
                                if let Some(rows) = selected {
                                    for &row in rows {
                                        gathered_dict_ids.push(
                                            scratch.rle_buf
                                                [morsel_start + row as usize - page_row_base],
                                        );
                                    }
                                } else {
                                    gathered_dict_ids.extend_from_slice(
                                        &scratch.rle_buf[local_start..local_end],
                                    );
                                }
                            }
                            if let Some(bits) = &mut null_flags {
                                for _ in 0..count {
                                    bits.push(true);
                                }
                            }
                        }
                        emitted_so_far += count;
                    }
                }
            }
            Encoding::PLAIN | Encoding::RLE
                if parsed.encoding == Encoding::PLAIN || *dt == DataType::Boolean =>
            {
                // Fast zero-allocation fixed-width non-null PLAIN gather into a single `TypedSink`!
                if parsed.encoding == Encoding::PLAIN
                    && parsed.valid_bm.is_none()
                    && is_fixed
                    && plain_pieces.is_empty()
                    && null_flags.is_none()
                {
                    let need = parsed
                        .non_null_count
                        .checked_mul(fixed_elem_size(dt))
                        .ok_or_else(|| IoError::data_corruption("Parquet PLAIN size overflow"))?;
                    if parsed.values_buf.len() < need {
                        return Err(exn::Exn::new(IoError::data_corruption(format!(
                            "Truncated PLAIN page buffer: {} < {need}",
                            parsed.values_buf.len()
                        ))));
                    }
                    let act_slice = if let Some(act) = active_rows {
                        let lo_m = (ov_start - morsel_start) as u32;
                        let hi_m = (ov_end - morsel_start) as u32;
                        let s_pos = act.partition_point(|&r| r < lo_m);
                        let e_pos = act.partition_point(|&r| r < hi_m);
                        if s_pos == e_pos {
                            page_row_base = page_end;
                            continue;
                        }
                        Some(&act[s_pos..e_pos])
                    } else {
                        None
                    };
                    if typed_sink.is_none() {
                        typed_sink = TypedSink::with_capacity(dt, expected_out);
                    }
                    let sink = typed_sink.as_mut().unwrap();
                    gather_plain_page_typed(
                        parsed.values_buf,
                        morsel_start,
                        page_row_base,
                        local_start,
                        local_end,
                        act_slice,
                        sink,
                    );
                    emitted_so_far = sink.len();
                } else {
                    if let Some(sink) = typed_sink.take() {
                        if sink.len() > 0 {
                            plain_pieces.push(sink.finish(None, dt));
                        }
                    }
                    if !gathered_dict_ids.is_empty() {
                        if let GatherDictState::Decoded(dv, _) = &dict_state {
                            let taken = dv.take(&gathered_dict_ids, dt, &scratch.dict_buf)?;
                            let nb = null_flags.take().map(|nf| nf.freeze());
                            plain_pieces.push(attach_nulls_if_any(taken, nb));
                        }
                        gathered_dict_ids.resize(0, 0);
                    }

                    let subset = active_rows.map(|rows| {
                        let lo = rows.partition_point(|&r| (r as usize) < ov_start - morsel_start);
                        let hi = rows.partition_point(|&r| (r as usize) < ov_end - morsel_start);
                        (&rows[lo..hi], morsel_start, page_row_base)
                    });

                    if let DataType::Decimal(p, s) = dt {
                        let v = decimal::gather_plain(
                            &parsed,
                            col_meta,
                            *p,
                            *s,
                            local_start..local_end,
                            subset,
                        )?;
                        emitted_so_far += v.len();
                        plain_pieces.push(v);
                        page_row_base = page_end;
                        continue;
                    }
                    if *dt == DataType::Utf8
                        && parsed.encoding == Encoding::PLAIN
                        && compression != Compression::UNCOMPRESSED
                        && is_comp
                        && subset.is_none()
                        && local_start == 0
                        && local_end == parsed.page_rows
                        && raw_page.uncompressed_size > v2_prefix
                    {
                        let offset =
                            parsed.values_buf.as_ptr() as usize - page_bytes.as_ptr() as usize;
                        let values = offset..offset + parsed.values_buf.len();
                        let rows = parsed.page_rows;
                        let nulls = parsed.valid_bm;
                        let text = super::rle_bitpack::dense_text_page(
                            &mut scratch.page_buf,
                            values,
                            rows,
                            nulls,
                        )?;
                        emitted_so_far += text.len();
                        plain_pieces.push(text);
                        page_row_base = page_end;
                        continue;
                    }
                    if let Some((rows, base, page)) = subset.filter(|_| {
                        *dt == DataType::Utf8 && col_meta.column_type() == PhysicalType::BYTE_ARRAY
                    }) {
                        let text = super::rle_bitpack::gather_plain_utf8(
                            parsed.values_buf,
                            parsed.page_rows,
                            parsed.valid_bm.as_ref(),
                            rows.iter().map(|&r| base + r as usize - page),
                        )?;
                        emitted_so_far += text.len();
                        plain_pieces.push(text);
                        page_row_base = page_end;
                        continue;
                    }
                    let dense = if parsed.encoding == Encoding::RLE {
                        decode_rle_bool_values(
                            parsed.values_buf,
                            parsed.non_null_count,
                            &mut scratch.rle_buf,
                        )?
                    } else {
                        decode_plain_values(parsed.values_buf, parsed.non_null_count, dt, col_meta)?
                    };
                    let full_page_vec = match &parsed.valid_bm {
                        None => dense,
                        Some(bm) => expand_plain_with_nulls(&dense, bm, parsed.page_rows, dt)?,
                    };

                    if let Some(act) = active_rows {
                        let lo_m = (ov_start - morsel_start) as u32;
                        let hi_m = (ov_end - morsel_start) as u32;
                        let s_pos = act.partition_point(|&r| r < lo_m);
                        let e_pos = act.partition_point(|&r| r < hi_m);
                        if s_pos < e_pos {
                            let mut rel_idx = Vec::with_capacity(e_pos - s_pos);
                            for &m_row in &act[s_pos..e_pos] {
                                let p_row =
                                    ((morsel_start + m_row as usize) - page_row_base) as u32;
                                rel_idx.push(p_row);
                            }
                            emitted_so_far += rel_idx.len();
                            plain_pieces.push(full_page_vec.take(&rel_idx));
                        }
                    } else {
                        let slice = full_page_vec.slice(local_start, local_end - local_start);
                        emitted_so_far += local_end - local_start;
                        plain_pieces.push(slice);
                    }
                }
            }
            _ => return Ok(None),
        }

        page_row_base = page_end;
    }

    if page_row_base < target_end || emitted_so_far != expected_out {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Parquet column ended before all requested payload rows were read",
        )));
    }
    if let Some(sink) = typed_sink {
        return Ok(Some(sink.finish(None, dt)));
    }

    if !gathered_dict_ids.is_empty() {
        let GatherDictState::Decoded(dv, _) = dict_state else {
            unreachable!("only decoded dictionary pages append IDs");
        };
        let nulls = null_flags.map(|nf| nf.freeze());
        let vector = match dv {
            DictionaryValues::Vector(values) if plain_pieces.is_empty() => {
                take_dictionary(values, gathered_dict_ids.freeze(), nulls)
            }
            _ => attach_nulls_if_any(dv.take(&gathered_dict_ids, dt, &scratch.dict_buf)?, nulls),
        };
        plain_pieces.push(vector);
    }

    if plain_pieces.len() == 1 {
        Ok(Some(plain_pieces.into_iter().next().unwrap()))
    } else {
        let refs: Vec<&Vector> = plain_pieces.iter().collect();
        Ok(Some(
            Vector::concat(dt, &refs).map_err(IoError::from_vector)?,
        ))
    }
}
