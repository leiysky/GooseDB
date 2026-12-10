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

#[inline(always)]
fn read_varint_u64(data: &[u8], pos: &mut usize) -> exn::Result<u64, IoError> {
    if *pos >= data.len() {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Unexpected EOF reading Parquet RLE header",
        )));
    }
    let b0 = data[*pos];
    *pos += 1;
    if (b0 & 0x80) == 0 {
        return Ok(b0 as u64);
    }
    let mut header = (b0 & 0x7F) as u64;
    let mut shift = 7u32;
    loop {
        if *pos >= data.len() {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Unexpected EOF reading Parquet RLE header",
            )));
        }
        let b = data[*pos];
        *pos += 1;
        if shift == 63 && b > 1 {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Overflow reading Parquet RLE header",
            )));
        }
        header |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok(header);
        }
        shift += 7;
        if shift >= 64 {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Overflow reading Parquet RLE header",
            )));
        }
    }
}

fn bitpacked_run_bounds(
    groups: usize,
    bit_width: usize,
    pos: usize,
) -> exn::Result<(usize, usize), IoError> {
    let rows = groups
        .checked_mul(8)
        .ok_or_else(|| IoError::data_corruption("RLE packed row count overflow"))?;
    let end = groups
        .checked_mul(bit_width)
        .and_then(|bytes| pos.checked_add(bytes))
        .ok_or_else(|| IoError::data_corruption("RLE packed byte range overflow"))?;
    Ok((rows, end))
}

#[inline(always)]
const fn extract_128_64<const BW: usize, const I: usize>(lo: u128, hi: u64) -> u32 {
    let mask = ((1u64 << BW) - 1) as u32;
    let bit = I * BW;
    if bit + BW <= 128 {
        ((lo >> bit) as u32) & mask
    } else if bit >= 128 {
        ((hi >> (bit - 128)) as u32) & mask
    } else {
        (((lo >> bit) as u32) | ((hi << (128 - bit)) as u32)) & mask
    }
}

#[inline(always)]
const fn extract_128_128<const BW: usize, const I: usize>(lo: u128, hi: u128) -> u32 {
    let mask = ((1u64 << BW) - 1) as u32;
    let bit = I * BW;
    if bit + BW <= 128 {
        ((lo >> bit) as u32) & mask
    } else if bit >= 128 {
        ((hi >> (bit - 128)) as u32) & mask
    } else {
        (((lo >> bit) as u32) | ((hi << (128 - bit)) as u32)) & mask
    }
}

#[inline(always)]
fn load_word(src: &[u8]) -> u64 {
    let bytes = src.first_chunk::<8>().copied().unwrap_or_else(|| {
        let mut tail = [0; 8];
        tail[..src.len()].copy_from_slice(src);
        tail
    });
    u64::from_le_bytes(bytes)
}

/// Unpacks 8 `BW`-bit values from `src` (which MUST have `src.len() >= BW`).
/// Uses wide register loads (`u64`/`u128`) and compile-time constant shifts.
#[inline(always)]
fn unpack8_const<const BW: usize>(src: &[u8]) -> [u32; 8] {
    let mask = u32::MAX >> (32 - BW);
    if matches!(BW, 8 | 16 | 32) {
        let bytes = src.first_chunk::<BW>().unwrap();
        std::array::from_fn(|i| {
            let mut word = [0; 4];
            word[..BW / 8].copy_from_slice(&bytes[i * (BW / 8)..(i + 1) * (BW / 8)]);
            u32::from_le_bytes(word)
        })
    } else if BW < 8 {
        let word = load_word(src);
        std::array::from_fn(|i| (word >> (i * BW)) as u32 & mask)
    } else if BW < 16 {
        // Four consecutive codes fit one machine word. For an odd width the
        // second four start in the high nibble of the shared middle byte.
        let lo = load_word(src);
        let hi = load_word(&src[BW / 2..]) >> (4 * BW % 8);
        std::array::from_fn(|i| {
            let word = if i < 4 { lo } else { hi };
            (word >> ((i % 4) * BW)) as u32 & mask
        })
    } else if BW <= 24 {
        let lo = u128::from_le_bytes(src[0..16].try_into().unwrap());
        let hi = if src.len() >= 24 {
            u64::from_le_bytes(src[16..24].try_into().unwrap())
        } else {
            let mut tmp = [0u8; 8];
            tmp[..(BW - 16)].copy_from_slice(&src[16..BW]);
            u64::from_le_bytes(tmp)
        };
        [
            extract_128_64::<BW, 0>(lo, hi),
            extract_128_64::<BW, 1>(lo, hi),
            extract_128_64::<BW, 2>(lo, hi),
            extract_128_64::<BW, 3>(lo, hi),
            extract_128_64::<BW, 4>(lo, hi),
            extract_128_64::<BW, 5>(lo, hi),
            extract_128_64::<BW, 6>(lo, hi),
            extract_128_64::<BW, 7>(lo, hi),
        ]
    } else {
        let lo = u128::from_le_bytes(src[0..16].try_into().unwrap());
        let hi = if src.len() >= 32 {
            u128::from_le_bytes(src[16..32].try_into().unwrap())
        } else {
            let mut tmp = [0u8; 16];
            tmp[..(BW - 16)].copy_from_slice(&src[16..BW]);
            u128::from_le_bytes(tmp)
        };
        [
            extract_128_128::<BW, 0>(lo, hi),
            extract_128_128::<BW, 1>(lo, hi),
            extract_128_128::<BW, 2>(lo, hi),
            extract_128_128::<BW, 3>(lo, hi),
            extract_128_128::<BW, 4>(lo, hi),
            extract_128_128::<BW, 5>(lo, hi),
            extract_128_128::<BW, 6>(lo, hi),
            extract_128_128::<BW, 7>(lo, hi),
        ]
    }
}

macro_rules! dispatch_bw {
    ($width:expr, |$bits:ident| $body:expr) => {
        dispatch_bw!($width, $bits, $body;
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
            17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32)
    };
    ($width:expr, $bits:ident, $body:expr; $($n:literal),+) => {
        match $width {
            $($n => { const $bits: usize = $n; $body },)+
            _ => unreachable!(),
        }
    };
}

/// Unpacks 32 `BW`-bit values from `src` (which MUST have `src.len() >= 4 * BW`).
/// Uses single wide register loads for common narrow widths (`1, 2, 4, 6, 8`) to avoid
/// per-8-row `load_word` bounds checks on hot dictionary pages.
#[inline(always)]
fn unpack32_full<const BW: usize>(src: &[u8]) -> [u32; 32] {
    match BW {
        1 => {
            let w = u32::from_le_bytes([src[0], src[1], src[2], src[3]]);
            std::array::from_fn(|i| (w >> i) & 1)
        }
        2 => {
            let w = u64::from_le_bytes([
                src[0], src[1], src[2], src[3], src[4], src[5], src[6], src[7],
            ]);
            std::array::from_fn(|i| ((w >> (i * 2)) as u32) & 3)
        }
        4 => {
            let lo = u64::from_le_bytes([
                src[0], src[1], src[2], src[3], src[4], src[5], src[6], src[7],
            ]);
            let hi = u64::from_le_bytes([
                src[8], src[9], src[10], src[11], src[12], src[13], src[14], src[15],
            ]);
            std::array::from_fn(|i| {
                let w = if i < 16 { lo } else { hi };
                ((w >> ((i & 15) * 4)) as u32) & 0xF
            })
        }
        6 => {
            let w0 = u64::from_le_bytes([
                src[0], src[1], src[2], src[3], src[4], src[5], src[6], src[7],
            ]);
            let w1 = u64::from_le_bytes([
                src[6], src[7], src[8], src[9], src[10], src[11], src[12], src[13],
            ]);
            let w2 = u64::from_le_bytes([
                src[12], src[13], src[14], src[15], src[16], src[17], src[18], src[19],
            ]);
            let w3 =
                u64::from_le_bytes([src[18], src[19], src[20], src[21], src[22], src[23], 0, 0]);
            std::array::from_fn(|i| {
                let w = match i >> 3 {
                    0 => w0,
                    1 => w1,
                    2 => w2,
                    _ => w3,
                };
                ((w >> ((i & 7) * 6)) as u32) & 0x3F
            })
        }
        8 => std::array::from_fn(|i| u32::from(src[i])),
        12 => {
            // 32 × 12-bit = 48 bytes; unpack 2 values per 3 bytes (16 pairs) via u32 loads.
            let mut out = [0u32; 32];
            for g in 0..4 {
                let off = g * 12;
                let lo = u64::from_le_bytes(src[off..off + 8].try_into().unwrap());
                let hi = u32::from_le_bytes(src[off + 8..off + 12].try_into().unwrap());
                let base = g * 8;
                out[base] = (lo as u32) & 0xFFF;
                out[base + 1] = ((lo >> 12) as u32) & 0xFFF;
                out[base + 2] = ((lo >> 24) as u32) & 0xFFF;
                out[base + 3] = ((lo >> 36) as u32) & 0xFFF;
                out[base + 4] = ((lo >> 48) as u32) & 0xFFF;
                out[base + 5] = (((lo >> 60) as u32) | (hi << 4)) & 0xFFF;
                out[base + 6] = (hi >> 8) & 0xFFF;
                out[base + 7] = (hi >> 20) & 0xFFF;
            }
            out
        }
        _ => {
            let mut out = [0u32; 32];
            for i in 0..4 {
                out[i * 8..(i + 1) * 8].copy_from_slice(&unpack8_const::<BW>(&src[i * BW..]));
            }
            out
        }
    }
}

/// Deliver up to 32 codes at a time over `start..end` within a bit-packed run.
/// Tail padding never contributes a value.
fn visit_packed_range<const BW: usize>(
    src: &[u8],
    start: usize,
    end: usize,
    mut emit: impl FnMut(&[u32]) -> exn::Result<(), IoError>,
) -> exn::Result<(), IoError> {
    if start >= end {
        return Ok(());
    }
    let unpack_group = |group: usize| -> [u32; 8] {
        let tail = &src[group * BW..];
        if tail.len() >= BW {
            unpack8_const::<BW>(tail)
        } else {
            let mut padded = [0u8; BW];
            padded[..tail.len()].copy_from_slice(tail);
            unpack8_const::<BW>(&padded)
        }
    };
    let mut g = start / 8;
    let lead = start % 8;
    if lead != 0 {
        let vals = unpack_group(g);
        let stop = (end - g * 8).min(8);
        emit(&vals[lead..stop])?;
        g += 1;
        if g * 8 >= end {
            return Ok(());
        }
    }
    let full_end = end / 8;
    let mut blocks_end = g + (full_end.saturating_sub(g) / 4) * 4;
    if blocks_end > g && blocks_end * BW > src.len() {
        blocks_end = g;
    }
    while g < blocks_end {
        let vals = unpack32_full::<BW>(&src[g * BW..(g + 4) * BW]);
        emit(&vals)?;
        g += 4;
    }
    while g < full_end {
        let vals = unpack_group(g);
        emit(&vals)?;
        g += 1;
    }
    let rem = end % 8;
    if rem != 0 {
        let vals = unpack_group(full_end);
        emit(&vals[..rem])?;
    }
    Ok(())
}

enum HybridRun<'a> {
    Repeated(u32),
    Packed(&'a [u8]),
}

/// Parses the run headers once. Only meaningful bits in the last group are required.
/// Returning `Ok(false)` from `visit` stops decoding early.
fn visit_hybrid_runs(
    data: &[u8],
    bit_width: u8,
    count: usize,
    mut visit: impl FnMut(HybridRun<'_>, usize) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    if count > super::MAX_NATIVE_PAGE_BYTES / size_of::<u32>() {
        exn::bail!(IoError::data_corruption(
            "Parquet RLE output exceeds the decoded size limit"
        ));
    }
    if count == 0 {
        return Ok(());
    }
    if bit_width == 0 {
        let _ = visit(HybridRun::Repeated(0), count)?;
        return Ok(());
    }
    let bw = usize::from(bit_width);
    if bw > 32 {
        exn::bail!(IoError::data_corruption(format!(
            "Invalid RLE bit_width {bit_width}"
        )));
    }
    let byte_width = bw.div_ceil(8);
    let mask = u32::MAX >> (32 - bw);
    let mut pos = 0;
    let mut remaining = count;
    while remaining > 0 {
        let header = read_varint_u64(data, &mut pos)?;
        let length = usize::try_from(header >> 1)
            .map_err(|_| IoError::data_corruption("Parquet RLE length overflow"))?;
        let (run, take) = if header & 1 == 0 {
            let bytes = data.get(pos..pos + byte_width).ok_or_else(|| {
                IoError::data_corruption("Unexpected EOF reading Parquet RLE repeated value")
            })?;
            let mut word = [0; 4];
            word[..byte_width].copy_from_slice(bytes);
            pos += byte_width;
            // Masking a wider value would silently decode a different level or ID.
            let value = u32::from_le_bytes(word);
            if value > mask {
                exn::bail!(IoError::data_corruption(format!(
                    "Parquet RLE value {value} exceeds bit width {bit_width}"
                )));
            }
            (HybridRun::Repeated(value), remaining.min(length))
        } else {
            let (rows, end) = bitpacked_run_bounds(length, bw, pos)?;
            let take = remaining.min(rows);
            let bytes = &data[pos..end.min(data.len())];
            if bytes.len()
                < take
                    .checked_mul(bw)
                    .ok_or_else(|| IoError::data_corruption("Parquet RLE bit count overflow"))?
                    .div_ceil(8)
            {
                exn::bail!(IoError::data_corruption(
                    "Unexpected EOF reading Parquet bit-packed run"
                ));
            }
            pos = end;
            (HybridRun::Packed(bytes), take)
        };
        if take != 0 {
            remaining -= take;
            if !visit(run, take)? {
                break;
            }
        }
    }
    Ok(())
}

pub(super) enum IdBlock<'a> {
    Repeated(u32, usize),
    Values(&'a [u32]),
}

fn visit_ids_range<const CHECK: bool>(
    data: &[u8],
    width: u8,
    local_start: usize,
    local_end: usize,
    dict_len: usize,
    mut emit: impl FnMut(IdBlock<'_>),
) -> exn::Result<(), IoError> {
    let mut run_row = 0usize;
    visit_hybrid_runs(data, width, local_end, |run, len| {
        let run_end = run_row + len;
        let ov_lo = run_row.max(local_start);
        let ov_hi = run_end.min(local_end);
        if ov_lo < ov_hi {
            match run {
                HybridRun::Repeated(id) => {
                    if CHECK {
                        check_dict_id(id, dict_len)?;
                    }
                    emit(IdBlock::Repeated(id, ov_hi - ov_lo));
                }
                HybridRun::Packed(bytes) => {
                    let mut block = |ids: &[u32]| -> exn::Result<(), IoError> {
                        if CHECK {
                            check_dict_id(ids.iter().copied().max().unwrap_or(0), dict_len)?;
                        }
                        emit(IdBlock::Values(ids));
                        Ok(())
                    };
                    dispatch_bw!(width, |BW| {
                        visit_packed_range::<BW>(
                            bytes,
                            ov_lo - run_row,
                            ov_hi - run_row,
                            &mut block,
                        )
                    })?;
                }
            }
        }
        run_row = run_end;
        Ok(true)
    })
}

/// Visits dictionary IDs in `local_start..local_end.min(total_rows)`, validating
/// `id < dict_len` before emitting whenever `bit_width` can encode out-of-range IDs.
pub(super) fn visit_dict_range(
    data: &[u8],
    width: u8,
    total_rows: usize,
    local_start: usize,
    local_end: usize,
    dict_len: usize,
    emit: impl FnMut(IdBlock<'_>),
) -> exn::Result<(), IoError> {
    let end = local_end.min(total_rows);
    if local_start >= end {
        return Ok(());
    }
    // A width that can represent only valid IDs needs no bounds check.
    if width <= 32 && (1_u64 << width) > dict_len as u64 {
        visit_ids_range::<true>(data, width, local_start, end, dict_len, emit)
    } else {
        visit_ids_range::<false>(data, width, local_start, end, dict_len, emit)
    }
}

fn append_ids(out: &mut Vec<u32>, count: usize, block: IdBlock<'_>) {
    if out.is_empty() {
        out.reserve(count);
    }
    match block {
        IdBlock::Repeated(id, len) => out.resize(out.len() + len, id),
        IdBlock::Values(ids) => out.extend_from_slice(ids),
    }
}

/// Decodes Parquet RLE / Bit-Packing Hybrid values into `out` (`count` elements).
pub fn decode_rle_hybrid_u32(
    data: &[u8],
    bit_width: u8,
    count: usize,
    out: &mut Vec<u32>,
) -> exn::Result<(), IoError> {
    out.clear();
    visit_ids_range::<false>(data, bit_width, 0, count, usize::MAX, |block| {
        append_ids(out, count, block)
    })
}

#[inline(always)]
fn slice_max_u32(vals: &[u32]) -> u32 {
    let mut m = 0u32;
    for &v in vals {
        if v > m {
            m = v;
        }
    }
    m
}

#[expect(
    clippy::too_many_arguments,
    reason = "Packed-run dense gather operates directly on morsel selection bounds"
)]
fn append_dense_packed_run<const BW: usize, const CHECK: bool>(
    bytes: &[u8],
    len: usize,
    dict_len: usize,
    at: &mut usize,
    rows: &mut &[u32],
    first_row: usize,
    page_base: usize,
    out: &mut MutableBuffer<u32>,
) -> exn::Result<(), IoError> {
    let physical = |row: u32| first_row + row as usize - page_base;
    let unpack_group = |group: usize| -> [u32; 8] {
        let tail = &bytes[group * BW..];
        if tail.len() >= BW {
            unpack8_const::<BW>(tail)
        } else {
            let mut padded = [0u8; BW];
            padded[..tail.len()].copy_from_slice(tail);
            unpack8_const::<BW>(&padded)
        }
    };

    let full_groups = len / 8;
    let mut blocks_end = (full_groups / 4) * 4;
    if blocks_end * BW > bytes.len() {
        blocks_end = 0;
    }
    let mut g = 0usize;
    let mut run_max = 0u32;
    let mut bw2_has_three = 0u64;

    while g < blocks_end {
        let end = *at + 32;
        let block_bytes = &bytes[g * BW..(g + 4) * BW];
        if rows.len() >= 32 && physical(rows[31]) == end - 1 {
            if CHECK && BW == 2 && dict_len == 3 {
                let w = u64::from_le_bytes(block_bytes.try_into().unwrap());
                bw2_has_three |= w & (w >> 1) & 0x5555_5555_5555_5555;
                let vals: [u32; 32] = std::array::from_fn(|i| ((w >> (i * 2)) as u32) & 3);
                out.extend_from_slice(&vals);
            } else {
                let vals = unpack32_full::<BW>(block_bytes);
                if CHECK {
                    run_max = run_max.max(slice_max_u32(&vals));
                }
                out.extend_from_slice(&vals);
            }
            *rows = &rows[32..];
            *at = end;
        } else {
            // Block contains >= 1 filtered-out row. Still validate all 32 logical codes
            // when CHECK is true, but skip writing unselected 8-row groups.
            if CHECK && BW == 2 && dict_len == 3 {
                let w = u64::from_le_bytes(block_bytes.try_into().unwrap());
                bw2_has_three |= w & (w >> 1) & 0x5555_5555_5555_5555;
            }
            let vals = unpack32_full::<BW>(block_bytes);
            if CHECK && !(BW == 2 && dict_len == 3) {
                run_max = run_max.max(slice_max_u32(&vals));
            }
            let mut chunk_at = *at;
            for chunk in vals.as_chunks::<8>().0 {
                let chunk_end = chunk_at + 8;
                if rows.len() >= 8 && physical(rows[7]) == chunk_end - 1 {
                    out.extend_from_slice(chunk);
                    *rows = &rows[8..];
                } else {
                    while let Some((&row, rest)) = rows.split_first() {
                        let index = physical(row);
                        if index >= chunk_end {
                            break;
                        }
                        out.push(chunk[index - chunk_at]);
                        *rows = rest;
                    }
                }
                chunk_at = chunk_end;
            }
            *at = end;
        }
        g += 4;
    }

    while g < full_groups {
        let vals = unpack_group(g);
        if CHECK {
            run_max = run_max.max(slice_max_u32(&vals));
        }
        let end = *at + 8;
        if rows.len() >= 8 && physical(rows[7]) == end - 1 {
            out.extend_from_slice(&vals);
            *rows = &rows[8..];
        } else {
            while let Some((&row, rest)) = rows.split_first() {
                let index = physical(row);
                if index >= end {
                    break;
                }
                out.push(vals[index - *at]);
                *rows = rest;
            }
        }
        *at = end;
        g += 1;
    }

    let rem = len % 8;
    if rem != 0 {
        let vals = unpack_group(full_groups);
        let slice = &vals[..rem];
        if CHECK {
            run_max = run_max.max(slice_max_u32(slice));
        }
        let end = *at + rem;
        while let Some((&row, rest)) = rows.split_first() {
            let index = physical(row);
            if index >= end {
                break;
            }
            out.push(slice[index - *at]);
            *rows = rest;
        }
        *at = end;
    }

    if CHECK {
        if bw2_has_three != 0 {
            return Err(err_dict_id_oob(3, dict_len));
        }
        if len > 0 {
            check_dict_id(run_max, dict_len)?;
        }
    }
    Ok(())
}

/// Decode high-survival pages directly into the selected result. A fully kept
/// group takes one contiguous append. Only groups containing a hole gather by row.
#[expect(
    clippy::too_many_arguments,
    reason = "Page decoding uses morsel-relative selections and row-group-relative page bounds"
)]
pub(super) fn append_dense_dict_ids(
    data: &[u8],
    bit_width: u8,
    count: usize,
    dict_len: usize,
    mut rows: &[u32],
    first_row: usize,
    page_base: usize,
    out: &mut MutableBuffer<u32>,
) -> exn::Result<(), IoError> {
    out.reserve(rows.len());
    let physical = |row: u32| first_row + row as usize - page_base;
    let needs_check = bit_width <= 32 && (1_u64 << bit_width) > dict_len as u64;
    let mut at = 0usize;
    visit_hybrid_runs(data, bit_width, count, |run, len| {
        match run {
            HybridRun::Repeated(id) => {
                if needs_check {
                    check_dict_id(id, dict_len)?;
                }
                let kept = rows.partition_point(|&row| physical(row) < at + len);
                out.resize(out.len() + kept, id);
                rows = &rows[kept..];
                at += len;
            }
            HybridRun::Packed(bytes) => {
                if needs_check {
                    dispatch_bw!(bit_width, |BW| {
                        append_dense_packed_run::<BW, true>(
                            bytes, len, dict_len, &mut at, &mut rows, first_row, page_base, out,
                        )
                    })?;
                } else {
                    dispatch_bw!(bit_width, |BW| {
                        append_dense_packed_run::<BW, false>(
                            bytes, len, dict_len, &mut at, &mut rows, first_row, page_base, out,
                        )
                    })?;
                }
            }
        }
        Ok(true)
    })?;
    if !rows.is_empty() {
        exn::bail!(IoError::data_corruption(
            "Parquet selection exceeds page row count"
        ));
    }
    Ok(())
}

#[cold]
#[inline(never)]
fn err_dict_id_oob(id: u32, dict_len: usize) -> exn::Exn<IoError> {
    exn::Exn::new(IoError::data_corruption(format!(
        "Parquet dictionary ID {id} exceeds dictionary size {dict_len}"
    )))
}

#[inline(always)]
pub(super) fn check_dict_id(id: u32, dict_len: usize) -> exn::Result<usize, IoError> {
    let index = id as usize;
    if index < dict_len {
        Ok(index)
    } else {
        Err(err_dict_id_oob(id, dict_len))
    }
}

pub(super) fn decode_dict_ids(
    data: &[u8],
    bit_width: u8,
    count: usize,
    dict_len: usize,
    out: &mut Vec<u32>,
) -> exn::Result<(), IoError> {
    out.clear();
    visit_dict_range(data, bit_width, count, 0, count, dict_len, |block| {
        append_ids(out, count, block)
    })
}

/// Visits ONLY the sorted active morsel rows `act_slice` in an RLE / Bit-Packing Hybrid stream
/// (`valid_bm.is_none()`) in `O(|act_slice| + num_runs)` time via direct bit-offset random access
/// inside bit-packed runs.
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes page bounds and output buffers without allocating a context"
)]
pub(super) fn visit_rle_sparse(
    data: &[u8],
    bit_width: u8,
    total_rows: usize,
    morsel_start: usize,
    page_row_base: usize,
    act_slice: &[u32],
    dict_len: usize,
    on_id: impl FnMut(u32, u32),
) -> exn::Result<(), IoError> {
    if act_slice.is_empty() {
        return Ok(());
    }
    if bit_width > 32 {
        exn::bail!(IoError::data_corruption(format!(
            "Invalid RLE bit_width {bit_width}"
        )));
    }
    if (1_u64 << bit_width) > dict_len as u64 {
        visit_rle_sparse_inner::<true>(
            data,
            bit_width,
            total_rows,
            morsel_start,
            page_row_base,
            act_slice,
            dict_len,
            on_id,
        )
    } else {
        visit_rle_sparse_inner::<false>(
            data,
            bit_width,
            total_rows,
            morsel_start,
            page_row_base,
            act_slice,
            dict_len,
            on_id,
        )
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes page bounds and output buffers without allocating a context"
)]
fn visit_rle_sparse_inner<const CHECK: bool>(
    data: &[u8],
    bit_width: u8,
    total_rows: usize,
    morsel_start: usize,
    page_row_base: usize,
    act_slice: &[u32],
    dict_len: usize,
    mut on_id: impl FnMut(u32, u32),
) -> exn::Result<(), IoError> {
    let bw = usize::from(bit_width);
    let mask: u64 = if bw == 32 {
        u32::MAX as u64
    } else {
        (1u64 << bw) - 1
    };
    let mut run_row = 0usize;
    let mut ai = 0usize;
    visit_hybrid_runs(data, bit_width, total_rows, |run, run_len| {
        let run_end = run_row + run_len;
        let first_p = (morsel_start + act_slice[ai] as usize) - page_row_base;
        if first_p >= run_end {
            run_row = run_end;
            return Ok(true);
        }
        match run {
            HybridRun::Repeated(val_u32) => {
                if CHECK {
                    check_dict_id(val_u32, dict_len)?;
                }
                while ai < act_slice.len() {
                    let m_row = act_slice[ai];
                    let p_row = (morsel_start + m_row as usize) - page_row_base;
                    if p_row >= run_end {
                        break;
                    }
                    on_id(m_row, val_u32);
                    ai += 1;
                }
            }
            HybridRun::Packed(run_slice) => {
                let slice_len = run_slice.len();
                let safe_rel_end = if slice_len >= 8 {
                    let max_bit_off = (slice_len - 8).saturating_mul(8).saturating_add(7);
                    (max_bit_off / bw).saturating_add(1)
                } else {
                    0
                };
                let safe_p_end = run_row.saturating_add(safe_rel_end).min(run_end);
                while ai < act_slice.len() {
                    let m_row = act_slice[ai];
                    let p_row = (morsel_start + m_row as usize) - page_row_base;
                    if p_row >= safe_p_end {
                        break;
                    }
                    let bit_off = (p_row - run_row) * bw;
                    let byte_off = bit_off >> 3;
                    let w =
                        u64::from_le_bytes(run_slice[byte_off..byte_off + 8].try_into().unwrap());
                    let val_u32 = ((w >> (bit_off & 7)) & mask) as u32;
                    if CHECK {
                        check_dict_id(val_u32, dict_len)?;
                    }
                    on_id(m_row, val_u32);
                    ai += 1;
                }
                while ai < act_slice.len() {
                    let m_row = act_slice[ai];
                    let p_row = (morsel_start + m_row as usize) - page_row_base;
                    if p_row >= run_end {
                        break;
                    }
                    let val_u32 = extract_bitpacked_single(run_slice, p_row - run_row, bw, mask)?;
                    if CHECK {
                        check_dict_id(val_u32, dict_len)?;
                    }
                    on_id(m_row, val_u32);
                    ai += 1;
                }
            }
        }
        run_row = run_end;
        Ok(ai < act_slice.len())
    })?;
    if ai != act_slice.len() {
        exn::bail!(IoError::data_corruption(
            "Unexpected EOF reading Parquet RLE stream"
        ));
    }
    Ok(())
}

#[inline]
fn extract_bitpacked_single(
    run_slice: &[u8],
    rel: usize,
    bw: usize,
    mask: u64,
) -> exn::Result<u32, IoError> {
    let bit_off = rel
        .checked_mul(bw)
        .ok_or_else(|| IoError::data_corruption("RLE bit offset overflow"))?;
    let bit_end = bit_off
        .checked_add(bw)
        .ok_or_else(|| IoError::data_corruption("RLE bit range overflow"))?;
    if bit_end.div_ceil(8) > run_slice.len() {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Unexpected EOF reading Parquet bit-packed run",
        )));
    }
    let byte_off = bit_off >> 3;
    let bit_shift = bit_off & 7;
    if byte_off + 8 <= run_slice.len() {
        let w = u64::from_le_bytes(run_slice[byte_off..byte_off + 8].try_into().unwrap());
        Ok(((w >> bit_shift) & mask) as u32)
    } else {
        let mut w = 0u64;
        let rem = run_slice.len() - byte_off;
        for k in 0..rem {
            w |= (run_slice[byte_off + k] as u64) << (k * 8);
        }
        Ok(((w >> bit_shift) & mask) as u32)
    }
}

/// Streams 1-bit Parquet RLE / bit-packed runs directly into packed LSB-first `u64` bitmap
/// words while counting set bits in the same pass, avoiding 32× `Vec<u32>` expansion.
struct BitWordWriter {
    words: MutableBuffer<u64>,
    cur: u64,
    /// Number of valid low bits currently buffered in `cur` (`0..64`).
    /// Invariant: all bits at positions `>= bit_off` in `cur` are `0`.
    bit_off: u32,
    ones: usize,
}

impl BitWordWriter {
    #[inline]
    fn new(total_bits: usize) -> Self {
        Self {
            words: MutableBuffer::with_capacity(total_bits.div_ceil(64)),
            cur: 0,
            bit_off: 0,
            ones: 0,
        }
    }

    #[inline]
    fn push_repeated(&mut self, bit: bool, mut len: usize) {
        if len == 0 {
            return;
        }
        if bit {
            self.ones += len;
        }
        let fill = if bit { u64::MAX } else { 0u64 };
        if self.bit_off != 0 {
            let space = (64 - self.bit_off) as usize;
            if len < space {
                if bit {
                    self.cur |= ((1u64 << len) - 1) << self.bit_off;
                }
                self.bit_off += len as u32;
                return;
            }
            if bit {
                self.cur |= u64::MAX << self.bit_off;
            }
            self.words.push(self.cur);
            self.cur = 0;
            self.bit_off = 0;
            len -= space;
        }
        let full = len / 64;
        if full != 0 {
            self.words.resize(self.words.len() + full, fill);
        }
        let rem = len & 63;
        if rem != 0 {
            if bit {
                self.cur = (1u64 << rem) - 1;
            }
            self.bit_off = rem as u32;
        }
    }

    #[inline]
    fn push_packed(&mut self, bytes: &[u8], len: usize) {
        if len == 0 {
            return;
        }
        let full_words = len / 64;
        let rem_bits = len & 63;
        let full_bytes = &bytes[..full_words * 8];
        let (chunks, _) = full_bytes.as_chunks::<8>();
        if self.bit_off == 0 {
            for &chunk in chunks {
                let w = u64::from_le_bytes(chunk);
                self.ones += w.count_ones() as usize;
                self.words.push(w);
            }
            if rem_bits != 0 {
                let w = load_masked_tail_bits(&bytes[full_words * 8..], rem_bits);
                self.ones += w.count_ones() as usize;
                self.cur = w;
                self.bit_off = rem_bits as u32;
            }
            return;
        }
        let shift = self.bit_off;
        let inv = 64 - shift;
        for &chunk in chunks {
            let w = u64::from_le_bytes(chunk);
            self.ones += w.count_ones() as usize;
            self.words.push(self.cur | (w << shift));
            self.cur = w >> inv;
        }
        if rem_bits != 0 {
            let w = load_masked_tail_bits(&bytes[full_words * 8..], rem_bits);
            self.ones += w.count_ones() as usize;
            self.cur |= w << shift;
            let total = self.bit_off + rem_bits as u32;
            if total >= 64 {
                self.words.push(self.cur);
                self.cur = w >> inv;
                self.bit_off = total - 64;
            } else {
                self.bit_off = total;
            }
        }
    }

    #[inline]
    fn finish(mut self, count: usize) -> (usize, Bitmap) {
        if self.bit_off != 0 {
            self.words.push(self.cur);
        }
        debug_assert_eq!(self.words.len(), count.div_ceil(64));
        (
            self.ones,
            Bitmap::from_raw_words(self.words.freeze(), count),
        )
    }
}

#[inline]
fn load_masked_tail_bits(src: &[u8], rem_bits: usize) -> u64 {
    debug_assert!((1..64).contains(&rem_bits));
    let rem_bytes = rem_bits.div_ceil(8);
    let mut tail = [0u8; 8];
    tail[..rem_bytes].copy_from_slice(&src[..rem_bytes]);
    let mask = (1u64 << rem_bits) - 1;
    u64::from_le_bytes(tail) & mask
}

fn decode_rle_bitpack_1_bitmap(data: &[u8], count: usize) -> exn::Result<(usize, Bitmap), IoError> {
    if count > super::MAX_NATIVE_PAGE_BYTES / size_of::<u32>() {
        exn::bail!(IoError::data_corruption(
            "Parquet RLE output exceeds the decoded size limit"
        ));
    }
    if count == 0 {
        return Ok((0, Bitmap::new_all_unset(0)));
    }
    let mut writer = BitWordWriter::new(count);
    visit_hybrid_runs(data, 1, count, |run, len| {
        match run {
            HybridRun::Repeated(v) => writer.push_repeated(v != 0, len),
            HybridRun::Packed(bytes) => writer.push_packed(bytes, len),
        }
        Ok(true)
    })?;
    Ok(writer.finish(count))
}

/// Fast Parquet 1-bit definition level decoder (`max_def == 1`).
pub(super) fn decode_def_levels_1(
    data: &[u8],
    count: usize,
    _scratch: &mut Vec<u32>,
) -> exn::Result<(usize, Option<Bitmap>), IoError> {
    if count == 0 {
        return Ok((0, None));
    }
    if count > super::MAX_NATIVE_PAGE_BYTES / size_of::<u32>() {
        exn::bail!(IoError::data_corruption(
            "Parquet RLE output exceeds the decoded size limit"
        ));
    }
    // Fast single RLE run check: avoids bitmap allocation on all-valid pages and avoids
    // run-header iteration on all-null pages.
    if !data.is_empty() {
        let mut pos = 0usize;
        if let Ok(header) = read_varint_u64(data, &mut pos) {
            if (header & 1) == 0 && (header >> 1) >= count as u64 && pos < data.len() {
                if data[pos] == 1 {
                    return Ok((count, None));
                }
                if data[pos] == 0 {
                    return Ok((0, Some(Bitmap::new_all_unset(count))));
                }
            }
        }
    }

    let (non_null, bitmap) = decode_rle_bitpack_1_bitmap(data, count)?;
    if non_null == count {
        return Ok((count, None));
    }
    Ok((non_null, Some(bitmap)))
}

pub(super) fn decode_rle_bool_values(
    buf: &[u8],
    count: usize,
    _scratch: &mut Vec<u32>,
) -> exn::Result<Vector, IoError> {
    if count == 0 {
        return Ok(Vector::Flat(FlatVector::Boolean {
            values: Bitmap::new_all_unset(0),
            nulls: None,
            len: 0,
        }));
    }
    if buf.len() < 4 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated RLE Boolean length prefix",
        )));
    }
    let byte_len = u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
    let rle_end = 4usize
        .checked_add(byte_len)
        .ok_or_else(|| IoError::data_corruption("RLE Boolean payload length overflow"))?;
    let rle_data = buf
        .get(4..rle_end)
        .ok_or_else(|| IoError::data_corruption("Truncated RLE Boolean payload"))?;
    let (_, values) = decode_rle_bitpack_1_bitmap(rle_data, count)?;
    Ok(Vector::Flat(FlatVector::Boolean {
        values,
        nulls: None,
        len: count,
    }))
}

pub(super) fn decode_plain_values(
    buf: &[u8],
    count: usize,
    dt: &DataType,
    col_meta: &ColumnChunkMetaData,
) -> exn::Result<Vector, IoError> {
    if let Some(encoding) = crate::parquet_reader::scalar_encoding(col_meta.column_descr())? {
        let width = encoding.width();
        let len = count
            .checked_mul(width)
            .ok_or_else(|| IoError::data_corruption("Converted Parquet PLAIN size overflow"))?;
        let bytes = buf
            .get(..len)
            .ok_or_else(|| IoError::data_corruption("Truncated converted Parquet PLAIN page"))?;
        if matches!(encoding, crate::parquet_reader::ScalarEncoding::Uuid) {
            let mut strings = StringViewBuilder::with_capacity(count);
            for value in bytes.chunks_exact(width) {
                let uuid = crate::parquet_reader::uuid_text(value)?;
                let text = std::str::from_utf8(&uuid).expect("hex is ASCII");
                strings
                    .try_append_str(text)
                    .map_err(crate::error::from_vector)?;
            }
            return Ok(Vector::Flat(strings.finish()));
        }
        let values = bytes
            .chunks_exact(width)
            .map(|v| encoding.decode(v))
            .collect::<exn::Result<Vec<_>, IoError>>()?;
        return Vector::from_scalars(dt, &values).map_err(crate::error::from_vector);
    }
    if let Some(storage) = parquet_integer_storage(dt) {
        return decode_parquet_integer(decode_plain_values(buf, count, &storage, col_meta)?, dt);
    }
    match dt {
        DataType::Boolean => {
            let need = count.div_ceil(8);
            if buf.len() < need {
                return Err(exn::Exn::new(IoError::data_corruption(format!(
                    "Truncated PLAIN Boolean buffer: {} < {need}",
                    buf.len()
                ))));
            }
            let num_words = count.div_ceil(64);
            let mut words = MutableBuffer::<u64>::with_capacity(num_words);
            let mut off = 0usize;
            for _ in 0..num_words {
                let mut w = 0u64;
                let take = (need - off).min(8);
                for b in 0..take {
                    w |= u64::from(buf[off + b]) << (b * 8);
                }
                words.push(w);
                off += take;
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: Bitmap::from_raw_words(words.freeze(), count),
                nulls: None,
                len: count,
            }))
        }
        DataType::Decimal(p, s) => decimal::plain(buf, count, col_meta, *p, *s),
        DataType::Int32 | DataType::Date32 => decode_plain_fixed::<i32>(buf, count, dt, "Int32"),
        DataType::Int64 | DataType::TimestampMicros => {
            decode_plain_fixed::<i64>(buf, count, dt, "Int64")
        }
        DataType::Float32 => decode_plain_fixed::<f32>(buf, count, dt, "Float32"),
        DataType::Float64 => decode_plain_fixed::<f64>(buf, count, dt, "Float64"),
        DataType::Binary => {
            let mut out = BinaryViewBuilder::with_capacity(count.min(buf.len()));
            if col_meta.column_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY {
                let width = usize::try_from(col_meta.column_descr().type_length())
                    .ok()
                    .filter(|n| *n != 0)
                    .ok_or_else(|| IoError::data_corruption("Invalid fixed-length binary size"))?;
                let size = width
                    .checked_mul(count)
                    .ok_or_else(|| IoError::data_corruption("Fixed-length binary size overflow"))?;
                let data = buf.get(..size).ok_or_else(|| {
                    IoError::data_corruption("Truncated fixed-length binary page")
                })?;
                for value in data.chunks_exact(width) {
                    out.try_append(value).map_err(crate::error::from_vector)?;
                }
            } else {
                let mut pos = 0;
                for _ in 0..count {
                    let (start, end) = next_plain_byte_array_range(
                        buf,
                        &mut pos,
                        "Truncated binary length",
                        "Truncated binary payload",
                    )?;
                    out.try_append(&buf[start..end])
                        .map_err(crate::error::from_vector)?;
                }
            }
            Ok(Vector::Flat(out.finish()))
        }
        DataType::Utf8 => gather_plain_utf8(buf, count, None, 0..count),
        other => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Unsupported PLAIN type {other:?}"
        )))),
    }
}

/// PLAIN text lengths and UTF-8 must be valid even for rejected rows, but only
/// requested rows need StringViews and backing bytes. Targets are page-local.
pub(super) fn gather_plain_utf8(
    buf: &[u8],
    rows: usize,
    valid: Option<&Bitmap>,
    targets: impl ExactSizeIterator<Item = usize>,
) -> exn::Result<Vector, IoError> {
    let mut out = StringViewBuilder::with_capacity(targets.len());
    visit_plain_utf8(buf, rows, valid, targets, |value| {
        if let Some((_, text)) = value {
            out.try_append_str(text)
                .map_err(crate::error::from_vector)?;
        } else {
            out.append_null();
        }
        Ok(())
    })?;
    Ok(Vector::Flat(out.finish()))
}

#[inline(always)]
pub(super) fn next_plain_byte_array_range(
    buf: &[u8],
    pos: &mut usize,
    len_err: &'static str,
    payload_err: &'static str,
) -> exn::Result<(usize, usize), IoError> {
    let len = buf
        .get(*pos..)
        .and_then(|s| s.first_chunk::<4>())
        .ok_or_else(|| IoError::data_corruption(len_err))?;
    let start = *pos + 4;
    let end = start
        .checked_add(u32::from_le_bytes(*len) as usize)
        .filter(|&e| e <= buf.len())
        .ok_or_else(|| IoError::data_corruption(payload_err))?;
    *pos = end;
    Ok((start, end))
}

#[inline(always)]
pub(super) fn checked_plain_utf8<'a>(
    page: Option<&'a str>,
    bytes: &'a [u8],
    start: usize,
    end: usize,
    err_prefix: &'static str,
) -> exn::Result<&'a str, IoError> {
    if let Some(s) = page.and_then(|p| p.get(start..end)) {
        return Ok(s);
    }
    std::str::from_utf8(&bytes[start..end])
        .map_err(|e| exn::Exn::new(IoError::data_corruption(format!("{err_prefix}: {e}"))))
}

/// Validate every encoded value, including those omitted by the selection.
fn visit_plain_utf8(
    buf: &[u8],
    rows: usize,
    valid: Option<&Bitmap>,
    targets: impl ExactSizeIterator<Item = usize>,
    mut emit: impl FnMut(Option<(usize, &str)>) -> exn::Result<(), IoError>,
) -> exn::Result<(), IoError> {
    if valid.map_or(rows, Bitmap::count_ones) > buf.len() / 4 {
        exn::bail!(IoError::data_corruption(
            "Truncated PLAIN BYTE_ARRAY lengths"
        ));
    }
    let mut targets = targets.peekable();
    // Short ASCII lengths are valid UTF-8 too. One pass validates a whole page
    // in this common case; check each value boundary before borrowing its str.
    let text = std::str::from_utf8(buf).ok();
    let mut pos = 0usize;
    for row in 0..rows {
        let keep = targets.next_if_eq(&row).is_some();
        if valid.is_some_and(|mask| !mask.is_set(row)) {
            if keep {
                emit(None)?;
            }
            continue;
        }
        let (start, end) = next_plain_byte_array_range(
            buf,
            &mut pos,
            "Truncated PLAIN BYTE_ARRAY len",
            "Truncated PLAIN BYTE_ARRAY payload",
        )?;
        let s = checked_plain_utf8(text, buf, start, end, "Invalid UTF-8 in parquet PLAIN page")?;
        if keep {
            emit(Some((start, s)))?;
        }
    }
    Ok(())
}

/// Build offsets into an owned decompression buffer. Only compressed dense pages
/// whose strings occupy most of the buffer are retained in this representation.
pub(super) fn plain_text_views(
    buf: &[u8],
    rows: usize,
    valid: Option<&Bitmap>,
    page_offset: usize,
) -> exn::Result<(MutableBuffer<goose_vector::StringView>, usize), IoError> {
    use goose_vector::StringView;
    let mut live_bytes = 0;
    let mut views = MutableBuffer::with_capacity(rows);
    visit_plain_utf8(buf, rows, valid, 0..rows, |value| {
        let view = match value {
            Some((_, text)) if text.len() <= StringView::INLINE_MAX => {
                StringView::new_inline(text.as_bytes())
            }
            Some((pos, text)) => {
                live_bytes += text.len();
                let offset = u32::try_from(page_offset + pos).map_err(|_| {
                    IoError::data_corruption("Parquet string offset exceeds 32 bits")
                })?;
                StringView::try_new_out_of_line(text.as_bytes(), 0, offset)
                    .map_err(crate::error::from_vector)?
            }
            None => StringView::default(),
        };
        views.push(view);
        Ok(())
    })?;
    Ok((views, live_bytes))
}

/// Keep the decompression allocation only when at least half of its capacity
/// backs out-of-line views. Otherwise compact only the already-validated
/// out-of-line payloads into an exact-sized buffer without re-parsing UTF-8.
pub(super) fn dense_text_page(
    page: &mut Vec<u8>,
    values: std::ops::Range<usize>,
    rows: usize,
    nulls: Option<Bitmap>,
) -> exn::Result<Vector, IoError> {
    use goose_vector::StringView;
    let payload = &page[values.clone()];
    let (mut views, live_bytes) = plain_text_views(payload, rows, nulls.as_ref(), values.start)?;
    let buffers = if live_bytes == 0 {
        Vec::new()
    } else if live_bytes < page.capacity().div_ceil(2) {
        let mut compact = Vec::with_capacity(live_bytes);
        for view in views.as_mut_slice() {
            if !view.is_inline() {
                let (_, offset) = view.out_of_line_loc();
                let start = offset as usize;
                let end = start + view.len as usize;
                let bytes = &page[start..end];
                let new_off = u32::try_from(compact.len()).map_err(|_| {
                    IoError::data_corruption("Parquet string offset exceeds 32 bits")
                })?;
                compact.extend_from_slice(bytes);
                *view = StringView::new_out_of_line(bytes, 0, new_off);
            }
        }
        vec![compact.into()]
    } else {
        let mut backing = std::mem::take(page);
        backing.truncate(values.end);
        vec![backing.into()]
    };
    Ok(Vector::Flat(FlatVector::Utf8 {
        views: views.freeze(),
        buffers: Arc::new(buffers),
        nulls,
    }))
}

fn decode_plain_fixed<T: FixedLe>(
    buf: &[u8],
    count: usize,
    dt: &DataType,
    label: &str,
) -> exn::Result<Vector, IoError> {
    let need = count
        .checked_mul(T::SIZE)
        .ok_or_else(|| IoError::data_corruption("Parquet PLAIN size overflow"))?;
    if buf.len() < need {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Truncated PLAIN {label} buffer: {} < {need}",
            buf.len()
        ))));
    }
    let mut sink = BufferedSink::<T>::with_capacity(count);
    sink.extend_from_raw_le(buf, count);
    Ok(sink.finish(None, dt))
}

pub(super) struct ParsedDataPage<'a> {
    pub(super) page_rows: usize,
    pub(super) non_null_count: usize,
    pub(super) valid_bm: Option<Bitmap>,
    pub(super) encoding: Encoding,
    pub(super) values_buf: &'a [u8],
}

#[inline]
fn scatter_valid<T: Copy + Default + Send + Sync + 'static>(
    dense: &[T],
    valid_bm: &Bitmap,
    page_rows: usize,
) -> exn::Result<AlignedBuffer<T>, IoError> {
    let mut out = MutableBuffer::with_capacity(page_rows);
    let mut values = dense.iter();
    for row in 0..page_rows {
        out.push(if valid_bm.is_set(row) {
            *values
                .next()
                .ok_or_else(|| IoError::data_corruption("Missing Parquet non-NULL value"))?
        } else {
            T::default()
        });
    }
    Ok(out.freeze())
}

pub(super) fn expand_plain_with_nulls(
    dense_non_null: &Vector,
    valid_bm: &Bitmap,
    page_rows: usize,
    dt: &DataType,
) -> exn::Result<Vector, IoError> {
    if dense_non_null.data_type() != *dt {
        exn::bail!(IoError::data_corruption(
            "Parquet PLAIN vector type disagrees with column type"
        ));
    }
    macro_rules! scatter_flat {
        ($values:expr, $kind:ident) => {
            Ok(Vector::Flat(FlatVector::$kind {
                values: scatter_valid($values.as_slice(), valid_bm, page_rows)?,
                nulls: Some(valid_bm.clone()),
            }))
        };
    }

    match dense_non_null {
        Vector::Flat(FlatVector::Decimal128 {
            values,
            precision,
            scale,
            ..
        }) => Ok(Vector::Flat(FlatVector::Decimal128 {
            values: scatter_valid(values.as_slice(), valid_bm, page_rows)?,
            precision: *precision,
            scale: *scale,
            nulls: Some(valid_bm.clone()),
        })),
        Vector::Flat(FlatVector::Int8 { values, .. }) => scatter_flat!(values, Int8),
        Vector::Flat(FlatVector::Int16 { values, .. }) => scatter_flat!(values, Int16),
        Vector::Flat(FlatVector::UInt8 { values, .. }) => scatter_flat!(values, UInt8),
        Vector::Flat(FlatVector::UInt16 { values, .. }) => scatter_flat!(values, UInt16),
        Vector::Flat(FlatVector::UInt32 { values, .. }) => scatter_flat!(values, UInt32),
        Vector::Flat(FlatVector::UInt64 { values, .. }) => scatter_flat!(values, UInt64),
        Vector::Flat(FlatVector::Int32 { values, .. }) => scatter_flat!(values, Int32),
        Vector::Flat(FlatVector::Date32 { values, .. }) => scatter_flat!(values, Date32),
        Vector::Flat(FlatVector::Int64 { values, .. }) => scatter_flat!(values, Int64),
        Vector::Flat(FlatVector::TimestampMicros { values, .. }) => {
            scatter_flat!(values, TimestampMicros)
        }
        Vector::Flat(FlatVector::Float32 { values, .. }) => scatter_flat!(values, Float32),
        Vector::Flat(FlatVector::Float64 { values, .. }) => scatter_flat!(values, Float64),
        Vector::Flat(FlatVector::Boolean { values, len, .. }) => {
            let mut out = MutableBitmap::with_capacity(page_rows);
            let mut v_idx = 0usize;
            for r in 0..page_rows {
                if valid_bm.is_set(r) {
                    if v_idx >= *len {
                        exn::bail!(IoError::data_corruption("Missing Parquet non-NULL value"));
                    }
                    out.push(values.is_set(v_idx));
                    v_idx += 1;
                } else {
                    out.push(false);
                }
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: out.freeze(),
                nulls: Some(valid_bm.clone()),
                len: page_rows,
            }))
        }
        Vector::Flat(FlatVector::Binary { views, buffers, .. }) => {
            Ok(Vector::Flat(FlatVector::Binary {
                views: scatter_valid(views.as_slice(), valid_bm, page_rows)?,
                buffers: Arc::clone(buffers),
                nulls: Some(valid_bm.clone()),
            }))
        }
        Vector::Flat(FlatVector::Utf8 { views, buffers, .. }) => {
            Ok(Vector::Flat(FlatVector::Utf8 {
                views: scatter_valid(views.as_slice(), valid_bm, page_rows)?,
                buffers: Arc::clone(buffers),
                nulls: Some(valid_bm.clone()),
            }))
        }
        _ => unreachable!(),
    }
}

pub(super) fn attach_nulls_if_any(vec: Vector, nulls: Option<Bitmap>) -> Vector {
    match (vec, nulls) {
        (Vector::Flat(flat), Some(nb)) => Vector::Flat(flat.with_validity(Some(nb))),
        (vec, _) => vec,
    }
}

// ============================================================================
// In-place PLAIN & Lazy-Dict typed filtering helpers
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    fn encode_varint(mut v: u64, dst: &mut Vec<u8>) {
        loop {
            let mut b = (v & 0x7F) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            dst.push(b);
            if v == 0 {
                break;
            }
        }
    }

    fn encode_bitpacked_run(vals: &[u32], bw: u8, dst: &mut Vec<u8>) {
        let num_groups = vals.len().div_ceil(8);
        encode_varint(((num_groups as u64) << 1) | 1, dst);
        let bw_u = bw as usize;
        let total_bytes = (num_groups * 8 * bw_u) / 8;
        let start = dst.len();
        dst.resize(start + total_bytes, 0);
        for (i, &val) in vals.iter().enumerate() {
            let mut v = val as u64;
            let bit_off = i * bw_u;
            for b in 0..bw_u {
                if (v & 1) != 0 {
                    let pos = bit_off + b;
                    dst[start + (pos >> 3)] |= 1u8 << (pos & 7);
                }
                v >>= 1;
            }
        }
    }

    fn encode_rle_run(val: u32, run_len: usize, bw: u8, dst: &mut Vec<u8>) {
        encode_varint((run_len as u64) << 1, dst);
        let byte_width = (bw as usize).div_ceil(8);
        for i in 0..byte_width {
            dst.push(((val >> (8 * i)) & 0xFF) as u8);
        }
    }

    #[test]
    fn selected_plain_utf8_preserves_nulls_and_validates_discarded_values() {
        let buf = b"\x01\x00\x00\x00a\x03\x00\x00\x00xyz\x02\x00\x00\x00\xc3\xa9";
        let mut valid = MutableBitmap::with_capacity(4);
        for v in [true, false, true, true] {
            valid.push(v);
        }
        let valid = valid.freeze();
        let out = gather_plain_utf8(buf, 4, Some(&valid), [1, 3].into_iter()).unwrap();
        assert!(out.is_null(0));
        assert_eq!(out.get_scalar(1), ScalarValue::Utf8("é".into()));
        let mut malformed = buf.to_vec();
        malformed[4] = 0xff;
        assert!(gather_plain_utf8(&malformed, 4, Some(&valid), [3].into_iter()).is_err());
    }
    #[test]
    fn dense_text_keeps_only_live_out_of_line_storage() {
        let long = "long UTF-8 text for one selected view 🪲";
        for text in ["short", long] {
            let mut page = Vec::with_capacity(8192);
            page.resize(31, 0); // Encoded definition levels.
            let start = page.len();
            page.extend_from_slice(&(text.len() as u32).to_le_bytes());
            page.extend_from_slice(text.as_bytes());
            page.extend_from_slice(&1u32.to_le_bytes());
            page.push(b'z');
            page.resize(4096, 0); // Unused bytes in the declared value area and spare capacity.
            let mut valid = MutableBitmap::with_capacity(3);
            for v in [true, false, true] {
                valid.push(v);
            }
            let end = page.len();
            let pointer = page.as_ptr();
            let out = dense_text_page(&mut page, start..end, 3, Some(valid.freeze())).unwrap();
            assert_eq!(page.as_ptr(), pointer);
            assert_eq!(out.get_scalar(0), ScalarValue::Utf8(text.into()));
            assert!(out.is_null(1));
            assert_eq!(out.get_scalar(2), ScalarValue::Utf8("z".into()));
            let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = out else {
                unreachable!()
            };
            if text == "short" {
                assert!(buffers.is_empty());
            } else {
                assert_eq!(buffers.len(), 1);
                assert_eq!(buffers[0].as_slice(), text.as_bytes());
            }
        }

        let mut page = vec![0; 4 + long.len()];
        page[..4].copy_from_slice(&(long.len() as u32).to_le_bytes());
        page[4..].copy_from_slice(long.as_bytes());
        let pointer = page.as_ptr();
        let end = page.len();
        let out = dense_text_page(&mut page, 0..end, 1, None).unwrap();
        let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = out else {
            unreachable!()
        };
        assert_eq!(buffers[0].as_ptr(), pointer);
        assert_eq!(page.capacity(), 0);
    }

    #[test]
    fn materialized_hybrid_decoder_checks_widths_and_incomplete_groups() {
        let mut decoded = Vec::new();
        decode_rle_hybrid_u32(&[], 0, 8, &mut decoded).unwrap();
        assert_eq!(decoded, [0; 8]);
        assert!(decode_rle_hybrid_u32(&[], 33, 8, &mut decoded).is_err());
        for width in 1..=32 {
            let mut packed = Vec::new();
            let mask = u32::MAX >> (32 - width);
            let expected: [u32; 79] =
                std::array::from_fn(|i| (i as u32).wrapping_mul(0x9e37_79b9) & mask);
            encode_bitpacked_run(&expected, width, &mut packed);
            decode_rle_hybrid_u32(&packed, width, expected.len(), &mut decoded).unwrap();
            assert_eq!(decoded, expected);
            // Padding in the last group is optional.
            let required = 1 + (expected.len() * usize::from(width)).div_ceil(8);
            decode_rle_hybrid_u32(&packed[..required], width, expected.len(), &mut decoded)
                .unwrap();
            assert_eq!(decoded, expected);
            for size in 0..required {
                assert!(decode_rle_hybrid_u32(
                    &packed[..size],
                    width,
                    expected.len(),
                    &mut decoded
                )
                .is_err());
            }
        }
    }

    #[test]
    fn repeated_runs_reject_values_wider_than_the_bit_width() {
        let mut decoded = Vec::new();
        // Whole-byte widths have no spare bits to carry an oversized value.
        for width in (1..32u8).filter(|w| w % 8 != 0) {
            let mask = u32::MAX >> (32 - width);
            let mut run = Vec::new();
            encode_rle_run(mask, 5, width, &mut run);
            decode_rle_hybrid_u32(&run, width, 5, &mut decoded).unwrap();
            assert_eq!(decoded, [mask; 5]);
            run.clear();
            encode_rle_run(mask + 1, 5, width, &mut run);
            assert!(decode_rle_hybrid_u32(&run, width, 5, &mut decoded).is_err());
        }
        // A definition level of 2 is neither NULL nor valid at max level 1.
        assert!(decode_def_levels_1(&[0x0A, 0x02], 5, &mut decoded).is_err());
        assert!(decode_dict_ids(&[0x0A, 0x09], 3, 5, 8, &mut decoded).is_err());
    }

    #[test]
    fn hybrid_sparse_dense_and_materialized_decoders_agree() {
        for width in 0..=32u8 {
            let mask = (1u64 << width).saturating_sub(1) as u32;
            let expected: Vec<u32> = std::iter::repeat_n(1 & mask, 11)
                .chain((0..19).map(|i| (i % 8) & mask))
                .collect();
            let mut data = Vec::new();
            if width != 0 {
                encode_rle_run(1, 11, width, &mut data);
                let start = data.len();
                encode_bitpacked_run(&expected[11..], width, &mut data);
                // Keep only the meaningful bits in the final group.
                data.truncate(start + 1 + (19 * width as usize).div_ceil(8));
            }

            let mut decoded = Vec::new();
            decode_dict_ids(&data, width, 30, 8, &mut decoded).unwrap();
            assert_eq!(decoded, expected, "width {width}");

            // The page starts after the morsel. Keep both runs and holes near
            // group boundaries. Preserve previously gathered pages in the output.
            let dense: Vec<u32> = (3..33).filter(|r| ![5, 14, 21].contains(r)).collect();
            let mut gathered = MutableBuffer::filled(123, 1);
            append_dense_dict_ids(&data, width, 30, 8, &dense, 17, 20, &mut gathered).unwrap();
            assert_eq!(gathered[0], 123);
            assert_eq!(
                &gathered[1..],
                dense
                    .iter()
                    .map(|&r| expected[(r - 3) as usize])
                    .collect::<Vec<_>>()
            );

            let active = [0, 5, 8, 9, 17, 22, 27];
            let mut sparse = Vec::new();
            visit_rle_sparse(&data, width, 30, 2, 0, &active, 8, |row, id| {
                sparse.push((row, id));
            })
            .unwrap();
            assert_eq!(sparse, active.map(|r| (r, expected[r as usize + 2])));

            let mut rows = Vec::new();
            let mut ids = Vec::new();
            filter_rle_dict_dense(
                &data,
                width,
                30,
                3,
                30,
                0,
                &[0b1010_1011],
                8,
                &mut rows,
                Some(&mut ids),
            )
            .unwrap();
            let dense: Vec<_> = expected[3..]
                .iter()
                .copied()
                .enumerate()
                .filter(|&(_, id)| (0b1010_1011 & (1 << id)) != 0)
                .map(|(row, id)| (row as u32, id))
                .collect();
            assert_eq!(rows.into_iter().zip(ids).collect::<Vec<_>>(), dense);

            let dictionary: Vec<u8> = (10..18i32).flat_map(i32::to_le_bytes).collect();
            let mut sink = BufferedSink::<i32>::with_capacity(27);
            gather_rle_raw_dict_dense(&data, width, 30, 3, 30, &dictionary, &mut sink).unwrap();
            let values = sink.finish(None, &DataType::Int32);
            assert_eq!(values.len(), 27);
            for (row, &id) in expected[3..].iter().enumerate() {
                assert_eq!(values.get_scalar(row), ScalarValue::Int32(10 + id as i32));
            }
        }
    }

    #[test]
    fn compiled_runtime_filters_match_materialized_extreme_ranges() {
        const LIMIT: i64 = crate::runtime_filter::EXACT_BITSET_MAX_SPAN as i64;
        for (min, max) in [
            (i64::MIN, i64::MIN + LIMIT),
            (i64::MAX - LIMIT - 1, i64::MAX),
            (i32::MIN as i64, i32::MIN as i64 + LIMIT),
            (i32::MAX as i64 - LIMIT - 1, i32::MAX as i64),
        ] {
            let dt = if i32::try_from(min).is_ok() {
                DataType::Int32
            } else {
                DataType::Int64
            };
            let keys = [min, min + 63, min + 64, max];
            // 1. Sparse keys across LIMIT span must fall back to Bloom (density guard)
            let sparse_rf = if dt == DataType::Int32 {
                RuntimeFilter::from_i32_keys("k", &keys.map(|v| v as i32))
            } else {
                RuntimeFilter::from_i64_keys("k", &keys)
            };
            assert!(!sparse_rf.is_exact());

            // 2. Also test explicit exact bitset at extreme min/max boundaries when span == LIMIT
            let mut rfs = vec![sparse_rf];
            if max - min == LIMIT {
                let num_bits = (LIMIT as usize) + 1;
                let mut bs = vec![0u64; num_bits.div_ceil(64)];
                for &k in &keys {
                    let off = (k as i128 - min as i128) as usize;
                    bs[off >> 6] |= 1u64 << (off & 63);
                }
                let exact_rf = if dt == DataType::Int32 {
                    RuntimeFilter::from_exact_i32_bitset("k", min as i32, max as i32, bs, 0.01)
                } else {
                    RuntimeFilter::from_exact_i64_bitset("k", min, max, bs, 0.01)
                };
                assert!(exact_rf.is_exact());
                rfs.push(exact_rf);
            }

            let inputs = [min, min + 1, min + 63, min + 64, max, max.saturating_add(1)];
            let mut bytes = Vec::new();
            let scalars: Vec<_> = inputs
                .iter()
                .map(|&v| match dt {
                    DataType::Int32 => {
                        let v = i32::try_from(v).unwrap_or(i32::MIN);
                        bytes.extend_from_slice(&v.to_le_bytes());
                        ScalarValue::Int32(v)
                    }
                    _ => {
                        bytes.extend_from_slice(&v.to_le_bytes());
                        ScalarValue::Int64(v)
                    }
                })
                .collect();
            let materialized = Vector::from_scalars(&dt, &scalars).unwrap();
            for rf in rfs {
                let expected = rf.eval_on_vector(&materialized, None).to_indices();
                for key_row in [0, 2, 3, 4] {
                    assert!(expected.contains(&key_row));
                }
                let predicates = [EarlyPredicate::Runtime(rf)];
                let compiled = CompiledPreds::compile(&dt, &predicates).unwrap();
                let mut words = Vec::new();
                eval_compiled_on_raw_dict(&compiled, &bytes, inputs.len(), &mut words);
                let actual: Vec<_> = (0..inputs.len() as u32)
                    .filter(|&id| dict_word_is_set(&words, inputs.len(), id))
                    .collect();
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn compiled_sparse_integer_set_preserves_gaps_and_extreme_bounds() {
        use goose_vector::runtime_filter::CompressedBitsetPlan;

        for (min, dt) in [
            (i64::MIN, DataType::Int64),
            (i32::MAX as i64 - 500_000, DataType::Int32),
        ] {
            let offsets = [0u64, 1, 63, 64, 127, 128, 4095, 4096, 4097, 131071, 499999];
            let plan = CompressedBitsetPlan::new(499999, 1400, 1400, 65536).unwrap();
            let upper = plan.max_bytes();
            let set = plan.build(offsets.into_iter()).unwrap();
            assert_eq!(set.cardinality(), offsets.len());
            assert!(set.allocated_bytes() <= upper);
            let integer32 = dt == DataType::Int32;
            let rf = if integer32 {
                RuntimeFilter::from_exact_i32_bitset(
                    "k",
                    min as i32,
                    (min + 499999) as i32,
                    set,
                    0.1,
                )
            } else {
                RuntimeFilter::from_exact_i64_bitset("k", min, min + 499999, set, 0.1)
            };
            let predicates = [EarlyPredicate::Runtime(rf)];
            let compiled = CompiledPreds::compile(&dt, &predicates).unwrap();
            let mut bytes = Vec::new();
            let probes = [
                0u64, 2, 63, 64, 65, 127, 128, 129, 4094, 4095, 4096, 4097, 4100, 262144, 499998,
                499999, 500000,
            ];
            for offset in probes {
                let v = min + offset as i64;
                if integer32 {
                    bytes.extend_from_slice(&(v as i32).to_le_bytes());
                } else {
                    bytes.extend_from_slice(&v.to_le_bytes());
                }
            }
            let mut words = Vec::new();
            eval_compiled_on_raw_dict(&compiled, &bytes, probes.len(), &mut words);
            for (i, probe) in probes.iter().enumerate() {
                assert_eq!(
                    dict_word_is_set(&words, probes.len(), i as u32),
                    offsets.contains(probe)
                );
            }
        }
    }

    #[test]
    fn compiled_membership_keeps_values_outside_a_partial_bitmap() {
        let rf = RuntimeFilter::from_exact_i64_bitset("k", -4, 124, vec![1u64], 0.1);
        assert!(!rf.is_exact());
        let preds = [EarlyPredicate::Runtime(rf)];
        let values = [-5i32, -4, -3, 59, 60, 124, 125];
        for dt in [DataType::Int32, DataType::Int64] {
            let compiled = CompiledPreds::compile(&dt, &preds).unwrap();
            let mut bytes = Vec::new();
            for v in values {
                if dt == DataType::Int32 {
                    bytes.extend_from_slice(&v.to_le_bytes());
                } else {
                    bytes.extend_from_slice(&i64::from(v).to_le_bytes());
                }
            }
            let mut words = Vec::new();
            eval_compiled_on_raw_dict(&compiled, &bytes, values.len(), &mut words);
            let matches = (0..values.len())
                .filter(|&i| dict_word_is_set(&words, values.len(), i as u32))
                .map(|i| values[i])
                .collect::<Vec<_>>();
            assert_eq!(matches, [-4, 60, 124]);
        }
    }

    #[test]
    fn hybrid_dictionary_decoders_return_errors_for_invalid_runs_and_ids() {
        let mut invalid_id = Vec::new();
        encode_bitpacked_run(&[0, 0, 1], 1, &mut invalid_id);

        // A filter may hide the corrupt row, but the high-survival path
        // validates all logical codes. Padding beyond those rows is ignored.
        let mut gathered = MutableBuffer::new();
        assert!(append_dense_dict_ids(&invalid_id, 1, 3, 1, &[0, 1], 0, 0, &mut gathered).is_err());
        append_dense_dict_ids(&invalid_id, 1, 2, 1, &[0, 1], 0, 0, &mut gathered).unwrap();

        let mut oversized_run = Vec::new();
        encode_varint(u64::MAX, &mut oversized_run);

        let mut invalid_header = [0x80; 10];
        invalid_header[9] = 0x02;
        for data in [&invalid_id[..], &oversized_run, &invalid_header, &[3], &[]] {
            let mut output = Vec::new();
            assert!(decode_dict_ids(data, 1, 3, 1, &mut output).is_err());
            assert!(visit_rle_sparse(data, 1, 3, 0, 0, &[2], 1, |_, _| {}).is_err());
            let mut rows = Vec::new();
            assert!(filter_rle_dict_dense(data, 1, 3, 0, 3, 0, &[1], 1, &mut rows, None).is_err());
            let mut sink = BufferedSink::<i32>::with_capacity(3);
            assert!(gather_rle_raw_dict_dense(data, 1, 3, 0, 3, &[0; 4], &mut sink).is_err());
        }

        // A width-zero stream represents repeated ID zero, which still has to exist.
        assert!(decode_dict_ids(&[], 0, 3, 0, &mut Vec::new()).is_err());

        // Invalid bit widths (> 32, including >= 64) must return errors rather than overflow
        // shifts.
        for bad_width in [33u8, 64, 255] {
            assert!(decode_rle_hybrid_u32(&[], bad_width, 4, &mut Vec::new()).is_err());
            assert!(decode_dict_ids(&[], bad_width, 4, 8, &mut Vec::new()).is_err());
            assert!(visit_rle_sparse(&[], bad_width, 4, 0, 0, &[0], 8, |_, _| {}).is_err());
            assert!(filter_rle_dict_dense(
                &[],
                bad_width,
                4,
                0,
                4,
                0,
                &[1],
                8,
                &mut Vec::new(),
                None
            )
            .is_err());
            let mut sink = BufferedSink::<i32>::with_capacity(4);
            assert!(
                gather_rle_raw_dict_dense(&[], bad_width, 4, 0, 4, &[0; 32], &mut sink).is_err()
            );
        }
    }

    #[test]
    fn visit_dict_range_slices_all_group_boundaries_and_checks_bounds() {
        // 13 repeated codes + 95 bit-packed codes (spans leading partial, 32-code
        // unrolled blocks, remaining full 8-code group, and trailing partial group).
        let bw = 3u8;
        let expected: Vec<u32> = std::iter::repeat_n(2u32, 13)
            .chain((0..95u32).map(|i| (i * 5 + 1) % 8))
            .collect();
        let mut data = Vec::new();
        encode_rle_run(2, 13, bw, &mut data);
        let bp_start = data.len();
        encode_bitpacked_run(&expected[13..], bw, &mut data);
        data.truncate(bp_start + 1 + (95 * usize::from(bw)).div_ceil(8));

        let total = expected.len();
        let dict_bytes: Vec<u8> = (100..108i32).flat_map(i32::to_le_bytes).collect();
        // Exercise: empty, single-group interior, cross-run, unrolled 32-code blocks + tails.
        let slices = [
            (0, 0),
            (15, 19),
            (13, 13 + 32),
            (14, 13 + 95),
            (5, 13 + 77),
            (13 + 88, total),
            (0, total),
        ];
        for (lo, hi) in slices {
            let mut got = Vec::new();
            visit_dict_range(&data, bw, total, lo, hi, 8, |block| match block {
                IdBlock::Repeated(id, len) => got.resize(got.len() + len, id),
                IdBlock::Values(ids) => got.extend_from_slice(ids),
            })
            .unwrap();
            assert_eq!(got, expected[lo..hi], "slice {lo}..{hi}");

            // Check filter (both with and without kept IDs) and raw gather agree on every slice.
            let pass_word = 0b0101_0110u64;
            let mut rows_only = Vec::new();
            filter_rle_dict_dense(
                &data,
                bw,
                total,
                lo,
                hi,
                10,
                &[pass_word],
                8,
                &mut rows_only,
                None,
            )
            .unwrap();
            let mut rows_with_ids = Vec::new();
            let mut kept_ids = Vec::new();
            filter_rle_dict_dense(
                &data,
                bw,
                total,
                lo,
                hi,
                10,
                &[pass_word],
                8,
                &mut rows_with_ids,
                Some(&mut kept_ids),
            )
            .unwrap();
            let want_pairs: Vec<(u32, u32)> = expected[lo..hi]
                .iter()
                .copied()
                .enumerate()
                .filter(|&(_, id)| ((pass_word >> id) & 1) != 0)
                .map(|(k, id)| (10 + k as u32, id))
                .collect();
            assert_eq!(
                rows_only,
                want_pairs.iter().map(|&(r, _)| r).collect::<Vec<_>>()
            );
            assert_eq!(
                rows_with_ids.into_iter().zip(kept_ids).collect::<Vec<_>>(),
                want_pairs
            );

            let mut sink = BufferedSink::<i32>::with_capacity(hi - lo);
            gather_rle_raw_dict_dense(&data, bw, total, lo, hi, &dict_bytes, &mut sink).unwrap();
            let vec = sink.finish(None, &DataType::Int32);
            assert_eq!(vec.len(), hi - lo);
            for (k, &id) in expected[lo..hi].iter().enumerate() {
                assert_eq!(vec.get_scalar(k), ScalarValue::Int32(100 + id as i32));
            }
        }

        // dict_len = 7 < (1 << 3): ID 7 must be rejected when inside the visited slice,
        // and accepted when outside the visited slice.
        let first_seven = expected.iter().position(|&id| id == 7).unwrap();
        assert!(
            visit_dict_range(&data, bw, total, first_seven, first_seven + 1, 7, |_| {}).is_err()
        );
        assert!(visit_dict_range(&data, bw, total, 0, first_seven, 7, |_| {}).is_ok());
    }

    fn plain_v1_page(value: i32, crc: Option<u32>) -> Vec<u8> {
        let mut page = vec![0x15, 0, 0x15, 8, 0x15, 8];
        if let Some(crc) = crc {
            page.push(0x15);
            let crc = crc as i32;
            encode_varint(((crc as u32) << 1 ^ (crc >> 31) as u32) as u64, &mut page);
            page.push(0x1c);
        } else {
            page.push(0x2c);
        }
        page.extend_from_slice(&[0x15, 2, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0]);
        page.extend_from_slice(&value.to_le_bytes());
        page
    }

    #[test]
    fn fast_page_scanner_checks_header_and_preserves_checksum_fallback() {
        use parquet::column::page::PageReader;
        use parquet::file::serialized_reader::SerializedPageReader;
        use parquet::schema::parser::parse_message_type;
        use parquet::schema::types::SchemaDescriptor;

        let plain = plain_v1_page(42, None);
        let mut scanner = FastPageScanner::new(&plain);
        let page = scanner.next_page().unwrap().unwrap();
        assert!(matches!(
            page.kind,
            RawPageKind::DataV1 { num_values: 1, .. }
        ));
        assert_eq!(page.compressed, &42i32.to_le_bytes());
        assert!(scanner.next_page().unwrap().is_none());
        let mut scanner = FastPageScanner::new(&plain[..plain.len() - 1]);
        assert!(matches!(
            scanner.next_page(),
            Err(FastPageError::Invalid(_))
        ));

        let descriptor = SchemaDescriptor::new(Arc::new(
            parse_message_type("message r { REQUIRED INT32 datum; }").unwrap(),
        ));
        for (value, valid) in [(42, true), (43, false)] {
            // CRC32 of the ordinary four-byte little-endian integer 42.
            let bytes = plain_v1_page(value, Some(0xeecb_9046));
            assert!(matches!(
                FastPageScanner::new(&bytes).next_page(),
                Err(FastPageError::Fallback)
            ));
            let meta = ColumnChunkMetaData::builder(descriptor.column(0))
                .set_num_values(1)
                .set_total_compressed_size(bytes.len() as i64)
                .build()
                .unwrap();
            let mut reader =
                SerializedPageReader::new(Arc::new(bytes::Bytes::from(bytes)), &meta, 1, None)
                    .unwrap();
            assert_eq!(reader.get_next_page().is_ok(), valid);
        }
    }

    #[test]
    fn compact_values_check_widths_and_boolean_map_lengths() {
        let mut i32_bytes = Vec::new();
        encode_varint(u64::from(u32::MAX) + 1, &mut i32_bytes);
        assert!(matches!(
            read_thrift_i32(&i32_bytes, &mut 0),
            Err(FastPageError::Invalid(_))
        ));
        let mut id_bytes = vec![5];
        encode_varint(u64::from(u16::MAX) + 1, &mut id_bytes);
        assert!(matches!(
            read_thrift_field_header(&id_bytes, &mut 0, 0),
            Err(FastPageError::Invalid(_))
        ));

        let bool_map = [2, 0x11, 1, 2, 2, 1];
        let mut pos = 0;
        skip_thrift_value(&bool_map, &mut pos, 11, 0).unwrap();
        assert_eq!(pos, bool_map.len());
        assert!(skip_thrift_value(&bool_map[..5], &mut 0, 11, 0).is_err());
    }

    #[test]
    fn snappy_checks_declared_size_before_growing_scratch() {
        assert!(read_snappy_len(&[0x80, 0x80, 0x80, 0x80, 0x10]).is_err());
        assert!(read_snappy_len(&[0xff, 0xff, 0xff, 0xff, 0x0f]).is_ok());
        let mut scratch = Vec::new();
        let page = [0x80, 0x80, 0x04]; // 65,536 declared bytes with no tokens.
        assert!(
            decompress_raw_page(Compression::SNAPPY, &page, 65_536, true, 0, &mut scratch).is_err()
        );
        assert_eq!(scratch.capacity(), 0);
        assert!(
            decompress_raw_page(Compression::SNAPPY, &[0, 0], 0, true, 0, &mut scratch).is_err()
        );
        assert!(decompress_raw_page(Compression::SNAPPY, &[0], 0, true, 0, &mut scratch).is_ok());
    }

    #[test]
    fn snappy_decompressor_handles_literals_rle_overlaps_and_errors() {
        // Hand-craft a raw Snappy stream exercising:
        // 1. short literal (<= 16B)
        // 2. medium literal (17..=60B)
        // 3. copy-1 with offset=1 (RLE fill)
        // 4. copy-1 with overlapping offset=3 < len=11
        // 5. copy-1 with offset=8, len=11 (overlapping 8-byte fast path)
        // 6. copy-2 with offset >= 16, len=25 (multi-16B fast path)
        // 7. copy-4 with offset >= 16, len=4
        // 8. long literal (> 60B, 1-byte extra length)
        let mut expected = Vec::new();
        let mut stream = Vec::new();

        // Reserve space for length varint later; encode tokens into `tokens`
        let mut tokens = Vec::new();

        // 1. short literal: 5 bytes "ABCDE"
        let lit1 = b"ABCDE";
        tokens.push(((lit1.len() - 1) as u8) << 2);
        tokens.extend_from_slice(lit1);
        expected.extend_from_slice(lit1);

        // 2. medium literal: 37 bytes
        let lit2: Vec<u8> = (0..37u8).map(|i| b'a' + (i % 26)).collect();
        tokens.push(((lit2.len() - 1) as u8) << 2);
        tokens.extend_from_slice(&lit2);
        expected.extend_from_slice(&lit2);

        // 3. copy-1 offset=1, len=10 (RLE repeat of last byte)
        tokens.push(1 | (((10 - 4) as u8) << 2));
        tokens.push(1);
        let last_b = *expected.last().unwrap();
        expected.extend(std::iter::repeat_n(last_b, 10));

        // 4. copy-1 offset=3, len=11 (overlapping 3-byte pattern)
        tokens.push(1 | (((11 - 4) as u8) << 2));
        tokens.push(3);
        for _ in 0..11 {
            let b = expected[expected.len() - 3];
            expected.push(b);
        }

        // 5. copy-1 offset=8, len=11 (8-byte overlapping fast path)
        tokens.push(1 | (((11 - 4) as u8) << 2));
        tokens.push(8);
        for _ in 0..11 {
            let b = expected[expected.len() - 8];
            expected.push(b);
        }

        // 6. copy-2 offset=32, len=25 (offset >= 16, len > 16)
        tokens.push(2 | (((25 - 1) as u8) << 2));
        tokens.extend_from_slice(&32u16.to_le_bytes());
        for _ in 0..25 {
            let b = expected[expected.len() - 32];
            expected.push(b);
        }

        // 7. copy-4 offset=48, len=9
        tokens.push(3 | (((9 - 1) as u8) << 2));
        tokens.extend_from_slice(&48u32.to_le_bytes());
        for _ in 0..9 {
            let b = expected[expected.len() - 48];
            expected.push(b);
        }

        // 8. long literal: 120 bytes (len_code = 60 -> 1 extra byte)
        let lit3: Vec<u8> = (0..120u8).map(|i| i.wrapping_mul(37)).collect();
        tokens.push(60u8 << 2);
        tokens.push((lit3.len() - 1) as u8);
        tokens.extend_from_slice(&lit3);
        expected.extend_from_slice(&lit3);

        // Final short tail copy-1 (exercises tail loop!)
        tokens.push(1 | (((5 - 4) as u8) << 2));
        tokens.push(16);
        for _ in 0..5 {
            let b = expected[expected.len() - 16];
            expected.push(b);
        }

        encode_varint(expected.len() as u64, &mut stream);
        stream.extend_from_slice(&tokens);

        let mut dst = vec![0xAAu8; expected.len()];
        snappy_decompress_into(&stream, &mut dst, expected.len()).unwrap();
        assert_eq!(&dst[..expected.len()], expected.as_slice());

        // Verify error handling for mismatched length, OOB offset, and truncated input
        assert!(snappy_decompress_into(&stream, &mut dst, expected.len() - 1).is_err());
        assert!(snappy_decompress_into(&[], &mut dst, 0).is_err());
        let bad_offset = [4u8, 0, b'x', 1, 5]; // offset 5 > out_pos 1
        let mut small = vec![0u8; 4];
        assert!(snappy_decompress_into(&bad_offset, &mut small, 4).is_err());
    }

    fn write_rle_run(out: &mut Vec<u8>, val: u8, len: usize) {
        encode_varint((len as u64) << 1, out);
        out.push(val);
    }

    fn write_bitpacked_run(out: &mut Vec<u8>, bits: &[bool], pad_ones: bool) {
        let groups = bits.len().div_ceil(8);
        assert!(groups > 0);
        encode_varint(((groups as u64) << 1) | 1, out);
        let mut packed = vec![0u8; groups];
        for (i, &b) in bits.iter().enumerate() {
            if b {
                packed[i >> 3] |= 1u8 << (i & 7);
            }
        }
        if pad_ones {
            for i in bits.len()..groups * 8 {
                packed[i >> 3] |= 1u8 << (i & 7);
            }
        }
        out.extend_from_slice(&packed);
    }

    fn reference_decode_def_levels_1(
        data: &[u8],
        count: usize,
    ) -> exn::Result<(usize, Option<Bitmap>), IoError> {
        if count == 0 {
            return Ok((0, None));
        }
        let mut scratch = Vec::new();
        decode_rle_hybrid_u32(data, 1, count, &mut scratch)?;
        let non_null = scratch.iter().filter(|&&v| v != 0).count();
        if non_null == count {
            return Ok((count, None));
        }
        let mut words = MutableBuffer::<u64>::with_capacity(count.div_ceil(64));
        let full = count / 64;
        for wi in 0..full {
            let mut w = 0u64;
            for b in 0..64 {
                w |= u64::from(scratch[wi * 64 + b] != 0) << b;
            }
            words.push(w);
        }
        let rem = count % 64;
        if rem != 0 {
            let mut w = 0u64;
            for b in 0..rem {
                w |= u64::from(scratch[full * 64 + b] != 0) << b;
            }
            words.push(w);
        }
        Ok((
            non_null,
            Some(Bitmap::from_raw_words(words.freeze(), count)),
        ))
    }

    fn assert_def_levels_match_reference(data: &[u8], count: usize, expected_bits: &[bool]) {
        assert_eq!(expected_bits.len(), count);
        let mut scratch = Vec::new();
        let (got_nn, got_bm) = decode_def_levels_1(data, count, &mut scratch).unwrap();
        let (ref_nn, ref_bm) = reference_decode_def_levels_1(data, count).unwrap();
        let expected_nn = expected_bits.iter().filter(|&&b| b).count();
        assert_eq!(got_nn, expected_nn, "non_null mismatch for count={count}");
        assert_eq!(
            got_nn, ref_nn,
            "reference non_null mismatch for count={count}"
        );
        match (got_bm, ref_bm) {
            (None, None) => assert_eq!(expected_nn, count),
            (Some(g), Some(r)) => {
                assert_eq!(g.len(), count);
                assert_eq!(r.len(), count);
                assert_eq!(
                    g.to_aligned_words().as_slice(),
                    r.to_aligned_words().as_slice(),
                    "raw u64 word mismatch (including tail padding bits) for count={count}"
                );
                for (row, &exp) in expected_bits.iter().enumerate() {
                    assert_eq!(
                        g.is_set(row),
                        exp,
                        "bit mismatch at row={row} (count={count})"
                    );
                }
            }
            (g, r) => panic!(
                "bitmap presence mismatch for count={count}: got={}, ref={}",
                g.is_some(),
                r.is_some()
            ),
        }

        // Also differentially verify `decode_rle_bool_values` on the exact same 1-bit stream.
        let mut bool_buf = Vec::with_capacity(4 + data.len());
        bool_buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
        bool_buf.extend_from_slice(data);
        let vec = decode_rle_bool_values(&bool_buf, count, &mut scratch).unwrap();
        let Vector::Flat(FlatVector::Boolean { values, nulls, len }) = vec else {
            panic!("expected FlatVector::Boolean");
        };
        assert_eq!(len, count);
        assert!(nulls.is_none());
        for (row, &exp) in expected_bits.iter().enumerate() {
            assert_eq!(values.is_set(row), exp, "bool mismatch at row={row}");
        }
    }

    #[test]
    fn decode_def_levels_1_all_null_and_zero_null_pages() {
        let counts = [0, 1, 7, 8, 63, 64, 65, 127, 128, 129, 255, 256, 4096];
        for &count in &counts {
            if count == 0 {
                assert_def_levels_match_reference(&[], 0, &[]);
                continue;
            }
            let all_true = vec![true; count];
            let all_false = vec![false; count];

            // Single RLE run (fast path for both all-valid and all-null)
            let mut rle_all_1 = Vec::new();
            write_rle_run(&mut rle_all_1, 1, count);
            assert_def_levels_match_reference(&rle_all_1, count, &all_true);

            let mut rle_all_0 = Vec::new();
            write_rle_run(&mut rle_all_0, 0, count);
            assert_def_levels_match_reference(&rle_all_0, count, &all_false);

            // Split RLE runs (bypasses single-run fast path)
            if count >= 2 {
                let mid = count / 2;
                let mut split_1 = Vec::new();
                write_rle_run(&mut split_1, 1, mid);
                write_rle_run(&mut split_1, 1, count - mid);
                assert_def_levels_match_reference(&split_1, count, &all_true);

                let mut split_0 = Vec::new();
                write_rle_run(&mut split_0, 0, mid);
                write_rle_run(&mut split_0, 0, count - mid);
                assert_def_levels_match_reference(&split_0, count, &all_false);
            }

            // Pure bit-packed runs (with 1-bit padding garbage in trailing unused bits!)
            let mut bp_all_1 = Vec::new();
            write_bitpacked_run(&mut bp_all_1, &all_true, true);
            assert_def_levels_match_reference(&bp_all_1, count, &all_true);

            let mut bp_all_0 = Vec::new();
            write_bitpacked_run(&mut bp_all_0, &all_false, true);
            assert_def_levels_match_reference(&bp_all_0, count, &all_false);
        }
    }

    #[test]
    fn decode_def_levels_1_word_and_page_boundary_nulls() {
        let counts = [
            1, 2, 7, 8, 63, 64, 65, 127, 128, 129, 191, 192, 193, 255, 256, 257,
        ];
        let probes = [
            0, 1, 7, 8, 62, 63, 64, 65, 126, 127, 128, 129, 191, 192, 255,
        ];

        for &count in &counts {
            let mut boundary_positions: Vec<usize> =
                probes.iter().copied().filter(|&p| p < count).collect();
            boundary_positions.push(count - 1);
            if count >= 2 {
                boundary_positions.push(count - 2);
            }
            boundary_positions.sort_unstable();
            boundary_positions.dedup();

            for &pos in &boundary_positions {
                for single_val in [false, true] {
                    let mut bits = vec![!single_val; count];
                    bits[pos] = single_val;

                    // 1. Pure bit-packed (with pad_ones = true to catch unmasked tail bits)
                    let mut bp = Vec::new();
                    write_bitpacked_run(&mut bp, &bits, true);
                    assert_def_levels_match_reference(&bp, count, &bits);

                    // 2. Exact RLE prefix + 1-element RLE + RLE suffix
                    let mut rle = Vec::new();
                    if pos > 0 {
                        write_rle_run(&mut rle, u8::from(!single_val), pos);
                    }
                    write_rle_run(&mut rle, u8::from(single_val), 1);
                    if pos + 1 < count {
                        write_rle_run(&mut rle, u8::from(!single_val), count - pos - 1);
                    }
                    assert_def_levels_match_reference(&rle, count, &bits);
                }
            }
        }
    }

    #[test]
    fn decode_def_levels_1_mixed_rle_and_bitpack_all_bit_offsets() {
        // Exhaustively test every starting `bit_off` in 0..64 entering a bit-packed run of
        // varying lengths (covering <64, ==64, and >64 bits plus unaligned tail crossing 64).
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut next_bit = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed & 1) != 0
        };

        for prefix_len in 0..=66usize {
            for bp_len in [1usize, 7, 8, 9, 31, 32, 63, 64, 65, 127, 128, 131] {
                for suffix_len in [0usize, 1, 5, 63, 64, 65] {
                    let mut stream = Vec::new();
                    let mut expected = Vec::with_capacity(prefix_len + bp_len + suffix_len);

                    let prefix_val = (prefix_len & 1) == 0;
                    if prefix_len > 0 {
                        write_rle_run(&mut stream, u8::from(prefix_val), prefix_len);
                        expected.resize(prefix_len, prefix_val);
                    }

                    let bp_bits: Vec<bool> = (0..bp_len).map(|_| next_bit()).collect();
                    // Note: Parquet bit-packed runs always encode multiples of 8 values; when
                    // followed by another run, pad to a multiple of 8 so the run boundary aligns.
                    let bp_emit_len = if suffix_len > 0 {
                        bp_len.div_ceil(8) * 8
                    } else {
                        bp_len
                    };
                    let mut bp_full = bp_bits;
                    while bp_full.len() < bp_emit_len {
                        bp_full.push(next_bit());
                    }
                    write_bitpacked_run(&mut stream, &bp_full, true);
                    expected.extend_from_slice(&bp_full);

                    if suffix_len > 0 {
                        let suffix_val = !prefix_val;
                        write_rle_run(&mut stream, u8::from(suffix_val), suffix_len);
                        expected.resize(expected.len() + suffix_len, suffix_val);
                    }

                    let total = expected.len();
                    assert_def_levels_match_reference(&stream, total, &expected);
                }
            }
        }

        // Realistic TPC-DS ~0.5% NULL page (122,880 rows) with mixed RLE + bit-packed runs.
        let total = 122_880usize;
        let mut stream = Vec::new();
        let mut expected = Vec::with_capacity(total);
        let mut pos = 0usize;
        while pos < total {
            let rem = total - pos;
            if (pos / 199).is_multiple_of(2) {
                let run = rem.min(187 + (pos % 29));
                write_rle_run(&mut stream, 1, run);
                expected.resize(expected.len() + run, true);
                pos += run;
            } else {
                let run = rem.min(16);
                let mut chunk = vec![true; run];
                chunk[0] = false;
                if run > 9 {
                    chunk[9] = false;
                }
                let emit = if pos + run < total {
                    run.div_ceil(8) * 8
                } else {
                    run
                };
                chunk.resize(emit.min(rem), true);
                write_bitpacked_run(&mut stream, &chunk, true);
                expected.extend_from_slice(&chunk);
                pos += chunk.len();
            }
        }
        assert_def_levels_match_reference(&stream, total, &expected);
    }

    #[test]
    fn decode_def_levels_1_error_handling_matches_reference() {
        let mut scratch = Vec::new();
        // Empty input with non-zero count
        assert!(decode_def_levels_1(&[], 1, &mut scratch).is_err());
        // Truncated RLE value byte
        assert!(decode_def_levels_1(&[4u8], 2, &mut scratch).is_err());
        // Truncated bit-packed payload (header says 2 groups = 2 bytes, only 1 byte present)
        assert!(decode_def_levels_1(&[(2u8 << 1) | 1, 0xFF], 16, &mut scratch).is_err());
        // Oversized count rejected with zero allocation on both def-levels and required RLE
        // BOOLEAN pages (e.g., malformed `num_values = i32::MAX` or `usize::MAX`).
        let huge = super::super::MAX_NATIVE_PAGE_BYTES / size_of::<u32>() + 1;
        let mut valid_rle = Vec::new();
        write_rle_run(&mut valid_rle, 1, huge);
        assert!(decode_def_levels_1(&valid_rle, huge, &mut scratch).is_err());

        let malformed_bool_page = [2u8, 0, 0, 0, 2, 1];
        assert!(decode_rle_bool_values(&malformed_bool_page, huge, &mut scratch).is_err());
        assert!(
            decode_rle_bool_values(&malformed_bool_page, i32::MAX as usize, &mut scratch).is_err()
        );
        assert!(decode_rle_bool_values(&malformed_bool_page, usize::MAX, &mut scratch).is_err());
    }

    #[test]
    fn append_dense_dict_ids_handles_subchunk_holes_across_32_row_blocks() {
        let count = 133usize;
        let expected_ids: Vec<u32> = (0..count).map(|i| ((i * 5 + 3) % 7) as u32).collect();
        let mut packed = Vec::new();
        encode_bitpacked_run(&expected_ids, 3, &mut packed);

        // Drop a few rows so 32-row blocks fail all-32 while most 8-row sub-chunks stay dense.
        let holes = [0usize, 11, 31, 40, 64, 95, 132];
        let rows: Vec<u32> = (0..count)
            .filter(|i| !holes.contains(i))
            .map(|i| (i + 10) as u32)
            .collect();
        let mut out = MutableBuffer::with_capacity(rows.len());
        append_dense_dict_ids(&packed, 3, count, 7, &rows, 100, 110, &mut out).unwrap();
        let expected: Vec<u32> = (0..count)
            .filter(|i| !holes.contains(i))
            .map(|i| expected_ids[i])
            .collect();
        assert_eq!(out.as_slice(), expected.as_slice());
    }

    #[test]
    fn append_dense_dict_ids_specialized_widths_and_oob_validation() {
        use goose_ir::ErrorCode;
        for (bw, dict_len) in [
            (1u8, 2usize),
            (2, 3),
            (4, 9),
            (4, 11),
            (6, 50),
            (8, 200),
            (12, 2500),
        ] {
            let count = 141usize;
            let expected_ids: Vec<u32> = (0..count)
                .map(|i| ((i * 13 + 5) % dict_len) as u32)
                .collect();
            let mut packed = Vec::new();
            encode_bitpacked_run(&expected_ids, bw, &mut packed);

            // Mix full 32-row contiguous blocks, single-row holes, and partial tail.
            let holes = [33usize, 70, 140];
            let rows: Vec<u32> = (0..count)
                .filter(|i| !holes.contains(i))
                .map(|i| i as u32)
                .collect();
            let mut out = MutableBuffer::with_capacity(rows.len());
            append_dense_dict_ids(&packed, bw, count, dict_len, &rows, 0, 0, &mut out).unwrap();
            let expected: Vec<u32> = (0..count)
                .filter(|i| !holes.contains(i))
                .map(|i| expected_ids[i])
                .collect();
            assert_eq!(
                out.as_slice(),
                expected.as_slice(),
                "bw={bw} dict={dict_len}"
            );

            // Verify unpack32_full matches unpack8_const for all 32 values.
            if count >= 32 {
                let mut ref32 = Vec::new();
                visit_dict_range(&packed, bw, count, 0, 32, dict_len, |b| match b {
                    IdBlock::Values(v) => ref32.extend_from_slice(v),
                    IdBlock::Repeated(id, n) => ref32.extend(std::iter::repeat_n(id, n)),
                })
                .unwrap();
                assert_eq!(ref32.as_slice(), &expected_ids[..32], "unpack32 bw={bw}");
            }
        }

        // BW=2 with dict_len=3 must reject code 3 even on a filtered-out row.
        let mut bad_ids = vec![0u32; 64];
        bad_ids[35] = 3; // inside block 1, which has a hole at row 35
        let mut packed = Vec::new();
        encode_bitpacked_run(&bad_ids, 2, &mut packed);
        let rows: Vec<u32> = (0..64).filter(|&i| i != 35).map(|i| i as u32).collect();
        let mut out = MutableBuffer::with_capacity(rows.len());
        assert!(append_dense_dict_ids(&packed, 2, 64, 3, &rows, 0, 0, &mut out).is_err());

        // Also reject code 3 inside a fully kept 32-row contiguous block.
        let mut bad_full = vec![1u32; 64];
        bad_full[12] = 3;
        let mut packed_full = Vec::new();
        encode_bitpacked_run(&bad_full, 2, &mut packed_full);
        let all_rows: Vec<u32> = (0..64).map(|i| i as u32).collect();
        let mut out_full = MutableBuffer::with_capacity(64);
        assert!(
            append_dense_dict_ids(&packed_full, 2, 64, 3, &all_rows, 0, 0, &mut out_full).is_err()
        );

        // Truncated bit-packed runs for every specialized width (1, 2, 4, 6, 8, 12) must return
        // DataCorruption from both `append_dense_dict_ids` and `visit_dict_range` (never panic or
        // read OOB), while minimal unpadded tail runs of exact meaningful byte length succeed.
        for (bw, dict_len) in [
            (1u8, 2usize),
            (2, 3),
            (4, 11),
            (6, 50),
            (8, 200),
            (12, 2500),
        ] {
            // 1. Exact 64-row run truncated by 1 byte and by half the payload.
            let ids64: Vec<u32> = (0..64).map(|i| (i % dict_len) as u32).collect();
            let mut full_run = Vec::new();
            encode_bitpacked_run(&ids64, bw, &mut full_run);
            let rows64: Vec<u32> = (0..64).map(|i| i as u32).collect();
            for cut in [1usize, (4 * usize::from(bw)).min(full_run.len() - 1)] {
                let trunc = &full_run[..full_run.len() - cut];
                let mut out_t = MutableBuffer::with_capacity(64);
                let err = append_dense_dict_ids(trunc, bw, 64, dict_len, &rows64, 0, 0, &mut out_t)
                    .expect_err("truncated run must error in append_dense_dict_ids");
                assert_eq!(err.code, ErrorCode::DataCorruption, "bw={bw} cut={cut}");
                let err_v = visit_dict_range(trunc, bw, 64, 0, 64, dict_len, |_| {})
                    .expect_err("truncated run must error in visit_dict_range");
                assert_eq!(err_v.code, ErrorCode::DataCorruption, "bw={bw} cut={cut}");
            }

            // 2. Unpadded 35-row run (only meaningful bytes present, fewer than 5 full groups).
            let ids35: Vec<u32> = (0..35).map(|i| ((i * 7 + 1) % dict_len) as u32).collect();
            let mut run35 = Vec::new();
            encode_bitpacked_run(&ids35, bw, &mut run35);
            let header_len = run35.len() - 5 * usize::from(bw);
            let min_bytes = (35 * usize::from(bw)).div_ceil(8);
            let exact_tail = &run35[..header_len + min_bytes];
            let rows35: Vec<u32> = (0..35).map(|i| i as u32).collect();
            let mut out35 = MutableBuffer::with_capacity(35);
            append_dense_dict_ids(exact_tail, bw, 35, dict_len, &rows35, 0, 0, &mut out35).unwrap();
            assert_eq!(out35.as_slice(), ids35.as_slice(), "exact tail bw={bw}");
            // Dropping 1 more byte below meaningful bits must fail cleanly.
            let mut out35_bad = MutableBuffer::with_capacity(35);
            let err35 = append_dense_dict_ids(
                &exact_tail[..exact_tail.len() - 1],
                bw,
                35,
                dict_len,
                &rows35,
                0,
                0,
                &mut out35_bad,
            )
            .expect_err("short tail must error");
            assert_eq!(err35.code, ErrorCode::DataCorruption, "short tail bw={bw}");
        }
    }
}
