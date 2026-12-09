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

use exn::Result;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;

use super::PageCodec;
use super::MAX_ZSTD_WINDOW_LOG;
use crate::IoError;

#[inline]
pub(in crate::goose_db) fn bit_width_u64(max_val: u64) -> u8 {
    if max_val == 0 {
        0
    } else {
        (64 - max_val.leading_zeros()) as u8
    }
}

#[inline]
pub(super) fn zigzag_encode(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
pub(super) fn zigzag_decode(z: u64) -> i64 {
    ((z >> 1) as i64) ^ (-((z & 1) as i64))
}

pub(in crate::goose_db) fn pack_u64_lanes(vals: &[u64], bw: u8, out: &mut Vec<u8>) {
    if bw == 0 || vals.is_empty() {
        return;
    }
    if bw == 64 {
        out.reserve(vals.len() * 8);
        for &v in vals {
            out.extend_from_slice(&v.to_le_bytes());
        }
        return;
    }
    let bw_usize = usize::from(bw);
    let total_bytes = (vals.len() * bw_usize).div_ceil(8);
    let base = out.len();
    out.resize(base + total_bytes, 0);
    let dst = &mut out[base..];
    let mut bit_pos = 0usize;
    for &v in vals {
        let byte_idx = bit_pos >> 3;
        let bit_off = bit_pos & 7;
        let mut rem = v << bit_off;
        let mut bits_written = 0usize;
        let mut bi = byte_idx;
        while bits_written < bw_usize {
            dst[bi] |= (rem & 0xFF) as u8;
            let avail = if bi == byte_idx { 8 - bit_off } else { 8 };
            bits_written += avail;
            rem >>= 8;
            bi += 1;
            if bits_written < bw_usize && bi - byte_idx == 8 {
                rem = v >> (64 - bit_off);
            }
        }
        bit_pos += bw_usize;
    }
}

pub(in crate::goose_db) fn unpack_u64_lanes(src: &[u8], count: usize, bw: u8, dst: &mut Vec<u64>) {
    dst.clear();
    dst.reserve(count);
    if bw == 0 {
        dst.resize(count, 0);
        return;
    }
    if bw == 64 {
        let take = count.min(src.len() / 8);
        dst.extend(
            src[..take * 8]
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&chunk| u64::from_le_bytes(chunk)),
        );
        if dst.len() < count {
            dst.resize(count, 0);
        }
        return;
    }
    let bw_usize = usize::from(bw);
    let mask = (1u64 << bw) - 1;
    let mut bit_pos = 0usize;
    let src_len = src.len();
    for _ in 0..count {
        let byte_idx = bit_pos >> 3;
        let bit_off = bit_pos & 7;
        let val = if byte_idx + 8 <= src_len {
            let word = u64::from_le_bytes(src[byte_idx..byte_idx + 8].try_into().unwrap());
            let low = word >> bit_off;
            if bit_off + bw_usize <= 64 {
                low & mask
            } else if byte_idx + 8 < src_len {
                let high = u64::from(src[byte_idx + 8]) << (64 - bit_off);
                (low | high) & mask
            } else {
                low & mask
            }
        } else if byte_idx < src_len {
            let mut acc = 0u128;
            let end = (byte_idx + 9).min(src_len);
            for (k, &b) in src[byte_idx..end].iter().enumerate() {
                acc |= u128::from(b) << (k * 8);
            }
            ((acc >> bit_off) as u64) & mask
        } else {
            0
        };
        dst.push(val);
        bit_pos += bw_usize;
    }
}

/// Unpacks ONLY the row positions named in `rows` from a tightly bit-packed LE stream.
pub(in crate::goose_db) fn unpack_u64_selected(
    src: &[u8],
    rows: &[u32],
    bw: u8,
    dst: &mut Vec<u64>,
) {
    dst.clear();
    dst.reserve(rows.len());
    if bw == 0 {
        dst.resize(rows.len(), 0);
        return;
    }
    let src_len = src.len();
    if bw == 64 {
        for &r in rows {
            let byte_idx = (r as usize).saturating_mul(8);
            let val = if byte_idx + 8 <= src_len {
                u64::from_le_bytes(src[byte_idx..byte_idx + 8].try_into().unwrap())
            } else {
                0
            };
            dst.push(val);
        }
        return;
    }
    let bw_usize = usize::from(bw);
    let mask = (1u64 << bw) - 1;
    for &r in rows {
        let bit_pos = (r as usize) * bw_usize;
        let byte_idx = bit_pos >> 3;
        let bit_off = bit_pos & 7;
        let val = if byte_idx + 8 <= src_len {
            let word = u64::from_le_bytes(src[byte_idx..byte_idx + 8].try_into().unwrap());
            let low = word >> bit_off;
            if bit_off + bw_usize <= 64 {
                low & mask
            } else if byte_idx + 8 < src_len {
                let high = u64::from(src[byte_idx + 8]) << (64 - bit_off);
                (low | high) & mask
            } else {
                low & mask
            }
        } else if byte_idx < src_len {
            let mut acc = 0u128;
            let end = (byte_idx + 9).min(src_len);
            for (k, &b) in src[byte_idx..end].iter().enumerate() {
                acc |= u128::from(b) << (k * 8);
            }
            ((acc >> bit_off) as u64) & mask
        } else {
            0
        };
        dst.push(val);
    }
}

#[inline]
pub(super) fn write_varint_u32(mut v: u32, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
pub(super) fn read_varint_u32(src: &[u8], pos: &mut usize) -> Result<u32, IoError> {
    let mut shift = 0u32;
    let mut v = 0u32;
    loop {
        if *pos >= src.len() || shift >= 35 {
            exn::bail!(IoError::data_corruption("Invalid Goose v2 varint"));
        }
        let b = src[*pos];
        *pos += 1;
        v |= u32::from(b & 0x7F) << shift;
        if b & 0x80 == 0 {
            return Ok(v);
        }
        shift += 7;
    }
}

// =============================================================================
// Page null header encoding / decoding
// =============================================================================

pub(super) fn encode_null_header(
    num_rows: usize,
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) -> u32 {
    let Some(bm) = nulls else {
        out.push(0);
        return 0;
    };
    let mut null_count = 0u32;
    for i in 0..num_rows {
        if !bm.is_set(start + i) {
            null_count += 1;
        }
    }
    if null_count == 0 {
        out.push(0);
    } else if null_count as usize == num_rows {
        out.push(1);
    } else {
        out.push(2);
        let nbytes = num_rows.div_ceil(8);
        let base = out.len();
        out.resize(base + nbytes, 0);
        let dst = &mut out[base..];
        for i in 0..num_rows {
            if bm.is_set(start + i) {
                dst[i >> 3] |= 1u8 << (i & 7);
            }
        }
    }
    null_count
}

pub(super) fn bitmap_from_le_bytes(src: &[u8], num_rows: usize) -> Bitmap {
    let nwords = num_rows.div_ceil(64);
    let mut words = MutableBuffer::<u64>::with_capacity(nwords);
    words.resize(nwords, 0);
    let full = src.len() / 8;
    for (dst, chunk) in words[..full.min(nwords)]
        .iter_mut()
        .zip(src.as_chunks::<8>().0.iter())
    {
        *dst = u64::from_le_bytes(*chunk);
    }
    if full < nwords && full * 8 < src.len() {
        let mut last = 0u64;
        for (k, &b) in src[full * 8..].iter().enumerate() {
            last |= u64::from(b) << (k * 8);
        }
        words[full] = last;
    }
    // Mask any trailing bits past num_rows in the final word.
    let rem = num_rows & 63;
    if rem != 0 && nwords > 0 {
        words[nwords - 1] &= (1u64 << rem) - 1;
    }
    Bitmap::from_raw_words(words.freeze(), num_rows)
}

pub(super) fn decode_null_header(
    raw: &[u8],
    num_rows: usize,
) -> Result<(Option<Bitmap>, usize, bool), IoError> {
    if raw.is_empty() {
        exn::bail!(IoError::data_corruption("Empty Goose v2 page"));
    }
    match raw[0] {
        0 => Ok((None, 1, false)),
        1 => Ok((Some(Bitmap::new_all_unset(num_rows)), 1, true)),
        2 => {
            let nbytes = num_rows.div_ceil(8);
            let end = 1usize
                .checked_add(nbytes)
                .filter(|&e| e <= raw.len())
                .ok_or_else(|| IoError::data_corruption("Truncated Goose v2 null bitmap"))?;
            let bm = bitmap_from_le_bytes(&raw[1..end], num_rows);
            Ok((Some(bm), end, false))
        }
        _ => exn::bail!(IoError::data_corruption(
            "Invalid Goose v2 null header mode"
        )),
    }
}

/// Decodes the page null header for ONLY the rows named in `active_rows`, returning
/// `(dense_nulls, body_start, all_selected_null)`.
pub(super) fn decode_null_header_selected(
    raw: &[u8],
    num_rows: usize,
    active_rows: &[u32],
) -> Result<(Option<Bitmap>, usize, bool), IoError> {
    if raw.is_empty() {
        exn::bail!(IoError::data_corruption("Empty Goose v2 page"));
    }
    match raw[0] {
        0 => Ok((None, 1, false)),
        1 => Ok((Some(Bitmap::new_all_unset(active_rows.len())), 1, true)),
        2 => {
            let nbytes = num_rows.div_ceil(8);
            let end = 1usize
                .checked_add(nbytes)
                .filter(|&e| e <= raw.len())
                .ok_or_else(|| IoError::data_corruption("Truncated Goose v2 null bitmap"))?;
            let bm_bytes = &raw[1..end];
            let mut out = MutableBitmap::with_capacity(active_rows.len());
            let mut any_null = false;
            let mut any_valid = false;
            for &r in active_rows {
                let idx = r as usize;
                let valid = (bm_bytes[idx >> 3] & (1u8 << (idx & 7))) != 0;
                out.push(valid);
                if valid {
                    any_valid = true;
                } else {
                    any_null = true;
                }
            }
            if !any_null {
                Ok((None, end, false))
            } else if !any_valid {
                Ok((Some(out.freeze()), end, true))
            } else {
                Ok((Some(out.freeze()), end, false))
            }
        }
        _ => exn::bail!(IoError::data_corruption(
            "Invalid Goose v2 null header mode"
        )),
    }
}

// =============================================================================
// Per-page compression / decompression
// =============================================================================

pub(super) fn compress_page(
    raw: &[u8],
    codec: PageCodec,
    zstd_level: i32,
    zstd_dict: Option<&[u8]>,
) -> Result<Vec<u8>, IoError> {
    match codec {
        PageCodec::None => Ok(raw.to_vec()),
        PageCodec::Lz4 => Ok(lz4_flex::block::compress(raw)),
        PageCodec::Snappy => snap::raw::Encoder::new().compress_vec(raw).map_err(|e| {
            IoError::internal(format!("Failed to compress Goose v2 Snappy page: {e}")).into()
        }),
        PageCodec::Zstd => zstd::bulk::compress(raw, zstd_level).map_err(|e| {
            IoError::internal(format!("Failed to compress Goose v2 Zstd page: {e}")).into()
        }),
        PageCodec::ZstdDict => {
            let dict = zstd_dict.ok_or_else(|| IoError::internal("Missing Zstd dict for page"))?;
            let mut comp =
                zstd::bulk::Compressor::with_dictionary(zstd_level, dict).map_err(|e| {
                    IoError::internal(format!("Failed to init Zstd dict compressor: {e}"))
                })?;
            comp.compress(raw).map_err(|e| {
                IoError::internal(format!("Failed to compress ZstdDict page: {e}")).into()
            })
        }
    }
}

/// Decompresses a Snappy page into `dst`, which must be exactly `uncompressed_len` bytes.
fn decompress_snappy(src: &[u8], dst: &mut [u8]) -> Result<(), IoError> {
    let n = snap::raw::Decoder::new()
        .decompress(src, dst)
        .map_err(|e| IoError::data_corruption(format!("Invalid Goose v2 Snappy page: {e}")))?;
    if n != dst.len() {
        exn::bail!(IoError::data_corruption(
            "Goose v2 Snappy page decoded length mismatch"
        ));
    }
    Ok(())
}

/// Reusable per-driver decompression state shared across all columns of a stripe and pooled on
/// `GooseTableSource`, avoiding per-column/per-stripe `ZSTD_createDCtx` allocations and buffer
/// zero-fills.
pub(in crate::goose_db) struct V2StripeDecomp {
    zstd: Option<zstd::bulk::Decompressor<'static>>,
    scratch: Vec<u8>,
}

impl V2StripeDecomp {
    pub(in crate::goose_db) fn new() -> Self {
        Self {
            zstd: None,
            scratch: Vec::new(),
        }
    }

    fn ensure_zstd(&mut self) -> Result<(), IoError> {
        if self.zstd.is_none() {
            let mut dec = zstd::bulk::Decompressor::new()
                .map_err(|e| IoError::internal(format!("Failed to init Zstd decompressor: {e}")))?;
            let _ = dec.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(
                MAX_ZSTD_WINDOW_LOG,
            ));
            self.zstd = Some(dec);
        }
        Ok(())
    }
}

pub(in crate::goose_db) struct V2PageDecompressor {
    zstd_dict: Option<zstd::bulk::Decompressor<'static>>,
}

impl V2PageDecompressor {
    pub(in crate::goose_db) fn new(zstd_dict_bytes: Option<&[u8]>) -> Result<Self, IoError> {
        let zstd_dict = match zstd_dict_bytes {
            Some(d) => {
                let mut dec = zstd::bulk::Decompressor::with_dictionary(d).map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose v2 Zstd dictionary: {e}"))
                })?;
                let _ = dec.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(
                    MAX_ZSTD_WINDOW_LOG,
                ));
                Some(dec)
            }
            None => None,
        };
        Ok(Self { zstd_dict })
    }

    pub(in crate::goose_db) fn decompress<'a>(
        &mut self,
        src: &'a [u8],
        uncompressed_len: usize,
        codec: PageCodec,
        ctx: &'a mut V2StripeDecomp,
    ) -> Result<&'a [u8], IoError> {
        match codec {
            PageCodec::None => {
                if src.len() != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 uncompressed page length mismatch"
                    ));
                }
                Ok(src)
            }
            PageCodec::Lz4 => {
                if ctx.scratch.len() < uncompressed_len {
                    ctx.scratch.resize(uncompressed_len, 0);
                }
                let n = lz4_flex::block::decompress_into(src, &mut ctx.scratch[..uncompressed_len])
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Goose v2 LZ4 page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 LZ4 page decoded length mismatch"
                    ));
                }
                Ok(&ctx.scratch[..uncompressed_len])
            }
            PageCodec::Snappy => {
                if ctx.scratch.len() < uncompressed_len {
                    ctx.scratch.resize(uncompressed_len, 0);
                }
                decompress_snappy(src, &mut ctx.scratch[..uncompressed_len])?;
                Ok(&ctx.scratch[..uncompressed_len])
            }
            PageCodec::Zstd => {
                ctx.ensure_zstd()?;
                ctx.scratch.clear();
                ctx.scratch.reserve(uncompressed_len);
                let n = ctx
                    .zstd
                    .as_mut()
                    .unwrap()
                    .decompress_to_buffer(src, &mut ctx.scratch)
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Goose v2 Zstd page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 Zstd page decoded length mismatch"
                    ));
                }
                Ok(&ctx.scratch[..uncompressed_len])
            }
            PageCodec::ZstdDict => {
                let dec = self.zstd_dict.as_mut().ok_or_else(|| {
                    IoError::data_corruption("Missing Zstd dictionary for ZstdDict page")
                })?;
                ctx.scratch.clear();
                ctx.scratch.reserve(uncompressed_len);
                let n = dec
                    .decompress_to_buffer(src, &mut ctx.scratch)
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Goose v2 ZstdDict page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 ZstdDict page decoded length mismatch"
                    ));
                }
                Ok(&ctx.scratch[..uncompressed_len])
            }
        }
    }

    /// Decompresses directly into a freshly allocated owned `Vec<u8>` without zero-filling
    /// (for Zstd/ZstdDict), enabling zero-copy `StringBuffer::Owned` handoff on plain
    /// variable-width pages.
    pub(in crate::goose_db) fn decompress_owned(
        &mut self,
        src: &[u8],
        uncompressed_len: usize,
        codec: PageCodec,
        ctx: &mut V2StripeDecomp,
    ) -> Result<Vec<u8>, IoError> {
        match codec {
            PageCodec::None => {
                if src.len() != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 uncompressed page length mismatch"
                    ));
                }
                Ok(src.to_vec())
            }
            PageCodec::Lz4 => {
                let mut out = vec![0u8; uncompressed_len];
                let n = lz4_flex::block::decompress_into(src, &mut out).map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose v2 LZ4 page: {e}"))
                })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 LZ4 page decoded length mismatch"
                    ));
                }
                Ok(out)
            }
            PageCodec::Snappy => {
                let mut out = vec![0u8; uncompressed_len];
                decompress_snappy(src, &mut out)?;
                Ok(out)
            }
            PageCodec::Zstd => {
                ctx.ensure_zstd()?;
                let mut out = Vec::with_capacity(uncompressed_len);
                let n = ctx
                    .zstd
                    .as_mut()
                    .unwrap()
                    .decompress_to_buffer(src, &mut out)
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Goose v2 Zstd page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 Zstd page decoded length mismatch"
                    ));
                }
                Ok(out)
            }
            PageCodec::ZstdDict => {
                let dec = self.zstd_dict.as_mut().ok_or_else(|| {
                    IoError::data_corruption("Missing Zstd dictionary for ZstdDict page")
                })?;
                let mut out = Vec::with_capacity(uncompressed_len);
                let n = dec.decompress_to_buffer(src, &mut out).map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose v2 ZstdDict page: {e}"))
                })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 ZstdDict page decoded length mismatch"
                    ));
                }
                Ok(out)
            }
        }
    }
}

// =============================================================================
// Per-page zone-map pruning
// =============================================================================
