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

use std::sync::Arc;

use exn::Result;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryView;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::ConstantVector;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

use super::bitpack::decode_null_header;
use super::bitpack::unpack_u64_lanes;
use super::bitpack::unpack_u64_selected;
use super::decode::PageDecodeScratch;
use super::encode::IntLikeKind;
use super::MAX_DICT_CARD;
use crate::IoError;

pub(in crate::goose_db) fn decode_dict_vector(
    bytes: &[u8],
    data_type: &DataType,
    narrow_decimal_i64: bool,
) -> Result<Arc<Vector>, IoError> {
    if bytes.len() < 4 {
        exn::bail!(IoError::data_corruption("Truncated Goose v2 dictionary"));
    }
    let count = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    if count > MAX_DICT_CARD {
        exn::bail!(IoError::data_corruption(
            "Goose v2 dictionary exceeds max cardinality"
        ));
    }
    let body = &bytes[4..];
    match data_type {
        DataType::Utf8 => {
            let mut pos = 0usize;
            let mut b = StringViewBuilder::with_capacity(count);
            for _ in 0..count {
                let end_len = pos
                    .checked_add(4)
                    .filter(|&e| e <= body.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated Utf8 dict entry length"))?;
                let slen = u32::from_le_bytes(body[pos..end_len].try_into().unwrap()) as usize;
                pos = end_len;
                let end = pos
                    .checked_add(slen)
                    .filter(|&e| e <= body.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated Utf8 dict entry"))?;
                let s = std::str::from_utf8(&body[pos..end])
                    .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Goose v2 dict"))?;
                b.try_append_str(s).map_err(IoError::from_vector)?;
                pos = end;
            }
            if pos != body.len() {
                exn::bail!(IoError::data_corruption("Trailing bytes in Utf8 dict"));
            }
            Ok(Arc::new(Vector::Flat(b.finish())))
        }
        DataType::Binary => {
            let mut pos = 0usize;
            let mut b = BinaryViewBuilder::with_capacity(count);
            for _ in 0..count {
                let end_len = pos
                    .checked_add(4)
                    .filter(|&e| e <= body.len())
                    .ok_or_else(|| {
                        IoError::data_corruption("Truncated Binary dict entry length")
                    })?;
                let slen = u32::from_le_bytes(body[pos..end_len].try_into().unwrap()) as usize;
                pos = end_len;
                let end = pos
                    .checked_add(slen)
                    .filter(|&e| e <= body.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated Binary dict entry"))?;
                b.try_append(&body[pos..end])
                    .map_err(IoError::from_vector)?;
                pos = end;
            }
            if pos != body.len() {
                exn::bail!(IoError::data_corruption("Trailing bytes in Binary dict"));
            }
            Ok(Arc::new(Vector::Flat(b.finish())))
        }
        DataType::Decimal(p, s) if narrow_decimal_i64 => {
            if body.len() != count * 8 {
                exn::bail!(IoError::data_corruption("Invalid Decimal dict length"));
            }
            let vals: Vec<i64> = body
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| i64::from_le_bytes(c))
                .collect();
            Ok(Arc::new(
                IntLikeKind::NarrowDecimal(*p, *s).vector_from_i64(&vals, None),
            ))
        }
        dt => {
            let kind = IntLikeKind::from_data_type(dt).ok_or_else(|| {
                IoError::data_corruption("Unsupported data type for Goose v2 dict")
            })?;
            if body.len() != count * 8 {
                exn::bail!(IoError::data_corruption("Invalid integer dict length"));
            }
            let vals: Vec<i64> = body
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| i64::from_le_bytes(c))
                .collect();
            Ok(Arc::new(kind.vector_from_i64(&vals, None)))
        }
    }
}

// =============================================================================
// Direct vectorized page decoding into `goose_vector::Vector`
// =============================================================================

pub(super) fn decode_dict_codes(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    tmp: &mut Vec<u64>,
) -> Result<AlignedBuffer<u32>, IoError> {
    if body.is_empty() {
        exn::bail!(IoError::data_corruption("Empty DictBitPack page"));
    }
    let bw = body[0];
    if bw > 32 {
        exn::bail!(IoError::data_corruption("Invalid DictBitPack bit width"));
    }
    let needed = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| IoError::data_corruption("DictBitPack bit count overflow"))?
            .div_ceil(8)
    };
    if 1 + needed > body.len() {
        exn::bail!(IoError::data_corruption("Truncated DictBitPack codes"));
    }
    unpack_u64_lanes(&body[1..], num_rows, bw, tmp);
    let mut buf = MutableBuffer::<u32>::with_capacity(num_rows);
    buf.resize(num_rows, 0);
    for (dst, &code) in buf.iter_mut().zip(tmp.iter()) {
        if code as usize >= dict_len {
            exn::bail!(IoError::data_corruption("DictBitPack code out of bounds"));
        }
        *dst = code as u32;
    }
    Ok(buf.freeze())
}

pub(super) fn decode_dict_codes_selected(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    active_rows: &[u32],
    tmp: &mut Vec<u64>,
) -> Result<AlignedBuffer<u32>, IoError> {
    if body.is_empty() {
        exn::bail!(IoError::data_corruption("Empty DictBitPack page"));
    }
    let bw = body[0];
    if bw > 32 {
        exn::bail!(IoError::data_corruption("Invalid DictBitPack bit width"));
    }
    let needed = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| IoError::data_corruption("DictBitPack bit count overflow"))?
            .div_ceil(8)
    };
    if 1 + needed > body.len() {
        exn::bail!(IoError::data_corruption("Truncated DictBitPack codes"));
    }
    unpack_u64_selected(&body[1..], active_rows, bw, tmp);
    let mut buf = MutableBuffer::<u32>::with_capacity(active_rows.len());
    buf.resize(active_rows.len(), 0);
    for (dst, &code) in buf.iter_mut().zip(tmp.iter()) {
        if code as usize >= dict_len {
            exn::bail!(IoError::data_corruption("DictBitPack code out of bounds"));
        }
        *dst = code as u32;
    }
    Ok(buf.freeze())
}

/// Parses a plain variable-width byte page header `(min_l, bw, data_start)` and validates length.
#[inline]
fn parse_plain_bytes_header(body: &[u8], num_rows: usize) -> Result<(usize, u8, usize), IoError> {
    if body.len() < 5 {
        exn::bail!(IoError::data_corruption(
            "Truncated plain string page header"
        ));
    }
    let min_l = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    let bw = body[4];
    if bw > 64 {
        exn::bail!(IoError::data_corruption(
            "Invalid plain string length bit width"
        ));
    }
    let packed_bytes = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| IoError::data_corruption("Plain string bit count overflow"))?
            .div_ceil(8)
    };
    let data_start = 5usize
        .checked_add(packed_bytes)
        .filter(|&e| e <= body.len())
        .ok_or_else(|| IoError::data_corruption("Truncated plain string lengths"))?;
    Ok((min_l, bw, data_start))
}

/// Validates UTF-8 (once on the whole buffer via SWAR `is_ascii()` / `from_utf8` when non-null)
/// and builds `StringView`s pointing at `slab_base + pos` without per-row copies.
/// Returns `(views, data_start, used_out_of_line_slab)`.
fn build_plain_byte_views(
    body: &[u8],
    slab_base: usize,
    num_rows: usize,
    nulls: Option<&Bitmap>,
    is_utf8: bool,
    tmp: &mut Vec<u64>,
) -> Result<(AlignedBuffer<StringView>, usize, bool), IoError> {
    let (min_l, bw, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let data = &body[data_start..];
    // UTF-8 validation mode:
    //   0 = already guaranteed valid (Binary or whole-page ASCII)
    //   1 = whole `data` validated as UTF-8 once; only check char boundary at each slice end
    //   2 = per-row UTF-8 check (only when nulls exist and page contains non-ASCII)
    let utf8_mode: u8 = if !is_utf8 || data.is_ascii() {
        0
    } else if nulls.is_none() {
        std::str::from_utf8(data)
            .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Goose v2 page"))?;
        1
    } else {
        2
    };

    let mut views = MutableBuffer::<StringView>::with_capacity(num_rows);
    let mut used_slab = false;
    let mut pos = 0usize;

    if bw == 0 {
        let total_needed = num_rows
            .checked_mul(min_l)
            .filter(|&n| n <= data.len())
            .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
        let _ = total_needed;
        if nulls.is_none() && utf8_mode == 0 {
            if min_l <= StringView::INLINE_MAX {
                for _ in 0..num_rows {
                    let end = pos + min_l;
                    views.push(StringView::new_inline(&data[pos..end]));
                    pos = end;
                }
            } else {
                used_slab = num_rows > 0;
                for _ in 0..num_rows {
                    let end = pos + min_l;
                    let off = u32::try_from(slab_base + pos)
                        .map_err(|_| IoError::overflow("Plain string buffer offset exceeds u32"))?;
                    views.push(
                        StringView::try_new_out_of_line(&data[pos..end], 0, off)
                            .map_err(IoError::from_vector)?,
                    );
                    pos = end;
                }
            }
        } else {
            for i in 0..num_rows {
                let end = pos + min_l;
                if nulls.is_some_and(|n| !n.is_set(i)) {
                    views.push(StringView::default());
                } else {
                    if utf8_mode == 1 {
                        if end < data.len() && (data[end] & 0xC0) == 0x80 {
                            exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose v2 page"));
                        }
                    } else if utf8_mode == 2 && std::str::from_utf8(&data[pos..end]).is_err() {
                        exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose v2 page"));
                    }
                    if min_l <= StringView::INLINE_MAX {
                        views.push(StringView::new_inline(&data[pos..end]));
                    } else {
                        used_slab = true;
                        let off = u32::try_from(slab_base + pos).map_err(|_| {
                            IoError::overflow("Plain string buffer offset exceeds u32")
                        })?;
                        views.push(
                            StringView::try_new_out_of_line(&data[pos..end], 0, off)
                                .map_err(IoError::from_vector)?,
                        );
                    }
                }
                pos = end;
            }
        }
    } else {
        unpack_u64_lanes(&body[5..data_start], num_rows, bw, tmp);
        if nulls.is_none() && utf8_mode == 0 {
            for &d in tmp.iter() {
                let slen = min_l
                    .checked_add(d as usize)
                    .ok_or_else(|| IoError::data_corruption("Plain string length overflow"))?;
                let end = pos
                    .checked_add(slen)
                    .filter(|&e| e <= data.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
                if slen <= StringView::INLINE_MAX {
                    views.push(StringView::new_inline(&data[pos..end]));
                } else {
                    used_slab = true;
                    let off = u32::try_from(slab_base + pos)
                        .map_err(|_| IoError::overflow("Plain string buffer offset exceeds u32"))?;
                    views.push(
                        StringView::try_new_out_of_line(&data[pos..end], 0, off)
                            .map_err(IoError::from_vector)?,
                    );
                }
                pos = end;
            }
        } else {
            for (i, &d) in tmp.iter().enumerate() {
                let slen = min_l
                    .checked_add(d as usize)
                    .ok_or_else(|| IoError::data_corruption("Plain string length overflow"))?;
                let end = pos
                    .checked_add(slen)
                    .filter(|&e| e <= data.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
                if nulls.is_some_and(|n| !n.is_set(i)) {
                    views.push(StringView::default());
                } else {
                    if utf8_mode == 1 {
                        if end < data.len() && (data[end] & 0xC0) == 0x80 {
                            exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose v2 page"));
                        }
                    } else if utf8_mode == 2 && std::str::from_utf8(&data[pos..end]).is_err() {
                        exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose v2 page"));
                    }
                    if slen <= StringView::INLINE_MAX {
                        views.push(StringView::new_inline(&data[pos..end]));
                    } else {
                        used_slab = true;
                        let off = u32::try_from(slab_base + pos).map_err(|_| {
                            IoError::overflow("Plain string buffer offset exceeds u32")
                        })?;
                        views.push(
                            StringView::try_new_out_of_line(&data[pos..end], 0, off)
                                .map_err(IoError::from_vector)?,
                        );
                    }
                }
                pos = end;
            }
        }
    }
    Ok((views.freeze(), data_start, used_slab))
}

fn finish_byte_views_vector(
    views: AlignedBuffer<StringView>,
    buffers: Arc<Vec<StringBuffer>>,
    nulls: Option<Bitmap>,
    is_utf8: bool,
) -> Vector {
    if is_utf8 {
        Vector::Flat(FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        })
    } else {
        let mut bviews = MutableBuffer::<BinaryView>::with_capacity(views.len());
        for &v in views.as_slice() {
            bviews.push(BinaryView(v));
        }
        Vector::Flat(FlatVector::Binary {
            views: bviews.freeze(),
            buffers,
            nulls,
        })
    }
}

pub(super) fn decode_plain_bytes_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    is_utf8: bool,
    tmp: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let (views, data_start, used_slab) =
        build_plain_byte_views(body, 0, num_rows, nulls.as_ref(), is_utf8, tmp)?;
    let buffers = if used_slab {
        Arc::new(vec![StringBuffer::Owned(Arc::new(
            body[data_start..].to_vec(),
        ))])
    } else {
        Arc::new(Vec::new())
    };
    Ok(finish_byte_views_vector(views, buffers, nulls, is_utf8))
}

/// Zero-copy decoder for an owned decompressed `PageEncoding::Plain` Utf8/Binary page: transfers
/// ownership of `raw` directly into `StringBuffer::Owned` with zero payload copying.
pub(in crate::goose_db) fn decode_v2_plain_bytes_owned(
    raw: Vec<u8>,
    num_rows: usize,
    data_type: &DataType,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let is_utf8 = match data_type {
        DataType::Utf8 => true,
        DataType::Binary => false,
        _ => exn::bail!(IoError::data_corruption(
            "Plain owned byte decoder called on non-bytes column"
        )),
    };
    let (nulls, body_start, all_null) = decode_null_header(&raw, num_rows)?;
    if all_null {
        return Ok(Vector::Constant(ConstantVector {
            value: ScalarValue::Null(data_type.clone()),
            len: num_rows,
        }));
    }
    let body = &raw[body_start..];
    let (_, _, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let (views, _, used_slab) = build_plain_byte_views(
        body,
        body_start + data_start,
        num_rows,
        nulls.as_ref(),
        is_utf8,
        &mut scratch.tmp_u64,
    )?;
    let buffers = if used_slab {
        Arc::new(vec![StringBuffer::Owned(Arc::new(raw))])
    } else {
        Arc::new(Vec::new())
    };
    Ok(finish_byte_views_vector(views, buffers, nulls, is_utf8))
}

/// Selective decoder for `PageEncoding::Plain` Utf8/Binary pages: skips UTF-8 validation and
/// materialization of inactive rows, packing only surviving out-of-line bytes into a compact slab.
pub(super) fn decode_plain_bytes_selected_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    active_rows: &[u32],
    is_utf8: bool,
    tmp: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let (min_l, bw, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let data = &body[data_start..];
    let whole_ascii = !is_utf8 || data.is_ascii();
    let out_rows = active_rows.len();
    let mut views = MutableBuffer::<StringView>::with_capacity(out_rows);
    let mut slab: Vec<u8> = Vec::new();

    macro_rules! push_slice {
        ($out_idx:expr, $slice:expr) => {{
            if nulls.as_ref().is_some_and(|n| !n.is_set($out_idx)) {
                views.push(StringView::default());
            } else {
                let s: &[u8] = $slice;
                if !whole_ascii && std::str::from_utf8(s).is_err() {
                    exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose v2 page"));
                }
                if s.len() <= StringView::INLINE_MAX {
                    views.push(StringView::new_inline(s));
                } else {
                    let off = u32::try_from(slab.len()).map_err(|_| {
                        IoError::overflow("Selective string buffer offset exceeds u32")
                    })?;
                    slab.extend_from_slice(s);
                    views.push(
                        StringView::try_new_out_of_line(s, 0, off).map_err(IoError::from_vector)?,
                    );
                }
            }
        }};
    }

    if bw == 0 {
        let _ = num_rows
            .checked_mul(min_l)
            .filter(|&n| n <= data.len())
            .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
        if min_l > StringView::INLINE_MAX {
            slab.reserve(out_rows.saturating_mul(min_l));
        }
        for (out_idx, &r) in active_rows.iter().enumerate() {
            let pos = (r as usize) * min_l;
            push_slice!(out_idx, &data[pos..pos + min_l]);
        }
    } else {
        unpack_u64_lanes(&body[5..data_start], num_rows, bw, tmp);
        let mut pos = 0usize;
        let mut ai = 0usize;
        for (row_idx, &d) in tmp.iter().enumerate() {
            let slen = min_l
                .checked_add(d as usize)
                .ok_or_else(|| IoError::data_corruption("Plain string length overflow"))?;
            let end = pos
                .checked_add(slen)
                .filter(|&e| e <= data.len())
                .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
            if ai < out_rows && active_rows[ai] as usize == row_idx {
                push_slice!(ai, &data[pos..end]);
                ai += 1;
            }
            pos = end;
        }
    }

    let buffers = if slab.is_empty() {
        Arc::new(Vec::new())
    } else {
        Arc::new(vec![StringBuffer::Owned(Arc::new(slab))])
    };
    Ok(finish_byte_views_vector(
        views.freeze(),
        buffers,
        nulls,
        is_utf8,
    ))
}

/// Decodes an uncompressed Goose v2 page directly into a `goose_vector::Vector`.
pub(super) fn materialize_dict_vector(
    dict_vec: &Arc<Vector>,
    indices: AlignedBuffer<u32>,
    nulls: Option<Bitmap>,
) -> Vector {
    let nulls = nulls.filter(|bits| !bits.all_set());
    let flat_width = match dict_vec.as_ref() {
        // Preserve DictionaryVector for Utf8 (avoids StringView/slab copies and enables
        // dictionary-pair grouping in HashAggExec). Materialize Decimal128 to flat so
        // fused_decimal and vectorized decimal arithmetic kernels stay on their dense fast path.
        Vector::Flat(FlatVector::Utf8 { .. }) => std::mem::size_of::<goose_vector::StringView>(),
        _ => 0,
    };
    if flat_width > 0 && dict_vec.len() < indices.len() {
        let mut bytes = indices.len().saturating_mul(std::mem::size_of::<u32>());
        dict_vec.visit_allocations(&mut |_, size| bytes = bytes.saturating_add(size));
        if bytes <= indices.len().saturating_mul(flat_width) {
            return Vector::Dictionary(DictionaryVector {
                indices,
                values: Arc::clone(dict_vec),
                nulls,
            });
        }
    }
    let codes = indices.as_slice();
    match dict_vec.as_ref() {
        Vector::Flat(FlatVector::Int32 { values, .. }) => {
            let d = values.as_slice();
            let mut out = MutableBuffer::<i32>::with_capacity(codes.len());
            out.resize(codes.len(), 0);
            for (dst, &c) in out.as_mut_slice().iter_mut().zip(codes) {
                *dst = d[c as usize];
            }
            Vector::Flat(FlatVector::Int32 {
                values: out.freeze(),
                nulls,
            })
        }
        Vector::Flat(FlatVector::Int64 { values, .. }) => {
            let d = values.as_slice();
            let mut out = MutableBuffer::<i64>::with_capacity(codes.len());
            out.resize(codes.len(), 0);
            for (dst, &c) in out.as_mut_slice().iter_mut().zip(codes) {
                *dst = d[c as usize];
            }
            Vector::Flat(FlatVector::Int64 {
                values: out.freeze(),
                nulls,
            })
        }
        Vector::Flat(FlatVector::Date32 { values, .. }) => {
            let d = values.as_slice();
            let mut out = MutableBuffer::<i32>::with_capacity(codes.len());
            out.resize(codes.len(), 0);
            for (dst, &c) in out.as_mut_slice().iter_mut().zip(codes) {
                *dst = d[c as usize];
            }
            Vector::Flat(FlatVector::Date32 {
                values: out.freeze(),
                nulls,
            })
        }
        Vector::Flat(FlatVector::Decimal128 {
            values,
            precision,
            scale,
            ..
        }) => {
            let d = values.as_slice();
            let mut out = MutableBuffer::<i128>::with_capacity(codes.len());
            out.resize(codes.len(), 0);
            for (dst, &c) in out.as_mut_slice().iter_mut().zip(codes) {
                *dst = d[c as usize];
            }
            Vector::Flat(FlatVector::Decimal128 {
                values: out.freeze(),
                precision: *precision,
                scale: *scale,
                nulls,
            })
        }
        _ => Vector::Flat(
            Vector::Dictionary(DictionaryVector {
                indices,
                values: Arc::clone(dict_vec),
                nulls,
            })
            .to_flat(),
        ),
    }
}
