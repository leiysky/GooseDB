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

//! Zero-copy 64-byte-aligned columnar frame format (`GooseFrame`).
//!
//! Layout:
//! ```text
//! [Header: 64 bytes (32B fields + 32B zero padding)]
//! [Metadata: meta_len bytes + zero padding to 64B boundary]
//! [Body: body_len bytes, every non-empty buffer starts at offset % 64 == 0]
//! ```
//!
//! When mounted from an [`AlignedSlab`] (e.g., directly after `lz4_flex::block::decompress_into`
//! or wire framing), all primitive buffers, bitmaps, `Variant` slices/arenas, `Dictionary`
//! indices, and out-of-line `Utf8` string payloads reference the shared slab with zero payload
//! copy and full 64-byte SIMD alignment (`as_ptr() as usize % 64 == 0`).

use std::sync::Arc;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use crate::batch::RowVector;
use crate::bitmap::Bitmap;
use crate::buffer::AlignedBuffer;
use crate::buffer::AlignedSlab;
use crate::buffer::MutableAlignedSlab;
use crate::buffer::MutableBuffer;
use crate::buffer::CACHE_LINE_ALIGN;
use crate::error::VectorError;
use crate::vector::BinaryView;
use crate::vector::DictionaryVector;
use crate::vector::FlatVector;
use crate::vector::StringBuffer;
use crate::vector::StringView;
use crate::vector::VariantSlice;
use crate::vector::Vector;

pub const GOOSE_FRAME_MAGIC: [u8; 4] = *b"GSF1";
pub const GOOSE_FRAME_VERSION: u16 = 1;
pub const GOOSE_FRAME_HEADER_LEN: usize = 64;

const MAX_FRAME_ROWS: usize = 4_194_304;
const MAX_FRAME_LOGICAL_BYTES: usize = crate::serialize::MAX_DECOMPRESSED_CHUNK_BYTES;

const COL_ENC_NULL: u8 = 0;
const COL_ENC_FLAT: u8 = 1;
const COL_ENC_CONSTANT: u8 = 2;
const COL_ENC_DICTIONARY: u8 = 3;

#[cfg(not(target_endian = "little"))]
compile_error!("GooseFrame assumes a little-endian host");

/// Sealed marker for little-endian plain-old-data primitives with no padding bytes.
///
/// # Safety
/// Every bit pattern must be valid and the type must have no uninitialized padding bytes.
unsafe trait Pod: Copy + Default + Send + Sync + 'static {}

unsafe impl Pod for u8 {}
unsafe impl Pod for i8 {}
unsafe impl Pod for i16 {}
unsafe impl Pod for u16 {}
unsafe impl Pod for i32 {}
unsafe impl Pod for i64 {}
unsafe impl Pod for i128 {}
unsafe impl Pod for u32 {}
unsafe impl Pod for u64 {}
unsafe impl Pod for f32 {}
unsafe impl Pod for f64 {}
unsafe impl Pod for VariantSlice {}

#[inline]
fn align_up_64(n: usize) -> usize {
    (n + (CACHE_LINE_ALIGN - 1)) & !(CACHE_LINE_ALIGN - 1)
}

#[derive(Debug, Clone, Copy)]
struct BufferDesc {
    offset: u64,
    byte_len: u64,
}

fn write_u8(buf: &mut Vec<u8>, v: u8) {
    buf.push(v);
}

fn write_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn write_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn checked_u32(len: usize) -> exn::Result<u32, VectorError> {
    u32::try_from(len)
        .map_err(|_| VectorError::overflow("GooseFrame field length exceeds u32::MAX").into())
}

fn write_str(buf: &mut Vec<u8>, s: &str) -> exn::Result<(), VectorError> {
    write_u32(buf, checked_u32(s.len())?);
    buf.extend_from_slice(s.as_bytes());
    Ok(())
}

fn write_buf_desc(buf: &mut Vec<u8>, desc: BufferDesc) {
    write_u64(buf, desc.offset);
    write_u64(buf, desc.byte_len);
}

fn read_u8(data: &[u8], pos: &mut usize) -> exn::Result<u8, VectorError> {
    if *pos >= data.len() {
        exn::bail!(VectorError::data_corruption(
            "Unexpected EOF reading u8 in GooseFrame"
        ));
    }
    let v = data[*pos];
    *pos += 1;
    Ok(v)
}

fn read_u16(data: &[u8], pos: &mut usize) -> exn::Result<u16, VectorError> {
    if *pos + 2 > data.len() {
        exn::bail!(VectorError::data_corruption(
            "Unexpected EOF reading u16 in GooseFrame"
        ));
    }
    let v = u16::from_le_bytes(data[*pos..*pos + 2].try_into().unwrap());
    *pos += 2;
    Ok(v)
}

fn read_u32(data: &[u8], pos: &mut usize) -> exn::Result<u32, VectorError> {
    if *pos + 4 > data.len() {
        exn::bail!(VectorError::data_corruption(
            "Unexpected EOF reading u32 in GooseFrame"
        ));
    }
    let v = u32::from_le_bytes(data[*pos..*pos + 4].try_into().unwrap());
    *pos += 4;
    Ok(v)
}

fn read_u64(data: &[u8], pos: &mut usize) -> exn::Result<u64, VectorError> {
    if *pos + 8 > data.len() {
        exn::bail!(VectorError::data_corruption(
            "Unexpected EOF reading u64 in GooseFrame"
        ));
    }
    let v = u64::from_le_bytes(data[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    Ok(v)
}

fn read_bytes<'a>(
    data: &'a [u8],
    pos: &mut usize,
    len: usize,
) -> exn::Result<&'a [u8], VectorError> {
    if len > data.len() - *pos {
        exn::bail!(VectorError::data_corruption(
            "Unexpected EOF reading bytes in GooseFrame"
        ));
    }
    let slice = &data[*pos..*pos + len];
    *pos += len;
    Ok(slice)
}

fn read_str(data: &[u8], pos: &mut usize) -> exn::Result<String, VectorError> {
    let len = read_u32(data, pos)? as usize;
    let bytes = read_bytes(data, pos, len)?;
    String::from_utf8(bytes.to_vec())
        .map_err(|e| VectorError::data_corruption(format!("Invalid UTF-8 in GooseFrame: {e}")))
        .map_err(Into::into)
}

fn read_buf_desc(data: &[u8], pos: &mut usize) -> exn::Result<BufferDesc, VectorError> {
    let offset = read_u64(data, pos)?;
    let byte_len = read_u64(data, pos)?;
    Ok(BufferDesc { offset, byte_len })
}

fn encode_datatype(buf: &mut Vec<u8>, dt: &DataType) {
    let tag = match dt {
        DataType::Boolean => 0,
        DataType::Int32 => 1,
        DataType::Int64 => 2,
        DataType::Float32 => 3,
        DataType::Float64 => 4,
        DataType::Utf8 => 5,
        DataType::Date32 => 6,
        DataType::TimestampMicros => 7,
        DataType::Null => 8,
        DataType::Decimal(p, s) => {
            buf.extend_from_slice(&[9, *p, *s as u8]);
            return;
        }
        DataType::Variant => 10,
        DataType::Int8 => 11,
        DataType::Int16 => 12,
        DataType::UInt8 => 13,
        DataType::UInt16 => 14,
        DataType::UInt32 => 15,
        DataType::UInt64 => 16,
        DataType::Binary => 17,
    };
    write_u8(buf, tag);
}

fn decode_datatype(data: &[u8], pos: &mut usize) -> exn::Result<DataType, VectorError> {
    match read_u8(data, pos)? {
        0 => Ok(DataType::Boolean),
        1 => Ok(DataType::Int32),
        2 => Ok(DataType::Int64),
        3 => Ok(DataType::Float32),
        4 => Ok(DataType::Float64),
        5 => Ok(DataType::Utf8),
        6 => Ok(DataType::Date32),
        7 => Ok(DataType::TimestampMicros),
        8 => Ok(DataType::Null),
        9 => {
            goose_ir::decimal::decimal_type(read_u8(data, pos)?.into(), read_u8(data, pos)?.into())
                .map_err(|e| VectorError::data_corruption(e.to_string()).into())
        }
        10 => Ok(DataType::Variant),
        11 => Ok(DataType::Int8),
        12 => Ok(DataType::Int16),
        13 => Ok(DataType::UInt8),
        14 => Ok(DataType::UInt16),
        15 => Ok(DataType::UInt32),
        16 => Ok(DataType::UInt64),
        17 => Ok(DataType::Binary),
        t => exn::bail!(VectorError::data_corruption(format!(
            "Unknown DataType tag {t} in GooseFrame"
        ))),
    }
}

fn encode_schema(buf: &mut Vec<u8>, schema: &Schema) -> exn::Result<(), VectorError> {
    write_u32(buf, checked_u32(schema.len())?);
    for field in &schema.fields {
        write_str(buf, &field.name)?;
        encode_datatype(buf, &field.data_type);
        write_u8(buf, u8::from(field.nullable));
        match field.id {
            Some(id) => {
                write_u8(buf, 1);
                write_u32(buf, id.0);
            }
            None => write_u8(buf, 0),
        }
        match &field.qualifier {
            Some(q) => {
                write_u8(buf, 1);
                write_str(buf, q)?;
            }
            None => write_u8(buf, 0),
        }
    }
    Ok(())
}

fn decode_schema(data: &[u8], pos: &mut usize) -> exn::Result<Schema, VectorError> {
    let num_cols = read_u32(data, pos)? as usize;
    if num_cols > (data.len() - *pos) / 7 {
        exn::bail!(VectorError::data_corruption(
            "Invalid schema field count in GooseFrame"
        ));
    }
    let mut fields = Vec::with_capacity(num_cols);
    for _ in 0..num_cols {
        let name = read_str(data, pos)?;
        let data_type = decode_datatype(data, pos)?;
        let nullable = read_u8(data, pos)? != 0;
        let mut field = Field::new(name, data_type, nullable);
        if read_u8(data, pos)? != 0 {
            field = field.with_id(ColumnId(read_u32(data, pos)?));
        }
        if read_u8(data, pos)? != 0 {
            field = field.with_qualifier(read_str(data, pos)?);
        }
        fields.push(field);
    }
    Ok(Schema::new(fields))
}

#[derive(Default)]
struct BodyBuilder {
    bytes: Vec<u8>,
}

impl BodyBuilder {
    fn pad_to_64(&mut self) {
        let aligned = align_up_64(self.bytes.len());
        if aligned > self.bytes.len() {
            self.bytes.resize(aligned, 0);
        }
    }

    fn push_bytes(&mut self, raw: &[u8]) -> BufferDesc {
        if raw.is_empty() {
            return BufferDesc {
                offset: 0,
                byte_len: 0,
            };
        }
        self.pad_to_64();
        let offset = self.bytes.len() as u64;
        self.bytes.extend_from_slice(raw);
        BufferDesc {
            offset,
            byte_len: raw.len() as u64,
        }
    }

    fn push_pod_slice<T: Pod>(&mut self, slice: &[T]) -> BufferDesc {
        let byte_len = std::mem::size_of_val(slice);
        if byte_len == 0 {
            return BufferDesc {
                offset: 0,
                byte_len: 0,
            };
        }
        // SAFETY: `T: Pod` has no padding bytes and target is little-endian.
        let raw = unsafe { std::slice::from_raw_parts(slice.as_ptr().cast::<u8>(), byte_len) };
        self.push_bytes(raw)
    }

    fn push_bitmap(&mut self, bm: &Bitmap) -> BufferDesc {
        let words = bm.to_aligned_words();
        self.push_pod_slice(words.as_slice())
    }
}

// Null slots may contain stale views. Inspect only valid slots in both passes.
fn write_arena<'a, T>(
    meta: &mut Vec<u8>,
    body: &mut BodyBuilder,
    values: &'a [T],
    nulls: Option<&Bitmap>,
    kind: &str,
    len: impl Fn(&T) -> u32,
    bytes: impl Fn(&'a T) -> &'a [u8],
) -> exn::Result<(), VectorError> {
    let valid = |row| nulls.is_none_or(|bitmap| bitmap.is_set(row));
    let total = values
        .iter()
        .enumerate()
        .filter(|(row, _)| valid(*row))
        .try_fold(0u32, |total, (_, v)| total.checked_add(len(v)))
        .ok_or_else(|| {
            VectorError::overflow(format!("GooseFrame {kind} arena exceeds 32-bit size limit"))
        })?;
    let mut slices = Vec::with_capacity(values.len());
    let mut arena = Vec::with_capacity(total as usize);
    for (row, v) in values.iter().enumerate() {
        if valid(row) {
            slices.push(VariantSlice {
                offset: checked_u32(arena.len())?,
                len: len(v),
            });
            arena.extend_from_slice(bytes(v));
        } else {
            slices.push(VariantSlice::default());
        }
    }
    write_buf_desc(meta, body.push_pod_slice(&slices));
    write_buf_desc(meta, body.push_bytes(&arena));
    Ok(())
}

fn encode_flat_meta_and_body(
    meta: &mut Vec<u8>,
    body: &mut BodyBuilder,
    flat: &FlatVector,
) -> exn::Result<(), VectorError> {
    match flat.nulls() {
        None => write_u8(meta, 0),
        Some(n) => {
            write_u8(meta, 1);
            let desc = body.push_bitmap(n);
            write_buf_desc(meta, desc);
        }
    }
    crate::match_primitive_types!(|Kind, Prim|
        match flat {
            #(FlatVector::Kind { values, .. } => write_buf_desc(meta, body.push_pod_slice(values.as_slice())),)*
            FlatVector::Boolean { values, .. } => write_buf_desc(meta, body.push_bitmap(values)),
            FlatVector::Decimal128 { values, .. } => write_buf_desc(meta, body.push_pod_slice(values.as_slice())),
            FlatVector::Utf8 { views, buffers, nulls } => write_arena(
                meta, body, views.as_slice(), nulls.as_ref(), "UTF-8", |v| v.len, |v| v.as_bytes(buffers),
            )?,
            FlatVector::Binary { views, buffers, nulls } => write_arena(
                meta, body, views.as_slice(), nulls.as_ref(), "Binary", |v| v.0.len, |v| v.0.as_bytes(buffers),
            )?,
            FlatVector::Variant { slices, arena, nulls } => write_arena(
                meta, body, slices.as_slice(), nulls.as_ref(), "Variant", |v| v.len, |v| v.as_bytes(arena.as_slice()),
            )?,
        }
    );
    Ok(())
}

/// The proved-ASCII prefix has no interior UTF-8 code-point boundaries to reject.
/// Validate the remainder starting at the first block containing a non-ASCII byte.
fn unicode_suffix(bytes: &[u8]) -> exn::Result<Option<(usize, &str)>, VectorError> {
    const BLOCK: usize = 4096;
    let Some(block) = bytes.chunks(BLOCK).position(|chunk| !chunk.is_ascii()) else {
        return Ok(None);
    };
    let prefix = block * BLOCK;
    let suffix = std::str::from_utf8(&bytes[prefix..]).map_err(|e| {
        VectorError::data_corruption(format!("Invalid UTF-8 slab in GooseFrame: {e}"))
    })?;
    Ok(Some((prefix, suffix)))
}

struct BodyMount<'a> {
    slab: &'a AlignedSlab,
    body_start: usize,
    body_len: usize,
    last_end: usize,
    validate_untrusted: bool,
    logical_bytes_left: usize,
    variant_bytes_left: usize,
}

impl<'a> BodyMount<'a> {
    fn charge_logical_bytes(&mut self, bytes: usize, rows: usize) -> exn::Result<(), VectorError> {
        if self.validate_untrusted {
            self.logical_bytes_left = self
                .logical_bytes_left
                .checked_sub(bytes.saturating_mul(rows))
                .ok_or_else(|| {
                    VectorError::data_corruption("GooseFrame exceeds logical byte limit")
                })?;
        }
        Ok(())
    }

    fn claim_region(
        &mut self,
        desc: BufferDesc,
        expected_bytes: Option<usize>,
    ) -> exn::Result<(usize, usize), VectorError> {
        let byte_len = usize::try_from(desc.byte_len)
            .map_err(|_| VectorError::data_corruption("GooseFrame buffer length overflow"))?;
        if let Some(exp) = expected_bytes {
            if byte_len != exp {
                exn::bail!(VectorError::data_corruption(format!(
                    "GooseFrame buffer byte_len {byte_len} != expected {exp}"
                )));
            }
        }
        if byte_len == 0 {
            if desc.offset != 0 {
                exn::bail!(VectorError::data_corruption(
                    "GooseFrame empty buffer has non-zero offset"
                ));
            }
            return Ok((self.body_start, 0));
        }
        let offset = usize::try_from(desc.offset)
            .map_err(|_| VectorError::data_corruption("GooseFrame buffer offset overflow"))?;
        if offset % CACHE_LINE_ALIGN != 0 {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame buffer offset {offset} is not 64-byte aligned"
            )));
        }
        if offset < self.last_end {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame overlapping or out-of-order buffer offset {offset} < {}",
                self.last_end
            )));
        }
        let end = offset
            .checked_add(byte_len)
            .ok_or_else(|| VectorError::data_corruption("GooseFrame buffer end overflow"))?;
        if end > self.body_len {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame buffer [{offset}..{end}) exceeds body_len {}",
                self.body_len
            )));
        }
        self.last_end = end;
        Ok((self.body_start + offset, byte_len))
    }

    fn mount_pod<T: Pod>(
        &mut self,
        desc: BufferDesc,
        expected_len: usize,
    ) -> exn::Result<AlignedBuffer<T>, VectorError> {
        let exp_bytes = expected_len
            .checked_mul(std::mem::size_of::<T>())
            .ok_or_else(|| VectorError::data_corruption("GooseFrame element size overflow"))?;
        let (abs_offset, byte_len) = self.claim_region(desc, Some(exp_bytes))?;
        if byte_len == 0 {
            return Ok(AlignedBuffer::empty());
        }
        // SAFETY: `T: Pod` accepts every bit pattern, `abs_offset % 64 == 0`, and
        // `[abs_offset..abs_offset + byte_len)` is bounds-checked inside `self.slab`.
        Ok(unsafe { AlignedBuffer::<T>::from_shared_slab(self.slab, abs_offset, expected_len) })
    }

    fn mount_bitmap(
        &mut self,
        desc: BufferDesc,
        bit_len: usize,
    ) -> exn::Result<Bitmap, VectorError> {
        let num_words = bit_len.div_ceil(64);
        let words = self.mount_pod::<u64>(desc, num_words)?;
        Ok(Bitmap::from_raw_words(words, bit_len))
    }

    fn mount_flat(
        &mut self,
        meta: &[u8],
        pos: &mut usize,
        dt: &DataType,
        num_rows: usize,
        payload_repetitions: usize,
    ) -> exn::Result<FlatVector, VectorError> {
        let has_nulls = read_u8(meta, pos)?;
        let nulls = match has_nulls {
            0 => None,
            1 => {
                let desc = read_buf_desc(meta, pos)?;
                Some(self.mount_bitmap(desc, num_rows)?)
            }
            v => exn::bail!(VectorError::data_corruption(format!(
                "Invalid has_nulls tag {v} in GooseFrame"
            ))),
        };
        macro_rules! mount_values {
            ($kind:ident) => {
                FlatVector::$kind {
                    values: self.mount_pod(read_buf_desc(meta, pos)?, num_rows)?,
                    nulls,
                }
            };
        }
        let flat = match dt {
            DataType::Boolean => {
                let desc = read_buf_desc(meta, pos)?;
                FlatVector::Boolean {
                    values: self.mount_bitmap(desc, num_rows)?,
                    nulls,
                    len: num_rows,
                }
            }
            DataType::Int8 => mount_values!(Int8),
            DataType::Int16 => mount_values!(Int16),
            DataType::Int32 => mount_values!(Int32),
            DataType::Int64 => mount_values!(Int64),
            DataType::UInt8 => mount_values!(UInt8),
            DataType::UInt16 => mount_values!(UInt16),
            DataType::UInt32 => mount_values!(UInt32),
            DataType::UInt64 => mount_values!(UInt64),
            DataType::Float32 => mount_values!(Float32),
            DataType::Float64 => mount_values!(Float64),
            DataType::Date32 => mount_values!(Date32),
            DataType::TimestampMicros => mount_values!(TimestampMicros),
            DataType::Decimal(p, s) => {
                let desc = read_buf_desc(meta, pos)?;
                let values = self.mount_pod::<i128>(desc, num_rows)?;
                if self.validate_untrusted {
                    for (row, v) in values.as_slice().iter().enumerate() {
                        if nulls.as_ref().is_none_or(|n| n.is_set(row)) {
                            goose_ir::decimal::checked(*v, *p, *s)
                                .map_err(|e| VectorError::data_corruption(e.to_string()))?;
                        }
                    }
                }
                FlatVector::Decimal128 {
                    values,
                    precision: *p,
                    scale: *s,
                    nulls,
                }
            }
            DataType::Utf8 | DataType::Binary => {
                let slices_desc = read_buf_desc(meta, pos)?;
                let data_desc = read_buf_desc(meta, pos)?;
                let slices = self.mount_pod::<VariantSlice>(slices_desc, num_rows)?;
                let (data_abs_offset, data_byte_len) = self.claim_region(data_desc, None)?;
                let data_bytes =
                    &self.slab.as_slice()[data_abs_offset..data_abs_offset + data_byte_len];
                let utf8 = if *dt == DataType::Utf8 {
                    unicode_suffix(data_bytes)?
                } else {
                    None
                };
                let mut views = MutableBuffer::with_capacity(num_rows);
                let mut external = false;
                for (i, sl) in slices.as_slice().iter().enumerate() {
                    if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                        views.push(StringView::default());
                        continue;
                    }
                    let start = sl.offset as usize;
                    let len = sl.len as usize;
                    let end = start.checked_add(len).ok_or_else(|| {
                        VectorError::data_corruption("UTF-8 slice overflow in GooseFrame")
                    })?;
                    if end > data_byte_len {
                        exn::bail!(VectorError::data_corruption(
                            "UTF-8 slice out of bounds in GooseFrame"
                        ));
                    }
                    if utf8.is_some_and(|(prefix, text)| {
                        !text.is_char_boundary(start.saturating_sub(prefix))
                            || !text.is_char_boundary(end.saturating_sub(prefix))
                    }) {
                        exn::bail!(VectorError::data_corruption(
                            "String length splits a UTF-8 character in GooseFrame"
                        ));
                    }
                    self.charge_logical_bytes(len, payload_repetitions)?;
                    let bytes = &data_bytes[start..end];
                    views.push(if len <= StringView::INLINE_MAX {
                        StringView::new_inline(bytes)
                    } else {
                        external = true;
                        StringView::try_new_out_of_line(bytes, 0, sl.offset)?
                    });
                }
                let buffers = if external {
                    let shared = AlignedBuffer::from_shared_slab_bytes(
                        self.slab,
                        data_abs_offset,
                        data_byte_len,
                    );
                    vec![StringBuffer::Aligned(shared)]
                } else {
                    Vec::new()
                };
                let buffers = Arc::new(buffers);
                if *dt == DataType::Binary {
                    let mut binary_views = MutableBuffer::with_capacity(num_rows);
                    for view in views.iter().copied() {
                        binary_views.push(BinaryView(view));
                    }
                    FlatVector::Binary {
                        views: binary_views.freeze(),
                        buffers,
                        nulls,
                    }
                } else {
                    FlatVector::Utf8 {
                        views: views.freeze(),
                        buffers,
                        nulls,
                    }
                }
            }
            DataType::Variant => {
                let slices_desc = read_buf_desc(meta, pos)?;
                let arena_desc = read_buf_desc(meta, pos)?;
                let slices = self.mount_pod::<VariantSlice>(slices_desc, num_rows)?;
                let (arena_abs_offset, arena_byte_len) = self.claim_region(arena_desc, None)?;
                let arena = AlignedBuffer::from_shared_slab_bytes(
                    self.slab,
                    arena_abs_offset,
                    arena_byte_len,
                );
                let arena_bytes = arena.as_slice();
                for (i, sl) in slices.as_slice().iter().enumerate() {
                    if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                        continue;
                    }
                    let start = sl.offset as usize;
                    let len = sl.len as usize;
                    let end = start.checked_add(len).ok_or_else(|| {
                        VectorError::data_corruption("Variant slice overflow in GooseFrame")
                    })?;
                    if end > arena_byte_len {
                        exn::bail!(VectorError::data_corruption(
                            "Variant slice out of bounds in GooseFrame"
                        ));
                    }
                    self.charge_logical_bytes(len, payload_repetitions)?;
                    if self.validate_untrusted {
                        self.variant_bytes_left =
                            self.variant_bytes_left.checked_sub(len).ok_or_else(|| {
                                VectorError::data_corruption(
                                    "GooseFrame exceeds Variant validation budget",
                                )
                            })?;
                        let vref = goose_ir::VariantRef::from_bytes(&arena_bytes[start..end])
                            .map_err(|e| {
                                VectorError::data_corruption(format!(
                                    "Invalid Variant payload in GooseFrame: {e}"
                                ))
                            })?;
                        vref.validate_deep().map_err(|e| {
                            VectorError::data_corruption(format!(
                                "Corrupt Variant payload in GooseFrame: {e}"
                            ))
                        })?;
                    }
                }
                FlatVector::Variant {
                    slices,
                    arena,
                    nulls,
                }
            }
            DataType::Null => exn::bail!(VectorError::data_corruption(
                "Unexpected DataType::Null in GooseFrame flat column"
            )),
        };
        Ok(flat)
    }
}

/// Zero-copy 64-byte-aligned columnar frame encoder/decoder.
pub struct GooseFrame;

impl GooseFrame {
    /// Conservative peak workspace for gathering columns, packing the aligned body,
    /// and copying the finished frame into an initially empty destination buffer.
    pub fn encode_workspace_bound(batch: &RowVector) -> usize {
        // Gathered values, packed variable-width columns, a growing body and
        // the destination frame can all coexist until the encoder returns.
        Self::encoded_size_bound(batch).saturating_mul(5)
    }

    /// Upper bound on the serialized frame including metadata and alignment.
    pub fn encoded_size_bound(batch: &RowVector) -> usize {
        fn flattened(
            column: &Vector,
            dt: &DataType,
            rows: usize,
            select: Option<&crate::bitmap::SelectivityVector>,
        ) -> usize {
            // The nominal widths include room for inline byte views. A gathered
            // dictionary may also own an index and null flag per output row.
            let descriptors = rows.saturating_mul(dt.nominal_byte_width().saturating_add(5));
            descriptors.saturating_add(column.payload_bytes_for(0..column.len(), select, rows))
        }

        let rows = batch.active_rows();
        let mut bytes = 2 * GOOSE_FRAME_HEADER_LEN;
        for (column, field) in batch.columns.iter().zip(&batch.schema.fields) {
            let width = match column.as_ref() {
                Vector::Constant(_) => flattened(column, &field.data_type, 1, None),
                Vector::Dictionary(d) if d.values.len() <= rows => {
                    flattened(&d.values, &field.data_type, d.values.len(), None)
                        .saturating_add(rows.saturating_mul(5))
                }
                _ => flattened(column, &field.data_type, rows, batch.selection.as_ref()),
            };
            // At most five aligned buffers and their descriptors per column.
            bytes = bytes
                .saturating_add(8 * CACHE_LINE_ALIGN)
                .saturating_add(field.name.len())
                .saturating_add(field.qualifier.as_deref().map_or(0, str::len))
                .saturating_add(width);
        }
        bytes
    }

    /// Encodes a [`RowVector`] into a single 64-byte-aligned `GooseFrame` byte buffer.
    pub fn encode_batch(batch: &RowVector) -> Vec<u8> {
        let mut out = Vec::new();
        Self::encode_batch_into(batch, &mut out);
        out
    }

    /// Encodes a [`RowVector`] directly into a 64-byte-aligned [`AlignedSlab`].
    pub fn encode_batch_aligned(batch: &RowVector) -> AlignedSlab {
        let bytes = Self::encode_batch(batch);
        MutableAlignedSlab::from_slice(&bytes).freeze()
    }

    /// Appends one complete `GooseFrame` encoding of `batch` into `out`.
    pub fn encode_batch_into(batch: &RowVector, out: &mut Vec<u8>) {
        Self::try_encode_batch_into(batch, out).expect("validated frame dimensions");
    }

    pub fn try_encode_batch_into(
        batch: &RowVector,
        out: &mut Vec<u8>,
    ) -> exn::Result<(), VectorError> {
        let rows = u32::try_from(batch.active_rows())
            .map_err(|_| VectorError::overflow("Frame row count exceeds u32"))?;
        let cols = u32::try_from(batch.schema.len())
            .map_err(|_| VectorError::overflow("Frame column count exceeds u32"))?;
        let compacted;
        let batch = if batch.selection.is_some() {
            compacted = batch.compact();
            &compacted
        } else {
            batch
        };
        let mut meta = Vec::new();
        let mut body = BodyBuilder::default();

        encode_schema(&mut meta, &batch.schema)?;
        for (col, field) in batch.columns.iter().zip(&batch.schema.fields) {
            if field.data_type == DataType::Null {
                write_u8(&mut meta, COL_ENC_NULL);
                continue;
            }
            match col.as_ref() {
                Vector::Constant(c) => {
                    write_u8(&mut meta, COL_ENC_CONSTANT);
                    let one = Vector::new_constant(c.value.clone(), 1).try_to_flat()?;
                    encode_flat_meta_and_body(&mut meta, &mut body, &one)?;
                }
                Vector::Dictionary(d) if d.values.len() <= batch.num_rows => {
                    write_u8(&mut meta, COL_ENC_DICTIONARY);
                    write_u32(&mut meta, checked_u32(d.values.len())?);
                    encode_flat_meta_and_body(&mut meta, &mut body, &d.values.try_to_flat()?)?;
                    let normalized;
                    let indices = if let Some(valid) = &d.nulls {
                        normalized = d
                            .indices
                            .iter()
                            .enumerate()
                            .map(|(row, &index)| if valid.is_set(row) { index } else { 0 })
                            .collect::<Vec<_>>();
                        &normalized
                    } else {
                        d.indices.as_slice()
                    };
                    let idx_desc = body.push_pod_slice(indices);
                    write_buf_desc(&mut meta, idx_desc);
                    match &d.nulls {
                        None => write_u8(&mut meta, 0),
                        Some(n) => {
                            write_u8(&mut meta, 1);
                            let n_desc = body.push_bitmap(n);
                            write_buf_desc(&mut meta, n_desc);
                        }
                    }
                }
                _ => {
                    write_u8(&mut meta, COL_ENC_FLAT);
                    encode_flat_meta_and_body(&mut meta, &mut body, &col.try_to_flat()?)?;
                }
            }
        }

        let meta_len = meta.len();
        let meta_len_wire = u32::try_from(meta_len)
            .map_err(|_| VectorError::overflow("Frame metadata exceeds u32"))?;
        let padded_meta_len = align_up_64(meta_len);
        let body_len = body.bytes.len();
        let total_len = GOOSE_FRAME_HEADER_LEN + padded_meta_len + body_len;

        let start = out.len();
        out.reserve(total_len);
        out.extend_from_slice(&GOOSE_FRAME_MAGIC);
        out.extend_from_slice(&GOOSE_FRAME_VERSION.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // flags
        out.extend_from_slice(&rows.to_le_bytes());
        out.extend_from_slice(&cols.to_le_bytes());
        out.extend_from_slice(&meta_len_wire.to_le_bytes());
        out.extend_from_slice(&(body_len as u64).to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes()); // reserved
        out.resize(start + GOOSE_FRAME_HEADER_LEN, 0);
        out.extend_from_slice(&meta);
        out.resize(start + GOOSE_FRAME_HEADER_LEN + padded_meta_len, 0);
        out.extend_from_slice(&body.bytes);
        Ok(())
    }

    /// Zero-copy mounts a [`RowVector`] from a 64-byte-aligned [`AlignedSlab`] with full untrusted
    /// validation (schema, alignment, bounds, non-overlap, UTF-8 boundaries, Decimal bounds,
    /// dictionary domain, and deep Variant validation).
    pub fn mount_slab(slab: AlignedSlab) -> exn::Result<RowVector, VectorError> {
        Self::mount_slab_inner(&slab, None, true)
    }

    /// Zero-copy mounts a [`RowVector`] from a CRC32-verified local spill [`AlignedSlab`],
    /// preserving all structural, alignment, UTF-8 boundary, and dictionary-domain checks while
    /// skipping redundant deep recursive `VariantRef::validate_deep` traversals. Writer-origin
    /// views and a valid compression checksum alone do not certify the text payload.
    pub fn mount_slab_trusted(slab: AlignedSlab) -> exn::Result<RowVector, VectorError> {
        Self::mount_slab_inner(&slab, None, false)
    }

    /// Zero-copy mounts a [`RowVector`] while optionally reusing a shared `Arc<Schema>` when the
    /// frame's decoded schema matches.
    pub fn mount_slab_with_schema(
        slab: AlignedSlab,
        shared_schema: Option<&Arc<Schema>>,
    ) -> exn::Result<RowVector, VectorError> {
        Self::mount_slab_inner(&slab, shared_schema, true)
    }

    fn mount_slab_inner(
        slab: &AlignedSlab,
        shared_schema: Option<&Arc<Schema>>,
        validate_untrusted: bool,
    ) -> exn::Result<RowVector, VectorError> {
        let bytes = slab.as_slice();
        if bytes.len() < GOOSE_FRAME_HEADER_LEN {
            exn::bail!(VectorError::data_corruption(format!(
                "Truncated GooseFrame header: {} < {GOOSE_FRAME_HEADER_LEN}",
                bytes.len()
            )));
        }
        if bytes[0..4] != GOOSE_FRAME_MAGIC {
            exn::bail!(VectorError::data_corruption(
                "Invalid GooseFrame magic bytes"
            ));
        }
        let mut hpos = 4usize;
        let version = read_u16(bytes, &mut hpos)?;
        if version != GOOSE_FRAME_VERSION {
            exn::bail!(VectorError::data_corruption(format!(
                "Unsupported GooseFrame version {version}"
            )));
        }
        let flags = read_u16(bytes, &mut hpos)?;
        if flags != 0 {
            exn::bail!(VectorError::data_corruption(format!(
                "Unsupported GooseFrame flags {flags:#x}"
            )));
        }
        let num_rows = read_u32(bytes, &mut hpos)? as usize;
        if validate_untrusted && num_rows > MAX_FRAME_ROWS {
            exn::bail!(VectorError::data_corruption("GooseFrame exceeds row limit"));
        }
        let num_cols = read_u32(bytes, &mut hpos)? as usize;
        let meta_len = read_u32(bytes, &mut hpos)? as usize;
        let body_len = usize::try_from(read_u64(bytes, &mut hpos)?)
            .map_err(|_| VectorError::data_corruption("GooseFrame body_len overflow"))?;
        let reserved = read_u32(bytes, &mut hpos)?;
        if reserved != 0 {
            exn::bail!(VectorError::data_corruption(
                "Non-zero reserved field in GooseFrame header"
            ));
        }
        let padded_meta_len = align_up_64(meta_len);
        let body_start = GOOSE_FRAME_HEADER_LEN
            .checked_add(padded_meta_len)
            .ok_or_else(|| VectorError::data_corruption("GooseFrame metadata length overflow"))?;
        let expected_total = body_start
            .checked_add(body_len)
            .ok_or_else(|| VectorError::data_corruption("GooseFrame total length overflow"))?;
        if bytes.len() != expected_total {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame length {} != expected {expected_total}",
                bytes.len()
            )));
        }

        let meta = &bytes[GOOSE_FRAME_HEADER_LEN..GOOSE_FRAME_HEADER_LEN + meta_len];
        let mut mpos = 0usize;
        let decoded_schema = decode_schema(meta, &mut mpos)?;
        if decoded_schema.len() != num_cols {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame schema column count {} != header num_cols {num_cols}",
                decoded_schema.len()
            )));
        }
        let schema = match shared_schema {
            Some(existing) if existing.as_ref() == &decoded_schema => Arc::clone(existing),
            _ => Arc::new(decoded_schema),
        };

        let mut mount = BodyMount {
            slab,
            body_start,
            body_len,
            last_end: 0,
            validate_untrusted,
            logical_bytes_left: MAX_FRAME_LOGICAL_BYTES,
            variant_bytes_left: MAX_FRAME_LOGICAL_BYTES,
        };

        let mut cols = Vec::with_capacity(num_cols);
        for field in &schema.fields {
            let dt = &field.data_type;
            mount.charge_logical_bytes(dt.nominal_byte_width(), num_rows)?;
            let enc = read_u8(meta, &mut mpos)?;
            let col = match enc {
                COL_ENC_NULL => {
                    if *dt != DataType::Null {
                        exn::bail!(VectorError::data_corruption(
                            "Null column encoding used for non-Null DataType in GooseFrame"
                        ));
                    }
                    Vector::new_null(DataType::Null, num_rows)
                }
                COL_ENC_FLAT => Vector::Flat(mount.mount_flat(meta, &mut mpos, dt, num_rows, 1)?),
                COL_ENC_CONSTANT => {
                    let single = mount.mount_flat(meta, &mut mpos, dt, 1, num_rows)?;
                    Vector::new_constant(single.get_scalar(0), num_rows)
                }
                COL_ENC_DICTIONARY => {
                    let dict_len = read_u32(meta, &mut mpos)? as usize;
                    if dict_len > num_rows {
                        exn::bail!(VectorError::data_corruption(
                            "Dictionary exceeds chunk row count"
                        ));
                    }
                    let values = mount.mount_flat(meta, &mut mpos, dt, dict_len, 0)?;
                    let idx_desc = read_buf_desc(meta, &mut mpos)?;
                    let indices = mount.mount_pod::<u32>(idx_desc, num_rows)?;
                    let has_nulls = read_u8(meta, &mut mpos)?;
                    let nulls = match has_nulls {
                        0 => None,
                        1 => {
                            let n_desc = read_buf_desc(meta, &mut mpos)?;
                            Some(mount.mount_bitmap(n_desc, num_rows)?)
                        }
                        v => exn::bail!(VectorError::data_corruption(format!(
                            "Invalid dictionary has_nulls tag {v} in GooseFrame"
                        ))),
                    };
                    if dict_len == 0
                        && num_rows != 0
                        && nulls.as_ref().is_some_and(|v| !v.any_set())
                    {
                        Vector::new_null(dt.clone(), num_rows)
                    } else {
                        for (row, &index) in indices.iter().enumerate() {
                            if nulls.as_ref().is_some_and(|valid| !valid.is_set(row)) {
                                continue;
                            }
                            let index = index as usize;
                            if index >= dict_len {
                                exn::bail!(VectorError::data_corruption(
                                    "Dictionary key outside value domain"
                                ));
                            }
                            if validate_untrusted
                                && dt.is_variable_width()
                                && !values.is_null(index)
                            {
                                let len = match &values {
                                    FlatVector::Utf8 { views, .. } => views[index].len,
                                    FlatVector::Binary { views, .. } => views[index].0.len,
                                    FlatVector::Variant { slices, .. } => slices[index].len,
                                    _ => unreachable!("variable-width dictionary datatype"),
                                };
                                mount.charge_logical_bytes(len as usize, 1)?;
                            }
                        }
                        Vector::Dictionary(DictionaryVector {
                            values: Arc::new(Vector::Flat(values)),
                            indices,
                            nulls,
                        })
                    }
                }
                other => exn::bail!(VectorError::data_corruption(format!(
                    "Unknown column encoding {other} in GooseFrame"
                ))),
            };
            cols.push(Arc::new(col));
        }

        if mpos != meta.len() {
            exn::bail!(VectorError::data_corruption(
                "Trailing metadata bytes in GooseFrame"
            ));
        }

        RowVector::new_with_rows(schema, cols, num_rows)
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::ScalarValue;

    use super::*;

    #[test]
    fn frame_materialization_budget_counts_width_and_repetitions() {
        let slab = AlignedSlab::from_slice(&[]);
        let mut mount = BodyMount {
            slab: &slab,
            body_start: 0,
            body_len: 0,
            last_end: 0,
            validate_untrusted: true,
            logical_bytes_left: 128,
            variant_bytes_left: 128,
        };
        mount.charge_logical_bytes(24, 4).unwrap();
        mount.charge_logical_bytes(8, 4).unwrap();
        assert_eq!(mount.logical_bytes_left, 0);
        assert!(mount.charge_logical_bytes(1, 1).is_err());
    }

    #[test]
    fn local_and_public_mounts_validate_utf8_after_ascii_prefixes() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let column = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("a".repeat(4096) + "wx"),
                ScalarValue::Utf8("yz".into()),
            ],
        )
        .unwrap();
        let batch = RowVector::new(schema, vec![Arc::new(column)]).unwrap();
        let encoded = GooseFrame::encode_batch(&batch);
        let start = encoded.windows(4).position(|part| part == b"wxyz").unwrap();
        for pair in [[0xc3, 0xa9], [0xff, 0x80]] {
            let mut bytes = encoded.clone();
            bytes[start + 1..start + 3].copy_from_slice(&pair);
            let slab = AlignedSlab::from_slice(&bytes);
            assert!(GooseFrame::mount_slab(slab.clone()).is_err());
            assert!(GooseFrame::mount_slab_trusted(slab).is_err());
        }
        assert!(unicode_suffix(&vec![b'x'; 12000]).unwrap().is_none());
    }

    #[test]
    fn untrusted_mount_rejects_variant_decimal_scale_outside_range() {
        // Distinct coefficient bytes locate the scale byte that precedes them in the payload.
        const COEFFICIENT: i128 = 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff;
        for nested in [false, true] {
            let mut builder = goose_ir::VariantBuilder::new();
            if nested {
                builder.begin_array();
            }
            builder.add_decimal128(COEFFICIENT, 2);
            if nested {
                builder.end_array().unwrap();
            }
            let value = builder.finish().unwrap();
            let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Variant, false)]));
            let column =
                Vector::from_scalars(&DataType::Variant, &[ScalarValue::Variant(value)]).unwrap();
            let batch = RowVector::new(schema, vec![Arc::new(column)]).unwrap();
            let encoded = GooseFrame::encode_batch(&batch);
            let at = encoded
                .windows(16)
                .position(|w| w == COEFFICIENT.to_le_bytes())
                .unwrap();
            GooseFrame::mount_slab(AlignedSlab::from_slice(&encoded)).unwrap();
            for scale in [-128i8, -1, 39, 127] {
                let mut bytes = encoded.clone();
                bytes[at - 1] = scale as u8;
                assert!(GooseFrame::mount_slab(AlignedSlab::from_slice(&bytes)).is_err());
            }
        }
    }

    #[test]
    fn zero_copy_mounts_all_types_with_64b_alignment_and_dedup_memory() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int64, true),
            Field::new("d", DataType::Decimal(12, 2), true),
            Field::new("s", DataType::Utf8, true),
            Field::new("v", DataType::Variant, true),
            Field::new("b", DataType::Boolean, true),
            Field::new("c", DataType::Int32, false),
            Field::new("dict", DataType::Utf8, true),
        ]));
        let i_col = Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Int64(30),
                ],
            )
            .unwrap(),
        );
        let d_col = Arc::new(
            Vector::from_scalars(
                &DataType::Decimal(12, 2),
                &[
                    ScalarValue::Decimal128(12345, 12, 2),
                    ScalarValue::Decimal128(-67890, 12, 2),
                    ScalarValue::Null(DataType::Decimal(12, 2)),
                ],
            )
            .unwrap(),
        );
        let s_col = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("short".into()),
                    ScalarValue::Utf8("this_is_a_zero_copy_out_of_line_utf8_payload_12345".into()),
                    ScalarValue::Null(DataType::Utf8),
                ],
            )
            .unwrap(),
        );
        let v0 = goose_ir::variant::parse_json(r#"{"k":[1,2,3],"s":"hello_variant"}"#).unwrap();
        let v2 = goose_ir::variant::parse_json(r#"{"nested":{"ok":true}}"#).unwrap();
        let v_col = Arc::new(
            Vector::from_scalars(
                &DataType::Variant,
                &[
                    ScalarValue::Variant(v0),
                    ScalarValue::Null(DataType::Variant),
                    ScalarValue::Variant(v2),
                ],
            )
            .unwrap(),
        );
        let b_col = Arc::new(
            Vector::from_scalars(
                &DataType::Boolean,
                &[
                    ScalarValue::Boolean(true),
                    ScalarValue::Boolean(false),
                    ScalarValue::Null(DataType::Boolean),
                ],
            )
            .unwrap(),
        );
        let c_col = Arc::new(Vector::new_constant(ScalarValue::Int32(99), 3));
        let dict_vals = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("dict_long_entry_alpha_0001".into()),
                    ScalarValue::Utf8("dict_long_entry_beta_0002".into()),
                ],
            )
            .unwrap(),
        );
        let dict_col = Arc::new(Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0u32, 1, 0]),
            values: dict_vals,
            nulls: Some(Bitmap::from_bools(&[true, false, true])),
        }));

        let batch = RowVector::new(
            schema,
            vec![i_col, d_col, s_col, v_col, b_col, c_col, dict_col],
        )
        .unwrap();
        let slab = GooseFrame::encode_batch_aligned(&batch);
        let slab_start = slab.as_ptr() as usize;
        let slab_end = slab_start + slab.len();
        assert_eq!(slab_start % CACHE_LINE_ALIGN, 0);

        let mounted = GooseFrame::mount_slab(slab).unwrap();
        assert_eq!(mounted, batch);

        let check_in_slab = |ptr: usize| {
            assert_eq!(ptr % CACHE_LINE_ALIGN, 0, "pointer must be 64B-aligned");
            assert!(
                ptr >= slab_start && ptr < slab_end,
                "pointer {ptr:#x} must lie inside slab [{slab_start:#x}..{slab_end:#x})"
            );
        };
        if let Vector::Flat(FlatVector::Int64 { values, .. }) = mounted.column(0).as_ref() {
            check_in_slab(values.as_ptr() as usize);
        } else {
            panic!("expected Int64");
        }
        if let Vector::Flat(FlatVector::Decimal128 { values, .. }) = mounted.column(1).as_ref() {
            check_in_slab(values.as_ptr() as usize);
        } else {
            panic!("expected Decimal128");
        }
        if let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = mounted.column(2).as_ref() {
            assert_eq!(buffers.len(), 1);
            check_in_slab(buffers[0].as_ptr() as usize);
        } else {
            panic!("expected Utf8");
        }
        if let Vector::Flat(FlatVector::Variant { slices, arena, .. }) = mounted.column(3).as_ref()
        {
            check_in_slab(slices.as_ptr() as usize);
            check_in_slab(arena.as_ptr() as usize);
        } else {
            panic!("expected Variant");
        }
        if let Vector::Dictionary(d) = mounted.column(6).as_ref() {
            check_in_slab(d.indices.as_ptr() as usize);
        } else {
            panic!("expected Dictionary");
        }
    }
}
