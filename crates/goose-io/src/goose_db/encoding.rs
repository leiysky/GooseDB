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

//! Column payload encodings used before block compression.

use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use exn::Result;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::GooseFrame;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use serde::Deserialize;
use serde::Serialize;

use super::codec::CodecChoice;
use super::codec::ColumnCodec;
use super::codec::PROBE_BYTES;
use crate::adaptive_encoder::EncoderProfile;
use crate::IoError;

const MINI_BLOCK_ROWS: usize = 128;
const MAX_DICTIONARY_VALUES: usize = 32_768;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ColumnEncoding {
    #[default]
    Frame,
    ForBitPack,
    DeltaBitPack,
    Rle,
    ByteStreamSplit,
}

impl ColumnEncoding {
    pub(super) fn as_u8(self) -> u8 {
        match self {
            Self::Frame => 0,
            Self::ForBitPack => 1,
            Self::DeltaBitPack => 2,
            Self::Rle => 3,
            Self::ByteStreamSplit => 4,
        }
    }

    pub(super) fn from_u8(v: u8) -> Result<Self, IoError> {
        Ok(match v {
            0 => Self::Frame,
            1 => Self::ForBitPack,
            2 => Self::DeltaBitPack,
            3 => Self::Rle,
            4 => Self::ByteStreamSplit,
            _ => exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose block encoding tag {v}"
            ))),
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum EncodingChoice {
    #[default]
    Auto,
    Plain,
    Frame,
    Dictionary,
    Physical(ColumnEncoding),
}

impl EncodingChoice {
    pub(super) fn parse(option: Option<&str>) -> Result<Self, IoError> {
        let name = option.unwrap_or("auto").trim().to_ascii_lowercase();
        Ok(match name.as_str() {
            "auto" => Self::Auto,
            "plain" => Self::Plain,
            "frame" => Self::Frame,
            "dictionary" => Self::Dictionary,
            "for" => Self::Physical(ColumnEncoding::ForBitPack),
            "delta" => Self::Physical(ColumnEncoding::DeltaBitPack),
            "rle" => Self::Physical(ColumnEncoding::Rle),
            "byte_stream_split" => Self::Physical(ColumnEncoding::ByteStreamSplit),
            _ => exn::bail!(IoError::invalid_sql(format!(
                "Unknown Goose encoding '{name}'"
            ))),
        })
    }

    pub(super) fn compatible(self, ty: &DataType) -> bool {
        match self {
            Self::Physical(enc) => enc.compatible(ty),
            Self::Dictionary => *ty != DataType::Null,
            Self::Auto | Self::Plain | Self::Frame => true,
        }
    }

    pub(super) fn encode(
        self,
        field: &Field,
        values: &Arc<Vector>,
        profile: EncoderProfile,
        codec: CodecChoice,
        logical_bytes: usize,
    ) -> Result<(ColumnEncoding, Vec<u8>), IoError> {
        if !self.compatible(&field.data_type) {
            exn::bail!(IoError::invalid_sql(format!(
                "Goose encoding {self:?} is incompatible with column '{}'",
                field.name
            )));
        }
        if let Self::Physical(encoding) = self {
            let payload = encoding.encode_physical(values, true)?.ok_or_else(|| {
                IoError::overflow(format!(
                    "Values in column '{}' exceed the range of Goose encoding {encoding:?}",
                    field.name
                ))
            })?;
            return Ok((encoding, payload));
        }
        let vector = match self {
            Self::Plain if field.data_type != DataType::Null => {
                Arc::new(Vector::Flat(values.to_flat()))
            }
            Self::Plain | Self::Frame => values.clone(),
            _ => normalize_frame(values, self == Self::Dictionary, logical_bytes)?,
        };
        let row = RowVector::new(
            Arc::new(Schema::new(vec![Field::new(
                &field.name,
                field.data_type.clone(),
                field.nullable,
            )])),
            vec![vector],
        )
        .map_err(IoError::from_vector)?;
        let mut payload = Vec::new();
        GooseFrame::encode_batch_into(&row, &mut payload);
        let mut selected = ColumnEncoding::Frame;
        if self != Self::Auto || matches!(row.column(0).as_ref(), Vector::Constant(_)) {
            return Ok((selected, payload));
        }
        let (candidates, target): (&[_], usize) = if profile == EncoderProfile::FastQuery {
            (
                &[ColumnEncoding::ForBitPack, ColumnEncoding::Rle],
                logical_bytes / 2,
            )
        } else {
            (
                &[
                    ColumnEncoding::ForBitPack,
                    ColumnEncoding::DeltaBitPack,
                    ColumnEncoding::Rle,
                ],
                payload.len() * 85 / 100,
            )
        };
        for &candidate in candidates {
            if let Some(bytes) = candidate.encode_physical(values, false)? {
                if bytes.len() <= target && bytes.len() < payload.len() {
                    payload = bytes;
                    selected = candidate;
                }
            }
        }
        let split_width = stream_bytes(&field.data_type).filter(|_| {
            profile != EncoderProfile::FastQuery
                && !matches!(codec, CodecChoice::Explicit(ColumnCodec::Uncompressed))
                && selected == ColumnEncoding::Frame
                && matches!(row.column(0).as_ref(), Vector::Flat(_))
        });
        if let Some(width) = split_width {
            // Encode the same sample rows in both layouts so the probe covers every byte lane.
            let sample_rows = values.len().min(PROBE_BYTES / (width + 1));
            let sample = row.slice(0, sample_rows);
            let mut frame = Vec::new();
            GooseFrame::encode_batch_into(&sample, &mut frame);
            let split = encode_streams(sample.column(0), width);
            let frame_size = codec.probe_size(&frame, &field.data_type)?;
            let split_size = codec.probe_size(&split, &field.data_type)?;
            if split_size * 100 <= frame_size * 85 {
                selected = ColumnEncoding::ByteStreamSplit;
                payload = if sample_rows == values.len() {
                    split
                } else {
                    encode_streams(values, width)
                };
            }
        }
        Ok((selected, payload))
    }
}

impl ColumnEncoding {
    pub(super) fn compatible(self, ty: &DataType) -> bool {
        use ColumnEncoding::*;
        match self {
            Frame => true,
            ForBitPack | DeltaBitPack => int_bytes(ty).is_some(),
            Rle => rle_bytes(ty).is_some() || matches!(ty, DataType::Utf8 | DataType::Binary),
            ByteStreamSplit => stream_bytes(ty).is_some(),
        }
    }

    fn encode_physical(self, vector: &Vector, explicit: bool) -> Result<Option<Vec<u8>>, IoError> {
        let ty = vector.data_type();
        if !self.compatible(&ty) {
            return Ok(None);
        }
        Ok(match self {
            Self::Frame => None,
            Self::ForBitPack => Some(encode_for(vector, int_bytes(&ty).unwrap())),
            Self::DeltaBitPack => encode_delta(vector, int_bytes(&ty).unwrap()),
            Self::Rle => encode_rle(vector, explicit)?,
            Self::ByteStreamSplit => Some(encode_streams(vector, stream_bytes(&ty).unwrap())),
        })
    }

    /// Parses the complete physical payload and returns a flat vector backed by aligned buffers.
    pub(super) fn decode_physical(
        self,
        payload: &[u8],
        ty: &DataType,
        rows: usize,
        logical_bytes: usize,
    ) -> Result<Vector, IoError> {
        if !(1..=super::stripe::MAX_STRIPE_ROWS).contains(&rows) || !self.compatible(ty) {
            exn::bail!(corrupt("Invalid Goose encoded column dimensions"));
        }
        // The catalog cannot claim a lower budget than the flat lanes the reader allocates.
        let mut required = fixed_bytes(ty, rows);
        let has_nulls = if self == Self::Rle {
            let mut has_nulls = false;
            for_each_run(payload, ty, rows, |n, bytes| {
                has_nulls |= bytes.is_none();
                if let Some(bytes) =
                    bytes.filter(|_| matches!(ty, DataType::Utf8 | DataType::Binary))
                {
                    if *ty == DataType::Utf8 {
                        std::str::from_utf8(bytes)
                            .map_err(|_| corrupt("Invalid UTF-8 in Goose RLE column"))?;
                    }
                    if bytes.len() > StringView::INLINE_MAX {
                        required = required.saturating_add(n.saturating_mul(bytes.len()));
                    }
                }
                Ok(())
            })?;
            has_nulls
        } else {
            payload.first() == Some(&1)
        };
        if has_nulls {
            required = required.saturating_add(rows.div_ceil(8));
        }
        if logical_bytes < required {
            exn::bail!(corrupt("Goose logical column length is too small"));
        }
        let flat = match self {
            Self::ForBitPack => decode_for(payload, ty, rows)?,
            Self::DeltaBitPack => decode_delta(payload, ty, rows)?,
            Self::Rle => decode_rle(payload, ty, rows)?,
            Self::ByteStreamSplit => decode_streams(payload, ty, rows)?,
            Self::Frame => exn::bail!(corrupt("Expected a physical Goose encoding")),
        };
        Ok(Vector::Flat(flat))
    }
}

fn corrupt(msg: &'static str) -> IoError {
    IoError::data_corruption(msg)
}

pub(super) fn fixed_bytes(ty: &DataType, rows: usize) -> usize {
    match ty {
        DataType::Null => 0,
        DataType::Boolean => rows.div_ceil(8),
        DataType::Int32 | DataType::Date32 | DataType::Float32 => rows.saturating_mul(4),
        DataType::Int64 | DataType::TimestampMicros | DataType::Float64 | DataType::Variant => {
            rows.saturating_mul(8)
        }
        DataType::Decimal(_, _) | DataType::Utf8 | DataType::Binary => rows.saturating_mul(16),
        DataType::Int8
        | DataType::Int16
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => rows.saturating_mul(ty.nominal_byte_width()),
    }
}

fn scalar_payload(value: &ScalarValue) -> usize {
    match value {
        ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => s.len(),
        ScalarValue::Binary(b) if b.len() > StringView::INLINE_MAX => b.len(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    }
}

pub(super) fn lane_payload(vector: &Vector, mut row: usize) -> usize {
    let mut src = vector;
    loop {
        match src {
            Vector::Constant(c) => return scalar_payload(&c.value),
            Vector::Dictionary(d) => {
                if d.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
                    return 0;
                }
                row = d.indices[row] as usize;
                src = &d.values;
            }
            Vector::Flat(FlatVector::Utf8 { views, nulls, .. })
                if nulls.as_ref().is_none_or(|n| n.is_set(row)) =>
            {
                return if views[row].is_inline() {
                    0
                } else {
                    views[row].len as usize
                };
            }
            Vector::Flat(FlatVector::Binary { views, nulls, .. })
                if nulls.as_ref().is_none_or(|n| n.is_set(row)) =>
            {
                let view = views[row].0;
                return if view.is_inline() {
                    0
                } else {
                    view.len as usize
                };
            }
            Vector::Flat(FlatVector::Variant { slices, nulls, .. })
                if nulls.as_ref().is_none_or(|n| n.is_set(row)) =>
            {
                return slices[row].len as usize;
            }
            Vector::Flat(_) => return 0,
        }
    }
}

fn identity_eq(a: &ScalarValue, b: &ScalarValue) -> bool {
    match (a, b) {
        (ScalarValue::Float32(a), ScalarValue::Float32(b)) => a.to_bits() == b.to_bits(),
        (ScalarValue::Float64(a), ScalarValue::Float64(b)) => a.to_bits() == b.to_bits(),
        (ScalarValue::Variant(a), ScalarValue::Variant(b)) => a.as_bytes() == b.as_bytes(),
        _ => a == b,
    }
}

#[derive(Eq)]
struct StorageKey(ScalarValue);

impl PartialEq for StorageKey {
    fn eq(&self, other: &Self) -> bool {
        identity_eq(&self.0, &other.0)
    }
}

impl Hash for StorageKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match &self.0 {
            ScalarValue::Float32(v) => v.to_bits().hash(state),
            ScalarValue::Float64(v) => v.to_bits().hash(state),
            ScalarValue::Variant(v) => v.as_bytes().hash(state),
            value => value.hash(state),
        }
    }
}

fn normalize_frame(
    values: &Arc<Vector>,
    force_dict: bool,
    logical_bytes: usize,
) -> Result<Arc<Vector>, IoError> {
    if matches!(values.as_ref(), Vector::Constant(_)) {
        return Ok(values.clone());
    }
    let len = values.len();
    let ty = values.data_type();
    let first = values.get_scalar(0);
    if (1..len).all(|i| identity_eq(&first, &values.get_scalar(i))) {
        return Ok(Arc::new(Vector::new_constant(first, len)));
    }
    if (!force_dict && len < 64)
        || !matches!(
            ty,
            DataType::Int64
                | DataType::TimestampMicros
                | DataType::Float64
                | DataType::Decimal(_, _)
                | DataType::Binary
                | DataType::Int8
                | DataType::Int16
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Utf8
                | DataType::Variant
        )
    {
        return Ok(values.clone());
    }
    if matches!(values.as_ref(), Vector::Dictionary(_)) {
        return Ok(values.clone());
    }
    let mut ids = MutableBuffer::with_capacity(len);
    let mut validity = values
        .may_have_nulls()
        .then(|| MutableBitmap::with_capacity(len));
    let mut distinct = goose_ir::hash::TableMap::default();
    let mut payload_size = 0usize;
    for i in 0..len {
        let value = values.get_scalar(i);
        let valid = !value.is_null();
        if let Some(bitmap) = &mut validity {
            bitmap.push(valid);
        }
        if !valid {
            ids.push(0);
            continue;
        }
        let count = distinct.len();
        let key = StorageKey(value);
        match distinct.entry(key) {
            std::collections::hash_map::Entry::Occupied(existing) => ids.push(*existing.get()),
            std::collections::hash_map::Entry::Vacant(next) => {
                let new_count = count + 1;
                payload_size += scalar_payload(&next.key().0);
                let total_bytes = payload_size + fixed_bytes(&ty, new_count) + 4 * len;
                if new_count > MAX_DICTIONARY_VALUES
                    || (!force_dict
                        && (new_count * 100 > len * 45 || total_bytes * 100 >= logical_bytes * 85))
                {
                    return Ok(values.clone());
                }
                next.insert(count as u32);
                ids.push(count as u32);
            }
        }
    }
    let mut slots = vec![ScalarValue::Null(ty.clone()); distinct.len()];
    for (key, id) in distinct {
        slots[id as usize] = key.0;
    }
    let dict = Vector::from_scalars(&ty, &slots).map_err(IoError::from_vector)?;
    Ok(Arc::new(Vector::Dictionary(DictionaryVector {
        indices: ids.freeze(),
        values: Arc::new(dict),
        nulls: validity.map(MutableBitmap::freeze),
    })))
}

/// Checked little-endian reads from a physical column payload.
struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], IoError> {
        let (left, rest) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| corrupt("Truncated Goose encoded column"))?;
        self.0 = rest;
        Ok(left)
    }

    fn byte(&mut self) -> Result<u8, IoError> {
        Ok(self.take(1)?[0])
    }

    fn end(self) -> Result<(), IoError> {
        if !self.0.is_empty() {
            exn::bail!(corrupt("Unexpected trailing bytes in Goose encoded column"));
        }
        Ok(())
    }
}

/// Writes a validity bitmap only when some row is NULL. The stripe writer charges bitmap bytes
/// to the column's logical size only for actual NULLs, and the reader requires them whenever
/// the bitmap is present, so an all-valid bitmap must not be written.
fn put_validity(out: &mut Vec<u8>, vector: &Vector) -> u8 {
    if !vector.may_have_nulls() || !(0..vector.len()).any(|row| vector.is_null(row)) {
        return 0;
    }
    for start in (0..vector.len()).step_by(8) {
        let mut mask = 0u8;
        for lane in 0..(vector.len() - start).min(8) {
            if !vector.is_null(start + lane) {
                mask |= 1 << lane;
            }
        }
        out.push(mask);
    }
    1
}

fn get_validity(input: &mut Input<'_>, flags: u8, rows: usize) -> Result<Option<Bitmap>, IoError> {
    match flags {
        0 => Ok(None),
        1 => {
            let bytes = input.take(rows.div_ceil(8))?;
            let mut bitmap = MutableBitmap::with_capacity(rows);
            for i in 0..rows {
                bitmap.push(bytes[i / 8] & (1 << (i % 8)) != 0);
            }
            Ok(Some(bitmap.freeze()))
        }
        _ => exn::bail!(corrupt("Invalid Goose encoded column flags")),
    }
}

fn int_bytes(ty: &DataType) -> Option<usize> {
    match ty {
        DataType::Date32 => Some(4),
        DataType::TimestampMicros => Some(8),
        ty if ty.is_integer() => Some(ty.nominal_byte_width()),
        _ => None,
    }
}

fn integer(vector: &Vector, row: usize) -> Option<i128> {
    let value = vector.get_scalar(row);
    match value {
        ScalarValue::Date32(v) => Some(i128::from(v)),
        ScalarValue::TimestampMicros(v) => Some(i128::from(v)),
        _ => value.as_integer(),
    }
}

fn get_int(input: &mut Input<'_>, ty: &DataType, size: usize) -> Result<i128, IoError> {
    let bytes = input.take(size)?;
    let signed =
        ty.is_signed_integer() || matches!(ty, DataType::Date32 | DataType::TimestampMicros);
    let fill = if signed && bytes[size - 1] & 0x80 != 0 {
        0xff
    } else {
        0
    };
    let mut raw = [fill; 16];
    raw[..size].copy_from_slice(bytes);
    Ok(i128::from_le_bytes(raw))
}

fn bit_width(value: u64) -> u8 {
    (u64::BITS - value.leading_zeros()) as u8
}

fn pack(out: &mut Vec<u8>, bits: u8, values: impl IntoIterator<Item = u64>) {
    if bits == 0 {
        return;
    }
    let mut word = 0u128;
    let mut occupied = 0;
    for value in values {
        word |= (value as u128) << occupied;
        occupied += u32::from(bits);
        while occupied >= 8 {
            out.push(word as u8);
            word >>= 8;
            occupied -= 8;
        }
    }
    if occupied > 0 {
        out.push(word as u8);
    }
}

fn unpack(
    input: &mut Input<'_>,
    bits: u8,
    rows: usize,
    max_bits: usize,
    mut visit: impl FnMut(u64) -> Result<(), IoError>,
) -> Result<(), IoError> {
    if usize::from(bits) > max_bits {
        exn::bail!(corrupt("Invalid Goose packed integer width"));
    }
    let bytes = input.take((rows * usize::from(bits)).div_ceil(8))?;
    // Eight narrow lanes occupy exactly `bits` bytes. Load each group once,
    // including a zero-padded final group for a partial stripe or delta block.
    if (1..=8).contains(&bits) {
        let mask = (1u64 << bits) - 1;
        for (group, chunk) in bytes.chunks(usize::from(bits)).enumerate() {
            let mut packed = [0; 8];
            packed[..chunk.len()].copy_from_slice(chunk);
            let mut word = u64::from_le_bytes(packed);
            for _ in 0..(rows - group * 8).min(8) {
                visit(word & mask)?;
                word >>= bits;
            }
        }
        return Ok(());
    }
    let mut bytes = bytes.iter();
    let mask = (1u128 << bits) - 1;
    let mut word = 0u128;
    let mut occupied = 0u32;
    for _ in 0..rows {
        while occupied < u32::from(bits) {
            word |= u128::from(
                *bytes
                    .next()
                    .ok_or_else(|| corrupt("Truncated Goose packed integer"))?,
            ) << occupied;
            occupied += 8;
        }
        visit((word & mask) as u64)?;
        word >>= bits;
        occupied -= u32::from(bits);
    }
    Ok(())
}

enum IntegerOutput {
    Other(DataType, Vec<ScalarValue>),
    Narrow(MutableBuffer<i32>),
    Wide(MutableBuffer<i64>),
}

impl IntegerOutput {
    fn new(rows: usize, ty: &DataType) -> Self {
        match ty {
            DataType::Int32 | DataType::Date32 => Self::Narrow(MutableBuffer::with_capacity(rows)),
            DataType::Int64 | DataType::TimestampMicros => {
                Self::Wide(MutableBuffer::with_capacity(rows))
            }
            _ => Self::Other(ty.clone(), Vec::with_capacity(rows)),
        }
    }

    fn push(&mut self, value: i128) -> Result<(), IoError> {
        match self {
            Self::Other(ty, values) => values.push(
                ScalarValue::from_integer(value, ty)
                    .map_err(|_| corrupt("Goose decoded integer out of range"))?,
            ),
            Self::Narrow(out) => out.push(
                i32::try_from(value).map_err(|_| corrupt("Goose decoded Int32 out of range"))?,
            ),
            Self::Wide(out) => out.push(
                i64::try_from(value).map_err(|_| corrupt("Goose decoded Int64 out of range"))?,
            ),
        }
        Ok(())
    }

    fn finish(self, ty: &DataType, nulls: Option<Bitmap>) -> FlatVector {
        match (self, ty) {
            (Self::Narrow(out), DataType::Int32) => FlatVector::Int32 {
                values: out.freeze(),
                nulls,
            },
            (Self::Narrow(out), DataType::Date32) => FlatVector::Date32 {
                values: out.freeze(),
                nulls,
            },
            (Self::Wide(out), DataType::Int64) => FlatVector::Int64 {
                values: out.freeze(),
                nulls,
            },
            (Self::Wide(out), DataType::TimestampMicros) => FlatVector::TimestampMicros {
                values: out.freeze(),
                nulls,
            },
            (Self::Other(dt, values), _) => Vector::from_scalars(&dt, &values)
                .expect("validated integer values")
                .to_flat()
                .with_validity(nulls),
            _ => unreachable!("checked Goose integer type"),
        }
    }
}

fn encode_for(vector: &Vector, size: usize) -> Vec<u8> {
    let mut range: Option<(i128, i128)> = None;
    for row in 0..vector.len() {
        if let Some(value) = integer(vector, row) {
            range = Some(range.map_or((value, value), |(min, max)| {
                (min.min(value), max.max(value))
            }));
        }
    }
    let (min, max) = range.unwrap_or((0, 0));
    let bits = bit_width((max - min) as u64);
    let mut out = vec![0, bits];
    out.extend_from_slice(&min.to_le_bytes()[..size]);
    out[0] = put_validity(&mut out, vector);
    pack(
        &mut out,
        bits,
        (0..vector.len()).map(|row| (integer(vector, row).unwrap_or(min) - min) as u64),
    );
    out
}

fn decode_for(src: &[u8], ty: &DataType, rows: usize) -> Result<FlatVector, IoError> {
    let size = int_bytes(ty).ok_or_else(|| corrupt("Invalid Goose FOR type"))?;
    let mut input = Input(src);
    let flags = input.byte()?;
    let bits = input.byte()?;
    let min = get_int(&mut input, ty, size)?;
    let nulls = get_validity(&mut input, flags, rows)?;
    let mut values = IntegerOutput::new(rows, ty);
    unpack(&mut input, bits, rows, size * 8, |delta| {
        values.push(min + i128::from(delta))
    })?;
    input.end()?;
    Ok(values.finish(ty, nulls))
}

fn encode_delta(vector: &Vector, size: usize) -> Option<Vec<u8>> {
    let mut out = vec![0];
    out[0] = put_validity(&mut out, vector);
    let mut previous = integer(vector, 0).unwrap_or(0);
    out.extend_from_slice(&previous.to_le_bytes()[..size]);
    for start in (1..vector.len()).step_by(MINI_BLOCK_ROWS) {
        let mut deltas = [0u64; MINI_BLOCK_ROWS];
        let len = (vector.len() - start).min(MINI_BLOCK_ROWS);
        let mut max = 0;
        for (i, encoded) in deltas[..len].iter_mut().enumerate() {
            let next = integer(vector, start + i).unwrap_or(previous);
            let delta = i64::try_from(next - previous).ok()?;
            *encoded = ((delta as u64) << 1) ^ ((delta >> 63) as u64);
            max = max.max(*encoded);
            previous = next;
        }
        let bits = bit_width(max);
        if usize::from(bits) > size * 8 {
            return None;
        }
        out.push(bits);
        pack(&mut out, bits, deltas[..len].iter().copied());
    }
    Some(out)
}

fn decode_delta(src: &[u8], ty: &DataType, rows: usize) -> Result<FlatVector, IoError> {
    let size = int_bytes(ty).ok_or_else(|| corrupt("Invalid Goose delta type"))?;
    let mut input = Input(src);
    let flags = input.byte()?;
    let nulls = get_validity(&mut input, flags, rows)?;
    let mut previous = get_int(&mut input, ty, size)?;
    let mut values = IntegerOutput::new(rows, ty);
    values.push(previous)?;
    for start in (1..rows).step_by(MINI_BLOCK_ROWS) {
        let bits = input.byte()?;
        unpack(
            &mut input,
            bits,
            (rows - start).min(MINI_BLOCK_ROWS),
            size * 8,
            |encoded| {
                let delta = ((encoded >> 1) as i64) ^ -((encoded & 1) as i64);
                previous += i128::from(delta);
                values.push(previous)
            },
        )?;
    }
    input.end()?;
    Ok(values.finish(ty, nulls))
}

fn rle_bytes(ty: &DataType) -> Option<usize> {
    int_bytes(ty).or(match ty {
        DataType::Boolean => Some(1),
        DataType::Decimal(_, _) => Some(16),
        _ => None,
    })
}

fn put_run(out: &mut Vec<u8>, rows: usize, value: &ScalarValue) -> Result<(), IoError> {
    out.extend_from_slice(&(rows as u32).to_le_bytes());
    out.push(u8::from(value.is_null()));
    match value {
        ScalarValue::Null(_) => (),
        ScalarValue::Boolean(v) => out.push(u8::from(*v)),
        ScalarValue::Int8(v) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::Int16(v) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::UInt8(v) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::UInt16(v) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::UInt32(v) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::UInt64(v) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => {
            out.extend_from_slice(&v.to_le_bytes())
        }
        ScalarValue::Decimal128(v, ..) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::Utf8(s) => {
            let len = u32::try_from(s.len())
                .map_err(|_| IoError::overflow("Goose RLE string exceeds u32"))?;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
        ScalarValue::Binary(bytes) => {
            let len = u32::try_from(bytes.len())
                .map_err(|_| IoError::overflow("Goose RLE binary exceeds u32"))?;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(bytes);
        }
        _ => unreachable!("checked Goose RLE type"),
    }
    Ok(())
}

fn encode_rle(vector: &Vector, explicit: bool) -> Result<Option<Vec<u8>>, IoError> {
    let mut out = Vec::new();
    let mut previous = vector.get_scalar(0);
    let mut start = 0;
    let mut runs = 1;
    for row in 1..vector.len() {
        let next = vector.get_scalar(row);
        if !identity_eq(&previous, &next) {
            runs += 1;
            if !explicit && runs * 4 > vector.len() {
                return Ok(None);
            }
            put_run(&mut out, row - start, &previous)?;
            previous = next;
            start = row;
        }
    }
    if !explicit && runs * 4 > vector.len() {
        return Ok(None);
    }
    put_run(&mut out, vector.len() - start, &previous)?;
    Ok(Some(out))
}

fn for_each_run(
    src: &[u8],
    ty: &DataType,
    rows: usize,
    mut visit: impl FnMut(usize, Option<&[u8]>) -> Result<(), IoError>,
) -> Result<(), IoError> {
    let mut input = Input(src);
    let mut remaining = rows;
    while remaining > 0 {
        let len = u32::from_le_bytes(input.take(4)?.try_into().unwrap()) as usize;
        if len == 0 || len > remaining {
            exn::bail!(corrupt("Invalid Goose RLE run length"));
        }
        let payload = match input.byte()? {
            0 => {
                let size = if matches!(ty, DataType::Utf8 | DataType::Binary) {
                    u32::from_le_bytes(input.take(4)?.try_into().unwrap()) as usize
                } else {
                    rle_bytes(ty).ok_or_else(|| corrupt("Invalid Goose RLE type"))?
                };
                Some(input.take(size)?)
            }
            1 => None,
            _ => exn::bail!(corrupt("Invalid Goose RLE null tag")),
        };
        visit(len, payload)?;
        remaining -= len;
    }
    input.end()
}

fn collect_runs(
    src: &[u8],
    ty: &DataType,
    rows: usize,
    mut use_value: impl FnMut(usize, Option<&[u8]>) -> Result<(), IoError>,
) -> Result<Option<Bitmap>, IoError> {
    let mut bitmap = MutableBitmap::with_capacity(rows);
    let mut has_null = false;
    for_each_run(src, ty, rows, |n, bytes| {
        has_null |= bytes.is_none();
        for _ in 0..n {
            bitmap.push(bytes.is_some());
        }
        use_value(n, bytes)
    })?;
    Ok(has_null.then(|| bitmap.freeze()))
}

fn numeric_runs<T: Copy + Default + Send + Sync + 'static>(
    src: &[u8],
    ty: &DataType,
    rows: usize,
    value: impl Fn(&[u8]) -> Result<T, IoError>,
) -> Result<(goose_vector::AlignedBuffer<T>, Option<Bitmap>), IoError> {
    let mut output = MutableBuffer::with_capacity(rows);
    let nulls = collect_runs(src, ty, rows, |n, bytes| {
        let v = bytes.map(&value).transpose()?.unwrap_or_default();
        output.resize(output.len() + n, v);
        Ok(())
    })?;
    Ok((output.freeze(), nulls))
}

fn decode_rle(src: &[u8], ty: &DataType, rows: usize) -> Result<FlatVector, IoError> {
    match ty {
        DataType::Int8 => {
            let (values, nulls) = numeric_runs(src, ty, rows, |raw| {
                Ok(i8::from_le_bytes(raw.try_into().unwrap()))
            })?;
            Ok(FlatVector::Int8 { values, nulls })
        }
        DataType::Int16 => {
            let (values, nulls) = numeric_runs(src, ty, rows, |raw| {
                Ok(i16::from_le_bytes(raw.try_into().unwrap()))
            })?;
            Ok(FlatVector::Int16 { values, nulls })
        }
        DataType::UInt8 => {
            let (values, nulls) = numeric_runs(src, ty, rows, |raw| {
                Ok(u8::from_le_bytes(raw.try_into().unwrap()))
            })?;
            Ok(FlatVector::UInt8 { values, nulls })
        }
        DataType::UInt16 => {
            let (values, nulls) = numeric_runs(src, ty, rows, |raw| {
                Ok(u16::from_le_bytes(raw.try_into().unwrap()))
            })?;
            Ok(FlatVector::UInt16 { values, nulls })
        }
        DataType::UInt32 => {
            let (values, nulls) = numeric_runs(src, ty, rows, |raw| {
                Ok(u32::from_le_bytes(raw.try_into().unwrap()))
            })?;
            Ok(FlatVector::UInt32 { values, nulls })
        }
        DataType::UInt64 => {
            let (values, nulls) = numeric_runs(src, ty, rows, |raw| {
                Ok(u64::from_le_bytes(raw.try_into().unwrap()))
            })?;
            Ok(FlatVector::UInt64 { values, nulls })
        }
        DataType::Binary => {
            let mut builder = BinaryViewBuilder::with_capacity(rows);
            for_each_run(src, ty, rows, |n, bytes| {
                for _ in 0..n {
                    if let Some(raw) = bytes {
                        builder.try_append(raw).map_err(IoError::from_vector)?;
                    } else {
                        builder.append_null();
                    }
                }
                Ok(())
            })?;
            Ok(builder.finish())
        }
        DataType::Boolean => {
            let mut values = MutableBitmap::with_capacity(rows);
            let nulls = collect_runs(src, ty, rows, |n, bytes| {
                let v = match bytes {
                    Some([1]) => true,
                    None | Some([0]) => false,
                    _ => exn::bail!(corrupt("Invalid Goose RLE Boolean")),
                };
                for _ in 0..n {
                    values.push(v);
                }
                Ok(())
            })?;
            Ok(FlatVector::Boolean {
                values: values.freeze(),
                nulls,
                len: rows,
            })
        }
        DataType::Int32 | DataType::Date32 => {
            let (values, nulls) = numeric_runs(src, ty, rows, |raw| {
                Ok(i32::from_le_bytes(raw.try_into().unwrap()))
            })?;
            Ok(if *ty == DataType::Date32 {
                FlatVector::Date32 { values, nulls }
            } else {
                FlatVector::Int32 { values, nulls }
            })
        }
        DataType::Int64 | DataType::TimestampMicros => {
            let (values, nulls) = numeric_runs(src, ty, rows, |raw| {
                Ok(i64::from_le_bytes(raw.try_into().unwrap()))
            })?;
            Ok(if *ty == DataType::TimestampMicros {
                FlatVector::TimestampMicros { values, nulls }
            } else {
                FlatVector::Int64 { values, nulls }
            })
        }
        DataType::Decimal(precision, scale) => {
            let (values, nulls) = numeric_runs(src, ty, rows, |raw| {
                checked_decimal(
                    i128::from_le_bytes(raw.try_into().unwrap()),
                    *precision,
                    *scale,
                )
            })?;
            Ok(FlatVector::Decimal128 {
                values,
                nulls,
                precision: *precision,
                scale: *scale,
            })
        }
        DataType::Utf8 => {
            let mut builder = StringViewBuilder::with_capacity(rows);
            for_each_run(src, ty, rows, |n, bytes| {
                if let Some(raw) = bytes {
                    let value = std::str::from_utf8(raw)
                        .map_err(|_| corrupt("Invalid UTF-8 in Goose RLE column"))?;
                    for _ in 0..n {
                        builder
                            .try_append_str(value)
                            .map_err(IoError::from_vector)?;
                    }
                } else {
                    for _ in 0..n {
                        builder.append_null();
                    }
                }
                Ok(())
            })?;
            Ok(builder.finish())
        }
        _ => exn::bail!(corrupt("Invalid Goose RLE type")),
    }
}

fn checked_decimal(value: i128, precision: u8, scale: i8) -> Result<i128, IoError> {
    goose_ir::decimal::checked(value, precision, scale)
        .map_err(|_| corrupt("Goose decoded Decimal exceeds its precision"))?;
    Ok(value)
}

fn stream_bytes(ty: &DataType) -> Option<usize> {
    match ty {
        DataType::Float32 => Some(4),
        DataType::Float64 => Some(8),
        DataType::Decimal(_, _) => Some(16),
        DataType::Int8
        | DataType::Int16
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Some(ty.nominal_byte_width()),
        _ => None,
    }
}

fn encode_streams(vector: &Vector, width: usize) -> Vec<u8> {
    let rows = vector.len();
    let mut out = vec![0];
    out[0] = put_validity(&mut out, vector);
    let offset = out.len();
    out.resize(offset + rows * width, 0);
    for row in 0..rows {
        let value = match vector.get_scalar(row) {
            ScalarValue::Float32(v) => u128::from(v.to_bits()),
            ScalarValue::Float64(v) => u128::from(v.to_bits()),
            ScalarValue::Decimal128(v, ..) => v as u128,
            ScalarValue::Null(_) => 0,
            ref value if value.data_type().is_integer() => value.as_integer().unwrap() as u128,
            _ => unreachable!("checked Goose byte stream type"),
        };
        for (byte, value) in value.to_le_bytes()[..width].iter().enumerate() {
            out[offset + byte * rows + row] = *value;
        }
    }
    out
}

fn transpose<T: Copy + Default + Send + Sync + 'static, const WIDTH: usize>(
    payload: &[u8],
    rows: usize,
    value: impl Fn([u8; WIDTH]) -> Result<T, IoError>,
) -> Result<goose_vector::AlignedBuffer<T>, IoError> {
    let mut out = MutableBuffer::with_capacity(rows);
    for row in 0..rows {
        let bytes = std::array::from_fn(|byte| payload[byte * rows + row]);
        out.push(value(bytes)?);
    }
    Ok(out.freeze())
}

fn decode_streams(src: &[u8], ty: &DataType, rows: usize) -> Result<FlatVector, IoError> {
    let mut input = Input(src);
    let flags = input.byte()?;
    let nulls = get_validity(&mut input, flags, rows)?;
    let width = stream_bytes(ty).ok_or_else(|| corrupt("Invalid Goose byte stream type"))?;
    let payload = input.take(rows * width)?;
    input.end()?;
    Ok(match ty {
        DataType::Int8 => FlatVector::Int8 {
            values: transpose(payload, rows, |raw| Ok(i8::from_le_bytes(raw)))?,
            nulls,
        },
        DataType::Int16 => FlatVector::Int16 {
            values: transpose(payload, rows, |raw| Ok(i16::from_le_bytes(raw)))?,
            nulls,
        },
        DataType::UInt8 => FlatVector::UInt8 {
            values: transpose(payload, rows, |raw| Ok(u8::from_le_bytes(raw)))?,
            nulls,
        },
        DataType::UInt16 => FlatVector::UInt16 {
            values: transpose(payload, rows, |raw| Ok(u16::from_le_bytes(raw)))?,
            nulls,
        },
        DataType::UInt32 => FlatVector::UInt32 {
            values: transpose(payload, rows, |raw| Ok(u32::from_le_bytes(raw)))?,
            nulls,
        },
        DataType::UInt64 => FlatVector::UInt64 {
            values: transpose(payload, rows, |raw| Ok(u64::from_le_bytes(raw)))?,
            nulls,
        },
        DataType::Float32 => FlatVector::Float32 {
            values: transpose(payload, rows, |raw| Ok(f32::from_le_bytes(raw)))?,
            nulls,
        },
        DataType::Float64 => FlatVector::Float64 {
            values: transpose(payload, rows, |raw| Ok(f64::from_le_bytes(raw)))?,
            nulls,
        },
        DataType::Decimal(p, s) => FlatVector::Decimal128 {
            values: transpose(payload, rows, |raw| {
                checked_decimal(i128::from_le_bytes(raw), *p, *s)
            })?,
            nulls,
            precision: *p,
            scale: *s,
        },
        _ => unreachable!("checked Goose byte stream type"),
    })
}
