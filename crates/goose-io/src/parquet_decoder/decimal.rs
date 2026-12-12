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

//! A Parquet integer decimal stores an unscaled signed coefficient. Reuse the native
//! integer page kernels for dictionary selection and sparse gathering before widening.
use super::*;
use crate::error::IoError;

pub(super) fn storage(meta: &ColumnChunkMetaData) -> Option<DataType> {
    match meta.column_type() {
        PhysicalType::INT32 => Some(DataType::Int32),
        PhysicalType::INT64 => Some(DataType::Int64),
        _ => None,
    }
}

pub(super) fn predicates(
    preds: &[EarlyPredicate],
    dt: &DataType,
    storage: &DataType,
) -> Option<Vec<EarlyPredicate>> {
    let coefficient = |v: &ScalarValue| {
        if !v.data_type().is_numeric() || v.data_type().is_float() {
            return None;
        }
        let scaled = v.cast_to(dt).ok()?;
        if scaled.sql_partial_cmp(v) != Some(std::cmp::Ordering::Equal) {
            return None;
        }
        let ScalarValue::Decimal128(x, ..) = scaled else {
            return None;
        };
        match storage {
            DataType::Int32 => Some(ScalarValue::Int32(x.try_into().ok()?)),
            DataType::Int64 => Some(ScalarValue::Int64(x.try_into().ok()?)),
            _ => None,
        }
    };
    preds
        .iter()
        .map(|p| {
            Some(match p {
                EarlyPredicate::Cmp { op, lit } => EarlyPredicate::Cmp {
                    op: *op,
                    lit: coefficient(lit)?,
                },
                EarlyPredicate::Between { low, high } => EarlyPredicate::Between {
                    low: coefficient(low)?,
                    high: coefficient(high)?,
                },
                EarlyPredicate::InSet(xs) => {
                    EarlyPredicate::InSet(xs.iter().map(coefficient).collect::<Option<_>>()?)
                }
                EarlyPredicate::Runtime(rf) if rf.logical_type() == Some(dt) => {
                    EarlyPredicate::Runtime(rf.clone())
                }
                EarlyPredicate::Like(_)
                | EarlyPredicate::NotLike(_)
                | EarlyPredicate::Runtime(_)
                | EarlyPredicate::IsNull
                | EarlyPredicate::IsNotNull => return None,
            })
        })
        .collect()
}
fn flat(
    values: AlignedBuffer<i128>,
    nulls: Option<Bitmap>,
    p: u8,
    s: i8,
) -> exn::Result<Vector, IoError> {
    let limit = 10u128.pow(u32::from(p));
    if values
        .as_slice()
        .iter()
        .enumerate()
        .any(|(i, x)| x.unsigned_abs() >= limit && nulls.as_ref().is_none_or(|b| b.is_set(i)))
    {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Parquet DECIMAL({p},{s}) coefficient overflow"
        ))));
    }
    Ok(vector(values, nulls, p, s))
}
trait Coefficient: Copy + Ord + Into<i128> + TryFrom<i128> + std::ops::Neg<Output = Self> {}
impl Coefficient for i32 {}
impl Coefficient for i64 {}
fn vector(values: AlignedBuffer<i128>, nulls: Option<Bitmap>, precision: u8, scale: i8) -> Vector {
    Vector::Flat(FlatVector::Decimal128 {
        values,
        nulls,
        precision,
        scale,
    })
}
fn bit_count(bits: &Bitmap, from: usize, to: usize) -> usize {
    if from == to {
        return 0;
    }
    let first = from / 64;
    let last = (to - 1) / 64;
    let end_mask = u64::MAX >> (63 - (to - 1) % 64);
    let first_bits = bits.get_word(first) & (u64::MAX << (from % 64));
    if first == last {
        return (first_bits & end_mask).count_ones() as usize;
    }
    first_bits.count_ones() as usize
        + (first + 1..last)
            .map(|w| bits.get_word(w).count_ones() as usize)
            .sum::<usize>()
        + (bits.get_word(last) & end_mask).count_ones() as usize
}
pub(super) fn widen(v: Vector, p: u8, s: i8) -> exn::Result<Vector, IoError> {
    match v.to_flat() {
        FlatVector::Int32 { values, nulls } => {
            project_coefficients(values.len(), |i| values[i], nulls, p, s)
        }
        FlatVector::Int64 { values, nulls } => {
            project_coefficients(values.len(), |i| values[i], nulls, p, s)
        }
        _ => Err(exn::Exn::new(IoError::data_corruption(
            "Invalid integer decimal storage",
        ))),
    }
}
/// Keep compact dictionaries encoded while later predicate stages narrow the rows.
/// A dictionary can contain unused coefficients outside the declared precision. In
/// that case, validate only passing row values as in the regular projection path.
pub(super) fn widen_cached(
    mut cache: CachedFilterCol,
    rows: &[u32],
    storage: &DataType,
    precision: u8,
    scale: i8,
) -> exn::Result<CachedFilterCol, IoError> {
    if let CachedFilterCol::RawFixedDict {
        raw_buf,
        active_rows,
        dict_ids,
    } = &mut cache
    {
        let width = if *storage == DataType::Int32 { 4 } else { 8 };
        if raw_buf.len() / width <= rows.len() / 4 {
            let dictionary = if width == 4 {
                dense_integer(raw_buf, i32::from_le_bytes, precision, scale)
            } else {
                dense_integer(raw_buf, i64::from_le_bytes, precision, scale)
            };
            if let Ok(dictionary) = dictionary {
                return Ok(CachedFilterCol::Dict {
                    active_rows: std::mem::take(active_rows),
                    dict_vec: Arc::new(dictionary),
                    dict_ids: std::mem::take(dict_ids),
                });
            }
        }
    }
    let vec = widen(cache.narrow_to(rows, storage)?, precision, scale)?;
    Ok(CachedFilterCol::Values {
        active_rows: rows.to_vec(),
        vec,
    })
}

/// Widen a dense physical span directly into the final aligned coefficient buffer.
fn dense_integer<const WIDTH: usize, T: Coefficient>(
    bytes: &[u8],
    read: impl Fn([u8; WIDTH]) -> T,
    precision: u8,
    scale: i8,
) -> exn::Result<Vector, IoError> {
    let (chunks, tail) = bytes.as_chunks::<WIDTH>();
    debug_assert!(tail.is_empty());
    project_coefficients(chunks.len(), |i| read(chunks[i]), None, precision, scale)
}

fn project_coefficients<T: Coefficient>(
    len: usize,
    read: impl Fn(usize) -> T,
    nulls: Option<Bitmap>,
    precision: u8,
    scale: i8,
) -> exn::Result<Vector, IoError> {
    let mut invalid = false;
    let values = if let Ok(limit) = T::try_from(10i128.pow(precision.into())) {
        AlignedBuffer::from_fn(len, |i| {
            let v = read(i);
            invalid |= v <= -limit || v >= limit;
            v.into()
        })
    } else {
        AlignedBuffer::from_fn(len, |i| read(i).into())
    };
    if invalid {
        if nulls.is_none() {
            exn::bail!(IoError::data_corruption(
                "Parquet decimal coefficient overflow"
            ));
        }
        // The overflow may belong to an unused NULL slot.
        return flat(values, nulls, precision, scale);
    }
    Ok(vector(values, nulls, precision, scale))
}

pub(super) fn plain(
    buf: &[u8],
    count: usize,
    meta: &ColumnChunkMetaData,
    p: u8,
    s: i8,
) -> exn::Result<Vector, IoError> {
    if let Some(dt) = storage(meta) {
        let width = if dt == DataType::Int32 { 4 } else { 8 };
        let bytes = count
            .checked_mul(width)
            .and_then(|n| buf.get(..n))
            .ok_or_else(|| IoError::data_corruption("Truncated decimal page"))?;
        return if width == 4 {
            dense_integer(bytes, i32::from_le_bytes, p, s)
        } else {
            dense_integer(bytes, i64::from_le_bytes, p, s)
        };
    }
    let width = usize::try_from(meta.column_descr().type_length())
        .ok()
        .filter(|w| *w > 0)
        .ok_or_else(|| IoError::data_corruption("Invalid fixed decimal width"))?;
    let values = buf
        .get(
            ..count
                .checked_mul(width)
                .ok_or_else(|| IoError::data_corruption("Decimal page size overflow"))?,
        )
        .ok_or_else(|| IoError::data_corruption("Truncated decimal page"))?;
    let mut out = MutableBuffer::with_capacity(count);
    for bytes in values.chunks_exact(width) {
        out.push(goose_ir::decimal::from_be_bytes(bytes).map_err(IoError::from)?);
    }
    flat(out.freeze(), None, p, s)
}

/// Decode only selected PLAIN coefficients. Definition levels address logical rows,
/// while the physical stream omits NULLs.
pub(super) fn gather_plain(
    page: &ParsedDataPage,
    meta: &ColumnChunkMetaData,
    precision: u8,
    scale: i8,
    range: std::ops::Range<usize>,
    selected: Option<(&[u32], usize, usize)>,
) -> exn::Result<Vector, IoError> {
    let width = match meta.column_type() {
        PhysicalType::INT32 => 4,
        PhysicalType::INT64 => 8,
        PhysicalType::FIXED_LEN_BYTE_ARRAY => usize::try_from(meta.column_descr().type_length())
            .ok()
            .filter(|w| *w != 0)
            .ok_or_else(|| IoError::data_corruption("Invalid fixed decimal width"))?,
        _ => {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Invalid decimal storage",
            )));
        }
    };
    let bytes = page
        .values_buf
        .get(
            ..page
                .non_null_count
                .checked_mul(width)
                .ok_or_else(|| IoError::data_corruption("Parquet decimal size overflow"))?,
        )
        .ok_or_else(|| IoError::data_corruption("Truncated decimal page"))?;
    macro_rules! integer {
        ($ty:ty,$width:literal) => {{
            let (chunks, tail) = bytes.as_chunks::<$width>();
            debug_assert!(tail.is_empty());
            if let Some(bits) = page.valid_bm.as_ref() {
                gather_nullable_integer(
                    bits,
                    chunks,
                    range,
                    selected,
                    <$ty>::from_le_bytes,
                    precision,
                    scale,
                )
            } else if let Some((rows, base, page)) = selected {
                gather_selected_integer(
                    chunks,
                    rows,
                    base,
                    page,
                    <$ty>::from_le_bytes,
                    precision,
                    scale,
                )
            } else {
                dense_integer(
                    &bytes[range.start * $width..range.end * $width],
                    <$ty>::from_le_bytes,
                    precision,
                    scale,
                )
            }
        }};
    }
    match meta.column_type() {
        PhysicalType::INT32 => integer!(i32, 4),
        PhysicalType::INT64 => integer!(i64, 8),
        _ => {
            let limit = 10u128.pow(precision.into());
            decode(
                page.valid_bm.as_ref(),
                range,
                selected,
                precision,
                scale,
                |i| {
                    let v = goose_ir::decimal::from_be_bytes(&bytes[i * width..(i + 1) * width])
                        .map_err(IoError::from)?;
                    if v.unsigned_abs() >= limit {
                        return Err(exn::Exn::new(IoError::data_corruption(
                            "Parquet decimal coefficient overflow",
                        )));
                    }
                    Ok(v)
                },
            )
        }
    }
}
fn gather_selected_integer<const WIDTH: usize, T: Coefficient>(
    chunks: &[[u8; WIDTH]],
    rows: &[u32],
    base: usize,
    page: usize,
    read: impl Fn([u8; WIDTH]) -> T,
    precision: u8,
    scale: i8,
) -> exn::Result<Vector, IoError> {
    let limit = T::try_from(10i128.pow(precision.into())).ok();
    let mut out = MutableBuffer::with_capacity(rows.len());
    let mut invalid = false;
    let (row_chunks, remainder) = rows.as_chunks::<8>();
    for chunk in row_chunks {
        let first = chunk[0];
        let mut buf = [0i128; 8];
        if chunk[7] == first.saturating_add(7) {
            let start = base + first as usize - page;
            let src = &chunks[start..start + 8];
            if let Some(limit) = limit {
                for (dst, &raw) in buf.iter_mut().zip(src) {
                    let v = read(raw);
                    invalid |= v <= -limit || v >= limit;
                    *dst = v.into();
                }
            } else {
                for (dst, &raw) in buf.iter_mut().zip(src) {
                    *dst = read(raw).into();
                }
            }
        } else if let Some(limit) = limit {
            for (dst, &r) in buf.iter_mut().zip(chunk) {
                let v = read(chunks[base + r as usize - page]);
                invalid |= v <= -limit || v >= limit;
                *dst = v.into();
            }
        } else {
            for (dst, &r) in buf.iter_mut().zip(chunk) {
                *dst = read(chunks[base + r as usize - page]).into();
            }
        }
        out.extend_from_slice(&buf);
    }
    for &r in remainder {
        let v = read(chunks[base + r as usize - page]);
        if let Some(limit) = limit {
            invalid |= v <= -limit || v >= limit;
        }
        out.push(v.into());
    }
    if invalid {
        exn::bail!(IoError::data_corruption(
            "Parquet decimal coefficient overflow"
        ));
    }
    Ok(vector(out.freeze(), None, precision, scale))
}

fn gather_nullable_integer<const WIDTH: usize, T: Coefficient>(
    bits: &Bitmap,
    chunks: &[[u8; WIDTH]],
    range: std::ops::Range<usize>,
    selected: Option<(&[u32], usize, usize)>,
    read: impl Fn([u8; WIDTH]) -> T,
    precision: u8,
    scale: i8,
) -> exn::Result<Vector, IoError> {
    let limit = T::try_from(10i128.pow(precision.into())).ok();
    let mut invalid = false;
    if let Some((rows, base, page)) = selected {
        if rows.is_empty() {
            return Ok(vector(
                MutableBuffer::with_capacity(0).freeze(),
                None,
                precision,
                scale,
            ));
        }
        debug_assert!(rows.windows(2).all(|w| w[0] < w[1]));
        let mut out = MutableBuffer::with_capacity(rows.len());
        let mut validity = MutableBitmap::with_capacity(rows.len());
        let mut nullable = false;
        let mut cur_word = 0usize;
        let mut cur_bits = bits.get_word(0);
        let mut word_val_base = 0usize;
        let mut buf = [0i128; 64];
        let mut val_word = 0u64;
        let mut used = 0usize;
        for &r in rows {
            let row = base + r as usize - page;
            let target_word = row >> 6;
            while cur_word < target_word {
                word_val_base += cur_bits.count_ones() as usize;
                cur_word += 1;
                cur_bits = bits.get_word(cur_word);
            }
            let mask = 1u64 << (row & 63);
            if cur_bits & mask != 0 {
                let idx = word_val_base + (cur_bits & (mask - 1)).count_ones() as usize;
                let v = read(chunks[idx]);
                if let Some(limit) = limit {
                    invalid |= v <= -limit || v >= limit;
                }
                buf[used] = v.into();
                val_word |= 1u64 << used;
            } else {
                buf[used] = 0;
                nullable = true;
            }
            used += 1;
            if used == 64 {
                out.extend_from_slice(&buf);
                validity.append_bits(val_word, 64);
                val_word = 0;
                used = 0;
            }
        }
        if used > 0 {
            out.extend_from_slice(&buf[..used]);
            validity.append_bits(val_word, used);
        }
        if invalid {
            exn::bail!(IoError::data_corruption(
                "Parquet decimal coefficient overflow"
            ));
        }
        return Ok(vector(
            out.freeze(),
            nullable.then(|| validity.freeze()),
            precision,
            scale,
        ));
    }

    let valid = bits.slice(range.start, range.len());
    let mut dense = if range.start > 0 {
        bits.slice(0, range.start).count_ones()
    } else {
        0
    };
    if valid.all_set() {
        return project_coefficients(
            range.len(),
            |i| read(chunks[dense + i]),
            None,
            precision,
            scale,
        );
    }
    let mut out = MutableBuffer::with_capacity(range.len());
    for w in 0..valid.num_words() {
        let rem = (range.len() - w * 64).min(64);
        let mut word = valid.get_word(w);
        if word == 0 {
            out.resize(out.len() + rem, 0);
        } else if word == u64::MAX {
            let mut buf = [0i128; 64];
            let src = &chunks[dense..dense + 64];
            if let Some(limit) = limit {
                for (dst, &raw) in buf.iter_mut().zip(src) {
                    let v = read(raw);
                    invalid |= v <= -limit || v >= limit;
                    *dst = v.into();
                }
            } else {
                for (dst, &raw) in buf.iter_mut().zip(src) {
                    *dst = read(raw).into();
                }
            }
            out.extend_from_slice(&buf);
            dense += 64;
        } else {
            let mut buf = [0i128; 64];
            while word != 0 {
                let tz = word.trailing_zeros() as usize;
                word &= word - 1;
                let v = read(chunks[dense]);
                dense += 1;
                if let Some(limit) = limit {
                    invalid |= v <= -limit || v >= limit;
                }
                buf[tz] = v.into();
            }
            out.extend_from_slice(&buf[..rem]);
        }
    }
    if invalid {
        exn::bail!(IoError::data_corruption(
            "Parquet decimal coefficient overflow"
        ));
    }
    Ok(vector(out.freeze(), Some(valid), precision, scale))
}

fn decode(
    valid: Option<&Bitmap>,
    range: std::ops::Range<usize>,
    selected: Option<(&[u32], usize, usize)>,
    precision: u8,
    scale: i8,
    get: impl Fn(usize) -> exn::Result<i128, IoError>,
) -> exn::Result<Vector, IoError> {
    let n = selected.map_or(range.len(), |(rows, _, _)| rows.len());
    let mut out = MutableBuffer::with_capacity(n);
    let mut validity = MutableBitmap::new_all_set(n);
    let mut nullable = false;
    let mut cursor = range.start;
    let mut dense = valid.map_or(cursor, |b| bit_count(b, 0, cursor));
    if let Some(bits) = valid {
        for i in 0..n {
            let row = if let Some((rows, base, page)) = selected {
                let row = base + rows[i] as usize - page;
                dense += bit_count(bits, cursor, row);
                cursor = row + 1;
                row
            } else {
                range.start + i
            };
            if bits.is_set(row) {
                out.push(get(dense)?);
                dense += 1;
            } else {
                out.push(0);
                validity.unset(i);
                nullable = true;
            }
        }
    } else if let Some((rows, base, page)) = selected {
        for &r in rows {
            out.push(get(base + r as usize - page)?);
        }
    } else {
        for row in range {
            out.push(get(row)?);
        }
    }
    Ok(vector(
        out.freeze(),
        nullable.then(|| validity.freeze()),
        precision,
        scale,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn filtered_decimal_dictionary_widens_only_relevant_coefficients() {
        let rows = (0..16).collect::<Vec<u32>>();
        let raw = |coefficients: [i32; 2], ids: Vec<u32>| CachedFilterCol::RawFixedDict {
            active_rows: rows.clone(),
            raw_buf: Bytes::from(
                coefficients
                    .into_iter()
                    .flat_map(i32::to_le_bytes)
                    .collect::<Vec<_>>(),
            ),
            dict_ids: ids,
        };
        let narrow = |cache| widen_cached(cache, &rows, &DataType::Int32, 2, 1);
        let ids = rows.iter().map(|n| n % 2).collect();
        let accepted = narrow(raw([-98, 45], ids)).unwrap();
        assert!(matches!(&accepted, CachedFilterCol::Dict { dict_vec, .. } if dict_vec.len() == 2));
        let values = accepted
            .narrow_to(&[2, 7], &DataType::Decimal(2, 1))
            .unwrap();
        assert_eq!(values.get_scalar(0), ScalarValue::Decimal128(-98, 2, 1));
        assert_eq!(values.get_scalar(1), ScalarValue::Decimal128(45, 2, 1));
        assert!(narrow(raw([99, 100], vec![0; rows.len()])).is_ok());
        assert!(narrow(raw([99, 100], vec![1; rows.len()])).is_err());
    }

    #[test]
    fn dense_integer_checks_both_precision_bounds_without_overflowing_physical_types() {
        let valid = [-99i32, 0, 99];
        let bytes = valid
            .into_iter()
            .flat_map(i32::to_le_bytes)
            .collect::<Vec<_>>();
        let result = dense_integer(&bytes, i32::from_le_bytes, 2, 1).unwrap();
        for (i, raw) in valid.into_iter().enumerate() {
            assert_eq!(
                result.get_scalar(i),
                ScalarValue::Decimal128(i128::from(raw), 2, 1)
            );
        }
        for raw in [-100i32, 100, i32::MIN, i32::MAX] {
            assert!(dense_integer(&raw.to_le_bytes(), i32::from_le_bytes, 2, 1).is_err());
        }
        for raw in [i64::MIN, i64::MAX] {
            let wide = dense_integer(&raw.to_le_bytes(), i64::from_le_bytes, 19, 0).unwrap();
            assert_eq!(
                wide.get_scalar(0),
                ScalarValue::Decimal128(i128::from(raw), 19, 0)
            );
            assert!(dense_integer(&raw.to_le_bytes(), i64::from_le_bytes, 18, 0).is_err());
        }
    }

    #[test]
    fn wide_physical_limits_and_sparse_nullable_coefficients() {
        let data = [i64::MIN, 0, i64::MAX];
        let wide = project_coefficients(data.len(), |i| data[i], None, 19, 0).unwrap();
        assert_eq!(
            wide.get_scalar(0),
            ScalarValue::Decimal128(i64::MIN.into(), 19, 0)
        );
        assert!(project_coefficients(data.len(), |i| data[i], None, 18, 0).is_err());
        assert!(project_coefficients(2, |i| [-100i32, 99][i], None, 2, 0).is_err());
        let mut validity = MutableBitmap::with_capacity(400);
        for i in 0..400 {
            validity.push(i % 5 != 0);
        }
        let bitmap = validity.freeze().slice(5, 390);
        let coeffs = |i: usize| if i.is_multiple_of(5) { i64::MIN } else { -99 };
        let widened = project_coefficients(390, coeffs, Some(bitmap.clone()), 2, 0).unwrap();
        for i in 0..390 {
            assert_eq!(
                widened.get_scalar(i),
                if i % 5 == 0 {
                    ScalarValue::Null(DataType::Decimal(2, 0))
                } else {
                    ScalarValue::Decimal128(-99, 2, 0)
                }
            );
        }

        let rows = [0, 1, 63, 64, 127, 255, 383];
        let v = decode(Some(&bitmap), 0..384, Some((&rows, 0, 0)), 10, 0, |i| {
            Ok(i as i128)
        })
        .unwrap();
        for (out, &row) in rows.iter().enumerate() {
            let row = row as usize;
            let expected = if row.is_multiple_of(5) {
                ScalarValue::Null(DataType::Decimal(10, 0))
            } else {
                ScalarValue::Decimal128((0..row).filter(|r| r % 5 != 0).count() as i128, 10, 0)
            };
            assert_eq!(v.get_scalar(out), expected);
        }
    }

    #[test]
    fn word_wise_nullable_and_selected_integer_decimal_match_reference() {
        let page_rows = 211usize;
        type Pattern = (&'static str, fn(usize) -> bool);
        let patterns: [Pattern; 4] = [
            ("all_null", |_| false),
            ("all_valid", |_| true),
            ("mixed_words", |i| match i / 64 {
                0 => true,
                1 => false,
                2 => i % 3 != 0,
                _ => i % 2 == 0,
            }),
            ("sparse_nulls", |i| i % 29 != 7 && i % 64 != 63),
        ];

        for (name, pred_valid) in patterns {
            let mut mb = MutableBitmap::with_capacity(page_rows);
            let mut non_null = 0usize;
            for i in 0..page_rows {
                let v = pred_valid(i);
                mb.push(v);
                non_null += usize::from(v);
            }
            let bm = mb.freeze();
            let raw_vals: Vec<[u8; 8]> = (0..non_null)
                .map(|i| (((i as i64) * 37) - 5000).to_le_bytes())
                .collect();

            for range in [0..page_rows, 13..199, 64..128, 67..71] {
                let dense_fast = gather_nullable_integer(
                    &bm,
                    &raw_vals,
                    range.clone(),
                    None,
                    i64::from_le_bytes,
                    15,
                    2,
                )
                .unwrap();
                let dense_ref = decode(Some(&bm), range.clone(), None, 15, 2, |i| {
                    Ok(i128::from(i64::from_le_bytes(raw_vals[i])))
                })
                .unwrap();
                assert_eq!(dense_fast.len(), dense_ref.len(), "dense len {name}");
                for i in 0..dense_ref.len() {
                    assert_eq!(
                        dense_fast.get_scalar(i),
                        dense_ref.get_scalar(i),
                        "dense mismatch {name} at {i}"
                    );
                }

                let rows: Vec<u32> = range
                    .clone()
                    .filter(|r| r % 5 != 2)
                    .map(|r| (r + 10) as u32)
                    .collect();
                let sel_fast = gather_nullable_integer(
                    &bm,
                    &raw_vals,
                    range.clone(),
                    Some((&rows, 100, 110)),
                    i64::from_le_bytes,
                    15,
                    2,
                )
                .unwrap();
                let sel_ref = decode(
                    Some(&bm),
                    range.clone(),
                    Some((&rows, 100, 110)),
                    15,
                    2,
                    |i| Ok(i128::from(i64::from_le_bytes(raw_vals[i]))),
                )
                .unwrap();
                assert_eq!(sel_fast.len(), sel_ref.len(), "sel len {name}");
                for i in 0..sel_ref.len() {
                    assert_eq!(
                        sel_fast.get_scalar(i),
                        sel_ref.get_scalar(i),
                        "sel mismatch {name} at {i}"
                    );
                }
            }
        }

        // Contiguous + non-contiguous 8-row chunks in gather_selected_integer
        let raw_all: Vec<[u8; 8]> = (0..130usize)
            .map(|i| (((i as i64) * 19) - 200).to_le_bytes())
            .collect();
        let holes = [0usize, 19, 63, 129];
        let rows: Vec<u32> = (0..130usize)
            .filter(|i| !holes.contains(i))
            .map(|i| (i + 5) as u32)
            .collect();
        let fast =
            gather_selected_integer(&raw_all, &rows, 100, 105, i64::from_le_bytes, 15, 2).unwrap();
        assert_eq!(fast.len(), rows.len());
        for (idx, &r) in rows.iter().enumerate() {
            let src_i = (r - 5) as usize;
            let expected = i128::from(i64::from_le_bytes(raw_all[src_i]));
            assert_eq!(
                fast.get_scalar(idx),
                ScalarValue::Decimal128(expected, 15, 2)
            );
        }

        // Overflow detection on selected & nullable paths
        let bad = [100i32.to_le_bytes(), 5i32.to_le_bytes()];
        assert!(gather_selected_integer(&bad, &[0, 1], 0, 0, i32::from_le_bytes, 2, 0).is_err());
        let bm2 = Bitmap::from_bools(&[true, false]);
        assert!(
            gather_nullable_integer(&bm2, &bad[..1], 0..2, None, i32::from_le_bytes, 2, 0).is_err()
        );
        assert!(
            gather_nullable_integer(
                &bm2,
                &bad[..1],
                0..2,
                Some((&[0, 1], 0, 0)),
                i32::from_le_bytes,
                2,
                0
            )
            .is_err()
        );
    }
}
