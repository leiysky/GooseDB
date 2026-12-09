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

use goose_ir::hash::hash_bytes;
use goose_ir::hash::hash_bytes_with_seed;
use goose_ir::hash::hash_u64;
use goose_ir::hash::hash_value;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_ir::ScalarValue;

use crate::vector::FlatVector;
use crate::vector::StringView;
use crate::vector::Vector;

// Give boolean keys a separate domain from integer keys.
const BOOLEAN_HASH_DOMAIN: u64 = 0x9e37_79b9_7f4a_7c15;
const NULL_HASH: u64 = 0xd6e8_feb8_6659_fd93;

#[inline]
fn combine_hash(prefix: u64, next: u64) -> u64 {
    hash_bytes_with_seed(&next.to_le_bytes(), prefix)
}

/// Vectorized XXH3 over canonical key bytes for scalar and vector encodings.
pub fn hash_vector(vec: &Vector, hashes: &mut [u64], combine: bool) {
    fill_hashes::<false>(vec, hashes, combine);
}

/// Feed one column of a known-width key in order, reusing the row hash buffer.
/// For two columns the first pass stores canonical words. The second hashes both
/// words together, so two integer keys cost one XXH3 over exactly 16 bytes.
/// Fixed-width values use their normalized bits. Variable-width components use
/// their content digest, preserving field boundaries and bounding scratch space.
pub fn hash_key_column(vec: &Vector, hashes: &mut [u64], index: usize, width: usize) {
    assert!(index < width);
    if width == 2 {
        fill_hashes::<true>(vec, hashes, index != 0);
    } else {
        hash_vector(vec, hashes, index != 0);
    }
}

/// Hash one selected row with the same key encoding as `hash_key_column`.
/// Dictionary indices and variable-width values are borrowed in place.
pub fn hash_key_row(columns: &[Arc<Vector>], row: usize) -> u64 {
    fn component<const PAIR: bool>(column: &Vector, row: usize) -> u64 {
        match column.decoded_row(row) {
            None => NULL_HASH,
            Some((Vector::Constant(c), _)) => hash_scalar::<PAIR>(&c.value),
            Some((Vector::Flat(flat), i)) => match flat {
                FlatVector::Utf8 { views, buffers, .. } => hash_bytes(views[i].as_bytes(buffers)),
                FlatVector::Binary { views, buffers, .. } => {
                    hash_bytes(views[i].0.as_bytes(buffers))
                }
                FlatVector::Variant { slices, arena, .. } => {
                    hash_value(slices[i].as_variant(arena))
                }
                fixed => hash_scalar::<PAIR>(&fixed.get_scalar(i)),
            },
            Some((Vector::Dictionary(_), _)) => unreachable!("decoded row"),
        }
    }
    if let [a, b] = columns {
        return extend::<true>(component::<true>(a, row), component::<true>(b, row));
    }
    let (first, rest) = columns.split_first().expect("a grouping key has columns");
    rest.iter().fold(component::<false>(first, row), |h, c| {
        extend::<false>(h, component::<false>(c, row))
    })
}

#[inline]
fn integer_word<const PAIR: bool>(bits: u64) -> u64 {
    if PAIR {
        bits
    } else {
        hash_u64(bits)
    }
}

#[inline]
fn extend<const PAIR: bool>(first: u64, next: u64) -> u64 {
    if PAIR {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&first.to_le_bytes());
        bytes[8..].copy_from_slice(&next.to_le_bytes());
        hash_bytes(&bytes)
    } else {
        combine_hash(first, next)
    }
}

fn fill_hashes<const PAIR: bool>(vec: &Vector, hashes: &mut [u64], combine: bool) {
    assert_eq!(vec.len(), hashes.len());
    let flat_holder;
    let flat = match vec {
        Vector::Flat(f) => f,
        Vector::Constant(c) => {
            let h = hash_scalar::<PAIR>(&c.value);
            if combine {
                for dst in hashes.iter_mut() {
                    *dst = extend::<PAIR>(*dst, h);
                }
            } else {
                hashes.fill(h);
            }
            return;
        }
        Vector::Dictionary(dict)
            if dict.values.len() < hashes.len()
                && matches!(dict.values.as_ref(), Vector::Flat(_)) =>
        {
            let mut values = vec![0; dict.values.len()];
            fill_hashes::<PAIR>(&dict.values, &mut values, false);
            for (row, (dst, &index)) in hashes.iter_mut().zip(dict.indices.as_slice()).enumerate() {
                let h = if dict.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
                    NULL_HASH
                } else {
                    values[index as usize]
                };
                *dst = if combine { extend::<PAIR>(*dst, h) } else { h };
            }
            return;
        }
        Vector::Dictionary(dict) if matches!(dict.values.as_ref(), Vector::Constant(_)) => {
            let Vector::Constant(c) = dict.values.as_ref() else {
                unreachable!()
            };
            let h_val = hash_scalar::<PAIR>(&c.value);
            match (dict.nulls.as_ref(), combine) {
                (None, false) => hashes.fill(h_val),
                (None, true) => {
                    for dst in hashes.iter_mut() {
                        *dst = extend::<PAIR>(*dst, h_val);
                    }
                }
                (Some(n), false) => {
                    for (row, dst) in hashes.iter_mut().enumerate() {
                        *dst = if n.is_set(row) { h_val } else { NULL_HASH };
                    }
                }
                (Some(n), true) => {
                    for (row, dst) in hashes.iter_mut().enumerate() {
                        let h = if n.is_set(row) { h_val } else { NULL_HASH };
                        *dst = extend::<PAIR>(*dst, h);
                    }
                }
            }
            return;
        }
        Vector::Dictionary(dict) if matches!(dict.values.as_ref(), Vector::Flat(_)) => {
            let Vector::Flat(flat_vals) = dict.values.as_ref() else {
                unreachable!()
            };
            fill_dict_flat_hashes::<PAIR>(
                flat_vals,
                dict.indices.as_slice(),
                dict.nulls.as_ref(),
                hashes,
                combine,
            );
            return;
        }
        Vector::Dictionary(_) => {
            flat_holder = vec.to_flat();
            &flat_holder
        }
    };

    macro_rules! hash_slice_items {
        ($slice:expr, $nulls:expr, $hash_item:expr) => {{
            let slice = $slice;
            match ($nulls, combine) {
                (None, false) => {
                    for (dst, item) in hashes.iter_mut().zip(slice.iter()) {
                        *dst = $hash_item(item);
                    }
                }
                (None, true) => {
                    for (dst, item) in hashes.iter_mut().zip(slice.iter()) {
                        *dst = extend::<PAIR>(*dst, $hash_item(item));
                    }
                }
                (Some(n), false) => {
                    for (i, (dst, item)) in hashes.iter_mut().zip(slice.iter()).enumerate() {
                        *dst = if n.is_set(i) {
                            $hash_item(item)
                        } else {
                            NULL_HASH
                        };
                    }
                }
                (Some(n), true) => {
                    for (i, (dst, item)) in hashes.iter_mut().zip(slice.iter()).enumerate() {
                        let h = if n.is_set(i) {
                            $hash_item(item)
                        } else {
                            NULL_HASH
                        };
                        *dst = extend::<PAIR>(*dst, h);
                    }
                }
            }
        }};
    }

    match flat {
        FlatVector::Boolean { values, nulls, .. } => {
            for (i, dst) in hashes.iter_mut().enumerate() {
                let h = if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                    NULL_HASH
                } else {
                    integer_word::<PAIR>(u64::from(values.is_set(i)) ^ BOOLEAN_HASH_DOMAIN)
                };
                *dst = if combine { extend::<PAIR>(*dst, h) } else { h };
            }
        }
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &i32| integer_word::<PAIR>(
                val as i64 as u64
            ));
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &i64| integer_word::<PAIR>(
                val as u64
            ));
        }
        FlatVector::Int8 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &i8| integer_word::<PAIR>(
                val as u64
            ));
        }
        FlatVector::Int16 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &i16| integer_word::<PAIR>(
                val as u64
            ));
        }
        FlatVector::UInt8 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &u8| integer_word::<PAIR>(
                u64::from(val)
            ));
        }
        FlatVector::UInt16 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &u16| integer_word::<PAIR>(
                u64::from(val)
            ));
        }
        FlatVector::UInt32 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &u32| integer_word::<PAIR>(
                u64::from(val)
            ));
        }
        FlatVector::UInt64 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &u64| integer_word::<PAIR>(
                val
            ));
        }
        FlatVector::Float32 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &f32| integer_word::<PAIR>(
                u64::from(canonical_f32_bits(val))
            ));
        }
        FlatVector::Decimal128 {
            values,
            nulls,
            scale,
            ..
        } => {
            hash_slice_items!(
                values.as_slice(),
                nulls,
                |&val: &i128| integer_word::<PAIR>(decimal_hash_bits(val, *scale))
            );
        }
        FlatVector::Float64 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &f64| integer_word::<PAIR>(
                canonical_f64_bits(val)
            ));
        }
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } => {
            hash_slice_items!(views.as_slice(), nulls, |view: &StringView| {
                hash_bytes(view.as_bytes(buffers))
            });
        }
        FlatVector::Binary {
            views,
            buffers,
            nulls,
        } => {
            hash_slice_items!(
                views.as_slice(),
                nulls,
                |view: &crate::vector::BinaryView| { hash_bytes(view.0.as_bytes(buffers)) }
            );
        }
        FlatVector::Variant {
            slices,
            arena,
            nulls,
        } => {
            let arena_bytes = arena.as_slice();
            hash_slice_items!(
                slices.as_slice(),
                nulls,
                |s: &crate::vector::VariantSlice| { hash_value(s.as_variant(arena_bytes)) }
            );
        }
    }
}

fn decimal_hash_bits(v: i128, s: i8) -> u64 {
    let (v, s) = goose_ir::decimal::normalize(v, s);
    if s == 0 && i64::try_from(v).is_ok() {
        return v as u64;
    }
    combine_hash(v as u64, combine_hash((v >> 64) as u64, s as u64))
}

fn hash_scalar<const PAIR: bool>(v: &ScalarValue) -> u64 {
    match v {
        ScalarValue::Null(_) => NULL_HASH,
        ScalarValue::Boolean(b) => integer_word::<PAIR>(u64::from(*b) ^ BOOLEAN_HASH_DOMAIN),
        ScalarValue::Int32(x) | ScalarValue::Date32(x) => integer_word::<PAIR>(*x as i64 as u64),
        ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => integer_word::<PAIR>(*x as u64),
        ScalarValue::Int8(x) => integer_word::<PAIR>(*x as u64),
        ScalarValue::Int16(x) => integer_word::<PAIR>(*x as u64),
        ScalarValue::UInt8(x) => integer_word::<PAIR>(u64::from(*x)),
        ScalarValue::UInt16(x) => integer_word::<PAIR>(u64::from(*x)),
        ScalarValue::UInt32(x) => integer_word::<PAIR>(u64::from(*x)),
        ScalarValue::UInt64(x) => integer_word::<PAIR>(*x),
        ScalarValue::Float32(x) => integer_word::<PAIR>(u64::from(canonical_f32_bits(*x))),
        ScalarValue::Decimal128(v, _, s) => integer_word::<PAIR>(decimal_hash_bits(*v, *s)),
        ScalarValue::Float64(x) => integer_word::<PAIR>(canonical_f64_bits(*x)),
        ScalarValue::Utf8(s) => hash_bytes(s.as_bytes()),
        ScalarValue::Binary(b) => hash_bytes(b),
        ScalarValue::Variant(v) => hash_value(v.as_ref()),
    }
}

/// Directly hashes a `Vector::Dictionary` backed by a `FlatVector` without flattening or
/// repacking variable-width string/binary/variant buffers.
fn fill_dict_flat_hashes<const PAIR: bool>(
    flat: &FlatVector,
    indices: &[u32],
    dict_nulls: Option<&crate::bitmap::Bitmap>,
    hashes: &mut [u64],
    combine: bool,
) {
    macro_rules! hash_indexed {
        ($slice:expr, $val_nulls:expr, $hash_item:expr) => {{
            let slice = $slice;
            let val_nulls = $val_nulls.as_ref();
            match (dict_nulls, val_nulls, combine) {
                (None, None, false) => {
                    for (dst, &idx) in hashes.iter_mut().zip(indices) {
                        *dst = $hash_item(&slice[idx as usize]);
                    }
                }
                (None, None, true) => {
                    for (dst, &idx) in hashes.iter_mut().zip(indices) {
                        *dst = extend::<PAIR>(*dst, $hash_item(&slice[idx as usize]));
                    }
                }
                (None, Some(vn), false) => {
                    for (dst, &idx) in hashes.iter_mut().zip(indices) {
                        let i = idx as usize;
                        *dst = if vn.is_set(i) {
                            $hash_item(&slice[i])
                        } else {
                            NULL_HASH
                        };
                    }
                }
                (None, Some(vn), true) => {
                    for (dst, &idx) in hashes.iter_mut().zip(indices) {
                        let i = idx as usize;
                        let h = if vn.is_set(i) {
                            $hash_item(&slice[i])
                        } else {
                            NULL_HASH
                        };
                        *dst = extend::<PAIR>(*dst, h);
                    }
                }
                _ => {
                    for (row, (dst, &idx)) in hashes.iter_mut().zip(indices).enumerate() {
                        let h = if dict_nulls.is_some_and(|n| !n.is_set(row)) {
                            NULL_HASH
                        } else {
                            let i = idx as usize;
                            if val_nulls.is_some_and(|n| !n.is_set(i)) {
                                NULL_HASH
                            } else {
                                $hash_item(&slice[i])
                            }
                        };
                        *dst = if combine { extend::<PAIR>(*dst, h) } else { h };
                    }
                }
            }
        }};
    }

    match flat {
        FlatVector::Boolean { values, nulls, .. } => {
            let val_nulls = nulls.as_ref();
            for (row, (dst, &idx)) in hashes.iter_mut().zip(indices).enumerate() {
                let h = if dict_nulls.is_some_and(|n| !n.is_set(row)) {
                    NULL_HASH
                } else {
                    let i = idx as usize;
                    if val_nulls.is_some_and(|n| !n.is_set(i)) {
                        NULL_HASH
                    } else {
                        integer_word::<PAIR>(u64::from(values.is_set(i)) ^ BOOLEAN_HASH_DOMAIN)
                    }
                };
                *dst = if combine { extend::<PAIR>(*dst, h) } else { h };
            }
        }
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &i32| integer_word::<PAIR>(
                val as i64 as u64
            ));
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &i64| integer_word::<PAIR>(
                val as u64
            ));
        }
        FlatVector::Int8 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &i8| integer_word::<PAIR>(
                val as u64
            ));
        }
        FlatVector::Int16 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &i16| integer_word::<PAIR>(
                val as u64
            ));
        }
        FlatVector::UInt8 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &u8| integer_word::<PAIR>(
                u64::from(val)
            ));
        }
        FlatVector::UInt16 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &u16| integer_word::<PAIR>(
                u64::from(val)
            ));
        }
        FlatVector::UInt32 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &u32| integer_word::<PAIR>(
                u64::from(val)
            ));
        }
        FlatVector::UInt64 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &u64| integer_word::<PAIR>(
                val
            ));
        }
        FlatVector::Float32 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &f32| integer_word::<PAIR>(
                u64::from(canonical_f32_bits(val))
            ));
        }
        FlatVector::Decimal128 {
            values,
            nulls,
            scale,
            ..
        } => {
            hash_indexed!(
                values.as_slice(),
                nulls,
                |&val: &i128| integer_word::<PAIR>(decimal_hash_bits(val, *scale))
            );
        }
        FlatVector::Float64 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &f64| integer_word::<PAIR>(
                canonical_f64_bits(val)
            ));
        }
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } => {
            hash_indexed!(views.as_slice(), nulls, |view: &StringView| {
                hash_bytes(view.as_bytes(buffers))
            });
        }
        FlatVector::Binary {
            views,
            buffers,
            nulls,
        } => {
            hash_indexed!(
                views.as_slice(),
                nulls,
                |view: &crate::vector::BinaryView| hash_bytes(view.0.as_bytes(buffers))
            );
        }
        FlatVector::Variant {
            slices,
            arena,
            nulls,
        } => {
            let arena_bytes = arena.as_slice();
            hash_indexed!(
                slices.as_slice(),
                nulls,
                |s: &crate::vector::VariantSlice| hash_value(s.as_variant(arena_bytes))
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::ScalarValue;

    use super::*;
    use crate::bitmap::Bitmap;
    use crate::buffer::AlignedBuffer;
    use crate::vector::DictionaryVector;

    #[test]
    fn direct_dictionary_hash_matches_flat_across_nulls_and_combine() {
        // dict_len (64) > num_rows (8) forces the direct indexed dictionary hash path.
        let values: Vec<_> = (0..64)
            .map(|i| {
                if i % 7 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else if i % 2 == 0 {
                    ScalarValue::Utf8(format!("short_{i}"))
                } else {
                    ScalarValue::Utf8(format!("out_of_line_dictionary_string_entry_{i:04}"))
                }
            })
            .collect();
        let labels = Arc::new(Vector::from_scalars(&DataType::Utf8, &values).unwrap());
        let dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0u32, 1, 7, 13, 999, 24, 63, 1]),
            values: labels,
            nulls: Some(Bitmap::from_bools(&[
                true, true, true, true, false, true, true, true,
            ])),
        });
        let flat = Vector::Flat(dict.to_flat());
        for width in [1usize, 2, 3] {
            for index in 0..width {
                let mut h_dict = vec![0x9e37_79b9_7f4a_7c15u64; 8];
                let mut h_flat = h_dict.clone();
                hash_key_column(&dict, &mut h_dict, index, width);
                hash_key_column(&flat, &mut h_flat, index, width);
                assert_eq!(h_dict, h_flat, "mismatch width={width} index={index}");
            }
        }
    }
}
