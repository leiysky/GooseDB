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

//! Emission of typed accumulator state as partial-state or final columns.

use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::Vector;

use super::build_validity_from_flags;
use super::finish_signed_sum;
use super::AggSlot;
use super::AggSpec;
use super::HashAggMode;
use super::TypedAccCol;
use crate::error::ExecError;

fn map_aligned_buffer<S: Copy, D: Copy + Default + Send + Sync + 'static>(
    src: &[S],
    f: impl Fn(S) -> D,
) -> AlignedBuffer<D> {
    let mut mb = MutableBuffer::<D>::with_capacity(src.len());
    for &v in src {
        mb.push(f(v));
    }
    mb.freeze()
}

impl TypedAccCol {
    pub(in crate::operators::hash_agg) fn emit_slice(
        &self,
        start: usize,
        len: usize,
        spec: &AggSpec,
        mode: HashAggMode,
    ) -> exn::Result<Vec<Arc<Vector>>, ExecError> {
        let end = start + len;
        match self {
            Self::Count(counts) => {
                let slice = &counts[start..end];
                if mode == HashAggMode::Partial {
                    if let Some(&first) = slice.first() {
                        if slice[1..].iter().all(|&c| c == first) {
                            return Ok(vec![Arc::new(Vector::new_constant(
                                ScalarValue::Int64(first as i64),
                                slice.len(),
                            ))]);
                        }
                    }
                }
                Ok(vec![Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: map_aligned_buffer(slice, |c| c as i64),
                    nulls: None,
                }))])
            }
            Self::SumI64 { sums, has_val } => {
                let flags = &has_val[start..end];
                if mode == HashAggMode::Partial && spec.has_signed_sum_state() {
                    let sums = &sums[start..end];
                    let nulls = build_validity_from_flags(flags);
                    let high = if nulls.is_none() {
                        if let Some(&first) = sums.first() {
                            let first_hi = (first >> 64) as i64;
                            if sums[1..].iter().all(|&s| (s >> 64) as i64 == first_hi) {
                                Some(Arc::new(Vector::new_constant(
                                    ScalarValue::Int64(first_hi),
                                    sums.len(),
                                )))
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    let high = high.unwrap_or_else(|| {
                        Arc::new(Vector::Flat(FlatVector::Int64 {
                            values: map_aligned_buffer(sums, |sum| (sum >> 64) as i64),
                            nulls: nulls.clone(),
                        }))
                    });
                    return Ok(vec![
                        Arc::new(Vector::Flat(FlatVector::Int64 {
                            values: map_aligned_buffer(sums, |sum| sum as i64),
                            nulls,
                        })),
                        high,
                    ]);
                }
                if spec.output_type == DataType::UInt64 {
                    let mut values = MutableBuffer::with_capacity(len);
                    for &sum in &sums[start..end] {
                        values.push(
                            u64::try_from(sum)
                                .map_err(|_| ExecError::overflow("Unsigned SUM overflow"))?,
                        );
                    }
                    return Ok(vec![Arc::new(Vector::Flat(FlatVector::UInt64 {
                        values: values.freeze(),
                        nulls: build_validity_from_flags(flags),
                    }))]);
                }
                if spec.output_type == DataType::Int32 {
                    let mut values = MutableBuffer::with_capacity(len);
                    for (&sum, &flag) in sums[start..end].iter().zip(flags) {
                        values.push(if flag != 0 {
                            i32::try_from(sum)
                                .map_err(|_| ExecError::overflow("Integer SUM overflow"))?
                        } else {
                            0
                        });
                    }
                    return Ok(vec![Arc::new(Vector::Flat(FlatVector::Int32 {
                        values: values.freeze(),
                        nulls: build_validity_from_flags(flags),
                    }))]);
                }
                let mut values = MutableBuffer::with_capacity(len);
                for (&sum, &flag) in sums[start..end].iter().zip(flags) {
                    values.push(if flag != 0 {
                        finish_signed_sum(sum)?
                    } else {
                        0
                    });
                }
                Ok(vec![Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: values.freeze(),
                    nulls: build_validity_from_flags(flags),
                }))])
            }
            Self::SumF64 { sums, has_val } => {
                Ok(vec![Arc::new(Vector::Flat(FlatVector::Float64 {
                    values: AlignedBuffer::from_slice(&sums[start..end]),
                    nulls: build_validity_from_flags(&has_val[start..end]),
                }))])
            }
            Self::Avg { sums, counts } => {
                if mode == HashAggMode::Partial {
                    let count_slice = &counts[start..end];
                    let count_vec = if let Some(&first) = count_slice.first() {
                        if count_slice[1..].iter().all(|&c| c == first) {
                            Arc::new(Vector::new_constant(
                                ScalarValue::Int64(first as i64),
                                count_slice.len(),
                            ))
                        } else {
                            Arc::new(Vector::Flat(FlatVector::Int64 {
                                values: map_aligned_buffer(count_slice, |c| c as i64),
                                nulls: None,
                            }))
                        }
                    } else {
                        Arc::new(Vector::Flat(FlatVector::Int64 {
                            values: map_aligned_buffer(count_slice, |c| c as i64),
                            nulls: None,
                        }))
                    };
                    Ok(vec![
                        Arc::new(Vector::Flat(FlatVector::Float64 {
                            values: AlignedBuffer::from_slice(&sums[start..end]),
                            nulls: None,
                        })),
                        count_vec,
                    ])
                } else {
                    let mut mb = MutableBuffer::<f64>::with_capacity(len);
                    let any_zero = counts[start..end].contains(&0);
                    let nulls = if !any_zero {
                        for (&s, &c) in sums[start..end].iter().zip(&counts[start..end]) {
                            mb.push(s / (c as f64));
                        }
                        None
                    } else {
                        let mut bm = MutableBitmap::with_capacity(len);
                        for (&s, &c) in sums[start..end].iter().zip(&counts[start..end]) {
                            if c == 0 {
                                mb.push(0.0);
                                bm.push(false);
                            } else {
                                mb.push(s / (c as f64));
                                bm.push(true);
                            }
                        }
                        Some(bm.freeze())
                    };
                    Ok(vec![Arc::new(Vector::Flat(FlatVector::Float64 {
                        values: mb.freeze(),
                        nulls,
                    }))])
                }
            }
            Self::ExtremumI64 { vals, has_val, .. } => {
                let nulls = build_validity_from_flags(&has_val[start..end]);
                let values = &vals[start..end];
                let vec = goose_vector::macroweave::splice!((Kind, T) in [(Int8, i8), (Int16, i16), (Int32, i32), (UInt8, u8), (UInt16, u16), (UInt32, u32), (Date32, i32)] {
                    match spec.output_type {
                        #(DataType::Kind => FlatVector::Kind { values: map_aligned_buffer(values, |v| v as T), nulls },)*
                        DataType::UInt64 => FlatVector::UInt64 { values: map_aligned_buffer(values, |v| (v ^ i64::MIN) as u64), nulls },
                        DataType::Int64 => FlatVector::Int64 {values: AlignedBuffer::from_slice(values), nulls },
                        DataType::TimestampMicros => FlatVector::TimestampMicros {values: AlignedBuffer::from_slice(values), nulls },
                        _ => unreachable!(),
                    }
                });
                Ok(vec![Arc::new(Vector::Flat(vec))])
            }
            Self::ExtremumF64 { vals, has_val, .. } => {
                let nulls = build_validity_from_flags(&has_val[start..end]);
                let vec = if spec.output_type == DataType::Float32 {
                    FlatVector::Float32 {
                        values: map_aligned_buffer(&vals[start..end], |v| v as f32),
                        nulls,
                    }
                } else {
                    FlatVector::Float64 {
                        values: AlignedBuffer::from_slice(&vals[start..end]),
                        nulls,
                    }
                };
                Ok(vec![Arc::new(Vector::Flat(vec))])
            }
            Self::ViewExtrema(col) => Ok(vec![Arc::new(
                Vector::from_scalars(&spec.output_type, &col.values[start..end])
                    .map_err(ExecError::from_vector)?,
            )]),
            Self::Distinct(col) => Ok(vec![col.emit(start, end)]),
            Self::Numeric(col) => col.emit(start..end, spec, mode),
            // STDDEV_SAMP over a NULL-typed argument keeps row state, but its partial
            // layout is the same (count, mean, m2) triple as the numeric accumulator.
            Self::Fallback(slots)
                if spec.func == AggFunc::StddevSamp && mode == HashAggMode::Partial =>
            {
                let mut counts = MutableBuffer::with_capacity(len);
                let mut means = MutableBuffer::with_capacity(len);
                let mut m2s = MutableBuffer::with_capacity(len);
                for slot in &slots[start..end] {
                    let AggSlot::Stddev { n, mean, m2 } = slot else {
                        unreachable!("STDDEV_SAMP row state")
                    };
                    counts.push(*n as i64);
                    means.push(*mean);
                    m2s.push(*m2);
                }
                Ok(vec![
                    Arc::new(Vector::Flat(FlatVector::Int64 {
                        values: counts.freeze(),
                        nulls: None,
                    })),
                    Arc::new(Vector::Flat(FlatVector::Float64 {
                        values: means.freeze(),
                        nulls: None,
                    })),
                    Arc::new(Vector::Flat(FlatVector::Float64 {
                        values: m2s.freeze(),
                        nulls: None,
                    })),
                ])
            }
            Self::Fallback(slots) if spec.func.is_extended() && mode == HashAggMode::Partial => {
                let fields = spec.partial_fields(0);
                let mut values = vec![Vec::with_capacity(len); fields.len()];
                for slot in &slots[start..end] {
                    let AggSlot::Extended(state) = slot else {
                        unreachable!()
                    };
                    for (dst, value) in values.iter_mut().zip(state.partial(spec)?) {
                        dst.push(value);
                    }
                }
                fields
                    .iter()
                    .zip(values)
                    .map(|(field, values)| {
                        Vector::from_scalars(&field.data_type, &values)
                            .map(Arc::new)
                            .map_err(ExecError::from_vector)
                    })
                    .collect()
            }
            Self::Fallback(slots) => {
                let mut scalars = Vec::with_capacity(len);
                for slot in &slots[start..end] {
                    scalars.push(slot.finalize(&spec.output_type)?);
                }
                Ok(vec![Arc::new(
                    Vector::from_scalars(&spec.output_type, &scalars)
                        .map_err(ExecError::from_vector)?,
                )])
            }
        }
    }
}
