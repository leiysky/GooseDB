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

//! Flat typed columnar accumulators: one column of per-group state for each
//! aggregate, with monomorphized inner loops and no per-row dispatch.

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;

use super::f64_gt_sql;
use super::f64_lt_sql;
use super::scalar_as_f64;
use super::scalar_heap_bytes;
use super::AggSlot;
use super::AggSpec;
use super::ViewExtrema;
use crate::operators::hash_agg::count_distinct::DistinctCounts;
use crate::operators::hash_agg::extended;
use crate::operators::hash_agg::numeric::NumericAcc;

pub(in crate::operators::hash_agg) enum TypedAccCol {
    Numeric(NumericAcc),
    ViewExtrema(ViewExtrema),
    Distinct(DistinctCounts),
    Count(Vec<u64>),
    SumI64 {
        sums: Vec<i128>,
        has_val: Vec<u8>,
    },
    SumF64 {
        sums: Vec<f64>,
        has_val: Vec<u8>,
    },
    Avg {
        sums: Vec<f64>,
        counts: Vec<u64>,
    },
    ExtremumI64 {
        vals: Vec<i64>,
        has_val: Vec<u8>,
        is_min: bool,
    },
    ExtremumF64 {
        vals: Vec<f64>,
        has_val: Vec<u8>,
        is_min: bool,
    },
    Fallback(Vec<AggSlot>),
}

impl TypedAccCol {
    pub(super) fn new(spec: &AggSpec) -> Self {
        if spec.distinct {
            return if spec.func == AggFunc::Count {
                Self::Distinct(DistinctCounts::new(&spec.input_type))
            } else {
                Self::Fallback(Vec::new())
            };
        }
        if let Some(col) = NumericAcc::new(spec) {
            return Self::Numeric(col);
        }
        match spec.func {
            AggFunc::Count => Self::Count(Vec::new()),
            AggFunc::Sum => match spec.output_type {
                DataType::Int32 | DataType::Int64 | DataType::UInt64 => Self::SumI64 {
                    sums: Vec::new(),
                    has_val: Vec::new(),
                },
                _ => Self::SumF64 {
                    sums: Vec::new(),
                    has_val: Vec::new(),
                },
            },
            AggFunc::Avg => Self::Avg {
                sums: Vec::new(),
                counts: Vec::new(),
            },
            AggFunc::Min | AggFunc::Max => {
                let is_min = spec.func == AggFunc::Min;
                match spec.output_type {
                    ref dt
                        if dt.is_integer()
                            || matches!(dt, DataType::Date32 | DataType::TimestampMicros) =>
                    {
                        Self::ExtremumI64 {
                            vals: Vec::new(),
                            has_val: Vec::new(),
                            is_min,
                        }
                    }
                    DataType::Utf8 | DataType::Binary | DataType::Variant => {
                        Self::ViewExtrema(ViewExtrema {
                            values: Vec::new(),
                            is_min,
                        })
                    }
                    DataType::Float32 | DataType::Float64 => Self::ExtremumF64 {
                        vals: Vec::new(),
                        has_val: Vec::new(),
                        is_min,
                    },
                    _ => Self::Fallback(Vec::new()),
                }
            }
            _ => Self::Fallback(Vec::new()),
        }
    }

    pub(super) fn approx_memory_bytes(&self, spec: &AggSpec) -> usize {
        match self {
            Self::Numeric(col) => col.approx_memory_bytes(),
            Self::ViewExtrema(col) => col.values.iter().fold(
                col.values
                    .capacity()
                    .saturating_mul(size_of::<ScalarValue>()),
                |sum, v| sum.saturating_add(scalar_heap_bytes(v)),
            ),
            Self::Distinct(col) => col.approx_memory_bytes(),
            Self::Count(v) => v.capacity().saturating_mul(std::mem::size_of::<u64>()),
            Self::SumI64 { sums, has_val } => sums
                .capacity()
                .saturating_mul(std::mem::size_of::<i128>())
                .saturating_add(has_val.capacity()),
            Self::ExtremumI64 {
                vals: sums,
                has_val,
                ..
            } => sums
                .capacity()
                .saturating_mul(std::mem::size_of::<i64>())
                .saturating_add(has_val.capacity()),
            Self::SumF64 { sums, has_val }
            | Self::ExtremumF64 {
                vals: sums,
                has_val,
                ..
            } => sums
                .capacity()
                .saturating_mul(std::mem::size_of::<f64>())
                .saturating_add(has_val.capacity()),
            Self::Avg { sums, counts } => sums
                .capacity()
                .saturating_mul(std::mem::size_of::<f64>())
                .saturating_add(counts.capacity().saturating_mul(std::mem::size_of::<u64>())),
            Self::Fallback(slots) => {
                let dynamic = if spec.func.uses_moments() && !spec.distinct {
                    // Each group owns exactly one fixed-size ExtendedAgg with inline moments.
                    slots
                        .len()
                        .saturating_mul(size_of::<extended::ExtendedAgg>())
                } else {
                    slots.iter().fold(0usize, |sum, slot| {
                        sum.saturating_add(slot.approx_memory_bytes())
                    })
                };
                slots
                    .capacity()
                    .saturating_mul(size_of::<AggSlot>())
                    .saturating_add(dynamic)
            }
        }
    }

    #[inline]
    pub(super) fn push_default(&mut self, spec: &AggSpec) {
        match self {
            Self::Count(v) => v.push(0),
            Self::SumI64 { sums, has_val } => {
                sums.push(0);
                has_val.push(0);
            }
            Self::SumF64 { sums, has_val } => {
                sums.push(0.0);
                has_val.push(0);
            }
            Self::Avg { sums, counts } => {
                sums.push(0.0);
                counts.push(0);
            }
            Self::ExtremumI64 {
                vals,
                has_val,
                is_min,
            } => {
                vals.push(if *is_min { i64::MAX } else { i64::MIN });
                has_val.push(0);
            }
            Self::ExtremumF64 {
                vals,
                has_val,
                is_min,
            } => {
                vals.push(if *is_min {
                    f64::INFINITY
                } else {
                    f64::NEG_INFINITY
                });
                has_val.push(0);
            }
            Self::Distinct(col) => col.push(),
            Self::Numeric(col) => col.push(),
            Self::ViewExtrema(col) => col.values.push(ScalarValue::Null(spec.output_type.clone())),
            Self::Fallback(v) => v.push(AggSlot::new(spec)),
        }
    }

    pub(super) fn reserve(&mut self, extra: usize) {
        match self {
            Self::Count(v) => v.reserve(extra),
            Self::SumI64 { sums, has_val } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
            Self::ExtremumI64 {
                vals: sums,
                has_val,
                ..
            } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
            Self::SumF64 { sums, has_val }
            | Self::ExtremumF64 {
                vals: sums,
                has_val,
                ..
            } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
            Self::Avg { sums, counts } => {
                sums.reserve(extra);
                counts.reserve(extra);
            }
            Self::Distinct(col) => col.reserve(extra),
            Self::Numeric(col) => col.reserve(extra),
            Self::ViewExtrema(col) => col.values.reserve(extra),
            Self::Fallback(v) => v.reserve(extra),
        }
    }

    #[inline]
    pub(super) fn merge_entry_from(&mut self, dst: usize, src_col: &TypedAccCol, src: usize) {
        match (self, src_col) {
            (Self::Count(a), Self::Count(b)) => a[dst] += b[src],
            (
                Self::SumI64 {
                    sums: sa,
                    has_val: ha,
                },
                Self::SumI64 {
                    sums: sb,
                    has_val: hb,
                },
            ) if hb[src] != 0 => {
                sa[dst] = sa[dst].saturating_add(sb[src]);
                ha[dst] = 1;
            }
            (
                Self::SumF64 {
                    sums: sa,
                    has_val: ha,
                },
                Self::SumF64 {
                    sums: sb,
                    has_val: hb,
                },
            ) if hb[src] != 0 => {
                sa[dst] += sb[src];
                ha[dst] = 1;
            }
            (
                Self::Avg {
                    sums: sa,
                    counts: ca,
                },
                Self::Avg {
                    sums: sb,
                    counts: cb,
                },
            ) => {
                sa[dst] += sb[src];
                ca[dst] += cb[src];
            }
            (
                Self::ExtremumI64 {
                    vals: va,
                    has_val: ha,
                    is_min,
                },
                Self::ExtremumI64 {
                    vals: vb,
                    has_val: hb,
                    ..
                },
            ) if hb[src] != 0 => {
                let better = if *is_min {
                    vb[src] < va[dst]
                } else {
                    vb[src] > va[dst]
                };
                if ha[dst] == 0 || better {
                    va[dst] = vb[src];
                    ha[dst] = 1;
                }
            }
            (
                Self::ExtremumF64 {
                    vals: va,
                    has_val: ha,
                    is_min,
                },
                Self::ExtremumF64 {
                    vals: vb,
                    has_val: hb,
                    ..
                },
            ) if hb[src] != 0 => {
                let better = if *is_min {
                    f64_lt_sql(vb[src], va[dst])
                } else {
                    f64_gt_sql(vb[src], va[dst])
                };
                if ha[dst] == 0 || better {
                    va[dst] = vb[src];
                    ha[dst] = 1;
                }
            }
            (Self::SumI64 { .. }, Self::SumI64 { .. })
            | (Self::SumF64 { .. }, Self::SumF64 { .. })
            | (Self::ExtremumI64 { .. }, Self::ExtremumI64 { .. })
            | (Self::ExtremumF64 { .. }, Self::ExtremumF64 { .. }) => {}
            (Self::Distinct(a), Self::Distinct(b)) => a.merge(dst, b, src),
            (Self::Numeric(a), Self::Numeric(b)) => a.merge(dst, b, src),
            (Self::ViewExtrema(a), Self::ViewExtrema(b)) => a.add_scalar(dst, &b.values[src]),
            (Self::Fallback(a), Self::Fallback(b)) => a[dst].merge(&b[src]),
            _ => unreachable!(),
        }
    }

    #[inline]
    pub(in crate::operators::hash_agg) fn add_scalar_at(&mut self, gid: usize, sv: &ScalarValue) {
        if sv.is_null() {
            return;
        }
        match self {
            Self::Count(c) => c[gid] += 1,
            Self::SumI64 { sums, has_val } => {
                if let Some(v) = sv.as_integer() {
                    sums[gid] = sums[gid].saturating_add(v);
                    has_val[gid] = 1;
                }
            }
            Self::SumF64 { sums, has_val } => {
                if let Some(v) = scalar_as_f64(sv) {
                    sums[gid] += v;
                    has_val[gid] = 1;
                }
            }
            Self::Avg { sums, counts } => {
                if let Some(v) = scalar_as_f64(sv) {
                    sums[gid] += v;
                    counts[gid] += 1;
                }
            }
            Self::ExtremumI64 {
                vals,
                has_val,
                is_min,
            } => {
                let v = match sv {
                    ScalarValue::Date32(x) => i64::from(*x),
                    ScalarValue::TimestampMicros(x) => *x,
                    ScalarValue::UInt64(x) => (*x as i64) ^ i64::MIN,
                    _ => match sv.as_integer() {
                        Some(v) => v as i64,
                        None => return,
                    },
                };
                if has_val[gid] == 0
                    || if *is_min {
                        v < vals[gid]
                    } else {
                        v > vals[gid]
                    }
                {
                    vals[gid] = v;
                    has_val[gid] = 1;
                }
            }
            Self::ExtremumF64 {
                vals,
                has_val,
                is_min,
            } => {
                if let Some(v) = scalar_as_f64(sv) {
                    if has_val[gid] == 0
                        || if *is_min {
                            f64_lt_sql(v, vals[gid])
                        } else {
                            f64_gt_sql(v, vals[gid])
                        }
                    {
                        vals[gid] = v;
                        has_val[gid] = 1;
                    }
                }
            }
            Self::Distinct(col) => col.add(gid, sv),
            Self::Numeric(col) => col.add_scalar(gid, sv),
            Self::ViewExtrema(col) => col.add_scalar(gid, sv),
            Self::Fallback(slots) => slots[gid].add_scalar(sv),
        }
    }
}
