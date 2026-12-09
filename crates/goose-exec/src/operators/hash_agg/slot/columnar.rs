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

//! Per-operator set of typed accumulators, one column per aggregate.

use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::Vector;

use super::signed_sum_from_parts;
use super::AggSlot;
use super::AggSpec;
use super::HashAggMode;
use super::TypedAccCol;
use crate::error::ExecError;
use crate::operators::hash_agg::count_distinct::DistinctCounts;

pub struct ColumnarAccs {
    pub(in crate::operators::hash_agg) cols: Vec<TypedAccCol>,
    pub(in crate::operators::hash_agg) specs: Arc<Vec<AggSpec>>,
    pub(in crate::operators::hash_agg) decimal_pairs: Vec<(usize, usize)>,
}

impl ColumnarAccs {
    pub(in crate::operators::hash_agg) fn new(specs: Arc<Vec<AggSpec>>) -> Self {
        Self::with_columns(specs, TypedAccCol::new)
    }

    pub(in crate::operators::hash_agg) fn grouped(specs: Arc<Vec<AggSpec>>) -> Self {
        Self::with_columns(specs, |spec| {
            if spec.distinct && spec.func == AggFunc::Count {
                TypedAccCol::Distinct(DistinctCounts::grouped(&spec.input_type))
            } else {
                TypedAccCol::new(spec)
            }
        })
    }

    fn with_columns(specs: Arc<Vec<AggSpec>>, init: impl Fn(&AggSpec) -> TypedAccCol) -> Self {
        let cols = specs.iter().map(init).collect();
        let decimal_pairs = crate::operators::hash_agg::filtered::decimal_pairs(&specs);
        Self {
            cols,
            specs,
            decimal_pairs,
        }
    }

    #[inline]
    pub(in crate::operators::hash_agg) fn push_group(&mut self) {
        for (col, spec) in self.cols.iter_mut().zip(self.specs.iter()) {
            col.push_default(spec);
        }
    }

    pub(in crate::operators::hash_agg) fn reserve(&mut self, extra: usize) {
        for col in &mut self.cols {
            col.reserve(extra);
        }
    }

    #[inline]
    pub(in crate::operators::hash_agg) fn merge_group_from(
        &mut self,
        dst_gid: usize,
        src: &ColumnarAccs,
        src_gid: usize,
    ) {
        for (dst_col, src_col) in self.cols.iter_mut().zip(src.cols.iter()) {
            dst_col.merge_entry_from(dst_gid, src_col, src_gid);
        }
    }

    /// Partial state columns are either flat or constant for the input batch.
    pub(in crate::operators::hash_agg) fn merge_partials(
        &mut self,
        gids: &[u32],
        selected: &[usize],
        columns: &[Arc<Vector>],
    ) -> exn::Result<(), ExecError> {
        enum FlatOrOwned<'a> {
            Borrowed(&'a FlatVector),
            Owned(FlatVector),
        }
        impl<'a> FlatOrOwned<'a> {
            fn as_flat(&self) -> &FlatVector {
                match self {
                    Self::Borrowed(f) => f,
                    Self::Owned(f) => f,
                }
            }
        }
        enum Int64Col<'a> {
            Flat {
                values: &'a [i64],
                nulls: Option<&'a Bitmap>,
            },
            Const(Option<i64>),
        }
        let mut offset = 0;
        for (col, spec) in self.cols.iter_mut().zip(self.specs.iter()) {
            let states = &columns[offset..];
            let pairs = gids.iter().enumerate().map(|(i, &g)| {
                (
                    g as usize,
                    if selected.is_empty() { i } else { selected[i] },
                )
            });
            let flat = |i: usize| -> Result<FlatOrOwned<'_>, ExecError> {
                match states.get(i).map(Arc::as_ref) {
                    Some(Vector::Flat(f)) => Ok(FlatOrOwned::Borrowed(f)),
                    Some(Vector::Constant(c)) => {
                        Ok(FlatOrOwned::Owned(Vector::Constant(c.clone()).to_flat()))
                    }
                    _ => Err(ExecError::internal("Missing flat aggregate partial state")),
                }
            };
            let int64_col = |i: usize,
                             err_msg: &'static str|
             -> exn::Result<Int64Col<'_>, ExecError> {
                match states.get(i).map(Arc::as_ref) {
                    Some(Vector::Flat(FlatVector::Int64 { values, nulls })) => Ok(Int64Col::Flat {
                        values: values.as_slice(),
                        nulls: nulls.as_ref(),
                    }),
                    Some(Vector::Constant(c)) => match &c.value {
                        ScalarValue::Int64(v) => Ok(Int64Col::Const(Some(*v))),
                        ScalarValue::Null(DataType::Int64) => Ok(Int64Col::Const(None)),
                        _ => Err(exn::Exn::new(ExecError::invalid_sql(err_msg))),
                    },
                    Some(Vector::Flat(_)) => Err(exn::Exn::new(ExecError::invalid_sql(err_msg))),
                    _ => Err(exn::Exn::new(ExecError::internal(
                        "Missing flat aggregate partial state",
                    ))),
                }
            };
            offset += match col {
                TypedAccCol::Count(counts) => {
                    match int64_col(0, "Invalid partial COUNT")? {
                        Int64Col::Flat { values, nulls } => {
                            for (g, r) in pairs {
                                if nulls.is_none_or(|n| n.is_set(r)) {
                                    let partial = u64::try_from(values[r]).map_err(|_| {
                                        ExecError::internal("Negative partial aggregate count")
                                    })?;
                                    counts[g] += partial;
                                }
                            }
                        }
                        Int64Col::Const(Some(v)) => {
                            let mut partial = None;
                            for (g, _) in pairs {
                                let c = match partial {
                                    Some(c) => c,
                                    None => {
                                        let c = u64::try_from(v).map_err(|_| {
                                            ExecError::internal("Negative partial aggregate count")
                                        })?;
                                        partial = Some(c);
                                        c
                                    }
                                };
                                counts[g] += c;
                            }
                        }
                        Int64Col::Const(None) => {}
                    }
                    1
                }
                TypedAccCol::SumI64 { sums, has_val } if spec.has_signed_sum_state() => {
                    let err = "Invalid signed SUM partial state";
                    let low_col = int64_col(0, err)?;
                    let high_col = int64_col(1, err)?;
                    match (low_col, high_col) {
                        (
                            Int64Col::Flat {
                                values: low,
                                nulls: low_valid,
                            },
                            Int64Col::Const(Some(high_val)),
                        ) => {
                            for (group, row) in pairs {
                                if low_valid.is_some_and(|mask| !mask.is_set(row)) {
                                    exn::bail!(ExecError::invalid_sql(
                                        "Inconsistent signed SUM partial validity"
                                    ));
                                }
                                sums[group] = sums[group]
                                    .checked_add(signed_sum_from_parts(low[row], high_val))
                                    .ok_or_else(|| {
                                        ExecError::overflow(
                                            "Signed SUM partial state exceeds 128 bits",
                                        )
                                    })?;
                                has_val[group] = 1;
                            }
                        }
                        (low_col, high_col) => {
                            for (group, row) in pairs {
                                let lo = match low_col {
                                    Int64Col::Flat { values, nulls } => nulls
                                        .is_none_or(|mask| mask.is_set(row))
                                        .then(|| values[row]),
                                    Int64Col::Const(v) => v,
                                };
                                let hi = match high_col {
                                    Int64Col::Flat { values, nulls } => nulls
                                        .is_none_or(|mask| mask.is_set(row))
                                        .then(|| values[row]),
                                    Int64Col::Const(v) => v,
                                };
                                match (lo, hi) {
                                    (Some(l), Some(h)) => {
                                        sums[group] = sums[group]
                                            .checked_add(signed_sum_from_parts(l, h))
                                            .ok_or_else(|| {
                                                ExecError::overflow(
                                                    "Signed SUM partial state exceeds 128 bits",
                                                )
                                            })?;
                                        has_val[group] = 1;
                                    }
                                    (None, None) => {}
                                    _ => {
                                        exn::bail!(ExecError::invalid_sql(
                                            "Inconsistent signed SUM partial validity"
                                        ));
                                    }
                                }
                            }
                        }
                    }
                    2
                }
                TypedAccCol::Avg { sums, counts } => {
                    let f0 = flat(0)?;
                    let FlatVector::Float64 {
                        values: s,
                        nulls: sn,
                    } = f0.as_flat()
                    else {
                        return Err(exn::Exn::new(ExecError::invalid_sql("Invalid partial AVG")));
                    };
                    match int64_col(1, "Invalid partial AVG")? {
                        Int64Col::Flat {
                            values: c,
                            nulls: cn,
                        } => {
                            for (g, r) in pairs {
                                if sn.as_ref().is_none_or(|n| n.is_set(r))
                                    && cn.is_none_or(|n| n.is_set(r))
                                {
                                    let partial = u64::try_from(c[r]).map_err(|_| {
                                        ExecError::internal("Negative partial aggregate count")
                                    })?;
                                    sums[g] += s[r];
                                    counts[g] += partial;
                                }
                            }
                        }
                        Int64Col::Const(Some(c_val)) => {
                            let mut partial = None;
                            for (g, r) in pairs {
                                if sn.as_ref().is_none_or(|n| n.is_set(r)) {
                                    let c = match partial {
                                        Some(c) => c,
                                        None => {
                                            let c = u64::try_from(c_val).map_err(|_| {
                                                ExecError::internal(
                                                    "Negative partial aggregate count",
                                                )
                                            })?;
                                            partial = Some(c);
                                            c
                                        }
                                    };
                                    sums[g] += s[r];
                                    counts[g] += c;
                                }
                            }
                        }
                        Int64Col::Const(None) => {}
                    }
                    2
                }
                TypedAccCol::Fallback(slots) if spec.func.is_extended() => {
                    let width = spec.partial_col_count();
                    let first = flat(0)?;
                    let second = if width == 2 { Some(flat(1)?) } else { None };
                    for (group, row) in pairs {
                        let AggSlot::Extended(state) = &mut slots[group] else {
                            unreachable!()
                        };
                        state.merge_partial(
                            first.as_flat().get_scalar(row),
                            second.as_ref().map(|v| v.as_flat().get_scalar(row)),
                        )?;
                    }
                    width
                }
                TypedAccCol::Numeric(col) => col.merge_partials(states, pairs)?,
                _ if matches!(spec.func, AggFunc::Min | AggFunc::Max | AggFunc::Sum) => {
                    let f0 = flat(0)?;
                    match f0 {
                        FlatOrOwned::Borrowed(_) => {
                            col.update_grouped(spec, gids, selected, Some(states[0].as_ref()));
                        }
                        FlatOrOwned::Owned(owned) => {
                            let v = Vector::Flat(owned);
                            col.update_grouped(spec, gids, selected, Some(&v));
                        }
                    }
                    1
                }
                _ => {
                    return Err(exn::Exn::new(ExecError::invalid_sql(
                        "Unsupported partial aggregate state",
                    )));
                }
            };
        }
        Ok(())
    }

    pub(in crate::operators::hash_agg) fn approx_memory_bytes(&self) -> usize {
        let pair_bytes = self
            .decimal_pairs
            .capacity()
            .saturating_mul(std::mem::size_of::<(usize, usize)>());
        self.cols.iter().zip(self.specs.iter()).fold(
            self.cols
                .capacity()
                .saturating_mul(std::mem::size_of::<TypedAccCol>())
                .saturating_add(pair_bytes),
            |acc, (c, spec)| acc.saturating_add(c.approx_memory_bytes(spec)),
        )
    }

    pub(in crate::operators::hash_agg) fn emit_columns(
        &self,
        start: usize,
        len: usize,
        mode: HashAggMode,
    ) -> exn::Result<Vec<Arc<Vector>>, ExecError> {
        let mut out = Vec::with_capacity(self.specs.len() * 2);
        for (col, spec) in self.cols.iter().zip(self.specs.iter()) {
            out.extend(col.emit_slice(start, len, spec, mode.clone())?);
        }
        Ok(out)
    }
}
