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

//! Accumulate pushed aggregates from selected pages and encode their partial states.

use std::sync::Arc;

use exn::Result;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::ScanAggAdjOp;
use goose_vector::ScanAggOp;
use goose_vector::ScanAggSpec;
use goose_vector::ScanAggStateKind;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use super::GooseMorselCursor;
use super::PayloadSlotData;
use super::V2ColMeta;
use crate::IoError;
use crate::goose_db::paged::PageCodec;
use crate::goose_db::paged::PageDecodeScratch;
use crate::goose_db::paged::PageEncoding;
use crate::goose_db::paged::V2StripeDecomp;
use crate::goose_db::scan::GoosePushedAggPlan;
use crate::goose_db::scan::packed_exec::PackedColPage;
use crate::goose_db::scan::packed_exec::try_update_packed_agg_on_page;

pub(super) const WIDE_DECIMAL_RADIX: i128 = 10_000_000_000_000_000_000;

pub(super) fn build_empty_pushed_agg_batch(
    plan: &GoosePushedAggPlan,
) -> Result<RowVector, IoError> {
    let mut cols: Vec<Arc<Vector>> = Vec::with_capacity(plan.partial_schema.len());
    for spec in &plan.aggs {
        append_agg_state_columns(&spec.state_kind, 0, None, &mut cols)?;
    }
    RowVector::new_with_rows(Arc::clone(&plan.partial_schema), cols, 1)
        .map_err(IoError::from_vector)
}

fn append_agg_state_columns(
    state_kind: &ScanAggStateKind,
    non_null_count: u64,
    val_i128: Option<i128>,
    cols: &mut Vec<Arc<Vector>>,
) -> Result<(), IoError> {
    match state_kind {
        ScanAggStateKind::CountI64 => {
            cols.push(Arc::new(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[non_null_count as i64]),
                nulls: None,
            })));
        }
        ScanAggStateKind::SignedIntSum2 => {
            if non_null_count == 0 {
                let null_i64 = Arc::new(Vector::new_null(DataType::Int64, 1));
                cols.push(Arc::clone(&null_i64));
                cols.push(null_i64);
            } else {
                let sum = val_i128.unwrap_or(0);
                let lo = sum as i64;
                let hi = (sum >> 64) as i64;
                cols.push(Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&[lo]),
                    nulls: None,
                })));
                cols.push(Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&[hi]),
                    nulls: None,
                })));
            }
        }
        ScanAggStateKind::DecimalSum1 { precision, scale } => {
            let dt = DataType::Decimal(*precision, *scale);
            if non_null_count == 0 {
                cols.push(Arc::new(Vector::new_null(dt, 1)));
            } else {
                let sum = val_i128.unwrap_or(0);
                let limit = 10u128.pow(u32::from(*precision));
                if sum.unsigned_abs() >= limit {
                    exn::bail!(IoError::overflow("Decimal SUM overflow"));
                }
                cols.push(Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&[sum]),
                    precision: *precision,
                    scale: *scale,
                    nulls: None,
                })));
            }
        }
        ScanAggStateKind::WideDecimalSum3 { scale } => {
            let sum = if non_null_count == 0 {
                0
            } else {
                val_i128.unwrap_or(0)
            };
            let (low, high) = if sum.unsigned_abs() < WIDE_DECIMAL_RADIX as u128 {
                (sum, 0)
            } else {
                (sum % WIDE_DECIMAL_RADIX, sum / WIDE_DECIMAL_RADIX)
            };
            cols.push(Arc::new(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[non_null_count as i64]),
                nulls: None,
            })));
            cols.push(Arc::new(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[low]),
                precision: 38,
                scale: *scale,
                nulls: None,
            })));
            cols.push(Arc::new(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[high]),
                precision: 38,
                scale: 0,
                nulls: None,
            })));
        }
        ScanAggStateKind::MinMaxScalar { output_type } => {
            if non_null_count == 0 {
                cols.push(Arc::new(Vector::new_null(output_type.clone(), 1)));
            } else {
                let v = val_i128.unwrap_or(0);
                let scalar = match output_type {
                    DataType::Int8 => ScalarValue::Int8(v as i8),
                    DataType::Int16 => ScalarValue::Int16(v as i16),
                    DataType::Int32 => ScalarValue::Int32(v as i32),
                    DataType::Int64 => ScalarValue::Int64(v as i64),
                    DataType::UInt8 => ScalarValue::UInt8(v as u8),
                    DataType::UInt16 => ScalarValue::UInt16(v as u16),
                    DataType::UInt32 => ScalarValue::UInt32(v as u32),
                    DataType::UInt64 => ScalarValue::UInt64(v as u64),
                    DataType::Date32 => ScalarValue::Date32(v as i32),
                    DataType::TimestampMicros => ScalarValue::TimestampMicros(v as i64),
                    DataType::Decimal(p, s) => ScalarValue::Decimal128(v, *p, *s),
                    _ => exn::bail!(IoError::internal("Unsupported pushed extremum type")),
                };
                cols.push(Arc::new(Vector::Flat(
                    Vector::new_constant(scalar, 1).to_flat(),
                )));
            }
        }
    }
    Ok(())
}

impl GooseMorselCursor {
    pub(super) fn compute_pushed_agg_batch(
        &mut self,
        payload_cols: &[usize],
    ) -> Result<RowVector, IoError> {
        let plan = self
            .morsel
            .pushed_agg
            .clone()
            .expect("pushed aggregate plan");
        let num_aggs = plan.aggs.len();
        let mut counts = vec![0u64; num_aggs];
        let mut vals: Vec<Option<i128>> = vec![None; num_aggs];

        let mut pooled = self
            .morsel
            .source_ctx
            .scratch_pool
            .lock()
            .pop()
            .unwrap_or_else(|| (PageDecodeScratch::new(), V2StripeDecomp::new()));

        let col_count = self.columns.len();
        let mut decomp_bufs: Vec<Vec<u8>> = (0..col_count).map(|_| Vec::new()).collect();
        let mut has_decomp: Vec<bool> = vec![false; col_count];
        let mut aux_i64: Vec<i64> = Vec::new();

        let active_pages = std::mem::take(&mut self.active_pages);
        for (slot, (p_idx, sel, mut decoded_cols)) in active_pages.into_iter().enumerate() {
            let (_, p_rows) = self.page_row_starts[p_idx];
            let active_cnt = sel.as_ref().map_or(p_rows, SelectivityVector::active_count);
            if active_cnt == 0 {
                continue;
            }
            has_decomp.fill(false);

            // Decompress full-page candidates once into reusable scratch (or borrow zero-copy when
            // `PageCodec::None`) so packed aggregate kernels execute with zero Vector allocations.
            for &col_idx in payload_cols {
                let needs_values = plan.aggs.iter().any(|spec| match spec.op {
                    ScanAggOp::CountStar => false,
                    ScanAggOp::CountCol { output_slot } => output_slot == col_idx && sel.is_some(),
                    ScanAggOp::SumCol { output_slot }
                    | ScanAggOp::MinCol { output_slot }
                    | ScanAggOp::MaxCol { output_slot } => output_slot == col_idx,
                    ScanAggOp::SumAdjustedProduct {
                        left_slot,
                        right_slot,
                        ..
                    } => left_slot == col_idx || right_slot == col_idx,
                });
                if !needs_values || decoded_cols[col_idx].is_some() {
                    continue;
                }
                let orig_nullable = self.morsel.schema.field(col_idx).nullable;
                let Some(meta) = self.col_metas[col_idx].as_mut() else {
                    continue;
                };
                let entry = &meta.shared.index.pages[p_idx];
                if entry.encoding == PageEncoding::SubBlocks
                    || (!orig_nullable && entry.null_count > 0)
                {
                    continue;
                }
                let bytes = match self.payload_raw[col_idx]
                    .as_ref()
                    .and_then(|slots| slots.get(slot))
                {
                    Some(PayloadSlotData::FullPage(bytes)) => bytes,
                    Some(PayloadSlotData::Decompressed(_)) => {
                        has_decomp[col_idx] = true;
                        continue;
                    }
                    _ => continue,
                };
                if crc32fast::hash(bytes) != entry.crc32 {
                    self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                    exn::bail!(IoError::data_corruption("Invalid Goose page checksum"));
                }
                if entry.codec == PageCodec::None {
                    if bytes.len() != entry.uncompressed_len as usize {
                        self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                        exn::bail!(IoError::data_corruption(
                            "Uncompressed Goose page length mismatch"
                        ));
                    }
                    has_decomp[col_idx] = true;
                } else {
                    let raw = meta.decomp.decompress(
                        bytes,
                        entry.uncompressed_len as usize,
                        entry.codec,
                        &mut pooled.1,
                    )?;
                    decomp_bufs[col_idx].clear();
                    decomp_bufs[col_idx].extend_from_slice(raw);
                    has_decomp[col_idx] = true;
                }
            }

            let mut agg_handled = vec![false; num_aggs];
            {
                let mut packed_pages: Vec<Option<PackedColPage<'_>>> =
                    Vec::with_capacity(col_count);
                for col_idx in 0..col_count {
                    if !has_decomp[col_idx] {
                        packed_pages.push(None);
                        continue;
                    }
                    let meta = self.col_metas[col_idx].as_ref().expect("col meta");
                    let entry = &meta.shared.index.pages[p_idx];
                    let raw_slice: &[u8] =
                        match self.payload_raw[col_idx].as_ref().and_then(|s| s.get(slot)) {
                            Some(PayloadSlotData::Decompressed(raw)) => raw.as_ref(),
                            Some(PayloadSlotData::FullPage(bytes))
                                if entry.codec == PageCodec::None =>
                            {
                                bytes.as_ref()
                            }
                            _ => decomp_bufs[col_idx].as_slice(),
                        };
                    packed_pages.push(Some(PackedColPage {
                        raw: raw_slice,
                        index: &meta.shared.index,
                        page_idx: p_idx,
                        data_type: &self.morsel.schema.field(col_idx).data_type,
                        narrow_decimal_i64: meta.shared.narrow_decimal_i64,
                        dict: meta.shared.dict.as_deref(),
                    }));
                }

                for (agg_i, spec) in plan.aggs.iter().enumerate() {
                    if matches!(spec.op, ScanAggOp::CountStar) {
                        counts[agg_i] += active_cnt as u64;
                        agg_handled[agg_i] = true;
                        continue;
                    }
                    if matches!(spec.op, ScanAggOp::CountCol { .. }) && sel.is_none() {
                        let ScanAggOp::CountCol { output_slot } = spec.op else {
                            unreachable!()
                        };
                        if let Some(meta) = self.col_metas[output_slot].as_ref() {
                            let entry = &meta.shared.index.pages[p_idx];
                            counts[agg_i] +=
                                u64::from(entry.num_rows.saturating_sub(entry.null_count));
                            agg_handled[agg_i] = true;
                            continue;
                        }
                    }
                    if try_update_packed_agg_on_page(
                        spec,
                        sel.as_ref(),
                        &packed_pages,
                        &mut pooled.0,
                        &mut aux_i64,
                        &mut counts[agg_i],
                        &mut vals[agg_i],
                    )? {
                        agg_handled[agg_i] = true;
                    }
                }
            }

            if agg_handled.iter().all(|&h| h) {
                continue;
            }

            let sparse_indices: Option<Vec<u32>> = sel.as_ref().and_then(|s| {
                (active_cnt < p_rows && active_cnt.saturating_mul(4) < p_rows)
                    .then(|| s.to_indices())
            });

            // Fallback: materialize vectors only for columns needed by unhandled aggregates.
            for &col_idx in payload_cols {
                let needs_fallback = plan
                    .aggs
                    .iter()
                    .enumerate()
                    .filter(|(agg_i, _)| !agg_handled[*agg_i])
                    .any(|(_, spec)| match spec.op {
                        ScanAggOp::CountStar => false,
                        ScanAggOp::CountCol { output_slot } => {
                            output_slot == col_idx && sel.is_some()
                        }
                        ScanAggOp::SumCol { output_slot }
                        | ScanAggOp::MinCol { output_slot }
                        | ScanAggOp::MaxCol { output_slot } => output_slot == col_idx,
                        ScanAggOp::SumAdjustedProduct {
                            left_slot,
                            right_slot,
                            ..
                        } => left_slot == col_idx || right_slot == col_idx,
                    });
                if needs_fallback && decoded_cols[col_idx].is_none() {
                    let vec = self.decode_payload_page_for_col(
                        col_idx,
                        slot,
                        p_idx,
                        sparse_indices.as_deref(),
                        &mut pooled.0,
                        &mut pooled.1,
                    )?;
                    decoded_cols[col_idx] = Some(Arc::new(vec));
                }
            }

            for (agg_i, spec) in plan.aggs.iter().enumerate() {
                if agg_handled[agg_i] {
                    continue;
                }
                update_page_pushed_agg(
                    spec,
                    p_idx,
                    p_rows,
                    sel.as_ref(),
                    sparse_indices.as_deref(),
                    &self.evaluated_col,
                    &self.col_metas,
                    &decoded_cols,
                    &mut counts[agg_i],
                    &mut vals[agg_i],
                )?;
            }
        }
        self.morsel.source_ctx.scratch_pool.lock().push(pooled);

        let mut out_cols = Vec::with_capacity(plan.partial_schema.len());
        for (agg_i, spec) in plan.aggs.iter().enumerate() {
            append_agg_state_columns(&spec.state_kind, counts[agg_i], vals[agg_i], &mut out_cols)?;
        }
        RowVector::new_with_rows(Arc::clone(&plan.partial_schema), out_cols, 1)
            .map_err(IoError::from_vector)
    }
}

#[inline]
fn extract_vec_i128(vec: &Vector, row: usize) -> Option<i128> {
    let (base, r) = vec.decoded_row(row)?;
    match base {
        Vector::Constant(c) => match &c.value {
            ScalarValue::Int8(v) => Some(i128::from(*v)),
            ScalarValue::Int16(v) => Some(i128::from(*v)),
            ScalarValue::Int32(v) | ScalarValue::Date32(v) => Some(i128::from(*v)),
            ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => Some(i128::from(*v)),
            ScalarValue::UInt8(v) => Some(i128::from(*v)),
            ScalarValue::UInt16(v) => Some(i128::from(*v)),
            ScalarValue::UInt32(v) => Some(i128::from(*v)),
            ScalarValue::UInt64(v) => Some(i128::from(*v)),
            ScalarValue::Decimal128(v, ..) => Some(*v),
            _ => None,
        },
        Vector::Flat(f) => match f {
            FlatVector::Int8 { values, .. } => Some(i128::from(values[r])),
            FlatVector::Int16 { values, .. } => Some(i128::from(values[r])),
            FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                Some(i128::from(values[r]))
            }
            FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                Some(i128::from(values[r]))
            }
            FlatVector::UInt8 { values, .. } => Some(i128::from(values[r])),
            FlatVector::UInt16 { values, .. } => Some(i128::from(values[r])),
            FlatVector::UInt32 { values, .. } => Some(i128::from(values[r])),
            FlatVector::UInt64 { values, .. } => Some(i128::from(values[r])),
            FlatVector::Decimal128 { values, .. } => Some(values[r]),
            _ => None,
        },
        Vector::Dictionary(_) => unreachable!("decoded_row unwraps dictionaries"),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Page-level pushed aggregate accumulator reads dense/sparse column vectors and page metadata without extra allocations"
)]
fn update_page_pushed_agg(
    spec: &ScanAggSpec,
    p_idx: usize,
    p_rows: usize,
    sel: Option<&SelectivityVector>,
    sparse_indices: Option<&[u32]>,
    evaluated_col: &[bool],
    col_metas: &[Option<V2ColMeta>],
    decoded_cols: &[Option<Arc<Vector>>],
    count: &mut u64,
    acc: &mut Option<i128>,
) -> Result<(), IoError> {
    match &spec.op {
        ScanAggOp::CountStar => {
            *count += sel.map_or(p_rows, SelectivityVector::active_count) as u64;
        }
        ScanAggOp::CountCol { output_slot } => {
            let col = *output_slot;
            if sel.is_none() {
                let entry = &col_metas[col]
                    .as_ref()
                    .ok_or_else(|| IoError::internal("Missing CountCol page index"))?
                    .shared
                    .index
                    .pages[p_idx];
                *count += u64::from(entry.num_rows.saturating_sub(entry.null_count));
                return Ok(());
            }
            let vec = decoded_cols[col]
                .as_ref()
                .ok_or_else(|| IoError::internal("Missing decoded CountCol vector"))?;
            let is_dense_sparse = sparse_indices.is_some() && !evaluated_col[col];
            if is_dense_sparse {
                for r in 0..vec.len() {
                    if !vec.is_null(r) {
                        *count += 1;
                    }
                }
            } else if let Some(active) = sparse_indices {
                for &r in active {
                    if !vec.is_null(r as usize) {
                        *count += 1;
                    }
                }
            } else if let Some(s) = sel {
                for r in 0..p_rows {
                    if s.is_selected(r) && !vec.is_null(r) {
                        *count += 1;
                    }
                }
            }
        }
        ScanAggOp::SumCol { output_slot }
        | ScanAggOp::MinCol { output_slot }
        | ScanAggOp::MaxCol { output_slot } => {
            let col = *output_slot;
            let vec = decoded_cols[col]
                .as_ref()
                .ok_or_else(|| IoError::internal("Missing decoded aggregate vector"))?;
            let is_dense_sparse = sparse_indices.is_some() && !evaluated_col[col];
            let mut fold_one = |v: i128| -> Result<(), IoError> {
                *count += 1;
                match (&spec.op, acc.as_mut()) {
                    (ScanAggOp::SumCol { .. }, Some(cur)) => {
                        *cur = cur
                            .checked_add(v)
                            .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?;
                    }
                    (ScanAggOp::SumCol { .. }, None) => *acc = Some(v),
                    (ScanAggOp::MinCol { .. }, Some(cur)) => {
                        if matches!(
                            spec.state_kind,
                            ScanAggStateKind::MinMaxScalar {
                                output_type: DataType::UInt64
                            }
                        ) {
                            if (v as u64) < (*cur as u64) {
                                *cur = v;
                            }
                        } else if v < *cur {
                            *cur = v;
                        }
                    }
                    (ScanAggOp::MaxCol { .. }, Some(cur)) => {
                        if matches!(
                            spec.state_kind,
                            ScanAggStateKind::MinMaxScalar {
                                output_type: DataType::UInt64
                            }
                        ) {
                            if (v as u64) > (*cur as u64) {
                                *cur = v;
                            }
                        } else if v > *cur {
                            *cur = v;
                        }
                    }
                    (_, None) => *acc = Some(v),
                    _ => unreachable!(),
                }
                Ok(())
            };

            // Fast dense Int64 slice path (covers Int64, TimestampMicros, and 64-bit
            // NarrowDecimal!).
            if let (
                None,
                Vector::Flat(FlatVector::Int64 {
                    values,
                    nulls: None,
                }),
            ) = (sel, vec.as_ref())
            {
                let slice = &values.as_slice()[..p_rows];
                if matches!(spec.op, ScanAggOp::SumCol { .. }) {
                    let s: i128 = slice.iter().map(|&x| i128::from(x)).sum();
                    *count += p_rows as u64;
                    *acc = Some(match *acc {
                        Some(cur) => cur
                            .checked_add(s)
                            .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?,
                        None => s,
                    });
                    return Ok(());
                }
            }

            if is_dense_sparse {
                if let Vector::Flat(FlatVector::Int64 {
                    values,
                    nulls: None,
                }) = vec.as_ref()
                    && matches!(spec.op, ScanAggOp::SumCol { .. })
                {
                    let slice = values.as_slice();
                    let s: i128 = slice.iter().map(|&x| i128::from(x)).sum();
                    *count += slice.len() as u64;
                    *acc = Some(match *acc {
                        Some(cur) => cur
                            .checked_add(s)
                            .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?,
                        None => s,
                    });
                    return Ok(());
                }
                for r in 0..vec.len() {
                    if let Some(v) = extract_vec_i128(vec, r) {
                        fold_one(v)?;
                    }
                }
            } else if let Some(active) = sparse_indices {
                for &r in active {
                    if let Some(v) = extract_vec_i128(vec, r as usize) {
                        fold_one(v)?;
                    }
                }
            } else if let Some(s) = sel {
                for r in 0..p_rows {
                    if s.is_selected(r)
                        && let Some(v) = extract_vec_i128(vec, r)
                    {
                        fold_one(v)?;
                    }
                }
            } else {
                for r in 0..p_rows {
                    if let Some(v) = extract_vec_i128(vec, r) {
                        fold_one(v)?;
                    }
                }
            }
        }
        ScanAggOp::SumAdjustedProduct {
            left_slot,
            right_slot,
            right_adj,
        } => {
            let l_col = *left_slot;
            let r_col = *right_slot;
            let lv = decoded_cols[l_col]
                .as_ref()
                .ok_or_else(|| IoError::internal("Missing left product vector"))?;
            let rv = decoded_cols[r_col]
                .as_ref()
                .ok_or_else(|| IoError::internal("Missing right product vector"))?;
            let l_dense = sparse_indices.is_some() && !evaluated_col[l_col];
            let r_dense = sparse_indices.is_some() && !evaluated_col[r_col];
            let apply_adj = |b: i128| -> i128 {
                match right_adj {
                    None => b,
                    Some((ScanAggAdjOp::Add, k)) => b + i128::from(*k),
                    Some((ScanAggAdjOp::ConstSub, k)) => i128::from(*k) - b,
                    Some((ScanAggAdjOp::SubConst, k)) => b - i128::from(*k),
                }
            };

            // Fast non-null 64-bit slice path when both operands are dense Int64 buffers
            // (e.g. TPC-H Q06 sparse surviving rows of `l_extendedprice * l_discount`).
            if l_dense == r_dense
                && let (
                    Vector::Flat(FlatVector::Int64 {
                        values: l_vals,
                        nulls: None,
                    }),
                    Vector::Flat(FlatVector::Int64 {
                        values: r_vals,
                        nulls: None,
                    }),
                ) = (lv.as_ref(), rv.as_ref())
            {
                if l_dense {
                    let ls = l_vals.as_slice();
                    let rs = r_vals.as_slice();
                    let mut page_sum = 0i128;
                    for (&a, &b) in ls.iter().zip(rs.iter()) {
                        page_sum += i128::from(a) * apply_adj(i128::from(b));
                    }
                    *count += ls.len() as u64;
                    *acc = Some(match *acc {
                        Some(cur) => cur
                            .checked_add(page_sum)
                            .ok_or_else(|| IoError::overflow("Decimal SUM overflow"))?,
                        None => page_sum,
                    });
                    return Ok(());
                } else if sel.is_none() {
                    let ls = &l_vals.as_slice()[..p_rows];
                    let rs = &r_vals.as_slice()[..p_rows];
                    let mut page_sum = 0i128;
                    for (&a, &b) in ls.iter().zip(rs.iter()) {
                        page_sum += i128::from(a) * apply_adj(i128::from(b));
                    }
                    *count += p_rows as u64;
                    *acc = Some(match *acc {
                        Some(cur) => cur
                            .checked_add(page_sum)
                            .ok_or_else(|| IoError::overflow("Decimal SUM overflow"))?,
                        None => page_sum,
                    });
                    return Ok(());
                }
            }

            let mut fold_pair = |l_row: usize, r_row: usize| -> Result<(), IoError> {
                if let (Some(a), Some(b)) =
                    (extract_vec_i128(lv, l_row), extract_vec_i128(rv, r_row))
                {
                    let prod = a
                        .checked_mul(apply_adj(b))
                        .ok_or_else(|| IoError::overflow("Decimal multiplication overflow"))?;
                    *count += 1;
                    *acc = Some(match *acc {
                        Some(cur) => cur
                            .checked_add(prod)
                            .ok_or_else(|| IoError::overflow("Decimal SUM overflow"))?,
                        None => prod,
                    });
                }
                Ok(())
            };

            if let Some(active) = sparse_indices {
                for (slot_i, &orig_r) in active.iter().enumerate() {
                    let lr = if l_dense { slot_i } else { orig_r as usize };
                    let rr = if r_dense { slot_i } else { orig_r as usize };
                    fold_pair(lr, rr)?;
                }
            } else if let Some(s) = sel {
                for r in 0..p_rows {
                    if s.is_selected(r) {
                        fold_pair(r, r)?;
                    }
                }
            } else {
                for r in 0..p_rows {
                    fold_pair(r, r)?;
                }
            }
        }
    }
    Ok(())
}
