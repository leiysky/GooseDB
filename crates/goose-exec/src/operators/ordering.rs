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

use std::cmp::Ordering;
use std::sync::Arc;

use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::pool::MorselThreadPool;

pub(crate) fn concat_batches(
    schema: Arc<Schema>,
    batches: &[RowVector],
    drivers: usize,
) -> exn::Result<RowVector, ExecError> {
    let rows = batches.iter().map(RowVector::active_rows).sum::<usize>();
    if rows < 16_384 || batches.len() <= 1 || drivers <= 1 {
        return RowVector::concat(schema, batches).map_err(ExecError::from_vector);
    }
    let pool = MorselThreadPool::global();
    let compact = pool.map(batches.len(), drivers, |i| batches[i].compact());
    let cols = pool
        .map(schema.len(), drivers, |i| {
            let parts = compact
                .iter()
                .filter(|b| b.num_rows > 0)
                .map(|b| b.columns[i].as_ref())
                .collect::<Vec<_>>();
            Vector::concat(&schema.field(i).data_type, &parts)
                .map(Arc::new)
                .map_err(ExecError::from_vector)
        })
        .into_iter()
        .collect::<Result<_, _>>()?;
    RowVector::new_with_rows(schema, cols, rows).map_err(ExecError::from_vector)
}

/// Sort row indices using the supplied total order. Parallel runs and merge
/// stripes use one scratch index per row; a single run sorts in place.
pub(super) fn sort_row_indices<T: Copy + Send + Sync>(
    rows: &mut [T],
    drivers: usize,
    cmp: impl Fn(&T, &T) -> Ordering + Sync,
) {
    let n = rows.len();
    let drivers = MorselThreadPool::effective_workers(n, 32, drivers);
    if drivers <= 1 {
        rows.sort_unstable_by(cmp);
        return;
    }
    let pool = MorselThreadPool::global();
    let chunk = n.div_ceil(drivers).max(4096);
    let runs = rows
        .chunks_mut(chunk)
        .map(parking_lot::Mutex::new)
        .collect::<Vec<_>>();
    pool.scope(runs.len(), &|i| runs[i].lock().sort_unstable_by(&cmp));
    drop(runs);
    let mut spare = vec![rows[0]; n];
    let (mut src, mut dst) = (rows, spare.as_mut_slice());
    let mut width = chunk;
    let mut in_scratch = false;
    while width < n {
        // Each stripe locates its starting rank in a pair of sorted runs.
        // Even the final two runs merge using all available drivers.
        let stripes = dst
            .chunks_mut(chunk)
            .map(parking_lot::Mutex::new)
            .collect::<Vec<_>>();
        pool.scope(stripes.len(), &|i| {
            let start = i * chunk;
            let lo = start / (2 * width) * (2 * width);
            let mid = (lo + width).min(n);
            let hi = (mid + width).min(n);
            let (left, right) = (&src[lo..mid], &src[mid..hi]);
            let rank = start - lo;
            let (mut low, mut high) = (rank.saturating_sub(right.len()), rank.min(left.len()));
            while low < high {
                let a = (low + high) / 2;
                let b = rank - a;
                if b > 0 && cmp(&left[a], &right[b - 1]).is_lt() {
                    low = a + 1;
                } else {
                    high = a;
                }
            }
            let (mut a, mut b) = (low, rank - low);
            for dest in stripes[i].lock().iter_mut() {
                if b == right.len() || (a < left.len() && cmp(&left[a], &right[b]).is_le()) {
                    *dest = left[a];
                    a += 1;
                } else {
                    *dest = right[b];
                    b += 1;
                }
            }
        });
        std::mem::swap(&mut src, &mut dst);
        in_scratch = !in_scratch;
        width *= 2;
    }
    if in_scratch {
        dst.copy_from_slice(src);
    }
}

/// Canonical SQL float total ordering: `-0.0 == +0.0`, all `NaN`s compare equal and sort
/// greater than `+inf`.
#[inline]
pub(crate) fn sql_cmp_f64(a: f64, b: f64) -> Ordering {
    goose_ir::types::OrderedF64(a).cmp(&goose_ir::types::OrderedF64(b))
}

/// Canonical SQL `f32` total ordering: `-0.0 == +0.0`, all `NaN`s compare equal and sort
/// greater than `+inf`.
#[inline]
pub(crate) fn sql_cmp_f32(a: f32, b: f32) -> Ordering {
    goose_ir::types::OrderedF32(a).cmp(&goose_ir::types::OrderedF32(b))
}

// Resolve the physical type once per key. Use the canonical SQL float contract:
// signed zeros are peers, and all NaNs compare equal and greater than +inf.
type Compare<'a> = Box<dyn Fn(usize, usize) -> Ordering + Sync + Send + 'a>;

pub(super) fn column_comparator(v: &FlatVector, asc: bool, nulls_first: bool) -> Compare<'_> {
    use FlatVector::*;
    macro_rules! wrap {
        ($cmp:expr) => {{
            let compare = $cmp;
            let validity = v.nulls();
            Box::new(move |a, b| {
                if let Some(valid) = validity {
                    match (valid.is_set(a), valid.is_set(b)) {
                        (false, false) => return Ordering::Equal,
                        (false, true) => {
                            return if nulls_first {
                                Ordering::Less
                            } else {
                                Ordering::Greater
                            };
                        }
                        (true, false) => {
                            return if nulls_first {
                                Ordering::Greater
                            } else {
                                Ordering::Less
                            };
                        }
                        _ => {}
                    }
                }
                let order: Ordering = compare(a, b);
                if asc { order } else { order.reverse() }
            })
        }};
    }
    match v {
        Int8 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        Int16 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        UInt8 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        UInt16 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        UInt32 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        UInt64 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        Int32 { values, .. } | Date32 { values, .. } => {
            wrap!(|a: usize, b: usize| values[a].cmp(&values[b]))
        }
        Int64 { values, .. } | TimestampMicros { values, .. } => {
            wrap!(|a: usize, b: usize| values[a].cmp(&values[b]))
        }
        Decimal128 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        Float64 { values, .. } => wrap!(|a: usize, b: usize| sql_cmp_f64(values[a], values[b])),
        Float32 { values, .. } => wrap!(|a: usize, b: usize| sql_cmp_f32(values[a], values[b])),
        Boolean { values, .. } => wrap!(|a, b| values.is_set(a).cmp(&values.is_set(b))),
        Utf8 { views, buffers, .. } => {
            wrap!(|a: usize, b: usize| views[a].as_bytes(buffers).cmp(views[b].as_bytes(buffers)))
        }
        Binary { views, buffers, .. } => {
            wrap!(|a: usize, b: usize| views[a].0.cmp_view(&views[b].0, buffers, buffers))
        }
        Variant { slices, arena, .. } => {
            let arena_s = arena.as_slice();
            wrap!(|a: usize, b: usize| slices[a]
                .as_variant(arena_s)
                .cmp(&slices[b].as_variant(arena_s)))
        }
    }
}

pub(super) fn comparator<'a>(keys: &'a [FlatVector], specs: &[SortExpr]) -> Compare<'a> {
    let mut columns = keys
        .iter()
        .zip(specs)
        .map(|(v, s)| column_comparator(v, s.asc, s.nulls_first));
    match keys.len() {
        0 => Box::new(|_, _| Ordering::Equal),
        1 => columns.next().unwrap(),
        2 => {
            let a = columns.next().unwrap();
            let b = columns.next().unwrap();
            Box::new(move |i, j| a(i, j).then_with(|| b(i, j)))
        }
        _ => {
            let columns: Vec<_> = columns.collect();
            Box::new(move |i, j| {
                columns
                    .iter()
                    .map(|c| c(i, j))
                    .find(|o| !o.is_eq())
                    .unwrap_or(Ordering::Equal)
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::col;
    use goose_vector::AlignedBuffer;

    use super::*;
    use crate::operators::sort::LocalTopNState;
    use crate::operators::sort::compare_scalars_with_sort;
    use crate::operators::sort::merge_topn_states;

    #[test]
    fn canonical_sql_float_order_agrees_across_sort_window_and_topn() {
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0001);
        let pos_nan = f64::from_bits(0x7ff8_0000_0000_0002);
        let vals = [
            f64::NEG_INFINITY,
            -1.0,
            -0.0,
            0.0,
            1.0,
            f64::INFINITY,
            neg_nan,
            pos_nan,
        ];
        assert_eq!(sql_cmp_f64(-0.0, 0.0), Ordering::Equal);
        assert_eq!(sql_cmp_f64(neg_nan, pos_nan), Ordering::Equal);
        assert_eq!(sql_cmp_f64(pos_nan, f64::INFINITY), Ordering::Greater);
        assert_eq!(sql_cmp_f64(neg_nan, f64::INFINITY), Ordering::Greater);
        assert_eq!(sql_cmp_f32(-f32::NAN, f32::NAN), Ordering::Equal);
        assert_eq!(sql_cmp_f32(-f32::NAN, f32::INFINITY), Ordering::Greater);

        let key = FlatVector::Float64 {
            values: AlignedBuffer::from_slice(&vals),
            nulls: None,
        };
        let spec = SortExpr::new(col("x"), true, false);
        let cmp = comparator(std::slice::from_ref(&key), std::slice::from_ref(&spec));
        for i in 0..vals.len() {
            for j in 0..vals.len() {
                let ord_sort = cmp(i, j);
                let ord_scalar = compare_scalars_with_sort(
                    &ScalarValue::Float64(vals[i]),
                    &ScalarValue::Float64(vals[j]),
                    &spec,
                );
                assert_eq!(ord_sort, ord_scalar);
            }
        }

        // Top-N peek-before-alloc returns the 3 smallest values (-inf, -1.0, 0.0)
        // deterministically.
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, false)]));
        let batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![Arc::new(Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(&[
                    pos_nan,
                    5.0,
                    neg_nan,
                    -1.0,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    0.0,
                    2.0,
                ]),
                nulls: None,
            }))],
            8,
        )
        .unwrap();
        let sort_exprs = Arc::new(vec![spec]);
        let mut topn = LocalTopNState::new(3, sort_exprs.clone());
        topn.ingest(&batch).unwrap();
        let out = merge_topn_states(
            vec![topn],
            crate::operators::sort::FinishSortParams {
                schema,
                sort_exprs: &sort_exprs,
                batch_size: 64,
                drivers: 1,
                fetch: Some(3),
                skip: 0,
                memory_pool: None,
                spill_runtime: None,
                cancelled: None,
                parent_cancelled: None,
                metrics: &crate::metrics::OperatorMetrics::new_arc(),
            },
        )
        .unwrap()
        .into_batches()
        .unwrap();
        let got: Vec<ScalarValue> = (0..out[0].num_rows)
            .map(|r| out[0].column(0).get_scalar(r))
            .collect();
        assert_eq!(
            got,
            vec![
                ScalarValue::Float64(f64::NEG_INFINITY),
                ScalarValue::Float64(-1.0),
                ScalarValue::Float64(0.0),
            ]
        );
    }
}
