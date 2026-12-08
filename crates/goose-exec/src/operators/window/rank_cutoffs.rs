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

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::WindowExpr;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::StringView;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

// A bounded cache per driver. Collisions and untracked keys pass to the exact window.
const SLOTS: usize = 64;
const PROBES: usize = 4;
const MAX_RANK: usize = 100;

#[derive(Default)]
struct Boundary {
    heap: BinaryHeap<Reverse<i128>>,
    previous: Option<i128>,
}

impl Boundary {
    fn keep(&mut self, score: i128, k: usize) -> bool {
        if self.previous.is_some_and(|cutoff| score < cutoff) {
            return false;
        }
        if self.heap.len() < k {
            if self.heap.is_empty() {
                self.heap = BinaryHeap::with_capacity(k);
            }
            self.heap.push(Reverse(score));
        } else if self.heap.peek().is_some_and(|least| score > least.0) {
            *self.heap.peek_mut().unwrap() = Reverse(score);
        }
        true
    }

    fn publish(&mut self, k: usize) {
        if self.heap.len() == k {
            self.previous = self.heap.peek().map(|v| v.0);
        }
    }
}

#[derive(Default)]
struct Slot {
    key: Option<StringView>,
    boundary: Boundary,
}

pub(super) struct PartitionCutoffs {
    slots: [Slot; SLOTS],
    null: Boundary,
    _reservation: MemoryReservation,
}

impl PartitionCutoffs {
    fn new(pool: Option<&Arc<MemoryPool>>, k: usize) -> Option<Box<Self>> {
        let mut reservation = MemoryReservation::new(pool.cloned(), "WindowExec partition cutoffs");
        reservation
            .try_grow(size_of::<Self>() + (SLOTS + 1) * k * size_of::<i128>())
            .ok()?;
        Some(Box::new(Self {
            slots: std::array::from_fn(|_| Slot::default()),
            null: Boundary::default(),
            _reservation: reservation,
        }))
    }

    fn keep(&mut self, key: &StringView, score: i128, k: usize) -> bool {
        if !key.is_inline() {
            return true;
        }
        // Fingerprint selects a slot; full inline equality identifies the partition.
        let hash = key
            .prefix_u32_le()
            .wrapping_add(key.len)
            .wrapping_mul(0x9e37_79b1);
        let home = (hash >> (u32::BITS - SLOTS.ilog2())) as usize;
        for offset in 0..PROBES {
            let slot = &mut self.slots[(home + offset) % SLOTS];
            if let Some(existing) = &slot.key {
                if !existing.eq_inline(key) {
                    continue;
                }
            } else {
                slot.key = Some(*key);
            }
            return slot.boundary.keep(score, k);
        }
        true
    }
}

/// A driver that already saw k better rows in the same partition can drop a
/// strictly worse row. Keeping ties, NULL sort keys and cache misses is conservative.
pub(super) fn filter(
    batch: RowVector,
    expr: &WindowExpr,
    k: usize,
    pool: Option<&Arc<MemoryPool>>,
    state: &mut Option<Box<PartitionCutoffs>>,
) -> exn::Result<RowVector, ExecError> {
    let ([partition @ Expr::Column { .. }], [order]) =
        (expr.partition_by.as_slice(), expr.order_by.as_slice())
    else {
        return Ok(batch);
    };
    if !(1..=MAX_RANK).contains(&k)
        || order.asc
        || !matches!(order.expr, Expr::Column { .. })
        || batch.num_rows > u32::MAX as usize
    {
        return Ok(batch);
    }
    let partition_vector = eval_expr(partition, &batch)?;
    let score_vector = eval_expr(&order.expr, &batch)?;
    let Vector::Flat(FlatVector::Decimal128 {
        values,
        nulls: score_validity,
        ..
    }) = score_vector.as_ref()
    else {
        return Ok(batch);
    };
    enum PartitionKey<'a> {
        Flat {
            views: &'a [StringView],
            nulls: Option<&'a Bitmap>,
        },
        Dictionary {
            indices: &'a [u32],
            outer_nulls: Option<&'a Bitmap>,
            views: &'a [StringView],
            value_nulls: Option<&'a Bitmap>,
        },
        ConstantNull,
        ConstantInline(StringView),
    }
    let partition_key = match partition_vector.as_ref() {
        Vector::Flat(FlatVector::Utf8 { views, nulls, .. }) => PartitionKey::Flat {
            views: views.as_slice(),
            nulls: nulls.as_ref(),
        },
        Vector::Dictionary(dict) => {
            let Vector::Flat(FlatVector::Utf8 {
                views,
                nulls: value_nulls,
                ..
            }) = dict.values.as_ref()
            else {
                return Ok(batch);
            };
            PartitionKey::Dictionary {
                indices: dict.indices.as_slice(),
                outer_nulls: dict.nulls.as_ref(),
                views: views.as_slice(),
                value_nulls: value_nulls.as_ref(),
            }
        }
        Vector::Constant(cv) if cv.value.is_null() => PartitionKey::ConstantNull,
        Vector::Constant(cv) => {
            let ScalarValue::Utf8(s) = &cv.value else {
                return Ok(batch);
            };
            if s.len() > StringView::INLINE_MAX {
                return Ok(batch);
            }
            PartitionKey::ConstantInline(StringView::new_inline(s.as_bytes()))
        }
        _ => return Ok(batch),
    };
    if state.is_none() {
        *state = PartitionCutoffs::new(pool, k);
    }
    let Some(state) = state else { return Ok(batch) };
    let n = batch.active_rows();
    let mut scratch = MemoryReservation::new(pool.cloned(), "WindowExec partition selection");
    if scratch
        .try_grow(n.saturating_mul(size_of::<u32>()))
        .is_err()
    {
        return Ok(batch);
    }
    let mut keep = Vec::with_capacity(n);
    for row in batch.active_indices() {
        let retained = if score_validity
            .as_ref()
            .is_some_and(|mask| !mask.is_set(row))
        {
            true
        } else {
            match partition_key {
                PartitionKey::Flat { views, nulls } => {
                    if nulls.is_some_and(|mask| !mask.is_set(row)) {
                        state.null.keep(values[row], k)
                    } else {
                        state.keep(&views[row], values[row], k)
                    }
                }
                PartitionKey::Dictionary {
                    indices,
                    outer_nulls,
                    views,
                    value_nulls,
                } => {
                    if outer_nulls.is_some_and(|mask| !mask.is_set(row)) {
                        state.null.keep(values[row], k)
                    } else {
                        let idx = indices[row] as usize;
                        if idx >= views.len() {
                            true
                        } else if value_nulls.is_some_and(|mask| !mask.is_set(idx)) {
                            state.null.keep(values[row], k)
                        } else {
                            state.keep(&views[idx], values[row], k)
                        }
                    }
                }
                PartitionKey::ConstantNull => state.null.keep(values[row], k),
                PartitionKey::ConstantInline(ref view) => state.keep(view, values[row], k),
            }
        };
        if retained {
            keep.push(row as u32);
        }
    }
    for slot in &mut state.slots {
        slot.boundary.publish(k);
    }
    state.null.publish(k);
    Ok(if keep.len() == n {
        batch
    } else {
        batch.take(&keep)
    })
}

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_ir::WindowFunc;
    use goose_vector::Bitmap;
    use goose_vector::SelectivityVector;

    use super::*;

    #[test]
    fn previous_batches_keep_ties_new_partitions_nulls_and_selected_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("category", DataType::Utf8, true),
            Field::new("score", DataType::Decimal(12, 2), true),
        ]));
        let batch = |values: &[(Option<&str>, Option<i128>)]| {
            let keys = values
                .iter()
                .map(|(k, _)| {
                    k.map_or(ScalarValue::Null(DataType::Utf8), |s| {
                        ScalarValue::Utf8(s.to_owned())
                    })
                })
                .collect::<Vec<_>>();
            let scores = values
                .iter()
                .map(|(_, s)| {
                    s.map_or(ScalarValue::Null(DataType::Decimal(12, 2)), |n| {
                        ScalarValue::Decimal128(n, 12, 2)
                    })
                })
                .collect::<Vec<_>>();
            RowVector::new(
                schema.clone(),
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Utf8, &keys).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Decimal(12, 2), &scores).unwrap()),
                ],
            )
            .unwrap()
        };
        let rank = WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: vec![col("category")],
            order_by: vec![SortExpr::new(col("score"), false, true)],
            frame: None,
            filter: None,
            output_name: "rk".into(),
            data_type: DataType::Int64,
        };
        let pool = MemoryPool::new(1 << 20);
        let mut state = None;
        let first = batch(&[
            (Some("a"), Some(10)),
            (Some("a"), Some(9)),
            (Some("a"), Some(999)),
            (None, Some(7)),
            (None, Some(6)),
        ])
        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            true, true, false, true, true,
        ])));
        assert_eq!(
            filter(first, &rank, 2, Some(&pool), &mut state)
                .unwrap()
                .active_rows(),
            4
        );
        let next = batch(&[
            (Some("a"), Some(8)),
            (Some("a"), Some(9)),
            (Some("b"), Some(-90)),
            (None, Some(5)),
            (None, Some(6)),
            (Some("a"), None),
            (Some("a long partition name"), Some(-99)),
        ]);
        let expected = next.take(&[1, 2, 4, 5, 6]);
        let out = filter(next.clone(), &rank, 2, Some(&pool), &mut state).unwrap();
        let rows = |b: &RowVector| b.active_indices().map(|r| b.get_row(r)).collect::<Vec<_>>();
        assert_eq!(rows(&out), rows(&expected));
        drop(state);
        assert_eq!(pool.reserved_bytes(), 0);
        let mut no_state = None;
        let small_pool = MemoryPool::new(1);
        assert_eq!(
            rows(&filter(next.clone(), &rank, 2, Some(&small_pool), &mut no_state).unwrap()),
            rows(&next)
        );
        assert!(no_state.is_none());
    }

    #[test]
    fn colliding_short_views_do_not_share_cutoffs() {
        let mut state = PartitionCutoffs::new(None, 1).unwrap();
        // Equal lengths and identical four-byte prefixes select one home bucket.
        for i in 0..PROBES + 1 {
            let key = StringView::new_inline(format!("same{i}").as_bytes());
            assert!(state.keep(&key, 100 - i as i128, 1));
            for s in &mut state.slots {
                s.boundary.publish(1);
            }
        }
        for i in 0..PROBES {
            let key = StringView::new_inline(format!("same{i}").as_bytes());
            assert!(state.keep(&key, 100 - i as i128, 1));
            assert!(!state.keep(&key, 99 - i as i128, 1));
        }
        assert!(state.keep(&StringView::new_inline(b"same4"), -100, 1));
    }

    #[test]
    fn dictionary_and_constant_partition_columns_filter_rows_identically_to_flat() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("category", DataType::Utf8, true),
            Field::new("score", DataType::Decimal(12, 2), true),
        ]));
        let dict_labels = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("Sports".into()),
                    ScalarValue::Utf8("Books".into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("a very long out of line category".into()),
                ],
            )
            .unwrap(),
        );
        let mk_scores = |vals: &[Option<i128>]| {
            Arc::new(
                Vector::from_scalars(
                    &DataType::Decimal(12, 2),
                    &vals
                        .iter()
                        .map(|v| {
                            v.map_or(ScalarValue::Null(DataType::Decimal(12, 2)), |n| {
                                ScalarValue::Decimal128(n, 12, 2)
                            })
                        })
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            )
        };
        let rank = WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: vec![col("category")],
            order_by: vec![SortExpr::new(col("score"), false, true)],
            frame: None,
            filter: None,
            output_name: "rk".into(),
            data_type: DataType::Int64,
        };
        let pool = MemoryPool::new(1 << 20);
        let mut dict_state = None;
        let mut flat_state = None;

        // First batch seeds top-2 cutoffs for "Sports" (100, 90) and NULL (70, 60 via inner & outer
        // NULL).
        let first_dict = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                    indices: goose_vector::AlignedBuffer::from_slice(&[0u32, 0, 2, 0]),
                    values: Arc::clone(&dict_labels),
                    nulls: Some(Bitmap::from_bools(&[true, true, true, false])),
                })),
                mk_scores(&[Some(100), Some(90), Some(70), Some(60)]),
            ],
        )
        .unwrap();
        let first_flat = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::Flat(first_dict.column(0).to_flat())),
                first_dict.column(1).clone(),
            ],
        )
        .unwrap();
        assert_eq!(
            filter(first_dict, &rank, 2, Some(&pool), &mut dict_state)
                .unwrap()
                .active_rows(),
            4
        );
        assert_eq!(
            filter(first_flat, &rank, 2, Some(&pool), &mut flat_state)
                .unwrap()
                .active_rows(),
            4
        );

        // Second batch: strictly worse "Sports" (50) and NULL (40 inner, 30 outer) MUST be dropped,
        // while ties (90, 60), unseen partition "Books" (-10), NULL score, and out-of-line label
        // stay.
        let next_dict = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                    indices: goose_vector::AlignedBuffer::from_slice(&[0u32, 0, 1, 2, 0, 2, 0, 3]),
                    values: Arc::clone(&dict_labels),
                    nulls: Some(Bitmap::from_bools(&[
                        true, true, true, true, false, true, true, true,
                    ])),
                })),
                mk_scores(&[
                    Some(50),
                    Some(90),
                    Some(-10),
                    Some(40),
                    Some(30),
                    Some(60),
                    None,
                    Some(-99),
                ]),
            ],
        )
        .unwrap();
        let next_flat = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::Flat(next_dict.column(0).to_flat())),
                next_dict.column(1).clone(),
            ],
        )
        .unwrap();
        let out_dict = filter(next_dict.clone(), &rank, 2, Some(&pool), &mut dict_state).unwrap();
        let out_flat = filter(next_flat, &rank, 2, Some(&pool), &mut flat_state).unwrap();
        let rows = |b: &RowVector| b.active_indices().map(|r| b.get_row(r)).collect::<Vec<_>>();
        assert_eq!(
            out_dict.active_rows(),
            5,
            "Dictionary partition column must actively filter strictly worse rows"
        );
        assert_eq!(rows(&out_dict), rows(&out_flat));

        // Constant NULL batch (e.g. rollup grand-total level) must also filter strictly worse rows.
        let const_null = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::new_constant(ScalarValue::Null(DataType::Utf8), 3)),
                mk_scores(&[Some(10), Some(60), Some(80)]),
            ],
        )
        .unwrap();
        let out_null = filter(const_null, &rank, 2, Some(&pool), &mut dict_state).unwrap();
        assert_eq!(out_null.active_rows(), 2);

        drop((dict_state, flat_state));
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
