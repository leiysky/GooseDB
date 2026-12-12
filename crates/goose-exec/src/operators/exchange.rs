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

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::Partitioning;
use goose_vector::RowVector;

use crate::error::ExecError;
use crate::expr_eval::eval_expr;

/// Scatters a `RowVector` into `num_partitions` buckets according to `Partitioning`
/// using vectorized column hashing + `RowVector::take`.
pub fn partition_batch(
    batch: RowVector,
    partitioning: &Partitioning,
    num_partitions: usize,
    rr_counter: &AtomicUsize,
) -> exn::Result<Vec<(usize, RowVector)>, ExecError> {
    let mut out = Vec::new();
    scatter_batch(
        batch,
        partitioning,
        num_partitions,
        rr_counter,
        |bucket, rows| {
            out.push((bucket, rows));
            Ok(())
        },
    )?;
    Ok(out)
}

/// Supply each shard to its consumer before gathering the next one.
pub(crate) fn scatter_batch(
    batch: RowVector,
    partitioning: &Partitioning,
    num_partitions: usize,
    rr_counter: &AtomicUsize,
    mut emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    if batch.active_rows() == 0 {
        return Ok(());
    }
    let exprs = match partitioning {
        Partitioning::Single => return emit(0, batch.into_compact()),
        Partitioning::RoundRobin(n) => {
            let target =
                rr_counter.fetch_add(1, Ordering::Relaxed) % (*n).min(num_partitions).max(1);
            return emit(target, batch.into_compact());
        }
        Partitioning::Broadcast => {
            let batch = batch.into_compact();
            for bucket in 0..num_partitions {
                emit(bucket, batch.clone())?;
            }
            return Ok(());
        }
        Partitioning::Hash(exprs, _) if num_partitions <= 1 || exprs.is_empty() => {
            return emit(0, batch.into_compact());
        }
        Partitioning::Hash(exprs, _) => exprs,
    };
    // A computed partition key may fail. Evaluate it on dense active rows only.
    // For column keys gather just the selected keys, then gather payload columns
    // directly from their original vectors into the destination shard.
    let batch = if batch.selection.is_some()
        && exprs
            .iter()
            .any(|e| !matches!(e, goose_ir::Expr::Column { .. }))
    {
        batch.into_compact()
    } else {
        batch
    };
    let selected = batch
        .selection
        .as_ref()
        .filter(|mask| !mask.is_all_selected())
        .map(|mask| mask.to_indices());
    let mut hashes = vec![0u64; batch.active_rows()];
    for (idx, e) in exprs.iter().enumerate() {
        let column = eval_expr(e, &batch)?;
        if let Some(rows) = &selected {
            goose_vector::hash_key_column(&column.take_shared(rows), &mut hashes, idx, exprs.len());
        } else {
            goose_vector::hash_key_column(&column, &mut hashes, idx, exprs.len());
        }
    }
    let n = num_partitions;
    let mask = n.is_power_of_two().then_some(n - 1);
    let bucket_of = |h: u64| match mask {
        Some(m) => h as usize & m,
        None => h as usize % n,
    };
    let mut ends = vec![0u32; n];
    for &h in &hashes {
        ends[bucket_of(h)] += 1;
    }
    let first = bucket_of(hashes[0]);
    if ends[first] as usize == hashes.len() {
        return emit(first, batch.into_compact());
    }
    let mut start = 0;
    for count in &mut ends {
        let end = start + *count;
        *count = start;
        start = end;
    }
    let mut permutation = vec![0u32; hashes.len()];
    for (row, h) in hashes.into_iter().enumerate() {
        let end = &mut ends[bucket_of(h)];
        permutation[*end as usize] = selected.as_ref().map_or(row as u32, |indices| indices[row]);
        *end += 1;
    }
    let mut start = 0;
    for (bucket, end) in ends.into_iter().enumerate() {
        let end = end as usize;
        if start < end {
            emit(bucket, batch.take_shared(&permutation[start..end]))?;
        }
        start = end;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::col;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    #[test]
    fn selected_scatter_preserves_original_payload_and_bucket_order() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("row", DataType::Int64, false),
        ]));
        let columns = [3, 1]
            .map(|stride| {
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(0..60)
                            .map(|i| ScalarValue::Int64(i / stride))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                )
            })
            .to_vec();
        let mut batch = RowVector::new(schema, columns).unwrap();
        let mut mask = goose_vector::MutableBitmap::with_capacity(60);
        for i in 0..60 {
            mask.push(i % 3 != 0);
        }
        batch.selection = Some(goose_vector::SelectivityVector::from_bitmap(mask.freeze()));
        let read = |batch| {
            super::partition_batch(
                batch,
                &goose_ir::Partitioning::Hash(vec![col("key")], 7),
                7,
                &Default::default(),
            )
            .unwrap()
            .into_iter()
            .map(|(p, b)| (p, (0..b.num_rows).map(|i| b.get_row(i)).collect::<Vec<_>>()))
            .collect::<Vec<_>>()
        };
        assert_eq!(read(batch.compact()), read(batch));
    }

    #[test]
    fn test_hash_exchange_agrees_for_flat_and_constant_utf8() {
        use std::sync::atomic::AtomicUsize;

        use goose_ir::Partitioning;

        use crate::operators::exchange::partition_batch;

        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, true)]));
        let keys: Vec<_> = [
            "",
            "abcd",
            "abcde",
            "abcdefghijkl",
            "abcdefghijklm",
            "多字节键",
        ]
        .into_iter()
        .map(|s| ScalarValue::Utf8(s.into()))
        .chain([ScalarValue::Null(DataType::Utf8)])
        .collect();
        let partitioning = Partitioning::Hash(vec![col("key")], 17);
        let counter = AtomicUsize::new(0);
        let flat = Arc::new(Vector::from_scalars(&DataType::Utf8, &keys).unwrap());
        let batch = RowVector::new(Arc::clone(&schema), vec![flat]).unwrap();
        let mut flat_partitions = HashMap::new();
        for (partition, rows) in partition_batch(batch, &partitioning, 17, &counter).unwrap() {
            for i in 0..rows.num_rows {
                flat_partitions.insert(rows.column(0).get_scalar(i), partition);
            }
        }
        for key in keys {
            let constant = Arc::new(Vector::new_constant(key.clone(), 1));
            let batch = RowVector::new(Arc::clone(&schema), vec![constant]).unwrap();
            let result = partition_batch(batch, &partitioning, 17, &counter).unwrap();
            assert_eq!(result[0].0, flat_partitions[&key]);
        }
    }

    #[test]
    fn test_contiguous_scatter_single_bucket_zero_copy_and_multi_bucket_stability() {
        use std::sync::atomic::AtomicUsize;

        use goose_ir::Partitioning;

        use crate::operators::exchange::partition_batch;

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("seq", DataType::Int64, false),
        ]));
        let counter = AtomicUsize::new(0);

        // 1. All rows hashing to the same bucket must take the zero-copy fast path.
        let same_k = Arc::new(
            Vector::from_scalars(&DataType::Int64, &vec![ScalarValue::Int64(42); 128]).unwrap(),
        );
        let seq_col = Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &(0..128).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        let single_bucket_batch = RowVector::new(
            Arc::clone(&schema),
            vec![Arc::clone(&same_k), Arc::clone(&seq_col)],
        )
        .unwrap();
        let part64 = Partitioning::Hash(vec![col("k")], 64);
        let single_out = partition_batch(single_bucket_batch, &part64, 64, &counter).unwrap();
        assert_eq!(single_out.len(), 1);
        assert_eq!(single_out[0].1.num_rows, 128);
        assert!(Arc::ptr_eq(&single_out[0].1.columns[0], &same_k));
        assert!(Arc::ptr_eq(&single_out[0].1.columns[1], &seq_col));

        // 2. Multi-bucket scatter preserves ascending row order within each bucket across both
        //    power-of-two (64) and prime (17) bucket counts.
        let keys: Vec<ScalarValue> = (0..512)
            .map(|i| ScalarValue::Int64((i * 37) % 53))
            .collect();
        let seqs: Vec<ScalarValue> = (0..512).map(ScalarValue::Int64).collect();
        let multi_batch = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &keys).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &seqs).unwrap()),
            ],
        )
        .unwrap();
        for n_buckets in [17usize, 64] {
            let p = Partitioning::Hash(vec![col("k")], n_buckets);
            let scattered = partition_batch(multi_batch.clone(), &p, n_buckets, &counter).unwrap();
            let total_rows: usize = scattered.iter().map(|(_, b)| b.num_rows).sum();
            assert_eq!(total_rows, 512);
            let mut seen_buckets = Vec::new();
            for (b_id, b) in &scattered {
                seen_buckets.push(*b_id);
                let mut prev_seq = -1i64;
                for r in 0..b.num_rows {
                    let ScalarValue::Int64(s) = b.column(1).get_scalar(r) else {
                        unreachable!()
                    };
                    assert!(
                        s > prev_seq,
                        "bucket {b_id} lost row order: {s} <= {prev_seq}"
                    );
                    prev_seq = s;
                }
            }
            let mut sorted_buckets = seen_buckets.clone();
            sorted_buckets.sort_unstable();
            sorted_buckets.dedup();
            assert_eq!(seen_buckets, sorted_buckets);
        }
    }
}
