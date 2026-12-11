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

//! Independent half-open key ranges for the final external merge.

use super::*;
use crate::spill_buffer::finish_spill_partitions;
use crate::spill_buffer::spill_decode_scratch;
use crate::spill_buffer::PartitionResult;

type Position = (usize, usize);

#[derive(Clone)]
pub(super) struct RangeReader {
    source: Arc<dyn SpillFileReader>,
    start: Position,
    end: Position,
}

impl RangeReader {
    pub(super) fn full(reader: Box<dyn SpillFileReader>) -> Self {
        Self {
            start: (0, 0),
            end: (reader.num_batches(), 0),
            source: Arc::from(reader),
        }
    }
}

impl SpillFileReader for RangeReader {
    fn num_batches(&self) -> usize {
        self.end.0 + usize::from(self.end.1 > 0) - self.start.0
    }

    fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
        self.source.decoded_batch_bytes(self.start.0 + idx)
    }

    fn read_batch(&self, idx: usize) -> exn::Result<RowVector, goose_vector::IoError> {
        let absolute = self.start.0 + idx;
        let batch = self.source.read_batch(absolute)?;
        let first = if absolute == self.start.0 {
            self.start.1
        } else {
            0
        };
        let end = if absolute == self.end.0 {
            self.end.1
        } else {
            batch.num_rows
        };
        Ok(if first == 0 && end == batch.num_rows {
            batch
        } else {
            batch.slice(first, end - first)
        })
    }
}

/// No row preceding the last `total - skip` rows of its own sorted run can
/// reach the requested page. Drop those prefixes before any intermediate merge.
pub(super) fn prune_run_prefixes(runs: &mut Vec<Box<dyn SpillFileReader>>, skip: usize) -> usize {
    if skip == 0 {
        return 0;
    }
    let sizes: Option<Vec<usize>> = runs
        .iter()
        .map(|run| {
            (0..run.num_batches()).try_fold(0usize, |n, i| n.checked_add(run.batch_rows(i)?))
        })
        .collect();
    let Some(sizes) = sizes else { return 0 };
    let Some(total) = sizes.iter().copied().try_fold(0usize, usize::checked_add) else {
        return 0;
    };
    let tail = total.saturating_sub(skip);
    let mut discarded = 0;
    if sizes.iter().all(|&size| size <= tail) {
        return 0;
    }
    for (run, size) in std::mem::take(runs).into_iter().zip(sizes) {
        let drop_rows = size.saturating_sub(tail);
        if drop_rows == 0 {
            runs.push(run);
            continue;
        }
        let mut remaining = drop_rows;
        let mut first = 0;
        while first < run.num_batches() {
            let rows = run.batch_rows(first).expect("indexed run");
            if remaining < rows {
                break;
            }
            remaining -= rows;
            first += 1;
        }
        let end = (run.num_batches(), 0);
        if first < end.0 {
            runs.push(Box::new(RangeReader {
                source: Arc::from(run),
                start: (first, remaining),
                end,
            }));
        }
        discarded += drop_rows;
    }
    discarded
}

fn keys(batch: &RowVector, exprs: &[SortExpr]) -> exn::Result<Vec<FlatVector>, ExecError> {
    exprs
        .iter()
        .map(|s| eval_expr(&s.expr, batch).map(|v| v.to_flat()))
        .collect()
}

fn first_at_or_above(
    run: &dyn SpillFileReader,
    pivot: &[FlatVector],
    spec: &MergeGroupSpec<'_>,
) -> exn::Result<Option<Position>, ExecError> {
    let (mut lo, mut hi) = (0, run.num_batches());
    let mut boundary = (hi, 0);
    while lo < hi {
        check_sort_cancelled(spec.cancelled, spec.parent_cancelled)?;
        let mid = lo + (hi - lo) / 2;
        let batch = run.read_batch(mid).map_err(ExecError::from_io)?;
        if batch.num_rows == 0 || batch.selection.is_some() {
            return Ok(None);
        }
        let cols = keys(&batch, spec.sort_exprs)?;
        let below = |row: usize| {
            cols.iter()
                .zip(pivot)
                .zip(spec.sort_exprs)
                .map(|((col, pivot), expr)| compare_flat_rows(col, row, pivot, 0, expr))
                .find(|ord| !ord.is_eq())
                .is_some_and(|o| o.is_lt())
        };
        if below(batch.num_rows - 1) {
            lo = mid + 1;
        } else if !below(0) {
            hi = mid;
            boundary = (mid, 0);
        } else {
            let (mut left, mut right) = (1, batch.num_rows - 1);
            while left < right {
                let row = left + (right - left) / 2;
                if below(row) {
                    left = row + 1;
                } else {
                    right = row;
                }
            }
            return Ok(Some((mid, left)));
        }
    }
    Ok(Some(boundary))
}

pub(super) fn try_merge(
    runs: &mut Vec<Box<dyn SpillFileReader>>,
    spec: &MergeGroupSpec<'_>,
    drivers: usize,
    runtime: Option<Arc<dyn SpillRuntime>>,
    metrics: &Arc<OperatorMetrics>,
    spill_output: bool,
) -> exn::Result<Option<BatchStream>, ExecError> {
    if drivers < 2
        || runs.len() < 2
        || spec.skip != 0
        || spec.fetch.is_some()
        || !spec
            .sort_exprs
            .iter()
            .all(|s| matches!(s.expr, goose_ir::Expr::Column { .. }))
    {
        return Ok(None);
    }
    let largest_run = runs.iter().map(|run| run.num_batches()).max().unwrap();
    // Small runs cost less to merge directly than to seek/decode boundary batches.
    let splits = drivers.clamp(1, 64).min(largest_run / 4);
    if splits < 2 {
        return Ok(None);
    }
    let mut working = 0usize;
    let mut largest = 0usize;
    for source in &*runs {
        let Some(bytes) = spill_decode_scratch(source.as_ref()) else {
            return Ok(None);
        };
        largest = largest.max(bytes);
        working = working.saturating_add(bytes);
    }
    working = working.saturating_add(largest);
    let available = spec
        .pool
        .as_ref()
        .map_or(usize::MAX, |p| p.available_bytes());
    if available / 2 < working {
        return Ok(None);
    }
    let mut charge = MemoryReservation::new(spec.pool.clone(), "SortRangeBoundaries");
    if let Err(error) = charge.try_resize(largest.saturating_mul(3)) {
        if error.code == ErrorCode::MemoryLimitExceeded {
            return Ok(None);
        }
        return Err(error);
    }

    // Stratify over the combined frame index. Copy one key tuple per sample so
    // retaining a string pivot does not pin the entire decoded frame.
    let frames: usize = runs.iter().map(|r| r.num_batches()).sum();
    let count = frames.min((4 * splits).max(runs.len()));
    let mut samples = Vec::with_capacity(count);
    let (mut run, mut base) = (0, 0);
    for i in 0..count {
        check_sort_cancelled(spec.cancelled, spec.parent_cancelled)?;
        let at = ((2 * i + 1) as u128 * frames as u128 / (2 * count) as u128) as usize;
        while at - base >= runs[run].num_batches() {
            base += runs[run].num_batches();
            run += 1;
        }
        let batch = runs[run]
            .read_batch(at - base)
            .map_err(ExecError::from_io)?;
        if batch.num_rows == 0 || batch.selection.is_some() {
            return Ok(None);
        }
        let mut sample = Vec::with_capacity(spec.sort_exprs.len());
        let mut bytes = sample.capacity() * size_of::<FlatVector>();
        for expr in spec.sort_exprs {
            let col = eval_expr(&expr.expr, &batch)?;
            let value = col.get_scalar(batch.num_rows / 2);
            let key = Vector::from_scalars(&col.data_type(), &[value])
                .map_err(ExecError::from_vector)?
                .to_flat();
            key.visit_allocations(&mut |_, n| bytes += n);
            sample.push(key);
        }
        if let Err(err) = charge.try_grow(bytes) {
            if err.code == ErrorCode::MemoryLimitExceeded {
                return Ok(None);
            }
            return Err(err);
        }
        samples.push(sample);
    }
    samples.sort_unstable_by(|a, b| {
        spec.sort_exprs
            .iter()
            .enumerate()
            .map(|(i, expr)| compare_flat_rows(&a[i], 0, &b[i], 0, expr))
            .find(|o| !o.is_eq())
            .unwrap_or(Ordering::Equal)
    });
    let mut boundaries = vec![vec![(0, 0)]; runs.len()];
    for i in 1..splits {
        let pivot = &samples[i * count / splits];
        for (run, bounds) in runs.iter().zip(&mut boundaries) {
            let Some(boundary) = first_at_or_above(run.as_ref(), pivot, spec)? else {
                return Ok(None);
            };
            bounds.push(boundary);
        }
    }
    drop(samples);
    drop(charge);
    let mut ranges = vec![Vec::new(); splits];
    for (source, mut bounds) in runs.drain(..).zip(boundaries) {
        bounds.push((source.num_batches(), 0));
        let source = Arc::<dyn SpillFileReader>::from(source);
        for (range, positions) in ranges.iter_mut().zip(bounds.windows(2)) {
            if positions[0] < positions[1] {
                range.push(RangeReader {
                    source: source.clone(),
                    start: positions[0],
                    end: positions[1],
                });
            }
        }
    }
    ranges.retain(|range| !range.is_empty());
    let count = ranges.len().max(1);
    let stream = finish_spill_partitions(
        ranges,
        drivers,
        spec.pool.as_deref(),
        |_| Some(working),
        |range, parallel| {
            let cursors = range
                .iter()
                .cloned()
                .map(|run| Box::new(run) as Box<dyn SpillFileReader>)
                .collect();
            let mut out = SpillableBatchBuffer::new(
                spec.pool.clone(),
                runtime.clone(),
                metrics.clone(),
                "SortRangeOutput",
            )
            .split_budget(count)
            .spill_output(spill_output);
            match merge_run_group_into_sink(cursors, spec, |batch| out.push(batch)) {
                Ok(_) => Ok(PartitionResult::Complete(out.finish()?)),
                Err(err) if parallel && err.code == ErrorCode::MemoryLimitExceeded => {
                    Ok(PartitionResult::Retry(range))
                }
                Err(err) => Err(err),
            }
        },
    )?;
    Ok(Some(stream))
}

#[cfg(test)]
mod tests {
    use goose_ir::Field;
    use goose_ir::ScalarValue;

    use super::*;

    #[test]
    fn deep_page_discards_only_proven_prefixes_of_uneven_runs() {
        let runtime = goose_io::DiskSpillRuntime::new(std::env::temp_dir());
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let make_runs = || {
            [11, 7, 2]
                .into_iter()
                .map(|len| {
                    let mut writer = runtime.create_spill_file("page_prefix").unwrap();
                    let values: Vec<_> = (0..len).map(ScalarValue::Int64).collect();
                    for chunk in values.chunks(3) {
                        let v = Vector::from_scalars(&DataType::Int64, chunk).unwrap();
                        writer
                            .write_batch(
                                &RowVector::new(schema.clone(), vec![Arc::new(v)]).unwrap(),
                            )
                            .unwrap();
                    }
                    writer.finish().unwrap()
                })
                .collect::<Vec<_>>()
        };
        let mut runs = make_runs();
        assert_eq!(prune_run_prefixes(&mut runs, 16), 10);
        let mut kept = Vec::new();
        for run in runs {
            let mut values = Vec::new();
            for i in 0..run.num_batches() {
                let batch = run.read_batch(i).unwrap();
                values.extend((0..batch.num_rows).map(|r| batch.column(0).get_scalar(r)));
            }
            kept.push(values);
        }
        let expected =
            [(7..11), (3..7), (0..2)].map(|r| r.map(ScalarValue::Int64).collect::<Vec<_>>());
        assert_eq!(kept, expected);
        let mut runs = make_runs();
        assert_eq!(prune_run_prefixes(&mut runs, 42), 20);
        assert!(runs.is_empty());
    }

    #[test]
    fn disjoint_parallel_ranges_preserve_ties_across_run_and_batch_boundaries() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("payload", DataType::Int64, false),
        ]));
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let mut runs = Vec::new();
        let mut expected = Vec::new();
        for run in 0..3 {
            let mut writer = runtime.create_spill_file("sort_range_test").unwrap();
            for batch in 0..12 {
                let mut keys = Vec::new();
                let mut payload = Vec::new();
                for row in 0..5 {
                    let seq = batch * 5 + row;
                    let k = (seq + run) / 7;
                    let n = run * 100 + seq;
                    keys.push(ScalarValue::Int64(k));
                    payload.push(ScalarValue::Int64(n));
                    expected.push((k, n));
                }
                let cols = [keys, payload]
                    .into_iter()
                    .map(|values| {
                        Arc::new(Vector::from_scalars(&DataType::Int64, &values).unwrap())
                    })
                    .collect();
                writer
                    .write_batch(&RowVector::new(schema.clone(), cols).unwrap())
                    .unwrap();
            }
            runs.push(writer.finish().unwrap());
        }
        let exprs = [SortExpr::new(goose_ir::col("k"), true, false)];
        let spec = MergeGroupSpec {
            pool: Some(MemoryPool::new(1 << 20)),
            schema,
            sort_exprs: &exprs,
            out_batch_size: 8,
            skip: 0,
            fetch: None,
            cancelled: None,
            parent_cancelled: None,
        };
        let stream = try_merge(
            &mut runs,
            &spec,
            3,
            Some(runtime),
            &OperatorMetrics::new_arc(),
            false,
        )
        .unwrap()
        .expect("indexed spill runs can merge in independent ranges");
        expected.sort();
        let actual: Vec<_> = stream
            .into_batches()
            .unwrap()
            .into_iter()
            .flat_map(|b| (0..b.num_rows).map(move |r| b.get_row(r)))
            .collect();
        let expected: Vec<_> = expected
            .into_iter()
            .map(|(k, n)| vec![ScalarValue::Int64(k), ScalarValue::Int64(n)])
            .collect();
        assert_eq!(actual, expected);
    }
}
