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

mod frames;
mod keys;
mod rank_cutoffs;
mod spill;
mod unordered;

use std::cmp::Ordering;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WindowExpr;
use goose_ir::WindowFrameBound as Bound;
use goose_ir::WindowFrameUnits;
use goose_ir::WindowFunc;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
pub(crate) use spill::execute_stream_filtered;

use super::ordering::comparator;
use super::ordering::concat_batches;
use crate::config::ExecutionConfig;
use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::memory_pool::estimate_batches_bytes;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::filter::FilterOp;
use crate::operators::hash_agg::AggSlot;
use crate::operators::hash_agg::AggSpec;
use crate::pool::MorselThreadPool;

struct PreparedWindow<'a> {
    expr: &'a WindowExpr,
    aggregate: Option<AggSpec>,
    values: Option<FlatVector>,
    offsets: Option<FlatVector>,
    selected: Option<SelectivityVector>,
}

// Bounded windows can leave the wide payload in its source batches. Gather
// survivors by source and restore their shard-local order before appending results.
struct DeferredInput<'a> {
    batches: &'a [RowVector],
    ends: Vec<usize>,
    selections: Vec<Option<Vec<u32>>>,
    schema: Arc<Schema>,
}

impl DeferredInput<'_> {
    fn gather(&self, rows: &[u32]) -> exn::Result<RowVector, ExecError> {
        let mut order: Vec<usize> = (0..rows.len()).collect();
        order.sort_unstable_by_key(|&i| rows[i]);
        let mut inverse = vec![0u32; rows.len()];
        let mut pieces = Vec::new();
        let mut pos = 0;
        while pos < rows.len() {
            let index = self
                .ends
                .partition_point(|&end| end <= rows[order[pos]] as usize);
            let start = if index == 0 { 0 } else { self.ends[index - 1] };
            let count = order[pos..].partition_point(|&i| (rows[i] as usize) < self.ends[index]);
            let take = order[pos..pos + count]
                .iter()
                .enumerate()
                .map(|(j, &i)| {
                    inverse[i] = (pos + j) as u32;
                    let local = rows[i] as usize - start;
                    self.selections[index]
                        .as_ref()
                        .map_or(local as u32, |s| s[local])
                })
                .collect::<Vec<_>>();
            pieces.push(self.batches[index].take(&take));
            pos += count;
        }
        let gathered =
            RowVector::concat(self.schema.clone(), &pieces).map_err(ExecError::from_vector)?;
        Ok(gathered.take(&inverse))
    }
}

#[cfg(test)]
pub(crate) fn execute_batches(
    batches: &[RowVector],
    input: &Schema,
    exprs: &[WindowExpr],
    limit: Option<usize>,
    schema: &Schema,
    config: &ExecutionConfig,
) -> exn::Result<Vec<RowVector>, ExecError> {
    execute_batches_with_pool(batches, input, exprs, limit, schema, config, None)
}

/// Reduces each driver's output before the window input buffer takes ownership.
#[derive(Clone)]
pub(crate) struct RankPrefix {
    exprs: Arc<[WindowExpr]>,
    limit: usize,
    function: WindowFunc,
}

impl RankPrefix {
    pub(crate) fn new(exprs: &[WindowExpr], limit: Option<usize>) -> Option<Self> {
        let limit = limit.filter(|&k| k > 0)?;
        if exprs.is_empty() || !exprs.iter().all(|w| w.func.is_rank()) {
            return None;
        }
        Some(Self {
            limit,
            function: WindowExpr::prefix_function(exprs)?,
            exprs: exprs.into(),
        })
    }

    pub(crate) fn driver(&self) -> DriverRankPrefix {
        DriverRankPrefix {
            prefix: self.clone(),
            cutoffs: None,
        }
    }
}

pub(crate) struct DriverRankPrefix {
    prefix: RankPrefix,
    cutoffs: Option<Box<rank_cutoffs::PartitionCutoffs>>,
}

impl DriverRankPrefix {
    pub(crate) fn reduce(
        &mut self,
        batch: RowVector,
        pool: Option<&Arc<MemoryPool>>,
    ) -> exn::Result<RowVector, ExecError> {
        let prefix = &self.prefix;
        let batch = if prefix.exprs.len() == 1 && prefix.function == WindowFunc::Rank {
            rank_cutoffs::filter(
                batch,
                &prefix.exprs[0],
                prefix.limit,
                pool,
                &mut self.cutoffs,
            )?
        } else {
            batch
        };
        // A batch with at most `k` active rows cannot drop any row in any partition.
        if batch.active_rows() <= prefix.limit {
            return Ok(batch);
        }
        let candidates = streaming_bounded_rank_prefilter(
            std::slice::from_ref(&batch),
            &prefix.exprs[0],
            &prefix.exprs,
            prefix.limit,
            prefix.function,
            1,
            pool,
        )?;
        Ok(candidates
            .and_then(|mut batches| batches.pop())
            .unwrap_or(batch))
    }
}

/// A row outside a batch's partition prefix cannot enter the global prefix. Keep
/// only local candidates and let the exact window combine them across batches.
fn streaming_bounded_rank_prefilter(
    batches: &[RowVector],
    first: &WindowExpr,
    exprs: &[WindowExpr],
    k: usize,
    bound_func: WindowFunc,
    workers: usize,
    memory_pool: Option<&Arc<MemoryPool>>,
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    if k == 0
        || batches.is_empty()
        || !exprs.iter().all(|w| {
            matches!(
                w.func,
                WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank
            ) && w.partition_by == first.partition_by
                && w.order_by == first.order_by
        })
    {
        return Ok(None);
    }
    let fallback = std::sync::atomic::AtomicBool::new(false);
    let candidates = MorselThreadPool::global()
        .map(
            batches.len(),
            workers,
            |i| -> exn::Result<Option<_>, ExecError> {
                use std::sync::atomic::Ordering::Relaxed;
                if fallback.load(Relaxed) {
                    return Ok(None);
                }
                let batch = &batches[i];
                let n = batch.num_rows;
                // Hashes, collision chains, group offsets, scatter indices, peers, and candidates.
                let mut scratch =
                    MemoryReservation::new(memory_pool.cloned(), "WindowExec top-k candidates");
                if scratch.try_grow(n.saturating_mul(128)).is_err() {
                    fallback.store(true, Relaxed);
                    return Ok(None);
                }
                let partition = first
                    .partition_by
                    .iter()
                    .map(|e| eval_expr(e, batch).map(|v| v.to_flat()))
                    .collect::<Result<Vec<_>, _>>()?;
                let ordering = first
                    .order_by
                    .iter()
                    .map(|s| eval_expr(&s.expr, batch).map(|v| v.to_flat()))
                    .collect::<Result<Vec<_>, _>>()?;
                let mut allocations = goose_ir::hash::TableSet::default();
                let mut key_bytes = 0usize;
                for col in partition.iter().chain(&ordering) {
                    col.visit_allocations(&mut |id, bytes| {
                        if allocations.insert(id) {
                            key_bytes = key_bytes.saturating_add(bytes);
                        }
                    });
                }
                if scratch.try_grow(key_bytes).is_err() {
                    fallback.store(true, Relaxed);
                    return Ok(None);
                }
                let hashes = if keys::is_single_int(&partition) {
                    Vec::new()
                } else {
                    let mut h = vec![0; n];
                    for (i, v) in partition.iter().enumerate() {
                        goose_vector::hash_key_column(
                            &Vector::Flat(v.clone()),
                            &mut h,
                            i,
                            partition.len(),
                        );
                    }
                    h
                };
                let (mut rows, offsets) =
                    keys::groups((0..n as u32).collect(), &hashes, &partition);
                let compare = comparator(&ordering, &first.order_by);
                let mut peers = Vec::new();
                let mut kept = Vec::new();
                for part in offsets.windows(2) {
                    let group = &mut rows[part[0]..part[1]];
                    let count = order_partition(
                        group,
                        first,
                        Some(bound_func),
                        Some(k),
                        &compare,
                        &mut peers,
                        1,
                    );
                    kept.extend_from_slice(&group[..count]);
                }
                if n >= 256 && kept.len() >= n - n / 4 {
                    fallback.store(true, Relaxed);
                    return Ok(None);
                }
                kept.sort_unstable();
                scratch.try_resize(kept.capacity() * size_of::<u32>())?;
                Ok(Some((kept, scratch)))
            },
        )
        .into_iter()
        .collect::<exn::Result<Option<Vec<_>>, ExecError>>()?;
    let Some(candidates) = candidates else {
        return Ok(None);
    };
    let kept = candidates.iter().map(|(rows, _)| rows.len()).sum::<usize>();
    let total = batches.iter().map(|b| b.num_rows).sum::<usize>();
    if kept >= total - total / 4 {
        return Ok(None);
    }
    Ok(Some(
        batches
            .iter()
            .zip(candidates)
            .filter(|(_, (rows, _))| !rows.is_empty())
            .map(|(batch, (rows, _charge))| batch.take(&rows))
            .collect(),
    ))
}

#[cfg(test)]
pub(crate) fn execute_batches_with_pool(
    batches: &[RowVector],
    input: &Schema,
    exprs: &[WindowExpr],
    limit: Option<usize>,
    schema: &Schema,
    config: &ExecutionConfig,
    memory_pool: Option<Arc<MemoryPool>>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    execute_batches_with_cancel(
        batches,
        input,
        exprs,
        limit,
        schema,
        config,
        memory_pool,
        &|| {
            config
                .query_deadline
                .remaining_ms()
                .is_some_and(|ms| ms == 0)
                .then(|| ExecError::cancelled("Query deadline expired"))
                .map_or(Ok(()), |error| Err(error.into()))
        },
    )
}

#[cfg(test)]
#[expect(
    clippy::too_many_arguments,
    reason = "A window stage shares execution resources with its input pipeline"
)]
pub(crate) fn execute_batches_with_cancel(
    batches: &[RowVector],
    input: &Schema,
    exprs: &[WindowExpr],
    limit: Option<usize>,
    schema: &Schema,
    config: &ExecutionConfig,
    memory_pool: Option<Arc<MemoryPool>>,
    check_cancelled: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Vec<RowVector>, ExecError> {
    let mut reservation = MemoryReservation::new(memory_pool.clone(), "WindowExec");
    let mut owned = batches.to_vec();
    Ok(execute_charged(
        &mut owned,
        0,
        false,
        input,
        exprs,
        limit,
        schema,
        config,
        memory_pool,
        &mut reservation,
        None,
        check_cancelled,
    )?
    .batches)
}

pub(super) struct WindowOutput {
    pub(super) batches: Vec<RowVector>,
    pub(super) pre_filter_rows: u64,
    pub(super) pre_filter_batches: u64,
}

fn uses_values_output(dt: &goose_ir::DataType, expr: &WindowExpr) -> bool {
    use goose_ir::DataType;
    !matches!(dt, DataType::Null)
        && ((expr.func.is_offset() && expr.args.len() == 3)
            || (!expr.func.is_value()
                && !matches!(expr.func, WindowFunc::Min | WindowFunc::Max)
                && matches!(dt, DataType::UInt64)))
}

#[expect(
    clippy::too_many_arguments,
    reason = "A window stage shares execution resources with its input pipeline"
)]
fn execute_charged(
    input_batches: &mut Vec<RowVector>,
    input_bytes: usize,
    drop_input_early: bool,
    input: &Schema,
    exprs: &[WindowExpr],
    limit: Option<usize>,
    schema: &Schema,
    config: &ExecutionConfig,
    memory_pool: Option<Arc<MemoryPool>>,
    reservation: &mut MemoryReservation,
    post_filter: Option<&FilterOp>,
    check_cancelled: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<WindowOutput, ExecError> {
    check_cancelled()?;
    let first = exprs
        .first()
        .ok_or_else(|| ExecError::internal("Window stage has no functions"))?;
    let dense = if input_batches.iter().any(|b| b.selection.is_some()) {
        let mut out = Vec::with_capacity(input_batches.len());
        for batch in input_batches.iter() {
            check_cancelled()?;
            if batch.selection.is_some() {
                reservation.try_grow(estimate_batches_bytes(std::slice::from_ref(batch)))?;
                out.push(batch.compact());
            } else {
                out.push(batch.clone());
            }
        }
        Some(out)
    } else {
        None
    };
    let bound_func = WindowExpr::prefix_function(exprs);
    let workers = config.num_drivers.max(1);
    let raw_rows: usize = dense
        .as_deref()
        .unwrap_or(input_batches.as_slice())
        .iter()
        .map(|b| b.active_rows())
        .sum();
    let mut prefiltered = if let (
        Some(k),
        Some(bf @ (WindowFunc::Rank | WindowFunc::RowNumber | WindowFunc::DenseRank)),
    ) = (limit, bound_func)
    {
        let src = dense.as_deref().unwrap_or(input_batches.as_slice());
        if src.len() >= 2 && raw_rows >= k.saturating_mul(16).max(8_192) {
            streaming_bounded_rank_prefilter(
                src,
                first,
                exprs,
                k,
                bf,
                workers,
                memory_pool.as_ref(),
            )?
        } else {
            None
        }
    } else {
        None
    };
    let mut dense = if prefiltered.is_some() { None } else { dense };
    let total_rows: usize = prefiltered
        .as_deref()
        .or(dense.as_deref())
        .unwrap_or(input_batches.as_slice())
        .iter()
        .map(|b| b.active_rows())
        .sum();
    if total_rows > u32::MAX as usize {
        exn::bail!(ExecError::overflow(
            "Window stage exceeds the row index limit"
        ));
    }
    if limit.is_none() && exprs.len() == 1 {
        let src = prefiltered
            .as_deref()
            .or(dense.as_deref())
            .unwrap_or(input_batches.as_slice());
        if let Some(result) =
            unordered::decimal_window(src, input, first, schema, reservation, check_cancelled)?
        {
            let pre_filter_rows: u64 = result.iter().map(|b| b.active_rows() as u64).sum();
            let pre_filter_batches = result.len() as u64;
            let batches = if let Some(filter) = post_filter {
                let mut kept = Vec::with_capacity(result.len());
                for b in result {
                    if let Some(f) = filter.process(b)? {
                        kept.push(f);
                    }
                }
                kept
            } else {
                result
            };
            return Ok(WindowOutput {
                batches,
                pre_filter_rows,
                pre_filter_batches,
            });
        }
    }
    let output_width = schema.fields[input.len()..]
        .iter()
        .fold(0usize, |total, field| {
            // Frame state, result validity, winners and the materialized result may coexist.
            total.saturating_add(
                field
                    .data_type
                    .nominal_byte_width()
                    .max(8)
                    .saturating_mul(3),
            )
        });
    // Row order, survivors, and peer ranges remain live while the shard
    // computes its frames. Partitioned input retains u32 scatter indices,
    // compact u32 collision chains while grouping the shard, and a global u64
    // hash array unless the partition key is a single fixed-width integer
    // (whose shard grouping looks up the integer directly without hashes).
    let single_int_partition = first.partition_by.len() == 1
        && first.partition_by[0].data_type(input).is_ok_and(|dt| {
            matches!(
                dt,
                goose_ir::DataType::Int8
                    | goose_ir::DataType::Int16
                    | goose_ir::DataType::Int32
                    | goose_ir::DataType::Date32
                    | goose_ir::DataType::Int64
                    | goose_ir::DataType::TimestampMicros
                    | goose_ir::DataType::UInt8
                    | goose_ir::DataType::UInt16
                    | goose_ir::DataType::UInt32
                    | goose_ir::DataType::UInt64
            )
        });
    let row_scratch = size_of::<u32>() + size_of::<u32>() + 2 * size_of::<std::ops::Range<usize>>();
    let grouping_width = if first.partition_by.is_empty() {
        row_scratch
    } else {
        row_scratch
            + if single_int_partition {
                0
            } else {
                size_of::<u64>()
            }
            + 3 * size_of::<u32>()
            + 2 * size_of::<(u32, u32, u32)>()
            + 3 * (size_of::<(u64, u32)>() + 1)
    };
    let work_bytes = {
        let src = prefiltered
            .as_deref()
            .or(dense.as_deref())
            .unwrap_or(input_batches.as_slice());
        estimate_batches_bytes(src)
            .saturating_mul(3)
            .saturating_add(total_rows.saturating_mul(grouping_width.saturating_add(output_width)))
    };
    reservation.try_grow(work_bytes)?;
    // A bounded ranking stage needs the payload only for surviving rows.
    let mut names = std::collections::HashSet::new();
    for w in exprs {
        for e in w.expressions() {
            e.referenced_keys_in(input, &mut names);
        }
    }
    let indices: Vec<_> = input
        .fields
        .iter()
        .enumerate()
        .filter_map(|(i, f)| names.contains(&f.key()).then_some(i))
        .collect();
    let deferred = limit.is_some() && indices.len() < input.len();
    let workers = config.num_drivers.max(1);
    let pool = MorselThreadPool::global();
    let input_schema = Arc::new(input.clone());
    let batch = {
        let src = prefiltered
            .as_deref()
            .or(dense.as_deref())
            .unwrap_or(input_batches.as_slice());
        if deferred {
            let narrow = Arc::new(input.project(&indices).map_err(ExecError::from)?);
            let inputs = pool.map(src.len(), workers, |i| {
                let b = &src[i];
                RowVector {
                    schema: narrow.clone(),
                    columns: indices.iter().map(|&c| b.column(c).clone()).collect(),
                    num_rows: b.num_rows,
                    selection: b.selection.clone(),
                }
            });
            concat_batches(narrow, &inputs, workers)?
        } else {
            concat_batches(input_schema.clone(), src, workers)?
        }
    };
    let mut dropped_input = false;
    if !deferred {
        prefiltered = None;
        dense = None;
        if drop_input_early && !input_batches.is_empty() {
            input_batches.clear();
            input_batches.shrink_to_fit();
            reservation.shrink(input_bytes.min(reservation.bytes()));
            dropped_input = true;
        }
    }
    let n = batch.num_rows;
    if n == 0 || limit == Some(0) {
        return Ok(WindowOutput {
            batches: vec![],
            pre_filter_rows: 0,
            pre_filter_batches: 0,
        });
    }
    u32::try_from(n).map_err(|_| ExecError::internal("Window input exceeds vector row limit"))?;
    let eval_workers = MorselThreadPool::effective_workers(n, 16, workers);
    let evaluate = |e: &Expr| -> exn::Result<FlatVector, ExecError> {
        if eval_workers <= 1 || matches!(e, Expr::Column { .. } | Expr::Literal(_)) {
            return Ok(eval_expr(e, &batch)?.to_flat());
        }
        let chunk = n.div_ceil(eval_workers).max(8192);
        let parts = pool
            .map(n.div_ceil(chunk), eval_workers, |i| {
                eval_expr(e, &batch.slice(i * chunk, chunk.min(n - i * chunk)))
            })
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Vector::concat(
            &parts[0].data_type(),
            &parts.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
        )
        .map_err(ExecError::from_vector)?
        .to_flat())
    };
    let keys = pool
        .map(first.partition_by.len(), workers, |i| {
            evaluate(&first.partition_by[i])
        })
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    let ordering = pool
        .map(first.order_by.len(), workers, |i| {
            evaluate(&first.order_by[i].expr)
        })
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    let mut allocations = goose_ir::hash::TableSet::default();
    batch.visit_allocations(|id, _| {
        allocations.insert(id);
    });
    let mut charge_vector = |column: &FlatVector| -> exn::Result<(), ExecError> {
        let mut new_bytes = 0usize;
        column.visit_allocations(&mut |id, bytes| {
            if allocations.insert(id) {
                new_bytes = new_bytes.saturating_add(bytes);
            }
        });
        reservation.try_grow(new_bytes)
    };
    for column in keys.iter().chain(&ordering) {
        charge_vector(column)?;
    }
    let compare = comparator(&ordering, &first.order_by);
    let mut prepared = Vec::with_capacity(exprs.len());
    for expr in exprs {
        let aggregate = expr
            .func
            .aggregate()
            .map(|func| {
                AggSpec::from_expr(
                    &Expr::Aggregate {
                        func,
                        args: expr.args.clone(),

                        order_by: Vec::new(),
                        distinct: false,
                        filter: None,
                        data_type: expr.get_type(),
                    },
                    &batch.schema,
                )
            })
            .transpose()?;
        let selected = expr
            .filter
            .as_ref()
            .map(|pred| crate::expr_eval::eval_filter(pred, &batch))
            .transpose()?;
        let values = expr
            .args
            .first()
            .map(|arg| {
                if let Some(selected) = &selected {
                    crate::expr_eval::eval_expr_with_active(arg, &batch, Some(selected))
                        .map(|v| v.to_flat())
                } else {
                    evaluate(arg)
                }
            })
            .transpose()?;
        let offsets = expr.args.get(1).map(evaluate).transpose()?;
        for column in values.iter().chain(&offsets) {
            charge_vector(column)?;
        }
        prepared.push(PreparedWindow {
            expr,
            aggregate,
            values,
            offsets,
            selected,
        });
    }
    let fields = &schema.fields[input.len()..];
    if fields.len() != prepared.len() {
        return Err(exn::Exn::new(ExecError::internal(
            "Window output schema mismatch",
        )));
    }
    // Once all input and prepared expression vectors are charged and no window column
    // allocates dynamically sized ScalarValue buffers, no further MemoryLimitExceeded
    // can occur — drop the caller's raw input batches before allocating hash/scatter/output.
    let has_values_output = fields
        .iter()
        .zip(&prepared)
        .any(|(f, w)| uses_values_output(&f.data_type, w.expr));
    if !deferred && !dropped_input && !has_values_output && !input_batches.is_empty() {
        input_batches.clear();
        input_batches.shrink_to_fit();
        reservation.shrink(input_bytes.min(reservation.bytes()));
    }

    let nshards = if keys.is_empty() {
        1
    } else {
        n.div_ceil(4096)
            .min(workers.min(64) * 4)
            .next_power_of_two()
    };
    let chunk = n.div_ceil(workers).max(8192);
    let retain_hashes = !keys.is_empty() && !keys::is_single_int(&keys);
    let partitions = if keys.is_empty() {
        vec![]
    } else {
        pool.map(n.div_ceil(chunk), workers, |i| {
            let start = i * chunk;
            let len = chunk.min(n - start);
            let mut hashes = vec![0; len];
            for (k, v) in keys.iter().enumerate() {
                goose_vector::hash_key_column(
                    &Vector::Flat(v.slice(start, len)),
                    &mut hashes,
                    k,
                    keys.len(),
                );
            }
            let mut ends = vec![0; nshards + 1];
            for &h in &hashes {
                ends[(h as usize & (nshards - 1)) + 1] += 1;
            }
            for j in 1..ends.len() {
                ends[j] += ends[j - 1];
            }
            let mut cursor = ends[..nshards].to_vec();
            let mut rows = vec![0u32; len];
            for (r, &h) in hashes.iter().enumerate() {
                let shard = h as usize & (nshards - 1);
                rows[cursor[shard]] = (start + r) as u32;
                cursor[shard] += 1;
            }
            let saved_hashes = if retain_hashes { hashes } else { Vec::new() };
            (saved_hashes, ends, rows)
        })
    };
    let mut hashes = Vec::with_capacity(if retain_hashes { n } else { 0 });
    let scatter = partitions
        .into_iter()
        .map(|(mut part, ends, rows)| {
            if retain_hashes {
                hashes.append(&mut part);
            }
            (ends, rows)
        })
        .collect::<Vec<_>>();

    let bound_func = WindowExpr::prefix_function(exprs);
    let deferred_src = prefiltered
        .as_deref()
        .or(dense.as_deref())
        .unwrap_or(input_batches.as_slice());
    let deferred = deferred.then(|| {
        let mut end = 0;
        DeferredInput {
            batches: deferred_src,
            ends: deferred_src
                .iter()
                .map(|b| {
                    end += b.active_rows();
                    end
                })
                .collect(),
            selections: deferred_src
                .iter()
                .map(|b| b.selection.as_ref().map(|s| s.to_indices()))
                .collect(),
            schema: input_schema,
        }
    });
    let schema = Arc::new(schema.clone());
    // Independent hash shards already use the pool. A global SQL partition
    // can share its ordering and gather work while keeping one frame cursor.
    let partition_workers = if keys.is_empty() { workers } else { 1 };
    let results = pool
        .map(nshards, workers, |i| -> exn::Result<_, ExecError> {
            let rows: Vec<u32> = if keys.is_empty() {
                (0..n as u32).collect()
            } else {
                scatter
                    .iter()
                    .flat_map(|(ends, rows)| rows[ends[i]..ends[i + 1]].iter().copied())
                    .collect()
            };
            let mut output_charge = MemoryReservation::new(memory_pool.clone(), "WindowExec");
            if rows.is_empty() {
                return Ok((Vec::new(), output_charge, 0u64, 0u64));
            }
            let (mut rows, offsets) = keys::groups(rows, &hashes, &keys);
            let mut cols = fields
                .iter()
                .zip(&prepared)
                .map(|(f, w)| frames::Column::new(&f.data_type, w.expr, memory_pool.clone()))
                .collect::<Vec<_>>();
            let mut bounded_survivors = limit
                .is_some()
                .then(|| Vec::with_capacity(rows.len().min(4096)));
            let mut peers = Vec::new();
            for span in offsets.windows(2) {
                check_cancelled()?;
                let group = &mut rows[span[0]..span[1]];
                let len = order_partition(
                    group,
                    first,
                    bound_func,
                    limit,
                    &compare,
                    &mut peers,
                    partition_workers,
                );
                let kept = &group[..len];
                for (w, col) in prepared.iter().zip(&mut cols) {
                    frames::compute(w, &batch, kept, &peers, col)?;
                }
                if let Some(surv) = &mut bounded_survivors {
                    surv.extend_from_slice(kept);
                }
            }
            drop(offsets);
            drop(peers);
            let survivors = match bounded_survivors {
                Some(surv) => {
                    drop(rows);
                    surv
                }
                None => rows,
            };
            let columns = cols
                .into_iter()
                .zip(&prepared)
                .map(|(c, w)| {
                    let (vector, mut charge) = c.finish(w.values.as_ref())?;
                    let bytes = charge.bytes();
                    output_charge.take_charge(&mut charge, bytes)?;
                    Ok(vector)
                })
                .collect::<exn::Result<Vec<_>, ExecError>>()?;
            let size = config.batch_size.max(1);
            let num_chunks = survivors.len().div_ceil(size);
            let chunk_results = pool
                .map(num_chunks, partition_workers, |j| {
                    let kept = &survivors[j * size..((j + 1) * size).min(survivors.len())];
                    let mut out = if let Some(source) = &deferred {
                        source.gather(kept)?
                    } else {
                        batch.take(kept)
                    };
                    out.columns.extend(
                        columns
                            .iter()
                            .map(|v| Arc::new(v.slice(j * size, kept.len()))),
                    );
                    out.schema = schema.clone();
                    let pre_rows = out.active_rows() as u64;
                    let filtered = match post_filter {
                        Some(filter) => filter.process(out)?,
                        None => Some(out),
                    };
                    Ok((filtered, pre_rows))
                })
                .into_iter()
                .collect::<exn::Result<Vec<_>, ExecError>>()?;
            let mut batches = Vec::with_capacity(chunk_results.len());
            let mut pre_rows = 0u64;
            let pre_batches = chunk_results.len() as u64;
            for (batch_opt, r) in chunk_results {
                pre_rows += r;
                if let Some(b) = batch_opt {
                    batches.push(b);
                }
            }
            Ok((batches, output_charge, pre_rows, pre_batches))
        })
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    let mut output = Vec::new();
    let mut pre_filter_rows = 0u64;
    let mut pre_filter_batches = 0u64;
    for (batches, mut charge, r, b) in results {
        let bytes = charge.bytes();
        reservation.take_charge(&mut charge, bytes)?;
        output.extend(batches);
        pre_filter_rows += r;
        pre_filter_batches += b;
    }
    Ok(WindowOutput {
        batches: output,
        pre_filter_rows,
        pre_filter_batches,
    })
}

fn order_partition(
    rows: &mut [u32],
    first: &WindowExpr,
    bound_func: Option<WindowFunc>,
    limit: Option<usize>,
    compare: &(impl Fn(usize, usize) -> Ordering + Sync),
    peers: &mut Vec<std::ops::Range<usize>>,
    workers: usize,
) -> usize {
    let mut len = rows.len();
    let total_order = |a: &u32, b: &u32| compare(*a as usize, *b as usize).then_with(|| a.cmp(b));
    // The Kth row bounds RANK as well as ROW_NUMBER. RANK retains every peer
    // of that boundary. DENSE_RANK instead stops after K distinct keys.
    if let Some(k) = limit.filter(|k| *k > 0 && *k < rows.len()) {
        if matches!(bound_func, Some(WindowFunc::Rank | WindowFunc::RowNumber)) {
            let (_, boundary, _) = rows.select_nth_unstable_by(k - 1, total_order);
            let boundary = *boundary as usize;
            if bound_func == Some(WindowFunc::RowNumber) {
                len = k;
            } else {
                let mut kept = 0;
                for pos in 0..rows.len() {
                    if compare(rows[pos] as usize, boundary).is_le() {
                        rows.swap(kept, pos);
                        kept += 1;
                    }
                }
                len = kept;
            }
        }
    }
    let rows = &mut rows[..len];
    if !first.order_by.is_empty() || limit.is_some() {
        super::ordering::sort_row_indices(rows, workers, total_order);
    }
    peers.clear();
    let mut pos = 0;
    while pos < rows.len() {
        if bound_func == Some(WindowFunc::DenseRank) && limit.is_some_and(|k| peers.len() >= k) {
            len = pos;
            break;
        }
        let start = pos;
        pos += 1;
        while pos < rows.len()
            && compare(rows[start] as usize, rows[pos] as usize) == Ordering::Equal
        {
            pos += 1;
        }
        peers.push(start..pos);
    }

    len
}

// Return a clamped, half-open endpoint. Apply the exclusive-end adjustment
// before clamping so a frame entirely before the partition stays empty.
fn endpoint(bound: Bound, row: usize, peer: usize, len: usize, end: bool, range: bool) -> usize {
    let adjust = usize::from(end);
    match bound {
        Bound::UnboundedPreceding => 0,
        Bound::UnboundedFollowing => len,
        Bound::CurrentRow if range => peer,
        Bound::CurrentRow => row + adjust,
        Bound::Preceding(n) => {
            (row + adjust).saturating_sub(usize::try_from(n).unwrap_or(usize::MAX))
        }
        Bound::Following(n) => (row + adjust)
            .saturating_add(usize::try_from(n).unwrap_or(usize::MAX))
            .min(len),
    }
}

#[cfg(test)]
mod prefilter_tests {
    use std::collections::BTreeMap;

    use goose_ir::col;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::SortExpr;

    use super::*;

    fn rows_multiset(batches: &[RowVector]) -> BTreeMap<String, usize> {
        let mut counts = BTreeMap::new();
        for b in batches {
            for r in 0..b.num_rows {
                let row = (0..b.columns.len())
                    .map(|c| format!("{:?}", b.columns[c].get_scalar(r)))
                    .collect::<Vec<_>>()
                    .join("|");
                *counts.entry(row).or_insert(0) += 1;
            }
        }
        counts
    }

    #[test]
    fn bounded_rank_evaluates_only_selected_rows_and_charges_candidates() {
        let schema = Arc::new(Schema::new(vec![Field::new("txt", DataType::Utf8, false)]));
        let mut fields = schema.fields.clone();
        fields.push(Field::new("rn", DataType::Int64, false));
        let output = Schema::new(fields);
        let exprs = [WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![],
            order_by: vec![SortExpr::new(
                goose_ir::cast(col("txt"), DataType::Int64),
                true,
                false,
            )],
            frame: None,
            filter: None,
            output_name: "rn".into(),
            data_type: DataType::Int64,
        }];
        let batches: Vec<_> = (0..2)
            .map(|i| {
                let values: Vec<_> = (0..4097)
                    .map(|j| {
                        ScalarValue::Utf8(if j == 0 {
                            "invalid_int".into()
                        } else {
                            (i * 4096 + j).to_string()
                        })
                    })
                    .collect();
                let selected: Vec<_> = (0..values.len()).map(|j| j != 0).collect();
                RowVector::new(
                    schema.clone(),
                    vec![Arc::new(
                        Vector::from_scalars(&DataType::Utf8, &values).unwrap(),
                    )],
                )
                .unwrap()
                .with_selection(goose_vector::SelectivityVector::from_bitmap(
                    goose_vector::Bitmap::from_bools(&selected),
                ))
            })
            .collect();
        let config = ExecutionConfig::default().with_num_drivers(2);
        let out =
            execute_batches_with_pool(&batches, &schema, &exprs, Some(3), &output, &config, None)
                .unwrap();
        let mut values: Vec<_> = out
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.column(0).get_scalar(i).to_string()))
            .collect();
        values.sort();
        assert_eq!(values, ["1", "2", "3"]);

        let dense: Vec<_> = batches.iter().map(RowVector::compact).collect();
        let pool = MemoryPool::new(256);
        let error = execute_batches_with_pool(
            &dense,
            &schema,
            &exprs,
            Some(3),
            &output,
            &config,
            Some(pool.clone()),
        )
        .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert!(error.to_string().contains("WindowExec"));
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn streaming_bounded_rank_prefilter_matches_exact_window_with_ties_and_nulls() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Utf8, true),
            Field::new("o", DataType::Decimal(18, 2), true),
            Field::new("payload", DataType::Int32, false),
        ]));
        let out_schema = Schema::new(vec![
            Field::new("p", DataType::Utf8, true),
            Field::new("o", DataType::Decimal(18, 2), true),
            Field::new("payload", DataType::Int32, false),
            Field::new("rk", DataType::Int64, false),
        ]);

        // Build 6 multi-batch chunks with 4 partitions (including NULL), NULL order keys,
        // and heavy ties right on the K=5 boundary.
        let mut batches = Vec::new();
        let mut payload = 0i32;
        for chunk in 0..6usize {
            let mut ps = Vec::with_capacity(64);
            let mut os = Vec::with_capacity(64);
            let mut vals = Vec::with_capacity(64);
            for i in 0..64usize {
                let p = match (chunk + i) % 4 {
                    0 => ScalarValue::Null(DataType::Utf8),
                    1 => ScalarValue::Utf8("cat_short".into()),
                    2 => ScalarValue::Utf8("cat_long_out_of_line_name".into()),
                    _ => ScalarValue::Utf8("cat_other_long_name_xyz".into()),
                };
                // Values include NULL and repeated ties at 100, 90, 80, etc.
                let o = if (chunk * 7 + i) % 13 == 0 {
                    ScalarValue::Null(DataType::Decimal(18, 2))
                } else {
                    let bucket = ((chunk * 17 + i * 3) % 11) as i128 * 10;
                    ScalarValue::Decimal128(bucket, 18, 2)
                };
                ps.push(p);
                os.push(o);
                vals.push(ScalarValue::Int32(payload));
                payload += 1;
            }
            batches.push(
                RowVector::new(
                    schema.clone(),
                    vec![
                        Arc::new(Vector::from_scalars(&DataType::Utf8, &ps).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Decimal(18, 2), &os).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int32, &vals).unwrap()),
                    ],
                )
                .unwrap(),
            );
        }
        let single_batch = vec![concat_batches(schema.clone(), &batches, 1).unwrap()];
        let cfg = ExecutionConfig::default().with_num_drivers(4);

        for (func, asc, nulls_first, with_part) in [
            (WindowFunc::DenseRank, false, false, true),
            (WindowFunc::Rank, false, false, true),
            (WindowFunc::Rank, false, true, true),
            (WindowFunc::Rank, true, true, true),
            (WindowFunc::Rank, true, false, false),
            (WindowFunc::RowNumber, false, false, true),
            (WindowFunc::RowNumber, true, false, false),
        ] {
            let win = WindowExpr {
                func,
                args: vec![],
                partition_by: if with_part {
                    vec![col("p"), goose_ir::lit(1i64)]
                } else {
                    vec![]
                },
                order_by: vec![
                    SortExpr::new(col("o"), asc, nulls_first),
                    SortExpr::new(col("p"), !asc, !nulls_first),
                ],
                frame: None,
                output_name: "rk".into(),
                data_type: DataType::Int64,
                filter: None,
            };
            let exprs = [win];
            let k = 5;

            // Reference: single batch bypasses streaming prefilter.
            let expected =
                execute_batches(&single_batch, &schema, &exprs, Some(k), &out_schema, &cfg)
                    .unwrap();

            // Prefilter directly, verify reduction, then evaluate exact window.
            let prefiltered =
                streaming_bounded_rank_prefilter(&batches, &exprs[0], &exprs, k, func, 4, None)
                    .unwrap()
                    .expect("prefilter should trigger on multi-batch decimal rank/row_number");
            let pre_rows: usize = prefiltered.iter().map(|b| b.num_rows).sum();
            let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
            assert!(
                pre_rows < total_rows,
                "prefilter should discard outranked rows"
            );

            let actual =
                execute_batches(&prefiltered, &schema, &exprs, Some(k), &out_schema, &cfg).unwrap();

            if func != WindowFunc::RowNumber {
                assert_eq!(rows_multiset(&actual), rows_multiset(&expected));
            } else {
                // For ROW_NUMBER with ties, exact payload tie-breaking across drivers can pick any
                // tied peer, so compare (partition, order_key, rank) multisets and total row
                // counts.
                let proj_keys = |bs: &[RowVector]| -> BTreeMap<String, usize> {
                    let mut m = BTreeMap::new();
                    for b in bs {
                        for r in 0..b.num_rows {
                            let k = format!(
                                "{:?}|{:?}|{:?}",
                                b.columns[0].get_scalar(r),
                                b.columns[1].get_scalar(r),
                                b.columns[3].get_scalar(r),
                            );
                            *m.entry(k).or_insert(0) += 1;
                        }
                    }
                    m
                };
                assert_eq!(proj_keys(&actual), proj_keys(&expected));
            }
        }
    }

    #[test]
    fn window_partition_groups_handles_single_int_nulls_and_multi_key_without_global_hashes() {
        let int_col = Vector::from_scalars(
            &DataType::Int32,
            &[
                ScalarValue::Int32(-5),
                ScalarValue::Null(DataType::Int32),
                ScalarValue::Int32(42),
                ScalarValue::Int32(-5),
                ScalarValue::Null(DataType::Int32),
                ScalarValue::Int32(0),
                ScalarValue::Int32(42),
            ],
        )
        .unwrap()
        .to_flat();
        let rows: Vec<u32> = (0..7).collect();
        let (grouped, offsets) = keys::groups(rows.clone(), &[], std::slice::from_ref(&int_col));
        let mut spans: Vec<Vec<u32>> = offsets
            .windows(2)
            .map(|w| {
                let mut s = grouped[w[0]..w[1]].to_vec();
                s.sort_unstable();
                s
            })
            .collect();
        spans.sort();
        assert_eq!(spans, vec![vec![0, 3], vec![1, 4], vec![2, 6], vec![5]]);

        // Multi-key fallback (Int32 + Utf8) with NULLs and duplicates.
        let str_col = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("a".into()),
                ScalarValue::Utf8("b".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("a".into()),
                ScalarValue::Utf8("b".into()),
                ScalarValue::Utf8("c".into()),
                ScalarValue::Null(DataType::Utf8),
            ],
        )
        .unwrap()
        .to_flat();
        let (mg, moff) = keys::groups(rows, &[], &[int_col, str_col]);
        let mut mspans: Vec<Vec<u32>> = moff
            .windows(2)
            .map(|w| {
                let mut s = mg[w[0]..w[1]].to_vec();
                s.sort_unstable();
                s
            })
            .collect();
        mspans.sort();
        assert_eq!(mspans, vec![vec![0, 3], vec![1, 4], vec![2, 6], vec![5]]);

        // Single Int64 extreme values (i64::MIN, i64::MAX, -1, 0) + NULLs + tied ORDER BY
        // across ROWS frame, RANGE frame, and RANK() peer grouping via full WindowExec.
        use goose_ir::WindowFrame;
        let win_schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Int64, true),
            Field::new("o", DataType::Int64, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let p_vals = vec![
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(-1),
            ScalarValue::Int64(0),
        ];
        // Include duplicate order keys (10, 10) and NULL order keys to test peer grouping.
        let o_vals = vec![
            ScalarValue::Int64(10),
            ScalarValue::Int64(10),
            ScalarValue::Int64(20),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(5),
            ScalarValue::Int64(1),
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
            ScalarValue::Int64(7),
            ScalarValue::Int64(7),
        ];
        let v_vals = vec![
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
            ScalarValue::Int64(4),
            ScalarValue::Int64(10),
            ScalarValue::Int64(20),
            ScalarValue::Int64(100),
            ScalarValue::Int64(200),
            ScalarValue::Int64(400),
            ScalarValue::Int64(9),
            ScalarValue::Int64(8),
        ];
        let batch = RowVector::new(
            Arc::clone(&win_schema),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &p_vals).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &o_vals).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &v_vals).unwrap()),
            ],
        )
        .unwrap();
        let make_win = |func: WindowFunc,
                        args: Vec<Expr>,
                        frame: Option<WindowFrame>,
                        out_name: &str| WindowExpr {
            func,
            args,
            partition_by: vec![col("p")],
            order_by: vec![SortExpr::new(col("o"), true, true)],
            frame,
            output_name: out_name.to_string(),
            data_type: DataType::Int64,
            filter: None,
        };
        let exprs = vec![
            make_win(WindowFunc::Rank, vec![], None, "rk"),
            make_win(WindowFunc::DenseRank, vec![], None, "drk"),
            make_win(
                WindowFunc::Sum,
                vec![col("v")],
                Some(WindowFrame {
                    units: WindowFrameUnits::Range,
                    start: Bound::UnboundedPreceding,
                    end: Bound::CurrentRow,
                }),
                "range_sum",
            ),
            make_win(
                WindowFunc::Sum,
                vec![col("v")],
                Some(WindowFrame {
                    units: WindowFrameUnits::Rows,
                    start: Bound::UnboundedPreceding,
                    end: Bound::CurrentRow,
                }),
                "rows_sum",
            ),
        ];
        let out_schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &win_schema).unwrap());
        let cfg = ExecutionConfig::default().with_num_drivers(4);
        let out = execute_batches(&[batch], &win_schema, &exprs, None, &out_schema, &cfg).unwrap();
        type WinRow = (Option<i64>, Option<i64>, i64, i64, i64, i64, i64);
        let mut got: Vec<WinRow> = Vec::new();
        for b in &out {
            let b = b.compact();
            for r in 0..b.num_rows {
                let opt_i64 = |col_idx: usize| match b.columns[col_idx].get_scalar(r) {
                    ScalarValue::Int64(x) => Some(x),
                    ScalarValue::Null(_) => None,
                    other => panic!("unexpected scalar {other:?}"),
                };
                got.push((
                    opt_i64(0),
                    opt_i64(1),
                    opt_i64(2).unwrap(),
                    opt_i64(3).unwrap(),
                    opt_i64(4).unwrap(),
                    opt_i64(5).unwrap(),
                    opt_i64(6).unwrap(),
                ));
            }
        }
        got.sort();
        // Verify exact partition isolation (i64::MIN, i64::MAX, NULL, -1, 0), tied RANK/DENSE_RANK
        // (1, 1, 3 / 1, 1, 2), RANGE sum including all tied peers (1+2=3, 100+200=300), and ROWS
        // running sum respecting peer tie order.
        let mut expected = vec![
            // NULL partition: o=1 (v=100,200 tied peers -> rk=1, drk=1, range=300), o=2 (v=400 ->
            // rk=3, drk=2, range=700)
            (None, Some(1), 100, 1, 1, 300, 100),
            (None, Some(1), 200, 1, 1, 300, 300),
            (None, Some(2), 400, 3, 2, 700, 700),
            // i64::MIN partition: o=10 (v=1,2 tied -> rk=1, drk=1, range=3), o=20 (v=4 -> rk=3,
            // drk=2, range=7)
            (Some(i64::MIN), Some(10), 1, 1, 1, 3, 1),
            (Some(i64::MIN), Some(10), 2, 1, 1, 3, 3),
            (Some(i64::MIN), Some(20), 4, 3, 2, 7, 7),
            // -1 and 0 partitions isolated
            (Some(-1), Some(7), 9, 1, 1, 9, 9),
            (Some(0), Some(7), 8, 1, 1, 8, 8),
            // i64::MAX partition: NULLS FIRST -> o=NULL (v=10), o=5 (v=20)
            (Some(i64::MAX), None, 10, 1, 1, 10, 10),
            (Some(i64::MAX), Some(5), 20, 2, 2, 30, 30),
        ];
        expected.sort();
        // Note: ROWS running sum within equal-order peers may visit (100,200) or (200,100)
        // depending on sort tie order, so check exact (p, o, rk, drk, range_sum) and verify
        // ROWS sum per partition matches prefix sums of visited peer values.
        let proj = |rows: &[WinRow]| {
            let mut v: Vec<_> = rows
                .iter()
                .map(|&(p, o, val, rk, drk, rsum, _)| (p, o, val, rk, drk, rsum))
                .collect();
            v.sort();
            v
        };
        assert_eq!(proj(&got), proj(&expected));
        // For distinct-order rows, ROWS sum must equal exact RANGE sum.
        for &(p, o, _, _, _, rsum, rows_sum) in &got {
            if matches!(o, None | Some(2 | 5 | 7 | 20)) {
                assert_eq!(rows_sum, rsum, "mismatch for p={p:?} o={o:?}");
            }
        }
    }
}
