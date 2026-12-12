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

//! A strict prefix chain can merge the preceding level's distinct groups.
//! Carry partial states across every level and finalize a separate output row per group.
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::hash::TableSet;

use super::*;
use crate::config::ExecutionConfig;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::spill_buffer::try_precharge_batch;

pub(crate) fn prefix_chain(sets: &[Vec<Expr>], n: usize) -> bool {
    let Some(first) = sets.first() else {
        return false;
    };
    if sets.len() < 2 || first.len() <= n || sets.iter().any(|s| s.len() != first.len()) {
        return false;
    }
    let positions: Vec<_> = (0..n)
        .filter(|&i| matches!(first[i], Expr::Column { .. }))
        .collect();
    if positions.is_empty() {
        return false;
    }
    // Different levels must remain distinguishable even when real keys are NULL.
    let tagged = (0..n).any(|i| {
        let mut seen = TableSet::default();
        sets.iter()
            .all(|s| matches!(&s[i],Expr::Literal(v) if !v.is_null() && seen.insert(v)))
    });
    let mut prev = positions.len() + 1;
    tagged
        && sets.iter().all(|s| {
            if s[n..] != first[n..] || !s[n..].iter().all(|e| matches!(e, Expr::Column { .. })) {
                return false;
            }
            let width = positions.iter().take_while(|&&i| s[i] == first[i]).count();
            let ok = width < prev
                && positions[width..]
                    .iter()
                    .all(|&i| matches!(&s[i],Expr::Literal(v) if v.is_null()))
                && (0..n).all(|i| positions.contains(&i) || matches!(s[i], Expr::Literal(_)));
            prev = width;
            ok
        })
}
/// Prepare the swaps once for all batches at the finest level. The suffix of
/// `order` contains exactly the input columns not yet used by the projection.
fn permutation_swaps(indices: &[usize], width: usize) -> Option<Vec<(usize, usize)>> {
    if indices.len() != width {
        return None;
    }
    let mut order: Vec<_> = (0..width).collect();
    let mut swaps = Vec::new();
    for (target, source) in indices.iter().enumerate() {
        let from = target + order[target..].iter().position(|i| i == source)?;
        if from != target {
            order.swap(target, from);
            swaps.push((target, from));
        }
    }
    Some(swaps)
}

fn rollup_memory_limit(pool: Option<&Arc<MemoryPool>>, config: &ExecutionConfig) -> Option<usize> {
    pool.filter(|p| p.is_bounded())
        .map(|p| p.limit_bytes())
        .or(config.memory_limit_bytes)
}

/// Cancellation flags observed between batches, levels and emitted windows.
#[derive(Clone, Copy, Default)]
pub(crate) struct RollupCancel<'a> {
    pub(crate) cancelled: Option<&'a AtomicBool>,
    pub(crate) parent_cancelled: Option<&'a AtomicBool>,
}

impl RollupCancel<'_> {
    fn check(&self) -> exn::Result<(), ExecError> {
        spill::check_cancelled(self.cancelled, self.parent_cancelled)
    }
}

/// Flushes the driver's groups to the radix spill files and starts an empty table.
fn spill_rollup_state(
    agg: &HashAggExec,
    state: &mut DriverAggState,
    charge: &mut MemoryReservation,
    spill: &spill::AggSpillCoordinator,
) -> exn::Result<(), ExecError> {
    let full = std::mem::replace(state, agg.new_driver_state());
    spill.spill_driver_state(full, charge, None)?;
    charge.clear();
    Ok(())
}

/// A denied batch leaves the accumulators intact, so it is replayed after the
/// driver spills its groups, or split when an empty table still cannot admit it.
fn ingest_or_spill(
    agg: &HashAggExec,
    state: &mut DriverAggState,
    batch: &RowVector,
    charge: &mut MemoryReservation,
    spill: Option<&spill::AggSpillCoordinator>,
    record_input: bool,
) -> exn::Result<(), ExecError> {
    if let Ingest::Denied(error) =
        agg.try_ingest_batch(state, batch, true, record_input, true, Some(&mut *charge))?
    {
        let Some(spill) = spill else {
            return Err(error);
        };
        if state.has_groups() {
            spill_rollup_state(agg, state, charge, spill)?;
            return ingest_or_spill(agg, state, batch, charge, Some(spill), false);
        }
        if batch.num_rows <= 1 {
            return Err(error);
        }
        let mid = batch.num_rows / 2;
        ingest_or_spill(agg, state, &batch.slice(0, mid), charge, Some(spill), false)?;
        let rest = batch.slice(mid, batch.num_rows - mid);
        return ingest_or_spill(agg, state, &rest, charge, Some(spill), false);
    }
    match state.charge_to(charge) {
        Err(error)
            if error.code == ErrorCode::MemoryLimitExceeded
                && spill.is_some()
                && state.has_groups() =>
        {
            spill_rollup_state(agg, state, charge, spill.expect("checked above"))
        }
        result => result,
    }
}

/// Each driver claims batches from the shared input, so at most one input batch per
/// driver is resident next to its table and every claimed batch is released after use.
#[expect(
    clippy::too_many_arguments,
    reason = "A rollup driver shares its level layout, spill files, budget and cancellation"
)]
fn ingest_rollup_driver(
    agg: &HashAggExec,
    partial_schema: &Arc<Schema>,
    indices: &[usize],
    input: &BatchStream,
    spill: Option<&spill::AggSpillCoordinator>,
    pool: Option<&Arc<MemoryPool>>,
    cancel: RollupCancel<'_>,
    rows: &AtomicUsize,
) -> exn::Result<(DriverAggState, MemoryReservation), ExecError> {
    let mut state = agg.new_driver_state();
    let mut charge = MemoryReservation::new(pool.cloned(), "CascadingRollupState");
    let check = || cancel.check();
    while let Some((b, input_charge)) =
        input.next_charged_batch_checking(pool.cloned(), "CascadingRollupInput", &check)?
    {
        rows.fetch_add(b.active_rows(), Ordering::Relaxed);
        let mut projected = RowVector::new_with_rows(
            Arc::clone(partial_schema),
            indices.iter().map(|&i| b.column(i).clone()).collect(),
            b.num_rows,
        )
        .map_err(ExecError::from_vector)?;
        projected.selection = b.selection.clone();
        drop(b);
        ingest_or_spill(agg, &mut state, &projected, &mut charge, spill, true)?;
        drop(input_charge);
    }
    state.finish_ingest(&mut charge)?;
    Ok((state, charge))
}

/// Input already grouped on the finest keys is that level's partial state. Project it
/// into a spillable buffer instead of rebuilding a hash table.
fn project_grouped_level(
    input: BatchStream,
    partial_schema: &Arc<Schema>,
    indices: &[usize],
    width: usize,
    mut out: SpillableBatchBuffer,
    cancel: RollupCancel<'_>,
) -> exn::Result<(BatchStream, usize), ExecError> {
    let swaps = permutation_swaps(indices, width);
    let check = || cancel.check();
    let mut rows = 0usize;
    while let Some((b, mut charge)) =
        input.next_charged_batch_checking(out.pool(), "CascadingRollupInput", &check)?
    {
        if b.active_rows() == 0 {
            continue;
        }
        rows += b.active_rows();
        let b = if b.selection.is_some() {
            b.compact()
        } else {
            b
        };
        let columns = match &swaps {
            Some(swaps) => {
                let mut columns = b.columns;
                for &(left, right) in swaps {
                    columns.swap(left, right);
                }
                columns
            }
            None => indices.iter().map(|&i| b.column(i).clone()).collect(),
        };
        let projected = RowVector::new_with_rows(partial_schema.clone(), columns, b.num_rows)
            .map_err(ExecError::from_vector)?;
        out.push_with_charge(projected, Some(&mut charge))?;
    }
    Ok((out.finish()?, rows))
}

/// Merges one level's input states into combined partial states for the next level and
/// this level's output. Under a bounded pool with a spill runtime, drivers flush their
/// tables to radix partitions whenever a batch would exceed the budget.
#[expect(
    clippy::too_many_arguments,
    reason = "A rollup level combines its layout with the driver budget, spill and cancellation"
)]
fn aggregate_level(
    mut agg: HashAggExec,
    input: BatchStream,
    partial_schema: &Arc<Schema>,
    indices: &[usize],
    count: usize,
    config: &ExecutionConfig,
    pool: Option<&Arc<MemoryPool>>,
    spill_runtime: Option<&Arc<dyn goose_vector::SpillRuntime>>,
    cancel: RollupCancel<'_>,
) -> exn::Result<(BatchStream, usize), ExecError> {
    agg.enable_shared_partitions(
        partial_schema,
        config.num_drivers,
        rollup_memory_limit(pool, config),
        spill_runtime.is_some(),
    );
    if input.num_rows() > 0 {
        agg.size_rollup_partitions(input.num_rows(), count);
    }
    let batch_size = config.batch_size.max(1);
    // Ingestion uses Final to merge state columns. Both the next level and this
    // level's output consume the combined states without evaluating raw arguments.
    let mut combine = agg.clone();
    combine.mode = HashAggMode::Partial;
    combine.output_schema = partial_schema.clone();
    let combine = Arc::new(combine);
    let spill = spill_runtime
        .filter(|_| agg.memory_limit().is_some() && agg.can_spill())
        .map(|runtime| {
            spill::AggSpillCoordinator::new(
                Arc::clone(&combine),
                runtime.clone(),
                batch_size,
                pool.map(Arc::as_ref),
                count,
            )
        });
    let rows = AtomicUsize::new(0);
    let states = run_partition_merge_tasks((0..count).collect(), count, |_| {
        Ok(vec![ingest_rollup_driver(
            &agg,
            partial_schema,
            indices,
            &input,
            spill.as_ref(),
            pool,
            cancel,
            &rows,
        )?])
    })?;
    drop(input);
    cancel.check()?;
    let partials = if let Some(coord) = &spill {
        coord.finalize(
            states,
            None,
            pool.cloned(),
            cancel.cancelled,
            cancel.parent_cancelled,
        )?
    } else {
        let (states, charges): (Vec<_>, Vec<_>) = states.into_iter().unzip();
        let batches = combine.finalize_parallel(states, count, batch_size)?;
        drop(charges);
        let mut out = SpillableBatchBuffer::new(
            pool.cloned(),
            spill_runtime.cloned(),
            combine.metrics.clone(),
            "CascadingRollupPartial",
        );
        for batch in batches {
            cancel.check()?;
            out.push(batch)?;
        }
        out.finish()?
    };
    Ok((partials, rows.into_inner()))
}

#[expect(
    clippy::too_many_arguments,
    reason = "The executor consumes the grouping operator inputs and driver configuration"
)]
pub(crate) fn execute(
    mut current: BatchStream,
    mut input: Schema,
    sets: &[Vec<Expr>],
    groups: &[Expr],
    args: &[Expr],
    schema: &Schema,
    defaults: &[Vec<ScalarValue>],
    partial_result_types: Option<&[DataType]>,
    prune: Option<&RollupPruneSpec>,
    decode_slots: &[Option<Arc<Vector>>],
    level0_grouped: bool,
    config: &ExecutionConfig,
    shard: Option<(usize, usize)>,
    pool: Option<&Arc<MemoryPool>>,
    spill_runtime: Option<&Arc<dyn goose_vector::SpillRuntime>>,
    cancel: RollupCancel<'_>,
    output: &mut SpillableBatchBuffer,
) -> exn::Result<(), ExecError> {
    let n = groups.len();
    if !prefix_chain(sets, n)
        || partial_result_types.map_or(schema.len() != n + args.len(), |ts| {
            ts.len() != args.len() || schema.len() != sets[0].len()
        })
    {
        return Err(exn::Exn::new(ExecError::invalid_sql(
            "Invalid prefix rollup layout",
        )));
    }
    if let Some(spec) = prune
        && (partial_result_types.is_none()
            || spec.final_schema.len() != n + args.len()
            || spec.complete_levels == 0
            || spec.complete_levels >= sets.len()
            || spec.partition_limit == 0)
    {
        return Err(exn::Exn::new(ExecError::invalid_sql(
            "Invalid pruned prefix rollup specification",
        )));
    }
    let state_fields = sets[0][n..]
        .iter()
        .map(|e| e.to_field(&input))
        .collect::<Result<Vec<_>, _>>()
        .map_err(ExecError::from)?;
    let metrics = OperatorMetrics::new_arc();
    let out_schema = Arc::new(schema.clone());
    // Persistent per-driver RankPrefix state across complete levels keeps partition
    // cutoffs warm and avoids materializing lower-level rows into `output`.
    let prune_state = if let Some(spec) = prune {
        let rank_prefix = crate::operators::window::RankPrefix::new(
            &spec.window_exprs,
            Some(spec.partition_limit),
        )
        .ok_or_else(|| ExecError::invalid_sql("Invalid pruned rollup window expression"))?;
        let mut eval_fields = Vec::with_capacity(n + args.len() + state_fields.len());
        eval_fields.extend(spec.final_schema.fields.iter().cloned());
        for (i, f) in out_schema.fields[n..].iter().enumerate() {
            eval_fields.push(Field::new(
                format!("__prune_state_{i}"),
                f.data_type.clone(),
                f.nullable,
            ));
        }
        let eval_schema = Arc::new(Schema::new(eval_fields));
        let win_out_schema = goose_ir::WindowExpr::stage_schema(
            &spec.window_exprs,
            Some(spec.partition_limit),
            &eval_schema,
        )
        .map_err(ExecError::from)?;
        let num_drivers = config.num_drivers.max(1);
        let drivers: Vec<_> = (0..num_drivers)
            .map(|_| parking_lot::Mutex::new(rank_prefix.driver()))
            .collect();
        Some((
            spec,
            eval_schema,
            win_out_schema,
            drivers,
            Vec::<RowVector>::new(),
            0usize,
            0usize,
            MemoryReservation::new(pool.cloned(), "RollupPruneCandidates"),
        ))
    } else {
        None
    };
    let mut prune_state = prune_state;
    for (level_idx, set) in sets.iter().enumerate() {
        cancel.check()?;
        let keys: Vec<_> = set[..n]
            .iter()
            .filter(|e| matches!(e, Expr::Column { .. }))
            .cloned()
            .collect();
        let key_fields = keys
            .iter()
            .map(|e| e.to_field(&input))
            .collect::<Result<Vec<Field>, _>>()
            .map_err(ExecError::from)?;
        let key_count = keys.len();
        let mut partial_fields = key_fields.clone();
        partial_fields.extend(state_fields.clone());
        let partial_schema = Arc::new(Schema::new(partial_fields));
        let mut output_fields = key_fields;
        if let Some(types) = partial_result_types {
            output_fields.extend(
                types
                    .iter()
                    .zip(args)
                    .map(|(t, a)| Field::new(a.output_name(), t.clone(), true)),
            );
        } else {
            output_fields.extend_from_slice(&schema.fields[n..]);
        }
        let agg = HashAggExec::new(
            keys.clone(),
            args,
            &partial_schema,
            HashAggMode::Final,
            Arc::new(Schema::new(output_fields)),
            config.aggregate_partitions(),
            metrics.clone(),
        )?
        .with_memory_pool(pool);
        let specs = agg.agg_specs.clone();
        let indices = keys
            .iter()
            .chain(&set[n..])
            .map(|e| {
                let Expr::Column {
                    id,
                    name,
                    qualifier,
                    ..
                } = e
                else {
                    return Err(ExecError::invalid_sql("Invalid rollup state expression"));
                };
                input
                    .resolve_column(*id, qualifier.as_deref(), name)
                    .ok_or_else(|| ExecError::internal(format!("Missing rollup input {name}")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let count = config.num_drivers.max(1).min(current.num_batches().max(1));
        let (partials, rows) = if level_idx == 0 && level0_grouped {
            let out = SpillableBatchBuffer::new(
                pool.cloned(),
                spill_runtime.cloned(),
                metrics.clone(),
                "CascadingRollupPartial",
            );
            project_grouped_level(current, &partial_schema, &indices, input.len(), out, cancel)?
        } else {
            aggregate_level(
                agg,
                current,
                &partial_schema,
                &indices,
                count,
                config,
                pool,
                spill_runtime,
                cancel,
            )?
        };
        if rows == 0 {
            if partial_result_types.is_some() || shard.is_some_and(|(id, _)| id != 0) {
                return Ok(());
            }
            for default in defaults {
                let mut cols = default
                    .iter()
                    .cloned()
                    .map(|v| Arc::new(Vector::new_constant(v, 1)))
                    .collect::<Vec<_>>();
                for spec in specs.iter() {
                    cols.push(Arc::new(Vector::new_constant(
                        AggSlot::new(spec).finalize(&spec.output_type)?,
                        1,
                    )));
                }
                output.push(
                    RowVector::new_with_rows(Arc::new(schema.clone()), cols, 1)
                        .map_err(ExecError::from_vector)?,
                )?;
            }
            return Ok(());
        }
        let widths = specs
            .iter()
            .map(|s| s.partial_fields(0).len())
            .collect::<Vec<_>>();
        if let Some((
            spec,
            eval_schema,
            win_out_schema,
            drivers,
            candidates,
            candidate_rows,
            candidate_bytes,
            candidate_charge,
        )) = prune_state
            .as_mut()
            .filter(|(s, ..)| level_idx < s.complete_levels)
        {
            let emit_eval = |b: &RowVector| -> exn::Result<RowVector, ExecError> {
                let mut next = 0;
                let mut cols = Vec::with_capacity(eval_schema.len());
                for (slot, e) in set[..n].iter().enumerate() {
                    cols.push(match e {
                        Expr::Column { .. } => {
                            next += 1;
                            let col = b.column(next - 1);
                            if let Some(labels) = decode_slots.get(slot).and_then(Option::as_ref) {
                                super::decode_dict_column(col, labels)?
                            } else {
                                col.clone()
                            }
                        }
                        Expr::Literal(v) => Arc::new(Vector::new_constant(v.clone(), b.num_rows)),
                        _ => unreachable!(),
                    });
                }
                let mut offset = key_count;
                for (agg_spec, &width) in specs.iter().zip(&widths) {
                    cols.push(
                        agg_spec.finalize_partial_column(&b.columns[offset..offset + width])?,
                    );
                    offset += width;
                }
                cols.extend_from_slice(&b.columns[key_count..]);
                RowVector::new_with_rows(Arc::clone(eval_schema), cols, b.num_rows)
                    .map_err(ExecError::from_vector)
            };
            if let Some(batches) = partials.memory_batches() {
                if !batches.is_empty() {
                    let tasks = count.min(batches.len()).max(1);
                    let chunk_size = batches.len().div_ceil(tasks);
                    let chunks: Vec<&[RowVector]> = batches.chunks(chunk_size).collect();
                    let kept_lists = run_partition_merge_tasks(
                        chunks.into_iter().enumerate().collect(),
                        tasks,
                        |(tid, chunk)| {
                            let mut prefix = drivers[tid % drivers.len()].lock();
                            let mut kept = Vec::new();
                            for batch in chunk {
                                cancel.check()?;
                                let reduced = prefix.reduce(emit_eval(batch)?, pool)?;
                                if reduced.active_rows() > 0 {
                                    kept.push(if reduced.selection.is_some() {
                                        reduced.compact()
                                    } else {
                                        reduced
                                    });
                                }
                            }
                            Ok(kept)
                        },
                    )?;
                    for batch in kept_lists {
                        *candidate_rows += batch.active_rows();
                        *candidate_bytes += batch.approx_memory_bytes();
                        candidate_charge.try_resize(*candidate_bytes)?;
                        candidates.push(batch);
                    }
                }
                drop(batches);
            } else {
                let mut prefix = drivers[0].lock();
                partials.visit_batches(pool, |b| {
                    cancel.check()?;
                    let reduced = prefix.reduce(emit_eval(&b)?, pool)?;
                    if reduced.active_rows() > 0 {
                        let compact = if reduced.selection.is_some() {
                            reduced.compact()
                        } else {
                            reduced
                        };
                        *candidate_rows += compact.active_rows();
                        *candidate_bytes += compact.approx_memory_bytes();
                        candidate_charge.try_resize(*candidate_bytes)?;
                        candidates.push(compact);
                    }
                    Ok(())
                })?;
            }
            const CANDIDATE_COMPACT_ROWS: usize = 131_072;
            const CANDIDATE_COMPACT_BYTES: usize = 16 << 20;
            let is_last_complete = level_idx + 1 == spec.complete_levels;
            let need_compact = !candidates.is_empty()
                && (is_last_complete
                    || *candidate_rows >= CANDIDATE_COMPACT_ROWS
                    || *candidate_bytes >= CANDIDATE_COMPACT_BYTES);
            if need_compact {
                let compacted = crate::operators::window::execute_batches_with_cancel(
                    candidates,
                    eval_schema,
                    &spec.window_exprs,
                    Some(spec.partition_limit),
                    win_out_schema,
                    config,
                    pool.cloned(),
                    &|| cancel.check(),
                )?;
                candidates.clear();
                *candidate_rows = 0;
                *candidate_bytes = 0;
                candidate_charge.try_resize(0)?;
                let state_start = n + args.len();
                let state_end = eval_schema.len();
                if is_last_complete {
                    for b in compacted {
                        if b.active_rows() == 0 {
                            continue;
                        }
                        let b = if b.selection.is_some() {
                            b.compact()
                        } else {
                            b
                        };
                        let mut cols = Vec::with_capacity(out_schema.len());
                        cols.extend_from_slice(&b.columns[..n]);
                        cols.extend_from_slice(&b.columns[state_start..state_end]);
                        let row_batch =
                            RowVector::new_with_rows(Arc::clone(&out_schema), cols, b.num_rows)
                                .map_err(ExecError::from_vector)?;
                        output.push(row_batch)?;
                    }
                } else {
                    for b in compacted {
                        if b.active_rows() == 0 {
                            continue;
                        }
                        let b = if b.selection.is_some() {
                            b.compact()
                        } else {
                            b
                        };
                        let cols = b.columns[..state_end].to_vec();
                        let row_batch =
                            RowVector::new_with_rows(Arc::clone(eval_schema), cols, b.num_rows)
                                .map_err(ExecError::from_vector)?;
                        *candidate_rows += row_batch.active_rows();
                        *candidate_bytes += row_batch.approx_memory_bytes();
                        candidate_charge.try_resize(*candidate_bytes)?;
                        candidates.push(row_batch);
                    }
                }
            }
            if is_last_complete {
                prune_state = None;
            }
            current = partials;
            input = (*partial_schema).clone();
            continue;
        }
        let emit = |b: &RowVector| -> exn::Result<RowVector, ExecError> {
            let mut next = 0;
            let mut cols = Vec::with_capacity(out_schema.len());
            for (slot, e) in set[..n].iter().enumerate() {
                cols.push(match e {
                    Expr::Column { .. } => {
                        next += 1;
                        let col = b.column(next - 1);
                        if let Some(labels) = decode_slots.get(slot).and_then(Option::as_ref) {
                            super::decode_dict_column(col, labels)?
                        } else {
                            col.clone()
                        }
                    }
                    Expr::Literal(v) => Arc::new(Vector::new_constant(v.clone(), b.num_rows)),
                    _ => unreachable!(),
                });
            }
            if partial_result_types.is_some() {
                cols.extend_from_slice(&b.columns[key_count..]);
                return RowVector::new_with_rows(Arc::clone(&out_schema), cols, b.num_rows)
                    .map_err(ExecError::from_vector);
            }
            let mut offset = key_count;
            for (spec, &width) in specs.iter().zip(&widths) {
                cols.push(spec.finalize_partial_column(&b.columns[offset..offset + width])?);
                offset += width;
            }
            RowVector::new_with_rows(Arc::clone(&out_schema), cols, b.num_rows)
                .map_err(ExecError::from_vector)
        };
        // The partial states stay in their buffer for the next level, so emission replays
        // resident batches in parallel and spilled batches one frame at a time.
        let Some(batches) = partials.memory_batches() else {
            partials.visit_batches(pool, |b| {
                cancel.check()?;
                output.push(emit(&b)?)
            })?;
            current = partials;
            input = (*partial_schema).clone();
            continue;
        };
        let out_pool = output.pool();
        let out_label = output.label();
        let out_allow_spill = output.has_spill_runtime();
        let mut offset = 0usize;
        while offset < batches.len() {
            cancel.check()?;
            let precharge = !output.is_spilling();
            let emit_window = if precharge && count > 1 {
                count.saturating_mul(16).max(64)
            } else {
                count
            };
            let end = (offset + emit_window).min(batches.len());
            let window = &batches[offset..end];
            let headroom = output.soft_limit_headroom();
            let wave_budget = (precharge && headroom < usize::MAX)
                .then(|| std::sync::atomic::AtomicUsize::new(headroom));
            let emitted = run_partition_merge_tasks(window.iter().collect(), count, |batch| {
                cancel.check()?;
                let row_batch = emit(batch)?;
                let precharged = if precharge && row_batch.active_rows() > 0 {
                    try_precharge_batch(
                        &row_batch,
                        out_pool.clone(),
                        out_label,
                        out_allow_spill,
                        wave_budget.as_ref(),
                    )?
                } else {
                    None
                };
                Ok(vec![(row_batch, precharged)])
            })?;
            for (row_batch, precharged) in emitted {
                output.push_precharged(row_batch, precharged)?;
            }
            offset = end;
        }
        drop(batches);
        current = partials;
        input = (*partial_schema).clone();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::lit;

    use super::*;
    #[test]
    fn cascade_requires_distinct_tags_and_nested_prefixes() {
        let null = lit(ScalarValue::Null(DataType::Int64));
        let mut sets = vec![
            vec![col("a"), col("b"), lit(0i64), col("v")],
            vec![col("a"), null.clone(), lit(1i64), col("v")],
            vec![null.clone(), null.clone(), lit(3i64), col("v")],
        ];
        assert!(prefix_chain(&sets, 3));
        sets[2][2] = lit(1i64);
        assert!(!prefix_chain(&sets, 3));
        sets[2][2] = lit(3i64);
        sets[2][1] = col("b");
        assert!(!prefix_chain(&sets, 3));
    }

    #[test]
    fn finalizes_unique_centered_moments_and_rejects_invalid_states() {
        use super::super::moments::Moments;

        let expr = Expr::Aggregate {
            func: AggFunc::StddevSampCentered,
            args: vec![col("v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Float64,
        };
        // Decimal inputs use the Binary Moments wire path.
        let dec_schema = Schema::new(vec![Field::new("v", DataType::Decimal(20, 0), true)]);
        let dec_spec = AggSpec::from_expr(&expr, &dec_schema).unwrap();
        let mut moments = Moments::default();
        let mut states = vec![ScalarValue::Binary(moments.encode())];
        for v in [(1_i128 << 54) + 1, (1_i128 << 54) + 3] {
            let v = ScalarValue::Decimal128(v, 20, 0);
            assert!(moments.add_values(&v, &v));
            states.push(ScalarValue::Binary(moments.encode()));
        }
        let finish_bin = |states: &[ScalarValue]| {
            dec_spec.finalize_partial_column(&[Arc::new(
                Vector::from_scalars(&DataType::Binary, states).unwrap(),
            )])
        };
        let result = finish_bin(&states).unwrap();
        assert_eq!(result.get_scalar(0), ScalarValue::Null(DataType::Float64));
        assert_eq!(result.get_scalar(1), ScalarValue::Null(DataType::Float64));
        assert_eq!(result.get_scalar(2), ScalarValue::Float64(2.0_f64.sqrt()));
        assert!(finish_bin(&[ScalarValue::Null(DataType::Binary)]).is_err());
        assert!(finish_bin(&[ScalarValue::Binary(vec![0; 47])]).is_err());

        // Int64 inputs use the 4-column flat partial state path.
        let int_schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let int_spec = AggSpec::from_expr(&expr, &int_schema).unwrap();
        let i64_col =
            |vals: &[ScalarValue]| Arc::new(Vector::from_scalars(&DataType::Int64, vals).unwrap());
        let f64_col = |vals: &[ScalarValue]| {
            Arc::new(Vector::from_scalars(&DataType::Float64, vals).unwrap())
        };
        let flat_res = int_spec
            .finalize_partial_column(&[
                i64_col(&[
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                ]),
                i64_col(&[
                    ScalarValue::Int64(0),
                    ScalarValue::Int64((1_i64 << 54) + 1),
                    ScalarValue::Int64((1_i64 << 54) + 1),
                ]),
                f64_col(&[
                    ScalarValue::Float64(0.0),
                    ScalarValue::Float64(0.0),
                    ScalarValue::Float64(1.0),
                ]),
                f64_col(&[
                    ScalarValue::Float64(0.0),
                    ScalarValue::Float64(0.0),
                    ScalarValue::Float64(2.0),
                ]),
            ])
            .unwrap();
        assert_eq!(flat_res.get_scalar(0), ScalarValue::Null(DataType::Float64));
        assert_eq!(flat_res.get_scalar(1), ScalarValue::Null(DataType::Float64));
        assert_eq!(flat_res.get_scalar(2), ScalarValue::Float64(2.0_f64.sqrt()));
        // Negative count or null state must be rejected.
        assert!(
            int_spec
                .finalize_partial_column(&[
                    i64_col(&[ScalarValue::Int64(-1)]),
                    i64_col(&[ScalarValue::Int64(0)]),
                    f64_col(&[ScalarValue::Float64(0.0)]),
                    f64_col(&[ScalarValue::Float64(0.0)]),
                ])
                .is_err()
        );
        assert!(
            int_spec
                .finalize_partial_column(&[
                    i64_col(&[ScalarValue::Null(DataType::Int64)]),
                    i64_col(&[ScalarValue::Int64(0)]),
                    f64_col(&[ScalarValue::Float64(0.0)]),
                    f64_col(&[ScalarValue::Float64(0.0)]),
                ])
                .is_err()
        );
    }

    #[test]
    fn finalizes_signed_sum_from_two_state_columns() {
        let schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let spec = AggSpec::from_expr(&goose_ir::sum(col("v")), &schema).unwrap();
        let vector = |values: &[ScalarValue]| {
            Arc::new(Vector::from_scalars(&DataType::Int64, values).unwrap())
        };
        let null = ScalarValue::Null(DataType::Int64);
        let result = spec
            .finalize_partial_column(&[
                vector(&[ScalarValue::Int64(i64::MIN), null.clone()]),
                vector(&[ScalarValue::Int64(-1), null.clone()]),
            ])
            .unwrap();
        assert_eq!(result.get_scalar(0), ScalarValue::Int64(i64::MIN));
        assert_eq!(result.get_scalar(1), null);

        let overflow = spec
            .finalize_partial_column(&[
                vector(&[ScalarValue::Int64(i64::MIN)]),
                vector(&[ScalarValue::Int64(0)]),
            ])
            .unwrap_err();
        assert_eq!(overflow.code, goose_ir::ErrorCode::Overflow);
    }

    #[test]
    fn finest_level_reuses_only_an_exact_column_permutation() {
        let mut columns = [0, 1, 2, 3];
        let desired = [2, 0, 3, 1];
        for (a, b) in permutation_swaps(&desired, columns.len()).unwrap() {
            columns.swap(a, b);
        }
        assert_eq!(columns, desired);
        assert_eq!(permutation_swaps(&[0, 1, 2], 3), Some(vec![]));
        assert_eq!(permutation_swaps(&[1, 0], 3), None);
        assert_eq!(permutation_swaps(&[0, 2, 2], 3), None);
        assert_eq!(permutation_swaps(&[3, 0, 1], 3), None);
    }

    #[test]
    fn level0_grouped_matches_ungrouped_prefix_rollup() {
        use std::collections::BTreeMap;

        use goose_ir::sum;
        use goose_vector::SelectivityVector;

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Int32, true),
            Field::new("v", DataType::Int64, true),
            Field::new("sum_hi", DataType::Int64, true),
        ]));
        let out_schema = Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Int32, true),
            Field::new("gid", DataType::Int64, false),
            Field::new("sum_v", DataType::Int64, true),
        ]);

        let make_batch = |rows: &[(&str, Option<i32>, i64)], active: Option<&[bool]>| {
            let a = Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &rows
                        .iter()
                        .map(|(s, _, _)| {
                            if s.is_empty() {
                                ScalarValue::Null(DataType::Utf8)
                            } else {
                                ScalarValue::Utf8((*s).into())
                            }
                        })
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            );
            let b = Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &rows
                        .iter()
                        .map(|(_, x, _)| {
                            x.map_or(ScalarValue::Null(DataType::Int32), ScalarValue::Int32)
                        })
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            );
            let v = Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &rows
                        .iter()
                        .map(|(_, _, x)| ScalarValue::Int64(*x))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            );
            let hi = Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &rows
                        .iter()
                        .map(|(_, _, x)| ScalarValue::Int64(*x >> 63))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            );
            let mut rv = RowVector::new(input_schema.clone(), vec![a, b, v, hi]).unwrap();
            if let Some(mask) = active {
                rv.selection = Some(SelectivityVector::from_bitmap(Bitmap::from_bools(mask)));
            }
            rv
        };

        // Distinct finest-level (a, b) keys across two batches (one with a selection vector).
        let batches = vec![
            make_batch(
                &[
                    ("alpha_long_category", Some(1), 10),
                    ("alpha_long_category", Some(2), 20),
                    ("skipped_filtered_row", Some(9), 999),
                    ("", Some(1), 5),
                ],
                Some(&[true, true, false, true]),
            ),
            make_batch(
                &[
                    ("beta_long_category", Some(1), -30),
                    ("beta_long_category", None, 40),
                    ("", None, 7),
                ],
                None,
            ),
        ];

        let sets = vec![
            vec![col("a"), col("b"), lit(0i64), col("v"), col("sum_hi")],
            vec![
                col("a"),
                lit(ScalarValue::Null(DataType::Int32)),
                lit(1i64),
                col("v"),
                col("sum_hi"),
            ],
            vec![
                lit(ScalarValue::Null(DataType::Utf8)),
                lit(ScalarValue::Null(DataType::Int32)),
                lit(3i64),
                col("v"),
                col("sum_hi"),
            ],
        ];
        let groups = vec![col("a"), col("b"), col("gid")];
        let args = vec![sum(col("v"))];
        let cfg = ExecutionConfig::default().with_num_drivers(2);

        let collect = |bs: Vec<RowVector>| -> BTreeMap<String, i64> {
            let mut map = BTreeMap::new();
            for b in bs {
                for r in 0..b.num_rows {
                    let key = format!(
                        "{:?}|{:?}|{:?}",
                        b.column(0).get_scalar(r),
                        b.column(1).get_scalar(r),
                        b.column(2).get_scalar(r)
                    );
                    let ScalarValue::Int64(val) = b.column(3).get_scalar(r) else {
                        panic!("expected Int64 sum");
                    };
                    assert!(map.insert(key, val).is_none());
                }
            }
            map
        };

        let run = |rows: Vec<RowVector>, grouped, pool: Option<&Arc<MemoryPool>>| {
            let mut buffer = SpillableBatchBuffer::new(
                pool.cloned(),
                None,
                OperatorMetrics::new_arc(),
                "RollupOutput",
            );
            execute(
                BatchStream::from_references(rows),
                (*input_schema).clone(),
                &sets,
                &groups,
                &args,
                &out_schema,
                &[],
                None,
                None,
                &[],
                grouped,
                &cfg,
                None,
                pool,
                None,
                RollupCancel::default(),
                &mut buffer,
            )?;
            buffer.finish()?.into_batches()
        };
        let ungrouped = collect(run(batches.clone(), false, None).unwrap());
        let pool = MemoryPool::unbounded();
        let grouped = collect(run(batches.clone(), true, Some(&pool)).unwrap());
        assert!(pool.peak_bytes() > 0);
        assert_eq!(pool.reserved_bytes(), 0);
        // Without a spill runtime, a claimed batch that exceeds the budget is an error.
        let limited = MemoryPool::new(64);
        let err = run(batches, false, Some(&limited)).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded, "{err}");
        assert_eq!(limited.reserved_bytes(), 0);
        assert_eq!(grouped, ungrouped);
        assert_eq!(grouped.len(), 10); // 6 level-0 + 3 level-1 + 1 grand total
    }

    #[test]
    fn cascading_rollup_uses_bounded_pool_limit_and_finishes_ingest() {
        let bounded = MemoryPool::new(4 * 1024 * 1024);
        let unbounded = MemoryPool::unbounded();
        let cfg = ExecutionConfig::default().with_num_drivers(2);
        assert_eq!(
            rollup_memory_limit(Some(&bounded), &cfg),
            Some(4 * 1024 * 1024)
        );
        assert_eq!(rollup_memory_limit(Some(&unbounded), &cfg), None);

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("c", DataType::Int64, false),
        ]));
        let mut agg = HashAggExec::new(
            vec![col("k")],
            &[goose_ir::count(col("c"))],
            &schema,
            HashAggMode::Final,
            Arc::clone(&schema),
            16,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&unbounded));
        agg.enable_shared_partitions(
            &schema,
            2,
            rollup_memory_limit(Some(&unbounded), &cfg),
            false,
        );
        agg.size_rollup_partitions(40_000, 2);

        let mk_batch = |start: i64, len: usize| {
            let ks: Vec<_> = (start..start + len as i64)
                .map(ScalarValue::Int64)
                .collect();
            let cs = vec![ScalarValue::Int64(1); len];
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Int64, &ks).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int64, &cs).unwrap()),
                ],
            )
            .unwrap()
        };
        let batches = [mk_batch(0, 20_000), mk_batch(20_000, 20_000)];
        let input = BatchStream::from_references(batches.to_vec());
        let rows = AtomicUsize::new(0);
        let (state, charge) = ingest_rollup_driver(
            &agg,
            &schema,
            &[0, 1],
            &input,
            None,
            Some(&unbounded),
            RollupCancel::default(),
            &rows,
        )
        .unwrap();
        assert_eq!(rows.into_inner(), 40_000);
        let DriverAggState::Radix(stage) = state else {
            panic!("expected radix driver state after exceeding local threshold");
        };
        let total_reserved = unbounded.reserved_bytes();
        assert!(total_reserved > 0);
        let driver_bytes = charge.bytes();
        drop(charge);
        let piece_reserved = unbounded.reserved_bytes();
        assert!(
            piece_reserved > 0 && driver_bytes < total_reserved,
            "finish_ingest must transfer radix partition reservations off the driver charge (total={total_reserved}, driver={driver_bytes}, pieces={piece_reserved})"
        );
        drop(stage);
        assert_eq!(unbounded.reserved_bytes(), 0);
    }

    #[test]
    fn cascading_rollup_merges_four_col_centered_int_stddev_partials() {
        use std::collections::BTreeMap;

        const BASE: i64 = 1_i64 << 54;
        let agg_expr = Expr::Aggregate {
            func: AggFunc::StddevSampCentered,
            args: vec![col("v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Float64,
        };
        let raw_schema = Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Int32, true),
            Field::new("v", DataType::Int64, true),
        ]);
        let spec = AggSpec::from_expr(&agg_expr, &raw_schema).unwrap();
        let state_fields = spec.partial_fields(0);
        assert_eq!(state_fields.len(), 4);

        let mut input_fields = vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Int32, true),
        ];
        input_fields.extend(state_fields.clone());
        let input_schema = Arc::new(Schema::new(input_fields));
        let out_schema = Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Int32, true),
            Field::new("gid", DataType::Int64, false),
            Field::new("dev", DataType::Float64, true),
        ]);

        // Finest-level partial states (n, origin, mean, m2):
        // - ("x", 1): n=0 (all NULLs) -> NULL at level 0
        // - ("x", 2): n=1, [BASE + 1] -> NULL at level 0
        // - ("x", 3): n=1, [BASE + 3] -> NULL at level 0; merges with ("x", 2) at ("x", NULL) ->
        //   sqrt(2)
        // - ("y", 1): n=2, [BASE + 5, BASE + 7] -> origin=BASE+5, mean=1.0, m2=2.0 -> sqrt(2)
        // Grand total (NULL, NULL): [BASE+1, BASE+3, BASE+5, BASE+7] -> sample stddev = sqrt(20 /
        // 3)
        let rows: Vec<(&str, i32, i64, i64, f64, f64)> = vec![
            ("x", 1, 0, 0, 0.0, 0.0),
            ("x", 2, 1, BASE + 1, 0.0, 0.0),
            ("x", 3, 1, BASE + 3, 0.0, 0.0),
            ("y", 1, 2, BASE + 5, 1.0, 2.0),
        ];
        let mk_str = |vals: Vec<&str>| {
            Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &vals
                        .into_iter()
                        .map(|s| ScalarValue::Utf8(s.into()))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            )
        };
        let mk_i32 = |vals: Vec<i32>| {
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &vals.into_iter().map(ScalarValue::Int32).collect::<Vec<_>>(),
                )
                .unwrap(),
            )
        };
        let mk_i64 = |vals: Vec<i64>| {
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &vals.into_iter().map(ScalarValue::Int64).collect::<Vec<_>>(),
                )
                .unwrap(),
            )
        };
        let mk_f64 = |vals: Vec<f64>| {
            Arc::new(
                Vector::from_scalars(
                    &DataType::Float64,
                    &vals
                        .into_iter()
                        .map(ScalarValue::Float64)
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            )
        };
        let batch = RowVector::new(
            input_schema.clone(),
            vec![
                mk_str(rows.iter().map(|r| r.0).collect()),
                mk_i32(rows.iter().map(|r| r.1).collect()),
                mk_i64(rows.iter().map(|r| r.2).collect()),
                mk_i64(rows.iter().map(|r| r.3).collect()),
                mk_f64(rows.iter().map(|r| r.4).collect()),
                mk_f64(rows.iter().map(|r| r.5).collect()),
            ],
        )
        .unwrap();

        let state_cols: Vec<Expr> = state_fields.iter().map(|f| col(&f.name)).collect();
        let make_set = |a: Expr, b: Expr, gid: i64| {
            let mut v = vec![a, b, lit(gid)];
            v.extend(state_cols.clone());
            v
        };
        let sets = vec![
            make_set(col("a"), col("b"), 0),
            make_set(col("a"), lit(ScalarValue::Null(DataType::Int32)), 1),
            make_set(
                lit(ScalarValue::Null(DataType::Utf8)),
                lit(ScalarValue::Null(DataType::Int32)),
                3,
            ),
        ];
        let groups = vec![col("a"), col("b"), col("gid")];
        let mut buffer = SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "Out");
        let cfg = ExecutionConfig::default().with_num_drivers(2);
        execute(
            BatchStream::from_references(vec![batch]),
            (*input_schema).clone(),
            &sets,
            &groups,
            std::slice::from_ref(&agg_expr),
            &out_schema,
            &[],
            None,
            None,
            &[],
            true,
            &cfg,
            None,
            None,
            None,
            RollupCancel::default(),
            &mut buffer,
        )
        .unwrap();
        let out_batches = buffer.finish().unwrap().into_batches().unwrap();
        let mut got = BTreeMap::new();
        for b in out_batches {
            for r in 0..b.num_rows {
                let key = format!(
                    "{:?}|{:?}|{:?}",
                    b.column(0).get_scalar(r),
                    b.column(1).get_scalar(r),
                    b.column(2).get_scalar(r),
                );
                assert!(got.insert(key, b.column(3).get_scalar(r)).is_none());
            }
        }
        assert_eq!(got.len(), 7);
        let expect_opt = |key: &str, want: Option<f64>| match (got.get(key).unwrap(), want) {
            (ScalarValue::Null(DataType::Float64), None) => {}
            (ScalarValue::Float64(v), Some(w)) => {
                assert!((v - w).abs() < 1e-12, "{key}: got {v}, want {w}");
            }
            (other, _) => panic!("{key}: unexpected {other:?}, want {want:?}"),
        };
        expect_opt("Utf8(\"x\")|Int32(1)|Int64(0)", None);
        expect_opt("Utf8(\"x\")|Int32(2)|Int64(0)", None);
        expect_opt("Utf8(\"x\")|Int32(3)|Int64(0)", None);
        expect_opt("Utf8(\"y\")|Int32(1)|Int64(0)", Some(2.0_f64.sqrt()));
        expect_opt("Utf8(\"x\")|Null(Int32)|Int64(1)", Some(2.0_f64.sqrt()));
        expect_opt("Utf8(\"y\")|Null(Int32)|Int64(1)", Some(2.0_f64.sqrt()));
        expect_opt(
            "Null(Utf8)|Null(Int32)|Int64(3)",
            Some((20.0_f64 / 3.0).sqrt()),
        );
    }

    #[test]
    fn cascading_rollup_decodes_dictionary_slots_during_parallel_emit() {
        let labels = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("Electronics_Long_Category_Name".into()),
                    ScalarValue::Utf8("Books_Long_Category_Name".into()),
                ],
            )
            .unwrap(),
        );
        let encoded_schema = Arc::new(Schema::new(vec![
            Field::new("cat", DataType::UInt8, true),
            Field::new("sub", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]));
        let plain_schema = Arc::new(Schema::new(vec![
            Field::new("cat", DataType::Utf8, true),
            Field::new("sub", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]));
        let out_schema = Arc::new(Schema::new(vec![
            Field::new("cat", DataType::Utf8, true),
            Field::new("sub", DataType::Int64, true),
            Field::new("gid", DataType::Int64, false),
            Field::new("s", DataType::Int64, true),
        ]));
        let sets = vec![
            vec![col("cat"), col("sub"), lit(0i64), col("v")],
            vec![
                col("cat"),
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
                lit(1i64),
                col("v"),
            ],
            vec![
                Expr::Literal(ScalarValue::Null(DataType::Utf8)),
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
                lit(3i64),
                col("v"),
            ],
        ];
        let groups = vec![col("cat"), col("sub"), col("gid")];
        let args = vec![goose_ir::count(col("v"))];
        let enc_batch = RowVector::new(
            Arc::clone(&encoded_schema),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::UInt8,
                        &[
                            ScalarValue::UInt8(0),
                            ScalarValue::UInt8(0),
                            ScalarValue::UInt8(1),
                            ScalarValue::Null(DataType::UInt8),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[
                            ScalarValue::Int64(10),
                            ScalarValue::Int64(20),
                            ScalarValue::Int64(10),
                            ScalarValue::Int64(30),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[
                            ScalarValue::Int64(5),
                            ScalarValue::Int64(7),
                            ScalarValue::Int64(11),
                            ScalarValue::Int64(13),
                        ],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let plain_batch = RowVector::new(
            Arc::clone(&plain_schema),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Utf8,
                        &[
                            ScalarValue::Utf8("Electronics_Long_Category_Name".into()),
                            ScalarValue::Utf8("Electronics_Long_Category_Name".into()),
                            ScalarValue::Utf8("Books_Long_Category_Name".into()),
                            ScalarValue::Null(DataType::Utf8),
                        ],
                    )
                    .unwrap(),
                ),
                enc_batch.column(1).clone(),
                enc_batch.column(2).clone(),
            ],
        )
        .unwrap();

        let cfg = ExecutionConfig::default().with_num_drivers(2);
        let pool = MemoryPool::unbounded();
        let mut enc_out = SpillableBatchBuffer::new(
            Some(pool.clone()),
            None,
            OperatorMetrics::new_arc(),
            "RollupOut",
        );
        execute(
            BatchStream::from_references(vec![enc_batch]),
            (*encoded_schema).clone(),
            &sets,
            &groups,
            &args,
            &out_schema,
            &[],
            None,
            None,
            &[Some(Arc::clone(&labels)), None, None],
            true,
            &cfg,
            None,
            Some(&pool),
            None,
            RollupCancel::default(),
            &mut enc_out,
        )
        .unwrap();
        let enc_batches = enc_out.finish().unwrap().into_batches().unwrap();
        // Verify dictionary-backed columns share the exact `labels` Arc on non-null levels.
        let mut saw_dict = false;
        for b in &enc_batches {
            if let Vector::Dictionary(d) = b.column(0).as_ref() {
                assert!(Arc::ptr_eq(&d.values, &labels));
                saw_dict = true;
            }
        }
        assert!(saw_dict);

        let mut plain_out =
            SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "RollupPlain");
        execute(
            BatchStream::from_references(vec![plain_batch]),
            (*plain_schema).clone(),
            &sets,
            &groups,
            &args,
            &out_schema,
            &[],
            None,
            None,
            &[],
            true,
            &cfg,
            None,
            None,
            None,
            RollupCancel::default(),
            &mut plain_out,
        )
        .unwrap();
        let plain_batches = plain_out.finish().unwrap().into_batches().unwrap();

        let collect = |bs: &[RowVector]| {
            let mut rows: Vec<_> = bs
                .iter()
                .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
                .collect();
            rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
            rows
        };
        assert_eq!(collect(&enc_batches), collect(&plain_batches));
        assert_eq!(collect(&enc_batches).len(), 8); // 4 level-0 + 3 level-1 + 1 grand total
        drop(enc_batches);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    /// `(k, j, c)` rows with a unique finest key and `groups` distinct prefixes, plus
    /// the three-level rollup that merges `c` as a COUNT partial state.
    fn count_rollup(rows: usize, groups: usize) -> (Vec<RowVector>, Schema, Vec<Vec<Expr>>) {
        let input = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("j", DataType::Int64, false),
            Field::new("c", DataType::Int64, false),
        ]));
        let column = |f: &dyn Fn(i64) -> i64, range: std::ops::Range<usize>| {
            let values = range
                .map(|i| ScalarValue::Int64(f(i as i64)))
                .collect::<Vec<_>>();
            Arc::new(Vector::from_scalars(&DataType::Int64, &values).unwrap())
        };
        let batches = (0..rows)
            .step_by(4096)
            .map(|start| {
                let range = start..(start + 4096).min(rows);
                RowVector::new(
                    Arc::clone(&input),
                    vec![
                        column(&|i| i % groups as i64, range.clone()),
                        column(&|i| i, range.clone()),
                        column(&|_| 1, range),
                    ],
                )
                .unwrap()
            })
            .collect();
        let null = lit(ScalarValue::Null(DataType::Int64));
        let sets = vec![
            vec![col("k"), col("j"), lit(0i64), col("c")],
            vec![col("k"), null.clone(), lit(1i64), col("c")],
            vec![null.clone(), null, lit(3i64), col("c")],
        ];
        (batches, (*input).clone(), sets)
    }

    fn run_count_rollup(
        batches: Vec<RowVector>,
        input: &Schema,
        sets: &[Vec<Expr>],
        drivers: usize,
        pool: Option<&Arc<MemoryPool>>,
        runtime: Option<&Arc<dyn goose_vector::SpillRuntime>>,
        cancel: RollupCancel<'_>,
    ) -> exn::Result<std::collections::BTreeMap<i64, (usize, i64)>, ExecError> {
        let out_schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("j", DataType::Int64, true),
            Field::new("gid", DataType::Int64, false),
            Field::new("n", DataType::Int64, true),
        ]);
        let mut output = SpillableBatchBuffer::new(
            pool.cloned(),
            runtime.cloned(),
            OperatorMetrics::new_arc(),
            "RollupOutput",
        );
        execute(
            BatchStream::from_references(batches),
            input.clone(),
            sets,
            &[col("k"), col("j"), col("gid")],
            &[goose_ir::count(col("c"))],
            &out_schema,
            &[],
            None,
            None,
            &[],
            false,
            &ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_batch_size(1024),
            None,
            pool,
            runtime,
            cancel,
            &mut output,
        )?;
        // Per level: number of groups and the total of their counts.
        let mut levels = std::collections::BTreeMap::new();
        let out = output.finish()?;
        while let Some(batch) = out.next_batch()? {
            for r in 0..batch.num_rows {
                let ScalarValue::Int64(gid) = batch.column(2).get_scalar(r) else {
                    panic!("grouping id")
                };
                let ScalarValue::Int64(n) = batch.column(3).get_scalar(r) else {
                    panic!("count")
                };
                let entry = levels.entry(gid).or_insert((0, 0));
                entry.0 += 1;
                entry.1 += n;
            }
        }
        Ok(levels)
    }

    #[test]
    fn cascading_rollup_spills_levels_under_a_bounded_pool() {
        const ROWS: usize = 120_000;
        let (batches, input, sets) = count_rollup(ROWS, 3000);
        let expected = std::collections::BTreeMap::from([
            (0, (ROWS, ROWS as i64)),
            (1, (3000, ROWS as i64)),
            (3, (1, ROWS as i64)),
        ]);
        let unbounded = run_count_rollup(
            batches.clone(),
            &input,
            &sets,
            2,
            None,
            None,
            RollupCancel::default(),
        )
        .unwrap();
        assert_eq!(unbounded, expected);
        for drivers in [1, 2] {
            let pool = MemoryPool::new(4 << 20);
            let scratch = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
            let runtime: Arc<dyn goose_vector::SpillRuntime> = scratch.clone();
            let got = run_count_rollup(
                batches.clone(),
                &input,
                &sets,
                drivers,
                Some(&pool),
                Some(&runtime),
                RollupCancel::default(),
            )
            .unwrap();
            assert_eq!(got, expected, "drivers={drivers}");
            assert!(runtime.bytes_spilled() > 0, "drivers={drivers}");
            assert_eq!(pool.reserved_bytes(), 0);
        }
        // The same budget without a spill runtime reports the overflow.
        let pool = MemoryPool::new(4 << 20);
        let err = run_count_rollup(
            batches,
            &input,
            &sets,
            1,
            Some(&pool),
            None,
            RollupCancel::default(),
        )
        .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded, "{err}");
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn cascading_rollup_observes_cancellation() {
        let (batches, input, sets) = count_rollup(10_000, 10);
        for parent in [false, true] {
            let flag = AtomicBool::new(true);
            let cancel = if parent {
                RollupCancel {
                    cancelled: None,
                    parent_cancelled: Some(&flag),
                }
            } else {
                RollupCancel {
                    cancelled: Some(&flag),
                    parent_cancelled: None,
                }
            };
            let pool = MemoryPool::unbounded();
            let err =
                run_count_rollup(batches.clone(), &input, &sets, 2, Some(&pool), None, cancel)
                    .unwrap_err();
            assert_eq!(err.code, goose_ir::ErrorCode::Cancelled, "{err}");
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }
}
