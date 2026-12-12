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

use std::sync::Arc;

use fastant::Instant;
use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_ir::hash::TableMap;
use goose_vector::RowVector;
use goose_vector::ScanMorsels;

use super::GroupingOutput;
use super::GroupingRequest;
use super::dictionary::GroupDictionary;
use crate::ProfileHashAggMode;
use crate::ProfileOperatorKind;
use crate::distributed::shuffle::DriverShuffleWriter;
use crate::distributed::shuffle::StreamingShuffle;
use crate::engine::ExecutionContext;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::decompose_pipeline;
use crate::engine::pipeline::run_decomposed_pipeline;
use crate::engine::pull::PhysicalPullSink;
use crate::engine::steps::DriverSink;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::steps::apply_steps_and_feed_with_bytes;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::JoinProbeScratch;
use crate::planner::PhysicalPlan;

#[derive(Clone, Copy)]
pub(in crate::engine) enum PartialSink<'a> {
    Shuffle(&'a StreamingShuffle<'a>),
    Pull(&'a PhysicalPullSink),
}

pub(in crate::engine) fn try_streaming_partial(
    plan: &PhysicalPlan,
    target: PartialSink<'_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<ExecutionProfileNode>, ExecError> {
    let PhysicalPlan::HashAgg {
        input,
        group_exprs,
        aggr_exprs,
        mode: HashAggMode::Partial,
        schema,
        default_groups,
        ..
    } = plan
    else {
        return Ok(None);
    };
    // Driver-local partials depend on which morsels each driver happened to steal.
    // A worker-held checkpoint must reproduce the same group states on replacement.
    if matches!(target, PartialSink::Shuffle(s) if s.needs_reproducible_output()) {
        return Ok(None);
    }
    if !default_groups.is_empty() {
        return Ok(None);
    }
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_plan(plan, &metrics);
    let exec = Arc::new(
        HashAggExec::new(
            group_exprs.clone(),
            aggr_exprs,
            &input.schema(),
            HashAggMode::Partial,
            Arc::new(schema.clone()),
            ctx.config.aggregate_partitions(),
            Arc::clone(&metrics),
        )?
        .with_memory_pool(ctx.memory_pool.as_ref()),
    );
    if !exec.can_streaming_partial_flush() {
        return Ok(None);
    }

    // Streamed partial keys may repeat. Materialized partial aggregation retains its
    // normal uniqueness guarantees and remains eligible for local passthrough.
    let (source, steps) = decompose_pipeline(input, ctx, vec![])?;
    let result = run_decomposed_pipeline(
        source,
        steps,
        false,
        PipelineSinkKind::HashAggStreamingPartial(exec, target),
        ctx,
    )?;
    Ok(Some(ExecutionProfileNode {
        kind: ProfileOperatorKind::HashAgg(ProfileHashAggMode::Partial),
        rf_meta: Default::default(),
        operator: "HashAggExec (StreamingPartial)".into(),
        metrics: metrics.snapshot(),
        children: vec![result.profile],
    }))
}

enum PartialOutput<'a> {
    Shuffle(Box<DriverShuffleWriter<'a>>),
    Pull(&'a PhysicalPullSink),
}

impl PartialOutput<'_> {
    fn push(
        &mut self,
        batch: RowVector,
        donor: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Shuffle(writer) => writer.push(batch),
            Self::Pull(sink) => sink.push_with_charge(batch, donor),
        }
    }

    fn finish(self) -> exn::Result<(), ExecError> {
        match self {
            Self::Shuffle(writer) => writer.finish(),
            Self::Pull(_) => Ok(()),
        }
    }
}

/// Groups a streaming partial keeps per driver before emitting them. A partial only
/// pre-reduces shuffle volume, so a larger table mainly holds memory that an overlapped
/// consumer stage on the same worker needs for its decoders and final aggregation.
const MAX_STREAMING_PARTIAL_DRIVER_BYTES: usize = 64 * 1024 * 1024;

/// True when the query pool has less than a quarter of its limit left. The partial then
/// emits its groups early instead of holding memory that other operators must spill for.
fn pool_under_pressure(ctx: &ExecutionContext<'_>) -> bool {
    ctx.memory_pool
        .as_ref()
        .is_some_and(|pool| pool.is_bounded() && pool.available_bytes() < pool.limit_bytes() / 4)
}

pub(in crate::engine) struct DriverPartialAgg<'a> {
    pub(in crate::engine) exec: Arc<HashAggExec>,
    state: DriverAggState,
    reservation: MemoryReservation,
    output: PartialOutput<'a>,
    soft_limit: usize,
    flush_before_ingest: bool,
    batch_size: usize,
    flushed_any: bool,
}

impl<'a> DriverPartialAgg<'a> {
    pub(in crate::engine) fn new(
        exec: Arc<HashAggExec>,
        target: PartialSink<'a>,
        effective_drivers: usize,
        ctx: &ExecutionContext<'_>,
    ) -> Self {
        let state = exec.new_driver_state();
        let hard_limit = ctx
            .memory_pool
            .as_ref()
            .map_or(usize::MAX, |p| p.limit_bytes());
        let output = match target {
            PartialSink::Shuffle(shuffle) => PartialOutput::Shuffle(Box::new(shuffle.writer())),
            PartialSink::Pull(sink) => PartialOutput::Pull(sink),
        };
        let flush_before_ingest =
            hard_limit != usize::MAX && exec.partial_accumulates_multiple_values();
        Self {
            exec,
            state,
            reservation: MemoryReservation::new(ctx.memory_pool.clone(), "HashAggStreamingPartial"),
            output,
            soft_limit: (hard_limit / effective_drivers.max(1) / 2)
                .clamp(1, MAX_STREAMING_PARTIAL_DRIVER_BYTES),
            flush_before_ingest,
            batch_size: ctx.config.batch_size.max(1),
            flushed_any: false,
        }
    }

    pub(in crate::engine) fn is_empty(&self) -> bool {
        !self.flushed_any && !self.state.has_groups()
    }

    pub(in crate::engine) fn ingest(
        &mut self,
        batch: &RowVector,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        let rows = batch.active_rows();
        self.exec.metrics.add_rows_in(rows as u64);
        self.exec.metrics.add_batches_in(1);
        if rows > 0 {
            self.ingest_slice(batch, ctx)?;
        }
        Ok(())
    }

    fn ingest_slice(
        &mut self,
        batch: &RowVector,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        ctx.check_cancelled()?;
        if self.flush_before_ingest && self.state.has_groups() {
            // A growing accumulator can outsize the pool after appending the next batch.
            // Emit the preceding rows before trying the next slice so a retry never
            // discards or replays an already accumulated fragment.
            self.flush(ctx)?;
        }
        let had_groups = self.state.has_groups();
        let (charge, state_bytes) = match self.exec.ingest_streaming_partial(
            &mut self.state,
            batch,
            &mut self.reservation,
        )? {
            crate::operators::hash_agg::Ingest::Denied(error) => {
                if had_groups {
                    self.flush(ctx)?;
                    return self.ingest_slice(batch, ctx);
                }
                (Err(error), 0)
            }
            crate::operators::hash_agg::Ingest::Applied => {
                let (private, slabs) = self.state.memory_breakdown();
                let bytes = slabs.values().copied().fold(private, usize::saturating_add);
                (self.reservation.resize_state(private, slabs), bytes)
            }
        };
        match charge {
            Ok(()) if state_bytes > self.soft_limit => self.flush(ctx),
            Ok(()) if self.state.has_groups() && pool_under_pressure(ctx) => self.flush(ctx),
            Ok(()) => Ok(()),
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                if had_groups {
                    // Emit both old and new groups together so this slice is never applied twice.
                    return self.flush(ctx);
                }
                self.reset();
                if batch.selection.is_some() {
                    // Grouping scratch still scales with physical rows in a sparse batch.
                    return self.ingest_slice(&batch.compact(), ctx);
                }
                if batch.num_rows <= 1 {
                    return Err(err);
                }
                let middle = batch.num_rows / 2;
                self.ingest_slice(&batch.slice(0, middle).compact(), ctx)?;
                self.ingest_slice(&batch.slice(middle, batch.num_rows - middle).compact(), ctx)
            }
            Err(err) => Err(err),
        }
    }

    fn reset(&mut self) {
        self.state = self.exec.new_driver_state();
        self.reservation.clear();
    }

    pub(in crate::engine) fn flush_groups(
        &mut self,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        if self.state.has_groups() {
            self.flush(ctx)?;
        }
        Ok(())
    }

    fn flush(&mut self, ctx: &ExecutionContext<'_>) -> exn::Result<(), ExecError> {
        let started = Instant::now();
        let state = std::mem::replace(&mut self.state, self.exec.new_driver_state());
        let mut flush_reservation = std::mem::replace(
            &mut self.reservation,
            MemoryReservation::new(ctx.memory_pool.clone(), "HashAggStreamingPartial"),
        );
        let output = &mut self.output;
        let exec = &self.exec;
        state.for_each_batch(
            exec,
            &exec.output_schema,
            &HashAggMode::Partial,
            self.batch_size,
            &mut flush_reservation,
            |batch, donor| {
                ctx.check_cancelled()?;
                let rows = batch.active_rows() as u64;
                output.push(batch, Some(donor))?;
                exec.metrics.add_rows_out(rows);
                exec.metrics.add_batches_out(1);
                Ok(())
            },
        )?;
        self.flushed_any = true;
        exec.metrics
            .add_wall_ns(started.elapsed().as_nanos() as u64);
        Ok(())
    }

    pub(in crate::engine) fn finish(
        mut self,
        emit_global_identity: bool,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(), ExecError> {
        if self.state.has_groups() || emit_global_identity {
            self.flush(ctx)?;
        }
        self.output.finish()
    }
}

/// Minimum estimated table rows on one worker before probing for high-cardinality partial bypass.
const PARTIAL_BYPASS_MIN_TOTAL_ROWS: usize = 256_000;
/// Target post-step rows accumulated across evenly strided morsels during the probe.
const PARTIAL_BYPASS_PROBE_ROWS: usize = 16_384;
/// Number of evenly spaced anchor slots across `fixed` so sorted tables (e.g., date-ordered fact
/// scans grouped by month/year) are sampled across the entire shard instead of one leading period.
const PARTIAL_BYPASS_STRIDE_SLOTS: usize = 8;
/// Minimum post-step rows before running the early-reject uniqueness check mid-morsel.
const PARTIAL_BYPASS_EARLY_REJECT_ROWS: usize = 4_096;
/// Minimum post-step rows required for a statistically stable Chao1 estimate.
const PARTIAL_BYPASS_MIN_PROBE_ROWS: usize = 8_192;
/// Maximum strided morsels inspected during the probe (primary strided pass + adjacent fallback).
const PARTIAL_BYPASS_MAX_PROBE_MORSELS: usize = 16;
/// Hard upper bound on raw scan rows read by the single-threaded probe, capping cold-disk overhead
/// on highly selective scans.
const PARTIAL_BYPASS_MAX_PROBE_RAW_ROWS: usize = 262_144;
/// Minimum observed sample uniqueness (cuts clustered keys like `l_orderkey` immediately).
const PARTIAL_BYPASS_MIN_SAMPLE_UNIQUENESS: f64 = 0.92;
/// Minimum Chao1-predicted full-worker uniqueness (`< 10%` partial reduction).
const PARTIAL_BYPASS_MIN_PREDICTED_UNIQUENESS: f64 = 0.90;

/// Returns a deterministic sequence of strided morsel indices spanning `0..len`:
/// first `min(len, PARTIAL_BYPASS_STRIDE_SLOTS)` evenly spaced anchors, followed by their `+1`
/// neighbors if extra morsels are needed when some anchors are empty after filtering.
fn strided_probe_morsel_indices(len: usize, max_morsels: usize) -> Vec<usize> {
    let limit = len.min(max_morsels);
    if limit == 0 {
        return Vec::new();
    }
    let slots = len.min(PARTIAL_BYPASS_STRIDE_SLOTS);
    let mut out = Vec::with_capacity(limit);
    let mut seen = vec![false; len];
    for s in 0..slots {
        if out.len() >= limit {
            break;
        }
        let idx = s * len / slots;
        if !seen[idx] {
            seen[idx] = true;
            out.push(idx);
        }
    }
    for s in 0..slots {
        if out.len() >= limit {
            break;
        }
        let idx = (s * len / slots + 1) % len;
        if !seen[idx] {
            seen[idx] = true;
            out.push(idx);
        }
    }
    out
}

/// Predicts whether partial aggregation on `est_total_rows` rows would achieve `< 10%` row
/// reduction, using the Chao1 lower bound on true distinct group cardinality from a canonical
/// sample (`probe_rows`, `d_obs`, singletons `f1`, doubletons `f2`).
pub(super) fn chao1_predicts_high_uniqueness(
    probe_rows: usize,
    d_obs: usize,
    f1: usize,
    f2: usize,
    est_total_rows: f64,
) -> bool {
    if probe_rows < PARTIAL_BYPASS_MIN_PROBE_ROWS || d_obs == 0 {
        return false;
    }
    let u_sample = (d_obs as f64) / (probe_rows as f64);
    if u_sample < PARTIAL_BYPASS_MIN_SAMPLE_UNIQUENESS {
        return false;
    }
    let d_hat = if f2 > 0 {
        (d_obs as f64) + (f1 as f64) * (f1 as f64) / (2.0 * (f2 as f64))
    } else {
        (d_obs as f64) + (f1 as f64) * (f1.saturating_sub(1) as f64) / 2.0
    };
    let n = est_total_rows.max(probe_rows as f64);
    let x = n / d_hat.max(1.0);
    let u_pred = if x < 1e-6 {
        1.0 - 0.5 * x
    } else {
        (1.0 - (-x).exp()) / x
    };
    u_pred >= PARTIAL_BYPASS_MIN_PREDICTED_UNIQUENESS
}

fn steps_are_probe_safe(steps: &[StreamStep]) -> bool {
    steps.iter().all(|step| match step {
        StreamStep::RuntimeFilter { .. }
        | StreamStep::UnionSemiFilter { .. }
        | StreamStep::Filter { .. }
        | StreamStep::Project { .. }
        | StreamStep::ElidedJoinProject { .. }
        | StreamStep::Expand(_)
        | StreamStep::Unnest(_)
        | StreamStep::NotIn(_)
        | StreamStep::CandidateJoin(_) => true,
        StreamStep::HashJoinProbe { table, .. } => {
            !crate::operators::hash_join::emits_build_after_probe(table.join_type)
        }
        StreamStep::UniqueGroup { .. }
        | StreamStep::PartialPassthrough { .. }
        | StreamStep::RowNumbers { .. }
        | StreamStep::Limit { .. } => false,
    })
}

/// Runs a deterministic strided Chao1 probe across evenly spaced morsels of an immutable,
/// repeatable fixed table scan feeding a `HashAggMode::Partial` shuffle stage.
///
/// The probe borrows `source` immutably, reads at most `PARTIAL_BYPASS_MAX_PROBE_RAW_ROWS` raw
/// rows without buffering batches in memory, and leaves `fixed` intact so the parallel pipeline
/// executes either `PartialPassthrough` or normal `HashAgg` with exact row conservation.
pub(super) fn try_bypass_partial_for_shuffle(
    agg_exec: &HashAggExec,
    dictionaries: &mut Vec<GroupDictionary>,
    output_schema: &Schema,
    source: &PipelineSource<'_>,
    steps: &[StreamStep],
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<StreamStep>, ExecError> {
    if !agg_exec.can_bypass_partial() || !steps_are_probe_safe(steps) {
        return Ok(None);
    }
    let PipelineSource::Table {
        source: tbl_src,
        morsels: ScanMorsels::Fixed(fixed),
        output_schema: scan_schema,
        ..
    } = source
    else {
        return Ok(None);
    };
    if fixed.len() < 2 {
        return Ok(None);
    }
    let total_est_rows: usize = fixed
        .iter()
        .map(|m| m.estimated_rows().max(1))
        .fold(0usize, usize::saturating_add);
    if total_est_rows < PARTIAL_BYPASS_MIN_TOTAL_ROWS {
        return Ok(None);
    }

    let probe_indices = strided_probe_morsel_indices(fixed.len(), PARTIAL_BYPASS_MAX_PROBE_MORSELS);
    let primary_slots = fixed.len().min(PARTIAL_BYPASS_STRIDE_SLOTS);
    let primary_slot_cap = PARTIAL_BYPASS_PROBE_ROWS.div_ceil(primary_slots.max(1));
    let batch_size = ctx.config.batch_size.max(1);
    let headroom = ctx.memory_pool.as_ref().map_or(16 << 20, |p| {
        (p.available_bytes() / 8).clamp(1 << 20, 16 << 20)
    });
    let mut scratches: Vec<JoinProbeScratch> = (0..steps.len())
        .map(|_| JoinProbeScratch::default())
        .collect();
    let final_schema = Arc::new(output_schema.clone());
    let num_keys = agg_exec.group_exprs.len();
    let mut counts: TableMap<u64, u32> =
        TableMap::with_capacity_and_hasher(PARTIAL_BYPASS_PROBE_ROWS, Default::default());
    let mut hashes = Vec::new();
    let mut early_rejected = false;
    let mut probe_rows = 0usize;
    let mut hashed_rows = 0usize;
    let mut f1 = 0usize;
    let mut f2 = 0usize;
    let mut probe_raw_rows = 0usize;

    for (visit_idx, &morsel_idx) in probe_indices.iter().enumerate() {
        ctx.check_cancelled()?;
        let morsel = &fixed[morsel_idx];
        let slot_cap = if visit_idx < primary_slots {
            primary_slot_cap
        } else {
            PARTIAL_BYPASS_PROBE_ROWS.saturating_sub(hashed_rows)
        };
        if slot_cap == 0 {
            break;
        }
        let mut slot_hashed = 0usize;
        let mut failure: Option<exn::Exn<ExecError>> = None;
        let mut step_out: Vec<RowVector> = Vec::new();
        let io = tbl_src.read_morsel_streaming(morsel, batch_size, headroom, &mut |mut batch| {
            let keep_reading = (|| -> exn::Result<bool, ExecError> {
                ctx.check_cancelled()?;
                if scan_schema.len() == batch.columns.len() {
                    batch.schema = Arc::clone(scan_schema);
                }
                probe_raw_rows = probe_raw_rows.saturating_add(batch.active_rows());
                step_out.clear();
                {
                    let mut sink = DriverSink::CollectVec(&mut step_out);
                    if steps.is_empty() {
                        crate::engine::steps::feed_sink_with_bytes(
                            &mut sink, batch, None, None, ctx,
                        )?;
                    } else {
                        apply_steps_and_feed_with_bytes(
                            batch,
                            None,
                            steps,
                            &mut scratches,
                            &mut sink,
                            ctx,
                        )?;
                    }
                }
                for out_batch in step_out.drain(..) {
                    let out_batch = if out_batch.selection.is_some() {
                        out_batch.compact()
                    } else {
                        out_batch
                    };
                    let n = out_batch.num_rows;
                    if n == 0 {
                        continue;
                    }
                    probe_rows = probe_rows.saturating_add(n);
                    let to_hash = n
                        .min(slot_cap.saturating_sub(slot_hashed))
                        .min(PARTIAL_BYPASS_PROBE_ROWS.saturating_sub(hashed_rows));
                    if to_hash > 0 {
                        let sample = if to_hash < n {
                            out_batch.slice(0, to_hash)
                        } else {
                            out_batch
                        };
                        hashes.resize(to_hash, 0);
                        for (idx, expr) in agg_exec.group_exprs.iter().enumerate() {
                            let col = crate::expr_eval::eval_expr(expr, &sample)?;
                            goose_vector::hash_key_column(&col, &mut hashes, idx, num_keys);
                        }
                        for &h in &hashes {
                            let entry = counts.entry(h).or_insert(0);
                            match *entry {
                                0 => f1 += 1,
                                1 => {
                                    f1 -= 1;
                                    f2 += 1;
                                }
                                2 => f2 -= 1,
                                _ => {}
                            }
                            *entry = entry.saturating_add(1);
                        }
                        hashed_rows = hashed_rows.saturating_add(to_hash);
                        slot_hashed = slot_hashed.saturating_add(to_hash);
                    }
                }
                if hashed_rows >= PARTIAL_BYPASS_EARLY_REJECT_ROWS {
                    let u_sample = (counts.len() as f64) / (hashed_rows as f64);
                    if u_sample < PARTIAL_BYPASS_MIN_SAMPLE_UNIQUENESS {
                        early_rejected = true;
                        return Ok(false);
                    }
                }
                Ok(slot_hashed < slot_cap
                    && hashed_rows < PARTIAL_BYPASS_PROBE_ROWS
                    && probe_raw_rows < PARTIAL_BYPASS_MAX_PROBE_RAW_ROWS)
            })();
            match keep_reading {
                Ok(cont) => Ok(cont),
                Err(err) => {
                    failure = Some(err);
                    Ok(false)
                }
            }
        });
        if let Some(err) = failure {
            return Err(err);
        }
        io.map_err(ExecError::from_io)?;
        if early_rejected {
            return Ok(None);
        }
        if hashed_rows >= PARTIAL_BYPASS_PROBE_ROWS
            || probe_raw_rows >= PARTIAL_BYPASS_MAX_PROBE_RAW_ROWS
        {
            break;
        }
    }

    let d_obs = counts.len();
    let est_total_rows =
        (probe_rows as f64) * (total_est_rows as f64 / probe_raw_rows.max(1) as f64);
    if !chao1_predicts_high_uniqueness(hashed_rows, d_obs, f1, f2, est_total_rows) {
        return Ok(None);
    }

    Ok(Some(StreamStep::PartialPassthrough {
        agg: Arc::new(agg_exec.clone()),
        dictionaries: Arc::new(std::mem::take(dictionaries)),
        output_schema: final_schema,
        kind: ProfileOperatorKind::HashAgg(ProfileHashAggMode::Partial),
        name: format!(
            "HashAggExec (PartialPassthrough, sample_u={:.3}, pred_d={:.0})",
            (d_obs as f64) / (hashed_rows.max(1) as f64),
            if f2 > 0 {
                (d_obs as f64) + (f1 as f64) * (f1 as f64) / (2.0 * (f2 as f64))
            } else {
                (d_obs as f64) + (f1 as f64) * (f1.saturating_sub(1) as f64) / 2.0
            }
        ),
    }))
}

/// Executes a root `HashAggMode::Partial` stage feeding a distributed `StreamingShuffle`,
/// allowing high-cardinality stages (like `DS67` Stage 4) to deterministically bypass partial
/// hashing and stream directly into `stream` across all drivers in parallel.
pub(in crate::engine) fn try_execute_partial_for_shuffle(
    plan: &PhysicalPlan,
    stream: &StreamingShuffle<'_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<ExecutionProfileNode>, ExecError> {
    let PhysicalPlan::HashAgg {
        input,
        group_exprs,
        aggr_exprs,
        mode: HashAggMode::Partial,
        schema,
        default_groups,
        ..
    } = plan
    else {
        return Ok(None);
    };
    if group_exprs.is_empty() || !default_groups.is_empty() {
        return Ok(None);
    }
    let req = GroupingRequest {
        plan: Some(plan),
        input,
        group_exprs: group_exprs.clone(),
        aggr_exprs,
        mode: HashAggMode::Partial,
        schema,
        default_groups,
        default_key_positions: &[],
        operator: "HashAggExec (Partial)".to_string(),
        needed_output_cols: None,
        positional_input: None,
    };
    match super::execute::execute_grouping_filtered_inner(
        req,
        ctx,
        vec![],
        &mut Vec::new(),
        None,
        None,
        None,
        Some(stream),
    )? {
        GroupingOutput::Pipeline(source, steps) => {
            let res = run_decomposed_pipeline(
                source,
                steps,
                false,
                PipelineSinkKind::Stream(stream),
                ctx,
            )?;
            Ok(Some(res.profile))
        }
        GroupingOutput::Complete(rows, profile) => {
            let mut writer = stream.writer();
            while let Some((batch, _)) =
                rows.next_charged_batch_checking(None, "Shuffle root", &|| ctx.check_cancelled())?
            {
                ctx.check_cancelled()?;
                writer.push(batch)?;
            }
            writer.finish()?;
            Ok(Some(profile))
        }
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::AggFunc;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_vector::Vector;

    use super::*;
    use crate::ExecutionConfig;

    #[test]
    fn chao1_predicts_high_uniqueness_separates_high_card_from_medium_and_clustered() {
        // DS67-like: 16,384-row probe from ~60M distinct groups across 6.9M worker rows -> bypass.
        assert!(chao1_predicts_high_uniqueness(
            16_384,
            16_382,
            16_380,
            2,
            6_900_000.0
        ));
        // Zero duplicates observed (`f2 == 0`): bias-corrected Chao1 -> bypass.
        assert!(chao1_predicts_high_uniqueness(
            16_384,
            16_384,
            16_384,
            0,
            6_900_000.0
        ));
        // Birthday-paradox trap: 500k true groups over 6.9M rows looks ~98.4% unique in 16k rows,
        // but f2 ≈ 264 exposes D_hat ≈ 500k -> u_pred ≈ 0.072 -> must NOT bypass.
        assert!(!chao1_predicts_high_uniqueness(
            16_384,
            16_118,
            15_852,
            264,
            6_900_000.0
        ));
        // DS04-like: 2M true groups over 6.9M rows -> f2 ≈ 66 -> D_hat ≈ 2.0M -> u_pred ≈ 0.28 ->
        // NO.
        assert!(!chao1_predicts_high_uniqueness(
            16_384,
            16_317,
            16_250,
            66,
            6_900_000.0
        ));
        // Q18-like clustered key: u_sample = 0.25 -> rejected immediately.
        assert!(!chao1_predicts_high_uniqueness(
            16_384,
            4_096,
            0,
            0,
            6_900_000.0
        ));
        // Too few probe rows -> conservative NO.
        assert!(!chao1_predicts_high_uniqueness(
            4_096, 4_096, 4_096, 0, 500_000.0
        ));
    }

    #[test]
    fn project_raw_to_partial_matches_partial_hash_agg_through_final_for_all_supported_aggs() {
        let in_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("dec_v", DataType::Decimal(27, 2), true),
            Field::new("int_v", DataType::Int64, true),
            Field::new("flt_v", DataType::Float64, true),
            Field::new("str_v", DataType::Utf8, true),
            Field::new("bool_v", DataType::Boolean, true),
        ]));
        let huge = 25_000_000_000_000_000_000i128; // > WideDecimal::RADIX (10^19)
        let batch = RowVector::new(
            Arc::clone(&in_schema),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[
                            ScalarValue::Int64(1),
                            ScalarValue::Int64(1),
                            ScalarValue::Int64(2),
                            ScalarValue::Int64(2),
                            ScalarValue::Int64(3),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Decimal(27, 2),
                        &[
                            ScalarValue::Decimal128(12345, 27, 2),
                            ScalarValue::Decimal128(-5000, 27, 2),
                            ScalarValue::Decimal128(huge, 27, 2),
                            ScalarValue::Null(DataType::Decimal(27, 2)),
                            ScalarValue::Null(DataType::Decimal(27, 2)),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[
                            ScalarValue::Int64(10),
                            ScalarValue::Int64(-40),
                            ScalarValue::Null(DataType::Int64),
                            ScalarValue::Int64(7),
                            ScalarValue::Null(DataType::Int64),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Float64,
                        &[
                            ScalarValue::Float64(1.5),
                            ScalarValue::Float64(2.5),
                            ScalarValue::Null(DataType::Float64),
                            ScalarValue::Float64(-3.0),
                            ScalarValue::Null(DataType::Float64),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Utf8,
                        &[
                            ScalarValue::Utf8("b".into()),
                            ScalarValue::Utf8("a".into()),
                            ScalarValue::Null(DataType::Utf8),
                            ScalarValue::Utf8("z".into()),
                            ScalarValue::Null(DataType::Utf8),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Boolean,
                        &[
                            ScalarValue::Boolean(true),
                            ScalarValue::Boolean(false),
                            ScalarValue::Boolean(true),
                            ScalarValue::Null(DataType::Boolean),
                            ScalarValue::Null(DataType::Boolean),
                        ],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();

        let agg = |func: AggFunc, arg: Option<&str>, data_type: DataType| Expr::Aggregate {
            func,
            args: arg.into_iter().map(goose_ir::col).collect(),
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type,
        };
        let aggr_exprs = vec![
            agg(AggFunc::Count, None, DataType::Int64),
            agg(AggFunc::Count, Some("int_v"), DataType::Int64),
            agg(AggFunc::Sum, Some("dec_v"), DataType::Decimal(38, 2)),
            agg(AggFunc::Avg, Some("dec_v"), DataType::Float64),
            agg(AggFunc::Sum, Some("int_v"), DataType::Int64),
            agg(AggFunc::Avg, Some("int_v"), DataType::Float64),
            agg(AggFunc::Sum, Some("flt_v"), DataType::Float64),
            agg(AggFunc::Avg, Some("flt_v"), DataType::Float64),
            agg(AggFunc::Min, Some("int_v"), DataType::Int64),
            agg(AggFunc::Max, Some("str_v"), DataType::Utf8),
            agg(AggFunc::BoolAnd, Some("bool_v"), DataType::Boolean),
            agg(AggFunc::BoolOr, Some("bool_v"), DataType::Boolean),
        ];
        let mut partial_fields = vec![Field::new("k", DataType::Int64, false)];
        let mut final_fields = vec![Field::new("k", DataType::Int64, false)];
        for (i, e) in aggr_exprs.iter().enumerate() {
            let spec = crate::operators::hash_agg::AggSpec::from_expr(e, &in_schema).unwrap();
            partial_fields.extend(spec.partial_fields(i));
            final_fields.push(Field::new(format!("a{i}"), spec.output_type.clone(), true));
        }
        let partial_schema = Arc::new(Schema::new(partial_fields));
        let final_schema = Arc::new(Schema::new(final_fields));
        let group_exprs = vec![goose_ir::col("k")];

        let partial_exec = HashAggExec::new(
            group_exprs.clone(),
            &aggr_exprs,
            &in_schema,
            HashAggMode::Partial,
            Arc::clone(&partial_schema),
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        assert!(partial_exec.can_bypass_partial());

        let bypassed = partial_exec
            .project_raw_to_partial(&batch, &partial_schema, |_, c| Ok(c))
            .unwrap();

        let mut p_state = partial_exec.new_driver_state();
        partial_exec.ingest_batch(&mut p_state, &batch).unwrap();
        let mut p_res = MemoryReservation::new(None, "test_partial");
        let mut ref_partials = Vec::new();
        p_state
            .for_each_batch(
                &partial_exec,
                &partial_schema,
                &HashAggMode::Partial,
                1024,
                &mut p_res,
                |b, _| {
                    ref_partials.push(b);
                    Ok(())
                },
            )
            .unwrap();

        let run_final = |batches: Vec<RowVector>| -> Vec<Vec<ScalarValue>> {
            let final_exec = HashAggExec::new(
                group_exprs.clone(),
                &aggr_exprs,
                &partial_schema,
                HashAggMode::Final,
                Arc::clone(&final_schema),
                1,
                OperatorMetrics::new_arc(),
            )
            .unwrap();
            let mut f_state = final_exec.new_driver_state();
            for b in batches {
                final_exec.ingest_batch(&mut f_state, &b).unwrap();
            }
            let mut f_res = MemoryReservation::new(None, "test_final");
            let mut out = Vec::new();
            f_state
                .for_each_batch(
                    &final_exec,
                    &final_schema,
                    &HashAggMode::Final,
                    1024,
                    &mut f_res,
                    |b, _| {
                        out.push(b);
                        Ok(())
                    },
                )
                .unwrap();
            let mut rows = Vec::new();
            for b in out {
                for r in 0..b.num_rows {
                    rows.push(b.get_row(r));
                }
            }
            rows.sort_by_key(|r| match r[0] {
                ScalarValue::Int64(v) => v,
                _ => unreachable!(),
            });
            rows
        };

        let expected = run_final(ref_partials);
        let actual = run_final(vec![bypassed]);
        assert_eq!(actual, expected);
    }

    #[test]
    fn strided_probe_morsel_indices_covers_full_shard_evenly_and_deterministically() {
        let idx80 = strided_probe_morsel_indices(80, PARTIAL_BYPASS_MAX_PROBE_MORSELS);
        assert_eq!(
            idx80,
            vec![0, 10, 20, 30, 40, 50, 60, 70, 1, 11, 21, 31, 41, 51, 61, 71]
        );
        assert_eq!(
            strided_probe_morsel_indices(4, PARTIAL_BYPASS_MAX_PROBE_MORSELS),
            vec![0, 1, 2, 3]
        );
        assert_eq!(
            strided_probe_morsel_indices(2, PARTIAL_BYPASS_MAX_PROBE_MORSELS),
            vec![0, 1]
        );
        assert_eq!(
            strided_probe_morsel_indices(0, PARTIAL_BYPASS_MAX_PROBE_MORSELS),
            Vec::<usize>::new()
        );
    }

    #[test]
    fn strided_probe_bypasses_date_sorted_shard_and_leaves_morsels_intact() {
        use std::sync::atomic::AtomicUsize;

        use goose_vector::MemoryTableSource;
        use goose_vector::TableSource;

        // 32 morsels × 10,000 rows = 320,000 rows ordered by month (0..8).
        // Each month has 40,000 rows drawn from 38,000 distinct keys (~95% global uniqueness across
        // all 8 months = ~304,000 distinct groups, matching date-sorted fact tables grouped by
        // month). A leading-prefix 16,384-row probe sees only month 0 (Chao1 ≈ 38,000 → 12%
        // predicted uniqueness → false reject), whereas the 8-slot strided probe samples
        // all 8 months evenly (Chao1 ≈ 304,000 → ~95% predicted uniqueness → bypass).
        let schema = Arc::new(Schema::new(vec![
            Field::new("month", DataType::Int64, false),
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let morsel_rows = 10_000usize;
        let num_morsels = 32usize;
        let mut batches = Vec::with_capacity(num_morsels);
        for m in 0..num_morsels {
            let month = (m / 4) as i64;
            let month_offset = (m % 4) * morsel_rows;
            let mut months = Vec::with_capacity(morsel_rows);
            let mut keys = Vec::with_capacity(morsel_rows);
            let mut vals = Vec::with_capacity(morsel_rows);
            for r in 0..morsel_rows {
                months.push(ScalarValue::Int64(month));
                // Deterministic pseudo-random key in 0..38_000 within each month.
                let idx = (month_offset + r) as u64;
                let key = (idx.wrapping_mul(2_654_435_761) >> 16) % 38_000;
                keys.push(ScalarValue::Int64(key as i64));
                vals.push(ScalarValue::Int64(1));
            }
            batches.push(
                RowVector::new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Vector::from_scalars(&DataType::Int64, &months).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int64, &keys).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int64, &vals).unwrap()),
                    ],
                )
                .unwrap(),
            );
        }
        let table = Arc::new(MemoryTableSource::new(
            "sorted_sales",
            schema.as_ref().clone(),
            batches,
        ));
        let (morsels, _) = table.plan_morsels(None, &[], morsel_rows).unwrap();
        assert_eq!(morsels.len(), num_morsels);

        let aggr_exprs = vec![Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![goose_ir::col("v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
        }];
        let mut partial_fields = vec![
            Field::new("month", DataType::Int64, false),
            Field::new("k", DataType::Int64, false),
        ];
        let spec = crate::operators::hash_agg::AggSpec::from_expr(&aggr_exprs[0], &schema).unwrap();
        partial_fields.extend(spec.partial_fields(0));
        let partial_schema = Arc::new(Schema::new(partial_fields));
        let agg_exec = HashAggExec::new(
            vec![goose_ir::col("month"), goose_ir::col("k")],
            &aggr_exprs,
            &schema,
            HashAggMode::Partial,
            Arc::clone(&partial_schema),
            2,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        assert!(agg_exec.can_bypass_partial());

        let source = PipelineSource::Table {
            source: table.clone() as Arc<dyn TableSource>,
            morsels: ScanMorsels::Fixed(morsels),
            output_schema: Arc::clone(&schema),
            metrics: OperatorMetrics::new_arc(),
            name: "MorselScanExec (sorted_sales)".into(),
            scan_table: "sorted_sales".into(),
            rf_meta: Default::default(),
            scan_pass: None,
        };
        let cfg = ExecutionConfig::default().with_batch_size(2_048);
        let catalog = std::collections::HashMap::new();
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let mut dicts = Vec::new();
        let step = try_bypass_partial_for_shuffle(
            &agg_exec,
            &mut dicts,
            &partial_schema,
            &source,
            &[],
            &ctx,
        )
        .unwrap();
        assert!(
            matches!(step, Some(StreamStep::PartialPassthrough { .. })),
            "strided probe must bypass date-sorted high-cardinality shard"
        );
        // Verify `fixed` morsels remain completely intact and re-reading covers 100% of rows once.
        let PipelineSource::Table {
            morsels: ScanMorsels::Fixed(fixed),
            ..
        } = &source
        else {
            unreachable!();
        };
        assert_eq!(fixed.len(), num_morsels);
        let total_re_read = AtomicUsize::new(0);
        for m in fixed {
            table
                .read_morsel_streaming(m, 4_096, usize::MAX, &mut |b| {
                    total_re_read.fetch_add(b.num_rows, std::sync::atomic::Ordering::Relaxed);
                    Ok(true)
                })
                .unwrap();
        }
        assert_eq!(
            total_re_read.load(std::sync::atomic::Ordering::Relaxed),
            num_morsels * morsel_rows
        );
    }

    #[test]
    fn strided_probe_caps_raw_rows_on_low_selectivity_and_rejects_medium_cardinality() {
        use std::any::Any;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        use goose_vector::IoError;
        use goose_vector::IoMorsel;
        use goose_vector::MemoryTableSource;
        use goose_vector::ScanPlanStats;
        use goose_vector::TableSource;

        struct CountingSource {
            inner: MemoryTableSource,
            raw_rows_read: Arc<AtomicUsize>,
        }
        impl TableSource for CountingSource {
            fn as_any(&self) -> &dyn Any {
                self
            }
            fn name(&self) -> &str {
                self.inner.name()
            }
            fn schema(&self) -> &Schema {
                self.inner.schema()
            }
            fn estimated_size_bytes(&self) -> Option<u64> {
                self.inner.estimated_size_bytes()
            }
            fn plan_morsels(
                &self,
                projection: Option<&[usize]>,
                filters: &[Expr],
                morsel_size: usize,
            ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
                self.inner.plan_morsels(projection, filters, morsel_size)
            }
            fn read_morsel(
                &self,
                morsel: &IoMorsel,
                batch_size: usize,
            ) -> exn::Result<Vec<RowVector>, IoError> {
                self.inner.read_morsel(morsel, batch_size)
            }
            fn read_morsel_streaming(
                &self,
                morsel: &IoMorsel,
                batch_size: usize,
                headroom: usize,
                emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
            ) -> exn::Result<(), IoError> {
                let counter = Arc::clone(&self.raw_rows_read);
                self.inner
                    .read_morsel_streaming(morsel, batch_size, headroom, &mut |batch| {
                        counter.fetch_add(batch.active_rows(), Ordering::Relaxed);
                        emit(batch)
                    })
            }
        }

        // 16 morsels × 32,768 rows = 524,288 rows; filter passes only 0.5% (~2,600 rows total).
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let morsel_rows = 32_768usize;
        let num_morsels = 16usize;
        let mut batches = Vec::with_capacity(num_morsels);
        for m in 0..num_morsels {
            let ks: Vec<_> = (0..morsel_rows)
                .map(|r| ScalarValue::Int64((m * morsel_rows + r) as i64))
                .collect();
            let vs: Vec<_> = (0..morsel_rows)
                .map(|r| ScalarValue::Int64((r % 200) as i64))
                .collect();
            batches.push(
                RowVector::new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Vector::from_scalars(&DataType::Int64, &ks).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int64, &vs).unwrap()),
                    ],
                )
                .unwrap(),
            );
        }
        let raw_read = Arc::new(AtomicUsize::new(0));
        let counting = Arc::new(CountingSource {
            inner: MemoryTableSource::new("sparse", schema.as_ref().clone(), batches),
            raw_rows_read: Arc::clone(&raw_read),
        });
        let (morsels, _) = counting.plan_morsels(None, &[], morsel_rows).unwrap();
        let aggr_exprs = vec![Expr::Aggregate {
            func: AggFunc::Count,
            args: vec![],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
        }];
        let mut partial_fields = vec![Field::new("k", DataType::Int64, false)];
        let spec = crate::operators::hash_agg::AggSpec::from_expr(&aggr_exprs[0], &schema).unwrap();
        partial_fields.extend(spec.partial_fields(0));
        let partial_schema = Arc::new(Schema::new(partial_fields));
        let agg_exec = HashAggExec::new(
            vec![goose_ir::col("k")],
            &aggr_exprs,
            &schema,
            HashAggMode::Partial,
            Arc::clone(&partial_schema),
            2,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        assert!(agg_exec.can_bypass_partial());
        let source = PipelineSource::Table {
            source: counting as Arc<dyn TableSource>,
            morsels: ScanMorsels::Fixed(morsels),
            output_schema: Arc::clone(&schema),
            metrics: OperatorMetrics::new_arc(),
            name: "MorselScanExec (sparse)".into(),
            scan_table: "sparse".into(),
            rf_meta: Default::default(),
            scan_pass: None,
        };
        let filter_step = StreamStep::Filter {
            op: crate::operators::filter::FilterOp {
                predicate: goose_ir::col("v").eq(goose_ir::lit(0i64)),
                compaction_threshold: 0.5,
                metrics: OperatorMetrics::new_arc(),
            },
            name: "FilterExec".into(),
        };
        let cfg = ExecutionConfig::default().with_batch_size(4_096);
        let catalog = std::collections::HashMap::new();
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let mut dicts = Vec::new();
        let step = try_bypass_partial_for_shuffle(
            &agg_exec,
            &mut dicts,
            &partial_schema,
            &source,
            &[filter_step],
            &ctx,
        )
        .unwrap();
        assert!(step.is_none(), "low-selectivity scan must not bypass");
        let read = raw_read.load(Ordering::Relaxed);
        assert!(read > 0, "probe must actually read raw rows");
        assert!(
            read <= PARTIAL_BYPASS_MAX_PROBE_RAW_ROWS + 4_096,
            "single-threaded probe read {read} raw rows, exceeding cap {}",
            PARTIAL_BYPASS_MAX_PROBE_RAW_ROWS
        );
    }

    #[test]
    fn streaming_partial_caps_its_table_and_flushes_under_pool_pressure() {
        use crate::memory_pool::MemoryPool;

        let host = goose_ir::GlobalContext::isolated()
            .cgroup_memory_limit_bytes(None)
            .build();
        let _host = host.enter();
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
        let count = goose_ir::count_star();
        let spec = crate::operators::hash_agg::AggSpec::from_expr(&count, &schema).unwrap();
        let mut fields = vec![Field::new("k", DataType::Int64, false)];
        fields.extend(spec.partial_fields(0));
        let exec = Arc::new(
            HashAggExec::new(
                vec![goose_ir::col("k")],
                &[count],
                &schema,
                HashAggMode::Partial,
                Arc::new(Schema::new(fields)),
                1,
                OperatorMetrics::new_arc(),
            )
            .unwrap(),
        );
        let schema = Arc::new(schema);
        let keys = |start: i64| {
            let values: Vec<_> = (start..start + 1000).map(ScalarValue::Int64).collect();
            RowVector::new(
                schema.clone(),
                vec![Arc::new(
                    Vector::from_scalars(&DataType::Int64, &values).unwrap(),
                )],
            )
            .unwrap()
        };
        let cfg = ExecutionConfig::default();
        let catalog = std::collections::HashMap::new();
        let emitted = Arc::new(parking_lot::Mutex::new(0usize));
        let sink = |pool: &Arc<MemoryPool>| {
            let emitted = emitted.clone();
            PhysicalPullSink::for_output(
                Arc::new(move |batch: RowVector| {
                    *emitted.lock() += batch.active_rows();
                    Ok(())
                }),
                pool.clone(),
                Arc::default(),
            )
        };

        // A large worker budget no longer lets each driver hold half of it.
        let large = MemoryPool::new(1 << 40);
        let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(large.clone());
        let output = sink(&large);
        let agg = DriverPartialAgg::new(exec.clone(), PartialSink::Pull(&output), 4, &ctx);
        assert_eq!(agg.soft_limit, MAX_STREAMING_PARTIAL_DRIVER_BYTES);
        drop(agg);

        let pool = MemoryPool::new(64 << 20);
        let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(pool.clone());
        let output = sink(&pool);
        let mut agg = DriverPartialAgg::new(exec.clone(), PartialSink::Pull(&output), 1, &ctx);
        assert_eq!(agg.soft_limit, 32 << 20);
        agg.ingest(&keys(0), &ctx).unwrap();
        assert!(agg.state.has_groups());
        assert_eq!(*emitted.lock(), 0);
        // A sibling operator leaves less than a quarter of the pool free.
        let mut sibling = MemoryReservation::new(Some(pool.clone()), "sibling");
        sibling
            .try_grow(pool.available_bytes() - pool.limit_bytes() / 4 + 1)
            .unwrap();
        agg.ingest(&keys(1000), &ctx).unwrap();
        assert!(!agg.state.has_groups());
        assert_eq!(*emitted.lock(), 2000);
        drop((agg, sibling));
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
