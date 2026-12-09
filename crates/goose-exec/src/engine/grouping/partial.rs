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
use goose_ir::hash::TableMap;
use goose_ir::ErrorCode;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::ScanMorsels;

use super::dictionary::GroupDictionary;
use super::GroupingOutput;
use super::GroupingRequest;
use crate::distributed::shuffle::DriverShuffleWriter;
use crate::distributed::shuffle::StreamingShuffle;
use crate::engine::pipeline::decompose_pipeline;
use crate::engine::pipeline::run_decomposed_pipeline;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pull::PhysicalPullSink;
use crate::engine::steps::apply_steps_and_feed_with_bytes;
use crate::engine::steps::DriverSink;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::ExecutionContext;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::JoinProbeScratch;
use crate::planner::PhysicalPlan;
use crate::ProfileHashAggMode;
use crate::ProfileOperatorKind;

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
            soft_limit: (hard_limit / effective_drivers.max(1) / 2).max(1),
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
/// Target post-step rows accumulated across canonical leading morsels during the probe.
const PARTIAL_BYPASS_PROBE_ROWS: usize = 16_384;
/// Minimum post-step rows before running the early-reject uniqueness check mid-morsel.
const PARTIAL_BYPASS_EARLY_REJECT_ROWS: usize = 4_096;
/// Minimum post-step rows required for a statistically stable Chao1 estimate.
const PARTIAL_BYPASS_MIN_PROBE_ROWS: usize = 8_192;
/// Minimum pool budget to safely buffer the canonical probe prefix in memory.
const PARTIAL_BYPASS_MIN_POOL_BYTES: usize = 64 << 20;
/// Maximum canonical leading morsels scanned during the probe.
const PARTIAL_BYPASS_MAX_PROBE_MORSELS: usize = 32;
/// Minimum observed sample uniqueness (cuts clustered keys like `l_orderkey` immediately).
const PARTIAL_BYPASS_MIN_SAMPLE_UNIQUENESS: f64 = 0.92;
/// Minimum Chao1-predicted full-worker uniqueness (`< 10%` partial reduction).
const PARTIAL_BYPASS_MIN_PREDICTED_UNIQUENESS: f64 = 0.90;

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
            !matches!(table.join_type, JoinType::Right | JoinType::Full)
        }
        StreamStep::UniqueGroup { .. }
        | StreamStep::PartialPassthrough { .. }
        | StreamStep::RowNumbers { .. }
        | StreamStep::Limit { .. } => false,
    })
}

/// Runs a deterministic canonical-prefix Chao1 probe over leading morsels of a fixed table scan
/// feeding a `HashAggMode::Partial` shuffle stage. When `< 10%` reduction is predicted across the
/// full worker shard, drains the probed morsels, emits their 1:1 partial-state rows directly into
/// `stream`, and appends `StreamStep::PartialPassthrough` to `steps` so all remaining morsels
/// stream through in parallel across drivers with 100% reproducible output multisets.
pub(super) fn try_bypass_partial_for_shuffle(
    agg_exec: &HashAggExec,
    dictionaries: &mut Vec<GroupDictionary>,
    output_schema: &Schema,
    source: &mut PipelineSource<'_>,
    steps: &[StreamStep],
    stream: &StreamingShuffle<'_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<StreamStep>, ExecError> {
    if !agg_exec.can_bypass_partial()
        || !steps_are_probe_safe(steps)
        || ctx
            .memory_pool
            .as_ref()
            .is_some_and(|p| p.limit_bytes() < PARTIAL_BYPASS_MIN_POOL_BYTES)
    {
        return Ok(None);
    }
    let PipelineSource::Table {
        source: tbl_src,
        morsels: ScanMorsels::Fixed(fixed),
        output_schema: scan_schema,
        metrics: src_metrics,
        scan_pass,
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

    let max_probe_morsels = (fixed.len() / 2).clamp(1, PARTIAL_BYPASS_MAX_PROBE_MORSELS);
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
    let mut buffered_batches: Vec<RowVector> = Vec::new();
    let mut probe_reservation =
        MemoryReservation::new(ctx.memory_pool.clone(), "Partial bypass canonical probe");
    let mut early_rejected = false;
    let mut consumed_morsels = 0usize;
    let mut consumed_est_rows = 0usize;
    let mut probe_rows = 0usize;
    let mut hashed_rows = 0usize;
    let mut f1 = 0usize;
    let mut f2 = 0usize;
    let mut probe_raw_rows = 0usize;
    let mut probe_raw_bytes = 0usize;
    let mut probe_raw_batches = 0u64;
    let probe_start = Instant::now();

    for morsel in fixed.iter().take(max_probe_morsels) {
        ctx.check_cancelled()?;
        let mut failure: Option<exn::Exn<ExecError>> = None;
        let mut step_out: Vec<RowVector> = Vec::new();
        let io = tbl_src.read_morsel_streaming(morsel, batch_size, headroom, &mut |mut batch| {
            let keep_reading = (|| -> exn::Result<bool, ExecError> {
                ctx.check_cancelled()?;
                if scan_schema.len() == batch.columns.len() {
                    batch.schema = Arc::clone(scan_schema);
                }
                let raw_rows = batch.active_rows();
                let raw_bytes = batch.decoded_bytes();
                probe_raw_rows = probe_raw_rows.saturating_add(raw_rows);
                probe_raw_bytes = probe_raw_bytes.saturating_add(raw_bytes);
                probe_raw_batches += 1;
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
                    let n = out_batch.num_rows;
                    if n == 0 {
                        continue;
                    }
                    if hashed_rows < PARTIAL_BYPASS_PROBE_ROWS {
                        hashes.resize(n, 0);
                        for (idx, expr) in agg_exec.group_exprs.iter().enumerate() {
                            let col = crate::expr_eval::eval_expr(expr, &out_batch)?;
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
                        hashed_rows = hashed_rows.saturating_add(n);
                    }
                    probe_rows = probe_rows.saturating_add(n);
                    let batch_bytes = out_batch.approx_memory_bytes();
                    if probe_reservation.try_grow(batch_bytes).is_err() {
                        early_rejected = true;
                        return Ok(false);
                    }
                    buffered_batches.push(out_batch);
                }
                if hashed_rows >= PARTIAL_BYPASS_EARLY_REJECT_ROWS {
                    let u_sample = (counts.len() as f64) / (hashed_rows as f64);
                    if u_sample < PARTIAL_BYPASS_MIN_SAMPLE_UNIQUENESS {
                        early_rejected = true;
                        return Ok(false);
                    }
                }
                Ok(true)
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
        consumed_morsels += 1;
        consumed_est_rows = consumed_est_rows.saturating_add(morsel.estimated_rows().max(1));
        if hashed_rows >= PARTIAL_BYPASS_PROBE_ROWS {
            break;
        }
    }

    let d_obs = counts.len();
    let est_total_rows =
        (probe_rows as f64) * (total_est_rows as f64 / consumed_est_rows.max(1) as f64);
    if !chao1_predicts_high_uniqueness(hashed_rows, d_obs, f1, f2, est_total_rows) {
        return Ok(None);
    }

    // Bypass confirmed: retire the probed morsels so they are not re-scanned, flush their
    // raw batches 1:1 into `stream`, and return the streaming passthrough step for the rest.
    let budget = &ctx.config.scan_byte_budget;
    budget.observe_scan(probe_raw_rows, probe_raw_bytes);
    for drained in fixed.drain(0..consumed_morsels) {
        if let Some(pass) = scan_pass.as_ref() {
            if let Some(bytes) = drained.planned_scan_bytes() {
                pass.complete(budget, bytes);
            }
        }
        budget.finish_split();
    }
    src_metrics.add_rows_out(probe_raw_rows as u64);
    src_metrics.add_batches_out(probe_raw_batches);
    src_metrics.add_output_bytes(probe_raw_bytes as u64);
    src_metrics.add_morsels(consumed_morsels as u64);
    src_metrics.add_wall_ns(probe_start.elapsed().as_nanos() as u64);

    let mut writer = stream.writer();
    for batch in buffered_batches.drain(..) {
        ctx.check_cancelled()?;
        let t0 = Instant::now();
        let rows = batch.active_rows() as u64;
        agg_exec.metrics.add_rows_in(rows);
        agg_exec.metrics.add_batches_in(1);
        let projected = agg_exec.project_raw_to_partial(&batch, &final_schema, |slot, col| {
            if let Some(dict) = dictionaries.iter().find(|d| d.group_slot == slot) {
                super::dictionary::decode_column(&col, dict.labels())
            } else {
                Ok(col)
            }
        })?;
        agg_exec
            .metrics
            .add_rows_out(projected.active_rows() as u64);
        agg_exec.metrics.add_batches_out(1);
        agg_exec.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        writer.push(projected)?;
    }
    probe_reservation.clear();
    writer.finish()?;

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
}
