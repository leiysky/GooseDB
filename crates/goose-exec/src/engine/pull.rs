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

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;

use fastant::Instant;
use goose_ir::GlobalContext;
use goose_ir::Schema;
use goose_ir::TenantTag;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::SinkCommitInfo;
use goose_vector::SpillRuntime;
use goose_vector::TableSource;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::CteResults;
use super::ExecutionContext;
use super::PhysicalPlan;
use super::PipelineSinkKind;
use super::RootBatches;
use super::SinkRuntime;
use super::finish_physical_profile;
use super::grouping::partial::PartialSink;
use super::grouping::partial::try_streaming_partial;
use super::result_worker::ResultProducer;
use super::result_worker::ResultWorkers;
use super::root_streams_through_pipeline;
use super::run_streaming_pipeline;
use crate::ExecutionConfig;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfile;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::MetricsSnapshot;
use crate::metrics::ProfileOperatorKind;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::charge_batch;

type ChargedBatch = (RowVector, MemoryReservation);
type PullItem = exn::Result<ChargedBatch, ExecError>;

struct PullSlotState {
    #[cfg(test)]
    before_wait: Option<mpsc::Sender<()>>,
    available: bool,
    closed: Option<ExecError>,
}

struct PullSlot {
    state: Mutex<PullSlotState>,
    cvar: Condvar,
}

impl PullSlot {
    fn new() -> Self {
        Self {
            state: Mutex::new(PullSlotState {
                #[cfg(test)]
                before_wait: None,
                available: true,
                closed: None,
            }),
            cvar: Condvar::new(),
        }
    }

    fn release(&self) {
        let mut state = self.state.lock();
        state.available = true;
        self.cvar.notify_one();
    }

    fn close(&self) {
        self.fail(ExecError::cancelled("Result stream was released"));
    }

    fn fail(&self, error: ExecError) {
        let mut state = self.state.lock();
        state.closed.get_or_insert(error);
        self.cvar.notify_all();
    }
}

struct PullSlotPermit<'a> {
    sink: &'a PhysicalPullSink,
    _gate: parking_lot::MutexGuard<'a, ()>,
    committed: bool,
}

impl Drop for PullSlotPermit<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.sink.slot.release();
        }
    }
}

impl PullSlotPermit<'_> {
    fn send(mut self, mut batch: ChargedBatch) -> exn::Result<(), ExecError> {
        if batch.0.active_rows() == 0 {
            return Ok(());
        }
        if let Some(schema) = &self.sink.schema_override {
            batch.0.schema = Arc::clone(schema);
        }
        if self.sink.cancelled.load(Ordering::Acquire) {
            return Err(ExecError::cancelled("Result stream was cancelled").into());
        }
        if let PullTarget::Output(sink) = &self.sink.target {
            return deliver_root_chunks(batch.0, sink)
                .inspect_err(|e| self.sink.slot.fail((**e).clone()));
        }
        self.committed = true;
        let PullTarget::Channel(sender) = &self.sink.target else {
            unreachable!()
        };
        if sender.send(Ok(batch)).is_err() {
            self.sink.slot.close();
            return Err(ExecError::cancelled("Result stream was released").into());
        }
        Ok(())
    }
}

enum PullStep {
    Batch(RowVector),
    Finished(Box<ExecutionProfile>),
}

enum PullSource {
    Buffered {
        receiver: mpsc::Receiver<PullItem>,
        producer: ResultProducer,
        slot: Arc<PullSlot>,
    },
    Inline(Box<dyn FnMut() -> exn::Result<PullStep, ExecError> + Send>),
}

/// Cancels a local result stream from any thread.
#[derive(Clone)]
pub struct StreamCancelHandle {
    cancelled: Arc<AtomicBool>,
    slot: Option<Arc<PullSlot>>,
}

impl StreamCancelHandle {
    /// Stops the stream's producer. A producer waiting for the consumer to take its
    /// previous batch wakes immediately, and the next pull reports cancellation.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        if let Some(slot) = &self.slot {
            slot.fail(ExecError::cancelled("Result stream was cancelled"));
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

/// Bounded local result stream. Streaming pipelines use a producer and one
/// charged output slot. Blocking roots run on first pull and retain their own
/// charged result cursor until consumed or dropped.
pub struct PhysicalPlanStream {
    source: Option<PullSource>,
    profile: Option<Box<ExecutionProfile>>,
    cancelled: Arc<AtomicBool>,
}

impl PhysicalPlanStream {
    /// Returns the execution profile after the stream has been consumed to completion.
    pub fn profile(&self) -> Option<&ExecutionProfile> {
        self.profile.as_deref()
    }

    /// Returns a handle that cancels this stream from any thread.
    pub fn cancel_handle(&self) -> StreamCancelHandle {
        let slot = match &self.source {
            Some(PullSource::Buffered { slot, .. }) => Some(Arc::clone(slot)),
            _ => None,
        };
        StreamCancelHandle {
            cancelled: Arc::clone(&self.cancelled),
            slot,
        }
    }

    fn close(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        if let Some(PullSource::Buffered {
            receiver,
            producer,
            slot,
        }) = self.source.take()
        {
            slot.close();
            drop(receiver);
            self.profile = producer.finish();
        }
    }
}

impl Drop for PhysicalPlanStream {
    fn drop(&mut self) {
        self.close();
    }
}

impl Iterator for PhysicalPlanStream {
    type Item = exn::Result<RowVector, ExecError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.source.as_ref()?;
        if self.cancelled.load(Ordering::Acquire) {
            // A batch buffered before the cancel must not reach the caller.
            self.close();
            return Some(Err(
                ExecError::cancelled("Result stream was cancelled").into()
            ));
        }
        let result = match self.source.as_mut()? {
            PullSource::Inline(pull) => pull(),
            PullSource::Buffered { receiver, slot, .. } => match receiver.recv() {
                Ok(item) => item.map(|(batch, charge)| {
                    drop(charge);
                    slot.release();
                    PullStep::Batch(batch)
                }),
                Err(_) => {
                    self.close();
                    return None;
                }
            },
        };
        match result {
            Ok(PullStep::Batch(batch)) => Some(Ok(batch)),
            Ok(PullStep::Finished(profile)) => {
                self.profile = Some(profile);
                self.close();
                None
            }
            Err(error) => {
                self.close();
                Some(Err(error))
            }
        }
    }
}

pub type RootOutput = Arc<dyn Fn(RowVector) -> exn::Result<(), ExecError> + Send + Sync>;

/// Bound decoded size even for constant/dictionary columns that expand during
/// Arrow conversion. A single indivisible row is delivered intact.
fn deliver_root_chunks(batch: RowVector, output: &RootOutput) -> exn::Result<(), ExecError> {
    let mut offset = 0;
    let mut count = batch.num_rows.min(16 << 10);
    while offset < batch.num_rows {
        if count > 1 && batch.decoded_bytes_in_range(offset..offset + count) > 1 << 20 {
            count = count.div_ceil(2);
            continue;
        }
        if count == batch.num_rows {
            return output(batch);
        }
        let slice = batch.slice(offset, count);
        if slice.active_rows() != 0 {
            output(slice)?;
        }
        offset += count;
        count = count.min(batch.num_rows - offset);
    }
    Ok(())
}

#[derive(Clone)]
enum PullTarget {
    Channel(mpsc::SyncSender<PullItem>),
    Output(RootOutput),
}

#[derive(Clone)]
pub(super) struct PhysicalPullSink {
    target: PullTarget,
    pool: Arc<MemoryPool>,
    cancelled: Arc<AtomicBool>,
    /// Set by `cancel_producer` on a driver error to retire sibling drivers without
    /// marking the caller's stream/job cancelled (so `PhysicalPlanStream::next`
    /// surfaces the real producer error rather than `Cancelled`).
    abort: Arc<AtomicBool>,
    schema_override: Option<Arc<Schema>>,
    send_gate: Arc<Mutex<()>>,
    slot: Arc<PullSlot>,
}

impl PhysicalPullSink {
    pub(super) fn for_output(
        output: RootOutput,
        pool: Arc<MemoryPool>,
        cancelled: Arc<AtomicBool>,
    ) -> Self {
        Self {
            target: PullTarget::Output(output),
            pool,
            cancelled,
            abort: Arc::default(),
            schema_override: None,
            send_gate: Arc::default(),
            slot: Arc::new(PullSlot::new()),
        }
    }

    fn acquire_slot(&self) -> exn::Result<PullSlotPermit<'_>, ExecError> {
        let gate = self.send_gate.lock();
        if self.cancelled.load(Ordering::Acquire) {
            return Err(ExecError::cancelled("Result stream was cancelled").into());
        }
        let mut state = self.slot.state.lock();
        while !state.available && state.closed.is_none() {
            let _wait =
                goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Wait("downstream"));
            #[cfg(test)]
            if let Some(ready) = state.before_wait.take() {
                ready.send(()).unwrap();
            }
            self.slot.cvar.wait(&mut state);
        }
        if let Some(error) = &state.closed {
            return Err(error.clone().into());
        }
        if self.cancelled.load(Ordering::Acquire) {
            return Err(ExecError::cancelled("Result stream was cancelled").into());
        }
        state.available = false;
        drop(state);
        Ok(PullSlotPermit {
            sink: self,
            _gate: gate,
            committed: false,
        })
    }

    pub(super) fn push(&self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.push_with_charge(batch, None)
    }

    pub(super) fn push_with_charge(
        &self,
        batch: RowVector,
        donor: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        if batch.active_rows() == 0 {
            return Ok(());
        }
        let permit = self.acquire_slot()?;
        let reservation = charge_batch(
            &batch,
            Some(Arc::clone(&self.pool)),
            "PhysicalPlanStream",
            donor,
        )?;
        permit.send((batch, reservation))
    }

    /// A live Grace table may own the bytes required for the output batch. Defer
    /// only a failed reservation, before calling the consumer or sending any rows.
    pub(super) fn push_or_defer(
        &self,
        batch: RowVector,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        if batch.active_rows() == 0 {
            return Ok(None);
        }
        let permit = self.acquire_slot()?;
        match charge_batch(&batch, Some(self.pool.clone()), "PhysicalPlanStream", None) {
            Ok(charge) => {
                permit.send((batch, charge))?;
                Ok(None)
            }
            Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => Ok(Some(batch)),
            Err(err) => Err(err),
        }
    }

    pub(super) fn producer_aborted(&self) -> bool {
        self.abort.load(Ordering::Acquire) || self.cancelled.load(Ordering::Acquire)
    }

    pub(super) fn cancel_producer(&self) {
        self.abort.store(true, Ordering::Release);
        self.slot.close();
    }

    fn with_schema_if_unset(&self, schema: Arc<Schema>) -> Self {
        Self {
            target: self.target.clone(),
            pool: Arc::clone(&self.pool),
            cancelled: Arc::clone(&self.cancelled),
            abort: Arc::clone(&self.abort),
            schema_override: self.schema_override.clone().or(Some(schema)),
            send_gate: Arc::clone(&self.send_gate),
            slot: Arc::clone(&self.slot),
        }
    }
}

fn stream_plan_into_sink(
    plan: &PhysicalPlan,
    sink: &PhysicalPullSink,
    ctx: &ExecutionContext<'_>,
    summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<ExecutionProfileNode, ExecError> {
    if let Some(profile) = try_streaming_partial(plan, PartialSink::Pull(sink), ctx)? {
        return Ok(profile);
    }
    if root_streams_through_pipeline(plan) {
        return Ok(run_streaming_pipeline(plan, PipelineSinkKind::Pull(sink), ctx)?.profile);
    }
    if let PhysicalPlan::Union { inputs, schema } = plan {
        let started = Instant::now();
        let union_sink = sink.with_schema_if_unset(Arc::new(schema.clone()));
        let mut children = Vec::with_capacity(inputs.len());
        let mut metrics = MetricsSnapshot::default();
        for input in inputs {
            ctx.check_cancelled()?;
            let child = stream_plan_into_sink(input, &union_sink, ctx, summary)?;
            metrics.rows_out = metrics.rows_out.saturating_add(child.metrics.rows_out);
            metrics.batches_out = metrics
                .batches_out
                .saturating_add(child.metrics.batches_out);
            children.push(child);
        }
        metrics.wall_time_ns = started.elapsed().as_nanos() as u64;
        return Ok(ExecutionProfileNode {
            kind: ProfileOperatorKind::Union,
            rf_meta: Default::default(),
            operator: "UnionExec".into(),
            metrics,
            children,
        });
    }
    let result = RootBatches::open(plan, ctx, summary)?;
    loop {
        ctx.check_cancelled()?;
        let permit = sink.acquire_slot()?;
        let Some(batch) = result.rows.next_charged_batch_checking(
            Some(Arc::clone(&sink.pool)),
            "PhysicalPlanStream",
            &|| ctx.check_cancelled(),
        )?
        else {
            break;
        };
        permit.send(batch)?;
    }
    Ok(result.finish())
}

pub(crate) fn execute_to_output(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    output: &RootOutput,
) -> exn::Result<(Vec<RowVector>, ExecutionProfile), ExecError> {
    ctx.check_cancelled()?;
    let started = Instant::now();
    let pool = MemoryPool::for_execution(ctx.memory_pool.as_ref(), ctx.config.memory_limit_bytes);
    let cache = CteResults::default();
    let (mut flow_sampler, _flow_scan, _flow_cpu, flow_registry) =
        match super::start_local_flow_sampler(plan, ctx, &pool) {
            Some((sampler, budget, cpu_scope)) => {
                let reg = sampler.registry();
                let scan = budget.enter();
                (Some(sampler), Some(scan), Some(cpu_scope), Some(reg))
            }
            None => (None, None, None, ctx.flow_registry.clone()),
        };
    // The output sink and every check derived from this context share one flag.
    let cancelled = ctx.shared_cancelled.clone().unwrap_or_default();
    let ctx = ExecutionContext {
        cte_results: Some(&cache),
        memory_pool: Some(pool.clone()),
        flow_registry,
        shared_cancelled: Some(Arc::clone(&cancelled)),
        ..ctx.clone()
    };
    let sink = PhysicalPullSink::for_output(output.clone(), pool.clone(), cancelled);
    let mut summary = None;
    let body = cache.register_root_ctes(plan, ctx.flow_registry.as_deref());
    let node = stream_plan_into_sink(body, &sink, &ctx, &mut summary)
        .map_err(|e| super::spill_guidance(e, &ctx))?;
    let profile = finish_physical_profile(started, node, summary, &ctx, &pool);
    if let Some(sampler) = &mut flow_sampler {
        sampler.finish();
    }
    Ok((Vec::new(), profile))
}

fn inline_root(mut plan: &PhysicalPlan) -> bool {
    while let PhysicalPlan::WithCtes { body, .. } = plan {
        plan = body;
    }
    // A partial aggregate and UNION can emit before their inputs finish. Sinks
    // preserve the existing producer lifecycle for writes.
    if !root_streams_through_pipeline(plan) {
        return !matches!(
            plan,
            PhysicalPlan::Union { .. }
                | PhysicalPlan::Sink { .. }
                | PhysicalPlan::HashAgg {
                    mode: crate::HashAggMode::Partial,
                    ..
                }
        );
    }
    // Project/Filter above a global aggregate has at most one result row.
    // Larger pipelined outputs must keep their original bounded backpressure.
    while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = plan {
        plan = input;
    }
    matches!(plan, PhysicalPlan::HashAgg { group_exprs, mode: crate::HashAggMode::Single, default_groups, .. }
        if group_exprs.is_empty() && default_groups.is_empty())
}

/// Query-scoped resources captured before an owned plan and catalog enter a local result stream.
pub struct LocalStreamContext {
    config: ExecutionConfig,
    sink: Option<Arc<dyn SinkRuntime>>,
    spill: Option<Arc<dyn SpillRuntime>>,
    pool: Arc<MemoryPool>,
    parent_cancelled: Option<Arc<AtomicBool>>,
    cancelled: Arc<AtomicBool>,
    global: Arc<GlobalContext>,
    tenant: TenantTag,
    ctes: CteResults,
}

impl LocalStreamContext {
    fn run<T>(
        &self,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        flow_registry: Option<Arc<crate::flow::FlowRegistry>>,
        work: impl FnOnce(&ExecutionContext<'_>) -> exn::Result<T, ExecError>,
    ) -> exn::Result<T, ExecError> {
        let _global = self.global.enter();
        let _tenant = self.tenant.enter();
        let _deadline = self.config.query_deadline.enter();
        let _scan_budget = self.config.scan_byte_budget.enter();
        let _cpu = self.config.scan_byte_budget.enter_query_cpu();
        let ctx = ExecutionContext {
            cte_results: Some(&self.ctes),
            cancelled: Some(&self.cancelled),
            parent_cancelled: self.parent_cancelled.as_deref(),
            shared_cancelled: Some(Arc::clone(&self.cancelled)),
            sink_runtime: self.sink.clone(),
            spill_runtime: self.spill.clone(),
            memory_pool: Some(Arc::clone(&self.pool)),
            flow_registry,
            ..ExecutionContext::local(&self.config, catalog)
        };
        catch_unwind(AssertUnwindSafe(|| work(&ctx)))
            .unwrap_or_else(
                |_| Err(ExecError::internal("Physical result producer panicked").into()),
            )
            .map_err(|e| super::spill_guidance(e, &ctx))
    }
}

/// Opens a local result stream using the query's catalog and execution scopes.
pub fn execute_physical_plan_stream(
    plan: &PhysicalPlan,
    context: &ExecutionContext<'_>,
) -> exn::Result<PhysicalPlanStream, ExecError> {
    LocalStreamContext::capture(context)?.open(plan.clone(), context.catalog.clone())
}

impl LocalStreamContext {
    /// Capture cancellation, budgets, runtimes and tenant scopes without retaining catalog borrows.
    pub fn capture(context: &ExecutionContext<'_>) -> exn::Result<Self, ExecError> {
        let mut config = context.config.clone();
        if config.query_deadline.remaining_ms().is_none() {
            config.query_deadline = QueryDeadline::current();
        }
        if config.scan_byte_budget.remaining().is_none() {
            config.scan_byte_budget = ScanByteBudget::current();
        }
        context.check_cancelled()?;
        let pool =
            MemoryPool::for_execution(context.memory_pool.as_ref(), config.memory_limit_bytes);
        Ok(Self {
            config,
            sink: context.sink_runtime.clone(),
            spill: context.spill_runtime.clone(),
            pool,
            parent_cancelled: context.shared_cancelled.clone(),
            cancelled: Arc::new(AtomicBool::new(false)),
            global: GlobalContext::current(),
            tenant: TenantTag::current(),
            ctes: CteResults::default(),
        })
    }

    /// Transfer a bound physical plan and its catalog snapshot into the stream.
    pub fn open(
        mut self,
        plan: PhysicalPlan,
        catalog: HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<PhysicalPlanStream, ExecError> {
        let pool = Arc::clone(&self.pool);
        let cancelled = Arc::clone(&self.cancelled);
        let flow_enabled = {
            let _global = self.global.enter();
            crate::flow::resolve_config().is_some()
        };
        if flow_enabled {
            if !self.config.scan_byte_budget.tracks_progress() {
                self.config.scan_byte_budget =
                    ScanByteBudget::tracked(self.config.scan_byte_budget.remaining());
            }
            if self.config.scan_byte_budget.query_cpu().is_none() {
                self.config
                    .scan_byte_budget
                    .set_cpu_capacity(self.config.num_drivers.max(1));
            }
        }
        let source = if inline_root(&plan) {
            let mut output = None;
            let mut flow_sampler: Option<crate::flow::FlowSampler> = None;
            PullSource::Inline(Box::new(move || {
                let existing_reg = flow_sampler
                    .as_ref()
                    .map(crate::flow::FlowSampler::registry);
                self.run(&catalog, existing_reg, |ctx| {
                    ctx.check_cancelled()?;
                    if output.is_none() {
                        let started = Instant::now();
                        let mut summary = None;
                        if flow_enabled && flow_sampler.is_none() {
                            flow_sampler = crate::flow::FlowSampler::start_local(
                                &plan,
                                Arc::clone(&pool),
                                ctx.spill_runtime.clone(),
                                self.config.scan_byte_budget.clone(),
                                ctx.config.query_hash.as_deref(),
                                ctx.config.build_commit.as_deref(),
                            );
                        }
                        let flow_registry = flow_sampler
                            .as_ref()
                            .map(crate::flow::FlowSampler::registry);
                        let exec_ctx = ExecutionContext {
                            flow_registry,
                            ..ctx.clone()
                        };
                        let body = self
                            .ctes
                            .register_root_ctes(&plan, exec_ctx.flow_registry.as_deref());
                        let result = RootBatches::open(body, &exec_ctx, &mut summary)?;
                        output = Some((result, summary, started));
                    }
                    let rows = &output.as_ref().unwrap().0.rows;
                    while let Some((batch, _charge)) = rows.next_charged_batch_checking(
                        Some(Arc::clone(&pool)),
                        "PhysicalPlanStream",
                        &|| ctx.check_cancelled(),
                    )? {
                        if batch.active_rows() != 0 {
                            return Ok(PullStep::Batch(batch));
                        }
                    }
                    let (result, summary, started) = output.take().unwrap();
                    let profile =
                        finish_physical_profile(started, result.finish(), summary, ctx, &pool);
                    if let Some(mut sampler) = flow_sampler.take() {
                        sampler.finish();
                    }
                    Ok(PullStep::Finished(Box::new(profile)))
                })
            }))
        } else {
            let (sender, receiver) = mpsc::sync_channel(1);
            let slot = Arc::new(PullSlot::new());
            let sink = PhysicalPullSink {
                target: PullTarget::Channel(sender.clone()),
                pool,
                cancelled: Arc::clone(&cancelled),
                abort: Arc::default(),
                schema_override: None,
                send_gate: Arc::new(Mutex::new(())),
                slot: Arc::clone(&slot),
            };
            let workers = self
                .global
                .extension_or_init(|ctx| ResultWorkers::new(ctx.available_parallelism()));
            let producer = workers
                .start(move || {
                    let result = self.run(&catalog, None, |ctx| {
                        let started = Instant::now();
                        let mut summary = None;
                        let mut flow_sampler = if flow_enabled {
                            crate::flow::FlowSampler::start_local(
                                &plan,
                                Arc::clone(&sink.pool),
                                ctx.spill_runtime.clone(),
                                self.config.scan_byte_budget.clone(),
                                ctx.config.query_hash.as_deref(),
                                ctx.config.build_commit.as_deref(),
                            )
                        } else {
                            None
                        };
                        let flow_registry = flow_sampler
                            .as_ref()
                            .map(crate::flow::FlowSampler::registry);
                        let exec_ctx = ExecutionContext {
                            flow_registry,
                            ..ctx.clone()
                        };
                        let body = self
                            .ctes
                            .register_root_ctes(&plan, exec_ctx.flow_registry.as_deref());
                        let node = stream_plan_into_sink(body, &sink, &exec_ctx, &mut summary)?;
                        let profile =
                            finish_physical_profile(started, node, summary, &exec_ctx, &sink.pool);
                        if let Some(sampler) = &mut flow_sampler {
                            sampler.finish();
                        }
                        Ok(Box::new(profile))
                    });
                    match result {
                        Ok(profile) => Some(profile),
                        Err(error) => {
                            sink.slot.close();
                            // A cancelled consumer reports the cancellation itself and
                            // may never drain a full channel.
                            if sink.cancelled.load(Ordering::Acquire) {
                                let _ = sender.try_send(Err(error));
                            } else {
                                let _ = sender.send(Err(error));
                            }
                            None
                        }
                    }
                })
                .map_err(|e| ExecError::internal(format!("Could not start result stream: {e}")))?;
            PullSource::Buffered {
                receiver,
                producer,
                slot,
            }
        };
        Ok(PhysicalPlanStream {
            source: Some(source),
            profile: None,
            cancelled,
        })
    }
}

pub struct BoundedBatchCollector {
    batches: Vec<RowVector>,
    reservations: Vec<MemoryReservation>,
    pool: Arc<MemoryPool>,
}

impl BoundedBatchCollector {
    pub fn new(pool: Arc<MemoryPool>) -> Self {
        Self {
            batches: Vec::new(),
            reservations: Vec::new(),
            pool,
        }
    }

    pub fn extend(
        &mut self,
        batches: impl IntoIterator<Item = RowVector>,
    ) -> exn::Result<(), ExecError> {
        for batch in batches {
            let charge = charge_batch(&batch, Some(Arc::clone(&self.pool)), "ResultCollect", None)?;
            self.push_charged((batch, charge));
        }
        Ok(())
    }

    fn push_charged(&mut self, (batch, reservation): ChargedBatch) {
        self.batches.push(batch);
        self.reservations.push(reservation);
    }

    pub fn into_batches(self) -> Vec<RowVector> {
        self.batches
    }

    pub(super) fn collect(
        stream: &BatchStream,
        pool: &Arc<MemoryPool>,
        check: crate::spill_buffer::CheckCancelled<'_>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let mut collector = Self::new(Arc::clone(pool));
        while let Some(batch) =
            stream.next_charged_batch_checking(Some(Arc::clone(pool)), "ResultCollect", check)?
        {
            collector.push_charged(batch);
        }
        Ok(collector.into_batches())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn cancel_handle_wakes_producer_waiting_for_the_consumer() {
        let (sender, _receiver) = mpsc::sync_channel(1);
        let slot = Arc::new(PullSlot::new());
        let cancelled = Arc::new(AtomicBool::new(false));
        let sink = PhysicalPullSink {
            target: PullTarget::Channel(sender),
            pool: MemoryPool::new(1 << 20),
            cancelled: Arc::clone(&cancelled),
            abort: Arc::default(),
            schema_override: None,
            send_gate: Arc::default(),
            slot: Arc::clone(&slot),
        };
        // The consumer has not taken the previous batch yet.
        let (ready, waiting) = mpsc::channel();
        {
            let mut state = slot.state.lock();
            state.available = false;
            state.before_wait = Some(ready);
        }
        let (done_tx, done_rx) = mpsc::channel();
        let producer = std::thread::spawn(move || {
            let outcome = sink.acquire_slot().map(drop);
            done_tx.send(outcome.map_err(|e| e.code)).unwrap();
        });
        // The producer signals under the slot lock. Cancellation acquires it after wait
        // parks the producer, so this exercises the wakeup even on a busy runner.
        waiting.recv_timeout(Duration::from_secs(5)).unwrap();
        let handle = StreamCancelHandle {
            cancelled,
            slot: Some(slot),
        };
        handle.cancel();
        assert!(handle.is_cancelled());
        assert_eq!(
            done_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            Err(goose_ir::ErrorCode::Cancelled)
        );
        producer.join().unwrap();
    }
}
