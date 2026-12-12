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
use std::net::SocketAddr;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;

use exn::Exn;
use goose_ir::ErrorCode;
use goose_vector::IoError;
use goose_vector::MemoryTableSource;
use goose_vector::STAGE_SOURCE_KIND_IO;
use goose_vector::STAGE_SOURCE_KIND_MEMORY;
use goose_vector::ShuffleStore;
use goose_vector::SinkRuntime;
use goose_vector::TableSource;
use goose_vector::WorkerStorageProvider;
use goose_vector::try_encode_row_vector_chunk_compressed;
use parking_lot::Mutex;

use super::ActiveTaskGuard;
use super::exchange_stream::StageStreamParams;
use super::exchange_stream::build_stage_exchange_stream_override;
use super::exchange_stream::virtual_bucket_assignment_for_stage;
use super::open_worker_shuffle_store;
use super::open_worker_spill_runtime;
use crate::config::ExecutionConfig;
use crate::config::ExecutionMode;
use crate::distributed::DistributedError;
use crate::distributed::inbox::WorkerInbox;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::EncodedStageScan;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::ObjectStoreShuffleSpec;
use crate::distributed::protocol::OutgoingExchange;
use crate::distributed::protocol::WireMessage;
use crate::distributed::shuffle::ShuffleTransport;
use crate::distributed::shuffle::with_streaming_shuffle_with_transport;
use crate::distributed::slots::WorkerSlots;
use crate::distributed::slots::worker_capacity;
use crate::distributed::transport::RpcAuthScope;
use crate::distributed::transport::RpcAuthToken;
use crate::distributed::transport::clear_credit_connections;
use crate::distributed::transport::mux::MuxServer;
use crate::distributed::transport::send_rpc_typed;
use crate::distributed::transport::send_scan_charge;
use crate::distributed::transport::start_stage_listener;
use crate::engine::ExchangeStreamOverride;
use crate::engine::ExecutionContext;
use crate::engine::execute_physical_plan;
use crate::memory_pool::MemoryPool;
use crate::metrics::ExecutionProfileNode;
use crate::planner::PhysicalPlan;
use crate::pool::MorselThreadPool;

/// Multi-threaded TCP Worker node running a `ShuffleServer` and executing physical stages.
pub struct WorkerNode {
    addr: SocketAddr,
    pub(super) state: Arc<WorkerState>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

/// Numeric metadata only. Never expose the stage plan or credentials to the observer.
#[derive(Clone, Copy, Debug)]
pub struct FragmentContext {
    pub execution: u64,
    pub stage: u64,
    pub fragment: usize,
    pub attempt: Option<u64>,
    pub dispatched_bytes: Option<u64>,
    pub worker_limit_bytes: Option<usize>,
    pub worker_pool_bytes: Option<usize>,
    pub slot_capacity: usize,
}

/// Observes only physical fragment dispatch and its terminal reply.
pub type FragmentObserver =
    Box<dyn Fn(FragmentContext) -> Box<dyn FnOnce(&WireMessage) + Send> + Send + Sync>;

pub(crate) struct WorkerState {
    observer: Option<FragmentObserver>,
    retained: Arc<crate::distributed::retained::RetainedFrames>,
    slots: Arc<WorkerSlots>,
    cpu_pool: Arc<MorselThreadPool>,
    reads: Arc<super::exchange_stream::RemoteReads>,
    instance_id: u64,
    auth: Option<RpcAuthToken>,
    storage: Option<Arc<dyn WorkerStorageProvider>>,
    config: ExecutionConfig,
    pub(super) inbox: Arc<WorkerInbox>,
    pub(super) memory: Arc<MemoryPool>,
    active_tasks: AtomicUsize,
    accepting_stages: Mutex<bool>,
}

impl WorkerState {
    fn stage_limit(&self, requested: Option<u64>) -> usize {
        let requested = requested
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(usize::MAX);
        self.config
            .memory_limit_bytes
            .unwrap_or(usize::MAX)
            .min(requested)
    }

    fn stage_pool(&self, requested: Option<u64>) -> Arc<MemoryPool> {
        self.memory.child(self.stage_limit(requested))
    }

    /// Every pool below a job's stage, including each execution's and the shuffle
    /// decoders', arbitrates through the job's arbiter. A decoder refused memory can then
    /// spill aggregation or join state of any of the job's stages on this worker.
    fn job_stage_pool(&self, job_id: u64, requested: Option<u64>) -> Arc<MemoryPool> {
        let limit = self.stage_limit(requested);
        match self.inbox.job_spill_arbiter(job_id, limit) {
            Some(arbiter) => {
                self.retained.set_job_arbiter(job_id, arbiter.clone());
                self.memory.child_with_arbiter(limit, arbiter)
            }
            None => self.memory.child(limit),
        }
    }

    fn status_reply(&self, active: usize) -> WireMessage {
        WireMessage::Pong {
            instance_id: self.instance_id,
            cpu_cores: self.cpu_cores() as u32,
            slot_capacity: self.slots.capacity() as u32,
            active_tasks: u32::try_from(active).unwrap_or(u32::MAX),
        }
    }

    pub(crate) fn cpu_cores(&self) -> usize {
        self.cpu_pool.num_workers()
    }

    pub(crate) fn active_tasks(&self) -> usize {
        self.active_tasks.load(Ordering::Relaxed)
    }
}

impl WorkerNode {
    /// Number of persistent CPU workers available to execute this node's stages.
    pub fn cpu_cores(&self) -> usize {
        self.state.cpu_cores()
    }

    /// Number of concurrent stage slots advertised to the coordinator.
    pub fn slot_capacity(&self) -> usize {
        self.state.slots.capacity()
    }

    /// Effective root, shuffle and default stage budgets, in bytes.
    pub fn memory_limits(&self) -> (usize, usize, usize) {
        (
            self.state.memory.limit_bytes(),
            self.state.retained.limit_bytes(),
            self.state.stage_pool(None).limit_bytes(),
        )
    }

    pub fn start(bind_addr: &str, config: ExecutionConfig) -> exn::Result<Self, DistributedError> {
        Self::start_inner(bind_addr, config, None, None, None)
    }

    pub fn start_with_storage(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_with_storage_and_token(bind_addr, config, storage, None)
    }

    pub fn start_with_storage_and_token(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(bind_addr, config, Some(storage), auth, None)
    }

    pub fn start_with_optional_observer(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(bind_addr, config, Some(storage), auth, observer)
    }

    fn start_inner(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Option<Arc<dyn WorkerStorageProvider>>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        let memory =
            MemoryPool::new(super::super::slots::worker_memory_budget().unwrap_or(usize::MAX));
        // An explicit worker budget must be attainable. A job's per-stage ceiling,
        // in contrast, can legitimately be tighter or looser on each worker.
        if let Some(requested) = config.memory_limit_bytes
            && (requested == 0 || requested > memory.limit_bytes())
        {
            return Err(DistributedError::new(
                ErrorCode::InvalidSql,
                format!(
                    "Worker memory_limit (--memory-limit) requested {requested} bytes, expected 1..={} bytes (worker pool, half of available host/container memory)",
                    memory.limit_bytes()
                ),
            ).into());
        }
        let stage_shuffle_cap = config
            .memory_limit_bytes
            .map_or(usize::MAX, |limit| (limit / 2).max(1));
        let shuffle_limit =
            if config.worker_inbox_limit_bytes == crate::config::DEFAULT_WORKER_INBOX_LIMIT_BYTES {
                if stage_shuffle_cap != usize::MAX {
                    stage_shuffle_cap
                } else {
                    config.worker_inbox_limit_bytes
                }
            } else {
                config.worker_inbox_limit_bytes.min(stage_shuffle_cap)
            };
        let shuffle_pool = memory.child(shuffle_limit);
        let listener = TcpListener::bind(bind_addr).map_err(|e| {
            DistributedError::transport(format!("Worker bind error on {bind_addr}: {e}"))
        })?;
        let addr = listener
            .local_addr()
            .map_err(|e| DistributedError::transport(format!("local_addr error: {e}")))?;
        let shutdown = Arc::new(AtomicBool::new(false));
        let cpu_workers = config.num_drivers.min(super::super::transport::host_cpus());
        let state = Arc::new(WorkerState {
            observer,
            retained: Arc::new(
                crate::distributed::retained::RetainedFrames::new_with_force_spill(
                    shuffle_pool.clone(),
                    config.shuffle_force_spill,
                ),
            ),
            slots: Arc::new(WorkerSlots::new(worker_capacity(
                config.num_drivers,
                config.memory_limit_bytes,
            ))),
            reads: Arc::new(super::exchange_stream::RemoteReads::for_cores(cpu_workers)),
            cpu_pool: Arc::new(MorselThreadPool::for_worker(cpu_workers)),
            instance_id: super::next_distributed_job_id(),
            auth: auth.clone(),
            storage,
            config,
            inbox: Arc::new(WorkerInbox::with_pool(shuffle_pool)),
            memory,
            active_tasks: AtomicUsize::new(0),
            accepting_stages: Mutex::new(true),
        });

        let st = Arc::clone(&state);
        let sh = Arc::clone(&shutdown);
        let handle = start_stage_listener(
            listener,
            Arc::clone(&shutdown),
            false,
            auth,
            Some(MuxServer::new(
                state.inbox.clone(),
                state.config.worker_inbox_limit_bytes,
                state.config.exchange_credit_window_bytes,
            )),
            move |msg, socket| handle_stage_request(msg, &st, &sh, socket),
        )
        .map_err(|e| DistributedError::transport(format!("Worker listen error: {e}")))?;

        Ok(Self {
            addr,
            state,
            shutdown,
            handle: Some(handle),
        })
    }

    pub fn instance_id(&self) -> u64 {
        self.state.instance_id
    }

    pub fn addr(&self) -> String {
        self.addr.to_string()
    }

    pub fn active_tasks(&self) -> usize {
        self.state.active_tasks.load(Ordering::Relaxed)
    }

    pub fn begin_drain(&self) {
        *self.state.accepting_stages.lock() = false;
    }

    pub fn stop(&mut self) {
        self.begin_drain();
        self.shutdown.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            h.thread().unpark();
            let _ = h.join();
        }
    }
}

impl Drop for WorkerNode {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
pub(crate) fn handle_worker_request(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
) -> WireMessage {
    handle_stage_request(msg, state, shutdown, None)
}

pub(super) fn handle_stage_request(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
    socket: Option<std::net::TcpStream>,
) -> WireMessage {
    let finished = state.observer.as_ref().and_then(|observe| {
        let (job, stage, shard, dispatched, attempt) = match &msg {
            WireMessage::RunStage {
                job_id,
                stage_id,
                worker_id,
                memory_limit_bytes,
                outgoing,
                root_attempt,
                ..
            } => (
                *job_id,
                *stage_id,
                *worker_id,
                *memory_limit_bytes,
                outgoing
                    .as_ref()
                    .and_then(|out| out.attempt)
                    .or(*root_attempt),
            ),
            WireMessage::RunSinkStage {
                job_id,
                stage_id,
                worker_id,
                memory_limit_bytes,
                ..
            } => (*job_id, *stage_id, *worker_id, *memory_limit_bytes, None),
            _ => return None,
        };
        let pool = state.memory.limit_bytes();
        Some(observe(FragmentContext {
            execution: job,
            stage: stage & !super::PREPARED_STAGE,
            fragment: shard,
            attempt,
            dispatched_bytes: dispatched,
            worker_limit_bytes: state.config.memory_limit_bytes,
            worker_pool_bytes: (pool != usize::MAX).then_some(pool),
            slot_capacity: state.slots.capacity(),
        }))
    });
    let reply = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        dispatch_worker_request(msg, state, shutdown, socket)
    }))
    .unwrap_or_else(|_| WireMessage::error(ErrorCode::Internal, "Worker request panicked"));
    if let Some(finish) = finished {
        finish(&reply);
    }
    reply
}

fn dispatch_worker_request(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
    socket: Option<std::net::TcpStream>,
) -> WireMessage {
    let _auth = RpcAuthScope::enter(state.auth.as_ref());
    let _active_stage = if msg.is_blocking_stage_message() {
        let accepting = state.accepting_stages.lock();
        if !*accepting {
            return WireMessage::error(ErrorCode::Transport, "Worker is draining");
        }
        Some(ActiveTaskGuard::new(&state.active_tasks))
    } else {
        None
    };
    let _job_stage = match &msg {
        WireMessage::RunStage {
            job_id,
            stage_id,
            incoming_exchanges,
            ..
        }
        | WireMessage::RunSinkStage {
            job_id,
            stage_id,
            incoming_exchanges,
            ..
        } => {
            let live_inputs = if stage_id & super::PREPARED_STAGE != 0 {
                Some({
                    // A producer can read already committed or pushed predecessors.
                    if matches!(&msg, WireMessage::RunStage { outgoing: Some(out), .. } if out.stream_overlap)
                    {
                        &[][..]
                    } else {
                        incoming_exchanges.as_slice()
                    }
                })
            } else if incoming_exchanges
                .iter()
                .any(|input| input.producer_addrs.is_empty())
                || matches!(&msg, WireMessage::RunStage { outgoing: Some(out), .. } if out.attempt.is_none())
            {
                // A fresh worker at this address cannot own this job’s pushed inbox.
                Some(&[][..])
            } else {
                None
            };
            match state.inbox.enter_stage(*job_id, live_inputs) {
                Ok(guard) => Some(guard),
                Err(e) => return WireMessage::error(e.code, e.message),
            }
        }
        _ => None,
    };
    let _cpu = MorselThreadPool::enter_worker(Some(state.cpu_pool.clone()));
    let _stage_ticket = if let Some(work) = msg.stage_identity() {
        let cancelled = match &msg {
            WireMessage::RunStage { job_id, .. } | WireMessage::RunSinkStage { job_id, .. } => {
                match state.inbox.flag(*job_id) {
                    Ok(flag) => flag,
                    Err(e) => return WireMessage::error(e.code, e.message),
                }
            }
            _ => Arc::new(AtomicBool::new(false)),
        };
        let reserved = match state.inbox.take_pipeline_ticket(work.0, work.1) {
            Ok(None) if work.1 & super::PREPARED_STAGE != 0 => {
                return WireMessage::error(
                    ErrorCode::Transport,
                    "Prepared stage missing on worker",
                );
            }
            Ok(ticket) => ticket,
            Err(e) => return WireMessage::error(e.code, e.message),
        };
        match reserved.map_or_else(
            || {
                state
                    .slots
                    .demand(msg.stage_tenant(), work, cancelled, msg.stage_deadline())
                    .and_then(|demand| demand.acquire())
            },
            Ok,
        ) {
            Ok(ticket) => Some(ticket),
            Err(e) => return WireMessage::error(e.code, e.message),
        }
    } else {
        None
    };
    let _tenant = msg.stage_tenant().enter();
    let deadline = msg.stage_deadline();
    let _scope = deadline.enter();
    let scan_budget = match &msg {
        WireMessage::RunStage {
            job_id,
            stage_id,
            worker_id,
            num_workers,
            ..
        }
        | WireMessage::RunSinkStage {
            job_id,
            stage_id,
            worker_id,
            num_workers,
            ..
        } => state
            .inbox
            .static_progress(*job_id)
            .expect("active stage owns job")
            .with_stage_limit(msg.stage_scan_limit())
            .with_scan_shard(*job_id, *stage_id, *worker_id, *num_workers),
        _ => Default::default(),
    };
    let scan_budget = match msg.stage_identity() {
        Some((job, _)) => scan_budget.with_remote_charge(state.inbox.scan_charge(job)),
        None => scan_budget,
    };
    scan_budget.set_cpu_capacity(state.cpu_cores());
    let _query_cpu = scan_budget.enter_query_cpu();
    let _scan_scope = scan_budget.enter();
    if deadline.remaining_ms() == Some(0) {
        return WireMessage::error(ErrorCode::Cancelled, "Query deadline expired");
    }
    let wire_err = |e: DistributedError| WireMessage::from_distributed(e);
    let io_err = |e: Exn<IoError>| WireMessage::from_distributed(DistributedError::from_io_exn(&e));
    let require_storage = || -> exn::Result<&Arc<dyn WorkerStorageProvider>, IoError> {
        state.storage.as_ref().ok_or_else(|| {
            Exn::new(IoError::internal(
                "Worker has no WorkerStorageProvider configured",
            ))
        })
    };
    match msg {
        WireMessage::ReadStaticProgress { job_id } => {
            let budget = state.inbox.static_progress(job_id).unwrap_or_default();
            budget.set_cpu_capacity(state.cpu_cores());
            let mut sample = budget.worker_snapshot();
            let (mem_bytes, live_disk_bytes) = state.inbox.job_resource_bytes(job_id);
            sample.mem_bytes = mem_bytes;
            sample.live_disk_bytes = live_disk_bytes;
            WireMessage::StaticProgress { sample }
        }
        WireMessage::Shutdown => {
            *state.accepting_stages.lock() = false;
            shutdown.store(true, Ordering::Release);
            WireMessage::Ack
        }
        WireMessage::PreparePipelineStage {
            job_id,
            stage_id,
            reserve,
            tenant,
            deadline,
        } => {
            if !reserve {
                let _ = state.inbox.take_pipeline_ticket(job_id, stage_id);
                return WireMessage::Ack;
            }
            let flag = match state.inbox.pipeline_flag(job_id) {
                Ok(flag) => flag,
                Err(e) => return wire_err(e),
            };
            match state
                .slots
                .demand(
                    tenant,
                    (job_id, stage_id & !super::PREPARED_STAGE),
                    flag.clone(),
                    deadline,
                )
                .and_then(|demand| demand.request())
            {
                Ok(ticket) if ticket.granted() => {
                    match state
                        .inbox
                        .set_pipeline_ticket(job_id, stage_id, &flag, ticket, deadline)
                    {
                        Ok(()) if stage_id & super::PREPARED_STAGE != 0 => {
                            state.status_reply(state.active_tasks())
                        }
                        Ok(()) => WireMessage::Ack,
                        Err(e) => wire_err(e),
                    }
                }
                Ok(_) => WireMessage::PipelineBusy,
                Err(e) => WireMessage::error(e.code, e.message),
            }
        }
        WireMessage::ReadWorkerSlots { after } => WireMessage::WorkerSlots {
            instance_id: state.instance_id,
            snapshot: {
                let mut snapshot = state.slots.snapshot(after);
                snapshot.drivers = state.cpu_pool.worker_usage();
                (snapshot.remote_payload_bytes, snapshot.remote_read_ns) = state.reads.snapshot();
                snapshot
            },
        },
        WireMessage::Ping { version }
            if version != crate::distributed::protocol::PROTOCOL_VERSION =>
        {
            let error = crate::distributed::protocol::incompatible_version(version);
            WireMessage::error(error.code, error.message)
        }
        WireMessage::Ping { .. } if !*state.accepting_stages.lock() => {
            WireMessage::error(ErrorCode::Transport, "Worker is draining")
        }
        WireMessage::Ping { .. } => state.status_reply(state.active_tasks()),
        WireMessage::OpenJob {
            profile_shuffle,
            job_id,
            scan_credit: Some((worker, endpoint)),
            read_limits,
        } => {
            let spill = match open_worker_spill_runtime(state.storage.as_ref()) {
                Ok(rt) => rt,
                Err(e) => return wire_err(e),
            };
            let auth = state.auth.clone();
            let charge = Arc::new(move |bytes: usize| {
                let msg = WireMessage::ChargeScanBytes {
                    job_id,
                    worker: worker.clone(),
                    bytes: bytes as u64,
                };
                let _auth = RpcAuthScope::enter(auth.as_ref());
                match send_scan_charge(&endpoint, &msg) {
                    Ok(WireMessage::Ack) => Ok(()),
                    Ok(WireMessage::Error { code, message, .. }) => {
                        Err(goose_vector::IoError::new(code, message))
                    }
                    Ok(_) => Err(goose_vector::IoError::transport(
                        "Unexpected scan credit response",
                    )),
                    Err(e) => Err(goose_vector::IoError::new(e.code, e.message.clone())),
                }
            });
            state
                .inbox
                .open_with_read_limits(job_id, spill, Some(charge), read_limits, profile_shuffle)
                .map_or_else(io_err, |()| WireMessage::Ack)
        }
        WireMessage::OpenJob {
            profile_shuffle,
            job_id,
            scan_credit: None,
            read_limits,
        } => {
            let spill_rt = match open_worker_spill_runtime(state.storage.as_ref()) {
                Ok(rt) => rt,
                Err(e) => return wire_err(e),
            };
            state
                .inbox
                .open_with_read_limits(job_id, spill_rt, None, read_limits, profile_shuffle)
                .map_or_else(io_err, |()| WireMessage::Ack)
        }
        WireMessage::ClearJob { job_id } | WireMessage::CancelJob { job_id } => {
            let profile = state.inbox.shuffle_profile(job_id);
            let drained = state.inbox.clear(job_id);
            state.retained.clear(job_id);
            state.reads.clear_job_targets(job_id);
            clear_credit_connections(job_id);
            drained.map_or_else(wire_err, |()| {
                if matches!(msg, WireMessage::ClearJob { .. }) {
                    // A different pipeline can own a reserved ticket before its stage starts.
                    let active = state
                        .active_tasks()
                        .max(usize::from(state.slots.has_demand()));
                    match profile {
                        Some(recorder) => WireMessage::ShuffleProfile {
                            instance_id: state.instance_id,
                            active_tasks: u32::try_from(active).unwrap_or(u32::MAX),
                            edges: recorder.snapshot(),
                        },
                        None => state.status_reply(active),
                    }
                } else {
                    WireMessage::Ack
                }
            })
        }
        WireMessage::PushShuffleChunk {
            job_id,
            exchange_id,
            bucket_id,
            chunk_bytes,
        } => push_remote(state, job_id, exchange_id, bucket_id, chunk_bytes),
        WireMessage::ReadCommittedChunk {
            route,
            job,
            attempt,
            bucket,
            seq,
            feedback,
        } => {
            if let (Some((exchange, _, receiver)), Some(fb)) = (route, feedback) {
                state
                    .reads
                    .record_outbound_feedback_for_route(job, exchange, receiver, fb);
            }
            let peer = route.and_then(|(exchange, sender, receiver)| {
                state.inbox.shuffle_profile(job).map(|recorder| {
                    recorder.peer(crate::metrics::shuffle::ShuffleEdge {
                        exchange,
                        sender: Some(sender),
                        receiver: Some(receiver),
                    })
                })
            });
            match state
                .retained
                .read_profiled(job, (attempt, bucket, seq), peer.as_ref())
            {
                Ok(Some(mut bytes)) => {
                    bytes.send_profile = peer;
                    WireMessage::CommittedChunk { bytes }
                }
                Ok(None) => WireMessage::error(
                    ErrorCode::Transport,
                    "Committed producer output is unavailable",
                ),
                Err(e) => wire_err(e),
            }
        }
        WireMessage::ReadCommittedChunks {
            route,
            job,
            keys,
            feedback,
        } => {
            if let (Some((exchange, _, receiver)), Some(fb)) = (route, feedback) {
                state
                    .reads
                    .record_outbound_feedback_for_route(job, exchange, receiver, fb);
            }
            const MAX_REMOTE_BATCH_CHUNKS: usize = 64;
            const MAX_REMOTE_BATCH_BYTES: usize = 4 << 20;
            let peer = route.and_then(|(exchange, sender, receiver)| {
                state.inbox.shuffle_profile(job).map(|recorder| {
                    recorder.peer(crate::metrics::shuffle::ShuffleEdge {
                        exchange,
                        sender: Some(sender),
                        receiver: Some(receiver),
                    })
                })
            });
            let capped_keys = &keys[..keys.len().min(MAX_REMOTE_BATCH_CHUNKS)];
            let max_bytes = MAX_REMOTE_BATCH_BYTES.min((state.retained.limit_bytes() / 8).max(1));
            match state
                .retained
                .read_batch_bounded(job, capped_keys, max_bytes, peer.as_ref())
            {
                Ok(chunks) if !chunks.is_empty() => WireMessage::CommittedChunks {
                    chunks,
                    send_profile: peer,
                },
                Ok(_) => WireMessage::error(
                    ErrorCode::Transport,
                    "Committed producer output is unavailable",
                ),
                Err(e) => wire_err(e),
            }
        }
        WireMessage::RestoreExchangeChunks {
            job_id,
            exchange_id,
            chunks,
        } => {
            for (index, (bucket, bytes)) in chunks.into_iter().enumerate() {
                match push_remote(state, job_id, exchange_id, bucket, bytes) {
                    WireMessage::PushShuffleAck => {}
                    WireMessage::PushShuffleBackpressure { .. } => {
                        return WireMessage::RestoredPrefix {
                            count: index as u32,
                        };
                    }
                    error => return error,
                }
            }
            WireMessage::PushShuffleAck
        }
        WireMessage::TakeExchangeChunks {
            job_id,
            exchange_id,
        } => match state.inbox.drain_exchange_wire_chunks(job_id, exchange_id) {
            Ok(chunks) => WireMessage::ExchangeChunks { chunks },
            Err(e) => wire_err(e),
        },
        WireMessage::OpenStreamExchange {
            job_id,
            exchange_id,
            expected_producers,
            credit_window_bytes,
        } => match state.inbox.open_stream_exchange(
            job_id,
            exchange_id,
            expected_producers,
            usize::try_from(credit_window_bytes).unwrap_or(usize::MAX),
        ) {
            Ok(()) => WireMessage::Ack,
            Err(e) => wire_err(e),
        },
        WireMessage::FinishShuffleStream {
            job_id,
            exchange_id,
            producer_id,
        } => match state
            .inbox
            .finish_stream_producer(job_id, exchange_id, producer_id)
        {
            Ok(()) => WireMessage::Ack,
            Err(e) => wire_err(e),
        },
        stage @ (WireMessage::RunStage { .. } | WireMessage::RunSinkStage { .. }) => {
            let origin = match &stage {
                WireMessage::RunStage {
                    job_id,
                    stage_id,
                    worker_id,
                    outgoing,
                    ..
                } => goose_ir::ErrorContext {
                    query_id: Some(job_id.to_string()),
                    stage_id: Some(*stage_id),
                    attempt: outgoing.as_ref().and_then(|o| o.attempt),
                    worker_id: Some(format!("worker-{worker_id}")),
                    operator: None,
                },
                WireMessage::RunSinkStage {
                    job_id,
                    stage_id,
                    worker_id,
                    ..
                } => goose_ir::ErrorContext {
                    query_id: Some(job_id.to_string()),
                    stage_id: Some(*stage_id),
                    attempt: None,
                    worker_id: Some(format!("worker-{worker_id}")),
                    operator: None,
                },
                _ => Default::default(),
            };
            execute_worker_stage(state, stage, socket)
                .unwrap_or_else(|e| WireMessage::from_distributed(e.with_context(origin)))
        }
        WireMessage::RunCompactionTask {
            job_id: _,
            task_json,
        } => match require_storage().and_then(|s| s.execute_compaction_task_json(&task_json)) {
            Ok(outcome_json) => WireMessage::CompactionTaskResult { outcome_json },
            Err(e) => io_err(e),
        },
        other => WireMessage::error(
            ErrorCode::Internal,
            format!("Unexpected message on worker: {other:?}"),
        ),
    }
}

/// The completion frame and its buckets share an attempt ID, allowing replay
/// to recover the original worker profile as well as its committed rows.
fn retain_completion(
    state: &WorkerState,
    job: u64,
    sealed: Option<crate::distributed::packed::SealedSegment>,
    output: &OutgoingExchange,
    response: &WireMessage,
) -> Result<(), DistributedError> {
    let Some(attempt) = output.attempt else {
        return Ok(());
    };
    let bucket = crate::distributed::protocol::COMPLETION_BUCKET;
    let bytes = response.encode();
    let flag = state.inbox.flag(job)?;
    if let Some(segment) = sealed {
        segment.publish(bytes)
    } else {
        let spill = open_worker_spill_runtime(state.storage.as_ref())?;
        state
            .retained
            .write(
                job,
                (attempt, bucket, 0),
                Arc::new(bytes),
                spill.as_ref(),
                &flag,
            )
            .map(|_| ())
    }
}

fn push_remote(
    state: &WorkerState,
    job_id: u64,
    exchange_id: u64,
    bucket_id: u16,
    chunk_bytes: Vec<u8>,
) -> WireMessage {
    match state.inbox.push_wire(
        job_id,
        exchange_id,
        bucket_id,
        chunk_bytes,
        state.config.worker_inbox_limit_bytes,
    ) {
        Ok(true) => WireMessage::PushShuffleAck,
        Ok(false) => WireMessage::PushShuffleBackpressure { retry_micros: 500 },
        Err(e) => WireMessage::error(e.code, e.message),
    }
}

struct WorkerRemoteStagingCleanup {
    runtime: Arc<dyn SinkRuntime>,
    target_path: String,
    staging_dir: std::path::PathBuf,
    worker_id: usize,
}

impl Drop for WorkerRemoteStagingCleanup {
    fn drop(&mut self) {
        self.runtime.cleanup_worker_remote_staging(
            &self.target_path,
            &self.staging_dir,
            self.worker_id,
        );
    }
}

fn decode_stage_scans_for_worker(
    stage_scans: &[EncodedStageScan],
    storage: Option<&Arc<dyn WorkerStorageProvider>>,
    replay_off_owner: bool,
) -> Result<HashMap<String, Arc<dyn TableSource>>, DistributedError> {
    let mut stage_catalog = HashMap::with_capacity(stage_scans.len());
    for scan in stage_scans {
        let source: Arc<dyn TableSource> = match scan.kind_tag {
            STAGE_SOURCE_KIND_MEMORY => Arc::new(
                MemoryTableSource::decode_stage_source(
                    &scan.table_name,
                    scan.schema.clone(),
                    &scan.payload,
                )
                .map_err(|e| DistributedError::from_io_exn(&e))?,
            ),
            STAGE_SOURCE_KIND_IO => {
                let provider = storage.ok_or_else(|| {
                    DistributedError::internal("Worker has no WorkerStorageProvider configured")
                })?;
                provider
                    .decode_stage_source_for_attempt(
                        replay_off_owner,
                        &scan.table_name,
                        &scan.schema,
                        &scan.payload,
                        scan.credentials.clone(),
                    )
                    .map_err(|e| DistributedError::from_io_exn(&e))?
            }
            tag => {
                return Err(DistributedError::data_corruption(format!(
                    "Unknown stage scan kind tag {tag}"
                )));
            }
        };
        stage_catalog.insert(scan.table_name.clone(), source);
    }
    Ok(stage_catalog)
}

struct PreparedWorkerStageEnv {
    shuffle_writer_store: Option<Arc<dyn ShuffleStore>>,
    cancelled: Arc<AtomicBool>,
    stream_override: ExchangeStreamOverride,
    pool: Arc<MemoryPool>,
    operator_pool: Arc<MemoryPool>,
    stage_catalog: HashMap<String, Arc<dyn TableSource>>,
    local_cfg: ExecutionConfig,
    stage_spill: Option<Arc<dyn goose_vector::SpillRuntime>>,
    virtual_bucket_assignment: Option<(usize, Arc<Vec<u16>>)>,
}

struct WorkerStageEnvParams<'a> {
    job_id: u64,
    worker_id: usize,
    num_workers: usize,
    plan: &'a mut PhysicalPlan,
    stage_scans: &'a [EncodedStageScan],
    incoming_shuffle: Option<&'a ObjectStoreShuffleSpec>,
    incoming_exchanges: &'a [IncomingExchangeSpec],
    stage_memory_limit_bytes: Option<u64>,
    outgoing: Option<&'a OutgoingExchange>,
    sink_stage: bool,
    replay_off_owner: bool,
    stage_ttff_ns: Option<Arc<std::sync::atomic::AtomicU64>>,
}

fn prepare_worker_stage_env(
    state: &WorkerState,
    params: WorkerStageEnvParams<'_>,
) -> Result<PreparedWorkerStageEnv, DistributedError> {
    let cancelled = state.inbox.flag(params.job_id)?;
    if params.num_workers == 0 || params.worker_id >= params.num_workers {
        return Err(DistributedError::internal(
            "Worker index is outside the stage worker count",
        ));
    }
    validate_worker_stage_sinks(params.plan, params.sink_stage)?;
    let stage_catalog = decode_stage_scans_for_worker(
        params.stage_scans,
        state.storage.as_ref(),
        params.replay_off_owner,
    )?;
    // Build direction is derived locally from decoded scan metadata and never
    // changes the versioned stage payload. Each stage binds it once before its drivers start.
    crate::planner::build_side::prepare(params.plan, &stage_catalog);
    let mut local_cfg = state
        .config
        .clone()
        .with_execution_mode(ExecutionMode::Local);
    local_cfg.scan_byte_budget = goose_vector::ScanByteBudget::current();
    local_cfg.query_deadline = goose_vector::QueryDeadline::current();
    let pool = state.job_stage_pool(params.job_id, params.stage_memory_limit_bytes);
    // Both incoming exchange decoders and outgoing shuffle encoders need space
    // in the stage pool when a stateful operator fills its budget and spills.
    let mut needs_exchange = false;
    params
        .plan
        .visit(&mut |p| needs_exchange |= matches!(p, PhysicalPlan::ExchangeSource { .. }));
    let mut shuffle_writer_store = params
        .outgoing
        .and_then(|out| out.object_store.as_ref())
        .map(|spec| open_worker_shuffle_store(state.storage.as_ref(), spec, cancelled.clone()))
        .transpose()?;
    if let (Some(store), Some(out), Some(recorder)) = (
        &shuffle_writer_store,
        params.outgoing,
        state.inbox.shuffle_profile(params.job_id),
    ) {
        let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
            exchange: out.exchange_id,
            sender: Some(params.worker_id as u32),
            receiver: None,
        });
        shuffle_writer_store = Some(crate::metrics::shuffle::observe_store(store, Some(peer)));
    }
    let limit = pool.limit_bytes();
    let mut headroom = 0;
    if limit != usize::MAX {
        if needs_exchange {
            headroom = crate::distributed::shuffle::decode_headroom(limit, local_cfg.num_drivers);
            if params.incoming_shuffle.is_some() {
                headroom += crate::distributed::packed::directory_budget(limit);
            }
        }
        if let Some(store) = &shuffle_writer_store {
            headroom += crate::distributed::shuffle::encode_headroom(limit, local_cfg.num_drivers);
            headroom = headroom.saturating_add(crate::distributed::packed::writer_workspace(
                store.segment_block_bytes(),
            ));
            // Tiny exchanges can still finish with only a fraction of a full part.
            headroom = headroom.min(limit - limit / 4);
        } else if !needs_exchange && params.outgoing.is_some() {
            headroom = crate::distributed::shuffle::encode_headroom(limit, local_cfg.num_drivers);
        }
    }
    // Deduct everything the shuffle pool holds (retained frames, replay leases, inbox
    // buffers and credit grants of every job) so `shuffle + operator_pool + headroom`
    // stays inside the worker's limit without starving `ShuffleDecode` headroom.
    let retained_hot = if limit != usize::MAX {
        let avail = limit.saturating_sub(headroom);
        state.retained.pool_reserved_bytes().min(avail / 2)
    } else {
        0
    };
    let operator_pool = if headroom > 0 || retained_hot > 0 {
        pool.child(limit.saturating_sub(headroom).saturating_sub(retained_hot))
    } else {
        pool.clone()
    };
    local_cfg.memory_limit_bytes = operator_pool
        .is_bounded()
        .then_some(operator_pool.limit_bytes());
    let stream_override = build_stage_exchange_stream_override(StageStreamParams {
        worker_id: params.worker_id as u32,
        reads: state.reads.clone(),
        pool: pool.clone(),
        storage: state.storage.as_ref(),
        inbox: &state.inbox,
        job_id: params.job_id,
        auth: state.auth.clone(),
        retained: state.retained.clone(),
        needs_exchange,
        cancelled: &cancelled,
        incoming_shuffle: params.incoming_shuffle,
        incoming_exchanges: params.incoming_exchanges,
        stage_ttff_ns: params.stage_ttff_ns,
    })?;
    let stage_spill = open_worker_spill_runtime(state.storage.as_ref())?;
    state
        .inbox
        .register_stage_resources(params.job_id, &pool, stage_spill.as_ref());
    let virtual_bucket_assignment = virtual_bucket_assignment_for_stage(params.incoming_exchanges);
    Ok(PreparedWorkerStageEnv {
        shuffle_writer_store,
        cancelled,
        stream_override,
        pool,
        operator_pool,
        stage_catalog,
        local_cfg,
        stage_spill,
        virtual_bucket_assignment,
    })
}

fn execute_worker_stage(
    state: &WorkerState,
    mut message: WireMessage,
    socket: Option<std::net::TcpStream>,
) -> Result<WireMessage, DistributedError> {
    let task_clock = message
        .stage_identity()
        .and_then(|(job, _)| state.inbox.shuffle_profile(job))
        .map(|_| {
            goose_ir::task_path::Attempt::begin(|| {
                static ORIGIN: std::sync::OnceLock<fastant::Instant> = std::sync::OnceLock::new();
                ORIGIN
                    .get_or_init(fastant::Instant::now)
                    .elapsed()
                    .as_nanos() as u64
            })
        });
    let stage_ttff_ns = task_clock
        .is_some()
        .then(|| Arc::new(std::sync::atomic::AtomicU64::new(0)));
    let setup_wait = goose_ir::task_path::wait(goose_ir::task_path::Wait::StageSetup);
    // Extract only the output-specific fields before destructuring the common stage envelope.
    let stream_results = matches!(
        &message,
        WireMessage::RunStage {
            stream_results: true,
            ..
        }
    );
    if stream_results && socket.is_none() {
        return Err(DistributedError::transport(
            "Missing root result connection",
        ));
    }
    let outgoing = match &mut message {
        WireMessage::RunStage { outgoing, .. } => outgoing.take(),
        _ => None,
    };
    if outgoing
        .as_ref()
        .is_some_and(|out| out.target_addrs.is_empty())
    {
        return Err(DistributedError::internal(
            "Outgoing exchange has no destination workers",
        ));
    }
    let sink = if let WireMessage::RunSinkStage {
        run_id,
        sink_credentials,
        ..
    } = &mut message
    {
        let storage = state.storage.as_ref().ok_or_else(|| {
            DistributedError::internal("Worker has no WorkerStorageProvider configured")
        })?;
        storage
            .validate_run_id(run_id)
            .map_err(|e| DistributedError::from_io_exn(&e))?;
        Some((
            storage,
            std::mem::take(run_id),
            std::mem::take(sink_credentials),
        ))
    } else {
        None
    };
    let (WireMessage::RunStage {
        job_id,
        worker_id,
        num_workers,
        mut plan,
        stage_scans,
        incoming_shuffle,
        incoming_exchanges,
        split_policy,
        memory_limit_bytes,
        ..
    }
    | WireMessage::RunSinkStage {
        job_id,
        worker_id,
        num_workers,
        mut plan,
        stage_scans,
        incoming_shuffle,
        incoming_exchanges,
        split_policy,
        memory_limit_bytes,
        ..
    }) = message
    else {
        unreachable!()
    };
    let env = prepare_worker_stage_env(
        state,
        WorkerStageEnvParams {
            job_id,
            worker_id,
            num_workers,
            plan: &mut plan,
            stage_scans: &stage_scans,
            incoming_shuffle: incoming_shuffle.as_ref(),
            incoming_exchanges: &incoming_exchanges,
            stage_memory_limit_bytes: memory_limit_bytes,
            outgoing: outgoing.as_ref(),
            sink_stage: sink.is_some(),
            replay_off_owner: split_policy.as_ref().is_some_and(|p| p.replay_off_owner),
            stage_ttff_ns: stage_ttff_ns.clone(),
        },
    )?;
    let mut ctx = ExecutionContext::local(&env.local_cfg, &env.stage_catalog);
    ctx.cancelled = Some(&env.cancelled);
    ctx.shared_cancelled = Some(env.cancelled.clone());
    ctx.sink_runtime = state
        .storage
        .as_ref()
        .map(|s| s.clone() as Arc<dyn SinkRuntime>);
    ctx.memory_pool = Some(env.operator_pool.clone());
    ctx.spill_runtime = env.stage_spill.clone();
    ctx.worker_shard = Some((worker_id, num_workers));
    ctx.virtual_bucket_assignment = env.virtual_bucket_assignment.clone();
    ctx.stage_split_policy = split_policy;
    ctx.stage_can_subdivide_scan_ranges = true;
    plan.visit(&mut |node| {
        if matches!(node, PhysicalPlan::HashJoin { .. }) {
            // One shard may spill or decline its local runtime filter while a
            // peer prunes and reslices the same storage group.
            ctx.stage_can_subdivide_scan_ranges = false;
        }
    });
    ctx.exchange_stream_override = Some(env.stream_override.clone());
    let cleanup = if let Some((storage, run_id, creds)) = sink {
        let runtime = storage
            .sink_runtime_with_credentials(creds)
            .map_err(|e| DistributedError::from_io_exn(&e))?
            .unwrap_or_else(|| storage.clone() as Arc<dyn SinkRuntime>);
        let PhysicalPlan::Sink { spec, .. } = &plan else {
            unreachable!("validated staged sink root")
        };
        let cleanup = WorkerRemoteStagingCleanup {
            staging_dir: runtime.staging_dir_for(&spec.target_path, &run_id),
            target_path: spec.target_path.clone(),
            runtime: runtime.clone(),
            worker_id,
        };
        ctx.sink_runtime = Some(runtime);
        ctx.staged_sink_run_id = Some(run_id);
        ctx.staged_sink_outcomes = Some(Default::default());
        Some(cleanup)
    } else {
        None
    };
    // A producer attempt that fails before its completion record is published can never be
    // selected by a consumer, so its retained frames are released when this guard drops.
    let mut uncommitted = UncommittedAttempt {
        retained: &state.retained,
        job: job_id,
        attempt: outgoing.as_ref().and_then(|out| out.attempt),
    };
    drop(setup_wait);
    let (batches, profile, peak_memory_bytes, bucket_stats, sealed) = if let Some(out) = &outgoing {
        let (profile, stats, sealed) =
            execute_worker_shuffle(state, job_id, worker_id, out, &plan, &ctx, &env)?;
        (
            Vec::new(),
            profile,
            env.pool.peak_bytes() as u64,
            stats,
            sealed,
        )
    } else {
        let (rows, profile) = if let Some(socket) = socket {
            let output = super::super::result_stream::sender(
                socket,
                env.cancelled.clone(),
                env.operator_pool.clone(),
            );
            crate::engine::execute_to_output(&plan, &ctx, &output)
        } else {
            execute_physical_plan(&plan, &ctx)
        }
        .map_err(|e| DistributedError::from_exec_exn(&e))?;
        let peak = profile.peak_memory_bytes.max(env.pool.peak_bytes() as u64);
        let root = profile
            .root
            .ok_or_else(|| DistributedError::internal("Stage returned no profile"))?;
        (rows, root, peak, Vec::new(), None)
    };
    let limit = env.pool.limit_bytes();
    let effective_memory_limit_bytes = (limit != usize::MAX).then_some(limit as u64);
    let budget = goose_vector::ScanByteBudget::current();
    let mut profile = profile;
    profile.metrics.fragment_reads = budget.fragment_reads();
    let mut progress = budget.worker_snapshot();
    let (mem_bytes, live_disk_bytes) = state.inbox.job_resource_bytes(job_id);
    progress.mem_bytes = mem_bytes;
    progress.live_disk_bytes = live_disk_bytes;
    let finish_task_path = |clock: Option<goose_ir::task_path::Attempt>| {
        clock.map(|c| {
            let mut sample = c.finish();
            if let Some(slot) = &stage_ttff_ns {
                let raw = slot.load(Ordering::Relaxed);
                if raw > 0 {
                    sample.first_frame_ns = Some(raw - 1);
                }
            }
            sample
        })
    };
    if let Some(cleanup) = cleanup {
        let outcomes = ctx.staged_sink_outcomes.expect("staged collector");
        let outcomes = std::mem::take(&mut *outcomes.lock());
        let outcomes_json = cleanup
            .runtime
            .encode_worker_outcomes(&outcomes)
            .map_err(|e| DistributedError::from_io_exn(&e))?;
        return Ok(WireMessage::SinkStageResult {
            task_path: finish_task_path(task_clock),
            progress,
            outcomes_json,
            effective_memory_limit_bytes,
            profile,
            peak_memory_bytes,
        });
    }
    let batches_bytes = if stream_results {
        Vec::new()
    } else {
        try_encode_row_vector_chunk_compressed(&batches)
            .map_err(|e| DistributedError::from_vector_exn(&e))?
    };
    let response = WireMessage::StageResult {
        task_path: finish_task_path(task_clock),
        progress,
        batches_bytes,
        effective_memory_limit_bytes,
        profile,
        peak_memory_bytes,
        bucket_stats,
    };
    if let Some(out) = outgoing {
        retain_completion(state, job_id, sealed, &out, &response)?;
    }
    uncommitted.attempt = None;
    Ok(response)
}

struct UncommittedAttempt<'a> {
    retained: &'a crate::distributed::retained::RetainedFrames,
    job: u64,
    attempt: Option<u64>,
}

impl Drop for UncommittedAttempt<'_> {
    fn drop(&mut self) {
        if let Some(attempt) = self.attempt {
            self.retained.discard_attempt(self.job, attempt);
        }
    }
}

fn execute_worker_shuffle(
    state: &WorkerState,
    job_id: u64,
    worker_id: usize,
    out: &OutgoingExchange,
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    env: &PreparedWorkerStageEnv,
) -> Result<
    (
        ExecutionProfileNode,
        Vec<BucketStat>,
        Option<crate::distributed::packed::SealedSegment>,
    ),
    DistributedError,
> {
    let spilled = std::sync::atomic::AtomicU64::new(0);
    let files = std::sync::atomic::AtomicU64::new(0);
    let recorder = state.inbox.shuffle_profile(job_id);
    let force_spill = state.retained.force_spill() && ctx.spill_runtime.is_some();
    let num_spill_shards = if matches!(out.partitioning, goose_ir::Partitioning::Broadcast) {
        1
    } else {
        out.target_addrs.len().max(1)
    };
    let attempt_writer = out
        .attempt
        .filter(|_| env.shuffle_writer_store.is_none())
        .map(|attempt| {
            state.retained.begin_attempt(
                job_id,
                attempt,
                num_spill_shards,
                ctx.spill_runtime.clone(),
                &env.cancelled,
            )
        });
    let retain_local_cb =
        |bucket, seq: &std::sync::atomic::AtomicU64, batch: &goose_vector::RowVector| {
            let attempt = out
                .attempt
                .ok_or_else(|| DistributedError::internal("Missing shuffle attempt"))?;
            state
                .retained
                .try_write_local(job_id, attempt, bucket, seq, batch, &env.cancelled)
        };
    let retain_cb = |bucket, seq, bytes| {
        let outcome = if let Some(writer) = &attempt_writer {
            let shard = out
                .bucket_owners
                .get(usize::from(bucket))
                .map_or(0, |&owner| usize::from(owner));
            writer.write(bucket, shard, seq, bytes)?
        } else {
            let attempt = out
                .attempt
                .ok_or_else(|| DistributedError::internal("Missing shuffle attempt"))?;
            let n = state.retained.write(
                job_id,
                (attempt, bucket, seq),
                bytes,
                ctx.spill_runtime.as_ref(),
                &env.cancelled,
            )?;
            crate::distributed::retained::SpillWriteOutcome {
                spilled_bytes: n,
                created_file: n > 0,
            }
        };
        if outcome.spilled_bytes > 0 {
            if let Some(recorder) = &recorder {
                let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
                    exchange: out.exchange_id,
                    sender: Some(worker_id as u32),
                    receiver: out.profile_receiver(usize::from(bucket)),
                });
                crate::metrics::shuffle::record(
                    &peer,
                    &[(
                        crate::metrics::shuffle::ShuffleMetric::RetainedSpillBytes,
                        outcome.spilled_bytes,
                    )],
                );
            }
            spilled.fetch_add(outcome.spilled_bytes, Ordering::Relaxed);
        }
        if outcome.created_file {
            files.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    };
    state
        .reads
        .register_exchange_targets(job_id, out.exchange_id, &out.target_addrs);
    let peer_compress = |addr: &str| state.reads.should_compress_peer(addr);
    let (mut profile, bucket_stats, sealed) = with_streaming_shuffle_with_transport(
        out,
        job_id,
        &env.cancelled,
        ShuffleTransport {
            profile: recorder.as_deref(),
            memory_only: ctx.spill_runtime.is_none(),
            mux_producers: Some(
                u16::try_from(ctx.worker_shard.expect("worker stage").1)
                    .map_err(|_| DistributedError::internal("Shuffle producer count overflow"))?,
            ),
            stage_limit: env.pool.limit_bytes(),
            pool: &env.pool,
            retain_local: (!force_spill).then_some(&retain_local_cb),
            retain: Some(&retain_cb),
            peer_compress: Some(&peer_compress),
            producer_worker_id: worker_id,
            shuffle_store: env.shuffle_writer_store.as_ref(),
        },
        |bucket_id, b| {
            state.inbox.push_local(
                job_id,
                out.exchange_id,
                bucket_id,
                vec![b],
                state.config.worker_inbox_limit_bytes,
            )
        },
        |stream| crate::engine::execute_streaming_stage(plan, ctx, stream),
    )?;
    let _finish_wait = goose_ir::task_path::wait(goose_ir::task_path::Wait::ExchangeFinish);
    if let Some(writer) = attempt_writer {
        writer.seal()?;
    }
    profile.metrics.spilled_bytes = profile
        .metrics
        .spilled_bytes
        .saturating_add(spilled.into_inner());
    profile.metrics.spill_files = profile
        .metrics
        .spill_files
        .saturating_add(files.into_inner());
    if out.stream_overlap {
        let producer_id = u16::try_from(worker_id).unwrap_or(u16::MAX);
        for (idx, addr) in out.target_addrs.iter().enumerate() {
            if Some(idx) == out.local_target_idx {
                state
                    .inbox
                    .finish_stream_producer(job_id, out.exchange_id, producer_id)?;
            } else if out.attempt.is_some() || out.object_store.is_some() {
                let ack = send_rpc_typed(
                    addr,
                    &WireMessage::FinishShuffleStream {
                        job_id,
                        exchange_id: out.exchange_id,
                        producer_id,
                    },
                )
                .map_err(|e| (*e).clone())?;
                if !matches!(ack, WireMessage::Ack) {
                    return Err(DistributedError::transport(format!(
                        "Unexpected FinishShuffleStream response: {ack:?}"
                    )));
                }
            }
        }
    }
    Ok((profile, bucket_stats, sealed))
}

fn validate_worker_stage_sinks(
    plan: &PhysicalPlan,
    sink_stage: bool,
) -> Result<(), DistributedError> {
    let mut sinks = 0;
    plan.visit(&mut |node| sinks += usize::from(matches!(node, PhysicalPlan::Sink { .. })));
    if sinks != usize::from(sink_stage)
        || (sink_stage && !matches!(plan, PhysicalPlan::Sink { .. }))
    {
        return Err(DistributedError::internal(
            "A worker sink is only allowed at the root of a sink stage",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod latency_proxy;
#[cfg(test)]
mod mux_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_stages_borrow_capacity_and_siblings_share_one_worker_limit() {
        const MIB: usize = 1 << 20;
        let host = goose_ir::GlobalContext::isolated()
            .parallelism(8)
            .cgroup_memory_limit_bytes(Some(128 * MIB))
            .build();
        let _host = host.enter();
        let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
        let first = worker.state.stage_pool(None);
        let second = worker.state.stage_pool(Some((32 * MIB) as u64));
        assert_eq!(first.limit_bytes(), 64 * MIB);
        assert_eq!(second.limit_bytes(), 32 * MIB);
        first.try_reserve(48 * MIB, "first").unwrap();
        assert_eq!(second.available_bytes(), 16 * MIB);
        assert!(second.try_reserve(24 * MIB, "second").is_err());
        assert_eq!(second.reserved_bytes(), 0);
        assert_eq!(worker.state.memory.reserved_bytes(), 48 * MIB);
        drop(first);
        second.try_reserve(24 * MIB, "second").unwrap();
        assert!(second.try_reserve(9 * MIB, "second").is_err());
        drop(second);
        assert_eq!(worker.state.memory.reserved_bytes(), 0);
    }

    #[test]
    fn stages_of_one_job_share_a_spill_arbiter_down_to_each_execution() {
        let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
        worker.state.inbox.open(1);
        worker.state.inbox.open(2);
        let producer = worker.state.job_stage_pool(1, None);
        let consumer = worker.state.job_stage_pool(1, Some(1 << 20));
        let other = worker.state.job_stage_pool(2, None);
        let execution = MemoryPool::for_execution(Some(&consumer.child(1 << 19)), None);
        assert!(Arc::ptr_eq(
            &producer.spill_arbiter,
            &consumer.spill_arbiter
        ));
        assert!(Arc::ptr_eq(
            &execution.spill_arbiter,
            &producer.spill_arbiter
        ));
        assert!(!Arc::ptr_eq(&other.spill_arbiter, &producer.spill_arbiter));
        assert_eq!(execution.limit_bytes(), 1 << 19);
        worker.state.inbox.clear(1).unwrap();
        worker.state.inbox.open(1);
        let reopened = worker.state.job_stage_pool(1, None);
        assert!(!Arc::ptr_eq(
            &reopened.spill_arbiter,
            &producer.spill_arbiter
        ));
    }

    #[test]
    fn explicit_worker_budget_must_fit_before_bind() {
        let host = goose_ir::GlobalContext::isolated()
            .parallelism(4)
            .cgroup_memory_limit_bytes(Some(1024 << 20))
            .build();
        let _host = host.enter();
        let root = 512 << 20;
        let config = |limit| ExecutionConfig::default().with_memory_limit_bytes(limit);
        for bytes in [0, root + 1] {
            let err = WorkerNode::start("invalid bind address", config(Some(bytes)))
                .err()
                .unwrap();
            assert_eq!(err.code, ErrorCode::InvalidSql);
            assert!(err.message.contains(&format!("requested {bytes} bytes")));
            assert!(err.message.contains(&root.to_string()));
        }
        for limit in [None, Some(root), Some(root / 2)] {
            let worker = WorkerNode::start("127.0.0.1:0", config(limit)).unwrap();
            assert_eq!(worker.memory_limits().2, limit.unwrap_or(root));
            if let Some(bytes) = limit {
                assert_eq!(worker.slot_capacity(), root / bytes);
            }
        }
    }

    #[test]
    fn shuffle_pool_scales_with_stage_memory_limit_and_honors_explicit_inbox_limit() {
        const MIB: usize = 1 << 20;
        let host = goose_ir::GlobalContext::isolated()
            .parallelism(4)
            .cgroup_memory_limit_bytes(Some(16 * 1024 * MIB))
            .build();
        let _host = host.enter();
        // Shuffle pool scales to half the explicit stage memory limit (25% hot retention) while
        // keeping the worker root at the host budget so concurrent pipelined stages retain full
        // decode headroom.
        let cfg = ExecutionConfig::default().with_memory_limit_bytes(Some(6 * 1024 * MIB));
        let worker = WorkerNode::start("127.0.0.1:0", cfg).unwrap();
        let (root, shuffle, stage) = worker.memory_limits();
        assert_eq!(root, 8 * 1024 * MIB);
        assert_eq!(stage, 6 * 1024 * MIB);
        assert_eq!(shuffle, 3 * 1024 * MIB);
        let cancelled = AtomicBool::new(false);
        worker
            .state
            .retained
            .write(7, (1, 0, 0), Arc::new(vec![0u8; 4 * MIB]), None, &cancelled)
            .unwrap();
        assert_eq!(worker.state.retained.job_hot_bytes(7), 4 * MIB);
        worker.state.retained.clear(7);
        assert_eq!(worker.state.retained.job_hot_bytes(7), 0);

        // Explicit non-default worker_inbox_limit_bytes below half the stage limit is preserved.
        let mut custom = ExecutionConfig::default().with_memory_limit_bytes(Some(6 * 1024 * MIB));
        custom.worker_inbox_limit_bytes = 256 * MIB;
        let worker2 = WorkerNode::start("127.0.0.1:0", custom).unwrap();
        let (_, shuffle2, stage2) = worker2.memory_limits();
        assert_eq!(stage2, 6 * 1024 * MIB);
        assert_eq!(shuffle2, 256 * MIB);
    }
}
