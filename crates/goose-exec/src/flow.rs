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

//! Opt-in per-query execution dataflow sampler (`goose-flow-v0` JSON Lines).
//!
//! Activated only when **both** `GOOSE_FLOW_SAMPLE_MS` (> 0) and `GOOSE_FLOW_SAMPLE_OUT`
//! (non-empty file path) are set in [`goose_ir::GlobalContext`]. When disabled, execution does not
//! allocate a registry, does not spawn a sampling thread, and skips per-batch decoded-byte
//! accounting.
//!
//! ## Field semantics (`goose-flow-v0`)
//! - Operator rows (`op: "n0"`..): cumulative `rows_in`, `rows_out`, `bytes_in`, `bytes_out`
//!   (decoded row-vector bytes; on `ParquetScan`, `bytes_in` reports compressed bytes scanned). For
//!   every non-scan operator, terminal `rows_in == sum(child.rows_out)` and `bytes_in ==
//!   sum(child.bytes_out)` (including pre-pruning build inputs on `HashJoin`).
//! - Worker rows (`op: null`):
//!   - `mem_bytes`: live query `MemoryPool` reserved bytes ("pool reserved": hash tables,
//!     aggregation states, sort/exchange/spill buffers; excludes transient streaming scan/decode
//!     working buffers and process RSS overhead).
//!   - `disk_bytes`: live on-disk spill bytes (`SpillRuntime::live_bytes()`, decremented on file
//!     drop).
//!   - `s3_bytes_read`: cumulative object-store GET bytes read.
//!   - `prefetch_bytes`: live buffered column-chunk bytes currently resident in prefetch queues.
//!   - `cpu_busy`: fraction in `[0.0, 1.0]` over the sampling interval relative to worker CPU
//!     capacity.
//!   - `threads` (optional): per-thread breakdown `[{"id", "cpu_busy", "op"}]` emitted on local
//!     worker rows when per-thread CPU clocks are available. `cpu_busy` is in `[0.0, 1.0]` for that
//!     OS thread over the sampling interval; `op` is the active plan node ID (`"n0"`..) or `null`
//!     when idle.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::BufWriter;
use std::io::Write as _;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use fastant::Instant;
use goose_ir::GlobalContext;
use goose_ir::TableScanSpec;
use goose_vector::ScanByteBudget;
use goose_vector::SpillRuntime;
use goose_vector::WorkerScanSnapshot;
use parking_lot::Condvar;
use parking_lot::Mutex;
use parking_lot::RwLock;

use crate::memory_pool::MemoryPool;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

pub const FLOW_SAMPLE_FORMAT: &str = "goose-flow-v0";
pub const FLOW_SAMPLE_MS_ENV: &str = "GOOSE_FLOW_SAMPLE_MS";
pub const FLOW_SAMPLE_OUT_ENV: &str = "GOOSE_FLOW_SAMPLE_OUT";

static ACTIVE_SAMPLERS: AtomicUsize = AtomicUsize::new(0);

/// Fast global check for whether any [`FlowSampler`] is currently active in this process.
///
/// Used to gate optional `bytes_in` / `bytes_out` decoded-byte accounting on hot operator paths
/// with a single relaxed atomic load and zero cost when disabled.
#[inline]
pub fn is_active() -> bool {
    ACTIVE_SAMPLERS.load(Ordering::Relaxed) != 0
}

/// Record the active flow operator on the current OS thread for the duration of the guard.
///
/// Zero-cost no-op (one relaxed atomic load) when flow sampling is disabled.
#[inline]
pub(crate) fn enter_op(metrics: &OperatorMetrics) -> Option<goose_vector::ThreadFlowOpGuard> {
    if !is_active() {
        return None;
    }
    let op = metrics.flow_op();
    (op != goose_vector::NO_FLOW_OP).then(|| goose_vector::enter_thread_flow_op(op))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowSampleConfig {
    pub sample_ms: u64,
    pub output_path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlowSampleConfigResolution {
    Disabled,
    Enabled(FlowSampleConfig),
    Invalid(String),
}

/// Resolve flow-sampling configuration from the active [`GlobalContext`], returning
/// [`FlowSampleConfigResolution::Invalid`] when `GOOSE_FLOW_SAMPLE_MS` is malformed or missing
/// `GOOSE_FLOW_SAMPLE_OUT`.
pub fn resolve_config_checked() -> FlowSampleConfigResolution {
    let host = GlobalContext::current();
    let Some(raw_ms) = host.env_var(FLOW_SAMPLE_MS_ENV) else {
        return FlowSampleConfigResolution::Disabled;
    };
    let trimmed_ms = raw_ms.trim();
    if trimmed_ms.is_empty() {
        return FlowSampleConfigResolution::Disabled;
    }
    let Ok(sample_ms) = trimmed_ms.parse::<u64>() else {
        return FlowSampleConfigResolution::Invalid(format!(
            "Ignoring invalid {FLOW_SAMPLE_MS_ENV}={raw_ms:?}; expected positive integer milliseconds"
        ));
    };
    if sample_ms == 0 {
        return FlowSampleConfigResolution::Disabled;
    }
    let out = host.env_var(FLOW_SAMPLE_OUT_ENV);
    let Some(path) = out.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return FlowSampleConfigResolution::Invalid(format!(
            "{FLOW_SAMPLE_MS_ENV}={sample_ms} is set without {FLOW_SAMPLE_OUT_ENV}; flow sampling disabled"
        ));
    };
    FlowSampleConfigResolution::Enabled(FlowSampleConfig {
        sample_ms,
        output_path: PathBuf::from(path),
    })
}

/// Resolve flow-sampling configuration from the active [`GlobalContext`].
///
/// Returns `None` when disabled or misconfigured (e.g. `GOOSE_FLOW_SAMPLE_MS > 0` without
/// `GOOSE_FLOW_SAMPLE_OUT`), never writing to an implicit path in the current working directory.
pub fn resolve_config() -> Option<FlowSampleConfig> {
    match resolve_config_checked() {
        FlowSampleConfigResolution::Enabled(cfg) => Some(cfg),
        FlowSampleConfigResolution::Disabled | FlowSampleConfigResolution::Invalid(_) => None,
    }
}

/// Deterministic 64-bit FNV-1a hex digest used for `query_hash` (never storing raw SQL text).
pub fn hash_query_text(text: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

pub fn default_build_commit() -> &'static str {
    option_env!("GOOSE_BUILD_COMMIT").unwrap_or("unknown")
}

#[derive(Debug, Clone)]
pub struct FlowPlanNode {
    pub id: String,
    pub kind: String,
    pub table: Option<String>,
    pub pipeline: usize,
    pub children: Vec<String>,
    pub is_scan: bool,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct OperatorSample {
    pub rows_in: u64,
    pub rows_out: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
}

/// Per-query live operator metrics registry.
///
/// Locked once per operator creation when registering an [`Arc<OperatorMetrics>`]; the background
/// sampling thread reads registered handles under a shared read lock and performs relaxed atomic
/// loads only.
pub struct FlowRegistry {
    nodes: Vec<FlowPlanNode>,
    plan_ptrs: RwLock<HashMap<usize, usize>>,
    spec_ptrs: RwLock<HashMap<usize, usize>>,
    slots: Vec<RwLock<Vec<Arc<OperatorMetrics>>>>,
}

impl FlowRegistry {
    pub fn from_plan(plan: &PhysicalPlan) -> Arc<Self> {
        let mut builder = PlanDagBuilder::default();
        builder.build(plan);
        let slots = (0..builder.nodes.len())
            .map(|_| RwLock::new(Vec::new()))
            .collect();
        Arc::new(Self {
            nodes: builder.nodes,
            plan_ptrs: RwLock::new(builder.plan_ptrs),
            spec_ptrs: RwLock::new(builder.spec_ptrs),
            slots,
        })
    }

    pub fn nodes(&self) -> &[FlowPlanNode] {
        &self.nodes
    }

    /// Map a cloned CTE physical plan tree back to the node IDs assigned during
    /// [`Self::from_plan`].
    pub fn register_cloned_subtree(&self, original: &PhysicalPlan, cloned: &PhysicalPlan) {
        let mut pairs = Vec::new();
        let mut spec_pairs = Vec::new();
        collect_plan_clone_pairs(original, cloned, &mut pairs, &mut spec_pairs);
        {
            let mut ptrs = self.plan_ptrs.write();
            for (orig_ptr, clone_ptr) in pairs {
                if let Some(&idx) = ptrs.get(&orig_ptr) {
                    ptrs.insert(clone_ptr, idx);
                }
            }
        }
        if !spec_pairs.is_empty() {
            let mut specs = self.spec_ptrs.write();
            for (orig_ptr, clone_ptr) in spec_pairs {
                if let Some(&idx) = specs.get(&orig_ptr) {
                    specs.insert(clone_ptr, idx);
                }
            }
        }
    }

    pub fn register_plan(&self, plan: &PhysicalPlan, metrics: &Arc<OperatorMetrics>) {
        let ptr = std::ptr::from_ref(plan) as usize;
        let idx = self.plan_ptrs.read().get(&ptr).copied();
        if let Some(idx) = idx {
            self.push_metrics(idx, metrics);
        }
    }

    pub fn register_scan(&self, spec: &TableScanSpec, metrics: &Arc<OperatorMetrics>) {
        let ptr = std::ptr::from_ref(spec) as usize;
        let idx = self.spec_ptrs.read().get(&ptr).copied();
        if let Some(idx) = idx {
            self.push_metrics(idx, metrics);
        }
    }

    fn push_metrics(&self, idx: usize, metrics: &Arc<OperatorMetrics>) {
        metrics.set_flow_op(idx);
        let mut slot = self.slots[idx].write();
        if !slot.iter().any(|existing| Arc::ptr_eq(existing, metrics)) {
            slot.push(Arc::clone(metrics));
        }
    }

    pub fn sample_node(&self, idx: usize) -> OperatorSample {
        let is_scan = self.nodes[idx].is_scan;
        let slot = self.slots[idx].read();
        let mut out = OperatorSample::default();
        for metrics in slot.iter() {
            let snap = metrics.snapshot();
            let rows_in = if is_scan && snap.rows_in == 0 {
                snap.rows_out
            } else {
                snap.rows_in
            };
            let bytes_in = if is_scan && snap.bytes_in == 0 {
                snap.bytes_scanned
            } else {
                snap.bytes_in
            };
            out.rows_in = out.rows_in.saturating_add(rows_in);
            out.rows_out = out.rows_out.saturating_add(snap.rows_out);
            out.bytes_in = out.bytes_in.saturating_add(bytes_in);
            out.bytes_out = out.bytes_out.saturating_add(snap.output_bytes);
        }
        out
    }
}

fn collect_plan_clone_pairs(
    orig: &PhysicalPlan,
    cloned: &PhysicalPlan,
    pairs: &mut Vec<(usize, usize)>,
    spec_pairs: &mut Vec<(usize, usize)>,
) {
    pairs.push((
        std::ptr::from_ref(orig) as usize,
        std::ptr::from_ref(cloned) as usize,
    ));
    if let (PhysicalPlan::Scan { spec: orig_spec }, PhysicalPlan::Scan { spec: clone_spec }) =
        (orig, cloned)
    {
        spec_pairs.push((
            std::ptr::from_ref(orig_spec) as usize,
            std::ptr::from_ref(clone_spec) as usize,
        ));
    }
    let mut orig_children = Vec::new();
    orig.for_each_child(|c| orig_children.push(c));
    let mut clone_children = Vec::new();
    cloned.for_each_child(|c| clone_children.push(c));
    for (oc, cc) in orig_children.into_iter().zip(clone_children) {
        collect_plan_clone_pairs(oc, cc, pairs, spec_pairs);
    }
}

#[derive(Default)]
struct PlanDagBuilder {
    nodes: Vec<FlowPlanNode>,
    plan_ptrs: HashMap<usize, usize>,
    spec_ptrs: HashMap<usize, usize>,
    cte_roots: HashMap<u64, String>,
    next_pipeline: usize,
}

impl PlanDagBuilder {
    fn alloc_pipeline(&mut self) -> usize {
        let id = self.next_pipeline;
        self.next_pipeline += 1;
        id
    }

    fn build(&mut self, plan: &PhysicalPlan) -> (String, usize, bool) {
        match plan {
            PhysicalPlan::WithCtes { ctes, body } => {
                for cte in ctes {
                    let (root_id, _, _) = self.build(&cte.plan);
                    self.cte_roots.insert(cte.id, root_id);
                }
                self.build(body)
            }
            PhysicalPlan::OrderedProducer { input } => self.build(input),
            PhysicalPlan::Scan { spec } => {
                let pipe = self.alloc_pipeline();
                let idx = self.push_node(
                    plan,
                    "ParquetScan".to_string(),
                    Some(spec.table_name.clone()),
                    pipe,
                    Vec::new(),
                    true,
                );
                self.spec_ptrs
                    .insert(std::ptr::from_ref(spec) as usize, idx);
                (self.nodes[idx].id.clone(), pipe, false)
            }
            PhysicalPlan::Values { .. } => {
                let pipe = self.alloc_pipeline();
                let idx = self.push_node(plan, "Values".to_string(), None, pipe, Vec::new(), false);
                (self.nodes[idx].id.clone(), pipe, false)
            }
            PhysicalPlan::EmptyRelation { .. } => {
                let pipe = self.alloc_pipeline();
                let idx = self.push_node(
                    plan,
                    "EmptyRelation".to_string(),
                    None,
                    pipe,
                    Vec::new(),
                    false,
                );
                (self.nodes[idx].id.clone(), pipe, false)
            }
            PhysicalPlan::ExchangeSource { .. } => {
                let pipe = self.alloc_pipeline();
                let idx = self.push_node(
                    plan,
                    "ExchangeSource".to_string(),
                    None,
                    pipe,
                    Vec::new(),
                    false,
                );
                (self.nodes[idx].id.clone(), pipe, false)
            }
            PhysicalPlan::CteRef { id, .. } => {
                let pipe = self.alloc_pipeline();
                let children = self.cte_roots.get(id).cloned().into_iter().collect();
                let idx = self.push_node(plan, "CteRef".to_string(), None, pipe, children, false);
                (self.nodes[idx].id.clone(), pipe, false)
            }
            PhysicalPlan::Filter { input, .. } => self.build_unary(plan, input, "Filter", false),
            PhysicalPlan::Project { input, .. } => self.build_unary(plan, input, "Project", false),
            PhysicalPlan::Limit { input, .. } => self.build_unary(plan, input, "Limit", false),
            PhysicalPlan::Unnest { input, .. } => self.build_unary(plan, input, "Unnest", false),
            PhysicalPlan::Expand { input, .. } => self.build_unary(plan, input, "Expand", false),
            PhysicalPlan::Sink { input, .. } => self.build_unary(plan, input, "Sink", false),
            PhysicalPlan::HashAgg { input, mode, .. } => {
                let kind = match mode {
                    HashAggMode::Partial => "HashAggregate(partial)",
                    HashAggMode::Final => "HashAggregate(final)",
                    HashAggMode::Single => "HashAggregate",
                    HashAggMode::Rollup => "HashAggregate(rollup)",
                    HashAggMode::RollupPartial(_) => "HashAggregate(rollup-partial)",
                    HashAggMode::RollupPrunedPartial(_) => "HashAggregate(rollup-pruned-partial)",
                };
                self.build_unary(plan, input, kind, true)
            }
            PhysicalPlan::Sort { input, .. } => self.build_unary(plan, input, "Sort", true),
            PhysicalPlan::TopN { input, .. } => self.build_unary(plan, input, "TopN", true),
            PhysicalPlan::Window { input, .. } => self.build_unary(plan, input, "Window", true),
            PhysicalPlan::Distinct { input, partial } => {
                let kind = if *partial {
                    "Distinct(partial)"
                } else {
                    "Distinct"
                };
                self.build_unary(plan, input, kind, true)
            }
            PhysicalPlan::Exchange { input, .. } => self.build_unary(plan, input, "Exchange", true),
            PhysicalPlan::HashJoin { left, right, .. } => {
                // Build side runs before probe; visit build first so build nodes precede probe.
                let (right_id, _, _) = self.build(right);
                let (left_id, left_pipe, left_broke) = self.build(left);
                let pipe = if left_broke {
                    self.alloc_pipeline()
                } else {
                    left_pipe
                };
                let right_tables = right.base_tables();
                let kind = if right_tables.len() == 1 {
                    format!("HashJoin({})", right_tables[0])
                } else {
                    "HashJoin".to_string()
                };
                let idx = self.push_node(plan, kind, None, pipe, vec![left_id, right_id], false);
                (self.nodes[idx].id.clone(), pipe, false)
            }
            PhysicalPlan::AsofJoin { left, right, .. } => {
                let (right_id, _, _) = self.build(right);
                let (left_id, left_pipe, left_broke) = self.build(left);
                let pipe = if left_broke {
                    self.alloc_pipeline()
                } else {
                    left_pipe
                };
                let idx = self.push_node(
                    plan,
                    "AsofJoin".to_string(),
                    None,
                    pipe,
                    vec![left_id, right_id],
                    false,
                );
                (self.nodes[idx].id.clone(), pipe, false)
            }
            PhysicalPlan::Union { inputs, .. } => {
                let mut children = Vec::with_capacity(inputs.len());
                let mut pipe = None;
                for input in inputs {
                    let (cid, cpipe, cbroke) = self.build(input);
                    children.push(cid);
                    if pipe.is_none() && !cbroke {
                        pipe = Some(cpipe);
                    }
                }
                let pipe = pipe.unwrap_or_else(|| self.alloc_pipeline());
                let idx = self.push_node(plan, "Union".to_string(), None, pipe, children, false);
                (self.nodes[idx].id.clone(), pipe, false)
            }
            PhysicalPlan::SetOperation { inputs, .. } => {
                let mut children = Vec::with_capacity(inputs.len());
                for input in inputs {
                    let (cid, _, _) = self.build(input);
                    children.push(cid);
                }
                let pipe = self.alloc_pipeline();
                let idx = self.push_node(
                    plan,
                    "SetOperation".to_string(),
                    None,
                    pipe,
                    children,
                    false,
                );
                (self.nodes[idx].id.clone(), pipe, true)
            }
        }
    }

    fn build_unary(
        &mut self,
        plan: &PhysicalPlan,
        input: &PhysicalPlan,
        kind: &str,
        breaks_after: bool,
    ) -> (String, usize, bool) {
        let (child_id, child_pipe, child_broke) = self.build(input);
        let pipe = if child_broke {
            self.alloc_pipeline()
        } else {
            child_pipe
        };
        let idx = self.push_node(plan, kind.to_string(), None, pipe, vec![child_id], false);
        (self.nodes[idx].id.clone(), pipe, breaks_after)
    }

    fn push_node(
        &mut self,
        plan: &PhysicalPlan,
        kind: String,
        table: Option<String>,
        pipeline: usize,
        children: Vec<String>,
        is_scan: bool,
    ) -> usize {
        let idx = self.nodes.len();
        let id = format!("n{idx}");
        self.nodes.push(FlowPlanNode {
            id,
            kind,
            table,
            pipeline,
            children,
            is_scan,
        });
        self.plan_ptrs
            .insert(std::ptr::from_ref(plan) as usize, idx);
        idx
    }
}

/// Shared store of latest per-worker resource snapshots fed by distributed `ReadStaticProgress`.
#[derive(Default)]
pub struct DistributedFlowWorkers {
    workers: Vec<String>,
    snapshots: Mutex<BTreeMap<String, WorkerScanSnapshot>>,
}

impl DistributedFlowWorkers {
    pub fn new(worker_addrs: &[String]) -> Arc<Self> {
        Arc::new(Self {
            workers: worker_addrs.to_vec(),
            snapshots: Mutex::new(BTreeMap::new()),
        })
    }

    pub fn update(&self, addr: &str, snapshot: WorkerScanSnapshot) {
        self.snapshots.lock().insert(addr.to_owned(), snapshot);
    }

    fn worker_ids(&self) -> Vec<String> {
        (0..self.workers.len()).map(|i| format!("w{i}")).collect()
    }

    fn snapshot_all(&self) -> Vec<(String, WorkerScanSnapshot)> {
        let map = self.snapshots.lock();
        self.workers
            .iter()
            .enumerate()
            .map(|(i, addr)| {
                let snap = map.get(addr).cloned().unwrap_or_default();
                (format!("w{i}"), snap)
            })
            .collect()
    }
}

enum WorkerSource {
    Local {
        pool: Arc<MemoryPool>,
        spill: Option<Arc<dyn SpillRuntime>>,
        budget: ScanByteBudget,
    },
    Distributed {
        workers: Arc<DistributedFlowWorkers>,
    },
}

struct CpuTracker {
    prev_ns: Option<u64>,
    prev_t_ns: u64,
}

impl CpuTracker {
    fn new() -> Self {
        Self {
            prev_ns: None,
            prev_t_ns: 0,
        }
    }

    fn compute(&mut self, t_ns: u64, sample: Option<(u64, u64)>) -> f64 {
        let Some((cpu_ns, cores)) = sample else {
            return 0.0;
        };
        let dt_ns = t_ns.saturating_sub(self.prev_t_ns);
        let prev = self.prev_ns.replace(cpu_ns);
        self.prev_t_ns = t_ns;
        let Some(prev_ns) = prev else {
            if t_ns == 0 || cores == 0 {
                return 0.0;
            }
            return (cpu_ns as f64 / (t_ns as f64 * cores as f64)).clamp(0.0, 1.0);
        };
        if dt_ns == 0 || cores == 0 {
            return 0.0;
        }
        let dc_ns = cpu_ns.saturating_sub(prev_ns);
        (dc_ns as f64 / (dt_ns as f64 * cores as f64)).clamp(0.0, 1.0)
    }
}

struct ThreadCpuTracker {
    prev_ns: HashMap<String, u64>,
    prev_t_ns: u64,
    initialized: bool,
}

impl ThreadCpuTracker {
    fn new() -> Self {
        Self {
            prev_ns: HashMap::new(),
            prev_t_ns: 0,
            initialized: false,
        }
    }

    fn compute<'a>(
        &mut self,
        t_ns: u64,
        snapshots: Option<Vec<goose_vector::ThreadCpuSnapshot>>,
        nodes: &'a [FlowPlanNode],
    ) -> Vec<ThreadHeatSample<'a>> {
        let Some(mut snapshots) = snapshots else {
            return Vec::new();
        };
        snapshots.sort_by(|a, b| thread_sort_key(&a.id).cmp(&thread_sort_key(&b.id)));
        let dt_ns = if self.initialized {
            t_ns.saturating_sub(self.prev_t_ns)
        } else {
            t_ns
        };
        self.prev_t_ns = t_ns;
        self.initialized = true;

        let mut out = Vec::with_capacity(snapshots.len());
        for snap in snapshots {
            let prev = self
                .prev_ns
                .insert(snap.id.clone(), snap.cpu_ns)
                .unwrap_or(0);
            let cpu_busy = if dt_ns == 0 {
                0.0
            } else {
                let dc_ns = snap.cpu_ns.saturating_sub(prev);
                (dc_ns as f64 / dt_ns as f64).clamp(0.0, 1.0)
            };
            let op_idx = if snap.active && snap.active_op.is_some() {
                snap.active_op
            } else if cpu_busy >= 0.005 {
                snap.last_op
            } else {
                None
            };
            let op = op_idx.and_then(|idx| nodes.get(idx as usize).map(|n| n.id.as_str()));
            out.push(ThreadHeatSample {
                id: snap.id,
                cpu_busy,
                op,
            });
        }
        out
    }
}

fn thread_sort_key(id: &str) -> (u8, usize, &str) {
    if let Some(rest) = id.strip_prefix("goose-worker-") {
        if let Ok(idx) = rest.parse::<usize>() {
            return (1, idx, id);
        }
    }
    if id == "main" {
        return (0, 0, id);
    }
    (0, 1, id)
}

struct ThreadHeatSample<'a> {
    id: String,
    cpu_busy: f64,
    op: Option<&'a str>,
}

struct SamplerStop {
    stopped: Mutex<bool>,
    wake: Condvar,
}

/// Active background flow sampler.
///
/// Emits a `goose-flow-v0` header immediately, writes periodic samples every `sample_ms`, and
/// writes one terminal sample on [`Self::finish`] (or [`Drop`]) before joining the thread and
/// flushing the output file.
pub struct FlowSampler {
    registry: Arc<FlowRegistry>,
    stop: Arc<SamplerStop>,
    handle: Option<JoinHandle<()>>,
}

impl FlowSampler {
    pub fn start_local(
        plan: &PhysicalPlan,
        pool: Arc<MemoryPool>,
        spill: Option<Arc<dyn SpillRuntime>>,
        budget: ScanByteBudget,
        query_hash: Option<&str>,
        build_commit: Option<&str>,
    ) -> Option<Self> {
        let cfg = resolve_config()?;
        let registry = FlowRegistry::from_plan(plan);
        let query_hash = query_hash
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| hash_query_text(&plan.display_tree()));
        let commit = build_commit
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| default_build_commit().to_owned());
        Self::spawn(
            cfg,
            registry,
            WorkerSource::Local {
                pool,
                spill,
                budget,
            },
            vec!["w0".to_string()],
            query_hash,
            commit,
        )
    }

    pub fn start_distributed(
        plan: &PhysicalPlan,
        workers: Arc<DistributedFlowWorkers>,
        query_hash: Option<&str>,
        build_commit: Option<&str>,
    ) -> Option<Self> {
        let cfg = resolve_config()?;
        let registry = FlowRegistry::from_plan(plan);
        let query_hash = query_hash
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| hash_query_text(&plan.display_tree()));
        let commit = build_commit
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| default_build_commit().to_owned());
        let worker_ids = workers.worker_ids();
        Self::spawn(
            cfg,
            registry,
            WorkerSource::Distributed { workers },
            worker_ids,
            query_hash,
            commit,
        )
    }

    fn spawn(
        cfg: FlowSampleConfig,
        registry: Arc<FlowRegistry>,
        source: WorkerSource,
        worker_ids: Vec<String>,
        query_hash: String,
        commit: String,
    ) -> Option<Self> {
        let Ok(file) = open_output_file(&cfg.output_path) else {
            return None;
        };
        let mut writer = BufWriter::new(file);
        let mut line = String::with_capacity(1024);
        write_header(
            &mut line,
            &query_hash,
            &commit,
            cfg.sample_ms,
            &worker_ids,
            registry.nodes(),
        );
        if writer.write_all(line.as_bytes()).is_err() {
            return None;
        }
        let _ = writer.flush();

        let stop = Arc::new(SamplerStop {
            stopped: Mutex::new(false),
            wake: Condvar::new(),
        });
        let thread_stop = Arc::clone(&stop);
        let thread_registry = Arc::clone(&registry);
        let interval = Duration::from_millis(cfg.sample_ms);
        let started = Instant::now();
        let host = GlobalContext::current();

        let handle = std::thread::Builder::new()
            .name("goose-flow-sampler".to_string())
            .spawn(move || {
                let _host = host.enter();
                let mut buf = String::with_capacity(2048);
                let mut cpu_trackers: HashMap<String, CpuTracker> = HashMap::new();
                let mut thread_tracker = ThreadCpuTracker::new();
                // Emit t_ms=0 baseline sample immediately.
                emit_tick(
                    &mut writer,
                    &mut buf,
                    started,
                    &thread_registry,
                    &source,
                    &mut cpu_trackers,
                    &mut thread_tracker,
                );
                let _ = writer.flush();

                let mut guard = thread_stop.stopped.lock();
                while !*guard {
                    let _ = thread_stop.wake.wait_for(&mut guard, interval);
                    if *guard {
                        break;
                    }
                    drop(guard);
                    emit_tick(
                        &mut writer,
                        &mut buf,
                        started,
                        &thread_registry,
                        &source,
                        &mut cpu_trackers,
                        &mut thread_tracker,
                    );
                    let _ = writer.flush();
                    guard = thread_stop.stopped.lock();
                }
                drop(guard);
                // Emit final terminal sample so final cumulative counters reconcile with profile.
                emit_tick(
                    &mut writer,
                    &mut buf,
                    started,
                    &thread_registry,
                    &source,
                    &mut cpu_trackers,
                    &mut thread_tracker,
                );
                let _ = writer.flush();
            });

        match handle {
            Ok(handle) => {
                ACTIVE_SAMPLERS.fetch_add(1, Ordering::Relaxed);
                Some(Self {
                    registry,
                    stop,
                    handle: Some(handle),
                })
            }
            Err(_) => None,
        }
    }

    pub fn registry(&self) -> Arc<FlowRegistry> {
        Arc::clone(&self.registry)
    }

    pub fn finish(&mut self) {
        {
            let mut stopped = self.stop.stopped.lock();
            if !*stopped {
                *stopped = true;
                self.stop.wake.notify_all();
            }
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
            ACTIVE_SAMPLERS.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl Drop for FlowSampler {
    fn drop(&mut self) {
        self.finish();
    }
}

fn open_output_file(path: &Path) -> std::io::Result<File> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    File::create(path)
}

fn emit_tick(
    writer: &mut BufWriter<File>,
    buf: &mut String,
    started: Instant,
    registry: &FlowRegistry,
    source: &WorkerSource,
    cpu_trackers: &mut HashMap<String, CpuTracker>,
    thread_tracker: &mut ThreadCpuTracker,
) {
    let elapsed = started.elapsed();
    let t_ns = elapsed.as_nanos() as u64;
    let t_ms = elapsed.as_millis() as u64;
    buf.clear();

    match source {
        WorkerSource::Local {
            pool,
            spill,
            budget,
        } => {
            emit_operator_rows(buf, t_ms, "w0", registry);
            let mem_bytes = pool.reserved_bytes() as u64;
            let disk_bytes = spill.as_ref().map_or(0, |rt| rt.live_bytes());
            let s3_bytes_read = budget.s3_bytes_read();
            let prefetch_bytes = budget.prefetch_resident_bytes();
            let cpu_busy = cpu_trackers
                .entry("w0".to_string())
                .or_insert_with(CpuTracker::new)
                .compute(t_ns, budget.query_cpu());
            let threads =
                thread_tracker.compute(t_ns, budget.query_thread_cpus(), registry.nodes());
            write_worker_row(
                buf,
                WorkerRow {
                    t_ms,
                    worker: "w0",
                    mem_bytes,
                    disk_bytes,
                    s3_bytes_read,
                    prefetch_bytes,
                    cpu_busy,
                    threads: &threads,
                },
            );
        }
        WorkerSource::Distributed { workers } => {
            for (worker_id, snap) in workers.snapshot_all() {
                let cpu_busy = cpu_trackers
                    .entry(worker_id.clone())
                    .or_insert_with(CpuTracker::new)
                    .compute(t_ns, snap.cpu);
                write_worker_row(
                    buf,
                    WorkerRow {
                        t_ms,
                        worker: &worker_id,
                        mem_bytes: snap.mem_bytes,
                        disk_bytes: snap.live_disk_bytes,
                        s3_bytes_read: snap.s3_bytes_read,
                        prefetch_bytes: snap.prefetch_bytes,
                        cpu_busy,
                        threads: &[],
                    },
                );
            }
        }
    }

    let _ = writer.write_all(buf.as_bytes());
}

fn emit_operator_rows(buf: &mut String, t_ms: u64, worker: &str, registry: &FlowRegistry) {
    for (idx, node) in registry.nodes().iter().enumerate() {
        let sample = registry.sample_node(idx);
        let _ = write!(buf, "{{\"t_ms\":{t_ms},\"worker\":");
        write_json_str(buf, worker);
        buf.push_str(",\"op\":");
        write_json_str(buf, &node.id);
        buf.push_str(",\"kind\":");
        write_json_str(buf, &node.kind);
        let _ = writeln!(
            buf,
            ",\"rows_in\":{},\"rows_out\":{},\"bytes_in\":{},\"bytes_out\":{}}}",
            sample.rows_in, sample.rows_out, sample.bytes_in, sample.bytes_out
        );
    }
}

struct WorkerRow<'a> {
    t_ms: u64,
    worker: &'a str,
    mem_bytes: u64,
    disk_bytes: u64,
    s3_bytes_read: u64,
    prefetch_bytes: u64,
    cpu_busy: f64,
    threads: &'a [ThreadHeatSample<'a>],
}

fn write_worker_row(buf: &mut String, row: WorkerRow<'_>) {
    let _ = write!(buf, "{{\"t_ms\":{},\"worker\":", row.t_ms);
    write_json_str(buf, row.worker);
    let _ = write!(
        buf,
        ",\"op\":null,\"mem_bytes\":{},\"disk_bytes\":{},\"s3_bytes_read\":{},\"prefetch_bytes\":{},\"cpu_busy\":{:.4}",
        row.mem_bytes,
        row.disk_bytes,
        row.s3_bytes_read,
        row.prefetch_bytes,
        row.cpu_busy
    );
    if !row.threads.is_empty() {
        buf.push_str(",\"threads\":[");
        for (i, t) in row.threads.iter().enumerate() {
            if i > 0 {
                buf.push(',');
            }
            buf.push_str("{\"id\":");
            write_json_str(buf, &t.id);
            let _ = write!(buf, ",\"cpu_busy\":{:.4},\"op\":", t.cpu_busy);
            match t.op {
                Some(op) => write_json_str(buf, op),
                None => buf.push_str("null"),
            }
            buf.push('}');
        }
        buf.push(']');
    }
    buf.push_str("}\n");
}

fn write_header(
    buf: &mut String,
    query_hash: &str,
    commit: &str,
    sample_ms: u64,
    workers: &[String],
    plan: &[FlowPlanNode],
) {
    buf.clear();
    buf.push_str("{\"header\":{\"format\":");
    write_json_str(buf, FLOW_SAMPLE_FORMAT);
    buf.push_str(",\"synthetic\":false,\"query_hash\":");
    write_json_str(buf, query_hash);
    buf.push_str(",\"commit\":");
    write_json_str(buf, commit);
    let _ = write!(buf, ",\"sample_ms\":{sample_ms},\"workers\":[");
    for (i, worker) in workers.iter().enumerate() {
        if i > 0 {
            buf.push(',');
        }
        write_json_str(buf, worker);
    }
    buf.push_str("],\"plan\":[");
    for (i, node) in plan.iter().enumerate() {
        if i > 0 {
            buf.push(',');
        }
        buf.push_str("{\"id\":");
        write_json_str(buf, &node.id);
        buf.push_str(",\"kind\":");
        write_json_str(buf, &node.kind);
        if let Some(table) = &node.table {
            buf.push_str(",\"table\":");
            write_json_str(buf, table);
        }
        let _ = write!(buf, ",\"pipeline\":{},\"children\":[", node.pipeline);
        for (j, child) in node.children.iter().enumerate() {
            if j > 0 {
                buf.push(',');
            }
            write_json_str(buf, child);
        }
        buf.push_str("]}");
    }
    buf.push_str("]}}\n");
}

fn write_json_str(buf: &mut String, s: &str) {
    buf.push('"');
    for ch in s.chars() {
        match ch {
            '"' => buf.push_str("\\\""),
            '\\' => buf.push_str("\\\\"),
            '\n' => buf.push_str("\\n"),
            '\r' => buf.push_str("\\r"),
            '\t' => buf.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(buf, "\\u{:04x}", c as u32);
            }
            c => buf.push(c),
        }
    }
    buf.push('"');
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use goose_ir::col;
    use goose_ir::count_star;
    use goose_ir::lit;
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::GlobalContext;
    use goose_ir::LogicalPlan;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::TableSource;
    use goose_vector::Vector;

    use super::*;
    use crate::config::ExecutionConfig;
    use crate::engine::execute_physical_plan;
    use crate::engine::execute_physical_plan_stream;
    use crate::engine::ExecutionContext;
    use crate::planner::PhysicalPlanner;

    static SAMPLER_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn ctx_with_env(vars: &[(&str, &str)]) -> Arc<GlobalContext> {
        let mut builder = GlobalContext::isolated();
        for (k, v) in vars {
            builder = builder.env(*k, *v);
        }
        builder.build()
    }

    fn host_ctx_with_env(vars: &[(&str, &str)]) -> Arc<GlobalContext> {
        let mut builder = GlobalContext::builder_from_host();
        for (k, v) in vars {
            builder = builder.env(*k, *v);
        }
        builder.build()
    }

    fn make_table(rows: usize) -> Arc<dyn TableSource> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let ks: Vec<ScalarValue> = (0..rows)
            .map(|i| ScalarValue::Int64((i % 4) as i64))
            .collect();
        let vs: Vec<ScalarValue> = (0..rows).map(|i| ScalarValue::Int64(i as i64)).collect();
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &ks).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &vs).unwrap()),
            ],
        )
        .unwrap();
        Arc::new(MemoryTableSource::new("t", (*schema).clone(), vec![batch]))
    }

    fn extract_u64(line: &str, key: &str) -> u64 {
        let pat = format!("\"{key}\":");
        let start = line
            .find(&pat)
            .unwrap_or_else(|| panic!("missing {key} in {line}"))
            + pat.len();
        let tail = &line[start..];
        let end = tail
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(tail.len());
        tail[..end].parse::<u64>().unwrap()
    }

    #[test]
    fn env_gating_requires_both_ms_and_out_path() {
        {
            let host = ctx_with_env(&[]);
            let _g = host.enter();
            assert_eq!(resolve_config(), None);
        }
        {
            let host = ctx_with_env(&[(FLOW_SAMPLE_MS_ENV, "0"), (FLOW_SAMPLE_OUT_ENV, "/tmp/x")]);
            let _g = host.enter();
            assert_eq!(resolve_config(), None);
        }
        {
            let host = ctx_with_env(&[(FLOW_SAMPLE_MS_ENV, "100")]);
            let _g = host.enter();
            assert_eq!(resolve_config(), None);
            assert!(matches!(
                resolve_config_checked(),
                FlowSampleConfigResolution::Invalid(_)
            ));
        }
        {
            let host = ctx_with_env(&[(FLOW_SAMPLE_MS_ENV, "100"), (FLOW_SAMPLE_OUT_ENV, "   ")]);
            let _g = host.enter();
            assert_eq!(resolve_config(), None);
        }
        {
            let host = ctx_with_env(&[
                (FLOW_SAMPLE_MS_ENV, "50"),
                (FLOW_SAMPLE_OUT_ENV, "/tmp/flow_test.jsonl"),
            ]);
            let _g = host.enter();
            assert_eq!(
                resolve_config(),
                Some(FlowSampleConfig {
                    sample_ms: 50,
                    output_path: PathBuf::from("/tmp/flow_test.jsonl"),
                })
            );
        }
    }

    #[test]
    fn always_on_pipeline_and_driver_ids_work_without_timeline_observer() {
        assert!(!goose_ir::timeline::is_active());
        let p1 = goose_ir::timeline::pipeline_id();
        let p2 = goose_ir::timeline::pipeline_id();
        assert_ne!(p1, 0);
        assert_ne!(p2, 0);
        assert_ne!(p1, p2);

        let seen = parking_lot::Mutex::new(Vec::new());
        crate::pool::MorselThreadPool::global().scope(2, &|driver| {
            let current = crate::pool::current_pipeline_driver();
            seen.lock().push((driver, current));
        });
        let seen = seen.into_inner();
        assert_eq!(seen.len(), 2);
        for (driver, current) in &seen {
            let (pipe, drv) = current.expect("pipeline/driver id should be set");
            assert_ne!(pipe, 0);
            assert_eq!(drv, *driver);
        }
        assert_eq!(seen[0].1.unwrap().0, seen[1].1.unwrap().0);
    }

    #[test]
    fn local_execution_emits_valid_jsonl_matching_profile_counts() {
        let _lock = SAMPLER_TEST_LOCK.lock();
        let out_path = std::env::temp_dir().join(format!(
            "goose_flow_local_{}.jsonl",
            goose_ir::timeline::pipeline_id()
        ));
        let _ = std::fs::remove_file(&out_path);

        let host = ctx_with_env(&[
            (FLOW_SAMPLE_MS_ENV, "20"),
            (FLOW_SAMPLE_OUT_ENV, out_path.to_str().unwrap()),
        ]);
        let _host_guard = host.enter();

        let table = make_table(2048);
        let schema = table.schema().clone();
        let catalog: HashMap<String, Arc<dyn TableSource>> =
            HashMap::from([("t".to_string(), table)]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema));
        let filtered = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: Expr::BinaryExpr {
                left: Box::new(col("v")),
                op: BinaryOp::Lt,
                right: Box::new(lit(ScalarValue::Int64(1000))),
                data_type: DataType::Boolean,
            },
        };
        let agg = LogicalPlan::Aggregate {
            input: Box::new(filtered),
            group_exprs: vec![col("k")],
            aggr_exprs: vec![count_star()],
            default_groups: Vec::new(),
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("count", DataType::Int64, false),
            ]),
        };

        let mut cfg = ExecutionConfig::default().with_num_drivers(2);
        cfg.query_hash = Some(hash_query_text(
            "SELECT k, count(*) FROM t WHERE v < 1000 GROUP BY k",
        ));
        let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&agg).unwrap();
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let (batches, profile) = execute_physical_plan(&plan, &ctx).unwrap();
        let total_rows: usize = batches.iter().map(RowVector::active_rows).sum();
        assert_eq!(total_rows, 4);
        assert!(
            !is_active(),
            "sampler must decrement ACTIVE_SAMPLERS on finish"
        );

        let content = std::fs::read_to_string(&out_path).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert!(
            lines.len() >= 4,
            "expected header + samples, got:\n{content}"
        );

        // Header checks
        let header = lines[0];
        assert!(header.contains("\"format\":\"goose-flow-v0\""), "{header}");
        assert!(header.contains("\"synthetic\":false"), "{header}");
        assert!(header.contains("\"query_hash\":"), "{header}");
        assert!(header.contains("\"commit\":"), "{header}");
        assert!(header.contains("\"sample_ms\":20"), "{header}");
        assert!(header.contains("\"workers\":[\"w0\"]"), "{header}");
        assert!(header.contains("\"table\":\"t\""), "{header}");

        // Find last sample per operator and worker row
        let mut last_by_op: HashMap<String, &str> = HashMap::new();
        let mut last_worker: Option<&str> = None;
        for &line in &lines[1..] {
            if line.contains("\"op\":null") {
                assert!(line.contains("\"mem_bytes\":"), "{line}");
                assert!(line.contains("\"disk_bytes\":"), "{line}");
                assert!(line.contains("\"s3_bytes_read\":"), "{line}");
                assert!(line.contains("\"prefetch_bytes\":"), "{line}");
                assert!(line.contains("\"cpu_busy\":"), "{line}");
                last_worker = Some(line);
            } else {
                let op_start = line.find("\"op\":\"").unwrap() + 6;
                let op_end = op_start + line[op_start..].find('"').unwrap();
                last_by_op.insert(line[op_start..op_end].to_string(), line);
            }
        }
        assert!(last_worker.is_some());

        // Reconcile terminal sample counts against ExecutionProfile
        let root_prof = profile.root.as_ref().unwrap();
        let agg_line = last_by_op
            .values()
            .find(|l| l.contains("HashAggregate"))
            .unwrap();
        assert_eq!(extract_u64(agg_line, "rows_in"), root_prof.metrics.rows_in);
        assert_eq!(
            extract_u64(agg_line, "rows_out"),
            root_prof.metrics.rows_out
        );
        assert_eq!(extract_u64(agg_line, "rows_in"), 1000);
        assert_eq!(extract_u64(agg_line, "rows_out"), 4);
        assert!(extract_u64(agg_line, "bytes_in") > 0, "{agg_line}");
        assert!(extract_u64(agg_line, "bytes_out") > 0, "{agg_line}");

        let scan_line = last_by_op
            .values()
            .find(|l| l.contains("ParquetScan"))
            .unwrap();
        assert_eq!(extract_u64(scan_line, "rows_out"), 2048);
        assert!(extract_u64(scan_line, "bytes_out") > 0, "{scan_line}");

        let filter_line = last_by_op
            .values()
            .find(|l| l.contains("\"Filter\""))
            .unwrap();
        assert_eq!(extract_u64(filter_line, "rows_in"), 2048);
        assert_eq!(extract_u64(filter_line, "rows_out"), 1000);
        assert!(extract_u64(filter_line, "bytes_in") > 0, "{filter_line}");
        assert!(extract_u64(filter_line, "bytes_out") > 0, "{filter_line}");

        // Also verify streaming execution path (`execute_physical_plan_stream`).
        let stream_out = std::env::temp_dir().join(format!(
            "goose_flow_stream_{}.jsonl",
            goose_ir::timeline::pipeline_id()
        ));
        let _ = std::fs::remove_file(&stream_out);
        let stream_host = ctx_with_env(&[
            (FLOW_SAMPLE_MS_ENV, "20"),
            (FLOW_SAMPLE_OUT_ENV, stream_out.to_str().unwrap()),
        ]);
        let _stream_guard = stream_host.enter();
        let stream = execute_physical_plan_stream(&plan, &ctx).unwrap();
        for batch in stream {
            let _ = batch.unwrap();
        }
        let stream_content = std::fs::read_to_string(&stream_out).unwrap();
        assert!(stream_content.contains("\"format\":\"goose-flow-v0\""));
        assert!(stream_content.contains("\"rows_out\":4"));
        assert!(!is_active());

        let _ = std::fs::remove_file(&out_path);
        let _ = std::fs::remove_file(&stream_out);
    }

    #[test]
    fn distributed_flow_workers_emit_multi_worker_rows() {
        let _lock = SAMPLER_TEST_LOCK.lock();
        let out_path = std::env::temp_dir().join(format!(
            "goose_flow_dist_{}.jsonl",
            goose_ir::timeline::pipeline_id()
        ));
        let _ = std::fs::remove_file(&out_path);
        let host = ctx_with_env(&[
            (FLOW_SAMPLE_MS_ENV, "20"),
            (FLOW_SAMPLE_OUT_ENV, out_path.to_str().unwrap()),
        ]);
        let _guard = host.enter();

        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let plan = PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema),
        };
        let workers =
            DistributedFlowWorkers::new(&["127.0.0.1:5001".into(), "127.0.0.1:5002".into()]);
        workers.update(
            "127.0.0.1:5001",
            WorkerScanSnapshot {
                cpu: Some((50_000_000, 4)),
                mem_bytes: 1024,
                live_disk_bytes: 2048,
                s3_bytes_read: 4096,
                prefetch_bytes: 512,
                ..Default::default()
            },
        );
        workers.update(
            "127.0.0.1:5002",
            WorkerScanSnapshot {
                cpu: Some((25_000_000, 4)),
                mem_bytes: 3072,
                live_disk_bytes: 0,
                s3_bytes_read: 8192,
                prefetch_bytes: 256,
                ..Default::default()
            },
        );
        let mut sampler =
            FlowSampler::start_distributed(&plan, workers, Some("deadbeef"), Some("1234abcd"))
                .unwrap();
        sampler.finish();

        let content = std::fs::read_to_string(&out_path).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert!(
            lines[0].contains("\"workers\":[\"w0\",\"w1\"]"),
            "{}",
            lines[0]
        );
        assert!(lines[0].contains("\"query_hash\":\"deadbeef\""));
        assert!(lines[0].contains("\"commit\":\"1234abcd\""));
        assert!(content.contains("\"worker\":\"w0\",\"op\":null,\"mem_bytes\":1024,\"disk_bytes\":2048,\"s3_bytes_read\":4096,\"prefetch_bytes\":512"));
        assert!(content.contains("\"worker\":\"w1\",\"op\":null,\"mem_bytes\":3072,\"disk_bytes\":0,\"s3_bytes_read\":8192,\"prefetch_bytes\":256"));
        let _ = std::fs::remove_file(&out_path);
    }

    #[test]
    fn thread_heat_tracker_sorts_naturally_and_clears_idle_ops() {
        let nodes = vec![
            FlowPlanNode {
                id: "n0".into(),
                kind: "ParquetScan".into(),
                table: Some("t".into()),
                pipeline: 0,
                children: vec![],
                is_scan: true,
            },
            FlowPlanNode {
                id: "n12".into(),
                kind: "HashAggregate".into(),
                table: None,
                pipeline: 1,
                children: vec!["n0".into()],
                is_scan: false,
            },
        ];
        let mut tracker = ThreadCpuTracker::new();
        // Tick 0: baseline (dt=0 -> cpu_busy=0.0).
        let t0 = tracker.compute(
            0,
            Some(vec![
                goose_vector::ThreadCpuSnapshot {
                    id: "goose-worker-10".into(),
                    cpu_ns: 0,
                    active: false,
                    active_op: None,
                    last_op: None,
                },
                goose_vector::ThreadCpuSnapshot {
                    id: "goose-worker-2".into(),
                    cpu_ns: 0,
                    active: false,
                    active_op: None,
                    last_op: None,
                },
                goose_vector::ThreadCpuSnapshot {
                    id: "main".into(),
                    cpu_ns: 0,
                    active: true,
                    active_op: Some(1),
                    last_op: Some(1),
                },
            ]),
            &nodes,
        );
        let ids: Vec<&str> = t0.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(ids, vec!["main", "goose-worker-2", "goose-worker-10"]);
        assert_eq!(t0[0].op, Some("n12"));
        assert_eq!(t0[1].op, None);

        // Tick 1 (100 ms later): main burned 98 ms on n12, worker-2 burned 80 ms on n0 and just
        // parked right before the tick, worker-10 stayed idle with stale last_op=0.
        let t1 = tracker.compute(
            100_000_000,
            Some(vec![
                goose_vector::ThreadCpuSnapshot {
                    id: "goose-worker-10".into(),
                    cpu_ns: 0,
                    active: false,
                    active_op: None,
                    last_op: Some(0),
                },
                goose_vector::ThreadCpuSnapshot {
                    id: "goose-worker-2".into(),
                    cpu_ns: 80_000_000,
                    active: false,
                    active_op: None,
                    last_op: Some(0),
                },
                goose_vector::ThreadCpuSnapshot {
                    id: "main".into(),
                    cpu_ns: 98_000_000,
                    active: true,
                    active_op: Some(1),
                    last_op: Some(1),
                },
            ]),
            &nodes,
        );
        assert!((t1[0].cpu_busy - 0.98).abs() < 1e-6);
        assert_eq!(t1[0].op, Some("n12"));
        assert!((t1[1].cpu_busy - 0.80).abs() < 1e-6);
        assert_eq!(t1[1].op, Some("n0"));
        assert_eq!(t1[2].cpu_busy, 0.0);
        assert_eq!(t1[2].op, None);
    }

    #[cfg(any(
        target_os = "macos",
        all(target_os = "linux", target_pointer_width = "64")
    ))]
    #[test]
    fn local_flow_sampler_emits_per_thread_heat_with_active_ops_and_pool_propagation() {
        let _lock = SAMPLER_TEST_LOCK.lock();
        let out_path = std::env::temp_dir().join(format!(
            "goose_flow_threads_{}.jsonl",
            goose_ir::timeline::pipeline_id()
        ));
        let _ = std::fs::remove_file(&out_path);
        let host = host_ctx_with_env(&[
            (FLOW_SAMPLE_MS_ENV, "15"),
            (FLOW_SAMPLE_OUT_ENV, out_path.to_str().unwrap()),
        ]);
        let _guard = host.enter();

        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let plan = PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema),
        };
        let pool = MemoryPool::unbounded();
        let budget = ScanByteBudget::tracked(None);
        budget.set_cpu_capacity(4);
        let _scan = budget.enter();
        let _cpu = budget.enter_query_cpu();
        let mut sampler = FlowSampler::start_local(
            &plan,
            pool,
            None,
            budget.clone(),
            Some("cafebabe"),
            Some("296189bf"),
        )
        .unwrap();
        let reg = sampler.registry();
        let metrics = OperatorMetrics::new_arc();
        reg.register_plan(&plan, &metrics);
        {
            let _op = enter_op(&metrics);
            // Fan out across the global MorselThreadPool so worker threads inherit flow_op="n0".
            crate::pool::MorselThreadPool::global().map(4, 4, |_| {
                let clock = goose_ir::GlobalContext::current()
                    .executor_thread_clock()
                    .unwrap();
                let start = clock.nanos().unwrap();
                while clock.nanos().unwrap() - start < 25_000_000 {
                    std::hint::spin_loop();
                }
            });
        }
        sampler.finish();

        let content = std::fs::read_to_string(&out_path).unwrap();
        let worker_rows: Vec<&str> = content
            .lines()
            .skip(1)
            .filter(|l| l.contains("\"op\":null"))
            .collect();
        assert!(
            worker_rows.iter().any(|l| l.contains("\"threads\":[")),
            "expected per-thread breakdown on local worker rows:\n{content}"
        );
        assert!(
            worker_rows
                .iter()
                .any(|l| l.contains("\"op\":\"n0\"") && l.contains("goose-worker-")),
            "expected goose-worker-* threads to inherit active op n0:\n{content}"
        );
        let _ = std::fs::remove_file(&out_path);
    }
}
