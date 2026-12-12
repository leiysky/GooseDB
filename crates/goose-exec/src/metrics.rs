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
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

/// Aggregate source-read samples and scheduling time across scan drivers.
/// CPU and wall durations cover exactly the intervals with two usable CPU readings.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScanTiming {
    pub planned_row_groups: u64,
    pub read_intervals: u64,
    pub cpu_samples: u64,
    pub unavailable_samples: u64,
    pub sampled_cpu_ns: u64,
    pub sampled_wall_ns: u64,
    pub claim_calls: u64,
    pub claim_ns: u64,
}

impl ScanTiming {
    fn merge(&mut self, other: &Self) {
        self.planned_row_groups = self
            .planned_row_groups
            .saturating_add(other.planned_row_groups);
        self.read_intervals += other.read_intervals;
        self.cpu_samples += other.cpu_samples;
        self.unavailable_samples += other.unavailable_samples;
        self.sampled_cpu_ns += other.sampled_cpu_ns;
        self.sampled_wall_ns += other.sampled_wall_ns;
        self.claim_calls += other.claim_calls;
        self.claim_ns += other.claim_ns;
    }

    pub fn recorded(&self) -> bool {
        self.read_intervals != 0 || self.claim_calls != 0 || self.planned_row_groups != 0
    }

    pub fn summary(&self) -> String {
        let cpu = if self.cpu_samples != 0 {
            format!("{:.3}", self.sampled_cpu_ns as f64 / 1e6)
        } else {
            "unavailable".to_owned()
        };
        format!(
            "sampled_source_cpu_ms={cpu}, sampled_source_wall_ms={:.3}, cpu_samples={}/{}, unavailable_samples={}, claim_ms={:.3}, claims={}",
            self.sampled_wall_ns as f64 / 1e6,
            self.cpu_samples,
            self.read_intervals,
            self.unavailable_samples,
            self.claim_ns as f64 / 1e6,
            self.claim_calls
        )
    }
}

#[derive(Debug, Default)]
pub struct OperatorMetrics {
    pub(crate) join_id: u64,
    profile_id: std::sync::OnceLock<u64>,
    flow_op: AtomicU32,
    scan_timing: parking_lot::Mutex<ScanTiming>,
    pub wall_time_ns: AtomicU64,
    pub rows_in: AtomicU64,
    pub rows_out: AtomicU64,
    pub batches_in: AtomicU64,
    pub batches_out: AtomicU64,
    pub morsels_processed: AtomicU64,
    pub bytes_in: AtomicU64,
    pub output_bytes: AtomicU64,
    pub bytes_scanned: AtomicU64,
    pub pruned_row_groups: AtomicU64,
    pub pruned_files: AtomicU64,
    pub spilled_bytes: AtomicU64,
    pub spill_files: AtomicU64,
}

impl OperatorMetrics {
    /// Identifies this operator across drivers without exposing an address or reusing an ID.
    pub(crate) fn profile_id(&self) -> u64 {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        *self
            .profile_id
            .get_or_init(|| NEXT.fetch_add(1, Ordering::Relaxed))
    }

    /// Record this operator's 0-based `FlowPlanNode` index (stored as `idx + 1`; `0` = unset).
    #[inline]
    pub(crate) fn set_flow_op(&self, idx: usize) {
        if let Ok(encoded) = u32::try_from(idx.saturating_add(1)) {
            self.flow_op.store(encoded, Ordering::Relaxed);
        }
    }

    /// Encoded `FlowPlanNode` identifier (`0` = unset, `idx + 1` = node `idx`).
    #[inline]
    pub(crate) fn flow_op(&self) -> u32 {
        self.flow_op.load(Ordering::Relaxed)
    }

    pub(crate) fn new_join() -> Arc<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Arc::new(Self {
            join_id: NEXT.fetch_add(1, Ordering::Relaxed),
            ..Self::default()
        })
    }

    pub fn new_arc() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub(crate) fn record_scan_timing(&self, timing: &ScanTiming) {
        self.scan_timing.lock().merge(timing);
    }

    pub(crate) fn record_claim_ns(&self, ns: u64) {
        let mut timing = self.scan_timing.lock();
        timing.claim_calls += 1;
        timing.claim_ns += ns;
    }

    #[inline]
    pub fn add_wall_ns(&self, ns: u64) {
        self.wall_time_ns.fetch_add(ns, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_rows_in(&self, n: u64) {
        self.rows_in.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_rows_out(&self, n: u64) {
        self.rows_out.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_batches_in(&self, n: u64) {
        self.batches_in.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_batches_out(&self, n: u64) {
        self.batches_out.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_morsels(&self, n: u64) {
        self.morsels_processed.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_bytes_in(&self, n: u64) {
        self.bytes_in.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_output_bytes(&self, n: u64) {
        self.output_bytes.fetch_add(n, Ordering::Relaxed);
    }
    pub fn add_bytes_scanned(&self, n: u64) {
        self.bytes_scanned.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_pruned_row_groups(&self, n: u64) {
        self.pruned_row_groups.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_pruned_files(&self, n: u64) {
        self.pruned_files.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_spilled_bytes(&self, n: u64) {
        self.spilled_bytes.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_spill_files(&self, n: u64) {
        self.spill_files.fetch_add(n, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            incomplete_local_cost: false,
            local_operator_ids: self.profile_id.get().copied().into_iter().collect(),
            scan_timing: *self.scan_timing.lock(),
            fragment_reads: Default::default(),
            wall_time_ns: self.wall_time_ns.load(Ordering::Relaxed),
            rows_in: self.rows_in.load(Ordering::Relaxed),
            rows_out: self.rows_out.load(Ordering::Relaxed),
            batches_in: self.batches_in.load(Ordering::Relaxed),
            batches_out: self.batches_out.load(Ordering::Relaxed),
            morsels_processed: self.morsels_processed.load(Ordering::Relaxed),
            bytes_in: self.bytes_in.load(Ordering::Relaxed),
            output_bytes: self.output_bytes.load(Ordering::Relaxed),
            bytes_scanned: self.bytes_scanned.load(Ordering::Relaxed),
            pruned_row_groups: self.pruned_row_groups.load(Ordering::Relaxed),
            pruned_files: self.pruned_files.load(Ordering::Relaxed),
            spilled_bytes: self.spilled_bytes.load(Ordering::Relaxed),
            spill_files: self.spill_files.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct MetricsSnapshot {
    /// Locally observed physical instances contributing to this execution node.
    pub local_operator_ids: Vec<u64>,
    /// Some work contributing to this snapshot has no process-local cost identity.
    pub incomplete_local_cost: bool,
    pub scan_timing: ScanTiming,
    /// Fragment-wide observations live on the root of each worker stage.
    pub fragment_reads: goose_vector::FragmentReads,
    pub wall_time_ns: u64,
    pub rows_in: u64,
    pub rows_out: u64,
    pub batches_in: u64,
    pub batches_out: u64,
    pub morsels_processed: u64,
    pub bytes_in: u64,
    pub output_bytes: u64,
    pub bytes_scanned: u64,
    pub pruned_row_groups: u64,
    pub pruned_files: u64,
    pub spilled_bytes: u64,
    pub spill_files: u64,
}

impl MetricsSnapshot {
    pub(crate) fn merge_spills_from(&mut self, other: &Self) {
        self.spilled_bytes = self.spilled_bytes.saturating_add(other.spilled_bytes);
        self.spill_files = self.spill_files.saturating_add(other.spill_files);
    }

    pub fn merge_from(&mut self, other: &MetricsSnapshot) {
        fn missing_cost(m: &MetricsSnapshot) -> bool {
            m.incomplete_local_cost
                || (m.local_operator_ids.is_empty()
                    && (m.rows_in != 0 || m.rows_out != 0 || m.wall_time_ns != 0))
        }
        self.incomplete_local_cost = missing_cost(self) || missing_cost(other);
        for id in &other.local_operator_ids {
            if !self.local_operator_ids.contains(id) {
                self.local_operator_ids.push(*id);
            }
        }
        self.scan_timing.merge(&other.scan_timing);
        self.fragment_reads.merge(&other.fragment_reads);
        self.wall_time_ns += other.wall_time_ns;
        self.rows_in += other.rows_in;
        self.rows_out += other.rows_out;
        self.batches_in += other.batches_in;
        self.batches_out += other.batches_out;
        self.morsels_processed += other.morsels_processed;
        self.output_bytes += other.output_bytes;
        self.bytes_scanned += other.bytes_scanned;
        self.pruned_row_groups += other.pruned_row_groups;
        self.pruned_files += other.pruned_files;
        self.spilled_bytes += other.spilled_bytes;
        self.spill_files += other.spill_files;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProfileHashAggMode {
    Single,
    Partial,
    Final,
    CascadingRollup,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ProfileOperatorKind {
    Scan { table_name: String },
    Filter,
    Project,
    HashJoin,
    AsofJoin,
    HashAgg(ProfileHashAggMode),
    Distinct { partial: bool },
    Sort,
    TopN,
    Limit,
    Window,
    Expand,
    Unnest,
    Union,
    Intersect,
    Except,
    ExchangeSource { exchange_id: u64 },
    ShuffleExchange,
    RuntimeFilter,
    MaterializeCte { id: Option<u64> },
    CteScan { id: Option<u64> },
    Sink,
    Values,
    EmptyRelation,
    Other,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProfileRuntimeFilterMeta {
    pub join_id: u64,
    pub elided_exact_rf: bool,
    pub applied_producer_join_ids: Vec<u64>,
}

impl ProfileRuntimeFilterMeta {
    pub(crate) fn applied(filters: &[goose_vector::RuntimeFilter]) -> Self {
        let mut ids: Vec<_> = filters
            .iter()
            .filter_map(|filter| filter.producer_join_id)
            .collect();
        ids.sort_unstable();
        ids.dedup();
        Self {
            applied_producer_join_ids: ids,
            ..Default::default()
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExecutionProfileNode {
    pub kind: ProfileOperatorKind,
    pub rf_meta: ProfileRuntimeFilterMeta,
    pub operator: String,
    pub metrics: MetricsSnapshot,
    pub children: Vec<ExecutionProfileNode>,
}

impl ExecutionProfileNode {
    pub fn sum_metric(&self, field: impl Fn(&Self) -> u64 + Copy) -> u64 {
        self.children.iter().fold(field(self), |sum, child| {
            sum.saturating_add(child.sum_metric(field))
        })
    }

    /// Sum only physical scans, excluding exchange and materialized inputs.
    pub fn sum_scan_metric(&self, field: fn(&MetricsSnapshot) -> u64) -> u64 {
        self.sum_metric(|node| match node.kind {
            ProfileOperatorKind::Scan { .. } => field(&node.metrics),
            _ => 0,
        })
    }
}

/// Memory request sent to a remote worker and its reported stage pool ceiling.
#[derive(Debug, Clone, Copy)]
pub struct RemoteStageMemory {
    pub dispatched_bytes: Option<u64>,
    pub effective_bytes: Option<u64>,
}

/// Per-worker execution sample recorded by the distributed coordinator for one stage.
#[derive(Debug, Clone, Default)]
pub struct WorkerStageSample {
    pub remote_memory: Option<RemoteStageMemory>,
    pub worker_addr: String,
    pub wall_ms: f64,
    /// Contribution to the stage-wide estimate of projected source bytes.
    pub bytes_scanned: u64,
    /// Bytes emitted in decoded batches by this worker’s table scans.
    pub decoded_scan_bytes: u64,
    pub morsels_processed: u64,
    pub rows_out: u64,
    pub peak_memory_bytes: u64,
    pub spilled_bytes: u64,
    pub spill_files: u64,
}

/// Aggregated stage-level execution telemetry used for utilization resource accounting.
#[derive(Debug, Clone, Default)]
pub struct StageExecutionSummary {
    pub stage_id: u64,
    pub wall_ms: f64,
    pub worker_samples: Vec<WorkerStageSample>,
}

/// Query-level coordinator/control timing breakdown for comparing single-node vs cluster overhead.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueryTiming {
    /// SQL parse, logical/RBO/CBO optimization, routing, physical planning, and local admission.
    pub planning_ns: u64,
    /// Distributed OpenJob RPC fan-out prior to first stage dispatch.
    pub open_job_ns: u64,
    /// Coordinator wall duration of the root/final stage (`outgoing.is_none()`).
    pub final_stage_ns: u64,
    /// Root stage result decoding / collection outside worker execution.
    pub result_collect_ns: u64,
    /// Distributed ClearJob RPC fan-out and shuffle counter merge.
    pub clear_job_ns: u64,
    /// Post-execution profile finalization and plan string rendering inside query wall_ms.
    pub post_exec_ns: u64,
}

/// Decisions taken by distributed adaptive stage planning for one query. Each counter is
/// incremented by the coordinator when the decision changes a dispatched stage.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AqeCounters {
    /// Committed hash exchanges replicated so their probe stage runs inline without a shuffle.
    pub broadcast_promotions: u64,
    /// Runtime broadcast candidates that stayed hash partitioned after observing their size.
    pub broadcast_declines: u64,
    /// Join stages whose hot probe buckets were split across workers.
    pub skew_splits: u64,
    /// Probe buckets split across those stages.
    pub skew_hot_buckets: u64,
    /// Stages that ran on fewer workers after coalescing small hash buckets.
    pub bucket_coalesces: u64,
    /// Worker fragments those coalesced stages did not dispatch.
    pub coalesced_workers_released: u64,
    /// Small replicated leaf stages that ran as one fragment.
    pub small_leaf_collapses: u64,
    /// Hash joins over committed inputs whose build and probe inputs were swapped.
    pub build_swaps: u64,
}

#[derive(Debug, Clone, Default)]
pub struct ExecutionProfile {
    /// None if the query did not request a distributed shuffle profile.
    pub shuffle: Option<shuffle::ShuffleProfile>,
    pub task_tails: Option<tails::TaskTails>,
    pub missing_shuffle_workers: Vec<String>,
    pub total_wall_ns: u64,
    pub query_timing: Option<QueryTiming>,
    pub root: Option<ExecutionProfileNode>,
    pub sink_summary: Option<goose_vector::SinkCommitInfo>,
    pub peak_memory_bytes: u64,
    pub spilled_bytes: u64,
    pub spill_files: u64,
    pub stage_telemetry: Vec<StageExecutionSummary>,
    pub exchange_profiles: HashMap<u64, ExecutionProfileNode>,
    pub aqe: AqeCounters,
}

impl ExecutionProfile {
    pub fn format_tree(&self) -> String {
        if self.shuffle.is_some() {
            return analysis_tree::render(self, &Default::default(), false, &mut HashMap::new());
        }
        let mut out = format!(
            "Execution Profile (total_wall_ms={:.3}, peak_reserved_bytes={}, spilled_bytes={}, spill_files={}):\n",
            self.total_wall_ns as f64 / 1_000_000.0,
            self.peak_memory_bytes,
            self.spilled_bytes,
            self.spill_files
        );
        if let Some(root) = &self.root {
            Self::format_node(root, 0, &mut out);
        }
        self.format_sink(&mut out);
        out
    }

    fn format_sink(&self, out: &mut String) {
        if let Some(ref sink) = self.sink_summary {
            out.push_str(&format!(
                "Sink Commit Summary [format={:?}, mode={:?}, rows={}, files={}, bytes={}, target={}",
                sink.format,
                sink.write_mode,
                sink.rows_written,
                sink.files_written,
                sink.bytes_written,
                sink.target_path
            ));
            if let Some(v) = sink.format_version {
                out.push_str(&format!(", format_version=v{v}"));
            }
            if let Some(sid) = sink.snapshot_id {
                out.push_str(&format!(", snapshot_id={sid}"));
            }
            out.push_str("]\n");
            if let Some(detail) = &sink.detail_summary {
                out.push_str(detail);
            }
        }
    }

    fn format_node(node: &ExecutionProfileNode, indent: usize, out: &mut String) {
        let pad = "  ".repeat(indent);
        let m = &node.metrics;
        let ms = m.wall_time_ns as f64 / 1_000_000.0;
        let mut extras = Vec::new();
        if m.scan_timing.recorded() {
            extras.push(m.scan_timing.summary());
        }
        if m.morsels_processed > 0 {
            extras.push(format!("morsels={}", m.morsels_processed));
        }
        if m.bytes_scanned > 0 {
            extras.push(format!("bytes={}", m.bytes_scanned));
        }
        if m.pruned_row_groups > 0 {
            extras.push(format!("pruned_rgs={}", m.pruned_row_groups));
        }
        if m.pruned_files > 0 {
            extras.push(format!("pruned_files={}", m.pruned_files));
        }
        if m.spilled_bytes > 0 || m.spill_files > 0 {
            extras.push(format!(
                "spilled={} bytes, files={}",
                m.spilled_bytes, m.spill_files
            ));
        }
        let extra_s = if extras.is_empty() {
            String::new()
        } else {
            format!(", {}", extras.join(", "))
        };
        out.push_str(&format!(
            "{pad}- {} [rows_in={}, rows_out={}, batches_in={}, batches_out={}, wall_ms={ms:.3}{extra_s}]\n",
            node.operator, m.rows_in, m.rows_out, m.batches_in, m.batches_out
        ));
        for child in &node.children {
            Self::format_node(child, indent + 1, out);
        }
    }

    fn root_metric(&self, field: fn(&ExecutionProfileNode) -> u64) -> u64 {
        self.root.as_ref().map_or(0, |root| root.sum_metric(field))
    }

    fn spill_metric(&self, recorded: u64, field: fn(&ExecutionProfileNode) -> u64) -> u64 {
        let total = self
            .exchange_profiles
            .values()
            .fold(self.root_metric(field), |sum, node| {
                sum.saturating_add(node.sum_metric(field))
            });
        recorded.max(total)
    }

    pub fn aggregate_pruned_row_groups(&self) -> u64 {
        self.root_metric(|n| n.metrics.pruned_row_groups)
    }

    pub fn aggregate_pruned_files(&self) -> u64 {
        self.root_metric(|n| n.metrics.pruned_files)
    }

    pub fn aggregate_bytes_scanned(&self) -> u64 {
        self.root_metric(|n| n.metrics.bytes_scanned)
    }

    pub fn aggregate_spilled_bytes(&self) -> u64 {
        self.spill_metric(self.spilled_bytes, |n| n.metrics.spilled_bytes)
    }

    pub fn aggregate_spill_files(&self) -> u64 {
        self.spill_metric(self.spill_files, |n| n.metrics.spill_files)
    }
}

mod analysis_tree;
mod cardinality;
pub mod shuffle;
pub mod tails;
pub use cardinality::CardinalityProfile;
pub use cardinality::CardinalitySummary;

#[test]
fn scan_morsels_exclude_exchange_input() {
    let node = |kind, morsels_processed| ExecutionProfileNode {
        kind,
        operator: String::new(),
        rf_meta: Default::default(),
        metrics: MetricsSnapshot {
            morsels_processed,
            ..Default::default()
        },
        children: Vec::new(),
    };
    let mut root = node(ProfileOperatorKind::HashJoin, 0);
    root.children = vec![
        node(
            ProfileOperatorKind::Scan {
                table_name: "t".into(),
            },
            4,
        ),
        node(ProfileOperatorKind::ExchangeSource { exchange_id: 1 }, 6),
    ];
    assert_eq!(root.sum_scan_metric(|m| m.morsels_processed), 4);
}
